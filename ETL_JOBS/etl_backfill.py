"""
ETL_JOBS/etl_backfill.py
------------------------
History is loaded in small study-date windows, a few per night, instead of in one pull.

Farah (2026-12-06): the first sync pulled every image row since go-live in one run
(24M+ raw images, then their locations). The PACS and the RAYD VM both ran out of
memory. Now:

  * The regular sync only handles recent studies: new ones, and the last
    RECENT_DAYS days (report status changes, late images).
  * Older history is loaded here: one window of `etl_backfill_window_days` study
    dates at a time (studies -> series -> raw images -> image locations), at most
    `etl_backfill_days_per_run` days per sync, and only inside the off-hours window
    (`etl_run_time` .. `etl_stop_time`, local time). Progress is saved in
    `etl_backfill_through` after every window, so an interrupted night loses at most
    the window in progress, and the next night carries on from there.
  * Every stage skips studies whose rows are already complete in RAYD (series count,
    image count from PACS, a location for every image), so re-walking dates that a
    previous run already loaded costs almost nothing on the PACS.

Settings (table `settings`, all optional):
  etl_run_time               'HH:MM'  nightly sync start, local time      (default 21:00)
  etl_stop_time              'HH:MM'  no new backfill window from here    (default 05:30)
  etl_backfill_days_per_run  int      study-date days loaded per sync     (default 30)
  etl_backfill_window_days   int      days per window                     (default 5)
  etl_backfill_through       date     last study date loaded (written here)
  etl_run_time_after_backfill 'HH:MM' once history is complete, etl_run_time is set to
                                      this (e.g. 05:00) and the job is rescheduled
"""
import logging
from datetime import date, datetime, time, timedelta

from sqlalchemy import text

logger = logging.getLogger("ETL_WORKER")

RECENT_DAYS = 10            # same lookback as the studies ETL's incremental query

DEFAULTS = {
    'etl_run_time': '21:00',
    'etl_stop_time': '05:30',
    'etl_backfill_days_per_run': '30',
    'etl_backfill_window_days': '5',
}
THROUGH_KEY = 'etl_backfill_through'
AFTER_KEY = 'etl_run_time_after_backfill'

_NEEDS_CHUNK = 5000


# ── settings ──────────────────────────────────────────────────────────────────

def _get(engine, key):
    with engine.connect() as conn:
        val = conn.execute(text("SELECT value FROM settings WHERE key = :k"), {'k': key}).scalar()
    return val if val not in (None, '') else DEFAULTS.get(key)


def _set(engine, key, value):
    with engine.begin() as conn:
        conn.execute(text(
            "INSERT INTO settings (key, value) VALUES (:k, :v) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"
        ), {'k': key, 'v': str(value)})


def parse_hhmm(value, fallback):
    try:
        h, m = str(value).strip().split(':')
        return time(int(h), int(m))
    except Exception:
        h, m = fallback.split(':')
        return time(int(h), int(m))


def _as_date(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    try:
        return datetime.strptime(str(value)[:10], '%Y-%m-%d').date()
    except ValueError:
        return None


def _int(value, fallback):
    try:
        n = int(str(value).strip())
        return n if n > 0 else fallback
    except Exception:
        return fallback


def in_offhours(now_t, start_t, stop_t):
    """True when now_t is inside [start_t, stop_t), the window may cross midnight."""
    if start_t <= stop_t:
        return start_t <= now_t < stop_t
    return now_t >= start_t or now_t < stop_t


def recent_from(today=None):
    return (today or date.today()) - timedelta(days=RECENT_DAYS)


# ── which studies still need rows ────────────────────────────────────────────

_NEEDS_SQL = {
    # fewer series in RAYD than PACS says (a study PACS reports with 0 series is skipped;
    # an unknown count means "load if there is none")
    'series': """
        SELECT s.study_db_uid
          FROM etl_didb_studies s
          LEFT JOIN (SELECT study_db_uid, COUNT(*) AS c
                       FROM etl_didb_serieses
                      WHERE study_db_uid = ANY(:ids)
                      GROUP BY study_db_uid) x ON x.study_db_uid = s.study_db_uid
         WHERE s.study_db_uid = ANY(:ids)
           AND COALESCE(x.c, 0) < COALESCE(s.number_of_study_series, 1)
    """,
    # fewer raw images in RAYD than PACS says (a study PACS reports with 0 images is skipped)
    'images': """
        SELECT s.study_db_uid
          FROM etl_didb_studies s
          LEFT JOIN (SELECT study_db_uid, COUNT(*) AS c
                       FROM etl_didb_raw_images
                      WHERE study_db_uid = ANY(:ids)
                      GROUP BY study_db_uid) x ON x.study_db_uid = s.study_db_uid
         WHERE s.study_db_uid = ANY(:ids)
           AND COALESCE(x.c, 0) < COALESCE(s.number_of_study_images, 1)
    """,
    # an image in RAYD without its location row
    'locations': """
        SELECT r.study_db_uid
          FROM etl_didb_raw_images r
          LEFT JOIN etl_image_locations il ON il.raw_image_db_uid = r.raw_image_db_uid
         WHERE r.study_db_uid = ANY(:ids)
         GROUP BY r.study_db_uid
        HAVING COUNT(il.raw_image_db_uid) < COUNT(*)
    """,
}


def studies_needing(engine, study_ids, stage):
    """The subset of study_ids whose `stage` rows are missing or incomplete in RAYD."""
    if not study_ids:
        return []
    sql = text(_NEEDS_SQL[stage])
    out = []
    ids = [int(i) for i in study_ids]
    for i in range(0, len(ids), _NEEDS_CHUNK):
        chunk = ids[i:i + _NEEDS_CHUNK]
        with engine.connect() as conn:
            out.extend(r[0] for r in conn.execute(sql, {'ids': chunk}))
    return out


def load_study_details(engine, src, upsert, study_ids, tag, raise_errors=False):
    """Series, raw images and image locations for the given studies, skipping complete ones."""
    from etl_series import run_series_etl
    from etl_didb_raw_images import run_raw_images_etl
    from etl_image_locations import run_images_etl

    if not study_ids:
        return
    total = len(study_ids)

    need = studies_needing(engine, study_ids, 'series')
    logger.info(f"📋 [{tag}] Series: {len(need):,} of {total:,} studies need it")
    if need:
        run_series_etl(engine, src, 'etl_didb_serieses', upsert, need, raise_errors=raise_errors)

    need = studies_needing(engine, study_ids, 'images')
    logger.info(f"📋 [{tag}] Raw images: {len(need):,} of {total:,} studies need them")
    if need:
        run_raw_images_etl(engine, src, 'etl_didb_raw_images', upsert, need)

    need = studies_needing(engine, study_ids, 'locations')
    logger.info(f"📋 [{tag}] Image locations: {len(need):,} of {total:,} studies need them")
    if need:
        run_images_etl(engine, src, 'etl_image_locations', upsert, need, raise_errors=raise_errors)


# ── the nightly backfill ─────────────────────────────────────────────────────

def plan(engine, go_live, today=None):
    """(through, target_end, days_per_run, window_days, start_t, stop_t)."""
    today = today or date.today()
    go_live = _as_date(go_live) or date(2000, 1, 1)
    through = _as_date(_get(engine, THROUGH_KEY)) or (go_live - timedelta(days=1))
    target_end = recent_from(today) - timedelta(days=1)   # the regular sync covers the rest
    return (
        through,
        target_end,
        _int(_get(engine, 'etl_backfill_days_per_run'), 30),
        _int(_get(engine, 'etl_backfill_window_days'), 5),
        parse_hhmm(_get(engine, 'etl_run_time'), DEFAULTS['etl_run_time']),
        parse_hhmm(_get(engine, 'etl_stop_time'), DEFAULTS['etl_stop_time']),
    )


def run_backfill(engine, src, upsert, go_live, force=False):
    """Load the next windows of history. Returns the number of windows completed."""
    from etl_didb_studies import run_studies_etl

    through, target_end, days_per_run, window_days, start_t, stop_t = plan(engine, go_live)

    if through >= target_end:
        logger.info(f"✅ [Backfill] History complete through {through} — nothing to load.")
        _switch_to_normal_schedule(engine)
        return 0

    limit = min(target_end, through + timedelta(days=days_per_run))
    logger.info(
        f"🧱 [Backfill] Loaded through {through}; this run: up to {limit} "
        f"({days_per_run} days max, {window_days}-day windows, off-hours "
        f"{start_t:%H:%M}-{stop_t:%H:%M}{', forced' if force else ''}). "
        f"Remaining after this run: {(target_end - limit).days} days."
    )

    windows = 0
    while through < limit:
        if not force and not in_offhours(datetime.now().time(), start_t, stop_t):
            logger.info(f"⏸  [Backfill] Outside off-hours ({start_t:%H:%M}-{stop_t:%H:%M}) "
                        f"— stopping, resumes after {through}.")
            break

        w_from = through + timedelta(days=1)
        w_to = min(w_from + timedelta(days=window_days - 1), limit)
        tag = f"Backfill {w_from}..{w_to}"
        logger.info(f"🧱 [{tag}] Starting")
        try:
            _, ids = run_studies_etl(
                engine, src, 'etl_didb_studies', upsert, go_live,
                window=(w_from, w_to + timedelta(days=1)), raise_errors=True,
            )
            logger.info(f"📋 [{tag}] {len(ids):,} studies")
            load_study_details(engine, src, upsert, ids, tag, raise_errors=True)
        except Exception as e:
            # Checkpoint not moved: the next run starts again at this window.
            logger.error(f"🛑 [{tag}] Failed, stopping backfill: {e}", exc_info=True)
            break

        _set(engine, THROUGH_KEY, w_to.isoformat())
        through = w_to
        windows += 1
        logger.info(f"✅ [{tag}] Done — history loaded through {through}")

    if through >= target_end:
        logger.info(f"✅ [Backfill] History complete through {through}.")
        _switch_to_normal_schedule(engine)
    return windows


def _switch_to_normal_schedule(engine):
    """Once history is complete, move the nightly run to etl_run_time_after_backfill
    (e.g. 05:00; app.py reschedules the job after the run). No-op when unset."""
    after = _get(engine, AFTER_KEY)
    if not after:
        return
    after = parse_hhmm(after, DEFAULTS['etl_run_time']).strftime('%H:%M')
    current = parse_hhmm(_get(engine, 'etl_run_time'), DEFAULTS['etl_run_time']).strftime('%H:%M')
    if after != current:
        _set(engine, 'etl_run_time', after)
        logger.info(f"⏰ [Backfill] History complete — nightly run moves from {current} to {after}.")
