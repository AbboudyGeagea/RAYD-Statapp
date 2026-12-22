"""
ETL_JOBS/etl_orders.py — Orders, sourced from the RIS (LAUMC), not PACS.

WHY: LAUMC's PACS-side MEDILINK.MDB_ORDERS has messier data than the RIS. Per an explicit
operator decision, etl_orders is now populated from the RIS worklist instead. The table
name and every column consumers already read (order_dbid, patient_dbid, study_db_uid,
proc_id, proc_text, scheduled_datetime, order_status, modality, has_study, order_control,
visit_dbid, study_instance_uid) are UNCHANGED — this is a source swap, not a rewrite of
the 11+ report files that join on this table. Two columns were added (migration 0057:
accession_number, linked_id) purely to support the enrichment pass below.

GRAIN: etl_orders' existing columns (modality, proc_id, scheduled_datetime) are per-EXAM
attributes, which is SITE_WORKLIST grain (1 row per SPS), not ORDERS grain (1 row per
order header, which can bundle several exams). So SITE_WORKLIST drives this query, LEFT
JOINed to ORDERS (site filter + header context) and SPS_CODE (the real procedure code
text, which SITE_WORKLIST only carries as a key).

    SITE_WORKLIST  ⋈ ORDERS     ON  order_key           (site issuer filter lives here)
    SITE_WORKLIST  ⋈ SPS_CODE   ON  sps_code_key         (procedure_duration_map join key)

SITE FILTER (mandatory, vendor-confirmed): issuer_of_placer_order_number IN
('SAP_PROD','SAP_SJH') — the RIS holds other sites; this is both site scope and junk
filter.

order_status TRANSLATION: RIS status codes (~45, collapsing to canonical stages via
migrations/0047_worklist_status_map.sql) are translated to the short PACS-style codes
several report files already hardcode comparisons against ('CA' for cancelled/
discontinued; 'CM' for anything at exam_done or later in the report chain). Anything
earlier in the pipeline (requested/scheduled/arrived/in_progress) passes through as its
raw canonical stage name — strictly more informative than PACS ever provided, and never
collides with 'CA'/'CM'. An unmapped status_key (a brand-new RIS status RAYD hasn't seen)
resolves to NULL rather than silently guessing — surfaced, not hidden, per 0047's own
documented policy.

STUDY_DB_UID ENRICHMENT: the RIS doesn't carry PACS's study_db_uid, so it can't be
resolved at extract time — the RIS<->PACS study join is a separate, POST-load pass (this
mirrors the site's own documented "extract independently, one idempotent enrichment
pass" ETL design; see docs/LAUMC_NEXT_SESSION.md). Two-stage, both idempotent (only
touch rows where study_db_uid IS NULL, safe to re-run):
  1. Primary: SITE_WORKLIST.sps_id = etl_didb_studies.accession_number (vendor-confirmed
     direct join for the common single-SPS-per-study case).
  2. Fallback: when several SPS rows share a linked_id (e.g. CT abdomen + pelvis
     scheduled together) and only SOME of them match an accession directly, the
     unmatched siblings inherit whichever match their linked_id group already found.
     This is a best-effort approximation — the exact PACS-side grouping column
     (WORKITEM_DB_UID, confirmed to exist alongside IS_LINKED_STUDY on
     medistore.didb_studies) isn't wired into the PACS extract yet, which would let this
     be exact instead of inferred. Fine for now; tighten later if it proves inaccurate.

PATIENT IDENTITY: patient_dbid is the RIS's own patient_person_key (operator decision —
PACS patient identity is intentionally NOT reconciled here).
"""
import os
import logging
from datetime import datetime, timedelta
from sqlalchemy import text
from db import OracleConnector

# Earliest and latest safe dates Oracle can handle reliably
_SAFE_DATE_MIN = datetime(1900, 1, 1)
_SAFE_DATE_MAX = datetime(9999, 12, 31)

_ORDERS_TABLE   = os.getenv("RAYD_RIS_ORDERS_TABLE", "ORDERS")
_WORKLIST_TABLE = os.getenv("RAYD_RIS_WORKLIST_TABLE", "SITE_WORKLIST")
_SPS_CODE_TABLE = os.getenv("RAYD_RIS_SPS_CODE_TABLE", "SPS_CODE")

_FETCH_BATCH = 1000


def _safe_date(val):
    """Sanitize a date/datetime value coming from Oracle. None for anything corrupt/out of range."""
    if val is None:
        return None
    try:
        dt = val if isinstance(val, datetime) else datetime.strptime(str(val), '%Y-%m-%d %H:%M:%S')
        if dt.year == 0 or not (_SAFE_DATE_MIN <= dt <= _SAFE_DATE_MAX):
            return None
        return dt
    except Exception:
        return None


def _safe_str(val, max_len=None):
    """Strip and truncate strings, return None for empty."""
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return None
    return s[:max_len] if max_len else s


def _safe_int(val):
    """None for anything non-numeric, so a junk STATUS_KEY degrades to an
    unresolved breakdown rather than failing the whole batch insert."""
    if val is None:
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _load_status_map(pg_engine):
    """Preload RIS status_key -> {stage, is_cancel} from worklist_status_map (migration
    0047). Small table (~40 rows); loaded once per run, same pattern as the valid-ID
    whitelists other ETL jobs preload from Postgres before the Oracle loop. Returns an
    empty dict (never raises) if the table is missing, so a missing lookup degrades
    order_status to NULL instead of crashing the whole job."""
    try:
        with pg_engine.connect() as conn:
            rows = conn.execute(text(
                "SELECT status_key, stage, is_cancel FROM worklist_status_map"
            )).fetchall()
        return {r[0]: {"stage": r[1], "is_cancel": r[2]} for r in rows}
    except Exception as e:
        logging.warning(f"Orders ETL: could not load worklist_status_map ({e}) — order_status will be NULL")
        return {}


_INCREMENTAL_OVERLAP_MINUTES = 30  # absorbs RIS commit-visibility lag around the watermark


def _full_rebuild_forced():
    """Manual escape hatch — force a full backfill from go-live, ignoring the
    incremental watermark. Same on/off convention as etl_runner.py's other
    RAYD_ETL_* toggles (e.g. RAYD_ETL_LOOKUP_FROM_PACS). For one-off reconciliation
    if the watermark is ever suspected of drifting."""
    return os.getenv('RAYD_ETL_ORDERS_FULL_REBUILD', '').strip().lower() in ('1', 'true', 'yes')


def _go_live_datetime(go_live_date):
    if isinstance(go_live_date, datetime):
        return go_live_date
    if hasattr(go_live_date, 'year'):
        return datetime.combine(go_live_date, datetime.min.time())
    return datetime.strptime(str(go_live_date), '%Y-%m-%d')


def _resolve_watermark(pg_engine, go_live_date):
    """
    Incremental cutoff = MAX(etl_orders.last_update) already ingested, minus a
    small overlap buffer. etl_orders.last_update stores the RIS's own
    SITE_WORKLIST.LAST_UPDATE_DATE (see the row build in run_orders_etl below) —
    a genuine source-side change timestamp, not an ETL-touch artifact — so it
    correctly captures both brand-new orders AND status changes on orders created
    long ago (arrived/exam-done/etc. all bump LAST_UPDATE_DATE on the RIS side).

    Falls back to a full backfill from go_live_date when etl_orders is empty
    (first run) or a full rebuild is forced — identical to the old behaviour.

    Returns (watermark_datetime, is_full_rebuild).
    """
    go_live_dt = _go_live_datetime(go_live_date)

    if _full_rebuild_forced():
        return go_live_dt, True

    with pg_engine.connect() as conn:
        last_seen = conn.execute(text("SELECT MAX(last_update) FROM etl_orders")).scalar()

    if last_seen is None:
        return go_live_dt, True

    return last_seen - timedelta(minutes=_INCREMENTAL_OVERLAP_MINUTES), False


_CM_STAGES = {"exam_done", "dictated", "prelim", "signed", "approved"}


def _translate_order_status(status_key, status_map):
    """RIS status_key -> short PACS-style code, per the module docstring's rule table."""
    if status_key is None:
        return None
    info = status_map.get(status_key)
    if not info:
        return None
    if info["is_cancel"] or info["stage"] == "discontinued":
        return "CA"
    if info["stage"] in _CM_STAGES:
        return "CM"
    return info["stage"]


# Enrichment pass — see module docstring. Two UPDATEs, both idempotent (guarded by
# study_db_uid IS NULL), run once after the main upsert commits.
_ENRICH_PRIMARY_SQL = text("""
    UPDATE etl_orders eo
    SET study_db_uid        = s.study_db_uid,
        study_instance_uid  = s.study_instance_uid,
        has_study           = TRUE
    FROM etl_didb_studies s
    WHERE eo.accession_number = s.accession_number
      AND eo.study_db_uid IS NULL
      AND eo.accession_number IS NOT NULL
""")

# The order's site, from its RIS issuer (sites.ris_issuer: SAP_PROD = RH, SAP_SJH = SJH). Nothing
# set it before 2026-11-18, so Report 27's RIS-vs-PACS card counted no RIS order since its site
# filter arrived, and std_reports, which inherits its site from here, had none either.
_ENRICH_ORDER_SITE_SQL = text("""
    UPDATE etl_orders o
    SET site_id = s.id
    FROM sites s
    WHERE s.ris_issuer = o.order_control
      AND o.site_id IS DISTINCT FROM s.id
""")

_ENRICH_LINKED_FALLBACK_SQL = text("""
    UPDATE etl_orders eo
    SET study_db_uid        = sib.study_db_uid,
        study_instance_uid  = sib.study_instance_uid,
        has_study           = TRUE
    FROM (
        SELECT DISTINCT ON (linked_id) linked_id, study_db_uid, study_instance_uid
        FROM etl_orders
        WHERE linked_id IS NOT NULL AND study_db_uid IS NOT NULL
        ORDER BY linked_id, order_dbid
    ) sib
    WHERE eo.linked_id = sib.linked_id
      AND eo.study_db_uid IS NULL
""")


# The order header's HIS order number (ORDERS.PLACER_ORDER_NUMBER = the HIS ORM's ORC-2, item 1:
# HIS orders vs RIS exams) and booking time (ORDERS.CREATED_ON_DATE, item 21: "booked" =
# CREATED_ON_DATE, operator 2026-11-17), migration 0160. The nightly pull carries both from now
# on; the rows loaded before get them once, three columns per worklist row, then a setting
# says it is done.
_HEADER_DONE_KEY = 'orders_header_filled'
_HEADER_BATCH = 5000


def fill_order_header(pg_engine, oracle_source, go_live_date):
    """Once: placer_order_number and order_created_at on the worklist rows loaded before
    migration 0160. Returns the rows filled (0 when already done)."""
    with pg_engine.begin() as conn:
        done = conn.execute(text("SELECT value FROM settings WHERE key = :k"), {'k': _HEADER_DONE_KEY}).scalar()
        missing = conn.execute(text(
            "SELECT EXISTS (SELECT 1 FROM etl_orders WHERE placer_order_number IS NULL "
            "AND order_created_at IS NULL)")).scalar()
    if done == 'true':
        return 0
    filled = 0
    if missing:
        gd_str = go_live_date.strftime('%Y-%m-%d') if hasattr(go_live_date, 'strftime') else str(go_live_date)
        ora = OracleConnector.get_connection(oracle_source)
        cursor = ora.cursor()
        try:
            cursor.execute(f"""
                SELECT w.SITE_WORKLIST_KEY, o.PLACER_ORDER_NUMBER, o.CREATED_ON_DATE
                FROM {_WORKLIST_TABLE} w
                JOIN {_ORDERS_TABLE} o ON o.ORDER_KEY = w.ORDER_KEY
                WHERE o.ISSUER_OF_PLACER_ORDER_NUMBER IN ('SAP_PROD','SAP_SJH')
                  AND o.CREATED_ON_DATE >= TO_DATE(:cutoff, 'YYYY-MM-DD')
            """, {'cutoff': gd_str})
            while True:
                rows = cursor.fetchmany(_HEADER_BATCH)
                if not rows:
                    break
                with pg_engine.begin() as conn:
                    filled += conn.execute(text("""
                        UPDATE etl_orders e
                        SET placer_order_number = u.placer, order_created_at = u.created
                        FROM unnest(CAST(:keys AS bigint[]), CAST(:placers AS text[]),
                                    CAST(:created AS timestamp[])) AS u(k, placer, created)
                        WHERE e.order_dbid = u.k
                          AND e.placer_order_number IS NULL AND e.order_created_at IS NULL
                    """), {'keys': [int(r[0]) for r in rows if r[0] is not None],
                           'placers': [_safe_str(r[1]) for r in rows if r[0] is not None],
                           'created': [_safe_date(r[2]) for r in rows if r[0] is not None]}).rowcount
        finally:
            cursor.close()
            ora.close()
    with pg_engine.begin() as conn:
        conn.execute(text("INSERT INTO settings (key, value) VALUES (:k, 'true') "
                          "ON CONFLICT (key) DO UPDATE SET value = 'true'"), {'k': _HEADER_DONE_KEY})
    logging.info(f"Orders header filled on {filled:,} rows loaded before migration 0160")
    return filled


# The device the RIS booked each exam on (item 1, migration 0172): SPS.MODALITY_KEY -> MODALITY's
# AE title, the device key the performed step (PPS) carries too. Production, 19 Nov
# (scripts/sql/ris_booked_room_check.sql): SPS_ID is SPS's key (one booking per exam); every
# booked open order names a device with an AE title; a done exam was performed on its booked
# device 99.6 % of the time. SPS has no change date and a rebooking need not move
# SITE_WORKLIST.LAST_UPDATE_DATE, so every night re-reads the bookings from BOOKED_ROOM_DAYS ago
# on (SPS.START_DATETIME is indexed, SPS_IDX13) instead of following the orders watermark.
BOOKED_ROOM_DAYS = 30
_SPS_TABLE      = os.getenv("RAYD_RIS_SPS_TABLE", "SPS")
_MODALITY_TABLE = os.getenv("RAYD_RIS_MODALITY_TABLE", "MODALITY")

def _every_database(pg_engine):
    """This database and every site database: a site's orders live there once moved (item 13b)."""
    engines = [pg_engine]
    try:
        from utils import site_db
        if site_db.has_site_databases():
            default = site_db.default_site_id()
            engines += [site_db.engine_for(s) for s in site_db.each_site_id() if s != default]
    except ImportError:
        pass
    return engines


_BOOKED_ROOM_UPDATE_SQL = text("""
    UPDATE etl_orders e SET booked_ae_title = u.ae
    FROM unnest(CAST(:keys AS bigint[]), CAST(:aes AS text[])) AS u(k, ae)
    WHERE e.order_dbid = u.k AND e.booked_ae_title IS DISTINCT FROM u.ae
""")


def refresh_booked_rooms(pg_engine, oracle_source, days=BOOKED_ROOM_DAYS):
    """booked_ae_title on the worklist rows booked from `days` ago on, in this database and in
    every site database (a site's orders live there once moved, item 13b). Returns the rows
    changed. Selects nothing about the patient."""
    ora = OracleConnector.get_connection(oracle_source)
    cursor = ora.cursor()
    booked = []
    try:
        cursor.execute(f"""
            SELECT w.SITE_WORKLIST_KEY, m.AE_TITLE
            FROM {_SPS_TABLE} s
            JOIN {_WORKLIST_TABLE} w ON w.SPS_ID = s.SPS_ID
            JOIN {_ORDERS_TABLE} o ON o.ORDER_KEY = w.ORDER_KEY
            LEFT JOIN {_MODALITY_TABLE} m ON m.MODALITY_KEY = s.MODALITY_KEY
            WHERE o.ISSUER_OF_PLACER_ORDER_NUMBER IN ('SAP_PROD','SAP_SJH')
              AND s.START_DATETIME >= TRUNC(SYSDATE) - :days
        """, {'days': int(days)})
        while True:
            rows = cursor.fetchmany(_HEADER_BATCH)
            if not rows:
                break
            booked += [(int(k), _safe_str(ae, 100)) for k, ae in rows if k is not None]
    finally:
        cursor.close()
        ora.close()

    changed = 0
    for engine in _every_database(pg_engine):
        for i in range(0, len(booked), _HEADER_BATCH):
            part = booked[i:i + _HEADER_BATCH]
            with engine.begin() as conn:
                changed += conn.execute(_BOOKED_ROOM_UPDATE_SQL, {
                    'keys': [k for k, _ in part], 'aes': [ae for _, ae in part]}).rowcount
    logging.info(f"Booked rooms: {len(booked):,} bookings from {days} days ago on, {changed:,} rows changed")
    return changed


# The order priority (SITE_WORKLIST.ORDER_PRIORITY, Routine / Urgent, migration 0201): an order of
# urgent priority counts as urgent in every report's ER rule (report_filters.er_study_sql,
# operator 2026-12-22). The nightly pull carries it from now on; the rows loaded before get it
# once, in this database and every site database, then a setting says it is done.
_PRIORITY_DONE_KEY = 'orders_priority_filled'

_PRIORITY_UPDATE_SQL = text("""
    UPDATE etl_orders e SET order_priority = u.p
    FROM unnest(CAST(:keys AS bigint[]), CAST(:prios AS text[])) AS u(k, p)
    WHERE e.order_dbid = u.k AND e.order_priority IS NULL
""")


def fill_order_priority(pg_engine, oracle_source, go_live_date):
    """Once: order_priority on the worklist rows loaded before migration 0201. Returns the rows
    filled (0 when already done). Selects nothing about the patient."""
    with pg_engine.begin() as conn:
        done = conn.execute(text("SELECT value FROM settings WHERE key = :k"), {'k': _PRIORITY_DONE_KEY}).scalar()
    if done == 'true':
        return 0
    gd_str = go_live_date.strftime('%Y-%m-%d') if hasattr(go_live_date, 'strftime') else str(go_live_date)
    prios = []
    ora = OracleConnector.get_connection(oracle_source)
    cursor = ora.cursor()
    try:
        cursor.execute(f"""
            SELECT w.SITE_WORKLIST_KEY, w.ORDER_PRIORITY
            FROM {_WORKLIST_TABLE} w
            JOIN {_ORDERS_TABLE} o ON o.ORDER_KEY = w.ORDER_KEY
            WHERE o.ISSUER_OF_PLACER_ORDER_NUMBER IN ('SAP_PROD','SAP_SJH')
              AND o.CREATED_ON_DATE >= TO_DATE(:cutoff, 'YYYY-MM-DD')
              AND w.ORDER_PRIORITY IS NOT NULL
        """, {'cutoff': gd_str})
        while True:
            rows = cursor.fetchmany(_HEADER_BATCH)
            if not rows:
                break
            prios += [(int(k), _safe_str(p, 50)) for k, p in rows if k is not None]
    finally:
        cursor.close()
        ora.close()

    filled = 0
    for engine in _every_database(pg_engine):
        for i in range(0, len(prios), _HEADER_BATCH):
            part = prios[i:i + _HEADER_BATCH]
            with engine.begin() as conn:
                filled += conn.execute(_PRIORITY_UPDATE_SQL, {
                    'keys': [k for k, _ in part], 'prios': [p for _, p in part]}).rowcount
    with pg_engine.begin() as conn:
        conn.execute(text("INSERT INTO settings (key, value) VALUES (:k, 'true') "
                          "ON CONFLICT (key) DO UPDATE SET value = 'true'"), {'k': _PRIORITY_DONE_KEY})
    logging.info(f"Order priority filled on {filled:,} rows loaded before migration 0201")
    return filled


def run_orders_etl(pg_engine, oracle_source, pg_table, chunked_upsert_func, go_live_date):
    job_name   = "ORDERS_ETL"
    start_time = datetime.now()
    total      = 0
    skipped    = 0
    status     = "RUNNING"
    error_msg  = None
    log_id     = None

    col_names = [
        'order_dbid', 'patient_dbid', 'study_db_uid', 'visit_dbid',
        'study_instance_uid', 'proc_id', 'proc_text', 'scheduled_datetime',
        'order_status', 'status_key', 'modality', 'has_study', 'order_control',
        'accession_number', 'linked_id', 'last_update', 'ordering_organization_key',
        'placer_order_number', 'order_created_at', 'order_priority'
    ]

    try:
        with pg_engine.connect() as conn:
            res = conn.execute(
                text("INSERT INTO etl_job_log (job_name, status, start_time, records_processed) "
                     "VALUES (:n, :s, :t, 0) RETURNING id"),
                {"n": job_name, "s": status, "t": start_time}
            )
            log_id = res.fetchone()[0]
            conn.commit()
    except Exception as e:
        logging.error(f"Orders ETL log error: {e}")

    gd_str = go_live_date.strftime('%Y-%m-%d') if hasattr(go_live_date, 'strftime') else str(go_live_date)
    status_map = _load_status_map(pg_engine)
    watermark_dt, is_full_rebuild = _resolve_watermark(pg_engine, go_live_date)
    watermark_str = watermark_dt.strftime('%Y-%m-%d %H:%M:%S')

    # COALESCE(w.LAST_UPDATE_DATE, o.CREATED_ON_DATE): a handful of RIS rows carry a
    # NULL LAST_UPDATE_DATE (never touched since creation). Filtering on
    # LAST_UPDATE_DATE alone would silently drop those forever once the watermark
    # moves past their CREATED_ON_DATE — CREATED_ON_DATE is always populated (it's
    # already required by the go-live filter below) so it's a safe fallback.
    query = f"""
        SELECT
            w.SITE_WORKLIST_KEY,
            w.PATIENT_PERSON_KEY,
            w.VISIT_KEY,
            w.SPS_ID,
            COALESCE(sc.CODE, TO_CHAR(w.SPS_CODE_KEY))       AS PROC_CODE,
            COALESCE(sc.DESCRIPTION, w.DESCRIPTION)          AS PROC_TEXT,
            w.SCHEDULED_DATE,
            w.STATUS_KEY,
            w.MODALITY_TYPE,
            o.ISSUER_OF_PLACER_ORDER_NUMBER,
            w.LINKED_ID,
            w.LAST_UPDATE_DATE,
            o.ORDERING_ORGANIZATION_KEY,
            o.PLACER_ORDER_NUMBER,
            o.CREATED_ON_DATE,
            w.ORDER_PRIORITY
        FROM {_WORKLIST_TABLE} w
        JOIN {_ORDERS_TABLE} o     ON o.ORDER_KEY = w.ORDER_KEY
        LEFT JOIN {_SPS_CODE_TABLE} sc ON sc.SPS_CODE_KEY = w.SPS_CODE_KEY
        WHERE o.ISSUER_OF_PLACER_ORDER_NUMBER IN ('SAP_PROD','SAP_SJH')
          AND o.CREATED_ON_DATE >= TO_DATE(:cutoff, 'YYYY-MM-DD')
          AND COALESCE(w.LAST_UPDATE_DATE, o.CREATED_ON_DATE)
              >= TO_TIMESTAMP(:watermark, 'YYYY-MM-DD HH24:MI:SS')
    """

    ora_conn = OracleConnector.get_connection(oracle_source)
    cursor   = ora_conn.cursor()

    try:
        mode = "FULL BACKFILL" if is_full_rebuild else "INCREMENTAL"
        logging.info(f"Orders ETL (RIS) starting — mode: {mode}, go-live: {gd_str}, watermark: {watermark_str}")
        print(f"[Orders ETL] 🚀 Starting (RIS SITE_WORKLIST ⋈ ORDERS ⋈ SPS_CODE) — "
              f"mode: {mode}, watermark: {watermark_str}")

        cursor.execute(query, {"cutoff": gd_str, "watermark": watermark_str})

        batch_num = 0
        while True:
            batch = cursor.fetchmany(_FETCH_BATCH)
            if not batch:
                break
            batch_num += 1

            clean_batch = []
            for row in batch:
                (site_worklist_key, patient_person_key, visit_key, sps_id,
                 proc_code, proc_text, scheduled_date, status_key,
                 modality_type, issuer, linked_id, last_update_date,
                 ordering_organization_key, placer_order_number, created_on_date,
                 order_priority) = row

                if site_worklist_key is None:
                    skipped += 1
                    continue

                clean_batch.append((
                    site_worklist_key,                        # order_dbid (PK)
                    _safe_str(patient_person_key),             # patient_dbid — RIS identity, by design
                    None,                                       # study_db_uid — resolved by enrichment pass
                    _safe_str(visit_key),                       # visit_dbid
                    None,                                       # study_instance_uid — resolved by enrichment pass
                    _safe_str(proc_code),                       # proc_id — matches procedure_duration_map.procedure_code
                    _safe_str(proc_text, 4000),                 # proc_text
                    _safe_date(scheduled_date),                 # scheduled_datetime
                    _translate_order_status(status_key, status_map),  # order_status
                    _safe_int(status_key),                      # status_key — raw RIS code,
                                                                # kept so report 27 can show the
                                                                # real status names the collapse
                                                                # above throws away (migration 0112)
                    _safe_str(modality_type),                   # modality
                    False,                                       # has_study — set TRUE by enrichment pass
                    _safe_str(issuer),                          # order_control — raw RIS site issuer (traceability)
                    _safe_str(sps_id),                          # accession_number — enrichment join key
                    linked_id,                                  # linked_id — enrichment fallback key
                    _safe_date(last_update_date) or datetime.now(),  # last_update
                    _safe_int(ordering_organization_key),       # department, Sticky Notes page (0144)
                    _safe_str(placer_order_number),             # HIS order number = ORM ORC-2 (0160)
                    _safe_date(created_on_date),                # when the order was booked (0160)
                    _safe_str(order_priority, 50),              # Routine / Urgent, the ER rule (0201)
                ))

            if clean_batch:
                chunked_upsert_func(pg_engine, pg_table, col_names, clean_batch, 'order_dbid')
                total += len(clean_batch)

            if batch_num % 50 == 0:
                print(f"[Orders ETL] 📦 {total:,} rows loaded{f', {skipped} skipped' if skipped else ''}")

        with pg_engine.begin() as conn:
            sited = conn.execute(_ENRICH_ORDER_SITE_SQL).rowcount
        if sited:
            print(f"[Orders ETL] 🏥 site set on {sited:,} rows from their RIS issuer")

        # Enrichment pass — resolve study_db_uid now that both sides are loaded.
        with pg_engine.begin() as conn:
            primary = conn.execute(_ENRICH_PRIMARY_SQL)
        with pg_engine.begin() as conn:
            fallback = conn.execute(_ENRICH_LINKED_FALLBACK_SQL)
        print(f"[Orders ETL] 🔗 study_db_uid resolved on {primary.rowcount:,} rows directly, "
              f"{fallback.rowcount:,} more via linked_id fallback")

        status = "SUCCESS"
        print(f"[Orders ETL] ✅ Done — {total:,} rows | {skipped} skipped (null PK)")
        logging.info(f"Orders ETL complete: {total:,} rows, {skipped} skipped")

    except Exception as e:
        status    = "FAILED"
        error_msg = str(e)
        logging.error(f"Orders ETL error: {error_msg}")
        raise

    finally:
        cursor.close()
        ora_conn.close()

        if log_id:
            try:
                end_time = datetime.now()
                duration = (end_time - start_time).total_seconds()
                rps      = round(total / duration, 2) if duration > 0 else 0
                with pg_engine.connect() as conn:
                    conn.execute(
                        text("UPDATE etl_job_log SET status=:s, end_time=:et, "
                             "records_processed=:r, duration_seconds=:d, "
                             "rows_per_second=:rps, null_alerts=:na, "
                             "error_message=:e WHERE id=:id"),
                        {"s": status, "et": end_time, "r": total,
                         "d": round(duration, 2), "rps": rps,
                         "na": skipped, "e": error_msg, "id": log_id}
                    )
                    conn.commit()
            except Exception as le:
                logging.error(f"Failed to update orders log: {le}")

    return total
