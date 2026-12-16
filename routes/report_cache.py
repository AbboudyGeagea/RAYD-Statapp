"""
routes/report_cache.py
──────────────────────
Thread-safe in-memory TTL cache for report query results.

Keyed on (report_id, site, the "Former staff" switch, MD5 of form params): the site, because
RH and SJH read different databases (utils/site_db.py, item 13a); the switch, because it
changes the names a report shows (item 9, utils/staff_status.py). Avoids redundant DB hits
when the same report is run twice with identical settings within TTL.

A background daemon thread runs every 5 minutes to evict entries whose
TTL has expired (lazy eviction on read also still applies). This prevents
unbounded memory growth in long-running Gunicorn workers.

Usage:
    from routes.report_cache import cache_get, cache_put

    def get_data(form_data):
        cached = cache_get(25, form_data)
        if cached:
            return cached
        # ... compute result ...
        cache_put(25, form_data, result)
        return result
"""
import hashlib
import json
import logging
import time
import threading

logger = logging.getLogger(__name__)

_store: dict = {}
_lock = threading.Lock()
_TTL = 300       # 5 minutes
_MAX_SIZE = 200  # max entries before LRU eviction


def _make_key(report_id: int, form_data) -> str:
    try:
        # Use to_dict(flat=False) to capture multi-value keys (e.g. multi-select dropdowns).
        # Falls back to dict() for plain dicts passed directly.
        if hasattr(form_data, 'to_dict'):
            raw = form_data.to_dict(flat=False)
        else:
            raw = {k: [v] for k, v in dict(form_data).items()}
        raw_sorted = {k: sorted(v) if isinstance(v, list) else v for k, v in raw.items()}
        serialized = json.dumps(sorted(raw_sorted.items()), default=str, sort_keys=True)
    except Exception:
        serialized = str(form_data)
    h = hashlib.md5(serialized.encode()).hexdigest()
    return f"r{report_id}:s{_site()}:f{_former()}:{h}"


def _site():
    """The site the request reads (item 13a): a figure cached for RH is never served for SJH."""
    try:
        from utils.site_db import current_site_id
        return current_site_id()
    except Exception:
        return None


def _former():
    """Whether staff who left read "Former staff" (item 9, utils/staff_status.py): a figure
    cached before the switch is never served after it, in any worker."""
    try:
        from utils.staff_status import is_on
        return int(is_on())
    except Exception:
        return None


def _evict_expired() -> int:
    """Remove all entries past their TTL. Returns count removed. Thread-safe."""
    now = time.time()
    with _lock:
        expired = [k for k, v in _store.items() if now - v["ts"] >= v.get("ttl", _TTL)]
        for k in expired:
            del _store[k]
    return len(expired)


def cache_get(report_id: int, form_data, ttl: int = None):
    """Return cached result tuple or None if missing/expired.

    ttl overrides the default 5-minute window for callers whose data doesn't
    need to be that fresh (e.g. trend/forecast sections) — must match the ttl
    passed to the corresponding cache_put, since the stored ttl (set at write
    time) is what's actually checked on read.
    """
    key = _make_key(report_id, form_data)
    with _lock:
        entry = _store.get(key)
    if entry and (time.time() - entry["ts"]) < entry.get("ttl", _TTL):
        return entry["data"]
    return None


def cache_put(report_id: int, form_data, data, ttl: int = None) -> None:
    """Store result. Evicts oldest entry if over _MAX_SIZE."""
    key = _make_key(report_id, form_data)
    now = time.time()
    with _lock:
        _store[key] = {"data": data, "ts": now, "ttl": ttl if ttl is not None else _TTL}
        if len(_store) > _MAX_SIZE:
            oldest = min(_store, key=lambda k: _store[k]["ts"])
            del _store[oldest]


def cache_invalidate(report_id: int = None) -> int:
    """Remove entries for a report_id, or all if None. Returns count removed."""
    with _lock:
        if report_id is None:
            count = len(_store)
            _store.clear()
            return count
        prefix = f"r{report_id}:"
        keys = [k for k in list(_store) if k.startswith(prefix)]
        for k in keys:
            del _store[k]
        return len(keys)


# ── Background eviction thread ─────────────────────────────────────────────
# Runs every 5 minutes to remove expired entries. Daemon so it never blocks
# interpreter shutdown. This prevents unbounded cache growth when entries
# expire but are never re-requested (i.e. no lazy-eviction opportunity).

def _eviction_loop(interval: int = 300) -> None:
    while True:
        time.sleep(interval)
        try:
            removed = _evict_expired()
            if removed:
                logger.debug("report_cache: evicted %d expired entries", removed)
        except Exception:
            logger.exception("report_cache: eviction loop error")


_eviction_thread = threading.Thread(
    target=_eviction_loop,
    kwargs={"interval": _TTL},
    name="report-cache-eviction",
    daemon=True,
)
_eviction_thread.start()


# ── Filter-options cache ───────────────────────────────────────────────────
# Shared across all report pages. Keyed by a fixed string; TTL = 5 minutes.
# Avoids running SELECT DISTINCT on etl_didb_studies on every page load.

_FILTER_KEY = "__filter_options__"        # + ':s<site>' (item 13a)
_FILTER_TTL = 300  # seconds


def get_filter_options(db) -> dict:
    """
    Return {classes, locations, modalities, aetitles, statuses, sex_values,
    aetitle_labels} from cache, re-querying only when the TTL has expired.
    Each field is fetched independently so one failure never blanks the rest.
    """
    from sqlalchemy import text
    from utils.report_filters import rh_device_sql

    cache_key = f"{_FILTER_KEY}:s{_site()}"
    with _lock:
        entry = _store.get(cache_key)
    failed = False

    if entry and (time.time() - entry["ts"]) < _FILTER_TTL:
        return entry["data"]

    data = {"classes": [], "locations": [], "statuses": [], "aetitles": [], "modalities": [],
            "sex_values": [], "aetitle_labels": {}, "rooms": [], "room_aetitles": {}}

    # NOTE: values are TRIM'd (and deduped post-TRIM) so what's offered in the
    # dropdown exactly matches what report filters search for. Report filter
    # WHERE clauses (e.g. routes/report_22.py:get_where_params) compare with
    # UPPER(TRIM(column)) = UPPER(TRIM(:param)) specifically because ETL-sourced
    # text columns (Oracle CHAR-padding, free-typed AE titles, etc.) carry
    # incidental leading/trailing whitespace. Without TRIM here, the dropdown
    # could offer a whitespace-variant value that matches zero (or the wrong
    # subset of) rows even though the filter itself is case-insensitive.
    _QUERIES = {
        "classes":    "SELECT ARRAY_AGG(DISTINCT TRIM(patient_class)   ORDER BY TRIM(patient_class))   FROM etl_didb_studies WHERE patient_class   IS NOT NULL AND TRIM(patient_class)   != ''",
        "locations":  "SELECT ARRAY_AGG(DISTINCT TRIM(patient_location) ORDER BY TRIM(patient_location)) FROM etl_didb_studies WHERE patient_location IS NOT NULL AND TRIM(patient_location) != ''",
        "statuses":   "SELECT ARRAY_AGG(DISTINCT TRIM(study_status)    ORDER BY TRIM(study_status))    FROM etl_didb_studies WHERE study_status    IS NOT NULL AND TRIM(study_status)    != ''",
        # Only AE titles a report using this list can count, once each. Reports 22, 25,
        # 34 and 36 keep a study only when its device is mapped to the default site (RH),
        # so an AE with no mapping, or mapped to another site or to none (LAUMCWFM1AR,
        # migration 0141), used to be offered here and always gave 0 (meeting of
        # 2026-11-13). One entry per device, in the mapping's spelling: the reports
        # compare UPPER(TRIM()) on both sides (utils.report_filters.picked_sql), so
        # 'mr750w ' and 'MR750W' are one device, which used to be offered twice. With no
        # default site (a single-site install) every AE seen on a study stays.
        "aetitles":   """SELECT ARRAY_AGG(ae ORDER BY ae) FROM (
                             SELECT MIN(TRIM(m.aetitle)) AS ae
                             FROM aetitle_modality_map m
                             JOIN (SELECT DISTINCT UPPER(TRIM(storing_ae)) AS k FROM etl_didb_studies
                                   WHERE storing_ae IS NOT NULL AND TRIM(storing_ae) != '') s
                               ON s.k = UPPER(TRIM(m.aetitle))
                             WHERE m.site_id = rayd_served_site_id()
                             GROUP BY UPPER(TRIM(m.aetitle))
                             UNION ALL
                             SELECT DISTINCT TRIM(storing_ae) FROM etl_didb_studies
                             WHERE storing_ae IS NOT NULL AND TRIM(storing_ae) != ''
                               AND rayd_served_site_id() IS NULL
                         ) x""",
        # Modalities of RH devices only (CLAUDE.md rule 0: lists read from the map use
        # rh_device_sql), so a modality only the other site has is no longer offered.
        "modalities": "SELECT ARRAY_AGG(DISTINCT TRIM(m.modality)      ORDER BY TRIM(m.modality))      FROM aetitle_modality_map m WHERE m.modality IS NOT NULL AND m.modality NOT IN ('SR', 'BMD') AND " + rh_device_sql('m'),
        "sex_values": "SELECT ARRAY_AGG(DISTINCT TRIM(sex)             ORDER BY TRIM(sex))             FROM etl_patient_view WHERE sex IS NOT NULL AND TRIM(sex) != ''",
    }

    for key, sql in _QUERIES.items():
        try:
            row = db.session.execute(text(sql)).fetchone()
            data[key] = list(row[0]) if row and row[0] else []
        except Exception as exc:
            logger.error("filter_options[%s] failed: %s", key, exc)
            db.session.rollback()
            failed = True

    # AE title -> RIS station/room name, for dropdowns to show a friendlier label
    # while still filtering on the raw aetitle value (additive -- doesn't touch
    # the "aetitles" array above, so any other unaudited consumer of that shape
    # is unaffected).
    #
    # Resolved through utils.ae_display rather than station_name alone: a room named
    # by hand on the mapping tab writes room_name and never station_name, so this
    # dropdown used to keep showing raw AE titles on exactly the installs that had
    # bothered to name their rooms. Rows where nothing resolves are left out entirely
    # (the fallback is the aetitle itself, and a label identical to the value adds
    # nothing) so consumers keep their own "no label" behavior.
    try:
        from utils.ae_display import ae_display_sql
        rows = db.session.execute(text(
            # keyed as the "aetitles" values are spelled: TRIM(m.aetitle)
            f"SELECT TRIM(aetitle), {ae_display_sql('m', 'NULL')} AS label "
            "FROM aetitle_modality_map m WHERE aetitle IS NOT NULL"
        )).fetchall()
        data["aetitle_labels"] = {r[0]: r[1] for r in rows if r[1]}
    except Exception as exc:
        logger.error("filter_options[aetitle_labels] failed: %s", exc)
        db.session.rollback()
        failed = True

    # RIS rooms, for the left panel's device filter (operator 2026-12-07, item 5A: "switch
    # aetitle to RIS Room Name"): one entry per room, the room's RIS name; a picked room stands
    # for its AE titles (utils.report_filters.picked). The same devices as "aetitles" above.
    try:
        rows = db.session.execute(text(_ROOMS_SQL)).fetchall()
        data["room_aetitles"] = {r[0]: list(r[1]) for r in rows if r[0]}
        data["rooms"] = sorted(data["room_aetitles"], key=str.upper)
    except Exception as exc:
        logger.error("filter_options[rooms] failed: %s", exc)
        db.session.rollback()
        failed = True

    # Stored under the key it is read with. Until 2026-12-16 it went under the last query's name,
    # so nothing was ever found again and every page and every picked room read it all anew.
    # A list that could not be read is not kept: the next page tries again.
    if not failed:
        with _lock:
            _store[cache_key] = {"data": data, "ts": time.time()}
    return data


# ── Values one report's dropdowns need and the others do not ───────────────
# Asked for by name (/api/filter-options?keys=a,b: the keys of the page's own dropdowns), so a
# page pays only for its own. Each is (the report it belongs to: only who may open that report is
# answered; SQL; values added at the end). They list what can be
# picked before the report has run, from the lookups and the year's orders, never from the
# report itself (operator 2026-12-16: "filters are not appearing before user press generate").
_EXTRA_TTL = 1800   # seconds
_NOT_RECORDED = 'Not recorded'          # schedule_lead_time.UNKNOWN, his_ris.UNKNOWN

_YEAR_OF_ORDERS = "scheduled_datetime >= CURRENT_DATE - INTERVAL '12 months'"
_ROOM_OF = "COALESCE(NULLIF(BTRIM(m.station_name), ''), NULLIF(BTRIM(m.room_name), ''))"   # as rpt.exams names it

EXTRA_OPTIONS = {
    # Report 40, as rpt.exams words them
    'exam_modalities': (40,
        "SELECT v FROM (SELECT DISTINCT BTRIM(m.modality) AS v FROM aetitle_modality_map m"
        f" WHERE m.site_id = rayd_served_site_id() OR rayd_served_site_id() IS NULL"
        f" UNION SELECT DISTINCT BTRIM(o.modality) FROM etl_orders o WHERE {_YEAR_OF_ORDERS}) x"
        " WHERE v <> '' AND v <> 'SR' ORDER BY v", ()),
    'exam_classes': (40,
        "SELECT DISTINCT BTRIM(patient_class) AS v FROM etl_didb_studies"
        " WHERE BTRIM(patient_class) <> '' ORDER BY v", (_NOT_RECORDED,)),
    'exam_rooms': (40,
        f"SELECT DISTINCT {_ROOM_OF} AS v FROM aetitle_modality_map m"
        f" WHERE {_ROOM_OF} IS NOT NULL AND m.modality IS DISTINCT FROM 'SR'"
        " AND (m.site_id = rayd_served_site_id() OR rayd_served_site_id() IS NULL) ORDER BY v", (_NOT_RECORDED,)),
    'exam_departments': (40,
        "SELECT DISTINCT COALESCE(NULLIF(BTRIM(org.name), ''), NULLIF(BTRIM(org.code), '')) AS v"
        " FROM std_ordering_organizations org WHERE COALESCE(BTRIM(org.name), BTRIM(org.code), '') <> ''"
        " AND org.ordering_organization_key IN (SELECT o.ordering_organization_key FROM etl_orders o"
        f" WHERE o.{_YEAR_OF_ORDERS}) ORDER BY v", (_NOT_RECORDED,)),
    'exam_priorities': (40,
        "SELECT DISTINCT COALESCE(NULLIF(BTRIM(p.description), ''), NULLIF(BTRIM(p.code), '')) AS v"
        " FROM std_procedure_priorities p WHERE p.priority_key IN (SELECT priority_key FROM std_pps)"
        " AND COALESCE(BTRIM(p.description), BTRIM(p.code), '') <> '' ORDER BY v", (_NOT_RECORDED,)),
    # Report 35: the technologists who performed this site's exams, named as its query names them
    'technicians': (35,
        "SELECT DISTINCT COALESCE(NULLIF(BTRIM(CONCAT(r.first_name, ' ', r.last_name)), ''), r.common_name) AS v"
        " FROM std_resources_ris r WHERE r.role_code = 'TEC' AND r.resource_id_key IN"
        " (SELECT ppr.resource_id_key FROM std_pps_person_reference ppr JOIN std_pps p ON p.pps_key = ppr.pps_key)"
        " ORDER BY v", ()),
    # Report 27, HIS orders vs RIS: rooms as utils/his_ris.py names them, and what the HIS writes
    'his_rooms': (27,
        "SELECT DISTINCT COALESCE(NULLIF(BTRIM(m.station_name), ''), UPPER(BTRIM(m.aetitle))) AS v"
        " FROM aetitle_modality_map m WHERE m.ris_modality_key IS NOT NULL AND COALESCE(m.active, TRUE)"
        " AND (m.site_id = rayd_served_site_id() OR rayd_served_site_id() IS NULL) ORDER BY v",
        ('Room not decided', 'No room in the RIS lookup')),
    'his_locations': (27,
        "SELECT DISTINCT BTRIM(h.patient_location) AS v FROM public.hl7_orders h"
        " WHERE BTRIM(h.patient_location, ' ^') <> '' ORDER BY v", (_NOT_RECORDED,)),
    'his_classes': (27,
        "SELECT DISTINCT BTRIM(h.patient_class) AS v FROM public.hl7_orders h"
        " WHERE BTRIM(h.patient_class, ' ^') <> '' ORDER BY v", (_NOT_RECORDED,)),
}


def get_extra_options(db, keys) -> dict:
    """{key: [values]} for the names of EXTRA_OPTIONS in keys; a name it does not know is left
    out. Each is cached on its own for half an hour, per site and per "Former staff" setting."""
    from sqlalchemy import text
    out = {}
    for name in keys:
        if name not in EXTRA_OPTIONS:
            continue
        values = cache_get(f'options-{name}', {})
        if values is None:
            _report, sql, tail = EXTRA_OPTIONS[name]
            try:
                found = [r[0] for r in db.session.execute(text(sql)) if r[0]]
                values = found + [v for v in tail if v not in found]
                cache_put(f'options-{name}', {}, values, ttl=_EXTRA_TTL)
            except Exception:
                logger.exception("filter_options[%s] failed", name)
                db.session.rollback()
                values = []
        out[name] = values
    return out


# Room name: the RIS's name of the device's room (the RIS row of its room code), else its own
# room name without a workstation suffix ("CT Room - 750 HD (GE) · AWS"), else its AE title.
_ROOMS_SQL = """
SELECT label, ARRAY_AGG(ae ORDER BY ae) FROM (
    SELECT DISTINCT TRIM(m.aetitle) AS ae,
           COALESCE((SELECT NULLIF(BTRIM(r.room_name), '') FROM aetitle_modality_map r
                      WHERE r.room_code = m.room_code AND r.ris_modality_key IS NOT NULL
                        AND r.site_id IS NOT DISTINCT FROM m.site_id
                        AND NULLIF(BTRIM(r.room_name), '') IS NOT NULL
                      ORDER BY r.id LIMIT 1),
                    NULLIF(BTRIM(split_part(m.room_name, ' · ', 1)), ''),
                    TRIM(m.aetitle)) AS label
    FROM aetitle_modality_map m
    JOIN (SELECT DISTINCT UPPER(TRIM(storing_ae)) AS k FROM etl_didb_studies
          WHERE storing_ae IS NOT NULL AND TRIM(storing_ae) != '') s ON s.k = UPPER(TRIM(m.aetitle))
    WHERE m.site_id = rayd_served_site_id()
    UNION
    SELECT DISTINCT TRIM(storing_ae), TRIM(storing_ae) FROM etl_didb_studies
    WHERE storing_ae IS NOT NULL AND TRIM(storing_ae) != '' AND rayd_served_site_id() IS NULL
) x
GROUP BY label
"""
