"""
routes/report_25.py
-------------------
Report 25 — Device & Radiologist Performance Dashboard.

Covers: AE-station utilisation matrix and radiologist RVU/TAT performance cards.

The heavy data-fetch (get_gold_standard_data) runs synchronously and is
cached for 5 minutes (report_cache).

The Technicians tab (HL7-order-based technician compliance monitoring, its
background /report/25/bg endpoint, the flag-acknowledgement API, and the
"Daily Technician TAT" live-status panel) was removed 2026-07-31 (operator
instruction) -- it depended on hl7_orders.scheduled_datetime, which is empty
because the R2I HL7 ORM feed isn't flowing yet, so the tab only ever showed
empty states. See git history if that feed goes live and this needs rebuilding.

Register in registry.py:
    import routes.report_25
"""
import json
import logging
import pandas as pd
import io
from datetime import date
from datetime import datetime
from flask import Blueprint, render_template, request, send_file, url_for, jsonify, abort
from flask_login import login_required, current_user
from sqlalchemy import text
from db import db, get_report_start_date
from routes.report_cache import cache_get, cache_put
from utils.site_db import served_site_id   # the site this database serves (item 13a)
from utils.report_filters import (panel_filters, rh_device_sql, sidebar_filters as _sidebar_filters,
                                  picked, picked_sql, er_study_sql)
from utils.radiologist_resolve import rad_alias_join_sql, rad_display_sql
from utils.pacs_roles import role_lookup_cte as _role_lookup_cte, role_precedence as _role_precedence
from utils.ae_display import ae_display_sql
from utils.staff_status import FORMER, left_logins_sql, login_sql
from utils.sticky_notes import person_name
from utils.etl_freshness import stale_feeds

# etl_job_log job names this page's numbers actually come from, mapped to what a reader
# should be told is out of date. Phases 16/17/18 are in here deliberately: those are the
# ones that silently stopped running on LAUMC (RAYD_ETL_PHASES ended at 15), leaving
# whole tabs quoting August data in late September with nothing on screen to say so.
_REPORT_25_FEEDS = {
    "STUDIES_ETL":                   "PACS studies (all tabs)",
    "ORDERS_ETL":                    "Orders",
    "RIS_PPS_ETL":                   "RIS performed-procedure steps (utilization, peak hours)",
    "RIS_WORKLIST_EXAM_DONE_ETL":    "RIS exam-done times (RIS TAT anchor)",
    "RIS_WORKLIST_ARRIVALS_ETL":     "RIS patient arrivals",
    "RIS_WORKLIST_SCHEDULED_ETL":    "RIS scheduled times",
    "PACS_USER_GROUPS_ETL":          "PACS reader groups (RES/RAD badges)",
    "SCHEDULE_TEMPLATE_DEVICE_LINK": "Device opening hours (capacity, after-hours split)",
}
from utils import tat_sla

logger = logging.getLogger("report_25")

report_25_bp = Blueprint("report_25", __name__)

# Assignment-discrepancy drill-down: rows shown per (modality, conflict) group.
# Operator instruction 2026-09-18 — no endless scrolling lists. The true total is
# reported alongside the sample, so a capped list never understates the finding.
_CONFLICT_SAMPLE_LIMIT = 25

# Care-team display order: the sequence the patient actually encounters these roles,
# so the list reads as a pathway rather than an alphabetical dump. Codes are
# std_resources_ris.role_code (migration 0085). Any role not listed still renders,
# appended alphabetically — an unmapped role must never be silently dropped.
_CARE_TEAM_ORDER = ['REC', 'CLERK', 'NUR', 'TEC', 'RES', 'RAD', 'ATT', 'VRAD',
                    'TRA', 'DOC', 'CON', 'SPEC', 'CARD', 'PHYS', 'RADAD', 'RISAdmin']

# The RIS roles of a reader, which the patient journey relabels from the PACS groups and the
# overrides (utils/pacs_roles.py): the RIS gives most residents a RAD key (2026-12-15).
READING_CODES = frozenset({'RES', 'RAD', 'ATT', 'VRAD'})
READING_LABEL = {'RES': 'Resident', 'RAD': 'Radiologist'}


def _login_key(ident):
    """A PACS login or RIS resource_id ('first.last@domain', 'first.last@domain_123') as
    utils/pacs_roles keys it: upper case, without @domain; None when empty."""
    login = (str(ident).strip().split('@')[0].upper() if ident else '')
    return login or None

def _load_shift_config():
    defaults = {'morning_start': 7, 'morning_end': 15,
                'afternoon_start': 15, 'afternoon_end': 23,
                'night_start': 23, 'night_end': 7}
    try:
        rows = db.session.execute(text(
            "SELECT key, value FROM settings WHERE key LIKE 'shift_%'"
        )).fetchall()
    except Exception:
        db.session.rollback()
        logger.exception("Report 25: shift settings could not be read; default hours used")
        return defaults
    for key, val in rows:
        k = key.replace('shift_', '', 1)
        if k not in defaults:
            continue
        hour = _shift_hour(val)
        if hour is None:
            logger.warning("Report 25: settings %s = %r is not an hour 0-23; default %s used",
                           key, val, defaults[k])
        else:
            defaults[k] = hour
    return defaults


def _shift_hour(value):
    """An hour 0-23, or None."""
    try:
        hour = int(str(value).strip())
    except (TypeError, ValueError):
        return None
    return hour if 0 <= hour <= 23 else None


# _sidebar_filters (date/class/modality/AE/location + RH site scope) now lives in
# utils/report_filters.py, imported above -- shared with routes/report_36.py so both
# report modules stay in sync on what "follow the report's left filters" means.



# The "TAT: PACS vs RIS" tab (its PACS insert_time and RIS exam done queries) was removed
# 2026-11-23 (item 14c): Report 36's TAT comparison tab shows those clocks, ending at the
# approval in the PACS audit trail.


def get_gold_standard_data(form_data):
    """
    Main data-fetch for Report 25.  Runs the SQL template from the DB,
    applies active filters, and computes all KPI structures returned to
    the template and the background endpoint.

    Returns a 3-tuple: (data_dict | None, start_date_str, end_date_str).
    Returns (None, start, end) when the query produces no rows, so callers
    can render an appropriate empty state.
    """
    # Cache hit check — skip full DB scan for identical re-runs within 5 min
    cached = cache_get(25, form_data)
    if cached is not None:
        return cached

    go_live = get_report_start_date()
    start = form_data.get("start_date") or (go_live.strftime("%Y-%m-%d") if go_live else "2024-01-01")
    end = form_data.get("end_date") or date.today().strftime("%Y-%m-%d")
    
    params = {"start": start, "end": end}
    where_clauses = ["study_date BETWEEN :start AND :end", "COALESCE(modality, '') NOT IN ('SR', 'OT', 'BMD')"]

    # Every pick is normalised in SQL the way its column is (utils.report_filters.picked_sql),
    # so a value stored in another case or with a trailing space still matches (meeting of
    # 2026-11-13: a filter must never show 0 for a value its dropdown offers).
    if form_data.get("class_enabled") == "on" and picked(form_data, "patient_class"):
        where_clauses.append(f"UPPER(TRIM(patient_class)) IN {picked_sql('classes')}")
        params["classes"] = picked(form_data, "patient_class")

    if form_data.get("mod_enabled") == "on" and picked(form_data, "modality"):
        where_clauses.append(f"UPPER(TRIM(modality)) IN {picked_sql('modalities')}")
        params["modalities"] = picked(form_data, "modality")

    # The template's aetitle is UPPER(TRIM(storing_ae)); the pick is normalised the same
    # way in SQL, so an AE stored in lower case no longer gives 0 (meeting 2026-11-13).
    if form_data.get("ae_enabled") == "on" and picked(form_data, "aetitle"):
        where_clauses.append(f"aetitle IN {picked_sql('aetitles')}")
        params["aetitles"] = picked(form_data, "aetitle")

    if form_data.get("loc_enabled") == "on" and picked(form_data, "patient_location"):
        where_clauses.append(f"UPPER(TRIM(patient_location)) IN {picked_sql('locations')}")
        params["locations"] = picked(form_data, "patient_location")

    # LAUMC site rule (operator instruction, 2026-07-26): reports show RH (main site) only,
    # SJH (satellite) excluded, for now. etl_didb_studies.site_id is never actually populated
    # (the enrichment pass was designed — migration 0051 — but never built), and raw PACS
    # SITE_ID has a known mislabeling bug (SJH mammo shows as RH — see 0051's comment), so this
    # resolves site via the device instead: storing_ae -> aetitle_modality_map.site_id, which
    # IS populated (RIS-authoritative, via ORG_STRUCTURE_KEY -> site_org_map, Phase 10).
    # served_site_id() = the site this database serves (RH; SJH in SJH's own database, item
    # 13a). Resolves to None (filter
    # skipped, not applied) on a non-LAUMC/single-site install rather than zeroing every report.
    rh_site_id = served_site_id()
    if rh_site_id is not None:
        params["rh_site_id"] = rh_site_id
        where_clauses.append(
            "aetitle IN (SELECT UPPER(TRIM(aetitle)) FROM aetitle_modality_map WHERE site_id = :rh_site_id)"
        )

    # Report 36 asks for its workload tab without ER studies (item 2D, 2026-12-07); the key is
    # set by routes/report_36._gold only, never by Report 25's own panel.
    exclude_er = form_data.get("exclude_er") == "1"
    if exclude_er:
        # sub. = the template's columns (it gives study_db_uid since migration 0190)
        where_clauses.append(f"NOT {er_study_sql('sub.')}")

    # Build secondary filter fragments for raw SQL queries against etl_didb_studies (prefix "s.")
    # aetitle_modality_map is joined whenever a modality filter OR the site rule needs it —
    # every _sec_filters consumer below must therefore use the join unconditionally once either
    # is active (mirrors _sec_needs_mod_join's existing per-query conditional-join pattern).
    _sec_filters = ""
    if "classes" in params:
        _sec_filters += f" AND UPPER(TRIM(s.patient_class)) IN {picked_sql('classes')}"
    if "modalities" in params:
        _sec_filters += f" AND UPPER(TRIM(m.modality)) IN {picked_sql('modalities')}"
    if "aetitles" in params:
        _sec_filters += f" AND UPPER(TRIM(s.storing_ae)) IN {picked_sql('aetitles')}"
    if "locations" in params:
        _sec_filters += f" AND UPPER(TRIM(s.patient_location)) IN {picked_sql('locations')}"
    if rh_site_id is not None:
        _sec_filters += " AND m.site_id = :rh_site_id"
    if exclude_er:
        _sec_filters += f" AND NOT {er_study_sql('s.')}"
    # Whether secondary queries need the modality JOIN
    _sec_needs_mod_join = "modalities" in params or rh_site_id is not None

    # 2. Fetch SQL Template
    template_res = db.session.execute(text("SELECT report_sql_query FROM report_template WHERE report_id = 25")).fetchone()
    if not template_res:
        return None, start, end

    # 3. Execute Query
    sql_exec = f"SELECT * FROM ({template_res[0]}) as sub WHERE {' AND '.join(where_clauses)}"
    df = pd.DataFrame(db.session.execute(text(sql_exec), params).mappings().all())
    
    if df.empty:
        logger.warning("Report 25 query returned 0 rows (start=%s end=%s)", start, end)
        return None, start, end

    # 4. Defensive Data Cleaning
    # backward compat: old template still emits a single 'rvu' column (verified
    # against report_template.report_id=25 directly — as of this fix the live
    # query still returns COALESCE(pm.rvu_value, 1.0) AS rvu, no clinical_rvu/
    # technical_rvu split; procedure_duration_map has no such columns either —
    # migrations/0045_split_rvu.sql has not been applied on this DB). This MUST
    # run before the generic column-default loop below: that loop's "column
    # missing from query result" branch used to run first and permanently stomp
    # clinical_rvu/technical_rvu with a flat 1.0 for every row (since the query
    # never emits those names), which made this shim's own guard
    # ('clinical_rvu' not in df.columns) always false — i.e. the shim could
    # never fire and every RVU-derived figure (matrix_rows/rad_cards/summary)
    # silently degraded into a row count instead of real RVU. Do the split
    # first so real per-study RVU values propagate everywhere downstream.
    if 'rvu' in df.columns and 'clinical_rvu' not in df.columns:
        df['clinical_rvu']  = pd.to_numeric(df['rvu'], errors='coerce').fillna(1.0)
        df['technical_rvu'] = df['clinical_rvu']

    for col in ['total_tat_min', 'proc_duration', 'clinical_rvu', 'technical_rvu']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(1.0 if col.endswith('_rvu') else 0)
        else:
            logger.warning("Report 25: expected column '%s' missing from query result — defaulting", col)
            df[col] = 1.0 if col.endswith('_rvu') else 0.0
    
    df['study_date_dt'] = pd.to_datetime(df['study_date'], errors='coerce') if 'study_date' in df.columns else pd.to_datetime(date.today())

    # --- Metrics Generation ---
    matrix_rows = []
    high_stress = 0
    under_utilized = 0
    total_active_mins = df.loc[df['proc_duration'] > 0, 'proc_duration'].sum()

    # aetitle -> resolved RIS room name, read straight from aetitle_modality_map rather
    # than from the stored template's own aetitle_display column.
    #
    # Two reasons not to trust that column here. It resolves station_name only, so a
    # room named by hand on the mapping tab (room_name) or overridden on the floor plan
    # (display_aetitle) never showed up -- readers saw raw AE titles across every tab.
    # And it only exists at all if migration 0110's guarded UPDATE actually fired; on an
    # install whose report_template was hand-tuned it silently never applied, leaving
    # this map empty and every label falling back to the AE title with no clue why.
    # Querying the mapping table directly is authoritative on both counts and costs one
    # scan of a table with tens of rows.
    #
    # df['aetitle'] is UPPER(TRIM(storing_ae)) (see migration 0110), so key the map the
    # same way or nothing matches.
    ae_display_map = {}
    try:
        ae_display_map = {
            r['ae']: r['label']
            for r in db.session.execute(text(f"""
                SELECT UPPER(BTRIM(m.aetitle)) AS ae,
                       {ae_display_sql('m', 'UPPER(BTRIM(m.aetitle))')} AS label
                FROM aetitle_modality_map m
                WHERE m.aetitle IS NOT NULL AND BTRIM(m.aetitle) != ''
            """)).mappings()
        }
    except Exception:
        logger.exception("Failed to load AE display labels")
        db.session.rollback()

    # Overwrite the template-sourced column from the same map so everything reading the
    # dataframe directly (outlier_studies, CSV export) gets the corrected label too,
    # instead of only the call sites that go through ae_display_map.
    if ae_display_map and 'aetitle' in df.columns:
        df['aetitle_display'] = df['aetitle'].map(lambda a: ae_display_map.get(a, a))

    # Initialised before the branch below so the opening-hours split further down can
    # read them unconditionally — it degrades to minutes-without-percentages when there
    # is no schedule, rather than raising NameError into its own except block.
    schedule_lookup: dict = {}
    weekday_counts: dict = {}

    if 'aetitle' in df.columns:
        date_range = pd.date_range(start, end)
        weekday_counts = date_range.dayofweek.value_counts().to_dict()
        
        sched_q = db.session.execute(text("""
            SELECT
                UPPER(TRIM(ws.aetitle)) AS ae,
                ws.day_of_week,
                COALESCE(m.daily_capacity_minutes, ws.std_opening_minutes, 480) AS std_opening_minutes
            FROM device_weekly_schedule ws
            LEFT JOIN aetitle_modality_map m
                ON UPPER(TRIM(ws.aetitle)) = UPPER(TRIM(m.aetitle))
        """)).mappings().all()
        schedule_lookup = {(s['ae'], int(s['day_of_week'])): s['std_opening_minutes'] for s in sched_q}

        # Actual (measured) per-device minutes from std_pps (RIS Performed Procedure
        # Step — start_datetime/end_datetime), where available. Falls back to the
        # procedure_duration_map ESTIMATE per-cell when a given AE/weekday has no PPS
        # actuals in range (e.g. non-RIS sites, or dates before the PPS feed started).
        actual_lookup = {}
        try:
            pps_rows = db.session.execute(text(f"""
                SELECT
                    UPPER(TRIM(pps.performing_ae_title)) AS ae,
                    pps.start_datetime,
                    EXTRACT(EPOCH FROM (pps.end_datetime - pps.start_datetime)) / 60 AS mins
                FROM std_pps pps
                JOIN etl_didb_studies s ON s.study_db_uid = pps.study_db_uid
                {"LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))" if _sec_needs_mod_join else ""}
                WHERE pps.start_datetime BETWEEN :start AND :end
                  AND pps.end_datetime IS NOT NULL
                  AND pps.end_datetime > pps.start_datetime
                  AND pps.performing_ae_title IS NOT NULL
                  AND COALESCE({"m.modality, " if _sec_needs_mod_join else ""}s.study_modality, '') NOT IN ('SR', 'BMD')
                  {_sec_filters}
            """), params).mappings().all()
            if pps_rows:
                pps_df = pd.DataFrame(pps_rows)
                pps_df['mins'] = pd.to_numeric(pps_df['mins'], errors='coerce').fillna(0)
                pps_df['weekday'] = pd.to_datetime(pps_df['start_datetime']).dt.weekday
                actual_lookup = pps_df.groupby(['ae', 'weekday'])['mins'].sum().to_dict()
        except Exception:
            logger.exception("Failed to load std_pps actuals for utilization matrix")
            db.session.rollback()

        for ae in sorted(df['aetitle'].unique()):
            ae_upper = str(ae).upper().strip()
            ae_df = df[df['aetitle'] == ae]
            ae_total_load = 0
            ae_total_cap = 0
            days_util = []

            for i in range(7):
                pps_mins = actual_lookup.get((ae_upper, i))
                if pps_mins is not None:
                    day_load = pps_mins
                else:
                    day_load = ae_df[ae_df['study_date_dt'].dt.weekday == i]['proc_duration'].sum()
                opening_mins = schedule_lookup.get((ae_upper, i), 0)
                occ = weekday_counts.get(i, 0)
                total_cap = opening_mins * occ
                
                util = round((day_load / total_cap) * 100, 1) if total_cap > 0 else 0
                days_util.append({"pct": util, "mins": int(day_load)})
                ae_total_load += day_load
                ae_total_cap += total_cap

            ae_avg = round((ae_total_load / ae_total_cap * 100), 1) if ae_total_cap > 0 else 0
            # >85% utilisation → device is overloaded (standard capacity-management threshold)
            # <30% utilisation → device is underutilised (less than a third of booked capacity used)
            if ae_avg > 85:
                high_stress += 1
            elif 0 < ae_avg < 30:
                under_utilized += 1

            matrix_rows.append({
                "ae": ae, "ae_display": ae_display_map.get(ae, ae),
                "days": days_util, "avg": ae_avg,
                # Both revenue streams per device (operator request 2026-09-18).
                # technical = facility/device revenue, clinical = the physician
                # revenue generated by reading that device's studies. Never summed
                # into one figure — that double-counts the same money.
                "clinical_rvu":  round(ae_df['clinical_rvu'].sum(), 1),
                "technical_rvu": round(ae_df['technical_rvu'].sum(), 1),
                # Kept as an alias of technical: the efficiency/scatter charts in
                # report_25.html key off `total_rvu`, and a device's utilisation is
                # a technical-RVU story.
                "total_rvu": round(ae_df['technical_rvu'].sum(), 1),
                "total_cap": ae_total_cap,
            })

    # ── Opening-hours vs after-hours utilisation, per modality ───────────────
    # Operator request 2026-09-18. Two deliberate choices, both operator-decided:
    #
    #  1. An exam is classified by its START time. An exam running 16:50-18:10 on a
    #     device closing at 18:00 counts entirely as in-hours. Simpler than splitting
    #     the minutes at the boundary; the trade-off is that a long exam starting just
    #     before closing is fully attributed to opening hours.
    #  2. The after-hours figure is a percentage of the CLOSED window —
    #     outside_minutes / ((1440 - opening_minutes) * occurrences) — not a share of
    #     the modality's workload. The denominator is mostly overnight, so expect small
    #     percentages; a modality reading 2% after-hours is doing real volume.
    #
    # Only std_pps (RIS Performed Procedure Step) carries a real exam start time. The
    # proc_duration fallback used elsewhere in this function is a per-procedure ESTIMATE
    # with no time of day, so it cannot be classified at all — devices with no PPS
    # coverage are reported as unclassified rather than silently counted as in-hours.
    # AE -> modality, by the dominant modality actually seen on that device in range.
    # Hoisted above the three panels below because all of them key off it, and burying
    # it inside one panel's try block would let that panel's failure silently take the
    # other two down with a NameError.
    ae_modality = {}
    if 'aetitle' in df.columns and 'modality' in df.columns:
        for ae_val, sub in df.groupby('aetitle'):
            mode_mod = sub['modality'].mode()
            ae_modality[str(ae_val).upper().strip()] = (
                mode_mod.iloc[0] if len(mode_mod) else 'Unknown'
            )

    hours_split = []
    hours_unclassified_aes = 0
    try:
        hs_rows = db.session.execute(text(f"""
            WITH exams AS (
                SELECT UPPER(TRIM(pps.performing_ae_title))        AS ae,
                       COALESCE({"m.modality, " if _sec_needs_mod_join else ""}s.study_modality, 'Unknown') AS modality,
                       pps.start_datetime,
                       EXTRACT(EPOCH FROM (pps.end_datetime - pps.start_datetime)) / 60 AS mins
                FROM std_pps pps
                JOIN etl_didb_studies s ON s.study_db_uid = pps.study_db_uid
                {"LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))" if _sec_needs_mod_join else ""}
                WHERE pps.start_datetime BETWEEN :start AND :end
                  AND pps.end_datetime IS NOT NULL
                  AND pps.end_datetime > pps.start_datetime
                  AND pps.performing_ae_title IS NOT NULL
                  AND COALESCE({"m.modality, " if _sec_needs_mod_join else ""}s.study_modality, '') NOT IN ('SR', 'BMD')
                  {_sec_filters}
            ),
            classified AS (
                SELECT e.modality,
                       e.mins,
                       EXISTS (
                           SELECT 1
                           FROM std_device_weekly_windows w
                           WHERE w.aetitle     = e.ae
                             AND w.day_of_week = EXTRACT(ISODOW FROM e.start_datetime)::INT - 1
                             AND w.is_available
                             AND e.start_datetime::time >= w.from_time
                             AND e.start_datetime::time <  w.to_time
                       ) AS in_hours
                FROM exams e
            )
            SELECT modality,
                   SUM(CASE WHEN in_hours THEN mins ELSE 0 END)     AS inside_mins,
                   SUM(CASE WHEN in_hours THEN 0 ELSE mins END)     AS outside_mins,
                   COUNT(*) FILTER (WHERE NOT in_hours)             AS outside_exams,
                   COUNT(*)                                        AS total_exams
            FROM classified
            GROUP BY modality
        """), params).mappings().all()

        # Denominators come from the same schedule_lookup the matrix above uses, so the
        # in-hours percentage here and the matrix's Avg Util cannot drift apart.
        # Each AE contributes opening_mins*occ to its modality's open capacity and
        # (1440-opening_mins)*occ to its closed capacity.
        open_cap, closed_cap = {}, {}
        for ae_upper, mod in ae_modality.items():
            has_schedule = False
            for i in range(7):
                opening_mins = schedule_lookup.get((ae_upper, i), 0)
                occ = weekday_counts.get(i, 0)
                if not occ:
                    continue
                if opening_mins:
                    has_schedule = True
                open_cap[mod]   = open_cap.get(mod, 0) + opening_mins * occ
                closed_cap[mod] = closed_cap.get(mod, 0) + (1440 - opening_mins) * occ
            if not has_schedule:
                hours_unclassified_aes += 1

        for r in hs_rows:
            mod  = r['modality'] or 'Unknown'
            ins  = float(r['inside_mins']  or 0)
            outs = float(r['outside_mins'] or 0)
            oc   = open_cap.get(mod, 0)
            cc   = closed_cap.get(mod, 0)
            hours_split.append({
                "modality":       mod,
                "inside_mins":    int(round(ins)),
                "outside_mins":   int(round(outs)),
                "outside_exams":  int(r['outside_exams'] or 0),
                "total_exams":    int(r['total_exams'] or 0),
                # None, not 0 — "no schedule for this modality" must not render as
                # "0% utilised", which would read as an idle device.
                "inside_util":    round(ins / oc * 100, 1) if oc > 0 else None,
                "outside_util":   round(outs / cc * 100, 1) if cc > 0 else None,
            })
        hours_split.sort(key=lambda r: r['outside_mins'], reverse=True)
    except Exception:
        logger.exception("Failed to build opening-hours utilisation split")
        db.session.rollback()

    # ── 24h usage heatmap + assignment discrepancies, per modality ───────────
    # Operator request 2026-09-18. Two panels off one idea: everything else in this
    # report aggregates by weekday across the whole period, so nothing shows WHEN in
    # the day a device is actually used, or whether that matches what its schedule
    # reserved the time for.
    #
    # Both need a real exam start time, so both are std_pps-only for the same reason
    # the in-hours split is (proc_duration is a per-procedure estimate with no time of
    # day). Devices without PPS coverage are absent, not zero.
    hours_heatmap, hours_conflicts = {}, []
    try:
        hm_rows = db.session.execute(text(f"""
            SELECT COALESCE({"m.modality, " if _sec_needs_mod_join else ""}s.study_modality, 'Unknown') AS modality,
                   EXTRACT(ISODOW FROM pps.start_datetime)::INT - 1 AS dow,
                   EXTRACT(HOUR  FROM pps.start_datetime)::INT      AS hr,
                   SUM(EXTRACT(EPOCH FROM (pps.end_datetime - pps.start_datetime)) / 60) AS mins,
                   COUNT(*) AS exams
            FROM std_pps pps
            JOIN etl_didb_studies s ON s.study_db_uid = pps.study_db_uid
            {"LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))" if _sec_needs_mod_join else ""}
            WHERE pps.start_datetime BETWEEN :start AND :end
              AND pps.end_datetime IS NOT NULL
              AND pps.end_datetime > pps.start_datetime
              AND pps.performing_ae_title IS NOT NULL
              AND COALESCE({"m.modality, " if _sec_needs_mod_join else ""}s.study_modality, '') NOT IN ('SR', 'BMD')
              {_sec_filters}
            GROUP BY 1, 2, 3
        """), params).mappings().all()

        # Which (modality, weekday, hour) cells are open: a modality's devices can run
        # different schedules, so an hour counts as open when ANY device of that
        # modality has an available window overlapping it. Overlap, not containment —
        # a window of 08:30-17:00 leaves hour 8 genuinely half-open, and calling it
        # closed would flag every 08:45 exam as after-hours.
        win_rows = db.session.execute(text("""
            SELECT UPPER(TRIM(aetitle)) AS ae, day_of_week, from_time, to_time, is_available
            FROM std_device_weekly_windows
        """)).mappings().all()

        open_cells = {}
        for w in win_rows:
            if not w['is_available']:
                continue
            mod = ae_modality.get(w['ae'])
            if not mod:
                continue
            start_h = w['from_time'].hour
            # An exclusive end exactly on the hour (17:00) must not light up hour 17.
            end_h = w['to_time'].hour if (w['to_time'].minute or w['to_time'].second) else w['to_time'].hour - 1
            for h in range(start_h, min(end_h, 23) + 1):
                open_cells.setdefault(mod, set()).add((int(w['day_of_week']), h))

        by_mod = {}
        for r in hm_rows:
            mod = r['modality'] or 'Unknown'
            by_mod.setdefault(mod, []).append(r)

        for mod, rows in by_mod.items():
            cells = []
            for r in rows:
                dow, hr = int(r['dow']), int(r['hr'])
                cells.append({
                    "dow":  dow,
                    "hr":   hr,
                    "mins": int(round(float(r['mins'] or 0))),
                    "exams": int(r['exams'] or 0),
                    # None where no schedule exists for this modality at all — the
                    # template renders that differently from a known-closed cell, so
                    # "we don't know the hours" never masquerades as "out of hours".
                    "open": ((dow, hr) in open_cells[mod]) if mod in open_cells else None,
                })
            hours_heatmap[mod] = {
                "cells":        cells,
                "max_mins":     max((c['mins'] for c in cells), default=0),
                "has_schedule": mod in open_cells,
            }
    except Exception:
        logger.exception("Failed to build 24h usage heatmap")
        db.session.rollback()

    # Assignment discrepancies — an exam whose patient class contradicts what the
    # schedule reserved that slot for. Conflict labels are driven by the window's
    # availability_indicator_key (migration 0114) resolved through
    # std_availability_indicators, NOT by hardcoded time ranges.
    #
    # The docs disagree on which indicator keys actually occur on schedule items
    # (LAUMC_RIS_TABLES.md observed only 1/2/8/2100; migration 0108 describes a real
    # key-4 Reserved-for-IP block), so the CASE below degrades both ways: a rule for a
    # key that never appears simply matches nothing, and any other non-available key
    # still surfaces generically instead of being dropped.
    #
    # Capped at _CONFLICT_SAMPLE_LIMIT rows per group with the true total alongside
    # (operator: no endless scrolling lists) — ROW_NUMBER and COUNT in one pass, so
    # the cap costs nothing and the count is never a lie about how many were found.
    try:
        cf_rows = db.session.execute(text(f"""
            WITH exams AS (
                -- `ae` stays the raw AE title: std_device_weekly_windows.aetitle is
                -- matched against it below. `ae_display` is the label carried alongside
                -- purely for the drill-down table, resolved off a join of its own (amd)
                -- since the modality join above is conditional and keyed on storing_ae,
                -- not on the performing AE this panel groups by.
                SELECT UPPER(TRIM(pps.performing_ae_title)) AS ae,
                       {ae_display_sql('amd', 'UPPER(TRIM(pps.performing_ae_title))')} AS ae_display,
                       COALESCE({"m.modality, " if _sec_needs_mod_join else ""}s.study_modality, 'Unknown') AS modality,
                       pps.start_datetime,
                       s.accession_number,
                       CASE
                           WHEN s.patient_location = 'ER' THEN 'ER'
                           WHEN s.patient_class    = 'I'  THEN 'Inpatient'
                           WHEN s.patient_class    = 'O'  THEN 'Outpatient'
                           ELSE 'Other'
                       END AS patient_class
                FROM std_pps pps
                JOIN etl_didb_studies s ON s.study_db_uid = pps.study_db_uid
                LEFT JOIN aetitle_modality_map amd
                    ON UPPER(TRIM(amd.aetitle)) = UPPER(TRIM(pps.performing_ae_title))
                {"LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))" if _sec_needs_mod_join else ""}
                WHERE pps.start_datetime BETWEEN :start AND :end
                  AND pps.end_datetime IS NOT NULL
                  AND pps.end_datetime > pps.start_datetime
                  AND pps.performing_ae_title IS NOT NULL
                  AND COALESCE({"m.modality, " if _sec_needs_mod_join else ""}s.study_modality, '') NOT IN ('SR', 'BMD')
                  {_sec_filters}
            ),
            matched AS (
                SELECT e.*, w.availability_indicator_key AS ind_key,
                       COALESCE(ai.description, ai.code, 'Indicator ' || w.availability_indicator_key) AS window_reason
                FROM exams e
                JOIN LATERAL (
                    SELECT w.availability_indicator_key
                    FROM std_device_weekly_windows w
                    WHERE w.aetitle     = e.ae
                      AND w.day_of_week = EXTRACT(ISODOW FROM e.start_datetime)::INT - 1
                      AND e.start_datetime::time >= w.from_time
                      AND e.start_datetime::time <  w.to_time
                    LIMIT 1
                ) w ON TRUE
                LEFT JOIN std_availability_indicators ai
                       ON ai.availability_indicator_key = w.availability_indicator_key
            ),
            flagged AS (
                SELECT m.*,
                       CASE
                           WHEN m.ind_key = 4    AND m.patient_class <> 'Inpatient'
                                THEN 'Non-inpatient in IP-reserved time'
                           WHEN m.ind_key = 8    AND m.patient_class <> 'ER'
                                THEN 'Non-ER in ED-reserved time'
                           -- Reached only when the two rules above did NOT fire, i.e.
                           -- the right patient class for that reservation. Must short
                           -- circuit to NULL here or the generic catch-all below flags
                           -- every correctly-assigned inpatient and ER case as a
                           -- discrepancy — which is the opposite of the finding.
                           WHEN m.ind_key IN (4, 8) THEN NULL
                           WHEN m.ind_key = 2322 THEN 'Scanned during Maintenance'
                           WHEN m.ind_key = 2040 THEN 'Scanned on a Holiday slot'
                           WHEN m.ind_key IN (2, 2100) THEN 'Scanned while Closed/Unavailable'
                           WHEN m.ind_key IS NOT NULL AND m.ind_key <> 1
                                THEN 'Scanned during: ' || m.window_reason
                           ELSE NULL
                       END AS conflict
                FROM matched m
            )
            SELECT modality, conflict, window_reason, patient_class,
                   start_datetime, ae, ae_display, accession_number, total_exams
            FROM (
                SELECT f.*,
                       ROW_NUMBER() OVER (PARTITION BY f.modality, f.conflict
                                          ORDER BY f.start_datetime DESC) AS rn,
                       COUNT(*)     OVER (PARTITION BY f.modality, f.conflict) AS total_exams
                FROM flagged f
                WHERE f.conflict IS NOT NULL
            ) ranked
            WHERE rn <= :cap
            ORDER BY total_exams DESC, modality, conflict, start_datetime DESC
        """), {**params, "cap": _CONFLICT_SAMPLE_LIMIT}).mappings().all()

        grouped = {}
        for r in cf_rows:
            key = (r['modality'], r['conflict'])
            g = grouped.setdefault(key, {
                "modality":     r['modality'],
                "conflict":     r['conflict'],
                "total":        int(r['total_exams'] or 0),
                "window_reason": r['window_reason'],
                "samples":      [],
            })
            g['samples'].append({
                "when":          r['start_datetime'].strftime('%Y-%m-%d %H:%M') if r['start_datetime'] else '',
                "ae":            r['ae'],
                "ae_display":    r['ae_display'],
                "patient_class": r['patient_class'],
                "accession":     r['accession_number'],
            })
        hours_conflicts = sorted(grouped.values(), key=lambda g: g['total'], reverse=True)
    except Exception:
        logger.exception("Failed to build assignment-discrepancy panel")
        db.session.rollback()

    # TAT percentiles for the whole dataset
    tat_vals_all = df[df['total_tat_min'] > 0]['total_tat_min'] if 'total_tat_min' in df.columns else pd.Series([], dtype=float)
    tat_median = round(float(tat_vals_all.median()), 1) if len(tat_vals_all) > 0 else 0.0
    tat_p25    = round(float(tat_vals_all.quantile(0.25)), 1) if len(tat_vals_all) > 0 else 0.0
    tat_p75    = round(float(tat_vals_all.quantile(0.75)), 1) if len(tat_vals_all) > 0 else 0.0

    # Apply physician alias mapping so migrated name variants collapse to canonical
    try:
        from utils.physician_aliases import get_alias_dict as _get_aliases
        _alias_dict = _get_aliases()
        if _alias_dict and 'reading_radiologist' in df.columns:
            df['reading_radiologist'] = df['reading_radiologist'].map(
                lambda x: _alias_dict.get(x, x) if x else x
            )
    except Exception:
        pass

    # TAT reporting targets per patient class (operator instruction, 2026-09-19):
    # 24h inpatient / 24h urgent / 48h outpatient, configurable via the
    # 'rad_tat_sla_hours:<BUCKET>' settings rows (migration 0121). Shared with
    # the split reports (31/32/33) through utils/tat_sla.py so this legacy page
    # and its successors never disagree about who breached. Classified once and
    # the targets read once — rad_cards loops per radiologist below.
    _sla_targets = tat_sla.get_sla_minutes()
    try:
        df['sla_bucket'] = tat_sla.classify_series(
            df, class_col='patient_class', location_col='patient_location'
        )
    except Exception:
        logger.exception("Failed to classify studies into TAT SLA buckets")
        df['sla_bucket'] = None
    sla_summary = tat_sla.compliance(df, 'total_tat_min', 'sla_bucket', targets=_sla_targets)
    sla_summary['unclassified'] = int(df[df['total_tat_min'] > 0]['sla_bucket'].isna().sum())

    # Rad Performance — exclude SR and OT; only count studies with a final report
    rad_cards = []
    if 'reading_radiologist' in df.columns:
        _excl_mask = df['modality'].str.upper().isin(['SR', 'OT', 'BMD']) if 'modality' in df.columns else pd.Series(False, index=df.index)
        _df_rads = df[~_excl_mask]
        # Only count studies that have a final report (rep_final_timestamp is not null)
        if 'rep_final_timestamp' in _df_rads.columns:
            _df_rads = _df_rads[_df_rads['rep_final_timestamp'].notna()]
        elif 'study_has_report' in _df_rads.columns:
            _df_rads = _df_rads[_df_rads['study_has_report'] == True]
        for rad, r_df in _df_rads.groupby('reading_radiologist'):
            drill = []
            loc_col = 'patient_location' if 'patient_location' in df.columns else 'modality'
            for loc, l_df in r_df.groupby(loc_col):
                mods = [{"m": m, "avg": round(m_df['total_tat_min'].mean(), 1), "count": len(m_df), "rvu": round(m_df['clinical_rvu'].sum(), 1)} for m, m_df in l_df.groupby('modality')]
                drill.append({"loc": loc, "mods": mods, "loc_rvu": round(l_df['clinical_rvu'].sum(), 1)})

            # Only count studies with a mapped duration — unmapped studies (0 min)
            # would contribute RVU without time, inflating the rate
            r_df_mapped = r_df[r_df['proc_duration'] > 0]
            total_scan_hours = r_df_mapped['proc_duration'].sum() / 60
            rvu_per_hour = round(r_df_mapped['clinical_rvu'].sum() / total_scan_hours, 2) if total_scan_hours > 0 else 0.0

            r_df_valid = r_df[r_df['total_tat_min'] > 0]
            rad_sla = tat_sla.compliance(r_df, 'total_tat_min', 'sla_bucket', targets=_sla_targets)
            rad_cards.append({
                "name": rad,
                "count": int(len(r_df)),
                "overall": round(r_df_valid['total_tat_min'].mean(), 1) if len(r_df_valid) > 0 else 0.0,
                "tat_median": round(float(r_df[r_df['total_tat_min'] > 0]['total_tat_min'].median()), 1) if (r_df['total_tat_min'] > 0).any() else 0.0,
                "total_rvu": round(r_df['clinical_rvu'].sum(), 1),
                "rvu_per_hour": rvu_per_hour,
                "drilldown": drill,
                "sla": rad_sla,
                "sla_pct": rad_sla['overall']['pct'],
                "sla_breached": rad_sla['overall']['breached'],
                "sla_scored": rad_sla['overall']['n'],
            })

        # Add percentile rank among peers (lower TAT = better = lower percentile)
        peer_tats = sorted([r['overall'] for r in rad_cards if r['overall'] > 0])
        n = len(peer_tats)
        for r in rad_cards:
            if r['overall'] > 0 and n > 0:
                rank = sum(1 for t in peer_tats if t <= r['overall'])
                r['tat_percentile'] = round(rank / n * 100)
            else:
                r['tat_percentile'] = None

    # Technician TAT by AE Station — group df by aetitle, exclude SR/OT
    tech_tat_cards   = []
    if 'aetitle' in df.columns and 'total_tat_min' in df.columns and 'modality' in df.columns:
        try:
            _excl_mask_ae = df['modality'].str.upper().isin(['SR', 'OT', 'BMD'])
            tat_df = df[~_excl_mask_ae & (df['total_tat_min'] > 0)].copy()
            # Split normal vs outliers (> 24h = 1440 min) — outliers just excluded from
            # the per-AE averages below, no longer surfaced as a row-per-study list (was
            # unbounded — 141k+ rows on LAUMC's post-migration-0070 data, rendered as one
            # HTML table row each).
            normal_df  = tat_df[tat_df['total_tat_min'] <= 1440]

            for ae_title, ae_grp in normal_df.groupby('aetitle'):
                tat_series = ae_grp['total_tat_min']
                tech_tat_cards.append({
                    'aetitle': ae_title,
                    'count': int(len(ae_grp)),
                    'avg_tat': round(float(tat_series.mean()), 1),
                    'median_tat': round(float(tat_series.median()), 1),
                })
            tech_tat_cards.sort(key=lambda x: x['avg_tat'])
        except Exception:
            logger.warning("Failed to build tech TAT cards", exc_info=True)

    # shift_patterns and ts_rows are deferred to /report/25/bg (background endpoint)
    shift_patterns = {}
    ts_rows = []

    # ── New analytics ─────────────────────────────────────────────────
    tat_hist, ae_tat, rvu_tat, outlier_studies, global_mean_tat = [], [], [], [], 0.0
    rvu_tat_technical = []

    if 'total_tat_min' in df.columns:
        tat_vals = df[df['total_tat_min'] > 0]['total_tat_min']
        global_mean_tat = round(float(tat_vals.mean()), 1) if len(tat_vals) > 0 else 0.0
        bins   = [0, 30, 60, 90, 120, 180, 240, 360]
        labels = ['0-30m', '31-60m', '61-90m', '91-120m', '121-180m', '181-240m', '241-360m', '360m+']
        for i, label in enumerate(labels):
            lo = bins[i]
            hi = bins[i + 1] if i < len(bins) - 1 else float('inf')
            tat_hist.append({'label': label, 'count': int(((tat_vals > lo) & (tat_vals <= hi)).sum())})

        if 'aetitle' in df.columns:
            ae_g = df[df['total_tat_min'] > 0].groupby('aetitle')['total_tat_min'].agg(['mean', 'count']).reset_index()
            ae_g = ae_g[ae_g['count'] >= 5].sort_values('mean')
            ae_tat = [{'ae': r['aetitle'], 'ae_display': ae_display_map.get(r['aetitle'], r['aetitle']),
                       'avg_tat': round(float(r['mean']), 1), 'cnt': int(r['count'])} for _, r in ae_g.iterrows()]

        # IQR-based outlier threshold (robust to skew, unlike mean*2)
        q1_tat, q3_tat = tat_vals.quantile(0.25), tat_vals.quantile(0.75)
        iqr_tat = q3_tat - q1_tat
        threshold = q3_tat + 1.5 * iqr_tat
        out_cols = [c for c in ['aetitle', 'aetitle_display', 'modality', 'reading_radiologist',
                                 'patient_class', 'procedure_code', 'procedure_display',
                                 'study_date', 'total_tat_min'] if c in df.columns]
        out_df = df[df['total_tat_min'] > threshold][out_cols].sort_values('total_tat_min', ascending=False).head(50)
        for row in out_df.to_dict('records'):
            if 'study_date' in row and hasattr(row['study_date'], 'strftime'):
                row['study_date'] = str(row['study_date'])[:10]
            if 'total_tat_min' in row:
                row['total_tat_min'] = round(float(row['total_tat_min']), 1)
            outlier_studies.append(row)

    # IQR-based outlier filter for scatter plots
    def _iqr_filter(series):
        q1, q3 = series.quantile(0.25), series.quantile(0.75)
        iqr = q3 - q1
        return (series >= q1 - 1.5 * iqr) & (series <= q3 + 1.5 * iqr)

    scatter_outliers_removed = 0
    if 'proc_duration' in df.columns and 'total_tat_min' in df.columns:
        raw = df[(df['proc_duration'] > 0) & (df['total_tat_min'] > 0)]
        mask = _iqr_filter(raw['proc_duration']) & _iqr_filter(raw['total_tat_min'])
        scatter_outliers_removed = int((~mask).sum())

    # RVU-vs-TAT scatter: read 'clinical_rvu' (populated above for both the
    # legacy single-'rvu'-column query and any future real clinical/technical
    # split — see the defensive-cleaning comment above), not the raw 'rvu'
    # column directly. Reading 'rvu' here was a latent trap: it happened to
    # work today only because the live query still emits that legacy alias,
    # but the moment migrations/0045_split_rvu.sql is actually applied and the
    # template starts emitting clinical_rvu/technical_rvu instead, 'rvu' stops
    # existing and this chart (and its outlier badge) would silently go dead.
    # Plotted as two series rather than one (operator request 2026-09-18) so the
    # clinical and technical curves can be compared against the same TAT axis.
    # Each gets its own IQR filter: the two columns are independent value scales,
    # so a shared mask would drop points that are only outliers in the other one.
    rvu_outliers_removed = 0
    if 'clinical_rvu' in df.columns and 'total_tat_min' in df.columns:
        tmp_raw = df[(df['clinical_rvu'] > 0) & (df['total_tat_min'] > 0)]
        mask_rvu = _iqr_filter(tmp_raw['clinical_rvu']) & _iqr_filter(tmp_raw['total_tat_min'])
        rvu_outliers_removed = int((~mask_rvu).sum())
        tmp = tmp_raw[mask_rvu][['clinical_rvu', 'total_tat_min']]
        rvu_tat = [[round(float(r[0]), 2), round(float(r[1]), 1)] for r in tmp.values.tolist()]

    if 'technical_rvu' in df.columns and 'total_tat_min' in df.columns:
        t_raw = df[(df['technical_rvu'] > 0) & (df['total_tat_min'] > 0)]
        t_mask = _iqr_filter(t_raw['technical_rvu']) & _iqr_filter(t_raw['total_tat_min'])
        rvu_outliers_removed += int((~t_mask).sum())
        t_tmp = t_raw[t_mask][['technical_rvu', 'total_tat_min']]
        rvu_tat_technical = [[round(float(r[0]), 2), round(float(r[1]), 1)] for r in t_tmp.values.tolist()]

    # TAT by modality (from existing df)
    modality_tat = []
    try:
        if 'modality' in df.columns and 'total_tat_min' in df.columns:
            mod_g = df[df['total_tat_min'] > 0].groupby('modality')['total_tat_min'].agg(
                ['mean', 'median', 'count']
            ).reset_index()
            mod_g = mod_g[mod_g['count'] >= 5].sort_values('mean')
            modality_tat = [
                {'mod': r['modality'], 'avg': round(float(r['mean']), 1),
                 'median': round(float(r['median']), 1), 'cnt': int(r['count'])}
                for _, r in mod_g.iterrows()
            ]
    except Exception:
        logger.warning("Failed to build modality TAT breakdown", exc_info=True)

    # Unread study aging buckets
    unread_aging = []
    try:
        aging_rows = db.session.execute(text(f"""
            SELECT
                CASE
                    WHEN EXTRACT(EPOCH FROM (NOW() - s.study_date::timestamp))/3600 <= 24 THEN '0-24h'
                    WHEN EXTRACT(EPOCH FROM (NOW() - s.study_date::timestamp))/3600 <= 48 THEN '24-48h'
                    WHEN EXTRACT(EPOCH FROM (NOW() - s.study_date::timestamp))/3600 <= 72 THEN '48-72h'
                    ELSE '72h+'
                END AS bucket,
                COALESCE(UPPER(m.modality), 'N/A') AS modality,
                COUNT(*) AS cnt
            FROM etl_didb_studies s
            LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))
            WHERE s.study_status ILIKE '%unread%'
              AND s.study_date BETWEEN :start AND :end
              {_sec_filters}
            GROUP BY 1, 2
            -- Positions, not CASE bucket: Postgres can't see a SELECT alias inside an ORDER
            -- BY expression. These bucket labels already sort oldest-last as text.
            ORDER BY 1, 2
        """), params).fetchall()
        for bucket, modality, cnt in aging_rows:
            unread_aging.append({'bucket': bucket, 'modality': modality, 'cnt': int(cnt)})
    except Exception:
        logger.exception("Failed to load unread aging buckets")
        db.session.rollback()

    # Studies per shift
    shift_breakdown = []
    try:
        sc = _load_shift_config()
        shift_rows = db.session.execute(text(f"""
            SELECT
                CASE
                    WHEN EXTRACT(HOUR FROM o.scheduled_datetime) >= :ms AND EXTRACT(HOUR FROM o.scheduled_datetime) < :me THEN 'Morning'
                    WHEN EXTRACT(HOUR FROM o.scheduled_datetime) >= :as AND EXTRACT(HOUR FROM o.scheduled_datetime) < :ae THEN 'Afternoon'
                    ELSE 'Night'
                END AS shift,
                COALESCE(UPPER(m.modality), 'N/A') AS modality,
                COUNT(*) AS cnt
            FROM etl_orders o
            JOIN etl_didb_studies s ON s.study_db_uid = o.study_db_uid
            LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))
            WHERE s.study_date BETWEEN :start AND :end
              AND o.scheduled_datetime IS NOT NULL
              {_sec_filters}
            GROUP BY 1, 2
            ORDER BY 1, 2
        """), {**params,
            "ms": sc['morning_start'],   "me": sc['morning_end'],
            "as": sc['afternoon_start'], "ae": sc['afternoon_end'],
        }).fetchall()
        for shift, modality, cnt in shift_rows:
            shift_breakdown.append({'shift': shift, 'modality': modality, 'cnt': int(cnt)})
    except Exception:
        logger.exception("Failed to load shift breakdown")
        db.session.rollback()

    # Addendum rate by radiologist
    addendum_data = {'overall_pct': 0.0, 'by_rad': []}
    try:
        add_rows = db.session.execute(text(f"""
            SELECT
                COALESCE(pam.canonical_name, s.rep_final_signed_by, 'Unknown') AS radiologist,
                COUNT(*) AS total,
                SUM(CASE WHEN s.rep_has_addendum THEN 1 ELSE 0 END) AS addendum_count,
                ROUND(SUM(CASE WHEN s.rep_has_addendum THEN 1 ELSE 0 END)::numeric / NULLIF(COUNT(*),0) * 100, 1) AS addendum_pct
            FROM etl_didb_studies s
            {"LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))" if _sec_needs_mod_join else ""}
            LEFT JOIN physician_alias_map pam ON pam.dismissed = false AND pam.alias = s.rep_final_signed_by
            WHERE s.study_date BETWEEN :start AND :end
              AND s.rep_final_signed_by IS NOT NULL
              AND s.rep_final_timestamp IS NOT NULL
              {_sec_filters}
            GROUP BY 1
            HAVING COUNT(*) >= 5
            ORDER BY addendum_pct DESC
        """), params).fetchall()
        by_rad = [
            {'rad': r[0], 'total': int(r[1]), 'addendum_count': int(r[2]), 'pct': float(r[3] or 0)}
            for r in add_rows
        ]
        total_studies = sum(r['total'] for r in by_rad)
        total_addenda = sum(r['addendum_count'] for r in by_rad)
        overall_pct = round(total_addenda / total_studies * 100, 1) if total_studies > 0 else 0.0
        addendum_data = {'overall_pct': overall_pct, 'total_addenda': total_addenda, 'by_rad': by_rad}
    except Exception:
        logger.exception("Failed to load addendum rate data")
        db.session.rollback()

    # ── Reports per radiologist × modality / AE title / procedure ────────
    # Field fixed 2026-07-31 (operator instruction): was keyed off
    # rep_final_timestamp / rep_final_signed_by / signing_physician_*, all PACS-side
    # fields already established as unreliable/sparse at LAUMC (radiologists sign in
    # RIS, not PACS) -- this was silently undercounting every study whose PACS-side
    # signature fields never got populated even though it was really signed via RIS.
    # Now keyed off rep_study_last_composed_by/_ts, the RIS field validated all
    # night as the reliable one on this install.
    rad_volume_matrix = {"by_modality": [], "by_aetitle": [], "by_procedure": [], "by_month": [], "roles": {}}
    try:
        _RAD25_BASE = "COALESCE(NULLIF(TRIM(s.rep_study_last_composed_by),''),'Unknown')"
        _PAM25 = ("LEFT JOIN physician_alias_map pam "
                  "ON pam.dismissed = false "
                  "AND pam.alias = NULLIF(TRIM(s.rep_study_last_composed_by),'')")
        _RAD25 = "COALESCE(pam.canonical_name, " + _RAD25_BASE + ")"
        _RAD25_OK = (f"AND {_RAD25} NOT IN ('','Unknown')"
                     f" AND s.rep_study_last_composed_ts IS NOT NULL")
        _MJ25 = "LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))"

        rad_volume_matrix["by_modality"] = [dict(r) for r in db.session.execute(text(f"""
            SELECT {_RAD25} AS radiologist,
                   COALESCE(UPPER(m.modality), 'Unknown') AS dim,
                   COUNT(DISTINCT s.study_db_uid) AS cnt
            FROM etl_didb_studies s {_MJ25} {_PAM25}
            WHERE s.study_date BETWEEN :start AND :end
              AND COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'BMD')
              {_sec_filters} {_RAD25_OK}
            GROUP BY 1, 2 ORDER BY 1, 3 DESC
        """), params).mappings().fetchall()]

        rad_volume_matrix["by_aetitle"] = [dict(r) for r in db.session.execute(text(f"""
            SELECT {_RAD25} AS radiologist,
                   {ae_display_sql('m', "NULLIF(BTRIM(s.storing_ae), ''), 'Unknown'")} AS dim,
                   COUNT(DISTINCT s.study_db_uid) AS cnt
            FROM etl_didb_studies s
            {_MJ25}
            {_PAM25}
            WHERE s.study_date BETWEEN :start AND :end
              AND COALESCE(s.study_modality, '') NOT IN ('SR', 'BMD')
              {_sec_filters} {_RAD25_OK}
            GROUP BY 1, 2 ORDER BY 1, 3 DESC
        """), params).mappings().fetchall()]

        rad_volume_matrix["by_procedure"] = [dict(r) for r in db.session.execute(text(f"""
            WITH top_procs AS (
                SELECT s.procedure_code
                FROM etl_didb_studies s
                {"LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))" if _sec_needs_mod_join else ""}
                WHERE s.study_date BETWEEN :start AND :end
                  AND s.rep_study_last_composed_ts IS NOT NULL
                  AND s.procedure_code IS NOT NULL AND s.procedure_code != ''
                  {_sec_filters}
                GROUP BY 1 ORDER BY COUNT(DISTINCT s.study_db_uid) DESC LIMIT 60
            )
            SELECT {_RAD25} AS radiologist,
                   COALESCE(NULLIF(TRIM(pm.procedure_name),''), s.procedure_code) AS proc,
                   COUNT(DISTINCT s.study_db_uid) AS cnt
            FROM etl_didb_studies s
            {"LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))" if _sec_needs_mod_join else ""}
            LEFT JOIN procedure_duration_map pm ON UPPER(TRIM(s.procedure_code)) = UPPER(TRIM(pm.procedure_code))
            {_PAM25}
            JOIN top_procs tp ON tp.procedure_code = s.procedure_code
            WHERE s.study_date BETWEEN :start AND :end
              AND COALESCE(s.study_modality, '') NOT IN ('SR', 'BMD')
              {_sec_filters} {_RAD25_OK}
            GROUP BY 1, 2 ORDER BY 2, 3 DESC
        """), params).mappings().fetchall()]
        rad_volume_matrix["by_month"] = [dict(r) for r in db.session.execute(text(f"""
            SELECT {_RAD25} AS radiologist,
                   TO_CHAR(s.study_date, 'YYYY-MM') AS dim,
                   COUNT(DISTINCT s.study_db_uid) AS cnt
            FROM etl_didb_studies s {_MJ25} {_PAM25}
            WHERE s.study_date BETWEEN :start AND :end
              AND COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'BMD')
              {_sec_filters} {_RAD25_OK}
            GROUP BY 1, 2 ORDER BY 1, 2
        """), params).mappings().fetchall()]

        # Real role per radiologist (residents/radiologists), from PACS reading-
        # permission group membership plus the operator's overrides -- not RIS's
        # unreliable resource_role_key (see etl_ris_resources.py's docstring). Shared
        # with report_36's TAT split via utils.pacs_roles so the two pages can't
        # disagree about who is a resident; see that module for the precedence rules.
        # Matched on the raw login before alias canonicalization, since
        # std_pacs_user_groups.login_id is a username, not a display name.
        role_rows = db.session.execute(text(f"""
            WITH {_role_lookup_cte()}
            SELECT DISTINCT {_RAD25} AS radiologist, rl.role
            FROM etl_didb_studies s {_MJ25} {_PAM25}
            LEFT JOIN role_lookup rl
                ON rl.login_id = SPLIT_PART(UPPER(TRIM(s.rep_study_last_composed_by)), '@', 1)
            WHERE s.study_date BETWEEN :start AND :end
              AND COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'BMD')
              {_sec_filters} {_RAD25_OK}
        """), params).mappings().fetchall()
        for r in role_rows:
            if r["role"]:
                rad = r["radiologist"]
                rad_volume_matrix["roles"][rad] = _role_precedence(
                    rad_volume_matrix["roles"].get(rad), r["role"])
    except Exception:
        logger.exception("Failed to build radiologist × modality/AE/procedure volume matrix")
        db.session.rollback()

    rad_insights  = []

    # Peak/off-peak per modality — anchored on std_pps.start_datetime (the actual
    # scan-start timestamp) rather than etl_orders.scheduled_datetime (order time), same
    # rationale as the actual_lookup PPS query above: this reflects when the device was
    # really busy, not when the order was scheduled. Wrapped in try/except like that
    # query since std_pps can be sparse/absent for non-RIS sites or date ranges before
    # the PPS feed started. Shape: {modality: {hour_str: count, ...}, ...}.
    hourly_modality_patterns = {}
    try:
        hm_rows = db.session.execute(text(f"""
            SELECT EXTRACT(HOUR FROM pps.start_datetime)::int AS hr,
                   COALESCE({"m.modality, " if _sec_needs_mod_join else ""}s.study_modality, 'Unknown') AS modality,
                   COUNT(*) AS cnt
            FROM std_pps pps
            JOIN etl_didb_studies s ON s.study_db_uid = pps.study_db_uid
            {"LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))" if _sec_needs_mod_join else ""}
            WHERE pps.start_datetime BETWEEN :start AND :end
              AND COALESCE({"m.modality, " if _sec_needs_mod_join else ""}s.study_modality, '') NOT IN ('SR', 'BMD')
              {_sec_filters}
            GROUP BY 1, 2 ORDER BY 2, 1
        """), params).mappings().all()
        for r in hm_rows:
            hourly_modality_patterns.setdefault(r["modality"], {})[str(r["hr"])] = int(r["cnt"])
    except Exception:
        logger.exception("Failed to build hourly modality utilization pattern")
        db.session.rollback()

    # ER Avg TAT, over studies tat_sla.er_mask() calls ER. This report's template has no
    # accession_number column, so the old '2XE' check here could only ever show 0m.
    _er_tat = pd.to_numeric(df['total_tat_min'], errors='coerce')[tat_sla.er_mask(df)] \
        if 'total_tat_min' in df.columns else pd.Series(dtype=float)
    _er_tat = _er_tat[_er_tat > 0]

    result = ({
        "summary": {
            "total": len(df), "global_util": f"{(sum(r['avg'] * r.get('total_cap', 1) for r in matrix_rows) / sum(r.get('total_cap', 1) for r in matrix_rows) if matrix_rows and sum(r.get('total_cap', 1) for r in matrix_rows) > 0 else 0):.1f}%",
            "er_wait": f"{_er_tat.mean():.1f}m" if not _er_tat.empty else "0m",
            "high_stress_count": high_stress, "low_util_count": under_utilized,
            "work_hours": round(total_active_mins / 60, 1),
            # Revenue Capture (RVU) — clinical (physician) and technical
            # (device/facility) RVU are two distinct revenue streams and are
            # reported as two separate totals; they must NEVER be summed into
            # one "total_rvu" figure — that would double-count the same money
            # as if it were two different revenues. (Ground truth, verified
            # against report_template.report_id=25 directly: the live query
            # still emits a single legacy 'rvu' column — no real clinical/
            # technical split exists yet in procedure_duration_map, see
            # migrations/0045_split_rvu.sql, which has not been applied on
            # this DB — so both totals below currently derive from the same
            # source number. That's an honest reflection of the data as it
            # exists today, not a fabricated split; if/when a real split is
            # added to procedure_duration_map these two totals will diverge
            # automatically with no further code changes needed here.)
            "clinical_rvu": round(df['clinical_rvu'].sum(), 1),
            "technical_rvu": round(df['technical_rvu'].sum(), 1),
            "tat_median": tat_median, "tat_p25": tat_p25, "tat_p75": tat_p75,
        },
        "matrix": matrix_rows, 
        "class_tat": df[df['total_tat_min'] > 0].groupby('patient_class')['total_tat_min'].mean().round(1).to_dict() if 'patient_class' in df.columns else {},
        "sla": sla_summary,
        "rad_cards": rad_cards,
        "tech_tat_cards": tech_tat_cards,
        "modality_split": [{"name": k, "value": int(v)} for k, v in df['modality'].value_counts().items()] if 'modality' in df.columns else [], 
        "hourly_patterns": (lambda: {
            str(r[0]): int(r[1])
            for r in db.session.execute(text(f"""
                SELECT EXTRACT(HOUR FROM o.scheduled_datetime)::int AS hr, COUNT(*) AS cnt
                FROM etl_orders o
                JOIN etl_didb_studies s ON s.study_db_uid = o.study_db_uid
                {"LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))" if _sec_needs_mod_join else ""}
                WHERE s.study_date BETWEEN :start AND :end
                  AND o.scheduled_datetime IS NOT NULL
                  {_sec_filters}
                GROUP BY 1 ORDER BY 1
            """), params).fetchall()
        })(),
        "hourly_modality_patterns": hourly_modality_patterns,
        "correlation": (lambda: (
            lambda raw: raw[_iqr_filter(raw['proc_duration']) & _iqr_filter(raw['total_tat_min'])][['proc_duration','total_tat_min']].values.tolist()
        )(df[(df['proc_duration']>0)&(df['total_tat_min']>0)]) if 'proc_duration' in df.columns and 'total_tat_min' in df.columns else [])(),
        "pearson_r": (lambda: (
            lambda clean: round(clean['proc_duration'].corr(clean['total_tat_min']), 3)
            if len(clean) > 2 else None
        )((lambda raw: raw[_iqr_filter(raw['proc_duration']) & _iqr_filter(raw['total_tat_min'])])(
            df[(df['proc_duration']>0)&(df['total_tat_min']>0)]
        )) if 'proc_duration' in df.columns and 'total_tat_min' in df.columns else None)(),
        "scatter_outliers_removed": scatter_outliers_removed,
        "rvu_outliers_removed": rvu_outliers_removed,
        "raw_df": df,
        "tat_hist": tat_hist,
        "ae_tat": ae_tat,
        "rvu_tat": rvu_tat,
        "rvu_tat_technical": rvu_tat_technical,
        "hours_split": hours_split,
        "hours_unclassified_aes": hours_unclassified_aes,
        "hours_heatmap": hours_heatmap,
        "hours_conflicts": hours_conflicts,
        "conflict_sample_limit": _CONFLICT_SAMPLE_LIMIT,
        "outlier_studies": outlier_studies,
        "global_mean_tat": global_mean_tat,
        "modality_tat":    modality_tat,
        "unread_aging":    unread_aging,
        "shift_breakdown": shift_breakdown,
        "addendum_data":      addendum_data,
        "rad_volume_matrix":  rad_volume_matrix,
        "shift_patterns":  shift_patterns,
        "rad_insights":    rad_insights,
    }, start, end)
    cache_put(25, form_data, result)
    return result


@report_25_bp.route("/report/25", methods=["GET", "POST"])
@login_required
def report_25():
    # Filter options are loaded asynchronously via /api/filter-options after
    # page render — do NOT query here, as DISTINCT on etl_didb_studies blocks
    # the entire page load.
    classes = locations = modalities = aetitles = []
    
    # Infrastructure tab's fleet tree — same room-name resolution as every other AE
    # label on this page (utils.ae_display), not station_name alone.
    tree_raw = db.session.execute(text(
        f"SELECT modality, aetitle, {ae_display_sql('m', 'm.aetitle')} AS label "
        f"FROM aetitle_modality_map m WHERE {rh_device_sql('m')}"
    )).all()
    tree_dict = {}
    for mod, ae, label in tree_raw:
        if mod not in tree_dict: tree_dict[mod] = []
        tree_dict[mod].append({"name": (label or '').strip() or ae})
    tree_json = json.dumps({"name": "FLEET", "children": [{"name": k, "children": v} for k, v in tree_dict.items()]})

    shift_config = _load_shift_config()
    run_report = 'start_date' in request.values
    active_tab = request.values.get("active_tab", "ops")
    if active_tab == "tat-anchor":          # the tab moved to Report 36 (item 14c)
        active_tab = "ops"

    go_live = get_report_start_date()
    display_start = go_live.strftime("%Y-%m-%d") if go_live else "2024-01-01"
    display_end   = date.today().strftime("%Y-%m-%d")

    data           = None
    journey_json   = None
    template_data  = None
    stale_feeds_list = stale_feeds(db, _REPORT_25_FEEDS)

    if run_report:
        from utils.audit import log_event
        log_event('report_run', category='report', resource_type='report_25',
                  detail={'from': request.values.get('start_date'), 'to': request.values.get('end_date'),
                          'tab': active_tab})
        data, display_start, display_end = get_gold_standard_data(request.values)

        # NOTE: Patient Journey used to be built inline here from a `fallback_id`
        # request param, joining etl_didb_studies to etl_patient_view on
        # fallback_id and estimating a "true entry" time as
        # insert_time - proc_duration (proc_duration falling back to a generic
        # 15-minute default from procedure_duration_map). That query referenced
        # etl_didb_studies.fallback_id/scheduled_datetime/report_time/proc_duration
        # -- none of which exist on etl_didb_studies (confirmed against the live
        # schema: it threw psycopg2.errors.UndefinedColumn on every call) -- and
        # it was never wired to any UI element (no template referenced
        # journey_json). The real, UI-connected Patient Journey feature is the
        # `/report/25/patient-journey` endpoint below (patient_journey_api),
        # which has been rebuilt to resolve patients via std_patient_ids/
        # std_pps/hl7_orders/etl_patient_view instead of fallback_id, and to use
        # real std_pps.start_datetime/end_datetime PPS timestamps instead of an
        # estimated proc_duration offset. This dead/broken block has been
        # removed rather than patched.

        template_data = {k: v for k, v in data.items() if k != 'raw_df'} if data else None

    return render_template("report_25.html", filters=panel_filters(request.values), data=template_data, can_open_36=_can_open_36(), display_start=display_start, display_end=display_end, classes=classes, locations=locations, modalities=modalities, aetitles=aetitles, tree_json=tree_json, journey_json=journey_json, run_report=run_report, active_tab=active_tab, shift_config=shift_config, stale_feeds=stale_feeds_list)

def _can_open_36():
    """Whether the "now on Report 36" notes link there (item 14c)."""
    from flask_login import current_user
    from utils.roles import can_open_report
    try:
        return bool(can_open_report(current_user, 36))
    except Exception:
        return False


@report_25_bp.route("/report/25/export", methods=["POST"])
@login_required
def export_report_25():
    from flask import current_app, jsonify
    from routes.registry import check_license_limit
    ok, msg = check_license_limit(current_app, 'export')
    if not ok:
        return jsonify({"error": msg}), 403
    data, _, _ = get_gold_standard_data(request.values)
    if not data: return "Error", 400
    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_25',
              detail={'from': request.values.get('start_date'), 'to': request.values.get('end_date'),
                      'rows': len(data['raw_df'])})
    output = io.BytesIO()
    # Text stays text: a device label or description from the PACS never runs as a formula.
    from utils.safe_export import XLSX_TEXT_SAFE
    with pd.ExcelWriter(output, engine='xlsxwriter', engine_kwargs={'options': XLSX_TEXT_SAFE}) as writer:
        data['raw_df'].drop(columns=['study_date_dt'], errors='ignore').to_excel(writer, index=False, sheet_name='RawData')
    output.seek(0)
    return send_file(output, as_attachment=True, download_name=f"RAYD_PRO_Export_{date.today()}.xlsx")

@report_25_bp.route("/report/25/save-shifts", methods=["POST"])
@login_required
def save_shifts_25():
    # The hours are the hospital's settings, read by every reader of Reports 25 and 36: the
    # settings capability (utils.roles), as every other settings page (security review,
    # 2026-12-14: any signed-in account could write them, unchecked).
    from flask import redirect
    from utils.roles import can
    if not can(current_user, 'settings'):
        abort(403)
    keys = ['morning_start', 'morning_end', 'afternoon_start', 'afternoon_end', 'night_start', 'night_end']
    hours = {}
    for k in keys:
        raw = request.form.get(k)
        if raw is None or raw == '':
            continue
        hour = _shift_hour(raw)
        if hour is None:
            abort(400, description=f"{k.replace('_', ' ')} is an hour from 0 to 23.")
        hours[k] = str(hour)
    for k, val in hours.items():
        existing = db.session.execute(
            text("SELECT id FROM settings WHERE key = :k"), {"k": f"shift_{k}"}
        ).fetchone()
        if existing:
            db.session.execute(
                text("UPDATE settings SET value = :v WHERE key = :k"),
                {"k": f"shift_{k}", "v": val}
            )
        else:
            db.session.execute(
                text("INSERT INTO settings (key, value) VALUES (:k, :v)"),
                {"k": f"shift_{k}", "v": val}
            )
    db.session.commit()
    from utils.audit import log_event
    log_event('settings_change', category='settings', resource_type='report_25_shifts', detail=hours)
    return redirect(url_for('report_25.report_25'))

@report_25_bp.route("/report/25/patient-journey")
@login_required
def patient_journey_api():
    from flask import jsonify as _json
    from datetime import datetime as _dt

    pid       = (request.args.get('pid', '') or '').strip()
    accession = (request.args.get('accession', '') or '').strip()

    if not pid and not accession:
        return _json({'studies': [], 'error': 'Provide patient ID or accession number'})

    try:
        accessions  = set()
        pid_fuzzy   = False   # true once we had to fall back to substring matching

        # ── Find accessions by accession number ───────────────────────────────
        if accession:
            rows = db.session.execute(text(
                "SELECT DISTINCT accession_number FROM etl_didb_studies "
                "WHERE accession_number ILIKE :acc LIMIT 15"
            ), {'acc': f'%{accession}%'}).fetchall()
            accessions.update(r[0] for r in rows if r[0])

        # ── Find accessions by patient ID ──────────────────────────────────────
        # Tiered, most-to-least reliable identifier source (mirrors the pattern
        # already established for report timestamps in migrations 0070/0074/0075:
        # try the reliable source first, only fall back when it comes up empty).
        #
        # Exact-match tiers first -- NOT substring ILIKE -- because a raw
        # substring match on a bare identifier is exactly the kind of thing that
        # silently blends unrelated patients into one "journey" (the same class
        # of problem std_patient_ids/migration 0060 was built to get away from
        # for fallback_id). Only if every exact tier misses do we fall back to
        # substring search, and we flag that in the response so the UI can warn
        # the operator the results are approximate.
        #
        # NOTE: etl_didb_studies has NO patient_id column (confirmed against the
        # live schema) -- the previous version of this query referenced it and
        # threw psycopg2.errors.UndefinedColumn on every call; that branch's
        # try/except silently swallowed the error via db.session.rollback(),
        # so pid search was silently running on hl7_orders alone. The real PACS
        # patient identifier lives on etl_patient_view.id, joined via
        # patient_db_uid -- fixed below.
        if pid:
            # Tier 1: std_patient_ids -> std_pps -> etl_didb_studies (RIS identity,
            # most reliable -- a dedicated identifier table keyed to a stable
            # patient_person_key, not a raw/overloaded PACS or HL7 field).
            try:
                rows = db.session.execute(text("""
                    SELECT DISTINCT s.accession_number
                    FROM std_patient_ids i
                    JOIN std_pps pp ON pp.patient_person_key = i.patient_person_key
                    JOIN etl_didb_studies s ON s.study_db_uid = pp.study_db_uid
                    WHERE i.patient_id = :pid
                    LIMIT 20
                """), {'pid': pid}).fetchall()
                accessions.update(r[0] for r in rows if r[0])
            except Exception:
                db.session.rollback()

            # Tier 2: hl7_orders exact match (RIS/HL7-sourced, already trusted
            # elsewhere in this file).
            try:
                rows = db.session.execute(text(
                    "SELECT DISTINCT accession_number FROM hl7_orders "
                    "WHERE patient_id = :pid AND accession_number IS NOT NULL LIMIT 20"
                ), {'pid': pid}).fetchall()
                accessions.update(r[0] for r in rows if r[0])
            except Exception:
                db.session.rollback()

            # Tier 3: PACS-sourced exact match, via the correct table/column
            # (etl_patient_view.id -- NOT etl_didb_studies.patient_id, which
            # doesn't exist).
            try:
                rows = db.session.execute(text("""
                    SELECT DISTINCT s.accession_number
                    FROM etl_didb_studies s
                    JOIN etl_patient_view p ON p.patient_db_uid = s.patient_db_uid
                    WHERE p.id = :pid
                    LIMIT 20
                """), {'pid': pid}).fetchall()
                accessions.update(r[0] for r in rows if r[0])
            except Exception:
                db.session.rollback()

            # Tier 4 (fallback only): no exact match anywhere -- fall back to the
            # old substring behavior so a partially-typed ID still returns
            # something, but flag it as fuzzy.
            if not accessions:
                pid_fuzzy = True
                try:
                    rows = db.session.execute(text(
                        "SELECT DISTINCT accession_number FROM hl7_orders "
                        "WHERE patient_id ILIKE :pid AND accession_number IS NOT NULL LIMIT 20"
                    ), {'pid': f'%{pid}%'}).fetchall()
                    accessions.update(r[0] for r in rows if r[0])
                except Exception:
                    db.session.rollback()
                try:
                    rows = db.session.execute(text("""
                        SELECT DISTINCT s.accession_number
                        FROM etl_didb_studies s
                        JOIN etl_patient_view p ON p.patient_db_uid = s.patient_db_uid
                        WHERE p.id ILIKE :pid
                        LIMIT 20
                    """), {'pid': f'%{pid}%'}).fetchall()
                    accessions.update(r[0] for r in rows if r[0])
                except Exception:
                    db.session.rollback()

        if not accessions:
            return _json({'studies': [], 'error': None, 'message': 'No matching studies found'})

        accn_list = list(accessions)[:15]

        # ── Batch fetch studies (1 query for all accessions) ─────────────────
        # Final-report timestamp/attribution uses the same reliability-ordered
        # COALESCE chain the main report_25 query uses (migrations 0074/0075):
        # rep_study_last_composed_ts/_by (confirmed populated on this install)
        # -> rep_final_timestamp/rep_final_signed_by (PACS-native, unreliable
        # here) -> hl7_oru_reports.result_datetime/physician_id (RIS-sourced,
        # migration 0070). The previous version of this endpoint used bare
        # s.rep_final_timestamp, which is mostly NULL for recent studies on
        # this PACS install -- so "Final Report Signed" was silently missing
        # from most journeys even for studies that really were reported.
        # final_by has no physician_alias_map resolution -- wrap it the same way
        # er_dashboard.py's radiologist column does, rather than leaving it a raw
        # RIS composed-by/PACS-signed-by/HL7 code when the signing_physician_*
        # name fields are empty.
        _final_by_base = ("COALESCE(s.rep_study_last_composed_by, s.rep_final_signed_by, "
                           "o.physician_id)")
        _final_by_join = rad_alias_join_sql(_final_by_base)
        _final_by_display = rad_display_sql(_final_by_base)

        study_rows = db.session.execute(text(f"""
            SELECT DISTINCT ON (s.accession_number)
                s.accession_number,
                s.study_db_uid,
                s.study_date::text                                                AS study_date,
                s.study_time,
                COALESCE(s.study_description, '')                                 AS study_description,
                COALESCE(NULLIF(m.modality, 'PACS'), s.study_modality, 'Unknown') AS modality,
                COALESCE(s.patient_class, '')                                     AS patient_class,
                COALESCE(s.patient_location, '')                                  AS patient_location,
                s.insert_time,
                s.rep_prelim_timestamp,
                s.rep_transcribed_timestamp,
                COALESCE(s.rep_study_last_composed_ts, s.rep_final_timestamp, o.result_datetime) AS final_ts,
                {_final_by_base}     AS final_by,
                {_final_by_display}  AS final_by_display,
                NULLIF(TRIM(CONCAT(
                    COALESCE(s.signing_physician_first_name,''), ' ',
                    COALESCE(s.signing_physician_last_name,'')
                )), '')                                                            AS radiologist,
                -- Identifiers for role resolution below. signing/reading_physician_id are
                -- the ones migration 0063 documents as matching std_resources_ris
                -- .resource_id; the *_signed_by / *_composed_by / *_transcribed_by values
                -- are PACS username strings that may or may not, so they are resolved
                -- best-effort and fall back to showing the raw value.
                s.signing_physician_id,
                s.reading_physician_id,
                s.rep_prelim_signed_by,
                s.rep_transcribed_by
            FROM etl_didb_studies s
            LEFT JOIN aetitle_modality_map m
                ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))
            LEFT JOIN hl7_oru_reports o
                ON o.accession_number = s.accession_number
            {_final_by_join}
            WHERE s.accession_number = ANY(:accns)
        """), {'accns': accn_list}).mappings().fetchall()
        studies_map = {r['accession_number']: dict(r) for r in study_rows}

        # ── Batch fetch std_pps (real RIS Performed-Procedure-Step timestamps) ─
        # This replaces the "true entry = insert_time - proc_duration" estimate
        # that used to live in this report's dead inline journey_json block:
        # proc_duration there came from procedure_duration_map with a bare
        # `COALESCE(pm.duration_minutes, 15)` default (see migrations
        # 0069/0070/0075) -- for any procedure without a mapped duration it
        # produced a generic 15-minute guess, not a real "true entry" time.
        # std_pps.start_datetime/end_datetime are actual RIS PPS timestamps for
        # the study, when the PPS enrichment job has matched it -- use those
        # instead of estimating.
        pps_map = {}
        study_ids = [r['study_db_uid'] for r in study_rows if r['study_db_uid']]
        if study_ids:
            try:
                pps_rows = db.session.execute(text("""
                    SELECT study_db_uid,
                           MIN(start_datetime) AS pps_start,
                           MAX(end_datetime)   AS pps_end
                    FROM std_pps
                    WHERE study_db_uid = ANY(:sids)
                    GROUP BY study_db_uid
                """), {'sids': study_ids}).mappings().fetchall()
                pps_map = {r['study_db_uid']: dict(r) for r in pps_rows}
            except Exception:
                db.session.rollback()

        # ── The signatures (2026-12-16) ──────────────────────────────────────
        # rep_study_last_composed_ts is the last time the report was written: the approval
        # once the report is approved (98.8 % of the October sample, to the minute), the
        # resident's wet read until then. So a study of the day read "Final Report Signed"
        # by a resident, who never approves. The wet read and the approval themselves are
        # the PACS signatures (nightly audit copy, as Reports 36 and 41), else the RIS
        # report's approval. Logins of staff who left are masked here: no rh view on the copy.
        signs = {}
        if study_ids:
            try:
                def _signature(kind, alias):
                    return f"""LEFT JOIN LATERAL (
                        SELECT e.event_at,
                               CASE WHEN {login_sql('e.user_name')} IN {left_logins_sql()}
                                    THEN :former ELSE e.user_name END AS login,
                               CASE WHEN {login_sql('e.user_name')} IN {left_logins_sql()}
                                    THEN NULL ELSE pa.canonical_name END AS name
                        FROM etl_pacs_audit_events e
                        LEFT JOIN physician_alias_map pa ON pa.dismissed = false AND pa.alias = e.user_name
                        WHERE e.study_instance_uid = BTRIM(s.study_instance_uid) AND e.kind = '{kind}'
                        ORDER BY e.event_at, e.log_dbid LIMIT 1) {alias} ON TRUE"""
                signs = {r['study_db_uid']: dict(r) for r in db.session.execute(text(f"""
                    SELECT s.study_db_uid, w.event_at AS wet_at, w.login AS wet_by, w.name AS wet_name,
                           a.event_at AS approved_at, a.login AS approved_by, a.name AS approved_name,
                           r.approved_date AS ris_approved_at, r.name AS ris_approved_name
                    FROM etl_didb_studies s
                    {_signature('wetread', 'w')}
                    {_signature('approve', 'a')}
                    LEFT JOIN LATERAL (
                        SELECT v.approved_date,
                               COALESCE(NULLIF(BTRIM(CONCAT(ra.first_name, ' ', ra.last_name)), ''),
                                        NULLIF(BTRIM(ra.common_name), '')) AS name
                        FROM std_reports cur
                        JOIN std_reports v ON v.report_key = cur.report_key AND v.approved_date IS NOT NULL
                        LEFT JOIN std_resources_ris ra ON ra.resource_id_key = v.approved_by_resource_id_key
                        WHERE cur.is_max_version AND cur.reported_acc_number = BTRIM(s.accession_number)
                        ORDER BY v.approved_date LIMIT 1) r ON TRUE
                    WHERE s.study_db_uid = ANY(:sids)
                """), {'sids': study_ids, 'former': FORMER}).mappings()}
            except Exception:
                logger.exception("Report 25: the journey's signatures could not be read")
                db.session.rollback()

        # ── Resource / role resolution ───────────────────────────────────────
        # "Who did this step, and in what capacity" (operator request 2026-09-18).
        # std_resources_ris.role_code is already resolved from the vendor RESOURCE_ROLE
        # map (migration 0085 / etl_ris_resources.py): REC Receptionist, CLERK, TEC
        # Technologist, TRA Transcriptionist, RES Resident, RAD Radiologist, ATT
        # Attending, NUR Nurse, and eight more.
        #
        # A person carries MULTIPLE resource rows — one per role/site/assignment
        # (migration 0085:10-13) — so resource_id is NOT unique and a plain join here
        # would duplicate journey events for anyone holding two roles. Roles are
        # aggregated per identifier instead, which both removes the fan-out and is more
        # honest than picking one arbitrarily: a resident who also signs as a
        # radiologist shows "RES/RAD" rather than whichever row sorted first.
        ident_pool = set()
        for r in study_rows:
            for k in ('signing_physician_id', 'reading_physician_id',
                      'rep_prelim_signed_by', 'rep_transcribed_by', 'final_by'):
                v = (r.get(k) or '').strip()
                if v:
                    ident_pool.add(v.upper())

        people = {}   # UPPER(identifier) -> {'name': ..., 'roles': 'RES/RAD'}
        if ident_pool:
            try:
                res_rows = db.session.execute(text("""
                    SELECT UPPER(TRIM(resource_id)) AS ident,
                           MIN(NULLIF(TRIM(CONCAT(COALESCE(first_name,''), ' ',
                                                  COALESCE(last_name,''))), '')) AS name,
                           STRING_AGG(DISTINCT role_code, '/' ORDER BY role_code)  AS roles,
                           STRING_AGG(DISTINCT role_description, ', ' ORDER BY role_description) AS role_desc
                    FROM std_resources_ris
                    WHERE resource_id IS NOT NULL
                      AND UPPER(TRIM(resource_id)) = ANY(:idents)
                    GROUP BY UPPER(TRIM(resource_id))
                """), {'idents': list(ident_pool)}).mappings().fetchall()
                people = {r['ident']: dict(r) for r in res_rows}
            except Exception:
                db.session.rollback()

        # The full care team per study, straight from the RIS.
        #
        # std_pps_person_reference is "one row per PPS per referenced person —
        # technologist, but also receptionist/nurse/radiologist/etc." and is explicitly
        # NOT technologist-only (migration 0097:12-15). report_35 filters it to
        # role_code = 'TEC' because it only needs the technician; the journey wants
        # everyone, so no role filter here — this is the RIS's own answer to "which
        # resource handled this", and far better than inferring roles from PACS username
        # strings like 'abdallah.noufaily@ad'.
        #
        # Per migration 0097's own warning, roles come from a role-level join to
        # std_resources_ris, never from person_reference_type_key — that column is a
        # mixed bucket with no single "this is the tech row" value.
        #
        # Grouped by (study, role) with names aggregated: a study can span several PPS
        # rows and a role can involve several people, so a flat join would repeat the
        # same person once per PPS.
        #
        # Resident or radiologist is NOT the RIS role (operator 2026-12-15): the RIS gives
        # most residents a RAD key and some radiologists a RES key (over-granted, see
        # utils/pacs_roles.py), so the journey showed residents as radiologists and the
        # reverse. A reading role (READING_CODES) is relabelled from the PACS groups and the
        # overrides (_pacs_role), as Reports 36, 38 and 41; a person the PACS does not know
        # keeps the RIS role; every other role (TEC, REC, NUR...) stays the RIS's.
        team_rows = []
        if study_ids:
            try:
                team_rows = db.session.execute(text("""
                    SELECT DISTINCT p.study_db_uid, r.role_code, r.role_description, r.resource_id,
                           NULLIF(TRIM(CONCAT(COALESCE(r.first_name,''), ' ',
                                              COALESCE(r.last_name,''))), '') AS name
                    FROM std_pps p
                    JOIN std_pps_person_reference ppr ON ppr.pps_key = p.pps_key
                    JOIN std_resources_ris r          ON r.resource_id_key = ppr.resource_id_key
                    WHERE p.study_db_uid = ANY(:sids)
                      AND r.role_code IS NOT NULL
                """), {'sids': study_ids}).mappings().fetchall()
            except Exception:
                db.session.rollback()

        # PACS role of every login the journey may label: the report signers and the
        # care team's reading staff. 'RES' or 'RAD', keyed by login without @domain.
        pacs_roles = {}
        logins = {_login_key(r.get(k)) for r in study_rows
                  for k in ('rep_prelim_signed_by', 'signing_physician_id', 'reading_physician_id', 'final_by')}
        logins |= {_login_key(r['resource_id']) for r in team_rows if r['role_code'] in READING_CODES}
        logins |= {_login_key(r[k]) for r in signs.values() for k in ('wet_by', 'approved_by')}
        logins.discard(None)
        if logins:
            try:
                pacs_roles = {r[0]: ('RES' if r[1] == 'residents' else 'RAD') for r in db.session.execute(text(
                    f"WITH {_role_lookup_cte('role_lookup')} "
                    "SELECT login_id, role FROM role_lookup WHERE login_id = ANY(:logins)"),
                    {'logins': list(logins)}).all()}
            except Exception:
                db.session.rollback()

        def _pacs_role(ident):
            return pacs_roles.get(_login_key(ident))

        people_map = {}   # study_db_uid -> {role_code: {'names': str, 'desc': str}}
        team_names = {}   # (study_db_uid, role_code) -> set of names
        for r in team_rows:
            if not r['name']:
                continue
            code, desc = r['role_code'], r['role_description'] or r['role_code']
            if code in READING_CODES and _pacs_role(r['resource_id']):
                code = _pacs_role(r['resource_id'])
                desc = READING_LABEL[code]
            team_names.setdefault((r['study_db_uid'], code), set()).add(r['name'])
            people_map.setdefault(r['study_db_uid'], {})[code] = {'names': None, 'desc': desc}
        for (sid_, code), names in team_names.items():
            people_map[sid_][code]['names'] = ', '.join(sorted(names))

        # A login's name in the RIS staff list, for a PACS signer (the RIS resource_id is
        # 'first.last@domain_number', the PACS login 'first.last@domain').
        login_names = {}
        if logins:
            try:
                login_names = {r[0]: r[1] for r in db.session.execute(text("""
                    SELECT UPPER(SPLIT_PART(BTRIM(resource_id), '@', 1)),
                           MIN(NULLIF(TRIM(CONCAT(COALESCE(first_name,''), ' ', COALESCE(last_name,''))), ''))
                    FROM std_resources_ris
                    WHERE resource_id IS NOT NULL
                      AND UPPER(SPLIT_PART(BTRIM(resource_id), '@', 1)) = ANY(:logins)
                    GROUP BY 1
                """), {'logins': list(logins)}).all() if r[1]}
            except Exception:
                db.session.rollback()

        def _login_name(login, alias=None):
            """A PACS login as a name: the curated one, the RIS's, else what the login says."""
            return alias or login_names.get(_login_key(login)) or person_name(None, login)

        def _role_of(sid, *codes):
            """First of `codes` present on this study's care team -> (names, role_code)."""
            team = people_map.get(sid) or {}
            for c in codes:
                if c in team:
                    return (team[c]['names'], c)
            return (None, None)

        def _person(ident, fallback_name=None):
            """(display_name, role_label) for an identifier, or the raw value unresolved."""
            if not ident:
                return (fallback_name, None)
            p = people.get(str(ident).strip().upper())
            if not p:
                return (fallback_name or str(ident), None)
            return (p.get('name') or fallback_name or str(ident), p.get('roles'))

        # ── Batch fetch hl7_orders (1 query for all accessions) ──────────────
        orders_map = {}  # accn -> list of order dicts
        try:
            order_rows = db.session.execute(text("""
                SELECT
                    accession_number,
                    received_at,
                    scheduled_datetime,
                    done_at,
                    done_by,
                    order_status,
                    COALESCE(procedure_text, procedure_code, '') AS procedure,
                    modality   AS order_modality,
                    patient_id AS order_pid
                FROM hl7_orders
                WHERE accession_number = ANY(:accns)
                ORDER BY accession_number, received_at NULLS LAST
            """), {'accns': accn_list}).mappings().fetchall()
            for r in order_rows:
                orders_map.setdefault(r['accession_number'], []).append(dict(r))
        except Exception:
            db.session.rollback()

        # ── Build timeline per accession (pure Python, no more DB calls) ─────
        def _ev(events, ts, ev_type, label, detail='', by=None, role=None):
            if ts is None:
                return
            events.append({
                'ts':     str(ts),
                'type':   ev_type,
                'label':  label,
                'detail': detail,
                'by':     str(by) if by else None,
                'role':   role,
            })

        results = []
        for accn in accn_list:
            study  = studies_map.get(accn)
            if not study:
                continue
            orders = orders_map.get(accn, [])
            pps    = pps_map.get(study.get('study_db_uid'), {})

            events  = []
            pid_val = None
            for o in orders:
                pid_val = pid_val or o.get('order_pid')
                _ev(events, o.get('received_at'),       'order_received', 'Order Received',
                    o.get('procedure') or '')
                _ev(events, o.get('scheduled_datetime'), 'scheduled',      'Exam Scheduled',
                    f"Status: {o.get('order_status') or '?'}")
                _ev(events, o.get('done_at'),            'tech_done',      'Exam Completed by Tech',
                    f"Modality: {o.get('order_modality') or ''}",
                    o.get('done_by'))

            # Real RIS PPS timestamps (when the PPS enrichment job has matched
            # this study) -- the reliable replacement for the old estimated
            # "true entry" time. Technologist comes from std_pps_person_reference,
            # the only source that says who actually ran the scanner.
            sid = study.get('study_db_uid')
            tech_names, tech_role = _role_of(sid, 'TEC')
            _ev(events, pps.get('pps_start'), 'pps_start', 'Exam Started (RIS PPS)',
                f"Modality: {study.get('modality','')}", tech_names, tech_role)
            _ev(events, pps.get('pps_end'),   'pps_end',   'Exam Completed (RIS PPS)', '',
                tech_names, tech_role)

            _ev(events, study.get('insert_time'),               'pacs_in',     'Arrived in PACS',
                f"Modality: {study.get('modality','')}")

            # Each report-chain step prefers the RIS care team (a real role, from a real
            # lookup) and falls back to the PACS signer string, which carries a person
            # but no role. Prelim and transcription had no attribution at all before;
            # prelim is typically the resident, the distinction the customer asked for.
            # Who signed the preliminary report in PACS, with the PACS role (a radiologist
            # may sign it too); else the care team's resident; else the raw signer.
            # The study's own preliminary time is empty for most studies here: the wet read of
            # the PACS audit trail then.
            sign = signs.get(sid, {})
            _composer_role = _pacs_role(study.get('signing_physician_id')) or _pacs_role(study.get('final_by'))
            # Written last by a resident: no final report unless an approval says so
            _by_resident = _composer_role == 'RES'
            _approved_at = sign.get('approved_at') or sign.get('ris_approved_at')
            _prelim_at, _prelim_login, _prelim_alias = study.get('rep_prelim_timestamp'), study.get('rep_prelim_signed_by'), None
            if _prelim_at is None and sign.get('wet_at'):
                _prelim_at, _prelim_login, _prelim_alias = sign['wet_at'], sign['wet_by'], sign['wet_name']
            if _prelim_at is None and _by_resident and not _approved_at:
                _prelim_at, _prelim_login = study.get('final_ts'), study.get('final_by')
            _prelim_role = _pacs_role(_prelim_login)
            if _prelim_role:
                _prelim_by = _login_name(_prelim_login, _prelim_alias)
            else:
                _prelim_by, _prelim_role = _role_of(sid, 'RES')
            if not _prelim_by:
                _prelim_by = _prelim_alias or _person(_prelim_login)[0]
                if _prelim_by == _prelim_login:
                    _prelim_by = _login_name(_prelim_login)
                _prelim_role = None      # the RIS's roles of a person are over-granted
            _ev(events, _prelim_at, 'prelim', 'Preliminary Report',
                'Not approved yet (nightly copy)' if _by_resident and not _approved_at else '',
                _prelim_by, _prelim_role)

            _trans_by, _trans_role = _role_of(sid, 'TRA')
            if not _trans_by:
                _trans_by, _trans_role = _person(study.get('rep_transcribed_by'))
            _ev(events, study.get('rep_transcribed_timestamp'), 'transcribed', 'Transcribed', '',
                _trans_by, _trans_role)

            # Display name still prefers the PACS name fields (already human-readable);
            # only the ROLE comes from the care team / signing_physician_id, the
            # identifier migration 0063 documents as matching std_resources_ris.resource_id.
            # The role: the signer's PACS role, else the care team's radiologist (relabelled
            # from the PACS above), else none. Never the person's RIS roles: over-granted.
            # A report a resident wrote last is final only by its approval: that time, that person.
            _final_name = None
            _final_role = _composer_role
            if _by_resident:
                if sign.get('approved_at'):
                    _ev(events, sign['approved_at'], 'final', 'Final Report Signed', '',
                        _login_name(sign['approved_by'], sign['approved_name']), _pacs_role(sign['approved_by']))
                elif _approved_at:
                    _ev(events, _approved_at, 'final', 'Final Report Signed', '', sign['ris_approved_name'])
            elif not _final_role:
                _final_name, _final_role = _role_of(sid, 'RAD', 'ATT', 'VRAD')
            if not _by_resident:
                _final_login = study.get('signing_physician_id') or study.get('final_by')
                if not _final_name:
                    _final_name = _person(_final_login)[0]
                    if _final_name == _final_login:
                        _final_name = _login_name(_final_login)
                # the curated name, when there is one (the display falls back to the raw login)
                _curated = study.get('final_by_display')
                if _curated == study.get('final_by'):
                    _curated = _login_name(_curated) if '@' in str(_curated or '') else None
                _ev(events, study.get('final_ts'), 'final', 'Final Report Signed', '',
                    study.get('radiologist') or _curated or _final_name, _final_role)

            # Reception/registration — the "secretary" step. No timestamp exists for it
            # (hl7_orders has no created-by, and SITE_WORKLIST.REQUESTED_BY_* is not
            # pulled into etl_orders), so it cannot be placed on the timeline. It is
            # carried on the care team below instead of being dropped.

            events.sort(key=lambda x: x['ts'])
            for i in range(1, len(events)):
                try:
                    t1 = _dt.fromisoformat(str(events[i-1]['ts']).replace('Z', '').split('.')[0])
                    t2 = _dt.fromisoformat(str(events[i]['ts']).replace('Z', '').split('.')[0])
                    events[i]['gap_min'] = round((t2 - t1).total_seconds() / 60)
                except Exception:
                    events[i]['gap_min'] = None

            # Day grouping (operator request 2026-09-18). An inpatient journey routinely
            # spans several days, and a flat timeline makes "ordered Monday, scanned
            # Tuesday, reported Thursday" hard to see. Days are derived from the sorted
            # events, so the grouping cannot disagree with the timeline; `events` is
            # still returned flat so nothing already reading it breaks.
            days = []
            for ev in events:
                day_key = str(ev['ts'])[:10]
                if not days or days[-1]['day'] != day_key:
                    days.append({'day': day_key, 'events': []})
                days[-1]['events'].append(ev)
            # The gap carried on the first event of a day is the gap from the PREVIOUS
            # day's last event — useful, but it reads as an intra-day delay once the
            # events are split under date headers, so it is surfaced separately.
            for d in days[1:]:
                if d['events']:
                    d['carried_gap_min'] = d['events'][0].get('gap_min')

            results.append({
                'accession':        accn,
                'study_date':       study.get('study_date', ''),
                'modality':         study.get('modality', ''),
                'patient_id':       pid_val or '',
                'patient_class':    study.get('patient_class', ''),
                'patient_location': study.get('patient_location', ''),
                'description':      study.get('study_description', ''),
                'events':           events,
                'days':             days,
                'day_count':        len(days),
                # Everyone the RIS recorded against this study's performed step,
                # including roles with no timeline event of their own (receptionist,
                # nurse). Ordered by the care pathway, not alphabetically, so it reads
                # in the order the patient met them.
                'care_team':        [
                    {'role': rc, 'role_desc': (people_map.get(sid, {}).get(rc) or {}).get('desc', rc),
                     'names': (people_map.get(sid, {}).get(rc) or {}).get('names')}
                    for rc in _CARE_TEAM_ORDER
                    if rc in (people_map.get(sid) or {})
                ] + [
                    {'role': rc, 'role_desc': v.get('desc', rc), 'names': v.get('names')}
                    for rc, v in sorted((people_map.get(sid) or {}).items())
                    if rc not in _CARE_TEAM_ORDER
                ],
            })

        results.sort(key=lambda x: x['study_date'], reverse=True)
        resp = {'studies': results, 'error': None}
        if pid_fuzzy and results:
            resp['message'] = (
                'No exact patient-ID match was found, so this list falls back to a '
                'partial/substring match -- it may include studies from other '
                'patients whose ID happens to contain the same characters. '
                'Verify identity before relying on it.'
            )
        return _json(resp)

    except Exception:
        db.session.rollback()
        logger.exception("Report 25: patient journey failed")
        return _json({'studies': [], 'error': 'The patient journey could not be loaded.'}), 500

# ── Self-register ─────────────────────────────────────────────
from routes.report_registry import register_report
register_report(25, report_25_bp, report_25, export_report_25)
