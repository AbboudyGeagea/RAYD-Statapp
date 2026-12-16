import pandas as pd
import numpy as np
from datetime import date, datetime, timedelta
from flask import Blueprint, abort, current_app, jsonify, render_template, request, Response
from flask_login import login_required
from sqlalchemy import text
from db import db, get_report_start_date
from utils.report_filters import PANEL_FILTERS, check_dates, panel_filters, picked, picked_sql, study_site_sql
from utils.safe_export import attachment, csv_frame
from utils.ae_display import ae_label_join_sql
from utils.site_db import served_site_id   # the site this database serves (item 13a)

report_27_bp = Blueprint("report_27", __name__)

# A study is not "unreported" just because it is recent -- it has to be given time
# to be read. Months whose end is inside this window are still maturing: they render
# greyed and are excluded from the headline and from any agreement judgement, so a
# part-finished month never looks like an incident. Measured against the real approval
# TAT, p95 sits comfortably under two weeks at LAUMC.
_MATURATION_DAYS = 14

# The left panel (operator 2026-12-16: "is there any filter we can add on report 27"). The RIS
# tab: Modality and RIS Room, the two facts both systems hold, so the RIS-PACS comparison stays a
# like-for-like one (a class or a department exists on one side only).
_PANEL = {"modality": PANEL_FILTERS["modality"], "aetitle": PANEL_FILTERS["aetitle"]}
# The HIS tab: what its breakdown shows. Own names: the two tabs' rooms are worded differently.
_HIS_PANEL = {
    "his_room":     ("his_room_enabled",  "Room",          "his_rooms"),
    "his_location": ("his_loc_enabled",   "HIS location",  "his_locations"),
    "his_class":    ("his_class_enabled", "Patient class", "his_classes"),
}

# An order's modality and device, as the report counts them: its PACS study's device when it has
# one, else what the RIS booked. Needs o = etl_orders, s = its study, amod = the study's device.
_ORDER_MODALITY = ("UPPER(COALESCE(NULLIF(TRIM(amod.modality), ''), NULLIF(TRIM(o.modality), ''), "
                   "NULLIF(TRIM(s.study_modality), ''), 'Unknown'))")
_ORDER_DEVICE = "UPPER(TRIM(COALESCE(NULLIF(TRIM(s.storing_ae), ''), o.booked_ae_title)))"
_STUDY_JOIN = "LEFT JOIN etl_didb_studies s ON s.study_db_uid::TEXT = o.study_db_uid::TEXT"
_AMOD_JOIN = """LEFT JOIN LATERAL (
            SELECT m0.modality FROM aetitle_modality_map m0
            WHERE UPPER(TRIM(m0.aetitle)) = UPPER(TRIM(s.storing_ae))
            ORDER BY m0.id LIMIT 1
        ) amod ON TRUE"""


def _chosen(values, panel):
    """{parameter: picked values} of the ticked filters; a picked RIS room is its AE titles."""
    return {name: picked(values, name) for name, (toggle, _label, _key) in panel.items()
            if values.get(toggle) == "on" and picked(values, name)}


def _order_filter(chosen):
    """(SQL, parameters) keeping the orders of the picked modalities and rooms; '' with none."""
    clause, params = "", {}
    for name, column in (("modality", _ORDER_MODALITY), ("aetitle", _ORDER_DEVICE)):
        if (chosen or {}).get(name):
            clause += f" AND {column} IN {picked_sql('pick_' + name)}"
            params['pick_' + name] = chosen[name]
    return clause, params


# RIS status_key for "Approved" (worklist_status_map / RIS STATUS table, key 160).
_RIS_APPROVED_KEY = 160

def calculate_age(birth_date):
    if birth_date is None or pd.isna(birth_date):
        return np.nan
    today = date.today()
    return today.year - birth_date.year - ((today.month, today.day) < (birth_date.month, birth_date.day))


# ── Order Status Mix ──────────────────────────────────────────────────────────
# etl_orders.order_status is a lossy translation of the RIS status: 42 codes
# collapse into 'CM' / 'CA' plus four stage names (ETL_JOBS/etl_orders.py
# _translate_order_status). Those codes are meaningless to a reader, and the
# card used to promise "current RIS status (e.g. Scheduled, Completed...)" while
# the axis said 'CM'.
#
# The bar stays aggregated rather than becoming one bar per RIS status: at LAUMC
# 'CM' is 99.5% "Approved" (82,013 of 82,413), so a flat per-status chart is two
# readable bars and five invisible slivers. The real status names ride along in
# the breakdown, which the tooltip renders -- that is the part the customer can
# tick off against their own worklist.
_STATUS_BAR_LABELS = {
    'requested':   'Requested',
    'scheduled':   'Scheduled',
    'arrived':     'Arrived',
    'in_progress': 'In Progress',
    'CM':          'Completed / Reported',
    'CA':          'Cancelled',
}

# Lifecycle order, not count order — a status chart that reorders itself run to
# run is hard to compare against last month's export. 'Unknown' is last and is
# only ever non-empty when something upstream needs fixing.
_STATUS_BAR_ORDER = ['Requested', 'Scheduled', 'Arrived', 'In Progress',
                     'Completed / Reported', 'Cancelled', 'Unknown']


def _build_status_mix(df):
    """[{label, total, breakdown: [{name, count}]}] in lifecycle order.

    'Unknown' collects two different failures, deliberately in one visible bucket
    rather than dropped: an order_status that is NULL (a RIS status_key missing
    from worklist_status_map — migration 0047 requires these be surfaced, but
    value_counts() used to drop them silently), and a status_key that is itself
    NULL because migration 0112's backfill has not run yet.
    """
    work = df[['order_status', 'ris_status_name']].copy()
    work['bar'] = work['order_status'].map(_STATUS_BAR_LABELS).fillna('Unknown')
    work['ris_status_name'] = work['ris_status_name'].fillna('Unknown')

    mix = []
    for label in _STATUS_BAR_ORDER:
        grp = work[work['bar'] == label]
        if grp.empty:
            continue
        counts = grp['ris_status_name'].value_counts()
        mix.append({
            'label':     label,
            'total':     int(len(grp)),
            'breakdown': [{'name': str(n), 'count': int(c)} for n, c in counts.items()],
        })
    return mix

def _has_status_key():
    """True when migration 0112's etl_orders.status_key column exists AND carries data.

    Without it the only RIS status available is etl_orders.order_status, which is the
    lossy translation ('CM' covers Approved, Signed 1/2/3, Exam Done, Dictated, Pending
    and Reviewed alike -- ~0.7% wider than Approved on its own). Worth using as a
    fallback, worth labelling on screen so nobody quotes it as exact.
    """
    try:
        exists = db.session.execute(text("""
            SELECT 1 FROM information_schema.columns
            WHERE table_name = 'etl_orders' AND column_name = 'status_key'
        """)).scalar()
        if not exists:
            return False
        return bool(db.session.execute(
            text("SELECT EXISTS (SELECT 1 FROM etl_orders WHERE status_key IS NOT NULL)")
        ).scalar())
    except Exception:
        db.session.rollback()
        return False


def _build_system_agreement(start, end, chosen=None):
    """Monthly RIS-vs-PACS reported-volume agreement.

    THE UNIT PROBLEM THIS SOLVES. The RIS counts scheduled procedure STEPS; PACS counts
    STUDIES. A CT abdomen+pelvis is two steps and one study, so the raw RIS number runs
    ~17.5% above PACS and looks like PACS is losing reports. Measured on LAUMC RH,
    Jan-Aug 2026: 43,566 RIS steps against 37,361 PACS approved studies -- a 14% "gap"
    that is entirely an artefact of counting different things.

    etl_orders.linked_id is the RIS's own grouping key for multi-part protocols, so
    counting DISTINCT linked_id converts steps to studies. Same period, regrouped:
    37,075 RIS vs 37,361 PACS -- 0.8% apart, and that residual is real (walk-ins and
    imported outside studies that never had a RIS order). Rows with a NULL linked_id
    are single-step exams and are their own group, hence the COALESCE onto order_dbid.

    Those measurements predate 2026-11-05, when the PACS side filtered on the PACS site
    alone and so left out double-read RH mammography (see study_site_sql). PACS now
    includes it, so the 0.8% no longer holds; re-measure before quoting a figure.

    Returns rows oldest-first; each carries `maturing` so the template can grey out
    months that have not had time to be read yet.
    """
    site_id = served_site_id()
    params = {"start": start, "end": end}

    ris_site  = ""
    pacs_site = ""
    if site_id is not None:
        params["site_id"] = site_id
        ris_site  = "AND o.site_id = :site_id"
        pacs_site = f"AND {study_site_sql('site_id')}"

    # the same modalities and rooms on both sides; the joins are needed only then
    ris_pick, picks = _order_filter(chosen)
    params.update(picks)
    ris_joins = f"{_STUDY_JOIN}\n            {_AMOD_JOIN}" if ris_pick else ""
    pacs_pick = ""
    if "pick_modality" in picks:
        pacs_pick += f" AND UPPER(TRIM(COALESCE(m.modality, s.study_modality))) IN {picked_sql('pick_modality')}"
    if "pick_aetitle" in picks:
        pacs_pick += f" AND UPPER(TRIM(s.storing_ae)) IN {picked_sql('pick_aetitle')}"

    exact = _has_status_key()
    ris_approved = (f"o.status_key = {_RIS_APPROVED_KEY}" if exact
                    else "UPPER(TRIM(COALESCE(o.order_status, ''))) = 'CM'")

    rows = db.session.execute(text(f"""
        WITH ris AS (
            SELECT DATE_TRUNC('month', o.scheduled_datetime)::date AS ym,
                   COUNT(*) AS ris_steps,
                   COUNT(DISTINCT COALESCE(o.linked_id::text, 'S' || o.order_dbid::text))
                       AS ris_studies
            FROM etl_orders o
            {ris_joins}
            WHERE o.scheduled_datetime >= :start
              AND o.scheduled_datetime <  (CAST(:end AS DATE) + 1)
              AND {ris_approved}
              {ris_site}{ris_pick}
            GROUP BY 1
        ),
        pacs AS (
            SELECT DATE_TRUNC('month', s.study_date)::date AS ym,
                   COUNT(*) FILTER (WHERE UPPER(TRIM(s.study_status)) = 'APPROVED')
                       AS pacs_approved,
                   COUNT(*) AS pacs_total
            FROM etl_didb_studies s
            -- LATERAL ... LIMIT 1, not a plain join: aetitle_modality_map's UNIQUE is
            -- on the raw aetitle while this matches on UPPER(TRIM(...)), so two
            -- case-variant rows would both match and double every count here (the
            -- fan-out migration 0116 had to repair). LIMIT 1 makes that impossible.
            LEFT JOIN LATERAL (
                SELECT m.modality, m.site_id FROM aetitle_modality_map m
                WHERE UPPER(TRIM(m.aetitle)) = UPPER(TRIM(s.storing_ae)) LIMIT 1
            ) m ON TRUE
            WHERE s.study_date BETWEEN :start AND :end
              AND COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'OT', 'BMD')
              {pacs_site}{pacs_pick}
            GROUP BY 1
        )
        SELECT COALESCE(r.ym, p.ym)            AS ym,
               COALESCE(r.ris_steps, 0)        AS ris_steps,
               COALESCE(r.ris_studies, 0)      AS ris_studies,
               COALESCE(p.pacs_approved, 0)    AS pacs_approved,
               COALESCE(p.pacs_total, 0)       AS pacs_total
        FROM ris r
        FULL OUTER JOIN pacs p ON p.ym = r.ym
        ORDER BY 1
    """), params).mappings().all()

    cutoff = date.today() - timedelta(days=_MATURATION_DAYS)
    out, matured = [], []
    for r in rows:
        ym = r["ym"]
        # Last calendar day of this month -- if it falls after the cutoff the month
        # has studies too recent to have been read, so it is not yet comparable.
        nxt = (ym.replace(day=28) + timedelta(days=4)).replace(day=1)
        month_end = nxt - timedelta(days=1)

        ris, pacs = int(r["ris_studies"]), int(r["pacs_approved"])
        row = {
            "month":         ym.strftime("%Y-%m"),
            "label":         ym.strftime("%b %Y"),
            "ris_steps":     int(r["ris_steps"]),
            "ris_studies":   ris,
            "pacs_approved": pacs,
            "pacs_total":    int(r["pacs_total"]),
            "diff":          pacs - ris,
            "diff_pct":      round((pacs - ris) / ris * 100, 1) if ris else None,
            "maturing":      month_end > cutoff,
        }
        out.append(row)
        if not row["maturing"] and ris:
            matured.append(row)

    ris_tot  = sum(r["ris_studies"]   for r in matured)
    pacs_tot = sum(r["pacs_approved"] for r in matured)
    worst    = max((abs(r["diff_pct"]) for r in matured if r["diff_pct"] is not None),
                   default=0.0)

    return {
        "months":        out,
        "exact_status":  exact,
        "has_matured":   bool(matured),
        "ris_total":     ris_tot,
        "pacs_total":    pacs_tot,
        "diff_total":    pacs_tot - ris_tot,
        "diff_pct":      round((pacs_tot - ris_tot) / ris_tot * 100, 1) if ris_tot else None,
        "worst_pct":     worst,
        # Plain-language verdict. Thresholds are set off the measured baseline: eight
        # matured months at LAUMC RH never exceeded 1.4%, so 3% is already abnormal.
        "verdict":       ("agree"   if worst <  3 else
                          "drifting" if worst < 10 else "broken"),
        "steps_per_study": (round(sum(r["ris_steps"] for r in matured) / ris_tot, 2)
                            if ris_tot else None),
    }


def get_report_data(start, end, chosen=None):
    """One row per RIS order scheduled in the dates, of the picked modalities and rooms."""
    pick, picks = _order_filter(chosen)
    # The duration-map join is LATERAL / LIMIT 1 rather than the obvious
    # "ON m.procedure_code = s.procedure_code OR m.procedure_code = o.proc_id".
    # procedure_code is UNIQUE, so each side of that OR matched at most one row --
    # but BOTH sides matched whenever the PACS procedure code differed from the
    # RIS proc code, returning the order twice. Everything downstream counts rows
    # (value_counts / len / groupby.size), so those orders were counted twice.
    #
    # The skew was not uniform: fan-out needs s.procedure_code to be non-NULL,
    # which only happens once an order resolves to a PACS study -- i.e. exam-done
    # or later -- so it inflated the 'CM' bar and almost nothing else. Measured on
    # LAUMC 2026-09-18: 'CM' read 90,108 against a true 82,071 (+9.8%), while
    # in_progress was exact and scheduled/CA/arrived were off by 6-13 rows.
    #
    # LIMIT 1 restores one-row-per-order. The ORDER BY keeps the old preference
    # (PACS procedure code first, RIS proc_id as fallback) so a code present in
    # only one of the two still resolves a duration -- COALESCE would have
    # silently dropped those.
    sql = text(f"""
        SELECT
            o.order_dbid,
            o.order_status,
            o.status_key,
            COALESCE(wsm.status_name, 'Unknown') AS ris_status_name,
            o.proc_id,
            o.proc_text,
            o.scheduled_datetime,
            o.has_study,
            s.study_date,
            s.storing_ae,
            -- the device's RIS room name, else its AE title (utils.ae_display)
            COALESCE(dev.label, s.storing_ae) AS ae_label,
            -- when the exam started, for the hourly load (meeting of 2026-11-13, item 6):
            -- the RIS performed step's start (std_pps.start_datetime, reached through the
            -- order's worklist rows), else the status history's in_progress time
            COALESCE(ps.started_at, st.started_at) AS started_at,
            -- the modality, for the peak hours (operator, 2026-11-20): the device's (map, rule 3)
            -- when the order has its PACS study, else the RIS order's own, else the study's
            {_ORDER_MODALITY} AS modality,
            s.procedure_code,
            p.birth_date,
            p.gender_code AS sex,
            m.duration_minutes,
            -- Report 27 is ABOUT the codes (RIS proc_id vs PACS procedure_code match
            -- rate), so both raw codes stay. This adds the human-readable procedure
            -- DESCRIPTION alongside them so the CSV export is legible: catalog name
            -- first, then the RIS order text, then the code as a last resort.
            COALESCE(NULLIF(TRIM(m.procedure_name), ''), NULLIF(TRIM(o.proc_text), ''),
                     s.procedure_code, o.proc_id) AS procedure_description
        FROM etl_orders o
        LEFT JOIN worklist_status_map wsm
            ON wsm.status_key = o.status_key
        {_STUDY_JOIN}
        LEFT JOIN std_patients_ris p
            ON p.patient_person_key = CASE WHEN o.patient_dbid ~ '^[0-9]+$'
                                            THEN o.patient_dbid::BIGINT END
        LEFT JOIN LATERAL (
            SELECT dm.duration_minutes, dm.procedure_name
            FROM procedure_duration_map dm
            WHERE dm.procedure_code::TEXT IN (s.procedure_code::TEXT, o.proc_id::TEXT)
            ORDER BY (dm.procedure_code::TEXT IS NOT DISTINCT FROM s.procedure_code::TEXT) DESC
            LIMIT 1
        ) m ON TRUE
        {ae_label_join_sql('s.storing_ae')}
        -- one map row per study whatever the case of the AE (the map's UNIQUE is on the raw title)
        {_AMOD_JOIN}
        -- The performed step's start (operator, 2026-11-16). worklist_status_history,
        -- the first source, is filled from HL7 orders, and none reach LAUMC: on production
        -- it held no row at all (census of 2026-11-15), so the red line was 0. The step is
        -- linked from any of the order's worklist rows (the scheduled row alone carries it
        -- for about half the orders; exam done for every one).
        LEFT JOIN LATERAL (
            SELECT MIN(p.start_datetime) AS started_at
            FROM std_pps p
            WHERE p.pps_key IN (
                SELECT w.pps_key FROM std_worklist_scheduled w WHERE w.site_worklist_key = o.order_dbid
                UNION SELECT w.pps_key FROM std_worklist_arrivals w WHERE w.site_worklist_key = o.order_dbid
                UNION SELECT w.pps_key FROM std_worklist_exam_done w WHERE w.site_worklist_key = o.order_dbid)
        ) ps ON TRUE
        LEFT JOIN LATERAL (
            SELECT MIN(COALESCE(h.source_time, h.captured_at)) AS started_at
            FROM worklist_status_history h
            WHERE h.site_worklist_key = o.order_dbid AND h.stage = 'in_progress'
        ) st ON TRUE
        WHERE o.scheduled_datetime >= :start
          AND o.scheduled_datetime <  (CAST(:end AS DATE) + INTERVAL '1 day'){pick}
    """)
    res = db.session.execute(sql, {"start": start, "end": end, **picks}).fetchall()
    df = pd.DataFrame(res)
    
    if not df.empty:
        # 1. Standardize types and clean data
        df['scheduled_datetime'] = pd.to_datetime(df['scheduled_datetime'])
        df['study_date'] = pd.to_datetime(df['study_date'])
        df['match'] = df['proc_id'].astype(str).str.strip() == df['procedure_code'].astype(str).str.strip()
        
        # 2. Handle Age Grouping Safely
        df['age'] = df['birth_date'].apply(calculate_age)
        df['age'] = pd.to_numeric(df['age'], errors='coerce')
        
        bins = [-0.001, 8.999, 18.999, 64.999, 150]
        labels = ['0-8', '9-18', '19-64', '65+']
        
        # Use observed=False in groupby later, and fillna for categories
        df['age_group'] = pd.cut(df['age'], bins=bins, labels=labels)
        df['age_group'] = df['age_group'].cat.add_categories('Unknown').fillna('Unknown')

        # 3. Normalize sex/gender so unresolved patients (no RIS match, unmapped
        # gender code) still land in the demo breakdown instead of being silently
        # dropped — pandas groupby excludes NaN keys entirely by default.
        df['sex'] = df['sex'].fillna('Unknown')

    return df

def _days_in(start, end):
    """Calendar days in the range, at least 1."""
    try:
        return max((date.fromisoformat(str(end)[:10]) - date.fromisoformat(str(start)[:10])).days + 1, 1)
    except ValueError:
        return 1


def _hourly_load(df, start, end):
    """Meeting of 2026-11-13, item 6: per hour of the day, the average per day over the
    range of exams scheduled (blue) and exams started (red: the RIS performed step's start,
    else the status history's Started)."""
    days = _days_in(start, end)
    def per_hour(col):
        hours = pd.to_datetime(df[col], errors='coerce').dropna().dt.hour.value_counts()
        return [round(float(hours.get(h, 0)) / days, 2) for h in range(24)]
    return {"hours": list(range(24)), "scheduled": per_hour('scheduled_datetime'),
            "started": per_hour('started_at'), "days": days}


WEEKDAYS = ('Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun')


def _peak_hours(df, start, end):
    """Operator, 2026-11-20, under the hourly load: each modality's peak hour on each day of the
    week, on exams STARTED (the hourly load's red line: the RIS performed step's start, else the
    status history's Started). Per modality and weekday: the hour (starting at h:00) with the most
    exams started, as an average per such day in the range (a Monday's count / the Mondays in the
    range), the count, and the next busiest hour. Modalities by volume; None where a modality has
    no exam started on that weekday."""
    occurs = pd.Series(pd.date_range(str(start)[:10], str(end)[:10])).dt.dayofweek.value_counts()
    st = df[['modality', 'started_at']].copy()
    st['started_at'] = pd.to_datetime(st['started_at'], errors='coerce')
    st = st.dropna(subset=['started_at'])
    if st.empty:
        return None
    st['wd'] = st['started_at'].dt.dayofweek
    st['hour'] = st['started_at'].dt.hour
    counts = st.groupby(['modality', 'wd', 'hour']).size()
    by_cell = {}
    for (mod, wd, hour), n in counts.items():
        by_cell.setdefault((mod, wd), []).append((int(hour), int(n)))
    rows = []
    totals = st['modality'].value_counts()
    for mod in totals.index:
        cells = []
        for wd in range(7):
            hours = sorted(by_cell.get((mod, wd), []), key=lambda hn: (-hn[1], hn[0]))   # tie: earlier
            days = int(occurs.get(wd, 0))
            if not hours or not days:
                cells.append(None)
                continue
            (h, n) = hours[0]
            cells.append({"hour": h, "count": n, "avg": round(n / days, 1),
                          "next": hours[1][0] if len(hours) > 1 else None})
        busiest = max((c["avg"] for c in cells if c), default=0)
        rows.append({"modality": mod, "total": int(totals[mod]), "max_avg": busiest, "cells": cells})
    return {"weekdays": list(WEEKDAYS), "rows": rows}


def _busiest_days(df, start, end):
    """Busiest day on exams started (item 6): Monday to Friday ranked by the average per
    day, Saturday (half day) and Sunday (ER only) shown apart."""
    names = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']
    occurs = pd.Series(pd.date_range(str(start)[:10], str(end)[:10])).dt.dayofweek.value_counts()
    started = pd.to_datetime(df['started_at'], errors='coerce').dropna().dt.dayofweek.value_counts()
    avg = {d: round(float(started.get(d, 0)) / int(occurs.get(d, 0)), 1) if occurs.get(d, 0) else 0.0
           for d in range(7)}
    ranked = sorted(range(5), key=lambda d: -avg[d])
    return {"weekdays": [{"day": names[d], "avg": avg[d]} for d in ranked],
            "saturday": avg[5], "sunday": avg[6]}


@report_27_bp.route("/report/27", methods=["GET", "POST"])
@login_required
def report_27():
    check_dates(request.values, ("start_date", "end_date", "d_start", "d_end"))
    today = date.today()
    go_live = get_report_start_date() or date(2025, 1, 1)

    # Runs only when the form is submitted (start_date); a tab link carries the dates as
    # d_start / d_end to fill the form without running (operator, 2026-11-19).
    start_a = request.values.get("start_date") or request.values.get("d_start") or go_live.strftime('%Y-%m-%d')
    end_a   = request.values.get("end_date") or request.values.get("d_end") or today.strftime('%Y-%m-%d')

    run_report = 'start_date' in request.values
    data = {}

    # Item 1 (2026-11-18): the second tab, HIS orders vs RIS (utils/his_ris.py). Built only
    # when opened, so the RIS tab costs what it did.
    tab = 'his' if request.values.get('tab') == 'his' else 'ris'
    panel = _HIS_PANEL if tab == 'his' else _PANEL
    chosen = _chosen(request.values, panel)
    filters = panel_filters(request.values, specs=panel)
    if tab == 'his':
        his = None
        if run_report:
            try:
                from utils import his_ris
                _cases, his = his_ris.build(date.fromisoformat(start_a), date.fromisoformat(end_a),
                                            served_site_id(), chosen)
            except Exception:
                db.session.rollback()
                import logging
                logging.getLogger(__name__).exception('Report 27 HIS vs RIS tab failed')
                his = None
        from utils.his_ris import DIMENSIONS as his_dimensions, UNKNOWN, NO_ROOM, UNDECIDED_ROOM
        return render_template("report_27.html", data={}, run_report=run_report, tab=tab, his=his,
                               his_dimensions=his_dimensions, his_muted=(UNKNOWN, NO_ROOM, UNDECIDED_ROOM),
                               display_start=start_a, display_end=end_a, filters=filters, filtered=bool(chosen))

    if run_report:
        df_a = get_report_data(start_a, end_a, chosen)

        mo_pick, mo_picks = _order_filter(chosen)
        mo_joins = f"{_STUDY_JOIN}\n                {_AMOD_JOIN}" if mo_pick else ""
        mo_sql = text(f"""
            WITH mo_groups AS (
                SELECT
                    o.patient_dbid,
                    o.proc_id,
                    DATE(o.scheduled_datetime) AS sched_date,
                    COUNT(*) AS cnt
                FROM etl_orders o
                {mo_joins}
                WHERE o.scheduled_datetime >= :start
                  AND o.scheduled_datetime <  (CAST(:end AS DATE) + INTERVAL '1 day'){mo_pick}
                GROUP BY o.patient_dbid, o.proc_id, DATE(o.scheduled_datetime)
                HAVING COUNT(*) > 1
            )
            SELECT
                COALESCE(SUM(cnt), 0)         AS total_flagged_orders,
                COUNT(*)                       AS flagged_groups,
                COUNT(DISTINCT patient_dbid)   AS flagged_patients
            FROM mo_groups
        """)
        try:
            data['agreement'] = _build_system_agreement(start_a, end_a, chosen)
        except Exception as e:
            db.session.rollback()
            logger_msg = f"Report 27 system-agreement section failed: {e}"
            print(logger_msg)
            data['agreement'] = None

        mo_row = db.session.execute(mo_sql, {"start": start_a, "end": end_a, **mo_picks}).fetchone()
        data['multi_order'] = {
            "orders":   int(mo_row.total_flagged_orders or 0),
            "groups":   int(mo_row.flagged_groups       or 0),
            "patients": int(mo_row.flagged_patients     or 0),
        }

        if not df_a.empty:
            df_a['duration_minutes'] = pd.to_numeric(df_a['duration_minutes'], errors='coerce')
            dur_raw = df_a[df_a['duration_minutes'] > 0]['duration_minutes']
            if len(dur_raw) > 0:
                q1, q3 = dur_raw.quantile(0.25), dur_raw.quantile(0.75)
                iqr = q3 - q1
                dur_clean = dur_raw[dur_raw <= q3 + 1.5 * iqr]
                avg_duration = round(dur_clean.mean(), 1)
                duration_outliers_removed = int(len(dur_raw) - len(dur_clean))
            else:
                avg_duration = 0.0
                duration_outliers_removed = 0

            data['audit'] = {
                "total":                     len(df_a),
                "orphans":                   int(len(df_a[df_a['has_study'] == False])),
                "matches":                   int(df_a['match'].sum()),
                "mismatches":                int(len(df_a) - df_a['match'].sum()),
                "avg_duration":              avg_duration,
                "duration_outliers_removed": duration_outliers_removed,
                "hourly":                    _hourly_load(df_a, start_a, end_a),
                "peak_hours":                _peak_hours(df_a, start_a, end_a),
                "busiest_days":              _busiest_days(df_a, start_a, end_a),
                "status_mix":                _build_status_mix(df_a),
                # Modality Distribution (AE) and Demographics removed (operator, 2026-11-20); the
                # CSV export keeps its age and sex columns
            }

            # Busiest days (operator instruction 2026-07-31): "Hourly Load" above is
            # already an aggregate-by-hour profile across the whole period -- this
            # extends the same idea across two more dimensions. weekday x time-block
            # matrix for "busiest day of week (and time)", separate day-of-month bar
            # for "busiest day of month" (day-of-month has no natural second axis to
            # pair with, unlike weekday x hour, so it doesn't fit the matrix).
            sched = df_a[['scheduled_datetime']].dropna()
            if not sched.empty:
                sched = sched.copy()
                sched['weekday']  = sched['scheduled_datetime'].dt.dayofweek   # 0=Mon..6=Sun
                sched['hour']     = sched['scheduled_datetime'].dt.hour
                sched['cal_date'] = sched['scheduled_datetime'].dt.date

                # 2-hour blocks spanning the REAL observed hour range in this data
                # (not a hardcoded clinic-hours assumption -- this includes ER, which
                # can run round the clock).
                min_hour = int(sched['hour'].min())
                max_hour = int(sched['hour'].max())
                block_floor = (min_hour // 2) * 2
                block_ceil  = (max_hour // 2) * 2 + 2
                block_starts = list(range(block_floor, block_ceil, 2))
                sched['block_idx'] = (sched['hour'] - block_floor) // 2

                daily = sched.groupby(['weekday', 'block_idx', 'cal_date']).size().reset_index(name='n')
                grouped = {key: grp.sort_values('cal_date') for key, grp in daily.groupby(['weekday', 'block_idx'])}

                matrix_cells = []
                for wd in range(7):
                    for bi in range(len(block_starts)):
                        grp = grouped.get((wd, bi))
                        if grp is not None:
                            series = [[d.strftime('%Y-%m-%d'), int(n)] for d, n in zip(grp['cal_date'], grp['n'])]
                            total = int(grp['n'].sum())
                        else:
                            series, total = [], 0
                        matrix_cells.append({
                            "weekday_idx": wd,
                            "block_idx":   bi,
                            "total":       total,
                            "series":      series,   # [[date_str, count], ...] real calendar dates in range
                        })

                data['busiest'] = {
                    "weekday_labels":     ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'],
                    "hour_block_starts":  block_starts,
                    "cells":              matrix_cells,
                    "by_day_of_month":    sched['scheduled_datetime'].dt.day.value_counts().sort_index().to_dict(),
                }

    # A range with no RIS order has no audit block, which the page and its charts both read:
    # it said nothing and failed; now it says so (found 2026-11-18 by the tab's test).
    if run_report and 'audit' not in data:
        data = {}
    return render_template("report_27.html", data=data, run_report=run_report, tab=tab, his=None,
                           display_start=start_a, display_end=end_a, filters=filters, filtered=bool(chosen))


def _export_period():
    """(start, end) of a download, both given and both dates, after the licence (rule 11)."""
    from routes.registry import check_license_limit
    ok, msg = check_license_limit(current_app, 'export')
    if not ok:
        response = jsonify({"error": msg})
        response.status_code = 403
        abort(response)
    check_dates(request.values)
    start, end = request.values.get("start_date"), request.values.get("end_date")
    if not start or not end:
        abort(400, "Choose the dates first")
    return start, end


@report_27_bp.route("/report/27/export-his-ris", methods=["POST"])
@login_required
def export_his_ris():
    """The HIS vs RIS tab as an Excel workbook: one row per HIS order, no patient names."""
    from flask_login import current_user
    from utils import his_ris
    from utils.roles import can_open_report
    from utils.site_db import site_code
    if not can_open_report(current_user, 27):
        abort(403)
    start, end = (date.fromisoformat(d) for d in _export_period())
    chosen = _chosen(request.values, _HIS_PANEL)
    room = (request.values.get("room") or '').strip() or None      # one room's orders (19 Nov)
    cases, summary = his_ris.build(start, end, served_site_id(), chosen)
    data = his_ris.workbook(start, end, cases, summary, site_code(served_site_id()) or 'this site', room=room)
    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_27_his_ris',
              detail={'from': start.isoformat(), 'to': end.isoformat(), 'room': room, 'filters': chosen,
                      'rows': sum(1 for c in cases if room is None or c['room'] == room)})
    import re
    tag = ('_' + re.sub(r'[^A-Za-z0-9]+', '_', room).strip('_')[:40]) if room else ''
    return Response(data, mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                    headers={'Content-Disposition': f'attachment; filename=his_vs_ris{tag}_{start}_{end}.xlsx'})

# ── Cancelled exam list (RIS) ─────────────────────────────────────────────────
# Operator request: exportable list of cancelled exams, from RIS data.
#
# SOURCE. etl_orders is RIS-sourced on this install (the PACS-side MDB_ORDERS was
# swapped out -- see ETL_JOBS/etl_orders.py's module docstring), so "cancelled
# exams, RIS data" is etl_orders at SITE_WORKLIST grain: one row per scheduled
# procedure step, which is what a cancellation actually happens to. A multi-part
# protocol cancelled as a unit therefore produces several rows sharing one
# linked_id -- the Linked Group ID column is there so that is visible rather than
# looking like duplicates.
#
# WHAT COUNTS AS CANCELLED. Deliberately the same set the report's "Cancelled"
# bar draws, so the CSV reconciles against the chart it sits next to. That bar is
# order_status = 'CA', which ETL_JOBS/etl_orders.py _translate_order_status emits
# for is_cancel OR stage = 'discontinued' -- i.e. it includes Discontinued (RIS
# status 90), which is NOT strictly a cancellation. Rather than pick one
# definition and disagree with the chart, the export carries both and adds a
# Cancellation Type column so Discontinued can be filtered out in Excel.
#
# Row selection prefers status_key (the raw RIS code, migration 0112) over the
# lossy order_status, falling back per-row where the backfill has not reached.
# The two agree by construction today; status_key additionally picks up any
# status newly classified as a cancellation in worklist_status_map AFTER those
# rows were written, which the frozen order_status string cannot.
#
# NO PATIENT NAMES. Explicit operator instruction (ETL_JOBS/etl_ris_patients.py:7)
# -- RIS name columns are never extracted, so they do not exist to export. The
# patient is identified by MRN from std_patient_ids.
#
# WHO CANCELLED IT / WHY is NOT available, and is NOT worth chasing. The RIS
# ORDERS table carries cancelled_by_person_key and status_reason_key (see the
# std_orders_ris block in ETL_JOBS/system_type_registry.py), which looks like the
# obvious way to add a real "cancelled by" and reason column. Measured on LAUMC
# Oracle 2026-09-19 across all 62,753 cancelled orders:
#
#     CANCELLED_BY_PERSON_KEY populated:      0  (0.0%)
#     STATUS_REASON_KEY populated:          343  (0.5%)
#
# So the columns exist and are empty. ETL'ing std_orders_ris for them would buy
# two blank columns. The RIS status name is the closest thing to a reason
# ("Cancelled by Patient" vs "Cancelled by OP" vs "Cancelled Duplicate") and is
# what this export uses instead. Do not re-investigate without new evidence that
# the source has started populating them.
#
# SITE SCOPE. Intentionally unfiltered, matching get_report_data() above (which
# the Cancelled bar is built from) rather than the RH-only rule applied in
# _build_system_agreement. Filtering here and not there would make the CSV
# disagree with the chart. Both sites are labelled in the Site column instead.

# Row selection, when etl_orders.status_key exists. Per row: use the RIS code when
# it has been backfilled, fall back to the lossy order_status when it has not, so a
# partial backfill never drops cancelled rows from the list.
_CANCELLED_PREDICATE_EXACT = """
        CASE WHEN o.status_key IS NOT NULL
             THEN (wsm.is_cancel = TRUE OR wsm.stage = 'discontinued')
             ELSE UPPER(TRIM(COALESCE(o.order_status, ''))) = 'CA'
        END
"""
# Row selection when the column does not exist at all (migration 0112 not applied
# on this install). order_status is then the ONLY signal available, and 'CA' is
# exactly what the chart's Cancelled bar draws, so the list still reconciles --
# it just cannot name which flavour of cancellation each row was.
_CANCELLED_PREDICATE_FALLBACK = "UPPER(TRIM(COALESCE(o.order_status, ''))) = 'CA'"

# Column order is the order they are read in: when, who, what, why, then the
# traceability keys that only matter once someone is chasing a specific row.
_CANCELLED_EXPORT_COLUMNS = [
    ("scheduled_date",         "Scheduled Date"),
    ("scheduled_time",         "Scheduled Time"),
    ("site_code",              "Site"),
    ("patient_id",             "Patient ID (MRN)"),
    ("sex",                    "Sex"),
    ("age_at_scheduled",       "Age at Scheduled Date"),
    ("modality",               "Modality"),
    ("proc_id",                "Procedure Code (RIS)"),
    ("procedure_description",  "Procedure"),
    ("ris_status_name",        "RIS Status"),
    ("cancellation_type",      "Cancellation Type"),
    ("cancelled_recorded_at",  "Cancelled At"),
    ("cancelled_at_source",    "Cancelled At Source"),
    ("days_notice",            "Days Notice"),
    ("study_in_pacs",          "Study in PACS"),
    ("ae_label",               "Room"),          # the RIS room name, else the AE title
    ("storing_ae",             "AE Title"),
    ("accession_number",       "Accession Number"),
    ("order_dbid",             "RIS Order ID"),
    ("linked_id",              "Linked Group ID"),
]


def _relation_exists(name):
    """True when a table/view of this name exists in the current schema.

    Needed for the same reason as _status_key_column_exists(): this repo ships to
    installs on different migration lineages, and naming a table that is not there
    is a hard query failure rather than a degraded answer.
    """
    try:
        return bool(db.session.execute(
            text("SELECT to_regclass(:n) IS NOT NULL"), {"n": name}
        ).scalar())
    except Exception:
        db.session.rollback()
        return False


def _status_key_column_exists():
    """True when migration 0112's etl_orders.status_key COLUMN is present.

    Deliberately distinct from _has_status_key() above, which also requires the
    backfill to have run. Whether the column EXISTS decides whether SQL may name
    it at all — referencing it when absent is an outright query failure, not a
    degraded answer. Whether it holds DATA only decides how precise the answer is,
    and the per-row CASE in _CANCELLED_PREDICATE_EXACT handles that.

    Not hypothetical: the HL7-branch installs run a separate migration lineage
    that never received 0112, so their etl_orders has no such column.
    """
    try:
        return bool(db.session.execute(text("""
            SELECT 1 FROM information_schema.columns
            WHERE table_name = 'etl_orders' AND column_name = 'status_key'
        """)).scalar())
    except Exception:
        db.session.rollback()
        return False


def get_cancelled_exams(start, end, chosen=None):
    """Cancelled / discontinued RIS orders in [start, end], one row per exam step.

    Returns a DataFrame with _CANCELLED_EXPORT_COLUMNS' keys. Date-filtered on
    scheduled_datetime — the same anchor the rest of Report 27 uses, so this
    answers "exams that were due in this window and did not happen", not "exams
    cancelled during this window". Those are different questions; the
    Cancellation Recorded column carries the other one per row.
    """
    # See _status_key_column_exists(). Everything that names status_key — both
    # joins, the status label and the row filter — is switched together, so the
    # query is always internally consistent.
    exact = _status_key_column_exists()

    # Exact cancellation moment from the RIS status-transition log (migration 0122).
    # Needs BOTH that table and o.status_key — the lookup keys on the order's current
    # status, so without status_key there is nothing to match a transition against.
    #
    # Rows with no matching transition keep the old etl_orders.last_update proxy and SAY
    # SO in the Cancelled At Source column. That column is not decoration: confirmed
    # against LAUMC Oracle 2026-09-19, five of the nine cancellation statuses (90
    # Discontinued, 1300 Rejected, 1702 Cancelled by PP, 1830 Not app, 2422 Cancelled
    # Duplicate) have NO history rows at all, so a silent COALESCE would mix exact and
    # approximate timestamps in one column with no way to tell them apart.
    if exact and _relation_exists('std_worklist_cancellations'):
        # Match the order's CURRENT status, so a cancel-reinstate-cancel sequence dates
        # from the cancellation actually in force rather than the first one; MAX for the
        # same reason where one status repeats.
        cancel_join = """
        LEFT JOIN LATERAL (
            SELECT MAX(c.cancelled_at) AS cancelled_at
            FROM std_worklist_cancellations c
            WHERE c.site_worklist_key = o.order_dbid
              AND c.status_key        = o.status_key
        ) canc ON TRUE"""
        cancelled_at_sql = "COALESCE(canc.cancelled_at, o.last_update)"
        cancelled_src_sql = ("CASE WHEN canc.cancelled_at IS NOT NULL "
                             "THEN 'RIS status history (exact)' "
                             "ELSE 'Last RIS update (approx)' END")
    else:
        cancel_join = ""
        cancelled_at_sql = "o.last_update"
        cancelled_src_sql = "'Last RIS update (approx)'"

    if exact:
        status_joins = ("LEFT JOIN worklist_status_map wsm ON wsm.status_key = o.status_key\n"
                        "        LEFT JOIN std_status_ris      sr  ON sr.status_key  = o.status_key")
        # worklist_status_map is the curated map (migration 0047); std_status_ris is
        # the raw RIS lookup and covers codes the map has not been extended to yet,
        # so an unmapped cancellation still exports with its real RIS label.
        status_name_sql = "COALESCE(wsm.status_name, sr.name, 'Unknown')"
        stage_sql = "wsm.stage"
        predicate = _CANCELLED_PREDICATE_EXACT
    else:
        status_joins = ""
        status_name_sql = "'Unknown (RIS status code not ingested on this install)'"
        stage_sql = "NULL::TEXT"
        predicate = _CANCELLED_PREDICATE_FALLBACK

    pick, picks = _order_filter(chosen)
    sql = text(f"""
        SELECT
            o.scheduled_datetime,
            o.accession_number,
            pid.patient_id,
            p.gender_code                                   AS sex,
            -- Age AS AT the scheduled date, not today. calculate_age() above is
            -- age-now, which is right for a live demographic mix and wrong for a
            -- historical list that may span years.
            CASE WHEN p.birth_date IS NOT NULL AND o.scheduled_datetime IS NOT NULL
                 THEN EXTRACT(YEAR FROM AGE(o.scheduled_datetime, p.birth_date))::INT
            END                                             AS age_at_scheduled,
            o.modality,
            o.proc_id,
            COALESCE(NULLIF(TRIM(dm.procedure_name), ''), NULLIF(TRIM(o.proc_text), ''),
                     o.proc_id)                             AS procedure_description,
            {status_name_sql}                               AS ris_status_name,
            {stage_sql}                                     AS stage,
            o.has_study,
            COALESCE(dev.label, s.storing_ae)               AS ae_label,
            s.storing_ae,
            {cancelled_at_sql}                              AS cancelled_recorded_at,
            {cancelled_src_sql}                             AS cancelled_at_source,
            site.code                                       AS site_code,
            o.order_dbid,
            o.linked_id
        FROM etl_orders o
        {status_joins}{cancel_join}
        {_STUDY_JOIN}
        {_AMOD_JOIN if pick else ''}
        LEFT JOIN std_patients_ris    p
            ON p.patient_person_key = CASE WHEN o.patient_dbid ~ '^[0-9]+$'
                                           THEN o.patient_dbid::BIGINT END
        -- One MRN per patient, chosen deterministically. std_patient_ids.is_primary is
        -- TEXT whose real value vocabulary is still unconfirmed (migration 0060 says so
        -- outright), so a flag that LOOKS primary only wins the sort -- it is never
        -- required. Without that, an install whose flag reads 'P' would export blanks.
        LEFT JOIN LATERAL (
            SELECT pi.patient_id
            FROM std_patient_ids pi
            WHERE pi.patient_person_key = CASE WHEN o.patient_dbid ~ '^[0-9]+$'
                                               THEN o.patient_dbid::BIGINT END
              AND NULLIF(TRIM(pi.patient_id), '') IS NOT NULL
            ORDER BY (UPPER(TRIM(COALESCE(pi.is_primary, ''))) IN ('Y','1','T','TRUE')) DESC,
                     pi.display_sort_order NULLS LAST,
                     pi.sequence_id NULLS LAST,
                     pi.patient_id_list_key
            LIMIT 1
        ) pid ON TRUE
        -- Same LATERAL/LIMIT 1 shape as get_report_data(), for the same reason: a plain
        -- OR-join on (PACS code, RIS code) duplicates the row whenever the two differ.
        LEFT JOIN LATERAL (
            SELECT dm.procedure_name
            FROM procedure_duration_map dm
            WHERE dm.procedure_code::TEXT IN (s.procedure_code::TEXT, o.proc_id::TEXT)
            ORDER BY (dm.procedure_code::TEXT IS NOT DISTINCT FROM s.procedure_code::TEXT) DESC
            LIMIT 1
        ) dm ON TRUE
        {ae_label_join_sql('s.storing_ae')}
        LEFT JOIN sites site ON site.id = o.site_id
        WHERE o.scheduled_datetime >= :start
          AND o.scheduled_datetime <  (CAST(:end AS DATE) + INTERVAL '1 day')
          AND {predicate}{pick}
        ORDER BY o.scheduled_datetime, o.accession_number
    """)
    df = pd.DataFrame(db.session.execute(sql, {"start": start, "end": end, **picks}).mappings().all())
    if df.empty:
        return pd.DataFrame(columns=[k for k, _ in _CANCELLED_EXPORT_COLUMNS])

    sched = pd.to_datetime(df['scheduled_datetime'], errors='coerce')
    recorded = pd.to_datetime(df['cancelled_recorded_at'], errors='coerce')
    df['scheduled_date'] = sched.dt.strftime('%Y-%m-%d')
    df['scheduled_time'] = sched.dt.strftime('%H:%M')
    df['cancelled_recorded_at'] = recorded.dt.strftime('%Y-%m-%d %H:%M')

    # Positive = cancelled ahead of the slot; 0 or negative = cancelled on the day or
    # after it, i.e. a slot that was almost certainly lost. Exact wherever Cancelled At
    # Source says so (the RIS status-transition log); approximate on the rows that fell
    # back to last_update, which is the row's last change rather than the cancellation
    # specifically. Read the two columns together.
    df['days_notice'] = (sched.dt.normalize() - recorded.dt.normalize()).dt.days

    # 'Discontinued' rides along in the same export as the chart's Cancelled bar
    # but is not a cancellation — named, so it can be filtered out rather than
    # silently inflating a cancellation count. Without status_key there is nothing
    # to tell the two apart, and the column says that outright instead of
    # labelling every row "Cancelled" and quietly overstating the total.
    df['cancellation_type'] = df['stage'].map(
        {'cancelled': 'Cancelled', 'discontinued': 'Discontinued'}
    ).fillna('Cancelled or Discontinued (not distinguishable)' if not exact
             else 'Cancelled (status not in map)')

    # A cancelled order that still has a PACS study is an operational anomaly worth
    # seeing, not a data error to hide — the exam may have gone ahead after all.
    df['study_in_pacs'] = df['has_study'].map({True: 'Yes', False: 'No'}).fillna('No')

    df['sex'] = df['sex'].fillna('Unknown')

    # Nullable Int64, not the float64 pandas upcasts to the moment one row is NULL
    # — otherwise a RIS order id exports as "8821.0" and an age as "45.0", which
    # looks like a rounding artefact and breaks a lookup pasted back into the RIS.
    for col in ('age_at_scheduled', 'days_notice', 'order_dbid', 'linked_id'):
        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Int64')

    return df[[k for k, _ in _CANCELLED_EXPORT_COLUMNS]]


@report_27_bp.route("/report/27/export-cancelled", methods=["POST"])
@login_required
def export_cancelled_exams():
    start, end = _export_period()
    chosen = _chosen(request.values, _PANEL)

    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_27_cancelled',
              detail={'from': start, 'to': end, 'filters': chosen})

    df = get_cancelled_exams(start, end, chosen)
    df.columns = [label for _, label in _CANCELLED_EXPORT_COLUMNS]
    return _csv(df, f"Cancelled_Exams_{start}_to_{end}.csv")


@report_27_bp.route("/report/27/export", methods=["POST"])
@login_required
def export_report_27():
    start, end = _export_period()
    chosen = _chosen(request.values, _PANEL)
    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_27',
              detail={'from': start, 'to': end, 'filters': chosen})
    return _csv(get_report_data(start, end, chosen), f"Audit_Export_{start}.csv")


def _csv(df, filename):
    """A frame as a CSV download whose text cells stay text (utils/safe_export.py)."""
    return Response(csv_frame(df).to_csv(index=False), mimetype="text/csv",
                    headers={"Content-Disposition": attachment(filename)})

# ── Self-register ─────────────────────────────────────────────
from routes.report_registry import register_report
register_report(27, report_27_bp, report_27, export_report_27)
