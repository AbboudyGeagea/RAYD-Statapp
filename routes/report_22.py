import io
import csv
import logging
from datetime import date, timedelta
from flask import Blueprint, abort, render_template, request, Response, stream_with_context
from flask_login import login_required
from sqlalchemy import text
from db import db, get_report_start_date
from utils.safe_export import attachment, csv_row
from utils.site_db import current_engine
from utils.report_filters import REPORTS_WITHOUT_IMAGES_AES, panel_filters, picked, picked_sql
from utils.site_db import served_site_id   # the site this database serves (item 13a)
from utils.ae_display import ae_display_sql

report_22_bp = Blueprint("report_22", __name__)

# Rows that are never radiology exams, applied inside every base_data CTE below.
# SR/OT are PACS objects and BMD is out of this report's scope (unchanged). The
# CARD family is cardiology tagged on the shared SJH gateway AEs: ETL Phase 2c
# purges it, but that phase only runs when listed in RAYD_ETL_PHASES (it was
# missing from LAUMC's list as of 2026-09-21), so the report guards it as well.
# It has to test s.study_modality, not the mapped modality -- the gateway AEs map
# to one modality for all their traffic, so the CARD tag only survives on the study.
#
# Reports without images are counted aside (operator, 2026-11-05), the same as
# Report 23: see _count_reports_without_images.
_NO_IMAGE_AES_SQL = ", ".join(f"'{ae}'" for ae in REPORTS_WITHOUT_IMAGES_AES)
_BASE_EXCLUSIONS = f"""
    COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'OT', 'BMD')
    AND UPPER(TRIM(COALESCE(s.study_modality, ''))) NOT IN ('CARD', 'SJH_CARD', 'CARDUS', 'SJHCARD')
    AND UPPER(TRIM(COALESCE(s.storing_ae, ''))) NOT IN ({_NO_IMAGE_AES_SQL})
"""

def _iso_date(value):
    """A yyyy-mm-dd date from the form, or None when absent; anything else is a 400, so a
    request value never reaches a query, a file name or a header unchecked."""
    if value in (None, ""):
        return None
    try:
        return date.fromisoformat(str(value).strip()).isoformat()
    except ValueError:
        abort(400, description="Dates are yyyy-mm-dd.")


_XLSX_MAX_ROWS = 1_048_576 - 3


def _export_allowed():
    """The licence's export switch, checked before any query runs. None when allowed,
    else the 403 response."""
    from flask import current_app, jsonify
    from routes.registry import check_license_limit
    ok, msg = check_license_limit(current_app, 'export')
    return None if ok else (jsonify({"error": msg}), 403)


def get_where_params(form):
    start_date = _iso_date(form.get("start_date"))
    end_date = _iso_date(form.get("end_date"))
    where = "WHERE study_date BETWEEN :start AND :end"
    params = {"start": start_date, "end": end_date}
    
    # NOTE: comparisons use UPPER(TRIM(...)) on both sides. The dropdown options
    # (routes/report_cache.py:get_filter_options) are sourced from the same raw
    # columns and are TRIM'd the same way, so values round-trip correctly even
    # when the underlying ETL data carries incidental case/whitespace variance
    # (e.g. Oracle CHAR-padding on study_status, or mixed-case storing_ae).
    # Multi-select (operator request 2026-09-18): each sidebar filter is a
    # <select multiple>, so the user ctrl-clicks several values and they are OR'd
    # together, the same way Reports 25, 34 and 36 do (utils.report_filters.picked).
    #
    # The picked values are normalised IN SQL (utils.report_filters.picked_sql), with
    # the very expression the column side uses, so the two can never disagree. They
    # used to be normalised in Python with str.strip(), which also removes tabs and
    # non-breaking spaces while SQL TRIM removes spaces only.
    #
    # getlist() on a plain string value returns a 1-element list, so a bookmarked URL
    # from before this change (?f_ae=CT99) keeps working untouched.
    #
    # Each filter also takes <field>_mode = include | exclude (operator request
    # 2026-10-03, e.g. "everything except CARD"). Absent means include, so old
    # bookmarks are unaffected. Exclude COALESCEs the column to '' so rows with a
    # NULL value stay in -- a bare NOT IN would drop them, since NULL NOT IN (...)
    # is NULL, not TRUE.
    for field, active, col, bind in (
        ("f_class",  "f_class_active",  "patient_class", "p_classes"),
        ("f_sex",    "f_sex_active",    "sex",           "sexes"),
        ("f_status", "f_status_active", "study_status",  "statuses"),
        ("f_mod",    "f_mod_active",    "modality",      "modalities"),
        ("f_ae",     "f_ae_active",     "storing_ae",    "aetitles"),
    ):
        if form.get(active) != "on":
            continue
        chosen = picked(form, field)
        if not chosen:
            continue
        if form.get(f"{field}_mode") == "exclude":
            where += f" AND COALESCE(UPPER(TRIM({col})), '') NOT IN {picked_sql(bind)}"
        else:
            where += f" AND UPPER(TRIM({col})) IN {picked_sql(bind)}"
        params[bind] = chosen

    # LAUMC site rule (operator instruction, 2026-07-26): reports show RH (main
    # site) only, SJH excluded, for now. etl_didb_studies.site_id is never
    # actually populated by the ETL, so site is resolved via the device instead:
    # storing_ae -> aetitle_modality_map.site_id (same pattern as report_25 /
    # utils/report_filters.py). Not the raw PACS SITE_ID: double reading stamps RH
    # mammography with site '1' (SENO1, operator 2026-11-05: 167 of 183 studies in
    # October 2026, all on RH RIS orders). site_clause must be appended inside each
    # base_data CTE's WHERE, where the `m` (aetitle_modality_map) alias is in
    # scope -- the outer `where` string here runs against base_data's already
    # de-aliased column list, which doesn't carry site_id.
    rh_site_id = served_site_id()
    site_clause = ""
    if rh_site_id is not None:
        params["rh_site_id"] = rh_site_id
        site_clause = " AND m.site_id = :rh_site_id"

    return where, params, site_clause


def _month_starts(start, end):
    """First day of every calendar month the [start, end] range touches, so the
    volume table shows a column for a month even when it had zero studies."""
    m = date.fromisoformat(str(start)[:10]).replace(day=1)
    last = date.fromisoformat(str(end)[:10])
    out = []
    while m <= last:
        out.append(m)
        m = (m.replace(day=28) + timedelta(days=4)).replace(day=1)
    return out


def _count_reports_without_images(start, end):
    """Studies counted aside for the date range. Only the date range applies: the
    sidebar filters describe imaging studies, as on Report 23's tile."""
    return int(db.session.execute(text("""
        SELECT COUNT(*)
        FROM etl_didb_studies s
        WHERE UPPER(TRIM(COALESCE(s.storing_ae, ''))) = ANY(:aes)
          AND s.study_date BETWEEN :start AND :end
    """), {"aes": list(REPORTS_WITHOUT_IMAGES_AES), "start": start, "end": end}).scalar() or 0)


def _build_volume(cte, where, params):
    """Modality x month volume, in two units side by side.

    studies -- PACS studies, the same count as the rest of this report.
    exams   -- what the RIS counts. The RIS has one row per scheduled procedure
               step, PACS one per study, so a CT abdomen + pelvis is two RIS exams
               and one PACS study (report_27's notes measured the gap at ~17% on
               LAUMC RH). Each PACS study therefore counts once per RIS exam that
               reached exam-done or later (etl_orders.order_status = 'CM') and is
               attached to it -- etl_orders' enrichment pass attaches linked
               siblings via linked_id. A study with no such exam (walk-in,
               imported CD, RIS status lagging) still counts 1: the images exist.
               Two PACS copies of one accession collapse to one exam, on the copy
               with the most images.
    """
    rows = db.session.execute(text(f"""
        {cte},
        scoped AS (
            SELECT study_db_uid,
                   DATE_TRUNC('month', study_date)::date AS ym,
                   COALESCE(modality, 'UNMAPPED') AS modality,
                   COALESCE(NULLIF(TRIM(accession_number), ''), 'uid:' || study_db_uid) AS exam_key,
                   COALESCE(number_of_study_images, 0) AS images
            FROM base_data {where}
        ),
        ris AS (
            SELECT o.study_db_uid, COUNT(*) AS n
            FROM etl_orders o
            JOIN scoped sc ON sc.study_db_uid = o.study_db_uid
            WHERE o.order_status = 'CM'
            GROUP BY o.study_db_uid
        ),
        units AS (
            SELECT DISTINCT ON (sc.exam_key)
                   sc.ym, sc.modality,
                   MAX(r.n) OVER w AS ris_n
            FROM scoped sc
            LEFT JOIN ris r ON r.study_db_uid = sc.study_db_uid
            WINDOW w AS (PARTITION BY sc.exam_key)
            ORDER BY sc.exam_key, sc.images DESC
        ),
        studies AS (
            SELECT ym, modality, COUNT(*) AS n FROM scoped GROUP BY 1, 2
        ),
        exams AS (
            SELECT ym, modality, SUM(COALESCE(ris_n, 1)) AS n FROM units GROUP BY 1, 2
        )
        SELECT COALESCE(s.ym, e.ym), COALESCE(s.modality, e.modality),
               COALESCE(s.n, 0), COALESCE(e.n, 0)
        FROM studies s
        FULL JOIN exams e ON e.ym = s.ym AND e.modality = s.modality
    """), params).fetchall()

    try:
        months = _month_starts(params["start"], params["end"])
    except (KeyError, TypeError, ValueError):
        months = sorted({r[0] for r in rows})

    cells = {}
    for ym, mod, n_studies, n_exams in rows:
        cells.setdefault(mod, {})[ym] = (int(n_studies), int(n_exams))
    mods = sorted(cells, key=lambda m: -sum(v[1] for v in cells[m].values()))

    out_rows = [
        {"modality": m,
         "studies": [cells[m].get(ms, (0, 0))[0] for ms in months],
         "exams":   [cells[m].get(ms, (0, 0))[1] for ms in months]}
        for m in mods
    ]
    return {
        "labels": [ms.strftime("%b %Y") for ms in months],
        "rows": out_rows,
        "total_studies": sum(sum(r["studies"]) for r in out_rows),
        "total_exams": sum(sum(r["exams"]) for r in out_rows),
        "reports_without_images": _count_reports_without_images(params["start"], params["end"]),
    }


# Report 22's dropdowns on the shared left panel: its own parameter names, which
# get_where_params reads (f_mod, f_mod_active, f_mod_mode, ...).
_PANEL = {
    "f_status": ("f_status_active", "Study Status", "statuses"),
    "f_mod":    ("f_mod_active",    "Modality",     "modalities"),
    "f_ae":     ("f_ae_active",     "RIS Room",     "rooms"),
}


def _base_sql(site_clause):
    """The studies every Report 22 figure starts from (base_data): the page and the rows
    exported behind its charts (export_rows) read the same, so they always agree."""
    return """
        SELECT
            s.study_db_uid, s.procedure_code, s.study_date, s.storing_ae, s.study_description,
            m.modality, s.study_status, s.patient_db_uid, p.sex, p.age_group,
            s.patient_class,
            s.age_at_exam,
            s.accession_number, s.number_of_study_images,
            COALESCE(NULLIF(TRIM(CONCAT_WS(' ', s.referring_physician_first_name, s.referring_physician_last_name)), ''), 'Unknown') as physician,
            s.patient_location, p.fallback_id as patient_id,
            -- Display label: the RIS room name, else the AE (utils.ae_display).
            """ + ae_display_sql('m', 's.storing_ae') + """ as ae_station_name,
            COALESCE(NULLIF(TRIM(pm.procedure_name),''), s.procedure_code) as proc_display_name
        FROM etl_didb_studies s
        LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))
        LEFT JOIN procedure_duration_map pm ON UPPER(TRIM(s.procedure_code)) = UPPER(TRIM(pm.procedure_code))
        LEFT JOIN etl_patient_view p ON p.patient_db_uid::TEXT = s.patient_db_uid::TEXT
        WHERE """ + _BASE_EXCLUSIONS + site_clause


@report_22_bp.route("/report/22", methods=["GET", "POST"])
@login_required
def report_22():
    go_live = get_report_start_date() or date(2025, 1, 1)
    today = date.today()
    start_date = request.values.get("start_date", go_live.strftime('%Y-%m-%d'))
    end_date = request.values.get("end_date", today.strftime('%Y-%m-%d'))

    # Loaded asynchronously via /api/filter-options — not blocking here.
    status_list = mod_list = ae_list = []

    filters = {
        "f_class_active": request.values.get("f_class_active") == "on",
        "f_sex_active": request.values.get("f_sex_active") == "on",
        "f_status_active": request.values.get("f_status_active") == "on",
        "f_mod_active": request.values.get("f_mod_active") == "on",
        "f_ae_active": request.values.get("f_ae_active") == "on",
        # Lists now, joined with '||' in the template for data-selected — the
        # delimiter the shared loader in _header.html already splits on.
        "p_class": request.values.getlist("f_class"),
        "sex": request.values.getlist("f_sex"),
        "status": request.values.getlist("f_status"),
        "mod": request.values.getlist("f_mod"),
        "ae": request.values.getlist("f_ae"),
        "status_mode": request.values.get("f_status_mode", "include"),
        "mod_mode": request.values.get("f_mod_mode", "include"),
        "ae_mode": request.values.get("f_ae_mode", "include"),
    }

    run_report = 'start_date' in request.values
    data = {}

    if run_report:
        from utils.audit import log_event
        log_event('report_run', category='report', resource_type='report_22',
                  detail={'from': start_date, 'to': end_date,
                          'modality': filters.get('mod'), 'ae': filters.get('ae'),
                          'modality_mode': filters.get('mod_mode'),
                          'ae_mode': filters.get('ae_mode')})
        where, params, site_clause = get_where_params(request.values)

        # hl7_orders.linked_* (read by the orphan count below) come from migration 0010; a
        # request never runs DDL (CLAUDE.md rule 1, security review 2026-12-14).
        base_sql = _base_sql(site_clause)

        cte = f"WITH base_data AS ({base_sql})"

        # 1. Base Stats
        res_status = db.session.execute(text(f"{cte} SELECT COALESCE(study_status, 'N/A'), COUNT(*) FROM base_data {where} GROUP BY 1"), params).fetchall()
        
        # 2. Top Physicians (Study Count)
        res_phys = db.session.execute(text(f"{cte} SELECT physician, COUNT(*) FROM base_data {where} GROUP BY 1 ORDER BY 2 DESC LIMIT 10"), params).fetchall()

        # 2b. Top Physicians (UNIQUE Patient Count)
        res_phys_unique = db.session.execute(text(f"{cte} SELECT physician, COUNT(DISTINCT patient_id) FROM base_data {where} GROUP BY 1 ORDER BY 2 DESC LIMIT 10"), params).fetchall()
        
        # 2c. PHYSICIAN CHURN — respects date filter, requires minimum volume
        res_phys_trend = db.session.execute(text(f"""
            {cte},
            monthly AS (
                SELECT physician,
                       DATE_TRUNC('month', study_date) AS month,
                       COUNT(*) AS vol
                FROM base_data {where}
                AND UPPER(physician) != 'UNKNOWN'
                GROUP BY 1, 2
            ),
            with_lag AS (
                SELECT physician, month, vol,
                       LAG(vol) OVER (PARTITION BY physician ORDER BY month) AS prev_vol,
                       ROW_NUMBER() OVER (PARTITION BY physician ORDER BY month DESC) AS rn
                FROM monthly
            )
            SELECT physician, vol AS current_vol, prev_vol,
                   ROUND(((vol - prev_vol)::numeric / NULLIF(prev_vol, 0)) * 100, 1) AS pct_change
            FROM with_lag
            WHERE rn = 1
              AND prev_vol IS NOT NULL
              AND prev_vol >= 5
              AND vol < prev_vol
            ORDER BY pct_change ASC LIMIT 10
        """), params).fetchall()

        # 2c2. PREDICTIVE CHURN — active physicians with a declining trend across the period
        # Splits the selected date range into first and second half; flags those whose
        # second-half average dropped ≥25% below their first-half average while still active.
        try:
            res_at_risk = db.session.execute(text(f"""
                {cte},
                monthly AS (
                    SELECT physician,
                           DATE_TRUNC('month', study_date) AS month,
                           COUNT(*) AS vol
                    FROM base_data {where}
                    AND UPPER(physician) != 'UNKNOWN'
                    GROUP BY 1, 2
                ),
                ranked AS (
                    SELECT *,
                           ROW_NUMBER() OVER (PARTITION BY physician ORDER BY month) AS rn,
                           COUNT(*) OVER (PARTITION BY physician) AS total_months
                    FROM monthly
                ),
                split AS (
                    SELECT physician,
                           ROUND(AVG(CASE WHEN rn <= total_months / 2 THEN vol END)::numeric, 1) AS first_half_avg,
                           ROUND(AVG(CASE WHEN rn >  total_months / 2 THEN vol END)::numeric, 1) AS second_half_avg,
                           SUM(vol)            AS total_refs,
                           COUNT(DISTINCT month) AS active_months,
                           ROUND(AVG(vol)::numeric, 1) AS avg_monthly
                    FROM ranked
                    GROUP BY physician
                    HAVING COUNT(*) >= 3 AND SUM(vol) >= 15
                ),
                last_ref AS (
                    SELECT physician, MAX(study_date) AS last_ref_date
                    FROM base_data {where}
                    AND UPPER(physician) != 'UNKNOWN'
                    GROUP BY physician
                )
                SELECT s.physician,
                       s.first_half_avg,
                       s.second_half_avg,
                       s.total_refs,
                       s.active_months,
                       s.avg_monthly,
                       l.last_ref_date,
                       (CURRENT_DATE - l.last_ref_date::date) AS days_since_last,
                       ROUND(((s.second_half_avg - s.first_half_avg) / NULLIF(s.first_half_avg, 0)) * 100, 1) AS trend_pct
                FROM split s
                JOIN last_ref l ON l.physician = s.physician
                WHERE s.second_half_avg < s.first_half_avg * 0.75
                  AND l.last_ref_date >= CAST(:end AS date) - INTERVAL '90 days'
                ORDER BY trend_pct ASC
                LIMIT 3
            """), params).fetchall()
        except Exception:
            db.session.rollback()
            res_at_risk = []

        # 2d. Physician → modality breakdown (top 10 physicians, their modality split)
        res_phys_mod = db.session.execute(text(f"""
            {cte}
            SELECT physician, COALESCE(modality, 'UNMAPPED') as mod, COUNT(*) as cnt
            FROM base_data {where}
            AND UPPER(physician) != 'UNKNOWN'
            GROUP BY 1, 2
            ORDER BY 1, 3 DESC
        """), params).fetchall()

        # 2e. Average age per physician (top 10 by volume, exclude Unknown, outliers removed)
        res_phys_age = db.session.execute(text(f"""
            {cte}
            SELECT physician, ROUND(AVG(age_at_exam)::numeric, 1) as avg_age, COUNT(*) as cnt
            FROM base_data {where}
            AND UPPER(physician) != 'UNKNOWN'
            AND age_at_exam BETWEEN 0 AND 110
            GROUP BY 1
            HAVING COUNT(*) >= 5
            ORDER BY cnt DESC LIMIT 15
        """), params).fetchall()

        # Consolidated: both age outlier counts in a single query using FILTER
        age_phys_counts = db.session.execute(text(f"""
            {cte}
            SELECT
                COUNT(*) FILTER (WHERE UPPER(physician) != 'UNKNOWN' AND age_at_exam IS NOT NULL)   AS total,
                COUNT(*) FILTER (WHERE UPPER(physician) != 'UNKNOWN' AND age_at_exam BETWEEN 0 AND 110) AS clean
            FROM base_data {where}
        """), params).fetchone()
        age_phys_outliers = int(age_phys_counts[0] or 0) - int(age_phys_counts[1] or 0)

        # 2f. Age distribution per procedure code (top 20 by volume, outliers removed)
        res_proc_age = db.session.execute(text(f"""
            {cte}
            SELECT
                proc_display_name,
                ROUND(AVG(age_at_exam)::numeric, 1)                                           AS avg_age,
                ROUND(MIN(age_at_exam)::numeric, 1)                                           AS min_age,
                ROUND(MAX(age_at_exam)::numeric, 1)                                           AS max_age,
                ROUND(PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY age_at_exam)::numeric, 1) AS p25,
                ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY age_at_exam)::numeric, 1) AS p50,
                ROUND(PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY age_at_exam)::numeric, 1) AS p75,
                COUNT(*)                                                                       AS cnt
            FROM base_data {where}
            AND procedure_code IS NOT NULL
            AND age_at_exam BETWEEN 0 AND 110
            GROUP BY 1
            HAVING COUNT(*) >= 5
            ORDER BY cnt DESC LIMIT 20
        """), params).fetchall()

        orphan_count = db.session.execute(text("""
            SELECT COUNT(*)
            FROM hl7_orders ho
            LEFT JOIN etl_didb_studies s ON s.accession_number = ho.accession_number
            WHERE COALESCE(ho.scheduled_datetime::date, ho.received_at::date) BETWEEN :start AND :end
              AND COALESCE(ho.order_status, '') NOT IN ('CA')
              -- The HIS's orders (live 2026-11-18) carry no accession, only the HIS order
              -- number: each would read as an orphan. HIS vs RIS is item 1 (Report 27).
              AND ho.accession_number IS NOT NULL
              AND s.accession_number IS NULL
              AND ho.linked_accession_number IS NULL
              AND ho.linked_study_db_uid IS NULL
        """), params).scalar() or 0
        data['orphan_order_count'] = int(orphan_count)

        # Consolidated: proc age outlier counts in a single query
        age_proc_counts = db.session.execute(text(f"""
            {cte}
            SELECT
                COUNT(*) FILTER (WHERE procedure_code IS NOT NULL AND age_at_exam IS NOT NULL)          AS total,
                COUNT(*) FILTER (WHERE procedure_code IS NOT NULL AND age_at_exam BETWEEN 0 AND 110)    AS clean
            FROM base_data {where}
        """), params).fetchone()
        age_proc_outliers = int(age_proc_counts[0] or 0) - int(age_proc_counts[1] or 0)

        # 2g. Study status breakdown per top physician
        res_phys_status = db.session.execute(text(f"""
            {cte}
            SELECT physician, COALESCE(study_status, 'Unknown') as status, COUNT(*) as cnt
            FROM base_data {where}
            AND UPPER(physician) != 'UNKNOWN'
            GROUP BY 1, 2
        """), params).fetchall()

        # 2h. Procedures per modality
        res_proc_mod = db.session.execute(text(f"""
            {cte}
            SELECT
                COALESCE(modality, 'UNMAPPED') AS modality,
                -- Fall back to the procedure DESCRIPTION (proc_display_name, already
                -- resolved in base_data) rather than the bare RIS/PACS code when the
                -- study carries no DICOM StudyDescription.
                COALESCE(NULLIF(TRIM(study_description), ''), proc_display_name, 'N/A') AS procedure,
                COUNT(*) AS cnt
            FROM base_data {where}
            GROUP BY 1, 2
            ORDER BY modality, cnt DESC
        """), params).fetchall()

        # Build grouped structure: {modality: [(procedure, count), ...]}
        proc_mod_grouped = {}
        proc_mod_modalities = []
        for mod, proc, cnt in res_proc_mod:
            if mod not in proc_mod_grouped:
                proc_mod_grouped[mod] = []
                proc_mod_modalities.append(mod)
            proc_mod_grouped[mod].append({"procedure": proc, "cnt": int(cnt)})

        # 3. Demographics — count excluded records before filtering
        dq_counts = db.session.execute(text(f"""
            {cte}
            SELECT
                COUNT(*)                                                              AS total,
                COUNT(*) FILTER (WHERE sex IN ('M', 'F'))                             AS valid_sex,
                COUNT(*) FILTER (WHERE age_at_exam BETWEEN 0 AND 110)                 AS valid_age,
                COUNT(*) FILTER (WHERE sex IN ('M', 'F')
                                   AND age_at_exam BETWEEN 0 AND 110)                AS both_valid
            FROM base_data {where}
        """), params).fetchone()
        gender_excluded   = int(dq_counts[0] or 0) - int(dq_counts[1] or 0)
        age_excl_negative = int(dq_counts[0] or 0) - int(dq_counts[2] or 0)

        # Only M/F and age 0–110 included in charts
        res_demo = db.session.execute(text(f"""
            {cte}
            SELECT COALESCE(age_group, 'Unknown'), sex, COUNT(*)
            FROM base_data {where}
            AND sex IN ('M', 'F')
            AND age_at_exam BETWEEN 0 AND 110
            GROUP BY 1, 2
        """), params).fetchall()

        gender_counts = {"M": 0, "F": 0}
        age_map = {}
        for age, sex, count in res_demo:
            if sex in gender_counts: gender_counts[sex] += count
            age_map[age] = age_map.get(age, 0) + count

        # 4. Tree Flow Logic
        res_flow = db.session.execute(text(f"{cte} SELECT COALESCE(modality, 'UNMAPPED'), COALESCE(ae_station_name, 'Unknown AE'), COALESCE(study_description, 'No Description'), COUNT(*) FROM base_data {where} GROUP BY 1, 2, 3"), params).fetchall()

        total_vol = 0
        mod_map = {}
        for mod, ae, desc, count in res_flow:
            total_vol += count
            if mod not in mod_map: mod_map[mod] = {"count": 0, "aes": {}}
            if ae not in mod_map[mod]["aes"]: mod_map[mod]["aes"][ae] = {"count": 0, "procs": {}}
            mod_map[mod]["aes"][ae]["procs"][desc] = mod_map[mod]["aes"][ae]["procs"].get(desc, 0) + count
            mod_map[mod]["aes"][ae]["count"] += count
            mod_map[mod]["count"] += count

        final_tree = {"name": f"TOTAL\n{total_vol}", "children": []}
        for m_name, m_data in mod_map.items():
            m_node = {"name": f"{m_name}\n{m_data['count']}", "children": []}
            for ae_name, ae_data in m_data["aes"].items():
                ae_node = {"name": f"{ae_name}\n({ae_data['count']})", "children": []}
                top_procs = sorted(ae_data["procs"].items(), key=lambda x: x[1], reverse=True)[:5]
                for p_name, p_count in top_procs:
                    ae_node["children"].append({"name": f"{p_name}: {p_count}"})
                m_node["children"].append(ae_node)
            final_tree["children"].append(m_node)

        # Build physician → modality stacked bar data
        phys_mod_map = {}
        all_mods = set()
        for phys, mod, cnt in res_phys_mod:
            phys_mod_map.setdefault(phys, {})[mod] = cnt
            all_mods.add(mod)
        # Keep top 10 physicians by total volume
        top10_phys = sorted(phys_mod_map, key=lambda p: sum(phys_mod_map[p].values()), reverse=True)[:10]
        all_mods = sorted(all_mods)

        phys_status_map = {}
        all_statuses_set = set()
        for phys, status, cnt in res_phys_status:
            phys_status_map.setdefault(phys, {})[status] = cnt
            all_statuses_set.add(status)
        top10_phys_st = sorted(phys_status_map, key=lambda p: sum(phys_status_map[p].values()), reverse=True)[:10]
        all_statuses_list = sorted(all_statuses_set)

        # 5. Modality x month volume (studies vs RIS-matched exams)
        try:
            volume = _build_volume(cte, where, params)
        except Exception as e:
            db.session.rollback()
            logging.warning(f"report_22 volume table failed: {e}")
            volume = {"error": True}

        data = {
            "volume": volume,
            "stat_c": {r[0]: r[1] for r in res_status},
            "phys_c": {r[0]: r[1] for r in res_phys},
            "phys_unique": {r[0]: r[1] for r in res_phys_unique},
            "phys_churn": [{"name": r[0], "cur": r[1], "prev": r[2], "change": r[3]} for r in res_phys_trend],
            "at_risk": [
                {
                    "name":           r[0],
                    "first_half_avg": float(r[1] or 0),
                    "second_half_avg":float(r[2] or 0),
                    "total_refs":     int(r[3] or 0),
                    "active_months":  int(r[4] or 0),
                    "avg_monthly":    float(r[5] or 0),
                    "last_ref_date":  str(r[6])[:10] if r[6] else "—",
                    "days_since":     int(r[7] or 0),
                    "trend_pct":      float(r[8] or 0),
                    "risk_level":     "high" if float(r[8] or 0) <= -40 else "medium",
                }
                for r in res_at_risk
            ],
            "tree_data": [final_tree],
            "gender_data": [{"name": k, "value": v} for k, v in gender_counts.items() if v > 0],
            "age_labels": sorted(age_map.keys()),
            "age_values": [age_map[a] for a in sorted(age_map.keys())],
            "phys_mod": {
                "physicians": top10_phys,
                "modalities": all_mods,
                "series": [
                    {"name": mod, "data": [phys_mod_map.get(p, {}).get(mod, 0) for p in top10_phys]}
                    for mod in all_mods
                ]
            },
            "phys_age": [{"name": r[0], "avg_age": float(r[1]) if r[1] else 0} for r in res_phys_age],
            "proc_age": [{"code": r[0], "avg_age": float(r[1]) if r[1] else 0, "min_age": float(r[2]) if r[2] else 0, "max_age": float(r[3]) if r[3] else 0, "p25": float(r[4]) if r[4] else 0, "p50": float(r[5]) if r[5] else 0, "p75": float(r[6]) if r[6] else 0, "cnt": int(r[7])} for r in res_proc_age],
            "age_phys_outliers": age_phys_outliers,
            "age_proc_outliers": age_proc_outliers,
            "gender_excluded": gender_excluded,
            "age_excl_negative": age_excl_negative,
            "phys_status": {
                "physicians": top10_phys_st,
                "statuses": all_statuses_list,
                "series": [
                    {"name": s, "data": [phys_status_map.get(p, {}).get(s, 0) for p in top10_phys_st]}
                    for s in all_statuses_list
                ]
            },
            "proc_per_modality": {
                "modalities": proc_mod_modalities,
                "groups": {m: proc_mod_grouped[m] for m in proc_mod_modalities},
            },
        }

    # The shared left panel, with Report 22's own parameter names (get_where_params reads
    # them) and its Include / Exclude choice per filter.
    panel = panel_filters(request.values, specs=_PANEL, modes=True)
    return render_template("report_22.html", data=data, filters=filters, panel=panel, run_report=run_report, display_start=start_date, display_end=end_date, status_list=status_list, mod_list=mod_list, ae_list=ae_list)



@report_22_bp.route("/report/22/status-drilldown", methods=["POST"])
@login_required
def status_drilldown_22():
    """Return studies for a given status as JSON (for click-through on the status chart)."""
    from flask import jsonify
    status = request.form.get("status", "")
    export = request.form.get("export") == "1"
    if export:
        denied = _export_allowed()
        if denied:
            return denied

    # Reuse the shared filter builder so drilldown respects active filters
    where, params, site_clause = get_where_params(request.form)

    rows = db.session.execute(text(f"""
        WITH base_data AS (
            SELECT
                s.study_db_uid,
                COALESCE(p.fallback_id, '') AS patient_id,
                s.study_date,
                COALESCE(m.modality, 'N/A') AS modality,
                s.storing_ae,
                COALESCE(s.procedure_code, 'N/A') AS procedure_code,
                COALESCE(s.study_description, '') AS description,
                COALESCE(s.storing_ae, 'N/A') AS ae,
                -- Display label: the RIS room name, else the AE (utils.ae_display).
                {ae_display_sql('m', "COALESCE(s.storing_ae, 'N/A')")} AS ae_station_name,
                COALESCE(NULLIF(TRIM(pm.procedure_name),''), s.procedure_code, 'N/A') AS proc_display_name,
                s.study_status, s.patient_class, p.sex,
                COALESCE(NULLIF(TRIM(CONCAT_WS(' ',
                    s.referring_physician_first_name,
                    s.referring_physician_last_name)), ''), 'Unknown') AS physician
            FROM etl_didb_studies s
            LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))
            LEFT JOIN procedure_duration_map pm ON UPPER(TRIM(s.procedure_code)) = UPPER(TRIM(pm.procedure_code))
            LEFT JOIN etl_patient_view p ON p.patient_db_uid::TEXT = s.patient_db_uid::TEXT
            WHERE {_BASE_EXCLUSIONS}
              {site_clause}
        )
        SELECT study_db_uid, patient_id, study_date, modality,
               procedure_code, description, ae, physician, ae_station_name, proc_display_name
        FROM base_data {where}
          AND UPPER(study_status) = UPPER(:status)
        ORDER BY study_date DESC
        LIMIT 500
    """), {**params, "status": status}).fetchall()

    if export:
        from utils.audit import log_event
        log_event('report_export', category='report', resource_type='report_22',
                  detail={'chart': 'status', 'status': status[:60], 'rows': len(rows),
                          'from': params.get('start'), 'to': params.get('end')})
        def generate():
            out = io.StringIO()
            w = csv.writer(out)
            w.writerow(["Study UID", "Patient ID", "Date", "Modality", "Procedure", "Procedure Description",
                        "Description", "AE", "Station Name", "Physician"])
            yield out.getvalue(); out.seek(0); out.truncate(0)
            for r in rows:
                w.writerow(csv_row([r[0], r[1], r[2], r[3], r[4], r[9], r[5], r[6], r[8], r[7]]))
                yield out.getvalue(); out.seek(0); out.truncate(0)
        filename = f"{status}_studies_{params['start']}_to_{params['end']}.csv"
        return Response(stream_with_context(generate()), mimetype="text/csv",
                        headers={"Content-Disposition": attachment(filename)})

    studies = [
        {"uid": r[0], "patient_id": r[1], "date": str(r[2]), "modality": r[3],
         "procedure": r[4], "description": r[5], "ae": r[6], "physician": r[7],
         "station_name": r[8], "procedure_display": r[9]}
        for r in rows
    ]
    return jsonify({"status": status, "count": len(studies), "studies": studies})


@report_22_bp.route("/report/22/export", methods=["POST"])
@login_required
def export_report_22():
    denied = _export_allowed()
    if denied:
        return denied
    where, params, site_clause = get_where_params(request.form)
    # Optional modality filter via URL query param or form field
    export_mod = request.values.get("modality", "").strip()
    mod_clause = ""
    if export_mod:
        mod_clause = " AND UPPER(COALESCE(modality, '')) = UPPER(:export_mod)"
        params["export_mod"] = export_mod
    sql = text(f"""
        WITH base_data AS (
            -- storing_ae is not exported, but get_where_params' AE filter reads it.
            SELECT s.study_date, s.patient_class, s.storing_ae,
                   COALESCE(m.modality, s.study_modality) AS modality,
                   p.sex, s.study_status, s.patient_location,
                   TRIM(CONCAT_WS(' ', s.referring_physician_first_name, s.referring_physician_last_name)) as physician,
                   p.fallback_id as patient_id
            FROM etl_didb_studies s
            LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))
            LEFT JOIN etl_patient_view p ON p.patient_db_uid::TEXT = s.patient_db_uid::TEXT
            WHERE {_BASE_EXCLUSIONS}
              {site_clause}
        )
        SELECT study_date, COALESCE(patient_class, 'N/A'), COALESCE(modality, 'N/A'), COALESCE(sex, 'U'),
               COALESCE(study_status, 'N/A'), COALESCE(patient_location, 'N/A'), COALESCE(physician, 'Unknown'),
               patient_id
        FROM base_data {where}{mod_clause} ORDER BY study_date DESC
    """)
    
    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_22',
              detail={'chart': 'raw', 'modality': export_mod[:30] or None,
                      'from': params.get('start'), 'to': params.get('end')})

    def generate():
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(['Date', 'Class', 'Modality', 'Sex', 'Status', 'Location', 'Physician', 'PatientID'])
        yield output.getvalue()
        output.seek(0); output.truncate(0)
        with current_engine().connect() as conn:
            result = conn.execution_options(stream_results=True).execute(sql, params)
            for row in result:
                writer.writerow(csv_row(row))
                yield output.getvalue()
                output.seek(0); output.truncate(0)

    mod_suffix = f"_{export_mod}" if export_mod else ""
    return Response(stream_with_context(generate()), mimetype="text/csv",
                    headers={"Content-disposition": attachment(f"raw_data{mod_suffix}.csv")})

@report_22_bp.route("/report/22/rows", methods=["POST"])
@login_required
def export_rows():
    """The rows behind a chart, as .xlsx (operator, 2026-11-26: "make it exportable per chart
    what are the exams, MRN, procedure code, desc, accession"), on the panel's filters.

    chart=studies  one row per PACS study: the Modality > Room tree, and the volume table with
                   "Count linked exams" off. Its row count is the screen's number.
    chart=exams    one row per unit the volume table counts with "Count linked exams" on, by the
                   very rule of _build_volume: per accession, the copy with the most images is
                   shown and each finished RIS exam (etl_orders 'CM') of the copy with the most of
                   them is one row; an accession with none is one row of its own.
    """
    import xlsxwriter
    from flask import abort
    from flask_login import current_user
    from utils.roles import can_open_report

    if not can_open_report(current_user, 22):          # the rows carry MRNs: Report 22's own access
        abort(403)
    denied = _export_allowed()
    if denied:
        return denied
    chart = request.values.get("chart", "studies")
    if chart not in ("studies", "exams"):
        return Response("chart is studies or exams", status=400)
    where, params, site_clause = get_where_params(request.form)
    cte = f"WITH base_data AS ({_base_sql(site_clause)})"
    if chart == "studies":
        sql = f"""{cte}
            SELECT study_date, COALESCE(modality, 'UNMAPPED'), ae_station_name, storing_ae,
                   accession_number, patient_id, procedure_code, study_description, study_status,
                   number_of_study_images
            FROM base_data {where}
            ORDER BY study_date, ae_station_name, accession_number"""
        headers = ["Study date", "Modality", "Room", "AE title", "Accession", "MRN", "Procedure code",
                   "Procedure (PACS description)", "Study status", "Images"]
    else:
        sql = f"""{cte},
            scoped AS (
                SELECT *, COALESCE(NULLIF(TRIM(accession_number), ''), 'uid:' || study_db_uid) AS exam_key,
                       COALESCE(number_of_study_images, 0) AS images
                FROM base_data {where}
            ),
            ris AS (
                SELECT o.study_db_uid, COUNT(*) AS n
                FROM etl_orders o JOIN scoped sc ON sc.study_db_uid = o.study_db_uid
                WHERE o.order_status = 'CM' GROUP BY o.study_db_uid
            ),
            counted AS (       -- per accession, the study whose finished exams are counted
                SELECT DISTINCT ON (sc.exam_key) sc.exam_key, sc.study_db_uid
                FROM scoped sc JOIN ris r ON r.study_db_uid = sc.study_db_uid
                ORDER BY sc.exam_key, r.n DESC, sc.study_db_uid
            ),
            shown AS (         -- per accession, the copy the table shows (most images)
                SELECT DISTINCT ON (exam_key) * FROM scoped ORDER BY exam_key, images DESC
            )
            SELECT sh.study_date, COALESCE(sh.modality, 'UNMAPPED'), sh.ae_station_name, sh.accession_number,
                   o.accession_number, o.order_dbid, sh.patient_id,
                   COALESCE(NULLIF(TRIM(o.proc_id), ''), sh.procedure_code),
                   COALESCE(NULLIF(TRIM(o.proc_text), ''), sh.study_description),
                   CASE WHEN o.order_dbid IS NULL THEN 'Study with no finished RIS exam (counts 1)'
                        ELSE 'Finished RIS exam' END
            FROM shown sh
            LEFT JOIN counted c ON c.exam_key = sh.exam_key
            LEFT JOIN etl_orders o ON o.study_db_uid = c.study_db_uid AND o.order_status = 'CM'
            ORDER BY sh.study_date, sh.ae_station_name, sh.accession_number, o.order_dbid"""
        headers = ["Study date", "Modality", "Room", "Study accession", "Exam accession (RIS)", "RIS exam",
                   "MRN", "Procedure code", "Procedure", "Counted as"]
    # A sheet holds 1,048,576 rows (3 are the title and headers): more is never read into memory.
    cap = _XLSX_MAX_ROWS
    rows = db.session.execute(text(sql + "\n LIMIT :row_cap"), {**params, "row_cap": cap}).fetchall()

    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_22',
              detail={'chart': chart, 'rows': len(rows), 'from': params.get('start'), 'to': params.get('end')})

    buf = io.BytesIO()
    book = xlsxwriter.Workbook(buf, {'in_memory': True, 'strings_to_formulas': False,
                                     'strings_to_urls': False, 'strings_to_numbers': False})
    sheet = book.add_worksheet('Studies' if chart == 'studies' else 'Exams')
    bold = book.add_format({'bold': True})
    title = ("PACS studies (the tree; the volume table unticked)" if chart == "studies"
             else "Exams as the volume table counts them with \"Count linked exams\" ticked")
    cut = " (cut at Excel's row limit: narrow the period)" if len(rows) >= cap else ""
    sheet.write(0, 0, f"Report 22, {title}: {params.get('start')} to {params.get('end')}, {len(rows):,} rows{cut}", bold)
    sheet.write_row(2, 0, headers, bold)
    for i, r in enumerate(rows, start=3):
        values = list(r)
        values[0] = values[0].strftime('%d/%m/%Y') if values[0] else ''
        sheet.write_row(i, 0, ['' if v is None else (v if isinstance(v, (int, float)) else str(v)) for v in values])
    sheet.set_column(0, len(headers) - 1, 18)
    sheet.freeze_panes(3, 0)
    book.close()
    name = f"report22_{chart}_{params.get('start')}_{params.get('end')}.xlsx"
    return Response(buf.getvalue(),
                    mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    headers={"Content-disposition": attachment(name)})


# ── Self-register ─────────────────────────────────────────────
from routes.report_registry import register_report
register_report(22, report_22_bp, report_22, export_report_22)
