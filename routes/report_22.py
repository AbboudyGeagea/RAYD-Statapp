import io
import csv
from datetime import date
from flask import Blueprint, abort, render_template, request, Response, stream_with_context
from flask_login import login_required
from sqlalchemy import text
from db import db, get_report_start_date
from utils.imported_studies import imported_sql
from utils.safe_export import attachment, csv_row
from utils.report_filters import REPORT_22_FILTERS, panel_filters, picked, picked_sql

report_22_bp = Blueprint("report_22", __name__)


def _iso_date(value):
    """A yyyy-mm-dd date from the form, or None when absent; anything else is a 400, so a
    request value never reaches a query, a file name or a header unchecked (from LAUMC)."""
    if value in (None, ""):
        return None
    try:
        return date.fromisoformat(str(value).strip()).isoformat()
    except ValueError:
        abort(400, description="Dates are yyyy-mm-dd.")


def _export_allowed():
    """The licence's export switch, checked before any query runs. None when allowed,
    else the 403 response."""
    from flask import current_app, jsonify
    from routes.registry import check_license_limit
    ok, msg = check_license_limit(current_app, 'export')
    return None if ok else (jsonify({"error": msg}), 403)


def get_where_params(form, imported=False):
    """Filters on the base_data CTE. Every base_data carries is_imported:
    imported=False (default) keeps the site's own studies, the figure every chart
    shows; imported=True keeps only the imported ones, for their own card."""
    start_date = _iso_date(form.get("start_date"))
    end_date = _iso_date(form.get("end_date"))
    where = ("WHERE study_date BETWEEN :start AND :end"
             f" AND is_imported = {'TRUE' if imported else 'FALSE'}")
    params = {"start": start_date, "end": end_date}
    
    # The shared left panel (2026-12-23, from LAUMC): each filter takes several values, OR'd
    # together, and an Include / Exclude choice (<field>_mode; absent = include, so an old
    # bookmark with ?f_mod=CT keeps working: getlist() of a single value is a 1-element list).
    # The picks are normalised in SQL the way the column is (picked_sql). Exclude COALESCEs the
    # column to '' so rows with no value stay in: NULL NOT IN (...) is NULL, not TRUE.
    for field, active, col, bind in (
        ("f_class",  "f_class_active",  "patient_class",       "p_classes"),
        ("f_sex",    "f_sex_active",    "sex",                 "sexes"),
        ("f_status", "f_status_active", "study_status",        "statuses"),
        ("f_mod",    "f_mod_active",    "modality",            "modalities"),
        ("f_ae",     "f_ae_active",     "original_storing_ae", "aetitles"),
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

    return where, params

def _base_sql():
    """The studies every chart of the page counts, before the panel's filters (`where` of
    get_where_params runs on it). One query for the page and the rows export, so the file
    holds exactly the studies the tree counts."""
    return """
            SELECT
                s.study_db_uid, s.procedure_code, s.study_date, s.original_storing_ae, s.study_description,
                m.modality, s.study_status, s.patient_db_uid, p.sex, p.age_group,
                s.patient_class,
                s.age_at_exam,
                COALESCE(NULLIF(TRIM(CONCAT_WS(' ', s.referring_physician_first_name, s.referring_physician_last_name)), ''), 'Unknown') as physician,
                s.patient_location, p.fallback_id as patient_id,
                s.accession_number, p.id AS mrn, s.number_of_study_images,
                """ + imported_sql('s') + """ AS is_imported
            FROM etl_didb_studies s
            LEFT JOIN aetitle_modality_map m ON s.original_storing_ae = m.aetitle
            LEFT JOIN etl_patient_view p ON p.patient_db_uid::TEXT = s.patient_db_uid::TEXT
            WHERE COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'OT')
              AND COALESCE(m.exclude_from_stats, FALSE) = FALSE
        """


@report_22_bp.route("/report/22", methods=["GET", "POST"])
@login_required
def report_22():
    go_live = get_report_start_date() or date(2025, 1, 1)
    today = date.today()
    start_date = request.values.get("start_date", go_live.strftime('%Y-%m-%d'))
    end_date = request.values.get("end_date", today.strftime('%Y-%m-%d'))

    # Loaded asynchronously via /api/filter-options — not blocking here.
    status_list = mod_list = ae_list = []

    # The shared left panel (templates/_report_filter_panel.html). CHN offers Study Status,
    # Modality, Patient Class and Sex; not the AE title, which on CHN is the modality group
    # (CLAUDE.md convention 3). The route still reads f_ae from an old bookmark.
    panel = panel_filters(request.values, names=("f_status", "f_mod", "f_class", "f_sex"),
                          specs=REPORT_22_FILTERS, modes=True)

    run_report = 'start_date' in request.values
    data = {}

    if run_report:
        from utils.audit import log_event
        log_event('report_run', category='report', resource_type='report_22',
                  detail={'from': start_date, 'to': end_date,
                          'modality': picked(request.values, 'f_mod')[:10] or None,
                          'status': picked(request.values, 'f_status')[:10] or None})
        where, params = get_where_params(request.values)

        # hl7_orders.linked_* come from migration 0010; a request never runs DDL
        # (CLAUDE.md convention 1; LAUMC security review 2026-12-14).

        base_sql = _base_sql()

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
                procedure_code,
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
              AND s.accession_number IS NULL
              AND ho.linked_accession_number IS NULL
              AND ho.linked_study_db_uid IS NULL
        """), params).scalar() or 0
        data['orphan_order_count'] = int(orphan_count)

        # Imported studies (accession "Import-…"): out of every figure above and
        # below, counted here on their own, with the same filters.
        where_imp, params_imp = get_where_params(request.values, imported=True)
        res_imported = db.session.execute(text(f"""
            {cte}
            SELECT COALESCE(modality, 'UNMAPPED') AS modality, COUNT(*) AS cnt
            FROM base_data {where_imp}
            GROUP BY 1 ORDER BY 2 DESC, 1
        """), params_imp).fetchall()
        imported_by_mod = [{"modality": r[0], "cnt": int(r[1])} for r in res_imported]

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
                COALESCE(study_description, procedure_code, 'N/A') AS procedure,
                COUNT(*) AS cnt
            FROM base_data {where}
            GROUP BY 1, 2
            ORDER BY modality, cnt DESC
        """), params).fetchall()

        # Build grouped structure: {modality: [(procedure, count), ...]}
        proc_mod_grouped = {}
        for mod, proc, cnt in res_proc_mod:
            proc_mod_grouped.setdefault(mod, []).append({"procedure": proc, "cnt": int(cnt)})
        # Every list on this page runs highest first (customer, 2026-12-12): modalities by
        # their total, procedures within each by count.
        for items in proc_mod_grouped.values():
            items.sort(key=lambda x: -x["cnt"])
        proc_mod_modalities = sorted(proc_mod_grouped,
                                     key=lambda m: (-sum(x["cnt"] for x in proc_mod_grouped[m]), m))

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
        # Modality-only site (migration 0063): the AE level would duplicate the
        # modality node, so the tree flows Modality -> Top procedures directly.
        res_flow = db.session.execute(text(f"{cte} SELECT COALESCE(modality, 'UNMAPPED'), COALESCE(study_description, 'No Description'), COUNT(*) FROM base_data {where} GROUP BY 1, 2"), params).fetchall()

        total_vol = 0
        mod_map = {}
        for mod, desc, count in res_flow:
            total_vol += count
            if mod not in mod_map: mod_map[mod] = {"count": 0, "procs": {}}
            mod_map[mod]["procs"][desc] = mod_map[mod]["procs"].get(desc, 0) + count
            mod_map[mod]["count"] += count

        final_tree = {"name": f"TOTAL\n{total_vol}", "children": []}
        # Busiest modality first (left), each with its procedures highest first.
        for m_name, m_data in sorted(mod_map.items(), key=lambda kv: (-kv[1]["count"], kv[0])):
            m_node = {"name": f"{m_name}\n{m_data['count']}", "children": []}
            top_procs = sorted(m_data["procs"].items(), key=lambda x: x[1], reverse=True)[:5]
            for p_name, p_count in top_procs:
                m_node["children"].append({"name": f"{p_name}: {p_count}"})
            final_tree["children"].append(m_node)

        # Build physician → modality stacked bar data
        phys_mod_map = {}
        all_mods = set()
        for phys, mod, cnt in res_phys_mod:
            phys_mod_map.setdefault(phys, {})[mod] = cnt
            all_mods.add(mod)
        # Keep top 10 physicians by total volume, highest first; the stack segments
        # (and legend) run from the biggest modality among them to the smallest.
        top10_phys = sorted(phys_mod_map, key=lambda p: sum(phys_mod_map[p].values()), reverse=True)[:10]
        all_mods = sorted(all_mods, key=lambda m: (-sum(phys_mod_map[p].get(m, 0) for p in top10_phys), m))

        phys_status_map = {}
        all_statuses_set = set()
        for phys, status, cnt in res_phys_status:
            phys_status_map.setdefault(phys, {})[status] = cnt
            all_statuses_set.add(status)
        top10_phys_st = sorted(phys_status_map, key=lambda p: sum(phys_status_map[p].values()), reverse=True)[:10]
        all_statuses_list = sorted(all_statuses_set,
                                   key=lambda s: (-sum(phys_status_map[p].get(s, 0) for p in top10_phys_st), s))

        # Ranked [name, count] lists, highest first. Not dicts: tojson sorts dict keys
        # alphabetically, which is how these charts came out in name order.
        def _ranked(rows):
            return [[r[0], int(r[1])] for r in sorted(rows, key=lambda r: (-int(r[1] or 0), str(r[0])))]

        data = {
            "orphan_order_count": data['orphan_order_count'],
            "imported_total": sum(r["cnt"] for r in imported_by_mod),
            "imported_by_mod": imported_by_mod,
            "stat_c": _ranked(res_status),
            "phys_c": _ranked(res_phys),
            "phys_unique": _ranked(res_phys_unique),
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
            "gender_data": sorted(({"name": k, "value": v} for k, v in gender_counts.items() if v > 0),
                                  key=lambda g: -g["value"]),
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
            # Highest average age first (the bar's own number), not by volume.
            "phys_age": sorted(({"name": r[0], "avg_age": float(r[1]) if r[1] else 0} for r in res_phys_age),
                               key=lambda p: -p["avg_age"]),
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

    return render_template("report_22.html", data=data, panel=panel, run_report=run_report, display_start=start_date, display_end=end_date, status_list=status_list, mod_list=mod_list, ae_list=ae_list)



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
    where, params = get_where_params(request.form)

    rows = db.session.execute(text(f"""
        WITH base_data AS (
            SELECT
                s.study_db_uid,
                COALESCE(p.fallback_id, '') AS patient_id,
                s.study_date,
                COALESCE(m.modality, 'N/A') AS modality,
                s.original_storing_ae,
                COALESCE(s.procedure_code, 'N/A') AS procedure_code,
                COALESCE(s.study_description, '') AS description,
                COALESCE(s.original_storing_ae, 'N/A') AS ae,
                s.study_status, s.patient_class, p.sex,
                COALESCE(NULLIF(TRIM(CONCAT_WS(' ',
                    s.referring_physician_first_name,
                    s.referring_physician_last_name)), ''), 'Unknown') AS physician,
                {imported_sql('s')} AS is_imported
            FROM etl_didb_studies s
            LEFT JOIN aetitle_modality_map m ON s.original_storing_ae = m.aetitle
            LEFT JOIN etl_patient_view p ON p.patient_db_uid::TEXT = s.patient_db_uid::TEXT
            WHERE COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'OT')
        )
        SELECT study_db_uid, patient_id, study_date, modality,
               procedure_code, description, ae, physician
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
            w.writerow(["Study UID", "Patient ID", "Date", "Modality", "Procedure", "Description", "AE", "Physician"])
            yield out.getvalue(); out.seek(0); out.truncate(0)
            for r in rows:
                w.writerow(csv_row(r))
                yield out.getvalue(); out.seek(0); out.truncate(0)
        filename = f"{status}_studies_{params['start']}_to_{params['end']}.csv"
        return Response(stream_with_context(generate()), mimetype="text/csv",
                        headers={"Content-Disposition": attachment(filename)})

    studies = [
        {"uid": r[0], "patient_id": r[1], "date": str(r[2]), "modality": r[3],
         "procedure": r[4], "description": r[5], "ae": r[6], "physician": r[7]}
        for r in rows
    ]
    return jsonify({"status": status, "count": len(studies), "studies": studies})


@report_22_bp.route("/report/22/export", methods=["POST"])
@login_required
def export_report_22():
    denied = _export_allowed()          # CHN never checked the licence here before 2026-12-23
    if denied:
        return denied
    where, params = get_where_params(request.form)
    # Optional modality filter via URL query param or form field
    export_mod = request.values.get("modality", "").strip()
    mod_clause = ""
    if export_mod:
        mod_clause = " AND UPPER(COALESCE(modality, '')) = UPPER(:export_mod)"
        params["export_mod"] = export_mod
    sql = text(f"""
        WITH base_data AS (
            SELECT s.study_date, s.patient_class,
                   COALESCE(m.modality, s.study_modality) AS modality,
                   p.sex, s.study_status, s.patient_location,
                   TRIM(CONCAT_WS(' ', s.referring_physician_first_name, s.referring_physician_last_name)) as physician,
                   p.fallback_id as patient_id, s.original_storing_ae,
                   {imported_sql('s')} AS is_imported
            FROM etl_didb_studies s
            LEFT JOIN aetitle_modality_map m ON s.original_storing_ae = m.aetitle
            LEFT JOIN etl_patient_view p ON p.patient_db_uid::TEXT = s.patient_db_uid::TEXT
            WHERE COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'OT')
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
        with db.engine.connect() as conn:
            result = conn.execution_options(stream_results=True).execute(sql, params)
            for row in result:
                writer.writerow(csv_row(row))
                yield output.getvalue()
                output.seek(0); output.truncate(0)

    mod_suffix = f"_{export_mod}" if export_mod else ""
    return Response(stream_with_context(generate()), mimetype="text/csv",
                    headers={"Content-disposition": attachment(f"raw_data{mod_suffix}.csv")})

_XLSX_MAX_ROWS = 1_048_576 - 3       # a sheet's rows, less the title and the headers


@report_22_bp.route("/report/22/rows", methods=["POST"])
@login_required
def export_rows():
    """The studies behind the Modality > Top 5 Procedures tree, as .xlsx, on the panel's
    filters: one row per PACS study (date, modality, accession, MRN, procedure code and
    description, status, images). The row count is the tree's TOTAL. From LAUMC (26 Nov,
    "make it exportable per chart what are the exams, MRN, procedure code, desc, accession"),
    PACS only: CHN has no RIS volume table. Report 22's access is the blueprint's gate
    (routes/report_registry.py); the file carries MRNs, so the export is audited."""
    import xlsxwriter
    denied = _export_allowed()
    if denied:
        return denied
    where, params = get_where_params(request.form)
    sql = f"""WITH base_data AS ({_base_sql()})
        SELECT study_date, COALESCE(modality, 'UNMAPPED'), accession_number, mrn,
               procedure_code, study_description, study_status, number_of_study_images
        FROM base_data {where}
        ORDER BY study_date, modality, accession_number
        LIMIT :row_cap"""
    headers = ["Study date", "Modality", "Accession", "MRN", "Procedure code",
               "Procedure (PACS description)", "Study status", "Images"]
    cap = _XLSX_MAX_ROWS        # more than a sheet holds is never read into memory
    rows = db.session.execute(text(sql), {**params, "row_cap": cap}).fetchall()

    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_22',
              detail={'chart': 'studies', 'rows': len(rows),
                      'from': params.get('start'), 'to': params.get('end')})

    from utils.safe_export import XLSX_TEXT_SAFE
    buf = io.BytesIO()
    book = xlsxwriter.Workbook(buf, {'in_memory': True, **XLSX_TEXT_SAFE})
    sheet = book.add_worksheet('Studies')
    bold = book.add_format({'bold': True})
    cut = " (cut at Excel's row limit: narrow the period)" if len(rows) >= cap else ""
    sheet.write(0, 0, f"Report 22, PACS studies behind the tree: {params.get('start')} to "
                      f"{params.get('end')}, {len(rows):,} rows{cut}", bold)
    sheet.write_row(2, 0, headers, bold)
    for i, r in enumerate(rows, start=3):
        values = list(r)
        values[0] = values[0].strftime('%d/%m/%Y') if values[0] else ''
        sheet.write_row(i, 0, ['' if v is None else (v if isinstance(v, (int, float)) else str(v))
                               for v in values])
    sheet.set_column(0, len(headers) - 1, 18)
    sheet.freeze_panes(3, 0)
    book.close()
    name = f"report22_studies_{params.get('start')}_{params.get('end')}.xlsx"
    return Response(buf.getvalue(),
                    mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    headers={"Content-disposition": attachment(name)})


# ── Self-register ─────────────────────────────────────────────
from routes.report_registry import register_report
register_report(22, report_22_bp, report_22, export_report_22)
