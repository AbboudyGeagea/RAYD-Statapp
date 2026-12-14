import io
import csv
import logging
import pandas as pd
from datetime import date
from flask import Blueprint, abort, render_template, request, Response, stream_with_context
from flask_login import login_required
from sqlalchemy import text
from db import db, get_report_start_date
from utils.site_db import current_engine
from utils.report_filters import REPORTS_WITHOUT_IMAGES_AES, study_site_sql
from utils.site_db import default_site_id, served_site_id   # item 13a
from utils.safe_export import attachment, csv_row

logger = logging.getLogger(__name__)

report_23_bp = Blueprint('report_23', __name__)


def _iso_date(value, default):
    """A yyyy-mm-dd date from the form (default when absent); anything else is a 400."""
    if value in (None, ""):
        return default
    try:
        return date.fromisoformat(str(value).strip()).isoformat()
    except ValueError:
        abort(400, description="Dates are yyyy-mm-dd.")


def _age(value):
    """An age in years from the form, or a 400: float() on the raw value raised a 500."""
    try:
        age = float(value)
    except (TypeError, ValueError):
        abort(400, description="Age is a number of years.")
    if not 0 <= age <= 150:
        abort(400, description="Age is between 0 and 150.")
    return age


def _export_allowed():
    """The licence's export switch, before any query runs: None, or the 403 response."""
    from flask import current_app, jsonify
    from routes.registry import check_license_limit
    ok, msg = check_license_limit(current_app, 'export')
    return None if ok else (jsonify({"error": msg}), 403)

# Procedure codes are internal RIS/PACS identifiers and mean nothing to a reader —
# every report shows the procedure DESCRIPTION instead, falling back to the raw code
# only when the catalog has no name for it. Same source and same COALESCE shape used
# by report_22, report_25 (migration 0110) and super_report.
#
# Exposed as its own CTE rather than a plain LEFT JOIN onto base_data because the
# filter fragments built in get_report_config() use UNQUALIFIED column names
# ("UPPER(modality) = ...") and procedure_duration_map also has a `modality` column —
# joining that table directly would make those fragments ambiguous. This CTE projects
# only `code` and `name`, so nothing can collide.
#
# GROUP BY is load-bearing, not tidiness: procedure_duration_map's UNIQUE is on the RAW
# procedure_code, but this joins on UPPER(TRIM(...)), so 'abc-1' and 'ABC-1' are both
# legal rows that both match the same study. Without the GROUP BY this CTE would emit
# one row per case-variant and the LEFT JOIN below would multiply every count in the
# report — the same fan-out migration 0116 had to repair on aetitle_modality_map.
_PROC_NAMES_CTE = """
    proc_names AS (
        SELECT UPPER(TRIM(procedure_code))         AS code,
               MIN(NULLIF(TRIM(procedure_name), '')) AS name
        FROM procedure_duration_map
        WHERE procedure_code IS NOT NULL
          AND procedure_name IS NOT NULL
          AND TRIM(procedure_name) != ''
        GROUP BY UPPER(TRIM(procedure_code))
    )
"""

def get_report_config(form):
    base_sql_query = text("SELECT report_sql_query FROM report_template WHERE report_id = 23")
    base_sql = db.session.execute(base_sql_query).scalar()

    if base_sql:
        # patient_db_uid type-cast fix (bigint vs text mismatch between etl_didb_studies
        # and etl_patient_view) — pre-existing fix, still needed.
        base_sql = base_sql.replace(
            "s.patient_db_uid = p.patient_db_uid", "s.patient_db_uid::text = p.patient_db_uid::text"
        )

        # --- Fixes below patch bugs found in the stored report_template row (report_id=23)
        # during an operator-reported "trash data" audit. The query text lives in the DB
        # (report_template.report_sql_query), not in this file, so it's patched here the
        # same way the pre-existing cast fix above already does — no DB write involved.

        # BUG (row fan-out): etl_orders was joined at the PATIENT level
        # (o.patient_dbid = p.patient_db_uid) instead of the STUDY level, so every order a
        # patient ever had was cross-joined against every study they ever had. Verified with
        # an isolated temp-table test against the live schema: 1 patient x 2 real studies x
        # 3 lifetime orders produced 6 result rows instead of 2, with each study carrying an
        # unrelated/random proc_id from another encounter. etl_orders.study_db_uid exists
        # specifically to link an order to the study it produced — use that instead.
        base_sql = base_sql.replace(
            "LEFT JOIN etl_orders o ON o.patient_dbid = p.patient_db_uid",
            "LEFT JOIN etl_orders o ON o.study_db_uid = s.study_db_uid"
        )

        # BUG (silently dropped modality): bare equality join against aetitle_modality_map
        # is case/whitespace sensitive. Verified with the same isolated test: storing_ae =
        # 'ctscan1' failed to match aetitle = 'CTSCAN1', leaving modality NULL for that row
        # (which then vanishes from every modality-based chart and from the Modality filter).
        # Every report in this codebase that joins this table correctly (report_25,
        # report_33, viewer_controller, ...) uses UPPER(TRIM(...)) on both sides.
        base_sql = base_sql.replace(
            "LEFT JOIN aetitle_modality_map m ON s.storing_ae = m.aetitle",
            "LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.storing_ae)) = UPPER(TRIM(m.aetitle))"
        )

        # BUG (missing fallback): the SELECT list used bare m.modality with no fallback to
        # s.study_modality when a device has no aetitle_modality_map row at all (as opposed
        # to a casing mismatch, fixed above). CLAUDE.md convention #3 requires preferring
        # aetitle_modality_map.modality but falling back to study_modality when unmapped —
        # report_22 already does this correctly (COALESCE(m.modality, s.study_modality)).
        base_sql = base_sql.replace(
            "m.modality,",
            "COALESCE(m.modality, s.study_modality) AS modality,"
        )

        # BUG (no SR/OT exclusion): every other query touching etl_didb_studies filters out
        # SR (auto-generated Structured Report) and OT (Other) rows — neither is a real
        # diagnostic study. report_23's base query had no such filter, inflating every count
        # and every chart in this report.
        base_sql = base_sql.replace(
            "WHERE 1=1",
            "WHERE 1=1 AND COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'OT', 'BMD')"
        )

        # LAUMC site rule (operator instruction): reports show RH (main site) only,
        # SJH (satellite) excluded — for Report 23 specifically: "exclude everything that
        # contains SJH, modalities, aetitles, radiologists." Primary mechanism is the SAME
        # one report_25.py already uses — aetitle_modality_map.site_id via
        # served_site_id() — NOT a hardcoded 'SJH' string match, so the whole block below
        # skips cleanly (no filter applied at all) on a non-LAUMC/single-site install where
        # served_site_id() returns None. `m` is already joined above (the modality-fallback
        # fix, UPPER(TRIM(storing_ae)) = UPPER(TRIM(aetitle))), so no new join is introduced
        # here — just extra ANDs on the existing WHERE clause.
        #
        # Residual risk / why there's also a literal check below: m.site_id is populated by
        # the RIS Phase 10 sync, not guaranteed on every row — a device with no
        # aetitle_modality_map row at all, or one whose site_id hasn't been resolved yet,
        # will NOT match `m.site_id = :rh_site_id` (LEFT JOIN -> NULL -> filtered out), the
        # same accepted behavior report_25/31 already have. That's fail-closed against SJH
        # ever leaking IN (an unmapped device is excluded, never mistakenly shown as RH),
        # but it also means such rows silently drop out of this report entirely regardless
        # of their real site — including via the modality-fallback COALESCE added above,
        # which becomes effectively unreachable once the site filter is active (any row
        # lacking an `m` match now fails the site filter before the fallback would ever
        # matter). A live check of this DB tonight found aetitle_modality_map.site_id NULL
        # on every current row (0/4), so on this specific dataset the literal check below is
        # currently doing all the actual exclusion work, not the site_id filter — confirm
        # against production whether site_id is really populated there before treating the
        # site_id filter as the reliable long-term mechanism. The operator explicitly named
        # "aetitles" as one of three dimensions to scrub by content, so — independent of
        # site_id — also strip any row whose raw AE title or device metadata literally
        # names SJH (defense-in-depth, not a replacement for the site_id filter above).
        # "modalities" isn't given its own literal check: modality values (CT/MR/US/...) are
        # generic and never site-tagged, so an 'SJH' substring there isn't a plausible real
        # scenario. "radiologists" doesn't apply either — Report 23's base query has no
        # radiologist/physician column at all (verified against the live report_template
        # row and this file); nothing to filter for that dimension.
        # SITE FILTER — see utils/report_filters.study_site_sql. Physical devices use the
        # device's site; gateways and unmapped devices use the study's PACS site.
        #
        # Why not the device alone: this used to be `AND m.site_id = :rh_site_id`. `m` is a LEFT join, so any
        # study whose storing_ae had no aetitle_modality_map row got m.site_id =
        # NULL, `NULL = 1` is NULL, and the row was dropped — silently turning the
        # LEFT JOIN into an INNER JOIN. Measured against the live PACS Oracle on
        # 2026-09-18 for 2026-01-01..2026-09-18: 41,101 real RH studies existed and
        # the report showed 6,877. 34,224 studies — 83% — were deleted by this one
        # clause, on devices the migration 0083 seed simply never listed
        # (DEFINIUM1 6,967 · DEFINIUM2 6,480 · OPTIMAXR 4,436 · CT99 3,347 ...) or
        # listed under a near-miss name (seeded GELUNAR11 vs real GELUNAR, SYMBIANET
        # vs SYMBIA, AWCTHD1 vs CTHD).
        #
        # Why not the PACS site alone: from 2026-09-18 to 2026-11-05 this filtered on
        # pacs_site_id_raw only, which dropped double-read RH mammography from this
        # report, because double reading stamps it with PACS site '1'.
        #
        # NOT etl_didb_studies.site_id: migration 0049 adds the column and 0051
        # documents an enrichment pass in ETL_JOBS/etl_site_enrichment.py, but that
        # file has never existed — the column is NULL on every row, and filtering on
        # it would return nothing at all.
        #
        # The five NOT LIKE '%SJH%' guards stay as defence in depth. They are
        # NULL-safe by construction (COALESCE to '' before comparing), so unlike the
        # old site_id check they never drop an unmapped device.
        rh_site_id = served_site_id()
        if rh_site_id is not None:
            no_image_aes = ", ".join(f"'{ae}'" for ae in REPORTS_WITHOUT_IMAGES_AES)
            # The '%SJH%' name guards only where the database serves RH: in SJH's own
            # database (item 13a) they would drop every SJH device.
            sjh_guards = (
                " AND UPPER(COALESCE(s.storing_ae, '')) NOT LIKE '%SJH%'"
                " AND UPPER(COALESCE(m.description, '')) NOT LIKE '%SJH%'"
                " AND UPPER(COALESCE(m.station_name, '')) NOT LIKE '%SJH%'"
                " AND UPPER(COALESCE(m.room_name, '')) NOT LIKE '%SJH%'"
                " AND UPPER(COALESCE(m.display_aetitle, '')) NOT LIKE '%SJH%'"
            ) if rh_site_id == default_site_id() else ""
            site_filter = f" AND {study_site_sql('rh_site_id')}"
            base_sql = base_sql.replace(
                "WHERE 1=1 AND COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'OT', 'BMD')",
                "WHERE 1=1 AND COALESCE(m.modality, s.study_modality, '') NOT IN ('SR', 'OT', 'BMD')"
                + site_filter
                + f" AND UPPER(TRIM(COALESCE(s.storing_ae, ''))) NOT IN ({no_image_aes})"
                + sjh_guards
            )
            # The patches above are text replacements on the stored query: if its text ever
            # changes, a replacement silently does nothing. Most of them would only cost
            # accuracy; a missing site filter would show another hospital's patients. So the
            # report fails closed: no query, an error in the log (security review, 2026-12-14).
            if site_filter not in base_sql:
                logger.error("Report 23: the stored query (report_template 23) no longer has the "
                             "text the site filter attaches to; the report is off until it is fixed.")
                base_sql = None
    else:
        rh_site_id = served_site_id()

    # every report starts on the report start date (settings, migration 0149)
    db_gl = get_report_start_date()

    default_start = db_gl.strftime('%Y-%m-%d') if db_gl else "2024-01-01"
    default_end = date.today().strftime('%Y-%m-%d')

    start = _iso_date(form.get("start_date"), default_start)
    end   = _iso_date(form.get("end_date"),   default_end)

    # Build extra WHERE clauses
    extra = []
    params = {"s": start, "e": end}

    # Bind for the :rh_site_id placeholder used inside base_sql's WHERE clause above
    # (only present in the query text at all when rh_site_id is not None).
    if rh_site_id is not None:
        params["rh_site_id"] = rh_site_id

    if form.get("f_mod_active") == "on" and form.get("f_mod"):
        extra.append("UPPER(TRIM(modality)) = UPPER(TRIM(:mod))")
        params["mod"] = form.get("f_mod")

    if form.get("f_class_active") == "on" and form.get("f_class"):
        extra.append("UPPER(TRIM(patient_class)) = UPPER(TRIM(:p_class))")
        params["p_class"] = form.get("f_class")

    if form.get("f_sex_active") == "on" and form.get("f_sex"):
        extra.append("UPPER(TRIM(sex)) = UPPER(TRIM(:sex))")
        params["sex"] = form.get("f_sex")

    if form.get("f_age_min"):
        extra.append("age_at_exam >= :age_min")
        params["age_min"] = _age(form.get("f_age_min"))

    if form.get("f_age_max"):
        extra.append("age_at_exam <= :age_max")
        params["age_max"] = _age(form.get("f_age_max"))

    extra_where = (" AND " + " AND ".join(extra)) if extra else ""

    return base_sql, start, end, params, extra_where


@report_23_bp.route('/report/23', methods=['GET', 'POST'])
@login_required
def report_23():
    run_report = 'start_date' in request.values
    base_sql, start_date, end_date, params, extra_where = get_report_config(request.values)

    # Loaded asynchronously via /api/filter-options — not blocking here.
    mod_list = class_list = sex_list = []

    filters = {
        "f_mod_active":   request.values.get("f_mod_active") == "on",
        "f_class_active": request.values.get("f_class_active") == "on",
        "f_sex_active":   request.values.get("f_sex_active") == "on",
        "mod":     request.values.get("f_mod"),
        "p_class": request.values.get("f_class"),
        "sex":     request.values.get("f_sex"),
        "age_min": request.values.get("f_age_min"),
        "age_max": request.values.get("f_age_max"),
    }

    metrics    = {"total_count": 0, "reports_without_images": 0}
    chart_json = {}

    if run_report and base_sql:
        cte_base = f"WITH base_data AS ({base_sql})"

        # Reports with no images (operator, 2026-09-18). Deliberately outside
        # base_data — these are excluded from the study total and every chart, and
        # reported on their own tile. Only the date range applies: the demographic
        # and modality filters describe imaging studies, and these rows have no
        # imaging to describe.
        try:
            metrics["reports_without_images"] = int(db.session.execute(text("""
                SELECT COUNT(*)
                FROM etl_didb_studies s
                WHERE UPPER(TRIM(COALESCE(s.storing_ae, ''))) = ANY(:aes)
                  AND s.study_date BETWEEN :s AND :e
            """), {"aes": list(REPORTS_WITHOUT_IMAGES_AES),
                   "s": start_date, "e": end_date}).scalar() or 0)
        except Exception:
            db.session.rollback()
            logger.exception("Report 23: counting reports without images failed")

        agg_sql = text(f"""
            {cte_base}
            SELECT modality, patient_class, age_at_exam, study_date, patient_db_uid
            FROM base_data
            WHERE study_date BETWEEN :s AND :e{extra_where}
        """)

        demo_sql = text(f"""
            {cte_base}, {_PROC_NAMES_CTE}
            SELECT
                CASE
                    WHEN age_at_exam <= 0.083 THEN '[0-1 month]'
                    WHEN age_at_exam <= 1     THEN '[1 month - 1 year]'
                    WHEN age_at_exam <= 12    THEN '[1-12 years]'
                    WHEN age_at_exam <= 18    THEN '[13-18]'
                    WHEN age_at_exam <= 35    THEN '[19-35]'
                    WHEN age_at_exam <= 64    THEN '[36-64]'
                    ELSE '[65+]'
                END as age_bucket,
                COALESCE(pn.name, base_data.proc_id::TEXT, 'Unknown Proc') as description,
                sex,
                COUNT(*) as cnt
            FROM base_data
            LEFT JOIN proc_names pn ON pn.code = UPPER(TRIM(base_data.proc_id::TEXT))
            WHERE study_date BETWEEN :s AND :e{extra_where}
            GROUP BY 1, 2, 3
        """)

        cube_sql = text(f"""
            {cte_base}
            SELECT
                modality AS mod,
                CASE
                    WHEN age_at_exam < 19 THEN 'Under 18'
                    WHEN age_at_exam < 36 THEN '19-35'
                    WHEN age_at_exam < 65 THEN '36-64'
                    ELSE '65+'
                END AS age,
                COALESCE(sex, 'U') AS sex,
                COUNT(*) AS cnt
            FROM base_data
            WHERE study_date BETWEEN :s AND :e{extra_where}
            GROUP BY 1, 2, 3
        """)

        try:
            df_agg  = pd.DataFrame(db.session.execute(agg_sql,  params).fetchall())
            df_demo = pd.DataFrame(db.session.execute(demo_sql, params).fetchall())
            df_cube = pd.DataFrame(db.session.execute(cube_sql, params).fetchall())

            if not df_agg.empty:
                metrics["total_count"] = len(df_agg)
                df_agg['age_at_exam'] = pd.to_numeric(df_agg['age_at_exam'], errors='coerce')
                age_total = df_agg['age_at_exam'].notna().sum()
                df_agg = df_agg[df_agg['age_at_exam'].isna() | df_agg['age_at_exam'].between(0, 110)]
                age_outliers_removed = int(age_total - df_agg['age_at_exam'].notna().sum())
                metrics["age_outliers_removed"] = age_outliers_removed

                # Compute mean BEFORE fillna(0) — unknown ages must not count as age 0
                mod_avg   = df_agg.dropna(subset=['age_at_exam']).groupby('modality')['age_at_exam'].mean().sort_values().to_dict()
                df_agg['age_at_exam'] = df_agg['age_at_exam'].fillna(0)
                class_vol = df_agg['patient_class'].value_counts().to_dict()

                age_order = ['[0-1 month]', '[1 month - 1 year]', '[1-12 years]',
                             '[13-18]', '[19-35]', '[36-64]', '[65+]']

                if not df_demo.empty:
                    top_5 = df_demo.groupby('description')['cnt'].sum().nlargest(5).index.tolist()
                    df_demo['display_desc'] = df_demo['description'].apply(
                        lambda x: x if x in top_5 else 'Others'
                    )
                    pivot = df_demo.pivot_table(
                        index='age_bucket', columns='display_desc',
                        values='cnt', aggfunc='sum'
                    ).fillna(0).reindex(age_order).fillna(0)

                    # ── Monthly volume trend ──────────────────────────
                    df_agg['month'] = pd.to_datetime(df_agg['study_date']).dt.to_period('M').astype(str)
                    monthly = df_agg.groupby('month').size().reset_index(name='cnt').sort_values('month')
                    monthly_trend = {
                        "labels": monthly['month'].tolist(),
                        "values": monthly['cnt'].tolist(),
                    }

                    # ── Patient return rate (30 / 60 / 90 days) ───────
                    repeat_rates = {"30d": 0, "60d": 0, "90d": 0}
                    if 'patient_db_uid' in df_agg.columns:
                        df_pt = df_agg[['patient_db_uid', 'study_date']].dropna().copy()
                        df_pt['study_date'] = pd.to_datetime(df_pt['study_date'])
                        first = df_pt.groupby('patient_db_uid')['study_date'].min().rename('first_date')
                        df_pt = df_pt.join(first, on='patient_db_uid')
                        df_pt['days'] = (df_pt['study_date'] - df_pt['first_date']).dt.days
                        period_end = pd.to_datetime(params['e'])
                        if not df_pt.empty:
                            for window, key in [(30, '30d'), (60, '60d'), (90, '90d')]:
                                # Only count patients whose first visit had enough
                                # runway (N days before period end) to possibly return
                                eligible = first[first <= period_end - pd.Timedelta(days=window)]
                                eligible_pts = eligible.index.nunique()
                                if eligible_pts > 0:
                                    returned = df_pt[
                                        (df_pt['patient_db_uid'].isin(eligible.index)) &
                                        (df_pt['days'] > 0) & (df_pt['days'] <= window)
                                    ]['patient_db_uid'].nunique()
                                    repeat_rates[key] = round(returned / eligible_pts * 100, 1)

                    # ── Age × Gender × Modality cube ──────────────────
                    cube_data = []
                    if not df_cube.empty:
                        top5_mods = df_agg['modality'].value_counts().nlargest(5).index.tolist()
                        cube_data = (
                            df_cube[df_cube['mod'].isin(top5_mods)]
                            .rename(columns={"cnt": "cnt"})
                            .to_dict('records')
                        )

                    # ── Modality × Patient Class heatmap ─────────────────────
                    mod_class_heatmap = {}
                    if 'patient_class' in df_agg.columns and 'modality' in df_agg.columns:
                        hm = df_agg.dropna(subset=['modality', 'patient_class']).groupby(['modality', 'patient_class']).size().reset_index(name='cnt')
                        mods_hm = sorted(hm['modality'].unique().tolist())
                        classes_hm = sorted(hm['patient_class'].unique().tolist())
                        hm_data = [
                            [classes_hm.index(r['patient_class']), mods_hm.index(r['modality']), int(r['cnt'])]
                            for _, r in hm.iterrows()
                        ]
                        mod_class_heatmap = {
                            'mods': mods_hm, 'classes': classes_hm,
                            'data': hm_data, 'max': int(hm['cnt'].max()) if not hm.empty else 1
                        }

                    # ── Age distribution per modality ─────────────────────────
                    age_mod = {}
                    if 'modality' in df_agg.columns:
                        _age_order = ['[0-1 month]', '[1 month - 1 year]', '[1-12 years]', '[13-18]', '[19-35]', '[36-64]', '[65+]']
                        # Bin edges must match the SQL CASE cutoffs used above for age_bucket
                        # (<=12, <=18, <=35, <=64) — this previously used 12.999/64.999, which
                        # silently disagreed with the SQL version for ages in (12, 12.999] and
                        # (64, 64.999], making this chart's buckets inconsistent with the
                        # Age Group & Procedure chart and the CSV export for those patients.
                        df_agg['_am_bucket'] = pd.cut(
                            df_agg['age_at_exam'],
                            bins=[-0.001, 0.083, 1, 12, 18, 35, 64, 999],
                            labels=_age_order
                        )
                        am_piv = df_agg.dropna(subset=['modality']).groupby(['modality', '_am_bucket']).size().unstack(fill_value=0)
                        mods_am = sorted(am_piv.index.tolist())
                        age_mod = {
                            'mods': mods_am, 'ages': _age_order,
                            'series': [
                                {'name': age, 'data': [int(am_piv.loc[m, age]) if age in am_piv.columns else 0 for m in mods_am]}
                                for age in _age_order
                            ]
                        }

                    chart_json = {
                        "class":   {"labels": list(class_vol.keys()), "values": list(class_vol.values())},
                        "mod_age": {"labels": list(mod_avg.keys()),   "values": [round(v, 1) for v in mod_avg.values()]},
                        "gender":  {
                            "labels": df_demo.groupby('sex')['cnt'].sum().index.tolist(),
                            "values": df_demo.groupby('sex')['cnt'].sum().values.tolist()
                        },
                        "age_desc_stack": {
                            "labels": age_order,
                            "series": [
                                {"name": col, "type": "bar", "stack": "total", "data": pivot[col].tolist()}
                                for col in pivot.columns
                            ]
                        },
                        "monthly_trend": monthly_trend,
                        "repeat_rates":  repeat_rates,
                        "cube_data":     cube_data,
                        "mod_class_heatmap": mod_class_heatmap,
                        "age_mod": age_mod,
                    }
        except Exception:
            db.session.rollback()
            logger.exception("Report 23 failed")

    return render_template(
        "report_23.html",
        display_start=start_date,
        display_end=end_date,
        metrics=metrics,
        chart_json=chart_json,
        run_report=run_report,
        filters=filters,
        mod_list=mod_list,
        class_list=class_list,
        sex_list=sex_list,
    )


@report_23_bp.route('/report/23/export', methods=['POST'])
@login_required
def export_report_23():
    denied = _export_allowed()
    if denied:
        return denied
    base_sql, start_date, end_date, params, extra_where = get_report_config(request.form)

    if not base_sql:
        return Response("No query configured.", status=500)

    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_23',
              detail={'from': start_date, 'to': end_date})

    sql = text(f"""
        WITH base_data AS ({base_sql}), {_PROC_NAMES_CTE}
        SELECT
            study_date, modality, patient_class, sex, age_at_exam,
            COALESCE(pn.name, base_data.proc_id::TEXT, 'Unknown') as procedure_description,
            CASE
                WHEN age_at_exam <= 0.083 THEN '[0-1 month]'
                WHEN age_at_exam <= 1     THEN '[1 month - 1 year]'
                WHEN age_at_exam <= 12    THEN '[1-12 years]'
                WHEN age_at_exam <= 18    THEN '[13-18]'
                WHEN age_at_exam <= 35    THEN '[19-35]'
                WHEN age_at_exam <= 64    THEN '[36-64]'
                ELSE '[65+]'
            END as age_group
        FROM base_data
        LEFT JOIN proc_names pn ON pn.code = UPPER(TRIM(base_data.proc_id::TEXT))
        WHERE study_date BETWEEN :s AND :e{extra_where}
        ORDER BY study_date DESC
    """)

    def generate():
        output = io.StringIO()
        writer = csv.writer(output)
        writer.writerow(['Study Date', 'Modality', 'Patient Class', 'Sex',
                         'Age at Exam', 'Procedure', 'Age Group'])
        yield output.getvalue()
        output.seek(0); output.truncate(0)

        with current_engine().connect() as conn:
            result = conn.execution_options(stream_results=True).execute(
                sql, params
            )
            for row in result:
                writer.writerow(csv_row(row))
                yield output.getvalue()
                output.seek(0); output.truncate(0)

    filename = f"population_{start_date}_to_{end_date}.csv"
    return Response(
        stream_with_context(generate()),
        mimetype="text/csv",
        headers={"Content-Disposition": attachment(filename)}
    )


_CONFLICT_SQL = """
    SELECT
        patient_db_uid,
        id              AS patient_id,
        fallback_id,
        birth_date::text,
        sex,
        number_of_patient_studies AS studies,
        last_update::text
    FROM etl_patient_view p
    WHERE p.fallback_id LIKE '%$$$%'
      -- patients are not filtered themselves: this keeps those with a study on this site
      AND EXISTS (SELECT 1 FROM etl_didb_studies s WHERE s.patient_db_uid = p.patient_db_uid)
    ORDER BY last_update DESC NULLS LAST
"""


@report_23_bp.route('/patients/conflicts')
@login_required
def conflict_count():
    try:
        count = db.session.execute(text(
            "SELECT COUNT(*) FROM etl_patient_view p WHERE p.fallback_id LIKE '%$$$%' "
            "AND EXISTS (SELECT 1 FROM etl_didb_studies s WHERE s.patient_db_uid = p.patient_db_uid)"
        )).scalar() or 0

        from flask import jsonify
        return jsonify({'count': int(count), 'error': None})
    except Exception:
        db.session.rollback()
        logger.exception("Patient ID conflict count failed")
        from flask import jsonify
        return jsonify({'count': 0, 'error': 'The count could not be read.'})


@report_23_bp.route('/patients/conflicts/export')
@login_required
def conflict_export():
    # The rows carry patient IDs and birth dates: Report 23's own access (the blueprint's
    # gate, routes/report_registry.py) and the licence's export switch.
    denied = _export_allowed()
    if denied:
        return denied
    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='patient_id_conflicts')
    # Fetch all rows and close the DB transaction before streaming the CSV.
    with current_engine().connect() as conn:
        rows = conn.execute(text(_CONFLICT_SQL)).mappings().fetchall()
        rows = [dict(r) for r in rows]

    def generate():
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(['patient_db_uid', 'patient_id', 'fallback_id',
                         'birth_date', 'sex', 'studies', 'last_update'])
        buf.seek(0); yield buf.getvalue(); buf.seek(0); buf.truncate(0)
        for r in rows:
            writer.writerow(csv_row([r['patient_db_uid'], r['patient_id'], r['fallback_id'],
                                     r['birth_date'], r['sex'], r['studies'], r['last_update']]))
            buf.seek(0); yield buf.getvalue(); buf.seek(0); buf.truncate(0)

    return Response(
        generate(),
        mimetype='text/csv',
        headers={'Content-Disposition': 'attachment; filename="conflict_patients.csv"'}
    )

# ── Self-register ─────────────────────────────────────────────
from routes.report_registry import register_report
# The conflict COUNT is a number the Super Report's card shows too, open to its readers;
# the list behind it (conflict_export) needs Report 23.
register_report(23, report_23_bp, report_23, export_report_23,
                open_endpoints=('report_23.conflict_count',))
