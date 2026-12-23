"""
routes/super_report.py
----------------------
Super Report — dynamic filters from ETL tables, comparison period,
and rule-based plain-language narrative. No LLM API required.

Ported from LAUMC on 2026-11-30: blocks chosen per user / for everyone (migration 0079),
the written analysis (utils/super_report_analysis.py) and scheduled emails through the
Email Server (utils/super_report_email.py, migration 0080). CHN differences:
  - PACS only: no RIS lead time, no CRN, no device utilization (LAUMC Report 34), no
    resident wet reads, no sites side by side (CHN is one site, one database).
  - TAT is CHN's: first open by a radiologist -> final report (utils/tat_first_open.py);
    a report with no reader open in the audit copy is counted, never timed.
  - Radiologist counts follow utils/radiologist_sql.py: by the day the report was FINALIZED.
  - original_storing_ae holds the modality group (CLAUDE.md convention 3); SR is the only
    modality left out (convention 2).

Register in registry.py:
    from routes.super_report import super_report_bp
    app.register_blueprint(super_report_bp)
"""

import logging
import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from flask import Blueprint, current_app, request, jsonify, render_template
from flask_login import login_required, current_user
from sqlalchemy import text
from db import db
from routes.insights_engine import dept_checks, run_dept_insights
from routes.report_cache import cache_get, cache_put
from utils.stats import _pct, _fmt
from utils.radiologist_sql import (ALIAS_JOIN, RAD_NAME, RAD_OK, FINAL_IN_RANGE,
                                   REPORT_ONCE, LOGIN_NAMES_CTE, report_mod_join)
from utils.tat_first_open import READERS_CTE, FIRST_OPEN_JOIN, TAT_MIN, audit_params
from utils.imported_studies import imported_sql, local_sql
from utils.super_report_analysis import compare_periods


def _is_admin():
    """CHN roles are admin | viewer | viewer2: LAUMC's 'settings' capability is admin here."""
    return getattr(current_user, "role", None) == "admin"


# The device label: what Modality / Procedures calls the AE ("Display As"), else nothing.
def _ae_label(alias):
    return f"NULLIF(BTRIM({alias}.display_aetitle), '')"

logger = logging.getLogger("SUPER_REPORT")
super_report_bp = Blueprint("super_report", __name__)

from utils.permissions import gate_blueprint  # noqa: E402
# A page tick of its own, as on LAUMC (open to every account until 2026-12-19; migration 0084
# ticked it for everyone who had it then)
gate_blueprint(super_report_bp, "super_report")


# ─────────────────────────────────────────────
#  PAGE ROUTE
# ─────────────────────────────────────────────


@super_report_bp.route("/viewer/super-report-page")
@login_required
def super_report_page():
    # Opens on the report start date (settings, migration 0076), as every report does.
    from db import get_report_start_date

    start = get_report_start_date()
    return render_template(
        "super_report.html",
        report_start_date=start.isoformat() if start else "",
        start=start.isoformat() if start else "",
        end=datetime.now().date().isoformat(),
        panel=_panel(),
    )


# The Super Report's dropdowns on the shared left panel (_report_filter_panel.html), named
# as super_report() reads them. Their options come from /viewer/super-report/filters, which
# the page loads; each has an "Apply filter" tick (<name>_on) that the page honours when it
# builds the query. Protocol Name and Body Part (Series) are not offered: the query never
# applied them, so picking one changed nothing.
_PANEL_FILTERS = (
    ("modality", "Modality"),
    ("storing_ae", "AE Title"),
    ("study_status", "Study Status"),
    ("procedure_code", "Procedure"),
    ("body_part", "Body Part"),
    ("patient_class", "Patient Class"),
    ("patient_location", "Patient Location"),
    ("sex", "Sex"),
    ("report_status", "Report Status"),
    ("order_status", "Order Status"),
    ("order_modality", "Order Modality"),
    ("signing_physician", "Signing Physician"),
    ("referring_physician", "Referring Physician"),
)


def _panel():
    return [
        {
            "name": name,
            "toggle": f"{name}_on",
            "label": label,
            "values": [],
            "selected": [],
            "enabled": True,
        }
        for name, label in _PANEL_FILTERS
    ]


# ─────────────────────────────────────────────
#  SAVED REPORTS ENDPOINTS
# ─────────────────────────────────────────────


# ─────────────────────────────────────────────
#  CHOSEN BLOCKS (item 43, migration 0079)
# ─────────────────────────────────────────────
# One list per person, and one for everyone (admins), migration 0079.


def _layout_rows(user_id):
    with db.engine.connect() as c:
        rows = c.execute(
            text("SELECT scope_key, blocks FROM public.super_report_layouts WHERE scope_key IN (:me, 'everyone')"),
            {"me": f"user:{user_id}"},
        ).fetchall()
    return {k: v for k, v in rows}


@super_report_bp.route("/viewer/super-report/layout", methods=["GET"])
@login_required
def get_layout():
    from utils import super_report_blocks as sr_blocks

    rows = _layout_rows(current_user.id)
    mine, everyone = rows.get(f"user:{current_user.id}"), rows.get("everyone")
    return jsonify({
        "blocks": [{"key": k, "label": label} for k, label, _ in sr_blocks.BLOCKS],
        "mine": sr_blocks.clean(mine) if mine else None,
        "everyone": sr_blocks.clean(everyone) if everyone else None,
        "can_everyone": _is_admin(),
    })


@super_report_bp.route("/viewer/super-report/layout", methods=["POST", "DELETE"])
@login_required
def save_layout():
    from utils import super_report_blocks as sr_blocks

    body = request.get_json(silent=True) or {}
    scope = (body.get("scope") or request.args.get("scope") or "me").strip()
    if scope not in ("me", "everyone"):
        return jsonify({"error": "scope is me or everyone"}), 400
    if scope == "everyone" and not _is_admin():
        return jsonify({"error": "Saving for everyone is for admins"}), 403
    key = "everyone" if scope == "everyone" else f"user:{current_user.id}"
    with db.engine.begin() as c:
        if request.method == "DELETE":
            c.execute(text("DELETE FROM public.super_report_layouts WHERE scope_key = :k"), {"k": key})
            return jsonify({"success": True, "scope": scope, "blocks": None})
        raw = body.get("blocks")
        if not isinstance(raw, list) or not any(str(b) in sr_blocks.KEYS for b in raw):
            return jsonify({"error": "Tick at least one block"}), 400
        blocks = sr_blocks.clean(raw)
        c.execute(
            text("""INSERT INTO public.super_report_layouts (scope_key, blocks, updated_by, updated_at)
                    VALUES (:k, CAST(:b AS jsonb), :u, NOW())
                    ON CONFLICT (scope_key) DO UPDATE
                    SET blocks = EXCLUDED.blocks, updated_by = EXCLUDED.updated_by, updated_at = NOW()"""),
            {"k": key, "b": json.dumps(blocks), "u": current_user.id},
        )
    return jsonify({"success": True, "scope": scope, "blocks": blocks})


# ─────────────────────────────────────────────
#  SCHEDULED EMAILS (item 43, migration 0080, utils/super_report_email.py)
# ─────────────────────────────────────────────
# Admins, like Report Composer's schedules; through the Email Server (migration 0078).


def _schedules_allowed():
    return _is_admin()


@super_report_bp.route("/viewer/super-report/schedules", methods=["GET"])
@login_required
def list_email_schedules():
    from utils import super_report_email as sre
    from utils.worklist_email import allowed_domains, is_ready, mail_config

    if not _schedules_allowed():
        return jsonify({"error": "Scheduled emails are for admins"}), 403
    cfg = mail_config()
    return jsonify({
        "schedules": sre.list_schedules(),
        "periods": [{"key": k, "label": v} for k, v in sre.PERIODS.items()],
        "mail_ready": is_ready(cfg),
        "allowed_domains": allowed_domains(cfg),
    })


@super_report_bp.route("/viewer/super-report/schedules", methods=["POST"])
@login_required
def save_email_schedule():
    from utils import super_report_email as sre
    from utils.worklist_email import ScheduleError

    if not _schedules_allowed():
        return jsonify({"error": "Scheduled emails are for admins"}), 403
    try:
        schedule_id = sre.save_schedule(request.get_json(silent=True) or {}, current_user.id)
    except ScheduleError as e:
        db.session.rollback()
        return jsonify({"error": str(e)}), 400
    return jsonify({"success": True, "id": schedule_id})


@super_report_bp.route("/viewer/super-report/schedules/<int:schedule_id>", methods=["DELETE"])
@login_required
def delete_email_schedule(schedule_id):
    from utils import super_report_email as sre

    if not _schedules_allowed():
        return jsonify({"error": "Scheduled emails are for admins"}), 403
    sre.delete_schedule(schedule_id)
    return jsonify({"success": True})


@super_report_bp.route("/viewer/super-report/schedules/<int:schedule_id>/send", methods=["POST"])
@login_required
def send_email_schedule_now(schedule_id):
    from utils import super_report_email as sre

    if not _schedules_allowed():
        return jsonify({"error": "Scheduled emails are for admins"}), 403
    s = sre.get_schedule(schedule_id)
    if not s:
        return jsonify({"error": "This schedule no longer exists"}), 404
    return jsonify(sre.send_schedule(s, started_by=current_user.id))


@super_report_bp.route("/viewer/super-report/schedules/<int:schedule_id>/runs", methods=["GET"])
@login_required
def email_schedule_runs(schedule_id):
    from utils import super_report_email as sre

    if not _schedules_allowed():
        return jsonify({"error": "Scheduled emails are for admins"}), 403
    return jsonify({"runs": sre.list_runs(schedule_id)})


@super_report_bp.route("/viewer/super-report/save", methods=["POST"])
@login_required
def save_super_report():
    """Save current filter preset under a user-defined name."""
    body = request.get_json() or {}
    name = (body.get("name") or "").strip()
    if not name:
        return jsonify({"success": False, "error": "Name is required"}), 400

    filter_json = body.get("filters", {})

    try:
        # Check for duplicate name for this user
        # Super Report saves have base_report_id = NULL (no backing report_template row)
        existing = db.session.execute(
            text(
                """
            SELECT id FROM saved_reports
            WHERE owner_user_id = :uid
              AND base_report_id IS NULL
              AND name = :name
        """
            ),
            {"uid": current_user.id, "name": name},
        ).fetchone()

        if existing:
            # Update existing
            db.session.execute(
                text(
                    """
                UPDATE saved_reports
                SET filter_json = :fj, updated_at = NOW()
                WHERE id = :id
            """
                ),
                {"fj": json.dumps(filter_json), "id": existing[0]},
            )
            saved_id = existing[0]
        else:
            # Insert new — base_report_id is NULL for Super Report presets
            result = db.session.execute(
                text(
                    """
                INSERT INTO saved_reports (name, owner_user_id, base_report_id, is_public, filter_json)
                VALUES (:name, :uid, NULL, FALSE, :fj)
                RETURNING id
            """
                ),
                {"name": name, "uid": current_user.id, "fj": json.dumps(filter_json)},
            )
            saved_id = result.fetchone()[0]

        db.session.commit()
        return jsonify({"success": True, "id": saved_id, "name": name})

    except Exception as e:
        db.session.rollback()
        logger.error(f"Save report error: {e}", exc_info=True)
        return jsonify({"success": False, "error": "The preset was not saved; see the application log."}), 500


@super_report_bp.route("/viewer/super-report/saved")
@login_required
def list_saved_reports():
    """List all saved Super Report presets for the current user."""
    try:
        rows = (
            db.session.execute(
                text(
                    """
            SELECT id, name, filter_json, created_at, updated_at
            FROM saved_reports
            WHERE owner_user_id = :uid
              AND base_report_id IS NULL
            ORDER BY updated_at DESC
        """
                ),
                {"uid": current_user.id},
            )
            .mappings()
            .fetchall()
        )

        return jsonify(
            [
                {
                    "id": r["id"],
                    "name": r["name"],
                    "filters": (
                        r["filter_json"]
                        if isinstance(r["filter_json"], dict)
                        else json.loads(r["filter_json"] or "{}")
                    ),
                    "updated_at": (
                        r["updated_at"].strftime("%Y-%m-%d %H:%M")
                        if r["updated_at"]
                        else None
                    ),
                }
                for r in rows
            ]
        )

    except Exception as e:
        logger.error(f"List saved reports error: {e}", exc_info=True)
        return jsonify({"error": "The presets could not be read; see the application log."}), 500


@super_report_bp.route("/viewer/super-report/saved/<int:report_id>", methods=["DELETE"])
@login_required
def delete_saved_report(report_id):
    """Delete a saved preset — only if owned by current user."""
    try:
        result = db.session.execute(
            text(
                """
            DELETE FROM saved_reports
            WHERE id = :id
              AND owner_user_id = :uid
              AND base_report_id IS NULL
        """
            ),
            {"id": report_id, "uid": current_user.id},
        )
        db.session.commit()

        if result.rowcount == 0:
            return jsonify({"success": False, "error": "Not found or not yours"}), 404
        return jsonify({"success": True})

    except Exception as e:
        db.session.rollback()
        logger.error(f"Delete saved report error: {e}", exc_info=True)
        return jsonify({"success": False, "error": "The preset was not deleted; see the application log."}), 500


@super_report_bp.route("/viewer/super-report/snapshots")
@login_required
def super_report_snapshots():
    """Return the latest pre-computed snapshot for each of the 3 standard periods."""
    try:
        rows = (
            db.session.execute(
                text(
                    """
            SELECT DISTINCT ON (period_label)
                period_label, period_start::text, period_end::text,
                computed_at, narrative, status
            FROM analytics_snapshots
            ORDER BY period_label, computed_at DESC
        """
                )
            )
            .mappings()
            .fetchall()
        )

        return jsonify(
            [
                {
                    "period_label": r["period_label"],
                    "period_start": r["period_start"],
                    "period_end": r["period_end"],
                    "computed_at": (
                        r["computed_at"].strftime("%d %b %Y %H:%M")
                        if r["computed_at"]
                        else None
                    ),
                    "narrative": r["narrative"] or "",
                    "status": r["status"],
                }
                for r in rows
            ]
        )

    except Exception as e:
        logger.error(f"Snapshots error: {e}", exc_info=True)
        return jsonify({"error": "The snapshots could not be read; see the application log."}), 500


@super_report_bp.route("/viewer/super-report/filters")
@login_required
def super_report_filters():
    # 19 SELECT DISTINCT queries below are expensive on the full ETL tables and
    # never change within a TTL window -- cached like everything else in
    # routes/report_cache.py (fixed key, no request params to vary on).
    cached = cache_get("super_report_filters", {})
    if cached is not None:
        return jsonify(cached)

    try:

        def distinct(sql):
            rows = db.session.execute(text(sql)).fetchall()
            return sorted(
                [r[0] for r in rows if r[0] is not None and str(r[0]).strip() != ""]
            )

        data = {
            "modality": distinct(
                "SELECT DISTINCT COALESCE(m.modality, s.study_modality) FROM etl_didb_studies s LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(s.original_storing_ae)) = UPPER(TRIM(m.aetitle)) WHERE COALESCE(m.modality, s.study_modality) IS NOT NULL AND COALESCE(m.modality, s.study_modality) != 'SR'"
            ),
            # Spelled as stored, since the filter compares the raw original_storing_ae
            # (on CHN the modality group, convention 3).
            "storing_ae": distinct(
                "SELECT DISTINCT original_storing_ae FROM etl_didb_studies WHERE original_storing_ae IS NOT NULL"
            ),
            "study_status": distinct(
                "SELECT DISTINCT study_status FROM etl_didb_studies WHERE study_status IS NOT NULL"
            ),
            "report_status": distinct(
                "SELECT DISTINCT report_status FROM etl_didb_studies WHERE report_status IS NOT NULL"
            ),
            "order_status": distinct(
                "SELECT DISTINCT order_status FROM etl_didb_studies WHERE order_status IS NOT NULL"
            ),
            "patient_class": distinct(
                "SELECT DISTINCT patient_class FROM etl_didb_studies WHERE patient_class IS NOT NULL"
            ),
            "patient_location": distinct(
                "SELECT DISTINCT patient_location FROM etl_didb_studies WHERE patient_location IS NOT NULL"
            ),
            "body_part": distinct(
                "SELECT DISTINCT study_body_part FROM etl_didb_studies WHERE study_body_part IS NOT NULL"
            ),
            "procedure_code": distinct(
                "SELECT DISTINCT procedure_code FROM etl_didb_studies WHERE procedure_code IS NOT NULL LIMIT 200"
            ),
            "signing_physician": distinct(
                "SELECT DISTINCT TRIM(CONCAT(signing_physician_first_name,' ',signing_physician_last_name)) FROM etl_didb_studies WHERE signing_physician_last_name IS NOT NULL AND signing_physician_last_name != ''"
            ),
            "referring_physician": distinct(
                "SELECT DISTINCT TRIM(CONCAT(referring_physician_first_name,' ',referring_physician_last_name)) FROM etl_didb_studies WHERE referring_physician_last_name IS NOT NULL AND referring_physician_last_name != ''"
            ),
            "sex": distinct(
                "SELECT DISTINCT sex FROM etl_patient_view WHERE sex IS NOT NULL"
            ),
            "order_control": distinct(
                "SELECT DISTINCT order_control FROM etl_orders WHERE order_control IS NOT NULL"
            ),
            "order_modality": distinct(
                "SELECT DISTINCT modality FROM etl_orders WHERE modality IS NOT NULL"
            ),
            # series modality / body part / protocol and age group are no longer lists here: the
            # query never applied the first three, and nothing on the page offers age group
            # (_request_filters, 2026-11-20). They were the costliest DISTINCTs of this endpoint.
            "ae_modality_map": dict(
                db.session.execute(
                    text(
                        "SELECT aetitle, modality FROM aetitle_modality_map WHERE aetitle IS NOT NULL AND modality IS NOT NULL"
                    )
                ).fetchall()
            ),
            # AE -> its "Display As" name (Modality / Procedures); AEs with no name are left out
            "ae_station_map": dict(
                db.session.execute(
                    text(
                        f"SELECT aetitle, {_ae_label('m')} FROM aetitle_modality_map m "
                        f"WHERE aetitle IS NOT NULL AND {_ae_label('m')} IS NOT NULL"
                    )
                ).fetchall()
            ),
            "procedure_name_map": dict(
                db.session.execute(
                    text(
                        "SELECT procedure_code, procedure_name FROM procedure_duration_map WHERE procedure_code IS NOT NULL AND procedure_name IS NOT NULL AND TRIM(procedure_name) != ''"
                    )
                ).fetchall()
            ),
        }
        cache_put("super_report_filters", {}, data)
        return jsonify(data)
    except Exception as e:
        logger.error(f"Filters error: {e}", exc_info=True)
        return jsonify({"error": "The filter lists could not be read; see the application log."}), 500


# ─────────────────────────────────────────────
#  MAIN ROUTE
# ─────────────────────────────────────────────


@super_report_bp.route("/viewer/super-report")
@login_required
def super_report():
    start = request.args.get("start")
    end = request.args.get("end")
    cmp_start = request.args.get("cmp_start")
    cmp_end = request.args.get("cmp_end")
    if not start or not end:
        return jsonify({"error": "start and end date required"}), 400

    # The server validates every date it is given, the comparison window included: the page's
    # updateCmpDates() is the single source of the AUTOMATIC comparison window (the same length,
    # ending the day before start) and sends it, but a hand-written URL or an old preset can
    # send anything. A date that does not parse used to fall through to delta = 30 with the
    # comparison dates left empty, so the previous period ran BETWEEN NULL AND NULL and every
    # change read as zero.
    try:
        d_start = datetime.strptime(start, "%Y-%m-%d")
        d_end = datetime.strptime(end, "%Y-%m-%d")
        if cmp_start and cmp_end:
            d_cmp_start = datetime.strptime(cmp_start, "%Y-%m-%d")
            d_cmp_end = datetime.strptime(cmp_end, "%Y-%m-%d")
    except ValueError:
        return jsonify({"error": "dates must be YYYY-MM-DD"}), 400
    if d_end < d_start:
        return jsonify({"error": "the end date is before the start date"}), 400
    delta = (d_end - d_start).days + 1
    # "No comparison" (customer, 2026-12-19): compare=0 reads the period alone. No previous
    # values, no changes, and the written analysis describes the period without "before".
    compare = request.args.get("compare", "1") != "0"
    if not compare:
        cmp_start = cmp_end = None
        cmp_days = 0
    elif not cmp_start or not cmp_end:
        d_cmp_end = d_start - timedelta(days=1)
        d_cmp_start = d_cmp_end - timedelta(days=delta - 1)
        cmp_start = d_cmp_start.strftime("%Y-%m-%d")
        cmp_end = d_cmp_end.strftime("%Y-%m-%d")
    elif d_cmp_end < d_cmp_start:
        return (
            jsonify({"error": "the comparison end date is before its start date"}),
            400,
        )
    if compare:
        cmp_days = (d_cmp_end - d_cmp_start).days + 1

    from utils.audit import log_event

    log_event(
        "report_run",
        category="report",
        resource_type="super_report",
        detail={"from": start, "to": end, "cmp_from": cmp_start, "cmp_to": cmp_end},
    )

    filters = _request_filters()
    # the blocks shown (item 43): only their slow sections are computed, for both periods
    from utils import super_report_blocks as sr_blocks

    blocks = sr_blocks.clean(request.args.getlist("blocks"))
    sections = sr_blocks.sections(blocks)

    # Cache key built post-resolution so an implicit vs. explicit cmp_start/end
    # (auto-computed above when omitted) still lands on the same key, and
    # multi-select values are pre-sorted so UI selection order doesn't cause a
    # spurious cache miss (report_cache's generic key-builder sorts only the
    # outer list, not values nested a level deeper).
    cache_key = {
        "start": start,
        "end": end,
        "compare": compare,
        "cmp_start": cmp_start,
        "cmp_end": cmp_end,
        **{k: (sorted(v) if isinstance(v, list) else v) for k, v in filters.items()},
        "blocks": sorted(blocks),
    }
    cached = cache_get("super_report", cache_key)
    if cached is not None:
        return jsonify(cached)

    try:
        if compare:
            current, previous = _collect_periods(
                ((start, end), (cmp_start, cmp_end)), filters, sections
            )
        else:
            (current,), previous = _collect_periods(((start, end),), filters, sections), None
        narrative = _generate_narrative(
            current, previous, start, end, cmp_start, cmp_end, cmp_days, blocks=blocks,
        )
        # the two full lists leave the page's data as one list of changes each
        changes = compare_periods(current, previous)
        for period in (current, previous or {}):
            period.pop("physicians_all", None)
            period.pop("procedures", None)
        result = {
            "current": current,
            "previous": previous if compare else {},
            "compare": compare,
            "changes": changes,
            "narrative": narrative,
            "cmp_start": cmp_start,
            "cmp_end": cmp_end,
            "delta_days": delta,
            "cmp_days": cmp_days,
            "crn_enabled": False,           # no CRN module on CHN
            "crn_dry_run": False,
            "blocks": blocks,
        }
        cache_put("super_report", cache_key, result)
        return jsonify(result)
    except Exception:
        logger.exception("Super report error")
        return jsonify({"error": "The report could not be computed; see the application log."}), 500


def _collect_periods(periods, filters, sections):
    """_collect_data for each (start, end) of periods, at the same time, in the order given.

    The current and the comparison period used to run one after the other in the request. Each
    now runs in its own thread with its own connection (CHN is one database, no site switch);
    gunicorn is 1 worker x 4 threads and the pool 5 + 10, so the two fit. Each period's time is
    logged (SUPER_REPORT), so a slow report says where its time went. Same method as LAUMC
    (2026-12-11)."""
    app = current_app._get_current_object()

    def one(period):
        t0 = time.monotonic()
        with app.app_context():
            try:
                return _collect_data(period[0], period[1], filters, sections=sections)
            finally:
                db.session.remove()
                logger.info(
                    "super report %s to %s: %.1f s (sections %s)",
                    period[0], period[1], time.monotonic() - t0,
                    "all" if sections is None else (", ".join(sorted(sections)) or "cheap only"),
                )

    with ThreadPoolExecutor(max_workers=len(periods), thread_name_prefix="super_report") as pool:
        return list(pool.map(one, periods))


# ─────────────────────────────────────────────
#  DATA COLLECTION
# ─────────────────────────────────────────────


def _build_where(start, end, filters, imported=False):
    """imported: False (default) = the site's own studies, the figure every block shows;
    True = imported studies only (accession "Import-…", utils/imported_studies.py), for
    their own KPI; None = both, for the radiologist matrix, which counts reports by
    final date as Report 36 does and so keeps a reported import."""
    clauses = [
        "s.study_date BETWEEN :start AND :end",
        "COALESCE(m.modality, s.study_modality, '') != 'SR'",   # convention 2: SR only
    ]
    if imported is not None:
        clauses.append(imported_sql("s") if imported else local_sql("s"))
    params = {"start": start, "end": end}

    multi = {
        "storing_ae": ("s.original_storing_ae", "storing_ae"),
        "study_status": ("s.study_status", "study_status"),
        "report_status": ("s.report_status", "report_status"),
        "order_status": ("s.order_status", "order_status"),
        "patient_class": ("s.patient_class", "patient_class"),
        "patient_location": ("s.patient_location", "patient_location"),
        "body_part": ("s.study_body_part", "body_part"),
        "procedure_code": ("s.procedure_code", "procedure_code"),
        "sex": ("p.sex", "sex"),
        # No age_group: the page's age filter is the min / max range below (sr_extra); no
        # dropdown offers age_group, and the two together ANDed (review of 2026-11-20).
    }
    for fk, (col, pk) in multi.items():
        if filters.get(fk):
            clauses.append(f"{col} = ANY(:{pk})")
            params[pk] = filters[fk]

    if filters.get("modality"):
        clauses.append("COALESCE(m.modality, s.study_modality) = ANY(:modality)")
        params["modality"] = filters["modality"]

    if filters.get("signing_physician"):
        clauses.append(
            "TRIM(CONCAT(s.signing_physician_first_name,' ',s.signing_physician_last_name)) = ANY(:signing_physician)"
        )
        params["signing_physician"] = filters["signing_physician"]

    if filters.get("referring_physician"):
        clauses.append(
            "TRIM(CONCAT(s.referring_physician_first_name,' ',s.referring_physician_last_name)) = ANY(:referring_physician)"
        )
        params["referring_physician"] = filters["referring_physician"]

    if filters.get("has_report") == "Yes":
        clauses.append("s.study_has_report = TRUE")
    elif filters.get("has_report") == "No":
        clauses.append("s.study_has_report = FALSE")

    if filters.get("age_min"):
        clauses.append("s.age_at_exam >= :age_min")
        params["age_min"] = float(filters["age_min"])
    if filters.get("age_max"):
        clauses.append("s.age_at_exam <= :age_max")
        params["age_max"] = float(filters["age_max"])

    return " AND ".join(clauses), params


def stored_filters(saved):
    """A scheduled email's saved filters ({name: [values]}, item 43) in _request_filters' shape,
    read exactly as a page request would be."""
    from werkzeug.datastructures import MultiDict

    args = MultiDict()
    for key, value in (saved or {}).items():
        for v in value if isinstance(value, list) else [value]:
            if v not in (None, ""):
                args.add(str(key), str(v))
    return _request_filters(args)


def _request_filters(args=None):
    """The filters of /viewer/super-report and /viewer/super-report/sites, as named there.
    Only filters a query applies: series_modality, body_part_series and protocol_name were read
    and never applied, age_group was offered by nothing on the page (review of 2026-11-20);
    migration 0180 took them out of the saved presets. order_control and order_modality apply
    to the orders figures. args: request.args, or a scheduled email's (stored_filters)."""
    args = request.args if args is None else args
    filters = {
        k: args.getlist(k)
        for k in [
            "modality",
            "storing_ae",
            "study_status",
            "report_status",
            "order_status",
            "patient_class",
            "patient_location",
            "body_part",
            "procedure_code",
            "signing_physician",
            "referring_physician",
            "sex",
            "order_control",
            "order_modality",
        ]
    }
    filters["has_report"] = args.get("has_report")
    filters["age_min"] = args.get("age_min")
    filters["age_max"] = args.get("age_max")
    return filters


def _joins(alias="m"):
    """The AE map (m, or alias) and patient (p) joins every study query here uses. Why the map join
    is LATERAL ... LIMIT 1: see _collect_data. station_name is the AE's "Display As" name.
    etl_patient_view.patient_db_uid is the PK, so p is 1:1.
    """
    mj = (
        "LEFT JOIN LATERAL ("
        f"SELECT m0.modality, {_ae_label('m0')} AS station_name "
        "FROM aetitle_modality_map m0 "
        "WHERE UPPER(TRIM(m0.aetitle)) = UPPER(TRIM(s.original_storing_ae)) "
        f"ORDER BY m0.id LIMIT 1) {alias} ON TRUE"
    )
    pj = "LEFT JOIN etl_patient_view p ON p.patient_db_uid = s.patient_db_uid"
    return mj, pj


# The study columns the queries of _collect_data read (beyond the page's filters, applied once in
# _studies_once). A query reading another s.* column needs it added here: without it the query
# fails with "column does not exist", it never answers wrong.
_STUDY_COLS = (
    "study_db_uid", "patient_db_uid", "number_of_study_images", "original_storing_ae",
    "study_has_report", "study_modality", "study_date", "referring_physician_first_name",
    "referring_physician_last_name", "patient_class", "age_at_exam", "insert_time",
    "rep_final_timestamp", "rep_final_signed_by", "study_instance_uid",
    "signing_physician_first_name", "signing_physician_last_name", "procedure_code",
    "accession_number", "study_status", "assign_to_doctor", "rep_has_addendum",
)
# The joins of a query reading a temporary table: m and p are its own columns.
_ONCE_MJ = ("CROSS JOIN LATERAL (SELECT s.m_modality AS modality, "
            "s.m_station_name AS station_name) m")
_ONCE_PJ = "CROSS JOIN LATERAL (SELECT s.p_sex AS sex) p"
_ANALYZE_COLS = ("study_db_uid, study_date, m_modality, study_modality, original_storing_ae, "
                 "patient_class, procedure_code, study_instance_uid")


def _studies_once(name, where, params, mj, pj):
    """The studies a set of figures reads, read once into the temporary table `name`.

    The Super Report ran about fifteen queries per period, each working out again over the
    whole period the same studies: etl_didb_studies, its AE-map and patient joins, the page's
    WHERE. They now read a temporary table holding them once, with the map's and patient's
    columns beside the study's, and each query keeps its text: m and p become the table's own
    columns, the WHERE is TRUE. Same method as LAUMC (2026-12-11, a year against a year from
    127 s to 25 s there).

    The table lives in the transaction (ON COMMIT DROP, gone with a rollback too) and is dropped
    by _once_done once the last query has read it. Returns (source, mj, pj, where).

    JIT is off for the transaction the table lives in (utils/pg_tuning.py): every query that
    reads it runs without compiling first."""
    from utils.pg_tuning import jit_off
    jit_off()
    db.session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{name}"))
    db.session.execute(
        text(
            f"""
        CREATE TEMP TABLE {name} ON COMMIT DROP AS
        SELECT {", ".join("s." + c for c in _STUDY_COLS)},
               m.modality AS m_modality, m.station_name AS m_station_name, p.sex AS p_sex
        FROM etl_didb_studies s {mj} {pj} WHERE {where}
    """
        ),
        params,
    )
    # A temporary table has no statistics until asked: the planner would guess its size. Only
    # the columns grouped or joined on: the whole table's took 0.67 s of a 150k-study year, these
    # 0.1 s, and the row count is set either way.
    db.session.execute(text(f"ANALYZE pg_temp.{name} ({_ANALYZE_COLS})"))
    return f"pg_temp.{name}", _ONCE_MJ, _ONCE_PJ, "TRUE"


def _once_done(*names):
    for name in names:
        db.session.execute(text(f"DROP TABLE IF EXISTS pg_temp.{name}"))


# ── Orders without a study (customer, 2026-12-19) ─────────────────────────
# Measured on CHN, November 2026 (3,128 orders, 2,832 studies):
#   - an order's patient is the PACS patient through etl_patient_view.mdl_patient_dbid
#     (2,851 of 2,866 linked pairs); etl_orders.patient_dbid never equals patient_db_uid
#   - an unlinked order carries no Study Instance UID: the UID cannot match anything
#   - orders and studies name modalities alike, but for plain X-ray (DX, DR, CR: one group here)
# A candidate is a study of the order's patient, of its modality, within a day of the order,
# that no order holds. 16 of the 137 scheduled orders without a study had one; most others are
# a patient whose study that day is already under another order (procedures done together).
def _xr(col):
    return f"(CASE WHEN UPPER(TRIM({col})) IN ('DX', 'DR', 'CR') THEN 'XR' ELSE UPPER(TRIM({col})) END)"


def _order_near_sql(order_where):
    """The unlinked, not-cancelled orders of order_where, each beside the studies of its patient
    within a day (SR and imported studies out). is_match: the study is free and of its modality."""
    return f"""
        o AS MATERIALIZED (
            SELECT o.order_dbid, o.patient_dbid, o.modality, o.proc_text, o.order_status,
                   o.scheduled_datetime, o.scheduled_datetime::date AS d,
                   (COALESCE(o.order_control, '') = 'CA') AS cancelled,
                   COALESCE(o.has_study, FALSE) AS has_study
            FROM etl_orders o WHERE {order_where}
        ),
        near AS MATERIALIZED (
            SELECT u.order_dbid, s.study_db_uid, s.study_date, s.accession_number, s.study_description,
                   COALESCE(s.original_storing_ae, s.study_modality) AS study_modality,
                   (NOT EXISTS (SELECT 1 FROM etl_orders o2 WHERE o2.study_db_uid = s.study_db_uid)
                    AND {_xr("COALESCE(s.original_storing_ae, s.study_modality)")} = {_xr("u.modality")}) AS is_match
            FROM o u
            JOIN etl_patient_view p ON p.mdl_patient_dbid = u.patient_dbid
            JOIN etl_didb_studies s ON s.patient_db_uid = p.patient_db_uid
                                   AND s.study_date BETWEEN u.d - 1 AND u.d + 1
            WHERE NOT u.has_study AND NOT u.cancelled
              AND COALESCE(s.original_storing_ae, s.study_modality, '') <> 'SR' AND {local_sql("s")}
        )"""


def _order_breakdown(order_where, params, studies_src):
    """Where every order of the period went, and the studies of the period with no order."""
    row = db.session.execute(text(f"""
        WITH {_order_near_sql(order_where)},
        per AS (SELECT order_dbid, BOOL_OR(is_match) AS is_match FROM near GROUP BY 1)
        SELECT COUNT(*) FILTER (WHERE o.has_study AND NOT o.cancelled)                AS performed,
               COUNT(*) FILTER (WHERE o.has_study AND o.cancelled)                    AS cancelled_with_study,
               COUNT(*) FILTER (WHERE NOT o.has_study AND o.cancelled)                AS cancelled,
               COUNT(*) FILTER (WHERE NOT o.has_study AND NOT o.cancelled AND per.is_match)      AS candidates,
               COUNT(*) FILTER (WHERE NOT o.has_study AND NOT o.cancelled AND NOT per.is_match)  AS other_study,
               COUNT(*) FILTER (WHERE NOT o.has_study AND NOT o.cancelled AND per.order_dbid IS NULL) AS no_study,
               (SELECT COUNT(DISTINCT study_db_uid) FROM near WHERE is_match)            AS candidate_studies
        FROM o LEFT JOIN per USING (order_dbid)
    """), params).mappings().fetchone()
    out = {k: int(v or 0) for k, v in dict(row).items()}
    out["studies_without_order"] = int(db.session.execute(text(f"""
        SELECT COUNT(DISTINCT s.study_db_uid) FROM {studies_src} s
        WHERE NOT EXISTS (SELECT 1 FROM etl_orders o WHERE o.study_db_uid = s.study_db_uid)
    """)).scalar() or 0)
    return out


@super_report_bp.route("/viewer/super-report/order-candidates")
@login_required
def order_candidates():
    """The candidate pairs of the Orders card: an order without a study, and the study of its
    patient that could be its own. For checking, and linking, in the PACS. No patient identity."""
    start, end = request.args.get("start"), request.args.get("end")
    try:
        datetime.strptime(start or "", "%Y-%m-%d")
        datetime.strptime(end or "", "%Y-%m-%d")
    except ValueError:
        return jsonify({"error": "dates must be YYYY-MM-DD"}), 400
    filters = _request_filters()
    op = {"start": start, "end": end}
    oc = ["o.scheduled_datetime::date BETWEEN :start AND :end"]
    if filters.get("order_modality"):
        oc.append("o.modality = ANY(:order_modality)")
        op["order_modality"] = filters["order_modality"]
    if filters.get("order_control"):
        oc.append("o.order_control = ANY(:order_control)")
        op["order_control"] = filters["order_control"]
    try:
        rows = db.session.execute(text(f"""
            WITH {_order_near_sql(" AND ".join(oc))}
            SELECT o.scheduled_datetime, o.modality AS order_modality, o.proc_text, o.order_status,
                   n.study_date, n.study_modality, n.accession_number, n.study_description
            FROM near n JOIN o USING (order_dbid)
            WHERE n.is_match
            ORDER BY o.scheduled_datetime, n.study_date
            LIMIT 501
        """), op).mappings().fetchall()
    except Exception:
        db.session.rollback()
        logger.exception("order candidates failed")
        return jsonify({"error": "The list could not be read."}), 500
    pairs = [{
        "scheduled": r["scheduled_datetime"].strftime("%Y-%m-%d %H:%M") if r["scheduled_datetime"] else None,
        "order_modality": r["order_modality"], "procedure": r["proc_text"], "order_status": r["order_status"],
        "study_date": r["study_date"].isoformat() if r["study_date"] else None,
        "study_modality": r["study_modality"], "accession": r["accession_number"],
        "study_description": r["study_description"],
    } for r in rows[:500]]
    return jsonify({"pairs": pairs, "more": len(rows) > 500})


def _collect_data(start, end, filters, include_rollups=True, sections=None):
    """sections: the slow data sections to compute (utils/super_report_blocks.sections of the
    blocks shown); None computes all. Items 42/43 (26 Nov): the comparison period is computed
    with the same sections as the current one, so the analysis compares every figure.
    include_rollups is kept for the email's callers; CHN has no rollup that depends on it."""
    def want(section):
        return sections is None or section in sections

    where, params = _build_where(start, end, filters)
    where_any, _ = _build_where(start, end, filters, imported=None)
    where_imp, _ = _build_where(start, end, filters, imported=True)
    # LATERAL ... LIMIT 1, not a plain LEFT JOIN. aetitle_modality_map's UNIQUE is on
    # the RAW aetitle while every consumer matches on UPPER(TRIM(...)), so 'ct99' and
    # 'CT99' are both legal rows AND both match the same study -- the fan-out migration
    # 0116 had to repair, and which the RIS import can recreate on any cycle (0116's
    # own closing note).
    #
    # Why it mattered here more than elsewhere: total_studies is COUNT(DISTINCT
    # s.study_db_uid) and is immune, while every other figure feeding the brief is
    # COUNT(*) or SUM() over this join. A duplicated AE inflated the numerators and left
    # the denominator alone, so the narrative printed shares against a smaller total --
    # reproduced with one duplicate row on 20% of studies: modality shares summing to
    # 120%, physician shares 20% high, total_images 20% high, and "Reporting coverage:
    # 115.0% (1,150 of 1,000 studies signed)".
    #
    # LIMIT 1 makes one study exactly one row whether or not duplicates exist, so this
    # holds even after the next mapping sync. ORDER BY id keeps the choice deterministic.
    mj, pj = _joins()
    # the joins as read straight from etl_didb_studies, for the queries that read their own studies
    mj_view, pj_view = mj, pj
    # The page's own studies, read once: every figure below reads them (_studies_once).
    src, mj, pj, where = _studies_once("sr_studies", where, params, mj, pj)

    kpis = (
        db.session.execute(
            text(
                f"""
        SELECT COUNT(DISTINCT s.study_db_uid)     AS total_studies,
               COUNT(DISTINCT s.patient_db_uid)   AS total_patients,
               SUM(s.number_of_study_images)      AS total_images,
               COUNT(DISTINCT s.original_storing_ae) AS active_aes,
               COUNT(*) FILTER (WHERE s.study_has_report=TRUE) AS studies_with_report
        FROM {src} s {mj} {pj} WHERE {where}
    """
            ),
            params,
        )
        .mappings()
        .fetchone()
    )

    # Imported studies: out of every study figure here, counted on their own with the
    # same filters (utils/imported_studies.py).
    imported_by_mod = (
        db.session.execute(
            text(
                f"""
        SELECT COALESCE(m.modality, s.study_modality, 'N/A') AS modality, COUNT(*) AS cnt
        FROM etl_didb_studies s {mj_view} {pj_view} WHERE {where_imp}
        GROUP BY 1 ORDER BY cnt DESC, 1
    """
            ),
            params,
        )
        .mappings()
        .fetchall()
    )

    # orders
    op = {"start": start, "end": end}
    oc = ["o.scheduled_datetime::date BETWEEN :start AND :end"]
    if filters.get("order_modality"):
        oc.append("o.modality = ANY(:order_modality)")
        op["order_modality"] = filters["order_modality"]
    if filters.get("order_control"):
        oc.append("o.order_control = ANY(:order_control)")
        op["order_control"] = filters["order_control"]
    orders = (
        db.session.execute(
            text(
                f"""
        SELECT COUNT(*) AS total,
               COUNT(*) FILTER (WHERE has_study=TRUE) AS fulfilled,
               ROUND(COUNT(*) FILTER (WHERE has_study=TRUE)*100.0/NULLIF(COUNT(*),0),1) AS fulfillment_pct
        FROM etl_orders o WHERE {" AND ".join(oc)}
    """
            ),
            op,
        )
        .mappings()
        .fetchone()
    )

    order_gap = _order_breakdown(" AND ".join(oc), op, src)

    # storage
    sp = {"start": start, "end": end}
    sc = ["study_date BETWEEN :start AND :end"]
    if filters.get("modality"):
        sc.append("modality = ANY(:modality)")
        sp["modality"] = filters["modality"]
    storage = (
        db.session.execute(
            text(
                f"""
        SELECT COALESCE(SUM(total_gb),0) AS total_gb,
               COALESCE(SUM(study_count),0) AS total_study_count,
               ROUND(COALESCE(SUM(total_gb),0)/NULLIF(COUNT(DISTINCT study_date),0),2) AS avg_gb_per_day
        FROM summary_storage_daily WHERE {" AND ".join(sc)}
    """
            ),
            sp,
        )
        .mappings()
        .fetchone()
    )

    storage_by_mod = (
        db.session.execute(
            text(
                f"""
        SELECT COALESCE(modality,'N/A') AS modality, ROUND(SUM(total_gb)::numeric,2) AS gb
        FROM summary_storage_daily WHERE {" AND ".join(sc)}
        GROUP BY 1 ORDER BY gb DESC LIMIT 5
    """
            ),
            sp,
        )
        .mappings()
        .fetchall()
    )

    top_mods = (
        db.session.execute(
            text(
                f"""
        SELECT COALESCE(m.modality,s.study_modality,'N/A') AS modality, COUNT(*) AS cnt
        FROM {src} s {mj} {pj} WHERE {where}
        GROUP BY 1 ORDER BY cnt DESC LIMIT 5
    """
            ),
            params,
        )
        .mappings()
        .fetchall()
    )

    peak = (
        db.session.execute(
            text(
                f"""
        SELECT s.study_date::text AS peak_day, COUNT(*) AS peak_count
        FROM {src} s {mj} {pj} WHERE {where}
        GROUP BY s.study_date ORDER BY peak_count DESC LIMIT 1
    """
            ),
            params,
        )
        .mappings()
        .fetchone()
    )

    avg_day = (
        db.session.execute(
            text(
                f"""
        SELECT ROUND(COUNT(*)/NULLIF(COUNT(DISTINCT s.study_date),0)::numeric,1) AS avg_per_day
        FROM {src} s {mj} {pj} WHERE {where}
    """
            ),
            params,
        )
        .mappings()
        .fetchone()
    )

    # every referring physician: the list shown is its first 30, the changes need them all (one
    # who leaves the first 30 has not stopped sending)
    physicians_all = (
        db.session.execute(
            text(
                f"""
        SELECT TRIM(CONCAT(s.referring_physician_first_name,' ',s.referring_physician_last_name)) AS physician,
               COUNT(*) AS cnt
        FROM {src} s {mj} {pj} WHERE {where}
          AND s.referring_physician_last_name IS NOT NULL AND s.referring_physician_last_name != ''
        GROUP BY 1 ORDER BY cnt DESC, 1
    """
            ),
            params,
        )
        .mappings()
        .fetchall()
    )

    # ── Patient-class category mapping (configurable via settings table) ────
    _pc_rows = db.session.execute(
        text(
            "SELECT key, value FROM settings WHERE key IN ('pc_inpatient', 'pc_outpatient', 'pc_emergency')"
        )
    ).fetchall()
    _pc_cfg = {r[0]: r[1] for r in _pc_rows}
    # Each category's classes are a bound array parameter (= ANY, as in _build_where), never
    # quoted into the SQL text. pc_params joins params wherever one of these filters is used.
    pc_params = {}

    def _pc_filter(cfg_key, default):
        vals = [
            v.strip() for v in _pc_cfg.get(cfg_key, default).split(",") if v.strip()
        ]
        if not vals:
            return "FALSE"
        pc_params[cfg_key] = vals
        return f"s.patient_class = ANY(:{cfg_key})"

    inp_filter = _pc_filter("pc_inpatient", "I,IP,INPAT,INPATIENT,INN")
    outp_filter = _pc_filter("pc_outpatient", "O,OP,OUTPAT,OUTPATIENT,AMB,AMBULATORY")

    demo = (
        db.session.execute(
            text(
                f"""
        SELECT COUNT(*) FILTER (WHERE p.sex ILIKE 'M%') AS male,
               COUNT(*) FILTER (WHERE p.sex ILIKE 'F%') AS female,
               COUNT(*) FILTER (WHERE {inp_filter}) AS inpatient,
               COUNT(*) FILTER (WHERE {outp_filter}) AS outpatient,
               ROUND(AVG(s.age_at_exam),1) AS avg_age,
               MIN(s.age_at_exam) AS min_age,
               MAX(s.age_at_exam) AS max_age
        FROM {src} s {mj} {pj} WHERE {where}
    """
            ),
            {**params, **pc_params},
        )
        .mappings()
        .fetchone()
    )

    pc_breakdown = (
        db.session.execute(
            text(
                f"""
        SELECT COALESCE(s.patient_class, 'Unknown') AS class, COUNT(*) AS cnt
        FROM {src} s {mj} {pj} WHERE {where}
        GROUP BY 1 ORDER BY cnt DESC
    """
            ),
            params,
        )
        .mappings()
        .fetchall()
    )

    er_filter = _pc_filter("pc_emergency", "E,EP,ER,EMERGENCY,URG,URGENT")

    # Busiest AE title by study count in period
    ae_busy_row = (
        db.session.execute(
            text(
                f"""
        SELECT s.original_storing_ae AS aetitle, m.station_name AS station_name, COUNT(*) AS cnt
        FROM {src} s {mj} {pj}
        WHERE {where} AND s.original_storing_ae IS NOT NULL
        GROUP BY s.original_storing_ae, m.station_name ORDER BY cnt DESC LIMIT 1
    """
            ),
            params,
        )
        .mappings()
        .fetchone()
    )

    # Most idle configured AE (fewest studies in period — includes 0-study AEs). A retired
    # modality (Modality / Procedures, migration 0085: CR) is not a candidate: it is always 0.
    _idle_params = {"start": start, "end": end}
    ae_idle_row = (
        db.session.execute(
            text(
                f"""
        SELECT am.aetitle, {_ae_label('am')} AS station_name, COALESCE(sub.cnt, 0) AS cnt
        FROM aetitle_modality_map am
        LEFT JOIN (
            SELECT original_storing_ae, COUNT(*) AS cnt
            FROM etl_didb_studies
            WHERE study_date BETWEEN :start AND :end
              AND {local_sql(None)}
            GROUP BY original_storing_ae
        ) sub ON UPPER(TRIM(sub.original_storing_ae)) = UPPER(TRIM(am.aetitle))
        WHERE am.modality != 'SR' AND NOT am.retired
        ORDER BY cnt ASC LIMIT 1
    """
            ),
            _idle_params,
        )
        .mappings()
        .fetchone()
    )

    # ── TAT (CHN): first open by a radiologist -> final report ─────
    # utils/tat_first_open.py (hospital decision 2026-11-26). A final report with no reader
    # open in the PACS audit copy is counted in reported_count, never timed (tat_min NULL),
    # so every median below is over the timed reports only.
    tat_on = want("tat") or want("er_delayed") or want("er")
    tat_params = {**params, **pc_params, **audit_params(db.session)}
    # Each study's clock, worked out once (the readers list scans every study, the first open
    # reads the audit copy) and read by the three TAT figures below.
    timed_cte = "WITH timed AS (SELECT * FROM pg_temp.sr_timed)"
    if tat_on:
        from utils.pg_tuning import jit_off
        jit_off()                       # the per-study first-open lookup: no JIT compile first
        db.session.execute(text("DROP TABLE IF EXISTS pg_temp.sr_timed"))
        db.session.execute(
            text(
                f"""
            CREATE TEMP TABLE sr_timed ON COMMIT DROP AS
            WITH {READERS_CTE}
            SELECT s.study_db_uid, s.study_date,
                   COALESCE(m.modality, s.study_modality, 'Unknown') AS modality,
                   ({er_filter}) AS is_er,
                   s.rep_final_timestamp IS NOT NULL AS reported,
                   {TAT_MIN} AS tat_min
            FROM {src} s {mj} {pj}
            {FIRST_OPEN_JOIN}
            WHERE {where}
        """
            ),
            tat_params,
        )
        db.session.execute(text("ANALYZE pg_temp.sr_timed (study_date, modality, is_er)"))

    # Non-ER studies with TAT > P75 on days that also had ER volume (resource contention proxy)
    er_delayed = 0
    if "pc_emergency" in pc_params and want("er_delayed"):
        er_delayed_row = (
            db.session.execute(
                text(
                    f"""
            {timed_cte},
            er_days AS (SELECT DISTINCT study_date FROM timed WHERE is_er),
            p75 AS (SELECT PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY tat_min) AS val
                    FROM timed WHERE tat_min IS NOT NULL)
            SELECT COUNT(*) AS cnt
            FROM timed t JOIN er_days ed ON t.study_date = ed.study_date CROSS JOIN p75
            WHERE NOT t.is_er AND t.tat_min > p75.val
        """
                ),
                tat_params,
            )
            .mappings()
            .fetchone()
        )
        er_delayed = int(er_delayed_row.get("cnt") or 0) if er_delayed_row else 0

    tat = None
    tat_by_mod = []
    if tat_on:
        tat = (
            db.session.execute(
                text(
                    f"""
            {timed_cte}
            SELECT
                ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tat_min)::numeric, 1) AS median_tat_min,
                COUNT(*) FILTER (WHERE reported) AS reported_count,
                COUNT(tat_min) AS timed_count,
                ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tat_min) FILTER (WHERE is_er)::numeric, 1) AS er_median_tat_min,
                COUNT(*) FILTER (WHERE is_er AND reported) AS er_reported_count,
                ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tat_min) FILTER (WHERE NOT is_er)::numeric, 1) AS non_er_median_tat_min,
                COUNT(*) FILTER (WHERE NOT is_er AND reported) AS non_er_reported_count
            FROM timed
        """
                ),
                tat_params,
            )
            .mappings()
            .fetchone()
        )
        tat_by_mod = (
            db.session.execute(
                text(
                    f"""
            {timed_cte}
            SELECT modality,
                   ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tat_min)::numeric, 1) AS median_tat_min,
                   COUNT(*) AS cnt
            FROM timed WHERE tat_min IS NOT NULL
            GROUP BY 1 ORDER BY median_tat_min DESC
        """
                ),
                tat_params,
            )
            .mappings()
            .fetchall()
        )

    # ── Daily study volume (time series for charts) ───────────────
    daily_series = (
        db.session.execute(
            text(
                f"""
        SELECT s.study_date::text AS date, COUNT(*) AS cnt
        FROM {src} s {mj} {pj} WHERE {where}
        GROUP BY s.study_date ORDER BY s.study_date
    """
            ),
            params,
        )
        .mappings()
        .fetchall()
    )

    # ── Studies per modality (full breakdown) ─────────────────────
    modality_series = (
        db.session.execute(
            text(
                f"""
        SELECT COALESCE(m.modality, s.study_modality, 'Unknown') AS modality,
               COUNT(*) AS cnt
        FROM {src} s {mj} {pj} WHERE {where}
        GROUP BY 1 ORDER BY cnt DESC LIMIT 15
    """
            ),
            params,
        )
        .mappings()
        .fetchall()
    )

    # ── Radiologist matrix: reports × modality / origin / procedure / month ─
    # CHN rule (utils/radiologist_sql.py): a report counts on the day it was FINALIZED, so the
    # study-date bound of the page's WHERE is swapped for the final-date one; every other
    # filter applies as on the rest of the page.
    rad_where = where_any.replace("s.study_date BETWEEN :start AND :end", FINAL_IN_RANGE, 1)
    # A report on a scanned-document study (OT) counts under its real modality, and not at all
    # when its accession is already counted on a study with images, as on Report 36.
    rad_where += " AND " + REPORT_ONCE
    rad_mj = report_mod_join(_joins("m0")[0], "station_name")
    # Its studies (both kinds, by final date) differ from the page's: read once on their own,
    # and only when the matrix is shown (otherwise each query is cut short by :rad_on).
    rad_on = want("rad_matrix") or want("rad_perf")
    if rad_on:
        rad_src, rad_mj, rad_pj, rad_where = _studies_once(
            "sr_rad_studies", rad_where, params, rad_mj, pj_view)
    else:
        rad_src, rad_pj = "etl_didb_studies", pj_view
    _PAM_SR = ALIAS_JOIN
    _RAD = RAD_NAME
    _RAD_OK = "TRUE " + RAD_OK

    rad_mod_rows = (
        db.session.execute(
            text(
                f"""
        SELECT {_RAD} AS radiologist,
               COALESCE(m.modality, s.study_modality, 'Unknown') AS dim,
               COUNT(DISTINCT s.study_db_uid) AS cnt
        FROM {rad_src} s {rad_mj} {rad_pj} {_PAM_SR}
        WHERE {rad_where} AND {_RAD_OK} AND :rad_on
        GROUP BY 1, 2 ORDER BY 1, 3 DESC
    """
            ),
            {**params, "rad_on": want("rad_matrix")},
        )
        .mappings()
        .fetchall()
    )

    # Where the exam came from, each report once: External = imported (the accession rule of
    # utils/imported_studies.py; an import matched to a CHN order since has a local accession,
    # so it is Local), then ER by patient class, then Local. No split by AE title: CHN has no
    # device identity (CLAUDE.md convention 3), it only repeated the modality.
    rad_origin_rows = (
        db.session.execute(
            text(
                f"""
        SELECT {_RAD} AS radiologist,
               CASE WHEN {imported_sql("s")} THEN 'External'
                    WHEN {er_filter} THEN 'ER'
                    ELSE 'Local' END AS dim,
               COUNT(DISTINCT s.study_db_uid) AS cnt
        FROM {rad_src} s {rad_mj} {rad_pj} {_PAM_SR}
        WHERE {rad_where} AND {_RAD_OK} AND :rad_on
        GROUP BY 1, 2 ORDER BY 1, 3 DESC
    """
            ),
            {**params, **pc_params, "rad_on": want("rad_matrix")},
        )
        .mappings()
        .fetchall()
    )

    rad_proc_rows = (
        db.session.execute(
            text(
                f"""
        WITH top_procs AS (
            SELECT s.procedure_code
            FROM {rad_src} s {rad_mj} {rad_pj}
            WHERE {rad_where} AND :rad_on AND s.rep_final_timestamp IS NOT NULL
              AND s.procedure_code IS NOT NULL AND s.procedure_code != ''
            GROUP BY 1 ORDER BY COUNT(DISTINCT s.study_db_uid) DESC LIMIT 60
        )
        SELECT {_RAD} AS radiologist,
               COALESCE(NULLIF(TRIM(pm.procedure_name),''), s.procedure_code) AS proc,
               COUNT(DISTINCT s.study_db_uid) AS cnt
        FROM {rad_src} s {rad_mj} {rad_pj} {_PAM_SR}
        LEFT JOIN procedure_duration_map pm ON UPPER(TRIM(s.procedure_code)) = UPPER(TRIM(pm.procedure_code))
        JOIN top_procs tp ON tp.procedure_code = s.procedure_code
        WHERE {rad_where} AND {_RAD_OK} AND :rad_on
        GROUP BY 1, 2 ORDER BY 2, 3 DESC
    """
            ),
            {**params, "rad_on": want("rad_matrix")},
        )
        .mappings()
        .fetchall()
    )

    rad_month_rows = (
        db.session.execute(
            text(
                f"""
        SELECT {_RAD} AS radiologist,
               TO_CHAR(s.rep_final_timestamp, 'YYYY-MM') AS dim,
               COUNT(DISTINCT s.study_db_uid) AS cnt
        FROM {rad_src} s {rad_mj} {rad_pj} {_PAM_SR}
        WHERE {rad_where} AND {_RAD_OK} AND :rad_on
        GROUP BY 1, 2 ORDER BY 1, 2
    """
            ),
            {**params, "rad_on": want("rad_matrix")},
        )
        .mappings()
        .fetchall()
    )
    from utils import super_report_sections as more

    unread = more.unread(src, where, params, mj, pj) if want("unread") else None
    er = more.emergency(tat) if want("er") and tat else None
    procedures = more.procedures(src, where, params, mj, pj) if want("procedures") else None
    rad_perf = (more.radiologist_performance(rad_src, rad_where, params, rad_mj, rad_pj)
                if want("rad_perf") else None)
    hl7_orders = more.hl7_orders_without_study(start, end, filters) if want("hl7_orders") else None
    _once_done("sr_studies", "sr_timed", "sr_rad_studies")

    return {
        "kpis": dict(kpis),
        "imported": {
            "total": sum(int(r["cnt"]) for r in imported_by_mod),
            "by_modality": [dict(r) for r in imported_by_mod],
        },
        "orders": {**dict(orders), "breakdown": order_gap},
        "storage": {**dict(storage), "by_modality": [dict(r) for r in storage_by_mod]},
        "volume": {
            "avg_per_day": dict(avg_day).get("avg_per_day", 0),
            "peak_day": dict(peak).get("peak_day") if peak else None,
            "peak_count": dict(peak).get("peak_count") if peak else 0,
            "top_modalities": [dict(r) for r in top_mods],
        },
        "physicians": [dict(r) for r in physicians_all[:30]],
        "physicians_all": [dict(r) for r in physicians_all],
        "demographics": {**dict(demo), "pc_breakdown": [dict(r) for r in pc_breakdown]},
        "ae_ops": {
            "busiest_ae": (
                (ae_busy_row["station_name"] or ae_busy_row["aetitle"])
                if ae_busy_row
                else None
            ),
            "busiest_cnt": int(ae_busy_row["cnt"] or 0) if ae_busy_row else 0,
            "idle_ae": (
                (ae_idle_row["station_name"] or ae_idle_row["aetitle"])
                if ae_idle_row
                else None
            ),
            "idle_cnt": int(ae_idle_row["cnt"] or 0) if ae_idle_row else 0,
            "er_delayed": er_delayed,
        },
        "tat": {
            "median_tat_min": float(tat.get("median_tat_min") or 0) if tat else 0,
            "reported_count": int(tat.get("reported_count") or 0) if tat else 0,
            "timed_count": int(tat.get("timed_count") or 0) if tat else 0,
            "er_median_tat_min": float(tat.get("er_median_tat_min") or 0) if tat else 0,
            "er_reported_count": int(tat.get("er_reported_count") or 0) if tat else 0,
            "non_er_median_tat_min": (
                float(tat.get("non_er_median_tat_min") or 0) if tat else 0
            ),
            "non_er_reported_count": (
                int(tat.get("non_er_reported_count") or 0) if tat else 0
            ),
            "by_modality": [dict(r) for r in tat_by_mod],
        },
        "daily_series": [dict(r) for r in daily_series],
        "modality_series": [dict(r) for r in modality_series],
        "rad_matrix": {
            "by_modality": [dict(r) for r in rad_mod_rows],
            "by_origin": [dict(r) for r in rad_origin_rows],
            "by_procedure": [dict(r) for r in rad_proc_rows],
            "by_month": [dict(r) for r in rad_month_rows],
        },
        # None when the block is hidden (utils/super_report_sections.py)
        "unread": unread,
        "er": er,
        "procedures": procedures,
        "rad_perf": rad_perf,
        "hl7_orders": hl7_orders,
    }


# ─────────────────────────────────────────────
#  RULE-BASED NARRATIVE
# ─────────────────────────────────────────────


def _fp(p):
    """A change, rounded to one decimal by _pct, written as the page's badges write it (pct() in
    static/js/super_report.js): +5% not +5.0%, +0% for a zero of either sign."""
    if p is None:
        return None
    if p == 0:
        p = 0.0
    s = f"{p:.1f}".rstrip("0").rstrip(".")
    return f"{'+' if p >= 0 else ''}{s}%"


def _generate_narrative(cur, prev, start, end, cmp_start, cmp_end, cmp_days, blocks=None,
                        crn_enabled=False):     # crn_enabled: kept for the email's call, unused
    """The written analysis (item 42, utils/super_report_analysis.py), in the narrative's section
    format the page draws, and the Clinical Insights signals for their card. Only the blocks
    shown are written about. cmp_days: the length of the comparison window."""
    from utils import super_report_blocks as sr_blocks
    from utils.super_report_analysis import analyse

    blocks = sr_blocks.clean(blocks)
    period = {"start": start, "end": end, "cmp_start": cmp_start, "cmp_end": cmp_end,
              "cmp_days": cmp_days}
    sections = analyse(cur, prev, period, blocks)

    if "insights" in blocks:
        try:
            dept_signals = run_dept_insights(cur, prev or {})
            severity_order = {"critical": 0, "warning": 1, "info": 2}
            dept_signals.sort(key=lambda s: severity_order.get(s.get("severity", "info"), 2))
            sections.append({
                "icon": "bi-lightbulb",
                "color": "#fbbf24",
                "title": "Clinical Insights",
                "bullets": [s.get("message", "") for s in dept_signals],
                "signals": dept_signals,
                # every check with its value, shown when none trips (customer, 2026-12-19)
                "checks": dept_checks(cur, prev),
            })
        except Exception as _ins_e:
            logger.warning(f"Clinical insights error: {_ins_e}")
    return sections
