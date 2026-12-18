"""
routes/capacity_ladder.py
--------------------------
Capacity Ladder — shows daily modality utilization based on
device_weekly_schedule, device_exceptions, procedure_duration_map,
and etl_orders.

Register in registry.py:
    from routes.capacity_ladder import capacity_ladder_bp
    app.register_blueprint(capacity_ladder_bp)
"""

import logging
from datetime import datetime, date
from flask import Blueprint, request, jsonify, render_template
from flask_login import login_required
from sqlalchemy import text
from db import db
from utils.report_filters import rh_device_sql
from utils.ae_display import ae_display_sql

logger = logging.getLogger("CAPACITY_LADDER")
capacity_ladder_bp = Blueprint("capacity_ladder", __name__)


@capacity_ladder_bp.before_request
def _page_gate():
    """Every address of the Capacity Ladder needs its page tick (operator, 2026-12-18; open to
    every account until then)."""
    from flask import abort
    from flask_login import current_user
    from db import user_has_page
    if current_user.is_authenticated and not user_has_page(current_user, 'capacity_ladder'):
        abort(403)

def _get_default_start_hour():
    """Read default shift start hour from settings table (fallback 8)."""
    try:
        row = db.session.execute(
            text("SELECT value FROM settings WHERE key = 'capacity_start_hour'")
        ).fetchone()
        return int(row[0]) if row else 8
    except Exception:
        return 8


# ─────────────────────────────────────────────
#  PAGE
# ─────────────────────────────────────────────

@capacity_ladder_bp.route("/viewer/capacity-ladder")
@login_required
def capacity_ladder_page():
    return render_template("capacity_ladder.html")


# ─────────────────────────────────────────────
#  OVERVIEW — all AEs for a given date
# ─────────────────────────────────────────────

@capacity_ladder_bp.route("/viewer/capacity-ladder/overview")
@login_required
def overview():
    """Return utilization summary for all AEs on a given date."""
    day_str = request.args.get("date")
    if not day_str:
        return jsonify({"error": "date required"}), 400

    try:
        day        = datetime.strptime(day_str, "%Y-%m-%d").date()
        dow        = day.weekday()   # 0=Mon … 6=Sun
        result     = []

        # Get all AEs
        aes = db.session.execute(text(f"""
            SELECT a.aetitle, a.modality, a.daily_capacity_minutes,
                   {ae_display_sql('a', 'a.aetitle')} AS label
            FROM aetitle_modality_map a
            WHERE {rh_device_sql('a')}
            ORDER BY a.modality, a.aetitle
        """)).mappings().fetchall()

        for ae in aes:
            aetitle  = ae["aetitle"]
            modality = ae["modality"]

            # Get opening minutes for this day (exception overrides schedule)
            opening = _get_opening_minutes(aetitle, day, dow)
            if opening == 0:
                result.append({
                    "aetitle":       aetitle,
                    "label":         ae["label"],
                    "modality":      modality,
                    "opening_min":   0,
                    "scheduled_min": 0,
                    "utilization":   0,
                    "status":        "closed",
                    "scheduled_count": 0,
                })
                continue

            # Get scheduled orders for this AE on this day
            scheduled = _get_scheduled(aetitle, day)
            scheduled_min = sum(p["duration"] for p in scheduled)
            utilization   = round(scheduled_min / opening * 100, 1) if opening else 0

            status = "ok"
            if utilization >= 100: status = "overbooked"
            elif utilization >= 85: status = "tight"
            elif utilization == 0:  status = "empty"

            result.append({
                "aetitle":         aetitle,
                "label":           ae["label"],
                "modality":        modality,
                "opening_min":     opening,
                "scheduled_min":   scheduled_min,
                "utilization":     utilization,
                "status":          status,
                "scheduled_count": len(scheduled),
            })

        return jsonify(result)

    except Exception as e:
        logger.error(f"Overview error: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


# ─────────────────────────────────────────────
#  DETAIL — full ladder for one AE
# ─────────────────────────────────────────────

@capacity_ladder_bp.route("/viewer/capacity-ladder/detail")
@login_required
def detail():
    """Return full timeline ladder for one AE on a given date."""
    day_str = request.args.get("date")
    aetitle = request.args.get("aetitle")
    if not day_str or not aetitle:
        return jsonify({"error": "date and aetitle required"}), 400

    try:
        day = datetime.strptime(day_str, "%Y-%m-%d").date()
        dow = day.weekday()

        # AE info
        ae_row = db.session.execute(text(f"""
            SELECT aetitle, modality, daily_capacity_minutes,
                   {ae_display_sql('m', 'm.aetitle')} AS label
            FROM aetitle_modality_map m WHERE aetitle = :ae
        """), {"ae": aetitle}).mappings().fetchone()

        if not ae_row:
            return jsonify({"error": "AE not found"}), 404

        opening_min = _get_opening_minutes(aetitle, day, dow)

        # Get scheduled procedures
        scheduled = _get_scheduled(aetitle, day)
        scheduled_min = sum(p["duration"] for p in scheduled)

        # Build timeline slots
        start_hour   = _get_default_start_hour()
        start_minute = start_hour * 60
        end_minute   = start_minute + opening_min

        # Place scheduled blocks on timeline
        blocks = []
        cursor = start_minute
        for proc in scheduled:
            blocks.append({
                "type":       "scheduled",
                "start_min":  cursor,
                "end_min":    cursor + proc["duration"],
                "duration":   proc["duration"],
                "label":      proc["label"],
                "proc_code":  proc["proc_code"],
                "patient":    proc["patient"],
                "color":      "green",
            })
            cursor += proc["duration"]

        # Find gaps and suggest procedures that fit
        gaps      = _find_gaps(blocks, start_minute, end_minute)
        all_procs = _get_all_procedures()
        suggestions = []

        for gap in gaps:
            gap_dur = gap["end_min"] - gap["start_min"]
            if gap_dur < 10:
                continue
            fits = [p for p in all_procs if p["duration"] <= gap_dur]
            fits_sorted = sorted(fits, key=lambda x: x["duration"], reverse=True)[:3]
            suggestions.append({
                "start_min": gap["start_min"],
                "end_min":   gap["end_min"],
                "duration":  gap_dur,
                "fits":      fits_sorted,
            })

        utilization = round(scheduled_min / opening_min * 100, 1) if opening_min else 0

        return jsonify({
            "aetitle":       aetitle,
            "label":         ae_row["label"],
            "modality":      ae_row["modality"],
            "date":          day_str,
            "opening_min":   opening_min,
            "start_min":     start_minute,
            "end_min":       end_minute,
            "scheduled_min": scheduled_min,
            "utilization":   utilization,
            "blocks":        blocks,
            "gaps":          suggestions,
        })

    except Exception as e:
        logger.error(f"Detail error: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500


# ─────────────────────────────────────────────
#  HELPERS
# ─────────────────────────────────────────────

def _get_opening_minutes(aetitle, day, dow):
    """Get effective opening minutes for an AE on a specific date."""
    # Check exceptions first (RAYD-manual, date-specific override — always wins)
    exc = db.session.execute(text("""
        SELECT actual_opening_minutes
        FROM device_exceptions
        WHERE aetitle = :ae AND exception_date = :day
    """), {"ae": aetitle, "day": day}).fetchone()

    if exc is not None:
        return exc[0]

    # Denominator priority: std_device_weekly_availability (RIS-authoritative, LAUMC —
    # real weekly Available-minutes resolved from the RIS's own schedule, see
    # ETL_JOBS/etl_ris_modality_availability.py), then the RAYD-manual
    # daily_capacity_minutes / device_weekly_schedule chain this always used before.
    # Driving from aetitle_modality_map (not device_weekly_schedule) means an AE with no
    # weekly-schedule row still resolves via daily_capacity_minutes in one query instead
    # of needing the old separate fallback query.
    sched = db.session.execute(text("""
        SELECT COALESCE(dwa.available_minutes, m.daily_capacity_minutes, ws.std_opening_minutes)
        FROM aetitle_modality_map m
        LEFT JOIN std_device_weekly_availability dwa
            ON UPPER(TRIM(dwa.aetitle)) = UPPER(TRIM(m.aetitle)) AND dwa.day_of_week = :dow
        LEFT JOIN device_weekly_schedule ws
            ON UPPER(TRIM(ws.aetitle)) = UPPER(TRIM(m.aetitle)) AND ws.day_of_week = :dow
        WHERE m.aetitle = :ae
    """), {"ae": aetitle, "dow": dow}).fetchone()

    return sched[0] if sched and sched[0] is not None else 0


def _get_scheduled(aetitle, day):
    """Get scheduled orders for an AE's modality from etl_orders (nightly RIS ETL sync).

    hl7_orders (the live RIS -> RAYD HL7 order feed this used to read) is never
    populated on this install -- that connection was never actually turned on
    RIS-side (see docs/LAUMC_NEXT_SESSION.md punch-list #10/#11, a vendor/IT
    connectivity gap, not a RAYD bug), which is why every AE always computed
    0% here. etl_orders is the same table daily_briefing()/yesterday_overview()
    already rely on for real scheduled-order numbers.
    """
    ae_row = db.session.execute(text(
        "SELECT modality FROM aetitle_modality_map WHERE aetitle = :ae"
    ), {"ae": aetitle}).fetchone()

    if not ae_row:
        return []

    rows = db.session.execute(text("""
        SELECT
            o.proc_id,
            o.proc_text,
            o.patient_dbid,
            COALESCE(pm.duration_minutes, 15) AS duration,
            o.scheduled_datetime
        FROM etl_orders o
        LEFT JOIN procedure_duration_map pm ON pm.procedure_code = o.proc_id
        WHERE UPPER(TRIM(COALESCE(o.modality, ''))) = UPPER(:mod)
          AND o.scheduled_datetime::date = :day
          AND COALESCE(o.order_status, '') != 'CA'
        ORDER BY o.scheduled_datetime
    """), {"mod": ae_row[0], "day": day}).mappings().fetchall()

    return [{
        "proc_code": r["proc_id"] or "—",
        "label":     r["proc_text"] or r["proc_id"] or "Unknown Procedure",
        "patient":   str(r["patient_dbid"] or ""),
        "duration":  int(r["duration"] or 15),
    } for r in rows]


def _get_all_procedures():
    """Get all procedures with durations for gap suggestions."""
    rows = db.session.execute(text("""
        SELECT procedure_code, procedure_name, duration_minutes
        FROM procedure_duration_map
        WHERE duration_minutes > 0
        ORDER BY duration_minutes
    """)).mappings().fetchall()
    return [{"code":     r["procedure_code"],
             "label":    (r["procedure_name"] or "").strip() or r["procedure_code"],
             "duration": r["duration_minutes"]} for r in rows]


def _find_gaps(blocks, start_min, end_min):
    """Find gaps in the scheduled blocks within opening hours."""
    gaps   = []
    cursor = start_min
    for b in sorted(blocks, key=lambda x: x["start_min"]):
        if b["start_min"] > cursor:
            gaps.append({"start_min": cursor, "end_min": b["start_min"]})
        cursor = max(cursor, b["end_min"])
    if cursor < end_min:
        gaps.append({"start_min": cursor, "end_min": end_min})
    return gaps


# ─────────────────────────────────────────────
#  SUGGESTIONS — raw data for client-side optimizer
# ─────────────────────────────────────────────

@capacity_ladder_bp.route("/viewer/capacity-ladder/suggestions")
@login_required
def suggestions():
    """
    Return gaps and candidate procedures so the browser can run the
    combined Utilization/RVU optimizer with a live slider — no server
    round-trip needed when the manager adjusts the weighting.
    """
    day_str = request.args.get("date")
    aetitle = request.args.get("aetitle")
    if not day_str or not aetitle:
        return jsonify({"error": "date and aetitle required"}), 400

    try:
        day = datetime.strptime(day_str, "%Y-%m-%d").date()
        dow = day.weekday()

        ae_row = db.session.execute(text(
            "SELECT modality FROM aetitle_modality_map WHERE aetitle = :ae"
        ), {"ae": aetitle}).mappings().fetchone()
        modality = ae_row["modality"] if ae_row else None

        opening_min = _get_opening_minutes(aetitle, day, dow)
        if not opening_min:
            return jsonify({"gaps": [], "procedures": [], "modality": modality})

        scheduled    = _get_scheduled(aetitle, day)
        start_minute = _get_default_start_hour() * 60
        end_minute   = start_minute + opening_min

        blocks = []
        cursor = start_minute
        for proc in scheduled:
            blocks.append({
                "start_min": cursor,
                "end_min":   cursor + proc["duration"],
                "duration":  proc["duration"],
            })
            cursor += proc["duration"]

        raw_gaps = _find_gaps(blocks, start_minute, end_minute)
        gaps     = [g for g in raw_gaps if (g["end_min"] - g["start_min"]) >= 10]

        if not gaps:
            return jsonify({"gaps": [], "procedures": [], "modality": modality,
                            "message": "No gaps available"})

        # Historically common procedures for this modality with RVU + frequency
        mod_filter = "AND m.modality = :mod" if modality else ""
        mod_params = {"mod": modality} if modality else {}

        hist_rows = db.session.execute(text(f"""
            SELECT
                s.procedure_code                       AS code,
                -- The ladder blocks already render `label || code`; supply the
                -- procedure DESCRIPTION so suggested fillers read like the
                -- scheduled ones instead of showing a bare RIS code.
                COALESCE(NULLIF(TRIM(MAX(pm.procedure_name)), ''), s.procedure_code) AS label,
                COALESCE(pm.duration_minutes, 15)      AS duration,
                COALESCE(pm.technical_rvu, 1.0)        AS rvu,
                COUNT(*)                               AS freq
            FROM etl_didb_studies s
            LEFT JOIN aetitle_modality_map m   ON UPPER(TRIM(m.aetitle)) = UPPER(TRIM(s.storing_ae))
            LEFT JOIN procedure_duration_map pm ON pm.procedure_code = s.procedure_code
            WHERE s.procedure_code IS NOT NULL
              AND COALESCE(pm.duration_minutes, 15) > 0
              {mod_filter}
            GROUP BY s.procedure_code, pm.duration_minutes, pm.technical_rvu
            ORDER BY freq DESC
            LIMIT 60
        """), mod_params).mappings().fetchall()

        procedures = [dict(r) for r in hist_rows]

        if not procedures:
            fallback = db.session.execute(text("""
                SELECT procedure_code AS code,
                       COALESCE(NULLIF(TRIM(procedure_name), ''), procedure_code) AS label,
                       duration_minutes AS duration,
                       COALESCE(technical_rvu, 1.0) AS rvu,
                       0 AS freq
                FROM procedure_duration_map
                WHERE duration_minutes > 0
                ORDER BY duration_minutes LIMIT 60
            """)).mappings().fetchall()
            procedures = [dict(r) for r in fallback]

        return jsonify({
            "gaps": [
                {"start_min": g["start_min"], "end_min": g["end_min"],
                 "duration":  g["end_min"] - g["start_min"]}
                for g in gaps
            ],
            "procedures": [
                {"code": p["code"], "label": p.get("label") or p["code"],
                 "duration": int(p["duration"]),
                 "rvu": float(p["rvu"]), "freq": int(p["freq"])}
                for p in procedures
            ],
            "modality": modality,
        })

    except Exception as e:
        logger.error(f"Suggestions error: {e}", exc_info=True)
        return jsonify({"error": str(e)}), 500
