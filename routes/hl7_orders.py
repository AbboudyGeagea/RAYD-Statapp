from flask import Blueprint, render_template, jsonify, request, abort
from flask_login import login_required, current_user
from sqlalchemy import text
from db import db, user_has_page
from datetime import date
import json
import logging

logger = logging.getLogger(__name__)

hl7_orders_bp = Blueprint('hl7_orders', __name__)

DEFAULT_FIELD_MAP = [
    {"seg": "MSH", "fi": 8,  "ci": 0,  "label": "Message Type",        "db": "message_type"},
    {"seg": "MSH", "fi": 9,  "ci": -1, "label": "Message Control ID",  "db": "message_id"},
    {"seg": "PID", "fi": 3,  "ci": 0,  "label": "Patient ID",          "db": "patient_id"},
    {"seg": "PID", "fi": 5,  "ci": 0,  "label": "Patient Family Name", "db": "patient_name"},
    {"seg": "PID", "fi": 7,  "ci": -1, "label": "Date of Birth",       "db": "date_of_birth"},
    {"seg": "PID", "fi": 8,  "ci": -1, "label": "Gender",              "db": "gender"},
    {"seg": "ORC", "fi": 5,  "ci": -1, "label": "Order Status",        "db": "order_status"},
    {"seg": "ORC", "fi": 2,  "ci": 0,  "label": "Placer Order #",      "db": "placer_order_number"},
    {"seg": "OBR", "fi": 3,  "ci": 0,  "label": "Accession Number",    "db": "accession_number"},
    {"seg": "OBR", "fi": 4,  "ci": 0,  "label": "Procedure Code",      "db": "procedure_code"},
    {"seg": "OBR", "fi": 4,  "ci": 1,  "label": "Procedure Text",      "db": "procedure_text"},
    {"seg": "OBR", "fi": 16, "ci": 0,  "label": "Ordering Physician",  "db": "ordering_physician"},
    {"seg": "OBR", "fi": 24, "ci": -1, "label": "Modality",            "db": "modality"},
    {"seg": "OBR", "fi": 36, "ci": -1, "label": "Scheduled DateTime",  "db": "scheduled_datetime"},
]


def _count_orders(date_str):
    """Return (performed, cancelled) for a given date. CA = cancelled, everything else = performed."""
    row = db.session.execute(text("""
        SELECT
            COUNT(*) FILTER (WHERE UPPER(COALESCE(order_status, '')) != 'CA') AS performed,
            COUNT(*) FILTER (WHERE UPPER(COALESCE(order_status, '')) = 'CA')  AS cancelled
        FROM hl7_orders
        WHERE (DATE(scheduled_datetime) = :d OR DATE(received_at) = :d)
          AND (message_type IS NULL OR message_type NOT LIKE 'ADT%')
    """), {"d": date_str}).fetchone()
    return (int(row[0] or 0), int(row[1] or 0))


def _fetch_orders(date_str=None, modality=None, status=None):
    """Fetch hl7_orders with optional filters. Returns list of dicts."""
    # Exclude ADT (Admission/Discharge/Transfer) messages — not radiology orders
    filters = ["(message_type IS NULL OR message_type NOT LIKE 'ADT%')",
               "(order_status IS NULL OR order_status <> 'CM')"]
    params  = {}

    if date_str:
        filters.append("(DATE(scheduled_datetime) = :date OR DATE(received_at) = :date)")
        params['date'] = date_str
    else:
        today = date.today().isoformat()
        filters.append("(DATE(scheduled_datetime) = :date OR DATE(received_at) = :date)")
        params['date'] = today

    if modality:
        filters.append("modality = :modality")
        params['modality'] = modality

    if status:
        filters.append("order_status = :status")
        params['status'] = status

    where = " AND ".join(filters)
    sql = text(f"""
        SELECT
            id, message_id, received_at,
            patient_id, patient_name, date_of_birth, gender,
            accession_number, placer_order_number,
            procedure_code, procedure_text,
            modality, scheduled_datetime,
            ordering_physician, order_status,
            message_type, scheduled_ae
        FROM hl7_orders
        WHERE {where}
        ORDER BY received_at DESC
        LIMIT 1000
    """)

    rows = db.session.execute(sql, params).fetchall()
    return [dict(r._mapping) for r in rows]


# ── Patient waiting time ──────────────────────────────────────────────────────
# Clock starts when the patient is due: the later of arrival (first ORC-5 = IP
# message, else when the order reached RAYD) and the scheduled time (pre-booked
# orders arrive days early). It stops when the PACS SCN says the images arrived.
# All of them are RAYD-clock times except scheduled_datetime (HIS clock).
# One visit = one patient + one images time (several exams, one session).
_WAIT_START = "GREATEST(COALESCE(in_progress_at, received_at), scheduled_datetime)"
_WAIT_MAX_MIN = 720   # waits above 12 h are mismatches, left out of the averages

_WAIT_BASE = f"""
    SELECT patient_id, patient_name, procedure_code, procedure_text, modality,
           scheduled_ae, performed_ae, images_at, in_progress_at, received_at, order_status,
           {_WAIT_START} AS wait_start
      FROM hl7_orders
     WHERE (message_type IS NULL OR message_type NOT LIKE 'ADT%')
       AND COALESCE(order_status, '') <> 'CA'
       AND (CAST(:modality AS TEXT) IS NULL OR modality = :modality)
"""


def _fetch_waiting(date_str, modality=None):
    """Waiting-time summary, per-AE breakdown, imaged visits and (today) patients
    still waiting, for one day. Returns a JSON-ready dict."""
    from datetime import datetime
    now = datetime.now()   # same clock as received_at / images_at (set by the listener)
    p = {'d': date_str, 'modality': modality or None, 'now': now, 'max': _WAIT_MAX_MIN}

    visits = db.session.execute(text(f"""
        WITH w AS ({_WAIT_BASE}), v AS (
            SELECT patient_id, images_at,
                   MAX(patient_name) AS patient_name,
                   STRING_AGG(DISTINCT COALESCE(procedure_text, procedure_code), ' + ') AS procedures,
                   MAX(modality) AS modality, MAX(scheduled_ae) AS scheduled_ae,
                   MAX(performed_ae) AS performed_ae, MIN(wait_start) AS wait_start
              FROM w
             WHERE images_at IS NOT NULL AND images_at::date = CAST(:d AS DATE)
             GROUP BY patient_id, images_at
        )
        SELECT *, GREATEST(0, EXTRACT(EPOCH FROM images_at - wait_start) / 60.0) AS wait_min
          FROM v ORDER BY images_at DESC
    """), p).mappings().fetchall()

    waiting = []
    if date_str == now.date().isoformat():
        waiting = db.session.execute(text(f"""
            WITH w AS ({_WAIT_BASE})
            SELECT patient_id, MAX(patient_name) AS patient_name,
                   STRING_AGG(DISTINCT COALESCE(procedure_text, procedure_code), ' + ') AS procedures,
                   MAX(modality) AS modality, MAX(scheduled_ae) AS scheduled_ae,
                   MIN(wait_start) AS wait_start,
                   EXTRACT(EPOCH FROM CAST(:now AS TIMESTAMP) - MIN(wait_start)) / 60.0 AS wait_min
              FROM w
             WHERE images_at IS NULL
               AND COALESCE(order_status, '') <> 'CM'
               AND wait_start::date = CAST(:d AS DATE)
               -- arrived (IP) or ordered today: a pre-booked no-show is not "waiting"
               AND (in_progress_at IS NOT NULL OR received_at::date = CAST(:d AS DATE))
               AND wait_start <= CAST(:now AS TIMESTAMP)
             GROUP BY patient_id
             ORDER BY MIN(wait_start)
        """), p).mappings().fetchall()

    vals = sorted(float(v['wait_min']) for v in visits
                  if v['wait_min'] is not None and float(v['wait_min']) <= _WAIT_MAX_MIN)

    def _pct(q):
        if not vals:
            return None
        k = (len(vals) - 1) * q
        lo, hi = int(k), min(int(k) + 1, len(vals) - 1)
        return round(vals[lo] + (vals[hi] - vals[lo]) * (k - lo), 1)

    by_ae = {}
    for v in visits:
        w = v['wait_min']
        if w is None or float(w) > _WAIT_MAX_MIN:
            continue
        ae = v['performed_ae'] or v['scheduled_ae'] or '—'
        by_ae.setdefault(ae, []).append(float(w))

    def _row(r):
        out = dict(r)
        for k, val in out.items():
            if hasattr(val, 'isoformat'):
                out[k] = val.isoformat()
            elif k == 'wait_min' and val is not None:
                out[k] = round(float(val), 1)
        return out

    return {
        'summary': {
            'visits':     len(vals),
            'excluded':   len(visits) - len(vals),
            'avg':        round(sum(vals) / len(vals), 1) if vals else None,
            'median':     _pct(0.5),
            'p90':        _pct(0.9),
            'max':        round(vals[-1], 1) if vals else None,
            'waiting':    len(waiting),
            'longest_waiting': round(max((float(w['wait_min']) for w in waiting), default=0), 1) if waiting else None,
        },
        'by_ae': sorted(
            ({'ae': ae, 'visits': len(ws), 'avg': round(sum(ws) / len(ws), 1),
              'max': round(max(ws), 1)} for ae, ws in by_ae.items()),
            key=lambda r: -r['visits']),
        'visits':  [_row(v) for v in visits[:300]],
        'waiting': [_row(w) for w in waiting],
        'max_wait_min': _WAIT_MAX_MIN,
    }


def _fetch_filter_options():
    """Get distinct modalities and statuses for filter dropdowns."""
    modalities = db.session.execute(
        text("SELECT DISTINCT modality FROM hl7_orders WHERE modality IS NOT NULL AND modality != 'SR' AND (message_type IS NULL OR message_type NOT LIKE 'ADT%') ORDER BY modality")
    ).fetchall()
    statuses = db.session.execute(
        text("SELECT DISTINCT order_status FROM hl7_orders WHERE order_status IS NOT NULL AND (message_type IS NULL OR message_type NOT LIKE 'ADT%') ORDER BY order_status")
    ).fetchall()
    return (
        [r[0] for r in modalities],
        [r[0] for r in statuses]
    )


@hl7_orders_bp.route('/hl7-orders')
@login_required
def hl7_orders_page():
    if not user_has_page(current_user, 'hl7_orders'):
        abort(403)
    date_str = request.args.get('date', date.today().isoformat())
    modality = request.args.get('modality', '')
    status   = request.args.get('status', '')

    orders              = _fetch_orders(date_str, modality or None, status or None)
    modalities, statuses = _fetch_filter_options()
    performed, cancelled = _count_orders(date_str)
    try:
        waiting = _fetch_waiting(date_str, modality or None)
    except Exception as e:
        db.session.rollback()
        logger.error(f"[hl7_orders] waiting-time query failed: {e}", exc_info=True)
        waiting = None

    return render_template(
        'hl7_orders.html',
        waiting    = waiting,
        orders     = orders,
        date_str   = date_str,
        modalities = modalities,
        statuses   = statuses,
        selected_modality = modality,
        selected_status   = status,
        performed  = performed,
        cancelled  = cancelled,
    )


@hl7_orders_bp.route('/hl7-orders/count')
@login_required
def hl7_orders_count():
    """Lightweight endpoint — today's order counts, used by sidebar badge."""
    today = date.today().isoformat()
    performed, cancelled = _count_orders(today)
    return jsonify({"count": performed, "cancelled": cancelled})


@hl7_orders_bp.route('/hl7-orders/field-map', methods=['GET'])
@login_required
def hl7_orders_get_field_map():
    """Return the active HL7→DB column mapping (from settings, else defaults)."""
    try:
        row = db.session.execute(
            text("SELECT value FROM settings WHERE key = 'hl7_field_map'")
        ).fetchone()
        mappings = json.loads(row[0]) if row else DEFAULT_FIELD_MAP
    except Exception:
        mappings = DEFAULT_FIELD_MAP
    return jsonify({"mappings": mappings})


@hl7_orders_bp.route('/hl7-orders/field-map', methods=['POST'])
@login_required
def hl7_orders_save_field_map():
    """Persist a custom HL7→DB column mapping (admin only)."""
    if current_user.role != 'admin':
        abort(403)
    data = request.get_json(force=True)
    mappings = data.get('mappings', [])
    for m in mappings:
        if not all(k in m for k in ('seg', 'fi', 'ci', 'db')):
            return jsonify({'error': 'Invalid mapping entry — requires seg, fi, ci, db'}), 400
    val = json.dumps(mappings)
    try:
        existing = db.session.execute(
            text("SELECT 1 FROM settings WHERE key = 'hl7_field_map'")
        ).fetchone()
        if existing:
            db.session.execute(
                text("UPDATE settings SET value = :v WHERE key = 'hl7_field_map'"), {'v': val}
            )
        else:
            db.session.execute(
                text("INSERT INTO settings (key, value) VALUES ('hl7_field_map', :v)"), {'v': val}
            )
        db.session.commit()
    except Exception as e:
        db.session.rollback()
        return jsonify({'error': str(e)}), 500
    return jsonify({'ok': True})


@hl7_orders_bp.route('/hl7-orders/data')
@login_required
def hl7_orders_data():
    if not user_has_page(current_user, 'hl7_orders'):
        abort(403)
    """JSON endpoint for live auto-refresh."""
    date_str = request.args.get('date', date.today().isoformat())
    modality = request.args.get('modality', '')
    status   = request.args.get('status', '')

    orders = _fetch_orders(date_str, modality or None, status or None)
    performed, cancelled = _count_orders(date_str)

    # Serialize datetimes
    for o in orders:
        for k, v in o.items():
            if hasattr(v, 'isoformat'):
                o[k] = v.isoformat()

    try:
        waiting = _fetch_waiting(date_str, modality or None)
    except Exception as e:
        db.session.rollback()
        logger.error(f"[hl7_orders] waiting-time query failed: {e}", exc_info=True)
        waiting = None

    return jsonify({"orders": orders, "total": performed, "cancelled": cancelled,
                    "waiting": waiting})
