"""
routes/crn.py — Analytics > Critical Results (CRN), Farah.

The critical results Farah's radiologists flag in Carestream Vue PACS (worklist columns
"CRN Status" and "CRN Last Updated"): etl_didb_studies.critical_results_status and
critical_results_update_date (migration 0082), copied every night by the ETL (Phase 1 for
new studies, Phase 1c for every flagged study whatever its age).

    /crn        the page
    /crn/api    JSON: the CRNs whose last update falls in the period, counts, by radiologist,
                referring physician and modality. ?from=&to= (YYYY-MM-DD, CRN last update,
                both optional) &status=open|closed|all

The PACS stores a code: 1CREATED, 2INPROGRESS (seen at Farah, Dec 2026), 3DELIVERED (seen at
LAUMC). The digits only order them. Created and In Progress are open; any other value is
closed. The PACS keeps only the LAST update time, not when the CRN was created nor who set
it: for a Created CRN the two are the same, for an In Progress one it is when it moved on.

The list names patients (MRN, and the name from the accession's HL7 order): page permission
'crn'. Read-only: RAYD never writes to the PACS.
"""
import json
import re
from collections import defaultdict
from datetime import date, datetime
from statistics import median

from flask import Blueprint, abort, jsonify, render_template, request
from flask_login import current_user, login_required
from sqlalchemy import text

from db import db, user_has_page
from utils.radiologist_sql import ALIAS_JOIN, MOD_JOIN, NOT_SR, RAD_NAME

crn_bp = Blueprint('crn', __name__, url_prefix='/crn')

MAX_ROWS = 5000
OPEN = ('CREATED', 'INPROGRESS')
LABELS = {'CREATED': 'Created', 'INPROGRESS': 'In Progress', 'DELIVERED': 'Delivered',
          'ACKNOWLEDGED': 'Acknowledged', 'COMPLETED': 'Completed', 'CLOSED': 'Closed'}
_DAY = re.compile(r'\d{4}-\d{2}-\d{2}')


def _allowed():
    return current_user.role == 'admin' or user_has_page(current_user, 'crn')


def status_of(code):
    """(key, label, is_open) of a PACS value: '2INPROGRESS' -> ('INPROGRESS', 'In Progress', True)."""
    key = re.sub(r'[^A-Z]', '', re.sub(r'^\d+', '', str(code or '').strip().upper()))
    return key, LABELS.get(key, key.title() or '?'), key in OPEN


def _hours(start, end):
    if not start or not end:
        return None
    return round((end - start).total_seconds() / 3600, 1)


def _refresh_info():
    try:
        raw = db.session.execute(text("SELECT value FROM settings WHERE key = 'crn_last_refresh'")).scalar()
        return json.loads(raw) if raw else None
    except Exception:
        db.session.rollback()
        return None


def _group(rows, key):
    out = defaultdict(lambda: {'total': 0, 'open': 0})
    for r in rows:
        g = out[r[key] or '—']
        g['total'] += 1
        g['open'] += 1 if r['open'] else 0
    return sorted(({'name': k, **v} for k, v in out.items()), key=lambda g: (-g['total'], g['name']))


@crn_bp.route('')
@login_required
def page():
    if not _allowed():
        abort(403)
    return render_template('crn.html')


@crn_bp.route('/api')
@login_required
def api():
    if not _allowed():
        abort(403)
    start, end = request.args.get('from', ''), request.args.get('to', '')
    want = request.args.get('status', 'open')
    where, params = [], {}
    if _DAY.fullmatch(start):
        where.append("s.critical_results_update_date >= CAST(:start AS date)")
        params['start'] = start
    if _DAY.fullmatch(end):
        where.append("s.critical_results_update_date < CAST(:end AS date) + 1")
        params['end'] = end
    period = ''.join(f" AND {w}" for w in where)
    found = db.session.execute(text(f"""
        SELECT s.accession_number, s.study_date, s.insert_time, s.study_description,
               COALESCE(m.modality, s.study_modality) AS modality,
               s.critical_results_status AS crn_status, s.critical_results_update_date AS crn_at,
               s.rep_final_timestamp,
               NULLIF({RAD_NAME}, 'Unknown') AS radiologist,
               NULLIF(TRIM(CONCAT(s.referring_physician_first_name, ' ',
                                  s.referring_physician_last_name)), '') AS referring,
               COALESCE(NULLIF(BTRIM(p.id), ''), NULLIF(BTRIM(p.fallback_id), '')) AS mrn,
               ho.patient_name
        FROM etl_didb_studies s
        {MOD_JOIN}
        {ALIAS_JOIN}
        LEFT JOIN etl_patient_view p ON p.patient_db_uid = s.patient_db_uid
        -- the PACS copy holds no patient name: the latest HL7 order of the accession has it
        LEFT JOIN LATERAL (
            SELECT NULLIF(BTRIM(h.patient_name), '') AS patient_name
            FROM hl7_orders h
            WHERE h.accession_number = s.accession_number
            ORDER BY h.id DESC LIMIT 1
        ) ho ON TRUE
        WHERE s.critical_results_status IS NOT NULL
          AND {NOT_SR}{period}
        ORDER BY s.critical_results_update_date DESC NULLS LAST
        LIMIT {MAX_ROWS}
    """), params).fetchall()

    now = datetime.now()
    rows = []
    for r in found:
        key, label, is_open = status_of(r.crn_status)
        rows.append({
            'status': label, 'status_key': key, 'open': is_open, 'code': r.crn_status,
            'crn_at': r.crn_at.isoformat(timespec='minutes') if r.crn_at else None,
            'days': (now - r.crn_at).days if r.crn_at else None,
            'accession': r.accession_number or '', 'mrn': r.mrn or '', 'patient': r.patient_name or '',
            'study_date': r.study_date.isoformat() if r.study_date else None,
            'modality': r.modality or '', 'procedure': (r.study_description or '').strip(),
            'radiologist': r.radiologist or '', 'referring': r.referring or '',
            'final_at': r.rep_final_timestamp.isoformat(timespec='minutes') if r.rep_final_timestamp else None,
            'images_to_crn_h': _hours(r.insert_time, r.crn_at),
        })

    open_rows = [r for r in rows if r['open']]
    open_days = [r['days'] for r in open_rows if r['days'] is not None]
    kpis = {'total': len(rows), 'open': len(open_rows), 'closed': len(rows) - len(open_rows),
            'created': sum(r['status_key'] == 'CREATED' for r in rows),
            'in_progress': sum(r['status_key'] == 'INPROGRESS' for r in rows),
            'oldest_open_days': max(open_days) if open_days else None,
            'median_open_days': round(median(open_days)) if open_days else None}
    shown = rows if want == 'all' else [r for r in rows if r['open'] == (want != 'closed')]
    return jsonify({'kpis': kpis, 'refresh': _refresh_info(), 'truncated': len(found) >= MAX_ROWS,
                    'by_radiologist': _group(rows, 'radiologist'), 'by_referring': _group(rows, 'referring'),
                    'by_modality': _group(rows, 'modality'), 'rows': shown, 'today': date.today().isoformat()})
