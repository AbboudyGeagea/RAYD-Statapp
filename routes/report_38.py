"""
routes/report_38.py — Report 38, the ER dashboard: how fast ER studies are reported once a reader
opens them, per resident and per radiologist, against the reporting target.

Until 2026-11-14 this was the standalone page /er (routes/er_dashboard.py) behind the licence
feature 'er_dashboard'. Like every report now (CLAUDE.md rule 8, to-do item 25): its
report_template row, licence entry and access come from migration 0150, it registers itself
below (which gates every route on the report, rule 11), it opens through /viewer/38, and its
filters are the shared left panel (templates/_report_filter_panel.html). It keeps its own default
period, the last 30 days.

Reworked 2026-12-22 (operator: "readable in an easier way"): the clock is each person's own step,
first open -> wet read for residents, first open -> approval for radiologists, against the target
(1 h by default); who is compliant (100 % within); studies read within / outside per person; the
study clocks arrival (PACS insert) -> approved and first open by anyone -> approved (audit trail
approval, else PACS final) beside
it on the KPI cards, trend and modality charts; every chart
as CSV. The figures: utils/er_reading.py. The unread-today list and the K-means histogram went.

    /report/38              the page (/viewer/38 opens it; /er redirects)
    /report/38/data         the figures, for the filters in the page address: start_date,
                            end_date, sla_hours (the target, in hours) and the modality dropdown
                            (modality + mod_enabled)
    /report/38/export.csv   one chart's table (part=studies, people, trend, modality, hour,
                            distribution, critical), the same filters
"""
import csv
import io
import logging
from datetime import date, timedelta

from flask import Blueprint, Response, abort, current_app, jsonify, redirect, render_template, request
from flask_login import current_user, login_required
from markupsafe import Markup

from db import db
from utils import er_reading
from utils.report_filters import er_study_sql, panel_filters, picked, picked_sql
from utils.roles import can_open_report
from utils.safe_export import attachment, csv_row

logger = logging.getLogger('report_38')

REPORT_ID = 38
report_38_bp = Blueprint('report_38', __name__)
DEFAULT_SLA_HOURS = 1
MAX_SLA_HOURS = 48

# The one ER rule, shared with Report 36, which leaves these studies out (item 2D, 2026-12-07).
_ER_WHERE = er_study_sql('s.')


def _require_access():
    """As /viewer/<id> checks it (utils/roles.can_open_report): Super user, CHT and
    Administrator open every report; a User the reports ticked for it on this site."""
    if not can_open_report(current_user, REPORT_ID):
        abort(403)


def _period():
    """The dates in the page address, else the last 30 days (this report's own default)."""
    today = date.today()
    try:
        start = date.fromisoformat(request.args.get('start_date') or (today - timedelta(days=30)).isoformat())
        end = date.fromisoformat(request.args.get('end_date') or today.isoformat())
    except ValueError:
        abort(400, 'Dates must look like 2026-11-05')
    if end < start:
        start, end = end, start
    return start.isoformat(), end.isoformat()


def _sla_hours():
    """The reporting target in hours, as typed in the panel; 1 h when blank, not a number or not
    positive, at most 48 h."""
    try:
        hours = float(request.args.get('sla_hours') or DEFAULT_SLA_HOURS)
    except ValueError:
        hours = DEFAULT_SLA_HOURS
    if not hours > 0:          # also NaN
        return DEFAULT_SLA_HOURS
    return min(hours, MAX_SLA_HOURS)


def _modality():
    """(params, SQL) of the panel's modality dropdown, matched the way every report matches it."""
    if request.args.get('mod_enabled') == 'on' and picked(request.args, 'modality'):
        return ({'modalities': picked(request.args, 'modality')},
                f"AND UPPER(TRIM(COALESCE(m.modality, s.study_modality, ''))) IN {picked_sql('modalities')}")
    return {}, ''


def _critical(start, end, params, mod_clause):
    """Critical results in the ER (2026-12-13, operator: the same view as Report 36's "Critical
    results" tab, for the ER studies Report 36 leaves out): studies whose report holds a finding
    ticked critical on the ORU page, next to every other ER study, the first result measured
    against this page's reporting target (utils/critical_tat.build). Its own failure leaves the
    rest of the dashboard as it is."""
    from utils import critical_tat
    try:
        return critical_tat.build(start, end, params, f"AND {_ER_WHERE} {mod_clause}",
                                  within_h=_sla_hours())
    except Exception:
        logger.exception('Failed to compute the ER critical results')
        db.session.rollback()
        return None


def _build(start, end, params, mod_clause):
    return er_reading.build(start, end, params, _ER_WHERE, mod_clause, round(_sla_hours() * 60))


@report_38_bp.route('/er')
@login_required
def old_address():
    """The page's address before it became Report 38 (bookmarks, the old dashboard card)."""
    return redirect(f'/viewer/{REPORT_ID}')


@report_38_bp.route('/report/38')
@login_required
def report_38():
    _require_access()
    start, end = _period()
    sla = _sla_hours()
    sla_box = (f'<div><label class="rfp-label" for="sla-input">Reporting target (hours)</label>'
               f'<input id="sla-input" type="number" name="sla_hours" value="{sla:g}" min="0.25" max="{MAX_SLA_HOURS}" '
               f'step="0.25" class="rfp-input" aria-label="Reporting target in hours"></div>')
    return render_template('report_38.html', start=start, end=end,
                           filters=panel_filters(request.args, ('modality',)),
                           sla_box=Markup(sla_box), compliant_pct=er_reading.COMPLIANT_PCT)


@report_38_bp.route('/report/38/data')
@login_required
def data():
    _require_access()
    start, end = _period()
    params, mod_clause = _modality()

    from utils.audit import log_event
    log_event('report_run', category='report', resource_type='report_38',
              detail={'from': start, 'to': end, 'sla': round(_sla_hours() * 60),
                      'modality': params.get('modalities')})
    try:
        result = _build(start, end, params, mod_clause)
    except Exception:
        db.session.rollback()
        logger.exception('Report 38 failed')
        return jsonify({'error': 'The ER figures could not be worked out. Try again in a few minutes.'}), 500
    result.pop('studies')
    result['critical'] = _critical(start, end, params, mod_clause)
    result['error'] = None
    return jsonify(result)


@report_38_bp.route('/report/38/export.csv')
@login_required
def export_csv():
    """One chart's table, for the filters in the address (the page's CSV buttons)."""
    _require_access()
    from routes.registry import check_license_limit
    ok, msg = check_license_limit(current_app, 'export')
    if not ok:
        return jsonify({'error': msg}), 403
    part = request.args.get('part', '')
    if part not in er_reading.EXPORT_PARTS:
        abort(400, 'Unknown chart')
    start, end = _period()
    params, mod_clause = _modality()
    try:
        critical = None
        if part == 'critical':
            critical = _critical(start, end, params, mod_clause)
            if critical is None:
                raise RuntimeError('critical results failed')
            result = {'target': round(_sla_hours() * 60)}
        else:
            result = _build(start, end, params, mod_clause)
        header, rows = er_reading.export_rows(part, result, critical)
    except Exception:
        db.session.rollback()
        logger.exception('Report 38 export failed')
        return jsonify({'error': 'The CSV file could not be made.'}), 500

    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_38',
              detail={'from': start, 'to': end, 'part': part, 'rows': len(rows),
                      'modality': params.get('modalities')})
    buf = io.StringIO()
    buf.write('\ufeff')                       # Excel reads the arrows and dashes as UTF-8
    writer = csv.writer(buf)
    writer.writerow(csv_row(header))
    for row in rows:
        writer.writerow(csv_row(row))
    return Response(buf.getvalue(), mimetype='text/csv; charset=utf-8',
                    headers={'Content-Disposition': attachment(f'er_{part}_{start}_{end}.csv')})


from routes.report_registry import register_report  # noqa: E402
register_report(REPORT_ID, report_38_bp, report_38, None)
