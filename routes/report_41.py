"""
routes/report_41.py — Report 41, report turnaround by patient type (Urgent / IN / OUT).

The hospital's request of 14 Dec 2026: each exam's path from exam done to the approved report,
for Urgent, IN and OUT patients at RH, against its limits, as three separate Excel files. What
each column is: utils/report_41.py.

A report like every other (CLAUDE.md rule 8): catalogue row and licence entry from migration
0194, registered below (which gates every route on the report, rule 11), opened at /viewer/41,
the shared left panel.

    /report/41                              the page, for the filters in the address (any period
                                            from go-live to today; opens on the current year)
    /report/41/export.xlsx?category=<key>   POST, one tab's workbook (urgent, in, out, critical)
"""
import logging
from datetime import date

from flask import Blueprint, Response, abort, current_app, jsonify, render_template, request
from flask_login import current_user, login_required

from db import db
from utils import report_41 as tat
from utils.roles import can_open_report
from utils.safe_export import attachment
from utils.site_db import served_site_id, site_code

logger = logging.getLogger(__name__)

REPORT_ID = 41
report_41_bp = Blueprint('report_41', __name__)

XLSX = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'


def _require_access():
    if not can_open_report(current_user, REPORT_ID):
        abort(403)


def _go_live():
    from db import get_go_live_date
    return get_go_live_date()


def _read_filters():
    """The period (1 January to today unless chosen) and the values chosen in each dropdown whose
    "Apply filter" is ticked. Any period from go-live (go_live_config, what the ETL loads from) to
    today; a date that is not one, or outside that, is a 400."""
    values = request.values
    go_live, today = _go_live(), date.today()
    first, last = tat.default_period(today, go_live)
    try:
        start = date.fromisoformat(values.get('start_date') or first.isoformat())
        end = date.fromisoformat(values.get('end_date') or last.isoformat())
    except ValueError:
        abort(400, 'Dates must look like 2026-11-05')
    if end < start:
        start, end = end, start
    if go_live is not None and start < go_live:
        abort(400, f'The data starts at go-live, {go_live.strftime("%d/%m/%Y")}')
    if end > today:
        abort(400, 'The period ends today at the latest')
    chosen = {}
    for field, name, toggle, _ in tat.FILTERS:
        picked = [v for v in values.getlist(name) if v]
        if picked and values.get(toggle) == 'on':
            chosen[field] = set(picked)
    return start, end, chosen


def _panel_filters(summary):
    fresh = not request.values
    panel = []
    for field, name, toggle, label in tat.FILTERS:
        selected = [v for v in request.values.getlist(name) if v]
        offered = list(summary['options'][field]) if summary else []
        offered += [v for v in selected if v not in offered]
        panel.append({'name': name, 'toggle': toggle, 'label': label,
                      'values': [(v, v) for v in offered], 'selected': selected,
                      'enabled': fresh or request.values.get(toggle) == 'on'})
    return panel


def _site_label():
    return site_code(served_site_id()) or 'this site'


@report_41_bp.route('/report/41')
@login_required
def report_41():
    """Runs only when the panel's Generate sends the dates, like Report 40: a year of exams is a
    real query, not something to run on opening."""
    _require_access()
    start, end, chosen = _read_filters()
    tab = request.values.get('tab') or tat.CATEGORIES[0][0]
    if tab not in tat.EXPORT_LABEL:
        abort(400, 'Unknown tab')
    run = bool(request.values.get('start_date'))
    rows, summary, failed = None, None, False
    if run:
        from utils.audit import log_event
        log_event('report_run', category='report', resource_type='report_41',
                  detail={'from': start.isoformat(), 'to': end.isoformat(), 'tab': tab,
                          'filters': {k: sorted(v) for k, v in chosen.items()}})
        try:
            rows, summary = tat.build(start, end, tab, chosen)
        except Exception:
            db.session.rollback()
            logger.exception('Report 41 failed')
            failed = True
    shown = []
    if rows is not None:
        shown = [[tat.cell(r, field, kind) for _, field, kind in summary['tab']['columns']]
                 for r in rows[:tat.ROWS_ON_PAGE]]
    return render_template('report_41.html', start=start.isoformat(), end=end.isoformat(),
                           tab=tab, tabs=tat.EXPORTS,
                           summary=summary, shown=shown, run_report=run, failed=failed,
                           filters=_panel_filters(summary), rows_on_page=tat.ROWS_ON_PAGE,
                           definitions=tat.definitions(summary['open_known_from'] if summary else None),
                           open_note=tat.open_note(summary['open_known_from']) if summary else None,
                           critical_note=tat.critical_note(summary['open_known_from']) if summary else None,
                           critical_definitions=(tat.definitions(summary['open_known_from'], tat.CRITICAL)[:4]
                                                 if summary else []),
                           categories=tat.EXPORTS,
                           site=_site_label())


@report_41_bp.route('/report/41/export.xlsx', methods=['POST'])
@login_required
def export_xlsx():
    _require_access()
    from routes.registry import check_license_limit
    ok, msg = check_license_limit(current_app, 'export')
    if not ok:
        return jsonify({'error': msg}), 403
    category = request.values.get('category', '')
    if category not in tat.EXPORT_LABEL:
        abort(400, 'Unknown patient type')
    start, end, chosen = _read_filters()
    try:
        data, count = tat.workbook(category, start, end, chosen, _site_label())
    except Exception:
        db.session.rollback()
        logger.exception('Report 41 export failed')
        return jsonify({'error': 'The Excel file could not be made.'}), 500
    from utils.audit import log_event
    log_event('report_export', category='report', resource_type='report_41',
              detail={'from': start.isoformat(), 'to': end.isoformat(), 'patient_type': category,
                      'rows': count})
    name = (f'critical_results_{start}_{end}.xlsx' if category == tat.CRITICAL
            else f'report_turnaround_{tat.CATEGORY_LABEL[category]}_{start}_{end}.xlsx')
    return Response(data, mimetype=XLSX, headers={'Content-Disposition': attachment(name)})


# ── Self-register ─────────────────────────────────────────────
from routes.report_registry import register_report  # noqa: E402
register_report(REPORT_ID, report_41_bp, report_41, None)
