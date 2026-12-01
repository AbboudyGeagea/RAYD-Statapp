"""
routes/worklists.py — Report Composer (RAYD V2.0), replacing Custom Reports.

What people read says Report Composer and "report". The code keeps the word worklist
(tables, modules, API paths): renaming those would change nothing anyone sees.

    /report-composer           the editor, written as a sentence (rebuilt 2026-12-01 on the
                               editor LAUMC made of this one, on HL7's own rpt views: no
                               Oracle, no RIS database; the RIS's side is what its HL7
                               messages carry): a start screen (one tile per kind of data,
                               the saved reports), then the report as "Show [number of
                               exams] for each [room] during [last month, after hours]
                               where [...]", each word clicked to change it, the answer
                               below, any number opened to the rows behind it; the SQL
                               opens from More, in a drawer.
                               Page script: static/js/report_composer.js
    /worklists/api/...         catalog, list, load, save, delete, versions,
                               compile, run, drill, csv, options, sql-reference, shifts
    /worklists, /reports/custom[/...]   earlier addresses, now redirects here

ACCESS
    page / run / personal worklists   the 'custom_reports' page permission (the key
                                      Custom Reports used, so licences, role defaults
                                      and existing grants carry over unchanged)
    edit a shared worklist            its owner, or su / implementation / administrator
    write SQL by hand                 su and implementation — the IT authors
    shift hours                       su / implementation / administrator

A personal worklist is visible to its owner only (and su). Every save is kept in
worklist_versions.
"""
import csv
import io
import json
import logging

from flask import Blueprint, Response, abort, jsonify, redirect, render_template, request, url_for
from flask_login import current_user, login_required
from sqlalchemy import text

from db import db, user_has_page
from utils import worklist_catalog as cat
from utils import worklist_engine as engine
from utils.worklist_engine import WorklistError

logger = logging.getLogger("WORKLISTS")

worklists_bp = Blueprint('worklists', __name__)

EDITOR_ROLES = ('su', 'implementation', 'administrator')
SQL_ROLES = ('su', 'implementation')


def _require_access():
    if not current_user.is_authenticated:
        abort(401)
    if current_user.role not in ('su', 'administrator') \
            and not user_has_page(current_user, 'custom_reports'):
        abort(403)


def _can_write_sql():
    return current_user.role in SQL_ROLES


def _can_edit(row):
    return current_user.role in EDITOR_ROLES or row['owner_id'] == current_user.id


def _can_see(row):
    return (row['visibility'] == 'shared' or row['owner_id'] == current_user.id
            or current_user.role == 'su')


def _row(worklist_id):
    r = db.session.execute(text("""
        SELECT w.*, u.username AS owner_name, ub.username AS updated_by_name
          FROM worklists w
          LEFT JOIN users u  ON u.id  = w.owner_id
          LEFT JOIN users ub ON ub.id = w.updated_by
         WHERE w.id = :id
    """), {'id': worklist_id}).mappings().first()
    if not r or not _can_see(r):
        abort(404)
    return dict(r)


def _body():
    return request.get_json(silent=True) or {}


def _error(msg, code=400):
    return jsonify({'error': str(msg)}), code


# ── the page ──────────────────────────────────────────────────────────────────

@worklists_bp.route('/report-composer')
@login_required
def page():
    _require_access()
    return render_template('worklists.html', can_write_sql=_can_write_sql(),
                           can_edit_shifts=current_user.role in EDITOR_ROLES)


@worklists_bp.route('/worklists')
@worklists_bp.route('/reports/custom')
@worklists_bp.route('/reports/custom/<path:_rest>')
@login_required
def old_addresses(_rest=None):
    """Bookmarks of its earlier addresses land on the editor, on the report they named."""
    return redirect(url_for('worklists.page', id=request.args.get('id', type=int)))


# ── catalog and library ───────────────────────────────────────────────────────

@worklists_bp.route('/worklists/api/catalog')
@login_required
def api_catalog():
    _require_access()
    out = cat.as_json()
    out['me'] = {'id': current_user.id, 'role': current_user.role,
                 'can_write_sql': _can_write_sql(),
                 'can_edit_shared': current_user.role in EDITOR_ROLES,
                 'can_edit_shifts': current_user.role in EDITOR_ROLES}
    # "Fixed dates" starts on the first day the reports hold (there is no go-live date
    # on this branch: get_etl_cutoff_date() is the earliest projected study).
    try:
        from db import get_etl_cutoff_date
        start = get_etl_cutoff_date()
        out['report_start_date'] = start.isoformat()[:10] if start else None
    except Exception:
        db.session.rollback()
        out['report_start_date'] = None
    # A dropdown holding this many values may have more: what is typed asks the server.
    out['options_cap'] = engine.OPTIONS_CAP
    return jsonify(out)


@worklists_bp.route('/worklists/api/list')
@login_required
def api_list():
    _require_access()
    rows = db.session.execute(text("""
        SELECT w.id, w.name, w.description, w.folder, w.visibility, w.dataset, w.version,
               w.owner_id, w.updated_at, u.username AS owner_name
          FROM worklists w
          LEFT JOIN users u ON u.id = w.owner_id
         WHERE w.visibility = 'shared' OR w.owner_id = :me OR :su
         ORDER BY w.visibility DESC, lower(w.folder), lower(w.name)
    """), {'me': current_user.id, 'su': current_user.role == 'su'}).mappings().all()
    return jsonify([{**dict(r), 'updated_at': r['updated_at'].isoformat(timespec='minutes'),
                     'can_edit': _can_edit(r)} for r in rows])


@worklists_bp.route('/worklists/api/<int:worklist_id>')
@login_required
def api_get(worklist_id):
    _require_access()
    r = _row(worklist_id)
    versions = db.session.execute(text("""
        SELECT v.version, v.name, v.saved_at, u.username AS saved_by
          FROM worklist_versions v LEFT JOIN users u ON u.id = v.saved_by
         WHERE v.worklist_id = :id ORDER BY v.version DESC
    """), {'id': worklist_id}).mappings().all()
    return jsonify({
        'id': r['id'], 'name': r['name'], 'description': r['description'],
        'folder': r['folder'], 'visibility': r['visibility'], 'dataset': r['dataset'],
        'definition': r['definition'], 'version': r['version'],
        'owner_name': r['owner_name'], 'updated_by_name': r['updated_by_name'],
        'updated_at': r['updated_at'].isoformat(timespec='minutes'),
        'can_edit': _can_edit(r),
        'versions': [{**dict(v), 'saved_at': v['saved_at'].isoformat(timespec='minutes')}
                     for v in versions],
    })


@worklists_bp.route('/worklists/api/<int:worklist_id>/versions/<int:version>')
@login_required
def api_version(worklist_id, version):
    _require_access()
    _row(worklist_id)
    v = db.session.execute(text("""
        SELECT name, definition FROM worklist_versions
         WHERE worklist_id = :id AND version = :v
    """), {'id': worklist_id, 'v': version}).mappings().first()
    if not v:
        abort(404)
    return jsonify(dict(v))


@worklists_bp.route('/worklists/api/save', methods=['POST'])
@login_required
def api_save():
    _require_access()
    b = _body()
    name = (b.get('name') or '').strip()[:200]
    folder = (b.get('folder') or 'General').strip()[:120] or 'General'
    visibility = b.get('visibility') or 'personal'
    defn = b.get('definition')
    if not name:
        return _error('a report needs a name')
    if visibility not in ('personal', 'shared'):
        return _error('visibility is personal or shared')
    if visibility == 'shared' and current_user.role not in EDITOR_ROLES:
        return _error('only su, implementation or administrator can share a report', 403)
    try:
        engine.validate_for_save(defn)
    except WorklistError as e:
        return _error(e)

    existing = _row(int(b['id'])) if b.get('id') else None
    if existing and not _can_edit(existing):
        return _error('you cannot edit this report — duplicate it into your personal folder', 403)
    # Only an IT author may introduce or change hand-written SQL. Anyone allowed to
    # edit may still rename or move a worklist that carries some.
    stored_sql = (existing or {}).get('definition', {}).get('sql') if existing else None
    if defn.get('sql') and defn.get('sql') != stored_sql and not _can_write_sql():
        return _error('only su or implementation users can write report SQL', 403)

    # A worklist written in SQL may have no dataset: it names its own views.
    params = {'name': name, 'desc': (b.get('description') or '')[:2000], 'folder': folder,
              'vis': visibility, 'ds': defn.get('dataset') or 'sql', 'def': json.dumps(defn),
              'me': current_user.id}
    try:
        if existing:
            row = db.session.execute(text("""
                UPDATE worklists SET name = :name, description = :desc, folder = :folder,
                       visibility = :vis, dataset = :ds, definition = CAST(:def AS jsonb),
                       version = version + 1, updated_at = NOW(), updated_by = :me
                 WHERE id = :id RETURNING id, version
            """), {**params, 'id': existing['id']}).first()
        else:
            row = db.session.execute(text("""
                INSERT INTO worklists (name, description, folder, visibility, owner_id,
                                       dataset, definition, updated_by)
                VALUES (:name, :desc, :folder, :vis, :me, :ds, CAST(:def AS jsonb), :me)
                RETURNING id, version
            """), params).first()
        db.session.execute(text("""
            INSERT INTO worklist_versions (worklist_id, version, name, definition, saved_by)
            VALUES (:id, :v, :name, CAST(:def AS jsonb), :me)
        """), {'id': row[0], 'v': row[1], 'name': name, 'def': params['def'],
               'me': current_user.id})
        db.session.commit()
    except Exception:
        db.session.rollback()
        logger.exception("worklist save failed")
        return _error('could not save the report', 500)
    return jsonify({'status': 'ok', 'id': row[0], 'version': row[1]})


@worklists_bp.route('/worklists/api/<int:worklist_id>/delete', methods=['POST'])
@login_required
def api_delete(worklist_id):
    _require_access()
    r = _row(worklist_id)
    if not _can_edit(r):
        return _error('you cannot delete this report', 403)
    db.session.execute(text("DELETE FROM worklists WHERE id = :id"), {'id': worklist_id})
    db.session.commit()
    return jsonify({'status': 'ok'})


# ── compile, run, export ──────────────────────────────────────────────────────

def _compiled_or_error(defn):
    try:
        return engine.compile_definition(defn), None
    except WorklistError as e:
        return None, _error(e)


def _hand_sql(defn):
    """Hand SQL in a definition runs for everyone; only writing it is restricted."""
    return (defn or {}).get('sql') or None


@worklists_bp.route('/worklists/api/compile', methods=['POST'])
@login_required
def api_compile():
    _require_access()
    defn = _body().get('definition')
    compiled, err = _compiled_or_error(defn)
    if err:
        return err
    return jsonify({'sql': compiled['sql'], 'params': engine.display_params(compiled['params']),
                    'editable_sql': engine.inline_sql(compiled)})


@worklists_bp.route('/worklists/api/run', methods=['POST'])
@login_required
def api_run():
    _require_access()
    defn = _body().get('definition')
    hand = _hand_sql(defn)
    compiled = None
    if not hand:                    # SQL worklists don't use (or need) the definition
        compiled, err = _compiled_or_error(defn)
        if err:
            return err
    try:
        res = engine.run(compiled=compiled, hand_sql=hand)
    except WorklistError as e:
        return _error(e)
    res.update({'kind': 'list' if hand else compiled['kind'],
                'dims': [] if hand else compiled['dims'],
                'row_dims': [] if hand else compiled['rows'],
                'col_dim': None if hand else compiled['col'],
                'measures': [] if hand else compiled['measures'],
                'column_labels': None if hand else compiled['columns'],
                'hand_sql': bool(hand), 'cap': engine.ROW_CAP})
    return jsonify(res)


@worklists_bp.route('/worklists/api/drill', methods=['POST'])
@login_required
def api_drill():
    """The rows behind one cell of a table or chart: the same criteria plus the cell's
    groupings, listed with the report's list columns."""
    _require_access()
    b = _body()
    defn, cell = b.get('definition'), b.get('cell')
    if _hand_sql(defn):
        return _error('a report written in SQL has no cells to open')
    try:
        compiled = engine.compile_definition(defn, drill=cell if cell is not None else {})
        res = engine.run(compiled=compiled)
    except WorklistError as e:
        return _error(e)
    res.update({'kind': 'list', 'dims': [], 'measures': [], 'column_labels': compiled['columns'],
                'hand_sql': False, 'cap': engine.ROW_CAP})
    return jsonify(res)


@worklists_bp.route('/worklists/api/csv', methods=['POST'])
@login_required
def api_csv():
    _require_access()
    b = _body()
    defn = b.get('definition')
    hand = _hand_sql(defn)
    compiled = None
    if not hand:
        compiled, err = _compiled_or_error(defn)
        if err:
            return err
    try:
        res = engine.run(compiled=compiled, hand_sql=hand, cap=engine.CSV_CAP)
    except WorklistError as e:
        return _error(e)
    # the names people read, as on the page: groupings and measures, or the list's columns
    headers = res['columns']
    if compiled and compiled['kind'] == 'list':
        headers = [c['label'] for c in compiled['columns']]
    elif compiled:
        headers = [d['label'] for d in compiled['dims']] + [m['label'] for m in compiled['measures']]
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(headers)
    w.writerows(res['rows'])
    name = engine.file_name(b.get('name'))
    return Response('﻿' + buf.getvalue(), mimetype='text/csv',
                    headers={'Content-Disposition': f'attachment; filename="{name}.csv"',
                             'X-Truncated': '1' if res['truncated'] else '0'})


_TYPE_WORDS = {'timestamp without time zone': 'date & time', 'date': 'date',
               'integer': 'whole number', 'bigint': 'whole number', 'numeric': 'number',
               'boolean': 'true / false', 'text': 'text', 'character varying': 'text'}


@worklists_bp.route('/worklists/api/sql-reference')
@login_required
def api_sql_reference():
    """
    Everything a worklist written in SQL may use: the rpt views with every
    column's type (read from the database itself) and meaning (the catalog), the
    rules of the sandbox, and worked examples.

    Open to everyone who can open the page — it is documentation, and a plain user
    may want to know what a shared SQL worklist reads. Writing SQL stays su /
    implementation (api_save).
    """
    _require_access()
    rows = db.session.execute(text("""
        SELECT table_name, column_name, data_type
          FROM information_schema.columns
         WHERE table_schema = 'rpt'
         ORDER BY table_name, ordinal_position
    """)).mappings().all()
    try:
        from db import session_timezone
        tz = session_timezone() or 'the server\'s zone'
    except Exception:
        tz = 'the server\'s zone'
    views = []
    for key, ds in cat.DATASETS.items():
        name = ds['view'].split('.', 1)[1]
        docs = cat.COLUMN_DOCS.get(key, {})
        views.append({
            'view': ds['view'], 'short': name, 'label': ds['label'], 'about': ds['hint'],
            'columns': [{'name': r['column_name'], 'type': _TYPE_WORDS.get(r['data_type'], r['data_type']),
                         'about': docs.get(r['column_name'], '')}
                        for r in rows if r['table_name'] == name],
        })
    names = [ds['view'] for ds in cat.DATASETS.values()]
    rules = [
        ('What you can read',
         f'Only the views below: {", ".join(names)} (or just '
         f'{", ".join(n.split(".", 1)[1] for n in names)}). Any other table, view or schema is '
         'refused with "permission denied".'),
        ('One query',
         'A single SELECT; WITH ... SELECT is fine, a trailing semicolon too. Nothing that '
         'changes data (INSERT, UPDATE, DELETE, CREATE, SET): the account the SQL runs as is '
         'read-only.'),
        ('Values',
         "Write values in the SQL itself: 'CT', DATE '2026-10-01', INTERVAL '7 days'. "
         'There are no parameters, and "ask when run" does not apply to SQL reports.'),
        ('Dates and times',
         f'Every time is hospital time ({tz}) without a time zone. CURRENT_DATE and '
         'LOCALTIMESTAMP run on the same clock. A month: exam_at >= DATE \'2026-10-01\' '
         'AND exam_at < DATE \'2026-11-01\'.'),
        ('Already excluded', 'SR (structured report) studies are left out of every view.'),
        ('Limits',
         f'Run shows the first {engine.ROW_CAP:,} rows; CSV takes up to {engine.CSV_CAP:,}. '
         f'A query running longer than {engine.STATEMENT_TIMEOUT_MS // 1000} seconds is '
         'stopped: group (GROUP BY) rather than list when the period is long.'),
        ('The result',
         'Shown as a list exactly as the query returns it; your column names become the '
         'headers, so name them with AS "Exams per day". The report\'s criteria and output '
         'settings are not used while it runs SQL.'),
        ('Functions', 'Standard PostgreSQL functions work: COUNT, date_trunc, extract, '
                      'percentile_cont, round, COALESCE ...'),
        ('Who', 'Only su and implementation users write or change SQL. Everyone who can open '
                'the report can run it.'),
    ]
    return jsonify({'views': views,
                    'rules': [{'title': t, 'text': x} for t, x in rules],
                    'examples': cat.SQL_EXAMPLES})


@worklists_bp.route('/worklists/api/options')
@login_required
def api_options():
    _require_access()
    try:
        return jsonify(engine.options(request.args.get('dataset'), request.args.get('field'),
                                      q=request.args.get('q')))
    except WorklistError as e:
        return _error(e)


# ── shift hours ───────────────────────────────────────────────────────────────

@worklists_bp.route('/worklists/api/shifts', methods=['GET', 'POST'])
@login_required
def api_shifts():
    _require_access()
    if request.method == 'POST':
        if current_user.role not in EDITOR_ROLES:
            return _error('only su, implementation or administrator can change shift hours', 403)
        shifts = _body().get('shifts')
        if not isinstance(shifts, list) or not shifts:
            return _error('send at least one shift')
        clean = []
        for i, s in enumerate(shifts):
            try:
                name = str(s['name']).strip()[:30]
                start, end = int(s['start_hour']), int(s['end_hour'])
            except (KeyError, TypeError, ValueError):
                return _error('each shift needs a name, a start hour and an end hour')
            if not name or not 0 <= start <= 23 or not 0 <= end <= 24:
                return _error(f'{name or "a shift"}: hours run 0–23 (end may be 24)')
            clean.append((name, start, end, i + 1))
        if len({c[0] for c in clean}) != len(clean):
            return _error('shift names must be unique')
        db.session.execute(text("DELETE FROM worklist_shifts"))
        for name, start, end, order in clean:
            db.session.execute(text("""
                INSERT INTO worklist_shifts (name, start_hour, end_hour, sort_order)
                VALUES (:n, :s, :e, :o)
            """), {'n': name, 's': start, 'e': end, 'o': order})
        db.session.commit()
    rows = db.session.execute(text(
        "SELECT name, start_hour, end_hour FROM worklist_shifts ORDER BY sort_order"
    )).mappings().all()
    return jsonify([dict(r) for r in rows])
