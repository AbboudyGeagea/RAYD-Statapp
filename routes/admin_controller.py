from flask import Blueprint, render_template, redirect, url_for, flash, jsonify, request, abort
from flask_login import login_required, current_user
from db import User, ReportTemplate, ETLJobLog, ReportAccessControl, UserPagePermission, SchedulingEntry, UserAuditLog, active_sessions, db
from sqlalchemy import func, text
from datetime import datetime, timedelta, date as date_type
import sys, os
_etl_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'ETL_JOBS')
if _etl_path not in sys.path: sys.path.insert(0, _etl_path)
from etl_settings import ETL_GEAR
from utils.roles import (CAPABILITIES, PAGE_KEYS, PAGES, ROLE_HELP, ROLE_LABELS, ROLES, USER,
                         all_sites, assignable_roles, can, can_manage, current_site_id,
                         grantable_site_ids, granted_site_ids)
from utils.site_db import database_site_ids, default_site_id, main_only, mirror_users, use_site
from utils.passwords import password_problem
import logging

logger = logging.getLogger(__name__)

admin_bp = Blueprint('admin', __name__, url_prefix='/admin')

@admin_bp.route('/dashboard', endpoint='admin_dashboard')
@login_required
def admin_dashboard():
    if not can(current_user, 'implementation'):
        flash("The ETL Control Room is for Super user and CHT accounts.", "danger")
        return redirect(url_for('viewer.viewer_dashboard'))

    # --- 1. User & Report Management ---
    users   = User.query.order_by(User.username).all()
    reports = ReportTemplate.query.order_by(ReportTemplate.report_name).all()

    # --- 2. Date & Pagination Logic ---
    selected_date = request.args.get('date')   # YYYY-MM-DD
    page     = request.args.get('page', 1, type=int)
    per_page = 20

    # The ETL runs once, on the main database, for every hospital: its log is read there,
    # whichever hospital is picked (2026-11-24; a site database has none).
    with use_site(default_site_id()):
        # Base query — newest first, all columns including the new ones
        query = ETLJobLog.query.order_by(ETLJobLog.start_time.desc())

        if selected_date:
            query = query.filter(func.date(ETLJobLog.start_time) == selected_date)

        pagination = query.paginate(page=page, per_page=per_page, error_out=False)
        etl_logs   = pagination.items

        # --- 3. System Status ---
        last_sync_entry = (
            ETLJobLog.query
            .filter_by(status='SUCCESS')
            .order_by(ETLJobLog.end_time.desc())
            .first()
        )
        last_sync_time = (
            last_sync_entry.end_time.strftime('%d %b, %H:%M')
            if last_sync_entry and last_sync_entry.end_time
            else "Never"
        )

        # --- 4. ETL Stats for KPI strip ---
        today_str = date_type.today().isoformat()
        etl_stats = db.session.execute(text("""
            SELECT
                COUNT(*) FILTER (WHERE start_time::date = CURRENT_DATE)                        AS runs_today,
                COUNT(*) FILTER (WHERE start_time >= NOW() - INTERVAL '7 days' AND status = 'SUCCESS')::float
                  / NULLIF(COUNT(*) FILTER (WHERE start_time >= NOW() - INTERVAL '7 days'), 0) * 100
                                                                                                AS success_rate_7d,
                ROUND(AVG(duration_seconds) FILTER (
                    WHERE status = 'SUCCESS' AND duration_seconds IS NOT NULL
                      AND start_time >= NOW() - INTERVAL '30 days'
                ))                                                                              AS avg_duration,
                COALESCE(SUM(records_processed) FILTER (WHERE start_time::date = CURRENT_DATE), 0)
                                                                                                AS records_today
            FROM etl_job_log
        """)).fetchone()
        runs_today      = int(etl_stats[0] or 0)
        success_rate_7d = round(float(etl_stats[1] or 0))
        avg_duration    = int(etl_stats[2] or 0)
        records_today   = int(etl_stats[3] or 0)

        # Is an ETL job currently running?
        etl_running = ETLJobLog.query.filter(
            ETLJobLog.end_time.is_(None),
            ETLJobLog.status == 'RUNNING'
        ).first() is not None

    # Demo mode settings
    demo_rows = db.session.execute(
        text("SELECT key, value FROM settings WHERE key IN ('demo_mode','demo_start','demo_end','demo_user')")
    ).fetchall()
    demo = {r[0]: r[1] for r in demo_rows}
    demo_mode  = demo.get('demo_mode', 'false').lower() == 'true'
    demo_start = demo.get('demo_start', '')
    demo_end   = demo.get('demo_end', '')
    demo_user  = demo.get('demo_user', '')

    # Build page permissions map: {user_id: {page_key: is_enabled}}
    all_perms = UserPagePermission.query.all()
    page_perms = {}
    for p in all_perms:
        page_perms.setdefault(p.user_id, {})[p.page_key] = p.is_enabled

    page_keys = ['live_feed', 'hl7_orders', 'report_ai', 'oru', 'mapping']

    from db import get_report_start_date
    report_start = get_report_start_date()

    return render_template(
        'admin_panel.html',
        users          = users,
        reports        = reports,
        etl_logs       = etl_logs,
        pagination     = pagination,
        last_sync_time = last_sync_time,
        selected_date  = selected_date,
        etl_gear       = ETL_GEAR,
        page_perms     = page_perms,
        page_keys      = page_keys,
        demo_mode      = demo_mode,
        demo_start     = demo_start,
        demo_end       = demo_end,
        runs_today     = runs_today,
        success_rate_7d= success_rate_7d,
        avg_duration   = avg_duration,
        records_today  = records_today,
        etl_running    = etl_running,
        report_start_date = report_start.isoformat() if report_start else '',
    )


# ── Scheduling module REMOVED at LAUMC (page + cancel/arrive/reschedule/suggest routes) ──


# ── User Management (item 13f: roles, sites, pages per site; utils/roles.py) ──────────
#
# A Super user manages every other account; an Administrator the Users and Administrators
# whose sites are all among its own, and gives only its own sites and the roles
# Administrator and User. Nobody changes their own account here. Every change is audited.

def _sites_by_user():
    out = {}
    for uid, sid in db.session.execute(text("SELECT user_id, site_id FROM user_sites")):
        out.setdefault(uid, set()).add(sid)
    return out


def manageable_users(actor):
    """The accounts actor may manage (utils.roles.can_manage), read in two queries."""
    if not can(actor, 'users'):
        return []
    with use_site(default_site_id()):        # accounts live on the main database
        sites = _sites_by_user()
        mine = granted_site_ids(actor)
        return [u for u in User.query.order_by(User.username).all()
                if can_manage(actor, u, sites.get(u.id, set()), mine)]


def _target(user_id):
    """The account the request names, if the signed-in account may manage it; else None."""
    try:
        user = db.session.get(User, int(user_id))
    except (TypeError, ValueError):
        return None
    return user if user is not None and can_manage(current_user, user) else None


def _refused(message='User not found, or not yours to manage.', code=400):
    return jsonify({'status': 'error', 'message': message}), code


def _json():
    return request.get_json(silent=True) or {}


def _site_ids(raw):
    """The site ids in a request, as ints; ValueError on anything else."""
    if raw is None:
        return []
    if not isinstance(raw, (list, tuple)):
        raw = [raw]
    return [int(x) for x in raw]


def _licensed_reports():
    """Base reports in the catalogue that the licence covers (all of them with no licence)."""
    from flask import current_app
    lic = current_app.config.get('LICENSE')
    licensed = set(lic.get('reports', [])) if isinstance(lic, dict) else None
    return [(r.report_id, r.report_name or f'Report {r.report_id}')
            for r in ReportTemplate.query.filter_by(is_base=True).order_by(ReportTemplate.report_id).all()
            if licensed is None or r.report_id in licensed]


def _admin_audit(action, target_user_id, detail=None, category='user_mgmt'):
    try:
        db.session.add(UserAuditLog(
            actor_user_id=current_user.id,
            target_user_id=target_user_id,
            action=action,
            event_category=category,
            detail=detail,
            ip_address=request.remote_addr,
        ))
    except Exception:
        logger.exception("admin: audit entry %s not written", action)


def _end_sessions(user_id):
    """Sign the account out everywhere, so its next request reads its new access."""
    active_sessions.query.filter_by(user_id=user_id).delete()


@admin_bp.route('/users')
@login_required
@main_only
def user_management():
    if not can(current_user, 'users'):
        return abort(403)

    users = manageable_users(current_user)
    ids = [u.id for u in users] or [0]
    sites = _sites_by_user()

    pages, reports = {}, {}
    for uid, sid, key, on in db.session.execute(text(
            "SELECT user_id, site_id, page_key, is_enabled FROM user_page_permissions "
            "WHERE user_id = ANY(:ids)"), {'ids': ids}):
        pages.setdefault(uid, {}).setdefault(sid, {})[key] = bool(on)
    for uid, sid, rid, on in db.session.execute(text(
            "SELECT user_id, site_id, report_template_id, is_enabled FROM report_access_control "
            "WHERE user_id = ANY(:ids)"), {'ids': ids}):
        reports.setdefault(uid, {}).setdefault(sid, {})[rid] = bool(on)

    sessions_by_user = {}
    for s in active_sessions.query.filter(active_sessions.user_id.in_(ids)).all():
        sessions_by_user.setdefault(s.user_id, []).append(s)

    grantable = grantable_site_ids(current_user)
    served = database_site_ids()      # sites with a database RAYD can open now (item 13a)
    site_rows = [{'id': sid, 'code': code, 'name': name, 'serves': sid in served}
                 for sid, code, name in all_sites() if sid in grantable]

    return render_template('user_management.html',
        users=[u for u in users if u.status != 'pending'],
        pending_users=[u for u in users if u.status == 'pending'],
        user_sites={u.id: sorted(sites.get(u.id, set())) for u in users},
        user_pages=pages,
        user_reports=reports,
        sessions_by_user=sessions_by_user,
        sites=site_rows,
        page_catalogue=PAGES,
        report_catalogue=_licensed_reports(),
        roles=[{'key': r, 'label': ROLE_LABELS[r], 'help': ROLE_HELP[r]} for r in ROLES],
        assignable=list(assignable_roles(current_user)),
        full_access_roles=sorted(CAPABILITIES['all_pages']),
        ui_theme=getattr(current_user, 'ui_theme', None) or 'dark',
    )


@admin_bp.route('/users/create', methods=['POST'])
@login_required
@main_only
def create_user():
    """An account made directly by an administrator: active at once, with a temporary
    password that must be changed at the first sign-in."""
    if not can(current_user, 'users'):
        return abort(403)
    data = _json()
    username = str(data.get('username') or '').strip()
    password = str(data.get('password') or '')
    role = str(data.get('role') or '').strip()
    try:
        site_ids = _site_ids(data.get('site_ids'))
    except (TypeError, ValueError):
        return _refused('Pick the sites from the list.')
    if not username or len(username) > 80:
        return _refused('Give a username (80 characters at most).')
    problem = password_problem(password, username)
    if problem:
        return _refused(problem)
    if role not in assignable_roles(current_user):
        return _refused('You cannot give that role.')
    if not site_ids or not set(site_ids) <= grantable_site_ids(current_user):
        return _refused('Grant at least one of your sites.')
    if User.query.filter(func.lower(User.username) == username.lower()).first():
        return _refused('That username is taken.', 409)
    from flask import current_app
    from routes.registry import check_license_limit
    ok, msg = check_license_limit(current_app, 'max_users')
    if not ok:
        return _refused(msg, 403)

    from werkzeug.security import generate_password_hash
    user = User(username=username,
                password_hash=generate_password_hash(password, method='pbkdf2:sha256'),
                role=role, status='active', must_change_password=True,
                full_name=(str(data.get('full_name') or '').strip() or None),
                email=(str(data.get('email') or '').strip() or None),
                created_by=current_user.id)
    db.session.add(user)
    db.session.flush()
    for sid in site_ids:
        db.session.execute(text(
            "INSERT INTO user_sites (user_id, site_id, granted_by) VALUES (:u, :s, :by)"),
            {'u': user.id, 's': sid, 'by': current_user.id})
    _admin_audit('created', user.id, {'role': role, 'sites': site_ids})
    db.session.commit()
    mirror_users()          # the copy of users in each site database (item 13a)
    return jsonify({'status': 'ok', 'user_id': user.id})


@admin_bp.route('/users/role', methods=['POST'])
@login_required
@main_only
def update_user_role():
    if not can(current_user, 'users'):
        return abort(403)

    data     = _json()
    new_role = data.get('role')
    if new_role not in assignable_roles(current_user):
        return _refused('You cannot give that role.')
    user = _target(data.get('user_id'))
    if not user:
        return _refused()

    old_role = user.role
    if old_role != new_role:
        user.role = new_role
        _admin_audit('role_changed', user.id, {'from': old_role, 'to': new_role})
        _end_sessions(user.id)
        db.session.commit()

    mirror_users()          # the copy of users in each site database (item 13a)
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/sites', methods=['POST'])
@login_required
@main_only
def update_user_site():
    """Grant or take away one site. Taking a site away keeps the account's ticks for it,
    unread, so granting it again brings them back."""
    if not can(current_user, 'users'):
        return abort(403)
    data = _json()
    try:
        site_id = int(data.get('site_id'))
    except (TypeError, ValueError):
        return _refused('Pick a site.')
    if site_id not in grantable_site_ids(current_user):
        return _refused('You cannot grant that site.')
    user = _target(data.get('user_id'))
    if not user:
        return _refused()
    if data.get('granted'):
        db.session.execute(text(
            "INSERT INTO user_sites (user_id, site_id, granted_by) VALUES (:u, :s, :by) "
            "ON CONFLICT (user_id, site_id) DO NOTHING"),
            {'u': user.id, 's': site_id, 'by': current_user.id})
    else:
        db.session.execute(text("DELETE FROM user_sites WHERE user_id = :u AND site_id = :s"),
                           {'u': user.id, 's': site_id})
    _admin_audit('site_changed', user.id, {'site_id': site_id, 'granted': bool(data.get('granted'))})
    _end_sessions(user.id)
    db.session.commit()
    return jsonify({'status': 'ok'})


def _grant_site(data):
    """The site a page or report tick is for: the request's, else the site served now."""
    raw = data.get('site_id')
    try:
        site_id = int(raw) if raw not in (None, '') else current_site_id()
    except (TypeError, ValueError):
        return None
    return site_id if site_id in grantable_site_ids(current_user) else None


@admin_bp.route('/users/permissions', methods=['POST'])
@login_required
@main_only
def update_user_permissions():
    if not can(current_user, 'users'):
        return abort(403)

    data     = _json()
    page_key = data.get('page_key')
    enabled  = bool(data.get('enabled'))
    if page_key not in PAGE_KEYS:
        return _refused('Invalid page key')
    site_id = _grant_site(data)
    if site_id is None:
        return _refused('You cannot grant that site.')
    user = _target(data.get('user_id'))
    if not user:
        return _refused()

    db.session.execute(text("""
        INSERT INTO user_page_permissions (user_id, site_id, page_key, is_enabled)
        VALUES (:u, :s, :k, :on)
        ON CONFLICT (user_id, site_id, page_key) DO UPDATE SET is_enabled = EXCLUDED.is_enabled
    """), {'u': user.id, 's': site_id, 'k': page_key, 'on': enabled})
    _admin_audit('perm_changed', user.id, {'page_key': page_key, 'site_id': site_id, 'enabled': enabled})
    db.session.commit()
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/reports', methods=['POST'])
@login_required
@main_only
def update_user_report():
    if not can(current_user, 'users'):
        return abort(403)
    data = _json()
    try:
        report_id = int(data.get('report_id'))
    except (TypeError, ValueError):
        return _refused('Pick a report.')
    if report_id not in {rid for rid, _ in _licensed_reports()}:
        return _refused('No such report.')
    site_id = _grant_site(data)
    if site_id is None:
        return _refused('You cannot grant that site.')
    user = _target(data.get('user_id'))
    if not user:
        return _refused()
    enabled = bool(data.get('enabled'))
    db.session.execute(text("""
        INSERT INTO report_access_control (user_id, site_id, report_template_id, is_enabled)
        VALUES (:u, :s, :r, :on)
        ON CONFLICT (user_id, site_id, report_template_id) DO UPDATE SET is_enabled = EXCLUDED.is_enabled
    """), {'u': user.id, 's': site_id, 'r': report_id, 'on': enabled})
    _admin_audit('report_access_changed', user.id,
                 {'report_id': report_id, 'site_id': site_id, 'enabled': enabled})
    db.session.commit()
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/access-all', methods=['POST'])
@login_required
@main_only
def update_user_access_all():
    """Tick or untick every page and report of one site for one account."""
    if not can(current_user, 'users'):
        return abort(403)
    data = _json()
    site_id = _grant_site(data)
    if site_id is None:
        return _refused('You cannot grant that site.')
    user = _target(data.get('user_id'))
    if not user:
        return _refused()
    enabled = bool(data.get('enabled'))
    for key in PAGE_KEYS:
        db.session.execute(text("""
            INSERT INTO user_page_permissions (user_id, site_id, page_key, is_enabled)
            VALUES (:u, :s, :k, :on)
            ON CONFLICT (user_id, site_id, page_key) DO UPDATE SET is_enabled = EXCLUDED.is_enabled
        """), {'u': user.id, 's': site_id, 'k': key, 'on': enabled})
    for rid, _ in _licensed_reports():
        db.session.execute(text("""
            INSERT INTO report_access_control (user_id, site_id, report_template_id, is_enabled)
            VALUES (:u, :s, :r, :on)
            ON CONFLICT (user_id, site_id, report_template_id) DO UPDATE SET is_enabled = EXCLUDED.is_enabled
        """), {'u': user.id, 's': site_id, 'r': rid, 'on': enabled})
    _admin_audit('access_all_changed', user.id, {'site_id': site_id, 'enabled': enabled})
    db.session.commit()
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/approve', methods=['POST'])
@login_required
@main_only
def approve_user():
    if not can(current_user, 'users'):
        return abort(403)

    data     = _json()
    new_role = data.get('role') or USER
    if new_role not in assignable_roles(current_user):
        return _refused('You cannot give that role.')
    try:
        site_ids = _site_ids(data.get('site_ids'))
    except (TypeError, ValueError):
        return _refused('Pick the sites from the list.')
    if not site_ids or not set(site_ids) <= grantable_site_ids(current_user):
        return _refused('Grant at least one of your sites.')
    user = _target(data.get('user_id'))
    if not user or user.status != 'pending':
        return _refused('User not found or not pending')

    user.status = 'active'
    user.role   = new_role
    for sid in site_ids:
        db.session.execute(text(
            "INSERT INTO user_sites (user_id, site_id, granted_by) VALUES (:u, :s, :by) "
            "ON CONFLICT (user_id, site_id) DO NOTHING"),
            {'u': user.id, 's': sid, 'by': current_user.id})
    _admin_audit('approved', user.id, {'role': new_role, 'sites': site_ids})
    db.session.commit()
    mirror_users()          # the copy of users in each site database (item 13a)
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/reject', methods=['POST'])
@login_required
@main_only
def reject_user():
    if not can(current_user, 'users'):
        return abort(403)

    user = _target(_json().get('user_id'))
    if not user or user.status != 'pending':
        return _refused('User not found or not pending')

    _admin_audit('rejected', user.id)
    UserPagePermission.query.filter_by(user_id=user.id).delete()
    db.session.delete(user)
    db.session.commit()
    mirror_users()          # the copy of users in each site database (item 13a)
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/disable', methods=['POST'])
@login_required
@main_only
def disable_user():
    if not can(current_user, 'users'):
        return abort(403)

    user = _target(_json().get('user_id'))
    if not user:
        return _refused()

    user.status = 'disabled'
    _end_sessions(user.id)
    _admin_audit('disabled', user.id)
    db.session.commit()
    mirror_users()          # the copy of users in each site database (item 13a)
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/enable', methods=['POST'])
@login_required
@main_only
def enable_user():
    if not can(current_user, 'users'):
        return abort(403)

    user = _target(_json().get('user_id'))
    if not user:
        return _refused()

    user.status = 'active'
    _admin_audit('enabled', user.id)
    db.session.commit()
    mirror_users()          # the copy of users in each site database (item 13a)
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/force-reset', methods=['POST'])
@login_required
@main_only
def force_password_reset():
    if not can(current_user, 'users'):
        return abort(403)

    user = _target(_json().get('user_id'))
    if not user:
        return _refused()

    user.must_change_password = True
    _end_sessions(user.id)
    _admin_audit('password_reset_forced', user.id)
    db.session.commit()
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/set-password', methods=['POST'])
@login_required
@main_only
def set_user_password():
    if not can(current_user, 'users'):
        return abort(403)

    data   = _json()
    new_pw = str(data.get('password', '') or '')

    user = _target(data.get('user_id'))
    if not user:
        return _refused()
    problem = password_problem(new_pw, user.username)
    if problem:
        return _refused(problem)

    from werkzeug.security import generate_password_hash
    user.password_hash               = generate_password_hash(new_pw, method='pbkdf2:sha256')
    user.must_change_password        = True
    user.password_reset_requested    = False
    # whoever was signed in with the old password is signed out (security review, 2026-12-14)
    _end_sessions(user.id)
    _admin_audit('password_set_by_admin', user.id)
    db.session.commit()
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/session/revoke', methods=['POST'])
@login_required
@main_only
def revoke_session():
    if not can(current_user, 'users'):
        return abort(403)

    row = active_sessions.query.get(_json().get('session_id'))
    if not row or not _target(row.user_id):
        return _refused('Session not found', 404)

    _admin_audit('session_revoked', row.user_id, {'session_id': row.session_id})
    db.session.delete(row)
    db.session.commit()
    return jsonify({'status': 'ok'})


@admin_bp.route('/users/session/revoke-all', methods=['POST'])
@login_required
@main_only
def revoke_all_sessions():
    if not can(current_user, 'users'):
        return abort(403)

    user = _target(_json().get('user_id'))
    if not user:
        return _refused()

    count = active_sessions.query.filter_by(user_id=user.id).delete()
    _admin_audit('all_sessions_revoked', user.id, {'count': count})
    db.session.commit()
    return jsonify({'status': 'ok', 'revoked': count})


@admin_bp.route('/users/delete', methods=['POST'])
@login_required
@main_only
def delete_user():
    if not can(current_user, 'users'):
        return abort(403)

    user = _target(_json().get('user_id'))
    if not user:
        return _refused()

    _admin_audit('deleted', user.id, {'username': user.username})
    active_sessions.query.filter_by(user_id=user.id).delete()
    UserPagePermission.query.filter_by(user_id=user.id).delete()
    ReportAccessControl.query.filter_by(user_id=user.id).delete()
    db.session.delete(user)
    db.session.commit()
    mirror_users()          # the copy of users in each site database (item 13a)
    return jsonify({'status': 'ok'})


@admin_bp.route('/audit')
@login_required
@main_only
def audit_log():
    if not can(current_user, 'users'):
        return abort(403)

    category = request.args.get('category', '')
    actor_id = request.args.get('user_id', '', type=str)

    q = UserAuditLog.query.order_by(UserAuditLog.created_at.desc())
    if category:
        q = q.filter(UserAuditLog.event_category == category)
    if actor_id:
        if not actor_id.isdigit():
            return abort(400)
        q = q.filter(UserAuditLog.actor_user_id == int(actor_id))
    entries = q.limit(500).all()

    all_users = User.query.order_by(User.username).all()
    user_map = {u.id: u.username for u in all_users}

    categories = ['auth', 'user_mgmt', 'report', 'etl', 'ai', 'config']
    return render_template('admin_audit.html',
        entries=entries,
        user_map=user_map,
        all_users=all_users,
        categories=categories,
        active_category=category,
        active_user_id=actor_id,
    )


@admin_bp.route('/audit/export')
@login_required
@main_only
def audit_log_export():
    import csv, io
    from utils.safe_export import attachment, csv_row
    if not can(current_user, 'users'):
        return abort(403)

    category = request.args.get('category', '')
    actor_id = request.args.get('user_id', '', type=str)

    q = UserAuditLog.query.order_by(UserAuditLog.created_at.desc())
    if category:
        q = q.filter(UserAuditLog.event_category == category)
    if actor_id:
        if not actor_id.isdigit():
            return abort(400)
        q = q.filter(UserAuditLog.actor_user_id == int(actor_id))
    entries = q.limit(5000).all()

    user_map = {u.id: u.username for u in User.query.all()}

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(['time', 'category', 'action', 'user', 'target', 'ip', 'detail'])
    for e in entries:
        target = user_map.get(e.target_user_id, '') if e.target_user_id else (e.resource_type or '')
        # usernames and details are typed by people: a cell never runs as a formula
        writer.writerow(csv_row([
            e.created_at.strftime('%Y-%m-%d %H:%M:%S') if e.created_at else '',
            e.event_category or '',
            e.action or '',
            user_map.get(e.actor_user_id, ''),
            target,
            e.ip_address or '',
            str(e.detail) if e.detail else '',
        ]))

    from flask import Response
    return Response(
        buf.getvalue(),
        mimetype='text/csv',
        headers={'Content-Disposition': attachment('audit_log.csv')},
    )


@admin_bp.route('/oracle-config', endpoint='oracle_config')
@login_required
def oracle_config():
    return redirect(url_for('db_manager.db_manager_page'))


_HOST_RE = __import__('re').compile(r'^[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$')


def _forward_target(form):
    """(host, port, None) from the form, or (None, None, the reason it is refused). A host is a
    name or an IPv4 address (letters, digits, dots, dashes), a port 1-65535."""
    host = (form.get('host', '') or '').strip()
    port = (form.get('port', '') or '').strip()
    if not host and not port:
        return '', '', None
    if not _HOST_RE.match(host):
        return None, None, 'The host is a name or an IP address (letters, digits, dots and dashes).'
    if not port.isdigit() or not 1 <= int(port) <= 65535:
        return None, None, 'The port is a number from 1 to 65535.'
    return host, port, None


# A test message with no patient in it: the test reaches a host typed into the form, which may
# not be the hospital's, so it never carries a real order (security review, 2026-12-14).
_TEST_HL7 = ('MSH|^~\\&|RAYD|RAYD|TEST|TEST|{ts}||ORM^O01|RAYDTEST{ts}|T|2.5\r'
             'PID|1||TEST^^^RAYD||TEST^CONNECTION\r'
             'ORC|NW|TEST{ts}\r')


# The forwarding settings are read by utils/hl7_forward.py outside any request, on the main
# database: they are written there whatever hospital is picked (main_only).
@admin_bp.route('/hl7-forward', methods=['GET', 'POST'], endpoint='hl7_forward_config')
@login_required
@main_only
def hl7_forward_config():
    if not can(current_user, 'implementation'):
        return abort(403)

    from utils.hl7_forward import test_forward, invalidate_cache
    from utils.audit import log_event

    msg = None

    if request.method == 'POST':
        action = request.form.get('action', '')
        enabled = '1' if request.form.get('enabled') else '0'
        host, port, refused = _forward_target(request.form)
        if refused:
            msg = ('error', refused)
        elif action in ('save', 'test') and not host and (action == 'test' or enabled == '1'):
            msg = ('error', 'Enter the host and port first.')

        elif action == 'save':
            for key, val in [
                ('hl7_forward_host',    host),
                ('hl7_forward_port',    port),
                ('hl7_forward_enabled', enabled),
            ]:
                exists = db.session.execute(text("SELECT 1 FROM settings WHERE key=:k"), {'k': key}).fetchone()
                if exists:
                    db.session.execute(text("UPDATE settings SET value=:v WHERE key=:k"), {'k': key, 'v': val})
                else:
                    db.session.execute(text("INSERT INTO settings (key,value) VALUES (:k,:v)"), {'k': key, 'v': val})
            db.session.commit()
            invalidate_cache()
            log_event('hl7_forward_saved', category='config', resource_type='hl7_forward',
                      detail={'host': host, 'port': port, 'enabled': enabled})
            msg = ('success', 'Settings saved.')

        elif action == 'test':
            sample = _TEST_HL7.format(ts=datetime.now().strftime('%Y%m%d%H%M%S'))
            log_event('hl7_forward_tested', category='config', resource_type='hl7_forward',
                      detail={'host': host, 'port': port})
            ok, detail = test_forward(host, port, sample)
            msg = ('success' if ok else 'error', detail)

    rows = db.session.execute(text("""
        SELECT key, value FROM settings
        WHERE key IN ('hl7_forward_host','hl7_forward_port','hl7_forward_enabled')
    """)).fetchall()
    cfg = {r[0]: r[1] for r in rows}

    return render_template(
        'admin_hl7_forward.html',
        cfg            = cfg,
        msg            = msg,
        test_message   = _TEST_HL7.format(ts='YYYYMMDDHHMMSS').replace('\r', '\n'),
    )


@admin_bp.route('/sync-mappings', methods=['POST'])
@login_required
def sync_mappings():
    if not can(current_user, 'implementation'):
        return abort(403)
    try:
        from ETL_JOBS.etl_runner import _sync_lookup_tables
        _sync_lookup_tables(db.engine)
        return jsonify({'status': 'ok'})
    except Exception:
        logger.exception("admin: mapping sync failed")
        return jsonify({'status': 'error', 'message': 'The sync failed; the application log says why.'}), 500


@admin_bp.route('/report-start-date', methods=['POST'])
@login_required
def set_report_start_date():
    """The date every report's date filter starts on (meeting of 2026-11-13, item 11;
    db.get_report_start_date). Users can still pick earlier dates in each report."""
    if not can(current_user, 'implementation'):
        return abort(403)
    from db import REPORT_START_DATE_KEY
    raw = str((request.get_json(silent=True) or {}).get('date') or '').strip()
    try:
        chosen = date_type.fromisoformat(raw)
    except ValueError:
        return jsonify(status='error', message='Pick a date, for example 2026-01-01.'), 400
    if chosen > date_type.today():
        return jsonify(status='error', message='The report start date cannot be in the future.'), 400
    db.session.execute(text(
        "INSERT INTO settings (key, value) VALUES (:k, :v) "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"),
        {'k': REPORT_START_DATE_KEY, 'v': chosen.isoformat()})
    db.session.commit()
    from utils.audit import log_event
    log_event('report_start_date_set', category='admin', detail={'date': chosen.isoformat()})
    return jsonify(status='ok', date=chosen.isoformat())


@admin_bp.route('/demo-mode', methods=['POST'])
@login_required
@main_only
def set_demo_mode():
    """Demo mode, and the one account that may sign in during it besides Super user and CHT.

    The demo account is only ever an account this switch made (security review, 2026-12-14):
    naming any existing username used to overwrite that account's password, so a CHT account,
    which manages no account, could take over a Super user's. A password is now set only on a
    new account, or on the account already named the demo account that is a plain User.
    """
    if not can(current_user, 'implementation'):
        return abort(403)
    data           = request.get_json(silent=True) or {}
    enabled        = 'true' if data.get('enabled') else 'false'
    start          = str(data.get('start') or '').strip()
    end            = str(data.get('end') or '').strip()
    demo_username  = str(data.get('demo_user') or '').strip()
    demo_password  = str(data.get('demo_password') or '')

    for label, value in (('start', start), ('end', end)):
        if value:
            try:
                date_type.fromisoformat(value)
            except ValueError:
                return _refused(f'The {label} date is yyyy-mm-dd.')
    if len(demo_username) > 80:
        return _refused('The demo username is at most 80 characters.')

    current_demo = db.session.execute(
        text("SELECT value FROM settings WHERE key = 'demo_user'")).scalar() or ''
    user = (User.query.filter(func.lower(User.username) == demo_username.lower()).first()
            if demo_username else None)
    if user is not None and (user.username != current_demo or (user.role or '').strip().lower() != USER):
        return _refused('That username belongs to an existing account. Name a new account for the demo.')

    if demo_username and demo_password:
        problem = password_problem(demo_password, demo_username)
        if problem:
            return _refused(problem)
    created = False
    if demo_username and demo_password:
        from werkzeug.security import generate_password_hash
        if user:
            user.password_hash = generate_password_hash(demo_password, method='pbkdf2:sha256')
            _end_sessions(user.id)
        else:
            from flask import current_app
            from routes.registry import check_license_limit
            ok, msg = check_license_limit(current_app, 'max_users')
            if not ok:
                return _refused(msg, 403)
            # Created as a User of the site served if they don't exist yet
            user = User(
                username=demo_username,
                password_hash=generate_password_hash(demo_password, method='pbkdf2:sha256'),
                role=USER, status='active', created_by=current_user.id,
            )
            db.session.add(user)
            db.session.flush()
            site_id = default_site_id()
            db.session.execute(text(
                "INSERT INTO user_sites (user_id, site_id) VALUES (:u, :s) ON CONFLICT DO NOTHING"),
                {'u': user.id, 's': site_id})
            # Grant all page permissions to the new demo account
            for page_key in ['live_feed', 'hl7_orders', 'report_ai', 'oru', 'mapping']:
                db.session.add(UserPagePermission(user_id=user.id, site_id=site_id,
                                                  page_key=page_key, is_enabled=True))
            created = True
        # (patient_portal strip removed — module absent at LAUMC)

    for key, val in [('demo_mode', enabled), ('demo_start', start), ('demo_end', end), ('demo_user', demo_username)]:
        db.session.execute(text(
            "INSERT INTO settings (key, value) VALUES (:k, :v) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"), {'k': key, 'v': val})

    _admin_audit('demo_mode_set', user.id if user else None,
                 {'enabled': enabled, 'start': start, 'end': end, 'demo_user': demo_username,
                  'account_created': created, 'password_set': bool(demo_username and demo_password)},
                 category='config')
    db.session.commit()
    if created:
        mirror_users()          # the copy of users in each site database (item 13a)
    return jsonify({'status': 'ok'})


@admin_bp.route('/etl/trigger-phase9', methods=['POST'])
@login_required
@main_only
def trigger_phase9():
    if not can(current_user, 'implementation'):
        return abort(403)
    try:
        import logging, io
        from ETL_JOBS.etl_phase9_clustering import run_phase9_clustering

        # Capture log output so we can return it
        log_buf = io.StringIO()
        handler = logging.StreamHandler(log_buf)
        handler.setLevel(logging.DEBUG)
        logger = logging.getLogger('phase9_manual')
        logger.setLevel(logging.DEBUG)
        logger.addHandler(handler)

        with db.engine.connect() as conn:
            run_phase9_clustering(conn, logger)
            conn.commit()

        logger.removeHandler(handler)
        return jsonify({"status": "success", "log": log_buf.getvalue()})
    except Exception:
        # the traceback goes to the application log, never to the browser
        logging.getLogger(__name__).exception("admin: phase 9 run failed")
        return jsonify({"status": "error",
                        "message": "Phase 9 failed; the application log has the details."}), 500


@admin_bp.route('/etl/trigger', methods=['POST'])
@login_required
@main_only          # demo_mode is a main-database setting: read there whatever hospital is picked
def trigger_etl():
    if not can(current_user, 'implementation'):
        return abort(403)

    # Block ETL when demo mode is active
    demo_row = db.session.execute(
        text("SELECT value FROM settings WHERE key = 'demo_mode'")
    ).fetchone()
    if demo_row and demo_row[0].lower() == 'true':
        return jsonify({"status": "error", "message": "ETL is locked during demo mode."}), 403

    try:
        from flask import current_app
        from ETL_JOBS.etl_runner import execute_sync
        import threading

        app = current_app._get_current_object()

        def _run():
            with app.app_context():
                execute_sync(app)

        threading.Thread(target=_run, daemon=True).start()
        _admin_audit('etl_triggered', current_user.id, category='etl')
        db.session.commit()
        return jsonify({"status": "success"})

    except Exception:
        logger.exception("admin: ETL trigger failed")
        return jsonify({"status": "error", "message": "The ETL could not be started; the application log says why."}), 500
