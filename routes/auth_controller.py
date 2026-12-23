import logging
import uuid
from datetime import datetime, timezone

from flask import Blueprint, render_template, request, redirect, url_for, session, flash, current_app
from flask_login import login_user, logout_user, current_user, login_required
from werkzeug.security import check_password_hash, generate_password_hash
from sqlalchemy import func, text

from db import User, UserPagePermission, UserAuditLog, active_sessions, db
from utils.passwords import password_problem
from utils.rate_limit import limiter

logger = logging.getLogger(__name__)

auth_bp = Blueprint('auth', __name__)

_NO_SUCH_USER_HASH = generate_password_hash('no such user', method='pbkdf2:sha256')


# ── helpers ──────────────────────────────────────────────────────────────────

def _get_demo_settings():
    try:
        rows = db.session.execute(text(
            "SELECT key, value FROM settings WHERE key IN ('demo_mode','demo_user')"
        )).fetchall()
        d = {r[0]: r[1] for r in rows}
        return d.get('demo_mode', 'false').lower() == 'true', d.get('demo_user', '')
    except Exception:
        return False, ''


def _audit(action, target_user_id, detail=None, actor_id=None):
    """Write one row to user_audit_log. Caller commits."""
    try:
        actor = actor_id if actor_id is not None else (
            current_user.id if current_user.is_authenticated else None
        )
        db.session.add(UserAuditLog(
            actor_user_id=actor,
            target_user_id=target_user_id,
            action=action,
            event_category='auth',
            detail=detail,
            ip_address=request.remote_addr,
        ))
    except Exception:
        logger.exception("auth: audit entry %s not written", action)


def _open_session(user):
    """Insert an active_sessions row and store the sid in the Flask session. Sessions past their
    7 days go first (utils/sessions.py)."""
    from utils.sessions import purge_expired, utc_now
    purge_expired()
    sid = str(uuid.uuid4())
    session['sid'] = sid
    db.session.add(active_sessions(
        session_id=sid,
        user_id=user.id,
        role=user.role,
        ip_address=request.remote_addr,
        login_time=utc_now(),
    ))


def _close_session():
    """Remove the current session row from active_sessions."""
    sid = session.pop('sid', None)
    if sid:
        active_sessions.query.filter_by(session_id=sid).delete()


# ── register ─────────────────────────────────────────────────────────────────

@auth_bp.route('/register', methods=['GET', 'POST'])
# Each registration is an account an administrator must review: a few per hour per client IP.
@limiter.limit("5 per hour", methods=["POST"])
def register():
    demo_mode, _ = _get_demo_settings()
    if demo_mode:
        flash('Registration is disabled during demo mode.', 'warning')
        return redirect(url_for('auth.login'))

    if request.method == 'POST':
        username  = request.form.get('username', '').strip()
        full_name = request.form.get('full_name', '').strip() or None
        email     = request.form.get('email', '').strip() or None
        password  = request.form.get('password', '')
        confirm   = request.form.get('confirm_password', '')

        if not username or not password:
            flash('Username and password are required.', 'danger')
            return render_template('register.html')

        if password != confirm:
            flash('Passwords do not match.', 'danger')
            return render_template('register.html')

        if len(username) > 80:
            flash('The username is at most 80 characters.', 'danger')
            return render_template('register.html')

        problem = password_problem(password, username)
        if problem:
            flash(problem, 'danger')
            return render_template('register.html')

        # "Ana" and "ana" are one name: a look-alike account cannot be registered.
        if User.query.filter(func.lower(User.username) == username.lower()).first():
            flash('Username already taken.', 'danger')
            return render_template('register.html')

        try:
            new_user = User(
                username=username,
                password_hash=generate_password_hash(password, method='pbkdf2:sha256'),
                role='viewer',          # role assigned by admin at approval time
                status='pending',
                full_name=full_name,
                email=email,
            )
            db.session.add(new_user)
            db.session.flush()          # get new_user.id

            _audit('registered', new_user.id, actor_id=new_user.id)
            db.session.commit()

            flash('Registration submitted. An administrator will review your account shortly.', 'success')
            return redirect(url_for('auth.login'))

        except Exception:
            db.session.rollback()
            logger.exception("auth: registration failed")
            flash('A database error occurred. Please try again.', 'danger')

    return render_template('register.html')


# ── login ─────────────────────────────────────────────────────────────────────

@auth_bp.route('/login', methods=['GET', 'POST'])
# Password guessing: 5 tries a minute per client IP (Gunicorn runs one worker, utils/rate_limit.py).
@limiter.limit("5 per minute", methods=["POST"])
def login():
    if current_user.is_authenticated:
        dest = 'admin.admin_dashboard' if current_user.role == 'admin' else 'viewer.viewer_dashboard'
        return redirect(url_for(dest))

    if request.method == 'POST':
        username = request.form.get('username', '')
        password = request.form.get('password', '')

        user = User.query.filter_by(username=username).first()

        # An unknown name is checked against a dummy hash, so the answer takes as long as for a
        # real account and does not tell which names exist.
        password_ok = check_password_hash(user.password_hash if user else _NO_SUCH_USER_HASH, password)
        if not (user and password_ok):
            # The name typed is kept only as the account it matches: people type their password
            # into the wrong box, and the log must not hold it.
            _audit('login_failed', user.id if user else None,
                   detail=None if user else {'account': 'unknown'})
            db.session.commit()
            flash('Invalid username or password.', 'danger')
            return render_template('login.html')

        # Account status gate
        if user.status == 'pending':
            flash('Your account is pending administrator approval.', 'warning')
            return render_template('login.html')

        if user.status == 'disabled':
            _audit('login_failed', user.id, detail={'account': 'disabled'})
            db.session.commit()
            flash('Your account has been disabled. Contact your administrator.', 'danger')
            return render_template('login.html')

        # Demo mode: only admin and the designated demo user
        demo_mode, demo_user = _get_demo_settings()
        if demo_mode and user.role != 'admin' and user.username != demo_user:
            flash('Access is restricted during demo mode.', 'warning')
            return render_template('login.html')

        # License checks (skip for admin)
        if user.role != 'admin':
            from routes.registry import check_license_limit
            ok, msg = check_license_limit(current_app, 'expired')
            if not ok:
                flash(msg, 'danger')
                return render_template('login.html')

            ok, msg = check_license_limit(current_app, 'max_sessions')
            if not ok:
                flash(msg, 'warning')
                return render_template('login.html')

        login_user(user)
        session.permanent = True

        # Track session in DB
        _open_session(user)

        # Update last login
        user.last_login = datetime.now(timezone.utc).replace(tzinfo=None)

        _audit('login', user.id)
        db.session.commit()

        if user.must_change_password:
            return redirect(url_for('auth.profile_password'))

        if user.role == 'admin':
            return redirect(url_for('admin.admin_dashboard'))
        if user.role == 'tec':
            return redirect(url_for('hl7_orders.hl7_orders_page'))
        return redirect(url_for('viewer.viewer_dashboard'))

    return render_template('login.html')


# ── request password reset (self-service → admin action) ─────────────────────

@auth_bp.route('/user/request-password-reset', methods=['POST'])
@login_required
def request_password_reset():
    if current_user.role == 'admin':
        from flask import jsonify
        return jsonify({'status': 'error', 'message': 'Admins cannot request a reset this way.'}), 400
    current_user.password_reset_requested = True
    _audit('password_reset_requested', current_user.id)
    db.session.commit()
    from flask import jsonify
    return jsonify({'status': 'ok'})


# ── logout ────────────────────────────────────────────────────────────────────

@auth_bp.route('/logout', methods=['GET', 'POST'])
def logout():
    if current_user.is_authenticated:
        _audit('logout', current_user.id)
        _close_session()
        db.session.commit()
    logout_user()
    session.clear()
    return redirect(url_for('auth.login'))


# ── password change (self-service) ───────────────────────────────────────────

@auth_bp.route('/profile/password', methods=['GET', 'POST'])
@login_required
# The current password is asked for here: a borrowed session must not be able to guess it.
@limiter.limit("5 per minute", methods=["POST"])
def profile_password():
    if request.method == 'POST':
        current_pw  = request.form.get('current_password', '')
        new_pw      = request.form.get('new_password', '')
        confirm_pw  = request.form.get('confirm_password', '')

        if not check_password_hash(current_user.password_hash, current_pw):
            flash('Current password is incorrect.', 'danger')
            return render_template('profile_password.html')

        if new_pw != confirm_pw:
            flash('New passwords do not match.', 'danger')
            return render_template('profile_password.html')

        problem = password_problem(new_pw, current_user.username, current_user.password_hash)
        if problem:
            flash(problem, 'danger')
            return render_template('profile_password.html')

        current_user.password_hash = generate_password_hash(new_pw, method='pbkdf2:sha256')
        current_user.must_change_password = False
        _audit('password_changed', current_user.id)
        session.pop('sid', None)
        # Every session of the account ends, not only this one: a new password signs out
        # whoever was using the old one.
        active_sessions.query.filter_by(user_id=current_user.id).delete()
        db.session.commit()
        logout_user()
        session.clear()

        flash('Password updated. Please log in with your new password.', 'success')
        return redirect(url_for('auth.login'))

    return render_template('profile_password.html')
