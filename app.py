import sys
import os
import logging
import oracledb
from datetime import date, datetime, timedelta
from hl7_listener import start_mllp_listener
# 1. ORACLE ALIAS (Must be before other imports)
sys.modules["cx_Oracle"] = oracledb

from flask import (
    Flask, request, redirect, url_for,
    session as flask_session, jsonify, render_template, abort
)
from flask_login import (
    LoginManager, logout_user,
    current_user, login_required
)
from flask_wtf.csrf import CSRFProtect

from dotenv import load_dotenv
from sqlalchemy.sql import text
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
import pytz

# ---------------------------------------------------------
# LOAD ENV & PROJECT MODULES
# ---------------------------------------------------------
load_dotenv()

from utils.logger import setup_logging, get_logger
setup_logging()

from config import config as app_config

from db import (
    db,
    init_db,
    User,
    ReportTemplate,
    ReportDimension,
    ReportAccessControl,
    GoLiveDate,
)
from routes.registry import register_blueprints

# Ensure ETL_JOBS workers are importable from anywhere
_etl_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'ETL_JOBS')
if _etl_path not in sys.path:
    sys.path.insert(0, _etl_path)

logger = get_logger("APP")

# ---------------------------------------------------------
# EMPTY DB DETECTION
# ---------------------------------------------------------
CRITICAL_TABLES = [
    'etl_didb_studies',
    'etl_patient_view',
    'etl_orders',
    'etl_didb_raw_images',
    'etl_image_locations',
]

def is_db_empty():
    """
    Returns True if ANY of the critical ETL tables has zero rows.
    This covers a fresh environment or a partially failed previous sync.
    """
    # EXISTS, not COUNT(*) (2026-12-11): the count read every row of etl_didb_raw_images and
    # etl_image_locations, the largest tables, on every start: 110 s on LAUMC and growing nightly,
    # all of it before the app answered (update.sh "Waiting for app to respond"). One row is enough.
    try:
        for table in CRITICAL_TABLES:
            has_rows = db.session.execute(
                text(f"SELECT EXISTS (SELECT 1 FROM {table})")
            ).scalar()
            if not has_rows:
                logger.warning(f"[Startup Check] Table '{table}' is empty — triggering initial ETL.")
                return True
        return False
    except Exception as e:
        logger.error(f"[Startup Check] Could not check tables: {e}")
        return False


def trigger_initial_etl(app):
    """
    Runs the full ETL in a background thread with app context.
    Called once on startup if any critical table is empty.
    """
    import threading

    def _run():
        with app.app_context():
            try:
                from ETL_JOBS.etl_runner import execute_sync
                logger.info("🚀 [Startup ETL] Empty DB detected — starting initial sync ...")
                execute_sync(app)
                logger.info("✅ [Startup ETL] Initial sync complete.")
            except Exception as e:
                logger.error(f"❌ [Startup ETL] Failed: {e}", exc_info=True)

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    logger.info("🔄 [Startup ETL] ETL thread launched in background.")


# ---------------------------------------------------------
# CONTENT SECURITY POLICY (2026-12-17)
# ---------------------------------------------------------
# Scripts only from RAYD and the four CDNs the templates load from; data sent only back to RAYD, so
# an injected script has nowhere to send patient data. 'unsafe-inline' stays while the pages keep
# their scripts and on... handlers inline, 'unsafe-eval' for Tailwind and Alpine. A new CDN goes here
# or its script does not load (tests/test_security_controls.py reads the templates).
_CDNS = 'https://cdn.jsdelivr.net https://cdnjs.cloudflare.com https://unpkg.com https://code.jquery.com'
CONTENT_SECURITY_POLICY = '; '.join((
    "default-src 'self'",
    f"script-src 'self' 'unsafe-inline' 'unsafe-eval' {_CDNS}",
    f"style-src 'self' 'unsafe-inline' {_CDNS}",
    f"font-src 'self' data: {_CDNS}",
    "img-src 'self' data: blob:",
    "connect-src 'self' data: blob:",
    "worker-src 'self' blob:",
    "object-src 'none'",
    "base-uri 'self'",
    "form-action 'self'",
    "frame-ancestors 'none'",
))


# ---------------------------------------------------------
# CREATE APP
# ---------------------------------------------------------
def create_app():
    app = Flask(__name__)
    app.secret_key = os.environ.get("SECRET_KEY")
    if not app.secret_key:
        raise RuntimeError("SECRET_KEY environment variable is required")

    # Sits behind nginx which terminates TLS — trust the two X-Forwarded-* headers nginx itself
    # writes (nginx/conf.d/default.conf). Not -Host or -Prefix: nginx passes those on as the
    # browser sent them, so anyone could choose the address RAYD thinks it is on.
    from werkzeug.middleware.proxy_fix import ProxyFix
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=0, x_prefix=0)

    # --- LOAD FEATURE FLAGS FROM config.py ---
    app.config.from_object(app_config)

    # --- EXPOSE CONFIG TO ALL JINJA TEMPLATES ---
    from utils.version import version_info as _version_info
    @app.context_processor
    def inject_config():
        import json
        from sqlalchemy import text as _text
        theme     = getattr(current_user, 'ui_theme', 'dark') if current_user.is_authenticated else 'dark'
        favorites = json.loads(getattr(current_user, 'favorites', '[]') or '[]') if current_user.is_authenticated else []

        # Demo mode settings
        demo_mode = False
        demo_start = ''
        demo_end   = ''
        demo_user  = ''
        try:
            from db import db as _db
            rows = _db.session.execute(
                _text("SELECT key, value FROM settings WHERE key IN ('demo_mode','demo_start','demo_end','demo_user')")
            ).fetchall()
            d = {r[0]: r[1] for r in rows}
            demo_mode  = d.get('demo_mode', 'false').lower() == 'true'
            demo_start = d.get('demo_start', '')
            demo_end   = d.get('demo_end', '')
            demo_user  = d.get('demo_user', '')
        except Exception:
            pass

        # In demo mode override all feature flags to True
        cfg = app.config
        if demo_mode:
            cfg = dict(app.config)
            cfg['LIVE_FEED_ENABLED']       = True
            cfg['PATIENT_PORTAL_ENABLED']  = True

        oracle_configured = False
        try:
            from db import db as _db
            row = _db.session.execute(
                _text("SELECT 1 FROM db_params WHERE name ILIKE '%oracle%' LIMIT 1")
            ).fetchone()
            oracle_configured = row is not None
        except Exception:
            pass

        pending_approvals_count   = 0
        reset_requests_count      = 0
        from utils.roles import can as _can
        if current_user.is_authenticated and _can(current_user, 'users'):
            try:
                from routes.admin_controller import manageable_users
                mine = manageable_users(current_user)
                pending_approvals_count  = sum(1 for u in mine if u.status == 'pending')
                reset_requests_count     = sum(1 for u in mine if u.password_reset_requested)
            except Exception:
                pass

        return {
            "config":                   cfg,
            "ui_theme":                 theme,
            "user_favorites":           favorites,
            "demo_mode":                demo_mode,
            "demo_start":               demo_start,
            "demo_end":                 demo_end,
            "demo_user":                demo_user,
            "oracle_configured":        oracle_configured,
            "pending_approvals_count":  pending_approvals_count,
            "reset_requests_count":     reset_requests_count,
            "rayd_version":             _version_info(),
        }

    # --- TEMPLATE HELPERS: can('implementation'), role_label(...) (utils/roles.py) ---
    from utils.roles import init_app as _init_roles
    _init_roles(app)

    # --- JINJA FILTER: user_has_page ---
    from db import user_has_page as _user_has_page
    @app.template_filter('user_has_page')
    def jinja_user_has_page(user, page_key):
        # During demo mode, the designated demo user gets full access
        try:
            from sqlalchemy.sql import text as _t
            from db import db as _db
            rows = _db.session.execute(
                _t("SELECT key, value FROM settings WHERE key IN ('demo_mode','demo_user')")
            ).fetchall()
            d = {r[0]: r[1] for r in rows}
            if d.get('demo_mode', 'false').lower() == 'true':
                demo_u = d.get('demo_user', '')
                if demo_u and getattr(user, 'username', '') == demo_u:
                    return True
        except Exception:
            pass
        return _user_has_page(user, page_key)

    # --- DB CONFIG ---
    user     = os.environ.get('POSTGRES_USER',     'etl_user')
    password = os.environ.get('POSTGRES_PASSWORD', '')
    host     = os.environ.get('POSTGRES_HOST',     'localhost')
    port     = os.environ.get('POSTGRES_PORT',     '5432')
    dbname   = os.environ.get('POSTGRES_DB',       'etl_db')

    app.config['SQLALCHEMY_DATABASE_URI'] = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}"
    app.config['SQLALCHEMY_TRACK_MODIFICATIONS'] = False
    # Default pool (size=5, overflow=10 => 15 max) was sized for one connection per
    # in-flight request. report_ai now fans out to 4 connections concurrently per
    # request (routes/report_ai.py's parallel section fetch) and gunicorn runs 4
    # threads (scripts/entrypoint.sh), so worst case is ~16 connections just from
    # that one route. Sized with headroom for that plus normal traffic.
    app.config['SQLALCHEMY_ENGINE_OPTIONS'] = {
        'pool_size': 10,
        'max_overflow': 15,
        'pool_pre_ping': True,
    }
    app.config['SEND_FILE_MAX_AGE_DEFAULT'] = 60  # browsers re-check static files every 60 s
    from utils.sessions import LIFETIME as _SESSION_LIFETIME
    app.config['PERMANENT_SESSION_LIFETIME'] = _SESSION_LIFETIME  # 7 days (operator, 2026-12-18)
    app.config['SESSION_COOKIE_HTTPONLY'] = True
    app.config['SESSION_COOKIE_SAMESITE'] = 'Lax'
    app.config['SESSION_COOKIE_SECURE'] = os.environ.get('SESSION_COOKIE_SECURE', 'true').lower() == 'true'
    app.config['WTF_CSRF_TIME_LIMIT'] = 3600  # 1-hour token validity
    app.config['WTF_CSRF_SSL_STRICT'] = False  # app runs behind nginx; flask sees plain HTTP
    csrf = CSRFProtect(app)

    from flask_wtf.csrf import CSRFError
    from flask import flash as _flash

    @app.errorhandler(CSRFError)
    def handle_csrf_error(e):
        _flash('Your session expired or the request was invalid. Please try again.', 'warning')
        return redirect(url_for('auth.login')), 302

    init_db(app)

    # --- BOOTSTRAP: ensure base tables exist before migrations run ---
    from sqlalchemy import text as _text
    with app.app_context():
        from db import db as _db
        try:
            _db.session.execute(_text("""
                CREATE TABLE IF NOT EXISTS hl7_oru_reports (
                    id               SERIAL PRIMARY KEY,
                    procedure_code   VARCHAR(100),
                    procedure_name   TEXT,
                    modality         VARCHAR(20),
                    physician_id     VARCHAR(100),
                    patient_id       VARCHAR(100),
                    accession_number VARCHAR(100),
                    report_text      TEXT,
                    impression_text  TEXT,
                    result_datetime  TIMESTAMP,
                    received_at      TIMESTAMP DEFAULT NOW()
                )
            """))
            _db.session.commit()
        except Exception:
            _db.session.rollback()

    # --- DB MIGRATIONS ---
    from db_migrations import run_migrations
    run_migrations(app)

    # --- RATE LIMITING (brute-force protection on /login) ---
    # Must be initialised before blueprints register their limited routes.
    from utils.rate_limit import limiter
    limiter.init_app(app)

    @app.errorhandler(429)
    def handle_rate_limit(e):
        # Show the login form with a clear message instead of a bare 429 page.
        _flash('Too many login attempts. Please wait a minute and try again.', 'danger')
        logger.warning(f"Rate limit hit: {request.remote_addr} on {request.path}")
        return render_template('login.html'), 429

    # --- LOGIN MANAGER ---
    login_manager = LoginManager()
    login_manager.login_view = 'auth.login'
    login_manager.init_app(app)

    @login_manager.user_loader
    def load_user(user_id):
        return db.session.get(User, int(user_id))

    # --- QUERY MONITOR ---
    from utils.query_monitor import init_query_monitor
    with app.app_context():
        init_query_monitor(app, db.engine)

    # --- RH ONLY (operator, 2026-11-05): web requests read the filtered views of migration 0145 ---
    from utils.rh_scope import install as install_rh_scope
    with app.app_context():
        install_rh_scope(db.engine)

    # --- ROUTES ---
    register_blueprints(app)

    # --- SECURITY HEADERS ---
    @app.after_request
    def add_security_headers(response):
        response.headers['X-Frame-Options'] = 'DENY'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Referrer-Policy'] = 'strict-origin-when-cross-origin'
        response.headers['Permissions-Policy'] = 'camera=(), microphone=(), geolocation=()'
        response.headers['Content-Security-Policy'] = CONTENT_SECURITY_POLICY
        from utils.audit import log_denied
        log_denied(response)
        return response

    # --- AUTH CHECKS ---
    _AUTH_PASSTHROUGH = frozenset({'auth.login', 'auth.logout', 'auth.register', 'auth.profile_password', 'static', 'health.health', 'health.readiness'})

    @app.before_request
    def check_auth():
        ep = request.endpoint or ''
        if request.path.startswith('/static/') or ep in _AUTH_PASSTHROUGH or ep.startswith('auth.'):
            return

        if not current_user.is_authenticated:
            return redirect(url_for('auth.login'))

        # Validate the session is still tracked in active_sessions
        from utils.sessions import session_is_live
        if not session_is_live(current_user.id, flask_session.get('sid')):
            # Ended by an administrator or a password change, or never opened by RAYD
            logout_user()
            flask_session.clear()
            from flask import flash as _flash
            _flash('Your session has ended. Please sign in again.', 'warning')
            return redirect(url_for('auth.login'))

        # Force password change wall
        if current_user.must_change_password and ep != 'auth.profile_password':
            return redirect(url_for('auth.profile_password'))

        # Sites (items 13f, 13a): an account holding no site RAYD can serve (RH, and SJH once
        # its database is set up) holds nothing here and is signed out.
        from utils.roles import can as _can
        from utils.site_db import default_site_id, selectable_site_ids
        if default_site_id() is not None and not selectable_site_ids(current_user):
            logout_user()
            flask_session.clear()
            from flask import flash as _flash
            _flash('Your account has no access to this site. Ask your administrator.', 'warning')
            return redirect(url_for('auth.login'))

        # License expiry — Super user and CHT can still sign in (they renew the licence)
        if not _can(current_user, 'implementation'):
            from routes.registry import check_license_limit
            ok, msg = check_license_limit(app, 'expired')
            if not ok:
                from flask import flash as _flash
                _flash(msg, 'danger')
                logout_user()
                return redirect(url_for('auth.login'))

    # --- ROOT REDIRECT ---
    @app.route('/')
    def index():
        if not current_user.is_authenticated:
            return redirect(url_for('auth.login'))
        return redirect(url_for('viewer.welcome'))

    # --- STARTUP SCHEMA: columns and tables create_app() adds after the migrations ---
    # A function, so a site's own database gets them too (utils/site_db.py, item 13a):
    # inside use_site(site_id) every db.session statement goes to that database.
    def _startup_schema():
        # Every transaction here first sets a short lock timeout (2026-11-20): these ALTER TABLE ... IF NOT
        # EXISTS statements are no-ops on a running install, but they still wait for the table's exclusive
        # lock. A query the previous container left running (a long report, killed mid-deploy, still
        # running in Postgres) held them, so the worker never finished starting and update.sh waited on
        # "Waiting for app to respond". Now a statement that cannot get its lock in 10 s fails, is logged
        # as before (each block catches its errors), and the app starts.
        # --- MIGRATE: add new columns / tables if missing ---
        with app.app_context():
            try:
                db.session.execute(text("SET LOCAL lock_timeout = '10s'"))
                db.session.execute(text(
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS ui_theme VARCHAR DEFAULT 'dark'"
                ))
                db.session.execute(text(
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS favorites TEXT DEFAULT '[]'"
                ))
                db.session.execute(text(
                    "ALTER TABLE aetitle_modality_map ADD COLUMN IF NOT EXISTS room_name VARCHAR(100)"
                ))
                db.session.execute(text(
                    "ALTER TABLE procedure_duration_map ADD COLUMN IF NOT EXISTS modality VARCHAR(20)"
                ))
                db.session.execute(text(
                    "ALTER TABLE procedure_duration_map ADD COLUMN IF NOT EXISTS clinical_rvu NUMERIC(10,2) DEFAULT 1.0"
                ))
                db.session.execute(text(
                    "ALTER TABLE procedure_duration_map ADD COLUMN IF NOT EXISTS technical_rvu NUMERIC(10,2) DEFAULT 1.0"
                ))
                db.session.execute(text("""
                    CREATE TABLE IF NOT EXISTS procedure_modality_conflicts (
                        id              SERIAL PRIMARY KEY,
                        procedure_code  VARCHAR UNIQUE,
                        modalities      TEXT,
                        sample_count    INTEGER,
                        detected_at     TIMESTAMP DEFAULT NOW()
                    )
                """))
                db.session.execute(text("""
                    CREATE TABLE IF NOT EXISTS procedure_fuzzy_candidates (
                        id              SERIAL PRIMARY KEY,
                        procedure_code  VARCHAR UNIQUE,
                        suggested_modality VARCHAR(20),
                        match_score     NUMERIC(4,3),
                        matched_via     VARCHAR(20),
                        detected_at     TIMESTAMP DEFAULT NOW()
                    )
                """))
                db.session.execute(text("""
                    CREATE TABLE IF NOT EXISTS procedure_canonical_groups (
                        id                 SERIAL PRIMARY KEY,
                        canonical_name     VARCHAR(300),
                        approved           BOOLEAN DEFAULT FALSE,
                        approved_by        VARCHAR(100),
                        approved_at        TIMESTAMP,
                        detected_at        TIMESTAMP DEFAULT NOW(),
                        source             VARCHAR(20) DEFAULT 'human',
                        cluster_confidence NUMERIC(4,3)
                    )
                """))
                db.session.execute(text(
                    "ALTER TABLE procedure_canonical_groups "
                    "ADD COLUMN IF NOT EXISTS source VARCHAR(20) DEFAULT 'human'"
                ))
                db.session.execute(text(
                    "ALTER TABLE procedure_canonical_groups "
                    "ADD COLUMN IF NOT EXISTS cluster_confidence NUMERIC(4,3)"
                ))
                db.session.execute(text("""
                    CREATE TABLE IF NOT EXISTS procedure_canonical_members (
                        procedure_code  VARCHAR PRIMARY KEY,
                        group_id        INTEGER REFERENCES procedure_canonical_groups(id) ON DELETE CASCADE,
                        similarity_score NUMERIC(4,3),
                        member_approved BOOLEAN DEFAULT NULL,
                        added_at        TIMESTAMP DEFAULT NOW()
                    )
                """))
                db.session.execute(text(
                    "ALTER TABLE procedure_canonical_members "
                    "ADD COLUMN IF NOT EXISTS member_approved BOOLEAN DEFAULT NULL"
                ))
                db.session.execute(text("""
                    CREATE TABLE IF NOT EXISTS procedure_duplicate_candidates (
                        id              SERIAL PRIMARY KEY,
                        code_a          VARCHAR,
                        code_b          VARCHAR,
                        code_similarity NUMERIC(4,3),
                        desc_similarity NUMERIC(4,3),
                        desc_a          TEXT,
                        desc_b          TEXT,
                        status          VARCHAR(10) DEFAULT 'pending',
                        group_id        INTEGER REFERENCES procedure_canonical_groups(id) ON DELETE SET NULL,
                        reviewed_at     TIMESTAMP,
                        detected_at     TIMESTAMP DEFAULT NOW(),
                        UNIQUE(code_a, code_b)
                    )
                """))
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                logger.warning(f"[Migration] columns: {e}")

        with app.app_context():
            try:
                db.session.execute(text("SET LOCAL lock_timeout = '10s'"))
                db.session.execute(text("""
                    CREATE TABLE IF NOT EXISTS hl7_oru_reports (
                        id               SERIAL PRIMARY KEY,
                        procedure_code   VARCHAR(100),
                        procedure_name   TEXT,
                        modality         VARCHAR(20),
                        physician_id     VARCHAR(100),
                        patient_id       VARCHAR(100),
                        accession_number VARCHAR(100),
                        report_text      TEXT,
                        impression_text  TEXT,
                        result_datetime  TIMESTAMP,
                        received_at      TIMESTAMP DEFAULT NOW()
                    )
                """))
                db.session.execute(text(
                    "ALTER TABLE hl7_oru_reports ADD COLUMN IF NOT EXISTS patient_id VARCHAR(100)"
                ))
                db.session.execute(text(
                    "ALTER TABLE hl7_oru_reports ADD COLUMN IF NOT EXISTS accession_number VARCHAR(100)"
                ))
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                logger.warning(f"[Migration] hl7_oru_reports: {e}")

        with app.app_context():
            try:
                db.session.execute(text("SET LOCAL lock_timeout = '10s'"))
                db.session.execute(text("""
                    CREATE TABLE IF NOT EXISTS ai_nlp_cache (
                        id              SERIAL PRIMARY KEY,
                        source_id       INTEGER NOT NULL REFERENCES hl7_oru_reports(id) ON DELETE CASCADE,
                        classification  VARCHAR(20),
                        keywords        JSONB,
                        cluster_id      INTEGER,
                        cluster_label   TEXT,
                        severity_score  NUMERIC(3,1),
                        processed_at    TIMESTAMP DEFAULT NOW(),
                        UNIQUE (source_id)
                    )
                """))
                db.session.execute(text(
                    "CREATE INDEX IF NOT EXISTS idx_nlp_classification ON ai_nlp_cache (classification)"
                ))
                db.session.execute(text(
                    "CREATE INDEX IF NOT EXISTS idx_nlp_cluster ON ai_nlp_cache (cluster_id)"
                ))
                db.session.execute(text(
                    "CREATE INDEX IF NOT EXISTS idx_oru_received ON hl7_oru_reports (received_at DESC)"
                ))
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                logger.warning(f"[Migration] ai_nlp_cache: {e}")

        # --- MIGRATION: hl7_scn_studies (real-time completed studies) ---
        with app.app_context():
            try:
                db.session.execute(text("SET LOCAL lock_timeout = '10s'"))
                db.session.execute(text("""
                    CREATE TABLE IF NOT EXISTS hl7_scn_studies (
                        id               SERIAL PRIMARY KEY,
                        accession_number VARCHAR(100),
                        patient_id       VARCHAR(100),
                        patient_name     TEXT,
                        procedure_code   VARCHAR(100),
                        procedure_text   TEXT,
                        modality         VARCHAR(20),
                        storing_ae       VARCHAR(100),
                        patient_class    VARCHAR(50),
                        study_datetime   TIMESTAMP,
                        order_status     VARCHAR(20) DEFAULT 'CM',
                        received_at      TIMESTAMP DEFAULT NOW(),
                        UNIQUE (accession_number)
                    )
                """))
                db.session.execute(text(
                    "ALTER TABLE hl7_scn_studies ADD COLUMN IF NOT EXISTS patient_class VARCHAR(50)"
                ))
                db.session.execute(text(
                    "CREATE INDEX IF NOT EXISTS idx_scn_study_dt ON hl7_scn_studies (study_datetime DESC)"
                ))
                db.session.execute(text(
                    "CREATE INDEX IF NOT EXISTS idx_scn_modality ON hl7_scn_studies (modality)"
                ))
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                logger.warning(f"[Migration] hl7_scn_studies: {e}")

        # --- MIGRATION: pacs_done_at on hl7_orders ---
        with app.app_context():
            try:
                db.session.execute(text("SET LOCAL lock_timeout = '10s'"))
                db.session.execute(text(
                    "ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS pacs_done_at TIMESTAMP"
                ))
                db.session.execute(text(
                    "CREATE INDEX IF NOT EXISTS idx_hl7_orders_pacs_done_at ON hl7_orders (pacs_done_at)"
                ))
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                logger.warning(f"[Migration] hl7_orders.pacs_done_at: {e}")

        # --- MIGRATION: patient_class + patient_location on hl7_orders ---
        with app.app_context():
            try:
                db.session.execute(text("SET LOCAL lock_timeout = '10s'"))
                db.session.execute(text(
                    "ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS patient_class VARCHAR(50)"
                ))
                db.session.execute(text(
                    "ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS patient_location VARCHAR(100)"
                ))
                db.session.execute(text(
                    "CREATE INDEX IF NOT EXISTS idx_hl7_orders_patient_class ON hl7_orders (patient_class)"
                ))
                db.session.execute(text(
                    "CREATE INDEX IF NOT EXISTS idx_hl7_orders_patient_location ON hl7_orders (patient_location)"
                ))
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                logger.warning(f"[Migration] hl7_orders.patient_class/location: {e}")

        # (patient_portal_users migration removed — portal module absent at LAUMC)

        # --- MIGRATION: encrypt db_params passwords ---
        with app.app_context():
            try:
                db.session.execute(text("SET LOCAL lock_timeout = '10s'"))
                from utils.crypto import encrypt, decrypt
                from cryptography.fernet import InvalidToken
                rows = db.session.execute(
                    text("SELECT id, password FROM db_params WHERE password IS NOT NULL AND password != ''")
                ).fetchall()
                for row_id, pwd in rows:
                    # Test if already encrypted by trying to decrypt
                    try:
                        from cryptography.fernet import Fernet
                        import base64, hashlib
                        secret = os.environ.get('SECRET_KEY', '')
                        key = base64.urlsafe_b64encode(hashlib.sha256(secret.encode()).digest())
                        Fernet(key).decrypt(pwd.encode())
                        # Already encrypted — skip
                    except Exception:
                        # Not encrypted — encrypt it now
                        db.session.execute(
                            text("UPDATE db_params SET password = :p WHERE id = :id"),
                            {"p": encrypt(pwd), "id": row_id}
                        )
                        logger.info(f"[Migration] Encrypted password for db_params id={row_id}")
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                logger.warning(f"[Migration] db_params encryption: {e}")

        # --- MIGRATION: permission_groups + user columns ---
        with app.app_context():
            try:
                db.session.execute(text("SET LOCAL lock_timeout = '10s'"))
                db.session.execute(text("""
                    CREATE TABLE IF NOT EXISTS permission_groups (
                        id          SERIAL PRIMARY KEY,
                        name        VARCHAR(100) UNIQUE NOT NULL,
                        description TEXT DEFAULT '',
                        permissions JSONB NOT NULL DEFAULT '{}',
                        created_at  TIMESTAMP DEFAULT NOW()
                    )
                """))
                db.session.execute(text(
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS group_id INTEGER REFERENCES permission_groups(id) ON DELETE SET NULL"
                ))
                db.session.execute(text(
                    "ALTER TABLE users ADD COLUMN IF NOT EXISTS permission_overrides JSONB DEFAULT '{}'"
                ))
                db.session.execute(text(
                    "CREATE INDEX IF NOT EXISTS idx_users_group_id ON users (group_id)"
                ))
                # Seed default groups if missing.
                # NOTE: the permissions JSON used to be embedded as a raw string literal
                # ('{"can_export":true,...}') inside the text() SQL. SQLAlchemy's text()
                # bind-param parser scans for ':identifier' anywhere in the string — including
                # inside JSON values like ":true" / ":false" — and tried to treat them as bind
                # parameters, failing every startup with "A value is required for bind
                # parameter 'true'" (the seed never actually ran). Passing the JSON as a real
                # bound parameter (CAST(:permissions AS jsonb)) avoids embedding a raw colon
                # anywhere near ':' in the SQL text, so nothing looks like a bind param.
                import json
                groups = [
                    ("Administrators", "Full system access", {
                        "can_export": True, "can_configure": True, "can_manage_users": True,
                        "can_view_finance": True, "can_use_ai": True, "can_view_etl": True,
                        "can_view_reports": ["*"],
                    }),
                    ("Radiologists", "Reading physicians", {
                        "can_export": True, "can_configure": False, "can_manage_users": False,
                        "can_view_finance": False, "can_use_ai": True, "can_view_etl": False,
                        "can_view_reports": ["*"],
                    }),
                    ("Technicians", "Imaging technicians", {
                        "can_export": False, "can_configure": False, "can_manage_users": False,
                        "can_view_finance": False, "can_use_ai": False, "can_view_etl": False,
                        "can_view_reports": ["*"],
                    }),
                    ("Finance", "Finance team", {
                        "can_export": True, "can_configure": False, "can_manage_users": False,
                        "can_view_finance": True, "can_use_ai": False, "can_view_etl": False,
                        "can_view_reports": ["*"],
                    }),
                ]
                for name, description, permissions in groups:
                    db.session.execute(text("""
                        INSERT INTO permission_groups (name, description, permissions)
                        VALUES (:name, :description, CAST(:permissions AS jsonb))
                        ON CONFLICT (name) DO NOTHING
                    """), {
                        "name": name,
                        "description": description,
                        "permissions": json.dumps(permissions),
                    })
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                logger.warning(f"[Migration] permission_groups: {e}")

    _startup_schema()

    # --- SITE DATABASES (item 13a): SJH in its own database when POSTGRES_DB_SJH is set ---
    from utils import site_db
    for _site_id in site_db.init_app(app).values():
        with site_db.use_site(_site_id):
            _startup_schema()


    # --- STARTUP: AUTO-TRIGGER ETL IF DB IS EMPTY ---
    # Skipped entirely in manual CLI mode ('python app.py -m') — the explicit MANUAL
    # TRIGGER block further down already runs execute_sync() deliberately, honouring
    # RAYD_ETL_PHASES / RAYD_ETL_INTERACTIVE. Without this guard, every `-m` invocation
    # made while any critical table was still empty (e.g. mid a multi-day phased
    # backfill, where etl_didb_raw_images stays empty until Phase 3 actually succeeds)
    # ALSO launched a second, unrequested background execute_sync() thread racing the
    # explicit one — doubling load on the Oracle PACS source and interleaving confusing
    # duplicate log lines for every phase command run in the meantime.
    manual_mode = len(sys.argv) > 1 and sys.argv[1] == '-m'

    with app.app_context():
        # Skip ETL entirely when demo mode is active (no Oracle available)
        demo_mode = False
        try:
            demo_row = db.session.execute(
                text("SELECT value FROM settings WHERE key = 'demo_mode'")
            ).fetchone()
            demo_mode = demo_row and demo_row[0].lower() == 'true'
        except Exception:
            pass

        # Also skip if no Oracle source is configured in db_params
        has_oracle = False
        try:
            ora_row = db.session.execute(
                text("SELECT 1 FROM db_params WHERE db_type ILIKE '%oracle%' LIMIT 1")
            ).fetchone()
            has_oracle = ora_row is not None
        except Exception:
            pass

        if manual_mode:
            logger.info("⏸  [Startup Check] Manual ETL invocation ('-m') — skipping auto-trigger, the explicit run below already covers this.")
        elif demo_mode:
            logger.info("⏸  [Startup Check] Demo mode — skipping ETL.")
        elif not has_oracle:
            logger.info("⏸  [Startup Check] No Oracle source configured — skipping ETL.")
        elif is_db_empty():
            trigger_initial_etl(app)
        else:
            logger.info("✅ [Startup Check] All critical tables have data — skipping initial ETL.")

    # --- SCHEDULER (5:00 AM AUTO-SYNC) ---
    scheduler = BackgroundScheduler(timezone=pytz.timezone("Asia/Beirut"))

    def scheduled_etl():
        with app.app_context():
            # Skip ETL when demo mode is active
            try:
                demo_row = db.session.execute(
                    text("SELECT value FROM settings WHERE key = 'demo_mode'")
                ).fetchone()
                if demo_row and demo_row[0].lower() == 'true':
                    logger.info("⏸  [Scheduled ETL] Skipped — demo mode is active.")
                    return
            except Exception:
                pass
            try:
                ora_row = db.session.execute(
                    text("SELECT 1 FROM db_params WHERE db_type ILIKE '%oracle%' LIMIT 1")
                ).fetchone()
                if not ora_row:
                    logger.info("⏸  [Scheduled ETL] Skipped — no Oracle source configured.")
                    return
            except Exception:
                pass
            from ETL_JOBS.etl_runner import execute_sync, run_sync_in_child
            logger.info(f"⏰ [5:00 AM] Scheduled ETL Start: {datetime.now()}")
            # No connection held open for the hours the sync can take.
            db.session.remove()
            code = run_sync_in_child(app.root_path)
            if code is None:
                logger.warning("⚠️  [Scheduled ETL] Could not start its own process — running it here instead.")
                execute_sync(app)
            elif code == 0:
                logger.info("✅ [Scheduled ETL] Finished in its own process.")
            else:
                logger.error(f"🛑 [Scheduled ETL] Its process ended with exit code {code} "
                             "(124: stopped after the time limit).")

    scheduler.add_job(
        func=scheduled_etl,
        trigger=CronTrigger(hour=5, minute=0),
        id='daily_etl_sync',
        name='Sync Data from Oracle',
        replace_existing=True
    )

    def scheduled_analytics():
        with app.app_context():
            try:
                from ETL_JOBS.daily_analytics import run as run_analytics
                from utils import site_db
                from utils.rh_scope import rh_scope
                logger.info(f"⏰ [5:30 AM] Daily analytics snapshot starting: {datetime.now()}")

                def one_site(site_id):
                    # The briefing is read by people: on the main database it counts RH only,
                    # like the reports; a site's own database holds only that site (item 13a).
                    if site_id is None or site_id == site_db.default_site_id():
                        with rh_scope():
                            run_analytics(engine=db.engine)
                    else:
                        run_analytics(engine=site_db.engine_for(site_id))
                site_db.run_per_site('daily analytics snapshot', one_site)
                logger.info("✅ [5:30 AM] Daily analytics snapshot complete.")
            except Exception as e:
                logger.error(f"🛑 [5:30 AM] Daily analytics failed: {e}", exc_info=True)

    scheduler.add_job(
        func=scheduled_analytics,
        trigger=CronTrigger(hour=5, minute=30),
        id='daily_analytics_snapshot',
        name='Daily Analytics Snapshot',
        replace_existing=True
    )

    def scheduled_forecasts(only_if_empty=False):
        # Report AI's forecasts (utils/forecasting.py, migration 0169): Prophet + a sequential
        # correction, every series of every site database, after the 05:00 ETL. People read
        # them, so the main database is read through the RH views (forecasting.run_for_site).
        with app.app_context():
            try:
                from utils import forecasting
                if only_if_empty and db.session.execute(
                        text("SELECT EXISTS (SELECT 1 FROM public.ai_forecast_run)")).scalar():
                    return
                db.session.remove()
                logger.info("⏰ [AI forecasts] training")
                forecasting.run_all_sites()
            except Exception as e:
                logger.error(f"🛑 [AI forecasts] failed: {e}", exc_info=True)

    scheduler.add_job(
        func=scheduled_forecasts,
        trigger=CronTrigger(hour=6, minute=30),
        id='ai_forecasts_nightly',
        name='Report AI forecasts (Prophet + sequential correction)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    # the first time (a new install, the deploy of migration 0169): a few minutes after start-up
    scheduler.add_job(
        func=scheduled_forecasts,
        kwargs={'only_if_empty': True},
        trigger='date',
        run_date=datetime.now(pytz.timezone("Asia/Beirut")) + timedelta(minutes=3),
        id='ai_forecasts_first',
        name='Report AI forecasts, first training',
        replace_existing=True,
    )

    def scheduled_adapter_etl():
        """Run all confirmed adapter mappings whose etl_schedule matches the current time."""
        with app.app_context():
            try:
                now_hhmm = datetime.now(pytz.timezone("Asia/Beirut")).strftime('%H:%M')
                rows = db.session.execute(text("""
                    SELECT id FROM adapter_mappings
                    WHERE status = 'confirmed'
                      AND etl_enabled = TRUE
                      AND etl_schedule = :hhmm
                """), {"hhmm": now_hhmm}).fetchall()

                if not rows:
                    return

                from ETL_JOBS.etl_adapter import run_one_mapping
                for (mapping_id,) in rows:
                    logger.info(f"⏰ [Adapter ETL] Running mapping {mapping_id} (scheduled {now_hhmm})")
                    try:
                        run_one_mapping(app, mapping_id)
                    except Exception as e:
                        logger.error(f"🛑 [Adapter ETL] Mapping {mapping_id} failed: {e}", exc_info=True)

            except Exception as e:
                logger.error(f"🛑 [Adapter ETL] Scheduler error: {e}", exc_info=True)

    # Runs every minute; each mapping's etl_schedule (HH:MM) is matched against current time
    scheduler.add_job(
        func=scheduled_adapter_etl,
        trigger='interval',
        minutes=1,
        id='adapter_etl_runner',
        name='Adapter ETL — per-mapping schedule',
        replace_existing=True
    )

    def scheduled_cd_surf_etl():
        with app.app_context():
            try:
                row = db.session.execute(text(
                    "SELECT 1 FROM db_params WHERE UPPER(owner) = 'CDSURF' LIMIT 1"
                )).fetchone()
                if not row:
                    return
                from ETL_JOBS.etl_cd_surf import run_cd_surf_etl
                logger.info(f"⏰ [CD Surf ETL] Starting: {datetime.now()}")
                n = run_cd_surf_etl(db.engine)
                logger.info(f"✅ [CD Surf ETL] Done — {n} records.")
            except Exception as e:
                logger.error(f"🛑 [CD Surf ETL] Failed: {e}", exc_info=True)

    scheduler.add_job(
        func=scheduled_cd_surf_etl,
        trigger='interval',
        hours=1,
        id='cd_surf_etl',
        name='CD Surf ETL — hourly sync',
        replace_existing=True
    )

    def purge_old_audit_logs():
        with app.app_context():
            from utils import site_db

            def one_site(_site_id):
                db.session.execute(text(
                    "DELETE FROM query_audit_log WHERE captured_at < NOW() - INTERVAL '10 days'"
                ))
                db.session.commit()
            # each site database keeps its own query log (item 13a)
            site_db.run_per_site('query_audit_log purge', one_site)

    scheduler.add_job(
        func=purge_old_audit_logs,
        trigger=CronTrigger(hour=3, minute=15),
        id='purge_query_audit_log',
        name='Purge query audit log > 10 days',
        replace_existing=True
    )

    def crn_dispatch_job():
        # Critical Result Notification: route new CRNs and escalate unacknowledged
        # ones (utils/crn_dispatch.py). A no-op while settings.crn_live_since is empty.
        with app.app_context():
            try:
                from utils.crn_dispatch import run_dispatch
                done = run_dispatch()
                if done.get('errors'):
                    logger.error(f"[CRN] dispatcher pass had errors: {done}")
            except Exception as e:
                logger.error(f"🛑 [CRN] dispatcher failed: {e}", exc_info=True)

    scheduler.add_job(
        func=crn_dispatch_job,
        trigger='interval',
        seconds=30,
        id='crn_dispatch',
        name='CRN dispatcher (every 30 s)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    def crn_contacts_ris_job():
        # LAUMC: fill CRN contacts from the RIS for every referring doctor seen on a
        # report or order (utils/crn_contacts_ris.py). Reads the RIS copy only and never
        # touches a hand-edited contact, so it runs whether CRN is on or off.
        with app.app_context():
            try:
                from utils.crn_contacts_ris import sync_all
                written = sync_all()
                db.session.commit()
                if written:
                    logger.info(f"[CRN] {written} contact(s) filled or refreshed from the RIS")
            except Exception as e:
                db.session.rollback()
                logger.error(f"🛑 [CRN] RIS contact sync failed: {e}", exc_info=True)

    scheduler.add_job(
        func=crn_contacts_ris_job,
        trigger='interval',
        minutes=15,
        id='crn_contacts_ris',
        name='CRN contacts from the RIS (every 15 min)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    def brayn_sweep_job():
        # BRAYN (observing only on LAUMC): stalled / unreported studies and per-sender
        # alerts. A no-op while settings.brayn_enabled is off (utils/brayn_shadow.py).
        from utils import brayn_shadow
        brayn_shadow.sweep(app)

    scheduler.add_job(
        func=brayn_sweep_job,
        trigger='interval',
        minutes=15,
        # First pass 2 minutes after a start, not 15: every deploy restarts the app, and on
        # 19 Nov three deploys in 40 minutes kept pushing the sweep back (item 17).
        next_run_time=datetime.now(pytz.timezone("Asia/Beirut")) + timedelta(minutes=2),
        id='brayn_sweep',
        name='BRAYN sweep (every 15 min)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    def worklist_email_job():
        # Scheduled email of saved Report Composer reports (utils/worklist_email.py). A
        # no-op until an admin has set the mail server. Same licence key as the composer.
        if not app.config.get('LICENSE', {}).get('custom_reports'):
            return
        with app.app_context():
            try:
                from utils import site_db
                from utils.worklist_email import run_due
                # each site database has its own schedules and its own mail server (item 13a)
                for site_id, sent in site_db.run_per_site('Report Composer emails',
                                                          lambda _s: run_due()).items():
                    if sent:
                        logger.info(f"[Report Composer] {sent} scheduled email(s) processed "
                                    f"({site_db.site_code(site_id) if site_id else 'main'})")
            except Exception as e:
                db.session.rollback()
                logger.error(f"🛑 [Report Composer] scheduled email pass failed: {e}", exc_info=True)

    scheduler.add_job(
        func=worklist_email_job,
        trigger='interval',
        minutes=1,
        id='worklist_email',
        name='Report Composer scheduled emails (every minute)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    def super_report_email_job():
        # The Super Report's scheduled emails (item 43, utils/super_report_email.py): the same
        # mail server and clock as Report Composer's, the Super Report's licence key, each site
        # database its own schedules. A no-op until an admin has set the mail server.
        if not app.config.get('LICENSE', {}).get('super_report'):
            return
        with app.app_context():
            try:
                from utils import site_db
                from utils.super_report_email import run_due as sr_run_due
                for site_id, sent in site_db.run_per_site('Super Report emails',
                                                          lambda _s: sr_run_due()).items():
                    if sent:
                        logger.info(f"[Super Report] {sent} scheduled email(s) processed "
                                    f"({site_db.site_code(site_id) if site_id else 'main'})")
            except Exception as e:
                db.session.rollback()
                logger.error(f"🛑 [Super Report] scheduled email pass failed: {e}", exc_info=True)

    scheduler.add_job(
        func=super_report_email_job,
        trigger='interval',
        minutes=1,
        id='super_report_email',
        name='Super Report scheduled emails (every minute)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    def sticky_notes_monthly_job():
        # The JCI urgent emergent report of the preceding month, kept and emailed once
        # (utils/sticky_notes_monthly.py). Hourly because the ETL it waits for has no fixed
        # end, and a no-op most of the time. People read it, so it counts RH only.
        with app.app_context():
            try:
                from utils import site_db
                from utils.rh_scope import rh_scope
                from utils.sticky_notes_monthly import run_due as run_sticky_monthly

                def one_site(site_id):
                    # RH only on the main database; a site's own database holds only that
                    # site, with its own recipients and mail server (item 13a)
                    if site_id is None or site_id == site_db.default_site_id():
                        with rh_scope():
                            return run_sticky_monthly()
                    return run_sticky_monthly()
                for site_id, done in site_db.run_per_site('Report 37 monthly', one_site).items():
                    if done:
                        logger.info(f"[Sticky Notes] monthly report: {done} "
                                    f"({site_db.site_code(site_id) if site_id else 'main'})")
            except Exception as e:
                db.session.rollback()
                logger.error(f"🛑 [Sticky Notes] monthly report failed: {e}", exc_info=True)

    scheduler.add_job(
        func=sticky_notes_monthly_job,
        trigger='interval',
        hours=1,
        id='sticky_notes_monthly',
        name='Sticky Notes monthly JCI report (hourly check)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    def shared_tables_job():
        # Procedure codes are shared by both sites (item 13e): the ETL changes them on the main
        # database, so each site database's copy is checked every 15 minutes and copied only
        # when it differs. The Mapping page's own changes are copied at once (shared_write).
        from utils import site_db
        if not site_db.has_site_databases():
            return
        with app.app_context():
            try:
                site_db.sync_shared_tables()
            except Exception as e:
                logger.error(f"🛑 [Sites] shared procedure tables not copied: {e}", exc_info=True)

    scheduler.add_job(
        func=shared_tables_job,
        trigger='interval',
        minutes=15,
        id='shared_tables_sync',
        name='Shared procedure codes to each site database (every 15 minutes)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    def health_alerts_job():
        # Support handover V4: the health checks (utils/system_health.py) every 15 minutes, an
        # email to the recipients of Administration > System status when one gets worse or is OK
        # again, and a daily check. Main database; off while no recipient is set.
        with app.app_context():
            try:
                from utils import health_alerts
                health_alerts.run()
            except Exception as e:
                db.session.rollback()
                logger.error(f"🛑 [Health] alert round failed: {e}", exc_info=True)

    scheduler.add_job(
        func=health_alerts_job,
        trigger='interval',
        minutes=15,
        id='health_alerts',
        name='Health checks and alert emails (every 15 minutes)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    # Only start scheduler and HL7 listener when running as server, not manual ETL
    # (manual_mode computed earlier — see STARTUP: AUTO-TRIGGER ETL IF DB IS EMPTY)
    if not manual_mode:
        scheduler.start()
        start_mllp_listener(app, host='0.0.0.0', port=6661)

    return app

# ---------------------------------------------------------
# EXECUTION
# ---------------------------------------------------------
if __name__ == '__main__':
    app = create_app()

    # MANUAL TRIGGER: python app.py -m
    if len(sys.argv) > 1 and sys.argv[1] == '-m':
        with app.app_context():
            try:
                from ETL_JOBS.etl_runner import execute_sync
                print("🚀 Manual ETL Trigger Detected...")
                execute_sync(app)
                print("✅ Manual Sync Finished.")
            except Exception as e:
                print(f"❌ Manual Sync Failed: {e}")
    else:
        app.run(host='0.0.0.0', port=8080, debug=False, use_reloader=False)
