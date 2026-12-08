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
    try:
        for table in CRITICAL_TABLES:
            result = db.session.execute(
                text(f"SELECT COUNT(*) FROM {table}")
            ).scalar()
            if result == 0:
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
# CREATE APP
# ---------------------------------------------------------
def create_app():
    app = Flask(__name__)
    app.secret_key = os.environ.get("SECRET_KEY")
    if not app.secret_key:
        raise RuntimeError("SECRET_KEY environment variable is required")

    # Sits behind nginx which terminates TLS — trust one level of X-Forwarded-* headers
    from werkzeug.middleware.proxy_fix import ProxyFix
    app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)

    # --- LOAD FEATURE FLAGS FROM config.py ---
    app.config.from_object(app_config)

    # --- EXPOSE CONFIG TO ALL JINJA TEMPLATES ---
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
        if current_user.is_authenticated and current_user.role == 'admin':
            try:
                from db import User as _User
                pending_approvals_count  = _User.query.filter_by(status='pending').count()
                reset_requests_count     = _User.query.filter_by(password_reset_requested=True).count()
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
        }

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
    app.config['SEND_FILE_MAX_AGE_DEFAULT'] = 60  # browsers re-check static files every 60 s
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

    # --- ROUTES ---
    register_blueprints(app)

    # --- SECURITY HEADERS ---
    @app.after_request
    def add_security_headers(response):
        response.headers['X-Frame-Options'] = 'DENY'
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Referrer-Policy'] = 'strict-origin-when-cross-origin'
        response.headers['Permissions-Policy'] = 'camera=(), microphone=(), geolocation=()'
        return response

    # --- AUTH CHECKS ---
    _AUTH_PASSTHROUGH = frozenset({'auth.login', 'auth.logout', 'auth.register', 'auth.profile_password', 'static', 'health.health', 'health.readiness'})

    @app.before_request
    def check_auth():
        ep = request.endpoint or ''
        if request.path.startswith('/static/') or ep.startswith('portal.') or ep in _AUTH_PASSTHROUGH or ep.startswith('auth.'):
            return

        if not current_user.is_authenticated:
            return redirect(url_for('auth.login'))

        # Validate the session is still tracked in active_sessions
        sid = flask_session.get('sid')
        if sid:
            from db import active_sessions as ActiveSessions
            row = ActiveSessions.query.get(sid)
            if row is None:
                # Session was revoked by admin
                logout_user()
                flask_session.clear()
                from flask import flash as _flash
                _flash('Your session has been terminated by an administrator.', 'warning')
                return redirect(url_for('auth.login'))

        # Force password change wall
        if current_user.must_change_password and ep != 'auth.profile_password':
            return redirect(url_for('auth.profile_password'))

        # License expiry — admins can still log in to update the license
        if current_user.role != 'admin':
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
        if current_user.role == 'tec':
            return redirect(url_for('live_feed.live_page'))
        return redirect(url_for('viewer.welcome'))

    # --- MIGRATE: add new columns / tables if missing ---
    with app.app_context():
        try:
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
            db.session.execute(text("""
                CREATE TABLE IF NOT EXISTS hl7_scn_studies (
                    id               SERIAL PRIMARY KEY,
                    accession_number VARCHAR(100),
                    patient_id       VARCHAR(100),
                    patient_name     TEXT,
                    procedure_code   VARCHAR(100),
                    procedure_text   TEXT,
                    modality         VARCHAR(20),
                    original_storing_ae VARCHAR(100),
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

    # --- MIGRATION: workflow columns on hl7_orders (done_by/done_at/arrived_at/started_at) ---
    with app.app_context():
        try:
            for col_ddl in [
                "ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS done_at     TIMESTAMP",
                "ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS done_by     VARCHAR(100)",
                "ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS arrived_at  TIMESTAMP",
                "ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS arrived_by  VARCHAR(100)",
                "ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS started_at  TIMESTAMP",
                "ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS started_by  VARCHAR(100)",
                "CREATE INDEX IF NOT EXISTS idx_hl7_orders_done_at    ON hl7_orders (done_at)",
                "CREATE INDEX IF NOT EXISTS idx_hl7_orders_arrived_at ON hl7_orders (arrived_at)",
            ]:
                db.session.execute(text(col_ddl))
            db.session.commit()
        except Exception as e:
            db.session.rollback()
            logger.warning(f"[Migration] hl7_orders workflow columns: {e}")

    # --- MIGRATION: patient portal password_hash column ---
    with app.app_context():
        try:
            db.session.execute(text("""
                ALTER TABLE patient_portal_users
                ADD COLUMN IF NOT EXISTS password_hash VARCHAR(256)
            """))
            db.session.commit()
        except Exception as e:
            db.session.rollback()
            logger.warning(f"[Migration] patient_portal_users.password_hash: {e}")

    # --- MIGRATION: encrypt db_params passwords ---
    with app.app_context():
        try:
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
            # Seed default groups if missing
            # JSON passed as bind params to avoid SQLAlchemy misreading :true/:false as placeholders
            db.session.execute(text("""
                INSERT INTO permission_groups (name, description, permissions) VALUES
                ('Administrators',  'Full system access',    :p_admin),
                ('Radiologists',    'Reading physicians',    :p_rad),
                ('Technicians',     'Imaging technicians',   :p_tec),
                ('Finance',         'Finance team',          :p_fin)
                ON CONFLICT (name) DO NOTHING
            """), {
                'p_admin': '{"can_export":true,"can_configure":true,"can_manage_users":true,"can_view_finance":true,"can_use_ai":true,"can_view_etl":true,"can_view_reports":["*"]}',
                'p_rad':   '{"can_export":true,"can_configure":false,"can_manage_users":false,"can_view_finance":false,"can_use_ai":true,"can_view_etl":false,"can_view_reports":["*"]}',
                'p_tec':   '{"can_export":false,"can_configure":false,"can_manage_users":false,"can_view_finance":false,"can_use_ai":false,"can_view_etl":false,"can_view_reports":["*"]}',
                'p_fin':   '{"can_export":true,"can_configure":false,"can_manage_users":false,"can_view_finance":true,"can_use_ai":false,"can_view_etl":false,"can_view_reports":["*"]}',
            })
            db.session.commit()
        except Exception as e:
            db.session.rollback()
            logger.warning(f"[Migration] permission_groups: {e}")

    # --- STARTUP: AUTO-TRIGGER ETL IF DB IS EMPTY ---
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

        logger.info("⏸  [Startup Check] Auto-ETL disabled — trigger manually: python app.py -m")

    # --- SCHEDULER (5:00 AM AUTO-SYNC) ---
    scheduler = BackgroundScheduler(timezone=pytz.timezone(app_config.TZ))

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
            from ETL_JOBS.etl_runner import execute_sync
            logger.info(f"⏰ [ETL] Scheduled ETL Start: {datetime.now()}")
            execute_sync(app)

    # Nightly, at settings.etl_run_time (default 21:00 local), and never at boot:
    # the 5-hour interval with a run 5 minutes after every restart put a full
    # sync on the PACS in clinic hours (Farah, 2026-12-06). History is loaded by
    # the Backfill step, a few windows per night (ETL_JOBS/etl_backfill.py).
    _run_h, _run_m = 21, 0
    try:
        with app.app_context():
            _rt = db.session.execute(
                text("SELECT value FROM settings WHERE key = 'etl_run_time'")
            ).scalar()
        if _rt:
            _run_h, _run_m = (int(x) for x in str(_rt).strip().split(':'))
    except Exception as _e:
        logger.warning(f"[Scheduler] etl_run_time unreadable, using 21:00: {_e}")
    scheduler.add_job(
        func=scheduled_etl,
        trigger=CronTrigger(hour=_run_h, minute=_run_m, timezone=scheduler.timezone),
        id='daily_etl_sync',
        name='Nightly sync from Oracle',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=1800,
    )
    logger.info(f"⏰ [Scheduler] Nightly ETL at {_run_h:02d}:{_run_m:02d} ({app_config.TZ})")

    # Follow settings.etl_run_time without a restart: the backfill moves it (e.g.
    # 01:00 -> 05:00) once history is complete, and an admin may change it.
    _etl_time = {'hm': (_run_h, _run_m)}

    def _watch_etl_schedule():
        try:
            with app.app_context():
                rt = db.session.execute(
                    text("SELECT value FROM settings WHERE key = 'etl_run_time'")
                ).scalar()
                db.session.remove()
            if not rt:
                return
            hm = tuple(int(x) for x in str(rt).strip().split(':'))
            if hm != _etl_time['hm'] and 0 <= hm[0] < 24 and 0 <= hm[1] < 60:
                scheduler.reschedule_job('daily_etl_sync', trigger=CronTrigger(hour=hm[0], minute=hm[1], timezone=scheduler.timezone))
                logger.info(f"⏰ [Scheduler] Nightly ETL moved from "
                            f"{_etl_time['hm'][0]:02d}:{_etl_time['hm'][1]:02d} to {hm[0]:02d}:{hm[1]:02d}")
                _etl_time['hm'] = hm
        except Exception as e:
            logger.warning(f"[Scheduler] etl_run_time check failed: {e}")

    scheduler.add_job(
        func=_watch_etl_schedule,
        trigger=IntervalTrigger(minutes=10),
        id='etl_schedule_watch',
        name='Follow settings.etl_run_time',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )

    def scheduled_analytics():
        with app.app_context():
            try:
                from ETL_JOBS.daily_analytics import run as run_analytics
                logger.info(f"⏰ [5:30 AM] Daily analytics snapshot starting: {datetime.now()}")
                run_analytics(engine=db.engine)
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

    def scheduled_adapter_etl():
        """Run all confirmed adapter mappings whose etl_schedule matches the current time."""
        with app.app_context():
            try:
                now_hhmm = datetime.now(pytz.timezone(app_config.TZ)).strftime('%H:%M')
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
            try:
                db.session.execute(text(
                    "DELETE FROM query_audit_log WHERE captured_at < NOW() - INTERVAL '10 days'"
                ))
                db.session.commit()
            except Exception as e:
                db.session.rollback()
                logger.error(f"[Purge] query_audit_log: {e}")

    scheduler.add_job(
        func=purge_old_audit_logs,
        trigger=CronTrigger(hour=3, minute=15),
        id='purge_query_audit_log',
        name='Purge query audit log > 10 days',
        replace_existing=True
    )

    def worklist_email_job():
        # Scheduled email of saved Report Composer reports (utils/worklist_email.py, ported from
        # LAUMC). A no-op until an admin has set the mail server. Same licence key as the composer.
        if not app.config.get('LICENSE', {}).get('custom_reports'):
            return
        with app.app_context():
            try:
                from utils.worklist_email import run_due
                sent = run_due()
                if sent:
                    logger.info(f"[Report Composer] {sent} scheduled email(s) processed")
            except Exception as e:
                db.session.rollback()
                logger.error(f"[Report Composer] scheduled email pass failed: {e}", exc_info=True)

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
        # The Super Report's scheduled emails (utils/super_report_email.py, ported from LAUMC):
        # the same mail server and clock as Report Composer's, the Super Report's licence key.
        # A no-op until an admin has set the mail server.
        if not app.config.get('LICENSE', {}).get('super_report'):
            return
        with app.app_context():
            try:
                from utils.super_report_email import run_due as sr_run_due
                sent = sr_run_due()
                if sent:
                    logger.info(f"[Super Report] {sent} scheduled email(s) processed")
            except Exception as e:
                db.session.rollback()
                logger.error(f"[Super Report] scheduled email pass failed: {e}", exc_info=True)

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

    def scheduled_forecasts(only_if_empty=False):
        # Report AI's forecasts (utils/forecasting.py, migration 0084): Prophet + a sequential
        # correction for the volume, each active device's minutes and the storage. Every morning
        # at 06:30, after the nightly ETL (etl_run_time, 01:00 / 05:00 once history is loaded)
        # and the 05:30 analytics refresh that fills summary_storage_daily. Only when Report AI
        # is licensed.
        if not app.config.get('LICENSE', {}).get('ai_report'):
            return
        with app.app_context():
            try:
                from utils import forecasting
                if only_if_empty and forecasting.has_forecasts():
                    return
                db.session.remove()
                logger.info("⏰ [AI forecasts] training")
                forecasting.run_all()
            except Exception as e:
                logger.error(f"🛑 [AI forecasts] failed: {e}", exc_info=True)

    scheduler.add_job(
        func=scheduled_forecasts,
        trigger=CronTrigger(hour=6, minute=30, timezone=scheduler.timezone),
        id='ai_forecasts_nightly',
        name='Report AI forecasts (Prophet + sequential correction)',
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    # the first time (a new install, the deploy of migration 0084): a few minutes after start-up
    scheduler.add_job(
        func=scheduled_forecasts,
        kwargs={'only_if_empty': True},
        trigger='date',
        run_date=datetime.now(scheduler.timezone) + timedelta(minutes=3),
        id='ai_forecasts_first',
        name='Report AI forecasts, first training',
        replace_existing=True,
    )

    # Only start scheduler and HL7 listener when running as server, not manual ETL
    manual_mode = len(sys.argv) > 1 and sys.argv[1] == '-m'
    if not manual_mode:
        scheduler.start()
        start_mllp_listener(app, host='0.0.0.0', port=6661)

    return app

# ---------------------------------------------------------
# EXECUTION
# ---------------------------------------------------------
if __name__ == '__main__':
    app = create_app()

    # MANUAL TRIGGER: python app.py -m [--backfill-now]
    #   --backfill-now: load history windows even outside the off-hours window
    if len(sys.argv) > 1 and sys.argv[1] == '-m':
        with app.app_context():
            try:
                from ETL_JOBS.etl_runner import execute_sync
                print("🚀 Manual ETL Trigger Detected...")
                execute_sync(app, force_backfill='--backfill-now' in sys.argv)
                print("✅ Manual Sync Finished.")
            except Exception as e:
                print(f"❌ Manual Sync Failed: {e}")


    else:
        app.run(host='0.0.0.0', port=8080, debug=False, use_reloader=False)
