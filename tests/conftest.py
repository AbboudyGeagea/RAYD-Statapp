"""
tests/conftest.py
────────────────────────────────────────────────────────────────
Shared fixtures for the LAUMC suite.

    python -m pytest tests            (from the repo root, a Postgres reachable)

EVERYTHING HERE RUNS AGAINST A REAL POSTGRES, in a throwaway database built from
init-db/schema.sql plus every migration, exactly as a fresh install does. The
listener is driven over a real socket (start_mllp_listener on a free port), because
on this branch the message handling lives inside the connection loop — the socket
IS the entry point, and testing anything below it would test something LAUMC never
runs.

Why this suite exists (2026-10-26): BRAYN and Report Composer are being brought
to LAUMC "without breaking anything". tests/test_listener_baseline.py pins down
what the listener does TODAY — the fill-only report upsert, orders, PACS
completions, ADT — so every later change is checked against it.

The database is never etl_db. The session refuses to start if RAYD_TEST_DB names
the configured POSTGRES_DB, so a mistyped variable cannot wipe live data.

Connection, in order of preference:
    RAYD_TEST_ADMIN_URL   postgresql://user:pass@host:port/postgres
    POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_HOST / POSTGRES_PORT
                          (defaults: etl_user / etl_pass / localhost / 5432)

oracledb is stubbed when it is not installed: db.py imports it at the top, but only
the Oracle ETL calls it, and no test here touches Oracle.
"""
import os
import re
import socket
import sys
import time
import types
from urllib.parse import urlparse, urlunparse

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TESTS = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT, TESTS):
    if p not in sys.path:
        sys.path.insert(0, p)

try:
    import oracledb  # noqa: F401
except ImportError:
    sys.modules['oracledb'] = types.ModuleType('oracledb')

TEST_DB = os.environ.get('RAYD_TEST_DB', 'rayd_pytest_laumc')
# SJH's own database (item 13a), made by utils/site_db.py as the app makes it
TEST_DB_SJH = TEST_DB + '_sjh'

# Data the listener (and anything built on it) writes. Cleared before every test.
# Missing tables are skipped, so the list can name tables later migrations add.
# DELETE in foreign-key order (children first), not TRUNCATE: much faster on
# Docker Desktop volumes.
DATA_TABLES = [
    'worklist_email_runs', 'worklist_email_schedules',
    # the Super Report's scheduled emails and chosen blocks (migrations 0183, 0184)
    'super_report_email_runs', 'super_report_email_schedules', 'super_report_layouts',
    'oru_label_checks', 'hl7_oru_analysis', 'ai_nlp_cache', 'crn_events', 'crn_notifications',
    'hl7_oru_reports', 'hl7_orders', 'hl7_scn_studies', 'order_status_log',
    'worklist_status_history',
    # what the Report Composer views read (migration 0136): the RIS and PACS detail,
    # before the PACS studies they point at (std_pps.study_db_uid)
    'std_pps_person_reference', 'std_worklist_scheduled', 'std_worklist_arrivals',
    'std_worklist_exam_done', 'std_worklist_cancellations', 'std_reports', 'std_site_pps_ext', 'std_pps',
    'std_patient_ids', 'std_patients_ris', 'std_resources_ris', 'std_pacs_user_groups',
    'std_procedure_priorities',
    'etl_didb_serieses', 'summary_storage_daily', 'fact_exam',
    'etl_didb_studies', 'etl_patient_view', 'etl_orders', 'etl_excluded_orders',
    # BRAYN (migration 0133), children of the archive first
    'brayn_findings', 'hl7_study_events', 'hl7_patients', 'hl7_message_archive',
    'brayn_study_state', 'brayn_interface_stats', 'brayn_unknown_values',
    # Report AI's stored forecasts (migration 0169)
    'ai_forecast_check', 'ai_forecast', 'ai_forecast_run',
    # who changed what (migration 0186)
    'config_change_log',
]

# Emptied with TRUNCATE before the DELETEs: crn_events rejects DELETE (an append-only
# trigger, migration 0129), and crn_notifications / crn_recipients point at each other.
TRUNCATE_TABLES = ['crn_events', 'crn_recipients', 'crn_notifications']

# Seeded configuration, snapshotted after migrations and restored before every test.
CONFIG_TABLES = [
    'settings', 'go_live_config', 'aetitle_modality_map',
    'brayn_rules', 'hl7_status_map', 'hl7_result_status_map', 'brayn_ladder_profile',
    'hl7_field_mappings', 'hl7_field_targets',
    # BRAYN's placeholder list (migration 0151), seeded with "Referring, Generic" and CSH
    'brayn_placeholders',
    # what the Live Department board reads for durations and opening minutes
    'procedure_duration_map', 'device_weekly_schedule', 'device_exceptions',
    # name merging the worklist views read
    'physician_alias_map',
    # Report AI's holiday calendar, seeded by migration 0169
    'ai_calendar',
    # the ORU findings vocabulary and its critical tick (migrations 0103, 0191)
    'oru_diagnosis_vocabulary',
]


def _admin_url():
    url = os.environ.get('RAYD_TEST_ADMIN_URL')
    if url:
        return url
    return 'postgresql://{u}:{p}@{h}:{port}/postgres'.format(
        u=os.environ.get('POSTGRES_USER', 'etl_user'),
        p=os.environ.get('POSTGRES_PASSWORD', 'etl_pass'),
        h=os.environ.get('POSTGRES_HOST', 'localhost'),
        port=os.environ.get('POSTGRES_PORT', '5432'))


def _with_db(url, dbname):
    return urlunparse(urlparse(url)._replace(path='/' + dbname))


def _load_schema(dsn):
    """init-db/schema.sql, as a fresh install loads it (db_bootstrap, shared with the app,
    which loads it into a site's own database the same way, item 13a)."""
    import db_bootstrap
    db_bootstrap.load_schema(dsn)


@pytest.fixture(scope='session')
def database_url():
    if TEST_DB == os.environ.get('POSTGRES_DB', 'etl_db'):
        pytest.exit(f"refusing to run: RAYD_TEST_DB={TEST_DB!r} is the live database")
    import psycopg2
    admin = _admin_url()
    try:
        conn = psycopg2.connect(admin, connect_timeout=5)
    except Exception as exc:
        pytest.exit(f"no Postgres for the test suite at {admin}: {exc}\n"
                    f"Start a Postgres or set RAYD_TEST_ADMIN_URL.")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(f'DROP DATABASE IF EXISTS "{TEST_DB}" WITH (FORCE)')
        cur.execute(f'DROP DATABASE IF EXISTS "{TEST_DB_SJH}" WITH (FORCE)')
        cur.execute(f'CREATE DATABASE "{TEST_DB}"')
    conn.close()
    url = _with_db(admin, TEST_DB)
    _load_schema(url)
    yield url
    if not os.environ.get('RAYD_TEST_KEEP_DB'):
        conn = psycopg2.connect(admin)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(f'DROP DATABASE IF EXISTS "{TEST_DB}" WITH (FORCE)')
            cur.execute(f'DROP DATABASE IF EXISTS "{TEST_DB_SJH}" WITH (FORCE)')
        conn.close()


class _AllFeatures(dict):
    """A licence where every feature is on and every report number is licensed."""
    def get(self, key, default=None):
        return list(range(1, 100)) if key == 'reports' else True

    def __getattr__(self, key):
        return True


class FakeUser:
    """Just enough of db.User for flask_login and user_has_page()."""
    is_active = True
    is_anonymous = False
    is_authenticated = True

    def __init__(self, role, uid=4242):
        self.role = role
        self.id = uid
        self.username = f'test-{role}'

    def get_id(self):
        return str(self.id)


@pytest.fixture(scope='session')
def app(database_url):
    from flask import Flask
    from flask_login import LoginManager
    from db import init_db
    from db_migrations import run_migrations

    flask_app = Flask('rayd_laumc_test', root_path=ROOT)
    flask_app.config.update(
        SQLALCHEMY_DATABASE_URI=database_url.replace('postgresql://', 'postgresql+psycopg2://', 1),
        SQLALCHEMY_TRACK_MODIFICATIONS=False,
        SQLALCHEMY_ENGINE_OPTIONS={'pool_pre_ping': True},
        TESTING=True, SECRET_KEY='rayd-test', WTF_CSRF_ENABLED=False,
    )
    init_db(flask_app)
    from flask_wtf.csrf import CSRFProtect
    CSRFProtect(flask_app)

    login = LoginManager(flask_app)

    @login.request_loader
    def _load(req):
        role = req.headers.get('X-Test-Role')
        if role:
            return FakeUser(role, int(req.headers.get('X-Test-Uid', 4242)))
        # A user id alone: a real row of users (what saved worklists point at).
        uid = req.headers.get('X-Test-Uid')
        if not uid:
            return None
        from db import db
        from sqlalchemy import text
        row = db.session.execute(text('SELECT id, role FROM users WHERE id = :id'),
                                 {'id': int(uid)}).first()
        return FakeUser(row[1], row[0]) if row else None

    # A test may hold an app context across requests (tests/test_worklists.py), and a
    # request reuses it, so Flask-Login's cached user would outlive its request.
    @flask_app.before_request
    def _forget_cached_user():
        from flask import g
        g.pop('_login_user', None)

    run_migrations(flask_app)
    # SJH in its own database (item 13a): created, loaded and migrated by utils/site_db.py,
    # as create_app() does when POSTGRES_DB_SJH is set. Requests read it only when SJH is
    # picked in the site switch, so every other test reads the main database as before.
    from sqlalchemy.engine import make_url
    from utils import site_db
    sjh_url = make_url(flask_app.config['SQLALCHEMY_DATABASE_URI']).set(database=TEST_DB_SJH)
    assert site_db.init_app(flask_app, {'SJH': sjh_url}), 'the SJH test database was not set up'

    # Full pages include the real _header/_sidebar, which link to every blueprint;
    # only those under test are registered, so other links render as '#'.
    flask_app.url_build_error_handlers.append(lambda error, endpoint, values: '#')
    flask_app.add_url_rule('/', 'index', lambda: '')
    from db import user_has_page as _uhp
    flask_app.add_template_filter(lambda user, key: _uhp(user, key), 'user_has_page')
    # can('implementation'), role_label(...) in templates, as create_app() wires them
    from utils.roles import init_app as _init_roles
    _init_roles(flask_app)

    @flask_app.context_processor
    def _shell_context():
        return {'license': _AllFeatures(), 'config': flask_app.config, 'ui_theme': 'dark',
                'user_favorites': [], 'demo_mode': False, 'demo_start': '', 'demo_end': '',
                'demo_user': '', 'pending_approvals_count': 0, 'reset_requests_count': 0}
    from routes.brayn_console import brayn_bp
    flask_app.register_blueprint(brayn_bp)
    from routes.live_feed import live_feed_bp
    from routes.department_board import department_board_bp
    from routes.worklists import worklists_bp
    from routes.report_22 import report_22_bp
    from routes.report_23 import report_23_bp
    flask_app.register_blueprint(live_feed_bp)
    flask_app.register_blueprint(department_board_bp)
    flask_app.register_blueprint(worklists_bp)
    flask_app.register_blueprint(report_22_bp)
    flask_app.register_blueprint(report_23_bp)
    from routes.report_37 import report_37_bp
    flask_app.register_blueprint(report_37_bp)
    from routes.email_server import email_server_bp
    flask_app.register_blueprint(email_server_bp)
    from routes.system_status import system_status_bp
    flask_app.register_blueprint(system_status_bp)
    # the site switch in the header (item 13a)
    from routes.site_controller import site_bp
    flask_app.register_blueprint(site_bp)
    # /api/filter-options: the values the report sidebars offer
    from routes.api_controller import api_bp
    flask_app.register_blueprint(api_bp)
    # the Mapping page's device edits
    from routes.mapping_controller import mapping_bp
    flask_app.register_blueprint(mapping_bp)
    # screens that name devices (RIS room names, item 4 of 2026-11-13)
    from routes.ai_alerts import ai_alerts_bp
    from routes.capacity_ladder import capacity_ladder_bp
    flask_app.register_blueprint(ai_alerts_bp)
    flask_app.register_blueprint(capacity_ladder_bp)
    # the report start date: set on the ETL Control Room, read by the Super Report too
    from routes.admin_controller import admin_bp
    from routes.super_report import super_report_bp
    flask_app.register_blueprint(admin_bp)
    flask_app.register_blueprint(super_report_bp)
    # the saved filter presets under the shared panel (Report 22 first, 2026-11-26)
    from routes.report_presets import report_presets_bp
    flask_app.register_blueprint(report_presets_bp)
    # the reports moved onto the shared left panel (_report_filter_panel.html)
    from routes.report_25 import report_25_bp
    from routes.report_34 import report_34_bp
    from routes.report_35 import report_35_bp
    from routes.report_36 import report_36_bp
    from routes.report_38 import report_38_bp
    for bp in (report_25_bp, report_34_bp, report_35_bp, report_36_bp, report_38_bp):
        flask_app.register_blueprint(bp)
    # Report 32, Radiologists Performance: the signature turnaround (items 14A, 14B)
    from routes.report_32 import report_32_bp
    flask_app.register_blueprint(report_32_bp)
    # Report 39, staff status (item 9)
    from routes.report_39 import report_39_bp
    flask_app.register_blueprint(report_39_bp)
    from routes.report_40 import report_40_bp
    flask_app.register_blueprint(report_40_bp)
    from routes.report_41 import report_41_bp
    flask_app.register_blueprint(report_41_bp)
    from routes.report_27 import report_27_bp
    flask_app.register_blueprint(report_27_bp)
    # HL7 Orders: reads the main database, keeps the header's hospital (2026-11-19)
    from routes.hl7_orders import hl7_orders_bp
    flask_app.register_blueprint(hl7_orders_bp)
    # the home page's daily briefing and Yesterday tab
    from routes.viewer_controller import viewer_bp
    flask_app.register_blueprint(viewer_bp, url_prefix='/viewer')
    # Report AI, the forecasts (migration 0169)
    from routes.report_ai import report_ai_bp
    flask_app.register_blueprint(report_ai_bp)
    # Report 29, storage audit (opens without a query since 19 Nov 2026)
    from routes.report_29 import report_29_bp
    flask_app.register_blueprint(report_29_bp)
    # the ORU page: its critical findings log and the vocabulary's critical tick (migration 0191)
    from routes.oru_analytics import oru_bp
    flask_app.register_blueprint(oru_bp)
    # the rest of what create_app() registers, so tests/test_access_sweep.py asks every route
    from routes.auth_controller import auth_bp
    from routes.crn_admin import crn_admin_bp
    from routes.db_manager import db_manager_bp
    from routes.docs import docs_bp
    from routes.etl_gear_route import etl_gear_bp
    from routes.financial_config import financial_config_bp
    from routes.financial_dashboard import financial_dashboard_bp
    from routes.groups_route import groups_bp
    from routes.health_bp import health_bp
    from routes.preferences import preferences_bp
    from routes.referring_intel import referring_intel_bp
    from routes.report_30 import report_30_bp
    from routes.report_33 import report_33_bp
    from routes.resource_monitor import resource_monitor_bp
    from routes.saved_reports import saved_reports_bp
    for bp in (auth_bp, crn_admin_bp, db_manager_bp, docs_bp, etl_gear_bp, financial_config_bp,
               financial_dashboard_bp, groups_bp, health_bp, preferences_bp, referring_intel_bp,
               report_30_bp, report_33_bp, resource_monitor_bp):
        flask_app.register_blueprint(bp)
    flask_app.register_blueprint(saved_reports_bp, url_prefix='/saved')

    from db import db
    from sqlalchemy import text
    with flask_app.app_context():
        # As create_app() does: every route under test reads the RH-only views of migration 0145.
        from utils.rh_scope import install as install_rh_scope
        install_rh_scope(db.engine)
        global _DATA, _CONFIG
        exists = lambda t: db.session.execute(text("SELECT to_regclass(:t) IS NOT NULL"),
                                              {'t': f'public.{t}'}).scalar()
        _TRUNCATE[:] = [t for t in TRUNCATE_TABLES if exists(t)]
        _DATA = [t for t in DATA_TABLES if exists(t) and t not in _TRUNCATE]
        _CONFIG = [t for t in CONFIG_TABLES if exists(t)]
        for t in _CONFIG:
            db.session.execute(text(f'DROP TABLE IF EXISTS _snap_{t}'))
            db.session.execute(text(f'CREATE TABLE _snap_{t} AS SELECT * FROM {t}'))
        db.session.commit()
    return flask_app


_DATA, _CONFIG, _TRUNCATE = [], [], []


def _reset_caches():
    import hl7_listener
    from utils import brayn, brayn_shadow, hl7_fieldmap, hl7_ingest
    for k in list(brayn._cache):
        brayn._cache[k] = (0.0, None)
    hl7_fieldmap.invalidate()
    hl7_fieldmap.invalidate_targets()
    hl7_ingest._PACS_APP.update({'at': 0.0, 'value': None})
    brayn_shadow.reset_switch()
    hl7_listener._fm_cache = None
    hl7_listener._fm_loaded_at = 0.0
    # report results and the sidebar dropdown values, cached for 5 minutes
    from routes import report_cache
    with report_cache._lock:
        report_cache._store.clear()


@pytest.fixture(autouse=True)
def clean(request, app):
    from db import db
    from sqlalchemy import text
    with app.app_context():
        if _TRUNCATE:
            db.session.execute(text(f'TRUNCATE {", ".join(_TRUNCATE)} CASCADE'))
        for t in _DATA:
            db.session.execute(text(f'DELETE FROM {t}'))
        for t in _CONFIG:
            db.session.execute(text(f'DELETE FROM {t}'))
            db.session.execute(text(f'INSERT INTO {t} SELECT * FROM _snap_{t}'))
        db.session.commit()
    _reset_caches()
    yield
    _reset_caches()


@pytest.fixture
def client(app):
    return app.test_client()


# ── access, as migration 0152 (item 13f) keeps it ─────────────────────────────

def grant_report(run, uid, report_id, enabled, role='user'):
    """A real account (report access points at users) granted RH, the site this database
    serves, and, unless enabled is None, its access to one report on RH. run(sql, **params)
    executes and commits. Roles: superuser, cht, administrator, user (utils/roles.py)."""
    run("""INSERT INTO users (id, username, password_hash, role) VALUES (:u, :n, 'x', :r)
           ON CONFLICT (id) DO NOTHING""", u=uid, n=f'acc-{uid}', r=role)
    run("""INSERT INTO user_sites (user_id, site_id) VALUES (:u, rayd_default_site_id())
           ON CONFLICT DO NOTHING""", u=uid)
    if enabled is not None:
        run("""INSERT INTO report_access_control (user_id, site_id, report_template_id, is_enabled)
               VALUES (:u, rayd_default_site_id(), :r, :e)
               ON CONFLICT (user_id, site_id, report_template_id) DO UPDATE SET is_enabled = EXCLUDED.is_enabled""",
            u=uid, r=report_id, e=enabled)


def as_before_0152(session):
    """Replaying a migration written before 0152: the old role names and the old key of
    report_access_control (one row per account and report), inside the caller's
    transaction, which must roll back afterwards."""
    from sqlalchemy import text
    session.execute(text("ALTER TABLE users DROP CONSTRAINT IF EXISTS users_role_check"))
    session.execute(text("CREATE UNIQUE INDEX _pre0152_rac ON report_access_control (user_id, report_template_id)"))


# ── the listener, over a real socket ──────────────────────────────────────────

def _free_port():
    s = socket.socket()
    s.bind(('127.0.0.1', 0))
    port = s.getsockname()[1]
    s.close()
    return port


_REAL_START_WORKER = []


@pytest.fixture(scope='session')
def mllp_port(app):
    """The real listener on a free port. BRAYN's background worker is NOT started
    with it: tests screen explicitly (Pipe.screen) so what they assert is not a race
    against a thread. The brayn_worker fixture runs the real worker on purpose."""
    from hl7_listener import start_mllp_listener
    from utils import brayn_shadow
    _REAL_START_WORKER.append(brayn_shadow.start_worker)
    brayn_shadow.start_worker = lambda app: None
    port = _free_port()
    start_mllp_listener(app, host='127.0.0.1', port=port)
    for _ in range(50):
        try:
            socket.create_connection(('127.0.0.1', port), timeout=0.2).close()
            return port
        except OSError:
            time.sleep(0.05)
    pytest.exit('the MLLP listener did not start')


@pytest.fixture
def brayn_worker(app, mllp_port):
    from utils import brayn_shadow
    # Earlier tests' messages left wake-ups queued: the worker would read the on/off
    # switch at once, and a read racing the test's pipe.brayn() caches "off" for 30 s.
    while not brayn_shadow._wake.empty():
        brayn_shadow._wake.get_nowait()
    thread = _REAL_START_WORKER[0](app)
    yield thread
    brayn_shadow.stop_worker()


class Pipe:
    """Sends messages through the real listener and reads back what landed."""

    def __init__(self, app, port):
        self.app, self.port = app, port

    def send(self, raw):
        """Send one framed message; return the ACK code (AA / AE).

        Returns only once the listener has finished with the connection: what it
        does after the ACK (BRAYN's archive) is done by the time a test looks."""
        import hl7kit as k
        with socket.create_connection(('127.0.0.1', self.port), timeout=10) as s:
            s.sendall(k.frame(raw))
            buf = b''
            while k.EB not in buf:
                chunk = s.recv(4096)
                if not chunk:
                    break
                buf += chunk
            s.shutdown(socket.SHUT_WR)
            while s.recv(4096):
                pass
        ack = buf.decode('utf-8', 'replace')
        m = re.search(r'MSA\|([A-Z]{2})', ack)
        return m.group(1) if m else None

    def brayn(self, on=True):
        """Switch BRAYN on (or off), effective for the next message."""
        self.exec("INSERT INTO settings (key, value) VALUES ('brayn_enabled', :v) "
                  "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                  v='true' if on else 'false')
        _reset_caches()

    def screen(self):
        """Run BRAYN's worker pass once, here, instead of waiting for the thread."""
        from utils import brayn_shadow
        return brayn_shadow.process_pending(self.app)

    def _run(self, sql, params, fetch):
        from db import db
        from sqlalchemy import text
        with self.app.app_context():
            res = db.session.execute(text(sql), params)
            out = [dict(r) for r in res.mappings().all()] if fetch else None
            db.session.commit()
            return out

    def exec(self, sql, **params):
        self._run(sql, params, False)

    def q(self, sql, **params):
        return self._run(sql, params, True)

    def one(self, sql, **params):
        rows = self.q(sql, **params)
        return rows[0] if rows else None

    def scalar(self, sql, **params):
        row = self.one(sql, **params)
        return next(iter(row.values())) if row else None

    def count(self, table, where='TRUE', **params):
        return self.scalar(f'SELECT COUNT(*) FROM {table} WHERE {where}', **params)


@pytest.fixture
def pipe(app, mllp_port):
    return Pipe(app, mllp_port)
