"""
tests/conftest.py — CHN's test suite (security port from LAUMC, 2026-12-19).

    python -m pytest tests            (from the repo root, a Postgres reachable)

Everything runs against a REAL Postgres, in a throwaway database built as a fresh install builds
it: init-db/schema.sql, then the real create_app(), which applies every migration. Requests go
through the real app: real sign-in (/login), real session checks, real page gates.

The database is never etl_db: the session refuses to start if RAYD_TEST_DB names the configured
POSTGRES_DB, so a mistyped variable cannot wipe live data.

Connection:
    RAYD_TEST_ADMIN_URL   postgresql://user:pass@host:port/postgres  (a superuser)
    else POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_HOST / POSTGRES_PORT
    RAYD_PSQL             the psql that loads schema.sql (default: psql on PATH)
    RAYD_TEST_KEEP_DB=1   keep the database afterwards

oracledb is stubbed when not installed: db.py imports it, no test touches Oracle. create_app() is
run as `app.py -m` would run it, so it starts neither the scheduler nor the HL7 listener.
"""
import os
import shutil
import subprocess
import sys
import tempfile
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

TEST_DB = os.environ.get('RAYD_TEST_DB', 'rayd_pytest_chn')
TEST_SECRET_KEY = 'test-only-secret-key-not-used-anywhere-else'
PASSWORD = 'Test-pass-2026!'


def _admin_url():
    url = os.environ.get('RAYD_TEST_ADMIN_URL')
    if url:
        return url
    return 'postgresql://{u}:{p}@{h}:{port}/postgres'.format(
        u=os.environ.get('POSTGRES_USER', 'etl_user'), p=os.environ.get('POSTGRES_PASSWORD', 'etl_pass'),
        h=os.environ.get('POSTGRES_HOST', 'localhost'), port=os.environ.get('POSTGRES_PORT', '5432'))


def _load_schema(url):
    """init-db/schema.sql with psql, as docker-entrypoint does. Its pg_dump header empties the
    search_path, which breaks the unqualified statements at its tail: set back to public here."""
    psql = os.environ.get('RAYD_PSQL') or shutil.which('psql')
    if not psql:
        pytest.exit('no psql to load init-db/schema.sql: put it on PATH or set RAYD_PSQL')
    with open(os.path.join(ROOT, 'init-db', 'schema.sql'), encoding='utf8') as f:
        sql = f.read().replace("set_config('search_path', '', false)", "set_config('search_path', 'public', false)")
    with tempfile.NamedTemporaryFile('w', suffix='.sql', delete=False, encoding='utf8') as tmp:
        tmp.write(sql)
    try:
        subprocess.run([psql, '-X', '-q', '-f', tmp.name, url], stdin=subprocess.DEVNULL,
                       capture_output=True, timeout=300, check=False)
    finally:
        os.unlink(tmp.name)


@pytest.fixture(scope='session')
def app():
    if TEST_DB == os.environ.get('POSTGRES_DB', 'etl_db') or TEST_DB == 'etl_db':
        pytest.exit(f"refusing to run: RAYD_TEST_DB={TEST_DB!r} is the live database")
    import psycopg2
    admin = _admin_url()
    try:
        conn = psycopg2.connect(admin, connect_timeout=5)
    except Exception as exc:
        pytest.exit(f"no Postgres for the test suite at {admin}: {exc}")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(f'DROP DATABASE IF EXISTS "{TEST_DB}" WITH (FORCE)')
        cur.execute(f'CREATE DATABASE "{TEST_DB}"')
    conn.close()
    url = urlparse(admin)._replace(path='/' + TEST_DB)
    _load_schema(urlunparse(url))

    os.environ.update({
        'POSTGRES_USER': url.username or '', 'POSTGRES_PASSWORD': url.password or '',
        'POSTGRES_HOST': url.hostname or 'localhost', 'POSTGRES_PORT': str(url.port or 5432),
        'POSTGRES_DB': TEST_DB, 'SECRET_KEY': TEST_SECRET_KEY, 'SESSION_COOKIE_SECURE': 'false',
    })
    argv, sys.argv = sys.argv, ['app.py', '-m']       # no scheduler, no HL7 listener
    try:
        from app import create_app
        application = create_app()
    finally:
        sys.argv = argv
    from routes.registry import DEFAULT_LICENSE
    application.config.update(TESTING=True, WTF_CSRF_ENABLED=False,
                              LICENSE={**DEFAULT_LICENSE, 'expires': '', 'max_sessions': 0, 'export': True})
    # The suite signs in far more than 5 times a minute from one address: the limiter is off,
    # and test_security_review_port.py turns it on for the test that checks it.
    from utils.rate_limit import limiter
    limiter.enabled = False
    yield application

    if not os.environ.get('RAYD_TEST_KEEP_DB'):
        from db import db
        with application.app_context():
            db.engine.dispose()
        conn = psycopg2.connect(admin)
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(f'DROP DATABASE IF EXISTS "{TEST_DB}" WITH (FORCE)')
        conn.close()


@pytest.fixture
def ctx(app):
    with app.app_context():
        yield


def sql(statement, **params):
    """Run and commit one statement in the app's database (an app context must be active)."""
    from sqlalchemy import text
    from db import db
    result = db.session.execute(text(statement), params)
    db.session.commit()
    return result


@pytest.fixture
def people(app):
    """people(name, role, pages=None) -> user id. The account rt_<name> signs in with PASSWORD.
    pages: {page_key: True/False} rows in user_page_permissions; None leaves the role's defaults.
    Every account made here, and what it left behind, goes at the end of the test."""
    from werkzeug.security import generate_password_hash
    made = []
    hashed = generate_password_hash(PASSWORD, method='pbkdf2:sha256')

    def make(name, role, pages=None):
        with app.app_context():
            uid = sql("""INSERT INTO users (username, password_hash, role, status)
                         VALUES (:n, :h, :r, 'active') RETURNING id""",
                      n=f'rt_{name}', h=hashed, r=role).scalar()
            for key, on in (pages or {}).items():
                sql("INSERT INTO user_page_permissions (user_id, page_key, is_enabled) VALUES (:u, :k, :e)",
                    u=uid, k=key, e=on)
        made.append(uid)
        return uid
    yield make
    with app.app_context():
        for table in ('user_audit_log WHERE actor_user_id', 'user_audit_log WHERE target_user_id',
                      'active_sessions WHERE user_id', 'saved_reports WHERE owner_user_id',
                      'user_page_permissions WHERE user_id', 'report_access_control WHERE user_id',
                      'users WHERE id'):
            sql(f"DELETE FROM {table} = ANY(:u)", u=made)


def sign_in(app, uid):
    """A test client signed in as uid through /login, as a browser is."""
    from db import db, User
    with app.app_context():
        username = db.session.get(User, uid).username
    client = app.test_client()
    r = client.post('/login', data={'username': username, 'password': PASSWORD})
    assert r.status_code == 302 and '/login' not in r.headers['Location'], r.headers.get('Location')
    return client
