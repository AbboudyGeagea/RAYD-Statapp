"""
tests/test_rekey_secrets.py — scripts/rekey_secrets.py, which moves what RAYD keeps encrypted from
one SECRET_KEY to another (scripts/rotate_secret_key.sh, 2026-12-18).

Everything readable with the old key reads with the new one afterwards and with nothing else; a
plain setting and a token that read with neither key are left as they were; a second run changes
nothing; utils/crypto.py reads the result once the app runs on the new key.
"""
import importlib.util
import os
import re

import pytest
from sqlalchemy import text

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OLD, NEW, OTHER = 'old-shared-key', 'a-key-of-its-own', 'some-third-key'


@pytest.fixture
def rekey():
    spec = importlib.util.spec_from_file_location('rekey_secrets', os.path.join(ROOT, 'scripts', 'rekey_secrets.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def conn(app):
    """A DB-API connection, as the script opens; everything rolled back."""
    from db import db
    with app.app_context():
        raw = db.engine.raw_connection()
        try:
            yield raw
        finally:
            raw.rollback()
            raw.close()


def _put(conn, rekey):
    old, other = rekey.fernet(OLD), rekey.fernet(OTHER)
    cur = conn.cursor()
    cur.execute("""INSERT INTO db_params (id, name, db_role, db_type, password) VALUES
                   (98801, 'rk_pacs', 'source', 'oracle', %s), (98802, 'rk_plain', 'source', 'oracle', 'typed')""",
                (old.encrypt(b'pacs-pass').decode(),))
    cur.execute("""INSERT INTO settings (key, value) VALUES ('rk_smtp_password', %s), ('rk_plain', 'gAAAAA-like? no'),
                   ('rk_broken', %s), ('rk_number', '15')""",
                (old.encrypt(b'mail-pass').decode(), other.encrypt(b'x').decode()))


def _value(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchone()[0]


def test_everything_under_the_old_key_moves_to_the_new_one(conn, rekey, monkeypatch):
    _put(conn, rekey)
    before = rekey.survey(conn, OLD, NEW)
    assert before['db_params']['current'] >= 1 and before['db_params']['plain'] >= 1
    assert before['settings']['unreadable'] >= 1

    done = rekey.rekey(conn, OLD, NEW)
    assert done['db_params'] >= 1 and done['settings'] >= 1

    new = rekey.fernet(NEW)
    pacs = _value(conn, "SELECT password FROM db_params WHERE id = 98801")
    assert new.decrypt(pacs.encode()) == b'pacs-pass'
    assert rekey._read(rekey.fernet(OLD), pacs) is None
    assert new.decrypt(_value(conn, "SELECT value FROM settings WHERE key = 'rk_smtp_password'").encode()) == b'mail-pass'
    # left alone: a password stored plain, a plain setting, a token of some other key
    assert _value(conn, "SELECT password FROM db_params WHERE id = 98802") == 'typed'
    assert _value(conn, "SELECT value FROM settings WHERE key = 'rk_number'") == '15'
    assert rekey._read(rekey.fernet(OTHER), _value(conn, "SELECT value FROM settings WHERE key = 'rk_broken'")) == 'x'

    # a second run changes nothing; the app on the new key reads it
    assert sum(rekey.rekey(conn, OLD, NEW).values()) == 0
    after = rekey.survey(conn, NEW)
    assert after['settings']['unreadable'] == before['settings']['unreadable']
    monkeypatch.setenv('SECRET_KEY', NEW)
    from utils.crypto import decrypt
    assert decrypt(pacs) == 'pacs-pass'


def test_the_shell_script_writes_the_key_only_after_the_re_encryption():
    with open(os.path.join(ROOT, 'scripts', 'rotate_secret_key.sh'), encoding='utf8') as f:
        script = f.read()
    apply = script[script.index('# ── apply'):]
    assert apply.index('$COMPOSE stop rayd-app') < apply.index('rekey_stopped "$NEW"') < apply.index('sed -i')
    # the key never on a command line, never printed
    assert '-e NEW_SECRET_KEY rayd-app' in script
    assert not re.findall(r'(?:say|stop|echo) "[^"]*\$\{?(?:NEW|TARGET|CURRENT)\b', script)
