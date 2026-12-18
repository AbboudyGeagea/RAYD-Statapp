"""
scripts/rekey_secrets.py — re-encrypt what RAYD keeps encrypted, from one SECRET_KEY to another
(security, 2026-12-18: install.sh gave every site the same key).

Run by scripts/rotate_secret_key.sh inside the app's image, with the app STOPPED. Never switch the
key in .env before this has run: at startup app.py encrypts every db_params password it cannot
read, so the PACS password, still under the old key, would be encrypted a second time.

    python scripts/rekey_secrets.py check    # per database and table: how many values read with
                                             #   SECRET_KEY, with NEW_SECRET_KEY, with neither.
                                             #   Changes nothing.
    python scripts/rekey_secrets.py apply    # SECRET_KEY -> NEW_SECRET_KEY in every database, one
                                             #   transaction each, every value read back before
                                             #   the commit. Run twice, the second run changes
                                             #   nothing (values under the new key are left).
    python scripts/rekey_secrets.py verify   # after the switch: every value read before still
                                             #   reads with SECRET_KEY

What the key encrypts (utils/crypto.py): db_params.password (PACS, RIS and other connections),
settings values that are Fernet tokens (mail server password and OAuth secret, CRN gateway key,
CRN SMS password), crn_recipients.token_enc (CRN links already sent). Databases: POSTGRES_DB, and
POSTGRES_DB_SJH when set. Prints counts only, never a value. Writes no config_change_log row (its
triggers log only a person signed in to the web app).
"""
import base64
import hashlib
import os
import sys

from cryptography.fernet import Fernet

# (table, its key column, the encrypted column, only values that look like a Fernet token)
TARGETS = (
    ('db_params', 'id', 'password', False),
    ('settings', 'key', 'value', True),
    ('crn_recipients', 'id', 'token_enc', False),
)
TOKEN_PREFIX = 'gAAAAA'    # every Fernet token starts so (version byte 0x80 + timestamp)


def fernet(secret):
    """The Fernet utils/crypto.py derives from a SECRET_KEY."""
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(secret.encode()).digest()))


def _read(f, value):
    try:
        return f.decrypt(value.encode()).decode()
    except Exception:
        return None


def _rows(cur, table, key, col):
    cur.execute("SELECT to_regclass(%s)", (f'public.{table}',))
    if cur.fetchone()[0] is None:
        return None
    cur.execute(f"SELECT {key}, {col} FROM public.{table} WHERE {col} IS NOT NULL AND {col} <> ''")
    return cur.fetchall()


def survey(conn, old, new=None):
    """{table: {'current': n, 'new': n, 'unreadable': n, 'plain': n}}: values that read with the
    old key, with the new one, tokens that read with neither, and values that are no token."""
    f_old, f_new = fernet(old), (fernet(new) if new else None)
    out = {}
    cur = conn.cursor()
    for table, key, col, tokens_only in TARGETS:
        rows = _rows(cur, table, key, col)
        if rows is None:
            continue
        n = dict(current=0, new=0, unreadable=0, plain=0)
        for _, value in rows:
            if _read(f_old, value) is not None:
                n['current'] += 1
            elif f_new and _read(f_new, value) is not None:
                n['new'] += 1
            elif value.startswith(TOKEN_PREFIX):
                n['unreadable'] += 1
            elif not tokens_only:
                n['plain'] += 1
        out[table] = n
    return out


def rekey(conn, old, new):
    """Every value that reads with old, encrypted with new instead, in conn's transaction, each
    read back. {table: rows changed}. The caller commits."""
    f_old, f_new = fernet(old), fernet(new)
    done = {}
    cur = conn.cursor()
    for table, key, col, _ in TARGETS:
        rows = _rows(cur, table, key, col)
        if rows is None:
            continue
        done[table] = 0
        for row_key, value in rows:
            plain = _read(f_old, value)
            if plain is None:
                continue
            cur.execute(f"UPDATE public.{table} SET {col} = %s WHERE {key} = %s",
                        (f_new.encrypt(plain.encode()).decode(), row_key))
            cur.execute(f"SELECT {col} FROM public.{table} WHERE {key} = %s", (row_key,))
            if _read(f_new, cur.fetchone()[0]) != plain:
                raise RuntimeError(f'{table}: a value did not read back with the new key')
            done[table] += 1
    return done


def _databases():
    names = [os.environ['POSTGRES_DB']]
    if os.environ.get('POSTGRES_DB_SJH'):
        names.append(os.environ['POSTGRES_DB_SJH'])
    return names


def _connect(dbname):
    import psycopg2
    return psycopg2.connect(host=os.environ.get('POSTGRES_HOST', 'db'),
                            port=int(os.environ.get('POSTGRES_PORT', '5432')),
                            user=os.environ['POSTGRES_USER'], password=os.environ['POSTGRES_PASSWORD'],
                            dbname=dbname)


def _print(dbname, counts):
    for table, n in counts.items():
        print(f"  {dbname:<14} {table:<16} " + '  '.join(f"{k} {v}" for k, v in n.items()))


def main(mode):
    old = os.environ.get('SECRET_KEY', '')
    new = os.environ.get('NEW_SECRET_KEY', '')
    if not old:
        sys.exit('SECRET_KEY is not set')
    if mode == 'apply' and (not new or new == old):
        sys.exit('NEW_SECRET_KEY is not set, or is the current key')
    unreadable = 0
    for dbname in _databases():
        conn = _connect(dbname)
        try:
            if mode == 'apply':
                before = survey(conn, old, new)
                done = rekey(conn, old, new)
                conn.commit()
                for table, n in done.items():
                    print(f"  {dbname:<14} {table:<16} re-encrypted {n}"
                          f" (already under the new key {before[table]['new']})")
            else:
                counts = survey(conn, old, new or None)
                _print(dbname, counts)
                unreadable += sum(n['unreadable'] for n in counts.values())
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    if mode != 'apply':
        print(f"UNREADABLE {unreadable}")
    # tokens that read with no key were broken before (verify is told how many check found)
    if mode == 'verify' and unreadable > int(os.environ.get('EXPECT_UNREADABLE', '0')):
        sys.exit(f'{unreadable} value(s) do not read with SECRET_KEY')


if __name__ == '__main__':
    if len(sys.argv) != 2 or sys.argv[1] not in ('check', 'apply', 'verify'):
        sys.exit('usage: python scripts/rekey_secrets.py check|apply|verify')
    main(sys.argv[1])
