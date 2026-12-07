"""
utils/system_health.py — is RAYD healthy? One list of checks for the System status page, the alert
emails (utils/health_alerts.py) and /readiness. Support handover V1 (docs/LAUMC_NEXT_SESSION.md).

scripts/healthcheck.sh asks the same questions from the server, where it can also see the
containers; the app cannot, so here the containers are judged by what they leave behind (the NLP
worker by its backlog, the proxy by the certificate it serves, this app by answering at all).

Each check: key, label, level ('ok' | 'warn' | 'fail' | 'info'), detail (what was found) and
fix (what to do, in words for the support staff). Limits come from the same .env keys as the
script (the container reads .env): RAYD_HC_ORU_WARN_H ... RAYD_HC_CERT_FAIL_DAYS.
Never raises: a check that cannot run says so as a warning.
"""
import datetime as dt
import logging
import os
import shutil
import socket
import ssl

from sqlalchemy import text

logger = logging.getLogger("SYSTEM_HEALTH")

LEVELS = ('ok', 'info', 'warn', 'fail')
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG_ROOT = os.environ.get('RAYD_LOG_DIR', '/opt/rayd/logs')

DEFAULTS = {
    'RAYD_HC_ORU_WARN_H': 12, 'RAYD_HC_ORU_FAIL_H': 36,
    'RAYD_HC_ORM_WARN_H': 24, 'RAYD_HC_ORM_FAIL_H': 72,
    'RAYD_HC_ETL_MAX_H': 26,
    'RAYD_HC_DISK_WARN_PCT': 85, 'RAYD_HC_DISK_FAIL_PCT': 95,
    'RAYD_HC_CERT_WARN_DAYS': 30, 'RAYD_HC_CERT_FAIL_DAYS': 7,
    'RAYD_HC_NLP_BACKLOG': 100,
}


def limit(name):
    try:
        return int(os.environ.get(name, '') or DEFAULTS[name])
    except ValueError:
        return DEFAULTS[name]


def _check(key, label, level, detail, fix=''):
    return {'key': key, 'label': label, 'level': level, 'detail': detail, 'fix': fix}


def _hours(ts, now):
    if ts is None:
        return None
    if ts.tzinfo is not None:
        ts = ts.astimezone().replace(tzinfo=None)
    return int((now - ts).total_seconds() // 3600)


def _ago(h):
    if h is None:
        return 'never'
    if h < 1:
        return 'less than an hour ago'
    if h < 48:
        return f'{h} h ago'
    return f'{h // 24} days ago'


def _engines():
    """[(label, engine)] for every RAYD database: the main one first."""
    from db import db
    from utils import site_db
    out = [('main', db.engine)]
    for sid in site_db.each_site_id():
        eng = site_db.engine_for(sid)
        if eng is not db.engine:
            out.append((site_db.site_code(sid) or str(sid), eng))
    return out


# ── the checks ────────────────────────────────────────────────────────────────

def check_databases(engines):
    out, sizes = [], []
    for label, eng in engines:
        try:
            with eng.connect() as c:
                sizes.append(f"{c.execute(text('SELECT current_database()')).scalar()} "
                             f"{c.execute(text('SELECT pg_size_pretty(pg_database_size(current_database()))')).scalar()}")
        except Exception as e:
            out.append(_check(f'db_{label}', f'Database ({label})', 'fail', f'does not answer: {e.__class__.__name__}',
                              'The database container may be down: run scripts/healthcheck.sh on the server.'))
    if sizes:
        out.insert(0, _check('database', 'Databases', 'ok', 'answer: ' + ', '.join(sizes)))
    return out


def check_migrations(engines):
    folder = os.path.join(ROOT, 'migrations')
    try:
        in_code = {f for f in os.listdir(folder) if f[:1].isdigit() and f.endswith('.sql')}
    except OSError:
        return []
    missing = {}
    for label, eng in engines:
        try:
            with eng.connect() as c:
                applied = {r[0] for r in c.execute(text('SELECT name FROM schema_migrations'))}
            m = sorted(in_code - applied)
            if m:
                missing[label] = m
        except Exception:
            continue
    if not missing:
        return [_check('migrations', 'Database updates', 'ok', 'all applied')]
    detail = '; '.join(f"{k}: {len(v)} not applied ({', '.join(v[:2])}{'…' if len(v) > 2 else ''})"
                       for k, v in missing.items())
    return [_check('migrations', 'Database updates', 'warn', detail,
                   'The app applies them when it starts. Restart it (sudo docker restart rayd_service) '
                   'and read its log; if one fails, call CHT.')]


def check_import(main, now):
    out = []
    max_h = limit('RAYD_HC_ETL_MAX_H')
    with main.connect() as c:
        last_ok = c.execute(text("SELECT MAX(start_time) FROM etl_job_log "
                                 "WHERE job_name = 'STUDIES_ETL' AND status = 'SUCCESS'")).scalar()
        latest = c.execute(text("SELECT status, start_time FROM etl_job_log WHERE job_name = 'STUDIES_ETL' "
                                "ORDER BY start_time DESC LIMIT 1")).first()
        failed = [r[0] for r in c.execute(text(
            "SELECT DISTINCT job_name FROM etl_job_log WHERE status = 'FAILED' "
            "AND start_time > CAST(:now AS timestamp) - make_interval(hours => :h) ORDER BY 1"),
            {'h': max_h, 'now': now})]
        # start_time is hospital time written by Python, like `now`; the database's own clock
        # (UTC on the server) would shift both windows by two hours
        stuck = [r[0] for r in c.execute(text(
            "SELECT DISTINCT job_name FROM etl_job_log WHERE status = 'RUNNING' "
            "AND start_time < CAST(:now AS timestamp) - interval '4 hours' "
            "AND start_time > CAST(:now AS timestamp) - make_interval(hours => :h) ORDER BY 1"),
            {'h': max_h, 'now': now})]
    h = _hours(last_ok, now)
    fix = ('Open the ETL Control Room for the error. Usually the PACS or RIS server could not be '
           'reached: check with IT, then run the import again from the Control Room.')
    if h is None:
        out.append(_check('import', 'Nightly import', 'fail', 'no successful import of studies on record', fix))
    elif h >= max_h:
        tail = f" (latest run: {latest[0]} {latest[1]:%d/%m %H:%M})" if latest else ''
        out.append(_check('import', 'Nightly import', 'fail', f'last success {_ago(h)}{tail}', fix))
    else:
        out.append(_check('import', 'Nightly import', 'ok', f'studies imported {_ago(h)}'))
    if failed:
        out.append(_check('import_steps', 'Import steps that failed', 'warn', ', '.join(failed),
                          'The ETL Control Room shows each step\'s error. Reports using that data are a day behind.'))
    if stuck:
        out.append(_check('import_stuck', 'Import steps stuck', 'warn', 'running for over 4 h: ' + ', '.join(stuck),
                          'Usually a step that stopped without closing its line; the next night closes it. '
                          'If it repeats, call CHT with a support bundle.'))
    return out


def _grade_hours(key, label, h, warn, fail, fix):
    if h is None:
        return _check(key, label, 'warn', 'never received', fix)
    if h >= fail:
        return _check(key, label, 'fail', f'last one {_ago(h)}', fix)
    if h >= warn:
        return _check(key, label, 'warn', f'last one {_ago(h)}', fix)
    return _check(key, label, 'ok', f'last one {_ago(h)}')


def check_hl7(engines, now):
    main = engines[0][1]
    with main.connect() as c:
        oru = c.execute(text('SELECT MAX(received_at) FROM hl7_oru_reports')).scalar()
    orm = None
    for _label, eng in engines:
        try:
            with eng.connect() as c:
                t = c.execute(text('SELECT MAX(received_at) FROM hl7_orders')).scalar()
            if t is not None and (orm is None or t > orm):
                orm = t
        except Exception:
            continue
    listener = ('Is Mirth (on the PACS server) running and sending? Is RAYD\'s HL7 port 6661 open in '
                'the firewall (scripts/hl7_firewall.sh)? The listener\'s lines: sudo docker logs '
                'rayd_service | grep -i mllp')
    return [
        _grade_hours('hl7_oru', 'Radiology reports (HL7 ORU)', _hours(oru, now),
                     limit('RAYD_HC_ORU_WARN_H'), limit('RAYD_HC_ORU_FAIL_H'), listener),
        _grade_hours('hl7_orm', 'HIS orders (HL7 ORM)', _hours(orm, now),
                     limit('RAYD_HC_ORM_WARN_H'), limit('RAYD_HC_ORM_FAIL_H'),
                     'The HIS sends its orders through Mirth to the same port. ' + listener),
    ]


def check_nlp(main):
    with main.connect() as c:
        n = c.execute(text("""
            SELECT COUNT(*) FROM hl7_oru_reports r
             WHERE r.received_at BETWEEN now() - interval '7 days' AND now() - interval '1 hour'
               AND NOT EXISTS (SELECT 1 FROM hl7_oru_analysis a WHERE a.report_id = r.id)
        """)).scalar() or 0
    if n > limit('RAYD_HC_NLP_BACKLOG'):
        return [_check('nlp', 'Report analysis (NLP worker)', 'warn', f'{n} reports waiting over an hour',
                       'The NLP worker may be stopped: sudo docker logs rayd_nlp --tail 30, then '
                       'sudo docker restart rayd_nlp.')]
    return [_check('nlp', 'Report analysis (NLP worker)', 'ok', f'{n} reports waiting')]


def check_disk():
    path = LOG_ROOT if os.path.isdir(LOG_ROOT) else '/'
    try:
        u = shutil.disk_usage(path)
    except OSError:
        return []
    pct = round(u.used * 100 / u.total) if u.total else 0
    free = f'{u.free / 1024 ** 3:.0f} GB free'
    fix = ('Free space on the server: old backups in /opt/rayd/backups beyond what is kept, '
           'sudo docker image prune -f. Never delete the database folder.')
    if pct >= limit('RAYD_HC_DISK_FAIL_PCT'):
        return [_check('disk', 'Server disk', 'fail', f'{pct}% used, {free}', fix)]
    if pct >= limit('RAYD_HC_DISK_WARN_PCT'):
        return [_check('disk', 'Server disk', 'warn', f'{pct}% used, {free}', fix)]
    return [_check('disk', 'Server disk', 'ok', f'{pct}% used, {free}')]


def _cert_expiry(host, port):
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    with socket.create_connection((host, port), timeout=3) as s:
        with ctx.wrap_socket(s, server_hostname=host) as t:
            der = t.getpeercert(binary_form=True)
    from cryptography import x509
    cert = x509.load_der_x509_certificate(der)
    end = getattr(cert, 'not_valid_after_utc', None) or cert.not_valid_after.replace(tzinfo=dt.timezone.utc)
    return end


def check_certificate():
    host = os.environ.get('RAYD_HC_CERT_HOST', 'nginx')
    try:
        end = _cert_expiry(host, int(os.environ.get('RAYD_HC_CERT_PORT', '443')))
    except Exception as e:
        return [_check('certificate', 'HTTPS certificate', 'info', f'not checked from the app ({e.__class__.__name__})',
                       'scripts/healthcheck.sh checks it on the server.')]
    days = (end - dt.datetime.now(dt.timezone.utc)).days
    when = end.astimezone().strftime('%d/%m/%Y')
    fix = 'Renew it before it expires (scripts/regenerate_cert.sh, or the hospital IT\'s certificate).'
    if days <= limit('RAYD_HC_CERT_FAIL_DAYS'):
        return [_check('certificate', 'HTTPS certificate', 'fail', f'expires {when} ({days} days)', fix)]
    if days <= limit('RAYD_HC_CERT_WARN_DAYS'):
        return [_check('certificate', 'HTTPS certificate', 'warn', f'expires {when} ({days} days)', fix)]
    return [_check('certificate', 'HTTPS certificate', 'ok', f'valid until {when} ({days} days)')]


def _last_full_hours(folder, now):
    """Hours since the last complete backup (scripts/backup.sh LAST_FULL: weekly or full), or None
    when there is none yet (the first Sunday after the deploy)."""
    try:
        with open(os.path.join(folder, 'LAST_FULL'), encoding='utf-8') as f:
            return _hours(dt.datetime.strptime(f.readline().strip(), '%Y-%m-%d %H:%M:%S'), now)
    except (OSError, ValueError):
        return None


def check_backup(now):
    folder = os.path.join(LOG_ROOT, 'backup')
    try:
        with open(os.path.join(folder, 'LAST_OK'), encoding='utf-8') as f:
            last = dt.datetime.strptime(f.readline().strip(), '%Y-%m-%d %H:%M:%S')
    except (OSError, ValueError):
        return [_check('backup', 'Backup', 'fail', 'no backup on record',
                       'On the server: sudo bash /opt/rayd/scripts/backup.sh, then '
                       'sudo bash /opt/rayd/scripts/backup.sh install-cron (nightly at 02:00).')]
    try:
        with open(os.path.join(folder, 'LAST_STATUS'), encoding='utf-8') as f:
            status = f.read()
    except OSError:
        status = ''
    h = _hours(last, now)
    log = 'Its log: /opt/rayd/logs/backup/backup.log.'
    if h >= 50:
        return [_check('backup', 'Backup', 'fail', f'last good one {_ago(h)}',
                       'Run one now: sudo bash /opt/rayd/scripts/backup.sh. ' + log)]
    if h >= 26:
        return [_check('backup', 'Backup', 'warn', f'last good one {_ago(h)}',
                       'The nightly run did not happen: is /etc/cron.d/rayd-backup there? ' + log)]
    if 'FAILED' in status:
        return [_check('backup', 'Backup', 'warn', f'last good one {_ago(h)}, the latest attempt failed', log)]
    if 'COPY FAILED' in status:
        return [_check('backup', 'Backup', 'warn', f'{_ago(h)}, but the copy off the server failed',
                       'Is the backup share mounted (RAYD_BACKUP_COPY_TO in .env)? ' + log)]
    if 'WARNING' in status:
        return [_check('backup', 'Backup', 'warn', f'{_ago(h)}, ' + status.split('WARNING: ', 1)[-1].strip(),
                       'Free disk space (sudo bash /opt/rayd/scripts/backup.sh list; old dumps, '
                       'docker image prune -f), then run one: sudo bash /opt/rayd/scripts/backup.sh full. ' + log)]
    full_h = _last_full_hours(folder, now)
    if full_h is not None and full_h >= 8 * 24:
        return [_check('backup', 'Backup', 'warn', f'{_ago(h)}, but the last complete one is {_ago(full_h)}',
                       'The Sunday backup is the complete one: read its log, free disk space if it says so, '
                       'then: sudo bash /opt/rayd/scripts/backup.sh full. ' + log)]
    if 'not set' in status:
        return [_check('backup', 'Backup', 'warn', f'{_ago(h)}, kept on this server only',
                       'Set RAYD_BACKUP_COPY_TO in .env to the hospital\'s backup share, so a lost '
                       'server does not take the backups with it.')]
    return [_check('backup', 'Backup', 'ok', f'{_ago(h)}, copied off the server')]


def check_info(main):
    from utils.version import version_info
    out = [_check('version', 'RAYD version', 'info', version_info()['version'])]
    try:
        with main.connect() as c:
            on = c.execute(text("SELECT value FROM settings WHERE key = 'brayn_enabled'")).scalar()
        out.append(_check('brayn', 'BRAYN (HL7 screening)', 'info',
                          'switched on' if str(on).lower() == 'true' else 'switched off'))
    except Exception:
        pass
    return out


def run_checks(now=None):
    """Every check, worst first within the page order. Never raises."""
    now = now or dt.datetime.now()
    try:
        engines = _engines()
    except Exception as e:
        return [_check('database', 'Databases', 'fail', f'cannot list them: {e}')]
    main = engines[0][1]
    out = []
    steps = [
        lambda: check_databases(engines),
        lambda: check_migrations(engines),
        lambda: check_import(main, now),
        lambda: check_hl7(engines, now),
        lambda: check_nlp(main),
        check_disk,
        check_certificate,
        lambda: check_backup(now),
        lambda: check_info(main),
    ]
    for i, step in enumerate(steps):
        try:
            out.extend(step())
        except Exception as e:
            logger.warning("health check failed to run: %s", e, exc_info=True)
            out.append(_check(f'check_{i}', 'A check', 'warn',
                              f'could not run: {e.__class__.__name__}: {str(e)[:120]}',
                              'Send a support bundle to CHT (scripts/support_bundle.sh).'))
    return out


def overall(checks):
    worst = max((LEVELS.index(c['level']) for c in checks), default=0)
    return LEVELS[worst] if LEVELS[worst] != 'info' else 'ok'
