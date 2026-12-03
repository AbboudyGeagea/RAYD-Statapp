"""
Support handover (docs/LAUMC_NEXT_SESSION.md, "Support handover to Intermedic"): the version shown
in the footer and /health (V5), and the scripts Intermedic's staff run — backup / restore /
healthcheck / support bundle and update.sh's rollback (S1, S2, S4, V2, V6). The scripts are drilled
on the local stack (a backup, a restore with a marker row, the health check, a bundle); here they
are checked for syntax and for the patient-data filter of the support bundle.
"""
import os
import shutil
import subprocess

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPTS = ['scripts/rayd_common.sh', 'scripts/backup.sh', 'scripts/restore.sh',
           'scripts/healthcheck.sh', 'scripts/support_bundle.sh', 'update.sh']
BASH = shutil.which('bash')


# ── V5: the version ──────────────────────────────────────────────────────────

def test_version_from_version_file(tmp_path, monkeypatch):
    from utils import version
    (tmp_path / 'VERSION').write_text('5bfd5350 02/12/2026\nbranch LAUMC, deployed 03/12/2026 10:00\n')
    monkeypatch.setattr(version, '_ROOT', str(tmp_path))
    version.version_info.cache_clear()
    try:
        assert version.version_info() == {'version': '5bfd5350 02/12/2026',
                                          'detail': 'branch LAUMC, deployed 03/12/2026 10:00'}
    finally:
        version.version_info.cache_clear()


def test_version_without_file_or_git(tmp_path, monkeypatch):
    from utils import version
    monkeypatch.setattr(version, '_ROOT', str(tmp_path))      # no VERSION, not a git checkout
    version.version_info.cache_clear()
    try:
        assert version.version_info()['version'] == 'unknown'
    finally:
        version.version_info.cache_clear()


def test_health_reports_version():
    from flask import Flask
    from routes.health_bp import health_bp
    a = Flask('health_only')
    a.register_blueprint(health_bp)          # the test app does not register it
    body = a.test_client().get('/health').get_json()
    assert body['status'] == 'ok' and body['version']


def test_footer_shows_version(app):
    with app.test_request_context('/'):
        html = app.jinja_env.get_template('_footer.html').render(
            rayd_version={'version': 'abcd1234 03/12/2026', 'detail': 'branch LAUMC'})
    assert 'v abcd1234 03/12/2026' in html and 'Quote it when reporting a problem' in html
    with app.test_request_context('/'):
        assert 'rayd-version' not in app.jinja_env.get_template('_footer.html').render()


# ── the scripts ──────────────────────────────────────────────────────────────

@pytest.mark.skipif(not BASH, reason='bash not available')
@pytest.mark.parametrize('script', SCRIPTS)
def test_script_syntax(script):
    r = subprocess.run([BASH, '-n', os.path.join(ROOT, script)], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def _scrub(text, tmp_path):
    env = dict(os.environ, RAYD_DIR=str(tmp_path))
    r = subprocess.run([BASH, '-c', f'. "{ROOT}/scripts/rayd_common.sh"; scrub'],
                       input=text, capture_output=True, text=True, env=env)
    return r.stdout


@pytest.mark.skipif(not BASH, reason='bash not available')
def test_support_bundle_scrub_removes_patient_data(tmp_path):
    raw = '\n'.join([
        '2026-12-03 10:00:01 INFO listener: ORU stored',
        'PID|1||1234567^^^LAUMC||DOE^JOHN||19700101|M',
        'OBR|1|ACC123456|...',
        '2026-12-03 10:00:02 ERROR duplicate key value',
        'DETAIL:  Key (accession_number)=(RH998877) already exists.',
        'STATEMENT:  INSERT INTO hl7_orders VALUES (\'DOE\')',
        '\tWHERE patient_id = \'7654321\'',
        '"GET /viewer/22?patient=SMITH&mrn=445566 HTTP/1.1" 200',
        'patient_id=1234567 not found',
    ])
    out = _scrub(raw, tmp_path)
    assert 'INFO listener: ORU stored' in out and 'ERROR duplicate key value' in out
    for leaked in ('DOE', 'JOHN', '1234567', 'ACC123456', 'RH998877', 'SMITH', '445566', '7654321'):
        assert leaked not in out, leaked
    assert 'patient_id=##### not found' in out
    assert 'GET /viewer/22?…' in out
    assert '2026-12-03 10:00:01' in out          # dates and times keep their digits


@pytest.mark.skipif(not BASH, reason='bash not available')
def test_env_get_reads_without_executing(tmp_path):
    (tmp_path / '.env').write_text(
        'POSTGRES_DB=etl_db\nPOSTGRES_DB_SJH="etl_db_sjh"\nRAYD_BACKUP_COPY_TO=/mnt/nas $(touch pwned)\n'
        'RAYD_BACKUP_KEEP_DAYS=7\nRAYD_BACKUP_KEEP_DAYS=21\n')
    env = dict(os.environ, RAYD_DIR=str(tmp_path))
    r = subprocess.run([BASH, '-c', f'. "{ROOT}/scripts/rayd_common.sh"; '
                        'echo "$(env_get POSTGRES_DB_SJH)|$(env_get RAYD_BACKUP_COPY_TO)|'
                        '$(env_get RAYD_BACKUP_KEEP_DAYS)|$(env_get MISSING)|$PG_MAIN"'],
                       capture_output=True, text=True, env=env, cwd=str(tmp_path))
    assert r.stdout.strip() == 'etl_db_sjh|/mnt/nas $(touch pwned)|21||etl_db'
    assert not (tmp_path / 'pwned').exists()


def test_backups_never_go_into_the_image():
    ignored = open(os.path.join(ROOT, '.dockerignore'), encoding='utf-8').read().split()
    for p in ('backups/', 'logs/', 'support/', '.env', '*.dump'):
        assert p in ignored, p
