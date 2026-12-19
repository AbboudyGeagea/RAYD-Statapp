import os
import sys
import json
import glob
import subprocess
import logging
from datetime import datetime
from flask import Blueprint, render_template, request, jsonify, abort, flash, redirect, url_for, send_file
from flask_login import login_required, current_user
from sqlalchemy import text
from db import db

_ETL_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'ETL_JOBS')
if _ETL_DIR not in sys.path:
    sys.path.insert(0, _ETL_DIR)

_DUMPS_DIR = os.path.join(_ETL_DIR, 'schema_dumps')

db_manager_bp = Blueprint('db_manager', __name__)
logger = logging.getLogger("DB_MANAGER")

PRIMARY_CONN = 'oracle_PACS'   # protected — cannot be deleted


def _guard():
    if current_user.role != 'admin':
        abort(403)


def _ensure_mappings_table():
    db.session.execute(text("""
        CREATE TABLE IF NOT EXISTS adapter_mappings (
            id              SERIAL PRIMARY KEY,
            connection_name VARCHAR(100) NOT NULL,
            schema_owner    VARCHAR(100),
            dump_file       VARCHAR(255),
            mapping_json    JSONB,
            notes           TEXT,
            status          VARCHAR(20) DEFAULT 'draft',
            system_type     VARCHAR(20),
            target_db       VARCHAR(100),
            target_action   VARCHAR(20) DEFAULT 'provision',
            created_at      TIMESTAMP DEFAULT NOW(),
            updated_at      TIMESTAMP DEFAULT NOW()
        )
    """))
    for col, typedef in [
        ('system_type',   'VARCHAR(20)'),
        ('target_db',     'VARCHAR(100)'),
        ('target_action', "VARCHAR(20) DEFAULT 'provision'"),
        ('etl_enabled',   'BOOLEAN DEFAULT TRUE'),
        ('etl_schedule',  "VARCHAR(50) DEFAULT '02:00'"),
        ('last_etl_at',   'TIMESTAMP'),
    ]:
        db.session.execute(text(
            f"ALTER TABLE adapter_mappings ADD COLUMN IF NOT EXISTS {col} {typedef}"
        ))
    db.session.execute(text(
        "ALTER TABLE db_params ADD COLUMN IF NOT EXISTS owner VARCHAR(100)"
    ))
    db.session.execute(text(
        "ALTER TABLE db_params ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP DEFAULT NOW()"
    ))
    # Ensure ETL log table exists (migration 0026 covers fresh installs; this covers upgrades)
    db.session.execute(text("""
        CREATE TABLE IF NOT EXISTS adapter_etl_log (
            id            SERIAL PRIMARY KEY,
            mapping_id    INTEGER REFERENCES adapter_mappings(id) ON DELETE CASCADE,
            target_table  VARCHAR(100) NOT NULL,
            started_at    TIMESTAMP DEFAULT NOW(),
            finished_at   TIMESTAMP,
            rows_synced   INTEGER DEFAULT 0,
            status        VARCHAR(20) DEFAULT 'running',
            error_message TEXT,
            watermark_col VARCHAR(100),
            watermark_val TEXT
        )
    """))
    db.session.commit()


# ── Main page ────────────────────────────────────────────────────────────────

@db_manager_bp.route('/admin/db-manager')
@login_required
def db_manager_page():
    _guard()
    _ensure_mappings_table()

    connections = db.session.execute(
        text("SELECT * FROM db_params ORDER BY name")
    ).mappings().fetchall()

    mappings = db.session.execute(
        text("""SELECT id, connection_name, schema_owner, status, dump_file,
                       system_type, target_db, target_action, created_at, updated_at
                FROM adapter_mappings ORDER BY updated_at DESC""")
    ).mappings().fetchall()

    os.makedirs(_DUMPS_DIR, exist_ok=True)
    dump_files = sorted(
        [os.path.basename(f) for f in glob.glob(os.path.join(_DUMPS_DIR, '*.json'))],
        reverse=True
    )

    from ETL_JOBS.schema_discovery import check_drivers, DRIVER_REGISTRY
    drivers = check_drivers()

    try:
        from ETL_JOBS.system_type_registry import get_all_types
        system_types = get_all_types()
    except Exception:
        system_types = []

    primary = next((dict(c) for c in connections if c['name'] == PRIMARY_CONN), None)

    return render_template(
        'db_manager.html',
        connections=[dict(c) for c in connections],
        mappings=[dict(m) for m in mappings],
        dump_files=dump_files,
        drivers=drivers,
        driver_registry=DRIVER_REGISTRY,
        system_types=system_types,
        primary_conn=PRIMARY_CONN,
        primary=primary,
    )


# ── Connection CRUD ──────────────────────────────────────────────────────────

@db_manager_bp.route('/admin/db-manager/connections/add', methods=['POST'])
@login_required
def add_connection():
    _guard()
    from utils.crypto import encrypt
    data = request.get_json() or {}

    name     = (data.get('name') or '').strip()
    db_type  = (data.get('db_type') or '').strip().lower()
    host     = (data.get('host') or '').strip()
    port     = data.get('port')
    sid      = (data.get('sid') or '').strip()
    username = (data.get('username') or '').strip()
    password = (data.get('password') or '').strip()
    owner    = (data.get('owner') or '').strip()
    mode     = (data.get('mode') or '').strip().upper() or None

    if not name or not db_type or not host:
        return jsonify({'error': 'name, db_type and host are required'}), 400

    existing = db.session.execute(
        text("SELECT id FROM db_params WHERE name = :n"), {"n": name}
    ).fetchone()
    if existing:
        return jsonify({'error': f"Connection '{name}' already exists"}), 409

    enc_pw = encrypt(password) if password else ''
    db.session.execute(text("""
        INSERT INTO db_params (name, db_role, db_type, host, port, sid, username, password, mode, owner)
        VALUES (:name, 'source', :db_type, :host, :port, :sid, :username, :password, :mode, :owner)
    """), {
        "name": name, "db_type": db_type, "host": host,
        "port": int(port) if port else None,
        "sid": sid, "username": username, "password": enc_pw,
        "mode": mode, "owner": owner,
    })
    db.session.commit()
    return jsonify({'ok': True})


@db_manager_bp.route('/admin/db-manager/connections/<int:conn_id>/update', methods=['POST'])
@login_required
def update_connection(conn_id):
    _guard()
    from utils.crypto import encrypt, decrypt
    data = request.get_json() or {}

    row = db.session.execute(
        text("SELECT * FROM db_params WHERE id = :id"), {"id": conn_id}
    ).mappings().fetchone()
    if not row:
        return jsonify({'error': 'Not found'}), 404

    is_primary = row['name'] == PRIMARY_CONN

    host     = (data.get('host') or '').strip()
    owner    = (data.get('owner') or '').strip()
    password_raw = (data.get('password') or '').strip()

    if is_primary:
        # Primary: only host, owner and password editable
        if not host:
            return jsonify({'error': 'Host is required'}), 400
        enc_pw = encrypt(password_raw) if password_raw else row['password']
        db.session.execute(text("""
            UPDATE db_params SET host=:host, owner=:owner, password=:pw, updated_at=NOW()
            WHERE id=:id
        """), {"host": host, "owner": owner, "pw": enc_pw, "id": conn_id})
    else:
        db_type  = (data.get('db_type') or row['db_type'] or '').strip().lower()
        port     = data.get('port')
        sid      = (data.get('sid') or '').strip()
        username = (data.get('username') or '').strip()
        mode     = (data.get('mode') or '').strip().upper() or None
        enc_pw   = encrypt(password_raw) if password_raw else row['password']

        db.session.execute(text("""
            UPDATE db_params
            SET host=:host, db_type=:db_type, port=:port, sid=:sid,
                username=:username, password=:pw, mode=:mode, owner=:owner, updated_at=NOW()
            WHERE id=:id
        """), {
            "host": host, "db_type": db_type,
            "port": int(port) if port else row['port'],
            "sid": sid or row['sid'], "username": username or row['username'],
            "pw": enc_pw, "mode": mode, "owner": owner, "id": conn_id,
        })

    db.session.commit()
    return jsonify({'ok': True})


@db_manager_bp.route('/admin/db-manager/connections/<int:conn_id>/delete', methods=['POST'])
@login_required
def delete_connection(conn_id):
    _guard()
    row = db.session.execute(
        text("SELECT name FROM db_params WHERE id = :id"), {"id": conn_id}
    ).fetchone()
    if not row:
        return jsonify({'error': 'Not found'}), 404
    if row[0] == PRIMARY_CONN:
        return jsonify({'error': 'Primary PACS connection cannot be deleted'}), 403
    db.session.execute(text("DELETE FROM db_params WHERE id = :id"), {"id": conn_id})
    db.session.commit()
    return jsonify({'ok': True})


@db_manager_bp.route('/admin/db-manager/connections/<int:conn_id>/test', methods=['POST'])
@login_required
def test_connection(conn_id):
    _guard()
    row = db.session.execute(
        text("SELECT name FROM db_params WHERE id = :id"), {"id": conn_id}
    ).fetchone()
    if not row:
        return jsonify({'error': 'Not found'}), 404

    from ETL_JOBS.schema_discovery import test_connection as _test
    ok, msg = _test(db.engine, row[0])
    return jsonify({'ok': ok, 'message': msg})


# ── Driver install ───────────────────────────────────────────────────────────

@db_manager_bp.route('/admin/db-manager/drivers/install', methods=['POST'])
@login_required
def install_driver():
    _guard()
    data    = request.get_json() or {}
    package = (data.get('pip') or '').strip()
    # Only the drivers this page offers: any other name (or a pip option such as --index-url)
    # would install and run somebody else's code in the application (security, from LAUMC).
    from ETL_JOBS.schema_discovery import DRIVER_REGISTRY
    if package not in {d['pip'] for d in DRIVER_REGISTRY.values()}:
        return jsonify({'error': 'Not one of the drivers RAYD offers'}), 400

    try:
        result = subprocess.run(
            [sys.executable, '-m', 'pip', 'install', package],
            capture_output=True, text=True, timeout=120
        )
        if result.returncode == 0:
            return jsonify({'ok': True, 'output': result.stdout[-500:]})
        return jsonify({'ok': False, 'error': result.stderr[-500:]}), 500
    except subprocess.TimeoutExpired:
        return jsonify({'error': 'Install timed out after 120 s'}), 500
    except Exception:
        logger.exception('driver install failed')
        return jsonify({'error': 'The install failed; see the application log.'}), 500


# ── Schema discovery ─────────────────────────────────────────────────────────

@db_manager_bp.route('/admin/db-manager/discover', methods=['POST'])
@login_required
def discover_schema():
    _guard()
    data            = request.get_json() or {}
    connection_name = (data.get('connection_name') or '').strip()
    schema_owner    = (data.get('schema_owner') or '').strip()

    if not connection_name or not schema_owner:
        return jsonify({'error': 'connection_name and schema_owner are required'}), 400

    try:
        from ETL_JOBS.schema_discovery import run_discovery
        result = run_discovery(db.engine, connection_name, schema_owner, _DUMPS_DIR)
        return jsonify({'ok': True, **result})
    except Exception as e:
        return jsonify({'error': str(e)}), 500


# ── Auto-map ─────────────────────────────────────────────────────────────────

@db_manager_bp.route('/admin/db-manager/auto-map', methods=['POST'])
@login_required
def auto_map():
    _guard()
    data        = request.get_json() or {}
    dump_file   = (data.get('dump_file') or '').strip()
    system_type = (data.get('system_type') or '').strip().upper()

    if not dump_file or '..' in dump_file or '/' in dump_file:
        return jsonify({'error': 'Valid dump_file required'}), 400
    if not system_type:
        return jsonify({'error': 'system_type required'}), 400

    filepath = os.path.join(_DUMPS_DIR, dump_file)
    if not os.path.exists(filepath):
        return jsonify({'error': f'Dump not found: {dump_file}'}), 404

    with open(filepath) as f:
        dump = json.load(f)

    from ETL_JOBS.auto_mapper import auto_map as _auto_map
    mapping = _auto_map(dump, system_type)

    return jsonify({
        'ok': True,
        'mapping': mapping,
        'stats': {
            'tables': len(mapping['tables']),
            'mapped_columns':    sum(len(t['columns']) for t in mapping['tables']),
            'unmapped_sources':  sum(len(t['unmapped_sources']) for t in mapping['tables']),
            'unmapped_targets':  sum(len(t['unmapped_targets']) for t in mapping['tables']),
        },
    })


# ── Mapping CRUD ─────────────────────────────────────────────────────────────

@db_manager_bp.route('/admin/db-manager/mapping/save', methods=['POST'])
@login_required
def save_mapping():
    _guard()
    _ensure_mappings_table()
    data = request.get_json() or {}

    connection_name = (data.get('connection_name') or '').strip()
    schema_owner    = (data.get('schema_owner') or '').strip()
    dump_file       = (data.get('dump_file') or '').strip()
    mapping_json    = data.get('mapping_json')
    notes           = (data.get('notes') or '').strip()
    system_type     = (data.get('system_type') or '').strip().upper() or None
    target_action   = (data.get('target_action') or 'provision').strip()
    etl_schedule    = (data.get('etl_schedule') or '02:00').strip()
    etl_enabled     = bool(data.get('etl_enabled', True))
    mapping_id      = data.get('id')

    if not connection_name or not mapping_json:
        return jsonify({'error': 'connection_name and mapping_json required'}), 400
    if isinstance(mapping_json, str):
        mapping_json = json.loads(mapping_json)

    target_db = None
    if system_type:
        try:
            from ETL_JOBS.system_type_registry import SYSTEM_TYPES
            st = SYSTEM_TYPES.get(system_type)
            if st:
                target_db = f"rayd_{st['db_name_suffix']}"
        except Exception:
            pass

    params = {
        "mj": json.dumps(mapping_json), "n": notes, "st": system_type,
        "td": target_db, "ta": target_action,
        "es": etl_schedule, "ee": etl_enabled,
    }
    if mapping_id:
        params["id"] = mapping_id
        db.session.execute(text("""
            UPDATE adapter_mappings
            SET mapping_json=:mj, notes=:n, system_type=:st,
                target_db=:td, target_action=:ta, status='draft',
                etl_schedule=:es, etl_enabled=:ee, updated_at=NOW()
            WHERE id=:id
        """), params)
    else:
        params.update({"cn": connection_name, "so": schema_owner, "df": dump_file})
        result = db.session.execute(text("""
            INSERT INTO adapter_mappings
                (connection_name, schema_owner, dump_file, mapping_json,
                 notes, system_type, target_db, target_action, etl_schedule, etl_enabled)
            VALUES (:cn, :so, :df, :mj, :n, :st, :td, :ta, :es, :ee)
            RETURNING id
        """), params)
        mapping_id = result.fetchone()[0]

    db.session.commit()
    return jsonify({'ok': True, 'id': mapping_id})


@db_manager_bp.route('/admin/db-manager/mapping/<int:mapping_id>/confirm', methods=['POST'])
@login_required
def confirm_mapping(mapping_id):
    _guard()
    row = db.session.execute(
        text("SELECT system_type, target_action, mapping_json FROM adapter_mappings WHERE id=:id"),
        {"id": mapping_id}
    ).mappings().fetchone()
    if not row:
        return jsonify({'error': 'Mapping not found'}), 404

    system_type   = row['system_type']
    target_action = row['target_action']
    mapping_json  = row['mapping_json']
    result        = {}

    if target_action == 'provision':
        if system_type:
            # Standard system-type provisioning (separate DB)
            try:
                from ETL_JOBS.db_provisioner import ensure_database
                result['database'] = ensure_database(db.engine, system_type)
            except Exception as e:
                return jsonify({'error': f'Provisioning failed: {e}'}), 500
        elif mapping_json:
            # Custom mapping — create tables in the main rayd DB
            try:
                from ETL_JOBS.db_provisioner import provision_from_mapping
                result['provisioning'] = provision_from_mapping(db.engine, mapping_json)
            except Exception as e:
                return jsonify({'error': f'Custom provisioning failed: {e}'}), 500

    db.session.execute(
        text("UPDATE adapter_mappings SET status='confirmed', updated_at=NOW() WHERE id=:id"),
        {"id": mapping_id}
    )
    db.session.commit()
    return jsonify({'ok': True, **result})


@db_manager_bp.route('/admin/db-manager/mapping/<int:mapping_id>/delete', methods=['POST'])
@login_required
def delete_mapping(mapping_id):
    _guard()
    db.session.execute(text("DELETE FROM adapter_mappings WHERE id=:id"), {"id": mapping_id})
    db.session.commit()
    return jsonify({'ok': True})


@db_manager_bp.route('/admin/db-manager/mapping/<int:mapping_id>')
@login_required
def get_mapping(mapping_id):
    _guard()
    row = db.session.execute(
        text("SELECT * FROM adapter_mappings WHERE id=:id"), {"id": mapping_id}
    ).mappings().fetchone()
    if not row:
        abort(404)
    r = dict(row)
    r['created_at'] = str(r.get('created_at', ''))
    r['updated_at'] = str(r.get('updated_at', ''))
    return jsonify(r)


@db_manager_bp.route('/admin/db-manager/dump/<filename>')
@login_required
def view_dump(filename):
    _guard()
    from werkzeug.utils import secure_filename as _sec
    filename = _sec(filename)
    if not filename:
        abort(400)
    filepath = os.path.join(_DUMPS_DIR, filename)
    if not os.path.exists(filepath):
        abort(404)
    with open(filepath) as f:
        return jsonify(json.load(f))


@db_manager_bp.route('/admin/db-manager/dump/<filename>/download')
@login_required
def download_dump(filename):
    _guard()
    from werkzeug.utils import secure_filename as _sec
    filename = _sec(filename)
    if not filename:
        abort(400)
    filepath = os.path.join(_DUMPS_DIR, filename)
    if not os.path.exists(filepath):
        abort(404)
    return send_file(filepath, mimetype='application/json',
                     as_attachment=True, download_name=filename)


# ── Adapter ETL: manual run ──────────────────────────────────────────────────

@db_manager_bp.route('/admin/db-manager/mapping/<int:mapping_id>/run-etl', methods=['POST'])
@login_required
def run_mapping_etl(mapping_id):
    _guard()
    import threading
    from flask import current_app

    app = current_app._get_current_object()

    def _run():
        try:
            from ETL_JOBS.etl_adapter import run_one_mapping
            run_one_mapping(app, mapping_id)
        except Exception as e:
            logger.error(f"Manual adapter ETL failed for mapping {mapping_id}: {e}", exc_info=True)

    t = threading.Thread(target=_run, daemon=True)
    t.start()
    return jsonify({'ok': True, 'message': 'ETL started in background. Check the ETL log for progress.'})


# ── Adapter ETL: toggle enabled ──────────────────────────────────────────────

@db_manager_bp.route('/admin/db-manager/mapping/<int:mapping_id>/toggle-etl', methods=['POST'])
@login_required
def toggle_mapping_etl(mapping_id):
    _guard()
    data    = request.get_json() or {}
    enabled = bool(data.get('enabled', True))
    db.session.execute(
        text("UPDATE adapter_mappings SET etl_enabled=:e, updated_at=NOW() WHERE id=:id"),
        {"e": enabled, "id": mapping_id}
    )
    db.session.commit()
    return jsonify({'ok': True, 'etl_enabled': enabled})


# ── Adapter ETL: log viewer ──────────────────────────────────────────────────

@db_manager_bp.route('/admin/db-manager/mapping/<int:mapping_id>/etl-log')
@login_required
def etl_log(mapping_id):
    _guard()
    try:
        rows = db.session.execute(text("""
            SELECT id, target_table, started_at, finished_at,
                   rows_synced, status, error_message, watermark_col, watermark_val
            FROM adapter_etl_log
            WHERE mapping_id = :mid
            ORDER BY started_at DESC
            LIMIT 100
        """), {"mid": mapping_id}).mappings().fetchall()
        log = []
        for r in rows:
            d = dict(r)
            d['started_at']  = str(d.get('started_at') or '')
            d['finished_at'] = str(d.get('finished_at') or '')
            log.append(d)
        return jsonify({'ok': True, 'log': log})
    except Exception as e:
        return jsonify({'ok': True, 'log': [], 'warning': str(e)})
