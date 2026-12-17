"""
routes/portal_admin.py
----------------------
Admin management for the patient portal:
  - /admin/portal          → user list, search, status toggle
  - /admin/portal/reset/<id> → new personal link (or password), old ones cancelled, WhatsApp
  - /admin/portal/config   → edit portal_config settings

Wire up in registry.py:
    from routes.portal_admin import portal_admin_bp
    app.register_blueprint(portal_admin_bp)
"""

import re
import socket
import logging
import requests
from urllib.parse import quote, urlsplit
from flask import Blueprint, render_template, request, redirect, url_for, flash, jsonify, abort, current_app
from flask_login import login_required, current_user
from sqlalchemy import text
from db import db, user_has_page
from routes.portal_bp import (_generate_password, _send_whatsapp, _get_config,
                              PORTAL_ENCRYPTED_KEYS, viewer_link_ttl,
                              build_viewer_link, build_pacs_login_url, pacs_template_parts,
                              _parse_pid_from_hl7,
                              link_access, portal_link_days, revoke_study_links, send_study_link)

logger = logging.getLogger("PORTAL_ADMIN")
portal_admin_bp = Blueprint("portal_admin", __name__)


def _require_portal_access():
    """Abort 403 for demo users (always) and non-permitted non-admins."""
    from sqlalchemy import text as _t
    demo_row = db.session.execute(
        _t("SELECT value FROM settings WHERE key = 'demo_user'")
    ).fetchone()
    demo_username = (demo_row[0] or '').strip() if demo_row else ''
    if demo_username and current_user.username == demo_username:
        abort(403)
    if current_user.role != 'admin' and not user_has_page(current_user, 'patient_portal'):
        abort(403)


@portal_admin_bp.route("/admin/portal")
@login_required
def portal_users():
    _require_portal_access()
    """Patient portal user list with search and filters."""
    search  = request.args.get("q", "").strip()
    status  = request.args.get("status", "all")
    page    = max(request.args.get("page", 1, type=int), 1)
    per_page = 50

    filters = ["1=1"]
    params  = {}

    if search:
        filters.append("(mrn ILIKE :q OR full_name ILIKE :q OR phone ILIKE :q OR accession_number ILIKE :q)")
        params["q"] = f"%{search}%"

    if status == "active":
        filters.append("is_active = TRUE")
    elif status == "inactive":
        filters.append("is_active = FALSE")
    elif status == "no_whatsapp":
        filters.append("(whatsapp_sent = FALSE OR whatsapp_sent IS NULL)")

    where = " AND ".join(filters)
    offset = (page - 1) * per_page

    users = db.session.execute(text(f"""
        SELECT id, mrn, full_name, phone, accession_number,
               username, is_active,
               last_login, whatsapp_sent, whatsapp_sent_at, created_at
        FROM patient_portal_users
        WHERE {where}
        ORDER BY created_at DESC
        LIMIT :lim OFFSET :off
    """), {**params, "lim": per_page, "off": offset}).mappings().fetchall()

    total = db.session.execute(
        text(f"SELECT COUNT(*) FROM patient_portal_users WHERE {where}"), params
    ).scalar()

    stats = db.session.execute(text("""
        SELECT
            COUNT(*)                                          AS total,
            COUNT(*) FILTER (WHERE is_active = TRUE)         AS active,
            COUNT(*) FILTER (WHERE whatsapp_sent = TRUE)     AS sent,
            COUNT(*) FILTER (WHERE last_login IS NOT NULL)   AS logged_in
        FROM patient_portal_users
    """)).mappings().fetchone()

    return render_template("portal_admin.html",
                           links=link_access(_get_config()),
                           users=users,
                           stats=stats,
                           search=search,
                           status_filter=status,
                           page=page,
                           per_page=per_page,
                           total=total,
                           total_pages=(total + per_page - 1) // per_page)


@portal_admin_bp.route("/admin/portal/reset/<int:user_id>", methods=["POST"])
@login_required
def reset_password(user_id):
    _require_portal_access()
    """Generate new password, update DB, resend WhatsApp."""
    row = db.session.execute(
        text("SELECT * FROM patient_portal_users WHERE id = :id"),
        {"id": user_id}
    ).mappings().fetchone()

    if not row:
        return jsonify({"success": False, "error": "User not found"}), 404

    config = _get_config()
    if link_access(config):
        revoke_study_links(user_id)
        sent, error, link = send_study_link(user_id, row['accession_number'], config)
        return jsonify({"success": bool(link), "error": error, "new_link": link,
                        "whatsapp_sent": sent, "whatsapp_error": error})

    new_password = _generate_password()

    from werkzeug.security import generate_password_hash
    new_hash = generate_password_hash(new_password, method='pbkdf2:sha256')

    # A reset is also how staff unlock a patient locked out by wrong passwords.
    db.session.execute(text("""
        UPDATE patient_portal_users
        SET password_hash      = :pwd_hash,
            whatsapp_sent      = FALSE,
            failed_login_count = 0,
            locked_until       = NULL,
            updated_at         = NOW()
        WHERE id = :id
    """), {"pwd_hash": new_hash, "id": user_id})
    db.session.commit()

    # Resend WhatsApp
    wa_success = False
    wa_error   = None
    if row['phone']:
        wa_success, wa_error = _send_whatsapp(
            row['phone'], row['mrn'], config, password=new_password)
        if wa_success:
            db.session.execute(text("""
                UPDATE patient_portal_users
                SET whatsapp_sent = TRUE, whatsapp_sent_at = NOW()
                WHERE id = :id
            """), {"id": user_id})
            db.session.commit()

    return jsonify({
        "success":      True,
        "new_password": new_password,
        "whatsapp_sent": wa_success,
        "whatsapp_error": wa_error
    })


@portal_admin_bp.route("/admin/portal/toggle/<int:user_id>", methods=["POST"])
@login_required
def toggle_user(user_id):
    _require_portal_access()
    """Activate or deactivate a portal user."""
    row = db.session.execute(
        text("SELECT is_active FROM patient_portal_users WHERE id = :id"),
        {"id": user_id}
    ).fetchone()

    if not row:
        return jsonify({"success": False}), 404

    new_status = not row[0]
    db.session.execute(
        text("UPDATE patient_portal_users SET is_active = :s, updated_at = NOW() WHERE id = :id"),
        {"s": new_status, "id": user_id}
    )
    db.session.commit()
    return jsonify({"success": True, "is_active": new_status})


@portal_admin_bp.route("/admin/portal/resend/<int:user_id>", methods=["POST"])
@login_required
def resend_whatsapp(user_id):
    _require_portal_access()
    """Resend WhatsApp with existing password."""
    row = db.session.execute(
        text("SELECT * FROM patient_portal_users WHERE id = :id"),
        {"id": user_id}
    ).mappings().fetchone()

    if not row or not row['phone']:
        return jsonify({"success": False, "error": "No phone number on file"}), 400

    config = _get_config()
    if link_access(config):
        # A new link too (the old address is not stored); earlier links keep working.
        sent, error, _ = send_study_link(user_id, row['accession_number'], config)
        return jsonify({"success": sent, "error": error})

    # Re-send requires a new password since we never store plaintext.
    new_password = _generate_password()
    from werkzeug.security import generate_password_hash
    db.session.execute(text("""
        UPDATE patient_portal_users
        SET password_hash = :h, updated_at = NOW() WHERE id = :id
    """), {"h": generate_password_hash(new_password, method='pbkdf2:sha256'), "id": user_id})
    db.session.commit()
    success, error = _send_whatsapp(
        row['phone'], row['mrn'], config, password=new_password)

    if success:
        db.session.execute(text("""
            UPDATE patient_portal_users
            SET whatsapp_sent = TRUE, whatsapp_sent_at = NOW()
            WHERE id = :id
        """), {"id": user_id})
        db.session.commit()

    return jsonify({"success": success, "error": error})

# ── ADD THIS ROUTE to routes/portal_admin.py ──────────────────────────────
# Place it anywhere after the existing imports, before or after portal_config()

@portal_admin_bp.route("/admin/portal/test-whatsapp", methods=["POST"])
@login_required
def test_whatsapp():
    _require_portal_access()
    """Send a test WhatsApp message to verify Twilio credentials."""
    data   = request.get_json()
    phone  = (data or {}).get("phone", "").strip()
    if not phone:
        return jsonify({"success": False, "error": "No phone number provided"})

    config = _get_config()
    # A sample only: the link and the password open nothing.
    access = ({"link": f"{(config.get('portal_base_url') or '').rstrip('/')}/r/TEST"} if link_access(config)
              else {"password": _generate_password()})
    success, error = _send_whatsapp(phone, "TEST", config, **access)
    return jsonify({"success": success, "error": error})

_PORTAL_CONFIG_ALLOWED_KEYS = frozenset({
    'hospital_name', 'hospital_logo_url',
    'viewer_url_template', 'viewer_signing_secret', 'viewer_link_ttl_seconds',
    'pacs_url_template', 'pacs_username', 'pacs_password',
    'twilio_account_sid', 'twilio_auth_token', 'twilio_whatsapp_from',
    'portal_base_url', 'patient_access', 'portal_link_days',
    'whatsapp_message_template', 'whatsapp_message_template_ar',
})
_VIEWER_TEMPLATE_REQUIRED = ('{accession}', '{expires}', '{signature}')


def _names_rayd_itself(url, portal_base_url):
    """True if the PACS login URL points at this RAYD: it would log in to its own login page."""
    try:
        u = urlsplit(url)
        own = {request.host.split(':')[0].lower(), (urlsplit(portal_base_url or '').hostname or '')}
        return (u.hostname or '') in own - {''} and u.port in (None, 80, 443)
    except ValueError:      # not a usable address: the format check reports it
        return False


def _patient_side(portal_base_url):
    """
    Ask nginx which side the patients' address opens: True = the patient pages,
    False = the staff pages, None = no answer (or no address).
    """
    host = urlsplit(portal_base_url or '').netloc
    if not host:
        return None
    try:
        r = requests.get("https://nginx/", headers={"Host": host}, allow_redirects=False, timeout=3,
                         verify=False)      # this server's own nginx, asked by its internal name
    except requests.RequestException:
        return None
    return r.status_code == 200


_STAFF_ADDRESS = ("is the staff address: patients cannot open their links there. "
                  "Use the public name (or public IP address) patients will open.")


def _config_errors(values):
    """Reasons the submitted settings cannot be saved (empty list = fine)."""
    errors = []
    tpl = values.get('viewer_url_template', '')
    if tpl:
        if not re.match(r'^https?://', tpl, re.I):
            errors.append("Viewer link template must start with https:// (or http://).")
        missing = [p for p in _VIEWER_TEMPLATE_REQUIRED if p not in tpl]
        if missing:
            errors.append("Viewer link template must contain " + ", ".join(missing)
                          + " — an unsigned link would let patients open any study.")
    pacs = values.get('pacs_url_template', '')
    if pacs:
        if not re.match(r'^https?://[^/{}?#]+(/|\?|$)', pacs, re.I):
            errors.append("PACS login URL must start with https:// (or http://) and a fixed server name.")
        if '{accession}' not in pacs:
            errors.append("PACS login URL must contain {accession}.")
        if _names_rayd_itself(pacs, values.get('portal_base_url')):
            errors.append("PACS login URL is RAYD's own address. Enter the address of the PACS server.")
    secret = values.get('viewer_signing_secret', '')
    if secret and len(secret) < 32:
        errors.append("Viewer signing secret must be at least 32 characters.")
    ttl = values.get('viewer_link_ttl_seconds', '')
    if ttl and not (ttl.isdigit() and 30 <= int(ttl) <= 3600):
        errors.append("Viewer link lifetime must be between 30 and 3600 seconds.")
    days = values.get('portal_link_days', '')
    if days and not (days.isdigit() and 1 <= int(days) <= 365):
        errors.append("Patient links must stay valid between 1 and 365 days.")
    access = values.get('patient_access', '')
    if access not in ('', 'link', 'password'):
        errors.append("Patient access must be a personal link or a username and password.")
    message = values.get('whatsapp_message_template', '')
    if message and access == 'link' and '{link}' not in message:
        errors.append("The WhatsApp message must contain {link}.")
    if message and access == 'password' and '{password}' not in message:
        errors.append("The WhatsApp message must contain {password}.")
    for key in ('portal_base_url', 'hospital_logo_url'):
        v = values.get(key, '')
        if v and not (re.match(r'^https?://', v, re.I) or (key == 'hospital_logo_url' and v.startswith('/static/'))):
            errors.append(f"{key.replace('_', ' ').capitalize()} must be an http(s) address.")
    return errors


@portal_admin_bp.route("/admin/portal/config", methods=["GET", "POST"])
@login_required
def portal_config():
    _require_portal_access()
    """View and edit portal configuration."""
    if request.method == "POST":
        from utils.crypto import encrypt as _enc
        values = {
            key[4:]: value.strip()
            for key, value in request.form.items()
            if key.startswith("cfg_") and key[4:] in _PORTAL_CONFIG_ALLOWED_KEYS  # mass-assignment guard
        }
        errors = _config_errors(values)
        if errors:
            for e in errors:
                flash(e, "danger")
            return redirect(url_for("portal_admin.portal_config"))

        for config_key, val in values.items():
            if config_key in PORTAL_ENCRYPTED_KEYS:
                if not val:
                    continue  # blank secret field = keep the stored value
                val = _enc(val)
            db.session.execute(text("""
                INSERT INTO portal_config (config_key, config_value, updated_at)
                VALUES (:k, :v, NOW())
                ON CONFLICT (config_key) DO UPDATE
                SET config_value = EXCLUDED.config_value, updated_at = NOW()
            """), {"v": val, "k": config_key})
        db.session.commit()
        flash("Configuration saved.", "success")
        base = values.get('portal_base_url', '')
        if _patient_side(base) is False:
            flash(f"Portal Base URL: {base} {_STAFF_ADDRESS}", "warning")
        return redirect(url_for("portal_admin.portal_config"))

    rows = db.session.execute(
        text("SELECT config_key, config_value FROM portal_config")
    ).fetchall()
    # Secrets never go back to the browser: the page only learns whether one is set.
    cfg = {k: ('' if k in PORTAL_ENCRYPTED_KEYS else (v or '')) for k, v in rows}
    secret_set = {k: bool(v) for k, v in rows if k in PORTAL_ENCRYPTED_KEYS}
    cfg['viewer_link_ttl_seconds'] = str(viewer_link_ttl(cfg))
    cfg['portal_link_days'] = str(portal_link_days(cfg))
    cfg['patient_access'] = 'link' if link_access(cfg) else 'password'
    return render_template("portal_config.html", cfg=cfg, secret_set=secret_set)


# ── Dry run: what the live settings would do; nothing is sent or saved ───────

def _tcp_check(host, port, timeout=3):
    """Open and close a TCP connection: proves reachability, sends no request."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, "reachable"
    except socket.gaierror:
        return False, "name not found (DNS)"
    except socket.timeout:
        return False, f"no answer within {timeout} s (firewall or wrong address?)"
    except OSError as e:
        return False, f"refused or unreachable ({e.strerror or e})"


def _port_listening(port):
    """True if this container listens on the port (Linux /proc, no connection made)."""
    suffix = f":{port:04X}"
    for path in ("/proc/net/tcp", "/proc/net/tcp6"):
        try:
            with open(path) as fh:
                for line in fh.readlines()[1:]:
                    parts = line.split()
                    if len(parts) > 3 and parts[1].endswith(suffix) and parts[3] == "0A":
                        return True
        except OSError:
            pass
    return False


def _dry_run_pacs(accession):
    config = _get_config()
    checks = []
    add = lambda ok, label, detail="": checks.append({"ok": ok, "label": label, "detail": str(detail)})

    acc = (accession or "").strip()
    if acc:
        row = db.session.execute(text(
            "SELECT accession_number, mrn FROM patient_portal_users WHERE accession_number = :a LIMIT 1"
        ), {"a": acc}).fetchone()
    else:
        row = db.session.execute(text("""
            SELECT accession_number, mrn FROM patient_portal_users
            WHERE accession_number IS NOT NULL AND accession_number <> ''
            ORDER BY updated_at DESC NULLS LAST LIMIT 1
        """)).fetchone()
    acc = acc or (row.accession_number if row else "") or "ACC12345"
    mrn = (row.mrn if row else "") or "MRN-SAMPLE"

    tpl = (config.get("pacs_url_template") or "").strip()
    if not tpl:
        if config.get("viewer_url_template") and config.get("viewer_signing_secret"):
            add(None, "Mode", "Signed viewer link (the PACS Login URL is empty)")
            add(None, f"Patients would be sent to (accession {acc})", build_viewer_link(config, acc, mrn))
        else:
            add(False, "Mode", 'No viewer configured: patients would see "Viewer not configured".')
        return checks

    add(None, "Mode", "PACS Viewer Login, relayed through RAYD")
    errors = _config_errors({"pacs_url_template": tpl, "portal_base_url": config.get("portal_base_url")})
    add(not errors, "PACS Login URL format", "; ".join(errors) or "valid")

    user, pw = config.get("pacs_username") or "", config.get("pacs_password") or ""
    add(bool(user) or "{username}" not in tpl, "PACS username",
        user or ("not set" if "{username}" in tpl else "not used by the URL"))
    add(bool(pw) or "{password}" not in tpl, "PACS password",
        f"set ({len(pw)} characters)" if pw else ("not set" if "{password}" in tpl else "not used by the URL"))

    url = build_pacs_login_url(config, acc, mrn)
    if pw:
        url = url.replace(quote(pw, safe=""), "••••••")
    add(None, f"RAYD would send to the PACS (accession {acc})", url)

    base = (config.get("portal_base_url") or "").strip().rstrip("/")
    if base:
        side = _patient_side(base)
        add(side, "Patients would open", f"{base}/r/<personal link>, then {base}/images" if side is not False
            else f"{base} {_STAFF_ADDRESS}")
        if side is None:
            add(None, "Patient pages", "could not be checked: nginx did not answer")
    else:
        add(False, "Patients would open", "Portal Base URL is not set")

    u = urlsplit(tpl)
    if u.hostname:
        port = u.port or (443 if u.scheme.lower() == "https" else 80)
        ok, detail = _tcp_check(u.hostname, port)
        add(ok, f"RAYD can reach the PACS at {u.hostname}:{port}", f"{detail} — connection test only, no request sent")
    return checks


def _dry_run_hl7(message):
    from hl7_listener import parse_orm_o01, parse_pacs_completion, _get_field_map, _apply_field_map
    config = _get_config()
    checks = []
    add = lambda ok, label, detail="": checks.append({"ok": ok, "label": label, "detail": str(detail)})

    listening = _port_listening(6661)
    add(listening, "HL7 listener on port 6661",
        "listening" if listening else "not listening — check: sudo docker compose logs rayd-app")
    senders = (current_app.config.get("HL7_ALLOWED_SENDERS") or "").strip()
    add(bool(senders), "Allowed HL7 senders", senders or "any host — set HL7_ALLOWED_SENDERS in .env")
    last = db.session.execute(text("""
        SELECT MAX(received_at), COUNT(*) FILTER (WHERE received_at > NOW() - INTERVAL '24 hours')
        FROM (SELECT received_at FROM hl7_orders UNION ALL SELECT received_at FROM hl7_scn_studies) m
    """)).fetchone()
    add(None, "Last order or completion received", f"{last[0].strftime('%Y-%m-%d %H:%M') if last[0] else 'never'} — {last[1]} in the last 24 h")
    failed = db.session.execute(text(
        "SELECT COUNT(*) FROM portal_failed_hooks WHERE NOT resolved AND created_at > NOW() - INTERVAL '7 days'"
    )).scalar() or 0
    add(failed == 0, "Portal account errors (last 7 days)", failed)

    msg = (message or "").replace("\r\n", "\r").replace("\n", "\r").strip()
    if not msg:
        add(None, "Sample message", "paste an order or a completion (SCN) above to see what it would do")
        return checks

    scn = parse_pacs_completion(msg)
    parsed = parse_orm_o01(msg)
    if not parsed:
        add(False, "Message type", "not an ORM^O01: the portal ignores it")
        return checks

    # Same steps as the listener: field-map overrides, then the portal hook's PID parse.
    # (the listener applies no field map to a completion message)
    field_map = None if scn else _get_field_map(current_app._get_current_object())
    if field_map:
        segments = [s.strip() for s in msg.split("\r") if s.strip()]
        parsed = _apply_field_map({s.split("|")[0]: s for s in segments}, parsed, field_map)
    mrn, name, phone = _parse_pid_from_hl7(msg)
    acc = scn["accession_number"] if scn else parsed.get("accession_number")
    seen = bool(scn) and db.session.execute(text(
        "SELECT 1 FROM hl7_scn_studies WHERE accession_number = :a"), {"a": acc}).fetchone() is not None

    add(True, "Message type", "PACS study completion (SCN: ORC-1 SC, ORC-5 CM)" if scn
        else f"{parsed.get('message_type')} (order)")
    add(bool(mrn), "Patient ID (MRN)", mrn or "missing (PID-3): no portal account would be created")
    add(None, "Patient name", name or "—")
    add(bool(acc), "Accession", acc or "missing (ORC-3 / OBR-3): the viewer could not open a study")
    add(None, "Procedure", " ".join(filter(None, [parsed.get("procedure_code"), parsed.get("procedure_text"),
                                                   f"({parsed['modality']})" if parsed.get("modality") else None])) or "—")
    if mrn:
        existing = db.session.execute(text(
            "SELECT accession_number FROM patient_portal_users WHERE mrn = :m"), {"m": mrn}).fetchone()
        twilio = all((config.get(k) or "").strip() for k in ("twilio_account_sid", "twilio_auth_token", "twilio_whatsapp_from"))
        if link_access(config):
            row = db.session.execute(text("""
                SELECT u.phone, u.is_active, EXISTS (SELECT 1 FROM portal_links l WHERE l.portal_user_id = u.id
                       AND l.accession_number = :a AND l.sent_at IS NOT NULL) AS sent
                FROM patient_portal_users u WHERE u.mrn = :m"""), {"m": mrn, "a": acc}).fetchone()
            to = phone or (row.phone if row else None)
            base = (config.get("portal_base_url") or "").strip()
            if existing and (seen or (row and row.sent)):
                add(None, "Patient link", "this study was already received — nothing would be sent")
            elif row and not row.is_active:
                add(False, "Patient link", "the patient is deactivated — nothing would be sent")
            elif not to:
                add(False, "Patient link", "no phone in PID-13 or on file: the patient would get no link")
            else:
                add(None, "Patient link", f"a link to this study would be sent by WhatsApp to {to}, "
                                          f"valid {portal_link_days(config)} days")
                add(bool(base), "Portal Base URL", base or "not set: no link can be made")
                add(twilio, "WhatsApp", "Twilio configured" if twilio else "Twilio not configured: the message would not be sent")
        elif existing and seen:
            add(None, "Portal account", "exists, and this study was already received — nothing would change")
        elif existing:
            add(None, "Portal account", f"exists — accession would change from {existing[0] or '—'} to {acc or '—'}; "
                                        "password unchanged, no WhatsApp")
        elif phone:
            add(None, "Portal account", f"new — a password would be generated and sent by WhatsApp to {phone}")
            add(twilio, "WhatsApp", "Twilio configured" if twilio else "Twilio not configured: the message would not be sent")
        else:
            add(False, "Portal account", "new — but no phone in PID-13, so the patient would get no password")
    add(None, "Dry run", "nothing was saved or sent")
    return checks


@portal_admin_bp.route("/admin/portal/dry-run", methods=["POST"])
@login_required
def portal_dry_run():
    """Show what the live settings would do. Sends nothing to the PACS or Twilio, saves nothing."""
    _require_portal_access()
    data = request.get_json(silent=True) or {}
    kind = data.get("kind")
    try:
        if kind == "pacs":
            return jsonify({"checks": _dry_run_pacs(data.get("accession", ""))})
        if kind == "hl7":
            return jsonify({"checks": _dry_run_hl7(data.get("message", ""))})
    except Exception as e:
        db.session.rollback()
        logger.error(f"Dry run ({kind}) failed: {e}")
        return jsonify({"checks": [{"ok": False, "label": "Dry run error", "detail": str(e)[:300]}]}), 500
    return jsonify({"error": "unknown dry run"}), 400
