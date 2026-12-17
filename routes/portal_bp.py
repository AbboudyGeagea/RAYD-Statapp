"""
routes/portal_bp.py
-------------------
Patient Portal — patient links, signed viewer link, HL7 ORM hook, WhatsApp dispatch.

Patient access (patient_access setting):
    link      each study gets a personal link (/portal/v/<token>), sent by
              WhatsApp, that opens it without a login until it expires. The
              username/password page is off.
    password  the patient logs in at /portal with the MRN and a password.

Wire up in registry.py:
    from routes.portal_bp import portal_bp
    app.register_blueprint(portal_bp)

Add to requirements.txt:
    twilio==8.5.0

Viewer link contract (what the PACS viewer must check):
    payload   = f"{accession}|{mrn}|{expires}|{nonce}"
    signature = hex(HMAC-SHA256(viewer_signing_secret, payload))
    The viewer opens that one study, without a login, only if the signature
    matches and the current Unix time is before `expires`. It should also
    refuse a nonce it has already seen. The URL is built from
    viewer_url_template, e.g.
      https://pacs.example/viewer?acc={accession}&mrn={mrn}&exp={expires}&n={nonce}&sig={signature}
    No shared viewer account ever reaches the patient's browser, and
    changing the accession breaks the signature.

PACS relay (for a viewer that only opens from a login URL it cannot sign-check,
e.g. https://pacs/Portal?user_name=..&password=..&accession_number=..):
    Set pacs_url_template (+ pacs_username / pacs_password). After login the
    patient gets a one-time ticket on the viewer port (nginx, 8443), which
    becomes a viewer session cookie. At that moment RAYD logs in to the PACS
    itself (utils/pacs_login.py) and gives the browser only the opened PACS
    session and the viewer address without the account. nginx asks
    /portal/viewer-auth on every viewer request and forwards it to the PACS,
    except the viewer page itself: some viewers want the account in that page's
    link every time, so /portal/viewer-page fetches it and removes the account.
    This mode wins over the signed link when both are configured.
"""

import re
import hmac
import time
import secrets
import string
import hashlib
import logging
from urllib.parse import quote, urlsplit, parse_qs
from flask import Blueprint, current_app, render_template, request, redirect, session, url_for, make_response
from sqlalchemy import text
from werkzeug.security import generate_password_hash, check_password_hash
from db import db
from utils.pacs_login import fetch_viewer_page, open_pacs_session, same_page_key, PacsLoginError

logger = logging.getLogger("PATIENT_PORTAL")
portal_bp = Blueprint("portal", __name__)

_MAX_FAILED_LOGINS       = 10       # then the account locks ...
_LOCKOUT_MINUTES         = 15       # ... for this long
_PATIENT_SESSION_SECONDS = 15 * 60  # a patient session only exists to reach the viewer
_VIEWER_LINK_TTL_DEFAULT = 300

# Checked when the username is unknown, so a miss takes as long as a hit.
_DUMMY_HASH = generate_password_hash(secrets.token_hex(16), method='pbkdf2:sha256')


# ─────────────────────────────────────────────
#  HELPERS
# ─────────────────────────────────────────────

PORTAL_ENCRYPTED_KEYS = frozenset({'viewer_signing_secret', 'twilio_auth_token', 'pacs_password'})

# PACS relay (see module docstring)
VIEWER_PROXY_PORT       = 8443           # nginx viewer port (docker-compose.yml)
_VIEWER_SESSION_SECONDS = 60 * 60        # how long a patient may stay in the viewer
_VIEWER_COOKIE          = 'rayd_viewer'
_APP_URL                = 'http://rayd-app:8080'   # this app, as nginx names it
_VIEWER_PAGE_URL        = _APP_URL + '/portal/viewer-page'
_VIEWER_ENDED_URL       = _APP_URL + '/portal/viewer-ended'
_VIEWER_FRAME_PATH      = '/_rayd/images'  # viewer port address that shows the viewer in a frame

_LINK_DAYS_DEFAULT = 30
_LINK_MESSAGE      = ('Hello, this is your personal link to your radiology images from {hospital_name}. '
                      'Please do not share it: {link}')
_PASSWORD_MESSAGE  = ('Hello, your radiology exam at {hospital_name} is registered. View your images at {portal_url} '
                      'with username {username} and password {password}.')
# Chat apps open a link to build its preview: they must not start a viewer session.
_PREVIEW_BOTS = re.compile(r'whatsapp/|facebookexternalhit|telegrambot|twitterbot|slackbot|skypeuripreview|'
                           r'bingpreview|googlebot|crawler|spider', re.I)


def _get_config():
    """Load all portal_config entries into a dict, decrypting sensitive fields."""
    from utils.crypto import decrypt as _dec
    rows = db.session.execute(
        text("SELECT config_key, config_value FROM portal_config")
    ).fetchall()
    return {
        r[0]: (_dec(r[1]) if r[0] in PORTAL_ENCRYPTED_KEYS else (r[1] or ''))
        for r in rows
    }


def _generate_password(length=12):
    """Generate a cryptographically random password — mixed case + digits, no ambiguous chars."""
    chars = (
        string.ascii_uppercase.replace('O', '').replace('I', '') +
        string.ascii_lowercase.replace('l', '').replace('o', '') +
        string.digits.replace('0', '').replace('1', '')
    )
    return ''.join(secrets.choice(chars) for _ in range(length))


def _fill(template, values):
    """
    Replace {key} for the given keys only. Never str.format(): its {x.attr}
    and {x[i]} syntax lets whoever writes the template read Python objects.
    """
    return re.sub(r'\{(\w+)\}', lambda m: str(values.get(m.group(1), m.group(0))), template or '')


def _password_ok(stored_hash, password):
    try:
        return check_password_hash(stored_hash or _DUMMY_HASH, password)
    except ValueError:
        # Placeholder hash from migration 0023 (old plaintext row): needs a reset.
        return False


def _mask(value):
    """Last 3 characters only — logs carry no phone number or MRN in clear."""
    s = str(value or '')
    return '***' + s[-3:] if len(s) > 3 else '***'


def _mask_digits(message):
    """Twilio errors quote the phone number; hide any long digit run."""
    return re.sub(r'\+?\d[\d \-]{5,}\d', '***', str(message))


def viewer_link_ttl(config):
    try:
        ttl = int(config.get('viewer_link_ttl_seconds') or _VIEWER_LINK_TTL_DEFAULT)
    except ValueError:
        ttl = _VIEWER_LINK_TTL_DEFAULT
    return max(30, min(ttl, 3600))


def link_access(config):
    """True: patients use personal links. False: username and password page."""
    return (config.get('patient_access') or 'link') != 'password'


def portal_link_days(config):
    try:
        days = int(config.get('portal_link_days') or _LINK_DAYS_DEFAULT)
    except ValueError:
        days = _LINK_DAYS_DEFAULT
    return max(1, min(days, 365))


def create_study_link(portal_user_id, accession, config):
    """
    New personal link to one study: (link id, address). The address exists only
    here: the table keeps its hash. (None, None) without a Portal Base URL or study.
    """
    base = (config.get('portal_base_url') or '').strip().rstrip('/')
    if not base or not accession:
        return None, None
    token = secrets.token_urlsafe(24)
    link_id = db.session.execute(text("""
        INSERT INTO portal_links (portal_user_id, accession_number, token_hash, expires_at)
        VALUES (:uid, :acc, :th, NOW() + make_interval(days => :days))
        RETURNING id
    """), {"uid": portal_user_id, "acc": accession, "th": _token_hash(token),
           "days": portal_link_days(config)}).scalar()
    db.session.commit()
    return link_id, f"{base}/portal/v/{token}"


def revoke_study_links(portal_user_id):
    """All links of a patient stop working, and any open viewer closes."""
    for table in ('portal_links', 'portal_viewer_sessions'):
        db.session.execute(text(f"DELETE FROM {table} WHERE portal_user_id = :id"), {"id": portal_user_id})
    db.session.commit()


def send_study_link(portal_user_id, accession, config):
    """Create a link to the study and send it. Returns (sent, error, address)."""
    user = db.session.execute(text(
        "SELECT mrn, full_name, phone FROM patient_portal_users WHERE id = :id"), {"id": portal_user_id}).fetchone()
    link_id, link = create_study_link(portal_user_id, accession, config)
    if not link:
        return False, ("No study is linked to this patient yet" if not accession
                       else "Set the Portal Base URL in Configuration first"), None
    if not user.phone:
        return False, "No phone number on file", link
    sent, error = _send_whatsapp(user.phone, user.mrn, config, link=link, name=user.full_name)
    if sent:
        db.session.execute(text("UPDATE portal_links SET sent_at = NOW() WHERE id = :id"), {"id": link_id})
        db.session.execute(text("""
            UPDATE patient_portal_users SET whatsapp_sent = TRUE, whatsapp_sent_at = NOW() WHERE id = :id
        """), {"id": portal_user_id})
        db.session.commit()
    return sent, error, link


def build_viewer_link(config, accession, mrn, now=None):
    """Signed, expiring link to one study (contract in the module docstring). None if not configured."""
    template = (config.get('viewer_url_template') or '').strip()
    secret   = config.get('viewer_signing_secret') or ''
    if not template or not secret or not accession:
        return None
    expires   = int((now if now is not None else time.time()) + viewer_link_ttl(config))
    nonce     = secrets.token_hex(16)
    payload   = f"{accession}|{mrn}|{expires}|{nonce}"
    signature = hmac.new(secret.encode(), payload.encode(), hashlib.sha256).hexdigest()
    values = {
        'accession': accession, 'mrn': mrn or '', 'expires': expires,
        'nonce': nonce, 'signature': signature,
    }
    return _fill(template, {k: quote(str(v), safe='') for k, v in values.items()})


def pacs_proxy_enabled(config):
    return bool((config.get('pacs_url_template') or '').strip())


def build_pacs_login_url(config, accession, mrn):
    """The PACS login URL, with the account in it. Server side only: never send it to a browser."""
    values = {
        'username': config.get('pacs_username') or '', 'password': config.get('pacs_password') or '',
        'accession': accession, 'mrn': mrn or '',
    }
    return _fill(config['pacs_url_template'].strip(), {k: quote(str(v), safe='') for k, v in values.items()})


def pacs_template_parts(template):
    """
    (origin, path, id_keys) of the PACS login URL template. id_keys maps each
    query parameter that carries {accession} or {mrn} (lower-cased name) to
    'accession' or 'mrn'.
    """
    u = urlsplit((template or '').strip())
    id_keys = {}
    for key, values in parse_qs(u.query, keep_blank_values=True).items():
        if '{accession}' in values[0]:
            id_keys[key.lower()] = 'accession'
        elif '{mrn}' in values[0]:
            id_keys[key.lower()] = 'mrn'
    return f"{u.scheme}://{u.netloc}", (u.path or '/'), id_keys


def _token_hash(token):
    return hashlib.sha256(token.encode()).hexdigest()


def _config_value(key):
    """One unencrypted portal setting, without loading (and decrypting) them all."""
    return db.session.execute(
        text("SELECT config_value FROM portal_config WHERE config_key = :k"), {"k": key}
    ).scalar() or ''


def _portal_login_url(config):
    base = (config.get('portal_base_url') or '').strip().rstrip('/') or f"https://{request.host.split(':')[0]}"
    return base + '/portal'


def _viewer_public_base(config):
    base = (config.get('pacs_proxy_public_url') or '').strip().rstrip('/')
    return base or f"https://{request.host.split(':')[0]}:{VIEWER_PROXY_PORT}"


def _parse_pid_from_hl7(raw_message):
    """
    Extract MRN, full name, and phone from PID segment of raw HL7 message.
    PID-3  → MRN
    PID-5  → Name (family^given^middle)
    PID-13 → Phone (first XTN component)
    """
    mrn = full_name = phone = None
    try:
        for line in raw_message.replace('\r', '\n').split('\n'):
            line = line.strip()
            if not line.startswith('PID'):
                continue
            fields = line.split('|')

            # MRN — PID-3 (index 3), take first CX component before ^
            if len(fields) > 3 and fields[3]:
                mrn = fields[3].split('^')[0].strip()

            # Name — PID-5 (index 5): family^given^middle
            if len(fields) > 5 and fields[5]:
                parts = fields[5].split('^')
                family  = parts[0].strip() if len(parts) > 0 else ''
                given   = parts[1].strip() if len(parts) > 1 else ''
                middle  = parts[2].strip() if len(parts) > 2 else ''
                full_name = ' '.join(filter(None, [given, middle, family])).strip()

            # Phone — PID-13 (index 13): take raw value, clean to E.164
            if len(fields) > 13 and fields[13]:
                raw_phone = fields[13].split('^')[0].strip()
                # Normalize to E.164: keep digits + leading +
                digits = re.sub(r'[^\d+]', '', raw_phone)
                if digits and not digits.startswith('+'):
                    digits = '+' + digits
                phone = digits if len(digits) >= 10 else None
            break
    except Exception as e:
        logger.warning(f"PID parse error: {e}")
    return mrn, full_name, phone


def whatsapp_text(config, mrn, password='', link='', name=None):
    """The message a patient gets. A template without the link (or password) would be useless: the default replaces it."""
    template = config.get('whatsapp_message_template') or ''
    if link and '{link}' not in template:
        template = _LINK_MESSAGE
    elif not link and '{password}' not in template:
        template = _PASSWORD_MESSAGE
    return _fill(template, {
        'name':          name or mrn,
        'portal_url':    (config.get('portal_base_url') or '').rstrip('/') + '/portal',
        'link':          link,
        'username':      mrn,
        'password':      password,
        'hospital_name': config.get('hospital_name') or 'Our Hospital',
    })


def _send_whatsapp(phone, mrn, config, password='', link='', name=None):
    """
    Fire WhatsApp message via Twilio: a personal link, or a username and password.
    Returns (success: bool, error: str|None)
    """
    try:
        from twilio.rest import Client

        sid        = config.get('twilio_account_sid', '').strip()
        token      = config.get('twilio_auth_token', '').strip()
        from_num   = config.get('twilio_whatsapp_from', '').strip()

        if not all([sid, token, from_num]):
            logger.warning("Twilio credentials not configured — WhatsApp not sent.")
            return False, "Twilio not configured"

        client = Client(sid, token)
        client.messages.create(
            body=whatsapp_text(config, mrn, password, link, name),
            from_=f"whatsapp:{from_num}" if not from_num.startswith('whatsapp:') else from_num,
            to=f"whatsapp:{phone}"
        )
        logger.info(f"WhatsApp sent to {_mask(phone)}")
        return True, None

    except Exception as e:
        err = _mask_digits(e)
        logger.error(f"WhatsApp send failed for {_mask(phone)}: {err}")
        return False, err


# ─────────────────────────────────────────────
#  HL7 HOOK — called from hl7_listener.py
#  after every ORM message is stored
# ─────────────────────────────────────────────

def process_orm_for_portal(raw_message, accession_number, repeat=False):
    """
    Called by the HL7 listener after storing an ORM message: an order from the
    RIS/HIS, or a study completion (SCN) from the PACS.
    Parses PID, upserts patient_portal_users, sends WhatsApp.

    repeat: this study's SCN was received before. An existing account is then
    left alone, so editing an old study never takes the patient back to it.

    With personal links, every study gets one message: the first time it is
    seen with a phone number. A later message for the same study sends nothing
    unless the first send failed.

    Usage in hl7_listener.py (inside the ORM handler, after INSERT):
        from routes.portal_bp import process_orm_for_portal
        process_orm_for_portal(raw_message, accession_number)
    """
    mrn = None  # initialised before try so the except block can reference it safely
    try:
        mrn, full_name, phone = _parse_pid_from_hl7(raw_message)

        if not mrn:
            logger.warning("ORM portal hook: no MRN found in PID segment.")
            return

        if repeat and db.session.execute(
                text("SELECT 1 FROM patient_portal_users WHERE mrn = :m"), {"m": mrn}).fetchone():
            logger.info(f"Portal: repeated SCN for {_mask(mrn)}, account left as is")
            return

        config = _get_config()

        # Atomically upsert the portal user record.
        # Always generate a password upfront; for existing rows the ON CONFLICT SET
        # clause deliberately omits password_hash, so the generated value is never
        # applied and the existing patient's login is preserved.
        password = _generate_password()
        pwd_hash = generate_password_hash(password, method='pbkdf2:sha256')

        result = db.session.execute(text("""
            INSERT INTO patient_portal_users
                (mrn, full_name, phone, accession_number, username, password_hash)
            VALUES
                (:mrn, :name, :phone, :acc, :mrn, :pwd)
            ON CONFLICT (mrn) DO UPDATE SET
                accession_number = COALESCE(NULLIF(EXCLUDED.accession_number, ''), patient_portal_users.accession_number),
                phone            = COALESCE(EXCLUDED.phone, patient_portal_users.phone),
                full_name        = COALESCE(EXCLUDED.full_name, patient_portal_users.full_name),
                updated_at       = NOW()
            RETURNING (xmax = 0) AS is_new_row, id, phone, is_active
        """), {
            "mrn": mrn, "name": full_name, "phone": phone,
            "acc": accession_number, "pwd": pwd_hash
        })
        row = result.fetchone()
        is_new = bool(row[0]) if row else True
        db.session.commit()

        if link_access(config):
            _send_link_once(row, accession_number, raw_message, config)
            return

        if not is_new:
            # Existing patient — credentials unchanged, no WhatsApp needed.
            logger.info(f"Portal: new accession for existing patient {_mask(mrn)} (no password change)")
            return

        # Send WhatsApp only for newly created patients (and only if phone is available)
        if phone:
            success, err = _send_whatsapp(phone, mrn, config, password=password)
            if success:
                db.session.execute(text("""
                    UPDATE patient_portal_users
                    SET whatsapp_sent = TRUE, whatsapp_sent_at = NOW()
                    WHERE mrn = :mrn
                """), {"mrn": mrn})
                db.session.commit()
        else:
            logger.warning(f"No phone for patient {_mask(mrn)} — WhatsApp skipped.")

    except Exception as e:
        logger.error(f"Portal ORM hook error for patient {_mask(mrn)}: {_mask_digits(e)}")
        db.session.rollback()
        # Persist to dead-letter table so the hook can be retried or investigated.
        try:
            db.session.execute(text("""
                INSERT INTO portal_failed_hooks
                    (mrn, accession_number, raw_message, error_message)
                VALUES (:mrn, :acc, :msg, :err)
            """), {
                "mrn": mrn,
                "acc": accession_number,
                "msg": (raw_message or "")[:4000],
                "err": str(e)[:500],
            })
            db.session.commit()
        except Exception:
            db.session.rollback()


def _send_link_once(user, accession, raw_message, config):
    """First message about a study with a phone on file: send its link. user: id, phone, is_active."""
    if re.search(r'(?:^|[\r\n])ORC\|(?:CA|OC|DC|CR)\b', raw_message or ''):
        return      # a cancelled order
    if not accession or not user.phone or not user.is_active:
        logger.warning("Portal: no link sent (the message or account has no accession or phone, or is deactivated)")
        return
    already = db.session.execute(text("""
        SELECT 1 FROM portal_links WHERE portal_user_id = :id AND accession_number = :acc AND sent_at IS NOT NULL LIMIT 1
    """), {"id": user.id, "acc": accession}).fetchone()
    if already:
        return
    sent, error, _ = send_study_link(user.id, accession, config)
    if not sent:
        # Nobody has this link's address: drop it. The study's next message, or staff, sends another.
        logger.warning(f"Portal: link not sent: {error}")
        db.session.execute(text("""
            DELETE FROM portal_links WHERE portal_user_id = :id AND accession_number = :acc AND sent_at IS NULL AND opened_at IS NULL
        """), {"id": user.id, "acc": accession})
        db.session.commit()


# ─────────────────────────────────────────────
#  PATIENT-FACING ROUTES
# ─────────────────────────────────────────────

def _notice(config, title, message, status=200):
    return render_template("portal_notice.html", config=config, title=title, message=message), status


def _link_notice(config):
    return _notice(config, "Open your personal link",
                   "To see your images, open the link we sent to your phone by WhatsApp. "
                   "If you did not receive it, please contact the radiology department.")


def _end_patient_session():
    for key in ('portal_uid', 'portal_login_at'):
        session.pop(key, None)


@portal_bp.after_request
def _no_store(response):
    # Patient pages and the signed viewer redirect must never be cached.
    response.headers['Cache-Control'] = 'no-store'
    return response


@portal_bp.route("/portal", methods=["GET", "POST"])
def portal_login():
    """Patient login page — username (MRN) + password. Off while patients use personal links."""
    config = _get_config()
    if link_access(config):
        return _link_notice(config)
    error  = None

    if request.method == "POST":
        username = request.form.get("username", "").strip()
        password = request.form.get("password", "").strip()

        row = db.session.execute(text("""
            SELECT id, password_hash, is_active,
                   (locked_until IS NOT NULL AND locked_until > NOW()) AS locked
            FROM patient_portal_users
            WHERE username = :u
        """), {"u": username}).fetchone()

        if row and row.locked:
            error = f"Too many failed attempts. Please wait {_LOCKOUT_MINUTES} minutes and try again."
        else:
            pw_ok = _password_ok(row.password_hash if row else None, password)
            if not row or not pw_ok:
                error = "Invalid username or password."
                if row:
                    db.session.execute(text("""
                        UPDATE patient_portal_users
                        SET failed_login_count = CASE WHEN failed_login_count + 1 >= :max
                                                      THEN 0 ELSE failed_login_count + 1 END,
                            locked_until       = CASE WHEN failed_login_count + 1 >= :max
                                                      THEN NOW() + make_interval(mins => :mins)
                                                      ELSE locked_until END
                        WHERE id = :id
                    """), {"id": row.id, "max": _MAX_FAILED_LOGINS, "mins": _LOCKOUT_MINUTES})
                    db.session.commit()
            elif not row.is_active:
                error = "Your account has been deactivated. Please contact the radiology department."
            else:
                db.session.execute(text("""
                    UPDATE patient_portal_users
                    SET last_login = NOW(), failed_login_count = 0, locked_until = NULL
                    WHERE id = :id
                """), {"id": row.id})
                db.session.commit()

                # Fresh session: nothing carried over from before the login.
                session.clear()
                session['portal_uid']      = row.id
                session['portal_login_at'] = int(time.time())
                return redirect(url_for("portal.portal_redirect"))

    return render_template("patient_portal.html",
                           error=error,
                           config=config)


@portal_bp.route("/portal/v/<token>")
def open_study_link(token):
    """A patient's personal link: open its study, no login."""
    config = _get_config()
    if not link_access(config):
        return redirect(url_for("portal.portal_login"))
    if request.method == 'HEAD' or _PREVIEW_BOTS.search(request.headers.get('User-Agent', '')):
        return _notice(config, "Your radiology images", "Open this link in your browser to see your images.")
    row = db.session.execute(text("""
        UPDATE portal_links l SET opened_at = NOW()
        FROM patient_portal_users u
        WHERE l.token_hash = :th AND l.expires_at > NOW() AND u.id = l.portal_user_id AND u.is_active
        RETURNING u.id, u.mrn, l.accession_number
    """), {"th": _token_hash(token)}).fetchone()
    if row:
        db.session.execute(text("UPDATE patient_portal_users SET last_login = NOW() WHERE id = :id"), {"id": row.id})
    db.session.commit()
    if not row:
        return _notice(config, "This link no longer works",
                       "It may have expired or been replaced by a newer one. "
                       "Please contact the radiology department for a new link.", 404)
    return _open_study(row.id, row.mrn, row.accession_number, config)


@portal_bp.route("/portal/view")
def portal_redirect():
    """Send the logged-in patient to their own study through a signed, expiring link."""
    uid      = session.get('portal_uid')
    login_at = session.get('portal_login_at', 0)
    if not uid or time.time() - login_at > _PATIENT_SESSION_SECONDS:
        _end_patient_session()
        return redirect(url_for("portal.portal_login"))

    row = db.session.execute(text("""
        SELECT mrn, accession_number, is_active
        FROM patient_portal_users WHERE id = :id
    """), {"id": uid}).fetchone()
    if not row or not row.is_active:
        _end_patient_session()
        return redirect(url_for("portal.portal_login"))

    config = _get_config()
    if link_access(config):
        _end_patient_session()
        return redirect(url_for("portal.portal_login"))
    return _open_study(uid, row.mrn, row.accession_number, config)


def _open_study(uid, mrn, accession, config):
    """Send the browser to the study: through the viewer port, or a signed viewer link."""
    if pacs_proxy_enabled(config):
        if not accession:
            return "No study is linked to your account yet. Please contact the radiology department.", 503
        # One-time ticket, opened on the viewer port (viewer_open below).
        ticket = secrets.token_urlsafe(32)
        db.session.execute(text("""
            DELETE FROM portal_viewer_sessions
            WHERE ticket_expires_at < NOW() AND (session_expires_at IS NULL OR session_expires_at < NOW())
        """))
        db.session.execute(text("""
            INSERT INTO portal_viewer_sessions (portal_user_id, accession_number, mrn, ticket_hash, ticket_expires_at)
            VALUES (:uid, :acc, :mrn, :th, NOW() + make_interval(secs => :ttl))
        """), {"uid": uid, "acc": accession, "mrn": mrn,
               "th": _token_hash(ticket), "ttl": viewer_link_ttl(config)})
        db.session.commit()
        return redirect(f"{_viewer_public_base(config)}/_rayd/open?t={ticket}")

    link = build_viewer_link(config, accession, mrn)
    if not link:
        return "Viewer not configured. Please contact the radiology department.", 503
    return redirect(link)


def _pacs_request_headers():
    """As nginx relays the viewer: same browser, same forwarded address."""
    return {k: request.headers[k] for k in
            ('User-Agent', 'Accept', 'Accept-Language', 'X-Real-IP', 'X-Forwarded-For', 'X-Forwarded-Proto')
            if request.headers.get(k)}


def _images_unavailable(config, mrn, error):
    logger.error(f"PACS login failed for patient {_mask(mrn)}: {error}")
    return _notice(config, "Your images cannot be opened right now",
                   "Please try again in a few minutes, or contact the radiology department.", 502)


def _add_pacs_cookies(resp, cookies):
    for cookie in cookies:
        if not cookie.startswith(_VIEWER_COOKIE + '='):
            resp.headers.add('Set-Cookie', cookie)


def _viewer_session(token):
    """The open viewer session behind this cookie value, or None."""
    return db.session.execute(text("""
        SELECT s.id, s.accession_number, s.mrn, s.pacs_origin, s.pacs_location, s.pacs_login_paths
        FROM portal_viewer_sessions s
        JOIN patient_portal_users u ON u.id = s.portal_user_id
        WHERE s.session_hash = :sh AND s.session_expires_at > NOW() AND u.is_active
    """), {"sh": _token_hash(token)}).fetchone() if token else None


@portal_bp.route("/portal/viewer-open")
def viewer_open():
    """
    Viewer port (nginx /_rayd/open): use up the one-time ticket, log in to the
    PACS from here, then give the browser a viewer session cookie and the
    PACS's own session cookies, and show the viewer (viewer_frame).
    """
    config = _get_config()
    ticket = request.args.get('t', '')
    row = None
    if ticket and pacs_proxy_enabled(config):
        row = db.session.execute(text("""
            UPDATE portal_viewer_sessions SET ticket_hash = NULL
            WHERE ticket_hash = :th AND ticket_expires_at > NOW()
            RETURNING id, accession_number, mrn
        """), {"th": _token_hash(ticket)}).fetchone()
        db.session.commit()     # also frees the connection during the PACS login
    if not row:
        # Unknown, used or expired ticket: back to the portal login.
        return redirect(_portal_login_url(config))

    try:
        pacs = open_pacs_session(build_pacs_login_url(config, row.accession_number, row.mrn),
                                 config['pacs_url_template'].strip(), _pacs_request_headers())
    except PacsLoginError as e:
        return _images_unavailable(config, row.mrn, e)

    session_token = secrets.token_urlsafe(32)
    db.session.execute(text("""
        UPDATE portal_viewer_sessions
        SET session_hash = :sh, pacs_origin = :origin, pacs_location = :location, pacs_login_paths = :login_paths,
            session_expires_at = NOW() + make_interval(secs => :secs)
        WHERE id = :id
    """), {"sh": _token_hash(session_token), "origin": pacs.origin, "location": pacs.location,
           "login_paths": "\n".join(pacs.login_paths),
           "secs": _VIEWER_SESSION_SECONDS, "id": row.id})
    db.session.commit()

    resp = redirect(_VIEWER_FRAME_PATH)
    _add_pacs_cookies(resp, pacs.cookies)
    resp.set_cookie(_VIEWER_COOKIE, session_token, max_age=_VIEWER_SESSION_SECONDS,
                    secure=True, httponly=True, samesite='Lax', path='/')
    return resp


@portal_bp.route("/portal/viewer-auth")
def viewer_auth():
    """
    nginx auth_request target for every request on the viewer port. Internal:
    nginx answers 404 for this path from outside and strips the marker header
    from every public request.

    204 + X-Pacs-Target: where nginx forwards the request. The PACS origin, with
    the browser's own path and query, or viewer_page below for the viewer page.
    """
    if request.headers.get('X-Rayd-Auth-Request') != '1':
        return '', 404

    row = _viewer_session(request.cookies.get(_VIEWER_COOKIE, ''))
    template = _config_value('pacs_url_template').strip() if row else ''
    if not template:
        return '', 401

    origin, _, id_keys = pacs_template_parts(template)
    asked = urlsplit(request.headers.get('X-Original-URI', ''))
    query = parse_qs(asked.query, keep_blank_values=True)

    # The PACS session belongs to the portal's shared account: a request
    # naming another accession or MRN could open someone else's study.
    own = {'accession': row.accession_number or '', 'mrn': row.mrn or ''}
    for key, values in query.items():
        kind = id_keys.get(key.lower())
        if kind and any(v != own[kind] for v in values):
            logger.warning("Viewer request naming another %s refused", kind)
            return '', 403

    resp = make_response('', 204)
    if same_page_key(asked.path) in map(same_page_key, filter(None, (row.pacs_login_paths or '').split('\n'))):
        # The PACS's own login page: never for patients, who could try accounts on it.
        if request.headers.get('X-Original-Method') != 'GET':
            return '', 403
        resp.headers['X-Pacs-Target'] = _VIEWER_ENDED_URL
        return resp
    resp.headers['X-Pacs-Target'] = row.pacs_origin or origin
    if (row.pacs_location and request.headers.get('X-Original-Method') == 'GET'
            and same_page_key(asked.path) == same_page_key(urlsplit(row.pacs_location).path)):
        # Its relative links and scripts need the exact address, study included.
        exact = asked.query and asked.path == urlsplit(row.pacs_location).path
        resp.headers['X-Pacs-Target'] = _VIEWER_PAGE_URL + ('' if exact else '?move=1')
    return resp


@portal_bp.route("/portal/viewer-frame")
def viewer_frame():
    """
    Viewer port (nginx /_rayd/images): the viewer inside a full-window frame, so
    the address bar shows no accession. The viewer's scripts still find the
    address they expect in their own frame.
    """
    config = _get_config()
    row = _viewer_session(request.cookies.get(_VIEWER_COOKIE, ''))
    if not row or not row.pacs_location:
        return redirect(_portal_login_url(config))
    return render_template("portal_viewer_frame.html", hospital=config.get('hospital_name'), location=row.pacs_location)


@portal_bp.route("/portal/viewer-ended")
def viewer_ended():
    """Shown instead of the PACS login page: after "Sign out", or when the PACS session ended."""
    row = _viewer_session(request.headers.get('X-Rayd-Viewer', ''))
    if not row:
        return '', 404
    if request.headers.get('Sec-Fetch-Dest') in ('document', 'iframe', 'frame'):    # not an icon or a script
        db.session.execute(text("DELETE FROM portal_viewer_sessions WHERE id = :id"), {"id": row.id})
        db.session.commit()
    config = _get_config()
    page = make_response(_notice(config, "Your viewing session has ended",
                                 "To see your images again, open your link again." if link_access(config)
                                 else "To see your images again, log in again."))
    page.headers['X-Frame-Options'] = 'SAMEORIGIN'
    return page


@portal_bp.route("/portal/viewer-page")
def viewer_page():
    """
    The viewer page, fetched with the account in its link and returned without
    it. Reached only through the viewer port (nginx passes the viewer cookie in
    X-Rayd-Viewer). The study is the session's own: the browser's query is not used.
    """
    row = _viewer_session(request.headers.get('X-Rayd-Viewer', ''))
    if not row or not row.pacs_location:
        return '', 404
    if request.args.get('move'):
        return redirect(row.pacs_location)
    config = _get_config()
    if not pacs_proxy_enabled(config):
        return '', 404
    db.session.commit()     # frees the connection while the PACS answers

    cookies = {k: v for k, v in (c.split('=', 1) for c in (request.headers.get('Cookie') or '').split('; ') if '=' in c)
               if k not in (_VIEWER_COOKIE, current_app.config.get('SESSION_COOKIE_NAME', 'session'))}
    try:
        page = fetch_viewer_page(row.pacs_origin, row.pacs_location,
                                 build_pacs_login_url(config, row.accession_number, row.mrn),
                                 config['pacs_url_template'].strip(), _pacs_request_headers(), cookies)
    except PacsLoginError as e:
        return _images_unavailable(config, row.mrn, e)
    resp = make_response(page.body)
    del resp.headers['Content-Type']
    for k, v in page.headers:
        resp.headers.add(k, v)
    resp.headers.setdefault('Content-Type', 'text/html; charset=utf-8')
    resp.headers['X-Frame-Options'] = 'SAMEORIGIN'
    _add_pacs_cookies(resp, page.cookies)
    return resp


@portal_bp.route("/portal/logout")
def portal_logout():
    uid = session.get('portal_uid')
    if uid:
        db.session.execute(text("DELETE FROM portal_viewer_sessions WHERE portal_user_id = :id"), {"id": uid})
        db.session.commit()
    _end_patient_session()
    resp = redirect(url_for("portal.portal_login"))
    resp.delete_cookie(_VIEWER_COOKIE, path='/')
    return resp
