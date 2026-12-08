"""
hl7_listener.py
---------------
MLLP TCP listener on port 6661.
Accepts ORM^O01 messages, parses them, and stores into hl7_orders table.
Starts automatically as a daemon thread when the Flask app starts.
"""

import socket
import threading
import logging
import re
import time
import json
from datetime import datetime

logger = logging.getLogger("HL7_LISTENER")

# ── Dynamic field-map cache ───────────────────────────────────────────────────
# Loaded from the settings table, refreshed every 5 minutes.
# If the admin hasn't saved a custom map, we fall back to hardcoded parse logic.
_fm_cache = None          # type: list
_fm_loaded_at = 0.0       # type: float
_FM_TTL = 300  # seconds


def _load_field_map(app):
    """Fetch hl7_field_map from settings. Returns list of dicts or None."""
    try:
        with app.app_context():
            from sqlalchemy import text as _t
            from db import db as _db
            row = _db.session.execute(
                _t("SELECT value FROM settings WHERE key = 'hl7_field_map'")
            ).fetchone()
            if row:
                return json.loads(row[0])
    except Exception:
        pass
    return None


def _get_field_map(app):
    global _fm_cache, _fm_loaded_at
    if _fm_cache is None or (time.time() - _fm_loaded_at) > _FM_TTL:
        result = _load_field_map(app)
        if result is not None:
            _fm_cache = result
            _fm_loaded_at = time.time()
    return _fm_cache


_FM_DATE_COLS = {'message_datetime', 'date_of_birth', 'scheduled_datetime'}
_FM_NAME_COLS = {'patient_name', 'ordering_physician'}


def _apply_field_map(segments, parsed, field_map):
    """
    Overlay custom field-map entries on top of the hardcoded parsed dict.
    Only overwrites fields that produce a non-empty value, so the hardcoded
    fallbacks still apply for unmapped or empty positions.
    `segments` is {seg_name: raw_segment_string, ...}.
    """
    for m in field_map:
        seg_name = m.get('seg', '')
        fi       = m.get('fi', 0)
        ci       = m.get('ci', -1)
        db_col   = m.get('db', '')
        if not db_col or seg_name not in segments:
            continue
        fields = segments[seg_name].split('|')
        raw = fields[fi].strip() if fi < len(fields) else ''
        if ci >= 0:
            parts = raw.split('^')
            raw = parts[ci].strip() if ci < len(parts) else ''
        if not raw:
            continue
        if db_col in _FM_DATE_COLS:
            val = _parse_hl7_datetime(raw)
        elif db_col in _FM_NAME_COLS:
            val = _format_name(raw) or raw
        else:
            val = raw
        if val:
            parsed[db_col] = val
    return parsed


# ── MLLP framing constants ────────────────────────────────────────────────────
MLLP_START  = b'\x0b'          # Vertical Tab  — start of block
MLLP_END    = b'\x1c\x0d'      # FS + CR       — end of block
ACK_AA      = "AA"             # Application Accept
ACK_AE      = "AE"             # Application Error

# ── SQL ───────────────────────────────────────────────────────────────────────

# Modality of an order: HL7 modality field (OBR-24) > aetitle_modality_map row of the
# scheduled AE (OBR-19) > guess from the procedure code (IRM011 -> MR).
_MODALITY_EXPR = """COALESCE(
            :modality,
            (SELECT m.modality FROM aetitle_modality_map m
              WHERE UPPER(m.aetitle) = UPPER(:scheduled_ae) LIMIT 1),
            :modality_guess)"""

# New orders always arrive as AR (no scheduling step needed).
# arrived_at/arrived_by are set on first insert and never overwritten on conflict,
# so re-sent or duplicate HL7 messages won't reset the workflow state.
INSERT_SQL = f"""
    INSERT INTO hl7_orders (
        message_id, message_datetime, message_type,
        patient_id, patient_name, date_of_birth, gender,
        accession_number, placer_order_number,
        procedure_code, procedure_text,
        modality, scheduled_datetime,
        ordering_physician, order_status,
        patient_class, patient_location,
        raw_message, received_at,
        arrived_at, arrived_by,
        scheduled_ae, in_progress_at
    ) VALUES (
        :message_id, :message_datetime, :message_type,
        :patient_id, :patient_name, :date_of_birth, :gender,
        :accession_number, :placer_order_number,
        :procedure_code, :procedure_text,
        {_MODALITY_EXPR}, :scheduled_datetime,
        :ordering_physician, 'AR',
        :patient_class, :patient_location,
        :raw_message, :received_at,
        NOW(), 'HL7',
        :scheduled_ae, CASE WHEN :is_in_progress THEN :received_at END
    )
    ON CONFLICT (message_id) DO UPDATE SET
        scheduled_ae       = COALESCE(EXCLUDED.scheduled_ae, hl7_orders.scheduled_ae),
        in_progress_at     = COALESCE(hl7_orders.in_progress_at, EXCLUDED.in_progress_at),
        message_datetime   = EXCLUDED.message_datetime,
        patient_id         = EXCLUDED.patient_id,
        patient_name       = EXCLUDED.patient_name,
        date_of_birth      = EXCLUDED.date_of_birth,
        gender             = EXCLUDED.gender,
        accession_number   = EXCLUDED.accession_number,
        placer_order_number= EXCLUDED.placer_order_number,
        procedure_code     = EXCLUDED.procedure_code,
        procedure_text     = EXCLUDED.procedure_text,
        modality           = EXCLUDED.modality,
        scheduled_datetime = EXCLUDED.scheduled_datetime,
        ordering_physician = EXCLUDED.ordering_physician,
        patient_class      = EXCLUDED.patient_class,
        patient_location   = EXCLUDED.patient_location,
        raw_message        = EXCLUDED.raw_message,
        received_at        = EXCLUDED.received_at
"""

# The HIS sends one ORM per status change of the same order (new message ID each
# time), so a known accession updates its existing row instead of adding another:
# one order = one row, and the first arrival time (received_at) is kept for the
# waiting-time clock.  Status (AR/CM/CA…) is left to the workflow and PACS paths.
UPDATE_BY_ACCESSION_SQL = f"""
    UPDATE hl7_orders SET
        message_datetime   = :message_datetime,
        message_type       = :message_type,
        patient_id         = COALESCE(:patient_id, patient_id),
        patient_name       = COALESCE(:patient_name, patient_name),
        date_of_birth      = COALESCE(:date_of_birth, date_of_birth),
        gender             = COALESCE(:gender, gender),
        placer_order_number= COALESCE(:placer_order_number, placer_order_number),
        procedure_code     = COALESCE(:procedure_code, procedure_code),
        procedure_text     = COALESCE(:procedure_text, procedure_text),
        modality           = COALESCE({_MODALITY_EXPR}, modality),
        scheduled_datetime = COALESCE(:scheduled_datetime, scheduled_datetime),
        ordering_physician = COALESCE(:ordering_physician, ordering_physician),
        patient_class      = COALESCE(:patient_class, patient_class),
        patient_location   = COALESCE(:patient_location, patient_location),
        scheduled_ae       = COALESCE(:scheduled_ae, scheduled_ae),
        in_progress_at     = COALESCE(in_progress_at,
                                      CASE WHEN :is_in_progress THEN :received_at END),
        raw_message        = :raw_message
     WHERE id = (SELECT id FROM hl7_orders
                  WHERE accession_number = :accession_number
                    AND COALESCE(order_status, '') <> 'CA'
                  ORDER BY id DESC LIMIT 1)
    RETURNING id
"""

# Cancel an order when ORC-1 = 'CA' arrives from CHN/HIS.
# Matches by accession_number first, falls back to placer_order_number.
# Does not touch already-completed (CM) orders.
CANCEL_SQL = """
    UPDATE hl7_orders
       SET order_status = 'CA'
     WHERE (
               (:accession_number IS NOT NULL AND accession_number = :accession_number)
            OR (:placer_order_number IS NOT NULL AND placer_order_number = :placer_order_number)
           )
       AND order_status NOT IN ('CM', 'CA')
 RETURNING id, message_id
"""


PACS_AUTODONE_SQL = """
    UPDATE hl7_orders
       SET order_status = 'CM',
           done_at      = :pacs_done_at,
           done_by      = 'PACS',
           pacs_done_at = :pacs_done_at
     WHERE accession_number = :accession_number
       AND order_status    != 'CM'
 RETURNING modality, patient_id
"""

SCN_INSERT_SQL = """
    INSERT INTO hl7_scn_studies
        (accession_number, patient_id, patient_name, procedure_code,
         procedure_text, modality, original_storing_ae, patient_class, study_datetime)
    VALUES
        (:accession_number, :patient_id, :patient_name, :procedure_code,
         :procedure_text, :modality, :original_storing_ae, :patient_class, :study_datetime)
    ON CONFLICT (accession_number) DO UPDATE SET
        study_datetime = EXCLUDED.study_datetime,
        modality       = COALESCE(EXCLUDED.modality,      hl7_scn_studies.modality),
        patient_class  = COALESCE(EXCLUDED.patient_class, hl7_scn_studies.patient_class)
"""

# ── SCN (Study Content Notification) from the PACS ───────────────────────────
# One row per study (Study Instance UID). A repeated SCN for the same study only
# bumps last_seen_at, so study_datetime stays the time the images first arrived.
SCN_UPSERT_SQL = """
    INSERT INTO hl7_scn_studies
        (study_instance_uid, patient_id, patient_name, original_storing_ae,
         modality, study_datetime, last_seen_at, received_at, message_count)
    VALUES
        (:suid, :patient_id, :patient_name, :performed_ae,
         (SELECT m.modality FROM aetitle_modality_map m
           WHERE UPPER(m.aetitle) = UPPER(:performed_ae) LIMIT 1),
         :scn_at, :scn_at, :scn_at, 1)
    ON CONFLICT (study_instance_uid) DO UPDATE SET
        last_seen_at        = EXCLUDED.last_seen_at,
        message_count       = COALESCE(hl7_scn_studies.message_count, 1) + 1,
        original_storing_ae = COALESCE(hl7_scn_studies.original_storing_ae,
                                       EXCLUDED.original_storing_ae)
    RETURNING id, matched_order_id
"""

# Open orders of this patient that the study can belong to: not cancelled, no
# images yet, ordered at most 36 h before the images and scheduled no later than
# 12 h after them (pre-booked orders arrive days early, so the scheduled time
# also counts as recent).
_SCN_CANDIDATE_WHERE = """
       patient_id = :patient_id
   AND images_at IS NULL
   AND COALESCE(order_status, '') <> 'CA'
   AND (message_type IS NULL OR message_type NOT LIKE 'ADT%')
   AND GREATEST(received_at, scheduled_datetime) >= CAST(:scn_at AS TIMESTAMP) - INTERVAL '36 hours'
   AND received_at <= CAST(:scn_at AS TIMESTAMP) + INTERVAL '10 minutes'
   AND COALESCE(scheduled_datetime, received_at) <= CAST(:scn_at AS TIMESTAMP) + INTERVAL '12 hours'
"""

# Best match: the order scheduled on the AE that sent the images, else the one
# whose scheduled/arrival time is closest to the images.
SCN_MATCH_SQL = f"""
    SELECT id, scheduled_ae, modality, accession_number,
           procedure_code, procedure_text, patient_name, patient_class
      FROM hl7_orders
     WHERE {_SCN_CANDIDATE_WHERE}
     ORDER BY (UPPER(COALESCE(scheduled_ae, '')) = UPPER(COALESCE(:performed_ae, '-'))) DESC,
              ABS(EXTRACT(EPOCH FROM (CAST(:scn_at AS TIMESTAMP)
                                      - COALESCE(scheduled_datetime, received_at)))) ASC,
              id ASC
     LIMIT 1
"""

# Stop the wait clock on the matched order, and on the patient's other open orders
# scheduled on the same AE in the same window (several exams, one session).
SCN_CLOSE_SQL = f"""
    UPDATE hl7_orders
       SET images_at          = :scn_at,
           performed_ae       = :performed_ae,
           -- an order with no modality (AE not mapped yet, no known code prefix)
           -- takes the one of the device the images came from
           modality           = COALESCE(modality,
                                         (SELECT m.modality FROM aetitle_modality_map m
                                           WHERE UPPER(m.aetitle) = UPPER(:performed_ae) LIMIT 1)),
           study_instance_uid = :suid,
           order_status       = 'CM',
           done_at            = COALESCE(done_at, :scn_at),
           done_by            = COALESCE(done_by, 'PACS'),
           pacs_done_at       = COALESCE(pacs_done_at, :scn_at)
     WHERE id = :order_id
        OR (:match_ae IS NOT NULL AND scheduled_ae = :match_ae AND {_SCN_CANDIDATE_WHERE})
"""

SCN_LINK_SQL = """
    UPDATE hl7_scn_studies s
       SET matched_order_id = :order_id,
           modality         = COALESCE(s.modality, :modality),
           procedure_code   = COALESCE(s.procedure_code, :procedure_code),
           procedure_text   = COALESCE(s.procedure_text, :procedure_text),
           patient_name     = COALESCE(s.patient_name, :patient_name),
           patient_class    = COALESCE(s.patient_class, :patient_class),
           accession_number = CASE
               WHEN s.accession_number IS NULL AND NOT EXISTS (
                    SELECT 1 FROM hl7_scn_studies x WHERE x.accession_number = :accession_number)
               THEN :accession_number ELSE s.accession_number END
     WHERE s.id = :scn_id
"""

# Same patient, same modality, accession numeric value within ±5, not already done.
PACS_NEIGHBOUR_SQL = """
    UPDATE hl7_orders
       SET order_status = 'CM',
           done_at      = :pacs_done_at,
           done_by      = 'PACS',
           pacs_done_at = :pacs_done_at
     WHERE patient_id    = :patient_id
       AND modality      = :modality
       AND order_status != 'CM'
       AND accession_number != :accession_number
       AND REGEXP_REPLACE(accession_number, '[^0-9]', '', 'g') ~ '^[0-9]+$'
       AND CAST(REGEXP_REPLACE(accession_number, '[^0-9]', '', 'g') AS BIGINT)
           BETWEEN CAST(REGEXP_REPLACE(:accession_number, '[^0-9]', '', 'g') AS BIGINT) - 5
               AND CAST(REGEXP_REPLACE(:accession_number, '[^0-9]', '', 'g') AS BIGINT) + 5
"""

# ── HL7 helpers ───────────────────────────────────────────────────────────────

def _seg(segments, name):
    """Return first matching segment as a list of fields, or []."""
    for s in segments:
        if s.startswith(name + '|'):
            return s.split('|')
    return []

def _field(seg, index, default=None):
    """Safely get a field from a segment by index."""
    try:
        val = seg[index].strip()
        return val if val else default
    except IndexError:
        return default

def _parse_hl7_datetime(val):
    """Parse HL7 datetime string (YYYYMMDDHHMMSS or YYYYMMDD) to datetime."""
    if not val:
        return None
    val = val.strip().split('+')[0].split('-')[0]  # strip timezone
    try:
        if len(val) >= 14: return datetime.strptime(val[:14], '%Y%m%d%H%M%S')
        if len(val) >= 12: return datetime.strptime(val[:12], '%Y%m%d%H%M')
        if len(val) >= 8:  return datetime.strptime(val[:8],  '%Y%m%d')
    except Exception:
        pass
    return None

def _format_name(raw):
    """
    Convert HL7 XPN to readable name.
    Handles: Last^First^Mid  and  ID^^Full Name  formats.
    """
    if not raw:
        return None
    parts = [p.strip() for p in raw.split('^')]
    # Format: ID^^Full Name (e.g. ORC-12: ID2^^Jihad Falou)
    if len(parts) >= 3 and not parts[1] and parts[2]:
        return parts[2]
    # Format: numeric ID^Last^First (XCN, e.g. ORC-12: 145^DR SOUMAHORO EPSE DOUMBIA^)
    if len(parts) >= 2 and parts[0].isdigit():
        parts = parts[1:]
    # Format: Last^First^Mid (e.g. PID-5: KHALIL^ROUAIDA^FAYSAL)
    last  = parts[0] if len(parts) > 0 else ''
    first = parts[1] if len(parts) > 1 else ''
    mid   = parts[2] if len(parts) > 2 else ''
    name  = ' '.join(filter(None, [first, mid, last]))
    return name or None

def _component(field_val, index, default=None):
    """Get a sub-component from a field value (split by ^)."""
    if not field_val:
        return default
    parts = field_val.split('^')
    try:
        val = parts[index].strip()
        return val if val else default
    except IndexError:
        return default

_DICOM_MODALITIES = {
    'CT', 'MR', 'US', 'CR', 'DX', 'DR', 'MG', 'NM', 'PT', 'XA', 'RF', 'OT',
    'BMD', 'DXA', 'PX', 'IO', 'ES', 'SR', 'RG', 'XR', 'OP', 'ECG',
}

# French procedure-code prefixes (Farah: IRM011 = IRM RACHIS CERVICALE).
# Only used when neither OBR-24 nor aetitle_modality_map gives the modality.
_PROC_PREFIX_MODALITY = (
    ('IRM', 'MR'), ('TDM', 'CT'), ('SCAN', 'CT'), ('ECHO', 'US'), ('ECO', 'US'),
    ('MAMMO', 'MG'), ('MAM', 'MG'), ('DMO', 'BMD'), ('OSTEO', 'BMD'),
    ('RX', 'CR'), ('RAD', 'CR'),
)


def _valid_modality(value):
    """The upper-cased DICOM modality in value, None for anything else (UKN, AE titles)."""
    v = (value or '').strip().upper()
    return v if v in _DICOM_MODALITIES else None


def _guess_modality(procedure_code, procedure_text):
    for val in (procedure_code, procedure_text):
        v = (val or '').strip().upper()
        for prefix, mod in _PROC_PREFIX_MODALITY:
            if v.startswith(prefix):
                return mod
    return None


# hl7_oru_reports has no natural key: a re-sent identical report (same patient,
# result time and text) is skipped instead of stored twice.  Accession is left
# out on purpose: at Farah it is inferred, and a resend may infer another one.
ORU_INSERT_SQL = """
    INSERT INTO hl7_oru_reports
        (procedure_code, procedure_name, modality, physician_id,
         patient_id, accession_number,
         report_text, impression_text, result_datetime, received_at)
    SELECT :procedure_code, :procedure_name, :modality, :physician_id,
           :patient_id, :accession_number,
           :report_text, :impression_text, :result_datetime, :received_at
     WHERE NOT EXISTS (
           SELECT 1 FROM hl7_oru_reports r
            WHERE r.patient_id       IS NOT DISTINCT FROM CAST(:patient_id AS TEXT)
              AND r.result_datetime  IS NOT DISTINCT FROM CAST(:result_datetime AS TIMESTAMP)
              AND MD5(COALESCE(r.report_text, '')) = MD5(COALESCE(CAST(:report_text AS TEXT), '')))
"""

# Farah's ORU carries no accession (OBR-3 empty) and only a free-text procedure
# ("Pied D"): take accession, modality and procedure code from the patient's
# order — an imaged order that has no report yet first, then the closest in time.
ORU_ORDER_MATCH_SQL = """
    SELECT o.accession_number, o.modality, o.procedure_code, o.procedure_text
      FROM hl7_orders o
     WHERE o.patient_id = :patient_id
       AND o.accession_number IS NOT NULL
       AND COALESCE(o.order_status, '') <> 'CA'
       AND o.received_at <= CAST(:t AS TIMESTAMP) + INTERVAL '10 minutes'
       AND o.received_at >= CAST(:t AS TIMESTAMP) - INTERVAL '30 days'
     ORDER BY NOT EXISTS (SELECT 1 FROM hl7_oru_reports r
                           WHERE r.accession_number = o.accession_number) DESC,
              (o.images_at IS NOT NULL AND o.images_at <= CAST(:t AS TIMESTAMP)) DESC,
              ABS(EXTRACT(EPOCH FROM CAST(:t AS TIMESTAMP)
                                     - COALESCE(o.images_at, o.received_at))) ASC
     LIMIT 1
"""

# Section headings in French free-text reports (all OBX are "BODY" at Farah).
_IMPRESSION_HEADINGS = ('CONCLUSION', 'EN CONCLUSION', 'AU TOTAL', 'SYNTHESE',
                        'IMPRESSION', 'AVIS', 'EN RESUME')
_FINDINGS_HEADINGS = ('RESULTAT', 'RESULTATS', 'COMPTE RENDU', 'FINDINGS')


def _fold(s):
    """Upper-case, accents removed, trailing ':' dropped — for heading checks."""
    import unicodedata
    s = unicodedata.normalize('NFKD', s).encode('ascii', 'ignore').decode()
    return s.upper().strip().rstrip(':').strip()


def _impression_from_text(lines):
    """Lines after a CONCLUSION-type heading, else after RESULTATS, up to the
    radiologist's signature ("Dr ..."). [] when the report has no headings."""
    folded = [_fold(l) for l in lines]
    for headings in (_IMPRESSION_HEADINGS, _FINDINGS_HEADINGS):
        for i, f in enumerate(folded):
            head = next((h for h in headings if f == h or f.startswith(h + ' ')), None)
            if not head:
                continue
            out = []
            rest = lines[i].split(':', 1)[1].strip() if ':' in lines[i] else ''
            if rest:
                out.append(rest)
            for line, fl in zip(lines[i + 1:], folded[i + 1:]):
                if fl.startswith('DR ') or fl.startswith('DR.') or fl.startswith('DOCTEUR'):
                    break
                out.append(line)
            if out:
                return out
    return []

# OBX value types that are clearly non-text — skip these, accept everything else
_OBX_SKIP_TYPES = {'NM', 'DT', 'TM', 'DTM', 'ID', 'IS', 'NR', 'SN', 'CQ'}

# HL7 escape sequence cleaner
_HL7_ESC = re.compile(r'\\[A-Za-z.]+\\')

def _clean_obx_text(val):
    """Strip HL7 escape sequences and tidy whitespace."""
    val = _HL7_ESC.sub(' ', val)
    val = val.replace('\\.br\\', ' ')
    return ' '.join(val.split())


def parse_oru_r01(raw_message):
    """
    Parse an ORU^R01 radiology result message.
    Stores procedure + report text only — no patient identifiers.
    Returns None if message is not ORU^R01.
    """
    text     = raw_message.replace('\r\n', '\r').replace('\n', '\r')
    segments = [s.strip() for s in text.split('\r') if s.strip()]

    msh = _seg(segments, 'MSH')
    pid = _seg(segments, 'PID')
    obr = _seg(segments, 'OBR')

    msg_type = _field(msh, 8, '')
    if 'ORU' not in msg_type:
        return None

    # ── PID: patient identifier ──────────────────────────────────────────────
    pid_raw    = _field(pid, 3, '')
    patient_id = (_component(pid_raw, 0) or '').split('$$$')[0].strip() or None

    # ── OBR: procedure & timing ───────────────────────────────────────────────
    proc_raw         = _field(obr, 4, '')
    if '^' in proc_raw:
        procedure_code = _component(proc_raw, 0)
        procedure_name = _component(proc_raw, 1) or _component(proc_raw, 2)
    else:
        # Farah: free text only ("Pied D"); the code comes from the matched order.
        procedure_code, procedure_name = None, proc_raw or None
    modality         = _field(obr, 24) or _field(obr, 19) or _field(obr, 17)
    if modality and modality.upper() not in _DICOM_MODALITIES:
        modality = None          # an AE title or placer field, not a modality
    # Result time: OBR-22 / OBR-7, else the first OBX-14 (Farah: signing time), else MSH-7
    obx14 = next((_field(s.split('|'), 14) for s in segments
                  if s.startswith('OBX|') and _field(s.split('|'), 14)), None)
    result_dt        = _parse_hl7_datetime(_field(obr, 22) or _field(obr, 7)
                                           or obx14 or _field(msh, 6))
    # Accession: OBR-3 (filler order number) component 1
    acc_raw          = _field(obr, 3, '')
    accession_number = _component(acc_raw, 0) or None

    # Physician: OBR-32 (principal result interpreter) — ID component only.
    # Farah sends the name as sub-components: "&Seydou&Traore".
    phys_raw     = _field(obr, 32, '')
    phys_first   = _component(phys_raw, 0) or ''
    if '&' in phys_first:
        physician_id = ' '.join(p.strip() for p in phys_first.split('&') if p.strip()) or None
    else:
        physician_id = phys_first or _component(phys_raw, 2)

    # ── OBX: collect report text ──────────────────────────────────────────────
    report_parts     = []
    impression_parts = []

    for seg in segments:
        if not seg.startswith('OBX|'):
            continue
        f = seg.split('|')
        obs_type  = f[2]  if len(f) > 2  else ''   # TX / FT / ST
        obs_id    = f[3]  if len(f) > 3  else ''    # observation identifier
        obs_value = f[5]  if len(f) > 5  else ''    # the text
        obs_status= f[11] if len(f) > 11 else ''    # F = final

        # Skip numeric/date/coded types; accept TX, FT, ST, CWE, CE, ED, and unknown
        if obs_type.upper() in _OBX_SKIP_TYPES:
            continue
        cleaned = _clean_obx_text(obs_value)
        if not cleaned:
            continue

        report_parts.append(cleaned)

        obs_upper = obs_id.upper()
        if any(k in obs_upper for k in ('IMP', 'IMPRESSION', 'CONCLUSION', 'CONCL',
                                         'DIAG', 'INTERP', 'SYNTH', 'AVIS')):
            impression_parts.append(cleaned)

    if not impression_parts:
        impression_parts = _impression_from_text(report_parts)

    return {
        'procedure_code':  procedure_code,
        'procedure_name':  procedure_name,
        'modality':        modality,
        'physician_id':    physician_id,
        'patient_id':      patient_id,
        'accession_number': accession_number,
        'report_text':     '\n'.join(report_parts) or None,
        'impression_text': '\n'.join(impression_parts) or None,
        'result_datetime': result_dt,
        'received_at':     datetime.now(),
    }


def parse_orm_o01(raw_message):
    """
    Parse an ORM^O01 HL7 message into a flat dict.
    Returns None if the message is not ORM^O01.

    Tested against:
      MSH|^~\\&|Experience 4 RIS|ORM_HIS|...
      PID|||00301796^^^HIS||KHALIL^ROUAIDA^FAYSAL|...
      ORC|SC||249389^HIS||IP||...
      OBR|1||249389^HIS|ECABDPEL^76700-76856-...|...||...|US|...
    """
    # Normalize line endings
    text     = raw_message.replace('\r\n', '\r').replace('\n', '\r')
    segments = [s.strip() for s in text.split('\r') if s.strip()]

    msh = _seg(segments, 'MSH')
    pid = _seg(segments, 'PID')
    pv1 = _seg(segments, 'PV1')
    orc = _seg(segments, 'ORC')
    obr = _seg(segments, 'OBR')

    # Validate message type
    msg_type = _field(msh, 8, '')
    if 'ORM' not in msg_type and 'O01' not in msg_type:
        logger.warning(f"Ignoring non-ORM message: {msg_type}")
        return None

    message_id       = _field(msh, 9)
    message_datetime = _parse_hl7_datetime(_field(msh, 6))
    msg_type         = _field(msh, 8)

    # ── PID — Patient info ───────────────────────────────────────────────────
    patient_id   = _component(_field(pid, 3, ''), 0)
    patient_name = _format_name(_field(pid, 5))
    dob          = _parse_hl7_datetime(_field(pid, 7))
    gender       = _field(pid, 8)

    # ── ORC — Order control ──────────────────────────────────────────────────
    orc_control  = _field(orc, 1)
    orc_status   = _field(orc, 5)
    order_status = orc_status or orc_control

    accession_number    = _component(_field(orc, 3, ''), 0)
    placer_order_number = _component(_field(orc, 2, ''), 0)
    ordering_physician  = _format_name(_field(orc, 12, ''))

    # ── OBR — Observation request ────────────────────────────────────────────
    if not accession_number:
        accession_number = _component(_field(obr, 3, ''), 0)
    if not placer_order_number:
        placer_order_number = _component(_field(obr, 3, ''), 0)

    proc_raw       = _field(obr, 4, '')
    procedure_code = _component(proc_raw, 0)
    procedure_text = _component(proc_raw, 1)

    # OBR-19 (placer field 2) carries the scheduled AE title at Farah
    # (e.g. PFELITION); some HIS put the modality there instead.
    # Only a real modality is kept: a placeholder (UKN, UNK) stored here ended up
    # as its own slice on the ORU page and blocked the AE map / procedure guess.
    modality, scheduled_ae = _valid_modality(_field(obr, 24)), None
    obr19 = _field(obr, 19)
    if obr19:
        if obr19.upper() in _DICOM_MODALITIES:
            modality = modality or obr19.upper()
        else:
            scheduled_ae = obr19
    if not modality and not scheduled_ae:
        modality = _valid_modality(_field(obr, 17))
    modality_guess = _guess_modality(procedure_code, procedure_text)

    scheduled_datetime = _parse_hl7_datetime(
        _component(_field(obr, 7, ''), 0) or _component(_field(orc, 7, ''), 3)
        or _field(obr, 36) or _field(obr, 6)
    )

    if not ordering_physician:
        ordering_physician = _format_name(_field(obr, 16, ''))

    # ── PV1 — Patient class and location ────────────────────────────────────
    # PV1-2: patient class (I=Inpatient, O=Outpatient, E=Emergency, etc.)
    # PV1-3: assigned patient location — component 1 is the nurse unit (e.g. ER, ICU)
    # Fall back to PID-18 for patient_class if PV1 is absent (some HIS omit PV1)
    patient_class    = _field(pv1, 2) or _field(pid, 18) or None
    patient_location = (_component(_field(pv1, 3, ''), 0) or None)

    return {
        "message_id":         message_id,
        "message_datetime":   message_datetime,
        "message_type":       msg_type,
        "patient_id":         patient_id or None,
        "patient_name":       patient_name,
        "date_of_birth":      dob,
        "gender":             gender,
        "patient_class":      patient_class,
        "patient_location":   patient_location,
        "accession_number":   accession_number or None,
        "placer_order_number":placer_order_number or None,
        "procedure_code":     procedure_code,
        "procedure_text":     procedure_text,
        "modality":           modality,
        "modality_guess":     modality_guess,
        "scheduled_ae":       scheduled_ae,
        "is_in_progress":     (orc_status or '').upper() == 'IP',
        "scheduled_datetime": scheduled_datetime,
        "ordering_physician": ordering_physician,
        "order_status":       order_status,
        "raw_message":        raw_message,
        "received_at":        datetime.now(),
    }


def parse_scn(raw_message):
    """
    Detect and parse a PACS SCN (Study Content Notification), sent when a study's
    images arrive in the PACS:

      MSH|^~\\&|PACS|ALGOTEC|SCN||||ORM^O01|25511|P|2.3.1|
      PID|||IPP260071752$$$646948^^^||BALAM SEKOU ^||||
      ORC|XO|||
      OBX|1||IMAGES||PFPHOENIX||||        <- performed AE title
      OBX|3||SUID||1.2.392.2000...||||    <- Study Instance UID

    Identified by MSH-5 = SCN or an OBX SUID. There is no accession: the listener
    matches it to the patient's open order. Returns None if not an SCN.
    """
    text     = raw_message.replace('\r\n', '\r').replace('\n', '\r')
    segments = [s.strip() for s in text.split('\r') if s.strip()]

    msh = _seg(segments, 'MSH')
    obx = {}
    for s in segments:
        if s.startswith('OBX|'):
            f = s.split('|')
            key = (_component(f[3] if len(f) > 3 else '', 0) or '').upper()
            val = (f[5] if len(f) > 5 else '').strip()
            if key and val and key not in obx:
                obx[key] = val

    if (_field(msh, 4) or '').upper() != 'SCN' and 'SUID' not in obx:
        return None

    pid = _seg(segments, 'PID')
    # PID-3 "IPP260071752$$$646948": the MRN is the part before "$$$".
    patient_id = (_component(_field(pid, 3, ''), 0) or '').split('$$$')[0].strip() or None
    if not patient_id:
        return None

    scn_at = _parse_hl7_datetime(_field(msh, 6)) or datetime.now()
    performed_ae = obx.get('IMAGES') or obx.get('AETITLE') or obx.get('AE') or None
    suid = obx.get('SUID')
    if not suid:
        # No study UID: one study per patient + AE + day.
        suid = f"NOSUID:{patient_id}:{performed_ae or ''}:{scn_at:%Y%m%d}"

    return {
        'patient_id':   patient_id,
        'patient_name': _format_name(_field(pid, 5)),
        'performed_ae': performed_ae,
        'suid':         suid[:128],
        'scn_at':       scn_at,
    }


def _store_scn(db, text, scn):
    """Upsert the SCN study, match it to the patient's open order and stop the
    order's wait clock. Returns (matched_order_id or None, orders_closed)."""
    row = db.session.execute(text(SCN_UPSERT_SQL), scn).fetchone()
    if row.matched_order_id:
        return row.matched_order_id, 0           # repeat SCN of a matched study

    order = db.session.execute(text(SCN_MATCH_SQL), scn).fetchone()
    if not order:
        return None, 0

    closed = db.session.execute(text(SCN_CLOSE_SQL), {
        **scn, 'order_id': order.id, 'match_ae': order.scheduled_ae,
    }).rowcount
    db.session.execute(text(SCN_LINK_SQL), {
        'scn_id':           row.id,
        'order_id':         order.id,
        'modality':         order.modality,
        'procedure_code':   order.procedure_code,
        'procedure_text':   order.procedure_text,
        'patient_name':     order.patient_name,
        'patient_class':    order.patient_class,
        'accession_number': order.accession_number,
    })
    return order.id, closed


def parse_pacs_completion(raw_message):
    """
    Detect and parse a PACS study-completion ORM^O01.
    Identified by ORC-1 = 'SC'  AND  ORC-5 = 'CM'.
    Returns a dict on success, or None if this is not a PACS completion.
    """
    text     = raw_message.replace('\r\n', '\r').replace('\n', '\r')
    segments = [s.strip() for s in text.split('\r') if s.strip()]

    msh = _seg(segments, 'MSH')
    orc = _seg(segments, 'ORC')

    if _field(orc, 1) != 'SC' or _field(orc, 5) != 'CM':
        return None

    pid  = _seg(segments, 'PID')
    obr  = _seg(segments, 'OBR')
    pv1  = _seg(segments, 'PV1')

    accession_number = (_component(_field(obr, 3, ''), 0)
                        or _component(_field(orc, 3, ''), 0) or None)
    if not accession_number:
        return None

    pacs_done_at  = _parse_hl7_datetime(_field(msh, 6))
    proc_raw      = _field(obr, 4, '')

    return {
        'patient_id':       _component(_field(pid, 3, ''), 0) or None,
        'accession_number': accession_number,
        'pacs_done_at':     pacs_done_at or datetime.now(),
        'patient_name':     _format_name(_field(pid, 5)),
        'procedure_code':   _component(proc_raw, 0) or None,
        'procedure_text':   _component(proc_raw, 1) or None,
        'modality':         _field(obr, 24) or _field(obr, 19) or None,
        'original_storing_ae': _field(msh, 3) or None,
        'patient_class':    _field(pv1, 2) or _field(pid, 18) or None,
        'study_datetime':   pacs_done_at or datetime.now(),
    }


def _build_ack(msh, ack_code, error_msg=None):
    """Build a minimal HL7 ACK response."""
    now      = datetime.now().strftime('%Y%m%d%H%M%S')
    msg_id   = _field(msh, 9, 'UNKNOWN')   # MSH-10 control ID (index 0 is "MSH", 1 is MSH-2)
    send_app = _field(msh, 3, 'STATSAPP')
    recv_app = _field(msh, 5, 'SENDER')
    err_text = error_msg or ''
    ack = (
        f"MSH|^~\\&|{send_app}||{recv_app}||{now}||ACK^O01|ACK{now}|P|2.3\r"
        f"MSA|{ack_code}|{msg_id}|{err_text}\r"
    )
    return MLLP_START + ack.encode('utf-8') + MLLP_END


def _handle_client(conn, addr, app):
    """Handle a single MLLP client connection."""
    logger.info(f"HL7 connection from {addr[0]}:{addr[1]}")
    buffer = b''

    try:
        while True:
            data = conn.recv(4096)
            if not data:
                break
            buffer += data

            # Process all complete MLLP messages in buffer
            while MLLP_START in buffer and MLLP_END in buffer:
                start = buffer.index(MLLP_START)
                end   = buffer.index(MLLP_END)

                if end < start:
                    buffer = buffer[start:]
                    break

                raw_bytes   = buffer[start + 1:end]
                buffer      = buffer[end + 2:]
                try:
                    raw_message = raw_bytes.decode('utf-8')
                except UnicodeDecodeError:
                    raw_message = raw_bytes.decode('latin-1')
                segments    = [s.strip() for s in raw_message.replace('\r\n','\r').replace('\n','\r').split('\r') if s.strip()]
                msh         = _seg(segments, 'MSH')

                try:
                    msg_type_raw = _field(msh, 8, '')

                    if msg_type_raw.upper().startswith('ADT'):
                        # ADT (Admit/Discharge/Transfer) — not a radiology order.
                        # ACK it so the sender doesn't retry, but do not store.
                        logger.info(f"⏭ ADT skipped | type={msg_type_raw} | from={addr[0]}")

                    elif 'ORU' in msg_type_raw:
                        # ── ORU^R01: radiology result ─────────────────────
                        logger.info(f"📨 ORU received | type={msg_type_raw} | from={addr[0]}")
                        parsed_oru = parse_oru_r01(raw_message)
                        if parsed_oru is None:
                            logger.warning("⚠ ORU parse_oru_r01 returned None — message type check failed")
                        elif not parsed_oru.get('report_text'):
                            # Log OBX types present so we can diagnose filter issues
                            obx_types = [
                                seg.split('|')[2] if len(seg.split('|')) > 2 else '?'
                                for seg in raw_message.replace('\r\n','\r').replace('\n','\r').split('\r')
                                if seg.startswith('OBX|')
                            ]
                            logger.warning(
                                f"⚠ ORU received but no report_text extracted "
                                f"| proc={parsed_oru.get('procedure_code')} "
                                f"| OBX types seen={obx_types} "
                                f"| OBX count={len(obx_types)}"
                            )
                        else:
                            with app.app_context():
                                from sqlalchemy import text
                                from db import db
                                try:
                                    if not parsed_oru['accession_number'] and parsed_oru['patient_id']:
                                        o = db.session.execute(text(ORU_ORDER_MATCH_SQL), {
                                            'patient_id': parsed_oru['patient_id'],
                                            't': parsed_oru['result_datetime'] or parsed_oru['received_at'],
                                        }).fetchone()
                                        if o:
                                            parsed_oru['accession_number'] = o.accession_number
                                            parsed_oru['modality']       = parsed_oru['modality'] or _valid_modality(o.modality)
                                            parsed_oru['procedure_code'] = parsed_oru['procedure_code'] or o.procedure_code
                                            parsed_oru['procedure_name'] = parsed_oru['procedure_name'] or o.procedure_text
                                    db.session.execute(text(ORU_INSERT_SQL), parsed_oru)
                                    db.session.commit()
                                except Exception:
                                    db.session.rollback()
                                    raise
                            logger.info(
                                f"✅ ORU stored | proc={parsed_oru['procedure_code']} "
                                f"| physician={parsed_oru['physician_id']}"
                            )

                    elif (scn := parse_scn(raw_message)) is not None:
                        # ── SCN from the PACS: images arrived ─────────────
                        # Stops the patient-waiting clock on the matched order.
                        with app.app_context():
                            from sqlalchemy import text
                            from db import db
                            try:
                                order_id, closed = _store_scn(db, text, scn)
                                db.session.commit()
                            except Exception:
                                db.session.rollback()
                                raise
                        logger.info(
                            f"🖼 SCN | patient={scn['patient_id']} "
                            f"| ae={scn['performed_ae']} | suid={scn['suid']} "
                            f"| order={order_id or 'unmatched'} | closed={closed}"
                        )

                    else:
                        # ── ORM^O01 — check PACS completion first ────────
                        pacs = parse_pacs_completion(raw_message)

                        if pacs:
                            # PACS study-complete: auto-done the matching order and any
                            # neighbour orders (same patient + modality, accession ±5).
                            # Also write to hl7_scn_studies for real-time today count.
                            with app.app_context():
                                from sqlalchemy import text
                                from db import db
                                try:
                                    result = db.session.execute(
                                        text(PACS_AUTODONE_SQL), pacs
                                    )
                                    row = result.fetchone()
                                    neighbour_count = 0
                                    if row and row.modality and row.patient_id:
                                        nb = db.session.execute(
                                            text(PACS_NEIGHBOUR_SQL),
                                            {
                                                'pacs_done_at':     pacs['pacs_done_at'],
                                                'patient_id':       row.patient_id,
                                                'modality':         row.modality,
                                                'accession_number': pacs['accession_number'],
                                            },
                                        )
                                        neighbour_count = nb.rowcount
                                    db.session.execute(text(SCN_INSERT_SQL), pacs)
                                    db.session.commit()
                                except Exception:
                                    db.session.rollback()
                                    raise
                            logger.info(
                                f"✅ PACS auto-done | accession={pacs['accession_number']} "
                                f"| pacs_done_at={pacs['pacs_done_at']} "
                                f"| neighbours_cleaned={neighbour_count}"
                            )

                        else:
                            # ── Check for ORC order-control = CA (cancellation) ─
                            orc_ctrl = _field(_seg(segments, 'ORC'), 1)

                            if orc_ctrl == 'CA':
                                # CHN/HIS cancels an existing order.
                                # Identify the order by accession_number (OBR-3)
                                # or placer_order_number (ORC-2).
                                orc_seg = _seg(segments, 'ORC')
                                obr_seg = _seg(segments, 'OBR')
                                placer  = _component(_field(orc_seg, 2, ''), 0) or None
                                acc     = (
                                    _component(_field(orc_seg, 3, ''), 0)
                                    or _component(_field(obr_seg, 3, ''), 0)
                                    or None
                                )
                                cancelled = []
                                with app.app_context():
                                    from sqlalchemy import text
                                    from db import db
                                    try:
                                        result = db.session.execute(
                                            text(CANCEL_SQL),
                                            {'accession_number': acc,
                                             'placer_order_number': placer},
                                        )
                                        cancelled = result.fetchall()
                                        if cancelled:
                                            db.session.execute(
                                                text("SELECT pg_notify('hl7_new_order', 'cancel')")
                                            )
                                        db.session.commit()
                                    except Exception:
                                        db.session.rollback()
                                        raise
                                logger.info(
                                    f"❌ HL7 CA cancel | acc={acc} | placer={placer} "
                                    f"| rows_cancelled={len(cancelled)}"
                                )

                            else:
                                # ── Regular ORM^O01: new/updated HIS order ───
                                parsed = parse_orm_o01(raw_message)

                                if parsed:
                                    # Apply any admin-saved field-map overrides.
                                    field_map = _get_field_map(app)
                                    if field_map:
                                        seg_dict = {
                                            s.split('|')[0]: s
                                            for s in segments
                                        }
                                        parsed = _apply_field_map(seg_dict, parsed, field_map)

                                    with app.app_context():
                                        from sqlalchemy import text
                                        from db import db
                                        try:
                                            updated = None
                                            if parsed.get('accession_number'):
                                                updated = db.session.execute(
                                                    text(UPDATE_BY_ACCESSION_SQL), parsed
                                                ).fetchone()
                                            if not updated:
                                                db.session.execute(text(INSERT_SQL), parsed)
                                            db.session.execute(
                                                text("SELECT pg_notify('hl7_new_order', :mid)"),
                                                {"mid": str(parsed.get("message_id") or "")}
                                            )
                                            db.session.commit()
                                        except Exception:
                                            db.session.rollback()
                                            raise

                                    logger.info(
                                        f"✅ HL7 stored | msg_id={parsed['message_id']} "
                                        f"| patient={parsed['patient_id']} "
                                        f"| accession={parsed['accession_number']}"
                                    )

                                    try:
                                        from routes.portal_bp import process_orm_for_portal
                                        with app.app_context():
                                            process_orm_for_portal(
                                                raw_message,
                                                parsed.get('accession_number', '')
                                            )
                                        logger.info(
                                            f"✅ Portal hook fired | "
                                            f"accession={parsed.get('accession_number')}"
                                        )
                                    except Exception as portal_err:
                                        logger.warning(f"⚠ Portal hook error: {portal_err}")

                    ack = _build_ack(msh, ACK_AA)

                except Exception as e:
                    logger.error(f"HL7 processing error: {e}")
                    ack = _build_ack(msh, ACK_AE, str(e)[:80])

                conn.sendall(ack)

    except Exception as e:
        logger.error(f"HL7 connection error from {addr}: {e}")
    finally:
        conn.close()
        logger.info(f"HL7 connection closed: {addr[0]}:{addr[1]}")


def start_mllp_listener(app, host='0.0.0.0', port=6661):
    """
    Start the MLLP listener in a background daemon thread.
    Called once during Flask app startup.
    """
    def _server_loop():
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            server.bind((host, port))
            server.listen(10)
            logger.info(f"🏥 HL7 MLLP listener started on {host}:{port}")
            print(f"🏥 HL7 MLLP listener running on port {port}")
            while True:
                try:
                    conn, addr = server.accept()
                    t = threading.Thread(
                        target=_handle_client,
                        args=(conn, addr, app),
                        daemon=True
                    )
                    t.start()
                except Exception as e:
                    logger.error(f"HL7 accept error: {e}")
        except Exception as e:
            logger.error(f"HL7 listener failed to start: {e}")
            print(f"❌ HL7 listener failed: {e}")
        finally:
            server.close()

    thread = threading.Thread(target=_server_loop, daemon=True, name="HL7-MLLP-Listener")
    thread.start()
    return thread
