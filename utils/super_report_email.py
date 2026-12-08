"""
utils/super_report_email.py — the Super Report sent by email on a schedule (to-do item 43).

Operator, 25 Nov 2026: "include the feature of emailing the SU like the custom reports". Built on
Report Composer's scheduled emails (utils/worklist_email.py): the same mail server (settings
smtp_*, Administration > Email Server), the same recipient rule (only smtp_allowed_domains),
the same clock (next_run, claimed before sending so a crash loses one send instead of repeating
it), the same run log. Migration 0080 (ported from LAUMC 2026-11-30).

A schedule keeps the page's filters and blocks as they were when it was saved, and a period
worked out on the day it runs: yesterday, the last 7 days, last week (Monday to Sunday), last
month; each compared with the period just before it (last month with the month before). The
message is a short note and ONE PDF (operator, Farah, 8 Dec 2026: "it should be one PDF"; it
replaced an HTML body and an .xlsx): the key figures, the written analysis (item 42,
utils/super_report_analysis.py), then a table per block. Built with reportlab's built-in fonts.
The logos still come with item 44.

The body holds figures, staff and referring physicians' names, never a patient's. Times are naive
hospital time from Python, as in Report Composer: the database container may run on UTC.

CHN: one site, one database; the hospital's name is settings.hospital_name, else the patient
portal's (portal_config.hospital_name). No CRN, lead time, utilization or wet reads blocks.
"""
import io
import json
import logging
import re
from datetime import date, datetime, timedelta
from html import escape

from sqlalchemy import text

from db import db
from utils import super_report_blocks as sr_blocks
from utils.super_report_analysis import change, count, dur, num
from utils.super_report_analysis import dmy as day      # also takes the 'YYYY-MM-DD' strings of the data
from utils.worklist_email import (STALE_RUN, ScheduleError, _whole, clean_recipients, is_ready,
                                  mail_config, next_run, send_mail)

logger = logging.getLogger("SUPER_REPORT")

PERIODS = {
    'yesterday': 'Yesterday',
    'last_7_days': 'The last 7 days',
    'last_week': 'Last week (Monday to Sunday)',
    'last_month': 'Last month',
}
FILTER_KEY = re.compile(r'[a-z_]{1,40}')


# ── When and what ──────────────────────────────────────────────────────────────

def period_dates(kind, today=None):
    """(start, end, cmp_start, cmp_end) as dates for a schedule's period, on the day it runs."""
    today = today or date.today()
    if kind == 'yesterday':
        end = start = today - timedelta(days=1)
    elif kind == 'last_7_days':
        end = today - timedelta(days=1)
        start = end - timedelta(days=6)
    elif kind == 'last_week':
        end = today - timedelta(days=today.weekday() + 1)          # last Sunday
        start = end - timedelta(days=6)
    elif kind == 'last_month':
        end = today.replace(day=1) - timedelta(days=1)
        start = end.replace(day=1)
        cmp_end = start - timedelta(days=1)
        return start, end, cmp_end.replace(day=1), cmp_end
    else:
        raise ScheduleError('the period is yesterday, the last 7 days, last week or last month')
    days = (end - start).days + 1
    return start, end, start - timedelta(days=days), start - timedelta(days=1)


def dmy(d):
    return d.strftime('%d/%m/%Y')


def build(schedule, today=None):
    """The figures and the analysis of one schedule, in the database being read."""
    from routes.super_report import _collect_data, _generate_narrative, stored_filters

    start, end, cmp_start, cmp_end = period_dates(schedule['period'], today)
    blocks = sr_blocks.clean(schedule['blocks'])
    sections = sr_blocks.sections(blocks)
    filters = stored_filters(schedule['filters'])
    cur = _collect_data(start.isoformat(), end.isoformat(), filters, sections=sections)
    prev = _collect_data(cmp_start.isoformat(), cmp_end.isoformat(), filters, sections=sections)
    narrative = _generate_narrative(cur, prev, start.isoformat(), end.isoformat(), cmp_start.isoformat(),
                                    cmp_end.isoformat(), (cmp_end - cmp_start).days + 1, blocks=blocks)
    applied = {k: v for k, v in filters.items() if v}
    return {'start': start, 'end': end, 'cmp_start': cmp_start, 'cmp_end': cmp_end, 'blocks': blocks,
            'cur': cur, 'prev': prev, 'narrative': narrative, 'filters': applied,
            'brand': _brand(), 'name': schedule['name']}


def _brand():
    """The hospital's name for the message's header and footer: settings.hospital_name, else the
    patient portal's hospital_name, else a plain "Radiology Department"."""
    name = None
    for sql in ("SELECT value FROM settings WHERE key = 'hospital_name'",
                "SELECT config_value FROM portal_config WHERE config_key = 'hospital_name'"):
        try:
            name = (db.session.execute(text(sql)).scalar() or '').strip()
        except Exception:
            db.session.rollback()
            name = None
        if name:
            break
    if not name:
        return {'alt': 'Radiology Department', 'hospital_line': 'Radiology Department'}
    return {'alt': name, 'hospital_line': f'{name}, Radiology Department'}


def key_figures(data):
    """(label, now, before, change) for the message's figures."""
    c, p = data['cur'], data['prev']
    k, pk = c.get('kpis') or {}, p.get('kpis') or {}
    t, pt = c.get('tat') or {}, p.get('tat') or {}
    o, po = c.get('orders') or {}, p.get('orders') or {}
    rows = [('Studies', count(k.get('total_studies')), count(pk.get('total_studies')),
             change(k.get('total_studies'), pk.get('total_studies'))),
            ('Patients', count(k.get('total_patients')), count(pk.get('total_patients')),
             change(k.get('total_patients'), pk.get('total_patients')))]
    if 'tat' in data['blocks']:
        share = lambda tt, kk: (f"{num(tt.get('reported_count')) / num(kk.get('total_studies')) * 100:.1f} %"
                                if num(kk.get('total_studies')) else '—')
        rows += [('Reported', share(t, k), share(pt, pk), ''),
                 ('Median turnaround', dur(t.get('median_tat_min')), dur(pt.get('median_tat_min')), '')]
    if 'orders' in data['blocks'] and num(o.get('total')):
        rows.append(('Orders', count(o.get('total')), count(po.get('total')), change(o.get('total'), po.get('total'))))
    return rows


# ── The message ───────────────────────────────────────────────────────────────

GREEN, BLUE, GREY, LINE, TINT = '#00664F', '#00558B', '#5f6b66', '#e3e8e6', '#f2f7f5'
MAX_TABLE_ROWS = 50     # a longer table (a month of referring physicians) stops there in the PDF


def _filters_text(filters):
    if not filters:
        return 'None: all modalities, devices, patient classes and physicians'
    return '; '.join(f"{k.replace('_', ' ')}: {', '.join(v) if isinstance(v, list) else v}" for k, v in filters.items())


def _periods(data):
    """(period, compared with) as the reader sees them."""
    def span(a, b):
        return f"{dmy(a)} – {dmy(b)}" if a != b else dmy(a)
    return span(data['start'], data['end']), span(data['cmp_start'], data['cmp_end'])


def message(data):
    """The body: a short note. The report itself is the one PDF attached (operator, 8 Dec 2026)."""
    b = data['brand']
    period, compared = _periods(data)
    return '\n'.join([
        f"{data['name']} · {b['alt']}", '',
        f"The Super Report for {period}, compared with {compared}, is attached as a PDF.", '',
        f"{b['hospital_line']} · Internal Use only",
        'Sent automatically by RAYD (Reliable Analytics For Your Department). The attachment holds staff '
        'names: do not forward it outside the hospital.'])


# ── The tables ────────────────────────────────────────────────────────────────

def _pairs(cur_rows, prev_rows, key, val='cnt'):
    cur = {r.get(key): num(r.get(val)) or 0 for r in cur_rows or [] if r.get(key) is not None}
    prev = {r.get(key): num(r.get(val)) or 0 for r in prev_rows or [] if r.get(key) is not None}
    names = sorted(set(cur) | set(prev), key=lambda k: (-cur.get(k, 0), str(k)))
    return [(k, cur.get(k, 0), prev.get(k, 0)) for k in names]


def _totals(rows, key):
    out = {}
    for r in rows or []:
        out[r.get(key)] = out.get(r.get(key), 0) + (num(r.get('cnt')) or 0)
    return [{key: k, 'cnt': v} for k, v in out.items()]


def _gb(v):
    n = num(v)
    return f"{n:,.1f}" if n is not None else '—'


def _compared(pairs, fmt=count):
    return [(str(k), fmt(n), fmt(b), change(n, b)) for k, n, b in pairs]


def tables(data):
    """One table per block that has one: (title, headers, rows of text)."""
    c, p, blocks = data['cur'], data['prev'], data['blocks']
    out = []
    if 'volume' in blocks:
        out.append(('Volume by modality', ['Modality', 'Now', 'Before', 'Change'],
                    _compared(_pairs(c.get('modality_series'), p.get('modality_series'), 'modality'))))
        out.append(('Studies per day', ['Date', 'Studies'],
                    [(day(r.get('date')), count(r.get('cnt'))) for r in c.get('daily_series') or []]))
    if 'referrers' in blocks:
        out.append(('Referring physicians', ['Physician', 'Now', 'Before', 'Change'],
                    _compared(_pairs(c.get('physicians'), p.get('physicians'), 'physician'))))
    if 'tat' in blocks:
        pt = {r.get('modality'): r for r in (p.get('tat') or {}).get('by_modality') or []}
        out.append(('Turnaround by modality', ['Modality', 'Median now', 'Studies', 'Median before'],
                    [(str(r.get('modality')), dur(r.get('median_tat_min')), count(r.get('cnt')),
                      dur((pt.get(r.get('modality')) or {}).get('median_tat_min')))
                     for r in (c.get('tat') or {}).get('by_modality') or []]))
    if 'radiologists' in blocks:
        cm, pm = (c.get('rad_matrix') or {}).get('by_modality'), (p.get('rad_matrix') or {}).get('by_modality')
        out.append(('Radiologists: final reports', ['Radiologist', 'Now', 'Before', 'Change'],
                    _compared(_pairs(_totals(cm, 'radiologist'), _totals(pm, 'radiologist'), 'radiologist'))))
    if 'storage' in blocks:
        out.append(('Storage by modality (GB)', ['Modality', 'Now', 'Before', 'Change'],
                    _compared(_pairs((c.get('storage') or {}).get('by_modality'),
                                     (p.get('storage') or {}).get('by_modality'), 'modality', 'gb'), _gb)))
    return [t for t in out if t[2]]


# ── The PDF ───────────────────────────────────────────────────────────────────

_PDF_CHARS = str.maketrans({' ': ' ', ' ': ' ', '−': '-', '→': '->', '←': '<-',
                            '≥': '>=', '≤': '<=', '≈': '~'})


def _t(value):
    """Text for a PDF paragraph: escaped, and inside the built-in fonts' character set (Windows-1252,
    which has the accents of French names, – — · • €); anything else becomes '?'."""
    s = str(value if value is not None else '').translate(_PDF_CHARS)
    return escape(s.encode('cp1252', 'replace').decode('cp1252'))


def pdf(data):
    """The report as one PDF (A4): header, key figures, the written analysis, then the tables."""
    # Imported here: a container built before reportlab was added still serves the page; only the send fails.
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_RIGHT
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import mm
    from reportlab.platypus import (HRFlowable, KeepTogether, ListFlowable, ListItem, Paragraph,
                                    SimpleDocTemplate, Spacer, Table, TableStyle)

    b = data['brand']
    period, compared = _periods(data)
    green, blue, grey, line, tint = (colors.HexColor(x) for x in (GREEN, BLUE, GREY, LINE, TINT))
    base = ParagraphStyle('base', fontName='Helvetica', fontSize=9.5, leading=13, textColor=colors.HexColor('#1f2a26'))
    small = ParagraphStyle('small', parent=base, fontSize=8, leading=10.5, textColor=grey)
    kicker = ParagraphStyle('kicker', parent=small, fontName='Helvetica-Bold')
    title = ParagraphStyle('title', parent=base, fontName='Helvetica-Bold', fontSize=18, leading=22, textColor=blue,
                           spaceBefore=2, spaceAfter=3)
    h3 = ParagraphStyle('h3', parent=base, fontName='Helvetica-Bold', fontSize=9.5, textColor=green,
                        spaceBefore=12, spaceAfter=1)
    cell = ParagraphStyle('cell', parent=base, fontSize=8.5, leading=11)
    head = ParagraphStyle('head', parent=cell, fontName='Helvetica-Bold', fontSize=7.5, textColor=grey)
    head_r = ParagraphStyle('head_r', parent=head, alignment=TA_RIGHT)
    width = A4[0] - 30 * mm

    def heading(text_):
        return [Paragraph(_t(text_.upper()), h3), HRFlowable(width='100%', thickness=0.6, color=line, spaceAfter=4)]

    def bullets(items, numbered=False):
        return ListFlowable([ListItem(Paragraph(_t(x), base)) for x in items],
                            bulletType='1' if numbered else 'bullet', start=1 if numbered else '•',
                            bulletFormat='%s.' if numbered else None, leftIndent=14,
                            bulletFontSize=9 if numbered else 8)

    def grid(headers, rows, widths, strong_col=None):
        body = [[Paragraph(_t(h), head if i == 0 else head_r) for i, h in enumerate(headers)]]
        body += [[Paragraph(_t(r[0]), cell)] + [_t(x) for x in r[1:]] for r in rows]
        t = Table(body, colWidths=widths, repeatRows=1, hAlign='LEFT')
        style = [('FONT', (1, 1), (-1, -1), 'Helvetica', 8.5), ('ALIGN', (1, 0), (-1, -1), 'RIGHT'),
                 ('VALIGN', (0, 0), (-1, -1), 'MIDDLE'), ('LINEBELOW', (0, 0), (-1, 0), 1.2, green),
                 ('LINEBELOW', (0, 1), (-1, -1), 0.4, line),
                 ('TOPPADDING', (0, 0), (-1, -1), 3), ('BOTTOMPADDING', (0, 0), (-1, -1), 3)]
        if strong_col is not None:
            style += [('FONT', (strong_col, 1), (strong_col, -1), 'Helvetica-Bold', 8.5),
                      ('TEXTCOLOR', (strong_col, 1), (strong_col, -1), blue),
                      ('TEXTCOLOR', (strong_col + 1, 1), (strong_col + 1, -1), grey)]
        t.setStyle(TableStyle(style))
        return t

    story = [Paragraph(_t(f"{b['alt']} · RADIOLOGY"), kicker),
             Paragraph(_t(data['name']), title),
             Paragraph(f"Period <b>{_t(period)}</b>, compared with {_t(compared)}", base),
             Paragraph(_t(f"Filters: {_filters_text(data['filters'])}"), small), Spacer(1, 8)]

    sections = [s for s in data['narrative'] if s.get('bullets')]
    summary = next((s for s in sections if s['title'] == 'In three lines'), None)
    if summary:
        box = Table([[bullets(summary['bullets'])]], colWidths=[width])
        box.setStyle(TableStyle([('BACKGROUND', (0, 0), (-1, -1), tint), ('LINEBEFORE', (0, 0), (0, -1), 3, green),
                                 ('LEFTPADDING', (0, 0), (-1, -1), 8), ('TOPPADDING', (0, 0), (-1, -1), 6),
                                 ('BOTTOMPADDING', (0, 0), (-1, -1), 6)]))
        story += [box, Spacer(1, 8)]

    story.append(grid(['Key figures', 'Now', 'Before', 'Change'], key_figures(data),
                      [width * .40, width * .18, width * .18, width * .24], strong_col=1))

    for sec in sections:
        if sec is summary:
            continue
        # KeepTogether moves a section that does not fit to the next page, and splits one taller than a page.
        story.append(KeepTogether(heading(sec['title']) + [bullets(sec['bullets'], sec['title'] == 'To act on this week')]))

    detail = tables(data)
    if detail:
        story += [Spacer(1, 6), Paragraph(_t('DETAILS'), ParagraphStyle('h2', parent=h3, fontSize=11, spaceBefore=14))]
    for name, headers, rows in detail:
        shown = rows[:MAX_TABLE_ROWS]
        widths = ([width * .30, width * .20] if len(headers) == 2       # studies per day: half the page
                  else [width * .45] + [width * .55 / (len(headers) - 1)] * (len(headers) - 1))
        flow = heading(name) + [grid(headers, shown, widths)]
        if len(rows) > len(shown):
            flow.append(Paragraph(_t(f"{len(rows) - len(shown)} more not shown."), small))
        story.append(KeepTogether(flow))

    footer_text = f"{b['hospital_line']} · Internal Use only · staff names: do not forward outside the hospital"

    def on_page(canvas, doc):
        canvas.saveState()
        canvas.setFont('Helvetica', 7.5)
        canvas.setFillColor(grey)
        canvas.setStrokeColor(line)
        canvas.line(15 * mm, 12 * mm, A4[0] - 15 * mm, 12 * mm)
        canvas.drawString(15 * mm, 8 * mm, footer_text.translate(_PDF_CHARS).encode('cp1252', 'replace').decode('cp1252'))
        canvas.drawRightString(A4[0] - 15 * mm, 8 * mm, f"RAYD · page {doc.page}")
        canvas.restoreState()

    buf = io.BytesIO()
    SimpleDocTemplate(buf, pagesize=A4, leftMargin=15 * mm, rightMargin=15 * mm, topMargin=14 * mm,
                      bottomMargin=18 * mm, title=f"{data['name']} · {period}", author='RAYD',
                      subject=f"{b['alt']}, Radiology").build(story, onFirstPage=on_page, onLaterPages=on_page)
    return buf.getvalue()


# ── Sending ───────────────────────────────────────────────────────────────────

def send_schedule(s, started_by=None, today=None):
    """Produce and mail one schedule, and log it. Never raises: the run says what happened."""
    start, end, _cs, _ce = period_dates(s['period'], today)
    run_id = db.session.execute(text("""
        INSERT INTO super_report_email_runs (schedule_id, schedule_name, started_by, started_at, recipients,
                                             period_from, period_to)
        VALUES (:sid, :name, :by, :at, :to, :f, :t) RETURNING id
    """), {'sid': s['id'], 'name': s['name'], 'by': started_by, 'at': datetime.now(),
           'to': list(s['recipients']), 'f': start, 't': end}).scalar()
    db.session.commit()
    error = None
    try:
        cfg = mail_config()
        to = clean_recipients(s['recipients'], cfg)        # the allowed domains may have changed
        data = build(s, today)
        db.session.commit()                                # no transaction held across the relay
        when = dmy(start) if start == end else f"{dmy(start)} to {dmy(end)}"
        refused = send_mail(cfg, to, f"{s['name']} · {data['brand']['alt']} · {when}", message(data),
                            [(f"super_report_{start:%Y%m%d}_{end:%Y%m%d}.pdf", pdf(data))])
        if refused:
            error = 'Refused by the relay: ' + ', '.join(sorted(refused))
        status = 'partial' if refused else 'sent'
    except Exception as exc:
        db.session.rollback()
        logger.warning("Super Report email schedule %s failed: %s", s['id'], exc)
        status, error = 'failed', str(exc)[:500] or exc.__class__.__name__
    db.session.execute(text("""
        UPDATE super_report_email_runs SET status = :status, finished_at = :at, error = :error WHERE id = :id
    """), {'status': status, 'at': datetime.now(), 'error': error, 'id': run_id})
    db.session.commit()
    return {'id': run_id, 'status': status, 'error': error}


def run_due():
    """Send every schedule that has fallen due (per database: app.py runs it for each). A no-op
    until the mail server is set, and in demo mode."""
    cfg = mail_config()
    if not is_ready(cfg) or cfg['demo_mode'].lower() == 'true':
        db.session.rollback()
        return 0
    now = datetime.now()
    db.session.execute(text("""
        UPDATE super_report_email_runs
           SET status = 'failed', finished_at = :now, error = 'Interrupted: the app stopped during this run.'
         WHERE status = 'running' AND started_at < :stale
    """), {'now': now, 'stale': now - STALE_RUN})
    due = db.session.execute(text("""
        SELECT * FROM super_report_email_schedules WHERE enabled AND next_run_at <= :now ORDER BY next_run_at, id
    """), {'now': now}).mappings().all()
    db.session.commit()
    sent = 0
    for s in due:
        claimed = db.session.execute(text("""
            UPDATE super_report_email_schedules SET next_run_at = :next
             WHERE id = :id AND enabled AND next_run_at = :seen RETURNING id
        """), {'next': next_run(s, now), 'id': s['id'], 'seen': s['next_run_at']}).scalar()
        db.session.commit()
        if claimed:
            send_schedule(s)
            sent += 1
    return sent


# ── The page's schedules ──────────────────────────────────────────────────────

def _minutes(at):
    return at.isoformat(sep=' ', timespec='minutes') if at else None


def _run_json(r):
    return {'id': r['id'], 'status': r['status'], 'started_at': _minutes(r['started_at']),
            'finished_at': _minutes(r['finished_at']), 'recipients': r['recipients'], 'error': r['error'],
            'period_from': r['period_from'].isoformat() if r['period_from'] else None,
            'period_to': r['period_to'].isoformat() if r['period_to'] else None}


def list_schedules():
    rows = db.session.execute(text(
        "SELECT * FROM super_report_email_schedules ORDER BY lower(name), id")).mappings().all()
    last = db.session.execute(text("""
        SELECT DISTINCT ON (schedule_id) * FROM super_report_email_runs WHERE schedule_id IS NOT NULL
         ORDER BY schedule_id, started_at DESC, id DESC
    """)).mappings().all()
    last = {r['schedule_id']: _run_json(r) for r in last}
    return [{'id': s['id'], 'name': s['name'], 'period': s['period'], 'period_label': PERIODS.get(s['period']),
             'recipients': s['recipients'], 'frequency': s['frequency'], 'send_time': s['send_time'].strftime('%H:%M'),
             'weekday': s['weekday'], 'month_day': s['month_day'], 'enabled': s['enabled'],
             'next_run_at': _minutes(s['next_run_at']), 'blocks': s['blocks'], 'filters': s['filters'],
             'last_run': last.get(s['id'])} for s in rows]


def list_runs(schedule_id, limit=20):
    rows = db.session.execute(text("""
        SELECT * FROM super_report_email_runs WHERE schedule_id = :id ORDER BY started_at DESC, id DESC LIMIT :n
    """), {'id': schedule_id, 'n': limit}).mappings().all()
    return [_run_json(r) for r in rows]


def get_schedule(schedule_id):
    row = db.session.execute(text("SELECT * FROM super_report_email_schedules WHERE id = :id"),
                             {'id': schedule_id}).mappings().first()
    return dict(row) if row else None


def _clean_filters(raw):
    """The page's filters as saved: {name: [values]}, short names and values only."""
    out = {}
    for key, value in (raw or {}).items() if isinstance(raw, dict) else ():
        if not FILTER_KEY.fullmatch(str(key)):
            continue
        values = value if isinstance(value, list) else [value]
        values = [str(v)[:200] for v in values if v not in (None, '')][:200]
        if values:
            out[str(key)] = values
    return out


def save_schedule(b, me):
    """Create or update a schedule; returns its id. Saving restarts its clock."""
    name = ' '.join(str(b.get('name') or '').split())[:120]
    if not name:
        raise ScheduleError('a schedule needs a name')
    period = b.get('period')
    if period not in PERIODS:
        raise ScheduleError('the period is yesterday, the last 7 days, last week or last month')
    frequency = b.get('frequency')
    if frequency not in ('daily', 'weekly', 'monthly'):
        raise ScheduleError('the frequency is daily, weekly or monthly')
    try:
        send_time = datetime.strptime(str(b.get('send_time')), '%H:%M').time()
    except ValueError:
        raise ScheduleError('the time must be HH:MM')
    weekday = _whole(b.get('weekday'), 0, 6, 'the weekday') if frequency == 'weekly' else None
    month_day = _whole(b.get('month_day'), 1, 31, 'the day of the month') if frequency == 'monthly' else None
    recipients = clean_recipients(b.get('recipients'), mail_config())
    raw_blocks = b.get('blocks')
    if not isinstance(raw_blocks, list) or not any(str(k) in sr_blocks.KEYS for k in raw_blocks):
        raise ScheduleError('tick at least one block')
    blocks = sr_blocks.clean(raw_blocks)
    filters = _clean_filters(b.get('filters'))
    schedule_id = _whole(b.get('id'), 1, 2 ** 31 - 1, 'the schedule') if b.get('id') else None
    if schedule_id and not get_schedule(schedule_id):
        raise ScheduleError('this schedule no longer exists')
    s = {'frequency': frequency, 'send_time': send_time, 'weekday': weekday, 'month_day': month_day}
    params = {**s, 'name': name, 'period': period, 'to': recipients, 'enabled': bool(b.get('enabled', True)),
              'next': next_run(s, datetime.now()), 'me': me, 'id': schedule_id,
              'blocks': json.dumps(blocks), 'filters': json.dumps(filters)}
    if schedule_id:
        db.session.execute(text("""
            UPDATE super_report_email_schedules
               SET name = :name, period = :period, recipients = :to, frequency = :frequency,
                   send_time = :send_time, weekday = :weekday, month_day = :month_day, enabled = :enabled,
                   next_run_at = :next, blocks = CAST(:blocks AS jsonb), filters = CAST(:filters AS jsonb),
                   updated_by = :me, updated_at = NOW()
             WHERE id = :id
        """), params)
    else:
        schedule_id = db.session.execute(text("""
            INSERT INTO super_report_email_schedules (name, period, recipients, frequency, send_time, weekday,
                   month_day, enabled, next_run_at, blocks, filters, created_by, updated_by)
            VALUES (:name, :period, :to, :frequency, :send_time, :weekday, :month_day, :enabled, :next,
                    CAST(:blocks AS jsonb), CAST(:filters AS jsonb), :me, :me)
            RETURNING id
        """), params).scalar()
    db.session.commit()
    return schedule_id


def delete_schedule(schedule_id):
    db.session.execute(text("DELETE FROM super_report_email_schedules WHERE id = :id"), {'id': schedule_id})
    db.session.commit()
