"""
utils/critical_tat.py — Report 36, tab "Critical results" (2026-12-13): how long a study whose
report holds a critical finding takes to be reported, next to every other reported study.

Why: once the radiologists tick which findings are critical results (ORU page, Manage Keywords,
migration 0191), the first useful thing to show is not how often they occur but how fast they are
reported. Critical results are what JCI and the ACR ask a department to report and communicate
quickly. Operator 2026-12-13: build it, in Report 36, which holds every turnaround (2026-11-19).

What counts:
  studies    the left panel's studies (Report 36's rules: ER studies are on Report 38), with a
             report the NLP worker has read (hl7_oru_reports by accession, hl7_oru_analysis)
  critical   hl7_oru_analysis.is_critical: the report affirms a finding ticked critical (the
             worker applies a change of tick to every report within a minute); its findings, per
             label, are those of its labels ticked critical now
  start      RIS exam done (the first, through the study's RIS orders, as on the "Time bands"
             tab), else the images reaching PACS (etl_didb_studies.insert_time)
  first      the first result: the earlier of the preliminary report (rep_prelim_timestamp, the
             wet read) and the final report
  final      the final report: rep_study_last_composed_ts, else rep_final_timestamp, else the
             ORU's result time (Report 38's order)
A time whose end is missing or not after its start leaves the study out of that measure only.
Bands: the hospital's (settings tat_bands_wetread for the first result, tat_bands_approve for the
final report, the "Time bands" tab's), so one set of targets serves both tabs.

The findings are read from the report text by the NLP and no person checked them: the tab says so.
"""
from sqlalchemy import text

from db import db
from utils import tat_bands
from utils.tat_bands import CLASS_ORDER, _CLASS, _MAP_JOIN, _MODALITY, _NOT_STUDIES

_SQL = """
WITH studies AS MATERIALIZED (
    SELECT s.study_db_uid, s.insert_time, s.rep_prelim_timestamp AS prelim_at,
           COALESCE(s.rep_study_last_composed_ts, s.rep_final_timestamp, o.result_datetime) AS final_at,
           """ + _MODALITY + """ AS modality, """ + _CLASS + """ AS patient_class,
           to_char(s.study_date, 'YYYY-MM') AS month,
           COALESCE(a.is_critical, FALSE) AS is_critical, a.affirmed_labels
    FROM {source} s
    {joins}
    JOIN hl7_oru_reports o ON o.accession_number = s.accession_number
    JOIN hl7_oru_analysis a ON a.report_id = o.id
    WHERE s.study_date BETWEEN :start AND :end
      AND """ + _NOT_STUDIES + """
      AND NULLIF(BTRIM(s.accession_number), '') IS NOT NULL
      {filters}
)
SELECT st.is_critical, st.affirmed_labels, st.month, st.modality, st.patient_class,
       COALESCE((SELECT MIN(x.exam_done_at) FROM etl_orders eo
                   JOIN std_worklist_exam_done x ON x.site_worklist_key = eo.order_dbid
                  WHERE eo.study_db_uid = st.study_db_uid), st.insert_time) AS start_at,
       LEAST(st.prelim_at, st.final_at) AS first_at, st.final_at
FROM studies st
"""

# The labels ticked critical now, as the NLP worker counts them (_critical_of): not benign, and
# every phrase of the label ticked.
_CRITICAL_LABELS_SQL = """
SELECT canonical_label FROM oru_diagnosis_vocabulary
WHERE active
GROUP BY canonical_label
HAVING bool_or(NOT is_benign) AND bool_and(is_critical)
ORDER BY canonical_label
"""


def _hours(start, end):
    if start is None or end is None or end <= start:
        return None
    return (end - start).total_seconds() / 3600.0


def _percentile(values, p):
    """PERCENTILE_CONT of sorted values."""
    pos = p * (len(values) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (pos - lo)


def stats(hours):
    """{'n', 'median', 'p90'} of the measured hours (None left out)."""
    v = sorted(h for h in hours if h is not None)
    if not v:
        return {'n': 0, 'median': None, 'p90': None}
    return {'n': len(v), 'median': round(_percentile(v, 0.5), 2), 'p90': round(_percentile(v, 0.9), 2)}


def _fmt(h):
    return f"{h:g}"


def band_labels(limits):
    out, low = [], None
    for upper in limits:
        out.append(f"≤ {_fmt(upper)} h" if low is None else f"{_fmt(low)}–{_fmt(upper)} h")
        low = upper
    out.append(f"> {_fmt(low)} h")
    return out


def bands(hours, limits):
    """[{'label', 'n', 'pct'}] of the measured hours in the bands of limits (upper limits, hours)."""
    counts = tat_bands.band_counts([h * 60 for h in hours if h is not None], limits)
    total = sum(counts)
    return [{'label': label, 'n': n, 'pct': round(100.0 * n / total, 1) if total else 0.0}
            for label, n in zip(band_labels(limits), counts)]


def _group(rows, key):
    out = {}
    for r in rows:
        out.setdefault(key(r), []).append(r)
    return out


def within(rows, limit_h):
    """{'limit', 'n', 'pct'}: the rows whose first result came within limit_h hours, of those measured."""
    measured = [r['first_h'] for r in rows if r['first_h'] is not None]
    n = sum(1 for h in measured if h <= limit_h)
    return {'limit': limit_h, 'n': n, 'pct': round(100.0 * n / len(measured), 1) if measured else None}


def _medians(rows, limit_h=None):
    out = {'n': len(rows),
           'first': stats(r['first_h'] for r in rows),
           'final': stats(r['final_h'] for r in rows)}
    if limit_h is not None:
        out['first_within'] = within(rows, limit_h)
    return out


def build(start, end, params=None, filters='', within_h=None, source='etl_didb_studies', joins=None):
    """The figures for studies dated start..end. params / filters: the report's filters on aliases
    s and m (Report 36: its left panel, utils.report_filters.sidebar_filters; Report 38: the ER
    rule and its modality dropdown). within_h: the target the first result is measured against
    (Report 38's reporting target); by default the first limit of the wet read bands.
    source / joins: where the studies are read and the joins giving m (and p) beside them; the
    Super Report passes its period's studies, read once (routes/super_report._studies_once)."""
    limits = tat_bands.load_bands()
    critical_labels = [r[0] for r in db.session.execute(text(_CRITICAL_LABELS_SQL))]
    ticked = set(critical_labels)
    out = {'reported': 0, 'critical': 0, 'critical_labels': critical_labels,
           'limits': {'first': limits['wetread'], 'final': limits['approve']},
           'band_labels': {'first': band_labels(limits['wetread']), 'final': band_labels(limits['approve'])},
           'overall': {}, 'by_label': [], 'by_month': [], 'by_modality': [], 'by_class': []}

    bind = {**(params or {}), 'start': start, 'end': end}
    rows = []
    sql = _SQL.format(filters=filters or '', source=source, joins=_MAP_JOIN if joins is None else joins)
    for r in db.session.execute(text(sql), bind).mappings():
        rows.append({'critical': bool(r['is_critical']),
                     'labels': [l for l in (r['affirmed_labels'] or []) if l in ticked],
                     'month': r['month'], 'modality': r['modality'], 'patient_class': r['patient_class'],
                     'first_h': _hours(r['start_at'], r['first_at']),
                     'final_h': _hours(r['start_at'], r['final_at'])})
    crit = [r for r in rows if r['critical']]
    other = [r for r in rows if not r['critical']]
    out['reported'], out['critical'] = len(rows), len(crit)
    if not rows:
        return out

    for name, group in (('critical', crit), ('other', other)):
        firsts = [r['first_h'] for r in group]
        finals = [r['final_h'] for r in group]
        out['overall'][name] = {
            'n': len(group), 'first': stats(firsts), 'final': stats(finals),
            'first_bands': bands(firsts, out['limits']['first']),
            'final_bands': bands(finals, out['limits']['final'])}
    limit_h = within_h if within_h is not None else out['limits']['first'][0]
    out['first_within'] = within(crit, limit_h)

    per_label = {}
    for r in crit:
        for label in r['labels']:
            per_label.setdefault(label, []).append(r)
    out['by_label'] = sorted(({'label': label, **_medians(group, limit_h)} for label, group in per_label.items()),
                             key=lambda x: (-x['n'], x['label']))

    crit_by, other_by = _group(crit, lambda r: r['month']), _group(other, lambda r: r['month'])
    for month in sorted(set(crit_by) | set(other_by)):
        c, o = _medians(crit_by.get(month, [])), _medians(other_by.get(month, []))
        out['by_month'].append({'month': month, 'critical': c, 'other': o})

    for field, target, order in (('modality', 'by_modality', None), ('patient_class', 'by_class', CLASS_ORDER)):
        crit_by, other_by = _group(crit, lambda r: r[field]), _group(other, lambda r: r[field])
        keys = [k for k in order if k in crit_by or k in other_by] if order else \
            sorted(set(crit_by) | set(other_by), key=lambda k: (-len(crit_by.get(k, [])), k))
        out[target] = [{'key': k, 'critical': _medians(crit_by.get(k, [])), 'other': _medians(other_by.get(k, []))}
                       for k in keys]
    return out


def summary(c, top=8):
    """The headline of build()'s figures and its largest findings, for the Super Report's card,
    analysis and email (the page compares two periods; the month and modality rows stay on
    Report 36)."""
    if not c:
        return None
    out = {k: c.get(k) for k in ('reported', 'critical', 'critical_labels', 'first_within', 'limits')}
    out['overall'] = {name: {k: g.get(k) for k in ('n', 'first', 'final')}
                      for name, g in (c.get('overall') or {}).items()}
    out['by_label'] = (c.get('by_label') or [])[:top]
    return out
