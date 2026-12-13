"""
utils/report_findings.py — how many studies had each finding in their report, for the Super
Report's "Findings in reports" block (2026-12-13, operator: "add it").

The findings are the NLP worker's labels (hl7_oru_analysis.affirmed_labels: affirmed, not negated
or historical; benign labels are never stored), on the studies of the page with a report the NLP
has read (hl7_oru_reports by accession). A study counts once per finding; a study with three
findings counts under each. "critical" marks the labels ticked critical on the ORU page now.

Descriptive and NLP-derived: it says what the reports say, for planning (how many strokes, PEs,
fractures), not how common a disease is. No person checked the labels; the block says so.
"""
from sqlalchemy import text

from db import db
from utils.critical_tat import _CRITICAL_LABELS_SQL
from utils.tat_bands import _MAP_JOIN, _NOT_STUDIES

_SQL = """
WITH st AS MATERIALIZED (
    SELECT DISTINCT s.study_db_uid, a.affirmed_labels
    FROM {source} s
    {joins}
    JOIN hl7_oru_reports o ON o.accession_number = s.accession_number
    JOIN hl7_oru_analysis a ON a.report_id = o.id
    WHERE s.study_date BETWEEN :start AND :end
      AND """ + _NOT_STUDIES + """
      AND NULLIF(BTRIM(s.accession_number), '') IS NOT NULL
      {filters}
)
SELECT NULL AS label, COUNT(*) AS n FROM st
UNION ALL
SELECT l, COUNT(DISTINCT st.study_db_uid) FROM st, unnest(st.affirmed_labels) AS l GROUP BY l
"""


def counts(start, end, params=None, filters='', source='etl_didb_studies', joins=None):
    """{'reported': studies with an analysed report, 'labels': [{'label', 'n', 'pct', 'critical'}],
    most studies first}. params / filters / source / joins: as utils.critical_tat.build."""
    ticked = {r[0] for r in db.session.execute(text(_CRITICAL_LABELS_SQL))}
    sql = _SQL.format(source=source, joins=_MAP_JOIN if joins is None else joins, filters=filters or '')
    reported, rows = 0, []
    for label, n in db.session.execute(text(sql), {**(params or {}), 'start': start, 'end': end}):
        if label is None:
            reported = int(n or 0)
        else:
            rows.append((label, int(n)))
    rows.sort(key=lambda r: (-r[1], r[0]))
    return {'reported': reported,
            'labels': [{'label': l, 'n': n, 'pct': round(100.0 * n / reported, 1) if reported else 0.0,
                        'critical': l in ticked} for l, n in rows]}
