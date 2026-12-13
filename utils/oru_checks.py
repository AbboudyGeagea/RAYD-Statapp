"""
utils/oru_checks.py — a radiologist's check of the NLP's findings (migration 0193, 2026-12-13).

On the ORU page ("Check the findings"), a radiologist opens a finding, is shown random reports the
NLP labelled with it, one at a time, and says whether the report does say it: right, wrong (why,
when known), or not sure. Per finding, right / (right + wrong) is the share of the NLP's labels
that are right (its precision). It says nothing of the reports the NLP missed (its recall): that
would need random reports WITHOUT the label, a later step if this one is used.

Reads through the rh views like every request (rule 0): the reports of the hospital served. A
check never changes hl7_oru_analysis (rule 5); it is written to public.oru_label_checks.
"""
from sqlalchemy import text

from db import db

TARGET = 50                        # checks per finding: its precision to about +/-14 points
VERDICTS = ('right', 'wrong', 'unsure')
REASONS = ('negated', 'history', 'other_meaning', 'other')


def summary(critical_labels=()):
    """Every finding the NLP has stored, with its reports and its checks, critical ones first.
    precision: right / (right + wrong) in %, None before any right or wrong."""
    rows = db.session.execute(text("""
        WITH n AS (
            SELECT l AS label, COUNT(*) AS reports
            FROM hl7_oru_analysis a, unnest(a.affirmed_labels) AS l
            GROUP BY l
        ), c AS (
            SELECT c.label,
                   COUNT(*) FILTER (WHERE verdict = 'right')  AS right_n,
                   COUNT(*) FILTER (WHERE verdict = 'wrong')  AS wrong_n,
                   COUNT(*) FILTER (WHERE verdict = 'unsure') AS unsure_n,
                   COUNT(DISTINCT checked_by)                 AS people,
                   MAX(checked_at)                            AS last_at
            FROM public.oru_label_checks c
            WHERE c.report_id IN (SELECT id FROM hl7_oru_reports)
            GROUP BY c.label
        ), w AS (
            SELECT c.label, c.reason, COUNT(*) AS n
            FROM public.oru_label_checks c
            WHERE c.verdict = 'wrong' AND c.reason IS NOT NULL
              AND c.report_id IN (SELECT id FROM hl7_oru_reports)
            GROUP BY 1, 2
        )
        SELECT n.label, n.reports,
               COALESCE(c.right_n, 0) AS right_n, COALESCE(c.wrong_n, 0) AS wrong_n,
               COALESCE(c.unsure_n, 0) AS unsure_n, COALESCE(c.people, 0) AS people, c.last_at,
               (SELECT jsonb_object_agg(w.reason, w.n) FROM w WHERE w.label = n.label) AS reasons
        FROM n LEFT JOIN c ON c.label = n.label
    """)).mappings().fetchall()
    critical = set(critical_labels or ())
    out = []
    for r in rows:
        right, wrong = int(r['right_n']), int(r['wrong_n'])
        out.append({
            'label': r['label'], 'reports': int(r['reports']), 'critical': r['label'] in critical,
            'right': right, 'wrong': wrong, 'unsure': int(r['unsure_n']),
            'checked': right + wrong + int(r['unsure_n']), 'people': int(r['people']),
            'last_at': r['last_at'].isoformat() if r['last_at'] else None,
            'precision': round(100.0 * right / (right + wrong), 1) if right + wrong else None,
            'reasons': r['reasons'] or {},
        })
    out.sort(key=lambda x: (not x['critical'], -x['reports'], x['label']))
    return {'labels': out, 'target': TARGET}


def next_report(label, skip=()):
    """A random report the NLP labelled with label that nobody checked for it, or None. skip: ids
    the person passed over this time (shown again another time)."""
    row = db.session.execute(text("""
        SELECT r.id, r.accession_number, r.procedure_code, r.procedure_name, r.modality,
               r.result_datetime, r.report_text, r.impression_text, a.nlp_version,
               a.affirmed_labels
        FROM hl7_oru_analysis a
        JOIN hl7_oru_reports r ON r.id = a.report_id
        WHERE a.affirmed_labels @> ARRAY[CAST(:label AS text)]
          AND NOT EXISTS (SELECT 1 FROM public.oru_label_checks c
                          WHERE c.report_id = a.report_id AND c.label = :label)
          AND NOT (a.report_id = ANY(CAST(:skip AS int[])))
        ORDER BY random()
        LIMIT 1
    """), {'label': label, 'skip': [int(s) for s in skip or ()]}).mappings().first()
    if not row:
        return None
    phrases = [p for (p,) in db.session.execute(text("""
        SELECT phrase FROM oru_diagnosis_vocabulary
        WHERE canonical_label = :label AND active ORDER BY length(phrase) DESC
    """), {'label': label})]
    return {
        'report_id': row['id'], 'accession': row['accession_number'],
        'procedure': row['procedure_name'] or row['procedure_code'], 'modality': row['modality'],
        'date': row['result_datetime'].isoformat() if row['result_datetime'] else None,
        'report_text': row['report_text'] or '', 'impression': row['impression_text'] or '',
        'nlp_version': row['nlp_version'], 'labels': list(row['affirmed_labels'] or []),
        'phrases': phrases,
    }


class CheckError(ValueError):
    pass


def record(report_id, label, verdict, reason, user_id):
    """Store one verdict (a second check of the same report and finding replaces the first)."""
    if verdict not in VERDICTS:
        raise CheckError('verdict must be right, wrong or unsure')
    if reason is not None and (verdict != 'wrong' or reason not in REASONS):
        raise CheckError('a reason is given only for a wrong finding: ' + ', '.join(REASONS))
    found = db.session.execute(text("""
        SELECT a.nlp_version FROM hl7_oru_analysis a
        WHERE a.report_id = :id AND a.affirmed_labels @> ARRAY[CAST(:label AS text)]
    """), {'id': report_id, 'label': label}).first()
    if not found:
        raise LookupError('no such report with this finding')
    db.session.execute(text("""
        INSERT INTO public.oru_label_checks (report_id, label, verdict, reason, nlp_version, checked_by)
        VALUES (:id, :label, :verdict, :reason, :version, :user)
        ON CONFLICT (report_id, label) DO UPDATE SET
            verdict = EXCLUDED.verdict, reason = EXCLUDED.reason, nlp_version = EXCLUDED.nlp_version,
            checked_by = EXCLUDED.checked_by, checked_at = NOW()
    """), {'id': report_id, 'label': label, 'verdict': verdict, 'reason': reason,
           'version': found[0], 'user': user_id})
    db.session.commit()
