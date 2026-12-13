-- 0193_oru_label_checks.sql — a radiologist's check of the NLP's findings, one report at a time
-- (2026-12-13, operator: "Radiologist sample check page").
--
-- The findings counted by the ORU page, Report 36's critical tab and the Super Report are read
-- from the report text by the NLP (hl7_oru_analysis.affirmed_labels), and no person has checked
-- them. On the ORU page ("Check the findings"), a radiologist is shown random reports the NLP
-- labelled with a finding and says whether the report does say it: right, wrong (with why, when
-- known), or not sure. Per finding: right / (right + wrong) is the share of the NLP's labels that
-- are right (its precision); 50 checks per finding give it to about ±14 points.
--
-- One verdict per report and finding (a second check replaces the first, and says who). The
-- NLP version is kept with the verdict: a finding checked on v6 may read differently on v7.
-- Never written by the NLP worker; hl7_oru_analysis is not changed by a check (rule 5).
-- Follows its report: deleted with it, moved with it to its hospital's database
-- (ETL_JOBS/etl_site_route.py). Runs on every site database (rule 10).

CREATE TABLE IF NOT EXISTS oru_label_checks (
    id           SERIAL PRIMARY KEY,
    report_id    INTEGER NOT NULL REFERENCES hl7_oru_reports(id) ON DELETE CASCADE,
    label        VARCHAR(100) NOT NULL,
    verdict      VARCHAR(10) NOT NULL CHECK (verdict IN ('right', 'wrong', 'unsure')),
    -- why it is wrong: negated (the report says it is absent), history (an old or treated
    -- finding), other_meaning (the words mean something else), other
    reason       VARCHAR(20) CHECK (reason IN ('negated', 'history', 'other_meaning', 'other')),
    nlp_version  VARCHAR(50),
    checked_by   INTEGER,                     -- users.id; no foreign key: a check outlives its account
    checked_at   TIMESTAMP NOT NULL DEFAULT NOW(),
    UNIQUE (report_id, label)
);

CREATE INDEX IF NOT EXISTS oru_label_checks_label ON oru_label_checks (label, verdict);
