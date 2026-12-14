-- Migration 0194: Report 41, report turnaround by patient type (Urgent / IN / OUT).
-- *** LAUMC BRANCH ONLY ***
--
-- The hospital's request, 14 Dec 2026: the turnaround of radiology reports for Urgent, IN and OUT
-- patients at RH, exam by exam (exam done, images arrival, first open, sticky note, signed 1,
-- first open after signed 1, approved), against its limits, as three separate Excel files
-- (routes/report_41.py, utils/report_tat.py).
--
-- A report like every other (CLAUDE.md rule 8): the catalogue row and the licence entry; access
-- per user and site (rule 9, nothing granted here: Super user, CHT and Administrator open every
-- report). The indexes it reads through already exist (etl_pacs_audit_events by study UID,
-- std_reports by accession, etl_sticky_notes by study).

INSERT INTO report_template (report_id, report_name, long_description, report_sql_query,
                             required_parameters, visualization_type, is_base)
VALUES (
    41,
    'Report Turnaround by Patient Type',
    'Each exam from exam done to the approved report, for Urgent, IN and OUT patients: exam done, images arrival, first open, sticky note, signed 1 and the resident, first open after signed 1, approved and the radiologist, with the minutes between them against the hospital''s limits. Per month, and one Excel file per patient type.',
    NULL,   -- routes/report_41.py and utils/report_tat.py run their own queries
    'start_date,end_date',
    'table',
    TRUE
)
ON CONFLICT (report_id) DO UPDATE
    SET report_name      = EXCLUDED.report_name,
        long_description = EXCLUDED.long_description,
        is_base          = TRUE;

UPDATE settings
SET value = jsonb_set(
    value::jsonb,
    '{reports}',
    (
        SELECT jsonb_agg(DISTINCT elem::int ORDER BY elem::int)
        FROM jsonb_array_elements(COALESCE(value::jsonb->'reports', '[]'::jsonb) || '41'::jsonb) AS elem
    )
)::text
WHERE key = 'license'
  AND value::jsonb->'reports' IS NOT NULL
  AND NOT (value::jsonb->'reports' @> '41'::jsonb);
