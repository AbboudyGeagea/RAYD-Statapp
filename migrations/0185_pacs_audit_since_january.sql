-- Migration 0185: the PACS audit copy starts on 1 January 2026 (operator, 2026-12-01).
-- *** LAUMC BRANCH ONLY ***
--
-- Report 37's first open (and Report 32/36's sign times) come from the copy of the PACS audit
-- trail, ETL_JOBS/etl_pacs_audit.py, which started on 1 October 2026. Moving the start earlier
-- keeps what is already copied: each night, after the new rows, it reads up to 62 days before
-- the copy, newest first, so January-September arrive over about five nights and
-- settings.pacs_audit_copied_from moves back day by day.

INSERT INTO settings (key, value) VALUES ('pacs_audit_since', '2026-01-01')
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
