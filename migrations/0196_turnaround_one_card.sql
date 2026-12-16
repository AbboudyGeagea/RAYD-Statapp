-- Migration 0196: Reports 36 and 41 are one page, one card (operator, 16 Dec 2026).
-- *** LAUMC BRANCH ONLY ***
--
-- Fewer cards in Clinical KPIs: Report 41's tabs (Urgent / IN / OUT / Critical notes) joined Report
-- 36's on one page (routes/report_36.turnaround_page). Both rows, licence entries and accesses
-- stay: the exam tabs list MRNs and accession numbers, so they keep Report 41's own access. An
-- account with both sees Report 36's card only; one with Report 41 alone sees Report 41's.
-- The names say which access opens what on the users page. Nothing is granted here.

UPDATE report_template
   SET report_name = 'Reporting Turnaround & Radiologist TAT',
       long_description = 'By radiologist: turnaround (TAT) per radiologist and resident from the PACS signatures, '
                       || 'time bands, the RIS / PACS / reading comparison, modality and patient wait, workload, '
                       || 'exams waiting to be read and critical findings (ER studies are on Report 38). '
                       || 'By exam, with its own access: every Urgent, IN and OUT exam against the hospital''s limits, '
                       || 'critical notes, and the Excel files.'
 WHERE report_id = 36;

UPDATE report_template
   SET report_name = 'Reporting Turnaround: By Exam (patient lists)'
 WHERE report_id = 41;

-- Whoever starred Report 41 keeps a star on the card that now holds it. users.favorites is a JSON
-- list kept as text ('[22, 41]'); anything else is left alone (CASE: the cast runs only after the
-- pattern matched). The column is the one app.py adds at startup.
ALTER TABLE users ADD COLUMN IF NOT EXISTS favorites TEXT DEFAULT '[]';

UPDATE users
   SET favorites = (favorites::jsonb || '36'::jsonb)::text
 WHERE CASE WHEN favorites ~ '^ *[[] *[0-9]+ *(, *[0-9]+ *)*[]] *$'
            THEN favorites::jsonb @> '41'::jsonb AND NOT favorites::jsonb @> '36'::jsonb
            ELSE FALSE END;
