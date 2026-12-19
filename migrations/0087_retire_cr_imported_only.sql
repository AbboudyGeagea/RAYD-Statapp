-- Migration 0087: CR is retired when the site itself made no CR study in 180 days (2026-12-19).
--
-- 0085 waited for 180 days without ANY CR study. Measured on CHN the same day: the three CR studies
-- of that window (22 Sep, 13 Oct, 29 Oct 2026) are all imported from another site (accession
-- "Import-...", utils/imported_studies.py), which every volume figure already leaves out. So 0085
-- left CR unticked, and "Quietest modality: CR" stayed. Imported studies do not count here either.
-- Retired is still no study exclusion (0085, CLAUDE.md convention 4): a CR study the site makes
-- later counts as before. A separate file, not an edit of 0085, which may already have run.

UPDATE aetitle_modality_map m
   SET retired = TRUE
 WHERE UPPER(TRIM(m.aetitle)) = 'CR'
   AND NOT m.retired
   AND NOT EXISTS (
        SELECT 1 FROM etl_didb_studies s
         WHERE (UPPER(TRIM(s.original_storing_ae)) = 'CR' OR UPPER(TRIM(s.study_modality)) = 'CR')
           AND s.study_date >= CURRENT_DATE - 180
           AND UPPER(LEFT(COALESCE(s.accession_number, ''), 7)) <> 'IMPORT-');
