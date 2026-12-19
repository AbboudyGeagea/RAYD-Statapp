-- Migration 0085: a modality the hospital no longer uses can be marked Retired (customer, 2026-12-19).
--
-- CR is no longer used at CHN, but it kept showing with 0 studies ("Quietest modality: CR" on the
-- Super Report, an empty row on the Capacity Ladder). Deleting its map row does not hold: the ETL
-- (etl_runner._sync_lookup_tables) puts a row back for every modality that ever had a study.
--
-- retired = TRUE takes the modality out of the lists built from the map itself: Super Report's
-- Quietest modality, the Capacity Ladder, the Live Feed's modality list, the modality dropdowns and
-- Report 25's filter tree. It is NOT a study exclusion (CLAUDE.md convention 4): studies of a retired
-- modality, past or new, still count wherever they fall. Ticked on Modality / Procedures, per row.
--
-- CR is retired here only when it had no study in the last 180 days, so a modality still in use is
-- never hidden by this file; otherwise tick it by hand.

ALTER TABLE aetitle_modality_map ADD COLUMN IF NOT EXISTS retired BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE aetitle_modality_map m
   SET retired = TRUE
 WHERE UPPER(TRIM(m.aetitle)) = 'CR'
   AND NOT EXISTS (
        SELECT 1 FROM etl_didb_studies s
         WHERE (UPPER(TRIM(s.original_storing_ae)) = 'CR' OR UPPER(TRIM(s.study_modality)) = 'CR')
           AND s.study_date >= CURRENT_DATE - 180);
