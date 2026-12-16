-- Migration 0198: the critical notes and flags of SJH's studies, read again once (16 Dec 2026).
-- *** LAUMC BRANCH ONLY ***
--
-- Migration 0195's one-time reading of 2026's critical notes and PACS critical flags ran on RH's
-- database, where SJH's studies older than 10 days no longer are: their notes were removed as
-- "study not held" and their flags found no study. Found on the November check: PACS had one
-- critical note (114002) RAYD lacked, on an SJH study. The ETL now keeps them for the site route
-- (ETL_JOBS/etl_sticky_notes.py, etl_didb_studies.fill_critical_flags); without these two marks,
-- which live on the main database, it reads 2026 again the next night: two light reads, about
-- 52,000 notes. Nothing to undo: rows are upserted on their PACS key.

DELETE FROM settings WHERE key IN ('critical_notes_classified', 'critical_flags_filled');
