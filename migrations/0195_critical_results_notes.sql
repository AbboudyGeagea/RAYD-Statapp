-- Migration 0195: critical results in RAYD (Report 41, tab "Critical results").
-- *** LAUMC BRANCH ONLY ***
--
-- The hospital ran scripts/sql/critical_results_simple_oracle.sql on the PACS to list critical
-- results: notes whose text holds CRITICAL and FOUND or REPORTED (sticky notes, ATTRIBUTES 113000,
-- and the PACS critical-result messages, 114000 / 114002), the PACS critical flag, and the
-- 30-minute check from the first open. Operator 2026-12-14: RAYD lists them instead, so the PACS
-- database is not queried by hand; same definitions as that query.
--
-- etl_sticky_notes (migration 0143) copies DIDB_STUDY_DATA rows of TYPE 1. It now also keeps
--   attributes          113000 = a sticky note; another value = a critical-result message, copied
--                       only when critical (ETL_JOBS/etl_sticky_notes.py)
--   critical_found      the note's text holds CRITICAL and FOUND
--   critical_reported   the note's text holds CRITICAL and REPORTED
-- both decided in Oracle (the text never leaves the PACS), for notes created from 1 January 2026
-- (operator); NULL before, and until the one-time re-read (settings critical_notes_classified)
-- has run on the first night after this migration. Every existing row is a sticky note.
-- Readers of sticky notes (Report 37, Report 41's "Sticky note") keep attributes = '113000'.
--
-- etl_didb_studies gets the PACS critical flag, DIDB_STUDIES.CRITICAL_RESULTS_STATUS and
-- CRITICAL_RESULTS_UPDATE_DATE (used on 1 study of 13,963 from 1 Nov to 7 Dec 2026). The nightly
-- studies copy reads them; a one-time read fills the studies dated since 1 January 2026 (settings
-- critical_flags_filled). rh.etl_didb_studies lists the table's columns: rebuilt below.

ALTER TABLE public.etl_sticky_notes ADD COLUMN IF NOT EXISTS attributes TEXT;
ALTER TABLE public.etl_sticky_notes ADD COLUMN IF NOT EXISTS critical_found BOOLEAN;
ALTER TABLE public.etl_sticky_notes ADD COLUMN IF NOT EXISTS critical_reported BOOLEAN;

UPDATE public.etl_sticky_notes SET attributes = '113000' WHERE attributes IS NULL;

CREATE INDEX IF NOT EXISTS idx_etl_sticky_notes_critical
    ON public.etl_sticky_notes (date_created)
    WHERE critical_found OR critical_reported;

ALTER TABLE public.etl_didb_studies ADD COLUMN IF NOT EXISTS critical_results_status TEXT;
ALTER TABLE public.etl_didb_studies ADD COLUMN IF NOT EXISTS critical_results_update_date TIMESTAMP;

CREATE INDEX IF NOT EXISTS idx_etl_didb_studies_critical_flag
    ON public.etl_didb_studies (study_date)
    WHERE critical_results_status IS NOT NULL;

SELECT rh_refresh_views();
