-- Migration 0188: RIS steps found by their report (item 2B, 2026-12-07).
-- *** LAUMC BRANCH ONLY ***
--
-- Report 36's Radiologists tab counts PACS studies; the RIS counts procedures. Abdomen + pelvis
-- (and other procedures scanned together) are one PACS study and one report but two or three
-- RIS procedures, and only one of them links to the study (April-July 2026 on CTHD: 680 of the
-- 744 procedures without a study of their own shared their report with the one that had it;
-- scripts/sql/report36_vs_ris_signed.sql). The tab now shows the RIS procedures of each study's
-- report next to its studies (utils/sign_tat.py), which reads std_pps by report_key.

CREATE INDEX IF NOT EXISTS idx_std_pps_report_key ON std_pps (report_key);
