-- Migration 0190: Report 25's template gives each row's study_db_uid
-- *** LAUMC BRANCH ONLY ***
--
-- Operator, 2026-12-11: Report 38 (the ER dashboard) found 1 ER study at SJH against RH's 7,085
-- in 2026, because SJH's PACS writes no patient location (DEF on 41,559 of 41,808 studies). An ER
-- study is now also one whose HIS order came from the emergency department (EM, ER, ED, SJH's
-- with -J), matched through the RIS order (utils/report_filters.er_study_sql). That needs the
-- study's id; Report 36's workload tab applies the rule to Report 25's template, whose rows had
-- none. One column added at the end; every other column stays as migration 0110 wrote it.

UPDATE report_template
SET report_sql_query = replace(report_sql_query,
                               's.patient_db_uid as patient_id',
                               's.patient_db_uid as patient_id,
        s.study_db_uid')
WHERE report_id = 25
  AND report_sql_query NOT LIKE '%s.study_db_uid%';
