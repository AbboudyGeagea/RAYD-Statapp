-- scripts/sql/report36_vs_ris_signed.sql — reports signed per radiologist: the RIS's way against
-- Report 36's way, on RAYD's own copies (operator 2026-12-07, item 2B). READ-ONLY, Postgres.
-- On the server, from /opt/rayd (defaults: November 2026, RIS device 26569 = CTHD):
--   sudo docker exec -i rayd_db psql -U etl_user -d etl_db < scripts/sql/report36_vs_ris_signed.sql
-- Another period / device:
--   sudo docker exec -i rayd_db psql -U etl_user -d etl_db -v d_from=2026-04-01 -v d_to=2026-07-31 -v ris_key=26569 < scripts/sql/report36_vs_ris_signed.sql
--
-- The two count different things:
--   RIS (the operator's worklist query)   one row per RIS procedure (SITE_WORKLIST / SPS), on
--       the device the RIS PERFORMED it on (PPS.MODALITY_KEY), by the day it was PERFORMED
--       (PPS.START_DATETIME), credited to the APPROVER OF THE LATEST REPORT VERSION (REPORT
--       IS_MAX_VERSION: an addendum re-approved by someone else moves it), every patient type.
--   Report 36, Radiologists tab           one row per PACS STUDY (two procedures scanned together
--       are one study), on the PACS device that stored it, by STUDY DATE, credited to the FIRST
--       approval in the PACS audit trail, only for studies that reached the PACS while the audit
--       copy holds them, ER left out (since 7 Dec), and the left panel's filters (the URL sent had
--       patient class O = outpatients only, and April to July, not November).
-- Below: A = the RIS's way, B = Report 36's way, C = where they part, D = the same study credited
-- to two people, E = why a RIS procedure has no PACS study of its own. Names: RIS = its staff list; PACS = the login and its alias (Mapping).

\if :{?d_from} \else \set d_from 2026-11-01 \endif
\if :{?d_to}   \else \set d_to   2026-11-30 \endif
\if :{?ris_key} \else \set ris_key 26569 \endif
\pset footer off

\echo
\echo '== The PACS audit copy (Report 36 counts only studies that arrived inside it)'
SELECT (SELECT value FROM settings WHERE key = 'pacs_audit_copied_from')  AS audit_copy_from,
       (SELECT value FROM settings WHERE key = 'pacs_audit_copied_until') AS audit_copy_until,
       (SELECT string_agg(aetitle, ', ') FROM aetitle_modality_map
         WHERE ris_modality_key = :ris_key
            OR UPPER(TRIM(ris_aetitle)) IN (SELECT UPPER(TRIM(aetitle)) FROM aetitle_modality_map
                                             WHERE ris_modality_key = :ris_key)) AS pacs_devices_of_this_ris_device;

\echo
\echo '== A. The RIS way: procedures performed on the device, by approver of the latest report version'
WITH ris AS (
    SELECT p.pps_key, p.study_db_uid, r.approved_by_resource_id_key AS appr
    FROM std_pps p
    LEFT JOIN std_reports r ON r.report_key = p.report_key AND r.is_max_version
    WHERE p.modality_key = :ris_key
      AND p.start_datetime >= DATE :'d_from' AND p.start_datetime < DATE :'d_to' + 1
)
SELECT COALESCE(NULLIF(BTRIM(concat_ws(', ', res.last_name, res.first_name)), ''),
                CASE WHEN ris.appr IS NULL THEN '(not approved)' ELSE 'key ' || ris.appr END) AS ris_approver,
       COUNT(*)                        AS ris_procedures,
       COUNT(DISTINCT ris.study_db_uid) AS their_pacs_studies,
       COUNT(*) FILTER (WHERE ris.study_db_uid IS NULL) AS no_pacs_study
FROM ris
LEFT JOIN LATERAL (SELECT x.last_name, x.first_name FROM std_resources_ris x
                    WHERE x.resource_id_key = ris.appr LIMIT 1) res ON TRUE
GROUP BY 1
ORDER BY 2 DESC;

\echo
\echo '== B. Report 36 way: PACS studies on the device, by first PACS approval (all, outpatient, ER, before the audit copy)'
WITH dev AS (
    SELECT UPPER(TRIM(aetitle)) AS ae FROM aetitle_modality_map WHERE ris_modality_key = :ris_key
    UNION
    SELECT UPPER(TRIM(m2.aetitle)) FROM aetitle_modality_map m1
    JOIN aetitle_modality_map m2 ON UPPER(TRIM(m2.ris_aetitle)) = UPPER(TRIM(m1.aetitle))
    WHERE m1.ris_modality_key = :ris_key
),
cov AS (SELECT NULLIF((SELECT value FROM settings WHERE key = 'pacs_audit_copied_from'), '')::date AS f),
st AS (
    SELECT s.study_db_uid, BTRIM(s.study_instance_uid) AS uid, s.patient_class, s.patient_location, s.insert_time
    FROM etl_didb_studies s
    WHERE UPPER(TRIM(s.storing_ae)) IN (SELECT ae FROM dev)
      AND s.study_date BETWEEN DATE :'d_from' AND DATE :'d_to'
      AND COALESCE(s.study_modality, '') NOT IN ('SR', 'OT', 'BMD')
),
sg AS (
    SELECT st.*, (SELECT e.user_name FROM etl_pacs_audit_events e
                   WHERE e.study_instance_uid = st.uid AND e.kind = 'approve'
                   ORDER BY e.event_at, e.log_dbid LIMIT 1) AS signer
    FROM st
)
SELECT COALESCE(a.canonical_name || ' (' || sg.signer || ')', sg.signer, '(no PACS approval)') AS pacs_first_approver,
       COUNT(*)                                                              AS pacs_studies,
       COUNT(*) FILTER (WHERE sg.patient_class = 'O' AND NOT (UPPER(COALESCE(sg.patient_location, '')) = 'ER' OR COALESCE(sg.patient_class, '') ILIKE '%ER%' OR COALESCE(sg.patient_class, '') ILIKE '%Emergency%')) AS outpatient_not_er,
       COUNT(*) FILTER (WHERE (UPPER(COALESCE(sg.patient_location, '')) = 'ER' OR COALESCE(sg.patient_class, '') ILIKE '%ER%' OR COALESCE(sg.patient_class, '') ILIKE '%Emergency%')) AS er,
       COUNT(*) FILTER (WHERE sg.insert_time < (SELECT f FROM cov))                AS before_audit_copy
FROM sg
LEFT JOIN physician_alias_map a ON a.dismissed = false AND a.alias = sg.signer
GROUP BY 1
ORDER BY 2 DESC;

\echo
\echo '== C. Where the totals part'
WITH ris AS (
    SELECT p.pps_key, p.study_db_uid, r.approved_by_resource_id_key AS appr
    FROM std_pps p
    LEFT JOIN std_reports r ON r.report_key = p.report_key AND r.is_max_version
    WHERE p.modality_key = :ris_key
      AND p.start_datetime >= DATE :'d_from' AND p.start_datetime < DATE :'d_to' + 1
),
dev AS (
    SELECT UPPER(TRIM(aetitle)) AS ae FROM aetitle_modality_map WHERE ris_modality_key = :ris_key
    UNION
    SELECT UPPER(TRIM(m2.aetitle)) FROM aetitle_modality_map m1
    JOIN aetitle_modality_map m2 ON UPPER(TRIM(m2.ris_aetitle)) = UPPER(TRIM(m1.aetitle))
    WHERE m1.ris_modality_key = :ris_key
),
st AS (
    SELECT s.study_db_uid, s.study_date, s.storing_ae, s.patient_location, s.patient_class
    FROM etl_didb_studies s
    WHERE s.study_db_uid IN (SELECT study_db_uid FROM ris WHERE study_db_uid IS NOT NULL)
)
SELECT 'RIS procedures performed on the device'                       AS step, COUNT(*) AS n FROM ris
UNION ALL SELECT '  of which approved on the RIS',                     COUNT(*) FROM ris WHERE appr IS NOT NULL
UNION ALL SELECT '  of which with a PACS study',                       COUNT(*) FROM ris WHERE study_db_uid IS NOT NULL
UNION ALL SELECT 'their distinct PACS studies (procedures scanned together = 1)', COUNT(DISTINCT study_db_uid) FROM ris
UNION ALL SELECT '  of which stored by another PACS device',           COUNT(*) FROM st WHERE UPPER(TRIM(storing_ae)) NOT IN (SELECT ae FROM dev)
UNION ALL SELECT '  of which with a study date outside the period',    COUNT(*) FROM st WHERE study_date NOT BETWEEN DATE :'d_from' AND DATE :'d_to'
UNION ALL SELECT '  of which ER (Report 36 leaves them out)',          COUNT(*) FROM st WHERE UPPER(COALESCE(patient_location, '')) = 'ER' OR COALESCE(patient_class, '') ILIKE '%ER%' OR COALESCE(patient_class, '') ILIKE '%Emergency%';

\echo
\echo '== D. The same PACS study, two different people credited (RIS latest approver vs PACS first approval)'
WITH ris AS (
    SELECT DISTINCT ON (p.study_db_uid) p.study_db_uid, r.approved_by_resource_id_key AS appr
    FROM std_pps p
    JOIN std_reports r ON r.report_key = p.report_key AND r.is_max_version
    WHERE p.modality_key = :ris_key AND p.study_db_uid IS NOT NULL
      AND p.start_datetime >= DATE :'d_from' AND p.start_datetime < DATE :'d_to' + 1
      AND r.approved_by_resource_id_key IS NOT NULL
    ORDER BY p.study_db_uid, p.pps_key
),
pair AS (
    SELECT concat_ws(', ', res.last_name, res.first_name) AS ris_approver, res.resource_id AS ris_login,
           (SELECT e.user_name FROM etl_pacs_audit_events e
             WHERE e.study_instance_uid = BTRIM(s.study_instance_uid) AND e.kind = 'approve'
             ORDER BY e.event_at, e.log_dbid LIMIT 1) AS pacs_login
    FROM ris
    JOIN etl_didb_studies s ON s.study_db_uid = ris.study_db_uid
    LEFT JOIN LATERAL (SELECT x.last_name, x.first_name, x.resource_id FROM std_resources_ris x
                        WHERE x.resource_id_key = ris.appr LIMIT 1) res ON TRUE
)
SELECT ris_approver, ris_login, COALESCE(pacs_login, '(no PACS approval)') AS pacs_first_approver, COUNT(*) AS studies
FROM pair
WHERE pacs_login IS NULL OR LOWER(SPLIT_PART(pacs_login, '@', 1)) <> LOWER(SPLIT_PART(COALESCE(ris_login, ''), '@', 1))
GROUP BY 1, 2, 3
ORDER BY 4 DESC
LIMIT 40;

\echo
\echo '== E. RIS procedures with no PACS study of their own: why'
WITH ris AS (
    SELECT p.pps_key, p.patient_person_key, p.study_db_uid, p.report_key, p.study_instance_uid,
           p.discontinued_reason, p.procedure_name, p.start_datetime::date AS day,
           r.approved_by_resource_id_key AS appr
    FROM std_pps p
    LEFT JOIN std_reports r ON r.report_key = p.report_key AND r.is_max_version
    WHERE p.modality_key = :ris_key
      AND p.start_datetime >= DATE :'d_from' AND p.start_datetime < DATE :'d_to' + 1
),
un AS (
    SELECT u.*,
           CASE
             WHEN u.report_key IS NOT NULL AND EXISTS (SELECT 1 FROM ris k WHERE k.study_db_uid IS NOT NULL
                       AND k.report_key = u.report_key)
               THEN '1 same report as a procedure that has the PACS study (one report, several procedures)'
             WHEN EXISTS (SELECT 1 FROM ris k WHERE k.study_db_uid IS NOT NULL
                       AND k.patient_person_key = u.patient_person_key AND k.day = u.day)
               THEN '2 same patient, same day, another procedure has the PACS study (scanned together)'
             WHEN NULLIF(BTRIM(u.discontinued_reason), '') IS NOT NULL THEN '3 discontinued on the RIS'
             WHEN u.study_instance_uid IS NULL THEN '4 no study UID on the RIS step'
             ELSE '5 study not found in the PACS copy'
           END AS why
    FROM ris u WHERE u.study_db_uid IS NULL
)
SELECT why, COUNT(*) AS procedures, COUNT(*) FILTER (WHERE appr IS NOT NULL) AS approved_on_ris
FROM un GROUP BY 1 ORDER BY 1;

\echo
\echo '== E2. The procedures most often without a PACS study of their own (top 15)'
WITH ris AS (
    SELECT p.procedure_name, p.study_db_uid
    FROM std_pps p
    WHERE p.modality_key = :ris_key
      AND p.start_datetime >= DATE :'d_from' AND p.start_datetime < DATE :'d_to' + 1
)
SELECT COALESCE(procedure_name, '(none)') AS procedure, COUNT(*) FILTER (WHERE study_db_uid IS NULL) AS without_study,
       COUNT(*) AS performed
FROM ris GROUP BY 1 HAVING COUNT(*) FILTER (WHERE study_db_uid IS NULL) > 0
ORDER BY 2 DESC LIMIT 15;
