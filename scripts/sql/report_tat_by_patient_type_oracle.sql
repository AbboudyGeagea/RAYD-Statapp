-- scripts/sql/report_tat_by_patient_type_oracle.sql — turnaround of radiology reports for URGENT,
-- IN and OUT patients, RH only, 2026 (operator 2026-12-14, like the critical-results collection,
-- scripts/sql/critical_results_simple_oracle.sql). THREE queries, one per patient type, one Excel
-- file each. READ-ONLY, PACS Oracle, SQL Developer or DBeaver: put the cursor in a query, run it
-- (Ctrl+Enter), right-click the grid > Export > Excel. RAYD never runs this; RAYD's Report 41
-- shows the same thing with the RIS exam done.
--
-- PACS ONLY (operator's choice): the RIS is another database, so nothing here comes from it.
--   Exam done        NOT IN THE PACS. The measures the hospital starts at exam done start here
--                    at images arrival (columns named ..._from_images). Images reach the PACS
--                    while or just after the exam is done, so these read a few minutes shorter.
--   Images arrival   DIDB_STUDIES.INSERT_TIME
--   First open       first time a resident or radiologist displayed the images or locked the
--                    study for reading (AUDITING.AUDIT_LOG, the rules of RAYD's nightly copy,
--                    ETL_JOBS/etl_pacs_audit.py). Who reads comes from the audit trail itself:
--                    a login that approved a report in the period is a radiologist, one that
--                    only signed wet reads a resident.
--   Sticky note      first sticky note (DIDB_STUDY_DATA, TYPE 1, ATTRIBUTES 113000, not deleted,
--                    not blank). Its time only; the text is never read.
--   Signed 1         first wet read signature in the PACS (status -> WETREAD); Resident = its login
--   First open after signed 1   first open or lock by a radiologist at or after Signed 1
--   Approved         first approval (status -> PENDING APPROVED, or ApprovedSign Complete);
--                    Radiologist = its login
--   MRN              DIDB_PATIENTS_VIEW.FALLBACK_PID.   Unit = the PACS patient location.
--   RH               SITE_ID 0, plus RH's mammography that double reading stamps 1 (SENO1, SENO2,
--                    AWSENO1, WL_SENO2, AE_DBT storing directly). Left out as in RAYD: structured
--                    reports and OT, cardiology and the devices RAYD never loads, no accession.
--   Patient type     URGENT = ER: location ER / ER-..., or a class holding ER (RAYD also counts
--                    an HIS order from EM / ER / ED, which the PACS does not hold, so RAYD finds
--                    a few more). IN = class I, OUT = class O, neither of them ER.
-- Minutes are whole minutes, blank when a time is missing or the end is before the start (the
-- audit trail is the reading station's clock, the rest the PACS server's). within_...: YES / NO,
-- blank when not measured. In Excel: Home > Conditional Formatting > Text that contains "NO".
--
-- Period: study date, 2026 as written. To change it, change the dates on the lines marked
-- "period" (each query has six: studies 2, signatures 2, opens 2). The audit trail is read up to
-- 8 days after the period, for reports approved after its last day. A year reads about 28 million
-- audit rows twice per query, through the EVENT_DATE index: expect several minutes a query; run it
-- out of hours, or a quarter at a time.
-- ── 1. URGENT (ER patients): within 30 min first open to Signed 1, 24 h Signed 1 to Approved ──
WITH studies AS (
    SELECT /*+ MATERIALIZE */ s.STUDY_DB_UID, s.PATIENT_DB_UID, TRIM(s.STUDY_INSTANCE_UID) AS uid_,
           s.ACCESSION_NUMBER, s.STUDY_DESCRIPTION, s.PATIENT_LOCATION,
           CAST(s.INSERT_TIME AS DATE) AS arrived_at
    FROM medistore.didb_studies s
    WHERE s.STUDY_DATE >= DATE '2026-01-01'                      -- period: first day
      AND s.STUDY_DATE <  DATE '2027-01-01'                      -- period: the day AFTER the last day
      AND (TO_CHAR(s.SITE_ID) = '0'
           OR (TO_CHAR(s.SITE_ID) = '1'
               AND UPPER(TRIM(s.STORING_AE)) IN ('SENO1', 'SENO2', 'AWSENO1', 'WL_SENO2', 'AE_DBT')))
      AND (SUBSTR(UPPER(TRIM(NVL(s.PATIENT_LOCATION, 'x'))), 1, 3) IN ('ER', 'ER-')
           OR UPPER(NVL(s.PATIENT_CLASS, 'x')) LIKE '%ER%')
      AND NVL(s.STUDY_MODALITY, 'x') NOT IN ('\SR\', '\OT\')
      AND UPPER(TRIM(NVL(s.STORING_AE, 'x'))) NOT IN ('EPIQCVX', 'AZURION', 'LAUMC', 'SVSM', 'LAUMCWFM1AR',
            'ECHOPAC-PC', 'ADW_8', 'AETITLE', 'VIVIDE9-003168', 'VIVID_S5-050514', 'TERRA',
            'VIVIDS70-003049', 'TERRA2', 'AWVASC', 'AWCTHD1', 'PHCARDIO', 'LOGIQV2-01')
      AND (s.ORIGINAL_STORING_AE IS NULL
           OR UPPER(TRIM(s.ORIGINAL_STORING_AE)) NOT IN ('EPIQCVX', 'AZURION', 'LAUMC', 'SVSM',
            'ECHOPAC-PC', 'ADW_8', 'AETITLE', 'VIVIDE9-003168', 'VIVID_S5-050514', 'TERRA',
            'VIVIDS70-003049', 'TERRA2', 'AWVASC', 'AWCTHD1', 'PHCARDIO', 'LOGIQV2-01'))
      AND s.ACCESSION_NUMBER IS NOT NULL
      AND s.STUDY_INSTANCE_UID IS NOT NULL
),
readers AS (                                   -- approved in the period = radiologist (2), only wet reads = resident (1)
    SELECT login, CASE WHEN MAX(CASE WHEN kind = 'approve' THEN 1 ELSE 0 END) = 1 THEN 2 ELSE 1 END AS rank_
    FROM (
        SELECT /*+ INDEX(g AUDIT_EVENT_DATE_INX) */
               CASE WHEN INSTR(g.DESCRIPTION, 'ApprovedSign Complete') > 0
                      OR REGEXP_LIKE(g.DESCRIPTION, '\(07a1,2a\)[^"]*"PENDING APPROVED *"') THEN 'approve'
                    ELSE 'wetread' END AS kind,
               COALESCE(LOWER(TRIM(g.USER_NAME)),
                        LOWER(TRIM(REGEXP_SUBSTR(g.DESCRIPTION, '\(07a1,d6\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                        LOWER(TRIM(REGEXP_SUBSTR(g.DESCRIPTION, '\(07a1,4a\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                        NULLIF(LOWER(TRIM(REGEXP_SUBSTR(g.DESCRIPTION, '\(07a1,42\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                               'not assigned')) AS login
        FROM auditing.audit_log g
        WHERE g.EVENT_DATE >= DATE '2026-01-01'                  -- period: first day
          AND g.EVENT_DATE <  DATE '2027-01-01' + 8              -- period: the day AFTER the last day (+ 8)
          AND g.CATEGORY = 'PHI Access'
          AND g.SUB_CATEGORY = 'Instances Used'
          AND g.ACTION = 'Modify'
          AND g.SOURCE = 'Vue PACS Client'
          AND (INSTR(g.DESCRIPTION, 'ApprovedSign Complete') > 0
               OR REGEXP_LIKE(g.DESCRIPTION, '\(07a1,2a\)[^"]*"(PENDING APPROVED|WETREAD) *"'))
    )
    WHERE login IS NOT NULL
    GROUP BY login
),
ev AS (                                        -- opens, locks and signatures of these studies only
    SELECT /*+ MATERIALIZE INDEX(a AUDIT_EVENT_DATE_INX) */
           TRIM(a.STUDY_INSTANCE_UID) AS uid_, CAST(a.EVENT_DATE AS DATE) AS ev_at, a.LOG_DBID,
           CASE WHEN a.ACTION = 'Access' THEN 'open'
                WHEN INSTR(a.DESCRIPTION, 'ApprovedSign Complete') > 0
                  OR REGEXP_LIKE(a.DESCRIPTION, '\(07a1,2a\)[^"]*"PENDING APPROVED *"') THEN 'approve'
                WHEN REGEXP_LIKE(a.DESCRIPTION, '\(07a1,2a\)[^"]*"WETREAD *"') THEN 'wetread'
                ELSE 'lock' END AS kind,
           COALESCE(LOWER(TRIM(a.USER_NAME)),
                    LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,d6\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                    LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,4a\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                    NULLIF(LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,42\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                           'not assigned')) AS login
    FROM auditing.audit_log a
    WHERE a.EVENT_DATE >= DATE '2026-01-01'                      -- period: first day
      AND a.EVENT_DATE <  DATE '2027-01-01' + 8                  -- period: the day AFTER the last day (+ 8)
      AND a.CATEGORY = 'PHI Access'
      AND a.SUB_CATEGORY = 'Instances Used'
      AND a.STUDY_INSTANCE_UID IS NOT NULL
      AND ((a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)
           OR (a.ACTION = 'Modify' AND a.SOURCE = 'Vue PACS Client'
               AND (INSTR(a.DESCRIPTION, 'Value: "LOCKED"') > 0
                    OR INSTR(a.DESCRIPTION, 'ApprovedSign Complete') > 0
                    OR REGEXP_LIKE(a.DESCRIPTION, '\(07a1,2a\)[^"]*"(PENDING APPROVED|WETREAD) *"'))))
      AND TRIM(a.STUDY_INSTANCE_UID) IN (SELECT uid_ FROM studies)
),
firsts AS (                                    -- each study's first wet read (Signed 1) and first approval
    SELECT uid_, kind, ev_at, login
    FROM (SELECT e.uid_, e.kind, e.ev_at, e.login,
                 ROW_NUMBER() OVER (PARTITION BY e.uid_, e.kind ORDER BY e.ev_at, e.LOG_DBID) AS rn
          FROM ev e
          WHERE e.kind IN ('wetread', 'approve') AND e.login IS NOT NULL)
    WHERE rn = 1
),
opens AS (                                     -- opens and locks by a resident or radiologist
    SELECT e.uid_, e.ev_at, e.login, r.rank_
    FROM ev e
    JOIN readers r ON r.login = e.login
    WHERE e.kind IN ('open', 'lock')
),
first_open AS (
    SELECT o.uid_, MIN(o.ev_at) AS open_at,
           MIN(o.login) KEEP (DENSE_RANK FIRST ORDER BY o.ev_at) AS open_by
    FROM opens o
    GROUP BY o.uid_
),
open_after AS (                                -- first open by a radiologist at or after Signed 1
    SELECT o.uid_, MIN(o.ev_at) AS open_at,
           MIN(o.login) KEEP (DENSE_RANK FIRST ORDER BY o.ev_at) AS open_by
    FROM opens o
    JOIN firsts w ON w.uid_ = o.uid_ AND w.kind = 'wetread'
    WHERE o.rank_ = 2 AND o.ev_at >= w.ev_at
    GROUP BY o.uid_
),
notes AS (                                     -- first sticky note: time and author, never the text
    SELECT d.STUDY_DB_UID, MIN(CAST(d.DATE_CREATED AS DATE)) AS note_at,
           MIN(d.USER_NAME) KEEP (DENSE_RANK FIRST ORDER BY d.DATE_CREATED) AS note_by
    FROM medistore.didb_study_data d
    WHERE d.TYPE = 1
      AND d.ATTRIBUTES = '113000'
      AND d.DELETE_INDICATION = 'N'
      AND d.DATA_LEN > 1
      AND d.STUDY_DB_UID IN (SELECT STUDY_DB_UID FROM studies)
    GROUP BY d.STUDY_DB_UID
),
j AS (
    SELECT st.*, p.FALLBACK_PID AS mrn,
           fo.open_at, fo.open_by, n.note_at, n.note_by,
           w.ev_at AS signed1_at, w.login AS resident,
           oa.open_at AS open_after_at, oa.open_by AS open_after_by,
           ap.ev_at AS approved_at, ap.login AS radiologist
    FROM studies st
    LEFT JOIN medistore.didb_patients_view p ON p.PATIENT_DB_UID = st.PATIENT_DB_UID
    LEFT JOIN first_open fo ON fo.uid_ = st.uid_
    LEFT JOIN notes n       ON n.STUDY_DB_UID = st.STUDY_DB_UID
    LEFT JOIN firsts w      ON w.uid_ = st.uid_ AND w.kind = 'wetread'
    LEFT JOIN open_after oa ON oa.uid_ = st.uid_
    LEFT JOIN firsts ap     ON ap.uid_ = st.uid_ AND ap.kind = 'approve'
)
SELECT 'URGENT'                                                   AS patient_type,
       j.mrn, j.ACCESSION_NUMBER                                  AS accession,
       j.STUDY_DESCRIPTION                                        AS type_of_exam,
       j.PATIENT_LOCATION                                         AS unit,
       TO_CHAR(j.arrived_at, 'DD/MM/YYYY HH24:MI:SS')             AS images_arrival,
       TO_CHAR(j.open_at, 'DD/MM/YYYY HH24:MI:SS')                AS first_open,
       j.open_by                                                  AS first_open_by,
       TO_CHAR(j.note_at, 'DD/MM/YYYY HH24:MI:SS')                AS sticky_note,
       j.note_by                                                  AS sticky_note_by,
       TO_CHAR(j.signed1_at, 'DD/MM/YYYY HH24:MI:SS')             AS signed_1,
       j.resident,
       TO_CHAR(j.open_after_at, 'DD/MM/YYYY HH24:MI:SS')          AS first_open_after_signed_1,
       j.open_after_by                                            AS first_open_after_signed_1_by,
       TO_CHAR(j.approved_at, 'DD/MM/YYYY HH24:MI:SS')            AS approved,
       j.radiologist,
       CASE WHEN j.open_at >= j.arrived_at
            THEN ROUND((j.open_at - j.arrived_at) * 1440) END     AS min_images_to_first_open,
       CASE WHEN j.signed1_at >= j.open_at
            THEN ROUND((j.signed1_at - j.open_at) * 1440) END     AS min_first_open_to_signed_1,
       CASE WHEN j.signed1_at >= j.open_at
            THEN CASE WHEN (j.signed1_at - j.open_at) * 1440 <= 30 THEN 'YES' ELSE 'NO' END
            END                                                   AS within_30_min,
       CASE WHEN j.approved_at >= j.signed1_at
            THEN ROUND((j.approved_at - j.signed1_at) * 1440) END AS min_signed_1_to_approved,
       CASE WHEN j.approved_at >= j.signed1_at
            THEN CASE WHEN (j.approved_at - j.signed1_at) * 1440 <= 24 * 60 THEN 'YES' ELSE 'NO' END
            END                                                   AS within_24_h
FROM j
ORDER BY j.arrived_at;

-- ── 2. IN patients: within 6 h first open to Signed 1, 18 h Signed 1 to Approved, 24 h to Approved ──
WITH studies AS (
    SELECT /*+ MATERIALIZE */ s.STUDY_DB_UID, s.PATIENT_DB_UID, TRIM(s.STUDY_INSTANCE_UID) AS uid_,
           s.ACCESSION_NUMBER, s.STUDY_DESCRIPTION, s.PATIENT_LOCATION,
           CAST(s.INSERT_TIME AS DATE) AS arrived_at
    FROM medistore.didb_studies s
    WHERE s.STUDY_DATE >= DATE '2026-01-01'                      -- period: first day
      AND s.STUDY_DATE <  DATE '2027-01-01'                      -- period: the day AFTER the last day
      AND (TO_CHAR(s.SITE_ID) = '0'
           OR (TO_CHAR(s.SITE_ID) = '1'
               AND UPPER(TRIM(s.STORING_AE)) IN ('SENO1', 'SENO2', 'AWSENO1', 'WL_SENO2', 'AE_DBT')))
      AND UPPER(TRIM(s.PATIENT_CLASS)) = 'I'
      AND SUBSTR(UPPER(TRIM(NVL(s.PATIENT_LOCATION, 'x'))), 1, 3) NOT IN ('ER', 'ER-')
      AND NVL(s.STUDY_MODALITY, 'x') NOT IN ('\SR\', '\OT\')
      AND UPPER(TRIM(NVL(s.STORING_AE, 'x'))) NOT IN ('EPIQCVX', 'AZURION', 'LAUMC', 'SVSM', 'LAUMCWFM1AR',
            'ECHOPAC-PC', 'ADW_8', 'AETITLE', 'VIVIDE9-003168', 'VIVID_S5-050514', 'TERRA',
            'VIVIDS70-003049', 'TERRA2', 'AWVASC', 'AWCTHD1', 'PHCARDIO', 'LOGIQV2-01')
      AND (s.ORIGINAL_STORING_AE IS NULL
           OR UPPER(TRIM(s.ORIGINAL_STORING_AE)) NOT IN ('EPIQCVX', 'AZURION', 'LAUMC', 'SVSM',
            'ECHOPAC-PC', 'ADW_8', 'AETITLE', 'VIVIDE9-003168', 'VIVID_S5-050514', 'TERRA',
            'VIVIDS70-003049', 'TERRA2', 'AWVASC', 'AWCTHD1', 'PHCARDIO', 'LOGIQV2-01'))
      AND s.ACCESSION_NUMBER IS NOT NULL
      AND s.STUDY_INSTANCE_UID IS NOT NULL
),
readers AS (                                   -- approved in the period = radiologist (2), only wet reads = resident (1)
    SELECT login, CASE WHEN MAX(CASE WHEN kind = 'approve' THEN 1 ELSE 0 END) = 1 THEN 2 ELSE 1 END AS rank_
    FROM (
        SELECT /*+ INDEX(g AUDIT_EVENT_DATE_INX) */
               CASE WHEN INSTR(g.DESCRIPTION, 'ApprovedSign Complete') > 0
                      OR REGEXP_LIKE(g.DESCRIPTION, '\(07a1,2a\)[^"]*"PENDING APPROVED *"') THEN 'approve'
                    ELSE 'wetread' END AS kind,
               COALESCE(LOWER(TRIM(g.USER_NAME)),
                        LOWER(TRIM(REGEXP_SUBSTR(g.DESCRIPTION, '\(07a1,d6\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                        LOWER(TRIM(REGEXP_SUBSTR(g.DESCRIPTION, '\(07a1,4a\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                        NULLIF(LOWER(TRIM(REGEXP_SUBSTR(g.DESCRIPTION, '\(07a1,42\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                               'not assigned')) AS login
        FROM auditing.audit_log g
        WHERE g.EVENT_DATE >= DATE '2026-01-01'                  -- period: first day
          AND g.EVENT_DATE <  DATE '2027-01-01' + 8              -- period: the day AFTER the last day (+ 8)
          AND g.CATEGORY = 'PHI Access'
          AND g.SUB_CATEGORY = 'Instances Used'
          AND g.ACTION = 'Modify'
          AND g.SOURCE = 'Vue PACS Client'
          AND (INSTR(g.DESCRIPTION, 'ApprovedSign Complete') > 0
               OR REGEXP_LIKE(g.DESCRIPTION, '\(07a1,2a\)[^"]*"(PENDING APPROVED|WETREAD) *"'))
    )
    WHERE login IS NOT NULL
    GROUP BY login
),
ev AS (                                        -- opens, locks and signatures of these studies only
    SELECT /*+ MATERIALIZE INDEX(a AUDIT_EVENT_DATE_INX) */
           TRIM(a.STUDY_INSTANCE_UID) AS uid_, CAST(a.EVENT_DATE AS DATE) AS ev_at, a.LOG_DBID,
           CASE WHEN a.ACTION = 'Access' THEN 'open'
                WHEN INSTR(a.DESCRIPTION, 'ApprovedSign Complete') > 0
                  OR REGEXP_LIKE(a.DESCRIPTION, '\(07a1,2a\)[^"]*"PENDING APPROVED *"') THEN 'approve'
                WHEN REGEXP_LIKE(a.DESCRIPTION, '\(07a1,2a\)[^"]*"WETREAD *"') THEN 'wetread'
                ELSE 'lock' END AS kind,
           COALESCE(LOWER(TRIM(a.USER_NAME)),
                    LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,d6\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                    LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,4a\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                    NULLIF(LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,42\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                           'not assigned')) AS login
    FROM auditing.audit_log a
    WHERE a.EVENT_DATE >= DATE '2026-01-01'                      -- period: first day
      AND a.EVENT_DATE <  DATE '2027-01-01' + 8                  -- period: the day AFTER the last day (+ 8)
      AND a.CATEGORY = 'PHI Access'
      AND a.SUB_CATEGORY = 'Instances Used'
      AND a.STUDY_INSTANCE_UID IS NOT NULL
      AND ((a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)
           OR (a.ACTION = 'Modify' AND a.SOURCE = 'Vue PACS Client'
               AND (INSTR(a.DESCRIPTION, 'Value: "LOCKED"') > 0
                    OR INSTR(a.DESCRIPTION, 'ApprovedSign Complete') > 0
                    OR REGEXP_LIKE(a.DESCRIPTION, '\(07a1,2a\)[^"]*"(PENDING APPROVED|WETREAD) *"'))))
      AND TRIM(a.STUDY_INSTANCE_UID) IN (SELECT uid_ FROM studies)
),
firsts AS (                                    -- each study's first wet read (Signed 1) and first approval
    SELECT uid_, kind, ev_at, login
    FROM (SELECT e.uid_, e.kind, e.ev_at, e.login,
                 ROW_NUMBER() OVER (PARTITION BY e.uid_, e.kind ORDER BY e.ev_at, e.LOG_DBID) AS rn
          FROM ev e
          WHERE e.kind IN ('wetread', 'approve') AND e.login IS NOT NULL)
    WHERE rn = 1
),
opens AS (                                     -- opens and locks by a resident or radiologist
    SELECT e.uid_, e.ev_at, e.login, r.rank_
    FROM ev e
    JOIN readers r ON r.login = e.login
    WHERE e.kind IN ('open', 'lock')
),
first_open AS (
    SELECT o.uid_, MIN(o.ev_at) AS open_at,
           MIN(o.login) KEEP (DENSE_RANK FIRST ORDER BY o.ev_at) AS open_by
    FROM opens o
    GROUP BY o.uid_
),
open_after AS (                                -- first open by a radiologist at or after Signed 1
    SELECT o.uid_, MIN(o.ev_at) AS open_at,
           MIN(o.login) KEEP (DENSE_RANK FIRST ORDER BY o.ev_at) AS open_by
    FROM opens o
    JOIN firsts w ON w.uid_ = o.uid_ AND w.kind = 'wetread'
    WHERE o.rank_ = 2 AND o.ev_at >= w.ev_at
    GROUP BY o.uid_
),
notes AS (                                     -- first sticky note: time and author, never the text
    SELECT d.STUDY_DB_UID, MIN(CAST(d.DATE_CREATED AS DATE)) AS note_at,
           MIN(d.USER_NAME) KEEP (DENSE_RANK FIRST ORDER BY d.DATE_CREATED) AS note_by
    FROM medistore.didb_study_data d
    WHERE d.TYPE = 1
      AND d.ATTRIBUTES = '113000'
      AND d.DELETE_INDICATION = 'N'
      AND d.DATA_LEN > 1
      AND d.STUDY_DB_UID IN (SELECT STUDY_DB_UID FROM studies)
    GROUP BY d.STUDY_DB_UID
),
j AS (
    SELECT st.*, p.FALLBACK_PID AS mrn,
           fo.open_at, fo.open_by, n.note_at, n.note_by,
           w.ev_at AS signed1_at, w.login AS resident,
           oa.open_at AS open_after_at, oa.open_by AS open_after_by,
           ap.ev_at AS approved_at, ap.login AS radiologist
    FROM studies st
    LEFT JOIN medistore.didb_patients_view p ON p.PATIENT_DB_UID = st.PATIENT_DB_UID
    LEFT JOIN first_open fo ON fo.uid_ = st.uid_
    LEFT JOIN notes n       ON n.STUDY_DB_UID = st.STUDY_DB_UID
    LEFT JOIN firsts w      ON w.uid_ = st.uid_ AND w.kind = 'wetread'
    LEFT JOIN open_after oa ON oa.uid_ = st.uid_
    LEFT JOIN firsts ap     ON ap.uid_ = st.uid_ AND ap.kind = 'approve'
)
SELECT 'IN'                                                       AS patient_type,
       j.mrn, j.ACCESSION_NUMBER                                  AS accession,
       j.STUDY_DESCRIPTION                                        AS type_of_exam,
       j.PATIENT_LOCATION                                         AS unit,
       TO_CHAR(j.arrived_at, 'DD/MM/YYYY HH24:MI:SS')             AS images_arrival,
       TO_CHAR(j.open_at, 'DD/MM/YYYY HH24:MI:SS')                AS first_open,
       j.open_by                                                  AS first_open_by,
       TO_CHAR(j.note_at, 'DD/MM/YYYY HH24:MI:SS')                AS sticky_note,
       j.note_by                                                  AS sticky_note_by,
       TO_CHAR(j.signed1_at, 'DD/MM/YYYY HH24:MI:SS')             AS signed_1,
       j.resident,
       TO_CHAR(j.open_after_at, 'DD/MM/YYYY HH24:MI:SS')          AS first_open_after_signed_1,
       j.open_after_by                                            AS first_open_after_signed_1_by,
       TO_CHAR(j.approved_at, 'DD/MM/YYYY HH24:MI:SS')            AS approved,
       j.radiologist,
       CASE WHEN j.open_at >= j.arrived_at
            THEN ROUND((j.open_at - j.arrived_at) * 1440) END     AS min_images_to_first_open,
       CASE WHEN j.signed1_at >= j.open_at
            THEN ROUND((j.signed1_at - j.open_at) * 1440) END     AS min_first_open_to_signed_1,
       CASE WHEN j.signed1_at >= j.open_at
            THEN CASE WHEN (j.signed1_at - j.open_at) * 1440 <= 6 * 60 THEN 'YES' ELSE 'NO' END
            END                                                   AS within_6_h,
       CASE WHEN j.approved_at >= j.signed1_at
            THEN ROUND((j.approved_at - j.signed1_at) * 1440) END AS min_signed_1_to_approved,
       CASE WHEN j.approved_at >= j.signed1_at
            THEN CASE WHEN (j.approved_at - j.signed1_at) * 1440 <= 18 * 60 THEN 'YES' ELSE 'NO' END
            END                                                   AS within_18_h,
       CASE WHEN j.approved_at >= j.arrived_at
            THEN ROUND((j.approved_at - j.arrived_at) * 1440) END AS min_images_to_approved,
       CASE WHEN j.approved_at >= j.arrived_at
            THEN CASE WHEN (j.approved_at - j.arrived_at) * 1440 <= 24 * 60 THEN 'YES' ELSE 'NO' END
            END                                                   AS within_24_h_from_images
FROM j
ORDER BY j.arrived_at;

-- ── 3. OUT patients: within 12 h first open to Signed 1, 36 h Signed 1 to Approved, 48 h to Approved ──
WITH studies AS (
    SELECT /*+ MATERIALIZE */ s.STUDY_DB_UID, s.PATIENT_DB_UID, TRIM(s.STUDY_INSTANCE_UID) AS uid_,
           s.ACCESSION_NUMBER, s.STUDY_DESCRIPTION, s.PATIENT_LOCATION,
           CAST(s.INSERT_TIME AS DATE) AS arrived_at
    FROM medistore.didb_studies s
    WHERE s.STUDY_DATE >= DATE '2026-01-01'                      -- period: first day
      AND s.STUDY_DATE <  DATE '2027-01-01'                      -- period: the day AFTER the last day
      AND (TO_CHAR(s.SITE_ID) = '0'
           OR (TO_CHAR(s.SITE_ID) = '1'
               AND UPPER(TRIM(s.STORING_AE)) IN ('SENO1', 'SENO2', 'AWSENO1', 'WL_SENO2', 'AE_DBT')))
      AND UPPER(TRIM(s.PATIENT_CLASS)) = 'O'
      AND SUBSTR(UPPER(TRIM(NVL(s.PATIENT_LOCATION, 'x'))), 1, 3) NOT IN ('ER', 'ER-')
      AND NVL(s.STUDY_MODALITY, 'x') NOT IN ('\SR\', '\OT\')
      AND UPPER(TRIM(NVL(s.STORING_AE, 'x'))) NOT IN ('EPIQCVX', 'AZURION', 'LAUMC', 'SVSM', 'LAUMCWFM1AR',
            'ECHOPAC-PC', 'ADW_8', 'AETITLE', 'VIVIDE9-003168', 'VIVID_S5-050514', 'TERRA',
            'VIVIDS70-003049', 'TERRA2', 'AWVASC', 'AWCTHD1', 'PHCARDIO', 'LOGIQV2-01')
      AND (s.ORIGINAL_STORING_AE IS NULL
           OR UPPER(TRIM(s.ORIGINAL_STORING_AE)) NOT IN ('EPIQCVX', 'AZURION', 'LAUMC', 'SVSM',
            'ECHOPAC-PC', 'ADW_8', 'AETITLE', 'VIVIDE9-003168', 'VIVID_S5-050514', 'TERRA',
            'VIVIDS70-003049', 'TERRA2', 'AWVASC', 'AWCTHD1', 'PHCARDIO', 'LOGIQV2-01'))
      AND s.ACCESSION_NUMBER IS NOT NULL
      AND s.STUDY_INSTANCE_UID IS NOT NULL
),
readers AS (                                   -- approved in the period = radiologist (2), only wet reads = resident (1)
    SELECT login, CASE WHEN MAX(CASE WHEN kind = 'approve' THEN 1 ELSE 0 END) = 1 THEN 2 ELSE 1 END AS rank_
    FROM (
        SELECT /*+ INDEX(g AUDIT_EVENT_DATE_INX) */
               CASE WHEN INSTR(g.DESCRIPTION, 'ApprovedSign Complete') > 0
                      OR REGEXP_LIKE(g.DESCRIPTION, '\(07a1,2a\)[^"]*"PENDING APPROVED *"') THEN 'approve'
                    ELSE 'wetread' END AS kind,
               COALESCE(LOWER(TRIM(g.USER_NAME)),
                        LOWER(TRIM(REGEXP_SUBSTR(g.DESCRIPTION, '\(07a1,d6\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                        LOWER(TRIM(REGEXP_SUBSTR(g.DESCRIPTION, '\(07a1,4a\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                        NULLIF(LOWER(TRIM(REGEXP_SUBSTR(g.DESCRIPTION, '\(07a1,42\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                               'not assigned')) AS login
        FROM auditing.audit_log g
        WHERE g.EVENT_DATE >= DATE '2026-01-01'                  -- period: first day
          AND g.EVENT_DATE <  DATE '2027-01-01' + 8              -- period: the day AFTER the last day (+ 8)
          AND g.CATEGORY = 'PHI Access'
          AND g.SUB_CATEGORY = 'Instances Used'
          AND g.ACTION = 'Modify'
          AND g.SOURCE = 'Vue PACS Client'
          AND (INSTR(g.DESCRIPTION, 'ApprovedSign Complete') > 0
               OR REGEXP_LIKE(g.DESCRIPTION, '\(07a1,2a\)[^"]*"(PENDING APPROVED|WETREAD) *"'))
    )
    WHERE login IS NOT NULL
    GROUP BY login
),
ev AS (                                        -- opens, locks and signatures of these studies only
    SELECT /*+ MATERIALIZE INDEX(a AUDIT_EVENT_DATE_INX) */
           TRIM(a.STUDY_INSTANCE_UID) AS uid_, CAST(a.EVENT_DATE AS DATE) AS ev_at, a.LOG_DBID,
           CASE WHEN a.ACTION = 'Access' THEN 'open'
                WHEN INSTR(a.DESCRIPTION, 'ApprovedSign Complete') > 0
                  OR REGEXP_LIKE(a.DESCRIPTION, '\(07a1,2a\)[^"]*"PENDING APPROVED *"') THEN 'approve'
                WHEN REGEXP_LIKE(a.DESCRIPTION, '\(07a1,2a\)[^"]*"WETREAD *"') THEN 'wetread'
                ELSE 'lock' END AS kind,
           COALESCE(LOWER(TRIM(a.USER_NAME)),
                    LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,d6\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                    LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,4a\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                    NULLIF(LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,42\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                           'not assigned')) AS login
    FROM auditing.audit_log a
    WHERE a.EVENT_DATE >= DATE '2026-01-01'                      -- period: first day
      AND a.EVENT_DATE <  DATE '2027-01-01' + 8                  -- period: the day AFTER the last day (+ 8)
      AND a.CATEGORY = 'PHI Access'
      AND a.SUB_CATEGORY = 'Instances Used'
      AND a.STUDY_INSTANCE_UID IS NOT NULL
      AND ((a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)
           OR (a.ACTION = 'Modify' AND a.SOURCE = 'Vue PACS Client'
               AND (INSTR(a.DESCRIPTION, 'Value: "LOCKED"') > 0
                    OR INSTR(a.DESCRIPTION, 'ApprovedSign Complete') > 0
                    OR REGEXP_LIKE(a.DESCRIPTION, '\(07a1,2a\)[^"]*"(PENDING APPROVED|WETREAD) *"'))))
      AND TRIM(a.STUDY_INSTANCE_UID) IN (SELECT uid_ FROM studies)
),
firsts AS (                                    -- each study's first wet read (Signed 1) and first approval
    SELECT uid_, kind, ev_at, login
    FROM (SELECT e.uid_, e.kind, e.ev_at, e.login,
                 ROW_NUMBER() OVER (PARTITION BY e.uid_, e.kind ORDER BY e.ev_at, e.LOG_DBID) AS rn
          FROM ev e
          WHERE e.kind IN ('wetread', 'approve') AND e.login IS NOT NULL)
    WHERE rn = 1
),
opens AS (                                     -- opens and locks by a resident or radiologist
    SELECT e.uid_, e.ev_at, e.login, r.rank_
    FROM ev e
    JOIN readers r ON r.login = e.login
    WHERE e.kind IN ('open', 'lock')
),
first_open AS (
    SELECT o.uid_, MIN(o.ev_at) AS open_at,
           MIN(o.login) KEEP (DENSE_RANK FIRST ORDER BY o.ev_at) AS open_by
    FROM opens o
    GROUP BY o.uid_
),
open_after AS (                                -- first open by a radiologist at or after Signed 1
    SELECT o.uid_, MIN(o.ev_at) AS open_at,
           MIN(o.login) KEEP (DENSE_RANK FIRST ORDER BY o.ev_at) AS open_by
    FROM opens o
    JOIN firsts w ON w.uid_ = o.uid_ AND w.kind = 'wetread'
    WHERE o.rank_ = 2 AND o.ev_at >= w.ev_at
    GROUP BY o.uid_
),
notes AS (                                     -- first sticky note: time and author, never the text
    SELECT d.STUDY_DB_UID, MIN(CAST(d.DATE_CREATED AS DATE)) AS note_at,
           MIN(d.USER_NAME) KEEP (DENSE_RANK FIRST ORDER BY d.DATE_CREATED) AS note_by
    FROM medistore.didb_study_data d
    WHERE d.TYPE = 1
      AND d.ATTRIBUTES = '113000'
      AND d.DELETE_INDICATION = 'N'
      AND d.DATA_LEN > 1
      AND d.STUDY_DB_UID IN (SELECT STUDY_DB_UID FROM studies)
    GROUP BY d.STUDY_DB_UID
),
j AS (
    SELECT st.*, p.FALLBACK_PID AS mrn,
           fo.open_at, fo.open_by, n.note_at, n.note_by,
           w.ev_at AS signed1_at, w.login AS resident,
           oa.open_at AS open_after_at, oa.open_by AS open_after_by,
           ap.ev_at AS approved_at, ap.login AS radiologist
    FROM studies st
    LEFT JOIN medistore.didb_patients_view p ON p.PATIENT_DB_UID = st.PATIENT_DB_UID
    LEFT JOIN first_open fo ON fo.uid_ = st.uid_
    LEFT JOIN notes n       ON n.STUDY_DB_UID = st.STUDY_DB_UID
    LEFT JOIN firsts w      ON w.uid_ = st.uid_ AND w.kind = 'wetread'
    LEFT JOIN open_after oa ON oa.uid_ = st.uid_
    LEFT JOIN firsts ap     ON ap.uid_ = st.uid_ AND ap.kind = 'approve'
)
SELECT 'OUT'                                                      AS patient_type,
       j.mrn, j.ACCESSION_NUMBER                                  AS accession,
       j.STUDY_DESCRIPTION                                        AS type_of_exam,
       j.PATIENT_LOCATION                                         AS unit,
       TO_CHAR(j.arrived_at, 'DD/MM/YYYY HH24:MI:SS')             AS images_arrival,
       TO_CHAR(j.open_at, 'DD/MM/YYYY HH24:MI:SS')                AS first_open,
       j.open_by                                                  AS first_open_by,
       TO_CHAR(j.note_at, 'DD/MM/YYYY HH24:MI:SS')                AS sticky_note,
       j.note_by                                                  AS sticky_note_by,
       TO_CHAR(j.signed1_at, 'DD/MM/YYYY HH24:MI:SS')             AS signed_1,
       j.resident,
       TO_CHAR(j.open_after_at, 'DD/MM/YYYY HH24:MI:SS')          AS first_open_after_signed_1,
       j.open_after_by                                            AS first_open_after_signed_1_by,
       TO_CHAR(j.approved_at, 'DD/MM/YYYY HH24:MI:SS')            AS approved,
       j.radiologist,
       CASE WHEN j.open_at >= j.arrived_at
            THEN ROUND((j.open_at - j.arrived_at) * 1440) END     AS min_images_to_first_open,
       CASE WHEN j.signed1_at >= j.open_at
            THEN ROUND((j.signed1_at - j.open_at) * 1440) END     AS min_first_open_to_signed_1,
       CASE WHEN j.signed1_at >= j.open_at
            THEN CASE WHEN (j.signed1_at - j.open_at) * 1440 <= 12 * 60 THEN 'YES' ELSE 'NO' END
            END                                                   AS within_12_h,
       CASE WHEN j.approved_at >= j.signed1_at
            THEN ROUND((j.approved_at - j.signed1_at) * 1440) END AS min_signed_1_to_approved,
       CASE WHEN j.approved_at >= j.signed1_at
            THEN CASE WHEN (j.approved_at - j.signed1_at) * 1440 <= 36 * 60 THEN 'YES' ELSE 'NO' END
            END                                                   AS within_36_h,
       CASE WHEN j.approved_at >= j.arrived_at
            THEN ROUND((j.approved_at - j.arrived_at) * 1440) END AS min_images_to_approved,
       CASE WHEN j.approved_at >= j.arrived_at
            THEN CASE WHEN (j.approved_at - j.arrived_at) * 1440 <= 48 * 60 THEN 'YES' ELSE 'NO' END
            END                                                   AS within_48_h_from_images
FROM j
ORDER BY j.arrived_at;
