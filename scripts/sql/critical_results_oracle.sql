-- scripts/sql/critical_results_oracle.sql — critical results (CRN) from PACS: flagged studies,
-- first open by a resident, the "found" / "reported" critical notes, and the 30-minute check
-- (operator requests 2026-12-01 and 2026-12-07, item 1). READ-ONLY, run by a person in SQL
-- Developer (F5, "Run Script"; DBeaver does not read DEFINE) on the PACS database. RAYD never
-- runs it. Export each result grid with right-click > Export > Excel.
--
-- Set the period below (study date, from and to, both included). The audit trail holds about
-- 2.3 million rows a month and is read through its EVENT_DATE index from the period's start to
-- 7 days after its end: run it a month or a quarter at a time, out of hours for a whole year.
--
-- Sources (all PACS, MEDISTORE / MEDILINK / AUDITING):
--   Critical flag    DIDB_STUDIES.CRITICAL_RESULTS_STATUS and CRITICAL_RESULTS_UPDATE_DATE
--                    (operator 2026-12-01, not the RIS). Query A shows the values it holds: if
--                    one of them means "not critical", add it to the NOT IN list in crit_flag.
--                    Hardly used at LAUMC: 1 study of 13,963 (1 Nov - 7 Dec 2026, '3DELIVERED'),
--                    so the critical notes below are what finds the critical results.
--                    STUDY_DATE carries a time: the period runs to the end of date_to.
--   First open       AUDITING.AUDIT_LOG, as RAYD's nightly copy reads it (ETL_JOBS/
--                    etl_pacs_audit.py): images displayed ("Instances Used / Access") or the
--                    study locked for reading in the workstation. Who is who comes from the same
--                    audit trail (2026-12-07: the hospital's SQL Developer account may not read
--                    the PACS groups, MEDILINK.SECM_GROUPS / SECM_USER_IN_GROUP): a login that
--                    approved a report in the period is a radiologist, one that only signed wet
--                    reads a resident. The audit time is the reading station's clock.
--   Critical notes   DIDB_STUDY_DATA, TYPE 1, not deleted, not blank: the sticky notes (113000)
--                    and the critical-results messages (114000 "Critical Results found...",
--                    114002 "Critical Results reported..."). A note counts when its text holds
--                    CRITICAL and REPORTED or FOUND (any case). Its time is DATE_CREATED (the
--                    PACS server's clock). The note TEXT is never shown: it may name patients.
--   MRN              DIDB_PATIENTS_VIEW.FALLBACK_PID, not ID (operator 2026-12-01).
--   Hospital         SITE_ID 0 = RH, 1 = SJH (double-read RH mammography also carries 1).
--
-- 30-minute check: from the first open by a resident (else by a radiologist: column
-- clock_started_by says which) to the first critical note with REPORTED or FOUND.
--   YES  within 30 minutes      NO  more than 30 minutes
--   NOTE BEFORE OPEN  the note's time is before the open (two clocks, or the note was set from
--                     another screen): check by hand
--   NO OPEN / NO NOTE  nothing to measure
-- SQL Developer cannot colour cells: in Excel, Home > Conditional Formatting > "Text that
-- contains" NO on the column within_30_min.

DEFINE date_from = '2026-01-01'
DEFINE date_to   = '2026-12-31'

-- ── A. What the critical flag holds in the period (run first) ───────────────
SELECT s.CRITICAL_RESULTS_STATUS, COUNT(*) AS studies,
       MIN(s.STUDY_DATE) AS first_study, MAX(s.STUDY_DATE) AS last_study
FROM medistore.didb_studies s
WHERE s.STUDY_DATE >= DATE '&&date_from' AND s.STUDY_DATE < DATE '&&date_to' + 1
GROUP BY s.CRITICAL_RESULTS_STATUS
ORDER BY COUNT(*) DESC;

-- ── B. The list: one row per study flagged critical, or carrying a critical note ──
WITH crit_flag AS (
    SELECT s.STUDY_DB_UID
    FROM medistore.didb_studies s
    WHERE s.STUDY_DATE >= DATE '&&date_from' AND s.STUDY_DATE < DATE '&&date_to' + 1
      AND s.CRITICAL_RESULTS_STATUS IS NOT NULL
      AND UPPER(TRIM(s.CRITICAL_RESULTS_STATUS)) NOT IN ('NONE', 'N', 'NO', '0')
),
notes AS (                                  -- critical notes: time and kind only, never the text
    SELECT d.STUDY_DB_UID, d.DATE_CREATED, d.ATTRIBUTES,
           CASE WHEN INSTR(UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))), 'REPORTED') > 0
                THEN 'REPORTED' ELSE 'FOUND' END AS word
    FROM medistore.didb_study_data d
    WHERE d.TYPE = 1
      AND d.DELETE_INDICATION = 'N'
      AND d.DATA_LEN > 1
      AND d.DATE_CREATED >= DATE '&&date_from'
      AND INSTR(UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))), 'CRITICAL') > 0
      AND (INSTR(UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))), 'REPORTED') > 0
        OR INSTR(UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))), 'FOUND') > 0)
),
note_sum AS (
    SELECT n.STUDY_DB_UID,
           MIN(n.DATE_CREATED)                                          AS first_note_at,
           MIN(CASE WHEN n.word = 'FOUND'    THEN n.DATE_CREATED END)   AS found_at,
           MIN(CASE WHEN n.word = 'REPORTED' THEN n.DATE_CREATED END)   AS reported_at,
           COUNT(*)                                                     AS critical_notes,
           MAX(CASE WHEN n.ATTRIBUTES = '113000' THEN 'sticky note' END) AS in_sticky_note,
           MAX(CASE WHEN n.ATTRIBUTES LIKE '114%' THEN 'critical message' END) AS in_critical_message
    FROM notes n
    GROUP BY n.STUDY_DB_UID
),
studies AS (
    SELECT s.STUDY_DB_UID, s.PATIENT_DB_UID, s.STUDY_INSTANCE_UID, s.ACCESSION_NUMBER,
           s.STUDY_DATE, s.INSERT_TIME, s.STUDY_MODALITY, s.STUDY_DESCRIPTION, s.PATIENT_CLASS,
           s.PATIENT_LOCATION, s.SITE_ID, s.CRITICAL_RESULTS_STATUS, s.CRITICAL_RESULTS_UPDATE_DATE,
           CASE WHEN f.STUDY_DB_UID IS NOT NULL THEN 'Y' ELSE 'N' END AS flagged
    FROM medistore.didb_studies s
    LEFT JOIN crit_flag f ON f.STUDY_DB_UID = s.STUDY_DB_UID
    WHERE s.STUDY_DATE >= DATE '&&date_from' AND s.STUDY_DATE < DATE '&&date_to' + 1
      AND NVL(s.STUDY_MODALITY, 'X') <> '\SR\'
      AND (f.STUDY_DB_UID IS NOT NULL
           OR s.STUDY_DB_UID IN (SELECT STUDY_DB_UID FROM note_sum))
),
readers AS (                                -- who reads, from their own signatures in the audit trail:
    SELECT login,                           -- approved in the period = radiologist (2), only wet
           CASE WHEN MAX(CASE WHEN kind = 'approve' THEN 1 ELSE 0 END) = 1 THEN 2 ELSE 1 END AS rank_
    FROM (                                  -- reads = resident (1); RAYD's nightly copy's rules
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
        WHERE g.EVENT_DATE >= DATE '&&date_from'
          AND g.EVENT_DATE <  DATE '&&date_to' + 8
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
opens AS (                                  -- opens and reading locks on these studies only
    SELECT /*+ INDEX(a AUDIT_EVENT_DATE_INX) */
           TRIM(a.STUDY_INSTANCE_UID) AS uid_, a.EVENT_DATE,
           COALESCE(LOWER(TRIM(a.USER_NAME)),
                    LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,d6\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                    LOWER(TRIM(REGEXP_SUBSTR(a.DESCRIPTION, '\(07a1,4a\)[^"]*"([^"]*)"', 1, 1, NULL, 1)))) AS login
    FROM auditing.audit_log a
    WHERE a.EVENT_DATE >= DATE '&&date_from'
      AND a.EVENT_DATE <  DATE '&&date_to' + 8
      AND a.CATEGORY = 'PHI Access'
      AND a.SUB_CATEGORY = 'Instances Used'
      AND a.STUDY_INSTANCE_UID IS NOT NULL
      AND ((a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)
           OR (a.ACTION = 'Modify' AND a.SOURCE = 'Vue PACS Client'
               AND INSTR(a.DESCRIPTION, 'Value: "LOCKED"') > 0))
      AND TRIM(a.STUDY_INSTANCE_UID) IN (SELECT TRIM(STUDY_INSTANCE_UID) FROM studies)
),
first_open AS (
    SELECT o.uid_,
           MIN(CASE WHEN r.rank_ = 1 THEN o.EVENT_DATE END) AS resident_open_at,
           MIN(CASE WHEN r.rank_ = 2 THEN o.EVENT_DATE END) AS radiologist_open_at
    FROM opens o
    JOIN readers r ON r.login = o.login
    GROUP BY o.uid_
),
first_open_by AS (                          -- who made each first open (first login that second)
    SELECT f.uid_, f.resident_open_at, f.radiologist_open_at,
           (SELECT MIN(o.login) FROM opens o JOIN readers r ON r.login = o.login
             WHERE o.uid_ = f.uid_ AND r.rank_ = 1 AND o.EVENT_DATE = f.resident_open_at) AS resident_login,
           (SELECT MIN(o.login) FROM opens o JOIN readers r ON r.login = o.login
             WHERE o.uid_ = f.uid_ AND r.rank_ = 2 AND o.EVENT_DATE = f.radiologist_open_at) AS radiologist_login
    FROM first_open f
),
joined AS (
    SELECT st.*, v.REP_WET_READ_SIGNED_BY, v.REP_WET_READ_SIGNED_TIMESTAMP,
           v.REP_APPROVED_BY, v.REP_APPROVED_TIMESTAMP,
           fo.resident_open_at, fo.resident_login, fo.radiologist_open_at, fo.radiologist_login,
           COALESCE(fo.resident_open_at, fo.radiologist_open_at) AS clock_start,
           CASE WHEN fo.resident_open_at IS NOT NULL THEN 'resident'
                WHEN fo.radiologist_open_at IS NOT NULL THEN 'radiologist' END AS clock_started_by,
           ns.first_note_at, ns.found_at, ns.reported_at, ns.critical_notes,
           ns.in_sticky_note, ns.in_critical_message
    FROM studies st
    LEFT JOIN medistore.didb_studies_view v ON v.STUDY_DB_UID = st.STUDY_DB_UID
    LEFT JOIN first_open_by fo ON fo.uid_ = TRIM(st.STUDY_INSTANCE_UID)
    LEFT JOIN note_sum ns      ON ns.STUDY_DB_UID = st.STUDY_DB_UID
)
SELECT p.FALLBACK_PID                                               AS mrn,
       j.ACCESSION_NUMBER                                           AS accession,
       CASE TO_CHAR(j.SITE_ID) WHEN '0' THEN 'RH' WHEN '1' THEN 'SJH'
            ELSE TO_CHAR(j.SITE_ID) END                             AS hospital,
       TO_CHAR(j.STUDY_DATE, 'DD/MM/YYYY')                          AS study_date,
       REPLACE(TRIM('\' FROM j.STUDY_MODALITY), '\', '/')           AS modality,
       j.STUDY_DESCRIPTION                                          AS study,
       j.PATIENT_CLASS                                              AS patient_class,
       j.PATIENT_LOCATION                                           AS unit,
       TO_CHAR(p.BIRTH_DATE, 'DD/MM/YYYY')                          AS dob,
       j.flagged                                                    AS flagged_crn,
       j.CRITICAL_RESULTS_STATUS                                    AS critical_result,
       TO_CHAR(j.CRITICAL_RESULTS_UPDATE_DATE, 'DD/MM/YYYY HH24:MI') AS flag_set_at,
       TO_CHAR(j.INSERT_TIME, 'DD/MM/YYYY HH24:MI')                 AS images_arrived_at,
       TO_CHAR(j.resident_open_at, 'DD/MM/YYYY HH24:MI:SS')         AS first_open_resident_at,
       j.resident_login                                             AS first_open_resident,
       TO_CHAR(j.radiologist_open_at, 'DD/MM/YYYY HH24:MI:SS')      AS first_open_radiologist_at,
       j.radiologist_login                                          AS first_open_radiologist,
       j.clock_started_by,
       TO_CHAR(j.found_at, 'DD/MM/YYYY HH24:MI:SS')                 AS note_found_at,
       TO_CHAR(j.reported_at, 'DD/MM/YYYY HH24:MI:SS')              AS note_reported_at,
       j.critical_notes,
       TRIM(j.in_sticky_note || ' ' || j.in_critical_message)       AS note_kind,
       ROUND((j.found_at    - j.clock_start) * 1440, 1)             AS minutes_open_to_found,
       ROUND((j.reported_at - j.clock_start) * 1440, 1)             AS minutes_open_to_reported,
       ROUND((j.first_note_at - j.clock_start) * 1440, 1)           AS minutes_open_to_first_note,
       CASE WHEN j.clock_start IS NULL                        THEN 'NO OPEN'
            WHEN j.first_note_at IS NULL                      THEN 'NO NOTE'
            WHEN j.first_note_at < j.clock_start              THEN 'NOTE BEFORE OPEN'
            WHEN (j.first_note_at - j.clock_start) * 1440 <= 30 THEN 'YES'
            ELSE 'NO' END                                           AS within_30_min,
       j.REP_WET_READ_SIGNED_BY                                     AS resident_wet_read,
       TO_CHAR(j.REP_WET_READ_SIGNED_TIMESTAMP, 'DD/MM/YYYY HH24:MI') AS wet_read_at,
       j.REP_APPROVED_BY                                            AS radiologist_approved,
       TO_CHAR(j.REP_APPROVED_TIMESTAMP, 'DD/MM/YYYY HH24:MI')      AS approved_at
FROM joined j
LEFT JOIN medistore.didb_patients_view p ON p.PATIENT_DB_UID = j.PATIENT_DB_UID
ORDER BY j.STUDY_DATE, j.INSERT_TIME;

-- ── C. Compliance per month and hospital (same rules as B, figures only) ─────
-- Measured = an open and a note after it. Rate = within 30 min / measured.
WITH notes AS (
    SELECT d.STUDY_DB_UID, MIN(d.DATE_CREATED) AS first_note_at
    FROM medistore.didb_study_data d
    WHERE d.TYPE = 1 AND d.DELETE_INDICATION = 'N' AND d.DATA_LEN > 1
      AND d.DATE_CREATED >= DATE '&&date_from'
      AND INSTR(UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))), 'CRITICAL') > 0
      AND (INSTR(UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))), 'REPORTED') > 0
        OR INSTR(UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))), 'FOUND') > 0)
    GROUP BY d.STUDY_DB_UID
),
studies AS (
    SELECT s.STUDY_DB_UID, s.STUDY_INSTANCE_UID, s.STUDY_DATE, s.SITE_ID, n.first_note_at,
           CASE WHEN s.CRITICAL_RESULTS_STATUS IS NOT NULL
                 AND UPPER(TRIM(s.CRITICAL_RESULTS_STATUS)) NOT IN ('NONE', 'N', 'NO', '0')
                THEN 1 ELSE 0 END AS flagged
    FROM medistore.didb_studies s
    LEFT JOIN notes n ON n.STUDY_DB_UID = s.STUDY_DB_UID
    WHERE s.STUDY_DATE >= DATE '&&date_from' AND s.STUDY_DATE < DATE '&&date_to' + 1
      AND NVL(s.STUDY_MODALITY, 'X') <> '\SR\'
      AND (n.STUDY_DB_UID IS NOT NULL
           OR (s.CRITICAL_RESULTS_STATUS IS NOT NULL
               AND UPPER(TRIM(s.CRITICAL_RESULTS_STATUS)) NOT IN ('NONE', 'N', 'NO', '0')))
),
readers AS (                                -- who reads, from their own signatures in the audit trail:
    SELECT login,                           -- approved in the period = radiologist (2), only wet
           CASE WHEN MAX(CASE WHEN kind = 'approve' THEN 1 ELSE 0 END) = 1 THEN 2 ELSE 1 END AS rank_
    FROM (                                  -- reads = resident (1); RAYD's nightly copy's rules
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
        WHERE g.EVENT_DATE >= DATE '&&date_from'
          AND g.EVENT_DATE <  DATE '&&date_to' + 8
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
first_open AS (
    SELECT TRIM(a.STUDY_INSTANCE_UID) AS uid_,
           COALESCE(MIN(CASE WHEN r.rank_ = 1 THEN a.EVENT_DATE END),
                    MIN(CASE WHEN r.rank_ = 2 THEN a.EVENT_DATE END)) AS clock_start
    FROM (SELECT /*+ INDEX(x AUDIT_EVENT_DATE_INX) */ x.STUDY_INSTANCE_UID, x.EVENT_DATE,
                 COALESCE(LOWER(TRIM(x.USER_NAME)),
                          LOWER(TRIM(REGEXP_SUBSTR(x.DESCRIPTION, '\(07a1,d6\)[^"]*"([^"]*)"', 1, 1, NULL, 1))),
                          LOWER(TRIM(REGEXP_SUBSTR(x.DESCRIPTION, '\(07a1,4a\)[^"]*"([^"]*)"', 1, 1, NULL, 1)))) AS login
          FROM auditing.audit_log x
          WHERE x.EVENT_DATE >= DATE '&&date_from' AND x.EVENT_DATE < DATE '&&date_to' + 8
            AND x.CATEGORY = 'PHI Access' AND x.SUB_CATEGORY = 'Instances Used'
            AND x.STUDY_INSTANCE_UID IS NOT NULL
            AND ((x.ACTION = 'Access' AND x.USER_NAME IS NOT NULL)
                 OR (x.ACTION = 'Modify' AND x.SOURCE = 'Vue PACS Client'
                     AND INSTR(x.DESCRIPTION, 'Value: "LOCKED"') > 0))
            AND TRIM(x.STUDY_INSTANCE_UID) IN (SELECT TRIM(STUDY_INSTANCE_UID) FROM studies)) a
    JOIN readers r ON r.login = a.login
    GROUP BY TRIM(a.STUDY_INSTANCE_UID)
)
SELECT TO_CHAR(st.STUDY_DATE, 'YYYY-MM')                                        AS month,
       CASE TO_CHAR(st.SITE_ID) WHEN '0' THEN 'RH' WHEN '1' THEN 'SJH' ELSE TO_CHAR(st.SITE_ID) END AS hospital,
       COUNT(*)                                                                 AS studies,
       SUM(st.flagged)                                                          AS flagged_crn,
       SUM(CASE WHEN st.first_note_at IS NOT NULL THEN 1 ELSE 0 END)            AS with_critical_note,
       SUM(CASE WHEN fo.clock_start IS NOT NULL AND st.first_note_at >= fo.clock_start THEN 1 ELSE 0 END) AS measured,
       SUM(CASE WHEN st.first_note_at >= fo.clock_start
                 AND (st.first_note_at - fo.clock_start) * 1440 <= 30 THEN 1 ELSE 0 END) AS within_30_min,
       ROUND(100 * SUM(CASE WHEN st.first_note_at >= fo.clock_start
                             AND (st.first_note_at - fo.clock_start) * 1440 <= 30 THEN 1 ELSE 0 END)
             / NULLIF(SUM(CASE WHEN fo.clock_start IS NOT NULL AND st.first_note_at >= fo.clock_start
                               THEN 1 ELSE 0 END), 0), 1)                       AS pct_within_30,
       ROUND(MEDIAN(CASE WHEN st.first_note_at >= fo.clock_start
                         THEN (st.first_note_at - fo.clock_start) * 1440 END), 1) AS median_minutes
FROM studies st
LEFT JOIN first_open fo ON fo.uid_ = TRIM(st.STUDY_INSTANCE_UID)
GROUP BY TO_CHAR(st.STUDY_DATE, 'YYYY-MM'), st.SITE_ID
ORDER BY 1, 2;

UNDEFINE date_from
UNDEFINE date_to
