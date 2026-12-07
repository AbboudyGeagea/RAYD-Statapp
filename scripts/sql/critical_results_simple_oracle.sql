-- scripts/sql/critical_results_simple_oracle.sql — critical results (CRN), item 1 (operator
-- 2026-12-07). ONE query, read-only, PACS Oracle. SQL Developer or DBeaver: set the dates (three
-- places, marked "period"), put the cursor in the query, run it (Ctrl+Enter), right-click the
-- grid > Export > Excel. Whole year 2026 as written; a year takes a few minutes.
--
-- What the operator asked for, column by column:
--   A  flagged_crn / critical_flag     the study's PACS critical flag (hardly used at LAUMC)
--   B  first_open_resident             first time the resident who signed the wet read
--                                      (DIDB_STUDIES.REP_PRELIM_SIGNED_BY) opened the images
--      first_open / first_open_by      first time anyone opened them, and who
--   C  found_at / reported_at          first note (sticky note or critical-results message)
--                                      whose text holds CRITICAL and FOUND / REPORTED; the note
--                                      text itself is never shown
--      within_30                       first critical note within 30 minutes of the clock start:
--                                      the resident's first open, else the first open by anyone
--                                      (clock_from says which). YES / NO / NO OPEN (nobody opened
--                                      the images before the note) / NO NOTE (flag only)
-- Clocks: the audit trail (first open) is the reading station's clock, the notes the PACS
-- server's. In Excel: Home > Conditional Formatting > Text that contains "NO" on within_30.

WITH notes AS (
    SELECT c.STUDY_DB_UID,
           MIN(CASE WHEN INSTR(c.txt, 'FOUND') > 0    THEN c.DATE_CREATED END) AS found_at,
           MIN(CASE WHEN INSTR(c.txt, 'REPORTED') > 0 THEN c.DATE_CREATED END) AS reported_at,
           MIN(c.DATE_CREATED)                                                 AS first_note_at,
           COUNT(*)                                                            AS critical_notes,
           MIN(c.USER_NAME) KEEP (DENSE_RANK FIRST ORDER BY c.DATE_CREATED)    AS note_by
    FROM (
        SELECT d.STUDY_DB_UID, d.DATE_CREATED, d.USER_NAME,
               UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))) AS txt
        FROM medistore.didb_study_data d
        WHERE d.TYPE = 1
          AND d.DELETE_INDICATION = 'N'
          AND d.DATA_LEN > 1
          AND d.DATE_CREATED >= DATE '2026-01-01'      -- period: from
          AND d.DATE_CREATED <  DATE '2027-01-01'      -- period: the day AFTER the last day
    ) c
    WHERE INSTR(c.txt, 'CRITICAL') > 0
      AND (INSTR(c.txt, 'FOUND') > 0 OR INSTR(c.txt, 'REPORTED') > 0)
    GROUP BY c.STUDY_DB_UID
),
picked AS (                                            -- a critical note, or the critical flag
    SELECT STUDY_DB_UID FROM notes
    UNION
    SELECT s.STUDY_DB_UID FROM medistore.didb_studies s
    WHERE s.CRITICAL_RESULTS_STATUS IS NOT NULL
      AND s.STUDY_DATE >= DATE '2026-01-01' AND s.STUDY_DATE < DATE '2027-01-01'   -- period
),
base AS (
    SELECT p.FALLBACK_PID                                    AS mrn,
           s.ACCESSION_NUMBER                                AS accession,
           s.STUDY_DESCRIPTION                               AS study,
           s.PATIENT_LOCATION                                AS unit,
           s.INSERT_TIME                                     AS images_arrived,
           CASE WHEN s.CRITICAL_RESULTS_STATUS IS NOT NULL THEN 'Y' ELSE 'N' END AS flagged_crn,
           s.CRITICAL_RESULTS_STATUS                         AS critical_flag,
           LOWER(TRIM(s.REP_PRELIM_SIGNED_BY))               AS resident,
           LOWER(TRIM(s.REP_FINAL_SIGNED_BY))                AS radiologist,
           n.found_at, n.reported_at, n.first_note_at, n.critical_notes, n.note_by,
           s.STUDY_INSTANCE_UID                              AS uid_,
           NVL(LEAST(s.STUDY_DATE, s.INSERT_TIME), s.INSERT_TIME) - 1/24 AS win_from,
           NVL(n.first_note_at, s.INSERT_TIME + 1)           AS win_to
    FROM picked k
    JOIN medistore.didb_studies s            ON s.STUDY_DB_UID = k.STUDY_DB_UID
    LEFT JOIN notes n                        ON n.STUDY_DB_UID = k.STUDY_DB_UID
    LEFT JOIN medistore.didb_patients_view p ON p.PATIENT_DB_UID = s.PATIENT_DB_UID
),
opened AS (
    SELECT b.*,
           (SELECT /*+ INDEX(a AUDIT_EVENT_DATE_INX) */ MIN(a.EVENT_DATE)
              FROM auditing.audit_log a
             WHERE a.EVENT_DATE >= b.win_from AND a.EVENT_DATE <= b.win_to
               AND TRIM(a.STUDY_INSTANCE_UID) = TRIM(b.uid_)
               AND a.CATEGORY = 'PHI Access' AND a.SUB_CATEGORY = 'Instances Used'
               AND a.ACTION = 'Access'
               AND LOWER(TRIM(a.USER_NAME)) = b.resident)                     AS first_open_resident,
           (SELECT /*+ INDEX(a AUDIT_EVENT_DATE_INX) */ MIN(a.EVENT_DATE)
              FROM auditing.audit_log a
             WHERE a.EVENT_DATE >= b.win_from AND a.EVENT_DATE <= b.win_to
               AND TRIM(a.STUDY_INSTANCE_UID) = TRIM(b.uid_)
               AND a.CATEGORY = 'PHI Access' AND a.SUB_CATEGORY = 'Instances Used'
               AND a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)          AS first_open,
           (SELECT /*+ INDEX(a AUDIT_EVENT_DATE_INX) */
                   MIN(LOWER(TRIM(a.USER_NAME))) KEEP (DENSE_RANK FIRST ORDER BY a.EVENT_DATE)
              FROM auditing.audit_log a
             WHERE a.EVENT_DATE >= b.win_from AND a.EVENT_DATE <= b.win_to
               AND TRIM(a.STUDY_INSTANCE_UID) = TRIM(b.uid_)
               AND a.CATEGORY = 'PHI Access' AND a.SUB_CATEGORY = 'Instances Used'
               AND a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)          AS first_open_by
    FROM base b
)
SELECT o.mrn, o.accession, o.study, o.unit,
       TO_CHAR(o.images_arrived, 'DD/MM/YYYY HH24:MI')                     AS images_arrived,
       o.flagged_crn, o.critical_flag,
       o.resident, o.radiologist,
       TO_CHAR(o.first_open_resident, 'DD/MM/YYYY HH24:MI:SS')             AS first_open_resident,
       TO_CHAR(o.first_open, 'DD/MM/YYYY HH24:MI:SS')                      AS first_open,
       o.first_open_by,
       TO_CHAR(o.found_at, 'DD/MM/YYYY HH24:MI:SS')                        AS found_at,
       TO_CHAR(o.reported_at, 'DD/MM/YYYY HH24:MI:SS')                     AS reported_at,
       o.critical_notes, o.note_by,
       CASE WHEN o.first_open_resident IS NOT NULL THEN 'resident'
            WHEN o.first_open IS NOT NULL THEN 'first open by anyone' END  AS clock_from,
       ROUND((o.found_at    - NVL(o.first_open_resident, o.first_open)) * 1440) AS minutes_to_found,
       ROUND((o.reported_at - NVL(o.first_open_resident, o.first_open)) * 1440) AS minutes_to_reported,
       CASE WHEN o.first_note_at IS NULL                              THEN 'NO NOTE'
            WHEN NVL(o.first_open_resident, o.first_open) IS NULL     THEN 'NO OPEN'
            WHEN (o.first_note_at - NVL(o.first_open_resident, o.first_open)) * 1440 <= 30 THEN 'YES'
            ELSE 'NO' END                                                  AS within_30
FROM opened o
ORDER BY NVL(o.first_note_at, o.images_arrived)
