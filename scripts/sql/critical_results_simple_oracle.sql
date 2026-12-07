-- scripts/sql/critical_results_simple_oracle.sql — critical results, the short version (item 1,
-- operator 2026-12-07: "is this complicated query needed?"). ONE query, read-only, PACS Oracle.
-- SQL Developer or DBeaver: change the two dates (from, and the day AFTER the last day), put the
-- cursor in the query, run it (Ctrl+Enter), right-click the grid > Export > Excel.
--
-- One row per critical note: a note (sticky note or critical-results message) whose text holds
-- CRITICAL and FOUND or REPORTED. The note text itself is never shown.
--   first_open     the first time anyone displayed the images, from the images reaching PACS to
--                  the note (audit trail, reading station's clock); first_open_by says who
--   within_30      YES = the note came within 30 minutes of the first open, NO = later,
--                  NO OPEN = nobody opened the images before the note

SELECT x.mrn, x.accession, x.study, x.images_arrived,
       TO_CHAR(x.first_open, 'DD/MM/YYYY HH24:MI:SS')   AS first_open,
       x.first_open_by,
       TO_CHAR(x.note_at, 'DD/MM/YYYY HH24:MI:SS')      AS critical_note_at,
       x.note_says, x.note_by,
       ROUND((x.note_at - x.first_open) * 1440)         AS minutes,
       CASE WHEN x.first_open IS NULL                    THEN 'NO OPEN'
            WHEN (x.note_at - x.first_open) * 1440 <= 30 THEN 'YES'
            ELSE 'NO' END                               AS within_30
FROM (
    SELECT p.FALLBACK_PID                                AS mrn,
           s.ACCESSION_NUMBER                            AS accession,
           s.STUDY_DESCRIPTION                           AS study,
           TO_CHAR(s.INSERT_TIME, 'DD/MM/YYYY HH24:MI')  AS images_arrived,
           n.DATE_CREATED                                AS note_at,
           n.USER_NAME                                   AS note_by,
           CASE WHEN INSTR(n.txt, 'REPORTED') > 0 THEN 'REPORTED' ELSE 'FOUND' END AS note_says,
           (SELECT /*+ INDEX(a AUDIT_EVENT_DATE_INX) */ MIN(a.EVENT_DATE)
              FROM auditing.audit_log a
             WHERE a.EVENT_DATE >= s.INSERT_TIME - 1/24 AND a.EVENT_DATE <= n.DATE_CREATED
               AND TRIM(a.STUDY_INSTANCE_UID) = TRIM(s.STUDY_INSTANCE_UID)
               AND a.CATEGORY = 'PHI Access' AND a.SUB_CATEGORY = 'Instances Used'
               AND a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)          AS first_open,
           (SELECT /*+ INDEX(a AUDIT_EVENT_DATE_INX) */
                   MIN(LOWER(TRIM(a.USER_NAME))) KEEP (DENSE_RANK FIRST ORDER BY a.EVENT_DATE)
              FROM auditing.audit_log a
             WHERE a.EVENT_DATE >= s.INSERT_TIME - 1/24 AND a.EVENT_DATE <= n.DATE_CREATED
               AND TRIM(a.STUDY_INSTANCE_UID) = TRIM(s.STUDY_INSTANCE_UID)
               AND a.CATEGORY = 'PHI Access' AND a.SUB_CATEGORY = 'Instances Used'
               AND a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)          AS first_open_by
    FROM (
        SELECT d.STUDY_DB_UID, d.DATE_CREATED, d.USER_NAME,
               UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))) AS txt
        FROM medistore.didb_study_data d
        WHERE d.TYPE = 1
          AND d.DELETE_INDICATION = 'N'
          AND d.DATA_LEN > 1
          AND d.DATE_CREATED >= DATE '2026-11-01'      -- from
          AND d.DATE_CREATED <  DATE '2026-12-01'      -- the day AFTER the last day
    ) n
    JOIN medistore.didb_studies s            ON s.STUDY_DB_UID = n.STUDY_DB_UID
    LEFT JOIN medistore.didb_patients_view p ON p.PATIENT_DB_UID = s.PATIENT_DB_UID
    WHERE INSTR(n.txt, 'CRITICAL') > 0
      AND (INSTR(n.txt, 'FOUND') > 0 OR INSTR(n.txt, 'REPORTED') > 0)
) x
ORDER BY x.note_at
