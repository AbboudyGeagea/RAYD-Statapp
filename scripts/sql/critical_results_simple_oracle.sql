-- scripts/sql/critical_results_simple_oracle.sql — critical results, the short version (item 1,
-- operator 2026-12-07: "is this complicated query needed?"). ONE query, read-only, PACS Oracle.
-- SQL Developer or DBeaver: change the two dates (from, and the day AFTER the last day), put the
-- cursor in the query, run it (Ctrl+Enter), right-click the grid > Export > Excel.
--
-- One row per study with a critical note: a note (sticky note or critical-results message) whose
-- text holds CRITICAL and FOUND or REPORTED. The note text itself is never shown.
--   first_open     the first time anyone displayed the images, from the images reaching PACS to
--                  the first critical note (audit trail, reading station's clock); first_open_by
--                  says who
--   found_at / reported_at   the first note saying FOUND / REPORTED (PACS server's clock)
--   within_30      YES = the first critical note came within 30 minutes of the first open,
--                  NO = later, NO OPEN = nobody opened the images before the note

SELECT x.mrn, x.accession, x.study, x.images_arrived,
       TO_CHAR(x.first_open, 'DD/MM/YYYY HH24:MI:SS')       AS first_open,
       x.first_open_by,
       TO_CHAR(x.found_at, 'DD/MM/YYYY HH24:MI:SS')         AS found_at,
       TO_CHAR(x.reported_at, 'DD/MM/YYYY HH24:MI:SS')      AS reported_at,
       x.critical_notes, x.note_by,
       ROUND((x.found_at    - x.first_open) * 1440)         AS minutes_to_found,
       ROUND((x.reported_at - x.first_open) * 1440)         AS minutes_to_reported,
       CASE WHEN x.first_open IS NULL                           THEN 'NO OPEN'
            WHEN (x.first_note_at - x.first_open) * 1440 <= 30 THEN 'YES'
            ELSE 'NO' END                                   AS within_30
FROM (
    SELECT p.FALLBACK_PID                                    AS mrn,
           s.ACCESSION_NUMBER                                AS accession,
           s.STUDY_DESCRIPTION                               AS study,
           TO_CHAR(s.INSERT_TIME, 'DD/MM/YYYY HH24:MI')      AS images_arrived,
           n.found_at, n.reported_at, n.first_note_at, n.critical_notes, n.note_by,
           (SELECT /*+ INDEX(a AUDIT_EVENT_DATE_INX) */ MIN(a.EVENT_DATE)
              FROM auditing.audit_log a
             WHERE a.EVENT_DATE >= s.INSERT_TIME - 1/24 AND a.EVENT_DATE <= n.first_note_at
               AND TRIM(a.STUDY_INSTANCE_UID) = TRIM(s.STUDY_INSTANCE_UID)
               AND a.CATEGORY = 'PHI Access' AND a.SUB_CATEGORY = 'Instances Used'
               AND a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)          AS first_open,
           (SELECT /*+ INDEX(a AUDIT_EVENT_DATE_INX) */
                   MIN(LOWER(TRIM(a.USER_NAME))) KEEP (DENSE_RANK FIRST ORDER BY a.EVENT_DATE)
              FROM auditing.audit_log a
             WHERE a.EVENT_DATE >= s.INSERT_TIME - 1/24 AND a.EVENT_DATE <= n.first_note_at
               AND TRIM(a.STUDY_INSTANCE_UID) = TRIM(s.STUDY_INSTANCE_UID)
               AND a.CATEGORY = 'PHI Access' AND a.SUB_CATEGORY = 'Instances Used'
               AND a.ACTION = 'Access' AND a.USER_NAME IS NOT NULL)          AS first_open_by
    FROM (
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
              AND d.DATE_CREATED >= DATE '2026-11-01'      -- from
              AND d.DATE_CREATED <  DATE '2026-12-01'      -- the day AFTER the last day
        ) c
        WHERE INSTR(c.txt, 'CRITICAL') > 0
          AND (INSTR(c.txt, 'FOUND') > 0 OR INSTR(c.txt, 'REPORTED') > 0)
        GROUP BY c.STUDY_DB_UID
    ) n
    JOIN medistore.didb_studies s            ON s.STUDY_DB_UID = n.STUDY_DB_UID
    LEFT JOIN medistore.didb_patients_view p ON p.PATIENT_DB_UID = s.PATIENT_DB_UID
) x
ORDER BY x.first_note_at
