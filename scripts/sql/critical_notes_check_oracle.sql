-- scripts/sql/critical_notes_check_oracle.sql — read-only, PACS Oracle, ONE MONTH. Checks what
-- RAYD's nightly copy calls a critical note (Report 41's "Critical results" tab, migration 0195)
-- against the hospital's scripts/sql/critical_results_simple_oracle.sql: the same rule, counted
-- per ATTRIBUTES (113000 = sticky note) and per kind. The note text is read in Oracle only and
-- never shown. Set the month (two places, marked "month"), run, compare with RAYD:
--
--   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT attributes, COUNT(*) AS notes, COUNT(*) FILTER (WHERE critical_found) AS found, COUNT(*) FILTER (WHERE critical_reported) AS reported, COUNT(DISTINCT study_db_uid) AS studies FROM etl_sticky_notes WHERE (critical_found OR critical_reported) AND delete_indication = 'N' AND data_len > 1 AND date_created >= '2026-11-01' AND date_created < '2026-12-01' GROUP BY 1 ORDER BY 1"
--
-- RAYD copies only RH and SJH studies it holds (not SR, not cardiology), so its counts can be a
-- little lower; the per-ATTRIBUTES split should match.
SELECT TO_CHAR(c.ATTRIBUTES)                                                         AS attributes,
       COUNT(*)                                                                      AS critical_notes,
       SUM(CASE WHEN INSTR(c.txt, 'FOUND') > 0 THEN 1 ELSE 0 END)                    AS found,
       SUM(CASE WHEN INSTR(c.txt, 'REPORTED') > 0 THEN 1 ELSE 0 END)                 AS reported,
       SUM(CASE WHEN INSTR(c.txt, 'FOUND') > 0 AND INSTR(c.txt, 'REPORTED') > 0
                THEN 1 ELSE 0 END)                                                   AS both_words,
       COUNT(DISTINCT c.STUDY_DB_UID)                                                AS studies
FROM (
    SELECT d.STUDY_DB_UID, d.ATTRIBUTES,
           UPPER(UTL_RAW.CAST_TO_VARCHAR2(DBMS_LOB.SUBSTR(d.DATA, 2000, 1))) AS txt
    FROM medistore.didb_study_data d
    WHERE d.TYPE = 1
      AND d.DELETE_INDICATION = 'N'
      AND d.DATA_LEN > 1
      AND d.DATE_CREATED >= DATE '2026-11-01'      -- month: the first day
      AND d.DATE_CREATED <  DATE '2026-12-01'      -- month: the first day of the NEXT month
) c
WHERE INSTR(c.txt, 'CRITICAL') > 0
  AND (INSTR(c.txt, 'FOUND') > 0 OR INSTR(c.txt, 'REPORTED') > 0)
GROUP BY TO_CHAR(c.ATTRIBUTES)
ORDER BY 1
