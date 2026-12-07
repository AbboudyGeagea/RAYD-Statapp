-- scripts/sql/his_fields_check.sql — item 4B: are the HIS order's MRN (PID-3), visit number (PV1-19)
-- and accession (ORC-3 / OBR-3) what Report 27's HIS tab shows? READ-ONLY, Postgres, counts and
-- number SHAPES only (every digit printed as 9, every letter as A): no patient value is printed.
-- On the server, from /opt/rayd:
--   sudo docker exec -i rayd_db psql -U etl_user -d etl_db < scripts/sql/his_fields_check.sql
-- The HIS's messages are those whose MSH-3 is in settings his_sending_apps (default SAP_P), the
-- same rule as utils/his_ris.py; the last 30 days.

\pset footer off

\echo
\echo '== 1. How often each field is filled (HIS order messages, last 30 days)'
WITH apps AS (
    SELECT UPPER(BTRIM(a)) AS app
    FROM unnest(string_to_array(COALESCE((SELECT value FROM settings WHERE key = 'his_sending_apps'), 'SAP_P'), ',')) a
),
m AS (
    SELECT h.patient_id, h.accession_number,
           BTRIM(split_part(split_part(substring(h.raw_message from 'PV1\|[^\r]*'), '|', 20), '^', 1)) AS visit
    FROM hl7_orders h
    WHERE UPPER(BTRIM(split_part(h.raw_message, '|', 3))) IN (SELECT app FROM apps)
      AND COALESCE(h.message_datetime, h.received_at) >= now() - interval '30 days'
)
SELECT COUNT(*)                                                     AS messages,
       COUNT(*) FILTER (WHERE NULLIF(BTRIM(patient_id), '') IS NOT NULL)       AS mrn_filled,
       COUNT(*) FILTER (WHERE NULLIF(visit, '') IS NOT NULL)                   AS visit_filled,
       COUNT(*) FILTER (WHERE NULLIF(BTRIM(accession_number), '') IS NOT NULL) AS accession_filled
FROM m;

\echo
\echo '== 2. What the values look like (9 = a digit, A = a letter), most common first'
WITH apps AS (
    SELECT UPPER(BTRIM(a)) AS app
    FROM unnest(string_to_array(COALESCE((SELECT value FROM settings WHERE key = 'his_sending_apps'), 'SAP_P'), ',')) a
),
m AS (
    SELECT h.patient_id, h.accession_number,
           BTRIM(split_part(split_part(substring(h.raw_message from 'PV1\|[^\r]*'), '|', 20), '^', 1)) AS visit
    FROM hl7_orders h
    WHERE UPPER(BTRIM(split_part(h.raw_message, '|', 3))) IN (SELECT app FROM apps)
      AND COALESCE(h.message_datetime, h.received_at) >= now() - interval '30 days'
),
shapes AS (
    SELECT 'MRN (PID-3)' AS field, regexp_replace(regexp_replace(BTRIM(patient_id), '[0-9]', '9', 'g'), '[A-Za-z]', 'A', 'g') AS shape FROM m
    UNION ALL
    SELECT 'Visit (PV1-19)', regexp_replace(regexp_replace(visit, '[0-9]', '9', 'g'), '[A-Za-z]', 'A', 'g') FROM m
    UNION ALL
    SELECT 'Accession', regexp_replace(regexp_replace(BTRIM(accession_number), '[0-9]', '9', 'g'), '[A-Za-z]', 'A', 'g') FROM m
)
SELECT field, shape, messages
FROM (SELECT field, COALESCE(NULLIF(shape, ''), '(empty)') AS shape, COUNT(*) AS messages,
             ROW_NUMBER() OVER (PARTITION BY field ORDER BY COUNT(*) DESC) AS rk
      FROM shapes GROUP BY 1, 2) x
WHERE rk <= 4
ORDER BY field, rk;

\echo
\echo '== 3. Is the HIS MRN the PACS MRN of the same exam? (HIS order number -> RIS order -> PACS study)'
WITH apps AS (
    SELECT UPPER(BTRIM(a)) AS app
    FROM unnest(string_to_array(COALESCE((SELECT value FROM settings WHERE key = 'his_sending_apps'), 'SAP_P'), ',')) a
),
m AS (
    SELECT DISTINCT BTRIM(h.placer_order_number) AS his_no, BTRIM(h.patient_id) AS his_mrn
    FROM hl7_orders h
    WHERE UPPER(BTRIM(split_part(h.raw_message, '|', 3))) IN (SELECT app FROM apps)
      AND COALESCE(h.message_datetime, h.received_at) >= now() - interval '30 days'
      AND NULLIF(BTRIM(h.placer_order_number), '') IS NOT NULL
),
pair AS (
    SELECT m.his_mrn, BTRIM(p.fallback_id) AS pacs_mrn, BTRIM(p.id) AS pacs_id
    FROM m
    JOIN etl_orders o         ON BTRIM(o.placer_order_number) = m.his_no AND o.study_db_uid IS NOT NULL
    JOIN etl_didb_studies s   ON s.study_db_uid = o.study_db_uid
    JOIN etl_patient_view p   ON p.patient_db_uid = s.patient_db_uid
)
SELECT COUNT(*)                                                                   AS his_orders_with_a_pacs_study,
       COUNT(*) FILTER (WHERE ltrim(his_mrn, '0') = ltrim(pacs_mrn, '0'))         AS same_as_pacs_mrn_fallback_pid,
       COUNT(*) FILTER (WHERE ltrim(his_mrn, '0') = ltrim(pacs_id, '0'))          AS same_as_pacs_id,
       COUNT(*) FILTER (WHERE ltrim(his_mrn, '0') NOT IN (ltrim(COALESCE(pacs_mrn, ''), '0'),
                                                          ltrim(COALESCE(pacs_id, ''), '0'))) AS different
FROM pair;
