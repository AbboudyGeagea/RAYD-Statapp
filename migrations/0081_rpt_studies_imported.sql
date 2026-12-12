-- Migration 0081: rpt.studies gets an "imported" column (Report Composer field "Imported").
--
-- Imported studies are studies the PACS imported from outside (a patient CD, another
-- site). The PACS gives each an accession number starting "Import-" (measured
-- 2026-12-12: 50 in Oracle over 180 days, 51 in etl_didb_studies). The app keeps them out
-- of its volume figures (utils/imported_studies.py, same test as here); the Composer
-- keeps every study and offers "Imported" as a yes/no filter and grouping, so a saved
-- report's numbers do not change.
--
-- The view is 0077's, unchanged, with the column added LAST: CREATE OR REPLACE VIEW may
-- only append columns, and it keeps the rpt_<db> role's grants.
-- No blank or "--" lines inside the statement: db_migrations._split_sql drops them.

CREATE OR REPLACE VIEW rpt.studies AS
SELECT
    s.study_db_uid                                             AS study_uid,
    NULLIF(btrim(s.accession_number), '')                      AS accession,
    COALESCE(NULLIF(btrim(p.id), ''), NULLIF(btrim(p.fallback_id), '')) AS patient_id,
    upper(left(COALESCE(NULLIF(btrim(p.sex), ''), NULLIF(btrim(p.gender), '')), 1)) AS sex,
    ag.years                                                   AS age,
    CASE WHEN ag.years IS NULL THEN NULL
         WHEN ag.years < 18 THEN '0-17'
         WHEN ag.years < 40 THEN '18-39'
         WHEN ag.years < 65 THEN '40-64'
         ELSE '65+' END                                        AS age_band,
    NULLIF(btrim(s.patient_class), '')                         AS patient_class,
    CASE WHEN s.patient_class = ANY(pc.er)  THEN 'Emergency'
         WHEN s.patient_class = ANY(pc.inp) THEN 'Inpatient'
         WHEN s.patient_class = ANY(pc.outp) THEN 'Outpatient'
         ELSE NULLIF(btrim(s.patient_class), '') END           AS patient_type,
    NULLIF(btrim(s.patient_location), '')                      AS patient_location,
    COALESCE(m.modality, NULLIF(btrim(s.study_modality), ''))  AS modality,
    NULLIF(btrim(s.study_modality), '')                        AS pacs_modality,
    NULLIF(btrim(s.procedure_code), '')                        AS procedure_code,
    COALESCE(NULLIF(btrim(s.study_description), ''), NULLIF(btrim(o.proc_text), ''),
             NULLIF(btrim(s.procedure_code), ''))              AS procedure,
    NULLIF(btrim(s.study_description), '')                     AS study_description,
    NULLIF(upper(btrim(s.study_body_part)), '')                AS body_part,
    NULLIF(btrim(s.study_status), '')                          AS study_status,
    NULLIF(btrim(s.report_status), '')                         AS report_status,
    NULLIF(btrim(s.order_status), '')                          AS order_status,
    t.study_at,
    s.study_date,
    t.hour,
    CASE WHEN t.hour IS NULL THEN NULL
         WHEN t.hour >= sh.ms AND t.hour < sh.me THEN 'Morning'
         WHEN t.hour >= sh.a_s AND t.hour < sh.a_e THEN 'Afternoon'
         ELSE 'Night' END                                      AS shift,
    extract(isodow FROM s.study_date)::int                     AS weekday,
    (extract(day FROM s.study_date)::int - 1) / 7 + 1          AS week_of_month,
    s.insert_time                                              AS stored_at,
    o.scheduled_datetime                                       AS scheduled_at,
    s.rep_transcribed_timestamp                                AS transcribed_at,
    s.rep_prelim_timestamp                                     AS prelim_signed_at,
    s.rep_final_timestamp                                      AS final_signed_at,
    s.rep_addendum_timestamp                                   AS addendum_at,
    CASE WHEN s.rep_final_timestamp IS NOT NULL THEN 'Final'
         WHEN s.rep_prelim_timestamp IS NOT NULL THEN 'Preliminary'
         WHEN s.rep_transcribed_timestamp IS NOT NULL THEN 'Transcribed'
         WHEN rs.has_report THEN 'Reported'
         ELSE 'Not reported' END                               AS report_stage,
    rs.has_report,
    (COALESCE(s.rep_has_addendum, FALSE) OR COALESCE(s.has_addendum, FALSE)
     OR s.rep_addendum_timestamp IS NOT NULL)                  AS has_addendum,
    (COALESCE(s.is_linked_study, FALSE) OR COALESCE(s.is_linked, FALSE)) AS linked,
    nm.technologist,
    nm.performing_physician,
    COALESCE(pa_r.canonical_name, nm.reader)                   AS reading_radiologist,
    COALESCE(pa_s.canonical_name, nm.signer)                   AS signing_radiologist,
    CASE WHEN upper(nm.ref_first) = 'EXTERNAL DOC' OR upper(nm.ref_last) = 'EXTERNAL DOC'
         THEN 'External referrals'
         ELSE NULLIF(concat_ws(' ', nm.ref_first, nm.ref_last), '') END AS referring,
    s.number_of_study_images                                   AS images,
    s.number_of_study_series                                   AS series,
    round(extract(epoch FROM (s.rep_final_timestamp - s.insert_time)) / 3600.0, 2)  AS report_tat_hours,
    round(extract(epoch FROM (s.rep_prelim_timestamp - s.insert_time)) / 3600.0, 2) AS prelim_tat_hours,
    CASE WHEN t.hour IS NOT NULL
         THEN round(extract(epoch FROM (s.insert_time - t.study_at)) / 60.0, 1) END AS store_delay_minutes,
    CASE WHEN t.hour IS NOT NULL
         THEN round(extract(epoch FROM (t.study_at - o.scheduled_datetime)) / 60.0, 1) END AS start_delay_minutes,
    (ru.reports > 0)                                           AS oru_report,
    COALESCE(ru.critical, FALSE)                               AS critical,
    ru.findings,
    (upper(left(COALESCE(s.accession_number, ''), 7)) = 'IMPORT-') AS imported
FROM etl_didb_studies s
CROSS JOIN (
    SELECT ARRAY(SELECT btrim(x) FROM unnest(string_to_array(COALESCE(
               MAX(value) FILTER (WHERE key = 'pc_inpatient'), 'I,IP,INPAT,INPATIENT,INN'), ',')) x
                  WHERE btrim(x) <> '') AS inp,
           ARRAY(SELECT btrim(x) FROM unnest(string_to_array(COALESCE(
               MAX(value) FILTER (WHERE key = 'pc_outpatient'), 'O,OP,OUTPAT,OUTPATIENT,AMB,AMBULATORY'), ',')) x
                  WHERE btrim(x) <> '') AS outp,
           ARRAY(SELECT btrim(x) FROM unnest(string_to_array(COALESCE(
               MAX(value) FILTER (WHERE key = 'pc_emergency'), 'E,EP,ER,EMERGENCY,URG,URGENT'), ',')) x
                  WHERE btrim(x) <> '') AS er
      FROM settings WHERE key IN ('pc_inpatient', 'pc_outpatient', 'pc_emergency')
) pc
CROSS JOIN (
    SELECT COALESCE(MAX(CASE WHEN key = 'shift_morning_start'   AND value ~ '^[0-9]{1,2}$' THEN value::int END), 7)  AS ms,
           COALESCE(MAX(CASE WHEN key = 'shift_morning_end'     AND value ~ '^[0-9]{1,2}$' THEN value::int END), 15) AS me,
           COALESCE(MAX(CASE WHEN key = 'shift_afternoon_start' AND value ~ '^[0-9]{1,2}$' THEN value::int END), 15) AS a_s,
           COALESCE(MAX(CASE WHEN key = 'shift_afternoon_end'   AND value ~ '^[0-9]{1,2}$' THEN value::int END), 23) AS a_e
      FROM settings WHERE key ~ '^shift_'
) sh
LEFT JOIN etl_patient_view p ON p.patient_db_uid = s.patient_db_uid
LEFT JOIN LATERAL (
    SELECT mm.modality
      FROM aetitle_modality_map mm
     WHERE upper(btrim(mm.aetitle)) = upper(btrim(s.original_storing_ae))
     ORDER BY (mm.aetitle = s.original_storing_ae) DESC, mm.id
     LIMIT 1
) m ON TRUE
LEFT JOIN LATERAL (
    SELECT eo.proc_text, eo.scheduled_datetime
      FROM etl_orders eo
     WHERE eo.study_db_uid = s.study_db_uid
     ORDER BY eo.scheduled_datetime DESC NULLS LAST, eo.order_dbid DESC
     LIMIT 1
) o ON TRUE
CROSS JOIN LATERAL (
    SELECT CASE
             WHEN s.study_time ~ '^([01][0-9]|2[0-3])[0-5][0-9]'
             THEN make_interval(hours => substr(s.study_time, 1, 2)::int,
                                mins  => substr(s.study_time, 3, 2)::int,
                                secs  => COALESCE(substring(s.study_time FROM '^[0-9]{4}([0-5][0-9])'), '0')::int)
             WHEN s.study_time ~ '^([01]?[0-9]|2[0-3]):[0-5][0-9]'
             THEN make_interval(hours => split_part(s.study_time, ':', 1)::int,
                                mins  => substr(split_part(s.study_time, ':', 2), 1, 2)::int)
           END AS tod
) tm
CROSS JOIN LATERAL (
    SELECT s.study_date::timestamp + COALESCE(tm.tod, INTERVAL '0') AS study_at,
           extract(hour FROM tm.tod)::int                           AS hour
) t
CROSS JOIN LATERAL (
    SELECT CASE WHEN p.birth_date IS NOT NULL AND s.study_date IS NOT NULL
                THEN COALESCE(floor(s.age_at_exam)::int,
                              date_part('year', age(s.study_date, p.birth_date))::int)
                ELSE floor(s.age_at_exam)::int END AS years
) ag
CROSS JOIN LATERAL (
    SELECT (COALESCE(s.study_has_report, FALSE) OR COALESCE(s.has_report, FALSE)
            OR s.rep_final_timestamp IS NOT NULL OR s.rep_prelim_timestamp IS NOT NULL) AS has_report
) rs
CROSS JOIN LATERAL (
    SELECT NULLIF(btrim(regexp_replace(regexp_replace(s.operators_name, '\\', ', ', 'g'), '\^+', ' ', 'g')), '') AS technologist,
           NULLIF(btrim(regexp_replace(regexp_replace(s.performing_physicians_name, '\\', ', ', 'g'), '\^+', ' ', 'g')), '') AS performing_physician,
           NULLIF(concat_ws(' ', NULLIF(btrim(s.reading_physician_first_name), ''),
                                 NULLIF(btrim(s.reading_physician_last_name), '')), '') AS reader,
           COALESCE(NULLIF(concat_ws(' ', NULLIF(btrim(s.signing_physician_first_name), ''),
                                          NULLIF(btrim(s.signing_physician_last_name), '')), ''),
                    NULLIF(btrim(s.rep_final_signed_by), ''))                   AS signer,
           NULLIF(btrim(s.referring_physician_first_name), '')                   AS ref_first,
           NULLIF(btrim(s.referring_physician_last_name), '')                    AS ref_last
) nm
LEFT JOIN physician_alias_map pa_r ON pa_r.alias = nm.reader AND NOT pa_r.dismissed
LEFT JOIN physician_alias_map pa_s ON pa_s.alias = nm.signer AND NOT pa_s.dismissed
LEFT JOIN LATERAL (
    SELECT COUNT(DISTINCT r.id)                                 AS reports,
           bool_or(a.is_critical)                               AS critical,
           string_agg(DISTINCT f.label, ', ' ORDER BY f.label)  AS findings
      FROM hl7_oru_reports r
      LEFT JOIN hl7_oru_analysis a ON a.report_id = r.id
      LEFT JOIN LATERAL unnest(a.affirmed_labels) AS f(label) ON TRUE
     WHERE r.accession_number = NULLIF(btrim(s.accession_number), '')
) ru ON TRUE
WHERE COALESCE(m.modality, s.study_modality, '') != 'SR';
