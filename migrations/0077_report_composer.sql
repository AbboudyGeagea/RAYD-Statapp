-- Migration 0077: Report Composer (ported from LAUMC), CHN's PACS data layer.
--
-- Replaces Custom Reports. The editor, engine and scheduled email are LAUMC's (routes/worklists.py,
-- utils/worklist_*.py, static/js/report_composer.js); LAUMC's views add the RIS exam, which CHN
-- does not have (no RIS access), so these are Bekaa's PACS-only views on CHN's columns:
--
--   rpt.studies    one row per PACS study            etl_didb_studies (+ patient, AE map,
--                                                    PACS order, ORU report, NLP)
--   rpt.series     one row per PACS series           etl_didb_serieses
--   rpt.reports    one row per ORU report            hl7_oru_reports + hl7_oru_analysis
--   rpt.findings   one row per NLP finding           hl7_oru_analysis.affirmed_labels
--   rpt.storage    one row per day / AE / procedure  summary_storage_daily
--
--   worklists, worklist_versions                     saved definitions, every save kept
--   rpt_<database> login role                        the ONLY identity reports run as
--
-- Left out on CHN: rpt.exams (RIS), rpt.crn (no CRN module), and the device / room / site
-- columns. original_storing_ae holds the modality group here (migration 0063, CLAUDE.md
-- convention 3), so a "device" would only repeat the modality.
--
-- Every view leaves SR out and takes the modality from the AE map first. Patient type from
-- the pc_* settings, shift from the shift_* settings set on Report 25, report turnaround from
-- images stored in PACS (insert_time) to final signature.
--
-- THE ROLE IS THE SANDBOX. Report SQL, generated or written by an admin, never runs on the
-- app's own connection (the table owner, a superuser in the postgres image: SET ROLE would
-- switch straight back). A separate LOGIN role can read rpt.* and nothing else, every
-- transaction read-only, every statement time-limited. A view reads its tables with its
-- owner's rights, so the role needs no grant on them. One role PER DATABASE (rpt_<db>).
--
-- RUNNER NOTE: db_migrations._split_sql ends a statement at every line that ends in a
-- semicolon. Inside the DO block every line that has one ends with a comment instead, so
-- the block reaches Postgres whole. Keep it that way when editing.


CREATE SCHEMA IF NOT EXISTS rpt;


-- ── rpt.studies — one row per PACS study ──────────────────────────────────────
--
-- study_at is the PACS study date plus the DICOM study time (HHMMSS or HH:MM); hour,
-- shift and the delays are empty when PACS has no usable time. The study date stays
-- the index-backed filter (the worklist compiler bounds study_date as well), so a
-- date range never scans the whole table.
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
    ru.findings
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


-- ── rpt.series — one row per PACS series ──────────────────────────────────────
-- The series' own modality (an MR study can hold an SR series: left out), its study's
-- date and mapped modality.
CREATE OR REPLACE VIEW rpt.series AS
SELECT
    se.series_db_uid                                           AS series_uid,
    se.study_db_uid                                            AS study_uid,
    NULLIF(btrim(s.accession_number), '')                      AS accession,
    COALESCE(NULLIF(btrim(p.id), ''), NULLIF(btrim(p.fallback_id), '')) AS patient_id,
    s.study_date::timestamp + COALESCE(tm.tod, INTERVAL '0')   AS study_at,
    s.study_date,
    extract(hour FROM tm.tod)::int                             AS hour,
    extract(isodow FROM s.study_date)::int                     AS weekday,
    NULLIF(btrim(se.modality), '')                             AS modality,
    COALESCE(m.modality, NULLIF(btrim(s.study_modality), ''))  AS study_modality,
    se.series_number,
    NULLIF(btrim(se.series_description), '')                   AS series_description,
    NULLIF(btrim(se.protocol_name), '')                        AS protocol,
    NULLIF(upper(btrim(se.body_part_examined)), '')            AS body_part,
    se.number_of_series_images                                 AS images,
    NULLIF(btrim(se.station_name), '')                         AS station,
    NULLIF(btrim(se.manufacturer), '')                         AS manufacturer,
    NULLIF(btrim(se.institution_name), '')                     AS institution,
    NULLIF(btrim(se.institutional_department_name), '')        AS department,
    NULLIF(btrim(s.study_description), '')                     AS study_description
FROM etl_didb_serieses se
JOIN etl_didb_studies s ON s.study_db_uid = se.study_db_uid
LEFT JOIN etl_patient_view p ON p.patient_db_uid = s.patient_db_uid
LEFT JOIN LATERAL (
    SELECT mm.modality FROM aetitle_modality_map mm
     WHERE upper(btrim(mm.aetitle)) = upper(btrim(s.original_storing_ae))
     ORDER BY (mm.aetitle = s.original_storing_ae) DESC, mm.id LIMIT 1
) m ON TRUE
CROSS JOIN LATERAL (
    SELECT CASE
             WHEN s.study_time ~ '^([01][0-9]|2[0-3])[0-5][0-9]'
             THEN make_interval(hours => substr(s.study_time, 1, 2)::int,
                                mins  => substr(s.study_time, 3, 2)::int)
             WHEN s.study_time ~ '^([01]?[0-9]|2[0-3]):[0-5][0-9]'
             THEN make_interval(hours => split_part(s.study_time, ':', 1)::int,
                                mins  => substr(split_part(s.study_time, ':', 2), 1, 2)::int)
           END AS tod
) tm
WHERE COALESCE(m.modality, s.study_modality, '') != 'SR'
  AND COALESCE(NULLIF(btrim(se.modality), ''), '') != 'SR';


-- ── rpt.reports — one row per ORU report ──────────────────────────────────────
-- report_at is the report's own time (OBR-22/7), else when RAYD received it: the same
-- COALESCE the ORU page filters on and idx_oru_reports_coalesce_date indexes. The
-- study is the PACS study with the report's accession.
CREATE OR REPLACE VIEW rpt.reports AS
SELECT
    r.id                                                       AS report_id,
    NULLIF(btrim(r.accession_number), '')                      AS accession,
    COALESCE(NULLIF(btrim(r.patient_id), ''), st.patient_id)   AS patient_id,
    NULLIF(btrim(r.physician_id), '')                          AS radiologist,
    COALESCE(st.modality, NULLIF(btrim(r.modality), ''))       AS modality,
    COALESCE(NULLIF(btrim(r.procedure_name), ''), st.study_description,
             NULLIF(btrim(r.procedure_code), ''))              AS procedure,
    NULLIF(btrim(r.procedure_code), '')                        AS procedure_code,
    st.patient_class,
    CASE WHEN st.patient_class = ANY(pc.er)  THEN 'Emergency'
         WHEN st.patient_class = ANY(pc.inp) THEN 'Inpatient'
         WHEN st.patient_class = ANY(pc.outp) THEN 'Outpatient'
         ELSE st.patient_class END                             AS patient_type,
    COALESCE(r.result_datetime, r.received_at)                 AS report_at,
    COALESCE(r.result_datetime, r.received_at)::date           AS report_date,
    r.received_at,
    st.study_date,
    st.stored_at,
    round(extract(epoch FROM (COALESCE(r.result_datetime, r.received_at) - st.stored_at)) / 3600.0, 2)
                                                               AS report_tat_hours,
    (a.id IS NOT NULL)                                         AS analysed,
    COALESCE(a.is_critical, FALSE)                             AS critical,
    COALESCE(cardinality(a.affirmed_labels), 0)                AS finding_count,
    NULLIF(array_to_string(a.affirmed_labels, ', '), '')       AS findings,
    (NULLIF(btrim(r.impression_text), '') IS NOT NULL)         AS has_impression,
    COALESCE(array_length(regexp_split_to_array(NULLIF(btrim(r.report_text), ''), '\s+'), 1), 0)
                                                               AS report_words
FROM hl7_oru_reports r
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
LEFT JOIN hl7_oru_analysis a ON a.report_id = r.id
LEFT JOIN LATERAL (
    SELECT COALESCE(mm.modality, NULLIF(btrim(s.study_modality), '')) AS modality,
           NULLIF(btrim(s.patient_class), '')     AS patient_class,
           NULLIF(btrim(s.study_description), '') AS study_description,
           s.study_date, s.insert_time AS stored_at,
           COALESCE(NULLIF(btrim(p.id), ''), NULLIF(btrim(p.fallback_id), '')) AS patient_id
      FROM etl_didb_studies s
      LEFT JOIN etl_patient_view p ON p.patient_db_uid = s.patient_db_uid
      LEFT JOIN LATERAL (
          SELECT x.modality FROM aetitle_modality_map x
           WHERE upper(btrim(x.aetitle)) = upper(btrim(s.original_storing_ae))
           ORDER BY (x.aetitle = s.original_storing_ae) DESC, x.id LIMIT 1
      ) mm ON TRUE
     WHERE s.accession_number = NULLIF(btrim(r.accession_number), '')
     ORDER BY s.study_db_uid DESC
     LIMIT 1
) st ON TRUE
WHERE COALESCE(st.modality, r.modality, '') != 'SR';


-- ── rpt.findings — one row per NLP finding of a report ────────────────────────
-- The labels the NLP worker affirmed (negation and history removed, benign labels
-- left out), the same ones the ORU page's word cloud and critical log count.
CREATE OR REPLACE VIEW rpt.findings AS
SELECT
    rr.report_id, rr.accession, rr.patient_id, rr.radiologist, rr.modality, rr.procedure,
    rr.patient_type, rr.report_at, rr.report_date,
    f.label                                                    AS finding
FROM hl7_oru_analysis a
CROSS JOIN LATERAL unnest(a.affirmed_labels) AS f(label)
JOIN rpt.reports rr ON rr.report_id = a.report_id;


-- ── rpt.storage — one row per day / modality / procedure (summary_storage_daily) ──
CREATE OR REPLACE VIEW rpt.storage AS
SELECT
    ss.study_date::timestamp                                   AS study_at,
    ss.study_date,
    COALESCE(m.modality, NULLIF(btrim(ss.modality), ''))       AS modality,
    NULLIF(btrim(ss.procedure_code), '')                       AS procedure_code,
    ss.total_gb::numeric                                       AS gb,
    ss.study_count                                             AS studies
FROM summary_storage_daily ss
LEFT JOIN LATERAL (
    SELECT mm.modality FROM aetitle_modality_map mm
     WHERE upper(btrim(mm.aetitle)) = upper(btrim(ss.original_storing_ae))
     ORDER BY (mm.aetitle = ss.original_storing_ae) DESC, mm.id LIMIT 1
) m ON TRUE
WHERE COALESCE(m.modality, ss.modality, '') != 'SR';


-- ── Saved worklists ───────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS worklists (
    id           SERIAL    PRIMARY KEY,
    name         TEXT      NOT NULL,
    description  TEXT,
    folder       TEXT      NOT NULL DEFAULT 'General',
    visibility   TEXT      NOT NULL DEFAULT 'personal'
                 CHECK (visibility IN ('personal', 'shared')),
    owner_id     INTEGER   REFERENCES users(id) ON DELETE SET NULL,
    dataset      TEXT      NOT NULL,
    definition   JSONB     NOT NULL,
    version      INTEGER   NOT NULL DEFAULT 1,
    created_at   TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_by   INTEGER   REFERENCES users(id) ON DELETE SET NULL
);

CREATE INDEX IF NOT EXISTS idx_worklists_owner ON worklists (owner_id);

-- Every save, kept. A shared worklist edited into nonsense can be put back.
CREATE TABLE IF NOT EXISTS worklist_versions (
    worklist_id  INTEGER   NOT NULL REFERENCES worklists(id) ON DELETE CASCADE,
    version      INTEGER   NOT NULL,
    name         TEXT      NOT NULL,
    definition   JSONB     NOT NULL,
    saved_by     INTEGER   REFERENCES users(id) ON DELETE SET NULL,
    saved_at     TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (worklist_id, version)
);


-- ── A starting example ────────────────────────────────────────────────────────
-- One shared example, ownerless so any admin may adapt it (LAUMC kept only this one,
-- migration 0181 there).
INSERT INTO worklists (name, description, folder, visibility, dataset, definition)
SELECT 'Studies per modality, by month', 'Volume per modality over the last three complete months.',
       'Examples', 'shared', 'studies',
       '{"dataset":"studies","criteria":{"study_at":{"mode":"quick","quick":"last_3_months"}},"output":{"kind":"chart","rows":"study_at:month","cols":"modality","measures":["count"]}}'::jsonb
 WHERE NOT EXISTS (SELECT 1 FROM worklists w WHERE w.folder = 'Examples' AND w.name = 'Studies per modality, by month');

INSERT INTO worklist_versions (worklist_id, version, name, definition)
SELECT w.id, 1, w.name, w.definition FROM worklists w
 WHERE w.folder = 'Examples'
   AND NOT EXISTS (SELECT 1 FROM worklist_versions v WHERE v.worklist_id = w.id);


-- ── Indexes the views rely on (Bekaa 0065) ───────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_oru_reports_accession ON hl7_oru_reports (accession_number);
CREATE INDEX IF NOT EXISTS idx_etl_didb_serieses_study_db_uid ON etl_didb_serieses (study_db_uid);
CREATE INDEX IF NOT EXISTS idx_etl_didb_studies_study_date ON etl_didb_studies (study_date);
CREATE INDEX IF NOT EXISTS idx_etl_orders_study_db_uid ON etl_orders (study_db_uid);


-- ── The AI assistant's navigation help ────────────────────────────────────────
-- Migration 0032 seeded a Custom Reports entry. Only that seeded row is rewritten: an
-- operator's own wording (Admin > AI Docs) is left alone.
UPDATE ai_doc_chunks
   SET section    = 'Report Composer',
       keywords   = 'report composer,scheduled email,worklist,custom report,ad hoc,custom,build report,custom query,sql',
       content    = 'Report Composer (sidebar: Analytics) replaced Custom Reports. Pick a dataset (PACS studies or series, reports, NLP findings or storage), add criteria on its tabs, and show it as a list, a table or a chart; save it, export it as CSV. Admins can share reports, write their SQL by hand, and email saved reports on a schedule.',
       updated_at = NOW()
 WHERE section = 'Custom Reports'
   AND content = 'Custom Reports lets you build ad-hoc queries on study data by selecting fields, filters, and date ranges without writing SQL.';


-- ── The role worklists run as ─────────────────────────────────────────────────
DO $wl$
DECLARE
    r text := 'rpt_' || regexp_replace(lower(current_database()), '[^a-z0-9_]', '_', 'g');  -- one role per database
    p text := md5(random()::text || clock_timestamp()::text) || md5(random()::text);       -- fresh password each run
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r) THEN
        EXECUTE 'CREATE ROLE ' || quote_ident(r) || ' LOGIN PASSWORD ' || quote_literal(p)
             || ' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION';                 -- new role
    ELSE
        EXECUTE 'ALTER ROLE ' || quote_ident(r) || ' LOGIN PASSWORD ' || quote_literal(p);    -- re-run: rotate
    END IF;                                                                                    -- role exists
    EXECUTE 'ALTER ROLE ' || quote_ident(r) || ' SET default_transaction_read_only = on';     -- read-only
    EXECUTE 'ALTER ROLE ' || quote_ident(r) || ' SET statement_timeout = ' || quote_literal('30s');  -- time limit
    EXECUTE 'ALTER ROLE ' || quote_ident(r) || ' SET search_path = rpt';                      -- FROM studies
    EXECUTE 'GRANT USAGE ON SCHEMA rpt TO ' || quote_ident(r);                                -- see the schema
    EXECUTE 'GRANT SELECT ON ALL TABLES IN SCHEMA rpt TO ' || quote_ident(r);                 -- read the views
    EXECUTE 'ALTER DEFAULT PRIVILEGES IN SCHEMA rpt GRANT SELECT ON TABLES TO ' || quote_ident(r);  -- and later ones
    INSERT INTO settings (key, value) VALUES ('worklist_db_role', r)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;                                -- who
    INSERT INTO settings (key, value) VALUES ('worklist_db_password', p)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;                                -- its password
END
$wl$;
