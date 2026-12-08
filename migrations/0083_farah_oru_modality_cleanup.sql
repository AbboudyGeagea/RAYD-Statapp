-- Migration 0083: placeholder modalities (UKN, UNK...) on HL7 orders and reports (Farah)
--
-- The ORU page (Report Intelligence) showed many reports as "UKN" or "UNK".
--   UKN-like values: the order's modality was copied raw from OBR-24/OBR-17 even
--     when it was not a modality, and an ORU matched to that order copied it again.
--   UNK: nothing gave a modality (ORU with no matching order, free-text procedure
--     such as "Pied D"). The page now also looks at the patient's PACS study and
--     the procedure (routes/oru_analytics.py); the indexes below keep that cheap.
-- hl7_listener.py now keeps only real DICOM modalities. This migration repairs the
-- rows already stored. Re-runnable: it only touches non-modality values.

-- 1. Orders: a value that is not a DICOM modality is recomputed the listener's way
--    (AE map of the scheduled AE, then of the performed AE, then the procedure-code
--    prefix), else cleared.
WITH fix AS (
    SELECT o.id,
           COALESCE(
               (SELECT UPPER(TRIM(m.modality)) FROM aetitle_modality_map m
                 WHERE UPPER(m.aetitle) = UPPER(o.scheduled_ae)
                   AND UPPER(TRIM(m.modality)) IN ('CT','MR','US','CR','DX','DR','MG','NM','PT','XA',
                       'RF','OT','BMD','DXA','PX','IO','ES','SR','RG','XR','OP','ECG')
                 LIMIT 1),
               (SELECT UPPER(TRIM(m.modality)) FROM aetitle_modality_map m
                 WHERE UPPER(m.aetitle) = UPPER(o.performed_ae)
                   AND UPPER(TRIM(m.modality)) IN ('CT','MR','US','CR','DX','DR','MG','NM','PT','XA',
                       'RF','OT','BMD','DXA','PX','IO','ES','SR','RG','XR','OP','ECG')
                 LIMIT 1),
               (SELECT CASE
                         WHEN p ~ '^(IRM)'          THEN 'MR'
                         WHEN p ~ '^(TDM|SCAN)'     THEN 'CT'
                         WHEN p ~ '^(ECHO|ECO)'     THEN 'US'
                         WHEN p ~ '^(MAM)'          THEN 'MG'
                         WHEN p ~ '^(DMO|OSTEO)'    THEN 'BMD'
                         WHEN p ~ '^(RX|RAD)'       THEN 'CR'
                       END
                  FROM (VALUES (1, UPPER(TRIM(o.procedure_code))),
                               (2, UPPER(TRIM(o.procedure_text)))) v(n, p)
                 WHERE p ~ '^(IRM|TDM|SCAN|ECHO|ECO|MAM|DMO|OSTEO|RX|RAD)'
                 ORDER BY n LIMIT 1)) AS modality
      FROM hl7_orders o
     WHERE o.modality IS NOT NULL
       AND UPPER(TRIM(o.modality)) NOT IN ('CT','MR','US','CR','DX','DR','MG','NM','PT','XA',
           'RF','OT','BMD','DXA','PX','IO','ES','SR','RG','XR','OP','ECG')
)
UPDATE hl7_orders o
   SET modality = fix.modality
  FROM fix
 WHERE o.id = fix.id;

-- 2. Reports: a value that is not a DICOM modality takes the (repaired) order's,
--    else is cleared so the page's other sources can answer.
UPDATE hl7_oru_reports r
   SET modality = (SELECT o.modality FROM hl7_orders o
                    WHERE o.accession_number = r.accession_number
                      AND o.modality IS NOT NULL
                    ORDER BY o.id DESC LIMIT 1)
 WHERE r.modality IS NOT NULL
   AND UPPER(TRIM(r.modality)) NOT IN ('CT','MR','US','CR','DX','DR','MG','NM','PT','XA',
       'RF','OT','BMD','DXA','PX','IO','ES','SR','RG','XR','OP','ECG');

-- 3. Same-patient PACS lookup of the ORU page: MRN -> patient -> studies by date.
CREATE INDEX IF NOT EXISTS idx_patient_view_id ON etl_patient_view (id);
CREATE INDEX IF NOT EXISTS idx_studies_patient_date ON etl_didb_studies (patient_db_uid, study_date);
