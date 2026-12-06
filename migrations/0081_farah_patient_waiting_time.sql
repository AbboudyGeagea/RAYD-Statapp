-- Migration 0081: patient waiting time (Farah)
--
-- Clock: the order reaches RAYD (HIS ORM^O01) -> the PACS sends an SCN when the
-- study's images arrive. The SCN carries no accession, only patient ID, performed
-- AE title (OBX IMAGES) and Study Instance UID (OBX SUID), so it is matched to
-- the patient's open order by the HL7 listener.
--
--   hl7_orders.scheduled_ae        OBR-19 of the HIS order (e.g. PFELITION)
--   hl7_orders.in_progress_at      first message with ORC-5 = IP (patient in department)
--   hl7_orders.images_at           first SCN for the patient's study (wait clock stops)
--   hl7_orders.performed_ae        AE title the images came from (SCN OBX IMAGES)
--   hl7_orders.study_instance_uid  SCN OBX SUID

ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS scheduled_ae       VARCHAR(64);
ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS in_progress_at     TIMESTAMP;
ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS images_at          TIMESTAMP;
ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS performed_ae       VARCHAR(64);
ALTER TABLE hl7_orders ADD COLUMN IF NOT EXISTS study_instance_uid VARCHAR(128);

CREATE INDEX IF NOT EXISTS idx_hl7_orders_patient_open
    ON hl7_orders (patient_id, received_at DESC) WHERE images_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_hl7_orders_images_at
    ON hl7_orders (images_at) WHERE images_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_hl7_orders_accession
    ON hl7_orders (accession_number);

CREATE TABLE IF NOT EXISTS hl7_scn_studies (
    id                  SERIAL PRIMARY KEY,
    accession_number    VARCHAR(100) UNIQUE,
    patient_id          VARCHAR(100),
    patient_name        TEXT,
    procedure_code      VARCHAR(100),
    procedure_text      TEXT,
    modality            VARCHAR(20),
    original_storing_ae VARCHAR(100),
    patient_class       VARCHAR(50),
    study_datetime      TIMESTAMP,
    order_status        VARCHAR(20) DEFAULT 'CM',
    received_at         TIMESTAMP DEFAULT NOW()
);

-- One row per study (SUID); repeated SCNs for the same study only bump last_seen_at.
ALTER TABLE hl7_scn_studies ADD COLUMN IF NOT EXISTS study_instance_uid VARCHAR(128);
ALTER TABLE hl7_scn_studies ADD COLUMN IF NOT EXISTS matched_order_id   INTEGER;
ALTER TABLE hl7_scn_studies ADD COLUMN IF NOT EXISTS last_seen_at       TIMESTAMP;
ALTER TABLE hl7_scn_studies ADD COLUMN IF NOT EXISTS message_count      INTEGER DEFAULT 1;

CREATE UNIQUE INDEX IF NOT EXISTS uq_scn_study_uid ON hl7_scn_studies (study_instance_uid);
CREATE INDEX IF NOT EXISTS idx_scn_patient ON hl7_scn_studies (patient_id);
