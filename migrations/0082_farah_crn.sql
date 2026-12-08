-- Migration 0082: critical results (CRN) from the PACS (Farah)
--
-- Farah's radiologists flag critical results in Carestream Vue PACS ("CRN Status" and
-- "CRN Last Updated" in the worklist). The PACS keeps them on the study:
-- MEDISTORE.DIDB_STUDIES.CRITICAL_RESULTS_STATUS and CRITICAL_RESULTS_UPDATE_DATE.
-- Values seen at Farah (8 Dec 2026): 1CREATED, 2INPROGRESS; NULL = no CRN. No CRN had
-- ever gone further (LAUMC's PACS also shows 3DELIVERED).
--
-- Copied by the studies import (ETL_JOBS/etl_didb_studies.py), and refreshed every night
-- for every flagged study whatever its age (run_crn_refresh): a CRN can change long after
-- the import's 10-day window. Read by the Critical Results page (routes/crn.py).

ALTER TABLE etl_didb_studies ADD COLUMN IF NOT EXISTS critical_results_status      VARCHAR(64);
ALTER TABLE etl_didb_studies ADD COLUMN IF NOT EXISTS critical_results_update_date TIMESTAMP;

CREATE INDEX IF NOT EXISTS idx_studies_crn
    ON etl_didb_studies (critical_results_update_date)
    WHERE critical_results_status IS NOT NULL;
