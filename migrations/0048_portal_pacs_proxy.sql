-- Migration 0048: open a PACS viewer that only accepts a login in its URL,
-- without that login ever reaching the patient's browser.
--
-- Some PACS viewers open a study only from
--   https://<pacs>/Portal?user_name=<account>&password=<secret>&accession_number=<acc>
-- and cannot check a signed link. RAYD now relays the viewer on its own port
-- (nginx, 8443): the patient gets a one-time ticket, then a viewer session
-- cookie, and nginx sends the login URL to the PACS from the server
-- (routes/portal_bp.py, nginx/conf.d/default.conf).

INSERT INTO portal_config (config_key, config_value, description) VALUES
    ('pacs_url_template',     '', 'PACS viewer login URL with {username} {password} {accession}, optional {mrn}; sent by the server only'),
    ('pacs_username',         '', 'PACS viewer account used by the portal'),
    ('pacs_password',         '', 'PACS viewer account password (stored encrypted)'),
    ('pacs_proxy_public_url', '', 'Address patients reach the viewer on; blank = the portal host on port 8443')
ON CONFLICT (config_key) DO NOTHING;

-- One row per viewer opening: a one-time ticket (short-lived, from the portal
-- page) that becomes a viewer session (the cookie checked on every viewer
-- request). Only SHA-256 hashes of both tokens are stored.
CREATE TABLE IF NOT EXISTS portal_viewer_sessions (
    id                 SERIAL PRIMARY KEY,
    portal_user_id     INTEGER NOT NULL REFERENCES patient_portal_users(id) ON DELETE CASCADE,
    accession_number   VARCHAR(100) NOT NULL,
    mrn                VARCHAR(50),
    ticket_hash        CHAR(64) UNIQUE,
    ticket_expires_at  TIMESTAMP NOT NULL,
    session_hash       CHAR(64) UNIQUE,
    session_expires_at TIMESTAMP,
    created_at         TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_portal_viewer_sessions_user ON portal_viewer_sessions (portal_user_id);
