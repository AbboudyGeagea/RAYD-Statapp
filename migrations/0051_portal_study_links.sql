-- Migration 0051: patients open their images from a personal link instead of
-- typing a username and password.
--
-- portal_links: one row per link sent. A link opens one study until it expires;
-- only the SHA-256 hash of its token is stored, so a link cannot be read back.
-- patient_access 'password' brings the username/password page back.

CREATE TABLE IF NOT EXISTS portal_links (
    id               SERIAL PRIMARY KEY,
    portal_user_id   INTEGER NOT NULL REFERENCES patient_portal_users(id) ON DELETE CASCADE,
    accession_number VARCHAR(100) NOT NULL,
    token_hash       CHAR(64) NOT NULL UNIQUE,
    expires_at       TIMESTAMP NOT NULL,
    sent_at          TIMESTAMP,
    opened_at        TIMESTAMP,
    created_at       TIMESTAMP DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_portal_links_study ON portal_links (portal_user_id, accession_number);

INSERT INTO portal_config (config_key, config_value, description) VALUES
    ('patient_access',   'link', 'link = personal link, no login; password = username and password page'),
    ('portal_link_days', '30',   'Days a patient link stays valid')
ON CONFLICT (config_key) DO NOTHING;

-- Only where the message is still the one migration 0046 installed.
UPDATE portal_config
SET config_value = 'Hello, this is your personal link to your radiology images from {hospital_name}. Please do not share it: {link}',
    updated_at = NOW()
WHERE config_key = 'whatsapp_message_template'
  AND config_value = 'Hello, your radiology exam at {hospital_name} is registered. View your images at {portal_url} with username {username} and password {password}.';

-- The PACS's own login page, met while RAYD logs in: patients never get it.
ALTER TABLE portal_viewer_sessions ADD COLUMN IF NOT EXISTS pacs_login_paths TEXT;
