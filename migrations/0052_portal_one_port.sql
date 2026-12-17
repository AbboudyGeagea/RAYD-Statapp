-- Migration 0052: patients reach everything on one port (443) and one name.
--
-- The viewer had its own port (8443) and the patient was carried there with a
-- one-time ticket. nginx now tells patients and staff apart by the address typed
-- (nginx/conf.d/default.conf), so the link opens the viewer session directly.

DELETE FROM portal_viewer_sessions WHERE session_hash IS NULL;

ALTER TABLE portal_viewer_sessions
    DROP COLUMN IF EXISTS ticket_hash,
    DROP COLUMN IF EXISTS ticket_expires_at;

DELETE FROM portal_config WHERE config_key = 'pacs_proxy_public_url';
