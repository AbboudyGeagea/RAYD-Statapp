-- Migration 0049: RAYD now finishes the PACS viewer login itself (utils/pacs_login.py)
-- and gives the browser only the opened PACS session. The PACS can move the login
-- to another address (http -> https): the viewer session keeps where it ended.

ALTER TABLE portal_viewer_sessions ADD COLUMN IF NOT EXISTS pacs_origin TEXT;
