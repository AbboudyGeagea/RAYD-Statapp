-- Migration 0050: some PACS viewers want the account in the viewer page's link on
-- every request, not only at login. RAYD now fetches that one page itself
-- (routes/portal_bp.py viewer_page) and removes the account from it: the viewer
-- session keeps the page's address, without the account.

ALTER TABLE portal_viewer_sessions ADD COLUMN IF NOT EXISTS pacs_location TEXT;
