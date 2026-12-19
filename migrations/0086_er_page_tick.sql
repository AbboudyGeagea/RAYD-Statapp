-- 0086_er_page_tick.sql — the ER Dashboard gets a page tick of its own (customer, 2026-12-19).
--
-- Until now /er and /er/data refused the tec role only: every other signed-in account read them,
-- and nothing could be unticked per account. The page key is 'er' (db.ALL_FEATURE_KEYS).
-- Every current account that opened it keeps it: a tick for each one but admin (who opens every
-- page) and tec (who never had it). Untick it in User Management for who should not see it.
INSERT INTO user_page_permissions (user_id, page_key, is_enabled)
SELECT u.id, 'er', TRUE FROM users u
 WHERE u.role NOT IN ('admin', 'tec')
ON CONFLICT (user_id, page_key) DO NOTHING;
