-- Migration 0200: the Super Report and the Capacity Ladder become page ticks (operator, 18 Dec 2026).
--
-- Until now any signed-in account opened them: no page permission existed for either
-- (tests/test_access_sweep.py listed them as open, awaiting this decision). They are now two
-- pages of utils/roles.PAGES, ticked per User and per site in User Management; Super user, CHT
-- and Administrator open every page as before.
--
-- So that nobody loses them on the day this ships, every User gets both ticked on every site the
-- account holds, which is what it could open yesterday. Untick them in User Management afterwards.
-- An existing row (none should exist) is left as it is.
-- A site database keeps no user_sites rows (logins and access live on the main one): nothing there.

INSERT INTO user_page_permissions (user_id, site_id, page_key, is_enabled)
SELECT us.user_id, us.site_id, k.page_key, TRUE
FROM user_sites us
JOIN users u ON u.id = us.user_id AND u.role = 'user'
CROSS JOIN (VALUES ('super_report'), ('capacity_ladder')) AS k(page_key)
ON CONFLICT (user_id, site_id, page_key) DO NOTHING;
