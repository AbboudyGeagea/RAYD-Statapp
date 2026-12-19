-- Migration 0084: security controls ported from LAUMC (2026-12-19; LAUMC docs/SECURITY_PORTING.md
-- sections 5 and 10).
--
-- 1. The Super Report and the Capacity Ladder become page ticks (super_report, capacity_ladder).
--    Until now any signed-in account opened them, data addresses included. So that nobody loses
--    them on the day this ships, every account other than admin gets both ticked, which is what
--    it could open yesterday. viewer / viewer2 would keep them anyway (db.ROLE_PAGE_DEFAULTS);
--    tec and secretary accounts would not without these rows. Untick them in User Management
--    afterwards. An existing row is left as it is.

INSERT INTO user_page_permissions (user_id, page_key, is_enabled)
SELECT u.id, k.page_key, TRUE
FROM users u
CROSS JOIN (VALUES ('super_report'), ('capacity_ladder')) AS k(page_key)
WHERE u.role <> 'admin'
ON CONFLICT (user_id, page_key) DO NOTHING;

-- 2. The one account a CHN installation is born with: admin / admin123 (migration 0064). Its hash
--    is in the repository, the same on every site. 0064 already makes it change the password at
--    the first sign-in; this puts the wall back if the flag was cleared while the password is
--    still the built-in one. An admin who chose a password is left alone. Compared as md5 of the
--    hash, so this file repeats no hash. (CHN's schema.sql seeds no other account, unlike LAUMC's.)

UPDATE users
   SET must_change_password = TRUE
 WHERE username = 'admin'
   AND md5(password_hash) = '0ab4ac1d239f5c81292e6e387b9be20c'
   AND must_change_password = FALSE;
