-- Migration 0199: close the accounts every installation is born with (security, 17 Dec 2026).
--
-- init-db/schema.sql loads six accounts (admin, viewer, role, roles, administrator and one with no
-- name) with passwords whose hashes are in the repository, so they are the same on every site and
-- can be worked out off-line. "administrator" is an Administrator.
--
-- Disabled: those five other than admin, only while the password is still the seeded one AND nobody
-- ever signed in with it. An account somebody uses has another password or a last_login, and is
-- left alone. User Management can enable one again.
-- admin: the first sign-in on a new installation goes through it, so it stays, and must choose its
-- own password at the next sign-in if it still has the seeded one.
-- Hashes of the hashes, so this file repeats no password hash. A site's own database keeps a
-- password-less copy of users: nothing matches there.

UPDATE users
   SET status = 'disabled'
 WHERE last_login IS NULL
   AND (username, md5(password_hash)) IN (
        ('viewer',        'bcd3dc9836630860d4491dfdb3d7a35d'),
        ('role',          '4127b2c02261b76dc17c6029e35f5906'),
        ('roles',         'cf0baa62ba6b940d4094754c372f0ecb'),
        ('administrator', 'f125cbe98a6199e0d6bca9f2cf8739b7'),
        ('',              'd41d8cd98f00b204e9800998ecf8427e'));

UPDATE users
   SET must_change_password = TRUE
 WHERE username = 'admin' AND md5(password_hash) = 'b5c76bba6b13d9b8f50baecd0a48badb';
