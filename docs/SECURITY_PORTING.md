# Security controls: what LAUMC has, and how to put it on the other branches

Done on LAUMC on 17–18 Dec 2026, in two commits:

| Commit | What |
|--------|------|
| `25ca434e` | live sessions only, page gates on data routes, CSP, ProxyFix, audit of refusals and failed sign-ins, permission groups, saved reports, DB Manager drivers, seeded accounts (migration 0199), data files out of `static/`, packages |
| `5de4de6a` | 7-day sign-ins, Super Report and Capacity Ladder as page ticks (migration 0200), SECRET_KEY rotation script |

To read this from another branch's worktree: `git show LAUMC:docs/SECURITY_PORTING.md`.
To read the code: `git show 25ca434e -- <file>` and `git show 5de4de6a -- <file>`.

**Port by hand, one branch at a time, only when asked.** Never merge or cherry-pick LAUMC into
another branch: they diverge on purpose (roles, sites, migrations numbering, HL7 standalone). Each
section below says what to check on the target branch first.

## Status per branch

| Branch | Done | Open |
|--------|------|------|
| LAUMC | all of the sections below (1–15) | key rotation not yet run on the server |
| CHN | 1–5, 7–15 on 19 Dec (`79296ef0`, `bd2f8b53`; migrations 0084–0086); 6 n/a (no sites) | not deployed; key rotation not run; viewer/viewer2 open Mapping and Report AI whatever their ticks (CHN's role rule, kept) |
| main, HL7, Bekaa, Mazloum, Farah, PortalSA | nothing | everything; all ship the same SECRET_KEY in install.sh (checked 17 Dec) |

Update this table on LAUMC when a branch is done.

## Before starting on a branch

1. `grep -n FIXED_SECRET_KEY install.sh`: the shared key is there on every branch checked.
2. Does it have `active_sessions`, and does login write `session['sid']`? (section 1)
3. How does it check access? LAUMC: `utils/roles.py` (`can`, `user_has_page`, `can_manage`). Older
   branches compare role names (`admin`, `viewer`...): use what the branch has, don't port the roles
   system with it.
4. Its last migration number: LAUMC's 0199/0200 are NOT the numbers to use there.
5. Its test suite: does it have `tests/conftest.py` with a real Postgres? The tests below rely on it.

---

## 1. A signed-in request needs a session RAYD opened

**Why.** The Flask cookie is only signed. With the shared SECRET_KEY anyone can write a cookie naming
any account. On LAUMC, `check_auth` compared the cookie's `sid` with `active_sessions` only when there
was one, so a forged cookie without `sid` opened User Management as Super user (proven on a copy).

**LAUMC.** `utils/sessions.py` `session_is_live(user_id, sid)`: true only when `sid` is a row of
`active_sessions` for that same user. `app.py` `check_auth`: when it returns false, `logout_user()`,
`session.clear()`, redirect to the login page.

**Port.** Find the branch's before_request auth check. Ensure every login path writes an
`active_sessions` row and `session['sid']` (look for other logins: patient portal, personal links,
master admin key, SSO). A login path that doesn't write one locks its users out after this change.
PortalSA's personal links: check how they sign in before applying.

**Test.** `test_only_a_session_rayd_opened_for_this_account_is_live` (tests/test_security_controls.py),
and by hand: a cookie forged with the known key without `sid` gets a 302 to /login.

## 2. A sign-in lasts 7 days (operator, 18 Dec)

**Why.** Flask's default is 31 days and the cookie renews with every request, so someone working daily
never signed in again.

**LAUMC.** `utils/sessions.py`: `LIFETIME = timedelta(days=7)`; `session_is_live` refuses (and deletes)
a row whose `login_time` is older (UTC); `purge_expired()` called from `_open_session()` in
`routes/auth_controller.py`, which also writes `login_time=utc_now()`. `app.py`:
`PERMANENT_SESSION_LIFETIME = LIFETIME`. Side effect: the licence's `max_sessions` count stops counting
abandoned browsers.

**Port.** Needs section 1. Check the branch's Postgres time zone if `login_time` relies on the
column default (LAUMC sets it from Python in UTC).

**Test.** `test_a_sign_in_lasts_seven_days_used_or_not`.

## 3. Content-Security-Policy and ProxyFix

**LAUMC.** `app.py`: `_CDNS` (jsdelivr, cdnjs, unpkg, code.jquery.com) and `CONTENT_SECURITY_POLICY`
(scripts from RAYD and those CDNs, `connect-src` / `form-action` RAYD only, `object-src 'none'`,
`frame-ancestors 'none'`; `'unsafe-inline'` and `'unsafe-eval'` kept for inline scripts, Tailwind and
Alpine) set in `add_security_headers`. `ProxyFix(..., x_for=1, x_proto=1, x_host=0, x_prefix=0)`: nginx
passes Host / Prefix as the browser sent them.

**Port.** List the branch's CDN hosts first:
`grep -rhoE '(src|href)="https?://[^/"]+' templates | sort -u`. Any host not in `_CDNS` gets added or
its pages break. Then open every page in a browser and check the console for CSP violations (on LAUMC:
37 pages in headless Edge, none). Pages that send data elsewhere (a portal posting to another domain,
an iframe of the PACS viewer, Vue Motion on PortalSA) need their host in `connect-src`, `frame-src` or
`form-action`: check before applying.

**Test.** `test_the_policy_allows_every_script_and_stylesheet_the_templates_load`,
`test_data_goes_back_to_rayd_only`.

## 4. A page permission gates the whole blueprint

**Why.** Only the sidebar link was hidden; the data addresses answered any signed-in account
(/oru/data and the NLP results, Referring Intel, the HL7 field map).

**LAUMC.** A `before_request` on the blueprint: signed in and without the page → 403.
`routes/oru_analytics.py` ('oru'), `routes/referring_intel.py` ('referring_intel'),
`routes/super_report.py` ('super_report'), `routes/capacity_ladder.py` ('capacity_ladder');
`routes/hl7_orders.py`: the field map needs 'hl7_orders'.

**Port.** For each page key the branch has, find its blueprint and add the gate. Check that no other
page calls its addresses (`grep -rn '/its-url' static templates`); if one does, that address goes in
the exceptions with its own check.

**Test: the access sweep, the most useful piece to port.** `tests/test_access_sweep.py` calls every
route of the app twice, signed out and as a User with a site and nothing ticked; whatever answers is
listed in `OPEN_TO_ANY_ACCOUNT` with its reason, or the test fails. `tests/conftest.py` must register
every blueprint `create_app()` registers (LAUMC added 15). Expect the first run on a branch to list
routes that need a decision.

## 5. Super Report and Capacity Ladder: a page tick each (operator, 18 Dec)

**LAUMC.** `utils/roles.PAGES` gains `super_report` and `capacity_ladder`; the gates above; dashboard:
the Super Report tab and card and the Capacity Ladder card show only with the tick
(`templates/viewer_dashboard.html`; `toggleTab` made null-safe with `?.`); icons in
`templates/user_management.html` `PERM_ICONS`. Migration 0200 ticks both for every User on every site
they hold, `ON CONFLICT DO NOTHING`, so nobody loses them on the day.

**Port.** Same decision applies unless the operator says otherwise for that site. The migration uses
LAUMC's `user_sites` and per-site permissions: on a branch without sites, insert per user only.
Admin roles see every page already (LAUMC: `all_pages`); check the branch's equivalent.

**Test.** `test_the_super_report_and_the_ladder_need_their_tick`,
`test_every_user_keeps_them_on_the_day_they_become_ticks`.

## 6. Accounts named by number: only the ones you manage

**LAUMC.** `routes/groups_route.py`: `_managed_user(uid)` goes through `can_manage`; the user list
through `manageable_users`. Before, an Administrator of one site could change any account by its id.

**Port.** Only where the branch has more than one administrator scope (sites). Look for every route
taking `<int:uid>` / `user_id` in the admin blueprints.

**Test.** `test_an_administrator_cannot_change_another_sites_account`.

## 7. A saved report runs only while its owner may still open it

**LAUMC.** `routes/saved_reports.py` `run_saved_report`: the owner's own report also goes through the
base report's access check (access may have been taken away since it was saved).

## 8. DB Manager installs only the drivers it offers

**LAUMC.** `routes/db_manager.py` `install_driver`: the name must be one of
`ETL_JOBS.schema_discovery.DRIVER_REGISTRY` pip names. Before, any name or pip option
(`--index-url=...`, `git+https://...`) was installed and run inside the app.

**Test.** `test_only_the_offered_drivers_can_be_installed` (pip must never start).

## 9. Audit log: refusals and failed sign-ins

**LAUMC.** `utils/audit.py` `log_denied(response)`, called in `add_security_headers`: one
'access_denied' row per account, method and path per 10 minutes, on its own connection (the refused
request's transaction is untouched). `routes/auth_controller.py`: 'login_failed' for a wrong password
and for a disabled account; an unknown name is written as `{'account': 'unknown'}`, never what was
typed (people type their password in the name box).

**Test.** `test_a_refusal_is_written_once`, `test_a_failed_sign_in_is_written_without_what_was_typed`.

## 10. The accounts every installation is born with

**Why.** `init-db/schema.sql` seeds admin, viewer, role, roles, administrator and one with no name,
with password hashes that are in the repository: the same on every site, crackable off-line.

**LAUMC.** Migration 0199: disables the five others than admin while `last_login IS NULL` and the hash
is still the seeded one (compared as `md5(password_hash)`, so the file repeats no hash); admin gets
`must_change_password` if its hash is still the seeded one.

**Port.** The seeded accounts and hashes may differ per branch: compute them from that branch's
`init-db/schema.sql` (`md5` of each hash) and check which accounts the site really uses before
disabling. After deploy, check:
`sudo docker exec <db> psql -U etl_user -d etl_db -c "SELECT username, role, status, last_login::date, must_change_password FROM users ORDER BY id"`.
LAUMC result (18 Dec): admin active, the five others disabled.

**Test.** `test_the_seeded_accounts_are_closed`, `test_an_account_somebody_uses_is_left_alone`.

## 11. No data files where they are served without signing in

**LAUMC.** Removed `static/didb_studies.csv` (real studies; `static/` is served to anyone) and
untracked `instance/etl_reports.db`. Both stay in git history (see "Not done").

**Port.** `git ls-files static | grep -iE '\.(csv|xlsx?|json|sql|db|gz|tgz|zip|log|txt)$'` on each branch.

**Test.** `test_static_holds_no_data_files`.

## 12. Packages

**LAUMC.** Flask 3.1.3, Werkzeug 3.1.9, python-dotenv 1.2.2, gunicorn 23.0.0, requests 2.34.2,
cryptography 50.0.0 (`requirements.txt`; `tests/requirements.txt` Flask aligned). After: `pip-audit`
lists only scikit-learn 1.4.2 (PYSEC-2024-110, fixed in 1.5.0), left because the NLP / clustering
models were fitted with it.

**Port.** Run `pip-audit -r requirements.txt` on the branch, apply the same versions, run the whole
suite. Check a password stored before still decrypts (`utils.crypto.decrypt`) after the cryptography
upgrade (it did on LAUMC).

## 13. A SECRET_KEY of each server's own

**Why.** install.sh writes the same `FIXED_SECRET_KEY` on every site, and the passwords RAYD keeps are
encrypted with it (`utils/crypto.py`: Fernet from sha256 of the key). Anyone with the repository can
decrypt the PACS password, which install.sh also ships encrypted.

**LAUMC.** `scripts/rotate_secret_key.sh check | apply | rollback <stamp>` and
`scripts/rekey_secrets.py`. apply: refuses while the ETL runs; backs up .env and the encrypted tables
to `backups/` (root only); stops the app; re-encrypts in every database (main + `POSTGRES_DB_SJH`),
each value read back before commit; only then writes the new key in .env and starts the app; checks
every value reads with it. Order matters: `app.py` at startup encrypts every `db_params` password it
cannot read, so the app started on a new key first would encrypt the PACS password twice.

**Port.** `rekey_secrets.TARGETS` lists what is encrypted on LAUMC: `db_params.password`, `settings`
values that are Fernet tokens (smtp password, OAuth secret, CRN gateway key, CRN SMS password),
`crn_recipients.token_enc`. On each branch first run
`grep -rn "encrypt(" --include=*.py .` and add every table/column found (Mazloum's CRN is its own
build; HL7 has no PACS connection; PortalSA may encrypt link tokens). A value left out becomes
unreadable after the key change. Database names, compose service (`rayd-app`), container names
(`rayd_service`, `rayd_db`) and the ETL lock id differ per branch: check `docker-compose.yml` and
`ETL_JOBS/etl_runner.py`. The shell script also compares the key with the sha256 of install.sh's key.

**Also on each branch.** install.sh should stop writing a fixed key for new installations
(`openssl rand -hex 32`, as it does for MASTER_ADMIN_KEY) and should not carry an encrypted PACS
password; not done on LAUMC either.

**Server steps** (each site, after its update):
```bash
sudo bash /opt/rayd/scripts/rotate_secret_key.sh check
sudo bash /opt/rayd/scripts/rotate_secret_key.sh apply      # quiet hour, about a minute down
```
Then the hospital's DBA changes the PACS account's password on Oracle, and a CHT types it in DB Manager.

**Test.** tests/test_rekey_secrets.py.

## 14. Every POST form carries its CSRF token (fix, 18 Dec)

**Why.** `_header.html` adds the token to the forms present when the page loads. Pages without it
(`profile_password.html`, `register.html`, `config_page.html`) and a piece loaded later
(`_mapping_proc_partial.html`, the procedure map upload) posted none: refused, sent to /login. Once
migration 0199 forced admin to change its password, sign-in looped on /profile/password.

**LAUMC.** `<input type="hidden" name="csrf_token" value="{{ csrf_token() }}">` in those four forms.

**Port with section 10, never after it**: forcing a password change on a branch whose password page
has no token locks the account out. Check with the loop in the test below on that branch's templates.

**Test.** `test_a_forced_password_change_goes_through_with_csrf_on`,
`test_a_page_without_the_header_script_puts_the_token_in_its_forms`.

## 15. Every address of a numbered report needs the report (LAUMC, 14 Dec)

**Why.** `/viewer/<id>` checked that the report was granted, but the same data at `/report/<id>/...`
did not: an account without the report read it by URL. Not in the two commits above (it came with
`0ac1ba87`), so easy to miss: CHN had the hole.

**LAUMC.** `routes/report_registry.py`: `register_report()` adds a `before_request` to the report's
blueprint (signed out → sign-in page; without the report → 403), once per blueprint.
`open_endpoints` lists the addresses another page calls; each of those checks its own rule.

**Port.** The branch's rule for `/viewer/<id>` is the rule (CHN: admin, or an enabled
`report_access_control` row). List each report blueprint's routes and grep `static` and
`templates` for them: an address another page calls goes in `open_endpoints` with its own check
(CHN: `/patients/conflicts`, used by the Super Report: report 23 or the Super Report tick).

**Test.** The access sweep (section 4) with an account that has no report; one test that an
assigned report opens by URL and another does not.

---

## Not done anywhere (open)

- Secrets in git history: old .env files, a TLS private key, `static/didb_studies.csv`. Removing them
  means rewriting history on every branch and every clone; rotating the secrets matters more.
- install.sh fixed SECRET_KEY, DB password and encrypted PACS password (section 13, "Also").
- About 70 routes return `str(e)` to the browser (rule: `logger.exception`, a plain sentence out).
- CDN scripts without a fixed version or `integrity=` (SRI).
- scikit-learn 1.4.2 advisory (section 12).
- No server backups (operator's decision, December).
- `/ai/alerts` is open to every signed-in account (department totals); kept on the sweep's list.
- HL7 port whitelist: `sudo iptables -L RAYD-HL7 -n` on each server (LAUMC result not received).
- Five tests that compare the runner's clock with hospital time fail at some hours
  (test_brayn_console, test_brayn_shadow, test_department_board); they fail before these changes too.
