# LAUMC — Support handover plan

Started 2026-12-02. Day-to-day support of RAYD at LAUMC moves from CHT to Intermedic's staff.
This file is the plan and its status; the guide the staff will use is `LAUMC_SUPPORT_GUIDE.md`
(index written, sections filled by phase D). Keep the **Status** column current.

## Why

The quick assessment (2 Dec) found the server can run, but not be supported by someone else:

1. **No routine backup.** The only `pg_dump` is in `scripts/sjh_move.sh`. `update.sh` resets the code
   (`git reset --hard`) and migrates with no backup and no way back.
2. **No document for support staff.** `README.md` is empty, `setup.md` 14 lines; `docs/` holds
   development notes and IT requests; `CLAUDE.md` is for developers.
3. **No alert.** A failed nightly import, HL7 stopping, a full disk or an expired certificate is
   found when a user complains.
4. **`/readiness` checks only the database and the NLP worker.**
5. **The counting rules live in code** (SR out, site by `study_site_sql`, HIS duplicates, former
   staff, gateways, station clock): most "RAYD ≠ PACS" questions come from them.
6. **Who may do what is not decided**: role of the staff, who runs updates, who holds `SECRET_KEY`
   (it encrypts the PACS password) and the licence.

Already there and reused: `/health` + `/readiness` (`routes/health_bp.py`), logs per area with
rotation (`utils/logger.py`), the ETL Control Room and `etl_job_log`, Administration > Resource
Monitor (`routes/resource_monitor.py`), `user_audit_log` (logins and user changes only, migrations
0020/0021), the Email Server page, `restart: always` on every container.

## Decisions needed before or during the work

| # | Decision | Who | Needed by | Status |
|---|----------|-----|-----------|--------|
| A1 | Role for Intermedic's staff: CHT, Administrator, or a new "support" capability (A2) | operator | 9 Dec | Open |
| S3 | Where backups are copied off the server (NAS, share, path, credentials) | Intermedic IT | 4 Dec | Open |
| S5 | Custodian of the secrets (`SECRET_KEY`, `.env`, PACS/RIS account, M365 app, licence, server logins) | operator | 4 Dec | Open |
| V4 | Alert recipients; hours without HL7 before alerting, per message type (ORU, ORM) | operator | 9 Dec | Open |
| A3 | Who at Intermedic runs `update.sh` | operator | 18 Dec | Open |
| D5 | CHT contacts, support hours, response time per severity | operator | 16 Dec | Open |

## Work breakdown

Estimates in working days (build + test). Each task is done when its **Done when** is true.

### Phase S — Safety (first: nothing else is safe without it)

| # | Task | Est. | Done when | Status |
|---|------|------|-----------|--------|
| S1 | `scripts/backup.sh`: nightly cron, `pg_dump -Fc` of every site database (`etl_db`, `etl_db_sjh`), `.env` and certificates; 14 days kept; each dump read back (`pg_restore -l`); a line in a log the health check reads | 0.5 | a dump of both databases exists and lists; old ones purged; cron line installed by `install.sh` / `update.sh` | To do |
| S2 | `scripts/restore.sh`: one database or all, refuses on production without a confirmation word; restore drill on the laptop stack | 0.5 | a backup restored on the local stack and the app opens on it with the same counts | To do |
| S3 | Off-server copy of the nightly backup | 0.25 | the copy is on the destination and its size checked | Waiting S3 decision |
| S4 | `update.sh`: backup before migrating, records the running commit, `update.sh --rollback` (code back; database restored only if the update applied migrations) | 0.5 | update then rollback run on the local stack, app back on the earlier commit | To do |
| S5 | Secrets register (locations and holders, never values) → guide section 55 | 0.1 | handed to the custodian | Waiting S5 decision |

### Phase V — Visibility

| # | Task | Est. | Done when | Status |
|---|------|------|-----------|--------|
| V1 | `utils/system_health.py`: one list of checks — containers, last ETL per phase, last HL7 per type, NLP backlog, disk, database sizes, certificate days left, scheduler jobs + next run, last backup, licence expiry. Per site database where it applies (rule 10) | 0.5 | tests for each check (green / amber / red) | To do |
| V2 | `scripts/healthcheck.sh` and a wider `/readiness`, both from V1 | 0.25 | one command prints green/red per line | To do |
| V3 | Administration > System status page beside Resource Monitor (settings capability), (i) on every tile (`chart-explanations.js`) | 1 | page shows V1 on the test data; red explained in plain words | To do |
| V4 | Alert emails through the one mail server (`worklist_email.send_mail`): ETL failed, no HL7 for N hours, disk > 85 %, certificate < 30 days, backup missing; one daily "all OK" | 1 | each alert raised once in tests, no repeat until fixed | Waiting V4 decision |
| V5 | Version (commit, date) in the footer and on the status page | 0.1 | visible on every page | To do |
| V6 | `scripts/support_bundle.sh`: `docker ps`, last log lines per container, `etl_job_log` tail, applied migrations, version, disk; **no patient data** (no names, MRNs, accession numbers) | 0.5 | archive produced and checked for patient identifiers | To do |
| V7 | Audit of settings, mapping and BRAYN changes into `user_audit_log` (new categories), shown on a page | 1 | a setting change, a device change and the BRAYN switch each leave a row | To do |

### Phase A — Access

| # | Task | Est. | Done when | Status |
|---|------|------|-----------|--------|
| A1 | Role for the staff | meeting | decided | Waiting operator |
| A2 | Only if neither role fits: a `support` capability in `utils/roles.py` (status, logs, users; no mapping, no BRAYN) | 0.5 | `tests/test_roles_access.py` passes with it | Depends on A1 |
| A3 | Read-only deploy key on the server; named person for `update.sh` | 0.1 | `git fetch` works with the key | Waiting operator |

### Phase D — The support guide (`LAUMC_SUPPORT_GUIDE.md`)

| # | Parts | Est. | Needs | Status |
|---|-------|------|-------|--------|
| D1 | 1–3: getting started, routine, running the server | 1.5 | S and V done | To do |
| D2 | 4: troubleshooting (13 entries) | 1.5 | V done | To do |
| D3 | 5: why numbers differ from PACS | 1 | — | To do |
| D4 | 6: administration | 1 | V7 for section 50 | To do |
| D5 | 7 + appendices: boundaries, escalation, command sheet, glossary | 0.5 | D5 decision | To do |

### Phase H — Handover

| # | Task | Est. | Done when | Status |
|---|------|------|-----------|--------|
| H1 | Walkthrough with Intermedic's staff (guide, status page, scripts) | 0.5 | session held | To do |
| H2 | They run a restore drill and an update + rollback themselves, on a test copy | 0.5 | both done by them, unassisted | To do |
| H3 | Shadow period: they take tickets, CHT reviews each one; guide corrected from what they hit | 2 weeks | two weeks with no ticket CHT had to take over | To do |

**Total**: about 13.5 working days of build, then the 2-week shadow period.

## Calendar (proposed, to confirm)

| When | Work |
|------|------|
| Thu 3 – Fri 4 Dec | S1–S5 |
| Mon 7 – Fri 11 Dec | V1–V7; A1 decided |
| Mon 14 – Fri 18 Dec | D1–D5 (Report AI verdict ~18 Dec) |
| Mon 21 – Wed 23 Dec | H1, H2 |
| Mon 4 – Fri 15 Jan | H3 shadow period |

## Rules for this work

- Scripts never write RAYD's tables, never touch PACS/RIS Oracle (ETL only), never copy patient
  names outside the hl7_* tables (support bundle included).
- A new table (e.g. for alerts' state) comes by migration and runs on every site database; a
  scheduled check that people read runs per site with `site_db.run_per_site()`.
- Every new tile, table and page gets its (i) in plain hospital words.
