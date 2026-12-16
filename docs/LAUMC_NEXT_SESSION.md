# LAUMC — To do

Updated 2026-12-16. This file holds only what is still open. What was built is in the commit
messages, and the July version of this file (history, punch list round 2) is in git history.
Companion docs: `LAUMC_SCOPE.md` (features), `LAUMC_RIS_TABLES.md` (RIS map),
`LAUMC_OPEN_QUESTIONS.md` (vendor questions), `LAUMC_DATA_REQUEST.md` (discovery record).

---

## Where we stopped (2026-12-16) — START HERE in a new session

The operator works in short rounds: answer first, one clear recommendation, exact copy-paste
commands for the server, and **ask before deciding anything open**. Memory files hold the working
rules. The 7 Dec table below is kept for its details; **this table replaces its statuses.**

**Code:** branch LAUMC, everything pushed. Last code commits: Reports 36 and 41 in one page
(`dbd92145`, migration 0196), then Reports 37 and 38 on one card, Report 40 in Clinical KPIs, and the
journey's final report (0197), then SJH's late notes and signatures (0198), then the filters of
Reports 27, 35, 36 and 40 (no migration).
**Production:** runs `dbd92145` (operator, 16 Dec: both databases on 0196, health all OK, disk 51 %).
The commits after it wait: `cd /opt/rayd && sudo bash update.sh LAUMC`. (Without a migration or an
NLP change: `cd /opt/rayd && git pull && sudo docker compose build rayd-app && sudo docker compose up
-d rayd-app`; the code is copied into the image: `git pull` alone changes nothing.)

### Next, in this order

| # | What | State |
|---|------|-------|
| 1 | Deploy (migrations 0197, 0198), look at Clinical KPIs (8 cards) and at a journey of the day | Operator |
| 2 | Critical notes, November: **RH matches PACS** (3 notes on 1 study). SJH's one (type 114002, 3 Nov) was missing: notes, PACS signatures and RIS reports that arrived after a study moved to SJH's database were looked up on RH only, and lost or left there | Fixed, waits for the deploy + one 05:00 import, which reads 2026's critical notes and flags again once (0198). **Then check:** SJH's copy holds 1 note for November: `sudo docker exec rayd_db psql -U etl_user -d etl_db_sjh -c "SELECT attributes, COUNT(*) FROM etl_sticky_notes WHERE (critical_found OR critical_reported) AND date_created >= '2026-11-01' AND date_created < '2026-12-01' GROUP BY 1"`; and that PACS signatures older than November reached SJH (Reports 36 and 41 there may rise; how many were left on RH was not measured) |
| 3 | Grant Report 41 to its users | RH: can be done now. SJH: after 2. Per user and per site. On the users page: "Reporting Turnaround: By Exam (patient lists)" |

### Open questions to the operator (kept open 16 Dec, ask again)

| Question | Why |
|----------|-----|
| **Six of the 10 HIS orders missing on the RIS belong to one visit on 19 Nov: a test patient?** | If so, add it to BRAYN's placeholder list and it leaves every report |

### Filters added (operator, 16 Dec), to look at after the deploy

- **Report 27.** On the shared panel now. RIS tab: Modality, RIS Room (the two facts both systems hold,
  so RIS against PACS stays like for like: no class or department). HIS tab: Room, HIS location,
  Patient class; "RIS orders, no HIS order" stays the whole hospital's and says so. Downloads follow.
- **Report 35.** Technician, RIS Room, Patient class, Patient location next to Modality. Overlaps are
  still worked out against every exam; a technician is still compared with the whole team.
- **Report 36.** Radiologists and Residents tabs: a name filter on top and a new table, one row per
  person; nothing reloads. The department figures do not change with the names.
- **Report 40.** The filters are there before Generate; the note is gone.
- Found on the way: the dropdowns' values were never kept (stored under the wrong name), so every page
  and every picked room read them again. Kept five minutes now.
- Priority on Report 40 offers only "Not recorded" in the October sample: the RIS steps carry no
  priority key. Check on production before removing it.

### Measured on production, 16 Dec

- **ER.** SJH's Report 38 works: 496 in November, 723 on 1-15 December, all from the HIS order. RH
  went from 619-711 a month to 750 in November and 717 in half of December, of which 308 carry the
  PACS location ER: the HIS feed (from 18 Nov 11:32) finds about twice as many. Months before have no
  other source, so they stay undercounted, their missing ER exams count as IN / OUT on Reports 36 and
  41, and an ER trend jumps in November. No note on the reports says so yet.
- **Reports signed (2B).** "(not approved)" 154 -> 18 in November. Closed.
- **Forecast (35), next day's volume.** Total error 9.2 % at RH (weekdays 8.3 %, Sundays 23.7 %, always
  low), 9.8 % at SJH (weekdays 7.9 %, Saturdays 19.1 %). Good on weekdays, low at weekends.
- **Critical rate.** RH 34.7 % (31.3 % without Pleural Effusion), SJH 29.8 % (28.1 %). The largest
  critical finding is **Fracture** (33,301 at RH; 14,972 at SJH), not Pleural Effusion; Cyst, Nodule,
  Hernia, Osteoporosis and others are ticked critical too. The radiologists' list to shorten.
- **Report 27's HIS tab.** 5,900 orders, 95.8 % on the RIS, 10 not there: 6 of one visit on 19 Nov (a
  test patient?), 4 miscellaneous / pacemaker without a RIS room. "Cancelled on the RIS" 14 against
  18: 4 cancelled orders also have an exam-done time; the page says so now.
- **Last composed.** rep_study_last_composed_ts is the approval to within 2 minutes for 98.8 % of approved studies
  (October sample), but the resident's wet read until the approval. Fixed in the journey. Report 38
  and "Critical findings" read it as the final report too: only exams not approved yet are affected
  (18 in November); left as is.

### Done and checked on production (15 Dec)

- The night's import: all 40 jobs SUCCESS; the three one-time catch-ups ran (`ris_pps_catchup_done`,
  `critical_notes_classified`, `critical_flags_filled`). SITE_ROUTE_SJH's "no site, kept on RH" is a
  standing count, not an error.
- Roles (item "Roles" of 7 Dec): the PACS groups + overrides agree with the signatures of all 35
  people who signed in 2026 (17 residents, none approves; 18 radiologists, all approve). The swap was
  Report 25's patient journey reading the RIS roles; fixed in `999c215e`. Left as is: a resident whose
  RIS key is not a reading role (one signs with a receptionist key) still reads by that RIS role in
  the journey's care team; the preliminary report's line is right.
- Report 41's "Resident" column is whoever signed Signed 1, so a radiologist who did it shows there.

### To check on production

| # | What |
|---|------|
| 3C | Report Composer: radiologists by name |
| ORU | Radiologists do "Check the Findings" (50 a finding), critical findings first |

### Waiting on the operator

| # | Question |
|---|----------|
| JIT | Postgres compiles big queries (4.4 s on Report 41, off there only). Off server-wide, measure other reports first, or leave it. No report is slow for now (16 Dec) |
| ORU | Which findings the radiologists untick (Manage Keywords) |
| CT tie-out | Report 22 CT October: the two Excel files; BAY85CT stays CT? |
| 44 | PDF per report: SJH logo, the curehealthtech line, which reports after the Super Report |
| D3 | Read `docs/LAUMC_SUPPORT_GUIDE_PART5.md` |

Closed 16 Dec: 3A (Composer good for now), 5B (dark filter values), 4B, 38-SJH, 2B, speed, old backups
(/opt/rayd/backups is gone: no copy of the database on the server).

### Waiting on others, or parked

17 R2I (595 missing CMs, ORC-9 empty: RIS side); 35 Report AI forecasts (low at weekends, measured above); 20 and 30
CRN go-live and amended reports (on hold); Intermedic support handover (set aside 7 Dec).

### Traps met this week

- `create_app()` in `python -` inside rayd_service starts the scheduler, the ETL and a second HL7
  listener. Put `sys.argv = ["app.py", "-m"]` before it.
- Local data is too small for Postgres to plan in parallel: a fast local bench proved nothing about
  production. Time it there (`sudo docker logs rayd_service --since 10m 2>&1 | grep "Report 41"`).
- Not in git, leave alone: `.claude/settings.local.json`, `scripts/sql/pacs_first_open_finder.sql`
  (the operator's accession in it), two documents, a PACS JSON and `rayd_trends.tgz`.
- The local etl_db holds test rows: audit events with `log_dbid < 0`, about 30 critical notes and two
  studies flagged 'TEST'. Figures there are not real.

---

## Where we stopped (2026-12-07)

### Pending table (7 Dec evening) — kept for its details; current statuses are in the section above

| # | Item | Status / next step |
|---|------|--------------------|
| Deploy | 3 Dec + 7 Dec work, small backups, RIS steps fix, Report 36 RIS procedures, Report 27 HIS tab, Composer radiologist names (migrations 0183, 0184, 0186, 0187, 0188, 0189) | **Waiting for the operator.** `cd /opt/rayd && sudo git fetch -q origin && sudo git checkout origin/LAUMC -- update.sh scripts && sudo bash update.sh LAUMC && sudo bash scripts/healthcheck.sh`. A plain `update.sh` would run the OLD script once, hence the checkout first |
| 38-SJH | Report 38 (ER dashboard): SJH data missing (operator, 11 Dec) | **Measured 11 Dec on production, 2026:** RH 7,085 ER studies, SJH **1**. The ER rule (`report_filters.er_study_sql`: location exactly 'ER', or class containing 'ER' / 'Emergency') does not match how SJH's studies mark the ER; the location list also holds 'ER-', which the rule misses. Report 36 leaves ER out with the same rule, so SJH's ER studies are counted in SJH's Report 36 too. **Operator's counts, 11 Dec (2026, etl_db_sjh):** SJH's PACS writes no location: DEF on 41,559 of 41,808 studies, ER 2; class only I / O / S. RH: ER location on 7,085. So SJH's ER cannot come from the PACS study: candidates the RIS visit (`std_visits.patient_class_key` via `etl_orders.visit_dbid`, lookup never mapped) and the HIS order (`hl7_orders.patient_class` / `patient_location`, PV1, by HIS order number); both are moved to SJH's database by the site route. **Calibration, 11 Dec:** the RIS visit has no ER class (2017 outpatient, ER included; 2265 inpatient; 2461 day case). The HIS order location does: RH EM 979 studies (PACS said ER for 404) + ER 16; SJH EM-J 1,029 + ER-J 15. **Operator's decision:** ER = PACS ER, or a HIS order from EM, ER or ED (with -J), for both hospitals. **Built 11 Dec, waiting deploy** (migration 0190: Report 25's template gives study_db_uid). Expected after deploy: SJH's Report 38 shows its ER for the months the HIS covers (none before: no source has it); RH's ER count rises by the EM orders PACS did not mark, and those studies leave RH's Report 36 |
| Speed | Every slow report, the Super Report's way (operator, 11 Dec: Super Report a year vs a year 127 s → 25.5 s after deploy) | Per report: measure first (time log per part); read the filtered studies once into a temp table every query reads (`super_report._studies_once`); run independent parts at once (`_collect_periods`); old vs new on 300k synthetic studies, figures identical, before committing. **Waiting:** which reports feel slowest; the Super Report's own log line (`sudo docker logs rayd_service --since 10m 2>&1 \| grep "super report"`) for the rest of its 25.5 s |
| 2B | Report 36 vs RIS, reports signed per radiologist | Explained (procedures vs studies; abdomen + pelvis). 7 Dec November rerun (before deploy): same as the morning, section D empty (same radiologist on both sides), E 120 of 160 unlinked procedures share the report. **After deploy + the 05:00 import** (no manual run: `app.py -m` is the full import, and a `create_app()` in `python -c` would start a second scheduler and HL7 listener): `cd /opt/rayd && sudo git show origin/LAUMC:scripts/sql/report36_vs_ris_signed.sql \| sudo docker exec -i rayd_db psql -U etl_user -d etl_db`; section A's "(not approved)" (154) should drop to about the RIS's own count, `settings.ris_pps_catchup_done` set |
| 1 | CRN: flagged studies, resident's first open, FOUND / REPORTED notes, 30-min compliance | Operator running `scripts/sql/critical_results_simple_oracle.sql` for 2026 (one query, Ctrl+Enter). **Waiting:** row count, `first_open_resident` filled or not, errors. Then **yes/no on a Report 37 "Critical results" view** (ETL copies a yes/no per note, text stays in PACS: changes the rule "note text is never read", ask first) |
| Backups | Removed (operator, 11 Dec: "backing up a db of 80gb on the same server is not a smart move, delete the backup process") | scripts/backup.sh, restore.sh, update.sh's pre-update dump and `--rollback --with-database`, the 02:00 cron line (the next update removes /etc/cron.d/rayd-backup) and the backup checks are gone. **On the server:** the dumps in /opt/rayd/backups are the operator's to delete (`sudo du -sh /opt/rayd/backups` first). A backup, if wanted, is the hospital's: off this server |
| 2A, 2C, 2D | Report 36 name, saved filters, ER moved to Report 38 | Built, waiting deploy |
| 3A | Report Composer too complicated | Guide in Docs + Exams note built. **Waiting:** which screen hurts most, before any redesign |
| 3C | Composer "List of reports" shows the radiologist as a number (63586) | Fixed 7 Dec, waiting deploy (migration 0189): the RIS report gives the approver's RIS resource key, the live ORU an email; rpt.reports, rpt.findings and rpt.crn now read the name from the RIS staff list (a leaver reads 'Former staff'). A saved report filtered on a radiologist ID must be re-picked by name |
| Roles | Some radiologists appear as residents and some residents as radiologists (operator, 7 Dec) | **Noted, not looked at yet.** Waiting: which report or screen, and two or three names each way. The role comes from utils/pacs_roles.py: an override (Mapping > Reader Roles, table pacs_user_role_override, 0123) wins, else the PACS group (std_pacs_user_groups: residents beats radiologists; mammography = radiologist); never the RIS role (over-granted). Known cause: PACS keeps residents in its 'radiologists' group for reading rights. First step: check those names on Mapping > Reader Roles and set the override; if the group itself is wrong, it is a PACS-side fix |
| 3B | Composer CT count ≠ Report 22 | Explained (RIS procedures by appointment date vs PACS studies by study date); confirm with the operator's own example after deploy |
| 4A, 4C | Report 27 name; cancellations HIS vs RIS card | Built, waiting deploy |
| 4B | MRN / visit / accession in Report 27's HIS tab | Checked on production (PID-3 = PACS MRN 99.3 %, PV1-19 83 %, no HIS accession); accession column removed, visit from any message (9c557357), waiting deploy |
| 5A, 5B | RIS Room filter; dark filter values | Built, waiting deploy; **look at 5B on screen** after deploy |
| D3 | Support guide Part 5 (why numbers differ) | Written, `docs/LAUMC_SUPPORT_GUIDE_PART5.md`; operator to read |
| Support | Intermedic handover: guide D1, D2, D4, D5; decisions A1, S3, S5, V4, A3; P2–P4, P6, P8; phase H | **Set aside by the operator (7 Dec)**; plan unchanged in "Support handover to Intermedic" below |
| CT tie-out | Report 22 CT October: 4 studies, 7 exams to name; BAY85CT stays CT? | Waiting the operator (two Excel files after deploy); `scripts/sql/report22_ct_october_check.sql` |
| Users tab | "Users tab filters not working" | Work in tests; waiting: which page, which filter, what happens |
| 44 | PDF per report | Layout agreed; waiting: larger / coloured SJH logo, the curehealthtech line, which reports after the Super Report |
| 17 | R2I: 595 missing CMs, ORC-9 empty | Waiting on the RIS side |
| 35 | Report AI forecasts | Verdict ~18 Dec |
| 20, 30 | CRN go-live; amended reports | Parked; on hold |

### Details (7 Dec evening)

**7 Dec evening, last commit 9c557357 (full suite 1,604 passed). Nothing deployed since 3 Dec.**
The next deploy brings migrations 0183, 0184, 0186, 0187, 0188 and: the RIS steps re-read fix
(ETL_JOBS/etl_ris_pps.py: last 30 days nightly, once back to 2026-07-01, RH + SJH databases),
Report 36's "RIS procedures" column, Report 27 HIS tab without the HIS accession column, small
backups. After deploy + one night: rerun scripts/sql/report36_vs_ris_signed.sql for November.
Waiting on the operator: (1) the CRN year run of scripts/sql/critical_results_simple_oracle.sql
(row count, first_open_resident filled?) and yes/no on a Report 37 "Critical results" view
(the ETL would copy a yes/no per note; changes the rule "note text is never read", so ask
first); (2) 3A, what hurts in the Composer; (3) read docs/LAUMC_SUPPORT_GUIDE_PART5.md (D3).
Intermedic support work (guide D1/D2/D4/D5, handover) is set aside by the operator for now.

**7 Dec: the operator's list "that we must do today".** Built, tested (full suite 1,597 passed),
waiting for the deploy (brings migration 0187 too, plus everything of 3 Dec):

| # | Ask | Status |
|---|-----|--------|
| 1 A-C | CRN on PACS: flagged studies, first open by a resident, notes with "reported" / "found", 30-min compliance | **Use `scripts/sql/critical_results_simple_oracle.sql`** (7 Dec, operator found the long one too hard): one query, no DEFINE, SQL Developer or DBeaver, Ctrl+Enter, whole year 2026; one row per study: flag, wet-read resident's first open, first open by anyone + who, first FOUND / REPORTED note, within_30 from the resident's open (else anyone's). The hospital's SQL account cannot read the PACS groups (ORA-01031 on MEDILINK.SECM_GROUPS / SECM_USER_IN_GROUP). Query A: the PACS critical flag is unused (1 of 13,963 studies, Nov-Dec). First test (Nov): 2 studies, both NO (35 and 59 min). Waiting: the year's run; yes/no on a Report 37 "Critical results" view (ETL would copy a yes/no per note, text stays in PACS). Older long version: `scripts/sql/critical_results_oracle.sql` |
| 2A | Report 36 card name with radiologist TAT | Done: "Radiologist TAT & Reporting Analytics" (0187, page title) |
| 2B | RIS query vs RAYD, reports signed per radiologist | **Explained and built, waiting deploy (migration 0188).** scripts/sql/report36_vs_ris_signed.sql on production: same radiologist credited for ~99.7 % of studies; the gap is RIS procedures vs PACS studies (Apr-Jul CTHD: 2,243 procedures, 1,499 studies; 680 of the 744 procedures without a study share the report of the one that has it: abdomen + pelvis). Report 36's Radiologists tab now shows 'RIS procedures' next to the studies (utils/sign_tat.py). November's 154 'not approved' RIS procedures: a RAYD bug, fixed (waiting deploy). Since 2026-07-30 ETL_JOBS/etl_ris_pps.py read only steps above MAX(pps_key), so a step was copied once, before its report existed, and its report_key / status / end time never came (29 % of November's CTHD steps vs 2.5 % of Apr-Jul). Now every night also re-reads steps started in the last 30 days (update only, never insert: the site route's SJH steps stay moved); the first night after deploy reaches back to 2026-07-01 once (settings ris_pps_catchup_done). The same update goes to SJH's database for the steps the site route moved there. Audit 7 Dec: no other copy has this bug (site PPS read in full nightly; visits copied once but read by no report; events and person references are one-time rows; orders and RIS reports re-read changes). After deploy rerun scripts/sql/report36_vs_ris_signed.sql for November: section A's '(not approved)' should drop to the RIS's own count |
| 2C | Save filter option on Report 36 | Done: the shared "Saved presets" (as Report 22) under its panel |
| 2D | ER studies out of Report 36, into the ER card | Done: every tab of Report 36 (and its workload tab's Report 25 data) leaves out exactly what Report 38 counts (`report_filters.er_study_sql`: location ER or class ER / Emergency); Report 38 already has TAT by radiologist; a line on Report 36 links to it. "Waiting to be read" (RIS snapshot) is unchanged |
| 3A | Report Composer too complicated | Guide in plain words in the app: Docs > Report Composer (start tiles, the sentence, views, saving, why numbers differ). Easier approach: **ask the operator what exactly hurts** before redesigning again |
| 3B | Composer numbers not equal (CT last month) | Cause: the Exams (RIS) tile counts procedures (one per exam, cancelled included, by appointment date); Report 22 counts PACS studies by study date. Sample data, October CT: 573 RIS exams (29 cancelled, 544 with a study) vs 401 PACS studies (several procedures in one scan). The Composer now says so under the sentence on the Exams tile; Studies (PACS) gives Report 22's way. Confirm on production with the operator's own example |
| 4A | Report 27 renamed HIS VS RIS VS PACS | Done (0187, page title) |
| 4B | HIS orders not on the RIS: MRN, accession, visit number | **Checked on production 7 Dec** (scripts/sql/his_fields_check.sql, 30 days, 11,367 HIS messages): PID-3 always filled and = the PACS MRN (FALLBACK_PID) for 3,329 of 3,354 exams; PV1-19 visit filled in 83 % (10 digits); the HIS sends NO accession (0 of 11,367: the RIS gives it). So the 'HIS accession' column is gone, the visit comes from any message of the order (a cancellation may lack it), and the (i) says to search the RIS by MRN or HIS order number. Waiting deploy |
| 4C | "What became of the HIS orders": difference at cancellation only | Done: new card "Cancellations: HIS vs RIS": cancelled on both / on the HIS only (still open, done anyway, never on the RIS) / on the RIS only; Excel column "Cancelled" |
| 5A | Left panels: AE title → RIS Room Name | Done: the dropdown is "RIS Room", one entry per room (the RIS's room name); a room picked counts all its AE titles; old addresses with an AE title still work. Every report on the shared panel and Report 22 |
| 5B | White background on the values | Done: chosen values and the open list styled dark (light on the light theme). Look at it after the deploy |

**Backups made small (7 Dec, after the operator's sizes):** nightly / before an update / before a
restore = everything but the rows of the two per-image PACS copies (74 of 84 GB); Sunday 02:00 =
complete, 1 kept; small ones 7 days. Expected: a few GB per small backup, ~10–20 GB for the complete
one (to confirm with `sudo bash /opt/rayd/scripts/backup.sh list` after the first run). A restore
from a small one gives those two tables empty: reports unchanged, refilled for new studies.

Also fixed: System Status's "import steps failed / stuck" compared with the database clock instead
of hospital time (would have shifted by 2 h on the UTC server).

## Where we stopped (2026-12-03)

**3 Dec, afternoon.** Also built: Administration > **System Status** (V1 checks, V3 page, V4 alert emails, V7 who changed what, migration 0186), logs kept 5 weeks, README, the read-only Oracle account request (P1). See "Phase P" in the support section for what is left before the documents.

**3 Dec.** Support quick wins built and tested, waiting for the deploy: `scripts/backup.sh` (S1),
`scripts/restore.sh` (S2), `update.sh` backup-before-migrations + `--rollback` (S4),
`scripts/healthcheck.sh` (V2), version in the footer and `/health` (V5), `scripts/support_bundle.sh`
(V6); shared helpers `scripts/rayd_common.sh`; `backups/` and `logs/` now kept out of the Docker
image. **Deploy**: a plain `update.sh LAUMC` would run the OLD update.sh this once (bash keeps
reading the file it started), so fetch the new update.sh and scripts first; it then backs up both
databases itself (0183/0184 are pending), deploys, installs the 02:00 cron line; then check:
`cd /opt/rayd && sudo git fetch -q origin && sudo git checkout origin/LAUMC -- update.sh scripts && sudo bash update.sh LAUMC && sudo bash scripts/healthcheck.sh`.
The backup takes a while on production (size of etl_db; the SJH move measured ~1/3 compressed).

**2 Dec.** Support of the app moves to Intermedic's staff (operator). Plan, decisions needed and
status, and the support guide's index: **section "Support handover to Intermedic" below the pending
table** (phases S safety → V visibility → A access → D guide → H handover, ~13.5 days + 2 weeks
shadowing; S first: there is no routine backup and `update.sh` has no rollback). Next: S1–S5, once the operator
confirms the calendar; decisions A1, S3, S5, V4 are open. The 26 Nov items below are unchanged.

**26 Nov evening.** Read the pending table (search "Pending table (26 Nov)") first; it ends every
reply. Deadline Sun 30 Nov. Everything below is pushed (last commit 23ff42b8, origin/LAUMC).
- **Production runs up to 0c82a3e2 at least**, plus whatever the operator deployed on 25–26 Nov (the
  header logo was seen live). **The next deploy brings** migrations 0183 and 0184 and all of 26 Nov:
  `cd /opt/rayd && sudo bash update.sh LAUMC && git log --oneline -1`.
- **Built 26 Nov, waiting for the deploy and the operator's look:**
  - 42 + 43 (the Super Report): the analysis by rules (`utils/super_report_analysis.py`, d685d9a7),
    blocks chosen / ordered for me, for everyone and per preset (`utils/super_report_blocks.py`,
    2b69a28b, 0183), scheduled emails (`utils/super_report_email.py`, 2b678d1f, 0184). Steps A–D in
    "42 + 43, the build" below the item 43 entry. The old narrative's sr_* thresholds are gone.
  - Report 22: saved presets like the Super Report's (`routes/report_presets.py`, macro
    `report_presets(n)`, a9d64657; any report on the shared panel can take it: ask which next) and
    per-chart Excel of the rows behind the numbers (`/report/22/rows`, 23ff42b8).
  - Report 39 per hospital (b7786f18), the hospital's logo per site in the header (11cf038d,
    `utils/site_branding.py`), both closed by the operator with the other unnumbered items.
- **Open, waiting on the operator:**
  - Report 22 CT October tie-out: all explained but 4 studies (RAYD 888 vs PACS 884) and 7 exams
    (1,241 vs 1,190 + 44); download both Excel files after the deploy to name them; BAY85CT (CT-guided
    procedures on the PET-CT room's CT) stays CT? Script: scripts/sql/report22_ct_october_check.sql.
  - "Users tab filters not working": Administration > Users' search and role filter work in tests;
    asked which page, which filter, what happens.
  - 44 PDF per report: layout agreed (sample in `D:\Intermedic\Statistics app\PDF_layout_item44\`);
    asked for a larger / coloured SJH logo, the curehealthtech line, which reports after the Super Report.
  - 17 (R2I: 595 missing CMs, ORC-9 empty), 35 (Report AI, verdict ~18 Dec). Parked 20, on hold 30.
- **Tests**: run in the local runner with `-e TZ=Asia/Beirut` (without it 3 Live board tests fail);
  full suite 1,506 passed on 26 Nov.
- No code is open.

**21 Nov evening.** The operator approved the Report Composer and the after-hours report, set SJH's
mail server, and reports the SJH move finished: **validate it** (13-V in the table). Built: the
Super Report's **Patient Schedule Lead Time** card (operator: "add patient lead time to super
report"): Report 40's `build()` on the page's period: tiles (appointments, median lead time,
booked the same day, booked 7+ days ahead, cancelled, scheduled more than once) with the change
against the comparison period (red when waits or cancellations grow), how far ahead the exams were
booked, a table by modality, a "Patient Lead Time" section in the Executive Summary and a line in
its Period Comparison; only the Modality filter applies (the others are the PACS study's); a link
to Report 40 for whoever may open it. Tests in `tests/test_super_report.py`. Item 14's rest is
listed in the table.

**The Report Composer as a sentence (operator, 21 Nov: "sorry to tell you this, but report composer
is still not user friendly"; what bothered: the pivot words and not knowing where to start; who
uses it: "all, even myself i was facing hard time to understand it"; chose the sentence builder).**
Replaces the pivot builder below (same definitions, engine, emails, CSV, drill-down). The page:
- a **start screen**: "What do you want to know?", one tile per dataset in plain words (Exams on
  the RIS, Studies in PACS, Radiology reports, Critical result notifications, Findings in reports,
  Series in PACS, PACS storage), each with one-click questions (exams per room last month, exams
  after hours by modality, studies per modality month by month, report turnaround by radiologist
  …), then the saved reports (shared first, searchable);
- the **report as a sentence**, each blue word clicked to change it: Show [number of exams]
  [+ another number] / for each [Room] and [Month] [+ add] / during [last month], [after hours
  only] using the [Scheduled for] date / where [Patient type is Emergency] [+ add a condition].
  A list reads "List every [study] with columns [...]". Days and times: one click for weekdays,
  weekends, **after hours (the customer's windows)**, day hours, or your own windows;
- the **answer right below**, live; Table / Bars / Stacked bars / Line / Pie / Heatmap / List of …;
  "Put [X] across the top" on a table with 2+ groupings; click any number for the rows behind it;
- title bar: name, Saved / Unsaved, **Save** (asks name, purpose, Only me / Everyone, folder the
  first time), **Download**, **More (…)**: save a copy, name and sharing, earlier versions,
  scheduled emails, the SQL (drawer), delete.
`api/list` also returns the description (cards). Tests: the page and script tests in
`test_worklists.py` (no Rows / Values / drag words; the after-hours windows compile), the schedule
entry in `test_worklist_email.py`. Checked in headless Edge on the local stack (start, a tile
question, every picker, a dataset switch, views, across, save → back → reopen → delete, light
theme). **Next:** deploy, the operator tries it.

**Before that (20 Nov): the Report Composer revamp** (operator, 20 Nov: "a huge task before this migration").
**Spec points 1–4 built 20 Nov evening** (operator's spec: "1- UI unification with the rest of the
app, 2- make the SQL tab inaccessible easily, add a click for it, 3- all the filters (modality,
room, radiologist ...) need better visualisation, 4- remove the existing templates, keep one only";
"let's start with these and we will continue from there"):
1. the reports' frame: the left panel (`.rfp`, `filter_panel_head()`): Report (dropdown of the
   library, New / Duplicate / Delete), What to count, the dataset's date as the Date range (quick
   chips, From – to, Previous / next N), Filters, Generate, Download CSV; the main area: the name and
   description edited in place, Personal / Shared, folder, History, status; cards "Filters applied",
   "Show as", Rows / Run time tiles, Result; (i) on each (`rc-*` in chart-explanations.js);
2. the SQL leaves the page: the SQL button opens a drawer (built from the filters, read-only;
   written by hand for the settings capability; SQL reference);
3. each dataset's usual filters always shown (catalog `DATASETS[..]['pinned']`: studies = modality,
   room, device, signing radiologist, technologist, patient type, report stage), as Select2
   dropdowns whose values carry their row count in the last year, most frequent first
   (`engine.options` counts; `q` finds a value past the 300 shown); every other field under
   "Add filter" (grouped as the old tabs, searchable); what is applied as removable tags;
4. migration **0181**: 13 of the 14 examples deleted, "Studies per modality, by month" kept
   (production had none in a schedule, operator's query of 20 Nov).
Page script moved to `static/js/report_composer.js`. The definition format, the engine, the
sandbox, permissions, versions and schedules are unchanged. **Next:** the operator looks at it on
the server after the deploy and gives the next points.

**The pivot builder (replaced the same day by the sentence above; operator, 21 Nov: "report composer layout is still not very practical, i am
looking for something more flexible"; chose the pivot builder and all four of: more than 2
groupings, more chart types, live result, work in the result table).** The page is now: a field
list on the left (report, what to count, search, Measures or List columns, then the fields by
group; drag one, or click it for a menu), a builder card (Show as: Table, List, Bar, Stacked,
Line, Pie, Heatmap; Filters as chips, the date and the usual filters always there, each opening
its editor in a popover; Rows up to 4 groupings, a date chip with its period; Columns one split;
Values the measures; a list's Columns and sort), Live switch + Generate, and the result: a pivot
table with subtotals per first grouping and totals, sort on a header click, move or take out a
column from its header, click a number (or a bar, slice, cell) for the rows behind it
(`/worklists/api/drill`). Engine: `output.rows` a list (a string still reads), `output.chart`,
`compile_definition(drill=...)`; the email attachment gives each row grouping its own column.
Checked in headless Edge on the local stack (drag and drop, live, drill, heatmap, list sort, light
theme). Not deployed.

**Days and times in every date filter (operator, 20 Nov late: "specific day of the week, and from
time → to time"),** for a customer's after-hours report the operator wants built in the Report
Composer rather than as a Clinical KPI report: Monday–Friday 19:00 → 07:00, Saturday 13:00 →
Sunday 07:00, Sunday 07:00 → Monday 07:00. A date criterion now holds `windows`: [{days (ISO 1 =
Mon), from, to}], any number up to 10; a row matches any window; no times = whole days; a window
whose end is not later than its start runs to the next morning (start in, end out);
`engine._windows_sql`. study_at in Studies / Series leaves a study without a PACS time out of a
window with times (catalog `time_known`: hour IS NULL, else it sits at 00:00); Storage takes days
only (`day_only`). The customer's three windows are a test (week of 16 Nov 2026, edges at 07:00 /
19:00). **Still open:** what the customer counts in those windows (studies? RIS exams performed?
reports signed?) and by what, then save it as a shared report; whether production's studies carry
a PACS time (the local sample has none):
```bash
sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT COUNT(*) AS studies, COUNT(hour) AS with_pacs_time FROM rpt.studies WHERE study_date >= DATE '2026-10-01' AND study_date < DATE '2026-11-01';" -c "SELECT COUNT(*) AS ris_exams, COUNT(started_at) AS with_scan_start, COUNT(exam_done_at) AS with_exam_done FROM rpt.exams WHERE scheduled_at >= DATE '2026-10-01' AND scheduled_at < DATE '2026-11-01';"
```

Report Composer before the revamp: `/report-composer`, `routes/worklists.py` (489 lines),
`utils/worklist_engine.py` (compiler), `utils/worklist_catalog.py` (fields; tests fail on an
undocumented view column), `utils/worklist_email.py` (scheduled .xlsx mails),
`templates/worklists.html` (~1,000 lines, one template); reads only the 7 `rpt.*` views of
migration 0136 (exams, studies, series, reports, findings, storage, crn) as the `rpt_<db>` role;
saved tree, versions, CSV, hand SQL / sharing / schedules for the settings capability; tests
`test_worklists.py`, `test_worklist_email.py`, `test_report_composer_name.py` (Philips' earlier
name must appear nowhere). See CLAUDE.md's `worklists.py` entry.

**Production.** The 20 Nov afternoon `update.sh` (the run that hung on locks, then came up once the
orphaned SJH copy sessions were terminated) should have brought everything up to 5d52a4f3: BRAYN
0175–0178, floor plan data dropped 0179, Super Report review + 0180, Report AI review, Report 27
peak hours. **Waiting for the next deploy:** c116e9b0 + 2d9a96e2 (the start gives up on a table
lock after 10–15 s; update.sh's health check is capped and names what blocks), a3bd60b9 (SJH copy
fixes; update.sh refuses while a move runs). Confirm with
`cd /opt/rayd && git log --oneline -1 && sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT name FROM schema_migrations ORDER BY name DESC LIMIT 4;"`
(expect 0180 on top).

**Item 14, 23 Nov (operator: "let's continue a,b,c and d"; Report 25: remove the 4 copies only).**
Built from the PACS audit trail copy (utils/tat_bands.py, tests/test_tat_bands.py, migration 0182
index on kind and day):
- **a. Report 36, tab "Time bands"**: wet read (residents) and approval (radiologists), each study
  once for its first event, timed from RIS exam done or PACS arrival, per person / modality /
  patient type (six "Show by" choices), median, 90th percentile and the share and count in each
  band. Bands change on screen at once; "Save for everyone" (settings capability) stores
  settings tat_bands_wetread / tat_bands_approve; defaults 3, 5, 12, 24 h and 6, 24, 48 h. CSV.
- **b. Report 32, "Reports per Radiologist per Day"**: approved reports per radiologist, or wet
  reads per resident, per day (weeks past 62 days), all modalities or one; Report 32's Modality /
  Patient Class filters; CSV of every person, day and modality.
- **c. Report 25**: the "TAT: PACS vs RIS" tab, "TAT per Patient Class" (with its target strip,
  also on Report 32), "Avg TAT by Modality" and "TAT Distribution" removed, each with a note
  linking to Report 36's tab; its two queries are gone. The device and radiologist charts stay.
- **d. Check against PACS (needs the VPN)**: pick a working day, put it in both RAYD commands and in
  `scripts/sql/item14_validate_oracle.sql` (DEFINE day). Command 1, approvals and wet reads per
  login on that day, both hospitals (add them up; the PACS audit names no hospital):
  ```bash
  Q="WITH f AS (SELECT DISTINCT ON (kind, study_instance_uid) kind, study_instance_uid, user_name, event_at FROM etl_pacs_audit_events WHERE kind IN ('approve', 'wetread') ORDER BY kind, study_instance_uid, event_at, log_dbid) SELECT kind, user_name AS login, COUNT(*) AS studies FROM f WHERE event_at >= DATE '2026-11-17' AND event_at < DATE '2026-11-18' GROUP BY 1, 2 ORDER BY 1, 3 DESC, 2;"; for d in etl_db etl_db_sjh; do echo "== $d"; sudo docker exec rayd_db psql -U etl_user -d $d -c "$Q"; done
  ```
  Command 2, ten approved RH studies of that day with RAYD's times, and the lines to paste into
  steps 2 and 3 of the Oracle file:
  ```bash
  sudo docker exec rayd_db psql -U etl_user -d etl_db -c "CREATE TEMP TABLE pick AS WITH f AS (SELECT DISTINCT ON (kind, study_instance_uid) kind, study_instance_uid, user_name, event_at FROM etl_pacs_audit_events WHERE kind IN ('approve', 'wetread') ORDER BY kind, study_instance_uid, event_at, log_dbid), appr AS (SELECT * FROM f WHERE kind = 'approve' AND event_at >= DATE '2026-11-17' AND event_at < DATE '2026-11-18' ORDER BY random() LIMIT 10) SELECT s.accession_number, to_char(a.event_at, 'YYYY-MM-DD HH24:MI:SS') AS approved_at, a.user_name AS approved_by, to_char(w.event_at, 'YYYY-MM-DD HH24:MI:SS') AS wet_read_at, w.user_name AS wet_read_by, (SELECT to_char(MIN(x.exam_done_at), 'YYYY-MM-DD HH24:MI:SS') FROM etl_orders o JOIN std_worklist_exam_done x ON x.site_worklist_key = o.order_dbid WHERE o.study_db_uid = s.study_db_uid) AS ris_exam_done, (SELECT string_agg(o.order_dbid::text, ',') FROM etl_orders o WHERE o.study_db_uid = s.study_db_uid) AS ris_worklist_keys FROM appr a JOIN etl_didb_studies s ON BTRIM(s.study_instance_uid) = a.study_instance_uid LEFT JOIN f w ON w.kind = 'wetread' AND w.study_instance_uid = a.study_instance_uid;" -c "SELECT * FROM pick ORDER BY 1;" -c "SELECT string_agg(quote_literal(accession_number), ', ') AS for_oracle_step_2, string_agg(ris_worklist_keys, ',') AS for_oracle_step_3 FROM pick;"
  ```
  Pass: the same count per login (a few more in PACS for studies RAYD keeps out: structured
  reports, cardiology), and the ten studies' first wet read, first approval and RIS exam done the
  same to the second, same login.

**Item 42, the Super Report's weekly analysis by rules, no AI (operator, 24 Nov: "let's schedule
it", after asking how hard it is without AI).** On 24 Nov the operator's Super Report export for
16–22 Nov (vs 9–15 Nov) was analysed by hand in a session (Claude) to see what a weekly analysis
should say; RAYD's own narrative (`_generate_narrative`, routes/super_report.py) missed most of
it. The export file has since been removed from the repo folder; export the week again when
building (`/viewer/super-report?start=…&end=…` while signed in; it holds staff names, never commit
it). To build, in code only (nothing leaves the server):
- **full tables for both periods**: the comparison period gets the same sections (lead time,
  resident wet reads, CRN; today `include_rollups=False` leaves them out) and the top-N lists
  (TAT by modality LIMIT 5, top modalities 5, referrers 10) carry every row, so a change is read,
  not guessed (on the export, CR's turnaround last week could only be put "under 30 h");
- **every figure against the comparison period** in real counts and %, graded from 10 % up and
  down, never "normal", with **what drives it**: the change per modality, device, referrer and
  radiologist, largest share first (the export: X-ray 162 of the 207 extra studies; three
  referrers 175 of them; weekdays +23 %, weekend −11 %);
- **one check per problem the export showed**: reports whose last author is a resident (205 of
  1,304 that week, 1 the week before: the week's TAT and per-radiologist counts are not final,
  say so; Report 36 separates wet read from approval); no emergency patient class on PACS studies
  (O, I, S only, so `pc_emergency` never matches and the ER TAT and `er_delayed` read 0: use
  Report 38's ER rule, `_ER_WHERE` in routes/report_38.py, patient_location 'ER'); a demo device
  (USDemoPhilips) as the "quietest device"; a device over 100 % of its opening hours (AMX2 115 %:
  works outside its hours, or its hours in RAYD are too short); cancelled appointments without a
  patient class (66 of ~67); the CRN count covers both hospitals (not site-scoped); images and
  storage down while studies rise = the mix moved to X-ray, not an alert;
- **the text**: a three-line summary, then Volume, Reporting, Devices, Critical results,
  Scheduling, and "To check this week"; plain words, dates dd/mm/yyyy, (i) on each new block.
  Replaces `_generate_narrative` rather than extending it (it measures against fixed targets);
- tests in tests/test_super_report.py on a fixed two-week sample.
Estimate 5–8 working days; after the 30 Nov list unless the manager wants it sooner. AI on top
later stays an option (the hospital's approval first: staff names would leave the server): send
RAYD's computed findings, not the 75 KB export, about $0.30–0.50 a week on Opus 5.5.
**No code, operator now:** the storage alert fires every week ("16.0 GB/day elevated, review
archiving policy") because `sr_storage_gb_day_warn` defaults to 2 GB a day and RH stores ~16:
```bash
sudo docker exec rayd_db psql -U etl_user -d etl_db -c "INSERT INTO settings (key, value) VALUES ('sr_storage_gb_day_warn', '25') ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;"
```

**Item 43, the Super Report: choose its blocks, and send it by email (operator, 25 Nov).** The
customer asked whether they can remove and add charts on the Super Report; the operator chose
step 1 (remove and reorder) now, plus emailing the report on a schedule "like the custom reports"
(Report Composer's scheduled emails). To build:
- **Choose and order the blocks**: a Customize button lists the page's 17 blocks (Daily Briefing,
  Conflict Patients, Executive Summary, KPI tiles, Sites side by side, Volume, Storage, Referrers,
  Orders, TAT, CRN, Utilization, Lead time, Demographics, Clinical insights, Reports per
  radiologist, Wet reads per resident) to tick and drag. A hidden block skips its queries (the
  slow ones: lead time, utilization, wet reads, the radiologist tables) and stays out of the PDF;
  the Executive Summary speaks of the visible blocks only. Saved per user (a small table on the
  main database, `site_db.MAIN_TABLES`, rule 10; migration) and in each saved preset
  (`saved_reports.filter_json` is already JSON, no migration); "Save for everyone" with the
  settings capability, as Report 36's time bands.
- **Emailed like Report Composer's schedules**: daily / weekly / monthly at a set time, recipients
  within `smtp_allowed_domains`, through the one mail server (Administration > Email Server),
  reusing `utils/worklist_email.py` (`send_mail`, `clean_recipients`, `next_run`) and its run log
  pattern; settings capability. A schedule names a saved preset (its filters and blocks) and a
  relative period (yesterday, last 7 days, last month; comparison period automatic). The mail:
  the Executive Summary (item 42's analysis once built) and the KPI figures in the body, an .xlsx
  with one sheet per visible block, a link to the page with the same dates. Runs per site
  database (`site_db.run_per_site`, like "Report Composer emails" in app.py). Check first that
  `_collect_data` needs nothing from the request outside one (filters from the preset, not
  `request.args`). Not planned: charts as pictures or a PDF identical to the page (needs a browser
  on the server); ask whether the customer needs it.
- **Later, not scheduled: adding blocks.** Ask the customer what they would add first. Estimates
  given 25 Nov: blocks RAYD already has (Report 36 time bands, Report 38 ER, Report 27 HIS vs RIS)
  2–3 days for the catalogue plus 0.5–1 day per block; pinning a saved Report Composer report as
  a block 3–5 days.
Estimate 5–7 working days (blocks 2–3, email 3–4); after the 30 Nov list, together with item 42,
blocks first so the weekly analysis follows the visible blocks from the start.

**42 + 43, the build (started 26 Nov; operator: "let's work on 42,43 together. same code").**
One base, four steps, each tested and pushed before the next:
- **A. Base**: `utils/super_report_blocks.py`, the page's blocks (key, label, the data sections
  each needs); `_collect_data(..., sections=)` computes only what the visible blocks need; the
  comparison period gets the same sections as the current one, and the lists are full (TAT by
  every modality, 30 referrers), so the analysis compares instead of guessing; a count of
  reports whose last author is a resident (PACS "residents" group, `utils/pacs_roles`).
- **B. Item 42**: `utils/super_report_analysis.py` replaces `_generate_narrative` (same section
  format, so the page's typewriter and the Clinical Insights card keep working): "In three
  lines", Volume, Reporting, Devices, Critical results, Scheduling, Storage, "To act on this
  week"; changes in counts and %, from 10 % up or down, a base under 10 as a count difference,
  what drives each change; the data checks of the 16–22 Nov export. Covers the visible blocks.
- **C. Item 43, blocks**: data-block keys on the page's cards, a Customize list (tick, order),
  saved for me / for everyone (settings capability) in `super_report_layouts` on the main
  database (MAIN_TABLES), and in each preset's filter_json; the page sends `blocks=`.
- **D. Item 43, emails**: `super_report_email_schedules` / `_runs` in every database (an SJH
  schedule sends SJH's data), `utils/super_report_email.py` run per site like Report Composer's
  emails: a saved preset or the page's filters, the blocks ticked, a relative period
  (yesterday, last 7 days, last week Mon–Sun, last month); HTML body (summary, KPIs, sections)
  + .xlsx, one sheet per block; `worklist_email.send_mail` gains an HTML part and other
  attachment types; settings capability; recipients within smtp_allowed_domains.

**Item 44, a well-formatted PDF for each report (operator, 25 Nov: "we need a well formatted PDF
for each report, we will discuss the layout for it").** Today about 15 pages have a PDF button
(Reports 22, 23, 25, 27, 32, 34, 35, 36, 38, the Super Report, Report AI, the ORU page, referring
intel, the financial dashboard), each taking a picture of the page in the browser (html2canvas +
jsPDF): the PDF is an image (text not selectable, blurry when zoomed), page breaks cut charts and
tables, and nothing can produce it on the server, so item 43's scheduled email has no PDF.
**Layout agreed 25 Nov** on a sample (operator: "I LOVE IT!!!!"): the Super Report for 16–22 Nov,
3 pages, in `D:\Intermedic\Statistics app\PDF_layout_item44\` (`Super_Report_sample.pdf` and
`make_mock.py`, the HTML/CSS that made it; outside the repo because it holds staff names). Rules:
- **header, every page**: the hospital's logo left (`static/lau.png`, 15 mm high), the tagline
  "Reliable Analytics For Your Department" in the middle, coloured letter by letter from LAU green
  #00664F to Medical Center blue #00558B (not a CSS text gradient, which PDF engines and mail
  programs drop) with R, A, Y, D bold; RAYD's logo right, a little bigger (17 mm); a green rule
  under it. From page 2 the report name and period sit under the tagline;
- **page 1, executive only, short, what operations needs**: title; details (hospital, period
  dd/mm/yyyy, compared with, filters applied, printed on and by); "In three lines"; six KPI tiles
  each with its change; "To act on this week", numbered, each with its reason. The detail
  (charts, tables) on the next pages, **4 pages at most** in all;
- **colours**: LAU's green and blue on white whatever the screen theme. Changes: ▲▼ green when
  good, red when it needs a look (each measure knows which way is good: a turnaround going down
  is green), grey under 10 % with one decimal ("▼ 9.8%"); a starting count under 10 shows the
  count difference ("+37", not "3700 %"); "new" when there was none;
- **names**: logins or full names, the operator does not mind: logins as the data has them;
- **footer, every page**: "Lebanese American University – Rizk Hospital, Radiology Department"
  (Saint John's Hospital for a report from SJH's database) left, "**Internal Use only**" bold and
  underlined in the middle, "Page x of y" right;
- **paper**: A4 portrait with print margins: 15 mm at the sides, 12 mm at the top, the footer 12 mm
  above the bottom edge; tables and charts never cut across a page break;
- **what goes in, by checkboxes (operator's answer 8)**: Download PDF and each scheduled email
  offer the report's sections as checkboxes, ticked from what the page shows; a schedule keeps its
  own ticks. Shared with item 43's Customize list (the same section keys);
- **how it is made**: on the server from HTML templates and one shared stylesheet (WeasyPrint or
  similar: real text, page rules, the same file for the download and the email), charts drawn by
  the server as SVG (vector, no browser); a small copy of RAYD's logo (the 2.3 MB file makes the
  sample 900 KB). Check that the PDF library installs on the server's build (apt and pip work
  there; Docker Hub does not).
- **each hospital's own brand (operator, 26 Nov)**: a PDF takes the logo and footer line of the
  database it comes from, from `utils/site_branding.py` (`brand(site_id)`: logo, what it needs
  behind it, alt text, hospital line), the same table the app header uses since 26 Nov. SJH's
  logo (`static/LAUMC-SJH.png`, the operator's; `LAUMC-SJH-header.png` is it with the empty
  margins cropped) is white on transparent, 250 x 145 px: on a white PDF page it needs its LAU
  green tile (#00664F), as in the header, or a coloured version; a larger file would print
  sharper (ask the operator for the coloured / vector version);
- **still to confirm**: the RAYD line ("Product of curehealthtech.com") is not in the agreed
  footer, keep it smaller or drop it; which reports after the Super Report.
Estimate: a shared frame (templates, styles, charts, checkboxes) 3–4 days, then 0.5–1.5 days per
report; Super Report first, with item 43.

**Pending table (26 Nov)** — show it, kept current, at the end of each reply. Deadline Sun 30 Nov.

| # | Item | Who | Status |
|---|------|-----|--------|
| SUP | Support handover to Intermedic's staff (2 Dec): section "Support handover to Intermedic" below (plan + guide index) | operator / CHT | **S1, S2, S4, V1-V7, P5, P7 built 3 Dec**, waiting for the deploy; waiting: A1 role, S3 backup destination, S5 custodian, V4 recipients, P1 (vendor), P2-P4, P6, P8 |
| 13-8b | SJH on in .env + `update.sh LAUMC` (13ce2d70) | operator | **Done** 23 Nov 15:38: "site SJH: database etl_db_sjh ready", migrations 0 s |
| 13-8c | VACUUM ANALYZE on RH after the move | operator | **Done** (nothing in `pg_stat_progress_vacuum`, 23 Nov) |
| 13-V | Validate SJH | — | **Closed 24 Nov** (operator): RAYD = PACS within 0.2 % on every year and device; Report 22 October exams RH 5,774 / SJH 4,491 vs RIS exams done 5,987 / 4,531 (gaps 3.6 % / 0.9 %: no-image exams OT/XT and RH's reports without images); first night with SJH on clean; SJH ≈ 74-76 % of RH in PACS and RIS |
| 20 | CRN go-live | — | **Parked 24 Nov** (operator: closed until retriggered); built and deployed, go-live steps listed in "CRN go-live" below |
| 37 | CRN workflow with the department | — | **Closed 24 Nov** (operator) |
| 35 | Report AI accuracy (forecasts PACS studies, SR and BMD left out) | me (watching) | 24 Nov: RH Sat 82/81 (1 %), Sun 69/53 (23 % under), **Mon holiday 70 vs 76 predicted the night before (9 %)**; the operator's "54" was the forecast made 2-3 days earlier. SJH (first forecasts ~21 Nov): Sat 101/67, Sun 56/50, Mon 57/69. RIS exams done run above PACS studies on some days (RH Sat 166 vs 82: exams marked done later), not what Report AI forecasts; the operator's 151/132 match no RAYD count for Monday. Verdict ~18 Dec on weekday misses (adjust above ~20 %) |
| 14 | Radiologist TAT, the rest: a, b, c built 23 Nov (7750f213: Report 36 Time bands, Report 32 per day, Report 25's four copies out); **d checked against PACS 23 Nov and closed by the operator**: 6 studies' wet read and approval identical to PACS to the second and login; RIS exam done identical on 4, 10 s and 53 s earlier on 2 (RAYD takes the study's earliest exam done, a linked exam) | — | **Closed**: deployed, looked at on production 24 Nov |
| new | SJH's Shimadzu room `DR300_STORESCU` (plain X-rays) mapped RF → **DX, done 24 Nov** on both databases with the Mapping page's new modality drop-down (75641ccc), which also proved the device fix (c32fc6c6) on production | — | **Closed** |
| new | Mapping bug: a device change made with SJH picked is overwritten each night by the main database's copy (etl_site_route copies aetitle_modality_map, 'keep', rewriting what differs) → **fixed 23 Nov**: the Mapping page's device changes (edit, delete, CSV upload, capacity grid) go to the main database and are copied to the site's at once (`@device_write`, `etl_site_route.copy_devices`); a device added with SJH picked is SJH's; a device only SJH's database holds is still changed there | — | **Closed**: deployed, proven on production 24 Nov (Shimadzu) |
| 1 | HIS vs RIS: 19 Nov MRI on Report 27's HIS tab | — | **Closed** by the operator, 23 Nov |
| 9 | Report 39 "Former staff" switch | — | **Closed 24 Nov** (operator) |
| 21 | Report 40 for October: median and same-day share | — | **Closed** by the operator, 23 Nov |
| 33 | Report 27's RIS tab: blue bars | — | **Closed** by the operator, 23 Nov |
| 17 | BRAYN rules **decided 23 Nov**: ORPHAN_EVENT on (~8/day, real); STALLED_SCHEDULED / ARRIVED / STARTED and SKIPPED_RUNG off: the RIS sends "exam done" (ORC-5 CM) for only ~6 in 10 exams (18-23 Nov: 1,033 SC, 1,019 A, 889 IP, 854 CM; 597 exams left at A/IP, RH 310 of 324 done on the RIS copy, 308 in PACS), so they would flag finished exams; **proven 23 Nov on 10 examples: RAYD's archive holds no RIS message after IP (or A) for them, under any number, while the RIS's own history shows Exam Done (status 100, HL7 code CM in its STATUS table) and later Signed 1 / Approved (also CM); all 310 RH ones went through Exam Done** → note with the 10 accessions, the RIS's Exam Done time and RAYD's last message, sent by the operator to the RIS team (outbound log, MPPS/batch completion, queue, filter); **23 Nov evening (operator, who also handles R2I):** R2I logs show 1005003450900's CM sent to the HIS, not to RAYD; every room loses 22-58 % (not a room or MPPS rule); of the 579 exams 558 are done and reported in the RIS. Stuck R2I queues were released at 20:02-20:29: 299 messages, BRAYN accepted all, 87 exams got their first CM ever (36 from 19-22 Nov, whole exams RAYD had never seen) - but the 595 stuck ones (A/IP received, CM missing) were not in that queue: still to find in R2I (second queue, failed list, filter). ORC-9 is empty on every RIS message and R2I stamps MSH-7 at release, so late exams read as done at the release time: ask R2I to fill ORC-9 with the status time; optional on our side: a nightly correction of BRAYN's times from the RIS copy. switch the stall rules on once CM comes for every exam; ORPHAN_ORDER off (Report 27's HIS tab). Mirth's 7 accessions: low priority | operator | ORPHAN_EVENT on; RIS note |
| 13 | SJH: PHILIPSCARM = RIS "PHILIPS" (C-Arm 2)? **Closed 23 Nov from the data**: 9 studies in PACS (13 Aug 2025 - 2 Jan 2026, nothing since), none with a RIS order or step, and no exam booked on PHILIPS or ZIEHM-SOLO has a study from it: nothing ties it to C-Arm 2, so it stays an unlinked SJH C-arm (RF) | — | Closed |
| 4 | RIS rooms: LEO22529 stays unlinked (decided 19 Nov) | — | **Closed** by the operator, 23 Nov |
| 30 | Amended reports (AAP after FAP) | chief radiologist | On hold until further notice (operator, 24 Nov) |
| — | Live Department board | me | **24 Nov (operator): until the RIS sends every "exam done", an exam ends when the next patient starts in the same room** (or a later exam there is done): counted as done, busy only until then, never "running"; the room's latest start stays running (utils/department_board._settle_running), 94f94441. **24 Nov (operator): "Side by side"** splits the screen into one live board per hospital; the bottom text is bigger (452efd59). Built and tested | — | **Closed 26 Nov** (operator: items without numbers closed) |
| 42 | Super Report weekly analysis by rules, no AI (operator, 24 Nov); details above the table | operator | **Built 26 Nov** (d685d9a7): `utils/super_report_analysis.py` replaces the old narrative (its sr_* thresholds gone, so the storage threshold command is no longer needed); both periods computed alike, full lists, resident-last-author count; reproduces the hand analysis of 16–22 Nov (tests/test_super_report_analysis.py). **29 Nov, deploy rehearsed locally**: the app rebuilt as update.sh does applied 0183 + 0184 on both databases; the weekly email built for RH (4.4 s) and SJH (2.4 s) on the sample, 8–14 Oct vs 1–7 Oct, every block; wording fixed (a rise larger than the whole, "1 report (under 1 %)", no "Studies: … studies", no image sizes ≠ 0 GB). SJH's gateway read as a device / modality "PACS" only because the local sample predates 0164. Deploy, then read a week's Executive Summary |
| 43 | Super Report: blocks chosen and ordered, and scheduled emails; details above the table | operator | **Built 26 Nov**: blocks (2b69a28b: Blocks > Choose, for me / for everyone, presets keep theirs, hidden blocks not computed, migration 0183) and emails (migrations 0184: Scheduled emails > Manage, settings capability; HTML analysis + key figures + .xlsx per block; per site database; Send now). Deploy, then set a weekly schedule to yourself and press Send now. Adding new blocks: ask the customer what first |
| new | Report 22: saved filter presets like the Super Report's (operator, 26 Nov: "add same saved filters logic, from SU to report 22"). **Built 26 Nov**: `routes/report_presets.py` (GET / POST / DELETE `/report/<n>/presets`, own presets only, needs access to the report; saved_reports with base_report_id = the report's number, per site database; a name saved again replaces it), the panel macro `report_presets(n)` in `_report_filter_panel.html` and `static/js/report_presets.js` (Save keeps the panel's form as it stands, a name reopens the report with it, Clear all opens it with none). Any report on the shared panel can take it with two lines. tests/test_report_presets.py | operator | Deploy; save a preset on Report 22 and reopen it. Which reports next? |
| new | "In the users tab, filters are not working" (operator, 26 Nov). Checked: Administration > Users' search and role filter work on the test data in a headless browser (no script error; every value `tojson`); Report 39's filters fine. The search matches name and username only, not e-mail or hospital | operator | Which page, which filter, what happens (screenshot); Ctrl+F5 after the deploy |
| new | Report 22, CT, October: 888 / 1,241 / RIS (operator, 26 Nov). **Tied out 26 Nov**: PACS 884 (CTHD 419, CT99 396, BAY85CT 44, AWS 25) vs RAYD 888 (+2 CTHD, +2 CT99: likely deleted or merged in PACS after the copy); RIS finished (Approved) CTHD 610 + CT99 580 = 1,190 (RAYD's copy 1,192); the page's 1,241 ≈ 1,190 + the 44 CT-guided procedures (booked in the PET-CT room as PT, device BAY87CT) linked to CT studies, 7 left to name; the RIS worklist's third number counts the HIS's duplicate orders still "Scheduled" (CTHD 384, BAY87CT 109). **Built**: each chart exports its rows as .xlsx (`/report/22/rows`, chart=studies for the tree / table unticked, chart=exams for the table ticked, by the same rule; accession, MRN, procedure code and description; Report 22's access checked); the tree's title says "PACS studies" | operator | Deploy; download both files for CT October to name the 4 + 7; decide BAY85CT (stays CT?) |
| new | Report 39 mixed both hospitals' staff in each database (operator, 26 Nov: "admins don't know each other users and staff"; check the groups, assign each to its database). **Built 26 Nov**: Report 39 lists the hospital picked only: a person's hospitals = the domain of their PACS groups (settings `staff_pacs_domain_sites`, default ad = RH, SJ = SJH; locally it agreed with the RIS hospital for 93 of 99) + their RIS rows' site; at both = in both; neither = where they signed or performed in the period, else on RH's ("Not known"). New Hospital column (page and Excel). staff_status itself still holds everyone, so a leaver who worked at the other hospital stays masked there. Tests in test_staff_status.py | — | **Closed 26 Nov** (operator: items without numbers closed) |
| 44 | A well-formatted PDF for each report (replaces today's page pictures; also for item 43's email); details above the table | me | **Layout agreed 25 Nov** on a sample (details above the table): LAU + tagline + RAYD header, page 1 executive, up to 4 pages, hospital line + "Internal Use only" footer, A4 with print margins, checkboxes for what goes into the PDF and the email. Frame 3–4 days, then 0.5–1.5 per report; Super Report first, with 43, after 30 Nov. To confirm: the curehealthtech line, SJH's logo, which reports next |
| 45 | Unread orders (current RIS status exam done) per **assigned radiologist**, the RIS custom field "Assign to radiologist" (customer, 27 Nov). Round 1 (27 Nov): `SITE_WORKLIST.ASSIGNRADCODEPERSONKEY` is NULL on every exam since June: not it. Candidates: `SITE_ORDERS.ASSIGNRAD` / `ASSIGNRAD2` / `ASSIGN_RAD_COMMENTS` (VARCHAR2), `VWWORKLIST.ASSIGNED_RADIOLOGIST` (view), `SITE_PPS.ASSIGNED_TO(_RES)`. Unread now (status 100 + 2022; other exam-done aliases unused): RH 126, SJH 121. Round 2 (27 Nov): `SITE_ORDERS.ASSIGNRAD` = resource key but on 345 of 928k orders, none unread; `VWWORKLIST.ASSIGNED_RADIOLOGIST` (ORDER_PERSON_REFERENCE type 1703) always NULL; **`SITE_PPS.ASSIGNED_TO`** (resource key as text) on 613k of 618k steps, `ASSIGNED_TO_RES` on 5k: the candidate, already copied nightly in full into `std_site_pps_ext` (etl_ris_site_pps.py). One radiologist has several resource keys: count per person. Round 3 (27 Nov): **ASSIGNED_TO it is**: on 236 of 239 Exam Done exams (and 70 still Scheduled), and the assigned radiologist approved 98.8 % (RH) / 91.8 % (SJH) of approved exams; unread per person RH 128, SJH 121, 4 not assigned; ASSIGNRAD last used 2023 / Jan 2026. **Built 27 Nov**: Report 36 tab "Waiting to be read" (`utils/unread_assigned.py`, `templates/_report_36_unread.html`, tests/test_unread_assigned.py): per assigned radiologist (per name: several keys / persons merge), by age (today, 1–7, 8–30, over 30 days), oldest, modalities, not assigned last; a snapshot of the last nightly copy, panel filters do not apply; no new ETL or migration | operator | Deploy; on the same morning run section H of the script and compare with the tab per radiologist (a gap = etl_orders keeping an old status) |

Closed 24 Nov (operator): 13-V, 9, 37, the post-deploy look; 20 parked until retriggered; 30 on hold. Closed 24 Nov: first night with SJH on (13-V part); Shimadzu → DX; the ETL log read from the main database everywhere (0c82a3e2). Closed 23 Nov (operator): items 1, 4, 21, 33; item 13 (PHILIPSCARM, from the data); item 14 (checked against PACS); the Mapping fix (c32fc6c6). Closed 21–23 Nov: the SJH move (13-8, 21 Nov 14:49, verified); SJH on and deployed (13-8b,
23 Nov 15:38); VACUUM (13-8c); dates dd/mm/yyyy on every date box (cfb8e9d0, operator 21 Nov).

Closed 21 Nov (operator): SJH's mail server set (13-9); the Report Composer as a sentence approved;
the customer's after-hours report approved (built in the Report Composer); the footer reads
"Product of curehealthtech.com" (5ffc3786).

Closed 20 Nov: floor plan (data dropped by 0179, images removed on the server); item 1's booked
room; BRAYN unidentified 0 / FUTURE_EVENT 0 / UNREPORTED 32 real. Why the 20 Nov SJH copies
failed and what changed: item 13, "20 Nov, what happened and the clean restart".

---

## Support handover to Intermedic (started 2026-12-02)

Day-to-day support of RAYD at LAUMC moves from CHT to Intermedic's staff (operator, 2 Dec). This
section is the whole follow-up: the plan with its status, then the index of the support guide.
Keep the **Status** columns current; the row SUP in the pending table points here. When phase D
writes the guide for the staff, it becomes its own file (what they read); the follow-up stays here.

### Why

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

### Decisions needed before or during the work

| # | Decision | Who | Needed by | Status |
|---|----------|-----|-----------|--------|
| A1 | Role for Intermedic's staff: CHT, Administrator, or a new "support" capability (A2) | operator | 9 Dec | Open |
| S3 | Where backups are copied off the server (NAS, share, path, credentials) | Intermedic IT | 4 Dec | Open |
| S5 | Custodian of the secrets (`SECRET_KEY`, `.env`, PACS/RIS account, M365 app, licence, server logins) | operator | 4 Dec | Open |
| V4 | Alert recipients; hours without HL7 before alerting, per message type (ORU, ORM) | operator | 9 Dec | Open |
| A3 | Who at Intermedic runs `update.sh` | operator | 18 Dec | Open |
| D5 | CHT contacts, support hours, response time per severity | operator | 16 Dec | Open |

### Work breakdown

Estimates in working days (build + test). Each task is done when its **Done when** is true.

#### Phase S — Safety (first: nothing else is safe without it)

| # | Task | Est. | Done when | Status |
|---|------|------|-----------|--------|
| S1 | `scripts/backup.sh`: nightly cron, `pg_dump -Fc` of every site database (`etl_db`, `etl_db_sjh`), `.env` and certificates; 14 days kept; each dump read back (`pg_restore -l`); a line in a log the health check reads | 0.5 | a dump of both databases exists and lists; old ones purged; cron line installed by `install.sh` / `update.sh` | **Built 3 Dec**: also `globals.sql` (roles), checksums, MANIFEST; `RAYD_BACKUP_COPY_TO` ready for S3; cron 02:00 installed by `update.sh`. Local drill: 18 s, both databases read back. **7 Dec, small + weekly** (operator: "storage disaster"; production etl_db 84 GB of which `etl_didb_raw_images` 51 GB + `etl_image_locations` 23 GB, disk 244 GB, 100 GB free): every backup leaves out those two tables' rows (no page reads them; the storage summary stays), kept 7 days; Sunday's is complete, 1 kept; free-space check keeps 20 GB free; Sunday falls back to small when the complete one does not fit, and System Status warns (also when the last complete one is over 8 days old). Settings `RAYD_BACKUP_KEEP_DAYS`, `RAYD_BACKUP_FULL_KEEP`, `RAYD_BACKUP_MIN_FREE_GB`, `RAYD_BACKUP_SKIP_ROWS`. Waiting for the deploy |
| S2 | `scripts/restore.sh`: one database or all, refuses on production without a confirmation word; restore drill on the laptop stack | 0.5 | a backup restored on the local stack and the app opens on it with the same counts | **Built 3 Dec**: restores into `<db>__restoring`, swaps only when it worked, backup of the current state first. Local drill passed (marker row gone, 2,445 / 1,870 studies, app back in 7 s) |
| S3 | Off-server copy of the nightly backup | 0.25 | the copy is on the destination and its size checked | Waiting S3 decision |
| S4 | `update.sh`: backup before migrating, records the running commit, `update.sh --rollback` (code back; database restored only if the update applied migrations) | 0.5 | update then rollback run on the local stack, app back on the earlier commit | **Built 3 Dec**: backup only when the update brings migrations; `.last_deploy` + `logs/deploys.log`; `--rollback [--with-database]`. Tested in a sandbox clone (backup fails → nothing updated; update; rollback). Also: `backups/`, `logs/` kept out of the Docker image (`.dockerignore`) |
| S5 | Secrets register (locations and holders, never values) → guide section 55 | 0.1 | handed to the custodian | Waiting S5 decision |

#### Phase V — Visibility

| # | Task | Est. | Done when | Status |
|---|------|------|-----------|--------|
| V1 | `utils/system_health.py`: one list of checks — containers, last ETL per phase, last HL7 per type, NLP backlog, disk, database sizes, certificate days left, scheduler jobs + next run, last backup, licence expiry. Per site database where it applies (rule 10) | 0.5 | tests for each check (green / amber / red) | **Built 3 Dec**: `utils/system_health.py` (databases, migrations, import, HL7 ORU/ORM in every database, NLP, disk, certificate from the proxy, backup via logs/backup, version, BRAYN). No scheduler next-run (the page's worker may not hold the scheduler); licence expiry has no field to read |
| V2 | `scripts/healthcheck.sh` and a wider `/readiness`, both from V1 | 0.25 | one command prints green/red per line | **Script built 3 Dec** (`scripts/healthcheck.sh`, `--problems` for alerts, limits in .env); `/readiness` and V1 follow with V3 |
| V3 | Administration > System status page beside Resource Monitor (settings capability), (i) on every tile (`chart-explanations.js`) | 1 | page shows V1 on the test data; red explained in plain words | **Built 3 Dec**: `routes/system_status.py`, Administration > System Status, (i) sys-overall / sys-checks / sys-alerts / sys-changes; `/readiness` now gives the same states (no detail) |
| V4 | Alert emails through the one mail server (`worklist_email.send_mail`): ETL failed, no HL7 for N hours, disk > 85 %, certificate < 30 days, backup missing; one daily "all OK" | 1 | each alert raised once in tests, no repeat until fixed | **Built 3 Dec**: `utils/health_alerts.py`, job every 15 min; recipients set on the page (off while empty); daily check after RAYD_HC_DAILY_HOUR (7). Waiting: the recipients (decision V4) |
| V5 | Version (commit, date) in the footer and on the status page | 0.1 | visible on every page | **Built 3 Dec**: `utils/version.py`, footer "v <commit> <date>", `/health`; VERSION written by `update.sh` |
| V6 | `scripts/support_bundle.sh`: `docker ps`, last log lines per container, `etl_job_log` tail, applied migrations, version, disk; **no patient data** (no names, MRNs, accession numbers) | 0.5 | archive produced and checked for patient identifiers | **Built 3 Dec**: checked on the local stack — no HL7 line, no 5+ digit number, no SQL values (STATEMENT/DETAIL dropped), no query strings |
| V7 | Audit of settings, mapping and BRAYN changes into `user_audit_log` (new categories), shown on a page | 1 | a setting change, a device change and the BRAYN switch each leave a row | **Built 3 Dec**: migration 0186 (`config_change_log`, trigger on settings, devices, hours, closed days, db_params, go-live, BRAYN rules/placeholders; people only; secrets ***), `utils/change_log.py`; shown on System Status |

#### Phase A — Access

| # | Task | Est. | Done when | Status |
|---|------|------|-----------|--------|
| A1 | Role for the staff | meeting | decided | Waiting operator |
| A2 | Only if neither role fits: a `support` capability in `utils/roles.py` (status, logs, users; no mapping, no BRAYN) | 0.5 | `tests/test_roles_access.py` passes with it | Depends on A1 |
| A3 | Read-only deploy key on the server; named person for `update.sh` | 0.1 | `git fetch` works with the key | Waiting operator |

##### Phase P — Before documenting (added 3 Dec: fix what the guide would otherwise have to explain)

| # | Task | Who | Status |
|---|------|-----|--------|
| P1 | Read-only Oracle account for the ETL instead of SYS (whoever holds RAYD's database and SECRET_KEY holds the PACS today) | PACS vendor / hospital DBA, then CHT switches DB Manager | **Request ready**: `scripts/sql/rayd_readonly_account_oracle.sql` (MEDISTORE, AUDITING.AUDIT_LOG, CDSURF.TASKS; RIS owner to confirm). Send it now: it takes time |
| P2 | Named server logins (sudo) for each Intermedic support person; no shared CHT account | Intermedic IT | Open |
| P3 | Read-only deploy key on the server (`git fetch` only) | CHT + Intermedic IT | Open (= A3) |
| P4 | Change the passwords only CHT should know (`MASTER_ADMIN_KEY`, database password in .env) and record where each secret lives | CHT + custodian | Open (with S5) |
| P5 | Logs kept 5 weeks instead of 1-2 (`utils/logger.py`) | CHT | **Built 3 Dec** |
| P6 | Server clean-up: stray files at the top of /opt/rayd, the SJH-move dumps in /opt/rayd/backups (`etl_db_before_sjh_move_*.dump`, now covered by the nightly backups) | operator on the server | Open: `ls -la /opt/rayd /opt/rayd/backups` first, then remove what is not RAYD's |
| P7 | `README.md` (support table, which script is for whom), `sjh_move.sh` marked retired | CHT | **Built 3 Dec** |
| P8 | Who supports Mirth (on the PACS server): Intermedic, the PACS vendor or CHT | operator | Open: decision |

#### Phase D — The support guide (its index is below)

| # | Parts | Est. | Needs | Status |
|---|-------|------|-------|--------|
| D1 | 1–3: getting started, routine, running the server | 1.5 | S and V done | To do |
| D2 | 4: troubleshooting (13 entries) | 1.5 | V done | To do |
| D3 | 5: why numbers differ from PACS | 1 | — | **Written 7 Dec**: `docs/LAUMC_SUPPORT_GUIDE_PART5.md` (entries 30–40 plus 39a procedures vs studies, 39b which date, 39c groups left out on purpose; the check scripts table). To review with the operator |
| D4 | 6: administration | 1 | V7 for section 50 | To do |
| D5 | 7 + appendices: boundaries, escalation, command sheet, glossary | 0.5 | D5 decision | To do |

#### Phase H — Handover

| # | Task | Est. | Done when | Status |
|---|------|------|-----------|--------|
| H1 | Walkthrough with Intermedic's staff (guide, status page, scripts) | 0.5 | session held | To do |
| H2 | They run a restore drill and an update + rollback themselves, on a test copy | 0.5 | both done by them, unassisted | To do |
| H3 | Shadow period: they take tickets, CHT reviews each one; guide corrected from what they hit | 2 weeks | two weeks with no ticket CHT had to take over | To do |

**Total**: about 13.5 working days of build, then the 2-week shadow period.

### Calendar (proposed, to confirm)

| When | Work |
|------|------|
| Thu 3 – Fri 4 Dec | S1–S5 |
| Mon 7 – Fri 11 Dec | V1–V7; A1 decided |
| Mon 14 – Fri 18 Dec | D1–D5 (Report AI verdict ~18 Dec) |
| Mon 21 – Wed 23 Dec | H1, H2 |
| Mon 4 – Fri 15 Jan | H3 shadow period |

### Rules for this work

- Scripts never write RAYD's tables, never touch PACS/RIS Oracle (ETL only), never copy patient
  names outside the hl7_* tables (support bundle included).
- A new table (e.g. for alerts' state) comes by migration and runs on every site database; a
  scheduled check that people read runs per site with `site_db.run_per_site()`.
- Every new tile, table and page gets its (i) in plain hospital words.

### The support guide — index

For Intermedic's support staff: how RAYD runs, how to check it, what to do when something goes
wrong, when to call CHT. Each entry says what it will hold; written in phase D.

#### Part 1 — Getting started

1. **What RAYD is**
   What the application does for the radiology department, who uses it (radiologists, managers,
   administrators), and which hospital systems it reads from (PACS, RIS, HIS, HL7 reports).
2. **The server at a glance**
   The one server, its four containers (`rayd_proxy`, `rayd_service`, `rayd_nlp`, `rayd_db`),
   the two databases (Rizk, Saint Joseph), the web address, the HL7 port. One diagram.
3. **Where the data comes from and when**
   The nightly import from PACS and RIS (05:00), the forecasts (06:30), HL7 messages all day,
   the NLP worker every minute, scheduled emails. A timeline of a normal day.
4. **Your access**
   Your account and role, the server login, where the passwords are kept (see Part 7), who to ask
   for more access.

#### Part 2 — Daily and weekly routine

5. **Daily check (5 minutes)**
   The System status page: all green? Last night's import finished? HL7 arriving? Disk space?
   Last night's backup present? What to do with each red light.
6. **Weekly check**
   Backup copied off the server, certificate days left, disk trend, user requests waiting,
   alert emails of the week.
7. **Monthly tasks**
   Restore test, the JCI monthly workbook sent (2nd of the month), users who left disabled,
   licence expiry date.

#### Part 3 — Running the server

8. **Start, stop, restart**
   The commands, in which order, and what users see meanwhile.
9. **Updating RAYD**
   `update.sh`: when CHT asks for an update, how to run it, what it prints, how to check the
   version afterwards (footer of every page).
10. **Rolling back an update**
    `update.sh --rollback`: when to use it, what it restores (code, and the database when the
    update changed it), how long it takes.
11. **Backups**
    What is backed up every night, where it is kept, for how long, the copy off the server, how to
    check a backup is good.
12. **Restoring from a backup**
    Step by step, on the test copy first, then on the server. Who must agree before a restore on
    the server.
13. **Logs**
    Where they are (`/opt/rayd/logs/<area>/`), which file for which problem, how long they are
    kept, how to read the last lines of each container.
14. **The support bundle**
    `support_bundle.sh`: what it collects (no patient data), when CHT asks for it, how to send it.
15. **Certificate and HTTPS**
    When the certificate expires, how to renew it, what users see when it has expired.
16. **Disk space**
    What grows (database, logs, backups), what may be cleaned and what never.

#### Part 4 — When something goes wrong (troubleshooting)

Each entry: what the user sees → what to check → what to do → when to call CHT.

17. **A report shows nothing for yesterday** — the nightly import.
18. **The nightly import failed or is slow** — the ETL Control Room, the PACS connection, re-running it.
19. **Radiology reports (HL7) stopped arriving** — the listener, Mirth on the PACS server, the firewall.
20. **HIS orders stopped arriving** — same path, other message type.
21. **The word cloud / critical findings are not updated** — the NLP worker.
22. **A user cannot log in** — account pending or disabled, password reset, no hospital granted.
23. **A user sees the wrong hospital or no report** — sites, page and report access.
24. **Scheduled emails are not sent** — the Email Server page, Microsoft 365 sign-in, allowed domains.
25. **The site is slow** — the Resource Monitor, slow reports, database size.
26. **The site does not open at all** — containers, proxy, certificate, disk full.
27. **The live department board is empty** — BRAYN switched off, no messages from the RIS.
28. **A new machine (device) does not appear in reports** — Mapping.
29. **After an update something is broken** — rollback, then CHT.

#### Part 5 — Why RAYD's numbers can differ from PACS or RIS

For answering users' questions. Plain words, one example each.

30. **Structured reports (SR) are not counted.**
31. **Each study belongs to one hospital** — how RAYD decides, and why the PACS site label alone is wrong
    (double-read mammography).
32. **Machines behind a gateway** are counted under the real machine.
33. **The HIS sends every order twice** — the copy left "Scheduled" is not counted.
34. **Test patients and placeholder referrers** are left out.
35. **Staff who left** show as "Former staff"; their exams still count.
36. **Cardiology devices** are not imported.
37. **Times come from the station's clock** (PACS audit trail) — small differences in turnaround.
38. **Data is one day late** — reports read last night's import, except the live board.
39. **Modality comes from the device mapping**, not from the study.
39a. **One RIS exam can be several procedures but one PACS study** — abdomen + pelvis; Report 36's RIS procedures column.
39b. **Each report counts by its own date** — study, appointment, performed, signature.
39c. **Some reports leave a group out on purpose** — Report 36 without ER, audit copy since January, Report 37's departments.
40. **How to check a figure against PACS** — the comparison scripts CHT provides, who may run them.

#### Part 6 — Administration in RAYD

41. **Roles** — Super user, CHT, Administrator, User: who may do what.
42. **Users** — creating, approving, disabling; granting hospitals, pages and reports.
43. **Devices and mapping** — adding a machine, its modality, room and opening hours.
44. **Settings** — shifts, after-hours, turnaround bands, ER targets, utilization limits.
45. **Email Server** — the mail server, Microsoft 365, allowed domains, testing.
46. **Scheduled emails** — Report Composer and Super Report schedules, who receives what.
47. **Licence** — reading the expiry date, applying a new licence (`license_update.sh`).
48. **BRAYN console** — what the on/off switch does, the "To fix" list. Change only with CHT.
49. **Holiday calendar** — keeping Report AI's calendar up to date each year.
50. **Who changed what** — the audit log.

#### Part 7 — Boundaries, escalation and records

51. **What support does, what CHT does**
    A table: restart, update, restore, users, mapping, settings → support; code, database changes,
    PACS/RIS queries, hospital routing, BRAYN rules → CHT.
52. **Never do**
    Edit the database by hand, run SQL on PACS, delete rows, change `.env` without CHT, share
    patient data outside the hospital.
53. **How to call CHT**
    Contacts, hours, what to send (support bundle, screenshot, time, user), expected response times
    by severity.
54. **Severity levels**
    1 site down / data lost, 2 import or HL7 stopped, 3 one report wrong, 4 question or request.
55. **Secrets register**
    Where each secret is kept and who holds it (never the values): `SECRET_KEY`, `.env`, PACS/RIS
    account, Microsoft 365 app, certificate, licence, server logins.
56. **Change record**
    Each update, restore, setting change: date, who, why.

#### Appendices

- A. Command sheet (one page)
- B. Server paths
- C. Scheduled jobs and their times
- D. Containers, ports and firewall openings
- E. Glossary (PACS, RIS, HIS, HL7, ORU, ORM, AE title, TAT, wet read, ETL…)

---

## 19 Nov evening state (kept for reference; the current state is the section above)

**Production.** **Everything is deployed, up to 23fa83ff** (`update.sh`, 19 Nov evening; 0172 at
15:08 and 0173 after it). Check after 0173: BRAYN placed the studies archived since 18 Nov on 20 RIS
rooms of both hospitals (SJH-XR/FLUORO 114, SJH-US2 67, SJH-MRI 65 ... BMD 6), every code a RIS room
RAYD knows. Also live since: Report 31 removed, Report 40 on Generate. Deployed 19 Nov in two
`update.sh` runs, after the morning's Report AI (`update_offline`):
- migration **0170**: BRAYN classifies the live feeds' codes (RIS SC/A = arrived, HIS RQ/* =
  ordered, CA/* = cancelled, PACS FAP/AAP = final; '*' = any status in `brayn.resolve_status`);
- Report 27 **HIS vs RIS** tab: billed orders only (ORC-1 NW), hospital from the HIS message
  (PV1-3.7: 1000 RH, 2000 SJH), runs only on Run Analysis, **Room** breakdown (one room per order,
  Excel per room);
- the NLP re-score fix and Report 29 speed-up (item 36, other session);
- migration **0171** (item 4): ARTIS121403 shows the RIS room TERRA (IR-1);
- migration **0172** (item 1): the room the RIS booked (`etl_orders.booked_ae_title`, filled from the
  first night's ETL: Phase 6 logs "booked room changed on N rows"); the HIS vs RIS tab's room for an
  order not performed yet is then the booked one;
- the fix of `static/js/chart-explanations.js` (19 Nov evening): e7274a70 left two unescaped
  apostrophes, so the file did not load and **every (i) on every page was empty** on the laptop
  since 19 Nov afternoon; never deployed. Check after the deploy: any (i) opens;
- migration **0173** (item 38): the Live Department board by RIS room (above).
Still to do after the deploy: **BRAYN console → Re-check** (814 held messages from the first day),
if not done yet.

**Morning checklist, 20 Nov (after the 05:00 ETL):**
1. Item 1, the first full day: RIS MRI exams of 19 Nov (rebuilt from RAYD's RIS copy exactly as the
   RIS app's list; 18 Nov gave 34 / 17 / 17 / 17) against billed HIS orders. Expect "no HIS message"
   close to 0, then item 1 is closed:
   ```bash
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "WITH ris AS (SELECT DISTINCT o.order_dbid, o.placer_order_number FROM std_pps p JOIN std_worklist_exam_done w ON w.pps_key = p.pps_key JOIN etl_orders o ON o.order_dbid = w.site_worklist_key WHERE p.start_datetime >= '2026-11-19' AND p.start_datetime < '2026-11-20' AND p.modality_key IN (26571, 26565)), his AS (SELECT placer_order_number, MIN(COALESCE(message_datetime, received_at)) AS first_at, BOOL_OR(substring(raw_message from 'ORC\|([^|]*)') = 'NW') AS billed FROM hl7_orders GROUP BY 1) SELECT COUNT(*) AS ris_mri_exams_19nov, COUNT(*) FILTER (WHERE h.billed) AS with_billed_his_order, COUNT(*) FILTER (WHERE h.billed AND h.first_at::date = '2026-11-19') AS billed_the_same_day, COUNT(*) FILTER (WHERE h.placer_order_number IS NULL) AS no_his_message FROM ris r LEFT JOIN his h ON h.placer_order_number = r.placer_order_number;"
   ```
2. Item 17, a day after 0170 and the Re-check: what BRAYN still holds or flags; if nothing
   unexpected, switch on STALLED_SCHEDULED / ARRIVED / STARTED, SKIPPED_RUNG, ORPHAN_EVENT (BRAYN
   console → settings, or a migration); ORPHAN_ORDER after a look (BRAYN links HIS orders to RIS
   events by HIS number: 344 of 489 studies on day 1):
   ```bash
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT sending_app, brayn_status, COUNT(*) AS messages FROM hl7_message_archive WHERE received_at >= now() - interval '24 hours' GROUP BY 1, 2 ORDER BY 1, 2;" -c "SELECT sending_app, rule_code, COUNT(*) AS findings, COUNT(*) FILTER (WHERE resolved_at IS NULL) AS still_open FROM brayn_findings WHERE created_at >= now() - interval '24 hours' GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 20;" -c "SELECT kind, sending_app, value, n, last_seen FROM brayn_unknown_values ORDER BY last_seen DESC LIMIT 15;" -c "SELECT COUNT(*) AS studies, COUNT(scheduled_at) AS scheduled, COUNT(arrived_at) AS arrived, COUNT(started_at) AS started, COUNT(completed_at) AS completed FROM brayn_study_state WHERE first_seen_at >= now() - interval '24 hours';"
   ```

**Operator's answers, 19 Nov evening:** `MRI Page 1.xls` deleted. Item 17: BRAYN is on and in use;
it needs the enhancements the operator listed on 18 Nov (still to collect: which mappings are rigid
or wrong). Item 4: keep open. Item 9: open until the manager checks. Item 13: the SJH move stays
planned, **now before Tuesday 24 Nov** (was Sat 28). Item 21: Report 40 must not run on open
(built 19 Nov: it runs on Generate only). Item 35: **Mon 23 Nov is a holiday** (the operator will
compare predicted and actual), storage capacity 70 TB is right for now. New: **item 37** CRN workflow
to discuss with the department (operator); **item 38** Live Department board fixes (below);
**item 39** Report 31 (Operations Overview) removed from the side panel with everything related
(built 19 Nov: route, template, menu entry, test; its (i) notes are Report 25's and stay; it never
had a catalogue row, licence entry or grant).

**Item 38, Live Department board (operator, 19 Nov evening), read from BRAYN:**
- filtered by site: its own RH / SJH switch on the board, remembered per screen (operator's choice);
- one card per RIS room (room name, not AE title); a room shows when open today or busy;
- per room: (a) how many scheduled on it (today's appointments); (b) how many arrived, each
  patient's wait, red past a threshold set per modality (30 min default, editable on the board by
  Super user / CHT / Administrator); (c) the exam running and its expected end (start + the RIS
  procedure duration), orange when late, yellow when marked done in under half its duration
  (percentage editable; yellow until the room's next exam starts); (d) utilization as it is.
- **Found 19 Nov (operator's sample of every RIS ORC-5):** the RIS sends the room code in ORC-16
  (= aetitle_modality_map.room_code of a RIS room: XR1, MRI 1.5T, SJH-MAMO, SJH-US2), the
  appointment in OBR-36, the booked minutes in OBR-27, the hospital in PV1-10 (1000 / 2000), the
  modality in OBR-18 and the accession only on CM (OBR-20); ORC-3 = the RIS's 1003... number,
  BRAYN's key. BRAYN's device (OBR-21) was empty on every study and its "room" (PV1-3.2) is the
  patient's ward bed (R219-J, RICU7D), so the old board could place nothing.
- **Built 19 Nov (migration 0173):** three field mappings for sender RIS (editable in BRAYN's
  mapping studio) onto `brayn_study_state.ris_room / appointment_at / booked_minutes`, stored by
  the shadow after each message (latest wins), filled for the studies archived since 18 Nov; the
  board reworked as above, always on the main database. An open room shows only if the RIS booked
  something on it in the last 30 days (keeps "RH-PACS" upload and "USDemoPhilips" off). After the
  deploy: open the board on RH and SJH; `sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT ris_room, COUNT(*) AS studies, COUNT(*) FILTER (WHERE appointment_at::date = CURRENT_DATE) AS today FROM brayn_study_state WHERE ris_room IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 20;"`.
- **Wall TV layout (operator, 19 Nov evening, 2b7ba3cb, not deployed yet):** the board runs all
  day on a smart TV for the manager: one screen, no scrolling, everything on the cards (running
  exam with countdown, booked / to come / arrived / done / util, waiting patients with live waits,
  next appointments, "+n more"), Full-screen button, screen kept awake, initials unless Names.
  Any later change must still fit 1920x1080 with ~25 rooms.
- **Admin > Floor Plan removed (operator, 19 Nov evening):** page, route, menu entry, licence flag,
  the board's plan mode and the old live API's positions. **Data removed (operator, 20 Nov: "we
  replace them with hardcoded live dashboard"), migration 0179:** the table `floor_plans` and the
  four `aetitle_modality_map.floor_*` columns. The uploaded images on the server removed by hand.
  **Closed (operator, 20 Nov: "everything is clean").**
- Noted for the BRAYN enhancements (item 17): the RIS's modality is in OBR-18, which BRAYN does not
  read (it looks at OBR-24, -19, -17).

**Closed by the operator, 19 Nov evening:** the deploy, the floor plan (data kept), item 38 (Live
board).

**Item 40, radiologists' TAT (operator, 19 Nov evening), built the same evening, deploy waiting.**
Report 36 already had both start clocks (RIS exam done and PACS insert time, its "Exam Done
Anchor" switch), ending at the PACS study's latest signature fields. Added, from the PACS audit
trail copy (`utils/sign_tat.reading`, studies that reached PACS since 1 Oct):
- **Radiologist Reading TAT (KPI)** card at the top of Report 36: from the approving radiologist's
  first open after the wet read (Signed 1), or their first open with no wet read, to their approval
  (operator's choices: the approver's own open; studies without a wet read counted, shown apart;
  no target yet, bands 0-1 h / 1-3 h / 3-5 h / >5 h with median and 90th percentile); per
  radiologist and per modality; approved studies with no such open counted as "not measured";
- a second tab, **TAT comparison: RIS · PACS · reading**: RIS exam done → approval, PACS arrival
  → approval, first open after the wet read → approval, all ending at the same audit approval;
  overall, on the studies that have all three, by modality, patient class and radiologist.
Check after the deploy: Report 36 for October (the audit copy starts 1 Oct): does the median look
right against what the radiologists expect?

**Item 41, Report 36 slow (operator, 19 Nov evening), built the same evening, deploy waiting.**
Two causes: both TAT queries grouped every RIS exam-done row ever recorded (joined to every PPS)
whatever the dates, twice per page; and the page computed all its sections in one request. Now:
the exam-done step covers only the studies in range (same results); the page opens with no query
and has five tabs, each fetched alone the first time it is opened (`/report/36/part/<name>`,
5-minute cache per part, shared where two tabs use the same data): **Radiologists** (reading TAT
KPI + radiologists' TAT, the default), **Residents**, **TAT comparison**, **Modality & wait**
(modality TAT, patient wait, technician TAT), **Workload & cadence**. Residents and radiologists
are apart, as asked. Check after the deploy: Report 36 opens at once; each tab's first open.
**Follow-up the same evening (operator):** the tabs now show when the page opens (they appeared only
after Generate); a tab loads when pressed, with the left panel's current values, and reloads when
they changed. Modality & wait made faster: the patient wait looks up the scheduled / arrived steps
of the studies in range only (it grouped every row ever recorded), and the technician TAT by AE
station moved to the workload tab ("Workload, technicians & cadence"), which builds Report 25's
dataset anyway; Modality & wait no longer needs it. tests/test_report_36_queries.py pins the
three queries' figures (same results before and after).

**Item 13, before the SJH move (built 19 Nov evening, deploy waiting):** the HIS's orders reach only
the main database (the listener; SJH's own database gets no HL7 until BRAYN routes by site, 13d),
so every reader of `hl7_orders` now reads the main database: Report 27's HIS vs RIS tab (its HIS
side and the "no HIS message" count; the RIS side stays on the database the request reads) and
the HL7 Orders page (in `MAIN_BLUEPRINTS`, with its field map), which keeps the header's hospital
by the code the HIS sends (PV1-3.7 = `sites.hl7_building`, else a -J location or entering unit):
it showed both hospitals' orders on RH. Its date filter missed brackets, so the "not completed"
and modality filters were skipped for orders received that day: fixed. Still read per database
after the move, a day late for SJH through the nightly site route: the ORU tab.
**Item 13d, routing by hospital (operator: before the move; built 19 Nov night, deploy waiting).**
The feeds (19 Nov, 2 days): SAP_P ORM 2,112, RIS ORM 1,900, CARESTREAM ORU 884; no PACS completion.
ORUs carry no PV1 or ORC (only OBR-3 accession, MSH-4 = 2); only 138 of 882 found a RIS exam-done
by accession (OBR-20; the RIS feed began 18 Nov). Built (`utils/hl7_site.py`): an HIS order goes to
its hospital's database by PV1-3.7 (else a -J location / unit) once that hospital's one-time move
has recorded itself (`site_route_moved_SJH`), so nothing changes before the move; the move and the
nightly site route take SJH's HIS orders (`_r_his`); HL7 Orders and Report 27's HIS tab read the
picked hospital's database (the hospital filter kept for the main one). ORUs stay on the main
database: they name no hospital and the NLP worker and CRN read only the main database; the nightly
route moves SJH's by accession with their NLP analysis (SJH's ORU tab a day late). Real-time ORU
routing would need the NLP worker and CRN on both databases: a follow-up if wanted.
**Runbook addition (the move, before Tue 24):** after `--move`, send nothing special: within a minute the listener
routes SJH's HIS orders. Check the next morning:
`sudo docker exec rayd_db psql -U etl_user -d etl_db_sjh -c "SELECT COUNT(*), MAX(received_at) FROM hl7_orders;"`
(growing) and on `etl_db` no new order naming 2000 after the move time.
**Item 8, residents by wet read (operator: from the audit trail; built 19 Nov night, deploy waiting):**
the Super Report has a "Wet Reads per Resident" card next to Reports per Radiologist: studies
wet-read by a resident (PACS group residents, or marked so), each once for the first resident's
wet read, per modality, from the PACS audit trail copy (studies that reached PACS since 1 Oct), same
dates and filters; leavers masked. Check after the deploy against what residents expect for October.
**Item 14, where TAT lives (operator, 19 Nov night):** Report 36 holds every TAT, Report 32
performance and report counts. Built: Report 32's Signature Turnaround card (four clocks per signing
radiologist, PACS audit trail) moved to Report 36's TAT comparison tab, below the three-clock
comparison, its own cached part; its (i) notes renamed r36-sign-*. Still open in item 14 (December):
Report 25's TAT duplicates, per-resident adjustable bands, counts per radiologist per day per modality
on Report 32, validation against Oracle on random dates.
**Item 17, BRAYN enhancement (built, migration 0174):** the RIS's modality from OBR-18 (BRAYN read
only OBR-24/-19/-17, empty at LAUMC), with the RIS studies already stored filled.
**Item 17, BRAYN's first findings (operator's queries, 19 Nov night; built, migration 0175):**
- "Not identified": 860 held, every code but one already mapped by 0170 (they stopped at 09:24,
  when 0170 went in) → cleared by **Re-check**. New: 3 RIS SC with ORC-5 empty (no rule yet; look
  at them, query below). '*' in hl7_status_map now matches an empty ORC-5 too.
- FUTURE_EVENT 147, all HIS: ORC-9 filled and later than MSH-7 on every one (up to over a week):
  SAP's ORC-9 is a planned time. It was also the order's "ordered" time, hence 23 TIME_CONTRADICTION
  ordered > scheduled (26.7 h). Now the HIS's time is MSH-7 (mappings for SAP_P, order + status,
  priority 5), events and studies corrected, those findings closed.
- UNREPORTED 148, all keyed by the RIS number: the PACS report (keyed by OBR-3 accession) never
  reached the RIS study. Now the RIS's completion's OBR-20 (the PACS accession) is kept
  (`brayn_study_state.pacs_accession`) and the report's time copied to the RIS study
  (`brayn_shadow._link_report`, either order), filled from the archive; the sweep closes them.
- The other TIME_CONTRADICTION pairs (scheduled > arrived / started by 6 min, 3 + 3; arrived >
  started 2; started > completed 1) look like walk-ins registered before booking: left as notes.
- **Order after the deploy: deploy (0175) first, then Re-check** (Re-check parses the held HIS
  messages again, with the new times), then the 24-hour check; the STALLED / ORPHAN rules only
  once that is clean.
- **After 0175 was deployed (20 Nov, operator):** FUTURE_EVENT 0 open (187 closed);
  TIME_CONTRADICTION 9 open = exactly the small RIS pairs above (21 closed); RIS studies completed
  396, all 396 with the PACS accession, 112 with a report; UNREPORTED 151 open, none closed;
  UNKNOWN_STATUS_CODE 863 (Re-check not pressed yet). The 3 RIS SC with ORC-5 empty: one RIS
  number, SC/SC > SC/ > SC/ > SC/, each with another room (SJH-MRI, SJH-MAMO) and appointment =
  the booking re-sent when it changes → **migration 0176**: RIS SC + empty ORC-5 = still
  scheduled (a status-map row with order_status '', matched to an empty ORC-5), so the board gets
  the new room and time.
- **Answers (20 Nov):** one RIS number = one exam (955 numbers: none with two accessions, one
  with two procedures; 12 on two rooms = rebookings): BRAYN's key is right, no change. The 110
  UNREPORTED (RF 37, US 24, CT 25, MR 16 ...; RH and SJH alike, all since 18 Nov): **none had a
  PACS study row in BRAYN, 50 had their report in hl7_oru_reports**; `rep_final_timestamp` is
  empty at LAUMC (the PACS fills REP_STUDY_LAST_COMPOSED_*), so "pacs_final_signed 0" says
  nothing. Cause: an ORU whose OBX-11 BRAYN does not map (0170 mapped FAP and AAP only) opens no
  study row, so the link through the PACS row missed it. **Built (no migration):** an arriving
  ORU gives its time to the RIS studies under its accession whatever its status; and every
  15-minute sweep first gives any RIS study whose report RAYD stores (hl7_oru_reports: the live
  ORU or the nightly RIS report copy) its report time, so UNREPORTED means no report anywhere.
  Still to learn (query sent): the unmapped ORU statuses (to map them: the signature rungs) and
  how many of the rest PACS approved without any report reaching RAYD (an ORU feed gap).
- **Answers (20 Nov, before the deploy of the above):** the ORU feed carries only FAP (final
  approved, 4,703) and AAP (11), both mapped since 0170: no unmapped status, and no wet read ever
  comes by HL7. Of the 110: report stored 50; wet-read in PACS 65; approved in PACS 28, of which
  7 with no report anywhere in RAYD. **Built (migration 0177, an index):** every sweep also gives
  the RIS studies not yet approved their PACS wet read (first signature) and approval (final)
  from the audit trail copy (`brayn_shadow.link_pacs_signatures`, a day late like the copy, no
  staff names), so a study wet-read and waiting for its approval is not "unreported"; with no
  signature at all it still is. After the deploy: the 7 approved without a report (an ORU feed
  gap for Mirth) by the query "approved in PACS, no report in RAYD" below; a BRAYN rule for it
  later if it keeps happening.
- **After that deploy (20 Nov):** UNREPORTED 113 open, 42 closed (the stored-report link works);
  no RIS study with an approval and no stored report (the 7 may have had their report in the
  night's copy; whether the signature link ran is being checked); UNKNOWN_STATUS_CODE still 863
  (Re-check not pressed yet; it runs inside the request, 863 fit in nginx's 300 s).
- **Found and fixed the same day (engine, hand-ported from the HL7 branch):**
  `brayn._bounded_query` set its 150 ms `statement_timeout` with SET LOCAL inside a savepoint and
  assumed it ended with it; Postgres keeps SET LOCAL past a released savepoint (checked on 15), so
  every write after BRAYN's first lookup in a message's transaction (events, study state, room,
  report link) ran under 150 ms and, fail-open, was lost silently when slower. The previous limit
  is now put back after the statement.
- **Why the links seemed not to run (19 Nov, 23:25):** no fault. The sweep's first pass came 15
  minutes after each start and three deploys in 40 minutes (0175 22:31, 0176 23:02, 0177 23:10,
  hospital time) kept pushing it back; the check ran at 23:24. Sweeps had run at 22:46 (closed
  the 42 0175 linked) and 23:01. No stuck session, nothing pending. The sweep now first runs 2
  minutes after a start (app.py).
- **After the deploy + Re-check (20 Nov, ~00:00):** UNKNOWN_STATUS_CODE 0 (all released);
  RIS studies 401 completed, 165 with a report, 97 with the PACS wet read, 28 with the approval;
  UNREPORTED 32 open (123 closed) = no signature, no report anywhere; TIME_CONTRADICTION 15 (walk-ins
  booked ~6 min after arriving 10 + 3, arrived > started 2, an HIS order entered after the exam 2:
  workflow, kept as notes). 7 approved in PACS with no report in RAYD, all 18 Nov 14:48-17:18 (6 SJH,
  1 RH; four SJH RF accessions 1005003450340-343 approved the same second = one report for linked
  exams?): for Mirth, low priority.
- **Dry run of the rules still off (20 Nov), against 401 completed:** STALLED_SCHEDULED as seeded 0
  (the feed is 2 days old; it would count from the booking) / from the appointment, 2 h, no twin
  41; STALLED_ARRIVED 84; STALLED_STARTED 187; ORPHAN_ORDER 79 (≈ the HIS orders never booked,
  ~48/day; Report 27's HIS tab shows them); SKIPPED_RUNG no arrival 168 / no start 167 (~40 %: the
  RIS does not send A and IP for every exam); ORPHAN_EVENT 38. **Built (migration 0178):**
  STALLED_SCHEDULED counts from the appointment (OBR-36), skips the HIS's duplicate copy whose twin
  (same HIS number) went ahead, threshold 2 h (was 48 h from the booking); still off, switch it on
  in the console. **Next:** the per-modality breakdown (query sent; best after the 05:00 ETL so the
  RIS copy has 19 Nov) decides STALLED_ARRIVED / STARTED, SKIPPED_RUNG (likely: arrival and start
  not expected for the modalities that never send them) and ORPHAN_EVENT; ORPHAN_ORDER suggested
  off (Report 27 covers it). The breakdown (read-only):
  ```bash
  sudo docker exec rayd_db psql -U etl_user -d etl_db -c "WITH n AS (SELECT now() AT TIME ZONE 'Asia/Beirut' AS t), s AS (SELECT b.*, CASE WHEN b.ris_room LIKE 'SJH%' THEN 'SJH' ELSE 'RH' END AS hosp FROM brayn_study_state b WHERE b.cancelled_at IS NULL AND b.accession_number LIKE '1003%'), ris AS (SELECT placer_order_number, BOOL_OR(order_status IN ('exam_done', 'dictated', 'prelim', 'signed', 'approved')) AS done FROM etl_orders WHERE placer_order_number IN (SELECT placer_order_number FROM s) GROUP BY 1) SELECT s.hosp, COALESCE(s.modality, '?') AS modality, COUNT(*) FILTER (WHERE s.completed_at IS NOT NULL) AS completed, COUNT(*) FILTER (WHERE s.completed_at IS NOT NULL AND s.arrived_at IS NULL) AS done_no_arrival, COUNT(*) FILTER (WHERE s.completed_at IS NOT NULL AND s.started_at IS NULL) AS done_no_start, COUNT(*) FILTER (WHERE NOT s.is_closed AND s.arrived_at < n.t - interval '4 hours' AND s.started_at IS NULL AND s.completed_at IS NULL) AS arrived_stuck, COUNT(*) FILTER (WHERE NOT s.is_closed AND s.started_at < n.t - interval '3 hours' AND s.completed_at IS NULL) AS started_stuck, COUNT(*) FILTER (WHERE NOT s.is_closed AND COALESCE(s.started_at, s.arrived_at) < n.t - interval '3 hours' AND s.completed_at IS NULL AND r.done) AS stuck_but_done_on_ris_copy, COUNT(*) FILTER (WHERE s.ordered_at IS NULL AND s.scheduled_at IS NULL AND COALESCE(s.arrived_at, s.started_at, s.completed_at) IS NOT NULL) AS no_order_no_booking FROM s CROSS JOIN n LEFT JOIN ris r ON r.placer_order_number = s.placer_order_number GROUP BY 1, 2 ORDER BY 3 DESC;"
  ```

**Waiting for the next deploy (`cd /opt/rayd && sudo bash update.sh LAUMC`), all pushed, tests
passing (1369):** the TV layout of the Live board and Floor Plan removal (2b7ba3cb ...), Report 36
(reading TAT KPI, comparison tab, five tabs loading alone, speed, signature card from Report 32),
the HIS readers on the right database and 13d routing (0f11e9f3, 9a132604), migration 0174
(167b4c11), the Super Report's wet reads per resident (0bbc9689). After it: any (i) opens; Report 36
for October; the Super Report's new card; HL7 Orders on RH and SJH.

**Waiting on the operator (decisions):** item 9 switch (after the manager); item 13 PHILIPSCARM =
RIS "PHILIPS" (C-Arm 2)? (ask SJH), SJH's mail relay details; **the SJH move is scheduled for
Sunday 22 Nov 01:00 (`scripts/sjh_move.sh`, item 13)**; item 17 the BRAYN enhancements list; item 21 a look at Report 40 for October;
item 33 reload Report 27's RIS tab (blue bars no longer 0); item 35 predicted vs actual after the
23rd; item 37 CRN workflow with the department. (Floor plan data: dropped, migration 0179.)

**Super Report review (20 Nov, built, deploy waiting; 59b93bcf, b9c34175, 7cc9c9da, 30b151f4,
f8052c22 black):** dates validated (400), ER-delayed on the page's own selection, the narrative
names the comparison window, patient-class lists as bound arrays; dead filters out of the route
and the presets (migration 0180), the comparison period skips what the page never reads, the
etl_orders site probe cached per database, banner and cards escaped, narrative thresholds in
settings (sr_tat_outpatient_warn_min ... sr_gender_skew_warn_pct); the page script moved to
static/js/super_report.js; numbers formatted the same in the narrative and on the cards; CSS hover
and contrast; a failed filter load shown. Checked in headless Edge (every button, no error). Not
applicable from the review: 1.1 (the template was whole), 2.5 (the cache key already sorted),
3.4's premise (no age_group dropdown: the range was kept). After the deploy: open the Super
Report, Generate, and try a preset.

**Report AI review (20 Nov, built, deploy waiting; c0a33bbc, 57de8c9c, 89e90d67):** dates and the
capacity validated; device forecasts matched upper case; one capacity per device and weekday
(case variants of an AE in the map); found with it: every Report AI and training query joined the
map case-blind, counting a study once per case variant: now LATERAL ... LIMIT 1 (the volume and
device forecasts retrain on the right counts at the next 06:30 run); the cache keys on a run counter
instead of being cleared by every status call; unusual days leave-one-out; utilization limits in
settings ai_util_high_warn_pct / ai_util_low_warn_pct; a failed section says so; one fetch per
tab; charts not merged; tabs as buttons; calendar pickers inside the dialog; capacity read once;
forward-looking figures only with the forecast shown. Not applicable: 1.4 (both tables 0 =
Monday), 1.6 / 1.7 (each database is one site), 4.4 (one name expression). Checked in headless
Edge. After the deploy: open Report AI on each tab, the calendar, a device switch.

**End of 19 Nov (session closed ~00:30 on the 20th), next deploy brings:** 4aaacb38 (BRAYN lookup
limit), a9b028ef (sweep 2 min after a start), 0178 (STALLED_SCHEDULED from the appointment, still
off), 0179 (floor plan data dropped). Morning of 20 Nov: deploy; remove the floor plan images (done); the
item 1 checks (booked room, HIS vs RIS 19 Nov MRI); the BRAYN per-modality breakdown (item 17,
query in item 17's notes above, "The breakdown") → which steps each modality sends → switch on
the stall rules.

**SJH move PARKED (operator, 20 Nov evening): a separate task, after a larger task the operator
brings next.** The clean restart (item 13, "20 Nov, what happened and the clean restart") waits;
meanwhile production should be left clean: Sunday's timer stopped (`sudo systemctl stop
rayd-sjh-move.timer`), SJH switched off (`POSTGRES_DB_SJH` removed from .env, app restarted) and
the partial `etl_db_sjh` dropped (`DROP DATABASE IF EXISTS etl_db_sjh WITH (FORCE)`, from etl_db).

**Next builds:** the operator's next (large) task; then the SJH move (runbook in item 13,
"Production runbook", with the 13d addition above); item 17 BRAYN enhancements once listed;
item 14's December rest.
Item 1, booked room: **built 19 Nov evening (migration 0172), deploy waiting.** The RIS check
(`scripts/sql/ris_booked_room_check.sql`, run by the operator 19 Nov): SPS = 842,468 rows, SPS_ID
its key (one booking per exam), START_DATETIME indexed, no change date; exams never booked
(Requested Signed, Cancelled by OP) have no SPS row (RH 2,944, SJH 1,399 of 90 days); every booked
open order names a device with an AE title (Scheduled: RH 21,861 of which 1,099 today or later,
SJH 15,759 / 515; the past ones are mostly the HIS duplicates); done exams of 90 days performed on
their booked device 30,759 of 30,875 (99.6 %; RF 99.7, CT 99.6, US 99.5, MR 99.7, DX 99.4). Built:
`etl_orders.booked_ae_title`, refreshed every night in Phase 6 for bookings from 30 days ago on, in
every site database (`etl_orders.refresh_booked_rooms`); the tab's room for an order not performed
yet = the booked room, then the 90-day guess, then the only bookable room. After the first night:
`sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT COUNT(*) AS open_rows, COUNT(booked_ae_title) AS with_booked_room FROM etl_orders WHERE order_status = 'scheduled' AND scheduled_datetime >= current_date;"`
(expect nearly all). **Confirmed 20 Nov: 1,472 open rows, 1,472 with a booked room (100 %).
Booked room closed.**

**Standing rules from this session:** every new report, chart, table and KPI tile gets an (i)
next to its name (`static/js/chart-explanations.js`, end-user words); server SQL as a ready
`sudo docker exec rayd_db psql ...` line; patient names never leave the hl7_* tables.

---

## 18–19 Nov work in detail (kept for reference; the current state is the section above)

**Production state.** Deployed 2026-11-17 night: migrations 0157–0162, then a manual ETL
(23:58–00:23, no failures). Migration **0163** (RIS order site) was being applied when the
session ended: the app and update.sh were both running it (the app first, update.sh waiting on
its row locks; harmless). First check it finished:
`sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT name FROM schema_migrations ORDER BY name DESC LIMIT 3;"`
(expect 0163 at the top, `optimize.sql` sorts above it). Then reload Report 27 for 2026-01-01 to
today: the RIS-vs-PACS card's blue RIS bars should no longer be 0. update.sh now takes the app's
migration lock (commit 79583873), from the next deploy on. The session-only reminder set for
18 Nov 08:57 died with the session: this list replaces it.

**18 Nov 11:32: the HIS's orders and the RIS lifecycle feed reach RAYD (operator).** BRAYN on.
First 20 minutes (production): HIS `SAP_P` (no MSH-4) ORM^O01, 63 messages, ORC-1 NW / RQ / CA,
ORC-5 a SAP code (`^E0001`, `^E0003`, `c^E0003`), ORC-2 = HIS order number on every one, no
accession (the RIS gives it later); BRAYN could not identify 39 (it keys on the accession: set
SAP_P's identifier to ORC-2 on the BRAYN console). RIS `RIS` / `CARESTREAM` ORM^O01, ORC-1 SC,
ORC-5 SC, A, IP, CM, with accession and HIS order number. Each HIS event is its own row of
`hl7_orders` (keyed on MSH-10), and `order_status` holds ORC-5, so a cancel reads `c^E0003`, not
CA: item 1 must take the latest message per HIS order number and its ORC-1.
**Fixed the same day (migration 0168):** the listener stored each RIS status as an order (a study
counted once per status in Report 33's join) and took each RIS "CM" for a PACS completion
(closed orders, wrote `hl7_scn_studies`). Now an ORM from MSH-3 `RIS` (`RIS_SENDING_APPS`) is
acknowledged and left to BRAYN; 0168 removes the 13 rows and the completions written. Report 22's
"HL7 Orphan Orders" counts only orders with an accession until item 1. Unblocked: item 1 (HIS vs
RIS, Report 27 tab), item 17 (BRAYN's RIS-dependent checks), the Live board's waiting / in progress.
`hl7_orders` is still outside the rh views: only SAP_P (RH's issuer SAP_PROD) arrives; if an SJH
HIS sender appears, filter it before it reaches a page.
**0168 deployed 18 Nov ~13:50, checked:** hl7_orders only SAP_P (299 rows by 13:48), no RIS rows,
no RIS completions left. HIS order fields (sample): HIS order number with leading zeros
(`0019408265`), OBR-4 SAP procedure code + text (`J17K-02 CT SCAN, CALCIUM SCORE...`), **no
modality** (`^`), patient class `O` or empty (`^^^`), HIS location (`ABC`, `CTSCAN`, `EM-J`,
`VAS-LB-J`), requested time; messages per order not always in order (an RQ before its NW).
**Item 1, first check (19 Nov after the 05:00 ETL):** do yesterday's HIS orders find their RIS
order by number, as stored or only without the leading zeros?
```bash
sudo docker exec rayd_db psql -U etl_user -d etl_db -c "WITH his AS (SELECT DISTINCT ON (placer_order_number) placer_order_number, substring(raw_message from 'ORC\|([^|]*)') AS orc1 FROM hl7_orders WHERE received_at >= '2026-11-18' AND received_at < '2026-11-19' AND placer_order_number IS NOT NULL ORDER BY placer_order_number, received_at DESC), ris AS (SELECT DISTINCT placer_order_number AS p, LTRIM(placer_order_number, '0') AS p0 FROM etl_orders WHERE placer_order_number IS NOT NULL AND order_created_at >= '2026-11-16') SELECT COUNT(*) AS his_orders, COUNT(*) FILTER (WHERE orc1 = 'CA') AS cancelled_on_his, COUNT(*) FILTER (WHERE placer_order_number IN (SELECT p FROM ris)) AS on_ris_as_stored, COUNT(*) FILTER (WHERE LTRIM(placer_order_number, '0') IN (SELECT p0 FROM ris)) AS on_ris_without_zeros FROM his;" -c "SELECT placer_order_number, order_control, order_created_at FROM etl_orders WHERE placer_order_number IS NOT NULL ORDER BY order_created_at DESC NULLS LAST LIMIT 3;"
```

**18 Nov morning, done:** 0163 applied (top of schema_migrations under optimize.sql). Checklist 1:
the manual ETL and the 05:00 run all SUCCESS; audit open 194,241, lock 52,979, approve 29,948,
wetread 14,821, all from 1 Oct; `pacs_audit_version` 2, `original_ae_filled` and
`orders_header_filled` true. SJH US 1,361 (as expected). **SJH XA 232, not about 120:** US fell
563 (the 561 EPIQCVX), so the purge took about 3,385 XA and should have left about 129; about
100 XA unexplained. Breakdown by original AE asked.

**Morning checklist, 18 Nov (after the 05:00 ETL), ready to paste:**

1. What the ETL did (audit re-read, fills, purge):
   ```bash
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT job_name, status, end_time, records_processed, LEFT(error_message, 100) AS error FROM etl_job_log WHERE start_time >= now() - interval '8 hours' ORDER BY id;" -c "SELECT kind, COUNT(*) AS events, MIN(event_at)::date AS first_day, MAX(event_at)::date AS last_day FROM etl_pacs_audit_events GROUP BY 1;" -c "SELECT key, value FROM settings WHERE key LIKE 'pacs_audit_%' OR key LIKE 'original_ae_%' OR key = 'orders_header_filled' ORDER BY 1;" -c "SELECT study_modality, COUNT(*) FROM etl_didb_studies WHERE UPPER(TRIM(storing_ae)) = 'SJHCSAPWFMFIR' AND study_modality IN ('XA', 'US') GROUP BY 1;"
   ```
   Expect: audit kinds open, lock, approve, wetread from 1 Oct; `pacs_audit_version` 2,
   `original_ae_filled` and `orders_header_filled` true; SJH XA about 120 and US about 1,360
   (were 3,514 and 1,924 before the cardiology purge).
2. **Item 2: DONE 18 Nov**, 6 of 6 equal to the second. Kept for a later re-check
   (October was already regenerated on the audit, 18 Nov 01:02; no workbook needed). (a) On the server, picks 6 October ER studies spread over the
   month with RAYD's first open (Report 37's rule) and prints their accessions in quotes:
   ```bash
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "CREATE TEMP TABLE spot AS WITH role_lookup AS (SELECT DISTINCT ON (login_id) login_id, role FROM (SELECT UPPER(BTRIM(o.login_id)) AS login_id, LOWER(BTRIM(o.role)) AS role, 1 AS src_rank FROM pacs_user_role_override o WHERE o.login_id IS NOT NULL UNION ALL SELECT UPPER(BTRIM(g.login_id)), CASE LOWER(BTRIM(g.group_name)) WHEN 'mammography' THEN 'radiologists' ELSE LOWER(BTRIM(g.group_name)) END, 2 FROM std_pacs_user_groups g WHERE g.login_id IS NOT NULL AND LOWER(BTRIM(g.group_name)) IN ('radiologists', 'residents', 'mammography')) src ORDER BY login_id, src_rank, CASE role WHEN 'residents' THEN 0 ELSE 1 END), cases AS (SELECT s.accession_number AS accession, s.study_instance_uid, s.insert_time AS arrived, NTILE(6) OVER (ORDER BY s.insert_time) AS part, random() AS r FROM etl_didb_studies s WHERE s.insert_time >= '2026-10-01' AND s.insert_time < '2026-11-01' AND (UPPER(BTRIM(s.patient_location)) = 'ER' OR s.accession_number LIKE '2XE%') AND s.site_id = (SELECT id FROM sites WHERE is_default) AND COALESCE(s.study_modality, '') <> 'SR' AND s.accession_number IS NOT NULL AND s.study_instance_uid IS NOT NULL) SELECT DISTINCT ON (c.part) c.accession, c.arrived, ao.event_at AS rayd_first_open, ao.user_name AS opened_by FROM cases c LEFT JOIN LATERAL (SELECT a.event_at, a.user_name FROM etl_pacs_audit_events a JOIN role_lookup reader ON reader.login_id = UPPER(SPLIT_PART(a.user_name, '@', 1)) WHERE a.study_instance_uid = BTRIM(c.study_instance_uid) AND a.kind IN ('open', 'lock') ORDER BY a.event_at, a.log_dbid LIMIT 1) ao ON TRUE ORDER BY c.part, c.r;" -c "SELECT accession, arrived, rayd_first_open, opened_by FROM spot ORDER BY arrived;" -c "SELECT string_agg(quote_literal(accession), ', ' ORDER BY arrived) AS paste_into_oracle FROM spot;"
   ```
   (b) In SQL Developer on the PACS Oracle: `scripts/sql/report_37_first_open_spotcheck.sql`,
   replace `'ACC1', ... 'ACC6'` with the printed line, run. (c) Paste both outputs to Claude:
   the first reader row per accession on Oracle must equal RAYD's first open and login.
3. **Station clocks** (the audit time is the reading station's clock, operator): a login whose
   median offset is several minutes on every event has a wrong station clock.
   ```bash
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT user_name, COUNT(*) AS events, ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY off_min)::numeric, 1) AS median_offset_min FROM (SELECT user_name, (EXTRACT(EPOCH FROM event_at) - AVG(EXTRACT(EPOCH FROM event_at)) OVER (ORDER BY log_dbid ROWS BETWEEN 25 PRECEDING AND 25 FOLLOWING)) / 60 AS off_min FROM etl_pacs_audit_events WHERE event_at >= current_date - 2) t GROUP BY 1 HAVING COUNT(*) >= 10 ORDER BY ABS(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY off_min)) DESC LIMIT 15;"
   ```
4. **Item 9:** staff who left only through PACS (should be empty or only real leavers), then
   switch on:
   ```bash
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT name, logins, pacs_groups, pacs_status, left_reason FROM staff_status WHERE is_left AND left_reason <> 'Inactive on the RIS';"
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "UPDATE settings SET value = 'true' WHERE key = 'staff_left_hidden';"
   ```
5. **HIS duplicates at SJH** (both copies of a duplicated order should share the HIS order
   number, filled by the ETL of 17 Nov night):
   ```bash
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT s.order_control AS site, COUNT(*) AS still_scheduled_oct, COUNT(*) FILTER (WHERE EXISTS (SELECT 1 FROM etl_orders t WHERE t.placer_order_number = s.placer_order_number AND t.order_dbid <> s.order_dbid AND t.order_status = 'CM')) AS twin_done_same_his_number, COUNT(*) FILTER (WHERE s.placer_order_number IS NULL) AS no_his_number FROM etl_orders s WHERE s.order_status = 'scheduled' AND s.scheduled_datetime >= '2026-10-01' AND s.scheduled_datetime < '2026-11-01' GROUP BY 1;"
   ```
6. **Item 4, the two Siemens AEs** (the accession link may now reach their RIS exams; a RIS room
   for most of their exams confirms the link, then one `UPDATE aetitle_modality_map SET
   ris_aetitle = '<RIS AE>' WHERE aetitle IN (...)` in a migration):
   ```bash
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT UPPER(TRIM(s.storing_ae)) AS pacs_ae, COALESCE(UPPER(TRIM(p.performing_ae_title)), '(no RIS exam)') AS ris_ae, m.station_name AS ris_room, COUNT(DISTINCT s.study_db_uid) AS studies FROM etl_didb_studies s LEFT JOIN std_pps p ON p.study_db_uid = s.study_db_uid LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(m.aetitle)) = UPPER(TRIM(p.performing_ae_title)) WHERE UPPER(TRIM(s.storing_ae)) IN ('LEO22529','ARTIS121403','LAUMCWFM1AR') AND s.study_date >= current_date - 90 AND COALESCE(s.study_modality, '') <> 'SR' GROUP BY 1, 2, 3 ORDER BY 1, 4 DESC;"
   ```
7. **Item 14A: DONE 18 Nov**, 6 of 6 equal to the second. Kept for a later re-check
   (same three steps as item 2). (a) On the server, 6 signed RH
   studies of the last two weeks with RAYD's signature (first approval, `utils/sign_tat.py`):
   ```bash
   sudo docker exec rayd_db psql -U etl_user -d etl_db -c "CREATE TEMP TABLE spot AS WITH cases AS (SELECT s.accession_number AS accession, BTRIM(s.study_instance_uid) AS uid, s.insert_time AS arrived, NTILE(6) OVER (ORDER BY s.insert_time) AS part, random() AS r FROM etl_didb_studies s WHERE s.insert_time >= current_date - 14 AND s.insert_time < current_date - 1 AND s.site_id = (SELECT id FROM sites WHERE is_default) AND COALESCE(s.study_modality, '') <> 'SR' AND s.accession_number IS NOT NULL AND EXISTS (SELECT 1 FROM etl_pacs_audit_events e WHERE e.study_instance_uid = BTRIM(s.study_instance_uid) AND e.kind = 'approve')) SELECT DISTINCT ON (c.part) c.accession, c.arrived, sg.event_at AS rayd_signed_at, sg.user_name AS signed_by FROM cases c JOIN LATERAL (SELECT e.event_at, e.user_name FROM etl_pacs_audit_events e WHERE e.study_instance_uid = c.uid AND e.kind = 'approve' ORDER BY e.event_at, e.log_dbid LIMIT 1) sg ON TRUE ORDER BY c.part, c.r;" -c "SELECT accession, arrived, rayd_signed_at, signed_by FROM spot ORDER BY arrived;" -c "SELECT string_agg(quote_literal(accession), ', ' ORDER BY arrived) AS paste_into_oracle FROM spot;"
   ```
   (b) SQL Developer on the PACS Oracle: `scripts/sql/report_32_signature_spotcheck.sql`, replace
   `'ACC1', ... 'ACC6'` with the printed line, run. (c) The first "approve" row per accession must
   equal RAYD's signature time and login.

**Next builds (laptop):**
- **18 Nov: (a) and (c) below are built and deployed** (migrations 0164, 0165; details in item 13).
  **(b) built 18 Nov (migration 0166, not deployed):** production had 164 cath lab RIS steps (17 in
  90 days), its device row and 7 weekly schedule rows. The RIS steps, device and exceptions
  copies skip `CARDIOLOGY_AES`; 0166 deletes what is loaded (steps with their person references
  and site extension, the device row with its schedule and exceptions by cascade, the RIS rows
  naming it). Tests in `tests/test_cardiology_out.py`. Not done: the cath lab's RIS orders (no
  device on an order; about 6 a month). Left: (d).
- Thu 19 – Tue 24, **item 13 before the SJH move (deploy Thu 26, move Sat 28):** (a) device
  rule: a gateway study's device is `etl_didb_studies.original_storing_ae` (filled, 0159);
  LAUMCWFM1AR keeps itself as original AE, so its devices come from each exam's RIS room; read
  the six files that use the gateway AE titles first (utils/site_resolver.py,
  utils/report_filters.py, Report 22, the AI report, report_cache); decide view or column.
  Why it blocks SJH's reports (checked 18 Nov on the local SJH database, whose sample predates
  the original AE): 1,864 of 1,870 studies read modality "PACS" on device SJHCSAPWFMFIR; Report
  25 put them all on that one device (its turnaround sections leave PACS out). The move itself
  is ready (on production since 17 Nov; `tests/test_site_route.py` + `tests/test_site_databases.py`
  42 passed on 18 Nov).
  **(a) built 18 Nov (migration 0164, not deployed):** for a study through SJHCSAPWFMFIR or
  LAUMCWFM2FIR with an original AE, `storing_ae` = the scanner and the new `gateway_ae` = the
  gateway, at the nightly copy (`device_of`), the one-time fill, and the migration for what is
  loaded (then sites re-resolved: the scanner's mapping decides). All ~70 device joins read the
  scanner unchanged. Phase 2c reads `GATEWAY_STUDY_SQL`. LAUMCWFM1AR untouched. Undo: one
  UPDATE (in the migration's header). Tests: `tests/test_gateway_device.py`, Report 25 on SJH's
  database in `tests/test_site_databases.py` (device SJHCSAPWFMFIR/PACS → MR_SJH_T/MR).
  **Scanners behind the gateways (production, 18 Nov):** SJHCSAPWFMFIR: DR300_STORESCU 75,860,
  CM_CT_CMW_V1 30,506, KIZUNA 17,705, CANON_CXDI 9,826, AE_DBT 4,696, MAMMOPRISTINA 3,994,
  ZIEHM-SOLO 1,239, KIZUNA_GOC 623, AFFINITI 602, AFFINITI1 582, no AE 258, XVIMPORT 231,
  MEDISON 149, MEDISON-1 74, VIMS_AE 38, SENOIRIS 17, a few others; LAUMCWFM2FIR: ~560 studies
  2019–2026, mostly RH devices (DEFINIUM1 149, MR750W 101, ...), a few SJH ones.
  **Rule changed with it:** a study moves to its scanner only when the mapping knows it as a
  device (a modality other than PACS); XVIMPORT (import agent), VIMS_AE, AW, CBOGT02, SVSM and
  no AE stay on the gateway, as today, else SJH's Report 22/25 (mapped devices only) would lose
  them. `apply_gateway_devices` runs after every load, so a scanner mapped later moves the next
  night. 0164 maps KIZUNA_GOC (→ RIS KIZUNA, its earlier name), MEDISON (→ RIS MEDISON-1, its
  name since May 2024), AFFINITI50 (US, SJH), PHILIPSCARM (RF, SJH, link to RIS PHILIPS "C-Arm 2"
  to confirm).
  **Item 31 closed:** the 232 SJH XA are 231 imports (XVIMPORT) and 1 with no AE, not cardiology.
  **AE_DBT / SENOIRIS (RIS issuer, production 18 Nov):** AE_DBT is two machines under one AE
  title: stored directly it is RH's (3,632 of 3,644 on SAP_PROD orders), behind SJH's middleware
  SJH's (4,625 of 4,696 on SAP_SJH). Rule added: a study moves to its scanner only when the
  scanner's mapped site is the gateway's (or either has none); AE_DBT behind the middleware
  keeps it (SJH, modality PACS, as today). SENOIRIS is SJH's (all 9 direct, 14 of 17 behind the
  middleware on SAP_SJH): 0164 maps it to SJH, so its 9 direct studies leave RH's reports.
  **Deployed 18 Nov (0164, 0165), checked:** SJHCSAPWFMFIR 141,186 on their scanner, 5,227 left;
  LAUMCWFM2FIR 476 and 84, exactly as expected below. update.sh took the app's migration lock
  (item 34).
  **Expected on production after 0164** (non-SR studies): SJHCSAPWFMFIR about 141,200 on their
  scanner, about 5,230 left on it (AE_DBT 4,696, no AE 258, XVIMPORT 231, VIMS_AE 38, 4 others);
  LAUMCWFM2FIR 476 on their scanner (RH devices), 84 left (SJH devices 53, no AE 30, SVSM 1). RH
  totals change by a handful in 2021–2025 (SENO1 +10 and AE_DBT +2 behind LAUMCWFM2FIR, both on
  RH RIS orders; SENOIRIS −9).
  **Fixed 18 Nov afternoon (not deployed):** 0164 put TERRA2's 5 cardiology studies behind
  LAUMCWFM2FIR on RH's XA device TERRA2. The excluded list (`EXCLUDED_AES`: LAUMC, SVSM and the
  dedicated cardiology/vascular AEs) now also counts as a gateway's original AE, at the copy and
  in the nightly purge: TERRA2's 5 and SVSM's 2 duplicates go at the first ETL after the deploy.
  **The BRAYN console reads the main database whatever site is picked** (`site_db.MAIN_BLUEPRINTS`),
  so it keeps working once SJH's database is on (part of 13d).
  **(c) built 18 Nov (migration 0165, not deployed):** the rh views keep the site each database
  serves (`rayd_served_site_id()`, written into the views as a number when they are rebuilt, since
  Report Composer's role cannot read settings), so SJH's database gets the same rules; requests
  on a site database read through them (`site_db._install_hooks` installs `rh_scope`); BRAYN's
  placeholder list is a shared table (`@shared_write` on the console's two writes, 15-minute
  sync). Found on the way: in SJH's database the views kept RH, so **Report Composer on SJH saw
  0 studies**. Laptop after 0164+0165: SJH database 1,870 studies through the views (was 0),
  Report Composer 1,870 (was 0), orders 2,800 → 2,182 (618 HIS duplicates out); main database
  unchanged. Tests: `tests/test_site_databases.py` (SJH's rows through the same rules).
  Staff who left was already per database (`staff_status.refresh_all`); the switch
  (`staff_left_hidden`) is per database, so SJH's is switched on Report 39 with SJH picked.
  (b) the cath lab's RIS side (AZURION orders and steps) out, as its PACS studies are. (c) **SJH's
  own database has no rh views**: placeholders (0151), staff who left (0157) and HIS duplicate
  orders (0162) do not apply there yet; give the site databases the same rules before the move.
  (d) 13d BRAYN routing by site (operator walkthrough).
- Mon 23 – Wed 25, **item 21** (patient schedule lead time report; booked =
  `etl_orders.order_created_at`, filled 0160), deploy Thu 26.
- Later: item 1's Report 27 tab once Mirth forwards the ORMs (match on
  `etl_orders.placer_order_number` = ORC-2); item 30 (amended reports) after the chief
  radiologist.

**Waiting on the operator:** SJH's mail relay, sender address and domains (for the move, Sat 28);
the test patient ID (item 19); the PACS DICOM node list (item 4,
optional now); Tanios Jalkh and Jessica Saad's PACS account (item 9, with the manager); the
chief radiologist on item 30 (amendments), item 5 (ORU severity) and the `@sj` logins; Mirth
forwarding the ORMs (item 1); CRN go-live steps (item 20).

**Pending table (detailed), 19 Nov evening:**

| # | Item | Where we are | Waits on | When |
|---|------|--------------|----------|------|
| 9 | Staff who left | deployed (0157, 0158), switch off; **19 Nov: nobody left by PACS alone** (0 rows), only people inactive on the RIS | operator: press "Show them as Former staff" on Report 39 (RH; SJH's after the move); Tanios Jalkh; Jessica Saad's PACS account | 19 Nov |
| 4 | RIS room names | done (0161, 6 links live). 19 Nov, 90 days: ARTIS121403 = 18 exams booked on TERRA (GE Innova), 2 on INTERAET (Siemens Artis Q), 11 none; LEO22529 = 25 TERRA, 7 INTERAET, 12 none (likely a Siemens Leonardo workstation serving both rooms). **Decided 19 Nov evening (operator): ARTIS121403 → TERRA by its bookings (migration 0171, built, reads "Interventional Radiology - Innova 3131 (GE)", IR-1); LEO22529 stays unlinked** | deploy 0171 | next deploy |
| 13 | SJH in its own database | RIS steps linked by accession; cardiology out; **built 18 Nov: device rule (0164)**, a gateway study's device is its mapped scanner, 4 scanners mapped; **SJH's database gets RH's rules (0165)**, fixing Report Composer on SJH (saw 0) | **0164, 0165, 0166 deployed and checked 18 Nov** (cath lab: 0 steps, 0 device rows); BRAYN console main-only and TERRA2/SVSM behind the gateway out: deployed 19 Nov (0 left); PHILIPSCARM = C-Arm 2?; 13d (BRAYN routing, operator walkthrough); move Sat 28 | move 28–29 |
| 21 | Patient schedule lead time | **Report 40 deployed 18 Nov** (0167); October: 6,316 exams, every one with a booking time (earliest 13 Aug) | operator: October's median and same-day share look right? | 18–19 Nov |
| 1 | HIS vs RIS orders | **Report 27 tab deployed 19 Nov**. 18 Nov's HIS orders: 243 RH, 165 SJH on the RIS; the 14 not on the RIS were all cancelled on the HIS. **The HIS names the hospital: PV1-3.7 = 1000 RH, 2000 SJH**; SJH locations end in -J. Built 19 Nov: an order not on the RIS takes that hospital. **Only billed orders count (operator, 19 Nov): an order the HIS sent as new (ORC-1 NW)**; one seen only as changes (RQ) is counted aside, a billed one cancelled later still counts. (No billing segment in the messages; the only "R" is ORC-7.6, the HL7 priority, not used). **Also 19 Nov:** runs only on Run Analysis (tab links fill the dates, d_start/d_end); a **Room** breakdown, the default view: HIS procedure code -> RIS catalogue (procedure_duration_map) -> MODALITY_SCHEDULE (ris_modality_schedule_stage) -> the RIS device's room, the order's hospital only. Production: the lookup knows 703 of 728 codes but 673 are bookable in several rooms, so (operator) **an order performed on the RIS takes the room the RIS used** (rpt.exams.room), only one not performed yet takes the lookup. **MRI check against the RIS app (18 Nov, operator's worklist export, 2 MRI rooms, performed that day, 34 exams):** 17 common; the RIS's 17 more were all ordered 07:07–11:25, before the HIS feed began (11:32); RAYD's 22 more were 19 RQ-only future bookings, 1 requested and 2 cancelled (none billed: the NW filter removes them) and 1 billed evening order still scheduled. The HIS sends NW on the exam/billing day, future bookings come as RQ: billed orders on a day line up with the RIS's exams that day. No bug. RAYD's own RIS copy rebuilds that list exactly (std_pps on the 2 MRI rooms, performed 18 Nov -> exam done -> order): 34 exams, 17 with a billed HIS order the same day, 17 with no HIS message **Rooms one by one (operator, 19 Nov):** one room per order: performed = the room the RIS used; not performed yet = the room the hospital performed that procedure in most over 90 days (std_pps), else its only bookable room, else "Room not decided"; each room row downloads its own Excel. **Booked room (19 Nov evening, migration 0172, built):** an order not performed yet takes the room the RIS booked (SPS.MODALITY_KEY; 99.6 % of done exams were performed on their booked device), the 90-day guess only when not booked | deploy; 20 Nov after 05:00: the same check for 19 Nov, the first full day (command in the 19 Nov reply) | 20 Nov |
| 17 | R2I and BRAYN switch-on checks | RIS feed live 18 Nov. **First day (19 Nov):** BRAYN held 225 RIS (SC/A unknown: no study ever "arrived") and 589 HIS messages (RQ / CA with SAP codes ^E000x), PACS FAP/AAP unknown; it links HIS orders to RIS events by HIS number (344 of 489 studies). **Built 19 Nov (migration 0170):** RIS SC/A = arrived, HIS RQ/* = ordered, CA/* = cancelled (wildcard status in `brayn.resolve_status`), FAP/AAP = final | deploy; BRAYN console Re-check; then switch on STALLED_*, SKIPPED_RUNG, ORPHAN_EVENT (ORPHAN_ORDER after a look) | 19–20 Nov |
| 10 | Gateways | SJH and LAUMCWFM2FIR from the original AE; LAUMCWFM1AR from the RIS | built with 13 | with 13 |
| 30 | Amended reports | AAP = an amendment after the approval (FAP) | chief radiologist | on hold |
| 18 | ORU final-only | no preliminary status exists: nothing to filter | close with 30 | with 30 |
| 19 | Placeholders via BRAYN | done in code | test patient ID | when given |
| 20 | CRN go-live, this month | email to SMS + hospital name deployed | Email Server, gateway + firewall, fallback contact, wording, test, switch on | through Nov |
| 5 | ORU severity + `@sj` logins | open | chief radiologist | blocked |
| 8 | Super Report residents by wet read | wet reads copied | — | December |
| 14 | Radiologist TAT and counts from PACS (rest) | turnaround card live | 14A/14B validated | December |
| 35 | Report AI forecasting revamp (operator 18 Nov: a straight line can't follow weekday/weekend, Ramadan, Christmas) | **steps 1–4 done, step 5 on the laptop 18 Nov.** Built: migration 0169 (`ai_calendar` seeded 2019–2028 and corrected from the data, `ai_forecast`, `ai_forecast_run`, `ai_forecast_check`), `utils/forecasting.py` (Prophet + sequential correction, fallback, referrer share test), nightly job 06:30 per site + first training 3 min after start, Report AI reads the stored forecasts (range band, holidays, calendar editor, Retrain), `prophet==1.5.0`, Dockerfile pip retries; 28 new tests, full suite 1,329 passed. Trial on the production export: daily error 10.5 % (days 2–14), 11.5 % (31–90), holidays 25.7 %, straight line 62–75 % on the same replays; LSTM tested too: next day 13.7 % but 18.5 % at 31–90 days, not used. Trial page: claude.ai/artifact/DyMeshmJxSnPouuTeJcAFP. **Deployed 19 Nov** with `scripts/update_offline.sh` (Docker Hub blocked from the server, auth.docker.io timeout; image built on top of the running one, prophet from PyPI): 31 series trained with Prophet, calendar 237 rows. Referrer tab redone the same day at the operator's request (real counts, last 13 weeks vs the same weeks a year earlier, graded from 10 %; acc22072) | deploy with update.sh (fixed 19 Nov, below); operator: is **Mon 23 Nov** a holiday (calendar says yes); storage capacity 70,000 GB right? | 19–20 Nov |
| 36 | Every report slow (operator 19 Nov ~00:30) | Cause: a "Rebuild clusters" on the ORU page (18 Nov 22:46, job 21) made all 508,352 ORU reports stale; the NLP worker's re-score scanned past every report already done for each next chunk (7 reports/s instead of ~100, rayd_nlp 100 % CPU, Postgres 113 %). Operator stopped rayd_nlp. **Fixed:** the pass walks down the ids from where it stopped, new reports picked up at the top, a pause between chunks, nice 10 (tests/test_nlp_scoring_pass.py). Report 29: no query on page open, totals from SQL instead of one row per day, Chart.js pinned (also Report 30). **update.sh:** the server has no route to Cloudflare (auth.docker.io, 1.1.1.1 time out; registry-1 on AWS answers); `/etc/docker/daemon.json` now lists `"registry-mirrors": ["https://mirror.gcr.io"]` (reloaded, no restart); update.sh pulls the base image first and says what to do if it cannot; `scripts/update_offline.sh` removed | `sudo bash update.sh LAUMC` (rebuilds and restarts rayd_nlp with the fix); IT/ISP: no route to Cloudflare from the server | 19 Nov |

Done: 2, 3, 4 (minus 2 AEs), 6, 7, 10, 11, 12, 14A, 14B, 15, 16, 19 (code), 21, 22–29, 31, 32, 34;
13a, 13b, 13c deployed 18 Nov; the RIS feed fix (0168); item 1 built (first check 18 Nov exact);
9 deployed (switch pending); 33 fixed (reload pending).

---

## Deadline and sessions

- **Deadline for this list: 2026-11-30.** Item 2 (first open) has its own deadline, 2026-11-20.
- **Plan to 30 November (set 2026-11-17):**

  | When | Server (operator) | Laptop (build) |
  |---|---|---|
  | Tue 17 – Wed 18 | item 2 timing query, PACS account, grant; item 29 check; **deploy** (0154, 0155, CRN, item 6, item 2); **Wed 18 deploy** (0156–0161) | 13b move script; 14A/14B; items 9, 4, 31, groundwork 1/21 (all built 17 Nov) |
  | Thu 19 – Fri 20 | 05:00 copies the audit from 1 Oct; regenerate Oct/Nov in Report 37; spot-check (**item 2 due Fri**); cardiology purge and 14A/14B checks | 13: SJH devices from the original storing AE (device rule), the cath lab's RIS side |
  | Mon 23 – Wed 25 | — | **item 21**, patient schedule lead time report (operator, 17 Nov: add it) |
  | Thu 26 | deploy item 13's device rule and item 21 | — |
  | Sat 28 – Sun 29 | **13b on production**: copy SJH, compare counts, delete from RH, SJH's first ETL | on call |
  | through Nov | CRN go-live on site: Email Server, CRN gateway + firewall, fallback contact, wording, test, switch on | — |
- **Deployed 2026-11-17 night (0157–0162), then a manual ETL (23:58–00:23, no failures):**
  original storing AE filled on 187,065 middleware studies; 3,948 cardiology studies purged
  (estimate 3,950); HIS order number and booking time filled on 906,623 older orders; RIS steps
  linked to PACS by accession 74,832 (+50 in the final pass; 336 by UID): SJH's CT and about
  25,000 steps of other devices that write their own study UID; staff status rebuilt (480).
  Left for 18 Nov: the check line (audit events, settings, SJH XA/US), regenerate October in
  Report 37, the HIS-number twin query, the staff PACS check then switch item 9 on.
- **Bug found 2026-11-18 (Report 27, RIS vs PACS card: 0 RIS exams every month):**
  `etl_orders.site_id` was never filled (the orders copy never set it; the site resolution does
  PACS studies only), and the card keeps this site's orders by it; `std_reports.site_id`,
  inherited from the order, was empty too (also Report 27's export site and the Super Report's
  order site filter). Migration 0163 fills both from the RIS issuer (SAP_PROD = RH, SAP_SJH =
  SJH); the orders copy sets it every night. Test: `tests/test_report_27_hourly.py`.
- **Operator's answers, 2026-11-17 evening** (to the questions drafted for the system admin):
  - Item 2 readers: PACS groups radiologists, residents **and mammography** (built: mammography
    counts as radiologists in `utils/pacs_roles.py`); cardiologists are out of scope.
  - Items 2/14: the 15-minute grace only keeps a re-sign from becoming an addendum; reading the
    signature from the audit is right. **The audit time is the reading station's clock**, not
    the server's: check per login that stations agree ("Where we stopped", checklist 3, run after
    the first copy).
  - Item 9: a leaver is set inactive on both systems by hand; either one inactive = left (as
    built). PACS locks an account after wrong passwords: migration 0158 counts only statuses in
    `settings.staff_pacs_left_statuses` (SUSPENDED, DISABLED, INACTIVE, DELETED). Jessica Saad
    left (now at Intermedic): her PACS RadAdmin account is still active. Tanios Jalkh: the
    operator checks with the new manager. The AAA/JJJ/YYY/ZZZ, LDAP and vendor accounts are tests.
  - `@sj` logins signing RH studies: open, for the chief radiologist.
  - Item 4: the operator sends the PACS DICOM node list to verify the AE pairs. Idle devices:
    our homework first (biomedical is slow).
  - Item 10: look at each gateway alone, from sample accessions, then escalate; most are PACS
    internal services.
  - Item 1: match on ORC-2 (confirmed). Item 21: "booked" = `ORDERS.CREATED_ON_DATE`.
    Item 7: the status is Scheduled (key in the lookup table RAYD has).
  - Item 19: one test patient ID, from the operator on 18 Nov. Item 18: the operator checks
    `FAP` on 18 Nov, from sample accessions.
  - **Production, 17 Nov evening:** the ORUs BRAYN archived carry OBR-25 `FAP` (4,241) or `AAP`
    (11), no preliminary status: the RIS appears to send approved reports only (AAP may be an
    addendum; check with OBR-3 accessions against the PACS addendum flag). `hl7_study_events`
    holds no ORU rows on LAUMC (no projector), so accessions come from OBR-3. Gateways, 90 days:
    SJHCSAPWFMFIR 9,899 studies, every modality (all of SJH arrives through it, so SJH's own
    database will see one device unless the real station is found); LAUMCWFM1AR 94 (hybrid,
    NM, RF; counted aside in Report 22); LAUMCWFM2FIR 7 (CT, MR, last 13 Oct); NONDICOMAGENT 1
    (OT); the other 8 sent nothing. The station clock check returned nothing: the first audit
    copy runs at 05:00 on 18 Nov.
  - **Second round, 17 Nov:** AAP is not tied to the PACS addendum flag (2 of 11 AAP, 2 of 4,240
    FAP; PACS rarely sets the flag), so AAP's meaning is still open; no preliminary status in
    any case. PACS `DIDB_SERIESES.STATION_NAME` is empty on production too: the device behind a
    gateway cannot come from PACS. **It comes from the RIS:** linking each PACS study to the RIS
    exam (`std_pps.study_db_uid`) gives the room that performed it. Laptop sample: MR750W →
    GEHCGEHC (149 of 155), MR450W → MR45W (116 of 123), AWPETCT → BAY87CT (47/47), BAY85CT →
    BAY87CT (19/19, the PET-CT's CT), AWS → CTHD (13/13); LAUMCWFM1AR carries several devices
    (CARM3-VX, SPECT-CT, IR-1). LEO22529 and ARTIS121403 have no RIS exam linked; both carry the
    institution "Lebanese American University", used by no other device: one Siemens system,
    IR2-NX (INTERAET) with its Leonardo workstation. AWPETCT also holds a few outside PET-CTs
    (St George, Hotel Dieu de France).
    **Production, 90 days (17 Nov):** MR750W → MRI 3T 902 of 961 linked exams (94 %), MR450W →
    MRI 1.5T 766 of 810 (95 %), AWPETCT → PET-CT 308/308, BAY85CT → PET-CT 130/132, AWS → CTHD
    43/43, SYMBIANET → SPECT-CT 6/6. About 5 % of MR exams are on the other MRI's room in the RIS
    (59 + 44): the RIS room is not updated when a patient moves scanner, so RIS-side device
    figures misplace them. LEO22529 (45) and ARTIS121403 (29) have no RIS exam at all.
    LAUMCWFM1AR: CARM3-VX 46, SPECT-CT 7, IR-1 2, none 39. SJHCSAPWFMFIR: Shimadzu XR/fluoro
    4,863, MRI Kizuna 1,261, mobile XR 585, mammo 449, US 104, Azurion 12, C-arm 2, **no RIS exam
    2,623 (26 %)**; SJH's CT is not among the linked rooms.
    AAP: 5 of 11 follow an FAP of the same accession (same day to 11 days later); the other 6
    are older accessions whose FAP may predate the archive: AAP is likely an amended report
    after approval. RAYD keeps the first ORU of an accession (fill-only), so an amendment's
    text never reaches the ORU tab: a decision for the operator.
    **Explained (manager via operator, 17 Nov):** MRI exams are booked on the 3T and some are
    done on the 1.5T without changing the RIS room: that is the 44 on the 1.5T scanner with the
    3T room. The 59 the other way (booked 1.5T, done on the 3T) are the same habit reversed.
    So the PACS AE title is the scanner, the RIS room is the booking: device figures follow
    the PACS AE wherever it is a real device (rule for the item 4 build).
    **SJH CT, production 17 Nov (corrects the laptop sample, which exports RIS steps only through
    a linked study and so hid this):** the RIS holds 49,742 performed steps for SJH's CT
    (CM_CT_CMW_V1), but its PACS studies of the last 90 days (2,219) link to none of them; their
    RIS orders are there (2,210, completed, exam done recorded). RIS steps link to PACS by Study
    Instance UID only (`etl_ris_pps.py`): either the CT's study UIDs differ from the RIS's or the
    link broke at some date. Until fixed, SJH CT has no technologist, scan start or room per
    exam. Diagnosed 17 Nov (per month: steps, with UID, linked, UID found in PACS; and whether
    order → arrival → step reaches them by accession); result below.
    **Result:** never linked, all year (every step has a UID, none is in PACS): the CT writes its
    own study UID (Canon root 1.2.392.200036.9116) instead of the RIS's (1.2.840.113564...
    <accession>). 2,208 of 2,219 are reached by accession. **Built 2026-11-17:** the RIS step
    link falls back to the order's accession when it names exactly one non-SR PACS study (a
    gateway's 'PACS' mapping no longer hides the dose report), and runs again after every phase
    (`etl_ris_pps.py`, `tests/test_pps_study_link.py`).
    **Devices behind SJH's middleware (operator):** SJH studies reach PACS through the
    SJHCSAPWFMFIR middleware; the real device is `MEDISTORE.DIDB_STUDIES.ORIGINAL_STORING_AE`,
    which RAYD does not copy yet. Plan: copy it nightly (and once for the gateway studies
    already loaded), and take the device from it when the storing AE is a gateway; it should
    also name LAUMCWFM1AR's devices. Waits on one Oracle query showing what it holds.
    **Oracle, last ~60,000 studies (17 Nov):** behind SJH's middleware the original AE is the
    real device for all but 17 studies: DR300_StoreSCU 6,306, CM_CT_CMW_V1 2,758, kizuna 1,628,
    EPIQCVX 1,472, AFFINITI1 1,412, AFFINITI 941, CANON_CXDI 745, MAMMOPRISTINA 560, AZURION 339,
    MEDISON 31. All are RIS AE titles except EPIQCVX (Philips EPIQ CVx, cardiac echo, not on the
    RIS: cardiology) and MEDISON (the RIS has MEDISON-1). AZURION is SJH's cath lab: 339 studies,
    12 with a RIS exam (the XA with no accession). LAUMCWFM2FIR names MR450W, ct99, CTHD.
    LAUMCWFM1AR keeps itself as original AE (422): its devices come from the RIS exam only.
    ARTIS121403, LEO22529, AWPETCT, AWS, BAY85CT store directly. SVSM (outside studies from CDs:
    Italian, French and other hospitals' devices) is already left out by the study ETL (operator,
    2026-07-27).
    **Plan (next session, with 13b, deploy Thu 26 before the move):** copy ORIGINAL_STORING_AE
    nightly plus a one-time fill of the gateway studies already loaded (chunked in the nightly
    ETL, no extra PACS job); device = original AE for gateway studies; links MR750W → GEHCGEHC,
    MR450W → MR45W, AWPETCT and BAY85CT → BAY87CT, AWS → CTHD, SYMBIANET → SYMBIA, MEDISON →
    MEDISON-1; LAUMCWFM1AR per exam from its RIS room. The mechanism (view or column) after
    reading the six files that use the gateway AE titles (site resolver, report filters,
    Report 22, AI report). ~1.5–2 days.
    **Item 4 closed 2026-11-17 (migration 0161):** `aetitle_modality_map.ris_aetitle` links a PACS
    AE title to the RIS device it is; `rayd_apply_room_links()` copies that device's room name,
    code and site (never the modality), at the migration and after every nightly RIS copy, and
    adds " · <AE>" where two PACS AEs share the room. Seeded: MR750W → GEHCGEHC, MR450W → MR45W,
    AWPETCT and BAY85CT → BAY87CT, AWS → CTHD, SYMBIANET → SYMBIA (migration 0083's descriptions
    had already named three). Open: LEO22529 and ARTIS121403, likely IR2-NX (INTERAET): Q1 again
    after the 18 Nov deploy, or the DICOM node list; then one UPDATE of ris_aetitle. The 20 idle
    devices send nothing and need nothing. SJH's devices continue in item 13. After the 18 Nov deploy, re-run Q1 for ARTIS121403 and
    LEO22529: the accession link may now reach their RIS exams (IR2-NX).
    **Cardiology out (operator, 17 Nov: "leave cardiology out, filter them from ETL level";
    the cath lab "is sending now to CVIS") — built the same night (migration 0159):**
    `etl_didb_studies.original_storing_ae` is copied nightly; the study copy skips EPIQCVX and
    AZURION as storing or original AE (NULL-guarded); the gateway studies already loaded get the
    column once (PACS read by study ID ranges, resumable, settings `original_ae_filled*`), then
    `purge_cardiology` deletes their cardiology studies (RIS steps unlinked first). AZURION7FLEXARM
    (Rizk's hybrid OR) stays. Tests: `tests/test_cardiology_out.py`. The first night after the
    deploy logs "N cardiology studies purged".
    **On PACS (Oracle, 17 Nov):** AZURION 3,396 studies (Aug 2021 – today, XA); EPIQCVX 14,993,
    of which 14,432 are labelled SJH_CARD/CARD (already removed by Phase 2c) and 561 are labelled
    US (Jul 2021 – Apr 2022, before the echo was relabelled: in RAYD today). RAYD baseline, SJH
    middleware: XA 3,514, US 1,924. **Expected after the first night:** about 3,950 purged; SJH
    XA down to about 120, US to about 1,360. Left for later: the cath lab's few RIS steps (about
    12 in 90 days) still count in RIS-side device figures. SJH XA with
    no accession (241 in 90 days), institution spelled "LAU MC - SJH": no RIS order at all,
    likely the cath lab doing cardiology outside the radiology RIS (cardiology is out of scope;
    Phase 2c purges only CARD-family modalities).
    **Plan for item 4 (next session):** (a) a link PACS AE → RIS room, proposed from that
    evidence (one RIS room for ≥ 90 % of a PACS AE's exams) and confirmed on the Mapping page,
    which the nightly RIS copy follows (~0.5–1 day); (b) gateways (LAUMCWFM1AR, LAUMCWFM2FIR,
    SJH's SJHCSAPWFMFIR): the device of each exam from its RIS performed step, needed before
    SJH's database has device reports (1–2 days, with item 13).
- **Monday 2026-11-16, 10:00: run the two room-name queries (item 4)** and compare the RIS
  room names with the labels RAYD shows. Then a working session on the PACS audit table
  (item 2). Sessions start at 9:30.

  **Item 2, finding the audit table that records opens.** First, with any login:
  `scripts/sql/pacs_first_open_finder.sql` (open an old study, then it searches every table's
  rows of the last 20 minutes for that accession and login). Then, if needed (PACS Oracle, a DBA login: RAYD's
  account cannot see `AUDITING` or `AUDIT_OFFLINE`, checked 2026-11-05; run by a person in
  SQL Developer, once). A–C read the data dictionary only, no load:
  ```sql
  -- A. the audit tables and their size
  SELECT owner, table_name, num_rows, last_analyzed FROM dba_tables
  WHERE owner IN ('AUDITING', 'AUDIT_OFFLINE') ORDER BY num_rows DESC NULLS LAST;

  -- B. their columns
  SELECT owner, table_name, column_name, data_type FROM dba_tab_columns
  WHERE owner IN ('AUDITING', 'AUDIT_OFFLINE') ORDER BY owner, table_name, column_id;

  -- C. time columns that lead an index (the only ones D reads)
  SELECT ic.table_owner, ic.table_name, ic.column_name, ic.index_name
  FROM dba_ind_columns ic
  JOIN dba_tab_columns c ON c.owner = ic.table_owner AND c.table_name = ic.table_name
                        AND c.column_name = ic.column_name
  WHERE ic.table_owner IN ('AUDITING', 'AUDIT_OFFLINE') AND ic.column_position = 1
    AND (c.data_type = 'DATE' OR c.data_type LIKE 'TIMESTAMP%');
  ```
  D, the live test: someone opens a known study in the PACS viewer; note the exact time, the
  accession and the login. Within 5 minutes, count each audit table's rows of the last 10
  minutes, through indexed time columns only:
  ```sql
  SET SERVEROUTPUT ON
  DECLARE n NUMBER;
  BEGIN
    FOR c IN (SELECT DISTINCT ic.table_owner o, ic.table_name t, ic.column_name col
              FROM dba_ind_columns ic
              JOIN dba_tab_columns tc ON tc.owner = ic.table_owner AND tc.table_name = ic.table_name
                                     AND tc.column_name = ic.column_name
              WHERE ic.table_owner IN ('AUDITING', 'AUDIT_OFFLINE') AND ic.column_position = 1
                AND (tc.data_type = 'DATE' OR tc.data_type LIKE 'TIMESTAMP%')) LOOP
      BEGIN
        EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM "' || c.o || '"."' || c.t || '" WHERE "' || c.col
                          || '" > SYSDATE - 10/1440' INTO n;
        IF n > 0 THEN DBMS_OUTPUT.PUT_LINE(c.o || '.' || c.t || '.' || c.col || ': ' || n); END IF;
      EXCEPTION WHEN OTHERS THEN DBMS_OUTPUT.PUT_LINE(c.o || '.' || c.t || ': ' || SQLERRM);
      END;
    END LOOP;
  END;
  /
  ```
  E. For each table D names: `SELECT * FROM <owner>.<table> WHERE <column> > SYSDATE - 10/1440
  ORDER BY <column>;` and look for the open: accession or study UID, login, time.

  RIS Oracle (the query `ETL_JOBS/etl_ris_modality.py` runs; `ORDER BY` added for reading):
  ```sql
  SELECT m.MODALITY_KEY, m.AE_TITLE, m.CODE, m.DESCRIPTION, m.STATION_NAME,
         m.ORG_STRUCTURE_KEY, m.ACTIVE, mt.CODE AS MODALITY_TYPE_CODE
  FROM MODALITY m
  LEFT JOIN MODALITY_TYPE mt ON mt.MODALITY_TYPE_KEY = m.MODALITY_TYPE_KEY
  ORDER BY m.AE_TITLE;
  ```
  `STATION_NAME` → room name, `CODE` → room code, `ORG_STRUCTURE_KEY` → site,
  `MODALITY_TYPE.CODE` → modality.

  RAYD Postgres (what is stored, and the label shown on screen):
  ```sql
  SELECT aetitle, room_code, station_name, room_name, display_aetitle, modality, site_id, active,
         COALESCE(NULLIF(BTRIM(display_aetitle),''), NULLIF(BTRIM(room_name),''),
                  NULLIF(BTRIM(station_name),''), aetitle) AS label_on_screen
  FROM aetitle_modality_map ORDER BY aetitle;
  ```
- **Monday too, item 19: find the test patients.** Names stay in Oracle; only the patient IDs
  are typed on the BRAYN console (Settings → Placeholder records). Review the list by hand:
  `%TEST%` also catches real surnames.
  ```sql
  -- RIS Oracle: test patients and their patient IDs
  SELECT pil.PATIENT_ID, pil.IS_PRIMARY, per.LAST_NAME, per.FIRST_NAME
  FROM PATIENT p
  JOIN PERSON per ON per.PERSON_KEY = p.PATIENT_PERSON_KEY
  JOIN PATIENT_ID_LIST pil ON pil.PATIENT_PERSON_KEY = p.PATIENT_PERSON_KEY
  WHERE UPPER(per.LAST_NAME) LIKE '%TEST%' OR UPPER(per.FIRST_NAME) LIKE '%TEST%'
     OR UPPER(per.LAST_NAME) LIKE '%PHANTOM%' OR UPPER(per.LAST_NAME) IN ('QA', 'DUMMY')
  ORDER BY per.LAST_NAME, pil.PATIENT_ID;

  -- PACS Oracle: the same on PACS (QA images sent with no RIS order have only this ID)
  SELECT p.ID, p.LAST_NAME, p.FIRST_NAME, p.NUMBER_OF_PATIENT_STUDIES
  FROM MEDISTORE.DIDB_PATIENTS p
  WHERE UPPER(p.LAST_NAME) LIKE '%TEST%' OR UPPER(p.FIRST_NAME) LIKE '%TEST%'
     OR UPPER(p.LAST_NAME) LIKE '%PHANTOM%' OR UPPER(p.LAST_NAME) IN ('QA', 'DUMMY')
  ORDER BY p.NUMBER_OF_PATIENT_STUDIES DESC;
  ```
  After deploy, the console's "Reaches" column shows how many studies each record touches.
  If "Referring, Generic" reaches 0 studies, PACS spells it differently. Find the spelling on
  RAYD Postgres and correct the name on the console:
  ```sql
  SELECT referring_physician_last_name, referring_physician_first_name, COUNT(*)
  FROM etl_didb_studies
  WHERE referring_physician_last_name ILIKE '%generic%' OR referring_physician_first_name ILIKE '%generic%'
     OR referring_physician_last_name ILIKE '%referring%'
  GROUP BY 1, 2 ORDER BY 3 DESC;
  ```
- **Monday too, item 27 (read-only):** the one table outside HL7 with a patient name column
  (the HL7 tables may hold names, operator 2026-11-15).
  ```sql
  SELECT COUNT(*) FILTER (WHERE NULLIF(BTRIM(patient_name), '') IS NOT NULL) AS with_name, COUNT(*) AS total
  FROM cd_print_log;
  ```
  Optional, for the laptop (item 28): a pseudonymised sample, read-only on the server (the
  first version hung on `hl7_oru_reports`; fixed 2026-11-15, copy the script in again).
  ```bash
  docker cp scripts/sample_data/export_sample.py rayd_service:/tmp/
  docker exec rayd_service python /tmp/export_sample.py --from 2026-10-01 --to 2026-10-14
  docker cp rayd_service:/tmp/rayd_sample.tar.gz .
  docker exec rayd_service rm /tmp/rayd_sample.tar.gz /tmp/export_sample.py
  ```
- **Tuesday 2026-11-17, from 9:30:** double-check session on Report 27 Order Status Mix,
  mainly the scheduled status (item 7); a session on the PACS user columns in
  `MEDILINK.SECM_USERS` (item 9); and finding the RIS column that holds ORC-2 (item 1).

## Estimates (2026-11-14)

Working days. A day is one working day of building, with the operator available for
questions; validation days need the operator (and Oracle queries he runs). Waiting on others
(Mirth forwarding, the chief radiologist, the vendor) is not counted. Oracle backfills run
only at weekends, which can add calendar time.

| # | Item | Difficulty | Analysis | Build + tests | Validation | Total | Waits on |
|---|---|---|---|---|---|---|---|
| 1 | HIS vs RIS orders (Report 27) | Medium | 0.5–1 | 2–3 | 0.5–1 | 3–5 | Mirth ORM forwarding; RIS column for ORC-2 |
| 2 | First open from PACS audit (due 2026-11-20) — audit found and proven, built, **deployed** 2026-11-17 | High | 1–2 | 2–3 | 0.5–1 | 3.5–6 | the 05:00 copy of 18 Nov; regenerate October |
| 3 | Report 22 AE filter + stress test of all filters — **done** | Medium | 0.5 | 3–4 | 0.5 | 4–5 | — |
| 4 | RIS room names everywhere — **done** 2026-11-17 (room links, migration 0161; SJH's devices behind its middleware continue in item 13) | Medium | 0.5 | 3–4 | 0.5–1 | 4–5.5 | confirm LEO22529 and ARTIS121403 (IR2-NX?) |
| 5 | ORU severity on a standard | Medium | 1–2 | 2–3 | 1–2 | 4–7 | chief radiologist |
| 6 | Report 27 hourly load, scheduled vs started — **done** ("started" = the RIS performed step's start) | Low | 0.25 | 0.5–1 | 0.25 | 1–1.5 | — |
| 7 | Report 27 status mix check — **done** 2026-11-17 (tied out per RIS status; differences = changes after the 05:00 copy) | Low–Medium | 0.5 | 0–2 | 0.5 | 1–3 | — |
| 8 | Super Report residents by wet read (PACS) | Medium–High | 1–1.5 | 2–2.5 | 0.5–1 | 3.5–5 | PACS timestamp check |
| 9 | Staff who left, hidden from KPIs — **built** 2026-11-17 (migration 0157, Report 39; ships off) | Medium | 1 | 2.5–3 | 0.5 | 4–4.5 | deploy; Report 39 check on production; switch on |
| 10 | Modality "PACS" samples | Low | 0.25 | 0–1 | 0.25 | 0.5–1.5 | operator’s review |
| 11 | Report start date setting — **done** | Low | 0.1 | 1 | 0.25 | 1–1.5 | — |
| 12 | Chart explanations (~150 notes, 16 pages) — **done** | Low–Medium | 0.5 | 2.5–3.5 | 0.5 | 3.5–4.5 | — |
| 13 | SJH database, all parts (13f roles and access **built**; 13a **built** but BRAYN routing by site) | High | 3–4 | 14–18 | 2–3 | 19–25 | BRAYN on; site-ID walkthrough |
| 14 | Radiologist TAT and report counts on PACS | High | 2 | 4–5 | 1–2 | 7–9 | shares item 8’s PACS copy |
| 14A | Radiologist TAT, two charts: RIS exam done → signature, PACS arrival → signature (added 2026-11-17) — **built**, ETL query checked on Oracle | Low–Medium | 0.25 | 1–1.5 | 0.5 | 1.75–2.25 | deploy; one night; spot-check |
| 14B | Reporting time: first open → signature (added 2026-11-17) — **built** with 14A | Low | 0.1 | 0.5 | 0.25 | 0.75–1 | as 14A |

Item 13 splits into: second database, per-request switch, migrations and SJH ETL (6–8);
migrate, count and delete SJH rows (2–3); site dropdown (1); RH vs SJH per-modality views
(2–3); BRAYN routing by site (1–2); new roles and permissions (3–4); mail server per site and
licence (1). Built by 2026-11-15: roles and permissions, second database, switch, migrations,
site dropdown, per-modality views, mail server per site. Left: BRAYN routing (13d, the
operator's walkthrough), SJH's ETL and the data move (13b, on production).

Items 1–14 without item 5 add up to about 54–76 days (35–51 without item 13). Items 8 and 14
share about one day. Doing item 3 together with the shared filter panel saves 1–2 days.

| # | Earlier and added items | Difficulty | Total | Waits on |
|---|---|---|---|---|
| 15 | Urgent emergent — **done**: not HL7 any more, it comes through the ETL (operator, 2026-11-17; Report 37 reads PACS notes, locks and the audit trail nightly) | Low | — | — |
| 16 | Shared filter panel, 6 reports | Medium | 4–5.5 | — |
| 17 | R2I and BRAYN switch-on checks | Medium | 2 | feed live |
| 18 | ORU final-only via BRAYN | Low–Medium | 2 | meaning of `FAP` or a prelim sample |
| 19 | Placeholders via BRAYN — **done** (test patient IDs on Monday) | Low | 1.5–2 | — |
| 20 | CRN go-live — **this month** (operator, 2026-11-15); email-to-SMS sender and hospital name **built** | Medium | 2–3 left | Email Server, CRN gateway, fallback contact, wording |
| 21 | Patient schedule lead time — **scheduled** Mon 23 – Wed 25 (operator, 17 Nov: add it); booked = `ORDERS.CREATED_ON_DATE`, copied from migration 0160 | Low–Medium | 2 left | — |
| 22 | Daily Briefing snapshot RH only (found 2026-11-14) — **done** | Low | 1 | — (counts checked on the server) |
| 23 | Yesterday tab Orders ↔ PACS reconciliation (found 2026-11-14) — **done** | Low | 0.5–1 | — |
| 24 | Deploy — **done** 2026-11-17 (`update.sh LAUMC`: 0154, 0155, CRN email to SMS, item 6, item 2) | Low | 0.5 | after-deploy: test patients on BRAYN (item 19) |
| 25 | ER dashboard onto the one report UI (Report 38) — **done** | Low | 1–1.5 | — |
| 26 | SJH census of RH's Postgres — **done** (run 2026-11-15) | Low | 0.25 | — |
| 27 | Patient names outside the HL7 tables (`cd_print_log`) — **done** (0 rows) | Low | 0.25 | — |
| 28 | Local LAUMC stack and sample data from production — **done** (October 1–14 loaded) | Low | — | — |
| 29 | Cardiology purge (ETL Phase 2c) not running on production — **done** (1,036 purged on 17 Nov, count 0) | Low | 0.25 | — |
| 30 | Amended reports (added 2026-11-17, operator): report ORU amendments (OBR-25 `AAP`, sent after the approval `FAP`) and how the critical status changes between the first signature and the amendment, for quality improvement. RAYD keeps only an accession's first ORU today. Proposed: amendments read from BRAYN's archive (every ORU since 3 Nov; the listener is not touched), each version analysed by the NLP worker, a numbered report (rule 8): amendment rate by radiologist and modality, time from approval to amendment, critical upgrades and downgrades, case list. **On hold:** the operator brings the chief radiologist's medical explanation of amendments first ("we need to treat these carefully") | Medium | 2–3 | chief radiologist; where it shows (new report vs the ORU tab) |

Item 25 is the ER dashboard only (operator, 2026-11-14): the ORU tab stays a standalone page,
out of scope.

## Server access (2026-11-14)

Whether an item needs LAUMC's RAYD server (its Postgres) to be built and finished. "Local" means
built and tested here on a local Postgres. Oracle queries and decisions from other people
are listed under "Waits on" above. Those waits hold whatever the class is.

| Class | Items | Can start now |
|---|---|---|
| **Local, no server** | 3 Report 22 AE filter + stress test; 6 hourly load; 11 report start date; 12 chart explanations; shared filter panel; placeholders via BRAYN | yes |
| **Local, no server** (blocked) | 1 HIS vs RIS (Mirth ORMs, RIS column for ORC-2); 2 first open (audit table, Monday); 5 ORU severity (chief radiologist); 8 wet read (PACS Oracle check first); ORU final-only (`FAP`); urgent emergent in HL7 (a question, no code); patient schedule lead time | no |
| **Local build, server to validate** | 4 RIS room names (Monday queries, one on RAYD Postgres); 14 radiologist TAT (compared with Oracle on production) | build yes |
| **Needs the server** | 7 status mix check (RAYD vs Oracle at one cut-off); 9 staff who left (export of names, PACS user columns); 10 modality "PACS" samples; 13 SJH database (the build is local, the move, counts and delete run on production); R2I and BRAYN switch-on checks; CRN go-live; 27 patient-name check | no |

Order for work without the server: 3, then 4 (build), 6, 11, 12, shared filter panel.

## Priorities from the meeting of 2026-11-13 (highest first)

Operator's answers of 2026-11-13 and 2026-11-14 are folded in below.

**BRAYN becomes the gate (agreed 2026-11-14).** It switches on the week of 2026-11-16 and
decides what reaches RAYD's tables: duplicate first-open messages, final-only ORU, placeholder
records, and routing each HL7 message to the RH or SJH database. Roll out per message type,
starting with the new first-open messages, then orders, then ORU. CLAUDE.md rule 7 changes
with it.

**Standing rule from this meeting:** all reporting data (wet read, prelim, approved, final:
who and when) comes from PACS. Each figure is proven by a query on PACS Oracle first, then
copied to Postgres by the nightly ETL and shown with the same logic. Residents only sign wet
read; radiologists approve or finalise (check both).

1. **HIS orders vs RIS completed — a new tab in Report 27.** Count the orders arriving by HL7
   (ORM only), compare them with orders that reached exam done on the RIS, and highlight
   orders done on the RIS with no HIS order. RAYD receives only ORU today; the operator will
   forward the ORMs from Mirth, SJH included. Match on ORC-2 (HIS order number, which RIS
   orders carry); which RIS column holds it is still to be found. One HL7 message = one exam.
   Count each order number once, from its first new-order message; HIS cancellations shown
   separately; change messages are not new orders. Every order should have a HIS order
   (inpatient, outpatient, walk-in, ER), since HIS is the billing source, and billing always
   comes first (until the RIS/PACS upgrade), so a RIS exam with no HIS order is highlighted at
   once, with no grace time. "Completed" = exam done for now. The tab starts on the day the
   order feed starts.
   **2026-11-17:** the RIS column is `ORDERS.PLACER_ORDER_NUMBER` (already in the July RIS map,
   `docs/LAUMC_RIS_TABLES.md`: "HL7 lifecycle key"). Built: `etl_orders.placer_order_number`
   (migration 0160), copied nightly and once for older rows. Left: Mirth forwarding the ORMs,
   then the Report 27 tab (2–3 days).
2. **First open of a study (Report 37, JCI) — deadline 2026-11-20 for a final solution.** A
   Mirth channel (Mirth 3.3.1 on the PACS server, the operator configures it; upgrade to 4.4.1
   in 3-5 months) reads the PACS audit table on insert or update and sends RAYD a message.
   No triggers on the vendor DB. Polling interval (1 or 30 minutes) to be agreed with the
   manager. Messages pass through BRAYN. The audit table and channel are worked out together
   with the operator (session Monday 2026-11-16). The operator says the audit keeps every
   activity since the beginning, but is not convinced it records the open, so other ways are
   checked too. If the audit table keeps every open with its own time, a once-a-night read
   gives exact first opens with the least load. Which studies count as urgent emergent waits
   on the JCI answer (end user, Monday): PACS alone recognises about half of October's 1,430
   cases (734 by location ER; 696 only through the RIS order's "Emergency room B1"). If the
   audit query works, the message to RAYD is HL7 to the listener (port 6661) with accession
   number, study UID, login and open time.
   **Found 2026-11-17:** the audit is `AUDITING.AUDIT_LOG`, 217,776,000 rows, analysed
   nightly (03:09), so written every day; `AUDIT_OFFLINE.AUDIT_LOG` exists too (not
   analysed, probably the archived part). Readable as SYS (the operator's login), not by
   RAYD's account. Other log-like tables: `MEDISTORE.DIDB_STUDY_EVENTS` (8.0 M) and
   `_PREVIOUS` (11.7 M), the 14 event types, which have no open; `MEDILINK.SECM_SESSIONS`
   (21,291, sign-ins).
   **Proven 2026-11-17** (live open of accession 1005003240136 by `trad` at 08:33:04):
   opening a study in the Vue PACS workstation writes, the same second, "Instances Used /
   Modify" with tags LOCKED + the login, and "Instances Used / Access" "Access to N
   instances" (images displayed); Vue Motion writes the Access row too. `EVENT_DATE` is
   hospital time. History is complete: the same study's 2025 reading shows arrival 00:50,
   first open roy.ibrahim 09:54:27, wet read (tag WETREAD) 09:59:26, approved and signed by
   julie.ferzli 11:39:00, so items 8 and 14 can use this audit too. Indexed: LOG_DBID (PK),
   EVENT_DATE, STUDY_INSTANCE_UID, UPPER(accession), USER_NAME, CATEGORY+SUB_CATEGORY,
   ACTION. About 150,000 rows a day; the open + lock rows about 6,000.
   **Built 2026-11-17** (not deployed): migration 0155 `etl_pacs_audit_opens`; nightly step
   `ETL_JOBS/etl_pacs_audit.py` after the sticky notes (one day per query through
   `AUDIT_EVENT_DATE_INX`, dates as text, never names/IDs/description; first night backfills
   from `settings.pacs_audit_since`, default 2026-10-01, at most 62 days a night; **moved to
   2026-01-01 on 2026-12-01**, migration 0185: the copy is kept and January–September are read
   newest first, 62 days a night after the new rows, ~5 nights); Report 37
   takes the first open or lock by a resident or radiologist (`utils/pacs_roles`) for every
   study the copy covers, the nightly snapshot for earlier ones. Tests:
   `tests/test_pacs_audit_etl.py`, `tests/test_report_37_audit_open.py`.
   **Deployed 2026-11-17** (`update.sh LAUMC`, migration 0155 applied). No grant needed:
   RAYD's PACS connection (`db_params.oracle_PACS`) signs in as **SYS**, which reads the
   audit. (SYS for an application is a risk to raise with the operator later: a read-only
   account with SELECT on the tables the ETL reads would be safer.) One night's read, the
   ETL's exact query for 16 Nov: 6,948 rows on 2,357 studies. **Next:** after the 05:00 run
   of 18 Nov (backfill from 1 Oct), check `etl_job_log` job `PACS_AUDIT_OPENS_ETL` (status,
   rows, duration), the settings `pacs_audit_copied_from/until` and the rows per kind; then
   regenerate October from Report 37's panel and spot-check a few studies on Oracle.
3. **Report 22: filtering on one or more AE titles shows 0.** Then stress-test every filter on
   every report so this bug does not come back.
   **AE part fixed 2026-11-14 (code + tests, no server needed).** Could not be reproduced
   with a mapped RH device; the code had three ways to show 0. (a) The shared AE dropdown
   (Reports 22, 25, 34, 36) listed every storing AE, but those reports keep only devices
   mapped to RH, so an unmapped or other-site AE was offered and always gave 0. It now offers
   only those devices, once each, in the mapping's spelling. (b) Reports 25 and 34 compared
   `UPPER(TRIM(storing_ae))` with the raw pick, and their other sections and Report 36 compared
   the raw `storing_ae`, so lower case or a trailing space gave 0. (c) Report 22 cleaned the
   pick with Python `strip()`, which disagrees with SQL `TRIM` on tabs. All now go through
   `utils/report_filters.picked_sql`. Tests: `tests/test_report_22_filters.py` (sums over
   every value offered) and `tests/test_ae_filter_reports.py`.
   **Other filters done 2026-11-14:** patient class, location and modality on Reports 25 and
   34 (main and secondary queries), the shared sidebar filter (Report 36, Report 25's
   sections), Report 35's modality, and the single-value filters of Reports 23, 31 and 32
   (class, modality, sex; they had UPPER without TRIM) all match whatever the case or
   padding. The modality dropdown no longer lists the other site's modalities (rule 0), and
   the Super Report's AE list only offers AEs it can count. Report 37 needed nothing: its
   dropdowns list the period's own values. Tests: `tests/test_report_filters_all.py`.
   Optional, on production: which AE titles were offered before and gave 0 (read-only):
   ```sql
   SELECT TRIM(s.storing_ae) AS ae, COUNT(*) AS studies, m.aetitle AS mapped_as, m.modality, m.site_id
   FROM rh.etl_didb_studies s
   LEFT JOIN aetitle_modality_map m ON UPPER(TRIM(m.aetitle)) = UPPER(TRIM(s.storing_ae))
   WHERE TRIM(COALESCE(s.storing_ae, '')) <> ''
     AND (m.site_id IS DISTINCT FROM (SELECT id FROM sites WHERE is_default)
          OR TRIM(s.storing_ae) <> UPPER(TRIM(s.storing_ae)) OR s.storing_ae ~ '[\t\r\n]')
   GROUP BY 1, 3, 4, 5 ORDER BY 2 DESC;
   ```
4. **Room name from the RIS instead of AE title everywhere**, sidebar filters included. Mostly
   done in the reports, not everywhere; RIS descriptions may be empty. Every AE title should
   have a RIS room, and no room has several AE titles; any exception is a data error to fix on
   the RIS. Queries to validate: see Monday 2026-11-16 above. Found:
   `ETL_JOBS/etl_ris_modality.py` only adds new devices (`ON CONFLICT DO NOTHING`), so a room
   name corrected on the RIS never reaches RAYD. Decided: the RIS is the master for room name,
   room code, description, site and active flag, overwritten every night; RAYD-only fields
   (capacity, opening hours) untouched. The label typed in RAYD (floor plan,
   `display_aetitle`) is dropped, so the RIS name wins. Everywhere = every chart, table,
   sidebar filter and export, the Department board and Report Composer. Gateway AE titles
   (modality "PACS", no RIS room): validated by hand between the systems.
   **Slice 1 built 2026-11-14 (code + tests, not deployed):** `etl_ris_modality.py` now writes
   over room name, code, description, site, active flag from the RIS every night. Left
   alone: modality (0117's hand fixes), capacity, gateways/routers (modality `PACS`, so 0141
   holds). An empty RIS value or an org key with no site never blanks RAYD, and two RIS rows
   for one AE keep the active one. All three are logged as RIS data errors.
   `utils/ae_display` is the one label (RIS room name, else AE title, `display_aetitle`
   ignored). Report 22, the floor plan, the Department board, the daily briefing, the
   Super Report and the AE dropdown labels all use it. The Mapping page lost "Display As";
   a RIS device's description shows read-only (the API answers 409). Tests:
   `tests/test_ris_room_names.py`. Deploy after Monday's comparison, so RIS data errors are
   fixed first.
   **Slice 2 built 2026-11-14:** Report Composer (migration 0148: `device_name` and `room`
   are the RIS room name). Screens that showed the bare AE title now show the room name:
   Report 27 (AE mix chart; a Room column added to the exports beside AE Title), Report 29
   (storage by device, chart and table), Report 32 (radiologists by device), Report 34
   (utilization matrix, TAT chart), the AI report (device chips, chart title, summary), AI
   alerts, the capacity ladder. Checked and left: Reports 23, 31, 33, 35, 36, ER dashboard,
   financial, ORU analytics, referring intel (AE titles in joins only); the BRAYN console
   (admin tool, AE titles identify messages). **Left:** the AE sidebar filters show
   "Room (AE)", and stay keyed on the AE; Monday's comparison of RIS and RAYD names.
   **Compared on production 2026-11-17:** no room has several AE titles. 31 active devices
   have no RIS room: 20 sent nothing in 90 days; 4 are workstations/software (AWS, RAPID,
   AWMR450W, AWMR750W). The rest send to PACS under another AE title than the RIS knows, and
   RAYD matches on AE title only, so one device is two rows (RIS-side figures say "MRI 3T",
   PACS-side say MR750W): MR750W = RIS GEHCGEHC (MRI 3T, 1,070 studies/90 d), MR450W = RIS
   MR45W (MRI 1.5T, 851). To confirm with the operator: AWPETCT (317) = PET-CT bay87ct?
   BAY85CT (139) = ?; ARTIS121403 (29) = IR2-NX INTERAET?; LEO22529 (45) = IR2-NX (Siemens
   Leonardo)?; SYMBIANET (6) = SPECT-CT SYMBIA? **Proposed:** no AE title renamed on the RIS
   (the scanner may query its worklist with the RIS one); a link "PACS AE → RIS device" on the
   Mapping page, which the nightly RIS copy follows for room name, code and site (~0.5 day).
5. **ORU tab severity — on hold until the chief radiologist answers.** It is RAYD's own
   rule-based score (`nlp_worker/clustering.py`, `classify_report`), averaged per modality in
   `routes/oru_analytics.py`, with no published medical reference. It must follow a recognised
   standard.
6. **Report 27 hourly load:** one chart, blue = when orders were scheduled, red = when they
   were started (RIS status Started; exams, not reports). Each hour shows the average per day
   over the range. Busiest day counted on started, ranked Monday to Friday; Saturday (half
   day) and Sunday (ER only) shown separately.
   **Built 2026-11-14** (`tests/test_report_27_hourly.py`), not deployed. Check on the server
   that `worklist_status_history` holds `in_progress` rows, or the red line stays at 0. The
   "Busiest Day & Time" grid still counts scheduled orders.
   **Checked 2026-11-15 (census): `worklist_status_history` is empty on production** (0 rows:
   it is filled from HL7 orders, and none arrive). So the red line would be 0.
   **Fixed 2026-11-16** (operator: yes): "started" is the RIS performed step's start
   (`std_pps.start_datetime`), reached from any of the order's worklist rows (scheduled,
   arrivals, exam done), else the status history. On the local sample (production's 1–14
   October): started exams peak at 10:00–12:00 (about 18 an hour); busiest weekday Tuesday
   (203 a day). `tests/test_report_27_hourly.py`.
7. **Report 27 Order Status Mix:** double-check session on both ends (Oracle and RAYD) on
   Tuesday 2026-11-17, mainly the scheduled status. Compare at the same cut-off time (RAYD
   copies nightly, Oracle is live). Last tied out 2026-09-18, see
   `docs/LAUMC_REPORT27_STATUS_MIX_DIAGNOSTIC.md`.
   **Done 2026-11-17:** RAYD's `etl_orders` against the live RIS, per RIS status, scheduled
   1 Jan to yesterday. Rizk: RAYD 81,567, RIS 81,560 (Completed 58,250 / 58,253, Scheduled
   19,708 / 19,700, Cancelled 3,593 / 3,595, Arrived 12 / 8, In progress 4 / 4); SJH 60,311 /
   60,300. Every difference is a change made on the RIS after the 05:00 copy (statuses moving
   on, a few reschedules); the chart equals the copy (no double counting). Finding for the
   manager: 19,706 past Rizk exams are still "Scheduled" on the RIS (about a quarter): the
   split into done on PACS (status not moved on) vs no PACS study (no-show not cancelled): 99 %
   have no PACS study (below).
   **Explained and fixed the same night:** 99 % of them have no PACS study, and in the October
   sample about three quarters have the same exam done for the same patient within 7 days. The
   operator: the HIS has a bug that sends every order to the RIS twice; one copy is reported,
   the other stays Scheduled and the RIS screen filters it out ("update it each day if it >
   today"). Migration 0162: the rh views leave out an order still Scheduled once its day has
   passed (Beirut date, worked out at each query), with its worklist events; today's and future
   bookings stay; the real table keeps every row. Report 27's Scheduled bar and Total Orders
   drop by about a quarter at Rizk after the deploy. `tests/test_his_duplicate_orders.py`.
   SJH's own database has no rh views yet (as for placeholders and staff who left): item 13.
   **Production, October:** Rizk 2,033 still Scheduled: 1,536 (76 %) the same exam done for the
   same patient within 7 days (the HIS duplicate), 120 (6 %) another exam of that modality,
   377 (18.5 %) nothing done (genuine no-shows, about 5 % of Rizk's orders). SJH 1,401: only 31
   (2 %) match by patient, modality and 7 days, although its share is the same quarter: the twin
   differs there (patient key, modality type or date). Check on Thu 19 by the HIS order number
   (`placer_order_number`, 0160): both copies should share it ("Where we stopped", checklist 5).
   0162 drops both sites' past Scheduled orders either way.
8. **Super Report, residents: count reports by wet read**, rebuilt from PACS (see the rule
   above), tested and validated before deploy. Report events only (status, who signed, when);
   the report text on the ORU tab stays from the RIS. PACS `DIDB_STUDIES_VIEW` has
   `REP_WET_READ_SIGNED_BY/_TIMESTAMP`; the nightly pull reads `didb_studies`, which lacks
   them. Look deeper at the PACS report timestamps first (in July the final time was blank on
   recent studies the RIS showed signed; the operator suspects data migrated from the old
   PACS): pull example studies with blank sign times per AE title to see where they come
   from. A resident is anyone in the PACS "residents" security group.
9. **Staff who left.** Export the names of everyone in RIS and PACS (no RAYD accounts),
   grouped by PACS group and RIS resource role, for the manager, who sets leavers inactive on
   the RIS and PACS herself. Then, automatically: inactive on RIS and/or PACS → the person is
   flagged inactive and their KPIs (technician, radiologist, etc.) are no longer shown, in
   every period; department totals still include their studies. Having no PACS account does
   not count as inactive. Nothing is deleted from RAYD. Session on the PACS user columns
   Tuesday 2026-11-17.
   **Found 2026-11-17 (server):** PACS `SECM_USERS.STATUS` is ACTIVE on every staff account
   (only patient-portal accounts are SUSPENDED/TIMEOUT); `IS_EXPIRED` is the password and
   `LAST_LOGIN` is unused (directory sign-in), so PACS has no "left" signal yet. RIS `active` is
   kept (radiologists 52 inactive rows of 102, technologists 50 of 136), but per row: 32 of the
   52 inactive radiologist rows belong to someone with an active row, and two RIS person records
   can share one login. The RIS resource ID holds the PACS login
   (`first.last@ad.umcrh.com_123`): on the laptop sample it links 112/136 technologists, 86/102
   radiologists, 32/32 residents (e-mail alone: 105, 62, 32 on the server).
   **Built 2026-11-17 (migration 0157, not deployed):** `public.staff_status` (materialized,
   rebuilt after every nightly ETL): one row per RIS person (any role but DOC) and per PACS
   login no RIS person holds. Left = no active RIS row and no active person shares the login,
   or PACS accounts none of which is ACTIVE; no PACS account does not count. The nightly PACS
   copy now brings `STATUS` and `IN_STATE_SINCE`. While `settings.staff_left_hidden` = 'true'
   the rh views read "Former staff" for a leaver's login and name on studies and RIS staff rows,
   so every report (and Report Composer) shows one "Former staff" line instead of the people and
   every total keeps their studies; Report 32's turnaround card does the same in code. Report 37's
   case list keeps who opened and who wrote the note (a JCI record, tables outside the views).
   **Report 39, Staff status:** everyone by PACS group and RIS role, RIS and PACS status, how
   they are linked, studies signed and exams performed in the period, Excel for the manager, and
   the switch (Super user, CHT, Administrator). **Ships OFF.** Laptop sample: 480 listed, 42
   left (all "inactive on the RIS"), none of them signed a study in 1–14 Oct; one technologist
   inactive on the RIS (Tanios Jalkh) performed 99 exams up to 14 Oct, the sample's last day
   (the staff list is mid-November's, so he may have left since).
   **After the deploy:** open Report 39 for the **last 7 days**, filter Status = "Left, but
   worked in the period". Anyone there worked this week while inactive on the RIS or PACS: the
   flag is wrong for them (fix it on the RIS or PACS) or they left this week. Work weeks ago
   only means they left since. Then switch on in Report 39, or on the server:
   `sudo docker exec rayd_db psql -U etl_user -d etl_db -c "UPDATE settings SET value = 'true' WHERE key = 'staff_left_hidden';"`
   **Deployed 2026-11-17; check passed:** none of the 42 leavers signed or performed in the last
   7 days (most are test or vendor accounts: AAA, ZZZ, JJJ, YYY, LDAP RAD/TECH, two vendor
   names). Jessica Saad: inactive on the RIS, still in PACS RadAdmin, for the manager to confirm.
   Not covered yet: SJH's own database has no rh views (as for placeholders), so leavers keep
   their names there once SJH moves (28 Nov). Referring doctors are not touched.
10. **Modality "PACS": share sample studies** to decide whether to remove it. These are the
    gateway and router AE titles seeded in `migrations/0083`.
11. **New global setting "report start date" = 2026-01-01**, editable on the ETL page, used as
    the starting value of every report's date filter (Report Composer and the Super Report
    included). Users can still pick earlier dates; it only saves them changing the date each
    time. The ER dashboard (last 30 days) and Report 37 (previous month) keep their own
    defaults.
    **Built 2026-11-14:** `settings.report_start_date` (migration 0149 seeds 2026-01-01),
    a card on the ETL Control Room to change it, `db.get_report_start_date()` read by every
    numbered report, the shared sidebar filter, the Super Report (it used to open on the last
    30 days) and Report Composer's "Fixed dates". Tests: `tests/test_report_start_date.py`.
    The ORU tab keeps its rolling last 30 days, as the ER dashboard does: say if it should
    follow too.
12. **Chart explanations (info icon on each chart) from the other branches**, written for
    LAUMC's own queries. Newest copy: Bekaa `static/js/chart-explanations.js` (2026-10-14).
    **Started 2026-11-14:** `static/js/chart-explanations.js` (the browser's own dialog, no
    CDN) and Report 22, all 15 charts. `tests/test_chart_explanations.py` fails when a page
    names a note with no text or does not load the script.
    **Done 2026-11-14:** every page now has its notes (about 150): Reports 22, 23, 25, 27, 29,
    31–36, the Super Report, the home page (Daily Briefing, Yesterday tab), the ER dashboard
    and the ORU tab. Report 31 and Report 34's shared panels reuse Report 25's notes (same
    query). Not deployed. Writing them turned up two things to fix, not fixed yet:
    - **Super Report → Daily Briefing card** (`ETL_JOBS/daily_analytics.py`, nightly) keeps
      structured reports and times TAT on the sparse PACS final signature. **Fixed
      2026-11-14, item 22.** (First written here as also reading every site: wrong, the
      scheduler runs it inside `rh_scope()` and `summary_storage_daily` is built from RH
      devices only; only a run by hand skipped the views.)
    - **Home → Yesterday → Orders ↔ PACS Reconciliation** groups on `etl_orders.proc_id`
      (the procedure code, not the accession) and counts groups as "Orders Placed", so Orders
      Placed always equals Expected Studies. **Fixed 2026-11-14, item 23.**
13. **Separate database for SJH, same web app** (confirmed; RBAC rejected, full database
    separation is safer). Replaces the RH-only rule (CLAUDE.md rule 0) once built.
    a. A dropdown on every report switches between the two databases (selected users only).
    b. Direct comparison only in the Super Report and the Live Department board, per modality
       (RH CT vs SJH CT, etc.).
    c. SJH from 2019-01-01, by migration: the ETL go-live is 2019-01-01 and the studies ETL
       still loads SJH (no site filter at the source), so every SJH row is already in the
       LAUMC database. Copy them to the SJH database, compare counts table by table, then
       delete them from the LAUMC database (approved by the operator 2026-11-14: "all my
       rules can be broken with customer needs"). After that the LAUMC ETL stops loading SJH
       at the source, and the SJH database gets its own nightly ETL; measure ETL run times to
       choose when it runs. Work that loads only Postgres runs any time; anything that loads
       Oracle runs only at weekends. CARD is always dropped, in the SJH database too.
    d. All HL7 messages carry the site ID (R2I includes it in every message); the operator
       will explain where, so BRAYN routes each message to the right database.
    e. AE mappings separate per database in RAYD; procedure codes shared.
    f. One set of RAYD logins; a user signs in once and switches site if allowed. The old
       roles (viewer, viewer2, tec, admin) are replaced by: Super user (R&D, everything),
       CHT (Cure Health Tech implementation staff: mapping, ETL, BRAYN console),
       Administrator (users and settings of the sites granted), User (pages granted). Each
       user is granted sites, then pages per site. Existing admins become Administrators,
       viewer/viewer2/tec become Users keeping their pages.
    g. One licence covering both sites. Two mail servers, one per site, each with its own
       domain.

    **13f built 2026-11-15** (roles and access, no server needed; migration 0152,
    `utils/roles.py`, `tests/test_roles_access.py`), not deployed:
    - The four roles replace the old ones. Code asks `can(user, capability)`, never a role
      name (CLAUDE.md rule 9); who holds what is one table in `utils/roles.py`:

      | Capability | Super user | CHT | Administrator | User |
      |---|---|---|---|---|
      | Every page and report of its sites | yes | yes | yes | only what is ticked |
      | Implementation: ETL Control Room (report start date, demo mode, triggers), DB Manager, Mapping edits, BRAYN console, HL7 Forward and field map, Floor Plan, resource monitor, NLP runs | yes | yes | no | no |
      | Settings: Email Server, CRN set-up and actions, financial config, report targets (Reports 35, 37), Report Composer SQL, schedules and shared reports, ORU keywords and vocabulary, AI storage capacity | yes | yes | yes | no |
      | Users: User Management, permission groups, Activity Log | every account | no | Users and Administrators of its own sites | no |
      | Sites | all | granted | granted | granted |
    - Sites, then pages and reports per site: `user_sites`, and a `site_id` on
      `user_page_permissions` and `report_access_control`. Until the SJH database exists the
      site served is RH: an account without RH cannot sign in. Grants for SJH can be
      ticked already; they take effect with item 13a.
    - Migration 0152: admin → Administrator; viewer, viewer2, tec, finance, secretary → User
      with their pages written out as they were in effect (role defaults, plus Mapping and
      the CRN board that viewer/viewer2 had by role, AI Reports for viewer) and every report
      the Viewer Dashboard would have granted them (tec: none, as before). Every account gets
      RH. The built-in **admin** account becomes the Super user, so the ETL Control Room,
      Mapping and the BRAYN console stay reachable after deploy.
    - The Viewer Dashboard no longer grants every report to everyone on each visit: a new
      report is granted by its migration or ticked by an administrator.
    - User Management: role, sites, and pages and reports per site in the drawer (Tick all /
      Untick all); "Add user" creates an active account with a temporary password; approving a
      registration needs a role and a site. An Administrator cannot touch CHT or Super user
      accounts, nor give those roles, nor grant a site it does not hold. Nobody changes their
      own account there. Every change is audited and signs the account out.
    - Dropped: the tec landing on HL7 Orders (every User lands on the Viewer Dashboard), the
      hidden Help for tec. Small widenings, each tied to a page now: live-feed revert for
      whoever opens the live page.
    **After deploy:** sign in as `admin` (Super user), set CHT accounts for CHT staff (they
    are Administrators after the migration), check one former viewer and one former tec.

    **13a, first part built 2026-11-15** (no server needed; `utils/site_db.py`, migration
    0153, `tests/test_site_databases.py`), not deployed. Off until `POSTGRES_DB_SJH` is set:
    - SJH's own database on the same Postgres server (`POSTGRES_DB_SJH=etl_db_sjh` in .env,
      passed by docker-compose). At startup the app creates it, loads the schema, runs every
      migration and the startup columns, records that it serves SJH, and copies the user
      list into it (no passwords). Checked by starting the real app on two scratch databases.
    - Per request: the header shows a site dropdown to accounts holding RH and SJH; every
      page and report then reads the picked site's database. Logins, sites, page and report
      grants, sessions and the audit log always stay on RH's database. An account with SJH
      only lands on SJH.
    - Reports keep "this site's devices" with `rayd_served_site_id()` (each database knows
      the site it serves) instead of the default site, so the same reports work on both;
      Report 23's '%SJH%' name guards apply on RH's database only.
    - Cached figures and dropdown values are kept per site. Report Composer runs as each
      database's own reporting role.
    - Found and fixed on the way: Reports 22, 23 and 31's CSV exports streamed outside their
      request, so they skipped the RH-only views (SJH rows could reach an RH export).
    - Per site by construction (each database has its own): AE mapping, settings (the Email
      Server page edits the picked site's mail server), Report Composer's saved reports,
      BRAYN tables, CRN set-up.
    **13a, second part built 2026-11-15** (`tests/test_site_databases.py`), not deployed:
    - Scheduled work per site (`site_db.run_per_site`): Report Composer's scheduled emails
      and Report 37's monthly workbook run on each site's database, through that site's
      mail server and recipients; the 05:30 Daily Briefing snapshot and the query-log purge
      too. A failure on one site does not stop the other.
    - Procedure codes shared (e.): the six procedure tables live on RH's database. Every
      write goes there (the Mapping page's procedure edits, whatever site is picked; the
      ETL), and each site database keeps an identical copy: copied right after a Mapping
      change, checked every 15 minutes for the ETL's changes (a checksum, copied only when
      it differs). AE mappings stay per site.
    - Side by side per modality (b.): the Super Report shows "Sites side by side, per
      modality" (studies, patients, median TAT, GB) and the Live Department board a
      "Sites" panel (busy devices, waiting, done today, utilization), each site read from
      its own database with the same definitions. Only for accounts holding both sites.
    **Left in 13a:**
    - BRAYN routing each HL7 message to its site's database (d.): needs the operator's
      walkthrough of where the site ID sits in each message. Until then HL7 data (BRAYN,
      the Live board, CRN) stays on RH's database, so SJH's board is empty.
    - On SJH the ETL Control Room shows SJH's (empty) job history, but its triggers still run
      RH's ETL: SJH's own ETL comes with 13b.

    **13b design, draft for the operator's review (2026-11-17).** One Python job reads RH's
    database and writes SJH's (two connections on the same server; Postgres has no
    cross-database query): for each table, in an order the foreign keys allow,
    `COPY (SELECT … WHERE <SJH rule>) TO STDOUT` into SJH's database (through a staging
    table, `ON CONFLICT DO NOTHING`, so a rerun is harmless), then counts both sides. A dry
    run only counts (the census). Deleting from RH is a separate step, refused unless every
    count matched, children before parents, in batches, then `VACUUM ANALYZE`.

    | Data | SJH rule | In SJH's DB | In RH's DB after |
    |---|---|---|---|
    | studies, series | `site_id` = SJH (CARD never: Phase 2c) | copied | deleted |
    | raw images, image locations | through the study | **not copied**: no page reads them, only the storage rollup | deleted with the study |
    | daily storage summary | SJH devices | copied | deleted |
    | sticky notes, access history, audit opens, CD log, exam facts | through the study | copied | deleted |
    | patients | with an SJH study | copied | deleted unless also seen at RH (7,085 stay) |
    | RIS orders, scheduled/arrivals/exam done/cancellations, status history | issuer SAP_SJH | copied | deleted |
    | RIS reports | accession of an SJH order | copied | deleted |
    | PPS (+ person reference, site extension) | SJH device or SJH study | copied | deleted |
    | ORU reports (+ NLP, rule cache) | accession of an SJH order or study | copied | deleted (stops if a CRN row points at one) |
    | RIS visits, RIS patients | SJH site / SJH orders | copied | deleted |
    | devices and their schedules, exceptions | `site_id` = SJH | copied | kept (the site resolution needs them) |
    | RIS staff, reference catalogs | all | copied | kept |
    | studies and ORU with no site (9,221 / 20,706) | — | — | **stay on RH (proposed)** |
    | HL7 orders, BRAYN tables, HL7 study events | — | — | stay on RH until 13d |
    | daily briefing snapshots | — | rebuilt per site | kept |

    **After the move (decision): (A, proposed)** RH's nightly ETL keeps its one PACS/RIS
    pull for both sites, then the same job, Postgres only, moves the night's new SJH rows to
    SJH's database: no extra load on PACS, nothing new to schedule. **(B)** Two ETLs filtered
    at the source, SJH's reading Oracle again (the earlier plan): twice the PACS reads, and a
    site filter in every Oracle query, which some cannot have (a study's site is resolved
    from its device after the load).
    **To decide:** (1) no-site rows stay on RH; (2) A or B; (3) SJH's raw images not copied.
    Then: build and rehearse on the local sample, deploy Thu 26, production move Sat 28.
    **Decided 2026-11-17 (operator):** (1) yes, and they stay flagged (site still empty, every
    run reports how many remain); (2) **A**: the ETL decides where each row belongs and
    stores SJH's rows in SJH's database; (3) yes: locally the databases are filled from the
    sample, on production by the ETL.
    **Engineering notes (2026-11-17):**
    - Rows are matched on their natural keys, never on generated ids: every RIS table is
      upserted on one (`site_worklist_key`+time, `report_key`+`version`, `visit_key`,
      `patient_person_key`, `resource_id_key`, ORU `accession_number`, ...). Surrogate ids
      are not copied (SJH's database gets its own writes after 13d, so ids would collide);
      ORU children (NLP analysis, AI cache, rule cache) find their report by accession.
    - Parents are upserted, never deleted and re-inserted in SJH's database: a cascade
      would drop children that RH no longer holds.
    - The studies ETL re-reads the last 10 days every night (`study_db_uid > max` or the
      lookback), so recent SJH studies come back to RH nightly: the nightly step updates
      them in SJH's database and removes them from RH again (about 1,000 studies a night).
      Images load on a watermark, so only new images come.
    - The nightly step runs at the very end of the ETL, so the series, RIS rows and ORU of
      later phases go with their study.
    - RH's storage rollup (Phase 7) already leaves SJH's devices out, so there is no SJH
      storage summary to copy: the one-time move computes SJH's history once from SJH's
      images (same formula), before deleting them; afterwards SJH's own rollup builds the
      new days from the images the nightly step moves. The rollup (and any other "this
      site" code in the ETL) must use the site its database serves (rule 10).
    - Key sets are taken once at the start (SJH studies, orders, accessions, PPS keys), so
      copying and deleting see the same rows whatever order the tables go in.

    **13b part 1 built 2026-11-17** (not deployed; `tests/test_site_route.py`, 12 tests):
    - `ETL_JOBS/etl_site_route.py`: the table list above as code (rule, natural key, what
      happens on RH), `route_site()` (count / copy and verify / delete only if every table
      verified; studies deleted 2,000 at a time, series and images by cascade; ORU kept on
      RH while a CRN row points at one; a PPS on an SJH device for an RH study keeps no
      link). Command line for the one-time move, refused while the ETL runs:
      `python -m ETL_JOBS.etl_site_route --site SJH --dry-run | --copy | --move`.
    - Nightly: last step of the ETL (`_route_sites` in `etl_runner.py`), with the night's
      images, logged as job `SITE_ROUTE_SJH` (rows moved, no-site counts). Off until
      `POSTGRES_DB_SJH` is set and the one-time `--move` has recorded itself
      (`settings.site_route_moved_SJH`), so it can never copy the image history.
    - **Rehearsed on the local sample** (1–14 Oct): dry run, copy (every table verified),
      move. After: RH's database 2,445 studies (2,393 RH + 52 no site), 0 SJH; SJH's 1,870
      studies, 2,800 orders, 1,813 ORU reports, 1,218 patients (15 seen at both sites kept
      on RH). Report 22 on RH still 2,363, Report 38 still 346; Report 22 on SJH 1,870; the
      Super Report side by side RH 2,363 | SJH 1,870.
    **13b part 2 built 2026-11-17** (storage; `tests/test_site_route.py`, 14 tests): the
    one-time move computes SJH's daily storage from all of SJH's images on RH (the
    rollup's formula, SJH's devices, from go-live) into SJH's `summary_storage_daily`,
    before deleting them, and copies the images of the last 14 days of studies only
    (`--image-days`), so a late image recomputes a complete day. `go_live_config` is copied.
    The storage rollup now counts the site its database serves (`rayd_served_site_id()`),
    and the ETL runs SJH's right after the nightly route, on SJH's database. (The local
    sample has no images: covered by the tests only.)
    **Scheduled (operator, 20 Nov): Saturday night, Sunday 22 Nov 01:00, validated Sunday and
    Monday.** Steps 0-5 below are one script, `scripts/sjh_move.sh` (check | copy | move): it
    stops at the first problem, never restarts the app while the ETL runs, and until the move
    starts deleting a stop switches SJH's database off again (.env restored). Log
    `/opt/rayd/logs/sjh_move_<time>.log`. Plan: after the deploy, `sudo bash
    /opt/rayd/scripts/sjh_move.sh check` (disk, counts; changes nothing); schedule `copy` for
    Sun 01:00 with `sudo systemd-run --unit=rayd-sjh-move --on-calendar='2026-11-22 01:00:00
    Asia/Beirut' /bin/bash /opt/rayd/scripts/sjh_move.sh copy` (see `systemctl list-timers
    'rayd-sjh-move*'`; cancel `sudo systemctl stop rayd-sjh-move.timer`); Sunday morning check
    SJH's reports, then `sudo bash /opt/rayd/scripts/sjh_move.sh move` by hand (1-2 h, after the
    05:00 ETL); Monday: RH's reports, SJH's first night (`SITE_ROUTE_SJH` in etl_job_log). Or
    schedule `move` directly (every table verified before any delete; the backup is the net),
    starting earlier (Sat 23:00) so it ends before the 05:00 ETL, which skips its run while the
    move holds its lock.
    **20 Nov, what happened and the clean restart.** The operator ran `sjh_move.sh` twice on
    20 Nov (09:15, 14:38): dry runs of ~2 h, copies of 3 h+ that never finished, both cut short by
    deploys that recreated the app container (the route ran inside it); RH untouched ("deleted
    from RH: False"). The second cut left SJH's database on with a partial copy and an orphaned
    copy session that blocked the app's start (site down ~30 min, sessions terminated). Causes,
    fixed (a3bd60b9, c116e9b0, 2d9a96e2): the verification used IS NOT DISTINCT FROM on every key
    (quadratic: ~13 h for the series; now = on NOT NULL keys, stage analysed); one transaction for
    the whole copy (now per table, timed); the route inside the app container (now its own
    one-off container); deploys allowed during the move (update.sh now refuses); the app's start
    waited for ever on locks (now 10-15 s timeouts). Clean restart: SJH off, drop etl_db_sjh,
    deploy, `check`, `copy` (timed per table), then `move`.
    **20 Nov, late evening (before the restart, operator: "we can start the DB migration"):**
    the script ran the dry run (~2 h, counts only) before every copy, and `move` ran the dry
    run, `--copy`, then `--move`, which copies and verifies everything again before deleting:
    copy-then-move copied the history three times and built the key sets four times. Now
    `copy` = backup, SJH on, `--copy`; `move` = backup, SJH on, one `--move` (copies, verifies
    every table, deletes). A row already in SJH's database is rewritten only when a value
    differs (`ON CONFLICT ... DO UPDATE ... WHERE ROW(...) IS DISTINCT FROM ROW(EXCLUDED...)`),
    so the move's pass after a copy writes only what the ETL brought since. A `--move` that
    stops before deleting switches SJH off again as the copy did. `tests/test_site_route.py`.
    **The copy, 20 Nov 23:10 → 21 Nov 01:28 (2 h 18 min, after deploying 9e5305fd): verified,
    nothing deleted from RH.** SJH's database holds 177,949 studies (= SJH's on RH), 937,917
    series, 595,568 images of the last 14 days, 296,142 RIS orders, 337,426 RIS reports, 160,922
    ORU reports with their NLP, 1,215 HIS orders, 68,923 days of storage history; 0 missing in
    every table. Left on RH with no site (flagged, by design): 9,245 studies, 20,788 ORU reports.
    Its slow parts, fixed for the move (one more deploy before it): the `_r_oru` key set, 6,027 s
    ("IN (...) OR site_id": no hash across the OR; now a join and a UNION), the checks of
    `std_worklist_arrivals` 817 s and `hl7_oru_reports` 555 s (IS NOT DISTINCT FROM on nullable
    keys; now = for rows whose key is complete, `_missing_sql`). Expected move: key sets in
    seconds, a copy pass writing only what came since, then the delete. SJH's database has no
    rows newer than the 20 Nov ETL until the move (the nightly route waits for it): check SJH's
    reports on a past period.
    **Production runbook (the script's steps), on the server:**
    0. (added 2026-11-20) Before: deploy the latest code; note RH's figures for a fixed period
       (Report 22, 38, Super Report); check the disk
       (`df -h /var/lib/docker /opt/rayd` and `pg_database_size('etl_db')`); back up RH's database,
       the move deletes ~182,000 studies from it:
       `sudo mkdir -p /opt/rayd/backups && sudo docker exec rayd_db pg_dump -U etl_user -Fc etl_db | sudo tee /opt/rayd/backups/etl_db_before_sjh_move_$(date +%F).dump > /dev/null && ls -lh /opt/rayd/backups`.
       Steps 1-4 on the same day: from step 1 SJH shows (empty) in the header of accounts
       holding SJH until step 3.
    1. In `/opt/rayd/.env` set `POSTGRES_DB_SJH=etl_db_sjh`, then
       `cd /opt/rayd && sudo docker compose up -d rayd-app`: the app creates, loads and
       migrates SJH's database (`sudo docker logs rayd_service 2>&1 | grep "site SJH"` shows
       "site SJH: database etl_db_sjh ready").
    2. `sudo docker exec rayd_service python -m ETL_JOBS.etl_site_route --site SJH --dry-run`
       and compare with the census (182,207 studies on 2026-11-15, plus what came since).
    3. `... --copy`: every table verified; check SJH's reports with an account holding both
       sites (Report 22, the Super Report side by side).
    4. `... --move`: about 182,000 studies in 92 batches, series and images by cascade
       (allow 1–2 hours); it records itself, and the nightly ETL takes over.
    5. `sudo docker exec rayd_db psql -U etl_user -d etl_db -c "VACUUM ANALYZE;"`, then
       check RH's reports unchanged (Report 22, 38, Super Report) against Friday's figures.
    6. SJH's mail server (operator, 18 Nov: one per site, after the move is fine): pick SJH in
       the header, Administration → Email Server, enter SJH's relay, sender address and
       allowed domains (SJH's users' domains), Send test. RH's stays as it is (10.4.16.180,
       radiology.results@laumcrh.com; intermedic.com, laumcrh.com, umcrh.com). Each site's
       Report Composer schedules and Report 37 monthly go through its own server and only to
       its own domains (built, item 13g; `tests/test_site_databases.py`). Nothing to code.
    Never while the ETL runs (the job refuses); not before step 3 is checked.
14. **Radiologists TAT and radiologists' number of reports: revamp and validate thoroughly;
    this is the selling point.** Source is PACS Oracle (rule above). Show both start clocks,
    RIS exam done and PACS insert time (`DIDB_STUDIES.INSERT_TIME`), because they disagree.
    Keep the per-patient-class targets as documented (migration 0121: inpatient 24 h, ER 24 h,
    outpatient 48 h) and check their numbers. Report 32 becomes the single place for
    radiologist TAT and report counts; the duplicates in Reports 25 and 36 are removed.
    Validate on random dates against Oracle. Breakdowns the hospital asked for in July:
    1. Exam done → wet read / Signed 1, per resident, per modality, per patient class
       (including ER), bucketed into adjustable threshold windows (e.g. 0-3 h, 3-5 h;
       configurable, not hardcoded).
    2. The same breakdown for the approved/final stage.
    3. Report count per radiologist, per day, per modality.

    Report 32 is Radiologists Performance; Resident vs Radiologist TAT is in Report 36.

    **14A and 14B (operator, 2026-11-17), in Report 32:**
    - **A. Two TAT charts:** (1) RIS exam done → signature; (2) PACS arrival
      (`insert_time`) → signature. Both start clocks are in Postgres: exam done exists for
      97% of RH studies (2,363 of 2,435, production's 1–14 October), arrival for all.
    - **B. Reporting time:** first open → signature. Shown twice: from the first reader's
      open (the whole read, resident included) and from the signing radiologist's own first
      open (the radiologist's part). Possible extra: time actually spent in the study, the
      sum of the audit's LOCKED → UNLOCKED sessions.
    - **Signature from PACS** (operator rule): the audit trail has every approve/sign event
      with its login and second ("ApprovedSign Complete", report status tag `(07a1,2a)`:
      WETREAD, PENDING APPROVED, APPROVED), better than `DIDB_STUDIES_VIEW`, which keeps
      only the latest value per study. Extend item 2's nightly copy with these events
      (login taken from the tags when the row has none), never the description itself.
    - **Proof query run 2026-11-17** (Vue PACS Client, Monday 16 Nov, both sites): status →
      PENDING APPROVED 469 rows / 458 studies / 13 logins, never without a login;
      ApprovedSign Started 386 / 376; ApprovedSign Complete 342 / 332 (13 logins) plus
      "ApprovedSign Completed" 46 / 46 (one login, whose studies then show PROCESSING
      APPROVED and APPROVED with no login); WETREAD 421 / 400 / 12 logins, 273 rows without
      a login (the login is in the tags `(07a1,42)`/`(07a1,d6)`); UNREAD 43; PRELIM and
      PreliminarySign under 15. No FINAL status: at LAUMC approved is the final signature.
      Approving saves the report pending for 900 s (grace period) before APPROVED.
      **Signature = the radiologist's approve: the first status → PENDING APPROVED (or
      ApprovedSign Complete/Completed) with its login**, proposed; it covers 80 more
      studies than the ApprovedSign rows. **Tied out 2026-11-17:** `DIDB_STUDIES_VIEW`
      shows 455 studies approved on 16 Nov by 13 radiologists, against 458 studies and 13
      logins in the audit (the view keeps only each study's latest approval).
    - **Built 2026-11-17** (not deployed; signature = the approve click, operator "let's do
      next"): migration 0156 renames the copy `etl_pacs_audit_events` and allows `approve`
      and `wetread`; the nightly audit step copies them (login from the tags when the row
      has none; the description is read only inside Oracle) and, being a new version,
      re-reads from 1 October once; `utils/sign_tat.py` (four clocks, median and p90 overall
      and per signing radiologist, only studies the copy covers); Report 32's new card
      "Signature Turnaround (PACS audit trail)": tiles, chart 1 RIS exam done → signature,
      chart 2 images reach PACS → signature (14A), chart 3 first open → signature from the
      first reader's open and from the signer's own (14B). Tests: `tests/test_sign_tat.py`,
      `tests/test_pacs_audit_etl.py`. Report 37 reads opens and locks only.
      **Checked on Oracle 2026-11-17** (the ETL's query for 16 Nov, per kind): approve 857
      rows / 459 studies / 13 logins (= 469 PENDING APPROVED + 342 + 46 ApprovedSign rows);
      wetread 421 / 400 / 16 logins, none without a login (the 273 rows with no user get it
      from the tags); open 5,483 + lock 1,465 = 6,948, the timing count. Open's 131 logins
      include clinicians on Vue Motion and the HIS account; the reports keep readers only.
      **Next:** deploy (with item 2's check on Wed 18); after one night, spot-check a few
      radiologists' medians on Report 32 against the audit.
    - **Plan:** Wed 18 – Thu 19, the Oracle proof query (which sign events exist, how many);
      after item 2 is live, build Mon 23 – Tue 24, validate against Oracle on random dates
      Wed 25, deploy Thu 26.

## Earlier items, still open

- **Urgent emergent — done (operator, 2026-11-17):** no longer through HL7; it comes through the
  ETL. Report 37 (JCI urgent emergent) reads the PACS sticky notes, locks and audit trail nightly.
- **Shared filter panel (item 16).** Move Reports 22, 25, 34, 35, 36 and the Super Report onto
  `templates/_report_filter_panel.html`, one at a time, each tested (CLAUDE.md rule 8).
  **Done 2026-11-14**, not deployed (`tests/test_report_filter_panel.py`). Fixed on the way:
  unticked filters came back ticked; the Excel/CSV downloads of Reports 22, 25, 34 and 35
  could not work in production (a GET to a POST-only route, or a POST without the CSRF
  token); Report 34 took one value per filter. The Super Report's dropdowns now take several
  values each and have a tick; its Protocol Name and Body Part (Series) filters were dropped,
  because the query never applied them. Check on the server after deploy: each download, and
  a saved Super Report preset loading.
- **R2I real-time feed and BRAYN — both switched on the week of 2026-11-16.** When live: the
  Department board gets "waiting" and "in progress", BRAYN's RIS-dependent checks
  (ORPHAN_EVENT, SKIPPED_RUNG, ORPHAN_ORDER, STALLED_*, seeded off) can be turned on, and HL7
  orders arrive on time. Check each of these once the feed runs.
- **Only final ORU reports should count — to be filtered by BRAYN.** Keep open; no code change
  for now. `FAP` (OBR-25 and OBX-11) is the vendor's result status, and its meaning, or a
  preliminary sample to compare with, is still missing. BRAYN only observes today (CLAUDE.md
  rule 7), so this needs BRAYN switched on and a decision on how reports read its result.
- **Placeholder records — to be filtered by BRAYN.** "Referring, Generic"
  (`4101031379966`/`...68`), test patients and the CSH service account are loaded faithfully
  and not yet excluded from any report. Same BRAYN note as above.
  **Done 2026-11-15**, not deployed (migration 0151, `tests/test_placeholders.py`). BRAYN keeps
  the list (`brayn_placeholders`, console Settings → Placeholder records, admin only), seeded
  with both "Referring, Generic" codes and the CSH account (9271030205716). BRAYN never sees
  what the Oracle ETL loads, so the list is applied in the `rh` views every page reads, the way
  RH-only works; nothing is deleted:
  - a test patient (listed by patient ID, RIS or PACS, never by name) is left out of every
    page: studies, RIS orders, steps, status history, RIS reports and ORU reports;
  - a placeholder referrer's exams stay in every count, with the referrer blank, so it leads
    no referrer list (matched by "Last, First" on PACS studies, by code on HL7). CRN texts the
    fallback contact straight away and records why;
  - a service account is left out of `std_resources_ris`, so of every staff list and the
    Report Composer.
  BRAYN names a listed patient, referrer or account on any HL7 message (`PLACEHOLDER_DATA`).
  Keeping such messages out of RAYD's tables comes with the BRAYN gate, per message type.
  Test patients are not listed yet: their IDs come from Monday's queries (see the Monday
  section). Cost: the views add roughly 0.15 µs per study scanned, and blanking the referrer
  about 0.5 µs (about +45 ms and +150 ms on a cold query over a year of studies, measured on
  a test database).

Numbered 15–21 in the estimates above, in this order: urgent emergent, shared filter panel,
R2I and BRAYN checks, ORU final-only, placeholders, CRN go-live, patient schedule lead time.

## Added 2026-11-14

22. **Daily Briefing snapshot, RH only.** See item 12's note: `ETL_JOBS/daily_analytics.py`
    keeps SR and times TAT on the PACS final signature.
    **Done 2026-11-14**, not deployed (`tests/test_daily_briefing.py`): structured reports,
    other objects and bone densitometry left out of every figure (modality from the device
    first); TAT from the PACS arrival to `COALESCE(rep_study_last_composed_ts,
    rep_final_timestamp)`; a run by hand (`python ETL_JOBS/daily_analytics.py`) now goes
    through the `rh` views too (`run_rh_only`). The site was already RH in the scheduled run.
    Left as it is: a gateway AE mapped to RH would carry both sites' images into
    `summary_storage_daily`; check on the server whether any gateway is mapped to a site.
    After deploy the next 05:30 snapshot shows the new figures; old snapshots age out in
    30 days.
23. **Yesterday tab, Orders ↔ PACS reconciliation.** See item 12's note: groups on
    `proc_id`; redo with Report 27's linked-group method, RH only, then give it its icon.
    **Done 2026-11-14**, not deployed (`tests/test_yesterday_reconciliation.py`): yesterday's
    RIS exams that reached Exam Done or later (status CM), grouped by `etl_orders.linked_id`
    (a step with none is its own group) = expected studies, against the PACS studies of the
    day. Orders still Scheduled or cancelled no longer count. The orders were already RH only
    (the `rh.etl_orders` view). "Orders Placed" is now "RIS Exams Done"; the panel has its
    info icon.
24. **Deploy the 2026-11-14 and 2026-11-15 work** (items 3, 4, 6, 11, 12, 16, 19, 22, 23,
    25, 13f, 13a; migrations 0148–0153) after item 4's Monday room-name check.
    Leave `POSTGRES_DB_SJH` unset until SJH's data is moved (13b). Then add Monday's
    test patients on the BRAYN console and check each placeholder record's "Reaches" count,
    and do item 13f's after-deploy steps (CHT accounts, one former viewer and tec).
    **2026-11-15: production is already at migration 0153** (the sample's manifest), so the
    code looks deployed; to confirm with the operator, then do the after-deploy steps above.
    **Still to deploy (2026-11-16):** migration 0154 (CRN hospital name), CRN email to SMS,
    item 6's "started" fix. A `git pull` and rebuild brings them all.
25. **ER dashboard onto the one report UI** (CLAUDE.md rule 8). The ORU tab was taken out of
    scope (operator, 2026-11-14) and stays the standalone page `/oru`.
    **Done 2026-11-14**, not deployed: the ER dashboard is Report 38 (`routes/report_38.py`,
    `templates/report_38.html`, migration 0150: report row, licence entry unless the licence
    switched `er_dashboard` off, access for every role but tec as the page had it). Opens at
    `/viewer/38`, `/er` redirects; the home page card is a report card shown to whoever has
    access. The shared left panel: dates (last 30 days by default), the reporting target in
    hours, and a modality filter (new). Tests: `tests/test_report_38.py`. After deploy: run
    migration 0150, then check the home card and a technologist account (no access).

## Added 2026-11-15

26. **How much SJH data RH's Postgres holds.** `scripts/sql/sjh_census.sql`, read-only:
    SJH studies (by site, per year), their series and patients, RIS orders by SJH's issuer
    and the steps, status history and reports hanging off them, PPS, ORU reports and their
    NLP rows, devices per site, and every table with a `site_id` column. SJH rows are
    recognised the way the RH-only views hide them, so the counts are what 13b will move.
    Checked on a migrated LAUMC database.
    **Run on production 2026-11-15.** RH's Postgres holds about a third of everything for SJH:

    | Data | SJH | Total | Note |
    |---|---|---|---|
    | PACS studies | 182,207 | 561,342 | 2021-04-13 to today (not 2019: SJH starts April 2021); 9,221 studies have no site |
    | series | 975,840 | 2,614,739 | images not counted (heavy) |
    | patients | 50,781 SJH only; 7,085 at both sites | 157,630 | the 7,085 are needed in both databases |
    | RIS orders | 294,907 | 917,496 | by SJH's issuer; `etl_orders.site_id` is never filled |
    | RIS steps | scheduled 272,114, arrivals 223,554, exam done 202,699, cancellations 17,826 | | |
    | RIS reports | 335,642 | 1,062,880 | `std_reports.site_id` never filled |
    | PPS | 198,961 | 610,525 | |
    | ORU reports, NLP rows | 160,228 each | 507,344 | its own `site_id` says 155,479; 20,706 have no site |
    | devices | 12 (1 gateway) | 90 | 73 RH, 5 no site |
    | RIS staff | 169 | 1,575 | 216 RH, 1,190 no site |

    Per year: 5,523 (2021), 21,510, 32,445, 39,664, 42,689, 40,376 (2026 so far). The PACS
    label says 191,705 SJH studies, 9,498 more than the resolved site: the double-read RH
    mammography stamped '1' (rule 0).
    **For 13b, to decide with the operator:** where the 9,221 studies and 20,706 ORU reports
    with no site go (today the RH views count them as RH); patients seen at both sites are
    copied, not moved; orders, RIS reports and visits are told apart by the RIS issuer, since
    their `site_id` columns are empty. Also found: `worklist_status_history` is empty on
    production (item 6, fixed).
**Users per site (operator, 2026-11-15)** — already possible since 13f/13a, checked on the
local stack with real accounts: (A) an RH user = role User, site RH: reads RH only, no site
dropdown, SJH refused; (B) an SJH user = User, site SJH: reads SJH's database only (signs in
once SJH has its database, after 13b); (C) a chief radiologist for both sites = Administrator
(or User) with RH and SJH: the header's site dropdown and the side-by-side views. Created in
Administration > User Management > Add user: role, then the site boxes; a User then gets its
pages and reports ticked per site in its drawer.

27. **Patient names in Postgres.** Four tables have a `patient_name` column (`hl7_orders`,
    `hl7_scn_studies`, `hl7_patients`, `cd_print_log`), and `hl7_orders.raw_message` and
    BRAYN's `hl7_message_archive` keep whole HL7 messages. **Operator, 2026-11-15: the HL7
    tables are the only ones allowed to hold names.** `cd_print_log` counted 2026-11-16: no
    name. **Done.** The sample export (item 28) still never takes names, HL7 tables included.
28. **Local LAUMC stack and sample data.** **Done 2026-11-15** (`scripts/local_stack.md`):
    the laptop's Docker runs the LAUMC branch with two databases (`etl_db`, `etl_db_sjh`),
    the PACS connection pointed at `oracle-disabled.invalid` so its start-up ETL can never
    reach the hospital PACS. `scripts/sample_data/export_sample.py` takes a date window
    from production read-only (by default patient IDs, accessions and UIDs hashed, birth
    dates cut to the year, report text dropped; never names, phones or raw HL7);
    `import_sample.py` loads it into a local stack only. With a sample, 13b's move can be
    rehearsed on the laptop first. Found on the way: the site lookup recursed ~1000 levels
    on every reload once a site database existed (fixed, with tests).
    **Loaded 2026-11-15:** production's 1–14 October, pseudonymised (4,492 studies, 6,508
    orders, 8,052 RIS reports, 4,416 ORU reports, 22,835 series, reference tables). Locally:
    2,393 RH studies, 1,870 SJH, 52 with no site; Report 22 shows 2,363 RH studies for the
    two weeks, Report 38 346 ER studies, SJH nothing until 13b moves its rows. The first
    export hung on `hl7_oru_reports` (fixed). The sample showed production's settings: BRAYN
    is on (`brayn_enabled`), CRN's hospital name reads **"Mazloum Hospital"** (item 20), and
    production is at migration 0153 (item 24).
29. **Cardiology purge not running on production.** ETL Phase 2c deletes the CARD-family
    studies (`CARD`, `SJH_CARD`, `CARDUS`, `SJHCARD`) of the two shared gateways
    (`SJHCSAPWFMFIR`, `LAUMCWFM2FIR`) every night. The October 1–14 sample still held 177
    of them, all `SJH_CARD`, SJH, last loaded 11–24 October, and the local ETL purged them
    at once. So on production 2c has not run since at least 24 October.
    **Cause, 2026-11-16:** production's `.env` has
    `RAYD_ETL_PHASES=1,2,2b,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,19` (left from a phased
    backfill): 2c is not in it ("Phase 2c ... not in RAYD_ETL_PHASES, skipped" at 05:00), nor
    18 (RIS device schedules, read by the capacity ladder, the AI report and the Live board:
    schedule changes on the RIS have stopped reaching RAYD) nor 20 (`fact_exam`, read by no
    page). **Fix:** add 2c and 18, recreate the app container (commands below); the next
    05:00 run purges the CARD studies, as migration 0111 and 2c always did.
    **Counted on production 2026-11-16:** 1,036 CARD gateway studies, study dates
    2026-07-28 to 2026-11-13, so 2c has been off since about late July and new ones still
    arrive every day. The `.env` change was made the same day; recreating the container
    starts no ETL (that happens only when a table is empty), so 2c first runs at 05:00 on
    2026-11-17. **Done:** counted 0 on 2026-11-17 after that run, and the deploy the same
    day kept `2c` and `18` in the phase list. They were SJH rows
    (RH reports never showed them), but they inflate SJH's census and 13b must not move them
    (CARD is always dropped, 13c). **On the server:** first count what 2c will delete
    (read-only, through psql in the database container), then change the line and recreate
    the container (`docker restart` does not re-read `.env`):
    ```bash
    sudo docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT COUNT(*), MIN(study_date), MAX(study_date) FROM etl_didb_studies WHERE UPPER(TRIM(storing_ae)) IN ('SJHCSAPWFMFIR', 'LAUMCWFM2FIR') AND UPPER(TRIM(study_modality)) IN ('CARD', 'SJH_CARD', 'CARDUS', 'SJHCARD');"
    ```
    ```bash
    sudo sed -i 's/^RAYD_ETL_PHASES=.*/RAYD_ETL_PHASES=1,2,2b,2c,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19/' /opt/rayd/.env
    grep RAYD_ETL_PHASES /opt/rayd/.env
    cd /opt/rayd && sudo docker compose up -d rayd-app
    ```
    Next morning: `sudo docker logs rayd_service 2>&1 | grep -E "Phase (2c|18)" | tail -5`.

## CRN go-live — this month (operator, 2026-11-15)

CRN is off (`crn_live_since` empty, provider "log", nothing sent). **Built 2026-11-15 and 2026-11-16**
(`tests/test_crn_sms.py`), not deployed:
- **LAUMC sends by email to SMS** (operator, 2026-11-16): one email per mobile to the
  hospital's email-to-SMS gateway, through the site's Email Server (Administration > Email
  Server, Microsoft 365 included). Admin > CRN > Settings, provider "Email to SMS": the
  gateway address, with the mobile as {number} (70123456), {intl} (96170123456) or {e164}
  (+96170123456), and an optional subject (for a fixed address that reads the number
  there). The gateway's domain must be among the Email Server's allowed domains; saving
  checks all of it, and the readiness panel shows where a sample mobile would be emailed.
- **e-tec SMS** (e-tecsms.com), ported from the Mazloum branch where CHT runs it, stays
  available but LAUMC does not use it: provider, username, password (stored encrypted),
  sender name; one POST per batch of up to 50 numbers. Another provider plugs in at
  `utils/crn_sms.send_sms`.
- **The hospital name** on the page a doctor opens was "Mazloum Hospital" (migration 0132's
  seed, ported from Mazloum). Migration 0154 sets each database's own site name: "LAUMC -
  Rizk Hospital", and "LAUMC - Saint John" in SJH's database. A typed name stays.

**To go live (in order):**
1. Deploy (git pull, rebuild; migration 0154 runs).
2. The email-to-SMS gateway is LAUMC's own, already in use by another application (operator,
   2026-11-16: no question to ask IT about it). Set up the Email Server (Microsoft 365:
   `docs/LAUMC_O365_EMAIL_SETUP.md`) with the gateway's domain in its allowed domains, then
   provider "Email to SMS" and the gateway address on Admin > CRN > Settings.
3. The CRN gateway (the page a doctor opens from the SMS): its address
   (`crn_public_base_url`), `crn_gateway_url` and API key, and IT's firewall rules
   (`docs/LAUMC_CRN_FIREWALL_REQUEST.md`).
4. The fallback contact (who is texted when the referring doctor cannot be reached) and
   the doctors' mobile numbers (Admin > CRN > Contacts; the RIS sync fills them nightly).
5. SMS wording signed off (only `{ref}` and `{link}`; never patient data).
6. A test SMS to a real phone (Settings > Test), then switch CRN on (Settings > Live).
The readiness panel on Admin > CRN > Settings shows each of these as ok / missing.

## Low priority


- **BRAYN revamp (operator, 18 Nov, low priority).** With the HIS and RIS feeds now reaching
  BRAYN, the operator found mistakes in the manual mappings and finds them rigid. Ask which
  mappings were wrong and what should be easier before changing anything (status map, field map,
  accession field per sender: SAP_P should be identified by ORC-2).
- **Live Department board (operator, 18 Nov, low priority):** needs cleaning and some changes,
  now that the RIS lifecycle feed is live. Ask for the list.

## Very low priority — later, as a goodwill gesture (added 2026-11-14)

- **Patient schedule lead time.** The time between when the patient booked the exam and the
  date and time the exam was booked for, with every breakdown the data allows: modality,
  procedure, room, patient class, ordering department, referring physician, priority, age
  band and sex, weekday and hour of booking, same-day vs advance bookings, and how many were
  later cancelled or rescheduled. The RIS orders pull already copies the exam's
  `SCHEDULED_DATE`, but not when the booking was made (`ORDERS.CREATED_ON_DATE` is only used
  as a filter). Decide with the operator which moment counts as "booked": the order's
  creation, or the time the step first got a Scheduled status in the RIS status history
  (Phase 17 already reads that history for arrivals).
  **Decided 2026-11-17:** booked = `ORDERS.CREATED_ON_DATE`. Built: `etl_orders.order_created_at`
  (migration 0160), copied nightly and once for older rows.
  **Report 40 built 18 Nov** (migration 0167 catalogue + licence; `routes/report_40.py`,
  `utils/schedule_lead_time.py`, `templates/report_40.html`, `tests/test_report_40.py`): the RIS
  exams whose appointment falls in the period (default: last full month), read from rpt.exams
  (the site's views) with the booking time joined. KPIs: median and 90th percentile lead time
  (days; median also in hours), same day %, 7+ days ahead %, cancelled %, scheduled more than once
  % (more than one Scheduled status in `std_worklist_scheduled`), booked after the appointment
  (by the clock, counted aside). Distribution in 9 bands, weekday × hour of booking, breakdown by
  modality, procedure, room, patient class, ordering department, referring, priority, age band,
  sex, weekday and hour booked. Filters: modality, class, department, room, priority. Excel of
  every exam (accession, patient ID, no names). Not checked on real data: the laptop sample has
  no booking times (it predates 0160).

---

## ⚠️ GOTCHAS / DECISIONS TO NOT RE-LITIGATE

- **RLS is LAUMC-branch-only** (`0050`/`0051`/`0052`). Do NOT merge to main/single-site
  branches. `0046`–`0049` are merge-safe no-ops. Migration numbering may collide with
  main later.
- **Extract filter (global, RIS)**: `ISSUER_OF_PLACER_ORDER_NUMBER IN ('SAP_PROD','SAP_SJH')`
  — the RIS holds other sites; this is both site scope and junk filter. Applied in
  `etl_orders.py`'s `ORDERS` join.
- **Never hardcode status 60/70/100** — always map via `worklist_status_map` (or the
  richer `std_status_ris.core_status_key` chain now available) — (Porter/Oral STR/
  General → Arrived; Contrast/Pre Exam → Started).
- **Table names can be misleading** — `SITE_WORKLIST` and `SITE_PPS` both have "SITE" in
  the name but neither is a hospital-site/org lookup (`SITE_WORKLIST` is just the RIS
  vendor's naming convention; `SITE_PPS` is a per-step QA/compliance extension of `PPS`).
  Don't assume a table resolves site/org from its name alone — verify.
- **NULL site = unassigned**, invisible under RLS by design. Org root `1` is deliberately
  unmapped in `site_org_map` (pre-scheduling orders). `resolve_ris_org` does NOT fall back
  to the default site.
- **`report.DOCUMENT_PLAIN_TEXT`** is the NLP feed — no RTF conversion needed (dropped).
  Blobs (DOCUMENT / PDF_DOCUMENT / MAP) intentionally NOT pulled.
- **Report accession is per-version** — amended versions get a NEW sequence; join the
  current study on the `is_max_version` row.
- **Report signature dates pulled RAW** — vendor: don't map PACS↔RIS statuses yet (Qr3),
  so KPI segment definitions are still open.
- **Mirth duplicate delivery is permanent** → MSH-10 idempotency is mandatory.
- **Listener contract**: whitelist-and-discard (parse ORM/ORU, ACK+ignore the rest, never NAK).
- **Placeholders ≠ NULL**: "Referring, Generic" (`4101031379966`/`...68` — seen again in
  the `RESOURCE_ID` sample, type-6/3 rows with value `SCH`), test patients, CSH service
  account → exclusion list, separate from NULL handling: BRAYN's `brayn_placeholders`,
  applied by the `rh` views (migration 0151, item 19).
- Backfill: **never** row-level the 166M image rows — aggregate at source to ~614k/study
  (`LAUMC_DATA_REQUEST.md` §B5) if the full Phase 3/4 row-level sync ever proves too slow
  or unnecessary.
- Site vocabularies may change at the ~2027 RIS/PACS upgrade → only `sites` / `site_org_map`
  rows change, never code.
- **NO PATIENT NAMES in Postgres, ever** (operator instruction, 2026-07-27), **except the
  HL7 tables** (`hl7_*`, BRAYN's message archive: operator, 2026-11-15). Staff/resource
  names ARE pulled (`std_resources_ris`) — different rule, don't conflate the two.
  Free-text clinical notes fields follow the same exclusion logic even when not literally
  a "name" column — see `std_pps` (`TECHNURSE_NOTES`/`DEMONSTRATION_NOTES`, never
  fetched) and `std_site_pps_ext` (6 columns excluded: `HOLDER_NAME` + 5 comment fields).
  Default toward excluding free text/names; ask if genuinely needed.
- **`RESOURCE_ID.RESOURCE_ID_KEY`**, not `PERSON_KEY`, is what `*_RESOURCE_ID_KEY` columns
  elsewhere (REPORT/ORDERS/SITE_WORKLIST) actually reference. But `std_pps.primary_tech_
  person_key` and `.created_by_person_key` genuinely ARE `*_PERSON_KEY` (not
  `*_RESOURCE_ID_KEY`) — join `std_resources_ris.person_key`, not `.resource_id_key`, for
  those two specifically. Check the exact column suffix before assuming which join applies.
- **Two RIS-authoritative device-availability tables are explicitly NOT editable from
  RAYD** (`std_modality_exceptions`, `std_schedule_template_items`, migration 0067) —
  don't build an admin edit route for either; that's how the "not editable" instruction
  is enforced (no DB-level lock, just no UI).
- Reference/catalog tables (Modality, Procedures, Ordering Orgs, Status, Priorities,
  Dictations, Modality Exceptions, Schedule Template Items) = full pull, no date filter.
  Transactional tables (Orders, Visits, Patients, Resources, PPS) = also currently full
  pull for Patients/Resources (no clean watermark available); Orders/Visits/PPS use
  `created_on_date`/`created_date >= go_live`.
- `update.sh` is the tool for pushing fixes to the live LAUMC install
  (`cd /opt/rayd && sudo bash update.sh LAUMC`). `install.sh` is fresh-install / data-reset
  only — do not use it on the live site.
