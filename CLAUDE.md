# RAYD-Statapp — Agent Context

## Project
Flask/PostgreSQL radiology statistics platform for a medical imaging center (Intermedic, Beirut, Lebanon).
Pulls DICOM study data from a PACS Oracle DB via ETL, receives HL7 ORU radiology reports, and serves
analytics dashboards for radiologists and administrators.

## Stack
| Layer | Tech |
|-------|------|
| App server | Flask 3 + Gunicorn, Python 3.11 |
| ORM | Flask-SQLAlchemy (SQLAlchemy 2) |
| Database | PostgreSQL 15 (`rayd_db` container) |
| NLP worker | medspaCy in separate `rayd_nlp` container |
| Reverse proxy | nginx (`rayd_proxy` container) |
| ETL source | Oracle PACS via `oracledb` (cx_Oracle compatible) |
| Scheduling | APScheduler (inside main container) |

## Containers
```
rayd_proxy   nginx:stable-alpine        — TLS termination, ports 80/443
rayd_service python:3.11 (Dockerfile)   — Flask app, port 6661 internal
rayd_nlp     python:3.11 (nlp_worker/)  — medspaCy batch processor, no exposed ports
rayd_db      postgres:15                — primary DB, port 5432 (dev: exposed to host)
```

## Key Files
```
app.py                          — app factory, blueprint registration, APScheduler jobs
db.py                           — SQLAlchemy setup, ORM models, permission helpers
utils/roles.py                  — the four roles (Super user, CHT, Administrator, User), their
                                   capabilities, sites and per-site access (item 13f, rule 9)
utils/site_db.py                — SJH in its own database (item 13a, rule 10): POSTGRES_DB_SJH,
                                   per-request routing (db.SiteSession), site switch, user copy
db_bootstrap.py                 — loads init-db/schema.sql into an empty database (site DBs, tests)
ETL_JOBS/etl_site_route.py      — item 13b: SJH's rows from RH's database into SJH's (natural keys,
                                   verified, then deleted from RH); one-time move from the command
                                   line, then the ETL's last step every night (off until the move
                                   recorded itself). A new table holding site rows needs a line in
                                   its TABLES list. Rows arriving after their study moved (notes, PACS
                                   signatures, RIS reports) are matched with the studies the site
                                   database holds (_STRAYS, 2026-12-16): a step that cleans or fills
                                   by "study on RH" must look in utils/site_db.site_engines() too
scripts/sjh_move.sh             — the one-time move on the server, unattended (check | copy | move:
                                   backup, POSTGRES_DB_SJH on, dry run, copy, move, VACUUM, counts);
                                   scheduled for Sun 22 Nov 2026 01:00 (docs, item 13)
routes/site_controller.py       — POST /site/switch, the header's site dropdown
routes/
  report_22.py                  — main radiology stats (date/modality/physician filters)
  super_report.py               — aggregated multi-section report; page script static/js/super_report.js
                                   (2026-11-20); dates validated (400); tests in
                                   tests/test_super_report.py. Speed (2026-12-11, a year took 127 s):
                                   both periods run at once (_collect_periods, a thread each, the
                                   request's site + rh scope); each period reads the view once into
                                   a temp table every figure reads (_studies_once): a query reading
                                   a new s.* column adds it to _STUDY_COLS. Its blocks (key, label, the slow data
                                   sections each needs) are utils/super_report_blocks.py: a hidden
                                   block is neither queried nor written about; both periods get the
                                   same sections. The written analysis is by rules,
                                   utils/super_report_analysis.py (item 42, 2026-11-26: changes in
                                   counts then %, from 10 %, what drives them, data checks, "To act
                                   on this week"; tests/test_super_report_analysis.py); the old
                                   narrative and its sr_* thresholds are gone. Blocks chosen per
                                   user / for everyone (super_report_layouts, main database, 0183)
                                   and per preset; scheduled emails (utils/super_report_email.py,
                                   0184, per site database, settings capability): the analysis and
                                   key figures as HTML + an .xlsx per block, through the one mail
                                   server (worklist_email.send_mail, html=), app.py job every minute. Patient Schedule Lead Time card
                                   (2026-11-21): Report 40's build() (utils/schedule_lead_time.py)
                                   on the page's period, the comparison's headline beside it, a
                                   narrative section; only the Modality filter applies (the others
                                   are PACS study filters); links to Report 40 when it may be opened.
                                   Block critical_tat (2026-12-13): Report 36's "Critical results"
                                   (utils/critical_tat.build + summary) on the studies read once,
                                   page filters, ER included; card, analysis section + action,
                                   email figures + sheet. Block findings (2026-12-13,
                                   utils/report_findings.py): studies per NLP label, both periods,
                                   descriptive (no action). Both run in a savepoint, so a failure
                                   keeps the studies read once
  report_25.py                  — shift & device utilization (its four turnaround copies went to
                                   Report 36 on 2026-11-23, item 14c: a note links there). Patient
                                   journey: resident / radiologist from the PACS groups + overrides
                                   (utils/pacs_roles), never the RIS role (most residents hold a
                                   RAD key, 2026-12-15, tests/test_report_25_journey.py). Its final
                                   report (2026-12-16): rep_study_last_composed_* is the approval only
                                   once approved, the resident's wet read until then; written last by a
                                   resident = preliminary, final only by a PACS or RIS approval
  report_36.py                  — ONE PAGE WITH REPORT 41 since 2026-12-16 (operator: fewer cards in
                                   Clinical KPIs; migration 0196): turnaround_page() draws it at
                                   /report/36 and /report/41, tab groups "By radiologist" (36) and
                                   "By exam" (41). Still two reports for access and licence (41 lists
                                   MRNs): a group shows only to whoever may open its report; one card,
                                   36's, 41's only for an account without 36. A filter one group reads
                                   has group= (data-group) and shows with its tabs. Approvals: PACS
                                   audit trail in 36, RIS in 41, on purpose. Radiologists and Residents
                                   tabs: a name filter of their own (R36.people, browser only, 2026-12-16)
                                   over the per-person table, the chart and the KPI card's list.
                                   Report 36, Radiologist TAT & Reporting Analytics: every TAT (operator
                                   2026-11-19), each tab loaded alone. ER studies left out (2026-12-07,
                                   report_filters.er_study_sql = Report 38's rule: PACS location ER
                                   / emergency class, OR a HIS order from EM, ER or ED, -J at SJH,
                                   whose PACS writes no location, 2026-12-11, OR class E, OR a RIS order
                                   of urgent / emergency priority, etl_orders.order_priority =
                                   SITE_WORKLIST.ORDER_PRIORITY, migration 0201, 2026-12-22); saved presets. Tab "Time bands" (item 14a,
                                   utils/tat_bands.py): wet read and approval per person, modality
                                   and patient type, from RIS exam done or PACS arrival, in bands
                                   the hospital sets (settings tat_bands_wetread / _approve, saved
                                   from the tab with the settings capability), PACS audit trail.
                                   Report 32's "Reports per Radiologist per Day" (14b) comes from
                                   the same module. Check against PACS: scripts/sql/item14_validate_oracle.sql.
                                   Tab "Waiting to be read" (item 45, 2026-11-27, utils/unread_assigned.py):
                                   exams whose RIS status is exam done, per ASSIGNED radiologist =
                                   SITE_PPS.ASSIGNED_TO (std_site_pps_ext.assigned_to, resource key as
                                   text, via std_worklist_exam_done's pps_key), counted per name; the
                                   columns named ASSIGNRAD* / ASSIGNED_RADIOLOGIST are empty or dead
                                   (scripts/sql/assigned_radiologist_oracle.sql).
                                   Tab "Critical findings" (2026-12-13, "Critical results" until
                                   2026-12-16, utils/critical_tat.py):
                                   studies whose ORU affirms a finding ticked critical
                                   (hl7_oru_analysis.is_critical) vs every other reported study,
                                   from RIS exam done (else PACS arrival) to the first result
                                   (prelim or final) and the final report, in the Time bands tab's
                                   bands; per finding, month, modality, patient type
  report_38.py                  — (one card with Report 37 on the dashboard, a button each, 0197)
                                   Report 38, the ER dashboard (until 2026-11-14 the page /er,
                                   routes/er_dashboard.py; /er redirects); migration 0150. Reworked
                                   2026-12-22 (utils/er_reading.py, operator): each person's OWN step
                                   from the PACS audit trail, resident first open -> wet read,
                                   radiologist first open (after the wet read) -> approval, vs the
                                   panel's target (1 h); compliant = 100 % within (COMPLIANT_PCT);
                                   studies read within / outside per person; beside it per study
                                   PACS insert -> approved (arr_*) and first open by anyone -> approved
                                   (opn_*), approved = audit approve, else rep_final_timestamp (mostly
                                   empty on LAUMC); a CSV per chart + one row per study
                                   (/report/38/export.csv?part=). Unread list and K-means gone. Section "Critical results in
                                   the ER" (2026-12-13): Report 36's critical tab for ER studies
                                   (utils/critical_tat.build, within_h = the page's target)
  report_39.py                  — Report 39, Staff status (item 9, migration 0157): everyone on the
                                   RIS and PACS by PACS group and RIS role, who left (inactive on
                                   the RIS and/or PACS, utils/staff_status.py), their activity in
                                   the period, Excel for the manager, and the switch (settings
                                   capability) that makes every report read "Former staff" for them
  report_27.py                  — Report 27, "HIS vs RIS vs PACS" (card, 0187): RIS orders vs PACS; its second tab (?tab=his) is HIS
                                   orders vs RIS (item 1, utils/his_ris.py): the HIS's ORMs
                                   (hl7_orders, MSH-3 in settings his_sending_apps, default SAP_P)
                                   matched to etl_orders by HIS order number; hospital from the RIS
                                   issuer, else the HIS location; reads every site's RIS orders to
                                   decide, then keeps the served site. Filters (2026-12-16): Modality and
                                   RIS Room on the RIS tab (_order_filter: the study's device, else the
                                   booked one; both sides of the agreement), Room / HIS location / class
                                   on the HIS tab (his_ris.FILTER_FIELDS); exports take the same
  report_40.py                  — Report 40, Patient Schedule Lead Time (item 21, migration 0167):
                                   order creation on the RIS (etl_orders.order_created_at) to the
                                   appointment, by every rpt.exams dimension + ordering department;
                                   cancelled, scheduled more than once; utils/schedule_lead_time.py
  report_41.py                  — its tabs are the "By exam" group of Report 36's page (above):
                                   /report/41/part/<tab>, templates/_report_41_exams.html; the fourth
                                   is "Critical notes" on the page, "Critical results" in Excel.
                                   Report 41, report turnaround by patient type (2026-12-14, migration
                                   0194): RH exams Urgent (Report 38's ER rule) / IN (class I) / OUT
                                   (class O), exam done, arrival, first open (audit), sticky note,
                                   Signed 1 + resident and Approved + radiologist (RIS std_reports,
                                   earliest over versions), first open by a radiologist after Signed 1;
                                   minutes + YES/NO against utils/report_41.LIMITS; one .xlsx per
                                   patient type. Any period go-live..today (400 outside; opens on the
                                   current year; the "Since go-live" button was removed). First opens only from the
                                   audit copy, never before 01-Jan-2026 (OPEN_DATA_FLOOR; the copy is
                                   NOT extended back, operator 2026-12-14: volume): earlier exams
                                   blank there and not measured. Sources read once, set-based (no
                                   per-study LATERAL), streamed (server-side cursor; xlsx in
                                   constant_memory), page keeps 500 rows a type, shown 25 at a
                                   time (pager, browser only, 2026-12-16). Round 2
                                   (2026-12-14, migration 0195): "First open by", "Sticky note by",
                                   "First open after signed 1 by" (alias map, else login as a name,
                                   Former staff masked in code); Excel durations are real [h]:mm
                                   (page keeps minutes), title/period/notice rows, frozen header +
                                   2 columns, filters, banding, A4 landscape 1 page wide, Summary %
                                   and h:mm, Definitions one line per column; a Download Excel button
                                   on each tab too. Fourth tab "Critical results" = the hospital's
                                   scripts/sql/critical_results_simple_oracle.sql on RAYD's copies:
                                   a note in etl_sticky_notes with critical_found / _reported (CRITICAL
                                   + FOUND / REPORTED, classified IN ORACLE by etl_sticky_notes.py,
                                   text never fetched, from 2026-01-01; attributes = DIDB_STUDY_DATA.
                                   ATTRIBUTES, other-than-113000 rows copied only when critical), or
                                   etl_didb_studies.critical_results_status on a study of the period;
                                   clock = first 'open' by the resident (first wetread login, else
                                   rep_prelim_signed_by; the SAME login exactly, @domain included,
                                   operator 2026-12-14), else by anyone, in [LEAST(study date,
                                   arrival) - 1 h, first note]; YES / NO / NO OPEN / NO NOTE. SR, OT
                                   and BMD left out, as on the other tabs.
                                   Sticky-note readers (Report 37, Report 41's column) keep
                                   attributes 113000 only. One-time catch-ups: settings
                                   critical_notes_classified, critical_flags_filled.
                                   Check against PACS: scripts/sql/critical_notes_check_oracle.sql
                                   Speed (2026-12-14, a year 13.7 s -> 3.2 s, same rows): JIT off
                                   per query (SET LOCAL, it compiled 4.4 s); first opens through
                                   the (study_instance_uid, event_at) index, LIMIT 1 a study, the
                                   readers as an array. The query fills a temp table (ON COMMIT
                                   DROP) and the cursor reads that: a server-side cursor's query
                                   gets no parallel workers, 288 s on production vs 5.8 s whole.
                                   ONE TAB A QUERY (operator 2026-12-15): Generate reads the tab
                                   picked (hidden field tab), a tab clicked after Generate loads
                                   itself; the period's studies + patient type go first into a temp
                                   table, ANALYZEd, then the heavy query reads one type (asked for
                                   one type inside the query, the planner expected 1 study: 210 s
                                   for OUT). Each tab and export logs its time (logger report_41)
  report_ai.py                  — Report AI (/report/ai, stays a standalone page: operator 2026-11-18):
                                   storage, volume, device and referrer tabs. Forecasts from
                                   utils/forecasting.py (Prophet + a sequential correction on its
                                   own errors, holiday calendar ai_calendar, migration 0169), trained
                                   nightly at 06:30 per site database and stored in ai_forecast; the
                                   page never fits a model. Its cache keys on forecasting.generation()
                                   (a finished run renews it); device map joined LATERAL ... LIMIT 1;
                                   utilization limits are settings ai_util_*_warn_pct (2026-11-20). Calendar editable here (settings
                                   capability, SHARED_TABLES); referrers by a share test, not a
                                   forecast. What the data showed and why this model: the
                                   docstring of utils/forecasting.py and migration 0169
  report_37.py                  — Report 37, JCI urgent emergent (the former Sticky Notes page,
                                   /sticky-notes redirects; report card next to ER in Clinical KPIs;
                                   per-user report access; report_template row + licence in migration
                                   0147; shared filter panel), worked out in utils/sticky_notes.py,
                                   whose docstring holds the customer's request. Reads Postgres
                                   only, a day late; only the ETL may read the PACS server, so
                                   never poll it. First open (2026-11-17) = the first image open
                                   or lock by a resident/radiologist in the PACS audit trail
                                   (AUDITING.AUDIT_LOG, Carestream), copied nightly through its
                                   EVENT_DATE index by ETL_JOBS/etl_pacs_audit.py into
                                   etl_pacs_audit_events (migrations 0155, 0156: open, lock, and the
                                   approve/wetread signatures that Report 32's turnaround reads,
                                   utils/sign_tat.py; never copies names, IDs or descriptions). Studies
                                   before the copy keep "first open seen", the earliest open a
                                   nightly snapshot caught.
                                   ETL_JOBS/etl_sticky_notes.py copies note times nightly; note
                                   text is never read. Its two tables are read through a study, so
                                   no rh view. utils/sticky_notes_monthly.py keeps each month's
                                   workbook from the 2nd and emails it through the mail server
                                   (email_server.py). Migrations 0143, 0144, 0146, 0147
  oru_analytics.py              — HL7 ORU analytics (NLP word cloud, critical findings log). "Critical"
                                   = a vocabulary label ticked critical (oru_diagnosis_vocabulary.
                                   is_critical, migration 0191, Manage Keywords; a label is critical
                                   when all its phrases are ticked), or an admin's oru_crit: word;
                                   the built-in CRITICAL words no longer list a report.
                                   "Check the Findings" card (2026-12-13, migration 0193,
                                   utils/oru_checks.py, static/js/oru_checks.js): a radiologist
                                   marks random labelled reports right / wrong (why) / not sure
                                   per finding, 50 each; NLP right = right / (right + wrong), its
                                   precision only. oru_label_checks follows its report (site route)
  viewer_controller.py          — daily briefing, home dashboard
  mapping_controller.py         — AE/modality/procedure mapping config (lazy-loaded tabs)
  hl7_orders_route.py           — HL7 order analytics
  department_board.py           — Live Department board (/viewer/department), reworked 2026-11-19
                                   (item 38): one card per RIS room (room name; RIS rows of
                                   aetitle_modality_map by room_code) of ONE hospital, its own
                                   RH/SJH switch; per room today's appointments, arrived + wait
                                   (red past a per-modality limit), the running exam's expected
                                   end (booked minutes; orange late), done too early (yellow),
                                   utilization. Limits in settings department_board_limits
                                   (settings capability). Reads brayn_study_state only (data in
                                   utils/department_board.py; ris_room / appointment_at /
                                   booked_minutes from the RIS's ORC-16 / OBR-36 / OBR-27,
                                   migration 0173), always on the MAIN database (MAIN_BLUEPRINTS),
                                   hospital time — EMPTY while BRAYN is off. "Side by side" (2026-11-24) splits the screen
                                   into one live board per hospital of the account; an exam with no
                                   "exam done" ends when the next patient starts in its room.
                                   /viewer/live (live_feed, RIS SPS via Oracle) redirects here.
                                   Licence + page permission `live_feed`
  worklists.py                  — Report Composer (/report-composer; RAYD V2.0 editor from HL7 via
                                   Bekaa, 2026-11-02). Renamed 2026-11-04: Philips uses its earlier
                                   name, which must appear nowhere, on any branch (see
                                   tests/test_report_composer_name.py). Tables, code and API paths
                                   still say worklist. "Worklist" in a RIS sense stays as it is.
                                   One example report left (migration 0181). Every date filter also
                                   takes days and times (windows of days, from → to, through
                                   midnight: engine._windows_sql), for after-hours reports.
                                   WRITTEN AS A SENTENCE since 2026-11-21 (operator: the left panel
                                   of 11-20 and the pivot builder that followed were "still not user
                                   friendly", spreadsheet words, no clear start; "even myself"):
                                   a start screen ("What do you want to know?": a tile per dataset
                                   with one-click questions, then the saved reports), then
                                   "Show [number of exams] for each [Room] and [Month] during [last
                                   month], [after hours only] using the [Scheduled for] date where
                                   [Patient type is Emergency]", each blue word clicked to change it
                                   (no field list, no drag and drop, no Rows/Columns/Values words);
                                   the answer right below, live; views table / bars / stacked / line
                                   / pie / heatmap / list. "for each" = output.rows (+ output.cols
                                   when the last grouping goes across the top: a chart's colours, a
                                   heatmap, a table when "Put … across the top" is ticked; up to 4).
                                   The period is the criterion of the date "used" (WHEN in the
                                   script), its days and times that criterion's windows, with
                                   one-click choices: weekdays, weekends, after hours (the
                                   customer's: Mon-Fri 19:00 → 07:00, Sat 13:00 → Mon 07:00), day
                                   hours. More (…): save a copy, name / folder / sharing, versions,
                                   scheduled emails, the SQL drawer, delete. Drill-down
                                   /worklists/api/drill (compile_definition(drill=...): the cell's
                                   grouping expressions as criteria). Page script
                                   static/js/report_composer.js; the definition format is unchanged.
                                   REPLACED Custom Reports (custom_reports.py,
                                   report_widgets.py and 3 templates removed; same licence key +
                                   page permission `custom_reports`; /reports/custom redirects).
                                   Reads only the rpt.* views of migration 0136: rpt.exams (RIS
                                   exam from the Oracle RIS ETL, Report 35's definitions) + Bekaa's
                                   PACS views (studies, series, reports, findings, storage, crn).
                                   Catalog in utils/worklist_catalog.py (tests fail if a view
                                   column is undocumented); SQL runs only as the rpt_<db> role.
                                   Scheduled emails (settings capability; migration 0138): utils/worklist_email.py
                                   mails saved reports as .xlsx through settings smtp_*, only to
                                   smtp_allowed_domains. Off until the relay is set. Microsoft 365
                                   signs in with OAuth (client credentials, XOAUTH2; migration 0140,
                                   docs/LAUMC_O365_EMAIL_SETUP.md)
  email_server.py               — Administration > Email Server (/admin/email-server), settings (Super user, CHT, Administrator),
                                   no licence: the one mail server (settings smtp_*) that Report
                                   Composer's schedules and the Sticky Notes monthly report send
                                   through. Moved out of Report Composer 2026-11-07
  report_cache.py               — shared cache/dropdown helpers
hl7_listener.py                 — MLLP :6661: stores ORU (fill-only), orders, PACS completions;
                                   then hands each message to BRAYN AFTER the ACK. Item 13d: an HIS
                                   order goes to its hospital's database (PV1-3.7, utils/hl7_site.py)
                                   once that hospital's one-time move recorded itself; ORUs stay on
                                   the main database (no hospital in them; NLP worker and CRN read
                                   it), the nightly site route moves SJH's
utils/brayn_shadow.py           — BRAYN on LAUMC, OBSERVING ONLY (migration 0133, 2026-10-26):
                                   archive after the ACK, background worker screens into
                                   BRAYN's own tables, 15-min sweep. Off until
                                   settings.brayn_enabled = 'true'. Never writes etl_*,
                                   hl7_orders or hl7_oru_reports; never holds a message
                                   ('quarantined' = "not identified"). Its transactions run
                                   on hospital time via clock() — LAUMC's Postgres is UTC.
routes/brayn_console.py         — BRAYN console (/brayn, Administration → BRAYN), SUPER USER + CHT:
                                   on/off switch, To fix + Re-check, messages, study
                                   timeline, notes, settings. Writes BRAYN tables only
                                   (status map, accession field, steps, checks); devices
                                   stay in Mapping. "Not identified" = HL7's "held"
utils/brayn*.py, hl7_parse.py, hl7_fieldmap.py, hl7_dictionary.py, hl7_ingest.py
                                — the BRAYN engine, hand-ported unchanged from the HL7
                                   branch (2026-10-26); hl7_ingest is used for archive +
                                   persist_parsed only (no projector on LAUMC)
tests/                          — pytest, own DB rayd_pytest_laumc: listener baseline
                                   (what LAUMC stores today) + BRAYN shadow, incl. "LAUMC
                                   writes the same with BRAYN on or off"
ETL_JOBS/
  etl_job.py                    — Oracle → PostgreSQL ETL pipeline
  etl_analytics_refresh.py      — storage summary rollup (Phase 7 of the main ETL sync,
                                   `daily_etl_sync`, runs nightly at 05:00 — NOT the
                                   separate 05:30 `daily_analytics_snapshot` job, which
                                   runs ETL_JOBS/daily_analytics.py instead, populating
                                   analytics_snapshots for the daily briefing)
nlp_worker/worker.py            — standalone medspaCy batch loop (polls every 60s). Bumping
                                   _NLP_MODEL_VERSION re-reads every report in place (run_upgrade,
                                   ~45 min for 353K); is_critical follows the vocabulary's tick
                                   (run_critical, no NLP). v5 = migration 0191's phrases; v6 =
                                   0192 + _PATTERN_RULES (spaCy token patterns, "rupture of the
                                   ACL" → Tendon / Ligament Rupture, counted as the label's first
                                   phrase) + a sentence starts at a digit after ". ". medspaCy runs
                                   only in rayd_nlp: tests/test_nlp_v6_medspacy.py runs there
migrations/NNNN_*.sql           — schema migrations (canonical source of truth)
init-db/schema.sql              — initial schema applied by docker-entrypoint
install.sh                      — full production install script
```

## DB Schema

### Core ETL tables
```
etl_didb_studies
  study_db_uid BIGINT PK, patient_db_uid, study_date DATE, study_modality VARCHAR(50),
  storing_ae TEXT, accession_number TEXT, number_of_study_images INT,
  report_status TEXT, order_status TEXT, study_has_report BOOL,
  rep_final_timestamp TIMESTAMP, rep_final_signed_by TEXT,
  reading_physician_id BIGINT, reading_physician_first_name TEXT, reading_physician_last_name TEXT,
  referring_physician_first_name TEXT, referring_physician_last_name TEXT,
  rep_prelim_timestamp TIMESTAMP, patient_class TEXT, patient_location VARCHAR(3),
  study_description TEXT, study_body_part TEXT, age_at_exam NUMERIC(5,2),
  gateway_ae VARCHAR(100)            -- migration 0164: for a study that came through a gateway
                                     -- (SJHCSAPWFMFIR, LAUMCWFM2FIR) with an original AE, storing_ae
                                     -- holds the SCANNER and this the gateway (etl_didb_studies.
                                     -- GATEWAY_AES, device_of); "came through a gateway" in SQL is
                                     -- GATEWAY_STUDY_SQL, never storing_ae alone
  original_storing_ae VARCHAR(100)   -- the device behind a gateway (SJH's middleware
                                     -- SJHCSAPWFMFIR keeps it; migration 0159). Cardiology devices
                                     -- (EPIQCVX, AZURION) are skipped at extract and purged
                                     -- (etl_didb_studies.CARDIOLOGY_AES, operator 2026-11-17)

etl_patient_view
  patient_db_uid BIGINT PK, id TEXT (PACS ID), fallback_id TEXT (= FALLBACK_PID, the MRN: equals
  the HIS's PID-3 for 99.3 % of exams, 7 Dec 2026), birth_date, sex, gender, age_group,
  number_of_patient_studies / _series / _images, mdl_patient_dbid -- no name (rule: names only
  in hl7_* tables)

etl_orders
  order_dbid BIGINT PK, patient_dbid TEXT, study_db_uid BIGINT,
  proc_id TEXT, proc_text TEXT, scheduled_datetime TIMESTAMP,
  order_status TEXT, modality TEXT, has_study BOOL, order_control TEXT,
  placer_order_number TEXT (HIS order number = ORM ORC-2), order_created_at TIMESTAMP (booked;
  RIS ORDERS.CREATED_ON_DATE) -- migration 0160, one row per RIS worklist row (SPS)
  booked_ae_title VARCHAR(100) -- the device the RIS booked (SPS.MODALITY_KEY -> MODALITY.AE_TITLE),
  migration 0172; re-read every night for bookings from 30 days ago on (SPS has no change date)
  RIS steps (std_pps) link to PACS by study UID, else by this order's accession (etl_ris_pps.py)

etl_didb_serieses       — DICOM series detail (series_db_uid, study_db_uid, modality, body_part_examined)
etl_didb_raw_images     — DICOM image detail (raw_image_db_uid, study_db_uid, series_db_uid)
etl_image_locations     — image file sizes (raw_image_db_uid, image_size_kb, file_system)
etl_job_log             — ETL run history (job_name, status, start_time, records_processed, error_message)
```

### HL7 tables
```
hl7_oru_reports
  id SERIAL PK, accession_number TEXT, patient_id TEXT,
  procedure_code TEXT, procedure_name TEXT, modality TEXT,
  physician_id TEXT, report_text TEXT, impression_text TEXT,
  result_datetime TIMESTAMP, received_at TIMESTAMP DEFAULT now()

hl7_oru_analysis        — written by nlp-worker; never update directly from main app
  id SERIAL PK, report_id INT → hl7_oru_reports(id) UNIQUE,
  affirmed_labels TEXT[], is_critical BOOL, nlp_version TEXT, analyzed_at TIMESTAMP

hl7_orders
  id SERIAL PK, accession_number TEXT, patient_id TEXT,
  procedure_code TEXT, modality TEXT, order_date TIMESTAMP,
  completed_at TIMESTAMP, pacs_done_at TIMESTAMP,
  patient_class VARCHAR, patient_location VARCHAR
```

### Configuration
```
aetitle_modality_map    — AE title → canonical modality
  id SERIAL PK, aetitle VARCHAR NOT NULL, modality VARCHAR NOT NULL,
  daily_capacity_minutes INT DEFAULT 480

db_params               — external DB connections (Oracle PACS source, etc.)
  id SERIAL PK, name VARCHAR(100) UNIQUE, db_role VARCHAR, db_type VARCHAR,
  host VARCHAR, port INT, sid VARCHAR, username VARCHAR, password VARCHAR (encrypted),
  conn_string TEXT, mode VARCHAR, created_at TIMESTAMP, updated_at TIMESTAMP

settings                — key/value store for app config and license
  key TEXT PK, value TEXT
  Notable keys: license (JSON), demo_mode, demo_start, demo_end, demo_user,
                shift_morning_start/end, shift_afternoon_start/end, shift_night_start/end,
                oru_crit:<keyword> (custom critical NLP terms)

go_live_config          — ETL minimum date; ETL ignores studies before this date
  id SERIAL PK, go_live_date DATE

device_exceptions       — per-day capacity overrides for specific AE titles
  id, aetitle, exception_date DATE, actual_opening_minutes INT, reason VARCHAR

device_weekly_schedule  — standard weekly schedule per AE title
  aetitle VARCHAR, day_of_week INT (0=Mon–6=Sun), std_opening_minutes INT DEFAULT 720
```

### Users / Auth
```
users
  id SERIAL PK, username VARCHAR UNIQUE, email VARCHAR, password_hash VARCHAR,
  role VARCHAR NOT NULL (superuser | cht | administrator | user; CHECK, migration 0152),
  status VARCHAR (active | pending | disabled)

user_sites              — sites an account may open (RH, SJH); a Super user holds all
  user_id → users ON DELETE CASCADE, site_id → sites, PK (user_id, site_id)

user_page_permissions   — a User's feature pages, per site (utils/roles.PAGES)
  user_id, site_id (default rayd_default_site_id()), page_key, is_enabled;
  UNIQUE (user_id, site_id, page_key)

report_access_control   — a User's numbered reports, per site
  user_id, site_id (default rayd_default_site_id()), report_template_id, is_enabled;
  UNIQUE (user_id, site_id, report_template_id)  -- not (user_id, report_template_id) since 0152

active_sessions
  session_id VARCHAR PK, user_id INT, role VARCHAR, ip_address VARCHAR,
  login_time TIMESTAMP DEFAULT now()
```

### Procedures / AI clustering
```
procedure_canonical_groups
  id SERIAL PK, canonical_name TEXT, cluster_confidence NUMERIC,
  source TEXT (ai_suggested | manual), approved BOOL DEFAULT false

procedure_canonical_members
  group_id INT → procedure_canonical_groups(id), procedure_code TEXT

procedure_duplicate_candidates
  id SERIAL PK, code_a TEXT, code_b TEXT, status TEXT (pending | merged | dismissed)

procedure_duration_map
  procedure_code TEXT, modality TEXT, avg_duration_minutes NUMERIC

ai_nlp_cache            — TF-IDF / K-means secondary NLP (scikit-learn, main app)
  id SERIAL PK, source_id INT → hl7_oru_reports(id),
  classification VARCHAR(20), keywords JSONB, cluster_id INT,
  cluster_label TEXT, severity_score NUMERIC(3,1), processed_at TIMESTAMP
```

### Analytics
```
analytics_snapshots
  snapshot_date DATE PK, data JSONB

procedure_exceptions    — legacy exceptions table (see device_exceptions for current)
```

## Critical Conventions

0. **RH only** — SJH appears in nothing on this branch (operator, 2026-11-05), and SJH rows are
   not deleted from RAYD. Web requests read filtered views in schema `rh` through a
   transaction-local search_path (`utils/rh_scope.py`, migration 0145); the ETL, listener, NLP worker
   and CRN read the real tables. A new table holding SJH rows needs a view in `rh_refresh_views()`.
   The same views leave out BRAYN's placeholder list (`brayn_placeholders`, migration 0151, kept on
   the BRAYN console): a test patient's rows; a placeholder referrer's name ("Referring, Generic":
   the exam still counts, the referrer reads blank); service accounts in `std_resources_ris`.
   They also replace staff who left (item 9, migration 0157, `utils/staff_status.py`): while
   `settings.staff_left_hidden` = 'true', a leaver's login and name on studies and RIS staff rows
   read 'Former staff' (every count stays). A new `etl_didb_studies` column holding a staff login
   goes in `login_cols` of `rh_refresh_views()`; a table outside the views that names staff (the
   PACS audit copy) masks in code with `staff_status.left_logins_sql()`. Who left is the
   materialized view `public.staff_status`, rebuilt after the nightly ETL: a migration that drops
   or retypes a column of `std_resources_ris` or `std_pacs_user_groups` must drop it first.
   They also leave out the HIS's duplicate orders (migration 0162): the HIS sends every order to
   the RIS twice and one copy stays Scheduled, so an order still `scheduled` once its day has
   passed (Beirut date, worked out at each query) is left out, with its worklist events.
   Code that runs in a request creates tables as `public.x`. A migration that drops or retypes a
   column of a filtered table must drop its `rh` view first. To decide a study's site use
   `utils/report_filters.study_site_sql`, never the PACS label alone: double reading stamps RH
   mammography with PACS site '1'. Lists read from `aetitle_modality_map` use `rh_device_sql`.
   **Changing (operator, 2026-11-14):** SJH gets its own database in the same web app; its
   rows are migrated out of this database, counted, then deleted here (docs/LAUMC_NEXT_SESSION.md
   item 13). Until that is built and run, this rule holds as written.
1. **DB changes** — always via `migrations/NNNN_description.sql`. Never run DDL from psql CLI directly.
2. **SR exclusion** — every query touching `etl_didb_studies` must filter:
   `COALESCE(m.modality, s.study_modality, '') != 'SR'`
   (SR = Structured Report; auto-generated by PACS, not a real study)
3. **Modality source** — prefer `aetitle_modality_map.modality` over `study_modality`; fall back to `study_modality` if no mapping exists.
4. **Expensive CTEs** — `etl_orders` scans with `MODE() WITHIN GROUP` must use `WITH ... AS MATERIALIZED`.
5. **hl7_oru_analysis** — written only by `nlp_worker/worker.py`; route handlers read it but never write it.
6. **Password encryption** — Oracle and external DB passwords are encrypted via `utils/crypto.py` using `SECRET_KEY`.
7. **BRAYN observes, never decides** — nothing in utils/brayn_shadow.py may write LAUMC's
   own tables or run before the listener's ACK; every entry point is fail-open. Never
   truncate `brayn_rules`, `hl7_status_map` or `hl7_result_status_map` (seeded config).
   RIS-dependent checks (ORPHAN_EVENT, SKIPPED_RUNG, ORPHAN_ORDER, STALLED_*) are seeded
   OFF until the ATH real-time R2I feed is live.
   **Changing (operator, 2026-11-14):** BRAYN becomes the gate that decides what reaches
   RAYD's tables (duplicates, final-only ORU, placeholders, RH/SJH routing), switched on the
   week of 2026-11-16, rolled out one message type at a time (docs/LAUMC_NEXT_SESSION.md).
   Until a message type is moved, this rule holds for it.
8. **One report UI, no standalone pages** (operator, 2026-11-09: "i really don't want the
   application to be like a workaround for every feature") — a feature that shows data is a
   numbered report: `routes/report_NN.py` calling `register_report()`, its `report_template`
   row and licence entry added by migration (see 0147), per-user report access, opened at
   `/viewer/NN`. Its left filter panel is `templates/_report_filter_panel.html` (dates shown
   dd/mm/yyyy by flatpickr like every date box, yyyy-mm-dd sent; tests/test_report_filter_panel.py,
   multi-select dropdowns each with an "Apply filter" tick named like `sidebar_filters` reads
   them, one **Generate** button; values only one report needs are a key of
   `report_cache.EXTRA_OPTIONS`, read by the browser, so filters show before Generate and the report
   does not run; optional hidden fields, Excel button posting with the CSRF
   token, Include/Exclude per filter). `utils/report_filters.panel_filters()` builds the
   dropdowns. The device dropdown lists RIS rooms (2026-12-07): `picked()` turns a room into its AE titles. Reports 22, 25, 27, 34, 35, 36, 37, 38, 40 and the Super Report use it (2026-11-14,
   `tests/test_report_filter_panel.py`), and Report 38, the ER dashboard. The ORU tab (`/oru`)
   stays a standalone page (operator, 2026-11-14), and so does Report AI (`/report/ai`,
   operator, 2026-11-18).
9. **Roles: ask for a capability, never compare a role name** (item 13f, migration 0152,
   2026-11-15). Four roles: `superuser` (Super user, everything, every site), `cht`
   (implementation: mapping, ETL, BRAYN console), `administrator` (users and settings of the
   sites granted), `user` (pages and reports ticked per site). Code calls
   `utils.roles.can(user, 'implementation' | 'settings' | 'users' | 'all_pages' | 'all_sites')`,
   `user_has_page()` and `can_open_report()`; templates `can('...')`. Who holds what is the
   CAPABILITIES table in `utils/roles.py`, nowhere else. A User's access is per site and needs
   the site granted; the site a request reads is the one picked in the header among the
   account's sites that have a database, and an account holding none of them is signed out. A migration that grants a new report writes
   `(user_id, site_id, report_template_id)` and ON CONFLICT on those three columns; nothing
   grants reports automatically any more. `tests/test_roles_access.py` fails on any
   comparison with an old role name (admin, viewer, viewer2, tec, finance, secretary).
10. **Site databases** (item 13a, 2026-11-15; `utils/site_db.py`, migration 0153). With
   `POSTGRES_DB_SJH` set, SJH has its own database on the same server, created, loaded and
   migrated at startup (every migration runs on every site database; `_startup_schema()` in
   app.py too). A request's `db.session` statements go to the picked site's database; logins
   and access (`site_db.MAIN_TABLES`) stay on the main one. In request code: open your own
   connection with `site_db.current_engine()`, never `db.engine` (always the main database);
   "this site" in SQL is `rayd_served_site_id()` and in Python `site_db.served_site_id()`,
   never `sites WHERE is_default`; an in-process cache of site data keys on
   `site_db.current_site_id()`; a streamed response uses `stream_with_context`. A new login
   or access table goes in MAIN_TABLES and its raw SQL on the main engine. Each site database
   keeps a password-less copy of `users` (`site_db.mirror_users()`), so its tables can point at
   users. The rh views (rule 0) exist in every database and keep the site it serves
   (`rayd_served_site_id()`, migration 0165), with the same rules (test patients, staff who
   left, HIS duplicates); requests on a site database read through them too, and BRAYN's
   placeholder list is a shared table. Outside a request
   everything reads the main database unless inside `site_db.use_site(site_id)`; a scheduled
   job that produces something people read runs once per database with
   `site_db.run_per_site()`. Procedure codes are shared (`site_db.SHARED_TABLES`): a route
   that writes them is decorated `@shared_write` (writes the main database, then copies to
   each site database); `sync_shared_tables()` runs every 15 minutes for the ETL's writes.
   Devices (`aetitle_modality_map` and their schedules) are each site's but their master is the
   main database (the RIS modality ETL writes it, the nightly site route copies each site's
   devices from it): a route that changes them is decorated `@device_write` (main database,
   then `etl_site_route.copy_devices` into each site database at once; a device created while
   a site is picked is that site's), 2026-11-23.
   The ETL runs once, on the main database, for every hospital: `etl_job_log` lives there only
   (SITE_ROUTE_<code> is its last line). Code that reads it in a request or per-site job reads
   it inside `use_site(default_site_id())` (freshness banner, Report 27, Report 37 monthly, the
   ETL Control Room), 2026-11-24.

11. **Security is written in, not reviewed in** (operator, 2026-12-14, after a review of Reports
   22/23/25; tests/test_report_security.py). Every route of a numbered report needs that report:
   `register_report()` gates the whole blueprint (`open_endpoints=` for a route another page uses,
   which then checks its own rule); a route that writes settings asks `can(user, 'settings')`.
   An export checks the licence (`check_license_limit(app, 'export')`) BEFORE its query, writes
   CSV cells through `utils/safe_export.csv_row`, opens xlsxwriter with `XLSX_TEXT_SAFE`, names
   its file with `safe_export.attachment()` and calls `log_event('report_export', ...)`. Dates
   and numbers from a request are parsed strictly (a 400, never a 500); errors go to
   `logger.exception`, the browser gets a plain sentence, never `str(e)`. No DDL in request code.
   SQL patched by text replacement fails closed when the text it attaches to is gone. Every
   password set anywhere goes through `utils/passwords.password_problem` (10 characters, not the
   username, not a common one); setting one for an account ends its sessions. Nothing sends real
   patient data to an address typed into a form (tests/test_admin_security.py).
   2026-12-17 (tests/test_security_controls.py, tests/test_access_sweep.py): a signed-in request
   needs a row in `active_sessions` (`utils/sessions.session_is_live`), because install.sh gives every
   site the same SECRET_KEY and the cookie is only signed; a page permission gates the WHOLE blueprint
   (`before_request`), its data addresses too; the sweep asks every route as a User with nothing ticked,
   so a route open to every account needs a line and a reason there; an account named by number goes
   through `can_manage`; 403s and failed sign-ins are in the audit log; a new CDN goes in
   `CONTENT_SECURITY_POLICY` (app.py) or its script does not load; no data file in `static/` (served
   without signing in).
   2026-12-18 (operator): a sign-in lasts 7 days from the moment it was made, used or not
   (`utils/sessions.LIFETIME`, the `active_sessions.login_time`, not the cookie, which renews itself).
   The Super Report and the Capacity Ladder are page ticks (`super_report`, `capacity_ladder`;
   migration 0200 ticked them for every User then). A server's own SECRET_KEY:
   `scripts/rotate_secret_key.sh check | apply | rollback <stamp>` (stops the app, re-encrypts with
   `scripts/rekey_secrets.py`, then writes .env). Something new encrypted with `utils/crypto` goes in
   `rekey_secrets.TARGETS`, or a key change makes it unreadable.

## Dev Workflow

Local stack on a laptop (two databases, the PACS pointed at `oracle-disabled.invalid`, test
runner, sample data from production): `scripts/local_stack.md`. Compose project
`rayd-laumc`, files `docker-compose.yml` + `docker-compose.local.yml`. How much SJH data RH's
database holds: `scripts/sql/sjh_census.sql` (read-only).

```bash
# Start stack with DB port exposed (needed for MCP postgres server)
docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d

# Tail logs
docker compose logs -f rayd-app
docker compose logs -f rayd-nlp

# Run ETL sync manually
docker compose exec rayd-app python app.py -m

# Connect to DB (password from .env)
psql "postgresql://etl_user:PASSWORD@localhost:5432/etl_db"

# Apply a migration
docker exec rayd_db psql -U etl_user -d etl_db \
  -f /docker-entrypoint-initdb.d/migrations/NNNN_name.sql

# Rebuild a single service
docker compose build rayd-app && docker compose up -d rayd-app

# Check NLP worker health
docker compose logs rayd-nlp --tail 20

# Test suite (any reachable Postgres; creates and drops rayd_pytest_laumc and
# rayd_pytest_laumc_sjh, never etl_db)
python -m pytest tests

# SJH in its own database (item 13a): set in .env, then restart rayd-app; the app creates
# and migrates it. Leave unset until SJH's data is moved (item 13b).
POSTGRES_DB_SJH=etl_db_sjh
```

## MCP Servers (for Claude Code agents)

| Server | Purpose |
|--------|---------|
| `rayd-postgres` | Direct SQL queries against the live DB |
| `claude-flow` | Ruflo multi-agent swarm orchestration (60+ specialist agents) |

Start the dev stack first (`docker-compose.dev.yml`) so port 5432 is accessible, then Claude Code
picks up `.mcp.json` automatically when you open this directory.
