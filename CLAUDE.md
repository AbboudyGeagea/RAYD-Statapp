# RAYD-Statapp — Agent Context

## Project
Flask/PostgreSQL radiology statistics platform for medical imaging centers (Intermedic). **This branch: Farah** — outpatient imaging site, Africa/Abidjan time, reports in French (see "Farah site" below).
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
routes/
  report_22.py                  — main radiology stats (date/modality/physician filters)
  super_report.py               — aggregated multi-section report
  report_25.py                  — shift & device utilization
  report_36.py                  — radiologist reporting analytics (split from report 25; counts by final date)
  er_dashboard.py               — ER unread studies panel + SLA tracking
  oru_analytics.py              — HL7 ORU analytics (NLP word cloud, critical findings log)
  viewer_controller.py          — daily briefing, home dashboard
  mapping_controller.py         — AE/modality/procedure mapping config (lazy-loaded tabs)
  hl7_orders_route.py           — HL7 order analytics
  report_cache.py               — shared cache/dropdown helpers
  worklists.py                  — Report Composer (ported from LAUMC; replaces Custom Reports)
  email_server.py               — Administration > Email Server (SMTP / Microsoft 365)
  report_ai.py                  — Report AI (/report/ai): reads the stored Prophet forecasts, holiday calendar, Retrain
utils/
  worklist_catalog.py / worklist_engine.py — composer catalog + compiler; SQL runs as rpt_<db>
  worklist_email.py             — mail server + composer scheduled emails (every minute)
  super_report_blocks.py / super_report_analysis.py / super_report_email.py — Super Report
                                  blocks, rule-based written analysis, scheduled emails
  tat_first_open.py             — CHN TAT clock (first open → final), used by Reports 36 + Super Report
  forecasting.py                — Report AI forecasts: Prophet + sequential correction (ported from LAUMC)
ETL_JOBS/
  etl_job.py                    — Oracle → PostgreSQL ETL pipeline
  etl_analytics_refresh.py      — analytics snapshot rollup (runs nightly at 05:30)
nlp_worker/worker.py            — standalone medspaCy batch loop (polls every 60s)
migrations/NNNN_*.sql           — schema migrations (canonical source of truth)
init-db/schema.sql              — initial schema applied by docker-entrypoint
install.sh                      — full production install script
```

## DB Schema

### Core ETL tables
```
etl_didb_studies
  study_db_uid BIGINT PK, patient_db_uid, study_date DATE, study_modality VARCHAR(50),
  original_storing_ae TEXT, accession_number TEXT, number_of_study_images INT,
  report_status TEXT, order_status TEXT, study_has_report BOOL,
  rep_final_timestamp TIMESTAMP, rep_final_signed_by TEXT,
  reading_physician_id BIGINT, reading_physician_first_name TEXT, reading_physician_last_name TEXT,
  referring_physician_first_name TEXT, referring_physician_last_name TEXT,
  rep_prelim_timestamp TIMESTAMP, patient_class TEXT, patient_location VARCHAR(3),
  study_description TEXT, study_body_part TEXT, age_at_exam NUMERIC(5,2),
  assign_to_doctor TEXT (PACS "assign to radiologist" login, e.g. DBUSTROS@DN; NULL = not assigned)

etl_patient_view
  patient_db_uid BIGINT PK, id TEXT (PACS patient ID = MRN), fallback_id TEXT, birth_date DATE,
  sex TEXT, gender VARCHAR, mdl_patient_dbid TEXT, age_group TEXT
  (no patient name in the PACS copy: hl7_orders.patient_name by accession has it)

etl_orders
  order_dbid BIGINT PK, patient_dbid TEXT, study_db_uid BIGINT,
  proc_id TEXT, proc_text TEXT, scheduled_datetime TIMESTAMP,
  order_status TEXT, modality TEXT, has_study BOOL, order_control TEXT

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
aetitle_modality_map    — one row PER MODALITY (aetitle = modality, see convention 3)
  id SERIAL PK, aetitle VARCHAR NOT NULL, modality VARCHAR NOT NULL,
  daily_capacity_minutes INT DEFAULT 480 (summed across the site's devices of that type)

db_params               — external DB connections (Oracle PACS source, etc.)
  id SERIAL PK, name VARCHAR(100) UNIQUE, db_role VARCHAR, db_type VARCHAR,
  host VARCHAR, port INT, sid VARCHAR, username VARCHAR, password VARCHAR (encrypted),
  conn_string TEXT, mode VARCHAR, created_at TIMESTAMP, updated_at TIMESTAMP

settings                — key/value store for app config and license
  key TEXT PK, value TEXT
  Notable keys: license (JSON), demo_mode, demo_start, demo_end, demo_user,
                shift_morning_start/end, shift_afternoon_start/end, shift_night_start/end,
                report_start_date (every report's default start, ETL Control Room),
                smtp_* (Email Server), worklist_db_role/_password (composer sandbox role),
                oru_crit:<keyword> (custom critical NLP terms)

go_live_config          — ETL minimum date; ETL ignores studies before this date
  id SERIAL PK, go_live_date DATE

device_exceptions       — per-day capacity overrides per modality (aetitle holds the modality)
  id, aetitle, exception_date DATE, actual_opening_minutes INT, reason VARCHAR

device_weekly_schedule  — standard weekly schedule per modality (aetitle holds the modality)
  aetitle VARCHAR, day_of_week INT (0=Mon–6=Sun), std_opening_minutes INT DEFAULT 720
```

### Users / Auth
```
users
  id SERIAL PK, username VARCHAR UNIQUE, email VARCHAR, password_hash VARCHAR,
  role VARCHAR (admin | viewer | viewer2), active BOOL DEFAULT true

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

1. **DB changes** — always via `migrations/NNNN_description.sql`. Never run DDL from psql CLI directly.
2. **SR exclusion** — every query touching `etl_didb_studies` must filter:
   `COALESCE(m.modality, s.study_modality, '') != 'SR'`
   (SR = Structured Report; auto-generated by PACS, not a real study)
3. **Device AE titles (Farah)** — `etl_didb_studies.original_storing_ae` holds the real device AE
   as PACS sent it (PFELITION, PFPHOENIX…). `aetitle_modality_map` has one row per device AE, auto-added by
   ETL Phase 8 (most frequent real series modality) and tuned on the Modality page; capacity and weekly
   schedules are per device. CHN's modality-only mode (migration 0063: Phase 2b overwrote the AE with the
   modality group) is NOT used here; 0063 still runs on a fresh DB but only touches empty tables.
4. **Exclusions** — keep `exclude_from_stats` FALSE unless the site asks; `NonDicomAgent` is never auto-mapped
   (its studies fall back to `study_modality`). The only always-filtered value is modality `SR` (convention 2).
5. **Modality source** — `COALESCE(m.modality, s.study_modality)`: the device's mapped modality, else PACS's.
6. **Expensive CTEs** — `etl_orders` scans with `MODE() WITHIN GROUP` must use `WITH ... AS MATERIALIZED`.
7. **hl7_oru_analysis** — written only by `nlp_worker/worker.py`; route handlers read it but never write it.
8. **Time zone** — `TZ` (default `Africa/Abidjan`) drives the scheduler, "today" SQL (`hospital_timezone()`) and stored naive local times; never hard-code a zone.
9. **Password encryption** — Oracle and external DB passwords are encrypted via `utils/crypto.py` using `SECRET_KEY`.

## Farah site (branch `Farah`, forked from CHN)

Carestream PACS; HIS "MyFARAH". HL7 formats differ from every other branch:
- **HIS ORM^O01**: one message per status change of the same order (new MSH-10 each time) → the
  listener updates the row by accession instead of inserting. OBR-19 = **scheduled AE**
  (`hl7_orders.scheduled_ae`, e.g. PFELITION), OBR-24 empty → modality from
  `aetitle_modality_map` (scheduled AE) or procedure prefix (IRM→MR…). ORC-5 `IP` → `in_progress_at`.
- **PACS SCN** (MSH-5 = SCN, ORC-1 XO): images arrived. No accession: PID-3 `MRN$$$internal`,
  OBX `IMAGES` = performed AE, OBX `SUID` = Study Instance UID. Matched to the patient's open
  order → sets `images_at`, `performed_ae`, status CM. One `hl7_scn_studies` row per SUID.
- **Patient waiting time** (HL7 Orders page): `GREATEST(COALESCE(in_progress_at, received_at),
  scheduled_datetime)` → `images_at`, per patient visit (migration 0081).
- **ORU**: no accession, free-text procedure (OBR-4 "Pied D"), radiologist in OBR-32 sub-components
  (`&Seydou&Traore`), all OBX ids `BODY`, signing time OBX-14 → accession/modality inferred from the
  patient's order; impression = text after CONCLUSION/RESULTATS heading. French text.
  ORU page modality (`_modality_parts`): ORU → order → PACS by accession → procedure map → the patient's
  PACS study in the 7 days before (only if one modality) → guess from procedure code/text (shown "~").
  Placeholders (UKN, UNK…) count as missing; the listener keeps only DICOM modalities (migration 0083).
- **ER hidden**: `ER_ENABLED` env flag (default false) gates the ER blueprint, home card, Report 25 tiles.
- **Reports are in French.** The medspaCy NLP worker and critical-finding vocabulary are English, so
  Report Intelligence (labels, critical flags, word cloud) is weak; add French terms as `oru_crit:*`.
- HIS order control is `SC` (no `NW`), cancellations `CA`, no ADT feed; patient class is always `O`;
  one SCN per study. Amended-ORU format not yet seen.
- Revenue module kept for the POC: rates are USD per RVU (max 999.99).
- **ETL is nightly + batched** (few studies, 24M+ images: the first one-shot sync took the PACS
  and the 8 GB VM to 96–99% RAM, 2026-12-06). One run per night at `settings.etl_run_time`
  (default 21:00), none at boot; PG advisory lock = never two syncs. Regular phases only touch
  recent studies (new + last 10 days) and skip studies already complete (series/image counts,
  locations). History: `ETL_JOBS/etl_backfill.py`, 5-day study-date windows, at most
  `etl_backfill_days_per_run` days per night, only inside `etl_run_time`..`etl_stop_time`,
  checkpoint `etl_backfill_through`. `python app.py -m --backfill-now` ignores the off-hours window.
  When history is complete, `etl_run_time` is set to `etl_run_time_after_backfill` (Farah: 01:00 → 05:00);
  a 10-minute scheduler job follows `etl_run_time` changes without a restart.
- **Go-live 01/08/2024** (operator, 2026-12-08): `go_live_config`, the ETL's minimum study date.
- **CRN (critical results)** come from the PACS, not HL7: `DIDB_STUDIES.CRITICAL_RESULTS_STATUS` /
  `_UPDATE_DATE` → `etl_didb_studies.critical_results_*` (migration 0082). Values `1CREATED`, `2INPROGRESS`
  (Dec 2026: 26 since go-live, none ever closed; LAUMC also has `3DELIVERED`). ETL Phase 1c
  (`run_crn_refresh`) re-reads every flagged study nightly; page Analytics > Critical Results
  (`routes/crn.py`, page permission `crn`). Not built: RAYD notifying the referring doctor (LAUMC's module).
- **Report AI forecasts** (2026-12-08, LAUMC's model, migration 0084): `utils/forecasting.py` trains Prophet
  (weekly pattern, holidays from `ai_calendar`, a sequential correction on its last 14 days' errors) for
  the volume, each active device's minutes (`device:<AE>`) and the storage, every morning at 06:30 and
  3 minutes after a start with no forecast (only when `ai_report` is licensed); Retrain on the page (admins).
  Stored in `ai_forecast` / `ai_forecast_run`, next-day error in `ai_forecast_check`. Training starts at
  go-live (settings `ai_train_from` overrides); the yearly pattern switches on with 2 years of history;
  under 120 days → weekday average fallback. Days between `etl_backfill_through` and the last 10 days
  are NaN (not loaded yet, never 0), storage there entirely. Calendar seeded with Côte d'Ivoire's
  holidays 2024-2028; Islamic dates are named "(estimate)" for the operator to correct.
- Not yet built for Farah: Super Report "Devices" block and a Report Composer device field (both were
  dropped on CHN because it had no device identity).

## Dev Workflow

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
```

## MCP Servers (for Claude Code agents)

| Server | Purpose |
|--------|---------|
| `rayd-postgres` | Direct SQL queries against the live DB |
| `claude-flow` | Ruflo multi-agent swarm orchestration (60+ specialist agents) |

Start the dev stack first (`docker-compose.dev.yml`) so port 5432 is accessible, then Claude Code
picks up `.mcp.json` automatically when you open this directory.
