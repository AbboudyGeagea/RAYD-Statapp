# CHN go-live: data validation and feature updates

Written 2026-10-12. Working checklist for bringing CHN in line with LAUMC and Mazloum.
Tick items as they are done and add the commit hash next to each.

## Where things stand

- [ ] **Deploy fix `c9baea07` on the CHN server** (pushed to `origin/CHN` on 2026-10-12).
  It fixes the 500 on the Users/Admin pages and restores the missing reports (migration 0065).
  On the server: `git pull && docker compose build rayd-app && docker compose up -d rayd-app`,
  then `docker compose logs rayd-app | grep 0065` must show `Applied: 0065_...`.
  Not yet confirmed on the server.

**Rule for every port below:** LAUMC and Mazloum reuse migration numbers 0046–0084 for files that are
different from CHN's. The migration runner tracks files by name, so nothing can be cherry-picked as-is.
Every ported migration must be renamed into CHN's sequence, starting at `0066_`.

Branches to port from: `origin/Mazloum` (62 commits CHN lacks) and `origin/LAUMC` (277).
`main` has nothing CHN lacks. Local worktrees: LAUMC in `RAYD-Statapp`, Mazloum in `RAYD-Statapp-Mazloum`.

## Open questions (need answers before some items can start)

1. **Does CHN send HL7 orders (ORM) and reports (ORU) to RAYD?** Decides items 4, 10 and 12.
   Run on the CHN server and note the counts and latest dates:
   ```bash
   docker exec rayd_db psql -U etl_user -d etl_db -c "SELECT 'HL7 orders' AS feed, count(*), max(message_datetime) AS latest FROM hl7_orders UNION ALL SELECT 'ORU reports', count(*), max(received_at) FROM hl7_oru_reports"
   ```
   Answer (2026-10-14): YES, both feeds live since **2026-10-06** (nothing before). Accession format = PACS
   (7 digits), matches directly. Oct 7–13: 100% of PACS exams have an HL7 order; 587 of 591 final reports
   (99.3%) have an ORU; ~99% of ORUs match a PACS study. ~7–10% of orders have no study yet (not done / cancelled).
   HL7-based features (4, 10, 12) will only show data from 2026-10-06 onward.

2. **Can we read CHN's RIS database, as we do at LAUMC?** If not, items 9 and 11 are limited to the
   PACS-based parts listed under them.
   Answer (2026-10-14): NO RIS access → items 9 and 11 = PACS-based parts only.

3. **Does CHN want the Scheduling module?** If they book appointments in their RIS, we hide it
   (Mazloum removed it from the menu in `1a4edac3`).
   Answer (2026-10-14): KEEP it → item 13 needs no change.

4. **Definitions for the validation tests (items 1–3).** These are the defaults unless you change them:
   - date range is by **study date**, starting no earlier than CHN's go-live date (the ETL skips older studies);
   - "radiologist" is the **final signer** (`rep_final_signed_by`), the field RAYD's reports use;
   - a row passes only on an **exact match** between PACS and RAYD.

   Answer (2026-10-14): done by hand-run query pairs instead of a script; radiologist = signing name,
   else rep_final_signed_by (what the reports use); all exact matches (see items 1–3).

## Suggested order

1–3 (validation script) first, so we know the data is right before building on it. Send CHN the
procedure-duration CSV (item 8) at the same time. Then 4 → 11 → 6 → 7 → 10 / 12 → 9 → 5. Item 13 waits for question 3.

## A. Data validation tests

One script, e.g. `scripts/validate_chn.py`, run inside the app container for a date range
(`docker exec rayd_service python scripts/validate_chn.py --from YYYY-MM-DD --to YYYY-MM-DD`).
It compares the PACS (Oracle) with RAYD (Postgres) and flags every row that differs. Run it right after an ETL sync.

- [x] **1. NonDicomAgent count per modality** (done 2026-10-14, Sep 2026): 912 of 2923 studies = 31.2%;
  without OT (100%, the scanned-document path) 788 of 2799 = 28.2%. MR 55.2, US 43.6, DX 28.9, CT 22.8,
  MG 11.3, DR/BMD/XA 0. Study counts per modality matched PACS exactly on every row.
  Original note: count and % of each modality's studies.
  Can only be counted on the PACS side. ETL Phase 2b (`ETL_JOBS/etl_runner.py`, around lines 95–170)
  overwrites `original_storing_ae` with the modality on every sync, so the value never survives in RAYD.
- [x] **2. Studies per modality** (done 2026-10-14, 2025-01 → 2026-10-13, month × modality): exact match,
  50,983 studies, 0 difference in every cell. Volume dips are in the PACS too (real, not ETL): CT May 2025 = 28,
  MR Mar–May 2026 = 6 / 3 / 52. BMD exists only from Jul 2026; OT dropped from ~200 to ~60/month in Oct 2025.
  Original note: PACS vs RAYD, with the difference.
  The PACS side must assign the modality the same way Phase 2b does: majority series modality first,
  then OT for document-only studies, then SR. SR is excluded from all counts.
- [x] **3. Final reports per modality per radiologist** (done 2026-10-14, 2025-01 → 2026-10-13): 47,688 PACS vs
  47,686 RAYD. The 2 = studies 309651/309656 (accession 7837964), signed 2026-10-14 21:06, after RAYD's last read
  at 19:46 → sync timing, not an ETL fault. CONFIRMED 2026-10-15: both loaded at 04:45 → 47,688 = 47,688.
  Hospital-facing validation report (claude.ai doc, private until shared):
  https://claude.ai/code/artifact/293b80bf-b4a5-4007-a95d-ba4c2510906f Radiologist = signing name, else rep_final_signed_by (as the reports do).
  Latent risk: the studies ETL re-reads only the last 10 days of study_date, so a report signed later is never
  picked up. Max sign delay seen (ekayal) was 7.5 days; no loss today. Fix offered, not done.
  Original note: PACS vs RAYD, with the difference.

Notes for building it:
- PACS studies come from `medistore.didb_studies` (columns in `ETL_JOBS/etl_didb_studies.py`).
  Series and modality come from the table used by `ETL_JOBS/etl_series.py`.
- Reuse the ETL's own Oracle connection. `etl_runner.py` uses the source name `PROD_ORACLE`, but
  `ETL_JOBS/oracle_service.get_oracle_connection()` defaults to `'oracle_ris'`. Check which is correct.
- There is no Oracle locally, so the PACS-side SQL can only be tested on the CHN server.
- There's an earlier example of this kind of check on LAUMC: `docs/LAUMC_REPORT22_STATUS_ORACLE_COMPARE.md` (commit `eaeb4a8a`).

## B. Ports from Mazloum (same PACS + HL7 setup as CHN, closest fit)

- [x] **4. ORU to the latest version** — `b52c43c2` (2026-10-14, pushed, NOT deployed). Migrations 0066–0072.
  81784f81's requeue kept after all (CHN's v1 rows had the "non" rule too); CRN left out; ORU info icons wait
  for item 7. Deploy rebuilds rayd-app AND rayd-nlp.
  + `c4cd0a49` (user chose: fix on CHN before deploy): medspaCy stock ": no" BACKWARD rule left "Impression: No X"
  AFFIRMED → ": no" now BIDIRECTIONAL with a checklist guard, medspacy-v5, requeue row. Rig 45/45.
  Other branches still have the ": no" bug (not touched — ask before porting).
  Original note: Mazloum and LAUMC have the same 7 Oct NLP fixes; port from Mazloum.
  - Commits: `42720a71` (every report analysed automatically, one shared cluster model), `76da5b97`,
    `74cdf152`, `a93e4c29` (negation fixes), `13dbf21c` ("Non contrast CT"), `7c26e879` (no report text in logs),
    `f2a66462`, `643ee9dd`, `d49fe345`, plus the ORU page redesign `947ca9a9`, `e56dcd0e`, `06200701`, `a3598344`.
  - Skip `81784f81`: it re-analyses Mazloum's own reports.
  - Migrations to renumber: `0046_add_hl7_oru_rule_cache`, `0047_add_oru_nlp_jobs`,
    `0048_add_oru_diagnosis_vocabulary`, `0049_add_oru_cluster_labels`,
    `0050_add_oru_reports_date_coalesce_index`, `0059_ai_nlp_cache_nlp_version`, `0060_oru_cluster_models`.
  - The NLP worker changes are in `nlp_worker/worker.py`. Only useful if CHN sends ORU (question 1).
- [ ] **6. Super report.** Mazloum: one Period Comparison table with both periods side by side (`d9f08d08`),
  Storage card "Total images" fix (`09c4bd01`). LAUMC's share-denominator fix (`ba3b48c1`) may also apply.
  LAUMC's TAT/CRN/utilisation sections (`a908f3e7`, `ddf0418a`) need RIS and CRN data CHN doesn't have.
- [x] **7. Chart explanations.** `c6e91ec6` (2026-11-27, pushed, NOT deployed): 86 texts checked against CHN's
  queries, icons on R22/25(+tech tab)/27/36, Super Report, Referring Intel, Yesterday, ORU; Report 36 in depth.
  Sidebar "Documentation" NOT removed (not asked). Also ported 09c4bd01 (Storage "Total images", part of item 6)
  and the Referring Intel History Window fix (fb704a07 + f7ddb764's "All" fix).
  When items 6, 11 or the Report 25 TAT change land, update the matching r25-/sr- texts (they describe today's
  midnight-based Report 25 TAT).
  Original note: Mazloum `178e573d`: `static/js/chart-explanations.js` plus edits to 9 templates.
- [ ] **10. Patient journey like Mazloum.** Mazloum `6be61b9f`: `routes/patient_journey.py` and
  `templates/patient_journey.html`, its own page under Operations. Reads PACS studies plus HL7 messages,
  so it needs question 1 answered.
- [ ] **12. Technologist TAT like Mazloum.** Inside Mazloum's `routes/report_25.py` ("Technician monitoring"),
  calculated from `hl7_orders`. Commits: `4b4c6674` (Flagged Exams + Daily Technician TAT in one table),
  `a5359dc6` (only orders that have a PACS study), `c8d7a31c` (second acknowledgement no longer 500s).
  Needs HL7 orders (question 1).

## C. LAUMC items (mostly built on LAUMC's RIS)

- [ ] **9. Report 25 like LAUMC.** LAUMC split report 25 into reports 31–36 (`6361a099`, `d49ddf5b`).
  Most of it runs on RIS data (arrival times, staff roles, RIS schedules) loaded by LAUMC-only ETL
  (`ETL_JOBS/etl_ris_*.py`, phases 16–18). Without RIS access (question 2), port only the PACS-based parts:
  - clinical and technical RVU side by side (`0ce6f6b9`);
  - utilisation inside vs outside opening hours (`f7745f55`);
  - 24-hour usage heatmap (`87f63d34`);
  - showing failed TAT queries and stale ETL feeds (`bc185217`).
- [ ] **11. Radiologist TAT like Mazloum and LAUMC.**
  - From Mazloum, portable: TAT counted from PACS arrival instead of midnight of the study date (`8f80f62e`),
    P90 with exception lists (`9e303d84`), RVU vs TAT chart fix (`68defece`), Unread Study Aging fix (`db9a4ae2`).
  - From LAUMC, likely portable: per-patient-class TAT targets (`0f9c34bb`).
  - From LAUMC, needs ETL work: the "report composed" timestamp as the TAT anchor (`3b128353`, migrations
    `0074`–`0076`). Needs a new PACS column in CHN's studies ETL.

## D. Settings and decisions

- [ ] **5. Custom reports.** `routes/custom_reports.py` differs from Mazloum by 11 lines and from LAUMC by 33.
  Check LAUMC's widget fixes (`3c6c629e`, `a59c7604`, `61906439`) for anything CHN lacks.
  LAUMC's multi-site filter does not apply to CHN.
- [ ] **8. Procedure duration: how it is set.** ETL Phase 8 adds every new procedure code with
  **15 min, clinical RVU 1.0, technical RVU 1.0** and never overwrites a code once added.
  Real values are entered in **Mapping → Procedures**, either one by one or by CSV: export, fill in
  `duration_minutes`, `clinical_rvu`, `technical_rvu`, then upload. Until CHN fills it in, report 25's
  utilisation counts 15 minutes for every exam.
  - Action: send CHN the exported CSV to complete.
  - Check Mazloum's mapping save fixes (`f4604d9b`, `56c68ad1`) before CHN staff start editing.
- [ ] **13. Scheduling module.** Waiting on question 3.

## Do not port

Mazloum-only work that wasn't requested: CRN / SMS notifications, CD burn log, removal of Revenue
Intelligence (`21ea72ee`), the Mazloum logo.
