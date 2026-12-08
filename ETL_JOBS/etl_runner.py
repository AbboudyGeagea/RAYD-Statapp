"""
ETL_JOBS/etl_runner.py
-----------------------
Main ETL orchestrator: pulls data from the Oracle PACS source into PostgreSQL.

Execution phases (in order):
  Phase 1 — Studies        (etl_didb_studies)
  Phase 1c — Critical results (CRN): status of every flagged study (etl_didb_studies.run_crn_refresh)
  Phase 2 — Series         (etl_series)
  Phase 3 — Raw images     (etl_didb_raw_images)
  Phase 4 — Image locations(etl_image_locations)
  Phase 5 — Patients       (etl_patients_view)
  Phase 6 — Orders         (etl_orders)
  Phase 7 — Storage summary(etl_analytics_refresh)
  Phase 8 — Procedure duration mapping (strategies A–E, see _perform_migration)
  Phase 9 — Procedure clustering (optional TF-IDF + ensemble, etl_phase9_clustering)
  Phase 10 — PACS audit trail: first opens for Report 36 TAT (etl_pacs_audit)

Phases 2-4 only load studies whose rows are missing or incomplete (etl_backfill.
studies_needing). History older than the last RECENT_DAYS days is not pulled in one go:
the Backfill step loads it a few study-date windows per night (etl_backfill.py), and a
first sync on an empty database only takes the recent days.

Only one sync runs at a time (PostgreSQL advisory lock), whoever starts it: the nightly
scheduler, `python app.py -m`, or the ETL button.

Triggered by APScheduler in app.py or manually via `python app.py -m`.
"""
import os, sys, logging, gc
from datetime import datetime, date, timedelta
from sqlalchemy import text

# Ensure paths are correct
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir  = os.path.dirname(current_dir)
if parent_dir not in sys.path: sys.path.insert(0, parent_dir)

import db as database_module
try:
    from ETL_JOBS.etl_settings import ETL_GEAR
except ImportError:
    from etl_settings import ETL_GEAR

# Worker imports
from etl_didb_studies      import run_studies_etl, run_crn_refresh
from etl_series            import run_series_etl
from etl_didb_raw_images   import run_raw_images_etl
from etl_image_locations   import run_images_etl
from etl_patients_view     import run_patients_etl
from etl_orders            import run_orders_etl
from etl_analytics_refresh import refresh_storage_summary
from etl_pacs_audit        import run_pacs_audit_etl
from etl_backfill          import run_backfill, load_study_details, recent_from

logger = logging.getLogger("ETL_WORKER")

_ETL_LOCK_KEY = 73_610_001   # pg advisory lock id for "an ETL sync is running"


def execute_sync(app=None, force_backfill=False):
    """force_backfill: load backfill windows even outside the off-hours window
    (`python app.py -m --backfill-now`)."""
    if app:
        logger.info("Manual trigger received from App.")
        engine = app.extensions['sqlalchemy'].engine
    else:
        logger.info("Standalone/Cron trigger started.")
        from sqlalchemy import create_engine
        uri = os.getenv('SQLALCHEMY_DATABASE_URI')
        if not uri:
            logger.error("SQLALCHEMY_DATABASE_URI not set — cannot run standalone ETL.")
            return
        engine = create_engine(uri)

    # One sync at a time across processes (scheduler thread, manual -m, ETL button).
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as lock_conn:
        got = lock_conn.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": _ETL_LOCK_KEY}).scalar()
        if not got:
            logger.warning("⏸  [ETL] Another sync is already running — this one is skipped.")
            print("⏸  Another ETL sync is already running — skipped.")
            return
        try:
            _perform_migration(engine, force_backfill=force_backfill)
        finally:
            try:
                lock_conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": _ETL_LOCK_KEY})
            except Exception:
                pass


def _as_date(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return datetime.strptime(str(value)[:10], '%Y-%m-%d').date()


def _perform_migration(engine, force_backfill=False):
    start_time = datetime.now()

    try:
        with engine.begin() as conn:
            conn.execute(text(
                "INSERT INTO etl_job_log (job_name, status, start_time) "
                "VALUES ('4TB_SYNC', 'RUNNING', now())"
            ))
            res     = conn.execute(text(
                "SELECT go_live_date FROM go_live_config ORDER BY id DESC LIMIT 1"
            )).fetchone()
            go_live = _as_date(res[0]) if res else date(2000, 1, 1)

        logger.info(f"🚀 Starting 4TB Sync | Cutoff: {go_live}")
        src = "PROD_ORACLE"
        upsert = database_module.chunked_upsert

        # ── PHASE 1: Studies ──────────────────────────────────────────────
        # Empty database: only the recent days here; older history comes from the
        # Backfill step, a few windows per night, never in one pull.
        with engine.connect() as _c:
            empty_db = _c.execute(text("SELECT NOT EXISTS (SELECT 1 FROM etl_didb_studies)")).scalar()
        window = (max(go_live, recent_from()), None) if empty_db else None
        logger.info("📋 Phase 1: Studies" + (f" (first sync: study dates from {window[0]})" if window else ""))
        s_count, active_ids = run_studies_etl(
            engine, src, 'etl_didb_studies', upsert, go_live, window=window
        )
        logger.info(f"✅ Phase 1 done — {s_count:,} studies, {len(active_ids):,} active IDs")

        # ── PHASE 1c: critical results (CRN) of every flagged study ───────
        # Phase 1 only re-reads the last days; a CRN can change on an older study.
        # A failure is logged and does not fail the sync.
        logger.info("📋 Phase 1c: Critical results (CRN)")
        try:
            n_crn = run_crn_refresh(engine, src, go_live)
            logger.info(f"✅ Phase 1c done — {n_crn:,} studies changed")
        except Exception as _e:
            logger.warning(f"Phase 1c (CRN refresh) failed: {_e}")

        # ── PHASES 2-4: Series, raw images, image locations ───────────────
        # Only for studies whose rows are missing or incomplete in RAYD.
        if not active_ids:
            logger.warning("No active study IDs — skipping phases 2-4.")
        else:
            load_study_details(engine, src, upsert, active_ids, "Phases 2-4")
            _backfill_study_modality(engine)

        # ── BACKFILL: older history, a few study-date windows per night ───
        logger.info("📋 Backfill: older history")
        n_windows = run_backfill(engine, src, upsert, go_live, force=force_backfill)
        if n_windows:
            _backfill_study_modality(engine)
        logger.info(f"✅ Backfill done — {n_windows} window(s) loaded")

        # ── PHASE 5: Patients ─────────────────────────────────────────────
        logger.info("📋 Phase 5: Patients")
        ora_conn = database_module.OracleConnector.get_connection(sysdba=False)
        run_patients_etl(ora_conn, engine, logger)
        ora_conn.close()
        logger.info("✅ Phase 5 done")

        # ── PHASE 6: Orders ───────────────────────────────────────────────
        logger.info("📋 Phase 6: Orders")
        run_orders_etl(engine, src, 'etl_orders', upsert, go_live)
        logger.info("✅ Phase 6 done")

        # ── PHASE 8: AE mappings & procedure codes (before storage rollup) ─
        # Must run before Phase 7 so the storage summary can join the
        # fully-populated aetitle_modality_map (including device_description).
        logger.info("📋 Phase 8: Syncing AE mappings & procedure codes")
        _sync_lookup_tables(engine)
        logger.info("✅ Phase 8 done")

        # ── PHASE 7: Storage Summary ──────────────────────────────────────
        logger.info("📋 Phase 7: Storage Summary Rollup")
        refresh_storage_summary()
        logger.info("✅ Phase 7 done")

        # ── PHASE 10: PACS audit trail (first opens, Report 36 TAT) ───────
        # A failure (e.g. no read access to AUDITING.AUDIT_LOG) is logged in
        # etl_job_log and does not fail the sync.
        logger.info("📋 Phase 10: PACS audit trail (first opens)")
        try:
            n_audit = run_pacs_audit_etl(engine, src, go_live)
            logger.info(f"✅ Phase 10 done — {n_audit:,} audit rows")
        except Exception as _e:
            logger.warning(f"Phase 10 (PACS audit trail) failed: {_e}")

        # ── Mark overall sync SUCCESS ─────────────────────────────────────
        with engine.begin() as conn:
            conn.execute(text(
                "UPDATE etl_job_log SET status='SUCCESS', end_time=now() "
                "WHERE status='RUNNING' AND job_name='4TB_SYNC'"
            ))
        logger.info("✅ 4TB Sync Complete.")

    except Exception as e:
        logger.error(f"🛑 Migration Error: {e}", exc_info=True)
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE etl_job_log SET status='FAILED', error_message=:msg "
                     "WHERE status='RUNNING'"),
                {"msg": str(e)}
            )
        raise

    finally:
        gc.collect()


def _backfill_study_modality(engine):
    """Phase 2b: study_modality from the study's series.

    Farah keeps real device AE titles (PFELITION, PFPHOENIX…): original_storing_ae is
    left as PACS sent it, unlike CHN's modality-only mode (migration 0063).
    study_modality tiers: real modality wins over OT (scanned docs), OT wins over SR
    (structured reports), so no study is misfiled."""
    logger.info("📋 Phase 2b: Backfilling study_modality from series")
    try:
        with engine.begin() as _c:
            # Tier 1: studies with at least one real-modality series
            _r1 = _c.execute(text("""
                UPDATE etl_didb_studies s
                SET study_modality = sub.modality
                FROM (
                    SELECT study_db_uid,
                           MODE() WITHIN GROUP (ORDER BY modality) AS modality
                    FROM etl_didb_serieses
                    WHERE modality IS NOT NULL AND TRIM(modality) != ''
                      AND modality NOT IN ('SR', 'OT')
                    GROUP BY study_db_uid
                ) sub
                WHERE s.study_db_uid = sub.study_db_uid
                  AND s.study_modality IS DISTINCT FROM sub.modality
            """))
            # Tier 2: document-only studies (no real-modality series) -> OT
            _r2 = _c.execute(text("""
                UPDATE etl_didb_studies s
                SET study_modality = sub.modality
                FROM (
                    SELECT ser.study_db_uid,
                           MODE() WITHIN GROUP (ORDER BY ser.modality) AS modality
                    FROM etl_didb_serieses ser
                    WHERE ser.modality IS NOT NULL AND TRIM(ser.modality) != ''
                      AND ser.modality != 'SR'
                      AND NOT EXISTS (
                          SELECT 1 FROM etl_didb_serieses x
                          WHERE x.study_db_uid = ser.study_db_uid
                            AND x.modality IS NOT NULL AND TRIM(x.modality) != ''
                            AND x.modality NOT IN ('SR', 'OT')
                      )
                    GROUP BY ser.study_db_uid
                ) sub
                WHERE s.study_db_uid = sub.study_db_uid
                  AND s.study_modality IS DISTINCT FROM sub.modality
            """))
            # Tier 3: SR-only studies stay SR (filtered by SR convention)
            _c.execute(text("""
                UPDATE etl_didb_studies s
                SET study_modality = 'SR'
                WHERE s.study_modality IS DISTINCT FROM 'SR'
                  AND EXISTS (
                      SELECT 1 FROM etl_didb_serieses x
                      WHERE x.study_db_uid = s.study_db_uid
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM etl_didb_serieses x
                      WHERE x.study_db_uid = s.study_db_uid
                        AND x.modality IS NOT NULL AND TRIM(x.modality) != ''
                        AND x.modality != 'SR'
                  )
            """))
        logger.info(
            f"✅ Phase 2b done — modality: {_r1.rowcount + _r2.rowcount:,} updated"
        )
    except Exception as _e:
        logger.warning(f"Phase 2b (study_modality backfill) skipped: {_e}")


def _sync_lookup_tables(engine):
    """Auto-populate aetitle_modality_map and procedure_duration_map from ETL data.
    Uses ON CONFLICT DO NOTHING — never overwrites manually configured values."""
    with engine.begin() as conn:

        # Enable trigram extension for fuzzy matching
        conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))

        # 1. AE → Modality (one row per device AE): the most frequent real modality
        #    in that AE's series; SR and OT (scanned documents) only when the AE
        #    sends nothing else. Never overwrites a row configured on the
        #    Modality page.
        r = conn.execute(text("""
            INSERT INTO aetitle_modality_map (aetitle, modality, daily_capacity_minutes)
            SELECT original_storing_ae, modality, 480
            FROM (
                SELECT
                    s.original_storing_ae,
                    ser.modality,
                    ROW_NUMBER() OVER (
                        PARTITION BY s.original_storing_ae
                        ORDER BY (ser.modality IN ('OT', 'SR')), COUNT(*) DESC
                    ) AS rn
                FROM etl_didb_studies s
                JOIN etl_didb_serieses ser ON ser.study_db_uid = s.study_db_uid
                WHERE s.original_storing_ae IS NOT NULL
                  AND TRIM(s.original_storing_ae) != ''
                  AND UPPER(TRIM(s.original_storing_ae)) != 'NONDICOMAGENT'
                  AND ser.modality IS NOT NULL
                  AND TRIM(ser.modality) != ''
                GROUP BY s.original_storing_ae, ser.modality
            ) ranked
            WHERE rn = 1 AND modality != 'SR'
            ON CONFLICT (aetitle) DO NOTHING
        """))
        logger.info(f"Phase 8 — Step 1 (AE→Modality): {r.rowcount} new AEs inserted")

        # 1b. device_description from the series' manufacturer + model name,
        #     where the station name matches the AE title (only fills blanks).
        conn.execute(text("""
            UPDATE aetitle_modality_map m
            SET device_description = sub.description
            FROM (
                SELECT
                    UPPER(TRIM(ser.station_name)) AS ae,
                    MODE() WITHIN GROUP (
                        ORDER BY TRIM(ser.manufacturer || ' ' || COALESCE(ser.manufacturer_model_name, ''))
                    ) AS description
                FROM etl_didb_serieses ser
                WHERE ser.station_name IS NOT NULL AND TRIM(ser.station_name) != ''
                  AND ser.manufacturer IS NOT NULL AND TRIM(ser.manufacturer) != ''
                GROUP BY UPPER(TRIM(ser.station_name))
            ) sub
            WHERE UPPER(TRIM(m.aetitle)) = sub.ae
              AND (m.device_description IS NULL OR TRIM(m.device_description) = '')
              AND sub.description IS NOT NULL AND TRIM(sub.description) != ''
        """))
        logger.info("Phase 8 — Step 1b: device_description filled from series")

        # 2. Default weekly schedule for any new AEs (uses daily_capacity_minutes from map)
        r = conn.execute(text("""
            INSERT INTO device_weekly_schedule (aetitle, day_of_week, std_opening_minutes)
            SELECT m.aetitle, d.day_of_week, COALESCE(m.daily_capacity_minutes, 480)
            FROM aetitle_modality_map m
            CROSS JOIN generate_series(0, 6) AS d(day_of_week)
            WHERE COALESCE(m.exclude_from_stats, FALSE) = FALSE
            ON CONFLICT (aetitle, day_of_week) DO NOTHING
        """))
        logger.info(f"Phase 8 — Step 2 (Weekly Schedule): {r.rowcount} new schedule rows inserted")

        # 3. Procedure codes: distinct from orders, default 15 min / 1.0 RVU
        r = conn.execute(text("""
            INSERT INTO procedure_duration_map (procedure_code, duration_minutes, clinical_rvu, technical_rvu)
            SELECT DISTINCT TRIM(proc_id), 15, 1.0, 1.0
            FROM etl_orders
            WHERE proc_id IS NOT NULL AND TRIM(proc_id) != ''
              AND COALESCE(modality, '') != 'SR'
            ON CONFLICT (procedure_code) DO NOTHING
        """))
        logger.info(f"Phase 8 — Step 3 (Procedure Codes): {r.rowcount} new procedures inserted")

        # Snapshot: how many still need modality before strategies run
        total_unmapped = conn.execute(text(
            "SELECT COUNT(*) FROM procedure_duration_map WHERE modality IS NULL"
        )).scalar()
        logger.info(f"Phase 8 — Modality fill: {total_unmapped:,} procedures currently unmapped")

        # 4. Auto-learn procedure → modality from historical data
        #    Only fills NULL modality — never overwrites manual assignments
        #    Strategy A: exact match via etl_orders → etl_didb_studies (study_db_uid join)
        r = conn.execute(text("""
            UPDATE procedure_duration_map p
            SET modality = sub.modality
            FROM (
                SELECT
                    TRIM(o.proc_id) AS procedure_code,
                    MODE() WITHIN GROUP (ORDER BY s.study_modality) AS modality
                FROM etl_orders o
                JOIN etl_didb_studies s
                    ON s.study_db_uid::TEXT = o.study_db_uid::TEXT
                WHERE o.proc_id IS NOT NULL
                  AND s.study_modality IS NOT NULL
                  AND TRIM(s.study_modality) != ''
                  AND s.study_modality != 'SR'
                GROUP BY TRIM(o.proc_id)
            ) sub
            WHERE p.procedure_code = sub.procedure_code
              AND p.modality IS NULL
        """))
        logger.info(f"Phase 8 — Strategy A (orders→studies join): {r.rowcount} procedures mapped")

        #    Strategy B: exact match directly from etl_didb_studies.procedure_code
        r = conn.execute(text("""
            UPDATE procedure_duration_map p
            SET modality = sub.modality
            FROM (
                SELECT
                    TRIM(s.procedure_code) AS procedure_code,
                    MODE() WITHIN GROUP (ORDER BY s.study_modality) AS modality
                FROM etl_didb_studies s
                WHERE s.procedure_code IS NOT NULL
                  AND TRIM(s.procedure_code) != ''
                  AND s.study_modality IS NOT NULL
                  AND TRIM(s.study_modality) != ''
                  AND s.study_modality != 'SR'
                GROUP BY TRIM(s.procedure_code)
            ) sub
            WHERE p.procedure_code = sub.procedure_code
              AND p.modality IS NULL
        """))
        logger.info(f"Phase 8 — Strategy B (studies.procedure_code exact): {r.rowcount} procedures mapped")

        #    Strategy C: fuzzy match (>=0.9 similarity) on procedure code
        #    Catches codes that differ by spacing, dashes, minor typos
        r = conn.execute(text("""
            UPDATE procedure_duration_map p
            SET modality = sub.modality
            FROM (
                SELECT
                    p2.procedure_code,
                    (
                        SELECT MODE() WITHIN GROUP (ORDER BY s.study_modality)
                        FROM etl_didb_studies s
                        WHERE similarity(UPPER(TRIM(p2.procedure_code)), UPPER(TRIM(s.procedure_code))) >= 0.9
                          AND s.study_modality IS NOT NULL
                          AND TRIM(s.study_modality) != ''
                          AND s.study_modality != 'SR'
                    ) AS modality
                FROM procedure_duration_map p2
                WHERE p2.modality IS NULL
            ) sub
            WHERE p.procedure_code = sub.procedure_code
              AND sub.modality IS NOT NULL
              AND p.modality IS NULL
        """))
        logger.info(f"Phase 8 — Strategy C (fuzzy code >=90%): {r.rowcount} procedures mapped")

        #    Strategy D: fuzzy match (>=0.9 similarity) on procedure description
        #    Matches proc_text from orders against study_description
        r = conn.execute(text("""
            UPDATE procedure_duration_map p
            SET modality = sub.modality
            FROM (
                SELECT
                    p2.procedure_code,
                    (
                        SELECT MODE() WITHIN GROUP (ORDER BY s.study_modality)
                        FROM etl_orders o
                        JOIN etl_didb_studies s
                            ON s.study_db_uid::TEXT = o.study_db_uid::TEXT
                        WHERE TRIM(o.proc_id) = p2.procedure_code
                          AND o.proc_text IS NOT NULL AND TRIM(o.proc_text) != ''
                          AND s.study_description IS NOT NULL
                          AND similarity(UPPER(o.proc_text), UPPER(s.study_description)) >= 0.9
                          AND s.study_modality IS NOT NULL
                          AND TRIM(s.study_modality) != ''
                          AND s.study_modality != 'SR'
                    ) AS modality
                FROM procedure_duration_map p2
                WHERE p2.modality IS NULL
            ) sub
            WHERE p.procedure_code = sub.procedure_code
              AND sub.modality IS NOT NULL
              AND p.modality IS NULL
        """))
        logger.info(f"Phase 8 — Strategy D (fuzzy description >=90%): {r.rowcount} procedures mapped")

        #    Fuzzy candidates (70-89%): store for human review, do NOT auto-fill
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS procedure_fuzzy_candidates (
                id              SERIAL PRIMARY KEY,
                procedure_code  VARCHAR UNIQUE,
                suggested_modality VARCHAR(20),
                match_score     NUMERIC(4,3),
                matched_via     VARCHAR(20),
                detected_at     TIMESTAMP DEFAULT NOW()
            )
        """))
        conn.execute(text("TRUNCATE procedure_fuzzy_candidates"))
        r = conn.execute(text("""
            INSERT INTO procedure_fuzzy_candidates (procedure_code, suggested_modality, match_score, matched_via)
            SELECT DISTINCT ON (p.procedure_code)
                p.procedure_code,
                s.study_modality,
                MAX(similarity(UPPER(TRIM(p.procedure_code)), UPPER(TRIM(s.procedure_code)))) AS match_score,
                'code'
            FROM procedure_duration_map p
            JOIN etl_didb_studies s
                ON similarity(UPPER(TRIM(p.procedure_code)), UPPER(TRIM(s.procedure_code))) >= 0.7
               AND similarity(UPPER(TRIM(p.procedure_code)), UPPER(TRIM(s.procedure_code))) < 0.9
            WHERE p.modality IS NULL
              AND s.study_modality IS NOT NULL
              AND TRIM(s.study_modality) != ''
              AND s.study_modality != 'SR'
            GROUP BY p.procedure_code, s.study_modality
            ORDER BY p.procedure_code, match_score DESC
            ON CONFLICT (procedure_code) DO UPDATE SET
                suggested_modality = EXCLUDED.suggested_modality,
                match_score        = EXCLUDED.match_score,
                detected_at        = NOW()
        """))
        logger.info(f"Phase 8 — Fuzzy candidates (70-89%): {r.rowcount} stored for human review")

        #    Strategy E: match via AE title modality as last resort
        r = conn.execute(text("""
            UPDATE procedure_duration_map p
            SET modality = sub.modality
            FROM (
                SELECT
                    TRIM(s.procedure_code) AS procedure_code,
                    MODE() WITHIN GROUP (ORDER BY am.modality) AS modality
                FROM etl_didb_studies s
                JOIN aetitle_modality_map am ON am.aetitle = s.original_storing_ae
                WHERE s.procedure_code IS NOT NULL
                  AND TRIM(s.procedure_code) != ''
                  AND am.modality IS NOT NULL
                  AND am.modality != 'SR'
                GROUP BY TRIM(s.procedure_code)
            ) sub
            WHERE p.procedure_code = sub.procedure_code
              AND p.modality IS NULL
        """))
        logger.info(f"Phase 8 — Strategy E (AE title fallback): {r.rowcount} procedures mapped")

        # Final summary
        still_unmapped = conn.execute(text(
            "SELECT COUNT(*) FROM procedure_duration_map WHERE modality IS NULL"
        )).scalar()
        total_mapped = conn.execute(text(
            "SELECT COUNT(*) FROM procedure_duration_map WHERE modality IS NOT NULL"
        )).scalar()
        logger.info(
            f"Phase 8 — Final: {total_mapped:,} mapped, {still_unmapped:,} still unmapped "
            f"({still_unmapped} may appear as 'Suggested' or 'Auto' on config page)"
        )

        # 5. Flag inconsistent procedure→modality mappings
        #    (procedures that appear on 2+ different modalities)
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS procedure_modality_conflicts (
                id              SERIAL PRIMARY KEY,
                procedure_code  VARCHAR UNIQUE,
                modalities      TEXT,
                sample_count    INTEGER,
                detected_at     TIMESTAMP DEFAULT NOW()
            )
        """))
        conn.execute(text("TRUNCATE procedure_modality_conflicts"))
        r = conn.execute(text("""
            INSERT INTO procedure_modality_conflicts (procedure_code, modalities, sample_count)
            SELECT
                TRIM(s.procedure_code),
                STRING_AGG(DISTINCT UPPER(TRIM(s.study_modality)), ', ' ORDER BY UPPER(TRIM(s.study_modality))),
                COUNT(*)
            FROM etl_didb_studies s
            WHERE s.procedure_code IS NOT NULL
              AND TRIM(s.procedure_code) != ''
              AND s.study_modality IS NOT NULL
              AND TRIM(s.study_modality) != ''
              AND s.study_modality != 'SR'
            GROUP BY TRIM(s.procedure_code)
            HAVING COUNT(DISTINCT UPPER(TRIM(s.study_modality))) > 1
        """))
        logger.info(f"Phase 8 — Conflicts detected: {r.rowcount} procedures flagged on 2+ modalities")

        # 6. Canonical group detection — find similar procedure names using pg_trgm
        #    Groups similar codes so managers can assign one canonical display name.
        #    Only inserts NEW groups — never touches already-approved groups.
        _detect_canonical_groups(conn, logger)

        # 7. Phase 9 — Ensemble clustering of unclustered procedure codes
        #    TF-IDF char n-grams + 3-algorithm bootstrap ensemble (60 runs)
        #    Co-association threshold 0.75 → AI-suggested groups for manager review
        try:
            from etl_phase9_clustering import run_phase9_clustering
        except ImportError:
            try:
                from ETL_JOBS.etl_phase9_clustering import run_phase9_clustering
            except ImportError:
                run_phase9_clustering = None

        if run_phase9_clustering:
            run_phase9_clustering(conn, logger)
        else:
            logger.warning("Phase 9 — etl_phase9_clustering not found, skipping.")


def _detect_canonical_groups(conn, logger):
    """
    Detect duplicate procedure names using BOTH code similarity AND description
    similarity. A pair is a candidate only when both signals agree, preventing
    unrelated short codes (angio, thorax, pelvis) from clustering together.

    Thresholds:
      - code_sim >= 0.75 AND desc_sim >= 0.75  (both agree)
      - OR desc_sim >= 0.90 alone              (description nearly identical)
    Pairs are stored for human review — no auto-grouping.
    Already-reviewed pairs (confirmed/rejected) are never re-inserted.
    """
    # Ensure tables exist
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS procedure_canonical_groups (
            id              SERIAL PRIMARY KEY,
            canonical_name  VARCHAR(300),
            approved        BOOLEAN DEFAULT FALSE,
            approved_by     VARCHAR(100),
            approved_at     TIMESTAMP,
            detected_at     TIMESTAMP DEFAULT NOW()
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS procedure_canonical_members (
            procedure_code  VARCHAR PRIMARY KEY,
            group_id        INTEGER REFERENCES procedure_canonical_groups(id) ON DELETE CASCADE,
            similarity_score NUMERIC(4,3),
            added_at        TIMESTAMP DEFAULT NOW()
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS procedure_duplicate_candidates (
            id              SERIAL PRIMARY KEY,
            code_a          VARCHAR,
            code_b          VARCHAR,
            code_similarity NUMERIC(4,3),
            desc_similarity NUMERIC(4,3),
            desc_a          TEXT,
            desc_b          TEXT,
            status          VARCHAR(10) DEFAULT 'pending',
            group_id        INTEGER REFERENCES procedure_canonical_groups(id) ON DELETE SET NULL,
            reviewed_at     TIMESTAMP,
            detected_at     TIMESTAMP DEFAULT NOW(),
            UNIQUE(code_a, code_b)
        )
    """))

    # Step 1: representative description per procedure code (most common proc_text)
    r = conn.execute(text("""
        WITH proc_descs AS (
            SELECT
                UPPER(TRIM(proc_id)) AS procedure_code,
                MODE() WITHIN GROUP (ORDER BY UPPER(TRIM(proc_text))) AS proc_text
            FROM etl_orders
            WHERE proc_id IS NOT NULL AND TRIM(proc_id) != ''
              AND proc_text IS NOT NULL AND TRIM(proc_text) != ''
            GROUP BY UPPER(TRIM(proc_id))
        )
        INSERT INTO procedure_duplicate_candidates
            (code_a, code_b, code_similarity, desc_similarity, desc_a, desc_b)
        SELECT
            LEAST(p1.procedure_code, p2.procedure_code),
            GREATEST(p1.procedure_code, p2.procedure_code),
            ROUND(similarity(p1.procedure_code, p2.procedure_code)::numeric, 3),
            ROUND(COALESCE(similarity(d1.proc_text, d2.proc_text), 0)::numeric, 3),
            d1.proc_text,
            d2.proc_text
        FROM procedure_duration_map p1
        JOIN procedure_duration_map p2
            ON p1.procedure_code < p2.procedure_code
        LEFT JOIN proc_descs d1 ON d1.procedure_code = p1.procedure_code
        LEFT JOIN proc_descs d2 ON d2.procedure_code = p2.procedure_code
        WHERE
            -- Both modalities known and different → skip immediately
            NOT (p1.modality IS NOT NULL AND p2.modality IS NOT NULL
                 AND p1.modality != p2.modality)
            AND (
                -- Both code AND description agree
                (similarity(p1.procedure_code, p2.procedure_code) >= 0.75
                 AND d1.proc_text IS NOT NULL AND d2.proc_text IS NOT NULL
                 AND similarity(d1.proc_text, d2.proc_text) >= 0.75)
                -- OR description alone is very strong
                OR (d1.proc_text IS NOT NULL AND d2.proc_text IS NOT NULL
                    AND similarity(d1.proc_text, d2.proc_text) >= 0.90)
            )
        ON CONFLICT (code_a, code_b) DO NOTHING
    """))
    new_pairs = r.rowcount
    logger.info(f"Phase 8 — Canonical duplicate candidates: {new_pairs} new pairs queued for review")


if __name__ == "__main__":
    import sys
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from app import create_app
    app = create_app()
    with app.app_context():
        execute_sync(app)
