"""
ETL_JOBS/etl_runner.py
-----------------------
Main ETL orchestrator: pulls data from the Oracle PACS source into PostgreSQL.

Execution phases (in order):
  Phase 1 — Studies        (etl_didb_studies)
  Phase 2 — Series         (etl_series)
  Phase 3 — Raw images     (etl_didb_raw_images)
  Phase 4 — Image locations(etl_image_locations)
  Phase 5 — Patients       (etl_patients_view)
  Phase 6 — Orders (etl_orders) — LAUMC: sourced from RIS SITE_WORKLIST/ORDERS/SPS_CODE,
            not PACS; skipped unless a RIS db_params source is configured
  Phase 7 — Storage summary(etl_analytics_refresh)
  Phase 8 — Procedure duration mapping (strategies A–E, see _perform_migration)
  Phase 9 — RIS Reports (LAUMC dual-source: RIS REPORT.DOCUMENT_PLAIN_TEXT ->
            hl7_oru_reports; skipped unless a RIS db_params source is configured)
  Phase 10 — RIS Catalog (LAUMC: RIS MODALITY -> aetitle_modality_map, RIS SPS_CODE ->
             procedure_duration_map, RIS MODALITY_SCHEDULE -> procedure_duration_map.modality
             [fill-only when unambiguous, else flagged in procedure_modality_conflicts, via
             ris_sps_code_key/ris_modality_key back-references] + SCHEDULE_TEMPLATE ->
             std_schedule_templates + MODALITY_SCHEDULE_GROUP -> std_modality_schedule_groups
             + aetitle_modality_map.ris_schedule_template_key device link, RIS
             ORDERING_ORGANIZATION -> std_ordering_organizations; skipped unless a RIS
             db_params source is configured)
  Phase 11 — RIS Visits (LAUMC: RIS VISIT -> std_visits; skipped unless a RIS db_params
             source is configured)
  Phase 12 — RIS Patients (LAUMC: RIS PATIENT/PERSON/PATIENT_ID_LIST -> std_patients_ris
             / std_patient_ids, no patient names, plus an age_at_study enrichment pass
             on etl_didb_studies; skipped unless a RIS db_params source is configured)
  Phase 13 — RIS Resources (LAUMC: RIS RESOURCE_ID + PERSON -> std_resources_ris —
             staff/physician identity WITH names, plus a reading/signing-physician
             enrichment pass on etl_didb_studies; skipped unless a RIS db_params source
             is configured)
  Phase 14 — RIS PPS (LAUMC: Performed Procedure Step — the "treasure table". PPS ->
             std_pps [TECHNURSE_NOTES/DEMONSTRATION_NOTES excluded], STATUS ->
             std_status_ris, PROCEDURE_PRIORITY -> std_procedure_priorities, DICTATION
             -> std_dictations, SITE_PPS -> std_site_pps_ext [6 name/free-text columns
             excluded]. Also runs the STUDY_INSTANCE_UID<->PACS join enrichment — the
             empirical test of whether PPS gives the clean RIS<->PACS join; skipped
             unless a RIS db_params source is configured)
  Phase 15 — RIS Modality Availability (LAUMC: MODALITY_AVAIL_EXCEPTION ->
             std_modality_exceptions [resolved to aetitle, ready to use], SCHEDULE_
             TEMPLATE_ITEM -> std_schedule_template_items [captured raw — not yet
             attributable to a device, SCHEDULE_SCHEME table not provided]. RIS-
             authoritative counterparts to device_exceptions/device_weekly_schedule;
             NOT editable from RAYD by design — no admin route exists for either.
             Together with Phase 14's std_pps this is the device-utilization
             denominator/numerator pair; skipped unless a RIS db_params source is
             configured)
  Phase 16 — PACS User Groups (LAUMC: MEDILINK.SECM_USERS/SECM_GROUPS/
             SECM_USER_IN_GROUP -> std_pacs_user_groups — PACS reading-permission
             security groups, e.g. "radiologists"/"residents". PACS-side, same Oracle
             connection as Phase 1; the reliable role source, unlike RIS's
             resource_role_key — see etl_ris_resources.py's docstring)
  Phase 17 — RIS Worklist Status Events (LAUMC: WORKLIST_STATUS_HISTORY ⋈ SITE_WORKLIST,
             three sub-steps sharing the same table/source — arrivals [status_key=60,
             "Arrived"] -> std_worklist_arrivals, real patient-arrival timestamps from
             RIS's own status-transition audit log, not the still-empty
             hl7_orders.arrived_at (depends on R2I's live HL7 ORM feed); exam_done
             [status_key=100, "Exam Done"] -> std_worklist_exam_done, a RIS-side "exam
             done" anchor for the PACS-vs-RIS TAT comparison (report_25), as opposed to
             etl_didb_studies.insert_time (PACS ingestion proxy) or std_pps.end_datetime
             (MPPS event); scheduled [status_key=40, "Scheduled"] -> std_worklist_scheduled,
             feeds the redefined "Patient Wait Time" (Scheduled -> Arrived);
             cancellations [status keys read from worklist_status_map, NOT hardcoded --
             is_cancel OR stage='discontinued'] -> std_worklist_cancellations, the exact
             cancellation moment behind report_27's cancelled-exam CSV, replacing the
             etl_orders.last_update proxy it fell back on (migration 0122); plus a 5th
             sub-step, person_reference, off the unrelated PPS_PERSON_REFERENCE table
             (PPS_KEY join, no status_key) -> std_pps_person_reference, the working
             replacement for std_pps.primary_tech_person_key (confirmed 100% NULL,
             migration 0097) — per-PPS technologist reference, role-filtered at query
             time via std_resources_ris.role_code = 'TEC', not by
             person_reference_type_key; skipped unless a RIS db_params source is
             configured)
  Phase 18 — RIS Device Schedule Resolution (LAUMC: RIS SCHEDULE_TEMPLATE_VERSION ->
             std_schedule_template_versions, then resolves std_schedule_template_items.aetitle
             via schedule_template_version_key -> std_schedule_template_versions
             [default_version only] -> schedule_template_key ->
             aetitle_modality_map.ris_schedule_template_key — the device-attribution chain
             confirmed 2026-08-01 against a real SCHEDULE_TEMPLATE_ITEM sample, completing
             the gap Phase 15/migration 0067 left open — then computes
             std_device_weekly_availability [simple Available-minutes-per-weekday per
             device, RAYD day-of-week convention, via an interval sweep resolving
             overlapping/superseded schedule rows by source_last_updated recency;
             TRUNCATE+rebuilt every pass since schedules change ~weekly]. Sub-steps 2-3 are
             pure Postgres, no Oracle needed; skipped unless a RIS db_params source is
             configured)

Triggered by APScheduler in app.py or manually via `python app.py -m`.
"""
import os, sys, logging, gc
from datetime import datetime, timedelta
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
from etl_didb_studies      import (run_studies_etl, fill_original_ae, purge_cardiology, GATEWAY_STUDY_SQL,
                                   apply_gateway_devices, fill_critical_flags)
from etl_series            import run_series_etl
from etl_didb_raw_images   import run_raw_images_etl
from etl_image_locations   import run_images_etl
from etl_patients_view     import run_patients_etl
from etl_orders            import run_orders_etl, fill_order_header, refresh_booked_rooms, fill_order_priority
from etl_sticky_notes      import run_sticky_notes_etl, record_access_history
from etl_pacs_audit        import run_pacs_audit_etl
from etl_analytics_refresh import refresh_storage_summary
from etl_ris_oru_reports   import run_ris_oru_reports_etl
from etl_ris_modality      import run_ris_modality_etl
from etl_ris_procedures    import run_ris_procedures_etl
from etl_ris_procedure_rvu import run_ris_procedure_rvu_etl
from etl_ris_modality_schedule import (
    run_ris_modality_schedule_etl, run_ris_schedule_template_etl,
    run_ris_schedule_template_version_etl,
)
from etl_ris_ordering_org  import run_ris_ordering_org_etl
from etl_ris_visits        import run_ris_visits_etl
from etl_ris_patients      import run_ris_patients_etl
from etl_ris_resources     import run_ris_resources_etl
from etl_ris_pps_lookups   import run_ris_status_etl, run_ris_procedure_priority_etl, run_ris_dictation_etl
from etl_ris_pps           import run_ris_pps_etl, run_pps_study_enrichment
from etl_ris_reports       import run_ris_reports_etl
from etl_ris_site_pps      import run_ris_site_pps_etl
from etl_ris_modality_availability import (
    run_ris_modality_exceptions_etl, run_ris_schedule_template_items_etl,
    run_ris_schedule_schemes_etl, run_ris_availability_indicators_etl,
    run_schedule_template_device_link, run_device_weekly_availability_etl,
    run_device_weekly_windows_etl,
)
from etl_pacs_user_groups     import run_pacs_user_groups_etl
from etl_ris_worklist_arrivals import run_ris_worklist_arrivals_etl
from etl_ris_worklist_exam_done import run_ris_worklist_exam_done_etl
from etl_ris_worklist_cancellations import run_ris_worklist_cancellations_etl
from etl_ris_worklist_scheduled import run_ris_worklist_scheduled_etl
from etl_ris_pps_person_reference import run_ris_pps_person_reference_etl
from etl_fact_exam            import run_fact_exam_etl

logger = logging.getLogger("ETL_WORKER")


def execute_sync(app=None):
    if app:
        logger.info("Manual trigger received from App.")
        engine = app.extensions['sqlalchemy'].engine
        _perform_migration(engine)
    else:
        logger.info("Standalone/Cron trigger started.")
        from sqlalchemy import create_engine
        uri = os.getenv('SQLALCHEMY_DATABASE_URI')
        if not uri:
            logger.error("SQLALCHEMY_DATABASE_URI not set — cannot run standalone ETL.")
            return
        engine = create_engine(uri)
        _perform_migration(engine)


# ── Phase pacing (LAUMC) ──────────────────────────────────────────────────────
# The full sync is heavy (studies -> series -> 166M raw images -> locations ...).
# On large sites the Oracle source cannot absorb all phases back-to-back, so phases
# can be paced:
#
#   RAYD_ETL_INTERACTIVE=1   prompt before every phase (y = run, n = skip, q = quit)
#   RAYD_ETL_PHASES=1,2      run ONLY these phases, no prompting (for scripted/cron pacing)
#
# With neither set the behaviour is exactly as before — other sites are unaffected.
_PHASE_LABELS = {
    '1':  ('Studies',            'Oracle: DIDB_STUDIES  — heavy'),
    '2':  ('Series',             'Oracle: DIDB_SERIESES — heavy'),
    '2b': ('Modality backfill',  'PostgreSQL only — cheap'),
    '2c': ('SJH gateway CARD purge', 'PostgreSQL only — cheap (LAUMC)'),
    '3':  ('Raw Images',         'Oracle: DIDB_RAW_IMAGES — VERY heavy (100M+ rows)'),
    '4':  ('Image Locations',    'Oracle: DIDB_IMAGE_LOCATIONS — VERY heavy'),
    '5':  ('Patients',           'Oracle: DIDB_PATIENTS_VIEW — moderate'),
    '6':  ('Orders',             'Oracle: orders — moderate'),
    '7':  ('Storage Summary',    'PostgreSQL rollup — cheap'),
    '8':  ('Lookup tables',      'PostgreSQL (AE map, procedure codes) — cheap'),
    '9':  ('RIS Reports',        'Oracle RIS: REPORT -> hl7_oru_reports — moderate (LAUMC)'),
    '10': ('RIS Catalog',        'Oracle RIS: MODALITY + SPS_CODE + MODALITY_SCHEDULE + ORDERING_ORGANIZATION -> aetitle_modality_map / procedure_duration_map (incl. modality fill-in) / std_ordering_organizations — light (LAUMC)'),
    '11': ('RIS Visits',         'Oracle RIS: VISIT -> std_visits — moderate (LAUMC)'),
    '12': ('RIS Patients',       'Oracle RIS: PATIENT/PERSON/PATIENT_ID_LIST -> std_patients_ris / std_patient_ids + age_at_study enrichment — moderate (LAUMC)'),
    '13': ('RIS Resources',      'Oracle RIS: RESOURCE_ID + PERSON -> std_resources_ris + reading/signing physician enrichment — moderate (LAUMC)'),
    '14': ('RIS PPS',            'Oracle RIS: PPS + STATUS + PROCEDURE_PRIORITY + DICTATION + SITE_PPS -> std_pps and friends + STUDY_INSTANCE_UID<->PACS join test — moderate/heavy (LAUMC)'),
    '15': ('RIS Modality Availability', 'Oracle RIS: SCHEDULE_SCHEME + AVAILABILITY_INDICATOR + MODALITY_AVAIL_EXCEPTION + SCHEDULE_TEMPLATE_ITEM -> std_schedule_schemes / std_availability_indicators / std_modality_exceptions / std_schedule_template_items (device utilization denominator) — light (LAUMC)'),
    '16': ('PACS User Groups',   'Oracle PACS: MEDILINK.SECM_USERS/SECM_GROUPS/SECM_USER_IN_GROUP -> std_pacs_user_groups (reading-permission groups, e.g. radiologists/residents) — light (LAUMC)'),
    '17': ('RIS Worklist Status Events', 'Oracle RIS: WORKLIST_STATUS_HISTORY + SITE_WORKLIST -> std_worklist_arrivals (status_key=60 Arrived) + std_worklist_exam_done (status_key=100 Exam Done) + std_worklist_scheduled (status_key=40 Scheduled) + std_worklist_cancellations (cancellation status keys read from worklist_status_map) + PPS_PERSON_REFERENCE -> std_pps_person_reference, per-PPS technologist reference (role-filtered at query time, not by type key) — light (LAUMC)'),
    '18': ('RIS Device Schedule Resolution','Oracle RIS: SCHEDULE_TEMPLATE_VERSION -> std_schedule_template_versions, then (Postgres-only) resolves std_schedule_template_items.aetitle via the version->template->device chain, then computes std_device_weekly_availability (simple Available-minutes-per-weekday, interval-swept, full rebuild) — light (LAUMC)'),
    '20': ('Exam Fact',          'Oracle PACS: DIDB_STUDIES (narrow columns) -> fact_exam, then PostgreSQL derive of modality/device/link group/counted reason — moderate on fresh load, light after (LAUMC)'),
}


def _interactive_enabled():
    return os.getenv('RAYD_ETL_INTERACTIVE', '').strip().lower() in ('1', 'true', 'yes', 'y')


def _phase_enabled(num):
    """Honour RAYD_ETL_PHASES; empty/unset means every phase is eligible."""
    sel = os.getenv('RAYD_ETL_PHASES', '').strip()
    if not sel:
        return True
    allowed = {p.strip().lower() for p in sel.replace(';', ',').split(',') if p.strip()}
    return str(num).lower() in allowed


def _confirm_phase(num):
    """
    Decide whether to run a phase. Returns True/False; raises KeyboardInterrupt on 'q'.
    Order: RAYD_ETL_PHASES filter first, then the interactive prompt.
    """
    label, cost = _PHASE_LABELS.get(str(num), (str(num), ''))

    if not _phase_enabled(num):
        logger.info(f"⏭  Phase {num} ({label}) — not in RAYD_ETL_PHASES, skipped")
        return False

    if not _interactive_enabled():
        return True

    prompt = f"\n  ▶ Phase {num} — {label}\n      {cost}\n      run it?  [y]es / [n]o skip / [q]uit : "
    try:
        ans = input(prompt).strip().lower()
    except (EOFError, OSError):
        # Interactive pacing was requested but there is no TTY (e.g. plain `docker exec`
        # without -it, or a cron run). Running everything anyway is exactly what the
        # operator was trying to avoid, so stop and explain instead.
        raise RuntimeError(
            "RAYD_ETL_INTERACTIVE=1 but no interactive terminal is attached.\n"
            "  Use:  docker compose exec rayd-app python app.py -m\n"
            "  Or select phases non-interactively, e.g.:  RAYD_ETL_PHASES=1,2"
        )

    if ans in ('q', 'quit', 'exit'):
        raise KeyboardInterrupt("ETL stopped by operator")
    if ans in ('n', 'no', 's', 'skip'):
        logger.info(f"⏭  Phase {num} ({label}) skipped by operator")
        return False
    return True


def _lookup_from_pacs():
    """
    Phase 8 auto-fills aetitle_modality_map + procedure_duration_map by mining PACS
    studies/orders. At LAUMC that is wrong: modalities/devices come from the RIS
    MODALITY table (loaded into aetitle_modality_map) and procedures from SPS_CODE
    (loaded into procedure_duration_map), or a manual end-user import. Disable the PACS auto-fill with:
        RAYD_ETL_LOOKUP_FROM_PACS=false
    Default is enabled, so other sites are unaffected.
    """
    return os.getenv('RAYD_ETL_LOOKUP_FROM_PACS', '1').strip().lower() not in (
        '0', 'false', 'no', 'off'
    )


def _ensure_active_ids(engine, active_ids):
    """
    Phases 2-4 need the study-id set produced by Phase 1. When Phase 1 is skipped
    (resuming a paced backfill on a later day) that set is gone, so rebuild it from
    the studies already loaded into PostgreSQL.
    """
    if active_ids:
        return active_ids
    with engine.connect() as conn:
        rows = conn.execute(text(
            "SELECT study_db_uid FROM etl_didb_studies WHERE study_db_uid IS NOT NULL"
        )).fetchall()
    ids = [r[0] for r in rows]
    logger.info(f"↻  Phase 1 not run this pass — loaded {len(ids):,} study IDs from PostgreSQL")
    return ids


def _resolve_study_sites(engine, failures):
    """Keep etl_didb_studies.site_id current: the RH-only views filter on it (migration 0145).
    A failure shows in the sync's status and does not stop the phases after it."""
    try:
        with engine.begin() as conn:
            changed = conn.execute(text("SELECT rh_resolve_study_sites()")).scalar()
        logger.info(f"✅ Study sites resolved — {changed:,} changed")
    except Exception as _e:
        failures.append("Study sites")
        logger.error(f"🛑 Study sites not resolved — continuing: {_e}", exc_info=True)


def _refresh_staff_status(engine, failures):
    """public.staff_status (migration 0157, utils/staff_status.py): who left, from the RIS staff
    list and the PACS accounts just copied. A failure keeps yesterday's list and shows in the
    sync's status."""
    try:
        from utils.staff_status import refresh_all
        counts = refresh_all(engine)
        logger.info(f"✅ Staff status rebuilt — {counts}")
    except Exception as _e:
        failures.append("Staff status")
        logger.error(f"🛑 Staff status not rebuilt — continuing: {_e}", exc_info=True)


def _route_sites(engine, failures):
    """SJH's rows (any site with its own database) into that database, Postgres only
    (ETL_JOBS/etl_site_route.py). Off until POSTGRES_DB_<SITE> is set, and for a site until
    its one-time move has been done (`python -m ETL_JOBS.etl_site_route --move`): the first
    nightly run would otherwise copy the site's whole image history, which stays out
    (operator, 2026-11-17). A failure shows in the sync's status and stops nothing."""
    try:
        from utils import site_db
        if not site_db.has_site_databases():
            return
        from etl_site_route import route_site, moved_already
        default = site_db.default_site_id()
        sites = [s for s in site_db.each_site_id() if s != default]
    except Exception as _e:
        failures.append("Site route")
        logger.error(f"🛑 Site route not started — continuing: {_e}", exc_info=True)
        return
    for sid in sites:
        code = site_db.site_code(sid) or str(sid)
        if not moved_already(engine, code):
            logger.warning(f"⏸  Site route {code}: the one-time move has not been done yet — skipped")
            continue
        started = datetime.now()
        try:
            report = route_site(engine, site_db.engine_for(sid), sid, delete=True, images=True, lock=False)
            moved = sum(r.get('deleted', 0) for r in report['tables'])
            note = f"no site, kept on RH: {report['no_site']}" + (f"; {'; '.join(report['blocked'])}" if report['blocked'] else '')
            status = 'SUCCESS' if report['verified'] else 'FAILED'
            if not report['verified']:
                failures.append(f"Site route {code} (not verified, nothing deleted)")
            logger.info(f"✅ Site route {code} — {moved:,} rows moved; {note}")
            if report['verified']:
                # the site's storage rollup, on its database, now that tonight's images are there
                from db import db as _db
                try:
                    with site_db.use_site(sid):
                        refresh_storage_summary()
                finally:
                    _db.session.remove()
        except Exception as _e:
            moved, status, note = 0, 'FAILED', str(_e)[:500]
            failures.append(f"Site route {code}")
            logger.error(f"🛑 Site route {code} failed — continuing: {_e}", exc_info=True)
        try:
            with engine.begin() as conn:
                conn.execute(text(
                    "INSERT INTO etl_job_log (job_name, status, start_time, end_time, records_processed, "
                    "duration_seconds, error_message) VALUES (:n, :s, :t, now(), :r, :d, :e)"),
                    {"n": f"SITE_ROUTE_{code}", "s": status, "t": started, "r": moved,
                     "d": round((datetime.now() - started).total_seconds(), 2), "e": note})
        except Exception as _le:
            logger.error(f"Site route {code}: job log not written: {_le}")


_ETL_SYNC_LOCK_ID = 872951065  # distinct from db_migrations.py's 872951064


def _perform_migration(engine):
    # Prevent concurrent syncs — mirrors db_migrations.py's pg_advisory_lock, added
    # there after a near-identical incident (2026-07-27: concurrent DELETE/ALTER
    # attempts on the same two migrations piled up behind each other's locks for
    # 25+ minutes and took the app down). Confirmed here too, 2026-07-30:
    # app.py's is_db_empty()-triggered auto-sync has no such guard, so restarting
    # the app container while any critical table is still empty (e.g. mid a fresh
    # full load after a truncate) launches ANOTHER full sync thread every time,
    # racing whatever's already running — 3 concurrent 4TB_SYNC runs observed live,
    # each independently hammering the same Oracle source and Postgres upserts.
    #
    # Non-blocking (pg_try_advisory_lock, not pg_advisory_lock): a second caller
    # should skip entirely, not queue — by the time a queued run could start, the
    # DB usually won't be empty anymore anyway, so waiting would just mean doing
    # the same full pull again for no reason.
    lock_conn = engine.connect()
    got_lock = lock_conn.execute(
        text("SELECT pg_try_advisory_lock(:id)"), {"id": _ETL_SYNC_LOCK_ID}
    ).scalar()
    if not got_lock:
        logger.warning("🔒 [ETL Sync] Another sync is already running — skipping this trigger.")
        lock_conn.close()
        return

    start_time = datetime.now()

    sync_id = None
    try:
        with engine.begin() as conn:
            # A run that died (a killed worker, a restart) never closes its rows, and they
            # used to stay RUNNING for good. The lock above means no other sync is alive, and
            # nothing in the ETL runs for 12 hours, so anything older is marked here.
            conn.execute(text(_CLOSE_DEAD_RUNS_SQL))
            sync_id = conn.execute(text(
                "INSERT INTO etl_job_log (job_name, status, start_time) "
                "VALUES ('4TB_SYNC', 'RUNNING', now()) RETURNING id"
            )).scalar()
            res     = conn.execute(text(
                "SELECT go_live_date FROM go_live_config ORDER BY id DESC LIMIT 1"
            )).fetchone()
            go_live = res[0] if res else '2000-01-01'

        logger.info(f"🚀 Starting 4TB Sync | Cutoff: {go_live}")
        src     = "PROD_ORACLE"
        ris_src = os.getenv('RAYD_RIS_SOURCE', 'ris')

        if _interactive_enabled():
            logger.info("⏸  Interactive pacing ON — you will be asked before each phase.")
        elif os.getenv('RAYD_ETL_PHASES', '').strip():
            logger.info(f"⏸  Phase filter active: RAYD_ETL_PHASES={os.getenv('RAYD_ETL_PHASES')}")

        active_ids = []
        _phase_failures = []  # phase labels that raised — reflected in 4TB_SYNC's final status

        # ── PHASE 1: Studies ──────────────────────────────────────────────
        if _confirm_phase(1):
            logger.info("📋 Phase 1: Studies")
            try:
                s_count, active_ids = run_studies_etl(
                    engine, src, 'etl_didb_studies', database_module.chunked_upsert, go_live
                )
                logger.info(f"✅ Phase 1 done — {s_count:,} studies, {len(active_ids):,} active IDs")
                if not active_ids:
                    logger.warning("No active study IDs returned by Phase 1.")
            except Exception as _e:
                _phase_failures.append("1 (Studies)")
                logger.error(f"🛑 Phase 1 (Studies) failed — continuing to next phase: {_e}", exc_info=True)
            # Cardiology out (operator, 2026-11-17): the gateway studies loaded before migration
            # 0159 get their original storing AE (once, by study ID ranges), then every study of
            # a cardiology device goes, before any later phase reads them.
            try:
                filled = fill_original_ae(engine, src)
                logger.info(f"✅ Original storing AE filled on {filled:,} gateway studies")
            except Exception as _e:
                _phase_failures.append("Original storing AE")
                logger.error(f"🛑 Original storing AE not filled — continuing: {_e}", exc_info=True)
            # Migration 0195: the PACS critical flag of 2026's studies, once (Report 41's critical
            # results); the nightly copy reads it for the studies it reads.
            try:
                flagged = fill_critical_flags(engine, src)
                if flagged:
                    logger.info(f"✅ PACS critical flag filled on {flagged:,} studies")
            except Exception as _e:
                _phase_failures.append("Critical flags")
                logger.error(f"🛑 PACS critical flags not filled — continuing: {_e}", exc_info=True)
            # Item 13, migration 0164: a gateway study whose scanner is a mapped device gets it as
            # its storing_ae. The copy does it for the studies it reads; this catches the ones
            # the fill just completed and those of a scanner mapped since.
            try:
                with engine.begin() as _c:
                    moved = apply_gateway_devices(_c)
                logger.info(f"✅ {moved:,} gateway studies given their scanner as device")
            except Exception as _e:
                _phase_failures.append("Gateway devices")
                logger.error(f"🛑 Gateway devices not applied — continuing: {_e}", exc_info=True)
            try:
                purged = purge_cardiology(engine)
                logger.info(f"✅ {purged:,} cardiology studies purged")
                if purged and active_ids:
                    with engine.connect() as _c:
                        active_ids = _c.execute(
                            text("SELECT study_db_uid FROM etl_didb_studies WHERE study_db_uid = ANY(:ids)"),
                            {"ids": active_ids}).scalars().all()
            except Exception as _e:
                _phase_failures.append("Cardiology purge")
                logger.error(f"🛑 Cardiology purge failed — continuing: {_e}", exc_info=True)
            # Right after the load, so a new SJH study is on screen for as short a time as possible.
            _resolve_study_sites(engine, _phase_failures)

        # ── Sticky notes + study access history, for the JCI urgent read measure
        # (migration 0143). Straight after Phase 1, which it needs, and before everything
        # else: the lock values must be copied the night they happened, and it used to run
        # last, so a phase that died or hung on the way (2026-11-06 and 07) left it out.
        # Follows Phase 1 rather than having its own number: a site's RAYD_ETL_PHASES list
        # always has Phase 1, and one that omitted a new number would skip this silently.
        if _phase_enabled(1):
            logger.info("📋 Sticky notes and study access history")
            try:
                h_total = record_access_history(engine)
                n_total = run_sticky_notes_etl(engine, src, go_live)
                logger.info(f"✅ Sticky notes done — {n_total:,} notes read, {h_total:,} study access rows")
            except Exception as _e:
                _phase_failures.append("Sticky Notes")
                logger.error(f"🛑 Sticky notes failed — continuing: {_e}", exc_info=True)
            # First opens from the PACS audit trail (migration 0155), for the same report.
            # Its own try: until RAYD's account may read AUDITING.AUDIT_LOG it fails, alone.
            logger.info("📋 First opens from the PACS audit trail")
            try:
                a_total = run_pacs_audit_etl(engine, src)
                logger.info(f"✅ PACS audit opens done — {a_total:,} rows")
            except Exception as _e:
                _phase_failures.append("PACS Audit Opens")
                logger.error(f"🛑 PACS audit opens failed — continuing: {_e}", exc_info=True)

        # ── PHASE 2: Series ───────────────────────────────────────────────
        if _confirm_phase(2):
            active_ids = _ensure_active_ids(engine, active_ids)
            if not active_ids:
                logger.warning("Phase 2 skipped — no studies loaded yet (run Phase 1 first).")
            else:
                logger.info("📋 Phase 2: Series")
                try:
                    run_series_etl(engine, src, 'etl_didb_serieses', database_module.chunked_upsert, active_ids)
                    logger.info("✅ Phase 2 done")
                except Exception as _e:
                    _phase_failures.append("2 (Series)")
                    logger.error(f"🛑 Phase 2 (Series) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 2b: Backfill study_modality from series ──────────────────
        # study_modality is not in the DIDB_STUDIES Oracle query, but Phase 7
        # (storage rollup) and Phase 8 (procedure mapping) both depend on it.
        # Derive the most common modality from series so it is never left NULL.
        if _confirm_phase('2b'):
            logger.info("📋 Phase 2b: Backfilling study_modality from series data")
            try:
                with engine.begin() as _c:
                    _r = _c.execute(text("""
                        UPDATE etl_didb_studies s
                        SET study_modality = sub.modality
                        FROM (
                            SELECT study_db_uid,
                                   MODE() WITHIN GROUP (ORDER BY modality) AS modality
                            FROM etl_didb_serieses
                            WHERE modality IS NOT NULL AND TRIM(modality) != ''
                            GROUP BY study_db_uid
                        ) sub
                        WHERE s.study_db_uid = sub.study_db_uid
                          AND (s.study_modality IS NULL
                               OR s.study_modality != sub.modality)
                    """))
                logger.info(f"✅ Phase 2b done — {_r.rowcount:,} studies updated with study_modality")
            except Exception as _e:
                _phase_failures.append("2b (Modality backfill)")
                logger.warning(f"Phase 2b (study_modality backfill) skipped: {_e}")

        # ── PHASE 2c: Purge CARD-family studies from the shared SJH gateway AEs ────
        # Unlike the dedicated Cardiology/Vascular-Lab AEs (excluded at Phase 1 extract
        # — see etl_didb_studies.py's _EXCLUDED_AE_SQL), SJHCSAPWFMFIR and LAUMCWFM2FIR
        # also carry ~182,700 legitimate non-Cardiology studies (RF/CT/SR/MR/DX/MG/XA/
        # US/PR/etc.), so they can't be excluded by AE alone — this has to wait until
        # Phase 2b resolves study_modality, then delete only the CARD-family-tagged
        # subset. Runs every cycle (idempotent) so new CARD-family rows never surface.
        # Deletes cascade to etl_didb_serieses/etl_didb_raw_images/etl_image_locations
        # via their existing ON DELETE CASCADE FKs. Migration 0111 did the one-time
        # cleanup of rows already loaded before this phase existed.
        if _confirm_phase('2c'):
            logger.info("📋 Phase 2c: Purging CARD-family studies from SJH gateway AEs")
            try:
                with engine.begin() as _c:
                    # std_pps.study_db_uid (migration 0065) has an FK with no ON DELETE
                    # clause -- an unrelated later phase (14, RIS PPS) can enrich a row
                    # between cycles before this phase catches it, so guard every run,
                    # not just the one-time migration 0111 cleanup this mirrors.
                    # GATEWAY_STUDY_SQL: through a gateway, also once its storing_ae is the
                    # scanner (migration 0164).
                    _card = f"""{GATEWAY_STUDY_SQL}
                              AND UPPER(TRIM(study_modality)) IN ('CARD', 'SJH_CARD', 'CARDUS', 'SJHCARD')"""
                    _c.execute(text(f"""
                        UPDATE std_pps SET study_db_uid = NULL
                        WHERE study_db_uid IN (SELECT study_db_uid FROM etl_didb_studies WHERE {_card})
                    """))
                    _r = _c.execute(text(f"DELETE FROM etl_didb_studies WHERE {_card}"))
                    logger.info(f"✅ Phase 2c done — {_r.rowcount:,} CARD-family studies purged")
                if active_ids:
                    with engine.connect() as _c:
                        surviving = _c.execute(
                            text("SELECT study_db_uid FROM etl_didb_studies WHERE study_db_uid = ANY(:ids)"),
                            {"ids": active_ids}
                        ).scalars().all()
                    active_ids = surviving
            except Exception as _e:
                _phase_failures.append("2c (SJH gateway CARD purge)")
                logger.warning(f"Phase 2c (SJH gateway CARD purge) skipped: {_e}")

        # ── PHASE 3: Raw Images ───────────────────────────────────────────
        if _confirm_phase(3):
            active_ids = _ensure_active_ids(engine, active_ids)
            if not active_ids:
                logger.warning("Phase 3 skipped — no studies loaded yet (run Phase 1 first).")
            else:
                logger.info("📋 Phase 3: Raw Images")
                try:
                    run_raw_images_etl(engine, src, 'etl_didb_raw_images', database_module.chunked_upsert, active_ids)
                    logger.info("✅ Phase 3 done")
                except Exception as _e:
                    _phase_failures.append("3 (Raw Images)")
                    logger.error(f"🛑 Phase 3 (Raw Images) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 4: Image Locations (FK depends on raw images) ────────────
        if _confirm_phase(4):
            active_ids = _ensure_active_ids(engine, active_ids)
            if not active_ids:
                logger.warning("Phase 4 skipped — no studies loaded yet (run Phase 1 first).")
            else:
                logger.info("📋 Phase 4: Image Locations")
                try:
                    run_images_etl(engine, src, 'etl_image_locations', database_module.chunked_upsert, active_ids)
                    logger.info("✅ Phase 4 done")
                except Exception as _e:
                    _phase_failures.append("4 (Image Locations)")
                    logger.error(f"🛑 Phase 4 (Image Locations) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 5: Patients ─────────────────────────────────────────────
        if _confirm_phase(5):
            logger.info("📋 Phase 5: Patients")
            try:
                ora_conn = database_module.OracleConnector.get_connection(sysdba=False)
                run_patients_etl(ora_conn, engine, logger)
                ora_conn.close()
                logger.info("✅ Phase 5 done")
            except Exception as _e:
                _phase_failures.append("5 (Patients)")
                logger.error(f"🛑 Phase 5 (Patients) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 6: Orders (RIS SITE_WORKLIST ⋈ ORDERS ⋈ SPS_CODE — LAUMC) ─
        # Sourced from the RIS, not PACS MDB_ORDERS — see ETL_JOBS/etl_orders.py.
        # Skipped cleanly (same guard as Phase 9) if no RIS source is configured, so it
        # never silently falls back to querying the PACS connection instead.
        if _confirm_phase(6):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 6 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 6: Orders (RIS)")
                try:
                    run_orders_etl(engine, ris_src, 'etl_orders', database_module.chunked_upsert, go_live)
                    filled = fill_order_header(engine, ris_src, go_live)
                    booked = refresh_booked_rooms(engine, ris_src)     # item 1, migration 0172
                    prio = fill_order_priority(engine, ris_src, go_live)  # the ER rule, migration 0201
                    logger.info(f"✅ Phase 6 done — booked room changed on {booked:,} rows"
                                f"{f'; HIS order number and booking time filled on {filled:,} older rows' if filled else ''}"
                                f"{f'; order priority filled on {prio:,} older rows' if prio else ''}")
                except Exception as _e:
                    _phase_failures.append("6 (Orders)")
                    logger.error(f"🛑 Phase 6 (Orders) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 7: Storage Summary (all tables must be populated first) ─
        if _confirm_phase(7):
            logger.info("📋 Phase 7: Storage Summary Rollup")
            try:
                refresh_storage_summary()
                logger.info("✅ Phase 7 done")
            except Exception as _e:
                _phase_failures.append("7 (Storage Summary)")
                logger.error(f"🛑 Phase 7 (Storage Summary) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 8: Auto-sync lookup tables (PACS-derived) ──────────────
        if _confirm_phase(8):
            if _lookup_from_pacs():
                logger.info("📋 Phase 8: Syncing AE mappings & procedure codes")
                try:
                    _sync_lookup_tables(engine)
                    logger.info("✅ Phase 8 done")
                except Exception as _e:
                    _phase_failures.append("8 (Lookup tables)")
                    logger.error(f"🛑 Phase 8 (Lookup tables) failed — continuing to next phase: {_e}", exc_info=True)
            else:
                logger.info(
                    "⏭  Phase 8 skipped — RAYD_ETL_LOOKUP_FROM_PACS is off. "
                    "Modalities come from the RIS MODALITY table (loaded into aetitle_modality_map) "
                    "and procedures from SPS_CODE (into procedure_duration_map), or manual import — "
                    "NOT auto-filled from PACS."
                )

        # ── PHASE 9: RIS Reports → hl7_oru_reports (LAUMC dual-source) ────
        # Pulls plain-text reports from the RIS REPORT table into hl7_oru_reports
        # (the live HL7 ORU listener fills the same rows in real time). Only runs
        # when a distinct RIS Oracle source is configured in db_params, otherwise
        # get_connection() would fall back to the PACS source and query the wrong DB.
        if _confirm_phase(9):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 9 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 9: RIS Reports → hl7_oru_reports")
                try:
                    # Its own loader since 2026-11-07: from 2026-09-19 this called Phase 19's
                    # run_ris_reports_etl with this phase's arguments and failed every night.
                    run_ris_oru_reports_etl(engine, ris_src, go_live)
                    logger.info("✅ Phase 9 done")
                except Exception as _e:
                    _phase_failures.append("9 (RIS Reports)")
                    logger.error(f"🛑 Phase 9 (RIS Reports) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 10: RIS Catalog (Modality + Procedure codes) ─────────────
        # RIS MODALITY -> aetitle_modality_map, RIS SPS_CODE -> procedure_duration_map.
        # Same RIS source / same "skip cleanly if not configured" guard as Phases 6/9.
        if _confirm_phase(10):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 10 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 10: RIS Catalog (Modality + Procedure codes + Modality Schedule + Ordering Orgs)")
                try:
                    run_ris_modality_etl(engine, ris_src)
                    run_ris_procedures_etl(engine, ris_src)
                    # Must run after run_ris_procedures_etl — updates the rows it just
                    # created, matched on the ris_sps_code_key back-reference it sets.
                    run_ris_procedure_rvu_etl(engine, ris_src)
                    # Must run after the calls above — joins through the ris_modality_key /
                    # ris_sps_code_key back-references they just populated.
                    run_ris_modality_schedule_etl(engine, ris_src)
                    # Must run after run_ris_modality_schedule_etl — reuses the stage table
                    # it just populated (now carrying schedule_template_key too).
                    run_ris_schedule_template_etl(engine, ris_src)
                    run_ris_ordering_org_etl(engine, ris_src)
                    logger.info("✅ Phase 10 done")
                except Exception as _e:
                    _phase_failures.append("10 (RIS Catalog)")
                    logger.error(f"🛑 Phase 10 (RIS Catalog) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 11: RIS Visits → std_visits ──────────────────────────────
        if _confirm_phase(11):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 11 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 11: RIS Visits → std_visits")
                try:
                    run_ris_visits_etl(engine, ris_src, go_live)
                    logger.info("✅ Phase 11 done")
                except Exception as _e:
                    _phase_failures.append("11 (RIS Visits)")
                    logger.error(f"🛑 Phase 11 (RIS Visits) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 12: RIS Patients → std_patients_ris / std_patient_ids ─────
        # No patient names (operator instruction). Also runs the age_at_study
        # enrichment against etl_didb_studies as its final step — safe/idempotent
        # regardless of whether Phase 6 (Orders) has run yet this pass.
        if _confirm_phase(12):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 12 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 12: RIS Patients → std_patients_ris / std_patient_ids")
                try:
                    run_ris_patients_etl(engine, ris_src)
                    logger.info("✅ Phase 12 done")
                except Exception as _e:
                    _phase_failures.append("12 (RIS Patients)")
                    logger.error(f"🛑 Phase 12 (RIS Patients) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 13: RIS Resources → std_resources_ris ─────────────────────
        # Staff/physician identity WITH names (unlike Patients — see module docstring).
        # Also resolves reading/signing_physician_id on etl_didb_studies to a real
        # resource_id_key as its final step — idempotent, order-independent.
        if _confirm_phase(13):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 13 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 13: RIS Resources → std_resources_ris")
                try:
                    run_ris_resources_etl(engine, ris_src)
                    logger.info("✅ Phase 13 done")
                except Exception as _e:
                    _phase_failures.append("13 (RIS Resources)")
                    logger.error(f"🛑 Phase 13 (RIS Resources) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 14: RIS PPS — the "treasure table" ────────────────────────
        # Lookups first (status/priority/dictation), then std_pps (needs SPS_CODE/
        # MODALITY joins), then the STUDY_INSTANCE_UID<->PACS enrichment test, then
        # std_site_pps_ext last (FK-guarded against std_pps just loaded).
        if _confirm_phase(14):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 14 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 14: RIS PPS")
                # Each step isolated — a single sub-step failing (e.g. RIS_DICTATION_ETL's
                # bytes/__str__ bug, 2026-07-26) previously aborted the whole phase via one
                # shared try/except, silently leaving std_pps/std_site_pps_ext empty even
                # though nothing was actually wrong with them.
                _phase14_substeps = [
                    ("status",      lambda: run_ris_status_etl(engine, ris_src)),
                    ("priority",    lambda: run_ris_procedure_priority_etl(engine, ris_src)),
                    ("dictation",   lambda: run_ris_dictation_etl(engine, ris_src)),
                    ("pps",         lambda: run_ris_pps_etl(engine, ris_src, go_live)),
                    ("enrichment",  lambda: run_pps_study_enrichment(engine)),
                    ("site_pps",    lambda: run_ris_site_pps_etl(engine, ris_src)),
                ]
                _phase14_failed = []
                for _name, _fn in _phase14_substeps:
                    try:
                        _fn()
                    except Exception as _e:
                        _phase14_failed.append(_name)
                        logger.error(f"🛑 Phase 14 sub-step '{_name}' failed — continuing to next sub-step: {_e}", exc_info=True)
                if _phase14_failed:
                    _phase_failures.append(f"14 (RIS PPS: {', '.join(_phase14_failed)})")
                    logger.warning(f"⚠️  Phase 14 finished with sub-step failures: {', '.join(_phase14_failed)}")
                else:
                    logger.info("✅ Phase 14 done")

        # ── PHASE 15: RIS Modality Availability ─────────────────────────────
        # NOT editable from RAYD (no admin route built for either table).
        if _confirm_phase(15):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 15 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 15: RIS Modality Availability")
                try:
                    run_ris_schedule_schemes_etl(engine, ris_src)
                    run_ris_availability_indicators_etl(engine, ris_src)
                    run_ris_modality_exceptions_etl(engine, ris_src)
                    run_ris_schedule_template_items_etl(engine, ris_src)
                    logger.info("✅ Phase 15 done")
                except Exception as _e:
                    _phase_failures.append("15 (RIS Modality Availability)")
                    logger.error(f"🛑 Phase 15 (RIS Modality Availability) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 16: PACS User Groups (MEDILINK security groups — reading
        #     permission groups like "radiologists"/"residents"; PACS-side, same
        #     Oracle connection as Phase 1, no RIS source needed) ──────────────
        if _confirm_phase(16):
            logger.info("📋 Phase 16: PACS User Groups")
            try:
                run_pacs_user_groups_etl(engine, src)
                logger.info("✅ Phase 16 done")
            except Exception as _e:
                _phase_failures.append("16 (PACS User Groups)")
                logger.error(f"🛑 Phase 16 (PACS User Groups) failed — continuing to next phase: {_e}", exc_info=True)

        # ── PHASE 17: RIS Worklist Status Events — arrivals (status_key=60) +
        #     exam_done (status_key=100) + scheduled (status_key=40), all off
        #     WORKLIST_STATUS_HISTORY ⋈ SITE_WORKLIST, plus a 4th sub-step, person_
        #     reference, off the unrelated PPS_PERSON_REFERENCE table (PPS_KEY join,
        #     no status_key involved) — the working replacement for std_pps's dead
        #     primary_tech_person_key (confirmed 100% NULL, migration 0097); role-
        #     filtered at query time (std_resources_ris.role_code = 'TEC'), not by
        #     person_reference_type_key. Sub-steps isolated same as Phase 14: one
        #     job failing must not silently leave the others' tables unrefreshed ──
        if _confirm_phase(17):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 17 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 17: RIS Worklist Status Events")
                _phase17_substeps = [
                    ("arrivals",  lambda: run_ris_worklist_arrivals_etl(engine, ris_src)),
                    ("exam_done", lambda: run_ris_worklist_exam_done_etl(engine, ris_src)),
                    ("scheduled", lambda: run_ris_worklist_scheduled_etl(engine, ris_src)),
                    ("cancellations", lambda: run_ris_worklist_cancellations_etl(engine, ris_src)),
                    ("person_reference", lambda: run_ris_pps_person_reference_etl(engine, ris_src)),
                ]
                _phase17_failed = []
                for _name, _fn in _phase17_substeps:
                    try:
                        _fn()
                    except Exception as _e:
                        _phase17_failed.append(_name)
                        logger.error(f"🛑 Phase 17 sub-step '{_name}' failed — continuing to next sub-step: {_e}", exc_info=True)
                if _phase17_failed:
                    _phase_failures.append(f"17 (RIS Worklist Status Events: {', '.join(_phase17_failed)})")
                    logger.warning(f"⚠️  Phase 17 finished with sub-step failures: {', '.join(_phase17_failed)}")
                else:
                    logger.info("✅ Phase 17 done")

        # ── PHASE 18: RIS Device Schedule Resolution ────────────────────────
        # SCHEDULE_TEMPLATE_VERSION -> std_schedule_template_versions, then resolve
        # std_schedule_template_items.aetitle via the version->template->device chain.
        # Second sub-step is pure Postgres (no Oracle) but still gated on a RIS source
        # being configured, since the whole feature is meaningless without it.
        if _confirm_phase(18):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 18 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 18: RIS Device Schedule Resolution")
                _phase18_substeps = [
                    ("versions",      lambda: run_ris_schedule_template_version_etl(engine, ris_src)),
                    ("device_link",   lambda: run_schedule_template_device_link(engine)),
                    ("availability",  lambda: run_device_weekly_availability_etl(engine)),
                    # Same sweep as 'availability', keeping the resolved slots instead of
                    # summing them — feeds Report 25's in-hours / after-hours split.
                    # Listed separately so a failure here cannot take down the utilization
                    # denominator the capacity ladder depends on.
                    ("windows",       lambda: run_device_weekly_windows_etl(engine)),
                ]
                _phase18_failed = []
                for _name, _fn in _phase18_substeps:
                    try:
                        _fn()
                    except Exception as _e:
                        _phase18_failed.append(_name)
                        logger.error(f"🛑 Phase 18 sub-step '{_name}' failed — continuing to next sub-step: {_e}", exc_info=True)
                if _phase18_failed:
                    _phase_failures.append(f"18 (RIS Device Schedule Resolution: {', '.join(_phase18_failed)})")
                    logger.warning(f"⚠️  Phase 18 finished with sub-step failures: {', '.join(_phase18_failed)}")
                else:
                    logger.info("✅ Phase 18 done")

        # ── PHASE 19: RIS Reports (report-chain timestamps -> std_reports) ────────
        # The only source anywhere for "Signed 1" and "Approved" times. PACS
        # REP_FINAL_* is 100% empty at RH, SITE_WORKLIST.APPROVED_DATE is NULL on every
        # approved exam, and worklist_status_history was never populated — see
        # migration 0119's header for the full search. Feeds Report 36's KPI Detailed
        # Reading; nothing else depends on it yet, so a failure here is isolated and
        # costs only that one report section.
        if _confirm_phase(19):
            with engine.connect() as _c:
                _ris_ok = _c.execute(
                    text("SELECT 1 FROM db_params WHERE name = :n"), {"n": ris_src}
                ).fetchone()
            if not _ris_ok:
                logger.info(
                    f"⏭  Phase 19 skipped — no RIS source configured. Add a db_params entry "
                    f"named '{ris_src}' (or set RAYD_RIS_SOURCE) pointing at the RIS Oracle."
                )
            else:
                logger.info("📋 Phase 19: RIS Reports → std_reports")
                try:
                    run_ris_reports_etl(engine, ris_src, go_live)
                    logger.info("✅ Phase 19 done")
                except Exception as _e:
                    _phase_failures.append("19 (RIS Reports)")
                    logger.error(f"🛑 Phase 19 (RIS Reports) failed — continuing: {_e}", exc_info=True)

        # ── PHASE 20: Exam Fact (PACS -> fact_exam) ──────────────────────────────
        # The single counting definition (migration 0125): one row per PACS study with
        # linked partners, cleaned modality and a `reason` for everything not counted.
        # Reads PACS directly rather than etl_didb_studies, whose extract filters would
        # drop linked partners. Nothing existing reads fact_exam yet, so a failure here
        # is isolated.
        if _confirm_phase(20):
            logger.info("📋 Phase 20: Exam Fact → fact_exam")
            try:
                f_total, f_derived = run_fact_exam_etl(engine, src, go_live)
                logger.info(f"✅ Phase 20 done — {f_total:,} studies upserted, {f_derived:,} re-derived")
            except Exception as _e:
                _phase_failures.append("20 (Exam Fact)")
                logger.error(f"🛑 Phase 20 (Exam Fact) failed — continuing: {_e}", exc_info=True)

        # ── Study sites, outside any phase: a phase that a RAYD_ETL_PHASES list omits never
        # runs, and a device moved on the Mapping screen should take effect the same night.
        _resolve_study_sites(engine, _phase_failures)

        # ── RIS steps to PACS studies, once more now that Phase 17's worklist rows are in: the
        # accession fallback needs them, and the site route below moves a step with its study.
        try:
            run_pps_study_enrichment(engine)
        except Exception as _e:
            _phase_failures.append("RIS step links")
            logger.error(f"🛑 RIS step links not refreshed — continuing: {_e}", exc_info=True)

        # ── Each site's rows into its own database (item 13b, option A): the run read both
        # hospitals into this database; SJH's rows now go to SJH's, after every phase and
        # the site resolution, so a study's series, RIS rows and ORU go with it.
        _route_sites(engine, _phase_failures)

        # ── Staff who left (item 9): rebuilt from tonight's RIS staff and PACS accounts, in
        # every database, outside any phase like the two steps above.
        _refresh_staff_status(engine, _phase_failures)

        # ── Mark overall sync SUCCESS (or PARTIAL if any phase failed but the
        # run still made it to the end — each phase is now isolated by its own
        # try/except above, so one bad phase no longer aborts the rest, but that
        # must not get silently reported as a clean SUCCESS) ──────────────
        if _phase_failures:
            logger.warning(f"⚠️  4TB Sync finished with phase failures: {', '.join(_phase_failures)}")
            # Each update names this run's own row. Matching every RUNNING 4TB_SYNC row also
            # closed other runs: a manual reload on 2026-11-06 marked that morning's dead
            # nightly run SUCCESS after 362 minutes, which hid that it had been killed.
            with engine.begin() as conn:
                conn.execute(
                    text("UPDATE etl_job_log SET status='PARTIAL', end_time=now(), "
                         "error_message=:msg WHERE id = :id"),
                    {"msg": f"Phases failed: {', '.join(_phase_failures)}", "id": sync_id}
                )
        else:
            with engine.begin() as conn:
                conn.execute(text(
                    "UPDATE etl_job_log SET status='SUCCESS', end_time=now() WHERE id = :id"
                ), {"id": sync_id})
            logger.info("✅ 4TB Sync Complete.")

    except KeyboardInterrupt:
        # Operator answered 'q' (or pressed Ctrl-C) while pacing phases. This is a
        # deliberate stop, not a failure — record it as such so the ETL history is honest.
        logger.warning("⏹  ETL stopped by operator — phases already completed are kept.")
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE etl_job_log SET status='STOPPED', end_time=now(), "
                     "error_message='Stopped by operator during phase pacing' "
                     "WHERE id = :id"), {"id": sync_id}
            )
        return

    except Exception as e:
        logger.error(f"🛑 Migration Error: {e}", exc_info=True)
        # This run's row only: matching every RUNNING row also failed jobs outside the ETL.
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE etl_job_log SET status='FAILED', end_time=now(), error_message=:msg "
                     "WHERE id = :id"),
                {"msg": str(e), "id": sync_id}
            )
        raise

    finally:
        try:
            lock_conn.execute(text("SELECT pg_advisory_unlock(:id)"), {"id": _ETL_SYNC_LOCK_ID})
        except Exception:
            logger.warning("Could not release ETL sync advisory lock (connection likely already gone).")
        finally:
            lock_conn.close()
        gc.collect()


def run_sync_in_child(app_root):
    """
    The nightly sync in its own process: `python app.py -m`, the same path as a manual run,
    which starts no scheduler and no HL7 listener. Inside the web worker it lived under
    gunicorn's 300-second heartbeat, so any step that kept the worker busy longer got the
    whole run killed (2026-11-06 and 2026-11-07, "WORKER TIMEOUT"), and it shared the
    worker's memory with every page. Waiting on the child keeps the worker responsive.

    A child still running after SYNC_TIMEOUT is killed: a query that never returns (no
    Oracle call has a time limit) would otherwise hold the scheduler's only slot, and every
    later night would be skipped. The next run closes its rows (_CLOSE_DEAD_RUNS_SQL).

    Returns the child's exit code, SYNC_TIMED_OUT if it was killed, or None if it could not
    be started, so that the caller can run the sync in-process as before rather than not
    at all.
    """
    import subprocess
    script = os.path.join(app_root, 'app.py')
    try:
        return subprocess.run([sys.executable, script, '-m'], cwd=app_root,
                              timeout=SYNC_TIMEOUT.total_seconds()).returncode
    except subprocess.TimeoutExpired:
        logger.error(f"🛑 The ETL was still running after {SYNC_TIMEOUT} and was stopped.")
        return SYNC_TIMED_OUT
    except OSError as exc:
        logger.error(f"🛑 Could not start the ETL in its own process ({exc}).")
        return None


SYNC_TIMEOUT = timedelta(hours=20)      # far longer than any night, short of the next 05:00
SYNC_TIMED_OUT = 124                    # the exit code `timeout` uses


_CLOSE_DEAD_RUNS_SQL = """
    UPDATE etl_job_log
       SET status = 'FAILED',
           error_message = COALESCE(error_message,
               'Interrupted: the ETL process stopped before this finished (found by the next run)')
     WHERE status = 'RUNNING' AND start_time < now() - interval '12 hours'
"""


def _sync_lookup_tables(engine):
    """Auto-populate aetitle_modality_map and procedure_duration_map from ETL data.
    Uses ON CONFLICT DO NOTHING — never overwrites manually configured values."""
    with engine.begin() as conn:

        # Enable trigram extension for fuzzy matching
        conn.execute(text("CREATE EXTENSION IF NOT EXISTS pg_trgm"))

        # 1. AE → Modality: pick the most frequent modality per AE from series data
        r = conn.execute(text("""
            INSERT INTO aetitle_modality_map (aetitle, modality, daily_capacity_minutes)
            SELECT storing_ae, modality, 480
            FROM (
                SELECT
                    s.storing_ae,
                    ser.modality,
                    ROW_NUMBER() OVER (
                        PARTITION BY s.storing_ae
                        ORDER BY COUNT(*) DESC
                    ) AS rn
                FROM etl_didb_studies s
                JOIN etl_didb_serieses ser ON ser.study_db_uid = s.study_db_uid
                WHERE s.storing_ae IS NOT NULL
                  AND TRIM(s.storing_ae) != ''
                  AND ser.modality IS NOT NULL
                  AND TRIM(ser.modality) != ''
                  AND ser.modality != 'SR'
                GROUP BY s.storing_ae, ser.modality
            ) ranked
            WHERE rn = 1
            ON CONFLICT (aetitle) DO NOTHING
        """))
        logger.info(f"Phase 8 — Step 1 (AE→Modality): {r.rowcount} new AEs inserted")

        # 2. Default weekly schedule for any new AEs (uses daily_capacity_minutes from map)
        r = conn.execute(text("""
            INSERT INTO device_weekly_schedule (aetitle, day_of_week, std_opening_minutes)
            SELECT m.aetitle, d.day_of_week, COALESCE(m.daily_capacity_minutes, 480)
            FROM aetitle_modality_map m
            CROSS JOIN generate_series(0, 6) AS d(day_of_week)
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
                JOIN aetitle_modality_map am ON UPPER(TRIM(am.aetitle)) = UPPER(TRIM(s.storing_ae))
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
        # `source` distinguishes this PACS-history writer from LAUMC's RIS-schedule writer
        # (ETL_JOBS/etl_ris_modality_schedule.py) so a refresh from one never wipes the
        # other's rows — only one of the two runs at a given site in practice, but stay safe.
        conn.execute(text("""
            ALTER TABLE procedure_modality_conflicts
                ADD COLUMN IF NOT EXISTS source VARCHAR(30) NOT NULL DEFAULT 'pacs_history'
        """))
        conn.execute(text("DELETE FROM procedure_modality_conflicts WHERE source = 'pacs_history'"))
        r = conn.execute(text("""
            INSERT INTO procedure_modality_conflicts (procedure_code, modalities, sample_count, source)
            SELECT
                TRIM(s.procedure_code),
                STRING_AGG(DISTINCT UPPER(TRIM(s.study_modality)), ', ' ORDER BY UPPER(TRIM(s.study_modality))),
                COUNT(*),
                'pacs_history'
            FROM etl_didb_studies s
            WHERE s.procedure_code IS NOT NULL
              AND TRIM(s.procedure_code) != ''
              AND s.study_modality IS NOT NULL
              AND TRIM(s.study_modality) != ''
              AND s.study_modality != 'SR'
            GROUP BY TRIM(s.procedure_code)
            HAVING COUNT(DISTINCT UPPER(TRIM(s.study_modality))) > 1
            ON CONFLICT (procedure_code) DO UPDATE SET
                modalities   = EXCLUDED.modalities,
                sample_count = EXCLUDED.sample_count,
                source       = EXCLUDED.source,
                detected_at  = NOW()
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
