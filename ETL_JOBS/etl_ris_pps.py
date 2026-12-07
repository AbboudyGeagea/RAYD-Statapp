"""
ETL_JOBS/etl_ris_pps.py — RIS PPS (Performed Procedure Step) -> std_pps (LAUMC), plus
the STUDY_INSTANCE_UID <-> PACS enrichment test.

See migration 0065 for the target table and full design notes. Key points:

*** TECHNURSE_NOTES / DEMONSTRATION_NOTES ARE NEVER FETCHED *** — excluded from the
Oracle SELECT entirely, per operator instruction ("we're not going there yet"), same
category as the patient-names exclusion.

procedure_code/procedure_name resolved via a live SPS_CODE join (matches
procedure_duration_map.procedure_code — same pattern as etl_orders.py).
performing_ae_title resolved via a live MODALITY join — PPS.MODALITY_KEY is the DEVICE
key (MODALITY.MODALITY_KEY), not a modality-type key, so this is more precise than the
modality-type-level resolution used elsewhere; matches aetitle_modality_map.aetitle.

Watermark: MAX(pps_key) already loaded (fixed 2026-07-30 — see run_ris_pps_etl), plus
the go-live cutoff for the initial fresh load only. A step changes after the night it is first
copied: its report is attached when the radiologist reports, its status and end time move. So
every night also re-reads the steps that STARTED in the last REREAD_DAYS days and updates the
rows already here (2026-12-07, item 2B: with the key watermark alone, 154 of November's 530
CTHD steps had no report in RAYD, the RIS had one). Update only, never insert: a step the site
route has moved to its hospital's database stays there. Once, the re-read reaches back to
CATCHUP_FROM, the steps copied once since the watermark began (setting RIS_PPS_CATCHUP_KEY
records it). The same update goes to each hospital's own database, where the site route
moved its steps (utils/site_db.site_engines).

The enrichment pass (run_pps_study_enrichment) is the actual empirical test of whether
PPS.STUDY_INSTANCE_UID is the clean RIS<->PACS join docs/LAUMC_NEXT_SESSION.md's blocked
item #4 was after — a real DICOM UID match, not an inferred accession/linked_id one. The
match-rate it reports (rows resolved vs total std_pps rows with a study_instance_uid) is
the actual answer, not a guess. A device that writes its own study UID instead of the
worklist's never matches (SJH's CT, found 2026-11-17), so a step left unlinked is then linked
through its order's accession when that names exactly one PACS study (_ENRICH_BY_ACCESSION_SQL).
"""
import os
import logging
from datetime import date, datetime, timedelta
from sqlalchemy import text
from db import OracleConnector
try:
    from ETL_JOBS.etl_didb_studies import CARDIOLOGY_AES
except ImportError:                     # etl_runner.py puts ETL_JOBS itself on the path
    from etl_didb_studies import CARDIOLOGY_AES

_PPS_TABLE      = os.getenv("RAYD_RIS_PPS_TABLE", "PPS")
_SPS_CODE_TABLE = os.getenv("RAYD_RIS_SPS_CODE_TABLE", "SPS_CODE")
_MODALITY_TABLE = os.getenv("RAYD_RIS_MODALITY_TABLE", "MODALITY")
_FETCH_BATCH = 1000
REREAD_DAYS = 30                      # steps started this many days ago or later are re-read
CATCHUP_FROM = date(2026, 7, 1)       # once: the key watermark began on 2026-07-30
RIS_PPS_CATCHUP_KEY = 'ris_pps_catchup_done'

_SAFE_DATE_MIN = datetime(1900, 1, 1)
_SAFE_DATE_MAX = datetime(9999, 12, 31)


def _safe_date(val):
    if val is None:
        return None
    try:
        dt = val if isinstance(val, datetime) else datetime.strptime(str(val), '%Y-%m-%d %H:%M:%S')
        if dt.year == 0 or not (_SAFE_DATE_MIN <= dt <= _SAFE_DATE_MAX):
            return None
        return dt
    except Exception:
        return None


def _safe_str(val, max_len=None):
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return None
    return s[:max_len] if max_len else s


def _safe_num(val):
    if val is None:
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


_UPSERT_PPS_SQL = text("""
    INSERT INTO std_pps (
        pps_key, patient_person_key, performed_procedure_step_id, pps_instance_uid,
        study_instance_uid, pps_code_key, procedure_code, procedure_name, description,
        start_datetime, end_datetime, discontinued_reason, modality_key,
        performing_ae_title, patient_folder_key, report_key, dictation_key, status_key,
        priority_key, status_reason_key, created_by_person_key, created_date,
        worklist_flagset, linked_id, birads_key, created_by_mpps, considered_for_review,
        followup_override, radiation_dose, radiation_dose_units, inv_auto_populate_flag,
        external_reporting_action, cr_message_key, primary_tech_person_key,
        protocol_key, protocol_status_key, last_update
    ) VALUES (
        :pps_key, :patient_person_key, :performed_procedure_step_id, :pps_instance_uid,
        :study_instance_uid, :pps_code_key, :procedure_code, :procedure_name, :description,
        :start_datetime, :end_datetime, :discontinued_reason, :modality_key,
        :performing_ae_title, :patient_folder_key, :report_key, :dictation_key, :status_key,
        :priority_key, :status_reason_key, :created_by_person_key, :created_date,
        :worklist_flagset, :linked_id, :birads_key, :created_by_mpps, :considered_for_review,
        :followup_override, :radiation_dose, :radiation_dose_units, :inv_auto_populate_flag,
        :external_reporting_action, :cr_message_key, :primary_tech_person_key,
        :protocol_key, :protocol_status_key, :last_update
    )
    ON CONFLICT (pps_key) DO UPDATE SET
        patient_person_key = EXCLUDED.patient_person_key,
        performed_procedure_step_id = EXCLUDED.performed_procedure_step_id,
        pps_instance_uid = EXCLUDED.pps_instance_uid,
        study_instance_uid = EXCLUDED.study_instance_uid,
        pps_code_key = EXCLUDED.pps_code_key, procedure_code = EXCLUDED.procedure_code,
        procedure_name = EXCLUDED.procedure_name, description = EXCLUDED.description,
        start_datetime = EXCLUDED.start_datetime, end_datetime = EXCLUDED.end_datetime,
        discontinued_reason = EXCLUDED.discontinued_reason, modality_key = EXCLUDED.modality_key,
        performing_ae_title = EXCLUDED.performing_ae_title,
        patient_folder_key = EXCLUDED.patient_folder_key, report_key = EXCLUDED.report_key,
        dictation_key = EXCLUDED.dictation_key, status_key = EXCLUDED.status_key,
        priority_key = EXCLUDED.priority_key, status_reason_key = EXCLUDED.status_reason_key,
        created_by_person_key = EXCLUDED.created_by_person_key, created_date = EXCLUDED.created_date,
        worklist_flagset = EXCLUDED.worklist_flagset, linked_id = EXCLUDED.linked_id,
        birads_key = EXCLUDED.birads_key, created_by_mpps = EXCLUDED.created_by_mpps,
        considered_for_review = EXCLUDED.considered_for_review,
        followup_override = EXCLUDED.followup_override, radiation_dose = EXCLUDED.radiation_dose,
        radiation_dose_units = EXCLUDED.radiation_dose_units,
        inv_auto_populate_flag = EXCLUDED.inv_auto_populate_flag,
        external_reporting_action = EXCLUDED.external_reporting_action,
        cr_message_key = EXCLUDED.cr_message_key,
        primary_tech_person_key = EXCLUDED.primary_tech_person_key,
        protocol_key = EXCLUDED.protocol_key, protocol_status_key = EXCLUDED.protocol_status_key,
        last_update = EXCLUDED.last_update
""")

_PPS_COLUMNS = (
    'patient_person_key', 'performed_procedure_step_id', 'pps_instance_uid', 'study_instance_uid',
    'pps_code_key', 'procedure_code', 'procedure_name', 'description', 'start_datetime',
    'end_datetime', 'discontinued_reason', 'modality_key', 'performing_ae_title',
    'patient_folder_key', 'report_key', 'dictation_key', 'status_key', 'priority_key',
    'status_reason_key', 'created_by_person_key', 'created_date', 'worklist_flagset', 'linked_id',
    'birads_key', 'created_by_mpps', 'considered_for_review', 'followup_override', 'radiation_dose',
    'radiation_dose_units', 'inv_auto_populate_flag', 'external_reporting_action', 'cr_message_key',
    'primary_tech_person_key', 'protocol_key', 'protocol_status_key', 'last_update')

# The nightly re-read: rows already here only (see module docstring); study_db_uid is left alone.
_UPDATE_PPS_SQL = text(
    "UPDATE std_pps SET " + ", ".join(f"{c} = :{c}" for c in _PPS_COLUMNS) + " WHERE pps_key = :pps_key")


def _update_site_databases(rows):
    """The re-read rows on each hospital's own database too: the steps the site route moved
    there are no longer here (update only, so a step that was never moved changes nothing)."""
    try:
        from utils.site_db import site_engines
        engines = site_engines()
    except Exception:
        return
    for site_id, engine in engines.items():
        try:
            with engine.begin() as conn:
                conn.execute(_UPDATE_PPS_SQL, rows)
        except Exception as e:                  # one site's database never stops the copy
            logging.warning(f"RIS PPS ETL: re-read not applied on site {site_id}'s database: {e}")


def reread_from(conn, today=None):
    """The first START_DATETIME day re-read tonight: REREAD_DAYS back, or CATCHUP_FROM once."""
    since = (today or date.today()) - timedelta(days=REREAD_DAYS)
    done = conn.execute(text("SELECT value FROM settings WHERE key = :k"),
                        {"k": RIS_PPS_CATCHUP_KEY}).scalar()
    return since if done else min(since, CATCHUP_FROM)


# The empirical join test — see module docstring.
_ENRICH_STUDY_UID_SQL = text("""
    UPDATE std_pps p
    SET study_db_uid = s.study_db_uid
    FROM etl_didb_studies s
    WHERE p.study_instance_uid = s.study_instance_uid
      AND p.study_db_uid IS NULL
      AND p.study_instance_uid IS NOT NULL
""")

# When the study UIDs differ: the step's order, by accession (2026-11-17). SJH's CT (RIS
# CM_CT_CMW_V1, a Canon) writes its own study UID (root 1.2.392.200036.9116) instead of the
# worklist's (1.2.840.113564...<accession>), so none of its 49,742 RIS steps ever linked, while
# 2,208 of its 2,219 PACS studies of 90 days are reached step -> worklist row -> order ->
# accession. Only a step still unlinked after the UID pass, and only when the accession names
# exactly one PACS study that is not a structured report: an accession shared by two studies
# is left alone rather than guessed.
_ENRICH_BY_ACCESSION_SQL = text("""
    UPDATE std_pps p
    SET study_db_uid = m.study_db_uid
    FROM (
        SELECT w.pps_key, MIN(s.study_db_uid) AS study_db_uid
        FROM (SELECT pps_key, site_worklist_key FROM std_worklist_arrivals
              UNION SELECT pps_key, site_worklist_key FROM std_worklist_exam_done
              UNION SELECT pps_key, site_worklist_key FROM std_worklist_scheduled) w
        JOIN etl_orders o ON o.order_dbid = w.site_worklist_key
        JOIN etl_didb_studies s ON s.accession_number = o.accession_number
        LEFT JOIN aetitle_modality_map am ON UPPER(TRIM(am.aetitle)) = UPPER(TRIM(s.storing_ae))
        WHERE w.pps_key IN (SELECT pps_key FROM std_pps WHERE study_db_uid IS NULL)
          AND NULLIF(BTRIM(o.accession_number), '') IS NOT NULL
          -- a gateway AE is mapped to 'PACS', so its studies keep their own modality here:
          -- otherwise the dose report next to every CT study would make each accession look shared
          AND COALESCE(NULLIF(am.modality, 'PACS'), s.study_modality, '') <> 'SR'
        GROUP BY w.pps_key
        HAVING COUNT(DISTINCT s.study_db_uid) = 1
    ) m
    WHERE p.pps_key = m.pps_key
      AND p.study_db_uid IS NULL
""")


def run_ris_pps_etl(pg_engine, oracle_source, go_live_date):
    job_name   = "RIS_PPS_ETL"
    start_time = datetime.now()
    total      = 0
    skipped    = 0
    cardiology = 0
    status     = "RUNNING"
    error_msg  = None
    log_id     = None

    try:
        with pg_engine.connect() as conn:
            res = conn.execute(
                text("INSERT INTO etl_job_log (job_name, status, start_time, records_processed) "
                     "VALUES (:n, :s, :t, 0) RETURNING id"),
                {"n": job_name, "s": status, "t": start_time}
            )
            log_id = res.fetchone()[0]
            conn.commit()
    except Exception as e:
        logging.error(f"RIS PPS ETL log error: {e}")

    gd_str = go_live_date.strftime('%Y-%m-%d') if hasattr(go_live_date, 'strftime') else str(go_live_date)

    # Incremental watermark (added 2026-07-30, operator instruction): MAX(pps_key)
    # already loaded. Without this, every run re-pulls the FULL history since
    # go-live every single time forever -- fine for a one-time backfill, not fine
    # as a permanent nightly cost once PPS actually has years of real data in it
    # (confirmed real data back to 2018-12-11). PPS_KEY is monotonic with load
    # order here (unlike REPORT_KEY on the RIS reports table, which gets a new
    # sequence on amendment — see etl_ris_reports.py), so a plain MAX() comparison
    # is reliable, no lookback window needed.
    try:
        with pg_engine.connect() as conn:
            watermark = conn.execute(text("SELECT MAX(pps_key) FROM std_pps")).fetchone()[0]
    except Exception as e:
        logging.warning(f"RIS PPS ETL: could not read watermark, falling back to full pull: {e}")
        watermark = None
    try:
        with pg_engine.connect() as conn:
            reread_day = reread_from(conn)
    except Exception as e:
        logging.warning(f"RIS PPS ETL: could not read {RIS_PPS_CATCHUP_KEY}, re-reading {REREAD_DAYS} days: {e}")
        reread_day = date.today() - timedelta(days=REREAD_DAYS)

    is_fresh_load = not watermark
    updated = 0

    # NOTE: TECHNURSE_NOTES / DEMONSTRATION_NOTES are deliberately NOT in this SELECT.
    #
    # Cutoff column fixed 2026-07-29: originally filtered on CREATED_DATE, which is
    # NULL on every real PPS row checked (operator sample query, ORDER BY CREATED_DATE
    # DESC returned only NULLs — Oracle sorts NULLs first in DESC by default, so an
    # all-NULL top-10 means most/all rows are NULL there). `p.CREATED_DATE >= :cutoff`
    # against a NULL column matches nothing, ever -- this job had run to completion
    # every night since it was written and loaded exactly 0 rows every single time,
    # each run finishing in under 100ms (too fast to be scanning real data). START_
    # DATETIME is fully populated on every sample row and is also the more correct
    # column for a go-live cutoff anyway (when the procedure happened, not when the
    # row was written).
    query = f"""
        SELECT
            p.PPS_KEY, p.PATIENT_PERSON_KEY, p.PERFORMED_PROCEDURE_STEP_ID,
            p.PPS_INSTANCE_UID, p.STUDY_INSTANCE_UID, p.PPS_CODE_KEY,
            sc.CODE, sc.DESCRIPTION,
            p.DESCRIPTION, p.START_DATETIME, p.END_DATETIME, p.DISCONTINUED_REASON,
            p.MODALITY_KEY, m.AE_TITLE,
            p.PATIENT_FOLDER_KEY, p.REPORT_KEY, p.DICTATION_KEY, p.STATUS_KEY,
            p.PRIORITY_KEY, p.STATUS_REASON_KEY, p.CREATED_BY_PERSON_KEY, p.CREATED_DATE,
            p.WORKLIST_FLAGSET, p.LINKED_ID, p.BIRADS_KEY, p.CREATED_BY_MPPS,
            p.CONSIDERED_FOR_REVIEW, p.FOLLOWUP_OVERRIDE, p.RADIATION_DOSE,
            p.RADIATION_DOSE_UNITS, p.INV_AUTO_POPULATE_FLAG, p.EXTERNAL_REPORTING_ACTION,
            p.CR_MESSAGE_KEY, p.PRIMARY_TECH_PERSON_KEY, p.PROTOCOL_KEY, p.PROTOCOL_STATUS_KEY
        FROM {_PPS_TABLE} p
        LEFT JOIN {_SPS_CODE_TABLE} sc ON sc.SPS_CODE_KEY = p.PPS_CODE_KEY
        LEFT JOIN {_MODALITY_TABLE} m ON m.MODALITY_KEY = p.MODALITY_KEY
        WHERE p.START_DATETIME >= TO_DATE(:cutoff, 'YYYY-MM-DD')
        {"" if is_fresh_load else
         "AND (p.PPS_KEY > :watermark OR p.START_DATETIME >= TO_DATE(:reread, 'YYYY-MM-DD'))"}
    """

    ora_conn = OracleConnector.get_connection(oracle_source)
    cursor   = ora_conn.cursor()

    try:
        mode_str = (f"fresh load, cutoff: {gd_str}" if is_fresh_load else
                    f"incremental, watermark pps_key>{watermark}, re-read from {reread_day}")
        logging.info(f"RIS PPS ETL starting — {mode_str}")
        print(f"[RIS PPS ETL] 🚀 Starting ({_PPS_TABLE} ⋈ {_SPS_CODE_TABLE} ⋈ {_MODALITY_TABLE}) — "
              f"{mode_str} — TECHNURSE_NOTES/DEMONSTRATION_NOTES excluded")

        params = {"cutoff": gd_str}
        if not is_fresh_load:
            params["watermark"] = watermark
            params["reread"] = reread_day.strftime('%Y-%m-%d')
        cursor.execute(query, params)

        batch_num = 0
        while True:
            batch = cursor.fetchmany(_FETCH_BATCH)
            if not batch:
                break
            batch_num += 1

            params = []
            for row in batch:
                (pps_key, patient_person_key, pps_step_id, pps_instance_uid,
                 study_instance_uid, pps_code_key, proc_code, proc_name,
                 description, start_dt, end_dt, discontinued_reason,
                 modality_key, ae_title,
                 patient_folder_key, report_key, dictation_key, status_key,
                 priority_key, status_reason_key, created_by_person_key, created_date,
                 worklist_flagset, linked_id, birads_key, created_by_mpps,
                 considered_for_review, followup_override, radiation_dose,
                 radiation_dose_units, inv_auto_populate_flag, external_reporting_action,
                 cr_message_key, primary_tech_person_key, protocol_key, protocol_status_key) = row

                if pps_key is None:
                    skipped += 1
                    continue
                # Cardiology out (operator, 2026-11-17; item 13b): the cath lab's steps go with
                # its PACS studies (etl_didb_studies.CARDIOLOGY_AES; migration 0166 removed
                # those already loaded).
                if str(ae_title or '').strip().upper() in CARDIOLOGY_AES:
                    cardiology += 1
                    continue

                params.append({
                    "pps_key": pps_key, "patient_person_key": patient_person_key,
                    "performed_procedure_step_id": _safe_str(pps_step_id),
                    "pps_instance_uid": _safe_str(pps_instance_uid),
                    "study_instance_uid": _safe_str(study_instance_uid),
                    "pps_code_key": pps_code_key, "procedure_code": _safe_str(proc_code),
                    "procedure_name": _safe_str(proc_name), "description": _safe_str(description, 4000),
                    "start_datetime": _safe_date(start_dt), "end_datetime": _safe_date(end_dt),
                    "discontinued_reason": _safe_str(discontinued_reason),
                    "modality_key": modality_key, "performing_ae_title": _safe_str(ae_title),
                    "patient_folder_key": patient_folder_key, "report_key": report_key,
                    "dictation_key": dictation_key, "status_key": status_key,
                    "priority_key": priority_key, "status_reason_key": status_reason_key,
                    "created_by_person_key": created_by_person_key,
                    "created_date": _safe_date(created_date),
                    "worklist_flagset": _safe_str(worklist_flagset), "linked_id": linked_id,
                    "birads_key": birads_key, "created_by_mpps": _safe_str(created_by_mpps),
                    "considered_for_review": _safe_str(considered_for_review),
                    "followup_override": _safe_str(followup_override),
                    "radiation_dose": _safe_num(radiation_dose),
                    "radiation_dose_units": _safe_str(radiation_dose_units),
                    "inv_auto_populate_flag": _safe_str(inv_auto_populate_flag),
                    "external_reporting_action": _safe_str(external_reporting_action),
                    "cr_message_key": cr_message_key,
                    "primary_tech_person_key": primary_tech_person_key,
                    "protocol_key": protocol_key, "protocol_status_key": protocol_status_key,
                    "last_update": datetime.now(),
                })

            if params:
                new_rows = [r for r in params if is_fresh_load or r["pps_key"] > watermark]
                old_rows = [r for r in params if not (is_fresh_load or r["pps_key"] > watermark)]
                with pg_engine.begin() as conn:
                    if new_rows:
                        conn.execute(_UPSERT_PPS_SQL, new_rows)
                    if old_rows:
                        conn.execute(_UPDATE_PPS_SQL, old_rows)
                        updated += len(old_rows)
                if old_rows:
                    _update_site_databases(old_rows)
                total += len(new_rows)

            if batch_num % 50 == 0:
                print(f"[RIS PPS ETL] 📦 {total:,} rows loaded")

        status = "SUCCESS"
        if not is_fresh_load:
            with pg_engine.begin() as conn:
                conn.execute(text("INSERT INTO settings (key, value) VALUES (:k, :v) "
                                  "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"),
                             {"k": RIS_PPS_CATCHUP_KEY, "v": datetime.now().strftime('%Y-%m-%d %H:%M:%S')})
        print(f"[RIS PPS ETL] ✅ Done — {total:,} new PPS rows, {updated:,} re-read, "
              f"{skipped} skipped (no key), {cardiology} cardiology steps left out")
        logging.info(f"RIS PPS ETL complete: {total:,} rows, {skipped} skipped, {cardiology} cardiology left out")

    except Exception as e:
        status    = "FAILED"
        error_msg = str(e)
        logging.error(f"RIS PPS ETL error: {error_msg}")
        raise

    finally:
        cursor.close()
        ora_conn.close()
        if log_id:
            try:
                end_time = datetime.now()
                duration = (end_time - start_time).total_seconds()
                with pg_engine.connect() as conn:
                    conn.execute(
                        text("UPDATE etl_job_log SET status=:s, end_time=:et, "
                             "records_processed=:r, duration_seconds=:d, "
                             "null_alerts=:na, error_message=:e WHERE id=:id"),
                        {"s": status, "et": end_time, "r": total,
                         "d": round(duration, 2), "na": skipped, "e": error_msg, "id": log_id}
                    )
                    conn.commit()
            except Exception as le:
                logging.error(f"Failed to update RIS PPS log: {le}")

    return total


def run_pps_study_enrichment(pg_engine):
    """The empirical RIS<->PACS join test — see module docstring — then the accession
    fallback for steps whose study UID PACS does not hold. Returns the match count. Runs in
    Phase 14 and again after every phase (etl_runner), when tonight's worklist rows are in."""
    with pg_engine.begin() as conn:
        by_uid = conn.execute(_ENRICH_STUDY_UID_SQL).rowcount
        by_accession = conn.execute(_ENRICH_BY_ACCESSION_SQL).rowcount
    print(f"[RIS PPS ETL] 🔗 study link: {by_uid:,} std_pps rows by STUDY_INSTANCE_UID, "
          f"{by_accession:,} by accession")
    logging.info(f"RIS PPS study enrichment: {by_uid:,} by UID, {by_accession:,} by accession")
    return by_uid + by_accession
