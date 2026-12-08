import logging
from datetime import datetime, timedelta
from sqlalchemy import text
from db import OracleConnector

def run_studies_etl(pg_engine, oracle_source, pg_table, chunked_upsert_func, go_live_date,
                    window=None, raise_errors=False):
    """window=(date_from, date_to_exclusive or None): pull only studies with a study
    date in that range (backfill windows, and the first sync's recent days) instead of
    the full / incremental query. raise_errors: re-raise after logging, so the backfill
    does not save its checkpoint past a window that failed."""
    job_name = "STUDIES_ETL"
    start_time = datetime.now()
    total_rows = 0
    status = "RUNNING"
    error_msg = None
    log_id = None
    processed_uids = []

    # 1. Start Log Entry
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
        logging.error(f"Log error: {e}")

    # Prepare Dates
    lookback_date = (datetime.now() - timedelta(days=10)).strftime('%Y-%m-%d')
    gd_str = go_live_date.strftime('%Y-%m-%d') if hasattr(go_live_date, 'strftime') else str(go_live_date)

    try:
        # Get Max UID — determines FULL load vs INCREMENTAL load
        try:
            with pg_engine.connect() as conn:
                val = conn.execute(text(f"SELECT MAX(study_db_uid) FROM {pg_table}")).fetchone()[0]
                max_uid = val if val else 0
        except:
            max_uid = 0

        is_fresh_load = (max_uid == 0)

        if window:
            w_from = window[0].strftime('%Y-%m-%d')
            w_to = window[1].strftime('%Y-%m-%d') if window[1] else None
            print(f"[Studies ETL] 🪟 Window load — study dates {w_from} .. {w_to or 'today'}")
            logging.info(f"Studies ETL: window {w_from} .. {w_to or 'open'}")
        elif is_fresh_load:
            print(f"[Studies ETL] 🆕 Fresh load detected — pulling ALL studies since {gd_str}")
            logging.info(f"Studies ETL: fresh load, pulling all since {gd_str}")
        else:
            print(f"[Studies ETL] 🔄 Incremental load — max_uid={max_uid:,}, lookback={lookback_date}")
            logging.info(f"Studies ETL: incremental, max_uid={max_uid}, lookback={lookback_date}")

        col_names = [
            'study_db_uid', 'patient_db_uid', 'study_instance_uid', 'accession_number',
            'study_id', 'original_storing_ae', 'study_date', 'study_description',
            'study_body_part', 'study_age', 'age_at_exam', 'number_of_study_series',
            'number_of_study_images', 'study_status', 'patient_class', 'procedure_code',
            'referring_physician_first_name', 'referring_physician_mid_name',
            'referring_physician_last_name', 'report_status', 'order_status',
            'last_accessed_time', 'insert_time', 'last_update',
            'reading_physician_first_name', 'reading_physician_last_name', 'reading_physician_id',
            'signing_physician_first_name', 'signing_physician_last_name', 'signing_physician_id',
            'study_has_report', 'rep_prelim_timestamp', 'rep_prelim_signed_by',
            'rep_transcribed_by', 'rep_transcribed_timestamp',
            'rep_final_signed_by', 'rep_final_timestamp',
            'rep_addendum_by', 'rep_addendum_timestamp', 'rep_has_addendum',
            'is_linked_study', 'patient_location',
            'assign_to_doctor',  # PACS "assign to radiologist" login (migration 0074)
            'critical_results_status', 'critical_results_update_date',   # CRN (migration 0082)
        ]

        ora_conn = OracleConnector.get_connection(oracle_source)
        cursor = ora_conn.cursor()

        # ── Build both query variants ─────────────────────────────────────────
        # "with_join"    — includes LEFT JOIN to didb_patients_view for age_at_exam
        # "without_join" — falls back to NULL for age_at_exam if the view is
        #                  inaccessible (ORA-00942 / privilege issue)
        _SELECT_WITH_JOIN = """
                SELECT
                    s.STUDY_DB_UID, s.PATIENT_DB_UID, s.STUDY_INSTANCE_UID, s.ACCESSION_NUMBER,
                    s.STUDY_ID,
                    UPPER(TRIM(s.ORIGINAL_STORING_AE)),
                    s.STUDY_DATE,
                    CAST(SUBSTR(s.STUDY_DESCRIPTION, 1, 4000) AS VARCHAR2(4000)),
                    s.STUDY_BODY_PART, s.STUDY_AGE,
                    CASE
                        WHEN p.BIRTH_DATE IS NOT NULL AND s.STUDY_DATE IS NOT NULL
                        THEN FLOOR((s.STUDY_DATE - p.BIRTH_DATE) / 365.25)
                        ELSE NULL
                    END as age_at_exam,
                    s.NUMBER_OF_STUDY_SERIES, s.NUMBER_OF_STUDY_IMAGES, s.STUDY_STATUS,
                    s.PATIENT_CLASS, s.PROCEDURE_CODE, s.REFERRING_PHYSICIAN_FIRST_NAME,
                    s.REFERRING_PHYSICIAN_MID_NAME, s.REFERRING_PHYSICIAN_LAST_NAME,
                    s.REPORT_STATUS, s.ORDER_STATUS, s.LAST_ACCESS_TIME, s.INSERT_TIME,
                    CURRENT_TIMESTAMP,
                    s.READING_PHYSICIAN_FIRST_NAME, s.READING_PHYSICIAN_LAST_NAME, s.READING_PHYSICIAN_ID,
                    s.SIGNING_PHYSICIAN_FIRST_NAME, s.SIGNING_PHYSICIAN_LAST_NAME, s.SIGNING_PHYSICIAN_ID,
                    CASE WHEN s.STUDY_HAS_REPORT = 'Y' THEN 'true' ELSE 'false' END,
                    s.REP_PRELIM_TIMESTAMP, s.REP_PRELIM_SIGNED_BY,
                    s.REP_TRANSCRIBED_BY, s.REP_TRANSCRIBED_TIMESTAMP,
                    s.REP_FINAL_SIGNED_BY, s.REP_FINAL_TIMESTAMP,
                    s.REP_ADDENDUM_BY, s.REP_ADDENDUM_TIMESTAMP,
                    CASE WHEN s.REP_HAS_ADDENDUM = 'Y' THEN 'true' ELSE 'false' END,
                    CASE WHEN s.IS_LINKED_STUDY = 'Y' THEN 'true' ELSE 'false' END,
                    SUBSTR(s.PATIENT_LOCATION, 1, 3),
                    CASE WHEN UPPER(TRIM(s.ASSIGN_TO_DOCTOR)) = 'NOT ASSIGNED' THEN NULL
                         ELSE TRIM(s.ASSIGN_TO_DOCTOR) END,
                    TRIM(s.CRITICAL_RESULTS_STATUS), s.CRITICAL_RESULTS_UPDATE_DATE
                FROM medistore.didb_studies s
                LEFT JOIN medistore.didb_patients_view p ON p.PATIENT_DB_UID = s.PATIENT_DB_UID
        """
        _SELECT_NO_JOIN = """
                SELECT
                    s.STUDY_DB_UID, s.PATIENT_DB_UID, s.STUDY_INSTANCE_UID, s.ACCESSION_NUMBER,
                    s.STUDY_ID,
                    UPPER(TRIM(s.ORIGINAL_STORING_AE)),
                    s.STUDY_DATE,
                    CAST(SUBSTR(s.STUDY_DESCRIPTION, 1, 4000) AS VARCHAR2(4000)),
                    s.STUDY_BODY_PART, s.STUDY_AGE,
                    NULL AS age_at_exam,
                    s.NUMBER_OF_STUDY_SERIES, s.NUMBER_OF_STUDY_IMAGES, s.STUDY_STATUS,
                    s.PATIENT_CLASS, s.PROCEDURE_CODE, s.REFERRING_PHYSICIAN_FIRST_NAME,
                    s.REFERRING_PHYSICIAN_MID_NAME, s.REFERRING_PHYSICIAN_LAST_NAME,
                    s.REPORT_STATUS, s.ORDER_STATUS, s.LAST_ACCESS_TIME, s.INSERT_TIME,
                    CURRENT_TIMESTAMP,
                    s.READING_PHYSICIAN_FIRST_NAME, s.READING_PHYSICIAN_LAST_NAME, s.READING_PHYSICIAN_ID,
                    s.SIGNING_PHYSICIAN_FIRST_NAME, s.SIGNING_PHYSICIAN_LAST_NAME, s.SIGNING_PHYSICIAN_ID,
                    CASE WHEN s.STUDY_HAS_REPORT = 'Y' THEN 'true' ELSE 'false' END,
                    s.REP_PRELIM_TIMESTAMP, s.REP_PRELIM_SIGNED_BY,
                    s.REP_TRANSCRIBED_BY, s.REP_TRANSCRIBED_TIMESTAMP,
                    s.REP_FINAL_SIGNED_BY, s.REP_FINAL_TIMESTAMP,
                    s.REP_ADDENDUM_BY, s.REP_ADDENDUM_TIMESTAMP,
                    CASE WHEN s.REP_HAS_ADDENDUM = 'Y' THEN 'true' ELSE 'false' END,
                    CASE WHEN s.IS_LINKED_STUDY = 'Y' THEN 'true' ELSE 'false' END,
                    SUBSTR(s.PATIENT_LOCATION, 1, 3),
                    CASE WHEN UPPER(TRIM(s.ASSIGN_TO_DOCTOR)) = 'NOT ASSIGNED' THEN NULL
                         ELSE TRIM(s.ASSIGN_TO_DOCTOR) END,
                    TRIM(s.CRITICAL_RESULTS_STATUS), s.CRITICAL_RESULTS_UPDATE_DATE
                FROM medistore.didb_studies s
        """

        def _execute_query(use_join):
            select = _SELECT_WITH_JOIN if use_join else _SELECT_NO_JOIN
            if window:
                q = select + (" WHERE s.STUDY_DATE >= TO_DATE(:gd, 'YYYY-MM-DD')"
                              " AND s.STUDY_DATE >= TO_DATE(:wf, 'YYYY-MM-DD')")
                binds = {'gd': gd_str, 'wf': w_from}
                if w_to:
                    q += " AND s.STUDY_DATE < TO_DATE(:wt, 'YYYY-MM-DD')"
                    binds['wt'] = w_to
                cursor.execute(q + " ORDER BY s.STUDY_DB_UID", binds)
            elif is_fresh_load:
                q = select + " WHERE s.STUDY_DATE >= TO_DATE(:gd, 'YYYY-MM-DD') ORDER BY s.STUDY_DB_UID"
                cursor.execute(q, {'gd': gd_str})
            else:
                q = select + """
                    WHERE s.STUDY_DATE >= TO_DATE(:gd, 'YYYY-MM-DD')
                    AND (
                        s.STUDY_DB_UID > :max_id
                        OR s.STUDY_DATE >= TO_DATE(:lb, 'YYYY-MM-DD')
                    )
                    ORDER BY s.STUDY_DB_UID
                """
                cursor.execute(q, {'gd': gd_str, 'max_id': max_uid, 'lb': lookback_date})

        # ── Try with patients view first; fall back silently on ORA-00942 ─────
        try:
            _execute_query(use_join=True)
            logging.info("Studies ETL: using didb_patients_view for age_at_exam")
        except Exception as _join_err:
            err_str = str(_join_err)
            if 'ORA-00942' in err_str or 'table or view does not exist' in err_str.lower():
                logging.warning(
                    f"Studies ETL: didb_patients_view not accessible ({_join_err}) — "
                    "falling back to NULL age_at_exam"
                )
                print("[Studies ETL] ⚠️  didb_patients_view unavailable — age_at_exam will be NULL")
                _execute_query(use_join=False)
            else:
                raise

        # ── Batch fetch & upsert ─────────────────────────────────────────────
        # Strategy: attempt bulk upsert first (fast path).
        # If the batch contains any corrupt Oracle value (e.g. "R3" in a bigint
        # column), PostgreSQL will reject the whole batch. Fall back to row-by-row
        # insertion so only the single bad row is dropped, not the entire batch.
        batch_num   = 0
        skipped_bad = 0

        # Nullable bigint columns by index — corrupt values are NULL-ed out,
        # not skipped. study_db_uid (0) is the PK and must be valid; if it's
        # corrupt the row is dropped entirely.
        NULLABLE_BIGINT_COLS = {1}  # patient_db_uid

        def _sanitize(row):
            """Return a sanitized copy: NULL out any corrupt nullable bigint."""
            row = list(row)
            for idx in NULLABLE_BIGINT_COLS:
                if row[idx] is None:
                    continue
                try:
                    int(row[idx])
                except (TypeError, ValueError):
                    row[idx] = None
            return tuple(row)

        while True:
            batch = cursor.fetchmany(1000)
            if not batch:
                break
            batch_num += 1

            try:
                # Fast path — bulk insert the whole batch
                chunked_upsert_func(pg_engine, pg_table, col_names, batch, 'study_db_uid')
                processed_uids.extend([row[0] for row in batch])
                total_rows += len(batch)
            except Exception:
                # Slow path — sanitize nullable bigints, skip only truly unrecoverable rows
                for row in batch:
                    row = _sanitize(row)
                    try:
                        chunked_upsert_func(pg_engine, pg_table, col_names, [row], 'study_db_uid')
                        processed_uids.append(row[0])
                        total_rows += 1
                    except Exception as row_err:
                        skipped_bad += 1
                        logging.warning(f"[Studies ETL] Skipping bad row (uid={row[0]!r}): {row_err}")

            if batch_num % 5 == 0 or skipped_bad:
                print(f"[Studies ETL] 📦 {total_rows:,} rows loaded{f', {skipped_bad} dropped' if skipped_bad else ''}")

        status = "SUCCESS"
        cursor.close()
        ora_conn.close()

    except Exception as e:
        status = "FAILED"
        error_msg = str(e)
        logging.error(f"Studies ETL Failed: {error_msg}")
        if raise_errors:
            raise

    finally:
        if log_id:
            try:
                end_time = datetime.now()
                duration = (end_time - start_time).total_seconds()
                rows_per_sec = round(total_rows / duration, 2) if duration > 0 else 0
                with pg_engine.connect() as conn:
                    conn.execute(
                        text("UPDATE etl_job_log SET status=:s, end_time=:et, "
                             "records_processed=:r, duration_seconds=:d, "
                             "rows_per_second=:rps, error_message=:e WHERE id=:id"),
                        {"s": status, "et": end_time, "r": total_rows,
                         "d": round(duration, 2), "rps": rows_per_sec,
                         "e": error_msg, "id": log_id}
                    )
                    conn.commit()
            except Exception as le:
                logging.error(f"Failed to update studies log: {le}")

    return total_rows, processed_uids


def run_crn_refresh(pg_engine, oracle_source, go_live_date):
    """Phase 1c: the critical-result (CRN) status of every flagged study, whatever its age.

    The import above only re-reads studies of the last 10 days, but a radiologist can flag a
    CRN, or move it on, weeks after the study. So every night this reads the PACS's flagged
    studies since go-live (a few dozen rows at Farah) and copies their CRN status and time;
    a CRN removed in the PACS is removed here too. A flagged study RAYD does not hold yet
    (history still loading) gets its CRN when the backfill loads it.
    settings.crn_last_refresh: when, how many in the PACS, how many not loaded yet (the page
    shows it). Returns the number of studies changed."""
    import json
    started = datetime.now()
    gd_str = go_live_date.strftime('%Y-%m-%d') if hasattr(go_live_date, 'strftime') else str(go_live_date)

    ora_conn = OracleConnector.get_connection(oracle_source)
    try:
        cursor = ora_conn.cursor()
        cursor.execute("""
            SELECT s.STUDY_DB_UID, TRIM(s.CRITICAL_RESULTS_STATUS), s.CRITICAL_RESULTS_UPDATE_DATE
            FROM medistore.didb_studies s
            WHERE s.STUDY_DATE >= TO_DATE(:gd, 'YYYY-MM-DD')
              AND s.CRITICAL_RESULTS_STATUS IS NOT NULL
        """, {'gd': gd_str})
        flagged = [{'u': int(r[0]), 's': r[1], 'a': r[2]} for r in cursor.fetchall() if r[1]]
        cursor.close()
    finally:
        ora_conn.close()

    with pg_engine.begin() as conn:
        conn.execute(text("""
            CREATE TEMP TABLE _crn_pacs (study_db_uid BIGINT PRIMARY KEY, st VARCHAR(64), at TIMESTAMP)
            ON COMMIT DROP
        """))
        if flagged:
            conn.execute(text("INSERT INTO _crn_pacs VALUES (:u, :s, :a)"), flagged)
        changed = conn.execute(text("""
            UPDATE etl_didb_studies s
               SET critical_results_status = c.st, critical_results_update_date = c.at
              FROM _crn_pacs c
             WHERE s.study_db_uid = c.study_db_uid
               AND (s.critical_results_status IS DISTINCT FROM c.st
                    OR s.critical_results_update_date IS DISTINCT FROM c.at)
        """)).rowcount
        cleared = conn.execute(text("""
            UPDATE etl_didb_studies s
               SET critical_results_status = NULL, critical_results_update_date = NULL
             WHERE (s.critical_results_status IS NOT NULL OR s.critical_results_update_date IS NOT NULL)
               AND NOT EXISTS (SELECT 1 FROM _crn_pacs c WHERE c.study_db_uid = s.study_db_uid)
        """)).rowcount
        missing = conn.execute(text("""
            SELECT COUNT(*) FROM _crn_pacs c
             WHERE NOT EXISTS (SELECT 1 FROM etl_didb_studies s WHERE s.study_db_uid = c.study_db_uid)
        """)).scalar()
        summary = {'at': started.isoformat(timespec='minutes'), 'in_pacs': len(flagged), 'not_loaded': missing}
        conn.execute(text("""
            INSERT INTO settings (key, value) VALUES ('crn_last_refresh', :v)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """), {'v': json.dumps(summary)})
        conn.execute(text("""
            INSERT INTO etl_job_log (job_name, status, start_time, end_time, records_processed, duration_seconds)
            VALUES ('CRN_REFRESH', 'SUCCESS', :st, :et, :n, :d)
        """), {'st': started, 'et': datetime.now(), 'n': len(flagged),
               'd': round((datetime.now() - started).total_seconds(), 2)})
    logging.info(f"CRN refresh: {len(flagged)} flagged in the PACS, {changed} updated, {cleared} cleared, "
                 f"{missing} not loaded yet")
    return changed + cleared
