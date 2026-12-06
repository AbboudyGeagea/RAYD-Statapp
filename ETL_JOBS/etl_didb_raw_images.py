import logging
from datetime import datetime
from sqlalchemy import text
from db import OracleConnector

COMMIT_EVERY = 50_000   # flush to Postgres every N rows (keeps the buffer small on an 8 GB VM)
FETCH_ROWS   = 10_000   # Oracle fetch size

def run_raw_images_etl(pg_engine, oracle_source, pg_table, chunked_upsert_func, study_uid_whitelist):
    job_name   = "RAW_IMAGES_ETL"
    start_time = datetime.now()
    total_rows = 0
    status     = "RUNNING"
    error_msg  = None
    log_id     = None

    if not study_uid_whitelist:
        print("[Raw Images ETL] ⏭️  No study IDs in whitelist, skipping.")
        return 0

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
        logging.error(f"Raw Images log error: {e}")

    col_names = [
        'raw_image_db_uid', 'patient_db_uid', 'study_db_uid', 'series_db_uid',
        'study_instance_uid', 'series_instance_uid', 'image_number', 'last_update'
    ]

    total_chunks = (len(study_uid_whitelist) + 999) // 1000
    print(f"[Raw Images ETL] 🚀 Starting — {len(study_uid_whitelist):,} study IDs across {total_chunks} chunks")

    # FK guard: Oracle sometimes has raw images referencing series that were never
    # stored. Valid series IDs are loaded per chunk (only that chunk's studies), not
    # for the whole table, so memory stays flat however many images there are.
    _valid_sql = text("SELECT series_db_uid FROM etl_didb_serieses WHERE study_db_uid = ANY(:ids)")

    ora_conn = OracleConnector.get_connection(oracle_source)
    cursor   = ora_conn.cursor()
    cursor.arraysize = FETCH_ROWS

    try:
        skipped_fk  = 0
        row_buffer  = []   # accumulate rows; flush every COMMIT_EVERY rows
        for chunk_num, i in enumerate(range(0, len(study_uid_whitelist), 1000), start=1):
            chunk  = study_uid_whitelist[i:i + 1000]
            binds  = [f":id{j}" for j in range(len(chunk))]
            params = dict(zip([b.strip(':') for b in binds], chunk))
            query  = f"""
                SELECT raw_image_db_uid, patient_db_uid, study_db_uid, series_db_uid,
                       study_instance_uid, series_instance_uid, image_number, CURRENT_TIMESTAMP
                FROM medistore.didb_raw_images
                WHERE study_db_uid IN ({','.join(binds)})
            """
            with pg_engine.connect() as _c:
                valid_series_ids = {r[0] for r in _c.execute(_valid_sql, {"ids": [int(x) for x in chunk]})}
            cursor.execute(query, params)
            print(f"[Raw Images ETL] → Chunk {chunk_num}/{total_chunks}")

            while True:
                batch = cursor.fetchmany(FETCH_ROWS)
                if not batch:
                    break
                # series_db_uid is index 3 — skip rows whose series doesn't exist in PG
                clean = [r for r in batch if r[3] in valid_series_ids]
                skipped_fk += len(batch) - len(clean)
                row_buffer.extend(clean)

                # Flush to Postgres every COMMIT_EVERY rows
                if len(row_buffer) >= COMMIT_EVERY:
                    chunked_upsert_func(pg_engine, pg_table, col_names, row_buffer, 'raw_image_db_uid')
                    total_rows += len(row_buffer)
                    row_buffer  = []
                    print(f"[Raw Images ETL] 💾 Committed {total_rows:,} rows (chunk {chunk_num}/{total_chunks})")
                    if log_id:
                        with pg_engine.connect() as conn:
                            conn.execute(
                                text("UPDATE etl_job_log SET records_processed = :r WHERE id = :id"),
                                {"r": total_rows, "id": log_id}
                            )
                            conn.commit()

        # Final flush — leftover rows after last chunk
        if row_buffer:
            chunked_upsert_func(pg_engine, pg_table, col_names, row_buffer, 'raw_image_db_uid')
            total_rows += len(row_buffer)
            row_buffer  = []
            print(f"[Raw Images ETL] 💾 Final commit — {total_rows:,} rows total")

        status = "SUCCESS"
        print(f"[Raw Images ETL] ✅ Done — {total_rows:,} rows inserted, {skipped_fk:,} skipped (orphan series FK)")
        logging.info(f"Raw Images ETL complete: {total_rows:,} rows, {skipped_fk} skipped FK")

    except Exception as exc:
        status    = "FAILED"
        error_msg = str(exc)
        logging.error(f"Raw Images ETL error: {error_msg}")
        print(f"[Raw Images ETL] ❌ Failed: {error_msg}")
        raise

    finally:
        if log_id:
            try:
                end_time = datetime.now()
                duration = (end_time - start_time).total_seconds()
                rps      = round(total_rows / duration, 2) if duration > 0 else 0
                with pg_engine.connect() as conn:
                    conn.execute(
                        text("UPDATE etl_job_log SET status=:s, end_time=:e, "
                             "records_processed=:r, duration_seconds=:d, "
                             "rows_per_second=:rps, error_message=:m WHERE id=:id"),
                        {"s": status, "e": datetime.now(), "r": total_rows,
                         "d": round(duration, 2), "rps": rps,
                         "m": error_msg, "id": log_id}
                    )
                    conn.commit()
            except Exception as le:
                logging.error(f"Failed to update Raw Images log: {le}")
        cursor.close()
        ora_conn.close()

    return total_rows
