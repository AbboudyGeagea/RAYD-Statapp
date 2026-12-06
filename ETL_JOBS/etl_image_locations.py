import logging
from datetime import datetime
from sqlalchemy import text
from db import OracleConnector
from etl_settings import ETL_GEAR

logger = logging.getLogger("ETL_WORKER")

COMMIT_EVERY = 50_000   # flush to Postgres every N rows (keeps the buffer small on an 8 GB VM)


def run_images_etl(pg_engine, oracle_source, pg_table, chunked_upsert_func, study_uid_whitelist,
                   raise_errors=False):
    job_name   = "IMAGE_LOCATIONS_ETL"
    start_time = datetime.now()
    total_rows = 0
    status     = "RUNNING"
    error_msg  = None
    log_id     = None
    cursor     = None
    ora_conn   = None

    # ── 1. Open log entry ────────────────────────────────────────────────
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
        logger.error(f"[{job_name}] Log open error: {e}")

    # ── 2. ETL logic ─────────────────────────────────────────────────────
    try:
        if not study_uid_whitelist:
            logger.info(f"[{job_name}] Empty whitelist — skipping.")
            status = "SUCCESS"

        else:
            # Matches etl_image_locations table exactly:
            # raw_image_db_uid | file_system | image_size_kb | last_update
            col_names = [
                'raw_image_db_uid',
                'file_system',
                'image_size_kb',
            ]

            ora_conn = OracleConnector.get_connection(oracle_source)
            cursor   = ora_conn.cursor()
            cursor.arraysize = ETL_GEAR["oracle_prefetch"]

            batch_size = ETL_GEAR.get("batch_size", 5000)
            # 200 studies per chunk: the FK guard below holds that chunk's raw image
            # IDs in memory. The old code loaded every raw image ID in the table
            # (24M+ at Farah, ~2 GB) before starting.
            chunk_size = 200

            _valid_sql = text("SELECT raw_image_db_uid FROM etl_didb_raw_images WHERE study_db_uid = ANY(:ids)")
            total_chunks = (len(study_uid_whitelist) + chunk_size - 1) // chunk_size
            print(f"[Image Locations ETL] 🚀 Starting — {len(study_uid_whitelist):,} study IDs across {total_chunks} chunks")

            skipped_fk   = 0
            row_buffer   = []   # accumulate rows; flush every COMMIT_EVERY rows
            last_printed = 0

            for chunk_num, i in enumerate(range(0, len(study_uid_whitelist), chunk_size), start=1):
                chunk  = study_uid_whitelist[i : i + chunk_size]
                binds  = [f":id{j}" for j in range(len(chunk))]
                params = {f"id{j}": v for j, v in enumerate(chunk)}

                # Deduplicate by raw_image_db_uid — Oracle has duplicate rows
                # (one with file_system path, one NULL). Pick the row with
                # the largest image_size (most complete record) per UID.
                query = f"""
                    SELECT raw_image_db_uid, file_system, image_size_kb
                    FROM (
                        SELECT
                            il.raw_image_db_uid,
                            il.file_system,
                            il.image_size AS image_size_kb,
                            ROW_NUMBER() OVER (
                                PARTITION BY il.raw_image_db_uid
                                ORDER BY il.image_size DESC NULLS LAST
                            ) AS rn
                        FROM medistore.didb_image_locations il
                        WHERE il.raw_image_db_uid IN (
                            SELECT ri.raw_image_db_uid
                            FROM medistore.DIDB_RAW_IMAGES_TABLE ri
                            WHERE ri.study_db_uid IN ({','.join(binds)})
                        )
                    )
                    WHERE rn = 1
                """

                with pg_engine.connect() as _c:
                    valid_raw_ids = {r[0] for r in _c.execute(_valid_sql, {"ids": [int(x) for x in chunk]})}
                cursor.execute(query, params)
                print(f"[Image Locations ETL] → Chunk {chunk_num}/{total_chunks}")

                while True:
                    batch = cursor.fetchmany(batch_size)
                    if not batch:
                        break
                    # raw_image_db_uid is index 0 — skip rows whose parent doesn't exist in PG
                    clean = [r for r in batch if r[0] in valid_raw_ids]
                    skipped_fk += len(batch) - len(clean)
                    row_buffer.extend(clean)

                    # Flush to Postgres every COMMIT_EVERY rows
                    if len(row_buffer) >= COMMIT_EVERY:
                        chunked_upsert_func(pg_engine, pg_table, col_names, row_buffer, 'raw_image_db_uid')
                        total_rows += len(row_buffer)
                        row_buffer  = []
                        print(f"[Image Locations ETL] 💾 Committed {total_rows:,} rows (chunk {chunk_num}/{total_chunks})")

            # Final flush — leftover rows after last chunk
            if row_buffer:
                chunked_upsert_func(pg_engine, pg_table, col_names, row_buffer, 'raw_image_db_uid')
                total_rows += len(row_buffer)
                row_buffer  = []
                print(f"[Image Locations ETL] 💾 Final commit — {total_rows:,} rows total")

            print(f"[Image Locations ETL] ✅ Done — {total_rows:,} rows{f', {skipped_fk:,} skipped (orphan FK)' if skipped_fk else ''}")
            cursor.close()
            ora_conn.close()
            status = "SUCCESS"

    except Exception as exc:
        status    = "FAILED"
        error_msg = str(exc)
        logger.error(f"[{job_name}] Error: {error_msg}", exc_info=True)
        # Close the Oracle session on failure too (it was only closed on success).
        for _obj in (cursor, ora_conn):
            try:
                if _obj is not None:
                    _obj.close()
            except Exception:
                pass

    finally:
        if log_id:
            try:
                end_time = datetime.now()
                with pg_engine.connect() as conn:
                    conn.execute(
                        text("UPDATE etl_job_log "
                             "SET status=:s, end_time=:et, records_processed=:r, error_message=:m "
                             "WHERE id=:id"),
                        {"s": status, "et": end_time, "r": total_rows, "m": error_msg, "id": log_id}
                    )
                    conn.commit()
                logger.info(f"[{job_name}] Finished — status={status}, rows={total_rows:,}")
            except Exception as e:
                logger.error(f"[{job_name}] Log close error: {e}")

    if raise_errors and status == "FAILED":
        raise RuntimeError(f"{job_name} failed: {error_msg}")
    return total_rows
