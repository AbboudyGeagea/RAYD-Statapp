-- scripts/sql/rayd_readonly_account_oracle.sql — a read-only Oracle account for RAYD's nightly
-- ETL, to replace SYS (support handover, 2026-12-03). For the PACS/RIS vendor or the hospital's DBA.
--
-- WHY: RAYD reads the PACS and RIS databases as SYS today (db_params.oracle_PACS). Its password
-- sits encrypted in RAYD's database, decryptable with RAYD's SECRET_KEY: whoever holds both holds
-- full control of the PACS database. RAYD only ever reads (one nightly copy, no polling), so it
-- needs SELECT on the tables below and nothing else.
--
-- RUN AS: a DBA on the PACS Oracle database. Replace <password>. Then, in RAYD:
--   Administration > DB Manager > the PACS connection: username RAYD_RO, the new password, mode
--   Normal (not SYSDBA); "Test"; run the import once from the ETL Control Room and read its
--   result. A table missing from the grants shows as ORA-00942 in that step's error: grant it the
--   same way and run again. When the import is clean for two nights, SYS's password can change.

CREATE USER rayd_ro IDENTIFIED BY "<password>";
GRANT CREATE SESSION TO rayd_ro;

-- PACS (Carestream): studies, series, images and their locations, patients, sticky notes.
-- The whole MEDISTORE schema is read by the ETL's phases; one statement per table:
BEGIN
  FOR t IN (SELECT owner, table_name FROM all_tables WHERE owner = 'MEDISTORE'
            UNION ALL
            SELECT owner, view_name FROM all_views WHERE owner = 'MEDISTORE') LOOP
    EXECUTE IMMEDIATE 'GRANT SELECT ON ' || t.owner || '.' || t.table_name || ' TO rayd_ro';
  END LOOP;
END;
/

-- PACS audit trail: first open, locks and signatures (Reports 32, 36, 37). Read through its
-- EVENT_DATE index only; never names, IDs or descriptions (ETL_JOBS/etl_pacs_audit.py).
GRANT SELECT ON AUDITING.AUDIT_LOG TO rayd_ro;

-- CD burning (Report on CDs): tasks.
GRANT SELECT ON CDSURF.TASKS TO rayd_ro;

-- RIS: the tables of docs/LAUMC_RIS_TABLES.md and the staff tables. The RIS owner below is the
-- schema that holds SITE_WORKLIST (vendor to confirm); same loop, limited to the RIS owner:
-- BEGIN
--   FOR t IN (SELECT owner, table_name FROM all_tables WHERE owner = '<RIS_OWNER>'
--             UNION ALL SELECT owner, view_name FROM all_views WHERE owner = '<RIS_OWNER>') LOOP
--     EXECUTE IMMEDIATE 'GRANT SELECT ON ' || t.owner || '.' || t.table_name || ' TO rayd_ro';
--   END LOOP;
-- END;
-- /
-- RAYD's queries name the RIS tables without an owner (SITE_WORKLIST, ORDERS, VISIT, REPORT,
-- MODALITY, ...), as SYS sees them through public synonyms. If the RIS has no public synonyms,
-- either create them, or set the account's default schema at each session:
--   ALTER USER rayd_ro ... ; and in RAYD's connection settings: ALTER SESSION SET CURRENT_SCHEMA = <RIS_OWNER>
-- (CHT adds that to the connection if needed).

-- Never needed: any INSERT, UPDATE, DELETE, EXECUTE, DBA role or SYSDBA.
