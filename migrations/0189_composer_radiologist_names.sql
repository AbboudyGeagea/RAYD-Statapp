-- Migration 0189: Report Composer names the radiologist of a report
-- *** LAUMC BRANCH ONLY ***
--
-- Operator, 2026-12-07: the Composer's "List of reports" showed the radiologist as a number
-- (63586). rpt.reports (migration 0136) took hl7_oru_reports.physician_id as it is, and on
-- LAUMC that is the RIS report's APPROVED_BY_RESOURCE_ID_KEY (ETL_JOBS/etl_ris_oru_reports.py,
-- the RIS resource key as text), or an email when the live ORU came first (hl7_listener.py).
-- rpt.crn's radiologist is the same value, copied by the NLP worker into
-- crn_notifications.signing_radiologist. Both now read the person's name from the RIS staff
-- table: by resource key when the value is a number, else by email or RIS resource ID (as the
-- ORU page does). A value no staff row matches stays as it is.
--
-- The views are rewritten in place from their stored definition, as migration 0148 does: only
-- the radiologist expression changes. The new lookup names public.std_resources_ris and
-- rh_refresh_views() points it at rh.std_resources_ris, so a test account reads its raw value
-- and a person who left reads 'Former staff' while settings.staff_left_hidden is on (0157).
-- A view whose definition does not hold the expected text is left as it is, with a WARNING
-- (tests/test_worklists.py fails in that case).

DO $mig$
DECLARE
    v     record;
    def   text;
    mm    text[];
    col   text;
    nm    constant text :=
        'COALESCE(NULLIF(btrim(concat_ws('' '', btrim(res.first_name), btrim(res.last_name))), ''''), '
        'NULLIF(btrim(res.common_name), ''''))';
BEGIN
    FOR v IN
        SELECT c.oid, c.relname
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'rpt' AND c.relkind = 'v' AND c.relname IN ('reports', 'crn')
    LOOP
        def := pg_get_viewdef(v.oid, false);
        mm := regexp_match(def,
            '(NULLIF\(btrim\(\(?([a-z]+\.(?:physician_id|signing_radiologist))\)?(?:::text)?\), ''''::text\)) AS radiologist,');
        IF mm IS NULL THEN
            RAISE WARNING 'rpt.%: radiologist expression not found, view left unchanged', v.relname;
            CONTINUE;
        END IF;
        col := format('btrim((%s)::text)', mm[2]);
        def := replace(def, mm[1] || ' AS radiologist,', format(
            'COALESCE(CASE WHEN %1$s ~ ''^[0-9]{1,18}$'' '
            'THEN (SELECT %2$s FROM public.std_resources_ris res WHERE res.resource_id_key = (%1$s)::bigint) '
            'ELSE (SELECT %2$s FROM public.std_resources_ris res '
                  'WHERE lower(%1$s) IN (lower(res.primary_email_address), lower(res.secondary_email_address), '
                                        'lower(res.resource_id)) '
                  'ORDER BY res.resource_id_key LIMIT 1) END, '
            'NULLIF(%1$s, '''')) AS radiologist,', col, nm));
        EXECUTE format('CREATE OR REPLACE VIEW rpt.%I AS %s', v.relname, def);
    END LOOP;
END
$mig$;

SELECT rh_refresh_views();
