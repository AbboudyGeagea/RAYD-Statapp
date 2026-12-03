-- 0186_config_change_log.sql — who changed what in RAYD's configuration (support handover V7,
-- docs/LAUMC_NEXT_SESSION.md "Support handover to Intermedic").
--
-- Logins and user/access changes are already in user_audit_log (Administration > Activity Log).
-- This adds the rest a support person needs to answer "what changed?": settings (every page's
-- settings, the mail server, the BRAYN switch), devices and their schedules (Mapping), the
-- external database connections, the ETL start date, BRAYN's rules and placeholder list.
--
-- A trigger on each table writes one row per real change — an UPDATE that leaves every value as
-- it was is not a change — and only when a person made it in RAYD: the web app names the
-- signed-in user for each transaction (utils/change_log.py: set_config('rayd.user', ..., true)).
-- The nightly ETL, the device copy to each site database and the scheduler name nobody, so they
-- leave no rows (they would bury the people's changes). Secrets are never copied: settings whose
-- key names a password, secret or token, and db_params' password and connection string, read ***.
-- Runs on every site database (rule 10): each keeps the changes made to its own tables.

CREATE TABLE IF NOT EXISTS public.config_change_log (
    id          BIGSERIAL PRIMARY KEY,
    changed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    changed_by  TEXT        NOT NULL,          -- "<user id>:<username>"
    table_name  TEXT        NOT NULL,
    action      TEXT        NOT NULL,          -- added | changed | removed
    row_key     TEXT,
    old_values  JSONB,                         -- only the fields that changed
    new_values  JSONB
);
CREATE INDEX IF NOT EXISTS idx_config_change_log_at ON public.config_change_log (changed_at DESC);

CREATE OR REPLACE FUNCTION public.rayd_config_change() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    who  text := NULLIF(current_setting('rayd.user', true), '');
    o    jsonb;
    n    jsonb;
    k    text;
    oc   jsonb := '{}'::jsonb;
    nc   jsonb := '{}'::jsonb;
    secret_keys text[] := ARRAY['password', 'conn_string'];
BEGIN
    IF who IS NULL THEN                       -- not a person in the web app: nothing logged
        RETURN NULL;
    END IF;
    o := CASE WHEN TG_OP IN ('UPDATE', 'DELETE') THEN to_jsonb(OLD) END;
    n := CASE WHEN TG_OP IN ('UPDATE', 'INSERT') THEN to_jsonb(NEW) END;

    -- An UPDATE keeps only the fields that changed (compared before any secret is hidden).
    IF TG_OP = 'UPDATE' THEN
        FOR k IN SELECT jsonb_object_keys(n) LOOP
            CONTINUE WHEN k IN ('updated_at', 'modified_at', 'last_modified');
            IF (o->k) IS DISTINCT FROM (n->k) THEN
                oc := oc || jsonb_build_object(k, o->k);
                nc := nc || jsonb_build_object(k, n->k);
            END IF;
        END LOOP;
        IF nc = '{}'::jsonb THEN               -- saved again with the same values
            RETURN NULL;
        END IF;
        o := oc; n := nc;
    END IF;

    -- Secrets never leave their table: a changed one shows only that it changed.
    IF TG_TABLE_NAME = 'settings' THEN
        IF to_jsonb(COALESCE(NEW, OLD))->>'key' ~* '(password|secret|token)' THEN
            IF o ? 'value' THEN o := o || jsonb_build_object('value', '***'); END IF;
            IF n ? 'value' THEN n := n || jsonb_build_object('value', '***'); END IF;
        END IF;
    ELSE
        FOREACH k IN ARRAY secret_keys LOOP
            IF o ? k AND o->>k IS NOT NULL THEN o := o || jsonb_build_object(k, '***'); END IF;
            IF n ? k AND n->>k IS NOT NULL THEN n := n || jsonb_build_object(k, '***'); END IF;
        END LOOP;
    END IF;

    INSERT INTO public.config_change_log (changed_by, table_name, action, row_key, old_values, new_values)
    VALUES (who, TG_TABLE_NAME,
            CASE TG_OP WHEN 'INSERT' THEN 'added' WHEN 'UPDATE' THEN 'changed' ELSE 'removed' END,
            COALESCE(to_jsonb(COALESCE(NEW, OLD))->>'key', to_jsonb(COALESCE(NEW, OLD))->>'aetitle',
                     to_jsonb(COALESCE(NEW, OLD))->>'name', to_jsonb(COALESCE(NEW, OLD))->>'id'),
            o, n);
    RETURN NULL;
END $$;

DO $$
DECLARE
    t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['settings', 'aetitle_modality_map', 'device_weekly_schedule',
                             'device_exceptions', 'db_params', 'go_live_config',
                             'brayn_rules', 'brayn_placeholders'] LOOP
        IF to_regclass('public.' || t) IS NOT NULL THEN
            EXECUTE format('DROP TRIGGER IF EXISTS rayd_config_change ON public.%I', t);
            EXECUTE format('CREATE TRIGGER rayd_config_change AFTER INSERT OR UPDATE OR DELETE ON public.%I '
                           'FOR EACH ROW EXECUTE FUNCTION public.rayd_config_change()', t);
        END IF;
    END LOOP;
END $$;
