-- Migration 0079: the Super Report's chosen blocks (ported from LAUMC 0183, item 43), and the
-- saved presets cleaned of the filters the report never applied (LAUMC 0180).
--
-- Each user may keep their own list of blocks (ticked, in their order), and an admin may save
-- one for everyone, used by whoever has none. A saved preset carries its own list in
-- saved_reports.filter_json ("blocks"), no column needed. The block keys are
-- utils/super_report_blocks.KEYS. scope_key: 'user:<users.id>' or 'everyone'.
--
-- Presets: routes/super_report._request_filters no longer reads series_modality,
-- body_part_series, protocol_name or age_group (no query applied them, or nothing offered
-- them); they leave the Super Report presets (saved_reports rows with no base report).

CREATE TABLE IF NOT EXISTS public.super_report_layouts (
    scope_key   VARCHAR(40) PRIMARY KEY,
    blocks      JSONB       NOT NULL,
    updated_by  INTEGER,
    updated_at  TIMESTAMP   NOT NULL DEFAULT NOW(),
    CHECK (scope_key = 'everyone' OR scope_key ~ '^user:[0-9]+$'),
    CHECK (jsonb_typeof(blocks) = 'array')
);

UPDATE public.saved_reports
   SET filter_json = filter_json - ARRAY['series_modality', 'body_part_series', 'protocol_name', 'age_group']
 WHERE base_report_id IS NULL
   AND filter_json ?| ARRAY['series_modality', 'body_part_series', 'protocol_name', 'age_group'];
