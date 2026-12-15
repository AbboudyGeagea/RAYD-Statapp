-- Migration 0082: the Super Report's six new blocks in the lists saved before they existed.
--
-- A saved list names the blocks shown, so a block added later never appears in it. A list that
-- held all twelve blocks hid nothing: it gets the new ones at its end, then, when it was in the
-- page's order, takes the page's new order. A list with a block left out is somebody's choice
-- and is not touched, the new blocks are in "Choose" for them.
--
-- The same rule for the three places a list is saved: the users' and everyone's layout (0079),
-- the scheduled emails (0080) and the saved presets (saved_reports.filter_json).
-- The keys are utils/super_report_blocks.KEYS. Safe to run twice. No DO block: the migration
-- runner splits on semicolons.

UPDATE public.super_report_layouts
   SET blocks = CASE
         WHEN blocks = '["briefing","conflicts","summary","kpis","volume","storage","referrers","orders","tat","demographics","insights","radiologists"]'::jsonb
         THEN '["briefing","conflicts","summary","kpis","volume","storage","referrers","orders","ref_changes","procedures","tat","unread","er","hl7_orders","demographics","insights","radiologists","rad_perf"]'::jsonb
         ELSE blocks || '["ref_changes","procedures","unread","er","hl7_orders","rad_perf"]'::jsonb END
 WHERE blocks @> '["briefing","conflicts","summary","kpis","volume","storage","referrers","orders","tat","demographics","insights","radiologists"]'::jsonb
   AND NOT jsonb_exists_any(blocks, ARRAY['ref_changes','procedures','unread','er','hl7_orders','rad_perf']);

UPDATE public.super_report_email_schedules
   SET blocks = CASE
         WHEN blocks = '["briefing","conflicts","summary","kpis","volume","storage","referrers","orders","tat","demographics","insights","radiologists"]'::jsonb
         THEN '["briefing","conflicts","summary","kpis","volume","storage","referrers","orders","ref_changes","procedures","tat","unread","er","hl7_orders","demographics","insights","radiologists","rad_perf"]'::jsonb
         ELSE blocks || '["ref_changes","procedures","unread","er","hl7_orders","rad_perf"]'::jsonb END
 WHERE blocks @> '["briefing","conflicts","summary","kpis","volume","storage","referrers","orders","tat","demographics","insights","radiologists"]'::jsonb
   AND NOT jsonb_exists_any(blocks, ARRAY['ref_changes','procedures','unread','er','hl7_orders','rad_perf']);

UPDATE public.saved_reports
   SET filter_json = jsonb_set(filter_json, '{blocks}', CASE
         WHEN filter_json -> 'blocks' = '["briefing","conflicts","summary","kpis","volume","storage","referrers","orders","tat","demographics","insights","radiologists"]'::jsonb
         THEN '["briefing","conflicts","summary","kpis","volume","storage","referrers","orders","ref_changes","procedures","tat","unread","er","hl7_orders","demographics","insights","radiologists","rad_perf"]'::jsonb
         ELSE (filter_json -> 'blocks') || '["ref_changes","procedures","unread","er","hl7_orders","rad_perf"]'::jsonb END)
 WHERE base_report_id IS NULL
   AND filter_json -> 'blocks' @> '["briefing","conflicts","summary","kpis","volume","storage","referrers","orders","tat","demographics","insights","radiologists"]'::jsonb
   AND NOT jsonb_exists_any(filter_json -> 'blocks', ARRAY['ref_changes','procedures','unread','er','hl7_orders','rad_perf']);
