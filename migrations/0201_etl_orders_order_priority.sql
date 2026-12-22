-- Migration 0201: the RIS order priority on each worklist row. *** LAUMC BRANCH ONLY ***
--
-- The customer counts a study ordered Urgent as urgent, like an ER one (operator 2026-12-22):
-- every report's urgent / ER rule (utils/report_filters.er_study_sql: Reports 38, 41 Urgent,
-- 36's exclusion, the Super Report, critical results) adds "a RIS order of urgent or emergency
-- priority". Checked on production 22 Dec, orders since 2026-10-01: the priority is text on
-- SITE_WORKLIST.ORDER_PRIORITY, Routine 30,274, Urgent 10,101, blank 23. The PPS and SPS
-- priority keys are empty; ORDERS.PRIORITY_KEY points elsewhere.
--
-- ETL_JOBS/etl_orders.py carries it every night; ETL_JOBS/etl_orders.fill_order_priority fills
-- the rows loaded before, once (settings orders_priority_filled). Every site database runs this.

ALTER TABLE public.etl_orders ADD COLUMN IF NOT EXISTS order_priority VARCHAR(50);

-- rh.etl_orders is SELECT o.*, expanded when the view was made: rebuilt to show the new column.
SELECT rh_refresh_views();
