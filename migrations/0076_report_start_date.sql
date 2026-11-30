-- Migration 0076: one start date for every report's date filter (ported from LAUMC 0149)
--
-- A global "report start date", 2026-01-01, editable on the ETL Control Room, used as the
-- starting value of every report's date filter. Users can still pick earlier dates; it
-- only spares them changing the start date each time. Until now every report started on
-- the ETL go-live date. Read by db.get_report_start_date().
--
-- A value already set on the ETL Control Room is kept.

INSERT INTO settings (key, value)
VALUES ('report_start_date', '2026-01-01')
ON CONFLICT (key) DO NOTHING;
