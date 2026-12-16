-- Report 30 (Patient Media Distribution) was removed from CHN together with the Patient CD
-- log, the Patient Portal, Scheduling and Revenue Intelligence (2026-12-16, code only).
--
-- The dashboard lists every base report, so the row left by 0031 would show a card that
-- opens nothing. The row itself stays: deleting it would cascade to saved reports and
-- access rights. No table of the removed modules is dropped.

UPDATE report_template
SET is_base = FALSE
WHERE report_id = 30;
