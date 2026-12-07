-- 0187_report_names_36_27.sql — two report cards renamed (operator, 2026-12-07, items 2A and 4A).
--
-- Report 36 holds every turnaround (TAT) of the radiologists and residents, ER studies apart
-- (they are on Report 38 since the same day): its card now says so.
-- Report 27 compares the HIS's orders, the RIS's orders and the PACS studies (its two tabs).
-- Runs on every site database (rule 10); report_template is each database's own.

UPDATE report_template
   SET report_name = 'Radiologist TAT & Reporting Analytics',
       long_description = 'Turnaround (TAT) per radiologist and resident from the PACS signatures, '
                       || 'time bands, the RIS / PACS / reading comparison, modality and patient wait, '
                       || 'workload and exams waiting to be read. ER studies are on Report 38.'
 WHERE report_id = 36;

UPDATE report_template
   SET report_name = 'HIS vs RIS vs PACS'
 WHERE report_id = 27;
