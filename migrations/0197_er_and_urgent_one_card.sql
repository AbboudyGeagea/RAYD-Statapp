-- Migration 0197: Reports 37 and 38 share one card (operator, 16 Dec 2026).
-- *** LAUMC BRANCH ONLY ***
--
-- Fewer cards in Clinical KPIs: the ER dashboard (38) and urgent emergent (37) are two buttons on
-- one card (templates/viewer_dashboard.html). Pages, licence entries and accesses stay as they are;
-- nothing is granted here. The card's star is Report 38's, so whoever starred 37 and may open 38
-- gets that star too; 37's own stays for an account that has only 37. users.favorites is a JSON
-- list kept as text (see 0196; CASE: the cast runs only after the pattern matched).

UPDATE users
   SET favorites = (favorites::jsonb || '38'::jsonb)::text
 WHERE CASE WHEN favorites ~ '^ *[[] *[0-9]+ *(, *[0-9]+ *)*[]] *$'
            THEN favorites::jsonb @> '37'::jsonb AND NOT favorites::jsonb @> '38'::jsonb
            ELSE FALSE END;

-- An ER exam is no longer only the PACS location (2026-12-11: the HIS's ordering units count too).
UPDATE report_template
   SET long_description = replace(long_description, '(patient location ER)',
                                  '(PACS location ER, or ordered from the emergency department)')
 WHERE report_id = 38;
