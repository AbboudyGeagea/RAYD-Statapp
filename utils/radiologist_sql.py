"""
utils/radiologist_sql.py
------------------------
Shared SQL fragments for every radiologist report count (Report 36's tables,
Report 25's addendum rate and coverage). Each fragment assumes etl_didb_studies
is aliased `s`; NOT_SR also needs MOD_JOIN (alias `m`) in the same query.

Rule: a report is counted on the day it was FINALIZED, not the study day.
  Study 01/01, final 03/01 -> not counted on 01/01; counted once on 03/01.
Every radiologist table must use these same fragments so their counts agree.

OT (customer, 2026-12-15): an OT study is one PACS holds only a scanned document for
(ETL Phase 2b). Report 36 and the Super Report's radiologist tables read it through
report_mod_join / REPORT_ONCE:
  - its modality is the one its procedure code usually has on studies with images
    (stays OT when the code has none);
  - it is left out when the same accession also has a final report on a study with
    images: that is one report, counted there.
"""

MOD_JOIN = ("LEFT JOIN aetitle_modality_map m "
            "ON UPPER(TRIM(s.original_storing_ae)) = UPPER(TRIM(m.aetitle))")

_RAD_BASE = ("COALESCE(NULLIF(TRIM(CONCAT(s.signing_physician_first_name,' ',"
             "s.signing_physician_last_name)),''),s.rep_final_signed_by,'Unknown')")

# Collapses migrated name variants to one canonical radiologist name
ALIAS_JOIN = ("LEFT JOIN physician_alias_map pam "
              "ON pam.dismissed = false "
              "AND pam.alias = COALESCE(NULLIF(TRIM(CONCAT(s.signing_physician_first_name,' ',"
              "s.signing_physician_last_name)),''),s.rep_final_signed_by)")

# Radiologist display name (needs ALIAS_JOIN)
RAD_NAME = "COALESCE(pam.canonical_name, " + _RAD_BASE + ")"

# Only finalized reports with a known radiologist
RAD_OK = (f"AND {RAD_NAME} NOT IN ('','Unknown')"
          f" AND s.rep_final_timestamp IS NOT NULL")

# Same as DATE(s.rep_final_timestamp) BETWEEN :start AND :end, but index-friendly
FINAL_IN_RANGE = ("s.rep_final_timestamp >= CAST(:start AS date) "
                  "AND s.rep_final_timestamp < CAST(:end AS date) + 1")

_IS_OT = "UPPER(TRIM(s.original_storing_ae)) = 'OT'"


def report_mod_join(map_join, *columns):
    """The alias `m` of a radiologist table, its modality being the report's real one (OT: see
    above). map_join: the AE-map join under the alias `m0`; columns: its other columns to keep."""
    keep = "".join(f", m0.{c}" for c in columns)
    return f"""{map_join}
        LEFT JOIN (
            SELECT DISTINCT ON (code) code, modality
            FROM (SELECT UPPER(TRIM(procedure_code)) AS code, study_modality AS modality, COUNT(*) AS n
                  FROM etl_didb_studies
                  WHERE study_modality NOT IN ('', 'OT', 'SR') AND procedure_code <> ''
                  GROUP BY 1, 2) by_code
            ORDER BY code, n DESC, modality
        ) usual ON {_IS_OT} AND usual.code = UPPER(TRIM(s.procedure_code))
        CROSS JOIN LATERAL (
            SELECT CASE WHEN {_IS_OT} THEN COALESCE(usual.modality, 'OT')
                        ELSE COALESCE(m0.modality, s.study_modality) END AS modality{keep}
        ) m"""


# MOD_JOIN for the queries that count final reports
REPORT_MOD_JOIN = report_mod_join(
    "LEFT JOIN aetitle_modality_map m0 "
    "ON UPPER(TRIM(s.original_storing_ae)) = UPPER(TRIM(m0.aetitle))", "exclude_from_stats")

# False for an OT study whose accession is already counted on a study with images. That study
# must be one a radiologist table counts (final, signer known), so no report is lost.
REPORT_ONCE = f"""NOT ({_IS_OT} AND NULLIF(TRIM(s.accession_number), '') IS NOT NULL AND EXISTS (
            SELECT 1 FROM etl_didb_studies d
            WHERE d.accession_number = s.accession_number
              AND d.study_db_uid <> s.study_db_uid
              AND d.study_modality NOT IN ('', 'OT', 'SR')
              AND d.rep_final_timestamp IS NOT NULL
              AND COALESCE(NULLIF(TRIM(CONCAT(d.signing_physician_first_name,' ',
                  d.signing_physician_last_name)),''), NULLIF(d.rep_final_signed_by,'')) IS NOT NULL))"""

# CTE: the display name of each PACS login, from the reports it signed in the last year. Logins
# are compared without the domain on both sides (DBUSTROS@DN = dbustros), as
# utils/tat_first_open.py does.
LOGIN_NAMES_CTE = f"""login_names AS (
            SELECT UPPER(SPLIT_PART(BTRIM(s.rep_final_signed_by), '@', 1)) AS login,
                   MODE() WITHIN GROUP (ORDER BY {RAD_NAME}) AS rad_name
            FROM etl_didb_studies s {ALIAS_JOIN}
            WHERE s.rep_final_signed_by IS NOT NULL
              AND s.rep_final_timestamp >= CURRENT_DATE - 365
              {RAD_OK}
            GROUP BY 1
        )"""

# SR = PACS-generated structured report, not a real study (needs MOD_JOIN)
NOT_SR = "COALESCE(m.modality, s.study_modality, '') != 'SR'"
