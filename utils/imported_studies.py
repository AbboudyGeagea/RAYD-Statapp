"""
utils/imported_studies.py
-------------------------
Imported (outside) studies: studies the PACS imported from another site, from a
patient CD for example. The CHN customer wants them out of every volume figure
and counted on their own.

The PACS gives every imported study an accession number that starts with
"Import-" (e.g. "Import-7C543AD421."). Measured on 2026-12-12: 50 such studies in
Oracle over 180 days, all with images, and 51 in etl_didb_studies over the same
window. The storing AE is NOT the marker: 'SVSM' also carries the PACS's own SR
objects and some local studies, and misses imports that came in through other AEs.

When an imported study is later matched to a CHN order, its accession changes to a
local one and from then on it counts as a CHN study (the user's decision). So the
test reads the current accession number and nothing is stored.

Storage figures (Report 29, the AI storage alert) keep imports in, because they do
take up disk, and show the imported share on its own.

The test compares a fixed 7-character prefix instead of using LIKE, so it holds no
'%' and can go into any SQL string unchanged, whatever the driver's paramstyle.
"""

PREFIX = "IMPORT-"


def imported_sql(alias="s"):
    """SQL that is TRUE for an imported study. alias=None uses the bare column."""
    col = f"{alias}.accession_number" if alias else "accession_number"
    return f"(UPPER(LEFT(COALESCE({col}, ''), 7)) = '{PREFIX}')"


def local_sql(alias="s"):
    """SQL that is TRUE for a study done at the site (not imported)."""
    return f"(NOT {imported_sql(alias)})"


def uid_sql(uid_expr, imported=False):
    """For queries without the accession column at hand (e.g. a report whose base
    SQL is stored in report_template): TRUE when the study with this study_db_uid is
    local (imported=False) or imported (imported=True). A uid missing from the table
    counts as local."""
    exists = (f"EXISTS (SELECT 1 FROM etl_didb_studies _imp "
              f"WHERE _imp.study_db_uid = {uid_expr} AND {imported_sql('_imp')})")
    return exists if imported else f"NOT {exists}"
