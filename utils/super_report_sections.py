"""
utils/super_report_sections.py — the data of the Super Report's blocks added on 15 Dec 2026.

Customer: the Super Report "can support much more data from different reports". Each function
gives one block's figures for one period and is called by routes/super_report._collect_data
only when its block is shown. They read the studies that function has already put in a
temporary table (source, where, params and the m / p joins it hands over), so the page's filters
apply as they do to every other figure, and imported studies stay out of the volumes.

  unread                    Report 36's backlog and Report 25's waiting time
  emergency                 the ER share and times, on the Super Report's own clock
  procedures                Report 22's exams, every code (changes need them all)
  radiologist_performance   Report 36's count, time and RVU with Report 25's addendum rate
  hl7_orders_without_study  Report 22's orphan orders
"""
from datetime import date, datetime

from sqlalchemy import text

from db import db
from utils.radiologist_sql import ALIAS_JOIN, LOGIN_NAMES_CTE, RAD_NAME, RAD_OK
from utils.tat_first_open import FIRST_OPEN_JOIN, READERS_CTE, TAT_MIN, audit_params

# Waiting time of an unread study, shortest first
WAIT_BUCKETS = ("lt24", "h24_48", "h48_72", "gt72")
# An order due in the period with no study: how long ago it was due
AGE_BUCKETS = ("today", "d1_2", "d3_7", "gt7")
# ER reports are counted against this many minutes (the ER page's default limit)
ER_LIMIT_MIN = 60


def _rows(sql, params=None):
    return [dict(r) for r in db.session.execute(text(sql), params or {}).mappings()]


def unread(src, where, params, mj, pj):
    """The period's studies still unread now: how long they have waited, by modality and by the
    radiologist PACS assigned them to.

    Unread = the PACS status, as on Reports 25 and 36 and the home page. It is today's status, so
    for a past period this is what is left of it, not what was unread then. Waiting time starts
    when the study reached PACS (insert_time; the study date, at midnight, when there is none).
    The clock is the app's (hospital time): the database container may run on UTC."""
    rows = _rows(f"""
        WITH {LOGIN_NAMES_CTE},
        unread AS (
            SELECT COALESCE(m.modality, s.study_modality, 'Unknown') AS modality, s.study_date,
                   s.assign_to_doctor AS raw_assignee,
                   NULLIF(UPPER(TRIM(SPLIT_PART(s.assign_to_doctor, '@', 1))), '') AS login,
                   EXTRACT(EPOCH FROM (CAST(:now AS timestamp)
                                       - COALESCE(s.insert_time, s.study_date::timestamp))) / 3600 AS hours
            FROM {src} s {mj} {pj}
            WHERE {where} AND s.study_status ILIKE '%unread%'
        )
        SELECT u.modality, COALESCE(pa.canonical_name, ln.rad_name, u.login) AS assignee,
               CASE WHEN u.hours <= 24 THEN 'lt24' WHEN u.hours <= 48 THEN 'h24_48'
                    WHEN u.hours <= 72 THEN 'h48_72' ELSE 'gt72' END AS bucket,
               COUNT(*) AS cnt, MIN(u.study_date) AS oldest
        FROM unread u
        LEFT JOIN physician_alias_map pa ON pa.dismissed = false AND pa.alias = u.raw_assignee
        LEFT JOIN login_names ln ON ln.login = u.login
        GROUP BY 1, 2, 3
    """, {**params, "now": datetime.now()})
    totals = dict.fromkeys(WAIT_BUCKETS, 0)
    mods, people = {}, {}
    for r in rows:
        n = int(r["cnt"])
        totals[r["bucket"]] += n
        m = mods.setdefault(r["modality"], {"modality": r["modality"], **dict.fromkeys(WAIT_BUCKETS, 0), "cnt": 0})
        m[r["bucket"]] += n
        m["cnt"] += n
        p = people.setdefault(r["assignee"], {"assignee": r["assignee"], "cnt": 0, "gt72": 0, "oldest": r["oldest"]})
        p["cnt"] += n
        p["gt72"] += n if r["bucket"] == "gt72" else 0
        p["oldest"] = min(p["oldest"], r["oldest"])
    today = date.today()
    for p in people.values():
        p["days"] = (today - p["oldest"]).days
        p["oldest"] = p["oldest"].isoformat()
    nobody = people.pop(None, None)
    return {
        "total": sum(totals.values()),
        "buckets": totals,
        "by_modality": sorted(mods.values(), key=lambda m: (-m["cnt"], m["modality"])),
        "by_assignee": sorted(people.values(), key=lambda p: (-p["cnt"], p["assignee"])),
        "not_assigned": nobody,
    }


def emergency(tat):
    """Emergency studies of the period, from sr_timed (study, modality, is_er, tat_min), whose
    times are the Turnaround block's: first open by a radiologist to the final report. tat: that
    block's figures, for the two medians, so the two blocks can never disagree."""
    mods = _rows("""
        SELECT modality, COUNT(*) AS total,
               COUNT(*) FILTER (WHERE is_er) AS cnt,
               COUNT(*) FILTER (WHERE is_er AND reported) AS reported,
               COUNT(tat_min) FILTER (WHERE is_er) AS timed,
               COUNT(*) FILTER (WHERE is_er AND tat_min <= :limit) AS in_limit
        FROM pg_temp.sr_timed GROUP BY 1 ORDER BY cnt DESC, 1
    """, {"limit": ER_LIMIT_MIN})

    def total(key):
        return sum(int(m[key] or 0) for m in mods)

    return {
        "total": total("cnt"), "all_studies": total("total"), "reported": total("reported"),
        "timed": total("timed"), "in_limit": total("in_limit"), "limit_min": ER_LIMIT_MIN,
        "median_tat_min": float(tat["er_median_tat_min"]) if tat["er_median_tat_min"] is not None else None,
        "non_er_median_tat_min": (float(tat["non_er_median_tat_min"])
                                  if tat["non_er_median_tat_min"] is not None else None),
        "by_modality": [m for m in mods if m["cnt"]],
    }


def procedures(src, where, params, mj, pj):
    """Every procedure code of the period's studies: its name, its usual modality, its studies.

    The name is the most common text of the code's orders, as on Report 36, else the one of
    Modality / Procedures. The modality is the one most of its studies have; OT (a scanned
    document only) is used when the code has no other."""
    rows = _rows(f"""
        SELECT UPPER(TRIM(s.procedure_code)) AS code,
               COALESCE(m.modality, s.study_modality, 'Unknown') AS modality, COUNT(*) AS cnt
        FROM {src} s {mj} {pj}
        WHERE {where} AND NULLIF(TRIM(s.procedure_code), '') IS NOT NULL
        GROUP BY 1, 2
    """, params)
    out, best = {}, {}
    for r in rows:
        n = int(r["cnt"])
        p = out.setdefault(r["code"], {"code": r["code"], "name": None, "modality": r["modality"], "cnt": 0})
        p["cnt"] += n
        rank = (r["modality"] != "OT", n, r["modality"])
        if rank > best.get(r["code"], (False, -1, "")):
            best[r["code"]] = rank
            p["modality"] = r["modality"]
    if out:
        names = {r["code"]: r["name"] for r in _rows("""
            WITH named AS MATERIALIZED (
                SELECT UPPER(TRIM(proc_id)) AS code, MODE() WITHIN GROUP (ORDER BY TRIM(proc_text)) AS name
                FROM etl_orders
                WHERE UPPER(TRIM(proc_id)) = ANY(:codes) AND NULLIF(TRIM(proc_text), '') IS NOT NULL
                GROUP BY 1
            ),
            mapped AS (
                SELECT UPPER(TRIM(procedure_code)) AS code, MIN(NULLIF(TRIM(procedure_name), '')) AS name
                FROM procedure_duration_map WHERE UPPER(TRIM(procedure_code)) = ANY(:codes) GROUP BY 1
            )
            SELECT code, COALESCE(n.name, mp.name) AS name FROM named n FULL JOIN mapped mp USING (code)
        """, {"codes": list(out)})}
        for code, p in out.items():
            p["name"] = names.get(code)
    return sorted(out.values(), key=lambda p: (-p["cnt"], p["code"]))


def radiologist_performance(src, where, params, mj, pj):
    """One line per radiologist: final reports, median time, RVU and addenda.

    src holds the reports of "Reports per radiologist" (by final date, a scanned document counted
    once), so the counts are that block's, Report 36's and Report 25's. A report with no radiologist
    open in the audit copy is counted, never timed."""
    rows = _rows(f"""
        WITH {READERS_CTE},
        rvu AS (
            SELECT UPPER(TRIM(procedure_code)) AS code, MAX(clinical_rvu) AS clinical_rvu
            FROM procedure_duration_map GROUP BY 1
        ),
        reports AS (
            SELECT {RAD_NAME} AS radiologist, {TAT_MIN} AS tat_min,
                   COALESCE(rvu.clinical_rvu, 1.0) AS rvu, COALESCE(s.rep_has_addendum, FALSE) AS addendum
            FROM {src} s {mj} {pj} {ALIAS_JOIN}
            LEFT JOIN rvu ON rvu.code = UPPER(TRIM(s.procedure_code))
            {FIRST_OPEN_JOIN}
            WHERE {where} {RAD_OK}
        )
        SELECT radiologist, COUNT(*) AS cnt, COUNT(tat_min) AS timed,
               ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY tat_min)::numeric, 1) AS median_tat_min,
               ROUND(SUM(rvu), 1) AS rvu, COUNT(*) FILTER (WHERE addendum) AS addenda
        FROM reports GROUP BY 1 ORDER BY cnt DESC, 1
    """, {**params, **audit_params(db.session)})
    for r in rows:
        r["median_tat_min"] = float(r["median_tat_min"]) if r["median_tat_min"] is not None else None
        r["rvu"] = float(r["rvu"] or 0)
    return rows


def hl7_orders_without_study(start, end, filters):
    """HL7 orders due in the period (scheduled date, else the day received) with no PACS study.

    An order is the last message of its accession, so a re-sent order counts once and a moved one
    on its new date (Report 22 counts messages). Cancelled orders are out, and so are orders linked
    to a study by hand and orders not due yet. Of the page's filters only modality and order
    modality apply: an order has none of the study's other fields. feed_from: the first order
    received; covered: the whole period is after it, so its figures can be compared."""
    feed_from = db.session.execute(text("SELECT MIN(received_at)::date FROM hl7_orders")).scalar()
    today = date.today()
    out = {"feed_from": feed_from.isoformat() if feed_from else None,
           "covered": bool(feed_from) and str(start) >= feed_from.isoformat(),
           "total": 0, "missing": 0, "by_modality": [], "by_age": dict.fromkeys(AGE_BUCKETS, 0)}
    if not feed_from:
        return out
    params = {"start": start, "end": end, "today": today}
    picks = ""
    for key in ("modality", "order_modality"):
        if filters.get(key):
            params[key] = [str(v).strip().upper() for v in filters[key]]
            picks += f" AND UPPER(TRIM(h.modality)) = ANY(:{key})"
    rows = _rows(f"""
        WITH due AS (
            SELECT h.accession_number, COALESCE(NULLIF(UPPER(TRIM(h.modality)), ''), 'Unknown') AS modality,
                   COALESCE(h.scheduled_datetime, h.received_at)::date AS due_on,
                   h.linked_accession_number IS NOT NULL OR h.linked_study_db_uid IS NOT NULL AS linked
            FROM hl7_orders h
            WHERE COALESCE(h.scheduled_datetime, h.received_at)::date
                  BETWEEN CAST(:start AS date) AND LEAST(CAST(:end AS date), CAST(:today AS date))
              AND COALESCE(h.order_status, '') <> 'CA' {picks}
              AND NOT EXISTS (SELECT 1 FROM hl7_orders later
                              WHERE later.accession_number = h.accession_number
                                AND h.accession_number <> '' AND later.id > h.id)
        )
        SELECT d.modality, CAST(:today AS date) - d.due_on AS days, COUNT(*) AS total,
               COUNT(*) FILTER (WHERE NOT d.linked AND NOT EXISTS (
                   SELECT 1 FROM etl_didb_studies s WHERE s.accession_number = d.accession_number
                     AND d.accession_number <> '')) AS missing
        FROM due d GROUP BY 1, 2
    """, params)
    mods = {}
    for r in rows:
        total, missing, days = int(r["total"]), int(r["missing"]), int(r["days"])
        out["total"] += total
        out["missing"] += missing
        out["by_age"]["today" if days <= 0 else "d1_2" if days <= 2 else "d3_7" if days <= 7 else "gt7"] += missing
        m = mods.setdefault(r["modality"], {"modality": r["modality"], "total": 0, "cnt": 0})
        m["total"] += total
        m["cnt"] += missing
    out["by_modality"] = sorted((m for m in mods.values() if m["cnt"]), key=lambda m: (-m["cnt"], m["modality"]))
    return out
