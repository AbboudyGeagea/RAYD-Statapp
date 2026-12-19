"""
utils/super_report_analysis.py — the Super Report's written analysis, by rules (to-do item 42).

Operator, 24-26 Nov 2026: a weekly analysis like the one written by hand on the 16-22 Nov
export, done by RAYD itself (no AI, nothing leaves the server). It replaces the older narrative,
which measured against fixed targets and missed what mattered (its storage alert fired every
week; it named neither the growth nor who drove it, nor the residents' reports).

Rules (memory "show real changes"): every figure against the comparison period, real counts
first, then the change in %; a change of 10 % or more is named, up or down, and never called
"normal"; a base under 10 is a count difference ("+37", not "+3700 %"); each change says what
drives it. Data checks found on the export are written where they apply (no emergency
patient class, reports that could not be timed).

CHN (ported from LAUMC 2026-11-30): PACS data only. LAUMC's RIS sections (scheduling lead time,
device utilization), CRN, residents and wet reads are left out; so is "Devices", since CHN's AE
title is the modality group (CLAUDE.md convention 3). Turnaround is CHN's: first open by a
radiologist to the final report (utils/tat_first_open.py).

Output: the narrative's section format the page already draws ({icon, color, title, bullets}),
"In three lines" first and "To act on this week" last; Clinical Insights (signals) kept for
its own card. Only the blocks shown are written about (utils/super_report_blocks.py).
"""
from contextvars import ContextVar
from datetime import date

from utils import super_report_blocks as sr_blocks

# "No comparison" (customer, 2026-12-19): analyse() run with no comparison period writes the
# period alone. change() then gives no change text and _changes() no list, so no sentence reads a
# figure against an empty period ("new", "Up: ..."). Per thread/request, set by analyse().
_COMPARE = ContextVar("super_report_compare", default=True)


# ── numbers ─────────────────────────────────────────────────────────────────────

def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def count(v):
    n = num(v)
    return f"{int(round(n)):,}" if n is not None else "—"


def pct_change(cur, prev):
    c, p = num(cur), num(prev)
    if c is None or not p:
        return None
    return (c - p) / p * 100


def _pct_text(p):
    if abs(p) < 10:
        return f"{p:+.1f} %"
    return f"{p:+.0f} %"


def change(cur, prev, unit=""):
    """'+207, +18 %' / '+37' (a base under 10) / 'new' / 'no change' / ''."""
    c, p = num(cur), num(prev)
    if c is None or p is None or not _COMPARE.get():
        return ""
    if p == 0:
        return "new" if c else "no change"
    d = c - p
    if d == 0:
        return "no change"
    if abs(p) < 10:
        return f"{d:+,.0f}{unit}"
    return f"{d:+,.0f}{unit}, {_pct_text(pct_change(c, p))}"


def notable(cur, prev):
    """A change worth naming: 10 % or more on a base of 10; 5 or more on a smaller base."""
    c, p = num(cur) or 0, num(prev) or 0
    if p >= 10:
        return abs(pct_change(c, p)) >= 10
    return abs(c - p) >= 5


def with_change(cur, prev, unit="", noun=""):
    """'1,358 studies (+207, +18 %)': the count, its noun, then the change."""
    ch = change(cur, prev, unit)
    return f"{count(cur)}{unit}" + (f" {noun}" if noun else "") + (f" ({ch})" if ch else "")


def dur(minutes):
    m = num(minutes)
    if not m:
        return "—"
    return f"{m / 60:.1f} h" if m >= 120 else f"{m:.0f} min"


def pts(cur, prev):
    c, p = num(cur), num(prev)
    if c is None:
        return "—"
    if p is None:
        return f"{c:g} %"
    return f"{c:g} % ({p:g} % before)"


def dmy(d):
    try:
        return date.fromisoformat(str(d)[:10]).strftime("%d/%m/%Y")
    except ValueError:
        return str(d)


def _by(rows, key, val="cnt"):
    out = {}
    for r in rows or []:
        k = r.get(key)
        if k is not None:
            out[k] = out.get(k, 0) + (num(r.get(val)) or 0)
    return out


def _changes(cur_map, prev_map, limit=5):
    """Notable changes of a {name: count} pair, largest first: (ups, downs, how many more)."""
    if not _COMPARE.get():
        return [], [], 0
    rows = []
    for k in set(cur_map) | set(prev_map):
        c, p = cur_map.get(k, 0), prev_map.get(k, 0)
        if notable(c, p):
            rows.append((k, c, p, c - p))
    rows.sort(key=lambda r: -abs(r[3]))
    ups = [r for r in rows if r[3] > 0]
    downs = [r for r in rows if r[3] < 0]
    more = max(len(ups) - limit, 0) + max(len(downs) - limit, 0)
    return ups[:limit], downs[:limit], more


def _list(rows, unit=""):
    return ", ".join(f"{k} {count(c)}{unit} ({change(c, p, unit)})" for k, c, p, _ in rows)


# ── the two periods side by side ────────────────────────────────────────────────

def procedure_changes(cur, prev):
    """Every procedure of either period, [{code, name, modality, cur, prev}], the most done first."""
    rows = {}
    for side, data in (("cur", cur), ("prev", prev)):
        for r in (data or {}).get("procedures") or []:
            row = rows.setdefault(r["code"], {"code": r["code"], "name": r.get("name"),
                                              "modality": r.get("modality"), "cur": 0, "prev": 0})
            row[side] = int(num(r.get("cnt")) or 0)
            row["name"] = row["name"] or r.get("name")
    return sorted(rows.values(), key=lambda r: (-r["cur"], -r["prev"], r["code"]))


def referrer_changes(cur, prev):
    """The referring physicians whose studies changed (notable), largest change first:
    new = none in the comparison period, stopped = none now. Read from the full lists, never from
    the 30 shown: a physician who leaves those has not stopped."""
    now, before = (_by((d or {}).get("physicians_all"), "physician") for d in (cur, prev))
    out = {"new": [], "stopped": [], "more": [], "less": [],
           "senders": len(now), "senders_prev": len(before)}
    for name in set(now) | set(before):
        c, p = int(now.get(name, 0)), int(before.get(name, 0))
        if not notable(c, p):
            continue
        kind = "new" if not p else "stopped" if not c else "more" if c > p else "less"
        out[kind].append({"physician": name, "cur": c, "prev": p})
    for kind in ("new", "stopped", "more", "less"):
        out[kind].sort(key=lambda r: (-abs(r["cur"] - r["prev"]), r["physician"]))
    return out


def compare_periods(cur, prev):
    """What the page draws from both periods at once; None for a block that is hidden.
    prev None (no comparison): the procedures of the period alone, and no referrer changes."""
    has_procs = (cur or {}).get("procedures") is not None
    return {"procedures": procedure_changes(cur, prev or {}) if has_procs else None,
            "referrers": referrer_changes(cur, prev) if prev is not None else None}


def procedure_label(r):
    return f"{r['name']} ({r['code']})" if r.get("name") else str(r["code"])


# ── the analysis ────────────────────────────────────────────────────────────────

SECTION_STYLE = {
    "In three lines": ("bi-stars", "#fbbf24"),
    "Volume": ("bi-graph-up", "#34d399"),
    "Referring physicians": ("bi-person-badge", "#a78bfa"),
    "Procedures": ("bi-list-check", "#818cf8"),
    "Reporting": ("bi-clock-history", "#f59e0b"),
    "Unread studies": ("bi-hourglass-split", "#f87171"),
    "Emergency": ("bi-activity", "#fb7185"),
    "Radiologists": ("bi-person-check", "#60a5fa"),
    "Orders": ("bi-clipboard2-pulse", "#fb923c"),
    "Orders without a study": ("bi-clipboard2-x", "#38bdf8"),
    "Storage": ("bi-hdd-stack", "#2dd4bf"),
    "Patients": ("bi-people", "#f472b6"),
    "To act on this week": ("bi-check2-square", "#fbbf24"),
}


class _Analysis:
    def __init__(self, cur, prev, period, blocks):
        self.cur, self.prev, self.period = cur or {}, prev or {}, period or {}
        self.blocks = set(sr_blocks.clean(blocks))
        self.sections = []           # (title, bullets)
        self.actions = []            # (priority, text, why)
        self.headline = {}           # what the three lines may say

    def on(self, *keys):
        return any(k in self.blocks for k in keys)

    def add(self, title, bullets):
        bullets = [b for b in bullets if b]
        if bullets:
            self.sections.append((title, bullets))

    def act(self, priority, text, why=""):
        self.actions.append((priority, text, why))

    def c(self, *path, prev=False, default=None):
        node = self.prev if prev else self.cur
        for p in path:
            node = (node or {}).get(p) if isinstance(node, dict) else None
        return default if node is None else node

    # ── volume ──
    def volume(self):
        s, ps = self.c("kpis", "total_studies"), self.c("kpis", "total_studies", prev=True)
        pt, ppt = self.c("kpis", "total_patients"), self.c("kpis", "total_patients", prev=True)
        bullets = [f"{with_change(s, ps, noun='studies')} for {with_change(pt, ppt, noun='patients')}."]
        self.headline["studies"] = (s, ps, pt, ppt)

        days = self.c("daily_series", default=[])
        pdays = self.c("daily_series", prev=True, default=[])

        def split(rows):
            wk = we = 0
            for r in rows:
                try:
                    d = date.fromisoformat(str(r["date"])[:10])
                except (KeyError, ValueError):
                    continue
                if d.weekday() < 5:
                    wk += num(r.get("cnt")) or 0
                else:
                    we += num(r.get("cnt")) or 0
            return wk, we
        wk, we = split(days)
        pwk, pwe = split(pdays)
        if (wk or pwk) and (we or pwe):
            bullets.append(f"Monday to Friday {with_change(wk, pwk)}; Saturday and Sunday {with_change(we, pwe)}.")
        if days:
            top = max(days, key=lambda r: num(r.get("cnt")) or 0)
            bullets.append(f"Busiest day: {dmy(top['date'])}, {count(top['cnt'])} studies.")

        mods = _by(self.c("modality_series", default=[]), "modality")
        pmods = _by(self.c("modality_series", prev=True, default=[]), "modality")
        ups, downs, more = _changes(mods, pmods)
        if ups:
            bullets.append(f"Up: {_list(ups)}.")
        if downs:
            bullets.append(f"Down: {_list(downs)}.")
        total_d = (num(s) or 0) - (num(ps) or 0)
        movers = ups if total_d > 0 else downs
        if total_d and movers and abs(movers[0][3]) >= 0.4 * abs(total_d) and abs(total_d) >= 10:
            k, _, _, d = movers[0]
            word = "extra" if total_d > 0 else "missing"
            bullets.append(f"{k} accounts for {count(abs(d))} of the {count(abs(total_d))} {word} studies.")
            self.headline["driver"] = (k, abs(d), abs(total_d), word)
        self.add("Volume", bullets)

    # ── referring physicians ──
    def referrers(self):
        cur = _by(self.c("physicians_all", default=[]), "physician")
        prev = _by(self.c("physicians_all", prev=True, default=[]), "physician")
        if not cur:
            return
        ups, downs, more = _changes(cur, prev, limit=4)
        bullets = []
        top = sorted(cur.items(), key=lambda kv: -kv[1])[:3]
        bullets.append("Most studies: " + ", ".join(f"{k} {count(v)}" for k, v in top) + ".")
        up_shown, down_shown = ups, downs
        if self.on("ref_changes"):           # those new or gone have their own lines below
            both = set(cur) & set(prev)
            up_shown, down_shown, more = _changes({k: cur[k] for k in both}, {k: prev[k] for k in both}, limit=4)
        if up_shown:
            bullets.append(f"Up: {_list(up_shown)}.")
        if down_shown:
            bullets.append(f"Down: {_list(down_shown)}.")
        s, ps = num(self.c("kpis", "total_studies")) or 0, num(self.c("kpis", "total_studies", prev=True)) or 0
        gain = sum(r[3] for r in ups[:3])
        if s > ps and gain >= 0.5 * (s - ps) and len(ups) >= 2:
            who = ", ".join(r[0] for r in ups[:3])
            if gain <= s - ps:
                bullets.append(f"{who} account for {count(gain)} of the {count(s - ps)} extra studies.")
            else:                    # their rise is larger than the whole: others sent fewer
                bullets.append(f"{who} sent {count(gain)} more studies, more than the "
                               f"{count(s - ps)} extra in all: others sent fewer.")
        if more:
            bullets.append(f"{more} more referring physicians changed by 10 % or more.")
        if self.on("ref_changes") and _COMPARE.get():
            changes = referrer_changes(self.cur, self.prev)

            def names(kind, side):
                rows = changes[kind]
                extra = f" and {len(rows) - 4} more" if len(rows) > 4 else ""
                return ", ".join(f"{r['physician']} {count(r[side])}" for r in rows[:4]) + extra
            if changes["new"]:
                bullets.append(f"Sending now, none before: {names('new', 'cur')}.")
            if changes["stopped"]:
                bullets.append(f"Sent before, none now: {names('stopped', 'prev')}.")
                big = changes["stopped"][0]
                if big["prev"] >= 20:
                    self.act(3, f"{big['physician']} sent no study, after {count(big['prev'])} before.")
        self.add("Referring physicians", bullets)

    # ── procedures ──
    def procedures(self):
        rows = procedure_changes(self.cur, self.prev)
        top = [r for r in rows if r["cur"]][:5]
        if not top:
            return
        label = {r["code"]: procedure_label(r) for r in rows}
        ups, downs, more = _changes({label[r["code"]]: r["cur"] for r in rows},
                                    {label[r["code"]]: r["prev"] for r in rows}, limit=4)
        bullets = ["Most frequent: " + ", ".join(f"{procedure_label(r)} {count(r['cur'])}" for r in top) + "."]
        if ups:
            bullets.append(f"Up: {_list(ups)}.")
        if downs:
            bullets.append(f"Down: {_list(downs)}.")
        if more:
            bullets.append(f"{more} more procedures changed by 10 % or more.")
        self.add("Procedures", bullets)

    # ── reporting ──
    def reporting(self):
        t, pt_ = self.c("tat", default={}), self.c("tat", prev=True, default={})
        s, ps = num(self.c("kpis", "total_studies")) or 0, num(self.c("kpis", "total_studies", prev=True)) or 0
        rep, prep = num(t.get("reported_count")) or 0, num(pt_.get("reported_count")) or 0
        bullets = []
        if s:
            share = rep / s * 100
            pshare = (prep / ps * 100) if ps else None
            bullets.append(f"{count(rep)} of {count(s)} studies reported ({share:.1f} %"
                           + (f"; {pshare:.1f} % before)." if pshare is not None else ")."))
        med, pmed = num(t.get("median_tat_min")), num(pt_.get("median_tat_min"))
        if med:
            ch = pct_change(med, pmed)
            bullets.append(f"Median time from the first open by a radiologist to the final report: {dur(med)}"
                           + (f" ({dur(pmed)} before, {_pct_text(ch)})." if ch is not None else "."))
            self.headline["tat"] = (med, pmed)
        timed = num(t.get("timed_count")) or 0
        if rep and timed < rep:
            bullets.append(f"{count(rep - timed)} of {count(rep)} final reports could not be timed (no radiologist "
                           "open in the PACS audit copy before the final): counted, not in the times.")
        mods = {r["modality"]: r for r in t.get("by_modality") or []}
        pmods = {r["modality"]: r for r in pt_.get("by_modality") or []}
        slower, faster = [], []
        for m, r in mods.items():
            p = pmods.get(m)
            if not p or (num(r.get("cnt")) or 0) < 5 or (num(p.get("cnt")) or 0) < 5:
                continue
            ch = pct_change(r.get("median_tat_min"), p.get("median_tat_min"))
            if ch is None or abs(ch) < 10:
                continue
            (slower if ch > 0 else faster).append((m, r, p, ch))
        slower.sort(key=lambda x: -x[3])
        faster.sort(key=lambda x: x[3])
        if slower:
            bullets.append("Slower: " + ", ".join(f"{m} {dur(r['median_tat_min'])} (from {dur(p['median_tat_min'])})"
                                                 for m, r, p, _ in slower[:4]) + ".")
            for m, r, p, _ in slower[:2]:
                if (num(r.get("cnt")) or 0) >= 10:
                    self.act(1, f"{m} reporting takes {dur(r['median_tat_min'])}, from {dur(p['median_tat_min'])}.",
                             f"{count(r['cnt'])} studies.")
        if faster:
            bullets.append("Faster: " + ", ".join(f"{m} {dur(r['median_tat_min'])} (from {dur(p['median_tat_min'])})"
                                                 for m, r, p, _ in faster[:4]) + ".")
        slowest = sorted(mods.values(), key=lambda r: -(num(r.get("median_tat_min")) or 0))[:3]
        if slowest:
            bullets.append("Slowest now: " + ", ".join(f"{r['modality']} {dur(r['median_tat_min'])}" for r in slowest) + ".")
        if rep and not num(t.get("er_reported_count")) and not self.c("er", "total"):
            classes = [str(r.get("class")) for r in self.c("demographics", "pc_breakdown", default=[]) if r.get("class")]
            seen = f" (classes seen: {', '.join(classes[:6])})" if classes else ""
            bullets.append(f"No study carries an emergency patient class{seen}: see the ER dashboard for emergency studies.")
        self.add("Reporting", bullets)

    # ── unread ──
    def unread(self):
        u = self.c("unread")
        if u is None:
            return
        total, s = u["total"], num(self.c("kpis", "total_studies")) or 0
        if not total:
            self.add("Unread studies", ["No study of the period is still unread."])
            return
        b = u["buckets"]
        mods = ", ".join(f"{m['modality']} {count(m['cnt'])}" for m in u["by_modality"][:4])
        bullets = [f"{count(total)} studies are unread now" + (f", {total / s * 100:.1f} % of the period." if s else "."),
                   f"Waiting: up to 24 hours {count(b['lt24'])}; 24 to 48 hours {count(b['h24_48'])}; "
                   f"48 to 72 hours {count(b['h48_72'])}; more than 72 hours {count(b['gt72'])}.",
                   f"By modality: {mods}."]
        people = ", ".join(f"{p['assignee']} {count(p['cnt'])}" for p in u["by_assignee"][:4])
        nobody = (u.get("not_assigned") or {}).get("cnt")
        if people:
            bullets.append(f"Assigned to: {people}" + (f"; {count(nobody)} to nobody." if nobody else "."))
        elif nobody:
            bullets.append("None is assigned to a radiologist.")
        old = self.c("unread", "total", prev=True)
        if old:
            bullets.append(f"Still unread from the comparison period: {count(old)}.")
        if b["gt72"] >= 10:
            worst = sorted(u["by_modality"], key=lambda m: -m["gt72"])[:2]
            self.act(2, f"{count(b['gt72'])} studies have waited more than 72 hours to be read.",
                     "Most: " + ", ".join(f"{m['modality']} {count(m['gt72'])}" for m in worst if m["gt72"]) + ".")
        self.add("Unread studies", bullets)

    # ── emergency ──
    def emergency(self):
        e, pe = self.c("er"), self.c("er", prev=True, default={})
        if e is None:
            return
        if not e["total"]:
            if not self.on("tat"):           # the Reporting section says it otherwise
                self.add("Emergency", ["No study carries an emergency patient class."])
            return

        def share(d, part, whole):
            return round(num(d.get(part)) / num(d.get(whole)) * 100, 1) if num(d.get(whole)) else None
        bullets = [f"{with_change(e['total'], pe.get('total'), noun='emergency studies')}: "
                   f"{pts(share(e, 'total', 'all_studies'), share(pe, 'total', 'all_studies'))} of all studies.",
                   "By modality: " + ", ".join(f"{m['modality']} {count(m['cnt'])}" for m in e["by_modality"][:4]) + "."]
        if e["median_tat_min"] is not None:
            other = e["non_er_median_tat_min"]
            bullets.append(f"Median time from the first open to the final report: {dur(e['median_tat_min'])}"
                           + (f", against {dur(other)} for the other studies." if other is not None else "."))
        if e["timed"]:
            now, before = share(e, "in_limit", "timed"), share(pe, "in_limit", "timed")
            bullets.append(f"Final within {e['limit_min']} minutes: {count(e['in_limit'])} of {count(e['timed'])} "
                           f"timed reports, {pts(now, before)}.")
            if before is not None and before - now >= 10 and e["timed"] >= 20:
                self.act(1, f"{now:g} % of emergency reports are final within {e['limit_min']} minutes, "
                            f"from {before:g} %.")
        self.add("Emergency", bullets)

    # ── radiologists ──
    def performance(self):
        """The bullets of the Radiologist performance block (RVU and addenda are in its table)."""
        rows, prows = self.c("rad_perf", default=[]), self.c("rad_perf", prev=True, default=[])
        if not rows:
            return []
        bullets = []
        if not self.on("radiologists"):
            bullets.append("Most reports: " + ", ".join(f"{r['radiologist']} {count(r['cnt'])}" for r in rows[:3]) + ".")
        timed = sorted((r for r in rows if r["timed"] >= 20), key=lambda r: r["median_tat_min"])
        if len(timed) >= 2:
            bullets.append(f"Median from the first open to the final report, over radiologists with 20 timed reports: "
                           f"from {dur(timed[0]['median_tat_min'])} ({timed[0]['radiologist']}) "
                           f"to {dur(timed[-1]['median_tat_min'])} ({timed[-1]['radiologist']}).")
        n, add = sum(r["cnt"] for r in rows), sum(r["addenda"] for r in rows)
        pn, padd = sum(r["cnt"] for r in prows), sum(r["addenda"] for r in prows)
        if add or padd:
            bullets.append(f"{count(add)} of {count(n)} reports have an addendum: "
                           f"{pts(round(add / n * 100, 1), round(padd / pn * 100, 1) if pn else None)}.")
        return bullets

    def people(self):
        bullets = []
        if self.on("radiologists"):
            cur = _by(self.c("rad_matrix", "by_modality", default=[]), "radiologist")
            prev = _by(self.c("rad_matrix", "by_modality", prev=True, default=[]), "radiologist")
            if cur:
                ups, downs, more = _changes(cur, prev, limit=4)
                top = sorted(cur.items(), key=lambda kv: -kv[1])[:3]
                bullets.append("Most reports: " + ", ".join(f"{k} {count(v)}" for k, v in top) + ".")
                if ups:
                    bullets.append(f"Up: {_list(ups)}.")
                if downs:
                    bullets.append(f"Down: {_list(downs)}.")
                    k, c, p, d = downs[0]
                    if p >= 50 and c <= 0.6 * p:
                        self.act(3, f"{k}'s reports fell to {count(c)}, from {count(p)}.",
                                 "Approvals still pending, or an absence.")
                if more:
                    bullets.append(f"{more} more changed by 10 % or more.")
        if self.on("rad_perf"):
            bullets += self.performance()
        self.add("Radiologists", bullets)

    # ── orders ──
    def orders(self):
        o, po = self.c("orders", default={}) or {}, self.c("orders", prev=True, default={}) or {}
        if not num(o.get("total")):
            return
        missing = (num(o.get("total")) or 0) - (num(o.get("fulfilled")) or 0)
        pmissing = (num(po.get("total")) or 0) - (num(po.get("fulfilled")) or 0)
        bullets = [f"{with_change(o.get('total'), po.get('total'), noun='orders')}; "
                   f"{num(o.get('fulfillment_pct')) or 0:g} % became a study"
                   + (f" ({num(po.get('fulfillment_pct')):g} % before)." if num(po.get("fulfillment_pct")) is not None else "."),
                   f"{with_change(missing, pmissing, noun='orders')} without a study."]
        b = o.get("breakdown") or {}
        if missing and b:
            parts = [(b.get("cancelled"), "cancelled"),
                     (b.get("other_study"), "the patient's study that day is under another order"),
                     (b.get("candidates"), "a study of the patient not linked (candidates to link)"),
                     (b.get("no_study"), "no study within a day")]
            bullets.append("Of those: " + "; ".join(f"{count(n)} {what}" for n, what in parts if n) + ".")
            if b.get("cancelled_with_study"):
                bullets.append(f"{count(b['cancelled_with_study'])} cancelled orders have a study attached.")
        if missing >= 10 and pmissing and pct_change(missing, pmissing) >= 10:
            self.act(4, f"{count(missing)} orders did not become a study ({change(missing, pmissing)}).",
                     "Check Report 27 for orders the PACS never received.")
        self.add("Orders", bullets)

    def hl7_orders(self):
        o, po = self.c("hl7_orders"), self.c("hl7_orders", prev=True, default={})
        if o is None:
            return
        if not o["total"]:
            self.add("Orders without a study", ["No HL7 order was due in this period"
                     + (f": the feed starts on {dmy(o['feed_from'])}." if o["feed_from"] and not o["covered"] else ".")])
            return
        before = po if po.get("covered") else {}
        ages = o["by_age"]
        bullets = [f"{with_change(o['missing'], before.get('missing'))} of {count(o['total'])} HL7 orders have no study "
                   f"in PACS ({o['missing'] / o['total'] * 100:.1f} %)."]
        if o["missing"]:
            bullets.append("By modality: " + ", ".join(f"{m['modality']} {count(m['cnt'])}" for m in o["by_modality"][:4]) + ".")
            bullets.append(f"Due today {count(ages['today'])}; 1 to 2 days ago {count(ages['d1_2'])}; "
                           f"3 to 7 days ago {count(ages['d3_7'])}; more than 7 days ago {count(ages['gt7'])}.")
        if not o["covered"]:
            bullets.append(f"HL7 orders reach RAYD since {dmy(o['feed_from'])}: the days before have none.")
        self.add("Orders without a study", bullets)

    # ── storage ──
    def storage(self):
        st, pst = self.c("storage", default={}) or {}, self.c("storage", prev=True, default={}) or {}
        gb, pgb = num(st.get("total_gb")), num(pst.get("total_gb"))
        if gb is None:
            return
        if not gb:                   # no image sizes copied for the period, not an empty archive
            self.add("Storage", ["No image sizes for this period yet: storage cannot be measured."])
            return
        ch = pct_change(gb, pgb)
        bullets = [f"{gb:,.1f} GB stored" + (f" ({_pct_text(ch)})" if ch is not None else "")
                   + f", {num(st.get('avg_gb_per_day')) or 0:,.1f} GB a day."]
        img, pimg = self.c("kpis", "total_images"), self.c("kpis", "total_images", prev=True)
        s_ch = pct_change(self.c("kpis", "total_studies"), self.c("kpis", "total_studies", prev=True))
        i_ch = pct_change(img, pimg)
        if s_ch is not None and i_ch is not None and (s_ch > 0) != (i_ch > 0) and max(abs(s_ch), abs(i_ch)) >= 5:
            bullets.append(f"Images {_pct_text(i_ch)} while studies {_pct_text(s_ch)}: the modality mix changed.")
        mods = {r["modality"]: num(r.get("gb")) or 0 for r in st.get("by_modality") or []}
        pmods = {r["modality"]: num(r.get("gb")) or 0 for r in pst.get("by_modality") or []}
        moved = [(m, v, pmods[m]) for m, v in mods.items() if pmods.get(m, 0) >= 1 and abs(pct_change(v, pmods[m])) >= 10]
        if moved:
            bullets.append("By modality: " + ", ".join(f"{m} {v:,.1f} GB ({_pct_text(pct_change(v, p))})" for m, v, p in moved) + ".")
        self.add("Storage", bullets)

    # ── patients ──
    def patients(self):
        d, pd = self.c("demographics", default={}) or {}, self.c("demographics", prev=True, default={}) or {}
        parts = [f"{label} {with_change(d.get(key), pd.get(key))}"
                 for label, key in (("Outpatients", "outpatient"), ("inpatients", "inpatient"),
                                    ("women", "female"), ("men", "male"))
                 if num(d.get(key))]
        if parts:
            self.add("Patients", ["; ".join(parts) + "."])

    # ── the three lines ──
    def three_lines(self):
        lines = []
        if "studies" in self.headline:
            s, ps, pt, ppt = self.headline["studies"]
            ch = pct_change(s, ps)
            word = ("A busier period" if ch is not None and ch >= 10 else
                    "A quieter period" if ch is not None and ch <= -10 else "")
            text = (f"{word}: " if word else "") + \
                f"{with_change(s, ps, noun='studies')} for {with_change(pt, ppt, noun='patients')}"
            if "driver" in self.headline:
                k, d, total, w = self.headline["driver"]
                text += f"; {k} accounts for {count(d)} of the {count(total)} {w} studies"
            lines.append(text + ".")
        if "tat" in self.headline:
            med, pmed = self.headline["tat"]
            ch = pct_change(med, pmed)
            text = f"Median turnaround {dur(med)}" + (f" ({dur(pmed)} before, {_pct_text(ch)})" if ch is not None else "")
            lines.append(text + ".")
        for _, text, _why in sorted(self.actions, key=lambda a: a[0]):
            if len(lines) >= 3:
                break
            if not text.startswith("Read this period"):
                lines.append(text)
        return lines[:3]

    def run(self):
        if self.on("volume", "kpis", "summary"):
            self.volume()
        if self.on("referrers", "ref_changes"):
            self.referrers()
        if self.on("procedures"):
            self.procedures()
        if self.on("tat"):
            self.reporting()
        if self.on("unread"):
            self.unread()
        if self.on("er"):
            self.emergency()
        if self.on("radiologists", "rad_perf"):
            self.people()
        if self.on("orders"):
            self.orders()
        if self.on("hl7_orders"):
            self.hl7_orders()
        if self.on("storage"):
            self.storage()
        if self.on("demographics"):
            self.patients()
        out = []
        three = self.three_lines()
        if three:
            out.append(("In three lines", three))
        out += self.sections
        acts = sorted(self.actions, key=lambda a: a[0])[:6]
        if acts:
            out.append(("To act on this week", [f"{t} {w}".strip() for _, t, w in acts]))
        return [{"icon": SECTION_STYLE.get(t, ("bi-dot", "#94a3b8"))[0],
                 "color": SECTION_STYLE.get(t, ("bi-dot", "#94a3b8"))[1],
                 "title": t, "bullets": b} for t, b in out]


def analyse(cur, prev, period=None, blocks=None):
    """The analysis as narrative sections. period: {'start', 'end', 'cmp_start', 'cmp_end'};
    blocks: the blocks shown (None: all). prev None: no comparison period, the period alone."""
    token = _COMPARE.set(prev is not None)
    try:
        return _Analysis(cur, prev, period, blocks).run()
    finally:
        _COMPARE.reset(token)
