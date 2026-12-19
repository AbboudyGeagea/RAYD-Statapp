"""
utils/super_report_blocks.py — the Super Report's blocks (to-do items 42 and 43, 26 Nov 2026).

One list says what the page is made of: each block's key (the page's data-block, a preset's
"blocks", an email schedule's ticks, item 44's PDF sections), its label in plain words, and the
data sections of routes/super_report._collect_data it needs. A block the user hides is neither
queried nor written about: the analysis (utils/super_report_analysis.py) covers the blocks shown.

Sections not named by any block (kpis, orders, storage, volume, physicians, demographics, the
daily and modality series) are cheap and always computed; the slow ones run only for a block
that needs them.

CHN (ported from LAUMC 2026-11-30): LAUMC's sites, CRN, device utilization, schedule lead time
(RIS) and resident wet reads blocks are left out; CHN has no source for them.

CHN's own, 15 Dec 2026 (customer: "it can support much more data from different reports"):
ref_changes and procedures (Report 22), unread and rad_perf (Reports 36 and 25), er (ER
dashboard) and hl7_orders (Report 22's orphan orders). Migration 0082 added them to the saved
lists that held every block there was; a list with a block left out is the user's choice.
"""

# (key, label, data sections it needs beyond the cheap ones)
BLOCKS = (
    ('briefing', 'Daily briefing', ()),                       # its own request (last 30/90 days, YTD)
    ('conflicts', 'Conflict patients', ()),                   # its own request
    ('summary', 'Executive summary', ()),                     # the analysis of the blocks shown
    ('kpis', 'Key figures', ('er_delayed',)),
    ('volume', 'Volume and trends', ()),
    ('storage', 'Storage and images', ()),
    ('referrers', 'Top referring physicians', ()),
    ('orders', 'Orders and fulfilment', ()),
    ('ref_changes', 'Referring physician changes', ()),
    ('procedures', 'Procedures', ('procedures',)),
    ('tat', 'Turnaround time', ('tat',)),
    ('unread', 'Unread studies', ('unread',)),
    ('er', 'Emergency (ER)', ('er', 'tat')),
    ('hl7_orders', 'Orders without a study (HL7)', ('hl7_orders',)),
    ('demographics', 'Patient demographics', ()),
    # its turnaround and coverage checks read the tat section: without it they read 0 and the
    # card raised a "critical backlog" whenever the Turnaround block was hidden (2026-12-19)
    ('insights', 'Clinical insights', ('tat',)),
    ('radiologists', 'Reports per radiologist', ('rad_matrix', 'tat')),
    ('rad_perf', 'Radiologist performance', ('rad_perf',)),
)

KEYS = tuple(k for k, _, _ in BLOCKS)
LABELS = {k: label for k, label, _ in BLOCKS}
_NEEDS = {k: needs for k, _, needs in BLOCKS}


def clean(keys):
    """The known block keys of keys, in the order given, each once; None or nothing given means
    every block, in the page's order."""
    out = []
    for k in keys or ():
        k = str(k).strip()
        if k in _NEEDS and k not in out:
            out.append(k)
    return out or list(KEYS)


def sections(keys):
    """The slow data sections the blocks keys need."""
    return {s for k in clean(keys) for s in _NEEDS[k]}
