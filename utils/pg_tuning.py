"""
utils/pg_tuning.py
------------------
jit_off(): Postgres JIT off for the rest of the current transaction (SET LOCAL).

Postgres 15 compiles a query to machine code (JIT) when its estimated cost passes
jit_above_cost, which the big report queries always do. On LAUMC (2026-12-14, Report 41) the
compiling alone took 4.4 s per query ("JIT: Timing" at the end of EXPLAIN ANALYZE), more than
the query itself saved. LAUMC turns it off per query, not server-wide (that would be a server
setting, the operator's call). CHN does the same on its two heaviest pages, the Super Report and
Report 36 (2026-12-23), not measured on CHN's data yet: check with EXPLAIN ANALYZE on the server.

SET LOCAL lasts until the transaction ends: call it again after a commit or a rollback. It never
changes a result, only how the query is run.
"""
from sqlalchemy import text


def jit_off():
    from db import db
    db.session.execute(text("SET LOCAL jit = off"))
