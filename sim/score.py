"""Mark the pipeline against the simulator's answer key, which the pipeline never reads."""
import sqlite3
from datetime import timedelta

from pipeline.config import DATA
from pipeline.warehouse import connect

from . import world

GRACE = timedelta(days=2)


def score() -> bool:
    ok = True
    with connect(read_only=True) as con:
        def rows(sql, *params):
            return con.execute(sql, list(params)).fetchall()

        shop = sqlite3.connect(DATA / "shop.db")
        src = shop.execute("SELECT (SELECT count(*) FROM orders), "
                           "(SELECT round(sum(qty * unit_price - discount)) FROM order_items)").fetchone()
        shop.close()
        got = rows("SELECT count(*), round(sum(gross_value)) FROM core.fct_orders")[0]
        same = src[0] == got[0] and float(src[1]) == float(got[1])
        ok &= same
        print(f"source vs warehouse  orders {src[0]:,} / {got[0]:,}   "
              f"gross {src[1]:,.0f} / {got[1]:,.0f}   {'MATCH' if same else 'MISMATCH'}")

        for inc in world.INCIDENTS:
            hit = rows("SELECT segment, factor, contribution FROM marts.kpi_alerts "
                       "WHERE is_primary AND week_start = ?", inc["week"])
            right = bool(hit) and hit[0][:2] == (inc["segment"], inc["factor"])
            ok &= right
            print(f"incident {inc['name']:<18} expected {inc['segment']}/{inc['factor']:<13} "
                  f"got {hit[0][0] + '/' + hit[0][1] if hit else 'nothing':<26} "
                  f"{'HIT' if right else 'MISS'}")
        weeks = {i["week"] for i in world.INCIDENTS}
        extra = [w for (w,) in rows("SELECT DISTINCT week_start FROM marts.kpi_alerts ORDER BY 1")
                 if w not in weeks]
        print("weeks alerted outside the planted incidents:", [str(w) for w in extra] or "none")

        as_of = rows("SELECT max(settled_on) FROM staging.stg_settlements")[0][0]
        sim = sqlite3.connect(DATA / "sim.db")
        # A payout is only judged missing once the grace period has passed.
        truth = set(sim.execute("SELECT order_id, kind FROM truth_leaks WHERE due <= ? "
                                "AND NOT (kind = 'missing' AND due >= ?)",
                                (str(as_of), str(as_of - GRACE))))
        sim.close()
        found = set(rows("SELECT order_id, recon_status FROM marts.recon_settlements "
                         "WHERE recon_status NOT IN ('matched', 'pending')"))
        hits = len(truth & found)
        ok &= truth == found
        print(f"payment leaks        planted {len(truth)}  found {len(found)}  "
              f"precision {hits / max(len(found), 1):.1%}  recall {hits / max(len(truth), 1):.1%}")
    return ok
