"""The D2C store: a transactional database plus the partner files that arrive around it.

shop.db  - the OLTP source. Triggers write every insert/update/delete to change_log,
           standing in for a Postgres logical replication slot.
sim.db   - private to the simulator: future events, and the truth used by the tests.
           The pipeline never opens it.
"""
import csv
import json
import sqlite3
from datetime import date, datetime, time, timedelta
from pathlib import Path

from . import world

TABLES = {
    "customers": ["customer_id", "name", "email", "phone", "state", "created_at", "updated_at"],
    "products": ["product_id", "name", "category", "price", "unit_cost", "updated_at"],
    "orders": ["order_id", "customer_id", "order_ts", "channel", "payment_mode", "status",
               "state", "updated_at"],
    "order_items": ["order_item_id", "order_id", "product_id", "qty", "unit_price", "discount",
                    "gst_rate", "updated_at"],
}
SHIP_COLS = ["awb", "order_id", "courier", "event", "event_at", "freight"]
SETTLE_COLS = ["payout_id", "order_id", "kind", "amount", "fee", "settled_on"]


def _ddl() -> str:
    parts = ["CREATE TABLE _clock (now TEXT);", "INSERT INTO _clock VALUES ('');",
             """CREATE TABLE change_log (seq INTEGER PRIMARY KEY AUTOINCREMENT, table_name TEXT,
                op TEXT, pk INTEGER, payload TEXT, committed_at TEXT);"""]
    for table, cols in TABLES.items():
        pk = cols[0]
        parts.append(f"CREATE TABLE {table} ({pk} INTEGER PRIMARY KEY, {', '.join(cols[1:])});")
        for op, ref in (("INSERT", "NEW"), ("UPDATE", "NEW"), ("DELETE", "OLD")):
            pairs = ", ".join(f"'{c}', {ref}.{c}" for c in cols)
            stamp = "(SELECT now FROM _clock)" if op == "DELETE" else f"{ref}.updated_at"
            parts.append(
                f"CREATE TRIGGER {table}_{op} AFTER {op} ON {table} BEGIN "
                f"INSERT INTO change_log(table_name, op, pk, payload, committed_at) VALUES "
                f"('{table}', '{op[0].lower()}', {ref}.{pk}, json_object({pairs}), {stamp}); END;")
    return "\n".join(parts)


class Shop:
    def __init__(self, data_dir: Path):
        self.landing = data_dir / "landing"
        self.landing.mkdir(parents=True, exist_ok=True)
        fresh = not (data_dir / "shop.db").exists()
        self.db = sqlite3.connect(data_dir / "shop.db")
        self.sim = sqlite3.connect(data_dir / "sim.db")
        if fresh:
            self.db.executescript(_ddl())
            self.sim.executescript("""
                CREATE TABLE schedule (due TEXT, kind TEXT, payload TEXT);
                CREATE INDEX schedule_due ON schedule(due);
                CREATE TABLE truth_leaks (order_id INTEGER, kind TEXT, due TEXT);""")
            self._seed_products()

    def close(self):
        self.db.close()
        self.sim.close()

    @property
    def last_day(self) -> date | None:
        now = self.db.execute("SELECT now FROM _clock").fetchone()[0]
        return date.fromisoformat(now[:10]) if now else None

    def _seed_products(self):
        rng = world.rng_for(world.START, 1)
        styles = ["Classic", "Indigo", "Block Print", "Linen", "Everyday", "Festive"]
        rows, pid = [], 0
        for cat in world.CATEGORIES:
            for i in range(12):
                pid += 1
                price = int(rng.integers(6, 32)) * 100 - 1
                cost = round(price * rng.uniform(0.32, 0.46), 2)
                rows.append((pid, f"{styles[i % 6]} {cat} {i + 1:02d}", cat, price, cost,
                             f"{world.START}T00:00:00"))
        self.db.executemany("INSERT INTO products VALUES (?,?,?,?,?,?)", rows)

    def _later(self, due: date, kind: str, payload):
        self._queue.append((due.isoformat(), kind, json.dumps(payload)))

    def run_until(self, until: date):
        day = self.last_day + timedelta(days=1) if self.last_day else world.START
        while day <= until:
            self._day(day)
            day += timedelta(days=1)

    def _day(self, day: date):
        self._queue: list = []
        rng = world.rng_for(day, 2)
        self.db.execute("UPDATE _clock SET now = ?", (f"{day}T23:59:59",))

        # Supplier cost and list price drift. This is what makes product history matter.
        for pid in rng.choice(60, size=2, replace=False) + 1:
            self.db.execute(
                "UPDATE products SET unit_cost = round(unit_cost * ?, 2), price = round(price * ?),"
                " updated_at = ? WHERE product_id = ?",
                (rng.uniform(0.95, 1.09), rng.choice([1.0, 1.0, 1.05]), f"{day}T00:05:00",
                 int(pid)))

        due = self.sim.execute("SELECT kind, payload FROM schedule WHERE due = ? ORDER BY rowid",
                               (day.isoformat(),)).fetchall()
        shipments, settlements = [], []
        for kind, payload in due:
            p = json.loads(payload)
            if kind == "status":
                self.db.execute("UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?", p)
            elif kind == "ship":
                shipments.append(p)
            elif kind == "late":
                self._write_csv(*p)
            else:
                settlements.append(p)

        self._place_orders(day, rng)

        # Right-to-erasure request: the customer row is hard deleted at the source.
        if rng.random() < 0.5:
            top = self.db.execute("SELECT max(customer_id) FROM customers").fetchone()[0]
            self.db.execute("DELETE FROM customers WHERE customer_id = ?",
                            (int(rng.integers(1, top + 1)),))

        self._write_shipments(day, shipments)
        self._write_csv(f"settlements_{day:%Y%m%d}.csv", SETTLE_COLS, settlements)
        self.sim.executemany("INSERT INTO schedule VALUES (?,?,?)", self._queue)
        self.db.commit()
        self.sim.commit()

    def _place_orders(self, day: date, rng):
        prods = {r[0]: r[1:] for r in self.db.execute(
            "SELECT product_id, category, price FROM products")}
        by_cat = {c: [p for p, v in prods.items() if v[0] == c] for c in world.CATEGORIES}
        cats, cat_p = list(world.CATEGORIES), list(world.CATEGORIES.values())
        states, state_p = list(world.STATES), list(world.STATES.values())
        next_c = (self.db.execute("SELECT max(pk) FROM change_log WHERE table_name='customers'")
                  .fetchone()[0] or 0) + 1
        next_o = (self.db.execute("SELECT max(order_id) FROM orders").fetchone()[0] or 0) + 1
        next_i = (self.db.execute("SELECT max(order_item_id) FROM order_items")
                  .fetchone()[0] or 0) + 1
        known = self.db.execute("SELECT customer_id, state FROM customers").fetchall()
        customers, orders, items = [], [], []

        for channel in world.CHANNELS:
            n = rng.poisson(world.sessions(day, channel) * world.conversion_rate(day, channel))
            for _ in range(n):
                ts = datetime.combine(day, time(9)) + timedelta(seconds=int(rng.integers(0, 50000)))
                stamp = ts.isoformat()
                if known and rng.random() < 0.35:
                    cid, state = known[int(rng.integers(len(known)))]
                else:
                    cid, state = next_c, str(rng.choice(states, p=state_p))
                    next_c += 1
                    customers.append((cid, f"Customer {cid}", f"c{cid}@example.com",
                                      f"+9190{cid:08d}", state, stamp, stamp))
                mode = "cod" if rng.random() < 0.55 else "prepaid"
                gross = 0.0
                for _ in range(rng.choice([1, 2, 3], p=[0.65, 0.27, 0.08])):
                    cat = str(rng.choice(cats, p=cat_p))
                    pid = int(rng.choice(by_cat[cat]))
                    price = prods[pid][1]
                    off = float(rng.choice([0, 0.05, 0.10], p=[0.6, 0.25, 0.15]))
                    if cat == "Kurtas" and world.incident_on(day, "kurta_markdown"):
                        off = 0.40
                    disc = round(price * off, 2)
                    items.append((next_i, next_o, pid, 1, price, disc,
                                  0.05 if price - disc <= 2500 else 0.18, stamp))
                    gross += price - disc
                    next_i += 1
                orders.append((next_o, cid, stamp, channel, mode, "placed", state, stamp))
                self._plan_future(rng, next_o, day, state, mode, round(gross, 2))
                next_o += 1

        self.db.executemany("INSERT INTO customers VALUES (?,?,?,?,?,?,?)", customers)
        self.db.executemany("INSERT INTO orders VALUES (?,?,?,?,?,?,?,?)", orders)
        self.db.executemany("INSERT INTO order_items VALUES (?,?,?,?,?,?,?,?)", items)

    def _plan_future(self, rng, oid: int, day: date, state: str, mode: str, gross: float):
        """Decide the whole life of an order now; reveal it to the outside world day by day."""
        def on(d, hour=11):
            return f"{d}T{hour:02d}:00:00"

        ship = day + timedelta(days=1)
        if rng.random() < 0.04:
            self._later(ship, "status", ["cancelled", on(ship, 10), oid])
            return
        courier = str(rng.choice(world.COURIERS))
        awb = f"{courier[:2].upper()}{oid:09d}"
        freight = round(float(rng.uniform(48, 95)), 2)
        self._later(ship, "status", ["shipped", on(ship), oid])
        self._later(ship, "ship", [awb, oid, courier, "picked_up", on(ship), 0])

        end = ship + timedelta(days=int(rng.integers(2, 7)))
        p_rto = 0.20 if mode == "cod" else 0.04
        if state == "Maharashtra" and world.incident_on(day, "courier_strike"):
            p_rto = 0.65
        rto = rng.random() < p_rto
        if mode == "prepaid":
            self._settle(rng, oid, "payment", gross, day + timedelta(days=2))
        if rto:
            self._later(end, "status", ["rto", on(end, 17), oid])
            self._later(end, "ship", [awb, oid, courier, "rto", on(end, 17),
                                      round(freight * 1.7, 2)])
            if mode == "prepaid":
                self._settle(rng, oid, "refund", -gross, end + timedelta(days=2))
            return
        self._later(end, "status", ["delivered", on(end, 15), oid])
        self._later(end, "ship", [awb, oid, courier, "delivered", on(end, 15), freight])
        if mode == "cod":
            self._settle(rng, oid, "payment", gross, end + timedelta(days=7))
        if rng.random() < 0.13:
            back = end + timedelta(days=int(rng.integers(3, 8)))
            self._later(back, "status", ["returned", on(back, 18), oid])
            self._later(back, "ship", [awb, oid, courier, "returned", on(back, 18), freight])
            self._settle(rng, oid, "refund", -gross, back + timedelta(days=5))

    def _settle(self, rng, oid: int, kind: str, amount: float, due: date):
        fee = round(max(amount, 0) * 0.0236, 2)
        payout = f"{'P' if kind == 'payment' else 'R'}{oid:09d}"
        leak = None
        if kind == "payment":
            roll = rng.random()
            leak = ("missing" if roll < 0.006 else "short_paid" if roll < 0.010
                    else "duplicate" if roll < 0.012 else None)
        if leak:
            self.sim.execute("INSERT INTO truth_leaks VALUES (?,?,?)", (oid, leak, due.isoformat()))
        if leak == "missing":
            return
        if leak == "short_paid":
            amount = round(amount * float(rng.uniform(0.7, 0.9)), 2)
        self._later(due, "settle", [payout, oid, kind, amount, fee, due.isoformat()])
        if leak == "duplicate":
            self._later(due, "settle", [payout + "D", oid, kind, amount, fee, due.isoformat()])

    def _write_shipments(self, day: date, rows: list):
        """Partner files as they really arrive: repeated, malformed, renamed, late, re-sent."""
        rng = world.rng_for(day, 3)
        for idx, courier in enumerate(world.COURIERS):
            out = []
            for r in (r for r in rows if r[2] == courier):
                roll = rng.random()
                if roll < 0.004:  # malformed today, corrected in tomorrow's file
                    bad = list(r)
                    col, val = [(5, "N/A"), (4, "32/13/2026"), (0, "")][int(rng.integers(3))]
                    bad[col] = val
                    out.append(bad)
                    self._later(day + timedelta(days=1), "ship", r)
                    continue
                out.append(r)
                if roll > 0.99:
                    out.append(r)
            cols = list(SHIP_COLS)
            if courier == "SwiftShip" and day >= date(2026, 9, 15):  # unannounced schema change
                cols[5] = "freight_charge"
                cols.append("zone")
                out = [[*r, "Z1"] for r in out]
            name = f"shipments_{courier}_{day:%Y%m%d}.csv"
            if courier == "BlueKite" and day.toordinal() % 17 == 0:  # file turns up 3 days late
                self._later(day + timedelta(days=3), "late", [name, cols, out])
                continue
            self._write_csv(name, cols, out)
            if idx == 2 and day.toordinal() % 23 == 0 and out:  # same name, revised content
                out[0] = [*out[0][:5], 60.0 if out[0][3] != "picked_up" else 5.0]
                self._later(day + timedelta(days=1), "late", [name, cols, out])

    def _write_csv(self, name: str, cols: list, rows: list):
        tmp = self.landing / f"{name}.tmp"
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerows([cols, *rows])
        tmp.replace(self.landing / name)
