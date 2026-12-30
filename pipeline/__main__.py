"""python -m pipeline run | demo | export-bi | status"""
import argparse

from .config import DATA
from .publish import export_bi
from .run import run
from .warehouse import connect

ap = argparse.ArgumentParser(prog="pipeline")
sub = ap.add_subparsers(dest="cmd", required=True)
r = sub.add_parser("run", help="run once against KT_ADS_URL")
r.add_argument("--full-refresh", action="store_true")
d = sub.add_parser("demo", help="trade for N days, running the pipeline after each")
d.add_argument("--days", type=int, default=3)
sub.add_parser("export-bi", help="write the star schema to data/bi for Power BI")
sub.add_parser("status", help="show recent batches")
args = ap.parse_args()

if args.cmd == "run":
    run(full_refresh=args.full_refresh)
elif args.cmd == "export-bi":
    print(export_bi())
elif args.cmd == "status":
    with connect(read_only=True) as con:
        print(con.sql("SELECT * FROM ops.batches ORDER BY batch_id DESC LIMIT 10").df().to_string())
else:
    from datetime import date, timedelta

    from sim.api import serve
    from sim.shop import Shop
    DATA.mkdir(parents=True, exist_ok=True)
    shop = Shop(DATA)
    if shop.last_day is None:
        print("generating six months of history, about a minute or two ...", flush=True)
        shop.run_until(date(2026, 11, 30))
        with serve(DATA) as url:
            run(url)
    for _ in range(args.days):
        shop.run_until(shop.last_day + timedelta(days=1))
        print("business date", shop.last_day, flush=True)
        with serve(DATA) as url:
            run(url)
    shop.close()
