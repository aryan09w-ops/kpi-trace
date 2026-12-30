"""python -m sim advance --until 2026-11-30  |  python -m sim advance --days 1  |  python -m sim api

python -m sim score checks the pipeline's answers against what was really planted.
"""
import argparse
from datetime import date, timedelta

from pipeline.config import DATA

from . import world
from .api import make_server
from .shop import Shop

ap = argparse.ArgumentParser(prog="sim")
sub = ap.add_subparsers(dest="cmd", required=True)
adv = sub.add_parser("advance", help="let the business trade for some days")
adv.add_argument("--until", type=date.fromisoformat)
adv.add_argument("--days", type=int, default=1)
api = sub.add_parser("api", help="serve the marketing API")
api.add_argument("--port", type=int, default=8099)
sub.add_parser("score", help="mark the pipeline against the answer key")
args = ap.parse_args()

if args.cmd == "advance":
    shop = Shop(DATA)
    last = shop.last_day or world.START - timedelta(days=1)
    shop.run_until(args.until or last + timedelta(days=args.days))
    print(f"business date is now {shop.last_day}")
    shop.close()
elif args.cmd == "score":
    from .score import score
    raise SystemExit(0 if score() else 1)
else:
    print(f"marketing API on http://127.0.0.1:{args.port}")
    make_server(DATA, args.port).serve_forever()
