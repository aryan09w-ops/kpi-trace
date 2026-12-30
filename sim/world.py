"""Deterministic facts about the simulated business, shared by the shop and the ads API.

Everything is a pure function of (SEED, date), so any day can be regenerated exactly.
"""
from datetime import date, timedelta

import numpy as np

SEED = 2027
START = date(2026, 6, 1)  # a Monday

# channel: (sessions/day, conversion rate, cost per session in INR)
CHANNELS = {
    "meta": (6000, 0.022, 5.5),
    "google": (4000, 0.030, 7.0),
    "influencer": (1500, 0.015, 6.0),
    "organic": (4500, 0.032, 0.0),
}
STATES = {
    "Maharashtra": 0.22, "Karnataka": 0.14, "Delhi": 0.13, "Uttar Pradesh": 0.12,
    "Tamil Nadu": 0.10, "Gujarat": 0.10, "West Bengal": 0.10, "Telangana": 0.09,
}
CATEGORIES = {"Kurtas": 0.30, "Shirts": 0.22, "Dresses": 0.20, "Jeans": 0.16, "Footwear": 0.12}
COURIERS = ["SwiftShip", "BlueKite", "RoadRunner"]

# The answer key. Each incident fills one Mon-Sun week so weekly attribution can be scored.
INCIDENTS = [
    {"name": "courier_strike", "week": date(2026, 7, 27), "dimension": "state",
     "segment": "Maharashtra", "factor": "realisation"},
    {"name": "meta_checkout_bug", "week": date(2026, 8, 31), "dimension": "channel",
     "segment": "meta", "factor": "conversion"},
    {"name": "kurta_markdown", "week": date(2026, 10, 5), "dimension": "category",
     "segment": "Kurtas", "factor": "basket_value"},
]


def rng_for(day: date, salt: int) -> np.random.Generator:
    return np.random.default_rng([SEED, day.toordinal(), salt])


def incident_on(day: date, name: str) -> bool:
    week = next(i["week"] for i in INCIDENTS if i["name"] == name)
    return week <= day < week + timedelta(days=7)


def sessions(day: date, channel: str) -> int:
    base = CHANNELS[channel][0]
    growth = 1 + 0.0012 * (day - START).days
    weekend = 1.18 if day.weekday() >= 5 else 1.0
    festive = 1.45 if date(2026, 10, 26) <= day <= date(2026, 11, 8) else 1.0  # Diwali run-up
    noise = rng_for(day, 100 + list(CHANNELS).index(channel)).normal(1, 0.04)
    return max(0, round(base * growth * weekend * festive * noise))


def conversion_rate(day: date, channel: str) -> float:
    rate = CHANNELS[channel][1]
    if channel == "meta" and incident_on(day, "meta_checkout_bug"):
        rate *= 0.45
    return rate


def spend(day: date, channel: str, as_of: date) -> float:
    """Ad platforms under-report recent days, then restate them. Final after 3 days."""
    settled = {0: 0.82, 1: 0.93, 2: 0.98}.get((as_of - day).days, 1.0)
    return round(sessions(day, channel) * CHANNELS[channel][2] * settled, 2)
