"""Streamlit dashboard. Reads only published Parquet, never the warehouse.

Without a local pipeline run (for example when hosted) it shows the snapshot in app/demo.
"""
import sys
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import pyarrow as pa
import pyarrow.parquet as pq
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from pipeline.config import SERVE  # noqa: E402

BLUE, RED, GREY = "#257de0", "#ec4647", "#c2c2c2"
INK, MUTED, GRID = "#191919", "#666666", "#e7e7e7"
LABEL = {"traffic": "Traffic", "conversion": "Conversion", "volume": "Units / orders",
         "basket_value": "Basket value", "realisation": "Delivered and kept"}
CHANNEL = {"meta": "Meta", "google": "Google", "influencer": "Influencer", "organic": "Organic"}

st.set_page_config("KPI Trace", layout="wide")


def read(path: Path) -> pd.DataFrame:
    """Money is stored as exact decimals, which pandas would otherwise drop from sums."""
    table = pq.read_table(path)
    schema = pa.schema([f.with_type(pa.float64()) if pa.types.is_decimal(f.type) else f for f in table.schema])
    return table.cast(schema).to_pandas()


@st.cache_data
def load(folder: str) -> dict:
    return {p.stem: read(p) for p in Path(folder).glob("*.parquet")}


def rupees(x: float) -> str:
    sign, x = ("-" if x < 0 else ""), abs(x)
    if x >= 1e7:
        return f"{sign}₹{x / 1e7:.2f} Cr"
    if x >= 1e5:
        return f"{sign}₹{x / 1e5:.1f} L"
    return f"{sign}₹{x:,.0f}"


def show(fig, height=340, money_axis: str | None = None):
    fig.update_layout(
        height=height, margin=dict(l=8, r=24, t=8, b=8), showlegend=False, bargap=0.35,
        font=dict(family="system-ui, 'Segoe UI', sans-serif", color=MUTED, size=13),
        plot_bgcolor="#ffffff", paper_bgcolor="#ffffff",
        hoverlabel=dict(bgcolor="#ffffff", font_color=INK))
    fig.update_xaxes(gridcolor=GRID, zerolinecolor=GREY, automargin=True)
    fig.update_yaxes(gridcolor=GRID, zerolinecolor=GREY, automargin=True)
    if money_axis == "x":  # horizontal bars: row gridlines would cut through the labels
        fig.update_yaxes(showgrid=False)
    if money_axis:
        fig.update_layout({f"{money_axis}axis": dict(tickprefix="₹", ticksuffix=" L")})
    st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})


def line(x, y, hover, money=True):
    fig = go.Figure(go.Scatter(x=x, y=y, mode="lines", line=dict(color=BLUE, width=2),
                               customdata=hover, hovertemplate="%{x|%d %b %Y}<br>%{customdata}<extra></extra>"))
    fig.update_layout(hovermode="x")
    fig.update_yaxes(rangemode="tozero")
    if not money:
        fig.update_yaxes(ticksuffix="%")
    show(fig, 280, "y" if money else None)


is_live = (SERVE / "LATEST").exists()
data = load(str(SERVE / (SERVE / "LATEST").read_text() if is_live else Path(__file__).parent / "demo"))
daily = data["kpi_daily"].assign(date=lambda d: pd.to_datetime(d["date"]))
if not daily["is_mature"].any():
    st.info("Orders need 15 days to complete before KPIs are meaningful. Let the store trade for longer.")
    st.stop()

st.title("KPI Trace")
st.caption(f"D2C apparel store, simulated data. Orders through {daily['date'].max():%d %b %Y}."
           + ("" if is_live else " Fixed snapshot of one pipeline run."))
overview, why, leaks, health = st.tabs(["Overview", "Why did revenue move?", "Payment leaks", "Pipeline health"])

with overview:
    left, right, _ = st.columns([2, 2, 3])
    window = left.selectbox("Period", ["Last 30 days", "Last 90 days", "All"])
    picked = right.selectbox("Channel", ["All channels", *CHANNEL.values()])
    # Young orders are still in transit, so they are left out instead of shown as lost revenue.
    d = daily[daily["is_mature"]]
    if picked != "All channels":
        d = d[d["channel"].map(CHANNEL) == picked]
    end = d["date"].max()
    span = {"Last 30 days": 30, "Last 90 days": 90}.get(window)
    now = d[d["date"] > end - pd.Timedelta(days=span)] if span else d
    before = d[(d["date"] <= end - pd.Timedelta(days=span))
               & (d["date"] > end - pd.Timedelta(days=2 * span))] if span else d.iloc[0:0]
    if span and before["date"].nunique() < span:
        before = d.iloc[0:0]

    def kpis(x):
        s = x.sum(numeric_only=True)
        paid = x[x["ad_spend"] > 0].sum(numeric_only=True)
        return {"Realised revenue": s["realised_revenue"], "Contribution margin": s["contribution_margin"],
                "Orders": s["orders"], "RTO rate": s["rto_orders"] / max(s["completed_orders"], 1),
                "Conversion": s["orders"] / max(s["sessions"], 1),
                "ROAS": paid["realised_revenue"] / paid["ad_spend"] if paid["ad_spend"] else float("nan")}
    cur, old = kpis(now), kpis(before) if len(before) else None
    for col, (name, value) in zip(st.columns(6), cur.items(), strict=True):
        if name in ("Realised revenue", "Contribution margin"):
            text = rupees(value)
        elif name in ("RTO rate", "Conversion"):
            text = f"{value:.1%}" if name == "RTO rate" else f"{value:.2%}"
        else:
            text = "n/a" if pd.isna(value) else f"{value:,.0f}" if name == "Orders" else f"{value:.1f}x"
        delta = None
        if old and old[name] and not pd.isna(value):
            delta = (f"{(value - old[name]) * 100:+.2f} pts" if name in ("RTO rate", "Conversion")
                     else f"{value / old[name] - 1:+.1%}")
        col.metric(name, text, delta, delta_color="inverse" if name == "RTO rate" else "normal")
    st.caption(f"{now['date'].min():%d %b} to {end:%d %b}"
               f"{', compared with the period before' if old else ''}. Realised revenue "
               "is ex-GST and counts only orders delivered and kept. RTO means returned to origin.")

    by_day = now.groupby("date", as_index=False).sum(numeric_only=True)
    a, b = st.columns(2)
    with a:
        st.subheader("Realised revenue per day")
        line(by_day["date"], by_day["realised_revenue"] / 1e5, by_day["realised_revenue"].map(rupees))
    with b:
        st.subheader("RTO rate per day")
        rate = by_day["rto_orders"] / by_day["completed_orders"].clip(lower=1) * 100
        line(by_day["date"], rate, rate.map("{:.1f}% of completed orders".format), money=False)
    a, b = st.columns(2)
    with a:
        st.subheader("Contribution margin by channel")
        ch = now.groupby("channel")["contribution_margin"].sum().sort_values()
        fig = go.Figure(go.Bar(x=ch / 1e5, y=ch.index.map(CHANNEL), orientation="h", marker_color=BLUE,
                               text=ch.map(rupees), textposition="outside", cliponaxis=False,
                               hovertemplate="%{y}: %{text}<extra></extra>"))
        fig.update_xaxes(range=[min(0, ch.min() / 1e5 * 1.25), ch.max() / 1e5 * 1.2])
        show(fig, 260, "x")
    with b:
        st.subheader("Customers who came back")
        coh = data["cohort_retention"]
        # The current month is incomplete and would read as a collapse in retention.
        seen = pd.to_datetime(coh["cohort_month"]).dt.to_period("M") + coh["month_number"]
        coh = coh[(coh["month_number"] > 0) & (seen < daily["date"].max().to_period("M"))]
        grid = coh.pivot(index="cohort_month", columns="month_number", values="retention")
        grid.index = pd.to_datetime(grid.index).strftime("%b %Y")
        fig = go.Figure(go.Heatmap(
            z=grid.values * 100, x=[f"Month {c}" for c in grid.columns], y=grid.index, xgap=2, ygap=2,
            colorscale=[[0, "#cce3fd"], [0.5, "#338ced"], [1, "#0e3d7e"]], colorbar=dict(ticksuffix="%"),
            hoverongaps=False, hovertemplate="%{y} cohort, %{x}: %{z:.1f}%<extra></extra>"))
        fig.update_yaxes(autorange="reversed")
        show(fig, 260)
    with st.expander("Daily table"):
        st.dataframe(by_day.drop(columns="is_mature", errors="ignore"), hide_index=True)


def explain_week():
    totals = data["kpi_weekly_total"].dropna(subset="change").sort_values("week_start", ascending=False)
    if totals.empty:
        st.info("This needs two full weeks of completed orders to compare.")
        return
    drivers, alerts = data["kpi_drivers"], data["kpi_alerts"]
    flagged = set(alerts["week_start"])
    weeks = totals["week_start"].tolist()
    left, right, _ = st.columns([2, 2, 3])
    week = left.selectbox("Week starting", weeks,
                          index=next((i for i, w in enumerate(weeks) if w in flagged), 0),
                          format_func=lambda w: f"{pd.Timestamp(w):%d %b %Y}" + ("  (alert)" if w in flagged else ""))
    dim = right.selectbox("Break down by", ["channel", "state", "category"], format_func=str.capitalize)
    t = totals[totals["week_start"] == week].iloc[0]
    st.subheader(f"Revenue went from {rupees(t['previous_revenue'])} to {rupees(t['realised_revenue'])} "
                 f"({t['change'] / t['previous_revenue']:+.1%})")
    root = alerts[(alerts["week_start"] == week) & alerts["is_primary"]]
    if len(root):
        r = root.iloc[0]
        st.error(f"**Likely root cause: {CHANNEL.get(r['segment'], r['segment'])}, "
                 f"{LABEL[r['factor']].lower()}.** It cost {rupees(-r['contribution'])}, "
                 f"{abs(r['robust_z']):.0f} times its normal week-to-week swing.", icon=":material/warning:")
    else:
        st.info("No driver was both large and unusual this week.")
    x = drivers[(drivers["week_start"] == week) & (drivers["dimension"] == dim)]
    a, b = st.columns(2)
    with a:
        st.markdown("**What kind of change**")
        f = x.groupby("factor")["contribution"].sum()
        f = f.reindex([k for k in LABEL if k in f.index])
        ends = [t["previous_revenue"], *f, t["realised_revenue"]]
        fig = go.Figure(go.Waterfall(
            x=["Week before", *[LABEL[k] for k in f.index], "This week"], y=[v / 1e5 for v in ends],
            measure=["absolute", *["relative"] * len(f), "total"], text=[rupees(v) for v in ends],
            textposition="outside", cliponaxis=False, connector_line=dict(color=GREY, width=1),
            increasing_marker_color=BLUE, decreasing_marker_color=RED, totals_marker_color=GREY,
            hovertemplate="%{x}: %{text}<extra></extra>"))
        fig.update_yaxes(range=[0, max(ends[0], ends[-1]) / 1e5 * 1.25])
        show(fig, 400, "y")
    with b:
        st.markdown("**Exactly where**")
        top = x.reindex(x["contribution"].abs().sort_values(ascending=False).index).head(8).iloc[::-1]
        names = [f"{CHANNEL.get(s, s)}: {LABEL[k].lower()}" for s, k in zip(top["segment"], top["factor"], strict=True)]
        fig = go.Figure(go.Bar(x=top["contribution"] / 1e5, y=names, orientation="h",
                               marker_color=[BLUE if v > 0 else RED for v in top["contribution"]],
                               text=top["contribution"].map(rupees), textposition="outside", cliponaxis=False,
                               hovertemplate="%{y}: %{text}<extra></extra>"))
        reach = top["contribution"].abs().max() / 1e5 * 1.35
        fig.update_xaxes(range=[-reach if (top["contribution"] < 0).any() else 0,
                                reach if (top["contribution"] > 0).any() else 0])
        show(fig, 400, "x")
    st.caption("Blue raised revenue, red lowered it. The parts always add up to the full change.")
    with st.expander("All drivers this week"):
        st.dataframe(x.sort_values("contribution")[["segment", "factor", "contribution"]], hide_index=True)


with why:
    explain_week()

with leaks:
    rec = data["recon_settlements"]
    bad = rec[rec["recon_status"].isin(["missing", "short_paid"])]
    dup = rec[rec["recon_status"] == "duplicate"]
    settled = rec[rec["recon_status"] != "pending"]
    a, b, c, e = st.columns(4)
    a.metric("Owed to us", rupees(bad["gap"].sum()))
    b.metric("Orders underpaid", f"{len(bad):,}")
    c.metric("Overpaid to us", rupees(-dup["gap"].sum()))
    e.metric("Matched", f"{(settled['recon_status'] == 'matched').mean():.2%}")
    st.subheader("Money owed, by order month")
    m = bad.assign(month=pd.to_datetime(bad["order_date"]).dt.to_period("M").dt.to_timestamp())
    m = m.groupby("month")["gap"].sum()
    fig = go.Figure(go.Bar(x=m.index.strftime("%b %Y"), y=m / 1e5, marker_color=BLUE, text=m.map(rupees),
                           textposition="outside", cliponaxis=False, hovertemplate="%{x}: %{text}<extra></extra>"))
    show(fig, 280, "y")
    st.subheader("Orders to chase")
    st.dataframe(bad.sort_values("gap", ascending=False)[
        ["order_id", "order_date", "payment_mode", "courier", "expected", "paid", "gap", "recon_status", "due_on"]],
        hide_index=True)

with health:
    batches = data["batches"].sort_values("batch_id", ascending=False)
    files, quarantine = data["file_manifest"], data["quarantine"]
    a, b, c, e = st.columns(4)
    a.metric("Files loaded", f"{(files['status'] == 'loaded').sum():,}")
    b.metric("Files rejected", f"{(files['status'] == 'rejected').sum():,}")
    c.metric("Files re-sent", f"{(files['version'] > 1).sum():,}")
    e.metric("Rows quarantined", f"{len(quarantine):,}")
    st.subheader("Recent runs")
    st.dataframe(batches.head(10), hide_index=True)
    a, b = st.columns(2)
    a.subheader("Why rows were quarantined")
    a.dataframe(quarantine.groupby("reason").size().rename("rows").reset_index(), hide_index=True)
    b.subheader("Schema changes noticed")
    drift = data["schema_drift"]
    b.dataframe(drift.groupby(["feed", "column_name", "kind"], as_index=False).agg(
        files=("file_name", "count"), first_file=("file_name", "min")), hide_index=True)
