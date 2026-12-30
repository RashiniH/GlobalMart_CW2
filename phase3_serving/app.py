
"""GlobalMart dashboard: original visual design with Cosmos DB and Gold fallback."""
from pathlib import Path

import altair as alt
import numpy as np
import pandas as pd
import streamlit as st
from azure.cosmos import CosmosClient

GOLD_PARQUET = Path("phase3_serving/gold_warehouse_iot_parquet")

NAVY = "#14213D"
AMBER = "#FCA311"
RED = "#D62828"
TEAL = "#1B998B"

CSS = f"""
<style>
.hero {{
    margin-bottom: 18px;
    background: {NAVY};
    color: white;
    border-radius: 14px;
    padding: 24px 28px;
    border-bottom: 12px solid;
    border-image: repeating-linear-gradient(
        45deg, {AMBER} 0 16px, {NAVY} 16px 32px
    ) 12;
}}
.hero h1 {{
    color: white;
    margin: 0;
    padding: 0;
    font-size: 2.4rem;
}}
.kpis {{
    display: flex;
    flex-wrap: wrap;
    gap: 35px;
    margin-top: 14px;
}}
.kpis b {{
    display: block;
    font-size: 2rem;
    color: {AMBER};
}}
.wall {{
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(115px, 1fr));
    gap: 12px;
    margin-top: 12px;
}}
.bin {{
    text-align: center;
    font-size: 0.85rem;
}}
.tank {{
    height: 125px;
    border: 3px solid {NAVY};
    border-top: 0;
    border-radius: 0 0 10px 10px;
    display: flex;
    align-items: flex-end;
    background: #EEF1F5;
    overflow: hidden;
}}
.fill {{
    width: 100%;
    background: {RED};
    min-height: 4px;
}}
.product {{
    font-weight: bold;
    margin-top: 5px;
}}
.small {{
    font-size: 0.76rem;
    color: #555;
}}
</style>
"""


def normalise_gold(df):
    """Convert Gold aggregate columns to the dashboard's common schema."""
    result = df.rename(columns={
        "avg_stock_level_units": "stock",
        "avg_fulfillment_time_sec": "fulfilment",
        "at_risk_rate": "risk"
    }).copy()

    result["records"] = result["record_count"]
    return result[[
        "category", "product_id", "stock", "fulfilment", "risk", "records"
    ]]


def normalise_cosmos(df):
    """Aggregate Cosmos operational records to product–warehouse groups."""
    for col in ["primary_metric", "secondary_metric", "target_label"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    df = df.dropna(subset=[
        "category", "product_id", "primary_metric",
        "secondary_metric", "target_label"
    ])

    result = (
        df.groupby(["category", "product_id"], as_index=False)
        .agg(
            records=("product_id", "size"),
            stock=("primary_metric", "mean"),
            fulfilment=("secondary_metric", "mean"),
            risk=("target_label", "mean")
        )
    )
    return result


@st.cache_data
def load():
    try:
        env_path = Path(".env")
        if not env_path.exists():
            raise FileNotFoundError(".env file not found")

        env = dict(
            line.strip().split("=", 1)
            for line in env_path.read_text(encoding="utf-8").splitlines()
            if "=" in line and not line.strip().startswith("#")
        )

        client = CosmosClient(
            env["COSMOS_ENDPOINT"],
            env["COSMOS_KEY"]
        )
        box = (
            client.get_database_client("globalmart")
            .get_container_client("products")
        )

        sql = (
            "SELECT c.product_id, c.category, c.primary_metric, "
            "c.secondary_metric, c.target_label FROM c"
        )

        raw = pd.DataFrame(
            box.query_items(sql, enable_cross_partition_query=True)
        )

        if raw.empty:
            raise ValueError("Cosmos DB returned no records")

        return normalise_cosmos(raw), "Cosmos DB (live)", False

    except Exception:
        if not GOLD_PARQUET.exists():
            raise RuntimeError(
                "Cosmos DB is unavailable and the Gold Parquet "
                "fallback could not be found."
            )

        gold = pd.read_parquet(GOLD_PARQUET)
        required = {
            "category", "product_id", "record_count",
            "avg_stock_level_units", "avg_fulfillment_time_sec",
            "at_risk_rate"
        }

        if not required.issubset(gold.columns):
            raise ValueError("Gold Parquet does not contain the expected columns.")

        return normalise_gold(gold), "Gold Parquet (offline snapshot)", True


st.set_page_config(
    page_title="GlobalMart stock watch",
    page_icon="📦",
    layout="wide"
)

st.markdown(CSS, unsafe_allow_html=True)

df, source, offline = load()

for col in ["stock", "fulfilment", "risk", "records"]:
    df[col] = pd.to_numeric(df[col], errors="coerce")

df = df.dropna(
    subset=["category", "product_id", "stock", "fulfilment", "risk"]
)

if offline:
    st.info(
        "Offline snapshot: displaying aggregated Gold data. "
        "Values are not updated automatically."
    )

hero = st.empty()

choice = st.radio(
    "Warehouse",
    ["All"] + sorted(df["category"].astype(str).unique()),
    horizontal=True
)

view = df if choice == "All" else df[df["category"] == choice]

if view.empty:
    st.warning("No records are available for this warehouse.")
    st.stop()

low = view.nsmallest(10, "stock")

total_records = int(view["records"].sum())
weighted_risk = np.average(view["risk"], weights=view["records"])
median_fulfilment = view["fulfilment"].median()

kpis = {
    "records represented": f"{total_records:,}",
    "median fulfilment": f"{median_fulfilment:.0f} s",
    "records at risk": f"{weighted_risk:.1%}",
    "lowest average stock": f"{low['stock'].min():.0f} units"
}

items = "".join(
    f"<div><b>{value}</b>{label}</div>"
    for label, value in kpis.items()
)

hero.markdown(
    f"<div class='hero'><h1>📦 GlobalMart stock watch</h1>"
    f"Rashini Gomes, w2053038. Source: {source}"
    f"<div class='kpis'>{items}</div></div>",
    unsafe_allow_html=True
)

# LOW-STOCK SHELF VISUALISATION
st.subheader("The emptiest shelves")

max_stock = max(float(view["stock"].max()), 1)

bins = ""

for r in low.itertuples():
    relative_level = max(0, min(100, (r.stock / max_stock) * 100))

    bins += (
        f"<div class='bin'>"
        f"<div class='tank'>"
        f"<div class='fill' style='height:{relative_level:.0f}%'></div>"
        f"</div>"
        f"<div class='product'>{r.product_id}</div>"
        f"<div>{r.category}</div>"
        f"<div class='small'>{r.stock:.1f} average units</div>"
        f"<div class='small'>{r.risk:.0%} at risk</div>"
        f"</div>"
    )

st.markdown(f"<div class='wall'>{bins}</div>", unsafe_allow_html=True)

st.caption(
    "Shelf fill represents stock relative to the highest average stock "
    "in the selected view; it does not represent warehouse capacity."
)

# CHARTS
left, right = st.columns(2)

with left:
    st.subheader("How long orders take")

    counts, edges = np.histogram(
        view["fulfilment"].dropna(),
        bins=20
    )

    hist = pd.DataFrame({
        "start": edges[:-1],
        "end": edges[1:],
        "groups": counts
    })

    chart = alt.Chart(hist).mark_bar(color=TEAL).encode(
        x=alt.X(
            "start:Q",
            bin="binned",
            title="Average fulfilment time (seconds)"
        ),
        x2="end:Q",
        y=alt.Y("groups:Q", title="Product–warehouse groups"),
        tooltip=["groups:Q"]
    ).properties(height=300)

    st.altair_chart(chart, use_container_width=True)

with right:
    st.subheader("Where the risk sits")

    risk_chart = alt.Chart(view).mark_rect().encode(
        x=alt.X("product_id:N", title="Product"),
        y=alt.Y("category:N", title="Warehouse"),
        color=alt.Color(
            "risk:Q",
            title="At-risk share",
            scale=alt.Scale(
                domain=[0, 1],
                range=["#FFF3D6", AMBER, RED]
            )
        ),
        tooltip=[
            "category",
            "product_id",
            alt.Tooltip("risk:Q", title="At-risk share", format=".1%"),
            alt.Tooltip("stock:Q", title="Average stock", format=".1f")
        ]
    ).properties(height=300)

    st.altair_chart(risk_chart, use_container_width=True)


# LOWEST STOCK TABLE
st.subheader("10 lowest-stock product locations")

display = low[
    ["category", "product_id", "stock", "fulfilment", "risk", "records"]
].copy()

display["risk"] = pd.to_numeric(display["risk"], errors="coerce")

display.columns = [
    "Warehouse",
    "Product",
    "Average stock (units)",
    "Average fulfilment (seconds)",
    "At-risk rate",
    "Records represented"
]

st.dataframe(
    display,
    hide_index=True,
    use_container_width=True,
    column_config={
        "Average stock (units)": st.column_config.NumberColumn(format="%.1f"),
        "Average fulfilment (seconds)": st.column_config.NumberColumn(format="%.1f"),
        "At-risk rate": st.column_config.NumberColumn(
            "At-risk rate",
            format="percent"
        )
    }
)
