"""GlobalMart EVEN-track dashboard: Cosmos DB first, saved Parquet snapshot as fallback."""
from pathlib import Path

import altair as alt
import numpy as np
import pandas as pd
import streamlit as st
from azure.cosmos import CosmosClient

SNAPSHOT = Path("phase3_serving/dashboard_snapshot.parquet")
NAVY, AMBER, RED, TEAL = "#14213D", "#FCA311", "#D62828", "#1B998B"
CSS = f"""<style>
.hero{{margin-bottom:18px;background:{NAVY};color:#fff;border-radius:14px;padding:24px 28px;
 border-bottom:12px solid;border-image:repeating-linear-gradient(45deg,
 {AMBER} 0 16px,{NAVY} 16px 32px) 12}}
.hero h1{{color:#fff;margin:0;padding:0;font-size:2.4rem}}
.kpis{{display:flex;flex-wrap:wrap;gap:40px;margin-top:14px}}
.kpis b{{display:block;font-size:2rem;color:{AMBER}}}
.wall{{display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:12px}}
.bin{{text-align:center}}
.tank{{height:150px;border:3px solid {NAVY};border-top:0;border-radius:0 0 10px 10px;
 display:flex;align-items:flex-end;background:#EEF1F5}}
.fill{{width:100%;background:{RED}}}
</style>"""


@st.cache_data
def load():
    try:
        env = dict(line.strip().split("=", 1) for line in open(".env") if "=" in line)
        client = CosmosClient(env["COSMOS_ENDPOINT"], env["COSMOS_KEY"])
        box = client.get_database_client("globalmart").get_container_client("products")
        sql = ("SELECT c.product_id, c.category, c.section_id, c.primary_metric, "
               "c.secondary_metric, c.target_label, c.event_timestamp, "
               "c.summary_context FROM c")
        df = pd.DataFrame(box.query_items(sql, enable_cross_partition_query=True))
        df.to_parquet(SNAPSHOT, index=False)
        return df, "Cosmos DB (live)"
    except Exception:
        return pd.read_parquet(SNAPSHOT), "saved snapshot (Cosmos DB unavailable)"


st.set_page_config(page_title="GlobalMart stock watch", page_icon="📦", layout="wide")
st.markdown(CSS, unsafe_allow_html=True)
df, source = load()
df["capacity"] = df["summary_context"].str.extract(r"capacity of (\d+)")[0].astype(float)

hero = st.empty()
choice = st.radio("Warehouse", ["All"] + sorted(df["category"].unique()), horizontal=True)
view = df if choice == "All" else df[df["category"] == choice]
latest = view.sort_values("event_timestamp").groupby(["category", "product_id"]).tail(1)
low = latest.nsmallest(10, "primary_metric")

kpis = {"records": f"{len(view):,}",
        "median fulfilment": f"{view['secondary_metric'].median():.0f} s",
        "records at risk": f"{view['target_label'].mean():.1%}",
        "lowest latest stock": f"{low['primary_metric'].min():.0f} units"}
items = "".join(f"<div><b>{v}</b>{k}</div>" for k, v in kpis.items())
hero.markdown(f"<div class='hero'><h1>📦 GlobalMart stock watch</h1>"
              f"Rashini Gomes, w2053038. Source: {source}"
              f"<div class='kpis'>{items}</div></div>", unsafe_allow_html=True)


st.subheader("The emptiest shelves right now")
bins = ""
for r in low.itertuples():
    pct = r.primary_metric / r.capacity * 100 if r.capacity else 0
    bins += (f"<div class='bin'><div class='tank'><div class='fill' "
             f"style='height:{max(pct, 3):.0f}%'></div></div>"
             f"<b>{r.product_id}</b><br>{r.category}, {r.section_id}<br>"
             f"{r.primary_metric:.0f} of {r.capacity:.0f} units<br>{pct:.0f}% full</div>")
st.markdown(f"<div class='wall'>{bins}</div>", unsafe_allow_html=True)

left, right = st.columns(2)
with left:
    st.subheader("How long orders take")
    counts, edges = np.histogram(view["secondary_metric"], bins=20)
    hist = pd.DataFrame({"start": edges[:-1], "end": edges[1:], "records": counts})
    st.altair_chart(alt.Chart(hist).mark_bar(color=TEAL).encode(
        x=alt.X("start:Q", bin="binned", title="Fulfilment time (seconds)"), x2="end:Q",
        y=alt.Y("records:Q", title="Records")).properties(height=300))
with right:
    st.subheader("Where the risk sits")
    risk = view.groupby(["category", "section_id"], as_index=False)["target_label"].mean()
    st.altair_chart(alt.Chart(risk).mark_rect().encode(
        x=alt.X("section_id:N", title="Section"),
        y=alt.Y("category:N", title="Warehouse"),
        color=alt.Color("target_label:Q", title="At-risk share",
                        scale=alt.Scale(range=["#FFF3D6", AMBER, RED])),
        tooltip=["category", "section_id", alt.Tooltip("target_label:Q", format=".0%")]
    ).properties(height=300))

st.subheader("10 lowest-stock product locations")
st.dataframe(
    low[["category", "section_id", "product_id", "primary_metric", "event_timestamp"]],
    hide_index=True,
    column_config={
        "category": "Warehouse", "section_id": "Section", "product_id": "Product",
        "primary_metric": st.column_config.NumberColumn("Latest stock", format="%d units"),
        "event_timestamp": "Last reading"})
