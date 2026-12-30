
"""GlobalMart dashboard: original visual design with Cosmos DB and Gold fallback."""

# Import Path to manage file and directory paths for the Gold Parquet fallback.
from pathlib import Path

# Import Altair for creating interactive charts and visualisations.
import altair as alt

# Import NumPy for numerical calculations, including weighted averages and histograms.
import numpy as np

# Import Pandas for data loading, cleaning, grouping and transformation.
import pandas as pd

# Import Streamlit to create the interactive dashboard.
import streamlit as st

# Import the Cosmos DB client to retrieve live operational data.
from azure.cosmos import CosmosClient

# Define the location of the Gold Parquet data used when Cosmos DB is unavailable.
GOLD_PARQUET = Path("phase3_serving/gold_warehouse_iot_parquet")

# Define the dashboard colour palette for the header, charts and stock indicators.
NAVY = "#14213D"
AMBER = "#FCA311"
RED = "#D62828"
TEAL = "#1B998B"

# Define the custom CSS used to style the dashboard.
# These styles control the header, KPI layout, stock containers and product labels.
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


# ---------------- Gold data normalisation ----------------
# Convert the aggregated Gold table columns into the common dashboard data structure.
def normalise_gold(df):
    """Convert Gold aggregate columns to the dashboard's common schema."""

    # Rename the Gold aggregate columns to shorter, consistent dashboard field names.
    result = df.rename(columns={
        "avg_stock_level_units": "stock",
        "avg_fulfillment_time_sec": "fulfilment",
        "at_risk_rate": "risk"
    }).copy()

    # Rename record_count to records so both data sources use the same schema.
    result["records"] = result["record_count"]

    # Return only the columns required by the dashboard.
    return result[[
        "category", "product_id", "stock", "fulfilment", "risk", "records"
    ]]


# ---------------- Cosmos DB data normalisation ----------------
# Aggregate the operational Cosmos DB records into product–warehouse groups.
def normalise_cosmos(df):
    """Aggregate Cosmos operational records to product–warehouse groups."""

    # Convert the operational metric and target columns into numeric values.
    # Invalid values are converted to NaN so they can be excluded during cleaning.
    for col in ["primary_metric", "secondary_metric", "target_label"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Remove records that are missing essential identifiers or numerical values.
    df = df.dropna(subset=[
        "category", "product_id", "primary_metric",
        "secondary_metric", "target_label"
    ])

    # Group records by warehouse and product identifier.
    # Calculate the number of records and the average stock, fulfilment time
    # and target label for each product–warehouse group.
    result = (
        df.groupby(["category", "product_id"], as_index=False)
        .agg(
            records=("product_id", "size"),
            stock=("primary_metric", "mean"),
            fulfilment=("secondary_metric", "mean"),
            risk=("target_label", "mean")
        )
    )

    # Return the aggregated records in the common dashboard schema.
    return result


# ---------------- Data loading ----------------
# Cache the loaded and processed data to avoid repeatedly querying the data source
# whenever the user interacts with the dashboard.
@st.cache_data
def load():
    try:
        # Define the location of the environment configuration file.
        env_path = Path(".env")

        # Check that the environment file exists before attempting to read credentials.
        if not env_path.exists():
            raise FileNotFoundError(".env file not found")

        # Read the environment settings from the .env file.
        # Ignore blank lines and commented configuration lines.
        env = dict(
            line.strip().split("=", 1)
            for line in env_path.read_text(encoding="utf-8").splitlines()
            if "=" in line and not line.strip().startswith("#")
        )

        # Create a Cosmos DB client using the configured endpoint and access key.
        client = CosmosClient(
            env["COSMOS_ENDPOINT"],
            env["COSMOS_KEY"]
        )

        # Connect to the GlobalMart database and its products container.
        box = (
            client.get_database_client("globalmart")
            .get_container_client("products")
        )

        # Select the fields needed for the dashboard's operational metrics.
        sql = (
            "SELECT c.product_id, c.category, c.primary_metric, "
            "c.secondary_metric, c.target_label FROM c"
        )

        # Execute the query across all Cosmos DB partitions.
        # Convert the returned documents into a Pandas DataFrame.
        raw = pd.DataFrame(
            box.query_items(sql, enable_cross_partition_query=True)
        )

        # Check whether Cosmos DB returned any records.
        # An empty result is treated as a live data retrieval failure.
        if raw.empty:
            raise ValueError("Cosmos DB returned no records")

        # Aggregate the live records into the common dashboard schema.
        # Return the source label and indicate that the data is not an offline snapshot.
        return normalise_cosmos(raw), "Cosmos DB (live)", False

    # Use the saved Gold Parquet data when live Cosmos DB retrieval fails.
    except Exception:

        # Confirm that the Gold Parquet fallback is available before loading it.
        if not GOLD_PARQUET.exists():
            raise RuntimeError(
                "Cosmos DB is unavailable and the Gold Parquet "
                "fallback could not be found."
            )

        # Load the previously generated Gold aggregate data from Parquet.
        gold = pd.read_parquet(GOLD_PARQUET)

        # Define the columns expected in the Gold aggregate dataset.
        required = {
            "category", "product_id", "record_count",
            "avg_stock_level_units", "avg_fulfillment_time_sec",
            "at_risk_rate"
        }

        # Check that all required columns are available before normalisation.
        if not required.issubset(gold.columns):
            raise ValueError("Gold Parquet does not contain the expected columns.")

        # Convert the Gold data into the common dashboard schema.
        # Identify the source as an offline snapshot and set the offline indicator to True.
        return normalise_gold(gold), "Gold Parquet (offline snapshot)", True


# ---------------- Streamlit page configuration ----------------
# Set the browser page title, icon and wide dashboard layout.
st.set_page_config(
    page_title="GlobalMart stock watch",
    page_icon="📦",
    layout="wide"
)

# Apply the custom CSS styles to the Streamlit dashboard.
st.markdown(CSS, unsafe_allow_html=True)

# Load the dashboard data and identify its source and offline status.
df, source, offline = load()

# Ensure that all dashboard metric columns are represented as numeric values.
# Invalid values are converted to NaN for consistent downstream processing.
for col in ["stock", "fulfilment", "risk", "records"]:
    df[col] = pd.to_numeric(df[col], errors="coerce")

# Remove records missing essential identifiers or analytical metric values.
df = df.dropna(
    subset=["category", "product_id", "stock", "fulfilment", "risk"]
)

# Display an information message when the dashboard is using the offline Gold snapshot.
# This informs users that the displayed values are not being refreshed from Cosmos DB.
if offline:
    st.info(
        "Offline snapshot: displaying aggregated Gold data. "
        "Values are not updated automatically."
    )

# Create a placeholder for displaying the dashboard header and KPI summary.
hero = st.empty()

# Provide a warehouse filter with an option to view all warehouses.
choice = st.radio(
    "Warehouse",
    ["All"] + sorted(df["category"].astype(str).unique()),
    horizontal=True
)

# Filter the dataset according to the selected warehouse.
# Selecting All displays records from every warehouse.
view = df if choice == "All" else df[df["category"] == choice]

# Stop further dashboard processing when the selected view has no records.
if view.empty:
    st.warning("No records are available for this warehouse.")
    st.stop()

# Identify the ten product–warehouse groups with the lowest average stock levels.
low = view.nsmallest(10, "stock")


# ---------------- Key performance indicators ----------------
# Calculate the total number of source records represented by the selected groups.
total_records = int(view["records"].sum())

# Calculate the weighted at-risk rate using the number of records represented
# by each product–warehouse group as its weight.
weighted_risk = np.average(view["risk"], weights=view["records"])

# Calculate the median average fulfilment time across the selected groups.
median_fulfilment = view["fulfilment"].median()

# Prepare the KPI labels and formatted values for the dashboard header.
kpis = {
    "records represented": f"{total_records:,}",
    "median fulfilment": f"{median_fulfilment:.0f} s",
    "records at risk": f"{weighted_risk:.1%}",
    "lowest average stock": f"{low['stock'].min():.0f} units"
}

# Convert the KPI information into HTML elements for the dashboard header.
items = "".join(
    f"<div><b>{value}</b>{label}</div>"
    for label, value in kpis.items()
)

# Display the dashboard title, student details, data source and calculated KPIs.
hero.markdown(
    f"<div class='hero'><h1>📦 GlobalMart stock watch</h1>"
    f"Rashini Gomes, w2053038. Source: {source}"
    f"<div class='kpis'>{items}</div></div>",
    unsafe_allow_html=True
)


# ---------------- Low-stock shelf visualisation ----------------
# LOW-STOCK SHELF VISUALISATION
st.subheader("The emptiest shelves")

# Find the maximum average stock value in the selected view.
# Use 1 as the minimum denominator to avoid division by zero.
max_stock = max(float(view["stock"].max()), 1)

# Initialise the HTML content used to display the stock indicators.
bins = ""

# Generate a shelf indicator for each of the ten lowest-stock product groups.
for r in low.itertuples():

    # Calculate the product's stock level relative to the maximum average stock.
    # Restrict the result to a percentage between 0 and 100.
    relative_level = max(0, min(100, (r.stock / max_stock) * 100))

    # Build an HTML stock container showing the relative stock level,
    # product identifier, warehouse, average stock and at-risk percentage.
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

# Render all generated shelf indicators inside the responsive dashboard grid.
st.markdown(f"<div class='wall'>{bins}</div>", unsafe_allow_html=True)

# Explain how the stock fill percentage is calculated.
# It is relative to the highest average stock in the current view,
# not a measure of the product's actual warehouse capacity.
st.caption(
    "Shelf fill represents stock relative to the highest average stock "
    "in the selected view; it does not represent warehouse capacity."
)


# ---------------- Analytical charts ----------------
# Divide the dashboard into two columns for the fulfilment and risk charts.
left, right = st.columns(2)

# Display the order fulfilment time distribution in the left column.
with left:
    st.subheader("How long orders take")

    # Calculate a histogram using 20 bins based on the available fulfilment values.
    counts, edges = np.histogram(
        view["fulfilment"].dropna(),
        bins=20
    )

    # Convert the histogram results into a DataFrame for Altair visualisation.
    hist = pd.DataFrame({
        "start": edges[:-1],
        "end": edges[1:],
        "groups": counts
    })

    # Build a bar chart showing the distribution of average fulfilment times.
    # The horizontal axis represents fulfilment time, while the vertical axis
    # represents the number of product–warehouse groups in each interval.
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

    # Display the fulfilment time chart across the available column width.
    st.altair_chart(chart, use_container_width=True)

# Display the warehouse risk comparison in the right column.
with right:
    st.subheader("Where the risk sits")

    # Create a heatmap using the aggregated product–warehouse data.
    # Each rectangle represents a product within a warehouse.
    risk_chart = alt.Chart(view).mark_rect().encode(

        # Display product identifiers along the horizontal axis.
        x=alt.X("product_id:N", title="Product"),

        # Display warehouse categories along the vertical axis.
        y=alt.Y("category:N", title="Warehouse"),

        # Use the at-risk rate to determine each rectangle's colour.
        # The scale ranges from a light colour for lower risk to red for higher risk.
        color=alt.Color(
            "risk:Q",
            title="At-risk share",
            scale=alt.Scale(
                domain=[0, 1],
                range=["#FFF3D6", AMBER, RED]
            )
        ),

        # Provide warehouse, product, at-risk percentage and average stock details
        # when the user inspects a heatmap cell.
        tooltip=[
            "category",
            "product_id",
            alt.Tooltip("risk:Q", title="At-risk share", format=".1%"),
            alt.Tooltip("stock:Q", title="Average stock", format=".1f")
        ]
    ).properties(height=300)

    # Display the warehouse and product risk heatmap.
    st.altair_chart(risk_chart, use_container_width=True)


# ---------------- Lowest-stock product table ----------------
# LOWEST STOCK TABLE
st.subheader("10 lowest-stock product locations")

# Select the fields needed for the detailed lowest-stock table.
# Create a copy so display formatting does not modify the original DataFrame.
display = low[
    ["category", "product_id", "stock", "fulfilment", "risk", "records"]
].copy()

# Ensure the at-risk values are numeric before applying the percentage display format.
display["risk"] = pd.to_numeric(display["risk"], errors="coerce")

# Replace the internal column names with readable labels for dashboard users.
display.columns = [
    "Warehouse",
    "Product",
    "Average stock (units)",
    "Average fulfilment (seconds)",
    "At-risk rate",
    "Records represented"
]

# Display the lowest-stock records in a formatted table.
# Hide the default row index and use the full available dashboard width.
# Configure stock and fulfilment as numeric columns and risk as a percentage.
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
