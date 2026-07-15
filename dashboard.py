

import os
import pandas as pd
import streamlit as st

st.set_page_config(
    page_title="Log Analytics Dashboard",
    page_icon="",
    layout="wide",
    initial_sidebar_state="expanded",
)

PARQUET_PATH = "output/parsed_logs"
AGG_PATH     = "output/ip_error_summary"
DDOS_THRESHOLD = 100

@st.cache_data(ttl=300)
def load_logs(path: str) -> pd.DataFrame:
    """Read Parquet — Pandas handles the partitioned directory automatically."""
    if not os.path.exists(path):
        return pd.DataFrame()
    df = pd.read_parquet(path)
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"])
    return df


@st.cache_data(ttl=300)
def load_agg(path: str) -> pd.DataFrame:
    if not os.path.exists(path):
        return pd.DataFrame()
    return pd.read_parquet(path)


df  = load_logs(PARQUET_PATH)
agg = load_agg(AGG_PATH)

st.sidebar.title(" Filters")

if df.empty:
    st.error(" No Parquet data found.")
    st.stop()

min_dt = df["event_timestamp"].min().date()
max_dt = df["event_timestamp"].max().date()
date_range = st.sidebar.date_input(
    "Date range", value=(min_dt, max_dt),
    min_value=min_dt, max_value=max_dt
)
if len(date_range) == 2:
    df = df[
        (df["event_timestamp"].dt.date >= date_range[0]) &
        (df["event_timestamp"].dt.date <= date_range[1])
    ]

families = sorted(df["status_family"].dropna().unique())
selected_families = st.sidebar.multiselect(
    "Status families", options=families, default=families
)
df = df[df["status_family"].isin(selected_families)]


methods = sorted(df["http_method"].dropna().unique())
selected_methods = st.sidebar.multiselect(
    "HTTP methods", options=methods, default=methods
)
df = df[df["http_method"].isin(selected_methods)]

st.sidebar.markdown("---")
st.sidebar.caption(f"Showing {len(df):,} rows after filters")


st.title("TimberTrail")
#st.caption("Powered by PySpark Parquet store — reads partition-pruned columns directly")

col1, col2, col3, col4, col5 = st.columns(5)

total       = len(df)
errors      = df["is_error"].sum()
error_rate  = 100 * errors / max(total, 1)
unique_ips  = df["ip_address"].nunique()
avg_bytes   = df["response_bytes"].mean()

col1.metric("Total Requests",   f"{total:,}")
col2.metric("Error Requests",   f"{errors:,}")
col3.metric("Error Rate",       f"{error_rate:.1f}%")
col4.metric("Unique IPs",       f"{unique_ips:,}")
col5.metric("Avg Response",     f"{avg_bytes/1024:.1f} KB")

st.markdown("---")

left, right = st.columns([3, 1])

with left:
    st.subheader(" Hourly Traffic & Error Volume")
    hourly = (
        df.groupby("hour_of_day")
        .agg(
            requests=("ip_address", "count"),
            errors=("is_error", "sum"),
        )
        .reset_index()
        .rename(columns={"hour_of_day": "Hour"})
    )
    st.line_chart(hourly.set_index("Hour")[["requests", "errors"]])

with right:
    st.subheader(" Error Distribution")
    if errors > 0:
        pie_data = (
            df[df["is_error"]]
            .groupby("status_code")
            .size()
            .rename("count")
            .reset_index()
        )
        try:
            import plotly.express as px
            fig = px.pie(
                pie_data,
                values="count",
                names="status_code",
                hole=0.4,
                color_discrete_sequence=px.colors.qualitative.Set2,
            )
            fig.update_layout(margin=dict(t=10, b=10, l=10, r=10), height=280)
            st.plotly_chart(fig, use_container_width=True)
        except ImportError:
            st.bar_chart(pie_data.set_index("status_code"))
    else:
        st.info("No error responses in current filter.")

st.markdown("---")

left2, right2 = st.columns([2, 1])

with left2:
    st.subheader("🔗 Top 10 Endpoints by Traffic")
    top_ep = (
        df.groupby("endpoint_path")
        .agg(requests=("ip_address", "count"))
        .nlargest(10, "requests")
        .reset_index()
    )
    try:
        import plotly.express as px
        fig2 = px.bar(
            top_ep.sort_values("requests"),
            x="requests", y="endpoint_path",
            orientation="h",
            color="requests",
            color_continuous_scale="Blues",
            labels={"requests": "Requests", "endpoint_path": "Endpoint"},
        )
        fig2.update_layout(
            yaxis_title=None, margin=dict(t=10, b=10), height=350,
            coloraxis_showscale=False,
        )
        st.plotly_chart(fig2, use_container_width=True)
    except ImportError:
        st.bar_chart(top_ep.set_index("endpoint_path"))

with right2:
    st.subheader("🛠 HTTP Method Mix")
    method_counts = (
        df.groupby("http_method")
        .size()
        .rename("count")
        .reset_index()
        .sort_values("count", ascending=False)
    )
    st.dataframe(method_counts, use_container_width=True, hide_index=True)

    st.subheader("📦 Response Size Buckets")
    size_counts = (
        df.groupby("size_bucket")
        .size()
        .rename("count")
        .reset_index()
        .sort_values("count", ascending=False)
    )
    st.dataframe(size_counts, use_container_width=True, hide_index=True)

st.markdown("---")

st.subheader(f" Suspected Bad Actors  (≥ {DDOS_THRESHOLD} error requests)")

if not agg.empty:
    suspects = (
        agg[agg["is_suspected_attacker"]]
        .groupby("ip_address")
        .agg(
            total_error_requests=("request_count", "sum"),
            status_codes_used=("status_code", lambda x: sorted(x.unique().tolist())),
            distinct_endpoints=("distinct_endpoints_hit", "max"),
            first_seen=("first_seen", "min"),
            last_seen=("last_seen", "max"),
        )
        .reset_index()
        .sort_values("total_error_requests", ascending=False)
    )

    if suspects.empty:
        st.success(f"No IPs exceeded the {DDOS_THRESHOLD}-error threshold.")
    else:
        st.dataframe(
            suspects.style.background_gradient(
                subset=["total_error_requests"], cmap="Reds"
            ),
            use_container_width=True,
            hide_index=True,
        )
        st.caption(
            f"  {len(suspects)} IP(s) flagged. "
            "Block these at your WAF / security group level."
        )
else:
    st.info("Run `python pipeline.py` to generate the aggregation Parquet.")

st.markdown("---")

st.subheader(" Daily Traffic Trend")
daily = (
    df.groupby(df["event_timestamp"].dt.date)
    .agg(
        requests=("ip_address", "count"),
        errors=("is_error", "sum"),
        unique_ips=("ip_address", "nunique"),
    )
    .reset_index()
    .rename(columns={"event_timestamp": "date"})
)
st.line_chart(daily.set_index("date")[["requests", "errors"]])

st.markdown("---")
st.caption(
    "Data source: Parquet files written by `pipeline.py` "
    "| Partitioned by year/month/day for fast range queries "
    "| Refresh: every 5 min (st.cache_data ttl=300)"
)
