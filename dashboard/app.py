from pathlib import Path

import pandas as pd
import streamlit as st

st.set_page_config(page_title="UrbanFlow Dashboard", layout="wide")
st.title("UrbanFlow — Traffic Analytics Dashboard")

DATA_DIR = Path("data/processed/batch_kpis/csv")


def load_csv_outputs(base_dir: Path) -> pd.DataFrame:
    files = list(base_dir.glob("part-*.csv"))
    if not files:
        return pd.DataFrame()
    frames = [pd.read_csv(file) for file in files]
    return pd.concat(frames, ignore_index=True)


df = load_csv_outputs(DATA_DIR)

if df.empty:
    st.warning("No processed KPI files found. Run the Spark batch job first.")
    st.code("python3 data-generator/generator.py --mode file --count 5000 --output data/raw/traffic_events/events.jsonl\nbash scripts/submit-batch-job.sh")
    st.stop()

st.sidebar.header("Filters")
city = st.sidebar.multiselect("City", sorted(df["city"].dropna().unique()), default=sorted(df["city"].dropna().unique()))
road = st.sidebar.multiselect("Road", sorted(df["road_id"].dropna().unique()), default=sorted(df["road_id"].dropna().unique()))

filtered = df[df["city"].isin(city) & df["road_id"].isin(road)]

col1, col2, col3 = st.columns(3)
col1.metric("Traffic volume", int(filtered["traffic_volume"].sum()))
col2.metric("Average speed", round(filtered["avg_speed"].mean(), 2))
col3.metric("High severity windows", int((filtered["severity"] == "HIGH").sum()))

st.subheader("Road KPI Table")
st.dataframe(filtered.sort_values(["city", "road_id", "hour"]), use_container_width=True)

st.subheader("Average Speed by Road")
st.bar_chart(filtered.groupby("road_id")["avg_speed"].mean())

st.subheader("Traffic Volume by Hour")
st.line_chart(filtered.groupby("hour")["traffic_volume"].sum())

st.subheader("Congestion Ratio by Road")
st.bar_chart(filtered.groupby("road_id")["congestion_ratio"].mean())
