"""StreamLake analytical dashboard reading exported Delta Gold/operational results."""
import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st

EVIDENCE = Path(os.getenv("EVIDENCE_DIR", "/data/evidence"))
EXPORT_ROOT = EVIDENCE / "exports"


def latest_export():
    if not EXPORT_ROOT.exists():
        return None
    candidates = [p for p in EXPORT_ROOT.iterdir() if (p / "summary.json").exists()]
    if not candidates:
        return None
    return max(candidates, key=lambda p: (p / "summary.json").stat().st_mtime)


st.set_page_config(page_title="StreamLake Lakehouse", layout="wide")
st.title("StreamLake — Synthetic Streaming Lakehouse")
st.caption("Synthetic e-commerce events · Kafka → Spark Structured Streaming → Bronze → Silver → Gold (Delta Lake on S3-compatible storage)")

export = latest_export()
if export is None:
    st.warning("No exported pipeline results found yet. Run the acceptance/benchmark pipeline first.")
    st.stop()

summary = json.loads((export / "summary.json").read_text())
sales = pd.DataFrame(json.loads((export / "sales_windows.json").read_text()))
product = pd.DataFrame(json.loads((export / "product_activity.json").read_text()))
conversion = pd.DataFrame(json.loads((export / "customer_conversion.json").read_text()))
stats = pd.DataFrame(json.loads((export / "event_stats.json").read_text()))
quarantine = pd.DataFrame(json.loads((export / "quarantine_sample.json").read_text())) if (export / "quarantine_sample.json").exists() else pd.DataFrame()

st.subheader("Layer and quality overview")
layers = summary["layers"]
cols = st.columns(5)
cols[0].metric("Bronze rows", f"{layers['bronze_rows']:,}")
cols[1].metric("Silver rows (unique events)", f"{layers['silver_rows']:,}")
cols[2].metric("Late events (Silver)", f"{layers['silver_late_rows']:,}")
cols[3].metric("Quarantined events", f"{layers['quarantine_rows']:,}")
cols[4].metric("Gold sales windows", f"{summary['table_row_counts']['sales_windows']:,}")
st.caption(f"Namespace: `{summary['namespace']}` · window {summary['window_seconds']}s · watermark {summary['watermark_seconds']}s · synthetic data")

st.subheader("Event-time revenue windows (Gold)")
if sales.empty:
    st.info("No Gold sales windows.")
else:
    sales = sales.sort_values("window_start")
    st.dataframe(sales, use_container_width=True)
    sales["gross_usd"] = sales["gross_revenue_cents"] / 100
    sales["net_usd"] = sales["net_revenue_cents"] / 100
    st.bar_chart(sales.set_index("window_start")[["gross_usd", "net_usd"]])

st.subheader("Product activity (Gold)")
if product.empty:
    st.info("No product activity rows.")
else:
    grouped = product.groupby("product_id")[["views", "carts", "units"]].sum().sort_values("carts", ascending=False)
    st.dataframe(grouped, use_container_width=True)
    st.bar_chart(grouped[["views", "carts"]])

st.subheader("Customer conversion by window (Gold)")
if conversion.empty:
    st.info("No conversion rows.")
else:
    st.dataframe(conversion.sort_values("window_start"), use_container_width=True)

st.subheader("Quarantined events by reason")
if summary["quarantine_reasons"]:
    st.bar_chart(pd.Series(summary["quarantine_reasons"]))
else:
    st.info("No quarantined events.")

st.subheader("Processing statistics per micro-batch")
if stats.empty:
    st.info("No stats rows.")
else:
    st.dataframe(stats, use_container_width=True)

st.subheader("Failure handling")
st.markdown(
    "Malformed JSON, missing required fields, unsupported schema versions and invalid values are "
    "written to the Delta quarantine table with Kafka coordinates and a reason code. Duplicate "
    "event IDs are counted but not re-inserted. Restarts resume from Spark checkpoints and all "
    "writes are idempotent keyed by Kafka offset, event_id or Gold window key."
)
