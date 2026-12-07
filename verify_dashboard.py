"""Smoke-test the Streamlit dashboard against the replay database."""
from streamlit.testing.v1 import AppTest


if __name__ == "__main__":
    app = AppTest.from_file("dashboard.py").run(timeout=15)
    if app.exception or app.error:
        raise RuntimeError(f"Dashboard failed: {app.exception or app.error}")
    metrics = {metric.label: metric.value.replace(",", "") for metric in app.metric}
    if metrics.get("Inference failures") != "12" or not app.dataframe:
        raise RuntimeError("Dashboard did not show the outage and stored events.")
    parts = ("Scored events", "Inference failures", "Purchase events")
    if int(metrics["Stored events"]) != sum(int(metrics[label]) for label in parts):
        raise RuntimeError("Dashboard totals do not reconcile.")
    if not metrics["End-to-end p95"].endswith(" ms"):
        raise RuntimeError("Dashboard did not show measured latency.")
    print("Dashboard showed real stored totals, outage failures, and latency.")
