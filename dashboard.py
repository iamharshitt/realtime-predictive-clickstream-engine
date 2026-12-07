"""Display measured pipeline activity over a bounded PostgreSQL window."""
from contextlib import closing

import psycopg2
import streamlit as st

from clickstream import DATABASE

st.set_page_config(page_title="Clickstream replay", layout="wide")
st.title("Clickstream replay")
st.caption("Synthetic sessions · Metrics over the last 30 minutes")


@st.fragment(run_every=3)
def dashboard():
    if not DATABASE:
        st.info("Set DATABASE_URL to connect the dashboard to the replay database.")
        return
    try:
        with closing(psycopg2.connect(DATABASE, connect_timeout=3)) as connection, connection.cursor() as cursor:
            cursor.execute("""
                SELECT count(*), count(*) FILTER (WHERE score_state = 'scored'),
                       count(*) FILTER (WHERE score_state = 'unavailable'),
                       count(*) FILTER (WHERE score_state = 'skipped'),
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM stored_at - emitted_at) * 1000),
                       percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM stored_at - emitted_at) * 1000),
                       percentile_cont(0.95) WITHIN GROUP (ORDER BY inference_ms)
                           FILTER (WHERE score_state = 'scored')
                FROM clickstream_events WHERE stored_at >= now() - INTERVAL '30 minutes'
            """)
            events, scored, failed, skipped, p50, p95, inference_p95 = cursor.fetchone()
            cursor.execute("""
                SELECT count(*) FROM clickstream_rejections
                WHERE stored_at >= now() - INTERVAL '30 minutes'
            """)
            rejected, = cursor.fetchone()
            cursor.execute("""
                SELECT stored_at, batch, product, action, score_state, purchase_probability, inference_ms
                FROM clickstream_events WHERE stored_at >= now() - INTERVAL '30 minutes'
                ORDER BY stored_at DESC, event_id DESC LIMIT 50
            """)
            columns = [column.name for column in cursor.description]
            latest = [dict(zip(columns, row)) for row in cursor.fetchall()]
    except psycopg2.errors.UndefinedTable:
        st.info("Waiting for the stream processor to create the event tables.")
        return
    except psycopg2.Error:
        st.error("PostgreSQL is unavailable. Check the database connection and try again.")
        return

    for column, (label, value) in zip(st.columns(5), (
        ("Stored events", events), ("Scored events", scored), ("Inference failures", failed),
        ("Purchase events", skipped), ("Rejected records", rejected),
    )):
        column.metric(label, value)
    for column, (label, value) in zip(st.columns(3), (
        ("End-to-end p50", p50), ("End-to-end p95", p95), ("Successful inference p95", inference_p95),
    )):
        column.metric(label, f"{value:,.1f} ms" if value is not None else "—")
    st.caption("End-to-end latency spans event creation to database insertion. Inference failures have no score.")
    if latest:
        st.subheader("Latest stored events")
        st.dataframe(latest, width="stretch", hide_index=True)
    else:
        st.info("No recent events. Send a seeded batch to populate the dashboard.")


dashboard()
