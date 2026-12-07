"""Verify a batch against its Kafka offsets and the committed PostgreSQL rows."""
import argparse
from contextlib import closing
from time import monotonic, sleep

from kafka import KafkaConsumer, TopicPartition
import psycopg2

from clickstream import BROKER, DATABASE, TOPIC
from data_generator import generate_events, send
from stream_processor import GROUP


def fetch(connection, batch):
    with connection, connection.cursor() as cursor:
        cursor.execute(
            """SELECT event_id, action, score_state, purchase_probability,
                1000 * EXTRACT(EPOCH FROM stored_at - emitted_at)::double precision,
                stored_at, batch, session_id, emitted_at, product, device, price, inference_ms, model_version
            FROM clickstream_events WHERE batch = %s ORDER BY event_id""", (batch,),
        )
        return cursor.fetchall()


def wait_for_offsets(sent):
    expected = {}
    for _, metadata in sent:
        tp = TopicPartition(TOPIC, metadata.partition)
        expected[tp] = max(expected.get(tp, 0), metadata.offset + 1)
    deadline = monotonic() + 55
    with closing(KafkaConsumer(bootstrap_servers=BROKER, group_id=GROUP, enable_auto_commit=False,
                               request_timeout_ms=10_000, session_timeout_ms=6_000)) as consumer:
        while monotonic() < deadline:
            if all((consumer.committed(tp) or 0) >= offset for tp, offset in expected.items()):
                return
            sleep(0.25)
    raise RuntimeError(f"Processor did not commit through {expected}.")


def verify(batch, sessions, state, replay, seed):
    with closing(psycopg2.connect(DATABASE, connect_timeout=5)) as connection:
        original = fetch(connection, batch)
        if replay != bool(original):
            raise RuntimeError("Replay requires an existing batch. Use a fresh name for a new batch.")
        sent = send(generate_events(batch, seed, sessions))
        wait_for_offsets(sent)
        rows = fetch(connection, batch)
        expected = {str(event.event_id): event.action for event, _ in sent}
        if len(rows) != len(sent) or {row[0]: row[1] for row in rows} != expected:
            raise RuntimeError(f"Stored rows do not match the {len(sent)} produced events.")
        if replay and original != rows:
            raise RuntimeError("Replay changed stored rows.")
        for _, action, actual_state, probability, latency, *_ in rows:
            target = "skipped" if action == "purchase" else state
            if actual_state != target or (probability is None) != (target != "scored") or latency < 0:
                raise RuntimeError(f"Unexpected stored result for {action}: {actual_state}, {probability}, {latency}")
        with connection, connection.cursor() as cursor:
            cursor.execute(
                """SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY delay),
                    percentile_cont(0.95) WITHIN GROUP (ORDER BY delay)
                FROM (SELECT 1000 * EXTRACT(EPOCH FROM stored_at - emitted_at) AS delay
                      FROM clickstream_events WHERE batch = %s) AS timings""", (batch,),
            )
            p50, p95 = cursor.fetchone()
    scored = sum(row[2] == "scored" for row in rows)
    unavailable = sum(row[2] == "unavailable" for row in rows)
    metrics = f"{p50:.1f} | {p95:.1f}" if not replay else "— | —"
    inserted = 0 if replay else len(rows)
    label = "Replay" if replay else batch.title()
    print(f"| {label} | {len(sent)} | {inserted} | {len(rows)} | {scored} | {unavailable} | {metrics} |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch")
    parser.add_argument("--sessions", type=int, required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--state", choices=("scored", "unavailable"), default="scored")
    parser.add_argument("--replay", action="store_true")
    args = parser.parse_args()
    verify(args.batch, args.sessions, args.state, args.replay, args.seed)
