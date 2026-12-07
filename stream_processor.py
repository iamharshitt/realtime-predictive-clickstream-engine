"""Persist each Kafka event once, committing its offset after the database transaction."""
from contextlib import closing
from time import perf_counter

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata
import psycopg2
from pydantic import BaseModel, Field, ValidationError
import requests

from clickstream import BROKER, DATABASE, PREDICT_URL, TOPIC, Event

GROUP = "clickstream-processor"
SCHEMA = """
CREATE TABLE IF NOT EXISTS clickstream_events (
    event_id UUID PRIMARY KEY,
    batch TEXT NOT NULL,
    session_id UUID NOT NULL,
    emitted_at TIMESTAMPTZ NOT NULL,
    stored_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    product TEXT NOT NULL,
    action TEXT NOT NULL,
    device TEXT NOT NULL,
    price NUMERIC(12, 2) NOT NULL,
    score_state TEXT NOT NULL CHECK (score_state IN ('scored', 'unavailable', 'skipped')),
    purchase_probability DOUBLE PRECISION,
    inference_ms DOUBLE PRECISION,
    model_version TEXT,
    CHECK ((score_state = 'scored') = (purchase_probability IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS clickstream_events_latest ON clickstream_events (stored_at DESC);
CREATE INDEX IF NOT EXISTS clickstream_events_batch ON clickstream_events (batch);
CREATE TABLE IF NOT EXISTS clickstream_rejections (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    event_offset BIGINT NOT NULL,
    stored_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    reason TEXT NOT NULL,
    PRIMARY KEY (topic, partition_id, event_offset)
);
"""


class Prediction(BaseModel):
    purchase_probability: float = Field(ge=0, le=1, allow_inf_nan=False)
    model_version: str = Field(min_length=1)


def score(event, http):
    if event.action == "purchase":
        return "skipped", None, None, None
    start = perf_counter()
    try:
        response = http.post(PREDICT_URL, json=event.prefix.model_dump(), timeout=0.5)
        response.raise_for_status()
        prediction = Prediction.model_validate_json(response.content)
    except (requests.RequestException, ValidationError):
        return "unavailable", None, (perf_counter() - start) * 1000, None
    return (
        "scored", prediction.purchase_probability, (perf_counter() - start) * 1000, prediction.model_version
    )


def persist(connection, http, message):
    with connection, connection.cursor() as cursor:
        try:
            event = Event.model_validate_json(message.value)
        except ValidationError:
            cursor.execute(
                """INSERT INTO clickstream_rejections (topic, partition_id, event_offset, reason)
                VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING""",
                (message.topic, message.partition, message.offset, "invalid event schema"),
            )
            return
        cursor.execute("SELECT 1 FROM clickstream_events WHERE event_id = %s", (str(event.event_id),))
        if cursor.fetchone():
            return
        state, probability, latency, version = score(event, http)
        cursor.execute(
            """INSERT INTO clickstream_events (
                event_id, batch, session_id, emitted_at, product, action, device, price,
                score_state, purchase_probability, inference_ms, model_version
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING""",
            (str(event.event_id), event.batch, str(event.session_id), event.emitted_at,
             event.product, event.action, event.prefix.device, event.prefix.price,
             state, probability, latency, version),
        )


def run():
    if not DATABASE:
        raise RuntimeError("Set DATABASE_URL or SUPABASE_DB_URL.")
    with closing(psycopg2.connect(DATABASE, connect_timeout=5)) as connection, requests.Session() as http:
        with connection, connection.cursor() as cursor:
            cursor.execute(SCHEMA)
        consumer = KafkaConsumer(
            TOPIC, bootstrap_servers=BROKER, group_id=GROUP, enable_auto_commit=False,
            auto_offset_reset="earliest", max_poll_records=100,
        )
        try:
            for message in consumer:
                persist(connection, http, message)
                partition = TopicPartition(message.topic, message.partition)
                consumer.commit({partition: OffsetAndMetadata(message.offset + 1, "", -1)})
        finally:
            consumer.close()


if __name__ == "__main__":
    run()
