"""Send a bounded, seeded batch. Reuse the batch name and seed to replay its IDs."""
import argparse
from datetime import datetime, timezone
import json
from random import Random
from uuid import NAMESPACE_URL, uuid5

from kafka import KafkaProducer

from clickstream import BROKER, TOPIC, Event, synthetic_session


def generate_events(batch, seed, count):
    rng = Random(seed)
    for index in range(count):
        product, prefix, purchase = synthetic_session(rng)
        session = uuid5(NAMESPACE_URL, f"clickstream/{batch}/{index}")
        actions = ["add_to_cart" if prefix.in_cart else "view"]
        if purchase:
            actions.append("purchase")
        for action in actions:
            yield Event(
                event_id=uuid5(session, action),
                batch=batch,
                session_id=session,
                emitted_at=datetime.now(timezone.utc),
                action=action,
                product=product,
                prefix=prefix,
            )


def send(events):
    producer = KafkaProducer(bootstrap_servers=BROKER, acks="all", max_block_ms=20_000)
    with_proof = []
    try:
        for event in events:
            future = producer.send(
                TOPIC, key=event.session_id.bytes, value=event.model_dump_json().encode(),
            )
            with_proof.append((event, future))
        return [(event, future.get(timeout=20)) for event, future in with_proof]
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", default="demo")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--sessions", type=int, default=100)
    args = parser.parse_args()
    if not 1 <= args.sessions <= 10_000:
        parser.error("--sessions must be between 1 and 10000")
    results = send(generate_events(args.batch, args.seed, args.sessions))
    print(json.dumps({"batch": args.batch, "produced": len(results)}))
