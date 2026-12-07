"""Print a bounded sample of broker messages for debugging."""
import argparse

from clickstream import BROKER, TOPIC


def main():
    from kafka import KafkaConsumer

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=10)
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive")
    consumer = KafkaConsumer(
        TOPIC, bootstrap_servers=BROKER, auto_offset_reset="earliest", consumer_timeout_ms=5000,
    )
    try:
        for index, record in enumerate(consumer, start=1):
            print(record.partition, record.offset, record.value.decode("utf-8", errors="replace"))
            if index >= args.limit:
                break
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
