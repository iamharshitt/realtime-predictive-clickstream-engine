# Predictive clickstream replay

A reproducible data-engineering demo. Seeded clickstream events travel through Kafka, a Python consumer calls a FastAPI inference service, and PostgreSQL stores the result. Streamlit reads stored rows to show recent event counts, latency, and inference failures. All sessions and purchase outcomes are synthetic.

## Reproduce the evidence

With Docker and Docker Compose v2, run:

```sh
bash demo.sh
```

The command starts a disposable local Kafka, PostgreSQL, and inference stack, then writes `demo-report.md`. It runs four phases.

1. **Healthy ingestion** sends 100 seeded sessions and checks which Kafka-acknowledged events PostgreSQL stored.
2. **Replay** restarts the processor, resends the same event IDs, waits for the consumer group offsets, and checks that the rows are unchanged.
3. **Inference outage** stops the inference service and sends a fresh batch. The processor stores those events with a null score and an `unavailable` status.
4. **Recovery** restarts inference and checks that a new batch is scored.

The [CI workflow](https://github.com/iamharshitt/realtime-predictive-clickstream-engine/actions/workflows/replay.yml) publishes the replay and model evaluation report. End-to-end p50 and p95 measure from event creation to database insertion on one runner. They include producer and consumer queuing and describe this seeded batch. Replay has no new inserts, so its storage latency is left blank.

## Open the dashboard

```sh
docker compose build inference
docker compose up -d --wait --no-build
docker compose run --rm --no-deps processor python data_generator.py --batch dashboard --sessions 100
```

Open [localhost:8501](http://localhost:8501). The dashboard refreshes every three seconds and shows stored events, successful scores, observed failures, and latency over the past 30 minutes. Change the batch name to generate a fresh set of event IDs. Use the same batch name, seed, and session count to replay IDs.

Stop the stack with `docker compose down`. The PostgreSQL volume persists across restarts. The disposable replay command uses its own Compose project and deletes that project's data on exit.

## Model and processing behavior

The model estimates whether a session will purchase after its observed prefix. Its inputs are view count, cart state, device, and price. The purchase outcome is generated after that prefix and excluded from the feature vector. One prefix per session enters the evaluation, with separately seeded training and evaluation sessions. The report compares a logistic regression with a global prior and a cart-only baseline using ROC AUC and Brier score. These numbers describe synthetic behavior.

The worker commits Kafka offsets after PostgreSQL commits. A unique event ID prevents a redelivered event from creating a second row. Invalid messages are recorded by topic, partition, and offset so the consumer can continue. A failed inference call remains visible as unavailable. Scores are assigned once and outage rows stay unscored. The local stack is a single-broker demonstration of these behaviors.

Host-run services can use `KAFKA_BOOTSTRAP_SERVERS`, `ML_API_URL`, and `DATABASE_URL` (or `SUPABASE_DB_URL`). The current processor creates `clickstream_events` and `clickstream_rejections`; legacy demo rows in `processed_clicks` are kept separately.
