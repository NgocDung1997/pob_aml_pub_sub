# Hybrid Cloud PoC: Near Real-time AML & Post-transaction Fraud Detection

Proof-of-Concept demonstrating a hybrid cloud AML smurfing detector:
- **Ingestion (GCP Cloud):** simulated bank transactions published to **Google Cloud Pub/Sub** (`bank-transactions`).
- **Analytics & Alerting (Local):** **PySpark (`local[*]`)** pulls a bounded batch from `spark-aml-sub`, aggregates over a tumbling time window (`F.window`), and flags smurfing behavior (`unique_senders >= 3` AND `total_amount >= 30,000,000` VND).

## Layout
```text
PoC_AML_PubSub/
├── .env.example             # Committed template (copy to .env before live GCP test)
├── .gitignore               # Blocks .env, JSON keys, caches, and logs
├── config.py                # Shared .env loader, validation, and PoC safety guardrails
├── producer.py              # Bounded event generator (20 normal + 5 smurfing) → Pub/Sub
├── spark_aml_consumer.py    # Bounded pull + ack → PySpark windowing & AML rule evaluation
├── requirements.txt         # google-cloud-pubsub, pyspark
└── tests/
    └── test_aml_logic.py    # Offline unit + Spark local[*] tests (no GCP call needed)
```

## Credential Storage Design (`.env` vs Service Account JSON key)
- Keep non-key settings (`GCP_PROJECT_ID`, `PUBSUB_TOPIC_ID`, `PUBSUB_SUBSCRIPTION_ID`) in **`PoC_AML_PubSub/.env`** (git-ignored).
- Keep the **GCP Service Account JSON key** **separate** from `.env`, stored in the workspace secrets folder outside all git repositories:
  `E:\Study\LakeHouseProject\_private\gcp_aml_pubsub_sa.json`, and reference its path via `GOOGLE_APPLICATION_CREDENTIALS` in `.env`.
- Do **not** embed raw JSON key contents or API keys inside `.env` or source files.

## Prerequisites & Setup (when ready to test on GCP)
1. Install Python dependencies (recommended inside a venv on drive `E:`):
   ```powershell
   pip install -r requirements.txt
   ```
2. On GCP:
   - Enable the **Cloud Pub/Sub API** in your project.
   - Create Topic `bank-transactions` and Pull Subscription `spark-aml-sub`.
   - Create a Service Account with `Pub/Sub Publisher` + `Pub/Sub Subscriber` roles (or `Pub/Sub Editor`), download the JSON key, and save it to `E:\Study\LakeHouseProject\_private\gcp_aml_pubsub_sa.json`.
3. Copy `.env.example` → `.env` and fill in `GCP_PROJECT_ID` (and key path if different).

## Run Commands
```powershell
# 1. Offline verification (no GCP credentials required)
python -m unittest discover -s tests -v

# 2. Live Hybrid Cloud test: publish 25 simulated events (20 normal + 5 smurfing)
python producer.py

# 3. Live Hybrid Cloud test: pull from Pub/Sub and run Spark AML windowing
python spark_aml_consumer.py
```

## GCP Cleanup Reminder (after demo)
Delete the test subscription and topic on GCP so no stray backlog remains:
```bash
gcloud pubsub subscriptions delete spark-aml-sub
gcloud pubsub topics delete bank-transactions
```
