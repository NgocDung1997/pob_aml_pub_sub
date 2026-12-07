"""Offline unit tests for the Hybrid Cloud AML PoC (no GCP network calls required)."""
import os
import shutil
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

POC_ROOT = Path(__file__).resolve().parents[1]
if str(POC_ROOT) not in sys.path:
    sys.path.insert(0, str(POC_ROOT))

from config import MAX_MESSAGES_PER_RUN, load_pubsub_settings  # noqa: E402
from producer import FRAUD_TARGET, build_transactions  # noqa: E402
from spark_aml_consumer import create_spark_session, detect_aml_smurfing  # noqa: E402


class TestAmlPocOffline(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._tmp_spark = POC_ROOT.parent / "_tmp" / "poc_aml_spark_test"
        os.environ["SPARK_LOCAL_DIRS"] = str(cls._tmp_spark)
        cls.spark = create_spark_session("test-poc-aml-offline")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()
        shutil.rmtree(cls._tmp_spark, ignore_errors=True)

    def test_build_transactions_contract(self) -> None:
        base = datetime(2026, 12, 7, 12, 30, 50, tzinfo=timezone.utc)
        labeled = build_transactions(base_time=base, seed=42)
        self.assertEqual(len(labeled), 25)

        normal = [ev for lbl, ev in labeled if lbl == "NORMAL"]
        fraud = [ev for lbl, ev in labeled if lbl == "SIMULATED_FRAUD"]
        self.assertEqual(len(normal), 20)
        self.assertEqual(len(fraud), 5)

        for ev in normal:
            self.assertNotEqual(ev["source_account"], ev["destination_account"])
            self.assertGreaterEqual(ev["amount"], 50_000)
            self.assertLessEqual(ev["amount"], 5_000_000)

        fraud_senders = {ev["source_account"] for ev in fraud}
        self.assertEqual(len(fraud_senders), 5)
        for ev in fraud:
            self.assertEqual(ev["destination_account"], FRAUD_TARGET)
            self.assertGreaterEqual(ev["amount"], 9_200_000)
            self.assertLessEqual(ev["amount"], 9_900_000)

        timestamps = [
            datetime.strptime(ev["timestamp"], "%Y-%m-%dT%H:%M:%SZ") for ev in fraud
        ]
        self.assertLess((max(timestamps) - min(timestamps)).total_seconds(), 30)

    def test_safety_cap_blocks_over_50_messages(self) -> None:
        with self.assertRaises(ValueError):
            build_transactions(normal_count=MAX_MESSAGES_PER_RUN, fraud_count=1)

    def test_spark_detects_smurfing_even_across_minute_boundary(self) -> None:
        # Anchor base_time at :50 so the 5 fraud events straddle HH:MM:00
        base = datetime(2026, 12, 7, 12, 30, 50, tzinfo=timezone.utc)
        events = [ev for _, ev in build_transactions(base_time=base, seed=7)]
        alerts = detect_aml_smurfing(self.spark, events).collect()

        self.assertEqual(len(alerts), 1)
        alert = alerts[0]
        self.assertEqual(alert["destination_account"], FRAUD_TARGET)
        self.assertEqual(alert["unique_senders"], 5)
        self.assertEqual(alert["total_txns"], 5)
        self.assertGreaterEqual(alert["total_amount"], 46_000_000)

    def test_spark_returns_zero_alerts_for_normal_only(self) -> None:
        events = [ev for _, ev in build_transactions(normal_count=20, fraud_count=0, seed=7)]
        alerts = detect_aml_smurfing(self.spark, events).collect()
        self.assertEqual(alerts, [])

    def test_config_rejects_missing_project_or_key(self) -> None:
        saved_proj = os.environ.pop("GCP_PROJECT_ID", None)
        saved_cred = os.environ.pop("GOOGLE_APPLICATION_CREDENTIALS", None)
        try:
            missing_env = POC_ROOT / "nonexistent.env"
            with self.assertRaises(ValueError):
                load_pubsub_settings(env_path=missing_env)

            os.environ["GCP_PROJECT_ID"] = "my-test-project"
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = str(POC_ROOT / "missing_key.json")
            with self.assertRaises(FileNotFoundError):
                load_pubsub_settings(env_path=missing_env)
        finally:
            if saved_proj is not None:
                os.environ["GCP_PROJECT_ID"] = saved_proj
            else:
                os.environ.pop("GCP_PROJECT_ID", None)
            if saved_cred is not None:
                os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = saved_cred
            else:
                os.environ.pop("GOOGLE_APPLICATION_CREDENTIALS", None)


if __name__ == "__main__":
    unittest.main()
