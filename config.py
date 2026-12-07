"""
Shared configuration and validation helpers for the Hybrid Cloud AML Pub/Sub PoC.

Loads non-empty settings from a local .env file (without overwriting already-exported
environment variables) and validates GCP Pub/Sub configuration before network calls.
"""
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Dict

POC_ROOT = Path(__file__).resolve().parent
DEFAULT_ENV_FILE = POC_ROOT / ".env"

# Safety guardrails (0-cost PoC constraint)
MAX_MESSAGES_PER_RUN = 50
DEFAULT_TOPIC_ID = "bank-transactions"
DEFAULT_SUBSCRIPTION_ID = "spark-aml-sub"
_PLACEHOLDER_VALUES = {"", "your-gcp-project-id", "change-me"}


def load_dotenv_file(env_path: Path = DEFAULT_ENV_FILE) -> Dict[str, str]:
    """Parse key=value pairs from `env_path` into os.environ (without overwriting existing vars)."""
    loaded: Dict[str, str] = {}
    if not env_path.is_file():
        return loaded
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val
            loaded[key] = val
    return loaded


@dataclass(frozen=True)
class PubSubSettings:
    project_id: str
    topic_id: str
    subscription_id: str
    credentials_path: str
    emulator_host: str


def load_pubsub_settings(
    require_credentials: bool = True,
    env_path: Path = DEFAULT_ENV_FILE,
) -> PubSubSettings:
    """Load and validate Pub/Sub settings from environment / .env."""
    load_dotenv_file(env_path)

    project_id = os.environ.get("GCP_PROJECT_ID", "").strip()
    if project_id in _PLACEHOLDER_VALUES:
        raise ValueError(
            "GCP_PROJECT_ID is not configured. Set it in PoC_AML_PubSub/.env or the environment."
        )

    topic_id = os.environ.get("PUBSUB_TOPIC_ID", DEFAULT_TOPIC_ID).strip() or DEFAULT_TOPIC_ID
    subscription_id = (
        os.environ.get("PUBSUB_SUBSCRIPTION_ID", DEFAULT_SUBSCRIPTION_ID).strip()
        or DEFAULT_SUBSCRIPTION_ID
    )
    emulator_host = os.environ.get("PUBSUB_EMULATOR_HOST", "").strip()
    credentials_path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "").strip()

    if require_credentials and not emulator_host:
        if not credentials_path:
            raise ValueError(
                "GOOGLE_APPLICATION_CREDENTIALS is not set. Point it to the Service Account JSON key "
                "(recommended: E:/Study/LakeHouseProject/_private/gcp_aml_pubsub_sa.json)."
            )
        if not Path(credentials_path).is_file():
            raise FileNotFoundError(
                f"GCP Service Account JSON key not found at: {credentials_path}"
            )

    return PubSubSettings(
        project_id=project_id,
        topic_id=topic_id,
        subscription_id=subscription_id,
        credentials_path=credentials_path,
        emulator_host=emulator_host,
    )
