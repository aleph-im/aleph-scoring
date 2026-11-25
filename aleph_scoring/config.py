import json
import logging
from datetime import timedelta
from pathlib import Path
from typing import Any, List, Optional

from pydantic import BaseSettings, HttpUrl


class Settings(BaseSettings):
    NODE_DATA_HOST: str = "https://official.aleph.cloud"
    NODE_DATA_ADDR: str = "0xa1B3bb7d2332383D96b7796B908fB7f7F3c2Be10"

    ALLOWED_METRICS_SENDER: List[str] = [
        "0x289670c1703551198cb16b7608fAb4946181D339",
        "0xDBCED11DFc1b95cb6683a89e6c7beF32Facfc0F6",
    ]

    DATABASE_USER = "aleph"
    DATABASE_PASSWORD = "569b8f23-0de6-4927-a15d-7157d8583e43"
    DATABASE_DATABASE = "aleph"
    DATABASE_HOST = "127.0.0.1"
    DATABASE_PORT = 5432

    ALEPH_POST_TYPE_CHANNEL: Optional[str] = "aleph-scoring"
    ALEPH_POST_TYPE_METRICS: str = "aleph-network-metrics"
    ALEPH_POST_TYPE_EXECUTIONS: str = "aleph-network-executions"
    ALEPH_POST_TYPE_SCORES: str = "aleph-scoring-scores"
    ASN_DB_DIRECTORY: Path = Path(__file__).parent.parent / "asn"
    ASN_DB_REFRESH_PERIOD_DAYS: int = 1
    DAEMON_MODE_PERIOD_HOURS: int = 24
    EXECUTIONS_DAEMON_PERIOD_HOURS: int = 1
    EXPORT_DATAFRAME: bool = False
    ETHEREUM_PRIVATE_KEY: Optional[str] = None
    # If a path is precised, it takes precedence over the private key string
    ETHEREUM_PRIVATE_KEY_PATH: Optional[Path] = None
    HTTP_REQUEST_TIMEOUT: float = 10.0
    MAX_CONCURRENT_MEASUREMENTS: int = 10
    LATENCY_SAMPLES: int = 3
    ICMP_PING_COUNT: int = 9
    DNS_CACHE_TTL_SECONDS: int = 900
    METRICS_DAEMON_PERIOD_HOURS: int = 1
    LOGGING_LEVEL: int = logging.DEBUG
    SENTRY_DSN: Optional[HttpUrl] = None
    SENTRY_DSN_PATH: Optional[Path] = None

    DIAGNOSTIC_VM_ITEM_HASH = (
        "63faf8b5db1cf8d965e6a464a0cb8062af8e7df131729e48738342d956f29ace"
    )

    VERSION_GRACE_PERIOD: timedelta = timedelta(weeks=2)
    SCORE_METRICS_PERIOD: timedelta = timedelta(days=2 * 365)
    # Since the scoring is influenced by the lack of metrics, mostly recent ones,
    # scoring will not be performed if metrics are older than this threshold.
    MAX_METRICS_AGE: timedelta = timedelta(hours=3)

    # A CRN must keep a stable IPv4 and IPv6 /64. Over IP_STABILITY_WINDOW, a
    # node is penalized (score forced to 0) if it lacks either address family or
    # if its IPv4 or its IPv6 /64 prefix changes at least IP_MAX_CHANGES times
    # (host bits within the /64 may rotate freely). Enforcement is off until
    # enough IP history has accumulated.
    IP_STABILITY_WINDOW: timedelta = timedelta(days=365)
    IP_MAX_CHANGES: int = 2
    IP_STABILITY_ENFORCED: bool = False

    # When several CRNs share an IPv4 or an IPv6 /64, only the earliest-registered
    # one is scored; the rest are treated as duplicates and forced to 0.
    DUPLICATE_IP_ENFORCED: bool = True

    # A CRN that has not proven it is a real CRN within DEAD_NODE_WINDOW is
    # considered dead and forced to 0, so schedulers do not pick a host that is
    # no longer running aleph-vm. Off by default; the status field is always
    # published so consumers can act on it before enforcement is enabled.
    DEAD_NODE_WINDOW: timedelta = timedelta(hours=24)
    DEAD_NODE_ENFORCED: bool = False

    class Config:
        env_file = ".env"
        env_prefix = "ALEPH_SCORING_"

        @classmethod
        def parse_env_var(cls, field_name: str, raw_val: str) -> Any:
            """Accept a JSON array or a comma-separated list from the env."""
            if field_name.lower() == "allowed_metrics_sender":
                stripped = raw_val.strip()
                if stripped.startswith("["):
                    return json.loads(stripped)
                return [
                    sender.strip()
                    for sender in stripped.split(",")
                    if sender.strip()
                ]
            return cls.json_loads(raw_val)


settings = Settings()
