"""Central config. Everything tunable lives in config.yaml; secrets live in .env."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")


@dataclass(frozen=True)
class SocrataConfig:
    domain: str
    dataset_id: str
    page_size: int
    max_retries: int
    backoff_seconds: float
    lookback_days: int
    app_token: str | None

    @property
    def endpoint(self) -> str:
        return f"https://{self.domain}/resource/{self.dataset_id}.json"


@dataclass(frozen=True)
class DbConfig:
    server: str
    database: str
    driver: str
    trusted_connection: bool
    username: str | None
    password: str | None

    @property
    def conn_str(self) -> str:
        parts = [
            f"DRIVER={{{self.driver}}}",
            f"SERVER={self.server}",
            f"DATABASE={self.database}",
        ]
        if self.trusted_connection:
            parts.append("Trusted_Connection=yes")
        else:
            parts.append(f"UID={self.username}")
            parts.append(f"PWD={self.password}")
        return ";".join(parts) + ";"


def _load_yaml() -> dict:
    with open(ROOT / "config.yaml", "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def load() -> tuple[SocrataConfig, DbConfig]:
    cfg = _load_yaml()
    s, d = cfg["socrata"], cfg["database"]

    socrata = SocrataConfig(
        domain=s["domain"],
        dataset_id=s["dataset_id"],
        page_size=int(s["page_size"]),
        max_retries=int(s["max_retries"]),
        backoff_seconds=float(s["backoff_seconds"]),
        lookback_days=int(s["lookback_days"]),
        app_token=os.getenv("SOCRATA_APP_TOKEN"),
    )
    db = DbConfig(
        server=os.getenv("SQL_SERVER", d.get("server", "localhost")),
        database=os.getenv("SQL_DATABASE", d.get("database", "NYC311")),
        driver=d.get("driver", "ODBC Driver 17 for SQL Server"),
        trusted_connection=bool(d.get("trusted_connection", True)),
        username=os.getenv("SQL_USERNAME"),
        password=os.getenv("SQL_PASSWORD"),
    )
    return socrata, db
