"""
Incremental ingestion of NYC 311 service requests from the Socrata Open Data API
into raw.service_requests on SQL Server.

Design notes
------------
* Watermark on created_date, stored in ops.watermark.
* A lookback window (config: socrata.lookback_days) re-pulls recently created rows
  so that closures / status changes that happened after creation are captured.
* Rows land in raw.service_requests_stg, then a MERGE on unique_key upserts into
  raw.service_requests. That makes a rerun of any day idempotent.
* $order=created_date,unique_key guarantees a stable page order. Without a
  deterministic sort Socrata can repeat or skip rows across pages.

Usage
-----
    python -m src.ingest                      # incremental from watermark
    python -m src.ingest --since 2024-01-01   # explicit start
    python -m src.ingest --since 2024-01-01 --backfill --until 2024-04-01
    python -m src.ingest --dry-run            # fetch + report, no writes
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

import requests

from . import db as dbmod
from .config import DbConfig, SocrataConfig, load

log = logging.getLogger("ingest")

SOURCE_NAME = "nyc311_service_requests"
STG_TABLE = "raw.service_requests_stg"
MERGE_PROC = "raw.usp_merge_service_requests"

# Socrata field -> (raw table column, python caster)
FIELDS: dict[str, str] = {
    "unique_key": "unique_key",
    "created_date": "created_date",
    "closed_date": "closed_date",
    "due_date": "due_date",
    "resolution_action_updated_date": "resolution_action_updated_date",
    "agency": "agency",
    "agency_name": "agency_name",
    "complaint_type": "complaint_type",
    "descriptor": "descriptor",
    "location_type": "location_type",
    "incident_zip": "incident_zip",
    "incident_address": "incident_address",
    "city": "city",
    "borough": "borough",
    "community_board": "community_board",
    "open_data_channel_type": "open_data_channel_type",
    "status": "status",
    "resolution_description": "resolution_description",
    "latitude": "latitude",
    "longitude": "longitude",
}

DATE_COLS = {
    "created_date",
    "closed_date",
    "due_date",
    "resolution_action_updated_date",
}
FLOAT_COLS = {"latitude", "longitude"}
COLUMNS = list(FIELDS.values())

# Free-text field that occasionally exceeds the column width in the raw table.
MAX_TEXT = {"resolution_description": 4000, "incident_address": 255,
            "descriptor": 255, "complaint_type": 255, "agency_name": 255}


# --------------------------------------------------------------------------- #
# fetching
# --------------------------------------------------------------------------- #

def _session(cfg: SocrataConfig) -> requests.Session:
    s = requests.Session()
    s.headers.update({"Accept": "application/json",
                      "User-Agent": "nyc311-sla-pipeline/1.0"})
    if cfg.app_token:
        # Without a token Socrata throttles aggressively and shares a low anon quota.
        s.headers["X-App-Token"] = cfg.app_token
    return s


def _get_with_retry(session: requests.Session, url: str, params: dict,
                    cfg: SocrataConfig) -> list[dict[str, Any]]:
    last_err: Exception | None = None
    for attempt in range(1, cfg.max_retries + 1):
        try:
            resp = session.get(url, params=params, timeout=60)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise requests.HTTPError(f"HTTP {resp.status_code}: {resp.text[:200]}")
            resp.raise_for_status()
            return resp.json()
        except Exception as exc:  # noqa: BLE001 - retry on anything transient
            last_err = exc
            sleep_for = cfg.backoff_seconds * (2 ** (attempt - 1))
            log.warning("request failed (attempt %s/%s): %s -- retrying in %.1fs",
                        attempt, cfg.max_retries, exc, sleep_for)
            time.sleep(sleep_for)
    raise RuntimeError(f"Socrata request failed after {cfg.max_retries} attempts") from last_err


def _build_where(since: datetime, until: datetime | None) -> str:
    clause = f"created_date >= '{since.strftime('%Y-%m-%dT%H:%M:%S')}'"
    if until:
        clause += f" AND created_date < '{until.strftime('%Y-%m-%dT%H:%M:%S')}'"
    return clause


def fetch_pages(cfg: SocrataConfig, since: datetime,
                until: datetime | None = None) -> Iterator[list[dict[str, Any]]]:
    """Yield pages of raw Socrata records."""
    session = _session(cfg)
    offset = 0
    select = ",".join(FIELDS.keys())

    while True:
        params = {
            "$select": select,
            "$where": _build_where(since, until),
            "$order": "created_date,unique_key",  # stable paging
            "$limit": cfg.page_size,
            "$offset": offset,
        }
        page = _get_with_retry(session, cfg.endpoint, params, cfg)
        if not page:
            break
        log.info("fetched %s rows at offset %s", len(page), offset)
        yield page
        if len(page) < cfg.page_size:
            break
        offset += cfg.page_size


# --------------------------------------------------------------------------- #
# shaping
# --------------------------------------------------------------------------- #

def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).replace(tzinfo=None)
    except ValueError:
        log.debug("unparseable datetime: %r", value)
        return None


def _parse_float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def to_rows(page: list[dict[str, Any]]) -> list[tuple]:
    """Map Socrata JSON records to positional tuples matching COLUMNS."""
    rows: list[tuple] = []
    for rec in page:
        if not rec.get("unique_key"):
            continue  # cannot merge without a business key
        values = []
        for src, col in FIELDS.items():
            raw = rec.get(src)
            if col in DATE_COLS:
                values.append(_parse_dt(raw))
            elif col in FLOAT_COLS:
                values.append(_parse_float(raw))
            else:
                if raw is not None:
                    raw = str(raw).strip()
                    limit = MAX_TEXT.get(col)
                    if limit and len(raw) > limit:
                        raw = raw[:limit]
                values.append(raw or None)
        rows.append(tuple(values))
    return rows


# --------------------------------------------------------------------------- #
# loading
# --------------------------------------------------------------------------- #

def resolve_start(conn, cfg: SocrataConfig, since_arg: str | None) -> datetime:
    if since_arg:
        return datetime.fromisoformat(since_arg)
    wm = dbmod.get_watermark(conn, SOURCE_NAME)
    if wm is None:
        raise SystemExit(
            "No watermark found. Run an initial backfill first, e.g.\n"
            "    python -m src.ingest --since 2024-01-01 --backfill"
        )
    start = wm - timedelta(days=cfg.lookback_days)
    log.info("watermark=%s, lookback=%sd -> pulling from %s",
             wm, cfg.lookback_days, start)
    return start


def run(since: str | None, until: str | None, backfill: bool, dry_run: bool) -> int:
    socrata_cfg, db_cfg = load()
    until_dt = datetime.fromisoformat(until) if until else None

    with dbmod.connect(db_cfg) as conn:
        start = resolve_start(conn, socrata_cfg, since) if not backfill else \
            datetime.fromisoformat(since or "2024-01-01")

        run_id = None if dry_run else dbmod.start_run(conn, "ingest")
        total = 0
        max_created = start

        try:
            if not dry_run:
                dbmod.truncate(conn, STG_TABLE)

            for page in fetch_pages(socrata_cfg, start, until_dt):
                rows = to_rows(page)
                total += len(rows)
                for r in rows:
                    created = r[COLUMNS.index("created_date")]
                    if created and created > max_created:
                        max_created = created
                if dry_run:
                    continue
                dbmod.bulk_insert(conn, STG_TABLE, COLUMNS, rows)

            if dry_run:
                log.info("DRY RUN: would have loaded %s rows, new watermark %s",
                         total, max_created)
                return total

            log.info("staged %s rows; merging into raw.service_requests", total)
            dbmod.exec_proc(conn, MERGE_PROC)
            dbmod.set_watermark(conn, SOURCE_NAME, max_created)
            dbmod.finish_run(conn, run_id, "success", total)
            log.info("ingest complete: %s rows, watermark -> %s", total, max_created)

        except Exception as exc:  # noqa: BLE001
            if run_id is not None:
                dbmod.finish_run(conn, run_id, "failed", total, str(exc))
            log.exception("ingest failed after %s rows", total)
            raise

    return total


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Ingest NYC 311 requests into SQL Server.")
    p.add_argument("--since", help="ISO start datetime, e.g. 2024-01-01")
    p.add_argument("--until", help="ISO exclusive end datetime")
    p.add_argument("--backfill", action="store_true",
                   help="Ignore the watermark and pull from --since")
    p.add_argument("--dry-run", action="store_true", help="Fetch but do not write")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
        stream=sys.stdout,
    )
    run(args.since, args.until, args.backfill, args.dry_run)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
