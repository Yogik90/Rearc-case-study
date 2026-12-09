#!/usr/bin/env python3
"""
Ingestion for the Rearc Data Quest.

Lands two sources as raw files in a Unity Catalog Volume:

  * BLS Major Sector Productivity (PR) time-series directory - every file in
    https://download.bls.gov/pub/time.series/pr/, discovered from the directory
    listing (no hardcoded filenames).
  * DataUSA population API - saved as JSON.

Re-runnable by design. A Delta manifest table records what has been landed:

  new file at source        -> downloaded and landed as a new version
  unchanged (size+mtime)    -> skipped without downloading
  listing changed           -> downloaded, SHA-256 compared; landed only if
                               the bytes actually changed
  removed at source         -> soft-deleted: moved to _archive, manifest
                               status = 'removed' (never silently lost)

Every landed file gets its own immutable version folder:

  /Volumes/<catalog>/raw/landing/bls/pr/<file>/<version>/<file>
  /Volumes/<catalog>/raw/landing/population/<version>/population.json

so Auto Loader sees a changed file as a new file (no allowOverwrites needed)
and downstream can always pick "latest version" deterministically.

Usage (Databricks job task):
  ingest.py --source bls        --catalog rearc_quest --contact "Jane Doe <jane@example.com>"
  ingest.py --source population --catalog rearc_quest --contact "Jane Doe <jane@example.com>"
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import shutil
import sys
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from html.parser import HTMLParser
from typing import Dict, List, Optional, Tuple
from urllib.parse import unquote, urljoin, urlparse

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

log = logging.getLogger("quest.ingest")

BLS_SOURCE = "bls_pr"
BLS_URL = "https://download.bls.gov/pub/time.series/pr/"

POPULATION_SOURCE = "datausa_population"
POPULATION_FILE = "population.json"
POPULATION_URL = (
    "https://honolulu-api.datausa.io/tesseract/data.jsonrecords"
    "?cube=acs_yg_total_population_1&drilldowns=Year%2CNation"
    "&locale=en&measures=Population"
)

ACTIVE = "active"
REMOVED = "removed"
VERSION_FORMAT = "%Y%m%dT%H%M%SZ"  # lexicographically sortable == chronological
POLITE_DELAY_SECONDS = 1.0         # be a good citizen on BLS servers
CHUNK_BYTES = 1 << 20


# --------------------------------------------------------------------------- #
# Data model
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class RemoteFile:
    name: str
    url: str
    size: Optional[int]           # None when the listing format is unknown
    last_modified: Optional[str]  # as shown in the listing, used only for equality


@dataclass(frozen=True)
class ManifestEntry:
    name: str
    size: Optional[int]
    last_modified: Optional[str]
    sha256: Optional[str]
    status: str
    version: Optional[str]
    landed_path: Optional[str]


@dataclass(frozen=True)
class Action:
    kind: str  # "new" | "check" | "unchanged" | "removed"
    name: str
    remote: Optional[RemoteFile]


class SyncAborted(RuntimeError):
    """Raised when the source looks broken and acting on it would be destructive."""


# --------------------------------------------------------------------------- #
# Pure logic (unit tested, no Spark / network)
# --------------------------------------------------------------------------- #
# IIS-style listing used by download.bls.gov, e.g.
#   5/7/2025  8:30 AM     2340160 <A HREF="/pub/time.series/pr/pr.data.1.AllData">pr.data.1.AllData</A><br>
_IIS_ENTRY = re.compile(
    r"(?P<date>\d{1,2}/\d{1,2}/\d{4})\s+(?P<time>\d{1,2}:\d{2}\s*[AP]M)\s+"
    r"(?P<size>&lt;dir&gt;|<dir>|\d+)\s+"
    r"<a\s+href=\"(?P<href>[^\"]+)\"[^>]*>",
    re.IGNORECASE,
)


class _HrefCollector(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hrefs: List[str] = []

    def handle_starttag(self, tag, attrs):
        if tag.lower() == "a":
            for key, value in attrs:
                if key.lower() == "href" and value:
                    self.hrefs.append(value)


def _is_direct_child(url: str, base_url: str) -> bool:
    """True only for files directly inside base_url (not parent links, sub-dirs, other hosts)."""
    u, b = urlparse(url), urlparse(base_url)
    if u.netloc != b.netloc or not u.path.startswith(b.path):
        return False
    rest = u.path[len(b.path):]
    return bool(rest) and "/" not in rest


def parse_listing(html: str, base_url: str) -> Dict[str, RemoteFile]:
    """Parse a directory listing into {file_name: RemoteFile}.

    Prefers the IIS format (gives size + last-modified for cheap change
    detection). Falls back to plain <a href> extraction if the format changes;
    in that case size/last_modified are None, which forces a hash comparison
    instead of silently skipping files.
    """
    files: Dict[str, RemoteFile] = {}
    for m in _IIS_ENTRY.finditer(html):
        if "dir" in m["size"].lower():
            continue
        url = urljoin(base_url, m["href"])
        if not _is_direct_child(url, base_url):
            continue
        name = unquote(urlparse(url).path.rsplit("/", 1)[-1])
        clock = re.sub(r"\s+", " ", m["time"]).upper()
        stamp = f"{m['date']} {clock}"
        files[name] = RemoteFile(name, url, int(m["size"]), stamp)
    if files:
        return files

    collector = _HrefCollector()
    collector.feed(html)
    for href in collector.hrefs:
        url = urljoin(base_url, href)
        if _is_direct_child(url, base_url):
            name = unquote(urlparse(url).path.rsplit("/", 1)[-1])
            files[name] = RemoteFile(name, url, None, None)
    return files


def plan_sync(remote: Dict[str, RemoteFile], manifest: Dict[str, ManifestEntry]) -> List[Action]:
    """Decide what to do for every file, given the source listing and our manifest."""
    actions: List[Action] = []
    for name in sorted(remote):
        rf, m = remote[name], manifest.get(name)
        if m is None or m.status != ACTIVE:
            actions.append(Action("new", name, rf))
        elif rf.size is not None and rf.last_modified is not None and \
                (rf.size, rf.last_modified) == (m.size, m.last_modified):
            actions.append(Action("unchanged", name, rf))
        else:
            actions.append(Action("check", name, rf))  # download, then compare hash
    for name in sorted(manifest):
        if manifest[name].status == ACTIVE and name not in remote:
            actions.append(Action("removed", name, None))
    return actions


def check_removal_guard(remote: Dict[str, RemoteFile],
                        manifest: Dict[str, ManifestEntry],
                        max_removed_ratio: float) -> None:
    """Refuse to archive most of the dataset because of a broken/partial listing."""
    active = [m for m in manifest.values() if m.status == ACTIVE]
    if not active:
        return
    if not remote:
        raise SyncAborted("Source listing returned no files; refusing to archive everything.")
    removed = [m for m in active if m.name not in remote]
    ratio = len(removed) / len(active)
    if ratio > max_removed_ratio:
        raise SyncAborted(
            f"{len(removed)}/{len(active)} active files missing from source "
            f"({ratio:.0%} > {max_removed_ratio:.0%} threshold): "
            f"{sorted(m.name for m in removed)}. Investigate before re-running."
        )


def population_fingerprint(payload: dict) -> str:
    """Content hash of the population records only.

    Ignores response metadata and record order, so an API that re-orders rows or
    adds a request timestamp doesn't trigger a pointless new version.
    """
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, list) or not data:
        raise ValueError("Population payload has no non-empty 'data' array")
    rows = sorted(json.dumps(r, sort_keys=True, separators=(",", ":")) for r in data)
    return hashlib.sha256("\n".join(rows).encode("utf-8")).hexdigest()


def build_user_agent(contact: str) -> str:
    """BLS blocks robots without contact info (https://www.bls.gov/bls/pss.htm)."""
    if not contact or "@" not in contact:
        raise ValueError(
            "BLS requires contact info in the User-Agent. "
            "Pass --contact 'Your Name <you@example.com>'."
        )
    return f"rearc-data-quest-ingest/1.0 (contact: {contact.strip()})"


def _email_from(contact: str) -> Optional[str]:
    m = re.search(r"[\w.+-]+@[\w-]+(\.[\w-]+)+", contact or "")
    return m.group(0) if m else None


# --------------------------------------------------------------------------- #
# HTTP
# --------------------------------------------------------------------------- #
def make_session(contact: str) -> requests.Session:
    session = requests.Session()
    session.headers["User-Agent"] = build_user_agent(contact)
    email = _email_from(contact)
    if email:
        session.headers["From"] = email  # RFC 9110: email of the human running the robot
    retry = Retry(
        total=5, connect=5, read=5, status=5,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "HEAD"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def http_get(session: requests.Session, url: str, **kwargs) -> requests.Response:
    resp = session.get(url, timeout=(10, 300), **kwargs)
    if resp.status_code == 403:
        resp.close()
        raise PermissionError(
            f"403 Forbidden from {url}. BLS blocks requests without contact info; "
            f"User-Agent sent: {session.headers.get('User-Agent')!r}. "
            "See https://www.bls.gov/bls/pss.htm"
        )
    resp.raise_for_status()
    return resp


def download_to(session: requests.Session, url: str, dest: str) -> Tuple[str, int]:
    """Stream url to dest, returning (sha256, size). Hashing while streaming avoids a re-read."""
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    digest, size = hashlib.sha256(), 0
    with http_get(session, url, stream=True) as resp, open(dest, "wb") as fh:
        for chunk in resp.iter_content(CHUNK_BYTES):
            if chunk:
                fh.write(chunk)
                digest.update(chunk)
                size += len(chunk)
    return digest.hexdigest(), size


# --------------------------------------------------------------------------- #
# Volume layout
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Landing:
    root: str  # /Volumes/<catalog>/raw/landing

    def staging(self, source: str, version: str, name: str) -> str:
        # Outside the bls/ and population/ trees, so Auto Loader never sees partial files.
        return f"{self.root}/_staging/{source}/{version}/{name}"

    def bls_file(self, name: str, version: str) -> str:
        return f"{self.root}/bls/pr/{name}/{version}/{name}"

    def bls_dir(self, name: str) -> str:
        return f"{self.root}/bls/pr/{name}"

    def bls_archive(self, name: str, version: str) -> str:
        return f"{self.root}/_archive/bls/pr/{name}/{version}"

    def population_file(self, version: str) -> str:
        return f"{self.root}/population/{version}/{POPULATION_FILE}"


def promote(src: str, dst: str) -> None:
    """Move a fully written staging file into its final (Auto Loader-visible) path."""
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    shutil.move(src, dst)


# --------------------------------------------------------------------------- #
# Manifest (Delta table)
# --------------------------------------------------------------------------- #
_MANIFEST_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
  source               STRING NOT NULL,
  file_name            STRING NOT NULL,
  remote_size          BIGINT,
  remote_last_modified STRING,
  sha256               STRING,
  version              STRING,
  landed_path          STRING,
  status               STRING NOT NULL,
  first_seen_at        TIMESTAMP,
  updated_at           TIMESTAMP
)
COMMENT 'Ingestion manifest: one row per (source, file) describing what was last landed. Drives idempotent re-runs.'
"""

_MANIFEST_SCHEMA = (
    "source STRING, file_name STRING, remote_size BIGINT, remote_last_modified STRING, "
    "sha256 STRING, version STRING, landed_path STRING, status STRING"
)


class Manifest:
    def __init__(self, spark, table: str):
        self.spark = spark
        self.table = table
        spark.sql(_MANIFEST_DDL.format(table=table))

    def load(self, source: str) -> Dict[str, ManifestEntry]:
        rows = (self.spark.table(self.table)
                .where(f"source = '{source}'")
                .collect())
        return {
            r.file_name: ManifestEntry(
                r.file_name, r.remote_size, r.remote_last_modified, r.sha256,
                r.status, r.version, r.landed_path,
            )
            for r in rows
        }

    def upsert(self, source: str, e: ManifestEntry) -> None:
        """Upsert one file's state. Called per file so a crash mid-run loses at most one file's state."""
        df = self.spark.createDataFrame(
            [(source, e.name, e.size, e.last_modified, e.sha256, e.version, e.landed_path, e.status)],
            schema=_MANIFEST_SCHEMA,
        )
        df.createOrReplaceTempView("_manifest_update")
        self.spark.sql(f"""
            MERGE INTO {self.table} AS t
            USING _manifest_update AS u
              ON t.source = u.source AND t.file_name = u.file_name
            WHEN MATCHED THEN UPDATE SET
              t.remote_size = u.remote_size,
              t.remote_last_modified = u.remote_last_modified,
              t.sha256 = u.sha256,
              t.version = u.version,
              t.landed_path = u.landed_path,
              t.status = u.status,
              t.updated_at = current_timestamp()
            WHEN NOT MATCHED THEN INSERT
              (source, file_name, remote_size, remote_last_modified, sha256, version,
               landed_path, status, first_seen_at, updated_at)
            VALUES
              (u.source, u.file_name, u.remote_size, u.remote_last_modified, u.sha256, u.version,
               u.landed_path, u.status, current_timestamp(), current_timestamp())
        """)


# --------------------------------------------------------------------------- #
# Sync routines
# --------------------------------------------------------------------------- #
def sync_bls(session, manifest: Manifest, landing: Landing, version: str,
             max_removed_ratio: float) -> dict:
    listing = http_get(session, BLS_URL).text
    remote = parse_listing(listing, BLS_URL)
    log.info("BLS listing: %d files", len(remote))
    current = manifest.load(BLS_SOURCE)
    check_removal_guard(remote, current, max_removed_ratio)

    summary = {"landed": [], "unchanged": [], "metadata_only": [], "removed": []}
    for action in plan_sync(remote, current):
        name, prev = action.name, current.get(action.name)

        if action.kind == "unchanged":
            summary["unchanged"].append(name)
            continue

        if action.kind == "removed":
            src_dir = landing.bls_dir(name)
            if os.path.exists(src_dir):
                promote(src_dir, landing.bls_archive(name, version))
            manifest.upsert(BLS_SOURCE, replace(prev, status=REMOVED,
                                                landed_path=landing.bls_archive(name, version)))
            summary["removed"].append(name)
            log.warning("%s no longer at source: archived (soft delete)", name)
            continue

        rf = action.remote
        staged = landing.staging(BLS_SOURCE, version, name)
        sha, size = download_to(session, rf.url, staged)
        time.sleep(POLITE_DELAY_SECONDS)

        if action.kind == "check" and prev is not None and prev.sha256 == sha:
            # Listing metadata moved but bytes are identical: record new metadata, land nothing.
            os.remove(staged)
            manifest.upsert(BLS_SOURCE, replace(prev, size=rf.size, last_modified=rf.last_modified))
            summary["metadata_only"].append(name)
            continue

        final = landing.bls_file(name, version)
        promote(staged, final)
        manifest.upsert(BLS_SOURCE, ManifestEntry(
            name, rf.size if rf.size is not None else size, rf.last_modified,
            sha, ACTIVE, version, final,
        ))
        summary["landed"].append(name)
        log.info("Landed %s (%d bytes) -> %s", name, size, final)

    shutil.rmtree(f"{landing.root}/_staging/{BLS_SOURCE}/{version}", ignore_errors=True)
    return summary


def sync_population(session, manifest: Manifest, landing: Landing, version: str) -> dict:
    resp = http_get(session, POPULATION_URL)
    payload = resp.json()
    fingerprint = population_fingerprint(payload)  # also validates the payload shape
    prev = manifest.load(POPULATION_SOURCE).get(POPULATION_FILE)

    if prev is not None and prev.status == ACTIVE and prev.sha256 == fingerprint:
        log.info("Population data unchanged; nothing landed")
        return {"landed": [], "unchanged": [POPULATION_FILE]}

    staged = landing.staging(POPULATION_SOURCE, version, POPULATION_FILE)
    os.makedirs(os.path.dirname(staged), exist_ok=True)
    with open(staged, "wb") as fh:
        fh.write(resp.content)  # land the raw response exactly as received
    final = landing.population_file(version)
    promote(staged, final)
    manifest.upsert(POPULATION_SOURCE, ManifestEntry(
        POPULATION_FILE, len(resp.content), resp.headers.get("Last-Modified"),
        fingerprint, ACTIVE, version, final,
    ))
    shutil.rmtree(f"{landing.root}/_staging/{POPULATION_SOURCE}/{version}", ignore_errors=True)
    log.info("Landed population snapshot -> %s", final)
    return {"landed": [POPULATION_FILE], "unchanged": []}


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #
def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", choices=["bls", "population"], required=True)
    p.add_argument("--catalog", required=True, help="Unity Catalog catalog name")
    p.add_argument("--contact", required=True, help="'Name <email>' sent in the User-Agent")
    p.add_argument("--landing-root", default=None,
                   help="Defaults to /Volumes/<catalog>/raw/landing")
    p.add_argument("--max-removed-ratio", type=float, default=0.5,
                   help="Abort if more than this share of active files vanish from the source")
    return p.parse_args(argv)


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)

    from pyspark.sql import SparkSession  # imported lazily so unit tests don't need Spark
    spark = SparkSession.builder.getOrCreate()

    landing = Landing(args.landing_root or f"/Volumes/{args.catalog}/raw/landing")
    manifest = Manifest(spark, f"{args.catalog}.raw.ingestion_manifest")
    version = datetime.now(timezone.utc).strftime(VERSION_FORMAT)
    session = make_session(args.contact)

    if args.source == "bls":
        summary = sync_bls(session, manifest, landing, version, args.max_removed_ratio)
    else:
        summary = sync_population(session, manifest, landing, version)

    print(json.dumps({"source": args.source, "version": version, **summary}, indent=2))
    return 0


if __name__ == "__main__":
    # Databricks serverless reports any SystemExit, even exit code 0, as a failed task,
    # so exit explicitly only on a non-zero code. Errors still raise and fail the task.
    rc = main()
    if rc:
        sys.exit(rc)
