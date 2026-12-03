"""Bounded private R2 derivative of exact source versions, never source authority."""

from __future__ import annotations

import base64
import gzip
import json
import zlib
from datetime import date

from botocore.exceptions import ClientError

from .history_state import Stop, digest, encoded
from .r2_store import (
    R2BudgetError,
    R2ObjectSnapshot,
    R2ReadBoundaryError,
    _opaque_revision,
    missing_object,
)
from .reference_workset import _immutable, _pin, _ref

MAX_PACKED = 8 * 1024 * 1024
MAX_DECODED = 32 * 1024 * 1024
MAX_SOURCES = 1600
KIND = "private-morning-reference-source-cache"


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate cache field")
        result[key] = value
    return result


def _decode(body, target, timezone, today):
    decoder = zlib.decompressobj(31)
    raw = decoder.decompress(body, MAX_DECODED + 1)
    if len(raw) > MAX_DECODED or not decoder.eof or decoder.unused_data:
        raise ValueError("cache compression boundary")
    value = json.loads(raw, object_pairs_hook=_unique)
    if (
        set(value) != {"schema", "kind", "target", "timezone", "day", "sources"}
        or value["schema"] != 1
        or value["kind"] != KIND
        or value["target"] != target
        or value["timezone"] != timezone
        or not 0 <= (date.fromisoformat(today) - date.fromisoformat(value["day"])).days <= 7
        or not isinstance(value["sources"], dict)
        or len(value["sources"]) > MAX_SOURCES
    ):
        raise ValueError("cache identity or age")
    snapshots = {}
    for key, row in value["sources"].items():
        if (
            not key.startswith(
                (
                    "health/sleep/v1/",
                    "health/hrv/",
                    "health/signals/v1/",
                    "health/night-context/v1/",
                )
            )
            or set(row) != {"revision", "size", "sha256", "content_type", "encoding", "body"}
            or _opaque_revision(row["revision"]) is None
            or type(row["size"]) is not int
            or not 0 <= row["size"] <= 524288
            or row["content_type"] not in (None, "application/json")
            or row["encoding"] not in (None, "gzip")
        ):
            raise ValueError("cache source metadata")
        data = base64.b64decode(row["body"], validate=True)
        if len(data) != row["size"] or digest(data) != row["sha256"]:
            raise ValueError("cache source bytes")
        snapshots[key] = R2ObjectSnapshot(
            data, row["revision"], row["content_type"], row["encoding"]
        )
    return snapshots


class MorningSourceCache:
    """One fixed bounded object per storage target/timezone; no retries or new pool."""

    def __init__(self, store, target, timezone, today, folder):
        self.store, self.target, self.timezone, self.today = store, target, timezone, today
        self.folder = folder
        self.key = (
            "cache/night-reference-sources/v1/" + digest(encoded([target, timezone])) + ".json.gz"
        )
        self.before = dict(store.operations)
        self.before_bytes = store._write_bytes
        self.snapshot = None
        self.writable = True
        self.snapshots = {}
        self.status, self.adopted, self.written = "missing", 0, False
        self.cache_ops = dict(get=0, list_pages=0, put=0)
        self.cache_bytes = 0
        try:
            self.snapshot = store.get_snapshot(self.key, max_bytes=MAX_PACKED)
        except ClientError as error:
            if not missing_object(error):
                raise
        except R2ReadBoundaryError as error:
            if error.status != "oversize":
                raise
            self.status, self.writable = "oversize_not_saved", False
        if self.snapshot is not None:
            if _opaque_revision(self.snapshot.revision) is None:
                raise Stop("morning_cache_revision_unknown")
            try:
                if (
                    self.snapshot.content_type != "application/json"
                    or self.snapshot.encoding != "gzip"
                ):
                    raise ValueError("cache object metadata")
                self.snapshots = _decode(self.snapshot.data, target, timezone, today)
                self.status = "valid"
            except (ValueError, TypeError, KeyError, zlib.error, OverflowError, RecursionError):
                # Only known invalid derivative bytes are a cold miss. Transport,
                # authorization and unknown outcomes always retain ordinary stops.
                self.status = "invalid_or_stale"

        self._measure(self.before, self.before_bytes)

    def _measure(self, before, before_bytes):
        for kind in self.cache_ops:
            self.cache_ops[kind] += self.store.operations[kind] - before[kind]
        self.cache_bytes += self.store._write_bytes - before_bytes

    def seed(self, workset):
        """Inventory selects .json/.gz/context and every exact revision first."""
        objects, snapshots = [], {}
        for row in workset.required_sources():
            cached = self.snapshots.get(row["key"])
            if (
                cached is None
                or cached.revision != row["revision"]
                or len(cached.data) != row["size"]
            ):
                continue
            snapshots[row["key"]] = cached
            objects.append(
                {"key": row["key"], "revision": cached.revision, "sha256": digest(cached.data)}
            )
        if snapshots:
            packed = _immutable(self.folder / "SOURCE-CACHE.bin", self.snapshot.data)
            proof = _immutable(
                self.folder / "SOURCE-CACHE-DERIVATION.json",
                {
                    "kind": "fresh-inventory-matched-morning-cache",
                    "schema": 1,
                    "job_plan_sha256": workset.binding["job_plan_sha256"],
                    "storage_target_sha256": self.target,
                    "timezone": self.timezone,
                    "cache_key_sha256": digest(self.key.encode()),
                    "cache_revision": self.snapshot.revision,
                    "packed_body": packed,
                    "objects": objects,
                    "source_authority": False,
                    "publication_verified": False,
                },
            )
            # This existing seam validates current selected key/revision/size,
            # body hashes and metadata, and copies immutable bytes into the NEW
            # workset. It neither fabricates an SDK GET nor changes old proofs.
            self.adopted = workset.seed_verified_local(snapshots, proof)

    def save(self, workset):
        before, size = dict(self.store.operations), self.store._write_bytes
        try:
            self._save(workset)
        except R2BudgetError as error:
            if self.store.operations["put"] != before["put"] or error.reason not in {
                "write_attempt_limit",
                "write_byte_limit",
                "retained_growth_limit",
                "bucket_object_limit",
                "bucket_byte_limit",
            }:
                raise
            self.status = "write_budget_pending"
        finally:
            self._measure(before, size)

    def _save(self, workset):
        """Cache only sealed selected bodies; fixed-key CAS with exact readback."""
        if not self.writable:
            return
        seal = json.loads(_pin(_ref(workset.folder / "SOURCE-SEAL.json")))
        rows = {}
        for row in workset.required_sources():
            source = seal["sources"][row["key"]]
            if source["status"] != "present" or source["revision"] != row["revision"]:
                raise Stop("morning_cache_source_unsealed")
            body = _pin(source["body_ref"])
            if len(body) != row["size"] or digest(body) != source["sha256"]:
                raise Stop("morning_cache_source_changed")
            rows[row["key"]] = {
                "revision": row["revision"],
                "size": len(body),
                "sha256": digest(body),
                "content_type": source["content_type"],
                "encoding": source["encoding"],
                "body": base64.b64encode(body).decode("ascii"),
            }
        raw = encoded(
            {
                "schema": 1,
                "kind": KIND,
                "target": self.target,
                "timezone": self.timezone,
                "day": self.today,
                "sources": rows,
            }
        )
        if len(rows) > MAX_SOURCES or len(raw) > MAX_DECODED:
            self.status = "bounded_not_saved"
            return
        packed = gzip.compress(raw, mtime=0)
        if len(packed) > MAX_PACKED:
            self.status = "bounded_not_saved"
            return
        if self.snapshot is not None and self.snapshot.data == packed:
            return
        if self.snapshot is None:
            receipt = self.store.create_with_receipt(
                self.key, packed, "application/json", encoding="gzip"
            )
        else:
            receipt = self.store.put_if_revision(
                self.key,
                packed,
                "application/json",
                encoding="gzip",
                revision=self.snapshot.revision,
            )
        if not receipt.accepted:
            self.status = "write_conflict"
            return  # Known CAS refusal; never retry or overwrite another writer.
        if _opaque_revision(receipt.revision) is None:
            raise Stop("morning_cache_write_unverified")
        after = self.store.get_snapshot(self.key, max_bytes=MAX_PACKED)
        if (
            after.data != packed
            or after.revision != receipt.revision
            or after.content_type != "application/json"
            or after.encoding != "gzip"
        ):
            raise Stop("morning_cache_write_unverified")
        self.written = True

    def report(self):
        return {
            "status": self.status,
            "adopted_sources": self.adopted,
            "cache_written": self.written,
            "operations": dict(self.cache_ops),
            "write_bytes": self.cache_bytes,
        }
