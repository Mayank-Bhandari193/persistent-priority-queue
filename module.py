"""
module.py - Production-Grade Persistent Priority Queue Engine

Advanced Architecture:
1. WAL (Write-Ahead Log) with CRC32 frame checksumming.
2. Dual-Heap (Min/Max) with Monotonic Version Vectors & Tombstone GC.
3. TTL (Time-To-Live) support with automatic pruning on reads.
4. Thread-Safe Reentrant Mutex Locking.
"""

import os
import time
import json
import zlib
import heapq
import threading
from typing import Any, Dict, List, Optional, Tuple


class PersistentPriorityQueue:
    def __init__(self, storage_file: str = "advanced_wal.log", compaction_threshold: int = 500):
        self.storage_file = storage_file
        self.compaction_threshold = compaction_threshold
        self._lock = threading.RLock()

        # In-Memory Address Resolution: item_id -> metadata
        self._registry: Dict[str, Dict[str, Any]] = {}

        # Dual Heaps: (priority, version, item_id)
        self._min_heap: List[Tuple[float, int, str]] = []
        self._max_heap: List[Tuple[float, int, str]] = []

        self._wal_operations_count = 0
        self._recover_and_replay()

    # =========================================================================
    # Storage Engine: Checksummed Write-Ahead Log (WAL)
    # =========================================================================

    def _append_wal_record(self, op: str, item_id: str, priority: Optional[float] = None, data: Any = None, ttl: Optional[float] = None) -> None:
        """Encodes and appends a CRC32 checksummed line to the disk journal."""
        payload = {
            "op": op,
            "id": item_id,
            "p": priority,
            "d": data,
            "exp": (time.time() + ttl) if ttl else None,
            "ts": time.time()
        }
        raw_json = json.dumps(payload, separators=(',', ':'))
        checksum = zlib.crc32(raw_json.encode('utf-8'))
        log_line = f"{checksum:08x}:{raw_json}\n"

        with open(self.storage_file, "a", encoding="utf-8") as f:
            f.write(log_line)
            f.flush()
            os.fsync(f.fileno())

        self._wal_operations_count += 1
        if self._wal_operations_count >= self.compaction_threshold:
            self._compact_log()

    def _recover_and_replay(self) -> None:
        """Replays WAL sequentially and drops corrupted or tampered records."""
        if not os.path.exists(self.storage_file):
            return

        now = time.time()
        with open(self.storage_file, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or ":" not in line:
                    continue

                parts = line.split(":", 1)
                if len(parts) != 2:
                    continue

                recorded_crc, raw_json = parts
                try:
                    expected_crc = int(recorded_crc, 16)
                    actual_crc = zlib.crc32(raw_json.encode('utf-8'))
                    if expected_crc != actual_crc:
                        continue  # Skip corrupted frames safely

                    record = json.loads(raw_json)
                    op = record["op"]
                    item_id = record["id"]

                    if op in ("INSERT", "UPDATE"):
                        exp = record.get("exp")
                        if exp is not None and exp <= now:
                            continue  # Ignore expired items during recovery

                        p = float(record["p"])
                        d = record["d"]
                        ver = self._registry.get(item_id, {}).get("version", 0) + 1

                        self._registry[item_id] = {
                            "priority": p,
                            "data": d,
                            "version": ver,
                            "exp": exp
                        }
                        heapq.heappush(self._min_heap, (p, ver, item_id))
                        heapq.heappush(self._max_heap, (-p, ver, item_id))

                    elif op == "DELETE":
                        if item_id in self._registry:
                            del self._registry[item_id]

                except Exception:
                    continue

    def _compact_log(self) -> None:
        """Atomic snapshot compaction to reclaim disk space."""
        temp_file = f"{self.storage_file}.tmp"
        now = time.time()

        with open(temp_file, "w", encoding="utf-8") as f:
            for item_id, meta in list(self._registry.items()):
                # Exclude expired entries during compaction
                if meta["exp"] is not None and meta["exp"] <= now:
                    continue

                payload = {
                    "op": "INSERT",
                    "id": item_id,
                    "p": meta["priority"],
                    "d": meta["data"],
                    "exp": meta["exp"],
                    "ts": now
                }
                raw_json = json.dumps(payload, separators=(',', ':'))
                checksum = zlib.crc32(raw_json.encode('utf-8'))
                f.write(f"{checksum:08x}:{raw_json}\n")

            f.flush()
            os.fsync(f.fileno())

        os.replace(temp_file, self.storage_file)
        self._wal_operations_count = 0

    # =========================================================================
    # Garbage Collection & Pruning
    # =========================================================================

    def _is_active_and_valid(self, item_id: str, ver: int, priority: float) -> bool:
        """Validates item existence, version match, and TTL."""
        meta = self._registry.get(item_id)
        if meta is None:
            return False
        if meta["version"] != ver or meta["priority"] != priority:
            return False
        if meta["exp"] is not None and meta["exp"] <= time.time():
            # Lazy delete expired entry
            del self._registry[item_id]
            self._append_wal_record("DELETE", item_id)
            return False
        return True

    def _prune_min_heap(self) -> None:
        while self._min_heap:
            p, ver, item_id = self._min_heap[0]
            if self._is_active_and_valid(item_id, ver, p):
                break
            heapq.heappop(self._min_heap)

    def _prune_max_heap(self) -> None:
        while self._max_heap:
            neg_p, ver, item_id = self._max_heap[0]
            if self._is_active_and_valid(item_id, ver, -neg_p):
                break
            heapq.heappop(self._max_heap)

    # =========================================================================
    # Public Core Operations
    # =========================================================================

    def insert(self, item_id: str, priority: float, data: Any = None, ttl_seconds: Optional[float] = None) -> None:
        """Inserts an element with priority and optional TTL."""
        with self._lock:
            if item_id in self._registry:
                # Check if it was expired
                meta = self._registry[item_id]
                if meta["exp"] is not None and meta["exp"] <= time.time():
                    del self._registry[item_id]
                else:
                    raise ValueError(f"Item ID '{item_id}' already exists in queue.")

            p = float(priority)
            ver = 1
            exp = (time.time() + ttl_seconds) if ttl_seconds else None

            self._registry[item_id] = {
                "priority": p,
                "data": data,
                "version": ver,
                "exp": exp
            }
            heapq.heappush(self._min_heap, (p, ver, item_id))
            heapq.heappush(self._max_heap, (-p, ver, item_id))
            self._append_wal_record("INSERT", item_id, p, data, ttl_seconds)

    def is_empty(self) -> bool:
        """Returns True if the queue has no active non-expired elements."""
        with self._lock:
            self._prune_min_heap()
            return len(self._registry) == 0

    def peek(self, mode: str = "min") -> Optional[Tuple[str, float, Any]]:
        """Returns the top item without deletion."""
        with self._lock:
            if self.is_empty():
                return None

            mode_lower = mode.lower()
            if mode_lower == "min":
                self._prune_min_heap()
                if not self._min_heap:
                    return None
                _, _, item_id = self._min_heap[0]
            elif mode_lower == "max":
                self._prune_max_heap()
                if not self._max_heap:
                    return None
                _, _, item_id = self._max_heap[0]
            else:
                raise ValueError("Mode must be 'min' or 'max'")

            meta = self._registry[item_id]
            return (item_id, meta["priority"], meta["data"])

    def extract_min(self) -> Optional[Tuple[str, float, Any]]:
        """Atomically extracts the minimum priority element."""
        with self._lock:
            if self.is_empty():
                return None

            self._prune_min_heap()
            if not self._min_heap:
                return None

            p, _, item_id = heapq.heappop(self._min_heap)
            data = self._registry[item_id]["data"]
            del self._registry[item_id]
            self._append_wal_record("DELETE", item_id)
            return (item_id, p, data)

    def extract_max(self) -> Optional[Tuple[str, float, Any]]:
        """Atomically extracts the maximum priority element."""
        with self._lock:
            if self.is_empty():
                return None

            self._prune_max_heap()
            if not self._max_heap:
                return None

            neg_p, _, item_id = heapq.heappop(self._max_heap)
            p = -neg_p
            data = self._registry[item_id]["data"]
            del self._registry[item_id]
            self._append_wal_record("DELETE", item_id)
            return (item_id, p, data)

    def update(self, item_id: str, new_priority: float, new_data: Any = None, ttl_seconds: Optional[float] = None) -> bool:
        """Updates priority, payload, or TTL of an existing item."""
        with self._lock:
            if item_id not in self._registry:
                return False

            meta = self._registry[item_id]
            if meta["exp"] is not None and meta["exp"] <= time.time():
                del self._registry[item_id]
                self._append_wal_record("DELETE", item_id)
                return False

            p = float(new_priority)
            ver = meta["version"] + 1
            data = new_data if new_data is not None else meta["data"]
            exp = (time.time() + ttl_seconds) if ttl_seconds is not None else meta["exp"]

            self._registry[item_id] = {
                "priority": p,
                "data": data,
                "version": ver,
                "exp": exp
            }
            heapq.heappush(self._min_heap, (p, ver, item_id))
            heapq.heappush(self._max_heap, (-p, ver, item_id))
            self._append_wal_record("UPDATE", item_id, p, data, ttl_seconds)
            return True

    def delete(self, item_id: str) -> bool:
        """Deletes an item by ID."""
        with self._lock:
            if item_id not in self._registry:
                return False

            del self._registry[item_id]
            self._append_wal_record("DELETE", item_id)
            return True