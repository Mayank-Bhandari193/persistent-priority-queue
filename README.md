# Enterprise Persistent Priority Queue (WAL + Dual-Heap Engine)

A fault-tolerant, high-throughput Priority Queue supporting $O(\log N)$ min/max extraction, CRC32 disk frame validation, and item TTL expiration.

---

## 1. Architectural Highlights

- **Checksummed WAL:** Every mutation (`INSERT`, `UPDATE`, `DELETE`) is encoded with a CRC32 header and written using `os.fsync`. Any partial disk frames caused by sudden power cuts are safely discarded during restart.
- **Dual-Heap with Monotonic Version Vectors:** Maintained using binary heaps (`heapq`). Updates increment a version counter, allowing $O(\log N)$ extraction without complex tree traversals via lazy tombstone invalidation.
- **TTL Expiration Subsystem:** Supports setting item-level expiration times (`ttl_seconds`), which are lazily pruned during lookups and permanently purged during snapshot compaction.

### Complexity Matrix

| Operation | Time Complexity | Disk I/O | Concurrency |
| --- | --- | --- | --- |
| `insert` | $O(\log N)$ | $O(1)$ append | Thread-Safe |
| `extract_min` / `extract_max` | $O(\log N)$ amortized | $O(1)$ append | Thread-Safe |
| `peek` | $O(1)$ amortized | Zero I/O | Thread-Safe |
| `update` | $O(\log N)$ | $O(1)$ append | Thread-Safe |
| `delete` | $O(1)$ | $O(1)$ append | Thread-Safe |
| `is_empty` | $O(1)$ amortized | Zero I/O | Thread-Safe |

---

## 2. Real-World Use Cases

1. **Dead-Letter Task Queuing with TTL:** Automatically expiring unprocessed event notifications in microservice queues.
2. **Dynamic Emergency Dispatch (Triage):** Re-ranking active ambulance dispatches as patient criticality scores change.
3. **Graph Routing Systems (Dijkstra/A*):** Fast adjacent node selection in dynamic mapping services.
4. **Network Quality of Service (QoS):** Prioritizing low-latency media streams over batch bulk downloads.

---

## 3. How to Run

### Requirements

- Python 3.8+ (Zero third-party dependencies)

### Run Tests

```bash
python test_module.py
