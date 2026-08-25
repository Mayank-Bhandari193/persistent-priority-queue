import os
import time
import unittest
from module import PersistentPriorityQueue


class TestAdvancedPriorityQueue(unittest.TestCase):
    STORAGE = "advanced_test.log"

    def setUp(self):
        if os.path.exists(self.STORAGE):
            os.remove(self.STORAGE)
        self.pq = PersistentPriorityQueue(storage_file=self.STORAGE, compaction_threshold=5)

    def tearDown(self):
        if os.path.exists(self.STORAGE):
            os.remove(self.STORAGE)

    def test_core_lifecycle(self):
        self.pq.insert("task_mid", 5.0, "middle")
        self.pq.insert("task_low", 10.0, "low")
        self.pq.insert("task_high", 1.0, "high")

        self.assertEqual(self.pq.peek("min")[0], "task_high")
        self.assertEqual(self.pq.peek("max")[0], "task_low")

        self.assertEqual(self.pq.extract_min()[0], "task_high")
        self.assertEqual(self.pq.extract_max()[0], "task_low")
        self.assertEqual(self.pq.extract_min()[0], "task_mid")
        self.assertTrue(self.pq.is_empty())

    def test_ttl_expiration(self):
        """Tests that items with TTL expire automatically."""
        self.pq.insert("short_lived", priority=1.0, data="temp", ttl_seconds=0.3)
        self.pq.insert("long_lived", priority=2.0, data="perm", ttl_seconds=10.0)

        self.assertEqual(self.pq.peek("min")[0], "short_lived")
        time.sleep(0.4)  # Wait for short_lived to expire

        # short_lived should have been pruned lazily
        self.assertEqual(self.pq.peek("min")[0], "long_lived")

    def test_wal_tampering_and_crc_recovery(self):
        """Tests that corrupted disk writes are detected and ignored."""
        self.pq.insert("safe_item", priority=5.0)

        # Manually inject corrupted line into log
        with open(self.STORAGE, "a", encoding="utf-8") as f:
            f.write("deadbeef:{\"op\":\"INSERT\",\"id\":\"corrupted_item\",\"p\":1.0}\n")

        # Reload queue
        recovered_pq = PersistentPriorityQueue(storage_file=self.STORAGE)
        self.assertEqual(recovered_pq.peek("min")[0], "safe_item")
        self.assertFalse(recovered_pq.delete("corrupted_item"))


if __name__ == "__main__":
    unittest.main()