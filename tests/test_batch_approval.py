import concurrent.futures
import importlib.util
import pathlib
import struct
import sys
import tempfile
import unittest
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("batch_approval", ROOT / "post-processor/batch_approval.py")
batch = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = batch
SPEC.loader.exec_module(batch)


class BatchApprovalTests(unittest.TestCase):
    def setUp(self):
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.path = pathlib.Path(self.scratch.name) / "approval.sqlite3"
        self.service = batch.BatchApproval(self.path, ["profile"])
        self.t = 1_800_000_000
        self.device_a = "0011223344556677"
        self.device_b = "8899aabbccddeeff"

    def emit(self, device, fcnt, payload, elapsed, *, event=None, app="app", priority=0):
        now = self.t + elapsed
        when = datetime.fromtimestamp(now, timezone.utc).isoformat()
        return self.service.process(app, device, "profile", event or f"{device}-{fcnt}", when,
                                    fcnt, priority, payload, now)

    def report(self, device, fcnt, size, elapsed):
        return self.emit(device, fcnt, batch.SUMMARY.pack(1, 1, 1, size, 5), elapsed)

    def test_matching_finish_unlocks_and_old_retries_do_not(self):
        grant = self.report(self.device_a, 1, 1024, 0)
        self.assertEqual((3, grant.grant_id, self.t, self.t + 320),
                         struct.unpack("<BQII", grant.payload))
        self.assertEqual(self.t + 15, grant.delivery_deadline)
        self.assertIsNone(self.report(self.device_b, 1, 2048, 1))

        self.service = batch.BatchApproval(self.path, ["profile"])
        result = batch.SUMMARY.pack(2, 1, 0, 0, 0) + batch.RESULT.pack(grant.grant_id, 0)
        self.assertIsNone(self.emit(self.device_b, 2, result, 2))
        self.assertIsNone(self.emit(self.device_a, 2, result, 3, app="different"))
        self.assertIsNone(self.report(self.device_b, 3, 2048, 4))
        self.assertIsNone(self.emit(self.device_a, 2, result, 5))
        second = self.report(self.device_b, 4, 2048, 6)
        self.assertGreater(second.grant_id, grant.grant_id)
        self.assertIsNone(self.report(self.device_a, 1, 1024, 7))
        self.assertIsNone(self.emit(self.device_a, 3, result, 8))
        self.assertIsNone(self.report(self.device_a, 4, 1024, 9))

    def test_lost_finish_keeps_grant_until_power_off_margin(self):
        first = self.report(self.device_a, 1, 1024, 0)
        self.assertIsNone(self.report(self.device_b, 1, 2048, 324))
        new_grant = self.report(self.device_b, 2, 2048, 325)
        self.assertGreater(new_grant.grant_id, first.grant_id)

    def test_priority_between_waiting_devices_and_stale_reports(self):
        first = self.report(self.device_a, 1, 100, 0)
        self.assertIsNone(self.report(self.device_b, 1, 200, 1))
        third = "0044882255661199"
        self.assertIsNone(self.emit(third, 1, batch.SUMMARY.pack(1, 1, 1, 200, 1), 2, priority=1))
        result = batch.SUMMARY.pack(2, 1, 1, 75, 6) + batch.RESULT.pack(first.grant_id, 3)
        self.emit(self.device_a, 2, result, 3)
        self.assertIsNone(self.report(self.device_b, 2, 200, 4))
        self.assertIsNotNone(self.emit(third, 2, batch.SUMMARY.pack(1, 1, 1, 200, 2), 5, priority=1))
        self.assertIsNotNone(self.report(self.device_a, 3, 20, batch.REPORT_TTL + 10))

    def test_invalid_and_empty_reports_never_grant(self):
        summary = batch.SUMMARY
        for i, report in enumerate([
            bytes(16), summary.pack(1, 0, 0, 0, 0), summary.pack(1, 1, 0, 0, 0),
            summary.pack(1, 2, 1, 5, 1), summary.pack(1, 1, 2, 1, 0),
            summary.pack(1, 1, 1, 0, 0), summary.pack(1, 1, 0, 0, 1),
            summary.pack(1, 1, 1, 5, 0) + b"extra",
        ], 1):
            self.assertIsNone(self.emit(self.device_a, i, report, i))
        self.assertIsNotNone(self.report(self.device_a, 10, 5, 10))

    def test_concurrent_workers_can_only_grant_one_device(self):
        with concurrent.futures.ThreadPoolExecutor() as executor:
            requests = [executor.submit(self.report, device, 1, 1024, 0)
                        for device in (self.device_a, self.device_b)]
        self.assertEqual(1, sum(request.result() is not None for request in requests))


if __name__ == "__main__":
    unittest.main()
