import asyncio
import importlib.util
import json
import os
import pathlib
import struct
import sys
import unittest
from datetime import datetime, timezone

import redis.asyncio as redis

ROOT = pathlib.Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("batch_approval", ROOT / "post-processor/batch_approval.py")
batch = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = batch
SPEC.loader.exec_module(batch)


@unittest.skipUnless(os.environ.get("REDIS_URL"), "Set REDIS_URL to a disposable Redis")
class BatchApprovalTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = redis.from_url(os.environ["REDIS_URL"])
        await self.clear()
        self.service = batch.BatchApproval(["profile"])
        self.t = 1_800_000_000
        self.device_a = "0011223344556677"
        self.device_b = "8899aabbccddeeff"

    async def asyncTearDown(self):
        await self.clear()
        await self.redis.aclose()

    async def clear(self):
        keys = [key async for key in self.redis.scan_iter(match="EdgeEye:batch:*")]
        if keys:
            await self.redis.delete(*keys)

    async def emit(self, device, fcnt, payload, elapsed, *, event=None, app="app", priority=0):
        now = self.t + elapsed
        when = datetime.fromtimestamp(now, timezone.utc).isoformat()
        return await self.service.process(
            self.redis, app, device, "profile", event or f"{device}-{fcnt}", when,
            fcnt, priority, payload, now,
        )

    async def report(self, device, fcnt, size, elapsed, count=1):
        return await self.emit(device, fcnt, batch.SUMMARY.pack(1, 1, count, size, 5), elapsed)

    async def queue_weight(self, device, app="app"):
        raw = await self.redis.hget(batch.QUEUE_KEY, f"{app}:{device}")
        return json.loads(raw)["weight"]

    async def test_matching_finish_unlocks_and_old_retries_do_not(self):
        grant = await self.report(self.device_a, 1, 1024, 0)
        self.assertEqual((3, grant.grant_id, self.t, self.t + 320),
                         struct.unpack("<BQII", grant.payload))
        self.assertEqual(self.t + 15, grant.delivery_deadline)
        self.assertIsNone(await self.report(self.device_b, 1, 2048, 1))

        self.service = batch.BatchApproval(["profile"])
        result = batch.SUMMARY.pack(2, 1, 0, 0, 0) + batch.RESULT.pack(grant.grant_id, 0)
        self.assertIsNone(await self.emit(self.device_b, 2, result, 2))
        self.assertIsNone(await self.emit(self.device_a, 2, result, 3, app="different"))
        self.assertIsNone(await self.report(self.device_b, 3, 2048, 4))
        self.assertIsNone(await self.emit(self.device_a, 2, result, 5))
        second = await self.report(self.device_b, 4, 2048, 6)
        self.assertGreater(second.grant_id, grant.grant_id)
        self.assertIsNone(await self.report(self.device_a, 1, 1024, 7))
        self.assertIsNone(await self.emit(self.device_a, 3, result, 8))
        self.assertIsNone(await self.report(self.device_a, 4, 1024, 9))

    async def test_lost_finish_keeps_grant_until_power_off_margin(self):
        first = await self.report(self.device_a, 1, 1024, 0)
        self.assertIsNone(await self.report(self.device_b, 1, 2048, 324))
        new_grant = await self.report(self.device_b, 2, 2048, 325)
        self.assertGreater(new_grant.grant_id, first.grant_id)

    async def test_priority_between_waiting_devices_and_stale_reports(self):
        first = await self.report(self.device_a, 1, 100, 0)
        self.assertIsNone(await self.report(self.device_b, 1, 200, 1))
        third = "0044882255661199"
        self.assertIsNone(await self.emit(third, 1, batch.SUMMARY.pack(1, 1, 1, 200, 1), 2, priority=1))
        result = batch.SUMMARY.pack(2, 1, 1, 75, 6) + batch.RESULT.pack(first.grant_id, 3)
        await self.emit(self.device_a, 2, result, 3)
        self.assertIsNone(await self.report(self.device_b, 2, 200, 4))
        self.assertIsNotNone(await self.emit(third, 2, batch.SUMMARY.pack(1, 1, 1, 200, 2), 5, priority=1))
        self.assertIsNotNone(await self.report(self.device_a, 3, 20, batch.REPORT_TTL + 10))

    async def test_invalid_and_empty_reports_never_grant(self):
        summary = batch.SUMMARY
        for i, report in enumerate([
            bytes(16), summary.pack(1, 0, 0, 0, 0), summary.pack(1, 1, 0, 0, 0),
            summary.pack(1, 2, 1, 5, 1), summary.pack(1, 1, 2, 1, 0),
            summary.pack(1, 1, 1, 0, 0), summary.pack(1, 1, 0, 0, 1),
            summary.pack(1, 1, 1, 5, 0) + b"extra",
        ], 1):
            self.assertIsNone(await self.emit(self.device_a, i, report, i))
        self.assertIsNotNone(await self.report(self.device_a, 10, 5, 10))

    async def test_concurrent_workers_can_only_grant_one_device(self):
        grants = await asyncio.gather(
            self.report(self.device_a, 1, 1024, 0),
            self.report(self.device_b, 1, 1024, 0),
        )
        self.assertEqual(1, sum(grant is not None for grant in grants))

    async def test_snapshot_tracks_waiting_uploading_and_completed(self):
        grant = await self.report(self.device_a, 1, 1024, 0, count=2)
        self.assertIsNotNone(grant)
        self.assertIsNone(await self.report(self.device_b, 1, 2048, 1, count=3))

        rows = await self.service.snapshot(self.redis, self.t + 2)
        self.assertEqual([batch.STATUS_UPLOADING, batch.STATUS_WAITING],
                         [row['status'] for row in rows])
        self.assertEqual(('0011223344556677', 2, 1024, self.t + 320),
                         (rows[0]['dev_eui'], rows[0]['pending_count'],
                          rows[0]['pending_bytes'], rows[0]['grant_expires']))
        self.assertEqual((3, 2048, self.t - 4),
                         (rows[1]['pending_count'], rows[1]['pending_bytes'], rows[1]['oldest']))

        result = batch.SUMMARY.pack(2, 1, 0, 0, 0) + batch.RESULT.pack(grant.grant_id, 0)
        self.assertIsNone(await self.emit(self.device_a, 2, result, 2))
        rows = {row['dev_eui']: row for row in await self.service.snapshot(self.redis, self.t + 3)}
        self.assertEqual(batch.STATUS_COMPLETED, rows[self.device_a]['status'])
        self.assertEqual((2, 1024, 0), (rows[self.device_a]['pending_count'],
                                        rows[self.device_a]['pending_bytes'],
                                        rows[self.device_a]['result']))
        self.assertEqual(batch.STATUS_WAITING, rows[self.device_b]['status'])

    async def test_snapshot_expires_lease_and_drops_stale_reports(self):
        self.assertIsNotNone(await self.report(self.device_a, 1, 1024, 0, count=2))
        self.assertEqual([batch.STATUS_UPLOADING],
                         [row['status'] for row in await self.service.snapshot(self.redis, self.t + 324)])
        self.assertEqual([batch.STATUS_EXPIRED],
                         [row['status'] for row in await self.service.snapshot(self.redis, self.t + 325)])
        self.assertEqual([], await self.service.snapshot(self.redis, self.t + batch.REPORT_TTL + 1))

    async def test_snapshot_without_state_returns_empty(self):
        self.assertEqual([], await self.service.snapshot(self.redis, self.t))

    async def test_same_device_report_implicitly_returns_active_grant(self):
        first = await self.report(self.device_a, 1, 1024, 0)
        self.assertIsNotNone(first)
        second = await self.report(self.device_a, 2, 2048, 60)
        self.assertIsNotNone(second)
        self.assertGreater(second.grant_id, first.grant_id)
        lease = await self.redis.get(batch.LEASE_KEY)
        self.assertNotIn(b"completed", lease)
        self.assertNotIn(b"result", lease)
        self.assertEqual(1, await self.queue_weight(self.device_a))

    async def test_implicit_return_weight_yields_to_other_device(self):
        self.assertIsNotNone(await self.report(self.device_a, 1, 1024, 0))
        self.assertIsNone(await self.report(self.device_b, 1, 2048, 1))
        self.assertIsNone(await self.report(self.device_a, 2, 4096, 60))
        self.assertEqual(1, await self.queue_weight(self.device_a))
        self.assertIn(b"completed", await self.redis.get(batch.LEASE_KEY))
        grant = await self.report(self.device_b, 2, 2048, 61)
        self.assertIsNotNone(grant)
        self.assertEqual(1, await self.queue_weight(self.device_a))
        self.assertEqual(0, await self.queue_weight(self.device_b))

    async def test_result_resets_weight(self):
        self.assertIsNotNone(await self.report(self.device_a, 1, 1024, 0))
        second = await self.report(self.device_a, 2, 2048, 60)
        self.assertIsNotNone(second)
        self.assertEqual(1, await self.queue_weight(self.device_a))
        result = batch.SUMMARY.pack(2, 1, 0, 0, 0) + batch.RESULT.pack(second.grant_id, 0)
        self.assertIsNone(await self.emit(self.device_a, 3, result, 61))
        self.assertEqual(0, await self.queue_weight(self.device_a))

    async def test_batch_priority_precedes_pending_bytes(self):
        first = await self.report(self.device_a, 1, 100, 0)
        self.assertIsNotNone(first)
        self.assertIsNone(await self.report(self.device_b, 1, 10000, 1))
        third = "0044882255661199"
        self.assertIsNone(await self.emit(third, 1, batch.SUMMARY.pack(1, 1, 1, 100, 1), 2, priority=10))
        result = batch.SUMMARY.pack(2, 1, 0, 0, 0) + batch.RESULT.pack(first.grant_id, 0)
        self.assertIsNone(await self.emit(self.device_a, 2, result, 3))
        grant = await self.emit(third, 2, batch.SUMMARY.pack(1, 1, 1, 100, 2), 4, priority=10)
        self.assertIsNotNone(grant)
        self.assertIsNone(await self.report(self.device_b, 2, 10000, 5))

    async def test_same_device_empty_report_implicitly_completes_grant(self):
        first = await self.report(self.device_a, 1, 1024, 0)
        self.assertIsNotNone(first)
        empty = batch.SUMMARY.pack(1, 1, 0, 0, 0)
        self.assertIsNone(await self.emit(self.device_a, 2, empty, 10))
        rows = await self.service.snapshot(self.redis, self.t + 11)
        self.assertEqual([batch.STATUS_COMPLETED], [row['status'] for row in rows])


if __name__ == "__main__":
    unittest.main()
