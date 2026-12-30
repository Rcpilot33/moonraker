"""Regression tests for queued G-code metadata updates."""

import unittest
from unittest.mock import AsyncMock, Mock, patch

from moonraker.components.file_manager.file_manager import MetadataStorage


class MetadataQueueTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.storage = storage = MetadataStorage.__new__(MetadataStorage)
        storage.server = Mock(send_event=AsyncMock())
        storage.busy = False
        storage.metadata = {}
        storage.pending_requests = {}
        storage._run_extract_metadata = AsyncMock()
        self.schedule = storage.server.get_event_loop.return_value.register_callback
        self.info = {"size": 1024, "modified": 42}

    async def drain(self, *expected):
        # A spinning worker never yields to an asyncio timeout. Bound the
        # actual cache checks so a regression fails without hanging the suite.
        valid = self.storage._has_valid_data
        checks = []

        def check(name, info):
            checks.append(name)
            self.assertLessEqual(len(checks), len(expected), "metadata queue stalled")
            return valid(name, info)

        with patch.object(self.storage, "_has_valid_data", check):
            await self.schedule.call_args.args[0]()
        self.assertEqual(checks, list(expected))
        self.assertFalse(self.storage.pending_requests)
        self.assertFalse(self.storage.busy)

    async def test_cache_filled_after_enqueue_releases_waiters_and_drains_queue(self):
        storage = self.storage
        first = storage.parse_metadata("first.gcode", self.info)
        self.assertIs(storage.parse_metadata("first.gcode", self.info), first)
        second = storage.parse_metadata("second.gcode", self.info)
        self.schedule.assert_called_once()
        storage.metadata["first.gcode"] = self.info.copy()
        await self.drain("first.gcode", "second.gcode")
        self.assertTrue(first.is_set())
        self.assertTrue(second.is_set())
        storage._run_extract_metadata.assert_awaited_once_with("second.gcode", None)
        storage.server.send_event.assert_awaited_once_with(
            "file_manager:metadata_processed", "second.gcode"
        )

    async def test_cached_tail_allows_later_change_to_schedule_new_worker(self):
        storage = self.storage
        pending = storage.parse_metadata("part.gcode", self.info)
        storage.metadata["part.gcode"] = self.info.copy()
        await self.drain("part.gcode")
        self.assertTrue(pending.is_set())
        storage._run_extract_metadata.assert_not_awaited()
        self.assertTrue(storage.parse_metadata("part.gcode", self.info).is_set())
        changed = storage.parse_metadata("part.gcode", dict(self.info, size=2048))
        self.assertEqual(self.schedule.call_count, 2)
        self.assertFalse(changed.is_set())
        await self.drain("part.gcode")
        self.assertTrue(changed.is_set())
        storage._run_extract_metadata.assert_awaited_once_with("part.gcode", None)
