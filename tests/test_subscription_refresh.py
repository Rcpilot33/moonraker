"""Klippy subscription lifecycle with a recording upstream transport."""

import asyncio
import unittest
from unittest.mock import AsyncMock, Mock, patch

from moonraker.common import APITransport, BaseRemoteConnection, KlippyState, WebRequest
from moonraker.components.klippy_connection import KlippyConnection
from moonraker.utils import ServerError


class SubscriptionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.server = Mock(error=ServerError, send_event=AsyncMock())
        self.server.is_running.return_value = False
        self.server.get_event_loop.return_value = asyncio.get_running_loop()
        config = Mock()
        config.get_server.return_value = self.server
        self.kconn = KlippyConnection(config)
        self.kconn.writer = Mock(wait_closed=AsyncMock())
        self.server.is_running.return_value = True
        self.internal = Mock(spec=APITransport)
        self.dashboard = self.client()
        self.calls = []
        self.values = {"toolhead": {"position": 1, "speed": 2}, "fans": {"rpm": 3}}
        self.kconn._request_standard = self.record
        self.gate = None
        self.entered = asyncio.Event()

    def client(self):
        client = Mock(spec=BaseRemoteConnection)
        client.is_closed = False
        return client

    async def record(self, request, timeout):
        args = request.get_args()
        self.assertEqual(request.get_endpoint(), "objects/subscribe")
        self.assertEqual(args["response_template"], {"method": "process_status_update"})
        self.calls.append(args["objects"])
        if self.gate is not None:
            self.entered.set()
            await self.gate.wait()
        status = {
            obj: {k: v for k, v in self.values[obj].items() if fields is None or k in fields}
            for obj, fields in args["objects"].items()
        }
        return {"status": status, "eventtime": 42}

    async def subscribe(self, client, objects):
        return await self.kconn.request(WebRequest("objects/subscribe", {"objects": objects},
                                                  transport=client))

    def disconnect(self, client):
        # Both WebSocket.on_close and UnixSocketClient.close use this path,
        # including a lost connection without an explicit unsubscribe.
        client.is_closed = True
        self.kconn.remove_subscription(client)

    async def finish_refresh(self):
        if self.kconn._refresh_task is not None:
            await asyncio.wait_for(self.kconn._refresh_task, 2)

    async def wait_for_request(self):
        await asyncio.wait_for(self.entered.wait(), 2)

    def setup_config(self):
        self.cfg = {
            "config": {"virtual_sdcard": {"path": "/gcodes"}},
            "settings": {"printer": {"max_velocity": 500}},
            "warnings": [], "save_config_pending": False,
            "save_config_pending_items": {}, "vendor_field": 3
        }
        self.values["configfile"] = self.cfg
        api = self.kconn.klippy_apis
        api.get_klippy_info = AsyncMock(return_value={"state": "ready"})
        api.get_object_list = AsyncMock(return_value=[
            "virtual_sdcard", "display_status", "pause_resume"
        ])
        api.query_objects = AsyncMock(return_value={"configfile": self.cfg})
        self.kconn._klippy_identified = True
        self.kconn._request_initial_subscriptions = AsyncMock()
        self.kconn._request_endpoints = AsyncMock()
        self.kconn.is_printing = Mock(return_value=False)
        return api

    async def test_snapshot_reuses_startup_query_and_keeps_dynamic_fields(self):
        api = self.setup_config()
        await self.kconn._check_ready()
        api.query_objects.assert_awaited_once_with({"configfile": None}, default=None)
        api.validate_gcode_path.assert_called_once_with("/gcodes")
        self.assertIsNone(self.kconn._snapshot_task)
        reply = await self.subscribe(self.dashboard, {"configfile": None})
        self.assertEqual(reply["status"]["configfile"], self.cfg)
        live = ["warnings", "save_config_pending", "save_config_pending_items",
                "vendor_field"]
        self.assertEqual(self.calls[-1]["configfile"], live)
        self.assertEqual(set(self.kconn.subscription_cache["configfile"]), set(live))
        self.cfg.update(warnings=["changed"], save_config_pending=True, vendor_field=4)
        reply = await self.subscribe(self.internal, {"configfile": ["settings", "warnings"]})
        self.assertEqual(reply["status"]["configfile"],
                         {"settings": self.cfg["settings"], "warnings": ["changed"]})
        self.dashboard.send_status.assert_called_once_with(
            {"configfile": {"warnings": ["changed"], "save_config_pending": True,
                            "vendor_field": 4}}, 42
        )
        self.disconnect(self.dashboard)
        await self.finish_refresh()
        self.assertEqual(self.calls[-1], {"configfile": ["warnings"]})
        self.assertEqual(self.kconn.subscriptions[self.internal],
                         {"configfile": ["settings", "warnings"]})
        reply = await self.subscribe(self.internal, {"configfile": ["config"]})
        self.assertEqual(self.calls[-1], {"configfile": []})
        self.assertEqual(reply["status"], {"configfile": {"config": self.cfg["config"]}})

    async def test_snapshot_retries_incomplete_startup_with_capped_backoff(self):
        api = self.setup_config()
        api.query_objects.side_effect = [
            None, asyncio.TimeoutError(), ServerError("temporary", 500),
            {"configfile": None}, {"configfile": dict(self.cfg, settings={})},
            {"configfile": {"config": {"x": 1}, "settings": {"x": 1}}},
            None, None, {"configfile": self.cfg}
        ]
        delays = []
        async def sleep(delay):
            delays.append(delay)
            self.assertLessEqual(len(delays), 8)
        with patch("moonraker.components.klippy_connection.asyncio.sleep", sleep):
            with self.assertLogs(level="WARNING"):
                await self.kconn._check_ready()
            await asyncio.wait_for(self.kconn._snapshot_task, 2)
        self.assertEqual(delays, [5, 10, 20, 40, 80, 160, 300, 300])
        self.assertIsNone(self.kconn._snapshot_task)
        reply = await self.subscribe(self.dashboard, {"configfile": None})
        self.assertEqual(reply["status"]["configfile"], self.cfg)
        self.assertNotIn("config", self.calls[-1]["configfile"])

    async def test_snapshot_uses_full_fallback_without_extra_query(self):
        api = self.setup_config()
        api.get_object_list.return_value = None
        with self.assertLogs(level="WARNING"):
            await self.kconn._check_ready()
        task = self.kconn._snapshot_task
        await self.subscribe(self.internal, {"configfile": ["settings"]})
        self.assertIsNone(self.kconn._config_snapshot)
        reply = await self.subscribe(self.dashboard, {"configfile": None})
        self.assertIsNone(self.calls[-1]["configfile"])
        self.assertEqual(reply["status"]["configfile"], self.cfg)
        await asyncio.wait_for(task, 2)
        api.query_objects.assert_not_awaited()
        await self.subscribe(self.dashboard, {"configfile": None})
        self.assertNotIn("settings", self.calls[-1]["configfile"])

    async def test_snapshot_defers_extra_query_while_printing_or_subscribing(self):
        api = self.setup_config()
        self.kconn._state = KlippyState.READY
        self.kconn.is_printing.side_effect = [True, False]
        delays = []
        async def sleep(delay):
            delays.append(delay)
            api.query_objects.assert_not_awaited()
            if len(delays) == 1:
                await self.kconn.subscription_lock.acquire()
            elif len(delays) == 2:
                self.kconn.subscription_lock.release()
        with patch("moonraker.components.klippy_connection.asyncio.sleep", sleep):
            await self.kconn._recover_config_snapshot()
        self.assertEqual(delays, [5, 5, 5])
        api.query_objects.assert_awaited_once()

    async def test_disconnect_cancels_snapshot_retry_and_discards_old_settings(self):
        api = self.setup_config()
        api.get_object_list.return_value = None
        async def blocked(*args, **kwargs):
            self.entered.set()
            await asyncio.Event().wait()
        api.query_objects.side_effect = blocked
        with patch("moonraker.components.klippy_connection.SNAPSHOT_RETRY_DELAY", 0):
            with self.assertLogs(level="WARNING"):
                await self.kconn._check_ready()
            await self.wait_for_request()
        task = self.kconn._snapshot_task
        self.server.is_running.return_value = False
        await self.kconn.close()
        self.assertTrue(task.cancelled())
        self.assertIsNone(self.kconn._snapshot_task)
        self.assertIsNone(self.kconn._config_snapshot)
        self.kconn.writer = Mock(wait_closed=AsyncMock())
        self.setup_config()
        self.cfg["settings"]["printer"]["max_velocity"] = 200
        await self.kconn._check_ready()
        reply = await self.subscribe(self.dashboard, {"configfile": ["settings"]})
        self.assertEqual(reply["status"]["configfile"]["settings"]["printer"]["max_velocity"], 200)
        await self.kconn.close()
        self.assertIsNone(self.kconn._config_snapshot)

    async def test_unexpected_close_preserves_internal_cache_and_status_delivery(self):
        await self.subscribe(self.internal, {"toolhead": ["speed"]})
        await self.subscribe(self.dashboard, {"toolhead": None, "fans": None})
        self.values["toolhead"]["speed"] = 5
        self.disconnect(self.dashboard)
        await self.finish_refresh()
        self.assertEqual(self.calls[-1], {"toolhead": ["speed"]})
        self.assertEqual(self.kconn.subscription_cache, {"toolhead": {"speed": 5}})
        self.internal.send_status.assert_called_once_with({"toolhead": {"speed": 5}}, 42)
        self.dashboard.send_status.assert_not_called()
        self.assertEqual(set(self.kconn.subscriptions), {self.internal})

    async def test_unchanged_union_and_explicit_release(self):
        await self.subscribe(self.internal, {"toolhead": ["speed", "position"]})
        await self.subscribe(self.dashboard, {"toolhead": ["position", "speed"]})
        self.disconnect(self.dashboard)
        await self.finish_refresh()
        self.assertEqual(len(self.calls), 2)
        client = self.client()
        await self.subscribe(client, {"fans": None})
        await self.subscribe(client, {})
        self.disconnect(client)
        await self.finish_refresh()
        self.assertEqual(len(self.calls), 4)
        self.assertEqual(self.calls[-1], {"toolhead": ["position", "speed"]})

    async def test_simultaneous_closes_clear_last_subscription(self):
        other = self.client()
        await self.subscribe(other, {"fans": None})
        await self.subscribe(self.dashboard, {"toolhead": None})
        self.disconnect(other)
        self.disconnect(self.dashboard)
        await self.finish_refresh()
        self.assertEqual(self.calls[2:], [{}])
        self.assertEqual(self.kconn.subscription_cache, {})

    async def test_close_during_first_request_and_queued_request(self):
        self.gate = asyncio.Event()
        pending = asyncio.create_task(self.subscribe(self.dashboard, {"fans": None}))
        await self.wait_for_request()
        queued = asyncio.create_task(self.subscribe(self.dashboard, {"toolhead": None}))
        await asyncio.sleep(0)
        self.disconnect(self.dashboard)
        self.gate.set()
        await pending
        with self.assertRaises(ServerError):
            await queued
        await self.finish_refresh()
        self.assertEqual(self.calls, [{"fans": None}, {}])
        self.assertEqual(self.kconn.subscriptions, {})

    async def test_second_close_during_refresh_and_immediate_reconnect(self):
        other = self.client()
        await self.subscribe(other, {"fans": None})
        await self.subscribe(self.dashboard, {"toolhead": None})
        self.gate = asyncio.Event()
        self.disconnect(self.dashboard)
        await self.wait_for_request()
        self.disconnect(other)
        replacement = self.client()
        reconnect = asyncio.create_task(self.subscribe(replacement, {"toolhead": ["speed"]}))
        await asyncio.sleep(0)
        self.gate.set()
        reply = await reconnect
        await self.finish_refresh()
        self.assertEqual(reply["status"], {"toolhead": {"speed": 2}})
        self.assertEqual(self.calls[2:], [{"fans": None}, {"toolhead": ["speed"]}])
        self.assertEqual(set(self.kconn.subscriptions), {replacement})

    async def test_shutdown_cancels_refresh_and_reconnect_starts_clean(self):
        await self.subscribe(self.dashboard, {"fans": None})
        self.gate = asyncio.Event()
        self.disconnect(self.dashboard)
        await self.wait_for_request()
        task = self.kconn._refresh_task
        self.server.is_running.return_value = False
        await self.kconn.close()
        self.assertTrue(task.cancelled())
        self.assertIsNone(self.kconn._refresh_task)
        self.assertEqual(self.kconn.subscription_cache, {})
        self.assertEqual(self.kconn.subscriptions, {})
        self.assertEqual(self.kconn._upstream_subscription, {})
        self.server.is_running.return_value = True
        self.kconn.writer = Mock()
        self.gate.set()
        await self.subscribe(self.internal, {"toolhead": None})
        self.assertEqual(self.calls[-1], {"toolhead": None})

    async def test_shutdown_skips_scheduled_refresh(self):
        await self.subscribe(self.dashboard, {"fans": None})
        self.disconnect(self.dashboard)
        self.server.is_running.return_value = False
        await self.finish_refresh()
        self.assertEqual(self.calls, [{"fans": None}])

    async def test_failed_update_restores_surviving_selection(self):
        await self.subscribe(self.dashboard, {"fans": None})
        self.kconn._request_standard = AsyncMock(side_effect=ServerError("timeout", 500))
        with self.assertRaises(ServerError):
            await self.subscribe(self.dashboard, {"toolhead": None})
        self.kconn._request_standard = self.record
        await self.finish_refresh()
        self.assertEqual(self.kconn.subscriptions[self.dashboard], {"fans": None})
        self.assertEqual(self.calls[-1], {"fans": None})
        self.assertEqual(len(self.calls), 2)

    async def test_failed_refresh_is_bounded_and_next_subscribe_recovers(self):
        await self.subscribe(self.dashboard, {"fans": None})
        failure = AsyncMock(side_effect=ServerError("timeout", 500))
        self.kconn._request_standard = failure
        self.disconnect(self.dashboard)
        with self.assertLogs(level="ERROR"):
            await self.finish_refresh()
        failure.assert_awaited_once()
        self.assertIsNone(self.kconn._refresh_task)
        self.kconn._request_standard = self.record
        await self.subscribe(self.internal, {"toolhead": ["speed"]})
        self.assertEqual(self.calls[-1], {"toolhead": ["speed"]})
