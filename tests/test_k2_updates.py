"""Exercise the K2 update paths without running any printer commands."""

import asyncio
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock

from moonraker.components.update_manager.app_deploy import AppDeploy
from moonraker.components.update_manager.base_deploy import BaseDeploy
from moonraker.components.update_manager.common import Channel
from moonraker.components.update_manager.git_deploy import GitDeploy, GitRepo
from moonraker.components.update_manager.update_manager import (
    CommandHelper, UpdateManager
)
from moonraker.utils.versions import GitVersion


class K2Versions(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        helper = Mock()
        helper.get_server.return_value.is_debug_enabled.return_value = False
        self.repo = GitRepo(
            helper, Path("/repo"), "moonraker",
            "https://github.com/Rcpilot33/moonraker.git", None, "k2", Channel.DEV, None
        )
        self.repo._detect_git_dir = AsyncMock(return_value=True)
        await self.repo.restore_state(dict(
            repo_valid=True, git_branch="k2", git_remote="origin",
            upstream_url="https://github.com/Rcpilot33/moonraker",
            current_commit="48ffd4f4", upstream_commit="abcdef12"
        ))

    async def test_fluidd_version_fields_and_storage(self):
        repo = self.repo
        repo.alias = "cartographer"
        repo.describe = AsyncMock(return_value="v1.11.0+k2.2-0-gabcdef12")
        repo.rev_parse = AsyncMock(return_value="abcdef12")
        repo.rev_list = AsyncMock(return_value="1")
        installed = "v1.11.0+k2.1-0-g48ffd4f4"
        remote = await repo._get_upstream_version()
        await repo._set_versions(GitVersion(installed), remote)
        repo.rev_list.assert_awaited_once_with("HEAD..abcdef12 --count")
        status = repo.get_repo_status(True)
        self.assertEqual(status["full_version_string"], "v1.11.0+k2.1")
        self.assertEqual(status["version"], "v1.11.0+k2.1")
        self.assertEqual(status["remote_version"], "v1.11.0+k2.2")
        self.assertEqual(repo.get_persistent_data()["current_version"], installed)
        self.assertFalse(repo.is_current())

    async def test_cached_inferred_version_schedules_refresh(self):
        app = GitDeploy.__new__(GitDeploy)
        app.name = "cartographer"
        app.repo = self.repo
        app.cmd_helper = Mock()
        app.cfg_hash = "unchanged"
        app.refresh_interval = 604800
        app.cmd_helper.get_umdb.return_value.get = AsyncMock(return_value={
            "last_refresh_time": 4102444800., "last_config_hash": app.cfg_hash,
            "current_version": "v0.0.0-407-g48ffd4f4-inferred",
            "upstream_version": "v0.0.0-407-inferred"
        })
        await app.initialize()
        self.assertTrue(app.needs_refresh())

    def test_order_and_diagnostics(self):
        self.assertLess(GitVersion("v1.11.0"), GitVersion("v1.11.0+k2.1"))
        self.assertLess(GitVersion("v1.11.0+k2.2"), GitVersion("v1.11.0+k2.10"))
        for raw in ("v1.11.0+k2.1-0-g48ffd4f4-dirty", "v1.11.0+k2.1-2-gabcd",
                    "v0.9.3-174-gae1b0348", "v1.2.0-0-gabcd"):
            version = GitVersion(raw)
            self.assertTrue(version.is_valid_version())
            self.assertEqual(version.display_version, raw)
        self.assertFalse(GitVersion("v1.11.0+k2.bad").is_valid_version())
        self.assertEqual(GitVersion("v1.2.0").short_version, "v1.2.0-0")

    def test_repo_checks(self):
        repo = self.repo
        repo.untracked_files = ["moonraker/components/timelapse.py"]
        for owner in ("Rcpilot33", "Jacob10383"):
            repo.upstream_url = f"https://github.com/{owner}/moonraker.git"
            repo._check_warnings()
            self.assertFalse(repo.repo_anomalies)
        repo.upstream_url = "https://github.com/Jacob10383/moonraker-other"
        repo.untracked_files.append("unexpected.py")
        repo._check_warnings()
        self.assertEqual(len(repo.repo_anomalies), 2)
        repo.upstream_url = "?"
        repo.head_detached = True
        repo._check_warnings()
        self.assertIn("Failed to detect repo url", repo.repo_warnings)
        self.assertIn("Detached HEAD detected", repo.repo_warnings)


class K2Restart(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        for name in ("klippy_code_restart", "firmware_restart", "stock_nozzle_camera"):
            Path(directory.name, name + ".sh").touch()
        self.api = Mock()
        self.api.query_objects = AsyncMock(
            return_value={"print_stats": {"state": "standby"}}
        )
        self.machine = Mock()
        self.machine.do_service_action = AsyncMock()
        server = Mock()
        server.error = RuntimeError
        server.lookup_component.side_effect = {
            "machine": self.machine, "klippy_apis": self.api,
            "klippy_connection": Mock(unit_name="klipper")
        }.__getitem__
        h = self.helper = CommandHelper.__new__(CommandHelper)
        h.server = server
        h.pending_service_restarts = set()
        h.K2_RESTART = Path(directory.name, "klippy_code_restart.sh")
        h.run_cmd = AsyncMock()
        h.set_update_info("cartographer", 1)
        self.plugin = self.updater("cartographer")

    def updater(self, name):
        app = GitDeploy.__new__(GitDeploy)
        app.name = name
        app.server = self.helper.server
        app.cmd_helper = self.helper
        app.managed_services = ["klipper"]
        app.notify_status = Mock()
        app.repo = Mock()
        app.repo.wait_for_refresh = AsyncMock()
        app.repo.is_current.return_value = app.repo.is_dirty.return_value = False
        app._is_valid = True
        app._collect_dependency_info = AsyncMock()
        app._update_dependencies = AsyncMock()
        app._update_repo_state = AsyncMock()
        app._pull_repo = AsyncMock()
        return app

    def assert_protected(self):
        h = self.helper
        h.run_cmd.assert_awaited_once()
        self.assertEqual(h.run_cmd.await_args.args[0], f"/bin/sh {h.K2_RESTART}")
        self.assertEqual(h.run_cmd.await_args.kwargs["attempts"], 1)
        env = h.run_cmd.await_args.kwargs["env"]
        self.assertEqual(env["K2_DEFER_FIRMWARE_RESTART"], "0")
        self.machine.do_service_action.assert_not_awaited()

    async def test_individual_update(self):
        self.assertTrue(await self.plugin.update())
        self.assert_protected()
        self.assertEqual(self.api.query_objects.await_count, 2)

    async def test_no_update_no_restart(self):
        self.plugin.repo.is_current.return_value = True
        self.assertFalse(await self.plugin.update())
        self.helper.run_cmd.assert_not_awaited()

    async def test_missing_helper_before_pull(self):
        self.helper.K2_RESTART = Path(self.helper.K2_RESTART.parent, "missing.sh")
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            await self.plugin.update()
        self.plugin._pull_repo.assert_not_awaited()
        self.helper.run_cmd.assert_not_awaited()

    async def test_active_or_unknown_job(self):
        for state in ("printing", "paused", "unknown", None):
            self.api.query_objects.return_value = {"print_stats": {"state": state}}
            with self.assertRaisesRegex(RuntimeError, "confirmed idle"):
                await self.plugin.update()
        self.plugin._pull_repo.assert_not_awaited()
        self.helper.run_cmd.assert_not_awaited()

    async def test_job_started_during_update(self):
        self.api.query_objects.side_effect = [
            {"print_stats": {"state": "complete"}},
            {"print_stats": {"state": "printing"}}
        ]
        with self.assertRaisesRegex(RuntimeError, "unverified"):
            await self.plugin.update()
        self.helper.run_cmd.assert_not_awaited()
        self.machine.do_service_action.assert_not_awaited()

    async def test_no_fallback_on_failure(self):
        self.helper.run_cmd.side_effect = RuntimeError("helper failed")
        with self.assertRaisesRegex(RuntimeError, "power-cycle"):
            await self.plugin.update()
        self.assert_protected()
        self.helper.clear_update_info()
        await self.updater("another_plugin").restart_service()
        self.machine.do_service_action.assert_awaited_once_with("restart", "klipper")

    async def full_update(self, klipper):
        mgr = UpdateManager.__new__(UpdateManager)
        mgr.cmd_request_lock = asyncio.Lock()
        mgr.cmd_helper = self.helper
        moon = Mock(update=AsyncMock())
        mgr.updaters = {
            "cartographer": self.plugin, "klipper": klipper, "moonraker": moon
        }
        if isinstance(klipper, AppDeploy):
            def reconnect(*args, **kwargs):
                mgr.klippy_identified_evt.set()
            self.helper.run_cmd.side_effect = reconnect
        await asyncio.wait_for(mgr._handle_full_update_request(Mock()), 3.)
        self.assert_protected()
        moon.update.assert_awaited_once()

    async def test_update_all_stock_klipper(self):
        await self.full_update(BaseDeploy.__new__(BaseDeploy))

    async def test_update_all_interrupted(self):
        mgr = UpdateManager.__new__(UpdateManager)
        mgr.cmd_request_lock = asyncio.Lock()
        mgr.cmd_helper = self.helper
        failed = Mock(update=AsyncMock(side_effect=RuntimeError("client failed")))
        mgr.updaters = {"cartographer": self.plugin, "fluidd": failed}
        with self.assertRaisesRegex(RuntimeError, "client failed"):
            await mgr._handle_full_update_request(Mock())
        messages = [call.args[1]["message"] for call in
                    self.helper.server.send_event.call_args_list]
        self.assertTrue(any("activation incomplete" in msg for msg in messages))
        self.assertFalse(self.helper.k2_restart_pending)
        self.helper.run_cmd.assert_not_awaited()
        self.machine.do_service_action.assert_not_awaited()

    async def test_update_all_managed_klipper(self):
        await self.full_update(self.updater("klipper"))

    async def test_update_all_unchanged_klipper(self):
        klipper = self.updater("klipper")
        klipper.repo.is_current.return_value = True
        await self.full_update(klipper)
