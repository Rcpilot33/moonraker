"""Exercise K2 self-updates without a printer or network access."""

import importlib
import os
from pathlib import Path
import shlex
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

from moonraker.components.update_manager.app_deploy import AppDeploy
from moonraker.components.update_manager.git_deploy import GitDeploy
from moonraker.utils import k2_dependencies as deps, pip_utils


class K2Dependencies(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.live = self.root / "moonraker-env"
        (self.live / "bin").mkdir(parents=True)
        (self.live / "pyvenv.cfg").touch()
        (self.live / "original").write_text("working")
        self.reqs = self.root / "moonraker-requirements.txt"
        self.reqs.write_text("pillow>=9.5,<=12.3\n")
        self.server = Mock(error=RuntimeError)
        self.shell = self.server.lookup_component.return_value
        self.shell.run_cmd_async = AsyncMock(side_effect=self.run_command)
        self.callback = Mock()
        self.commands = []
        self.fail_at = None
        for p in (
            patch.object(deps, "K2_ENV", self.live),
            patch.object(sys, "prefix", str(self.live)),
            patch.object(deps.metadata, "version", return_value="9.0")
        ):
            p.start()
            self.addCleanup(p.stop)

    async def run_command(self, cmd, *args, **kwargs):
        argv = shlex.split(cmd)
        self.commands.append(argv)
        stage = Path(argv[0]).parent.parent
        self.assertNotEqual(stage, self.live)
        self.assertEqual(stage.parent.parent, self.root)
        self.assertEqual(kwargs["attempts"], 1)
        env = kwargs["env"]
        self.assertEqual(env["VIRTUAL_ENV"], str(stage))
        self.assertEqual(env["SKIP_CYTHON"], "Y")
        for key in ["TMPDIR", "TMP", "TEMP"]:
            self.assertEqual(Path(env[key]), stage.parent / "tmp")
            self.assertTrue(Path(env[key]).is_dir())
        self.assertNotIn("PIP_TARGET", env)
        if "install" in argv:
            self.assertIn("--only-binary=:all:", argv)
            self.assertNotIn("-U", argv)
            self.assertIn("--no-cache-dir", argv)
            self.assertEqual(argv[-2:], ["-r", str(self.reqs)])
            (stage / "original").write_text("replacement")
            script = b"#!" + os.fsencode(stage) + b"/bin/python"
            (stage / "bin/tool").write_bytes(script)
        if len(self.commands) == self.fail_at:
            raise RuntimeError("process exited -9")

    async def update(self):
        await deps.ensure(
            self.server, self.reqs, {"SKIP_CYTHON": "Y", "PIP_TARGET": "bad"},
            self.callback
        )

    def assert_original(self):
        self.assertEqual((self.live / "original").read_text(), "working")
        self.assertEqual(list(self.root.glob("moonraker-update-*")), [])

    async def test_rc1_wider_bounds_via_legacy_reload(self):
        self.reqs.write_text(
            "# Increased upper bounds\n--find-links=python_wheels\n"
            "tornado>=6.2.0,<=6.5.8\npillow>=9.5.0,<=12.3.0\n"
            "streaming-form-data>=1.11.0, <=2.1.0\n"
            'ignored==9; python_version < "3.0"\n'
        )
        deps.metadata.version.side_effect = {
            "tornado": "6.5.5", "pillow": "9.5.0", "streaming-form-data": "1.19.1"
        }.__getitem__
        importlib.reload(pip_utils)
        executor = pip_utils.AsyncPipExecutor(
            f"{self.live}/bin/python -m pip", self.server, self.callback
        )
        await executor.update_pip()
        await executor.install_packages(self.reqs)
        self.server.lookup_component.assert_not_called()
        self.assertIn(b"Skipping pip", self.callback.call_args.args[0])
        self.assert_original()

    async def test_missing_or_out_of_range(self):
        self.reqs.write_text("a==1\nb>=2\nc<=3\nd==1.0\n")
        deps.metadata.version.side_effect = [
            deps.metadata.PackageNotFoundError("a"), "1", "4", "1"
        ]
        self.assertEqual(deps.missing_requirements(self.reqs), ["a==1", "b>=2", "c<=3"])

    async def test_diagnostic_checks_versions_and_native_imports(self):
        with self.assertRaisesRegex(RuntimeError, "Unsatisfied.*pillow"):
            deps.check_environment(self.reqs)
        deps.metadata.version.return_value = "9.5.0"
        with patch("importlib.import_module", side_effect=ImportError("native")):
            with self.assertRaisesRegex(ImportError, "native"):
                deps.check_environment(self.reqs)
        self.assert_original()

    async def test_unsupported_source_fails_closed(self):
        for req in ("-r other.txt", "pkg @ https://example.org/pkg.tar.gz", "pkg[x]"):
            self.reqs.write_text(req)
            with self.assertRaisesRegex(RuntimeError, "dependency update failed"):
                await self.update()
        self.assert_original()
        self.shell.run_cmd_async.assert_not_called()

    async def test_failed_probe_install_check_or_import(self):
        for index in range(1, 5):
            with self.subTest(index=index):
                self.commands.clear()
                self.fail_at = index
                with patch.object(deps, "_activate") as swap:
                    with self.assertRaisesRegex(RuntimeError, "exited -9"):
                        await self.update()
                    swap.assert_not_called()
                self.assertEqual(len(self.commands), index)
                self.assert_original()

    async def test_atomic_exchange_failure(self):
        with patch("ctypes.CDLL") as libc:
            libc.return_value.renameat2.return_value = -1
            with self.assertRaisesRegex(RuntimeError, "dependency update failed"):
                await self.update()
        self.assert_original()

    async def test_success_preserves_previous_environment(self):
        def exchange(fd1, src, fd2, dest, flags):
            self.assertEqual((fd1, fd2, flags), (-100, -100, 2))
            old, new = Path(os.fsdecode(src)), Path(os.fsdecode(dest))
            self.assertEqual(old, self.live)
            self.assertIn("check", self.commands[2])
            self.assertEqual(Path(self.commands[3][-2]), Path(deps.__file__).resolve())
            self.assertEqual(Path(self.commands[3][-1]), self.reqs)
            self.assertFalse((new.parent / "tmp").exists())
            temp = self.root / "swap"
            old.rename(temp)
            new.rename(old)
            temp.rename(new)
            return 0

        with patch("ctypes.CDLL") as libc:
            libc.return_value.renameat2.side_effect = exchange
            await self.update()
        self.assertEqual((self.live / "original").read_text(), "replacement")
        script = (self.live / "bin/tool").read_bytes()
        self.assertEqual(script, b"#!" + os.fsencode(self.live) + b"/bin/python")
        backup, = self.root.glob("moonraker-update-*/env/original")
        self.assertEqual(backup.read_text(), "working")

    async def test_git_update_aborts_before_restart(self):
        app = Mock(name="deploy", server=self.server, virtualenv=self.live)
        app.name = "moonraker"
        app.repo.wait_for_refresh = AsyncMock()
        app.repo.is_dirty.return_value = app.repo.is_current.return_value = False
        app._check_restart_requirements = AsyncMock()
        app._collect_dependency_info = AsyncMock(return_value={})
        app._pull_repo = AsyncMock()
        app.pip_env_vars = {"SKIP_CYTHON": "Y"}
        app.restart_service = AsyncMock()
        app._is_k2_moonraker = lambda: AppDeploy._is_k2_moonraker(app)
        app.python_reqs = self.reqs
        app._read_system_dependencies = AsyncMock(return_value=[])
        app._read_python_reqs = AsyncMock(return_value=["pillow>=9.5,<=12.3"])
        app._collect_dependency_info.return_value = {
            "system_packages": [], "python_modules": ["pillow>=9.5,<=12.3"],
            "npm_hash": None
        }
        app._update_dependencies = lambda info: AppDeploy._update_dependencies(
            app, info
        )
        app._update_python_requirements = lambda req: (
            AppDeploy._update_python_requirements(app, req)
        )
        self.fail_at = 2
        with self.assertRaisesRegex(RuntimeError, "exited -9"):
            await GitDeploy.update(app)
        app.restart_service.assert_not_called()
        self.assert_original()

    async def test_non_k2_unchanged(self):
        self.shell.run_cmd_async.side_effect = None
        executor = pip_utils.AsyncPipExecutor("/other/bin/python -m pip", self.server)
        await executor.install_packages(self.reqs)
        call = self.shell.run_cmd_async.call_args
        self.assertIn("install -U -r", call.args[0])
        self.assertEqual(call.kwargs["attempts"], 3)
