# K2 Moonraker self-update on memory-constrained printers
#
# This file may be distributed under the terms of the GNU GPLv3 license.

from __future__ import annotations

import asyncio
import os
import shlex
import shutil
import sys
import tempfile
from importlib import metadata
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from ..server import Server

K2_ENV = Path("/mnt/UDISK/root/moonraker-env")


def is_k2_pip(command: Optional[str]) -> bool:
    return command == f"{K2_ENV}/bin/python -m pip"


def missing_requirements(requirements: Path) -> List[str]:
    # The printer may only have pip's vendored copy of packaging.
    try:
        from packaging.requirements import Requirement
    except ImportError:
        from pip._vendor.packaging.requirements import Requirement  # type: ignore

    missing = []
    for line in requirements.read_text().splitlines():
        line = line.partition("#")[0].strip()
        if not line or line == "--find-links=python_wheels":
            continue
        req = Requirement(line)
        if req.url or req.extras:
            raise ValueError(f"Unsupported K2 requirement: {line}")
        if req.marker and not req.marker.evaluate():
            continue
        try:
            version = metadata.version(req.name)
        except metadata.PackageNotFoundError:
            version = None
        if version is None or not req.specifier.contains(version):
            missing.append(line)
    return missing


def check_environment(requirements: Path) -> None:
    """Read-only check for both staged environments and printer preflight."""
    missing = missing_requirements(requirements)
    if missing:
        raise RuntimeError("Unsatisfied K2 requirements: " + ", ".join(missing))
    # pip check alone cannot detect missing native extensions.
    from importlib import import_module
    for module in ("tornado.web", "PIL.Image", "streaming_form_data"):
        import_module(module)


def _stage(live: Path, stage: Path) -> None:
    if live.is_symlink() or not (live / "pyvenv.cfg").is_file():
        raise RuntimeError("Expected a K2 Python virtual environment")
    shutil.copytree(live, stage, symlinks=True)
    # The interpreter often links to system Python. Package directories
    # must stay inside the copy, including on systems with a lib64 link.
    for path in stage.rglob("*"):
        if path.is_symlink() and path.is_dir():
            if stage not in path.resolve().parents:
                raise RuntimeError(f"External directory link: {path}")


def _activate(live: Path, stage: Path) -> None:
    # pip writes absolute interpreter paths to new console entry points.
    for path in (stage / "bin").iterdir():
        if path.is_symlink() or not path.is_file():
            continue
        with path.open("rb") as script:
            if script.read(2) != b"#!":
                continue
            data = b"#!" + script.read()
        if os.fsencode(stage) in data:
            path.write_bytes(data.replace(os.fsencode(stage), os.fsencode(live)))

    # Linux RENAME_EXCHANGE leaves the old environment at stage. If libc
    # or the filesystem lacks this operation, leave live untouched.
    import ctypes
    exchange = getattr(ctypes.CDLL(None, use_errno=True), "renameat2", None)
    if exchange is None:
        raise RuntimeError("Atomic environment exchange unavailable on this K2")
    if exchange(-100, os.fsencode(live), -100, os.fsencode(stage), 2):
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))


async def ensure(
    server: Server,
    requirements: Path,
    variables: Optional[Dict[str, Any]],
    callback: Optional[Callable[[bytes], None]]
) -> None:
    def notify(message: str) -> None:
        if callback is not None:
            callback(message.encode())

    try:
        await _ensure(server, requirements, variables, callback, notify)
    except Exception as exc:
        message = (
            f"K2 dependency update failed: {exc}. Check compatible wheels and "
            "UDISK space before retrying. The Git checkout may have advanced."
        )
        notify(message)
        raise server.error(message) from exc


async def _ensure(
    server: Server,
    requirements: Path,
    variables: Optional[Dict[str, Any]],
    callback: Optional[Callable[[bytes], None]],
    notify: Callable[[str], None]
) -> None:
    live = K2_ENV
    if Path(sys.prefix) != live:
        raise RuntimeError("Unexpected Moonraker interpreter")
    missing = await asyncio.to_thread(missing_requirements, requirements)
    if not missing:
        notify("K2 Python requirements already satisfied. Skipping pip.")
        return

    notify("K2 Python requirements to resolve: " + ", ".join(missing))
    # /tmp is RAM-backed on the K2. Keep both the copy and pip work on UDISK.
    work = Path(tempfile.mkdtemp(prefix="moonraker-update-", dir=live.parent))
    stage = work / "env"
    try:
        await asyncio.to_thread(_stage, live, stage)
        temp = work / "tmp"
        temp.mkdir()
        env = dict(os.environ)
        env.update(variables or {})
        env = {k: v for k, v in env.items() if not k.startswith("PIP_")}
        env.update(
            TMPDIR=str(temp), TMP=str(temp), TEMP=str(temp),
            PIP_CONFIG_FILE=os.devnull, VIRTUAL_ENV=str(stage),
            PATH=str(stage / "bin") + os.pathsep + env.get("PATH", "")
        )
        shell = server.lookup_component("shell_command")

        async def run(*args: str) -> None:
            cmd = [str(stage / "bin/python"), "-I", "-B", *args]
            await shell.run_cmd_async(
                shlex.join(cmd), callback, std_err_callback=callback,
                timeout=1200., attempts=1, env=env, cwd=str(requirements.parent)
            )

        await run(
            "-c", "import sys; sys.exit(sys.prefix != sys.argv[1])", str(stage)
        )
        pip = ["-m", "pip", "--disable-pip-version-check", "--no-cache-dir",
               "--no-input", "--retries", "0"]
        await run(*pip, "install", "--only-binary=:all:", "-r", str(requirements))
        await run(*pip, "check")
        await run(str(Path(__file__).resolve()), str(requirements))
        await asyncio.to_thread(shutil.rmtree, temp)
        _activate(live, stage)
    except BaseException:
        await asyncio.to_thread(shutil.rmtree, work, ignore_errors=True)
        raise
    notify(f"K2 Python environment verified. Previous environment: {stage}")


if __name__ == "__main__":
    # Also usable as a standalone diagnostic on an older installation.
    if len(sys.argv) != 2:
        raise SystemExit("Supply the path to moonraker-requirements.txt")
    try:
        check_environment(Path(sys.argv[1]))
    except Exception as exc:
        raise SystemExit(f"K2 Python check failed: {exc}") from exc
    print("K2 Python requirements and imports passed. No install needed.")
