"""Read-only K2 compatibility check. Run from a separate test checkout."""

import json
from pathlib import Path
import subprocess
import sys
import unittest
from urllib.request import urlopen


def query(endpoint):
    with urlopen("http://127.0.0.1:7125/" + endpoint, timeout=5) as response:
        return json.load(response)["result"]


def main():
    source = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(source))
    from moonraker.components.update_manager.update_manager import CommandHelper
    from moonraker.utils.versions import GitVersion
    from moonraker.utils import k2_dependencies

    if Path(sys.prefix) != k2_dependencies.K2_ENV:
        raise SystemExit("Run with /mnt/UDISK/root/moonraker-env/bin/python")
    k2_dependencies.check_environment(source / "scripts/moonraker-requirements.txt")
    print("All Moonraker Python requirements satisfied. Updater would skip pip.")

    printer = query("printer/info")
    print("Printer", printer["hostname"], printer["state"], "Python", sys.version)
    current = query("machine/update/status?refresh=false")["version_info"]
    print("Installed Moonraker", current["moonraker"]["full_version_string"])
    helper = CommandHelper.K2_RESTART
    for script in (helper, helper.with_name("firmware_restart.sh"),
                   helper.with_name("stock_nozzle_camera.sh")):
        subprocess.run(["/bin/sh", "-n", str(script)], check=True)
    print("Protected restart scripts present and parsed")
    if "cartographer" in current:
        repo = "/mnt/UDISK/root/cartographer3d-plugin"
        raw = subprocess.check_output([
            "git", "-C", repo, "describe", "--always", "--tags", "--long",
            "--dirty", "--abbrev=8"
        ], text=True).strip()
        version = GitVersion(raw)
        print("Cartographer", raw, "=>", version.display_version)
        if not version.is_valid_version() or version.inferred or version.dirty:
            raise SystemExit("Review the Cartographer checkout and tags before testing")
    import test_k2_updates
    suite = unittest.defaultTestLoader.loadTestsFromModule(test_k2_updates)
    result = unittest.TextTestRunner().run(suite)
    if not result.testsRun or not result.wasSuccessful():
        raise SystemExit("K2 update checks failed")
    print("K2 preflight passed. No services restarted.")


if __name__ == "__main__":
    main()
