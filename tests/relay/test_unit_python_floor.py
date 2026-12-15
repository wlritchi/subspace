# vim: filetype=python
"""The plugin's scripts other than the relay run with the `python3` on the
PATH, which on macOS can be the system Python 3.9. These tests run them, and
the hook tests, on that version. Only the relay (mcp/subspace-relay.py) can use
a newer Python, because it runs with `uv run`."""

import json
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
PLUGIN = HERE.parents[1] / "plugin" / "subspace"
# The python3 of the Xcode Command Line Tools.
FLOOR = "3.9"
SCRIPTS = sorted(
    [*(PLUGIN / "hooks").glob("*.py"), *(PLUGIN / "bin").glob("subspace-*")],
    key=str,
)
LOAD = """
import importlib.machinery, importlib.util, sys
sys.path.insert(0, sys.argv[1])
for index, path in enumerate(sys.argv[2:]):
    loader = importlib.machinery.SourceFileLoader(f"script_{index}", path)
    spec = importlib.util.spec_from_loader(loader.name, loader)
    loader.exec_module(importlib.util.module_from_spec(spec))
    print(f"{sys.version_info[0]}.{sys.version_info[1]} {path}")
"""


def _floor(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["uv", "run", "-q", "--no-project", "--python", FLOOR, *args],
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )


def test_the_scripts_cover_every_hook_and_command() -> None:
    names = {path.name for path in SCRIPTS}
    assert {"session-start.py", "agy-pre-invocation.py"} <= names
    assert "subspace-codex-setup" in names


def test_every_script_and_its_libs_load_on_the_floor() -> None:
    result = _floor("python", "-I", "-c", LOAD, str(PLUGIN / "lib"), *map(str, SCRIPTS))
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == [f"{FLOOR} {path}" for path in SCRIPTS]


def test_codex_setup_runs_on_the_floor(tmp_path: Path) -> None:
    setup = str(PLUGIN / "bin" / "subspace-codex-setup")
    home = ["--codex-home", str(tmp_path)]
    added = _floor("python", "-I", setup, *home)
    assert added.returncode == 0, added.stderr
    assert "Added the subspace hooks" in added.stdout
    assert json.loads((tmp_path / "hooks.json").read_text())["hooks"]
    again = _floor("python", "-I", setup, *home)
    assert "already has the subspace hooks" in again.stdout
    removed = _floor("python", "-I", setup, "--remove", *home)
    assert removed.returncode == 0, removed.stderr
    assert "Removed the subspace hooks" in removed.stdout


def test_the_hook_tests_pass_on_the_floor() -> None:
    # The load test does not see a change of behavior, such as the
    # asyncio.TimeoutError of Python 3.10 and older.
    result = _floor(
        "--with",
        "pytest",
        "python",
        "-I",
        "-m",
        "pytest",
        str(HERE / "test_unit_relay_hooks.py"),
        "--rootdir",
        str(HERE),
        "--confcutdir",
        str(HERE),
        "-p",
        "no:cacheprovider",
        "-q",
    )
    assert result.returncode == 0, result.stdout + result.stderr
