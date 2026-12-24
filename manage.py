from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


ROOT = Path(__file__).resolve().parent
PYPROJECT = ROOT / "pyproject.toml"
PACKAGE_INIT = ROOT / "industrial_process_engine" / "__init__.py"
VERSION_PATTERN = re.compile(r'^version = "(\d+)\.(\d+)\.(\d+)"$', re.MULTILINE)
INIT_VERSION_PATTERN = re.compile(r'^__version__ = "\d+\.\d+\.\d+"$', re.MULTILINE)


def run(*arguments: str) -> None:
    subprocess.run([sys.executable, *arguments], cwd=ROOT, check=True)


def current_version() -> tuple[int, int, int]:
    match = VERSION_PATTERN.search(PYPROJECT.read_text(encoding="utf-8"))
    if match is None:
        raise RuntimeError("Cannot find project version in pyproject.toml")
    return tuple(int(part) for part in match.groups())


def bump(part: str) -> str:
    major, minor, patch = current_version()
    if part == "major":
        major, minor, patch = major + 1, 0, 0
    elif part == "minor":
        minor, patch = minor + 1, 0
    else:
        patch += 1
    version = f"{major}.{minor}.{patch}"

    pyproject = VERSION_PATTERN.sub(f'version = "{version}"', PYPROJECT.read_text(encoding="utf-8"), count=1)
    PYPROJECT.write_text(pyproject, encoding="utf-8")
    package_init = INIT_VERSION_PATTERN.sub(
        f'__version__ = "{version}"', PACKAGE_INIT.read_text(encoding="utf-8"), count=1,
    )
    PACKAGE_INIT.write_text(package_init, encoding="utf-8")
    print(f"Version bumped to {version}")
    return version


def clean_build_outputs() -> None:
    for directory in (ROOT / "build", ROOT / "dist"):
        if directory.exists():
            shutil.rmtree(directory)
    for directory in ROOT.glob("*.egg-info"):
        shutil.rmtree(directory)


def build() -> None:
    clean_build_outputs()
    run("-m", "build")
    run("-m", "twine", "check", *map(str, release_artifacts()))


def release_artifacts() -> tuple[Path, Path]:
    version = ".".join(map(str, current_version()))
    distribution = f"industrial_process_engine-{version}"
    dist = ROOT / "dist"
    wheels = list(dist.glob(f"{distribution}-*.whl"))
    source = dist / f"{distribution}.tar.gz"
    if len(wheels) != 1 or not source.is_file():
        raise RuntimeError(f"Expected a wheel and source distribution for {version}. Run python manage.py build.")
    return wheels[0], source


def smoke() -> None:
    wheel, _ = release_artifacts()
    version = ".".join(map(str, current_version()))
    env = {
        key: value for key, value in os.environ.items()
        if not key.upper().startswith(("MQTT_", "OPCUA_", "QUESTDB_", "SQLITE_"))
    }
    with tempfile.TemporaryDirectory(prefix="ipe-wheel-smoke-") as directory:
        installed = Path(directory) / "installed"
        subprocess.run(
            [sys.executable, "-I", "-m", "pip", "--isolated", "install", "--no-index", "--no-deps", "--target", str(installed), str(wheel)],
            cwd=directory, env=env, check=True,
        )
        subprocess.run(
            [sys.executable, "-I", str(ROOT / "tools" / "wheel_smoke.py"), str(installed), version],
            cwd=directory, env=env, check=True,
        )


def publish(repository: str) -> None:
    command = ["-m", "twine", "upload"]
    if repository == "testpypi":
        command.extend(["--repository", "testpypi"])
    run(*command, *map(str, release_artifacts()))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build, smoke-test and publish industrial-process-engine")
    parser.add_argument("action", choices=("build", "patch", "minor", "major", "smoke", "publish"))
    parser.add_argument(
        "--publish", action="store_true",
        help="Run framework tests once, then build, smoke-test and publish",
    )
    parser.add_argument(
        "--repository", choices=("pypi", "testpypi"), default="pypi",
        help="Package index (default: PyPI); package name comes from pyproject.toml",
    )
    args = parser.parse_args()
    if args.publish and args.action in {"smoke", "publish"}:
        parser.error("--publish requires build, patch, minor or major")
    return args


def main() -> None:
    args = parse_args()
    if args.action == "smoke":
        smoke()
        return
    if args.action == "publish":
        publish(args.repository)
        return
    if args.publish:
        run("-m", "pytest")
    if args.action in {"patch", "minor", "major"}:
        bump(args.action)
    build()
    if args.publish:
        smoke()
        publish(args.repository)


if __name__ == "__main__":
    main()
