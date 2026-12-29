"""Exercise the installed wheel and its packaged starter outside the source tree."""

from importlib.metadata import distribution
from pathlib import Path
from contextlib import chdir
import runpy
import sys


def main() -> None:
    installed = Path(sys.argv[1]).resolve()
    expected_version = sys.argv[2]
    sys.path.insert(0, str(installed))

    import industrial_process_engine as ipe

    package = distribution("industrial-process-engine")
    assert Path(ipe.__file__).resolve().is_relative_to(installed)
    assert package.version == ipe.__version__ == expected_version
    assert not any(file.parts[:2] == ("industrial_process_engine", "tests") for file in package.files)

    init = next(entry for entry in package.entry_points if entry.group == "console_scripts"
                and entry.name == "industrial-process-engine")
    project = Path.cwd() / "starter"
    sys.argv = [init.name, "init", str(project)]
    init.load()()
    demo = runpy.run_path(str(project / "tools" / "synthetic_demo.py"))
    config = demo["demo_config"]()
    assert config.process.id == "STARTER"
    assert not any(getattr(config, source).enabled for source in ("mqtt", "opcua", "questdb"))

    with chdir(project):
        sys.argv = ["main.py", "--help"]
        try:
            runpy.run_path("main.py", run_name="__main__")
        except SystemExit as error:
            assert error.code == 0
        else:
            raise AssertionError("Starter did not handle --help")

    engine = ipe.ProcessEngine(
        config, sqlite_path=str(project / "smoke.db"), product_fields=demo["product_fields"],
        derived_signals=demo["derived_signals"],
    )
    engine.start()
    try:
        overview = engine.overview()
        assert overview.process.id == config.process.id
        assert overview.source_id == "STARTER_DEMO"
        assert {"/api/v1/overview", "/api/v1/events"} <= ipe.create_app(engine).openapi()["paths"].keys()
    finally:
        engine.graceful_shutdown()


if __name__ == "__main__":
    main()
