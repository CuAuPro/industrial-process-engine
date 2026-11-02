import json
import subprocess
import sys
import pytest

from industrial_process_engine.cli import init_project
from industrial_process_engine.config import load_config
from industrial_process_engine.input.mqtt_json_adapter import MqttJsonAdapter
from industrial_process_engine.simulators.discrete_cnc import DiscreteCncSimulator, Settings


def test_init_project_creates_valid_config_without_overwriting(tmp_path):
    project = tmp_path / "my-line"
    init_project(project)

    config = load_config(project / "config/settings.yaml")
    assert config.service.name == "my_line"
    assert config.process.id == "MY_LINE"
    assert (project / "requirements.txt").read_text(encoding="utf-8").strip() == "industrial-process-engine"
    assert (project / "requirements-dev.txt").read_text(encoding="utf-8").startswith("-e ../../industrial-connect[mqtt,opcua,questdb]")
    assert (project / "application/derived_signals.py").is_file()
    assert (project / "application/product_fields.py").is_file()
    assert (project / "application/consumption_metrics.py").is_file()
    assert (project / "application/hooks.py").is_file()
    assert (project / "tests/test_settings.py").is_file()
    assert (project / "tools/synthetic_demo.py").is_file()
    assert (project / "Dockerfile").is_file()
    assert (project / "pyproject.toml").is_file()
    assert (project / ".dockerignore").is_file()
    assert (project / ".env.example").is_file()
    assert (project / "docker-build.sh").is_file()
    assert (project / "azure-pipelines.yml").is_file()

    with pytest.raises(FileExistsError):
        init_project(project)


def test_init_simulator_messages_match_starter_config(tmp_path):
    project = tmp_path / "my-line"
    init_project(project)
    config = load_config(project / "config/settings.yaml")
    adapter = MqttJsonAdapter(config.mqtt_mappings, config.mqtt, config.lifecycle.product_topics)

    messages = list(DiscreteCncSimulator(Settings(parts=1, samples_per_part=12)).messages())
    assert len(messages) == 14
    parsed = [adapter.parse(message.topic, json.dumps(message.payload)) for message in messages]
    assert all(item is not None for item in parsed)
    assert parsed[0].product_id == "CNC-0001"
    assert {update.name for update in parsed[1].updates} == {
        "spindle_load", "temperature", "oil_pressure", "cycle_elapsed_s",
    }
    assert parsed[-1].product_id == "CNC-0001"


def test_generated_synthetic_demo_runs_without_external_connections(tmp_path):
    project = tmp_path / "demo-line"
    init_project(project)
    script = '''
import runpy
demo = runpy.run_path("tools/synthetic_demo.py")
config = demo["demo_config"]()
assert not any(getattr(config, source).enabled for source in ("mqtt", "opcua", "questdb"))
engine = demo["ProcessEngine"](config, sqlite_path="data/check.db", product_fields=demo["product_fields"])
snapshots = []
class Stop:
    def is_set(self):
        return False
    def wait(self, seconds):
        snapshots.append(engine.snapshot())
        return False
engine.start()
try:
    demo["feed"](engine, Stop())
    assert any(e.recipe_id == "demo-machining" and e.completion.expected_finish_ts is not None
               for snapshot in snapshots for e in snapshot.products)
    assert all(snapshot.source_id == "DEMO_LINE_DEMO" for snapshot in snapshots)
finally:
    engine.graceful_shutdown()
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=project, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("model,template_name", [("cycle", None), ("continuous", None), ("transformation", None), ("continuous", "rolling-mill")])
def test_model_starter_demo_runs_with_matching_lifecycle(tmp_path, model, template_name):
    project = tmp_path / "model-line"
    init_project(project, model, template_name)
    config = load_config(project / "config/settings.yaml")
    assert config.process.model == model
    script = '''
import runpy
demo = runpy.run_path("tools/synthetic_demo.py")
config = demo["demo_config"]()
engine = demo["ProcessEngine"](config, sqlite_path="data/check.db",
    product_fields=demo["product_fields"], derived_signals=demo["derived_signals"])
snapshots = []
class Stop:
    def is_set(self): return False
    def wait(self, seconds):
        snapshots.append(engine.snapshot())
        return False
engine.start()
try:
    demo["feed"](engine, Stop())
    assert any(s.products for s in snapshots)
    assert all(s.runtime.service_state == "RUNNING" for s in snapshots)
    if config.process.step_progress:
        assert any(p.step_progress.fraction is not None for s in snapshots for p in s.products)
        assert any(p.progress.fraction is not None for s in snapshots for p in s.products)
finally:
    engine.graceful_shutdown()
'''
    result = subprocess.run([sys.executable, "-c", script], cwd=project, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stdout + result.stderr


def test_cli_accepts_model_and_rolling_template(tmp_path):
    project = tmp_path / "mill-line"
    result = subprocess.run([sys.executable, "-m", "industrial_process_engine.cli", "init", str(project),
                             "--model", "continuous", "--template", "rolling-mill"], capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert load_config(project / "config/settings.yaml").process.step_progress.scope == "step"
    with pytest.raises(ValueError):
        init_project(tmp_path / "bad-model", "cycle", "rolling-mill")
    assert not (tmp_path / "bad-model").exists()
