from __future__ import annotations

import argparse
import re
from importlib.resources import files
from pathlib import Path

import yaml


TEMPLATE_FILES = (
    "main.py", "pyproject.toml", "requirements.txt", "requirements-dev.txt", ".gitignore",
    ".env.example",
    ".dockerignore", "README.md", "Dockerfile", "docker-compose.yaml",
    "docker-compose.dev.yml", "docker-build.sh", "azure-pipelines.yml",
    "config/settings.yaml", "application/__init__.py",
    "application/derived_signals.py", "application/product_fields.py",
    "application/consumption_metrics.py", "application/hooks.py",
    "tests/test_settings.py", "tools/synthetic_demo.py",
)


def init_project(path: Path, model: str = "cycle", template_name: str | None = None) -> None:
    if model not in {"cycle", "continuous", "transformation"}:
        raise ValueError("model must be cycle, continuous or transformation")
    if template_name not in {None, "rolling-mill"} or template_name and model != "continuous":
        raise ValueError("rolling-mill template requires model continuous")
    name = path.name
    if not re.fullmatch(r"[a-z][a-z0-9_-]*", name):
        raise ValueError("project name must start with a lowercase letter and contain only lowercase letters, digits, _ or -")
    target = path.resolve()
    if target.exists():
        raise FileExistsError(f"destination already exists: {target}")

    template = files("industrial_process_engine").joinpath("templates", "basic")
    starter = template_name or model
    module, simulator, settings = {
        "cycle": ("discrete_cnc", "DiscreteCncSimulator", "parts=3, samples_per_part=12, seed=1"),
        "continuous": ("continuous_line", "ContinuousLineSimulator", "products=2, product_length_m=6, speed_m_min=120, seed=1"),
        "transformation": ("transformation_cutting_line", "TransformationCuttingLineSimulator", "children=3, seed=1"),
        "rolling-mill": ("rolling_mill", "RollingMillSimulator", "products=2, passes=3, seed=1"),
    }[starter]
    replacements = {"__SERVICE_NAME__": name.replace("-", "_"), "__PROCESS_ID__": name.replace("-", "_").upper(),
                    "__MODEL__": model, "__STARTER__": starter,
                    "__SIMULATOR_MODULE__": module, "__SIMULATOR_CLASS__": simulator,
                    "__SIMULATOR_SETTINGS__": settings}
    for filename in TEMPLATE_FILES:
        content = template.joinpath(*filename.split("/")).read_text(encoding="utf-8")
        if starter != "cycle":
            if filename == "config/settings.yaml":
                config_name = {"continuous": "continuous_line", "transformation": "cutting_line", "rolling-mill": "rolling_mill"}[starter]
                content = files("industrial_process_engine.simulators").joinpath(config_name + ".yaml").read_text(encoding="utf-8")
                original = yaml.safe_load(content)
                for section, key, value in (("service", "name", "__SERVICE_NAME__"), ("service", "title", "__SERVICE_NAME__"),
                                            ("process", "id", "__PROCESS_ID__")):
                    content = content.replace(original[section][key], value)
                content = content.replace(original["mqtt"]["connection"]["client_id"], "__SERVICE_NAME__")
            elif filename == "README.md":
                content = template.joinpath("README.models.md").read_text(encoding="utf-8")
            elif filename == "application/product_fields.py":
                content = "from industrial_process_engine import ProductFieldRegistry\n\nproduct_fields = ProductFieldRegistry()\n"
                if starter == "continuous":
                    content += 'product_fields.input("expected_length_m", from_signal="expected_length_m", output_type="double", capture="start", summary=False)\n'
                    content += 'product_fields.input("recipe_id", from_signal="recipe_id", output_type="symbol", capture="start", summary=False)\n'
            elif filename == "application/derived_signals.py" and starter == "rolling-mill":
                content = "from industrial_process_engine.simulators.rolling_mill import derived_signals as derived_signals\n"
        for old, new in replacements.items():
            content = content.replace(old, new)
        output = target / filename
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(content, encoding="utf-8", newline="\n")
    print(f"Created {target}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Industrial Process Engine project tools")
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init", help="Create a starter application")
    init.add_argument("directory", type=Path)
    init.add_argument("--model", choices=("cycle", "continuous", "transformation"), default=None)
    init.add_argument("--template", choices=("rolling-mill",), help="Optional process example; rolling-mill uses continuous")
    args = parser.parse_args()
    try:
        init_project(args.directory, args.model or ("continuous" if args.template else "cycle"), args.template)
    except (ValueError, FileExistsError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
