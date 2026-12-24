# Testing and release validation

Tests are part of the framework's maintenance contract. Keep a test when it
protects a supported behavior, a failure customers could encounter, or a public
interface. A test's provenance has no bearing on its value. Temporary repros,
implementation probes, and agent tooling belong in personal scratch space or
their own tool project. Promote a repro by turning it into a test of the lasting
behavior, then discard the temporary version.

Prefer deterministic inputs and observable results. Use a unit test for an
isolated calculation or rule, a broker-free integration test for interactions
between framework components, and a real-service test for protocol behavior.
Keep distinct cases for different guarantees, such as a timeout in both a
derived signal and the public snapshot. Merge scenarios with the same setup and
result. New tests should have a clear failure they guard against.

## Suite audit

| Coverage | Test modules | Where it runs |
| --- | --- | --- |
| Configuration and input contracts, including validation, environment overrides, and payloads | `test_config`, `test_environment`, `test_mqtt_json_adapter`, fake-connector cases in `test_opcua_client` | Default framework suite |
| Lifecycle, extension points, run identity, and supported process models | `test_dynamic_membership`, `test_hooks`, `test_lifecycle_rules`, `test_multi_product_process`, `test_process_models`, `test_process_processor`, `test_product_id_lifecycle`, `test_run_id`, `test_script_lifecycle` | Default framework suite |
| Tracking, aggregation, consumption, signal quality, and extension fields | `test_aggregation`, `test_consumption`, `test_derived_signals`, `test_position_tracker`, `test_process_time_stream`, `test_product_fields`, `test_segments`, `test_spatial_aggregation`, `test_time_aggregation`, `test_time_segments` | Default framework suite |
| Public HTTP and CLI contracts, queue behavior, persistence, and retry | `test_api`, `test_cli`, `test_engine_queue`, `test_process_view`, `test_questdb`, `test_retention`, `test_sync_worker` | Default framework suite |
| End-to-end use of shipped configurations and simulators | `test_new_simulators` and engine-facing cases in `test_simulators` | Default framework suite |
| Synthetic generator details | `demo` cases in `test_simulators` | `python -m pytest -m demo` |
| Real MQTT, OPC UA, and QuestDB connectors | `test_connectivity_services` and the loopback OPC UA case in `test_opcua_client` | `python -m pytest -m integration` |
| Installed package and packaged CLI templates | `tools/wheel_smoke.py` | `python manage.py smoke` after building |
| Site-specific product behavior and settings | SCL and Blooming `tests/`, and the generated starter's settings test | Run in the application checkout |

The audit found no tracked tests for Codex or agent workflows. The overlapping
CNC starter replay was folded into the model matrix. The two view freshness
checks were combined into one YAML-to-snapshot regression, and the standalone
derived-signal test now lives with the other derived-signal unit tests. Tests
that reject unsupported legacy configuration protect the strict public schema.

## Build and CI

Use the following steps once per release job:

```bash
python -m pytest
python manage.py build
python manage.py smoke
```

The first command runs framework regressions. The second builds the source
distribution and wheel and checks their metadata with Twine. The third installs
the wheel into a temporary directory, verifies the import and entry point are
from that installation, generates a starter from packaged files, and brings it
up with its connectors disabled. It uses the job's already-installed runtime
dependencies, so the smoke check works without fetching packages. A separate
clean environment with access to your package index can also test dependency
resolution if deployment uses one.

Upload the artifacts from the same job with `python manage.py publish`.
For a one-command local release, `python manage.py build --publish` runs the
framework suite once, builds, smokes, and uploads. App pipelines run their own
suite once against the IPE version they deploy. Run demo and real-service checks
in separate jobs or on demand when changing those components.

Framework tests stay in the source distribution for contributors. The runtime
wheel contains the generated starter's own settings test as a template. Agent
tooling and temporary verification stay outside both distributions.
