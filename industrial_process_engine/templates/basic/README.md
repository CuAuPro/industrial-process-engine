# __SERVICE_NAME__

Edit `config/settings.yaml` with the real MQTT mappings and product lifecycle topics.
The starter configuration matches IPE's packaged CNC simulator: one cycle per
product, with spindle load, temperature, and oil pressure signals.
Add process-specific calculations and hooks in the separate `application/` modules.

## Python setup

Use Python 3.12 or newer. Run these commands from this project's directory.

```sh
python -m venv .venv
```

Activate the environment in Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

Or on Linux/macOS:

```sh
source .venv/bin/activate
```

Install the application:

```sh
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

For development, keep the engine checkout at `../industrial_process_engine` and
install `requirements-dev.txt` instead of `requirements.txt`. This uses editable
engine sources and installs the test tools. Run tests with `python -m pytest`.
Copy `.env.example` to `.env` only for credentials or runtime overrides; review
`config/settings.yaml` before running `python main.py`.
Reactivate the environment in each new terminal; leave it with `deactivate`.

## Synthetic demo without plant connections

After installing the requirements, run:

```sh
python tools/synthetic_demo.py --port 8081
```

This feeds three synthetic CNC cycles through the processor and serves the API.
Inspect `/api/v1/catalog`, `/api/v1/snapshot`, and `/api/v1/operational-events`
at `http://127.0.0.1:8081`. The API stays open after the cycles finish; stop with
Ctrl+C. MQTT, OPC UA and QuestDB are disabled, application hooks are omitted,
and the separate `data/demo.db` is ignored by Git. Adapt the demo's message
generator alongside your real mappings; it initially matches the starter CNC.

## Quickstart with simulated MQTT data

Start a local MQTT broker on port 1883 (for example, `mosquitto -p 1883`).
Complete the Python setup above.

Run the application and simulator in separate terminals from this directory.
Wait for the application's MQTT connection log before starting the simulator:

```sh
# Terminal 1: application and API
python main.py

# Terminal 2: two sample product cycles
python -m industrial_process_engine.simulators.discrete_cnc --parts 2 --samples-per-part 12
```

Check `http://127.0.0.1:8080/api/v1/products` for the completed products and
`http://127.0.0.1:8080/api/v1/runs` for process data.
Add `--dry-run --no-sleep` to the simulator command to inspect MQTT payloads
without a broker. Its topics match `config/settings.yaml`; update that file
when connecting the application to your own process.

The API docs are at http://127.0.0.1:8080/docs. `.env` is ignored by Git;
uncomment only the credentials or runtime overrides you need.

For a local Docker build, set `mqtt.connection.host` in `config/settings.yaml`
to a broker reachable from the container, then run:

```sh
docker compose -f docker-compose.yaml -f docker-compose.dev.yml up --build
```

The development override exposes the API on `127.0.0.1:8080`. The base Compose
file runs `${APP_IMAGE:-__SERVICE_NAME__:latest}` without publishing a port.

To build an image tagged with the application version and `latest`:

```sh
sh ./docker-build.sh registry.example.com/industrial-apps/__SERVICE_NAME__
```

In `azure-pipelines.yml`, set `imageRepository` and `registryConnection` to your
registry image path and Azure DevOps Docker registry service connection. Azure
Pipelines can use this YAML from a GitHub repository; select that repository
when creating the pipeline in Azure DevOps.
# Process data contract

Inspect `GET /api/v1/catalog`, `GET /api/v1/snapshot`, and
`GET /api/v1/operational-events`. The starter CNC configuration accepts optional
recipe duration in product context and supplies elapsed samples for progress/ETA.
Bind optional live line observations using input `semantic.category: context`; physical stations
stay under `spatial.stations`. Current products come from runtime tracking.
Measurements are generated from existing declarations. Permit only read routes
through an external consumer gateway; lifecycle/control/admin routes are application commands.

The online snapshot separates runtime health, process state, products, live
`readings`, `material_presence` and conditions. Each product carries its own
context/progress/ETA; presence references products by product/run ID. The catalog
lists selected `context_signals`, and each live reading occurs once.

## Shared connectivity

Python 3.12+ is required. MQTT, OPC UA, QuestDB and SQLite connections are owned
by `industrial-connect`; IPE owns signal mapping, processing and persistence rules.
For local development, keep `industrial-connect/` beside `ot-l2/` and install
`requirements-dev.txt` to use both libraries in editable mode.

Connection settings live under `mqtt.connection`, `opcua.connection`,
`questdb.connection`, and `storage.sqlite`. YAML owns stable, non-secret settings:
hosts, ports, TLS/security, certificate paths, generation flags, timeouts and sampling.
`.env` is optional and holds credentials plus runtime/container overrides. Usernames may
accompany passwords there. QuestDB authentication uses `QUESTDB_CONF` because the native
client keeps its credentials in the connection string; otherwise leave that string in YAML.
Explicit deployment environment variables can still override connection fields, but the
example does not duplicate the YAML settings.
MQTT explicitly selects TLS; omitting `client_id` generates an identity.
QuestDB uses QWP (`ws::` or `wss::`) for ingestion and SQL and needs a QWP-capable
server. Existing HTTP/ILP settings are unsupported. Synchronization is confirmed
before local rows are marked synced; SQL schemas and deduplication keys stay in IPE.

Secure OPC UA prepares missing/expired client certificate/key files automatically at
first connection and reuses valid files. Defaults are relative to the working directory:
`data/opcua/client-certificate.der` and `data/opcua/client-private-key.pem`. Persist
`data/` to retain the trusted identity across restarts. Constructors do not write files.
Provision the trusted server certificate separately. Optional manual preparation:

```python
from industrial_connect.opcua import generate_application_certificate

generate_application_certificate(
    "data/opcua/client-private-key.pem", "data/opcua/client-certificate.der",
    application_uri="urn:__SERVICE_NAME__",
)
```

`auto_generate_certificate` defaults to true; `force_certificate_regeneration` defaults
to false and forces renewal only once per client instance, never on every reconnect.
Disable automatic generation for externally managed encrypted private keys.
Use the same `application_uri` in `opcua.connection`; approve the client certificate
on the OPC UA server. Disabled sources do not open connections. Offline demos disable
all external transports and use a separate SQLite database.

To update an already installed published engine, run
`python -m pip install --upgrade -r requirements.txt`. The application dependency
stays unpinned; use editable `requirements-dev.txt` for source development.

For application rules with ordering or several conditions, set `lifecycle.source: script` and register a synchronous `ProcessEngine(..., lifecycle_policy=policy)` in both
`main.py` and the offline demo. Simple mappings, changes and short rules may stay
in YAML. Run `python -m industrial_process_engine.simulators.lot_change` to compare
both compositions without brokers. The engine repository documents model limits
and startup/readiness in `LIFECYCLE.md`.
