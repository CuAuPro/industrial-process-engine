# __SERVICE_NAME__

Starter model: `__MODEL__`; example: `__STARTER__`. Configuration and the synthetic
demo match this model. Replace demo mappings with authoritative plant signals,
then update application fields, derived calculations, hooks and tests together.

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
engine sources and installs the test tools. Reactivate the environment in each
new terminal; leave it with `deactivate`.

## Local run

With the development requirements installed:

```sh
python -m pytest
python tools/synthetic_demo.py --port 8081
```

The demo feeds synthetic data through the actual processor without MQTT/OPC UA
or historian connections and uses separate ignored `data/demo.db`. The API stays
open after the feed finishes; stop with Ctrl+C. Run `python main.py` for normal
operation. Starter MQTT topics target a local broker; configure real sources
before commissioning.

Inspect `/api/v1/catalog`, `/api/v1/snapshot`, `/api/v1/operational-events` and
`/docs` at http://127.0.0.1:8081. Snapshot separates runtime health, process state,
products, live readings, material presence and conditions. Select live context
once using input `semantic.category: context`; product fields belong to individual products.

`cycle` uses explicit membership and last-product-exit closure. `continuous`
tracks forward material and can retain downstream products. `transformation`
uses explicit run start/end and parent/child genealogy. The `rolling-mill`
example adds pass segmentation and both overall pass-count progress and current
pass distance progress. Overall ETA needs a suitable duration/rate model; it is
not inferred from an equal-pass percentage.

Keep credentials in ignored `.env`, copied from `.env.example`. Generic Docker
and pipeline files are provided; review registry, source and deployment settings
before using them. Current examples are commissioning references, not validated
plant lifecycle definitions.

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

For application rules with ordering or several conditions, set `lifecycle.source: python`
and register a synchronous `ProcessEngine(..., lifecycle_policy=policy)` in both
`main.py` and the offline demo. Simple mappings, changes and short rules may stay
in YAML. Run `python -m industrial_process_engine.simulators.lot_change` to compare
both compositions without brokers. The engine repository documents model limits
and startup/readiness in `LIFECYCLE.md`.
