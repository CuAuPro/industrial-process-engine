# Lifecycle composition and production boundaries

Use YAML for simple mappings, product-ID changes and short conditions. Use a
Python policy when ordering, several conditions or special cases define the
production boundary. Both paths use IPE's lifecycle validation, SQLite writes,
tracking, aggregation and checkpoint recovery.

| Composition | Configuration | Application registration |
|---|---|---|
| YAML | `lifecycle.source: explicit`, `derived` or `both`; mappings, `product_id.on_change`/`on_clear`, short `rules` | `ProcessEngine(load_config("config/settings.yaml"))` |
| Python | `lifecycle.source: python`; retain mappings and product-ID binding | `ProcessEngine(config, lifecycle_policy=policy)` |

Python mode requires a callable and suppresses YAML rules, automatic product-ID
change/clear events and boolean mapping edges. Direct REST/API events and MQTT
product topics remain available and use the same membership/run validation.
YAML never loads a Python module or evaluates a Python expression.

```python
from industrial_process_engine import LifecycleContext, ProcessEvent, ProcessEngine, load_config
from industrial_process_engine.simulators.lot_change import lot_policy

config = load_config("config/settings.yaml")  # Set lifecycle.source: python.
engine = ProcessEngine(config, lifecycle_policy=lot_policy)
```

The broker-free [lot example](industrial_process_engine/simulators/lot_change.py)
contains a complete typed policy, direct Python construction of `AppConfig`, and
its [equivalent YAML configuration](industrial_process_engine/simulators/lot_change.yaml).
Run the same replay through both compositions:

```sh
python -m industrial_process_engine.simulators.lot_change
```

Both print `start A, end A, start B, end B` for `A, A, B, clear`.
This deliberately small example uses summary-only continuous runs; it does not
reproduce a whole line's physical tracking or metadata acquisition.

The synchronous function has this signature:

```python
def policy(context: LifecycleContext) -> tuple[ProcessEvent, ...]:
    ...
```

`LifecycleContext` supplies `timestamp_ms`, `signals`, `previous_signals`,
`changed_signals`, `process` and `awaiting_reconciliation`. `process` is absent
when idle; otherwise it contains run ID/start and products with their captured
context. Signal and product-field snapshots have `value`, `quality` and
`timestamp_ms`. Containers and snapshot records are immutable and detached.
IPE prepares signal quality using the shared bad/missing/nonfinite-value,
source-clock tolerance and per-signal/default freshness rules. A missing signal
is absent; a stale or invalid observation retains its value but has false quality.
An application must check quality before interpreting an empty ID as a clear.

IPE invokes the policy after accepting input signals and evaluating derived
signals, before segment transitions. It validates the **whole tuple** for event
types and the current context timestamp before executing any returned lifecycle
event. An exception or invalid result follows the existing processing-error path;
no lifecycle event from that result is executed. Valid events run in order.
Completion computed for the old run cannot close a replacement created earlier
in the same result, including when the old context was idle.

Keep the policy free of network I/O and hidden durable state. Store necessary
state in registered product fields or IPE components. Metadata preparation belongs
in hooks. Hooks may perform bounded synchronous reads; these still occupy the
single processing worker while the read itself executes.

## Readiness and startup

Set `required_for_readiness` on the IPE `mqtt`/`opcua` section, **outside** the
connector's `connection` block. It defaults to `true`:

```yaml
mqtt:
  enabled: true
  required_for_readiness: true
  payload_format: value_array
  connection: {host: localhost, tls: false}
opcua:
  enabled: true
  required_for_readiness: false
  connection: {endpoint: 'opc.tcp://localhost:4840', security_policy: None, security_mode: None}
```

`/health/ready` requires healthy local SQLite storage, a running or paused healthy
processor, and connections for every enabled required source. Optional sources
retain their own connected/status/error fields in diagnostics. Neither readiness
nor `waiting_for_initial_inputs` permits or blocks queue processing: data, control
commands and time events continue during connection failures. The latter flag
means **initial readiness of required sources has not yet been observed**; after
that first readiness it stays false even if a required source later disconnects.
Current connections still determine readiness. Missing/invalid input stays a data
gap; optional status does not turn it into a valid zero or a good measurement.

`ProcessHooks.startup_sources` is a `frozenset[str]`, empty by default; supported
names are `mqtt` and `opcua`. A hook declaring `frozenset({"opcua"})` waits only
for OPC UA. The queue keeps draining during this wait. A successful `None` return
finishes startup checking without an event. An exception is logged and leaves the
check pending, with attempts no more often than once every five seconds. Disabled
or disconnected declared sources stay pending without blocking ordinary work.

A delayed fallback is discarded once ordinary lifecycle evidence has confirmed
the process. This also covers a fallback waiting for its first direct-position
sample. It cannot reopen or close that already-confirmed product. A good empty-ID
startup snapshot may explicitly resolve a recovered checkpoint; bad-quality or
missing identity must raise and retry, rather than masquerading as an empty lot.
Startup partial production does not reconstruct movement before observation.

## Ownership inside IPE

`ProcessProcessor` is the sequential runner and controls batch ordering. It composes
four concrete components, without multiple inheritance or a generic event bus:

| Component | Owned state and operations |
|---|---|
| Lifecycle | Run identity, membership, product context (including draining products), application/model policy and restart reconciliation |
| Tracking | Position, global transport, spatial windows, segments and counter-reset coordination |
| Signals/aggregation | Live/derived values, product/time aggregators and consumption |
| Checkpointing | Snapshot assembly, restore ordering and checkpoint policy |

Components receive typed concrete dependencies, never the whole processor.
Models define membership, explicit boundaries and genealogy policy; lifecycle
executes shared run start/end and persistence. The processor exposes read properties
for diagnostics, including current products, aggregators and reset flags; these
reference the owning state. SQLite schema and checkpoint keys remain unchanged.
There is no parallel checkpoint format or migration layer.

## Production model choice and limits

| Example / model | Start and end | Measurement ownership | Restart | Application rule / physical limit |
|---|---|---|---|---|
| Continuous line / `continuous` | Valid lot boundary; the packaged example ends on ID change and starts after counter reset. Source exit may start downstream draining. | Distance windows follow tracked material through configured stations; overlapping products can coexist. | Restore partial windows/transport, reconcile live identity and rebase when configured. | Establish lot/clear/reset order and calibrated offsets/speed. A station ID observation alone does not prove a material coordinate. |
| Single cycle / `cycle`, single membership | Product enter opens, product exit closes. | One active piece; summary-only by default, optional time windows. | Restore membership/context/windows, confirm the current piece before resumed attribution. | Define authoritative start, finish and abort evidence; machine idle is not automatically a completed piece. |
| Batch or furnace / `cycle`, multiple membership | First enter to last exit; alternatively explicit process start/end retains the run with zero members. | Shared measurements can be attached to current members; individual measurements need explicit product attribution/context. | Restore membership, partial windows and allocated consumption; reconcile live membership. | Decide admission/removal and allocation. Shared furnace temperature is not the measured temperature of each slab. |
| Rolling mill / `continuous` | Application execution/plate boundary; passes are segments, not new products. | Pass-relative distance windows belong to the current plate; time history remains independent. | Restore segment/window/reset flags; reconcile identity and require the necessary live counter/pass evidence. | Define pass, direction, rollover, completion and reset ordering. A pass counter is not evidence of material position under a remote sensor. |
| Cutting / `transformation` | Explicit process start/end; product enter/exit registers parents and children. | Measurements follow active participants; genealogy links recorded parents to children. | Restore run even with zero members, participants, context, partial windows and deduplication. | Supply cutting boundaries, parent/child IDs and measurement attribution. Genealogy does not implement mass balance, yield or scrap accounting. |

These models provide reusable execution mechanics, not universal production rules.
Planning production, scheduling resources and orchestrating several lines remain
outside IPE. Applications must supply those decisions; no scheduler, mass-balance
solver or cross-line workflow engine is introduced here.
