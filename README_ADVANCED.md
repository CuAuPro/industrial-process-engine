# Industrial Process Engine: advanced configuration

This document describes the IPE settings file and includes recipes for supported
process models. Configuration is strict. IPE rejects unknown keys.

## Combination matrix

| Capability | `cycle` | `continuous` | `transformation` |
|---|---:|---:|---:|
| `product_summary` | always | always | always |
| time `product_data` | optional | yes | optional |
| distance `product_data` | no | yes | no |
| `process_data_time` | optional | optional | optional |
| tracking | no | optional; required for distance | no |
| spatial stations | no | distance stream only | no |
| pass/segment reset | no | yes | no |
| multiple active products | when `membership: multiple` | yes without a single spatial origin | yes |
| parent-child relations | no | no | yes |
| empty membership keeps run open | when `close_run: process_end` | draining may keep it open | yes |

For every model, either product windows may be disabled or process-time data may be
disabled. Product summaries still exist, so summary-only `cycle` and `transformation`
processes are valid. An enabled stream must have at least one mapping or Python-derived
output after the engine composes configuration and application extensions.

## YAML configuration reference

The tables below cover the entire `config/settings.yaml` schema. Bracketed
keys such as `stations[station_id]` identify user-named entries. Fields
marked **required** apply when their containing section or list item is used.
`null` means unset unless the field has its own behavior described below.

[Service](#service) · [Process](#process) · [Overview](#overview) · [MQTT](#mqtt) ·
[OPC UA](#opc-ua) · [Mappings](#mappings) · [Lifecycle](#lifecycle) ·
[Tracking](#tracking) · [Spatial](#spatial) · [Streams](#streams) ·
[Freshness](#freshness) · [QuestDB](#questdb) · [Local storage and retention](#local-storage-and-retention) ·
[Environment variables](#environment-variables)

```yaml
service:
  name: unique_service_name
  title: Human-readable title
  description: What this engine instance observes
  version: 0.1.0

process:
  id: STABLE_PROCESS_ID
  model: cycle  # cycle | continuous | transformation
  membership: single  # required only for cycle: single | multiple
  close_run: last_product_exit  # required only for cycle: last_product_exit | process_end

mqtt:
  enabled: false
  connection:
    host: localhost
    port: 1883
    tls: false
    client_id: process-engine
  payload_format: value_array  # value_array | flat

opcua:
  enabled: false

mappings: []
```

This is a minimal, offline, summary-only cycle configuration. Enable a connector
and add mappings or lifecycle inputs to collect production data. See the
[model recipes below](#cycle-batchfurnace) for examples with both history streams,
tracking, and product events.

### Service

`service` is required. Its four required strings are `name` (service identifier),
`title` (display label), `description` (what the instance observes), and
`version` (the application's version, also shown by the API).

### Process

| Key under `process` | Default or requirement | Purpose |
|---|---|---|
| `id`, `model` | Both required | Stable asset ID and one of `cycle`, `continuous`, or `transformation` |
| `membership`, `close_run` | Both required for `cycle` only | `single` or `multiple` workpieces, and closure on `last_product_exit` or `process_end` |
| `source_id` | Process ID when omitted | Unique published source identifier when several IPE instances feed the same dashboard |
| `product_kind` | `product` | Domain label such as `coil`, `plate`, or `piece` |
| `stale_after_ms` | `null` | Default age limit for live signals, derived inputs, tracking and history. See [Freshness](#freshness) |
| `clock_skew_tolerance_ms` | `600000` | Maximum future timestamp tolerance for live readings and derived inputs |
| `operational_state`, `phase`, `step`, `recipe_id` | `null` | Bind process state to a signal, and phase, step, or recipe to a signal or product field. Speed tracking can supply motion state when no explicit state is bound |
| `step_id`, `step_label` | `null` | Stable step identifier and display label. When set, the `step` binding can supply the occurrence |
| `progress`, `step_progress` | `null` | Progress and ETA settings for the overall execution and current step, respectively |
| `location_field`, `slot_field` | `null` | Registered product fields that supply a location ID and slot |
| `stations`, `conditions` | `{}`, `[]` | Named stations with PieceID evidence, and a list of condition rules |

| Nested key | Default or requirement | Purpose |
|---|---|---|
| A binding's `name`, `kind` | Name required; kind `signal` | Use a normalized signal name or select a registered product field with `kind: field` |
| `progress.basis`, `progress.unit` | Required when configuring progress | `distance` uses `m`, `time` uses `s`, and `count` uses the caller's count label |
| `progress.scope` | `execution` | Use `scope: step` under `step_progress`. Both sections accept the same fields |
| `progress.completed` | `null`; required for `count` | Binding for work completed. Distance can use tracked position and time can use elapsed time |
| `progress.target`, `progress.target_value` | `null` | Target binding or a positive constant. Use at most one |
| `progress.rate`, `progress.rate_unit` | `null` | ETA rate binding and its unit. Supply them together. Units are `m/s`, `m/min`, `count/s`, or `count/min`; time progress uses elapsed and target time |
| `progress.running_when` | `null` | Signal expression indicating when progress or its ETA can be evaluated as running |
| `stations[station_id].piece_id` | Required per station | Subscribed string signal that identifies the piece at the station |
| `stations[station_id].name`, `measurements`, `coverage_when` | `null`, `[]`, `null` | Display name, normalized measurements associated with this station, and optional signal expression confirming sensor coverage |
| `conditions[].code`, `label`, `when` | Required per condition | Unique code, display label and activation expression. IPE reserves the `runtime.` prefix |
| `conditions[].clear_when`, `debounce_ms` | `null`, `0` | Optional separate clear expression and minimum persistence in milliseconds |
| `conditions[].severity`, `category` | `warning`, `process` | Severity is `info`, `warning`, or `error`. Category is `process`, `product`, `equipment`, `data`, or `runtime` |
| `conditions[].location_id`, `measurement_ids` | `null`, `[]` | Location and measurement references attached to the condition |

The [process contract](PROCESS_CONTRACT.md#recipes-progress-and-eta) explains
how IPE publishes progress, state, station observations, and conditions.

### Overview

`overview` defaults to an empty map. Each entry is a group name and a list
of mapped or derived signal names, such as `readings: [speed]`. The
[Factory overview reference](PROCESS_CONTRACT.md#factory-overview) has the YAML
example and lists the fields IPE supplies automatically.

### MQTT

| Key under `mqtt` | Default or requirement | Purpose |
|---|---|---|
| `enabled`, `payload_format` | `true`; format required even when disabled | Enable MQTT and select `value_array` or `flat` JSON |
| `values_path`, `id_field`, `value_field`, `quality_field`, `item_timestamp_field` | `values`, `id`, `v`, `q`, `t` | Value-array item list path and keys within each item |
| `envelope_timestamp_path`, `flat_timestamp_path` | `timestamp`, `Timestamp` | Envelope timestamp for a value array and timestamp for a flat payload |
| `qos` | `1` | Subscription QoS, one of `0`, `1`, or `2` |
| `connection.host`, `port`, `client_id` | `localhost`, `8883`, generated ID | Broker host, port, and MQTT session identity |
| `connection.username`, `password` | `null` | Broker credentials |
| `connection.keepalive`, `timeout`, `reconnect_min`, `reconnect_max` | `60`, `10`, `1`, `30` seconds | Keepalive, connection timeout, and reconnect delay range |
| `connection.notification_capacity`, `max_inflight_messages`, `max_queued_messages` | `1000`, `1000`, `20000` | Incoming notification capacity and MQTT client outbound buffer limits |
| `connection.tls`, `ca_file`, `cert_file`, `key_file`, `key_password` | `true`; files and password `null` | TLS, trust store, and optional client certificate and key |

### OPC UA

| Key under `opcua` | Default | Purpose |
|---|---|---|
| `enabled` | `false` | Enable the connection |
| `publishing_interval_ms`, `sampling_interval_ms`, `queue_size` | `250`, `1000`, `1` | Requested publish interval, default per-item sample interval, and per-item notification queue size |
| `connection.endpoint` | `opc.tcp://localhost:4840` | Server URL |
| `connection.name`, `application_uri`, `application_name` | `default`, `urn:industrial-connect:client`, `industrial-connect` | Connection label and client application identity |
| `connection.username`, `password` | `null` | Server credentials |
| `connection.timeout`, `reconnect_interval`, `notification_capacity` | `10` s, `2` s, `1000` | Request timeout, reconnect cadence, and local notification capacity |
| `connection.security_policy`, `security_mode` | `"None"`, `"None"` | Select the OPC UA policy and message security mode |
| `connection.certificate`, `private_key`, `private_key_password`, `server_certificate` | `data/opcua/client-certificate.der`, `data/opcua/client-private-key.pem`, `null`, `null` | Client certificate and key paths, optional key password, and trusted server certificate path |
| `connection.auto_generate_certificate`, `force_certificate_regeneration` | `true`, `false` | Secure-client certificate generation and optional forced renewal |

### Mappings

`mappings` is a required list. Each item describes one source signal. An
empty list is valid for configurations that need no mapped inputs.

| Key in one mapping | Default or requirement | Purpose |
|---|---|---|
| `source`, `name`, `type` | Required | `mqtt` or `opcua`, a unique normalized signal name, and `float`, `int`, `bool`, or `string` |
| `topic`, `id` | Required for MQTT | Topic and source key or array item ID |
| `node_id` | Required for OPC UA | Full server NodeId |
| `subscribe`, `sampling_interval_ms` | OPC UA only; `true`, inherited interval | Set `subscribe: false` for on-demand reads. A per-item interval overrides `opcua.sampling_interval_ms` |
| `unit` | `null` | Engineering unit for numeric inputs. Speed tracking uses it for conversion |
| `required` | `false` | Reject a process start if its supplied start snapshot includes this signal with bad quality |
| `true_event`, `false_event` | `null` | Emit a process or line event on a boolean edge. Product membership events use product topics or application commands |
| `station`, `spatial_offset_m` | `null` | Named spatial station or numeric metre offset for distance attribution |
| `semantic.category`, `unit`, `location_id`, `attribution` | Optional metadata | Category (`process`, `product`, `equipment`, `context`, `consumption`), display unit, location reference, and attribution (`process`, `direct_product`, `shared`, `spatial`, `allocated`) |
| `semantic.stale_after_ms` | Inherit when omitted | Per-signal age limit. Explicit `null` disables age expiry for this signal |
| `outputs.product_data`, `outputs.process_data_time` | `[]` | Calculation lists for the two history streams |
| `outputs.output_type` | Inferred | Shared storage type for this signal's outputs |
| Output item `calculation`, `name`, `output_type` | Calculation required; name inherits the signal name; type inherits or is inferred | Use `weighted_mean`, `first`, `last`, `min`, or `max`. Each stream needs unique output names |

Numeric mapping units are `%`, `ratio`, `count`, `ms`, `s`, `min`, `h`,
`mm`, `cm`, `m`, `mm/s`, `mm/min`, `cm/s`, `cm/min`, `m/s`, `m/min`,
`rpm`, `°C`, `K`, `g`, `kg`, `t`, `kg/h`, `t/h`, `N`, `kN`, `MN`,
`N/mm`, `kN/m`, `N·m`, `kN·m`, `Pa`, `kPa`, `MPa`, `bar`, `A`, `kA`,
`V`, `kV`, `Hz`, `W`, `kW`, `MW`, `Wh`, `kWh`, `MWh`, `L`, `m³`,
`L/min`, `m³/h`, `€`, `€/h`, and `€/t`. Speed tracking accepts the six
linear-speed units.

Storage types are `double`, `int`, `long`, `symbol`, `varchar`, and `char`.
When no type is specified, `float` uses `double`, `int` uses `int`, and
`string` and `bool` use `symbol`. An integer `weighted_mean` uses `double` so
fractions survive. An individual `output_type` takes precedence over the shared
setting. See [the stream example](#stream-output-syntax).

### Lifecycle

| Key under `lifecycle` | Default or requirement | Purpose |
|---|---|---|
| `source` | `derived` | Choose `explicit` input transitions, `derived` rules, `both`, or a registered Python `script` |
| `product_id.signal` | `product_id` | Mapped string signal that identifies the product, when the `product_id` section is enabled |
| `product_id.on_change`, `on_clear` | `null` | Event on a new ID or an ID clear. Both accept `PROCESS_END` or `PROCESS_ABORT`; change also accepts `PROCESS_START` |
| `product_id.late_binding.enabled`, `start_on_position_reset` | `false`, `false` | Allow provisional IDs and optionally start provisionally on a direct product-scoped position reset |
| `product_id.late_binding.placeholder_prefix`, `timeout_s`, `block_remote_sync` | `UNASSIGNED`, `null`, `true` | Provisional ID prefix, optional binding timeout, and sync block until identity is known. Enabled late binding requires the sync block |
| `product_topics.enter_topic`, `exit_topic`, `abort_topic`, `update_topic` | Enter and exit required; other two `null` | MQTT product membership and update topics when `product_topics` is configured |
| `product_topics.id`, `parent_ids` | `ProductId`, `ParentProductIds` | Payload keys for product ID and transformation parents |
| `rules[].when`, `event` | Required per rule | Signal expression and event to emit. Rules support `PROCESS_START`, `PROCESS_END`, `PROCESS_ABORT`, `LINE_START`, and `LINE_STOP` |
| `rules[].previous_when`, `debounce_ms` | `null`, `0` | Prior-state predicate or minimum time the condition must hold. Use at most one |
| `rules[].only_when_idle`, `only_when_active`, `only_when_product_changed` | All `false` | Gate a rule by run state or a change in product identity |

`product_id` and `product_topics` are unset by default. `rules` defaults to an
empty list. See [lifecycle examples](#lifecycle-sources) for input order,
rollover, and script behavior.

### Tracking

`tracking` is unset by default and is specific to continuous processes.
An enabled distance stream requires it.

| Key under `tracking` | Default | Purpose |
|---|---|---|
| `source`, `signal`, `speed_signal` | `direct`, `position`, `speed` | Read a position counter with `direct`, or integrate a speed signal with `speed` |
| `reverse_policy` | `hold` | Reverse handling for product-relative tracking. `hold` waits to regain the previous forward position, `ignore` discards reverse contribution, and `lost` marks tracking lost |
| `reset_ratio`, `reset_scope` | `null`, `product` | Detect a direct counter reset when the new reading falls to at most this fraction of the previous positive reading. Apply it per `product` or `segment` |
| `segment_signal`, `segment_start` | `null`, `segment_change_and_position_reset` | Segment or pass signal and start policy. Other policies are `segment_change` and `position_reset`. Speed segments use `segment_change` |
| `max_forward_jump_m`, `stopped_epsilon` | `10`, `0.000001` | Maximum plausible forward step and near-zero threshold for stopped movement |
| `fallback_to_speed` | `false` | Estimate spatial transport from speed when direct tracking is unavailable |
| `stale_after_ms` | Inherits `process.stale_after_ms` | Tracking-specific age limit |

### Spatial

`spatial` is unset by default and is specific to distance-windowed material
flow. It describes station offsets along the line. Use `process.stations` for
PieceID-based occupancy.

| Key under `spatial` | Default or requirement | Purpose |
|---|---|---|
| `origin` | `process_entry` | Name of the zero-metre location |
| `line_length_m` | Required | Tracked length from origin until a product's tail has left the line |
| `stations[station_id].offset_m` | Required per station; station map defaults to `{}` | Nonnegative offset from the origin, no greater than the tracked length |

### Streams

| Section or key | Default or requirement | Purpose |
|---|---|---|
| `streams.product_data` | One-metre distance windows for `continuous`; otherwise disabled | Product-attributed history. Set `enabled: false` to collect product summaries alone |
| `product_data.enabled`, `axis` | `true`, `distance` when defining the section | Enable product windows and choose `distance` or `time` |
| `product_data.interval_m`, `interval_s` | Supply the one matching the enabled axis | Distance in metres or time in seconds per product window |
| `product_data.segment_signal` | `null` | Optional subscribed integer segment signal for continuous time-based product windows |
| `streams.process_data_time.enabled`, `interval_s` | `false`; interval required when enabled | Independent equipment history in wall-clock aligned buckets |
| `process_data_time.when`, `hold_after_s` | `null`, `0` | Optional signal expression gating history and duration in seconds to keep logging after it goes false |
| Either stream's `stale_after_ms` | Inherits `process.stale_after_ms` | Stream-specific age limit |

### Freshness

The applicable limit is the signal's explicit `semantic.stale_after_ms`, then
the tracking or stream setting for that consumer, then `process.stale_after_ms`.
Live readings and derived inputs use the signal override or process default.
Omitting a field inherits the applicable default. Explicit `null` disables
expiry by age. Bad quality, source unavailability, and explicit clears still
apply. For example, SCL can use `process.stale_after_ms: 5000` for periodic
measurements, with `semantic: {stale_after_ms: null}` on its change-only lot ID.
The history calculations `first` and `last` hold good observations until
changed or invalidated. Insufficient valid coverage can produce null readings
and a `DATA_GAP` window.

### QuestDB

| Key under `questdb` | Default or requirement | Purpose |
|---|---|---|
| `enabled`, `connection.conf` | `false`, `ws::addr=localhost:9000;auto_flush=off;` | Enable synchronization and supply a native QWP `ws::` or `wss::` connection string |
| `retry_interval_s`, `max_backoff_s` | `30`, `300` | Retry interval and maximum delay after failure |
| `product_summary_table` | Required when QuestDB is enabled | Product summaries |
| `product_data_table`, `process_data_time_table` | Required for their respective enabled streams when using QuestDB | Product windows and wall-clock buckets |
| `product_relation_table` | Required for `transformation` when using QuestDB | Parent-child genealogy |

Table names must be distinct. IPE creates tables for the enabled outputs.

### Local storage and retention

| Key | Default | Purpose |
|---|---|---|
| `storage.sqlite.database`, `storage.sqlite.timeout` | `data/l2.db`, `30` seconds | Path to the local SQLite database and lock wait timeout |
| `local_retention.synced_days` | `7` | Retain completed synchronized records for this many days |
| `local_retention.event_log_days` | `30` | Retain local operational and diagnostic events for this many days |

### Environment variables

YAML is the source of stable, non-secret settings: addresses, ports, TLS/security,
certificate paths, generation flags, timeouts, sampling and SQLite paths. The optional
`.env` file contains credentials and runtime/container settings only. A `.env` file is
not required when credentials are absent.

| Credential variable | Connection setting |
|---|---|
| `MQTT_USERNAME`, `MQTT_PASSWORD` | MQTT authentication |
| `MQTT_KEY_PASSWORD` | Password for a configured encrypted TLS key |
| `OPCUA_USERNAME`, `OPCUA_PASSWORD` | OPC UA authentication |
| `OPCUA_PRIVATE_KEY_PASSWORD` | Password for an externally managed encrypted key; disable automatic generation in YAML |
| `QUESTDB_CONF` | Native QWP string including credentials; use only when authentication is required |

`LOG_LEVEL`, `API_HOST` (where supported), `APP_IMAGE` and the build shell's `PLATFORM`
are deployment controls. All industrial-connect connection fields can still be explicitly
overridden by their environment names for a deployment, but the `.env.example` does not
repeat the YAML catalog. An old override takes precedence until removed.

Connection overrides use the connector prefix and uppercase field name, for
example `MQTT_HOST`, `OPCUA_ENDPOINT`, or `SQLITE_DATABASE`. Connection values
can also reference an environment variable explicitly. Use `"${NAME}"` to require
it, `"${NAME:-value}"` to supply a fallback, or `"${NAME:-}"` for an optional
field. The `MQTT_ENABLED`, `OPCUA_ENABLED`, and `QUESTDB_ENABLED` overrides
control the corresponding sections. `OPCUA_PUBLISHING_INTERVAL_MS`,
`OPCUA_SAMPLING_INTERVAL_MS`, and `OPCUA_QUEUE_SIZE` override acquisition settings.

Boolean values accept `1/0`, `true/false`, `yes/no`, or `on/off` (case-insensitive).
`load_env()` reads `.env` beside the running entry-point script by default and preserves
variables already present in the process environment. QuestDB table names are YAML-only
process configuration.

## Stream output syntax

```yaml
mappings:
  - source: opcua
    node_id: ns=2;s=Temperature
    name: temperature
    type: float
    subscribe: true
    sampling_interval_ms: 100
    outputs:
      product_data:
        - {name: temperature_first, calculation: first}
        - {name: temperature_avg, calculation: weighted_mean}
        - {name: temperature_last, calculation: last}
      process_data_time:
        - {name: temperature_min, calculation: min}
        - {name: temperature_max, calculation: max}
```

See [Mappings](#mappings) for names, calculations, and type inference, and
[Freshness](#freshness) for how IPE handles missing or stale coverage.

## Cycle: batch/furnace

Batch normally uses product-relative time windows and may assign the same windows to
multiple products present in one run.

```yaml
process:
  id: FURNACE_1
  model: cycle
  membership: multiple
  close_run: last_product_exit
lifecycle:
  source: explicit
  product_topics:
    enter_topic: furnace/product/enter
    exit_topic: furnace/product/exit
streams:
  product_data:
    enabled: true
    axis: time
    interval_s: 10
    stale_after_ms: 3000
  process_data_time:
    enabled: true
    interval_s: 5
    stale_after_ms: 3000
mappings:
  - source: mqtt
    topic: furnace/process
    id: Temperature
    name: temperature
    type: float
    required: true
    outputs:
      output_type: double
      product_data:
        - {name: temperature_avg, calculation: weighted_mean}
      process_data_time:
        - {name: temperature_max, calculation: max}
```

Valid cycle stream variants:

- product time + process time;
- product time only;
- summary + process time, with `product_data.enabled: false`;
- summary only, with both streams disabled.

Tracking and spatial configuration are invalid for `cycle`.

`membership` controls concurrency independently from the run boundary. `single` permits
one active product; `multiple` permits a batch. `close_run: last_product_exit` opens the
run with the first product and closes it when membership becomes empty.

| `membership` | `close_run` | Suitable example |
|---|---|---|
| `single` | `last_product_exit` | CNC piece, press stroke |
| `multiple` | `last_product_exit` | furnace charge, autoclave batch |
| `single` | `process_end` | machine cycle with setup/cooldown outside product presence |
| `multiple` | `process_end` | recipe or batch whose authoritative boundary is a PLC cycle signal |

With `close_run: process_end`, `PROCESS_START` must occur before products enter and
`PROCESS_END` closes the run. This permits an empty interval before, between, or after
products in the same cycle. It requires `lifecycle.source: explicit` or `both`; a supplied lifecycle script takes precedence.

## Continuous line

Distance windows require tracking:

```yaml
process: {id: PICKLING_LINE_1, model: continuous}
tracking:
  source: direct
  signal: position
  max_forward_jump_m: 10
  reverse_policy: hold
streams:
  product_data:
    enabled: true
    axis: distance
    interval_m: 1
  process_data_time:
    enabled: true
    interval_s: 5
```

Speed integration is an alternative:

```yaml
tracking:
  source: speed
  speed_signal: speed
  reverse_policy: hold
```

The mapped numeric `speed` signal must declare a supported linear unit, for example
`unit: m/min`.

A continuous process can instead use time-based product data and no tracking:

```yaml
streams:
  product_data: {enabled: true, axis: time, interval_s: 2}
  process_data_time: {enabled: false}
```

Valid continuous variants include distance or time product data, product data plus
process time, either stream alone, and summary-only operation. Tracking may still support
lifecycle/diagnostics when product data is disabled, but spatial output requires an enabled
distance stream.

### Spatial transport

```yaml
spatial:
  origin: entry
  line_length_m: 25
  stations:
    rinse: {offset_m: 8}
    dryer: {offset_m: 20}

mappings:
  - source: mqtt
    topic: line/process
    id: DryerTemperature
    name: dryer_temperature
    type: float
    station: dryer
    outputs:
      output_type: double
      product_data:
        - {name: dryer_temperature_avg, calculation: weighted_mean}
```

`station` resolves to its offset. `spatial_offset_m` can override it. Values are shifted
onto the material coordinate before aggregation. After `PRODUCT_EXIT`, spatial draining
can keep downstream attribution active until the material reaches `line_length_m`.

### Rolling passes

Execution starts may use a derived `PROCESS_START` lifecycle rule with a
`product_id.signal` identity binding instead of starting on identity changes.
Set `only_when_idle: true` on that rule to avoid restarting an active execution
when metal detection repeats across reversing passes. Segment reset coordination
accepts either this start rule or `product_id.on_change: PROCESS_START`.
An edger is equipment used within the PLC rolling pass; it needs no synthetic
pass number or special first-pass gate.

Rolling is the same continuous model with segment policy:

```yaml
process: {id: REVERSING_MILL_1, model: continuous}
mappings:
  - {source: mqtt, topic: mill/process, id: Speed, name: speed, type: float, unit: m/min}
tracking:
  source: speed
  speed_signal: speed
  reset_scope: segment
  segment_signal: pass_number
  segment_start: segment_change
  reverse_policy: hold
spatial:
  origin: stand
  line_length_m: 8
  stations:
    pyrometer: {offset_m: 4.5}
```

Direct position counters may also use configured reset detection. Segment numbers are
preserved in `product_data`; there is no rolling-specific processor.

## Cycle: CNC/discrete machining

The default is one summary row per cycle/piece and no product windows:

```yaml
process:
  id: CNC_7
  model: cycle
  membership: single
  close_run: last_product_exit
lifecycle:
  source: explicit
  product_topics:
    enter_topic: cnc/product/enter
    exit_topic: cnc/product/exit
streams:
  product_data: {enabled: false}
  process_data_time: {enabled: true, interval_s: 5}
mappings:
  - source: mqtt
    topic: cnc/process
    id: SpindleLoad
    name: spindle_load
    type: float
    outputs:
      output_type: double
      process_data_time:
        - {name: spindle_load_max, calculation: max}
```

To retain cycle curves, enable time product data:

```yaml
streams:
  product_data: {enabled: true, axis: time, interval_s: 0.5}
```

Here `membership: single` enforces one active workpiece. A multi-fixture machining cycle
can instead use `multiple`; use `close_run: process_end` when the machine's cycle signal,
rather than the final part exit, is authoritative. Distance data, tracking, spatial
stations and genealogy are invalid.

## Transformation / cutting line

The run boundary is independent of product membership. `PROCESS_START` opens the run;
`PRODUCT_ENTER`/`PRODUCT_EXIT` manage materials; only `PROCESS_END` closes it.

```yaml
process: {id: CUTTING_LINE_1, model: transformation}
lifecycle:
  source: explicit
  product_topics:
    enter_topic: cutting/product/enter
    exit_topic: cutting/product/exit
    abort_topic: cutting/product/abort
    id: ProductId
    parent_ids: ParentProductIds
streams:
  product_data: {enabled: false}
  process_data_time: {enabled: true, interval_s: 5}
```

An input coil first enters the active run. A child later enters with:

```json
{"ProductId":"SHEET-001","ParentProductIds":["COIL-123"],"Timestamp":1710000000000}
```

Multiple parents and children are supported. Every parent must already exist in the same
active run. Parent IDs must be unique; self-links and duplicate relation rows are rejected.

Valid transformation variants are summary-only, summary + process time, optional time
product data, or both streams. Distance tracking/spatial output is not supported.

## Lifecycle sources

`lifecycle.source` is `script`, `explicit`, `derived`, or `both` where the model allows it.
Script mode requires `ProcessEngine(..., lifecycle_policy=policy)` and replaces
configured automatic lifecycle mechanisms. See [the script interface and model limits](LIFECYCLE.md).
Transformation and `cycle` with `close_run: process_end` require `script`, `explicit` or `both`
because their run boundary must be observable.

There are two different event scopes:

- `PROCESS_START`, `PROCESS_END`, and `PROCESS_ABORT` control a run boundary;
- `PRODUCT_ENTER`, `PRODUCT_UPDATE`, `PRODUCT_EXIT`, and `PRODUCT_ABORT` control product
  membership and context.

For ordinary product-driven `continuous` processing, `PROCESS_START` creates a run and
its initial product. For `cycle` with `close_run: process_end` and for `transformation`,
`PROCESS_START` can create an empty run; products then enter and exit independently.

### Lifecycle mechanisms

| Mechanism | Configuration | Events produced |
|---|---|---|
| REST | `/runs/start`, `/runs/current/end`, product endpoints | explicit process or product event |
| mapped boolean edge | mapping `true_event` / `false_event` | process event |
| product-ID tag | `lifecycle.product_id` | configured process event |
| MQTT product topics | `lifecycle.product_topics` | product membership event |
| derived rule | `lifecycle.rules` | process or line event |

`source: explicit` enables mapping/product-ID driven lifecycle and product topics;
`source: derived` enables rules; `source: both` enables both. Direct REST operator calls
remain available. Product events require a product ID and are therefore not emitted by
anonymous boolean edges or derived rules.

### Product-ID tag: start on change

This is the normal sequential case:

```yaml
lifecycle:
  source: explicit
  product_id:
    signal: lot
    on_change: PROCESS_START
    on_clear: PROCESS_END
```

The `lot` mapping must be a continuously received MQTT or subscribed OPC UA `string`.
Transitions behave as follows:

| Old value | New value | Result |
|---|---|---|
| empty | `A` | start product/run `A` |
| `A` | `B` | complete `A`, then start `B` |
| `A` | empty | end `A` |
| `A` | `A` | no lifecycle change |

`on_clear` may be `PROCESS_END` or `PROCESS_ABORT`. `on_change` may be
`PROCESS_START`, `PROCESS_END`, `PROCESS_ABORT`, or omitted.

### Product ID ends; direct distance reset starts

Use this when a PLC has a per-product position counter and the ID and counter reset may
arrive in either order:

```yaml
lifecycle:
  source: explicit
  product_id:
    signal: lot
    on_change: PROCESS_END
    on_clear: PROCESS_END

tracking:
  source: direct
  signal: position
  reset_ratio: 0.1
  reset_scope: product
  max_forward_jump_m: 2.0
```

A reset is detected when the previous raw position is positive and the new non-negative
position is at most `previous_position * reset_ratio`. For example, `50.0 -> 2.0` is a
reset with `reset_ratio: 0.1`; `50.0 -> 48.0` is normal reverse motion and follows
`reverse_policy`.

The coordination is deterministic:

1. If ID `B` arrives before the reset, run `A` ends and `B` remains pending. The reset
   starts `B` at the reset timestamp.
2. If the reset arrives before ID `B`, run `A` ends at reset. The next ID starts `B` with
   a rebased zero distance axis.
3. The first trustworthy direct-position reading establishes the initial baseline, so
   the first valid ID can start normally.

This combination requires `lifecycle.source: explicit` or `both`, direct tracking,
`reset_scope: product`, and `product_id.on_change: PROCESS_END`. The packaged
`continuous_line.yaml` and simulator demonstrate it end to end.

If the reset must start collecting before the new ID is known, enable late binding:

```yaml
lifecycle:
  source: explicit
  product_id:
    signal: lot
    on_change: PROCESS_END
    on_clear: PROCESS_END
    late_binding:
      enabled: true
      start_on_position_reset: true
      placeholder_prefix: UNASSIGNED
      timeout_s: 300
      block_remote_sync: true
```

The reset starts a provisional product such as `UNASSIGNED-1710000000000`. The later ID
atomically rewrites its local product, windows and event references. Remote sync remains
blocked until binding succeeds.

### Boolean process edge

A PLC cycle/run boolean can directly emit process boundaries:

```yaml
- source: mqtt
  topic: machine/process
  id: CycleActive
  name: cycle_active
  type: bool
  true_event: PROCESS_START
  false_event: PROCESS_END
```

The mapping must be boolean. The event fires on an actual edge (and is also used for
restart reconciliation), not on every repeated scan.

### Explicit product topics

Use product topics for furnace batches, multiple pieces in a cycle, and transformation
genealogy:

```yaml
lifecycle:
  source: explicit
  product_topics:
    enter_topic: process/product/enter
    exit_topic: process/product/exit
    abort_topic: process/product/abort
    id: ProductId
    parent_ids: ParentProductIds
```

Example flat MQTT payloads:

```json
{"Timestamp":1710000000000,"ProductId":"COIL-123"}
{"Timestamp":1710000001000,"ProductId":"SHEET-001","ParentProductIds":["COIL-123"]}
```

`ParentProductIds` is meaningful only for `transformation`. For other models it is
rejected.

### REST lifecycle

```bash
curl -X POST http://127.0.0.1:8000/api/v1/runs/start \
  -H "Content-Type: application/json" -d '{"timestamp_ms":1710000000000}'

curl -X POST http://127.0.0.1:8000/api/v1/products/COIL-123/enter \
  -H "Content-Type: application/json" -d '{"context":{"grade":"S355"}}'

curl -X POST http://127.0.0.1:8000/api/v1/products/COIL-123/exit \
  -H "Content-Type: application/json" -d '{}'

curl -X POST http://127.0.0.1:8000/api/v1/runs/current/end \
  -H "Content-Type: application/json" -d '{}'
```

For `transformation`, enter a child with
`{"parent_product_ids":["COIL-123"],"context":{}}`.

### Derived lifecycle rules

```yaml
lifecycle:
  source: derived
  rules:
    - {when: "cycle_active and pressure_bar > 5", event: PROCESS_START, debounce_ms: 500}
    - {when: "not cycle_active", event: PROCESS_END, debounce_ms: 500}
```

Rules are evaluated against normalized signal names. Use `source: both` when PLC edges or
product-ID transitions and derived fallback rules must coexist.

## Python-derived outputs

Python-derived signals use exactly the same two-stream output model:

```python
signals.register(
    "rolling_power",
    value_type="float",
    station="stand",
    outputs={
        "output_type": "double",
        "product_data": [
            {"name": "power_avg", "calculation": "weighted_mean"}
        ],
        "process_data_time": [
            {"name": "power_avg", "calculation": "weighted_mean"},
            {"name": "power_max", "calculation": "max"},
        ],
    },
)
```

Output collisions are checked after YAML mappings and Python registries are composed. A
stream may be populated entirely by Python-derived outputs.

## Time semantics and restart

Product-time buckets begin/end with product lifecycle and may be partial. Process-time
buckets are absolute wall-clock buckets and do not contain `run_id` or `product_id`.

On service restart:

- closed buckets remain immutable and idempotently syncable;
- downtime buckets are not generated;
- an in-progress bucket is restored only when restart occurs in that same Unix bucket;
- unknown coverage caused by restart produces `DATA_GAP`;
- beginning in a later bucket starts at that current bucket and marks partial coverage as
  `DATA_GAP` when it closes.

## Persistence, sync and retention

SQLite checkpoints product processing and process-time aggregation independently.
Completed product runs and pending process-time buckets have separate sync queues. The
QuestDB worker applies retry and exponential backoff. Product relations sync with their
completed run; process-time data syncs as soon as a bucket is closed.

Retention removes old, successfully synchronized product windows/summaries/relations and
old synchronized process-time rows. Active, pending or failed state is preserved.

## API filtering and correlation

`GET /api/v1/process-data/time` requires `from_ts` and `to_ts`, rejects an inverted range,
and caps `limit` at 10,000. It does not perform an implicit product join.

Conceptual overlap query:

```sql
SELECT t.*, p.product_id, p.run_id
FROM process_data_time t
JOIN product_summary p
  ON p.process_id = t.process_id
 AND p.start_ts < t.ts_end
 AND COALESCE(p.end_ts, 9223372036854775807) > t.ts_start;
```

This finds temporal overlap, not precise spatial attribution. Use `product_data` for the
latter.

## Demo configurations

The packaged YAML and runnable generators are:

| Model | YAML | Python module |
|---|---|---|
| cycle (multiple/batch) | `furnace.yaml` | `simulators.furnace` |
| continuous | `continuous_line.yaml` | `simulators.continuous_line` |
| continuous rolling | `rolling_mill.yaml` | `simulators.rolling_mill` |
| cycle (single/CNC) | `discrete_cnc.yaml` | `simulators.discrete_cnc` |
| transformation | `cutting_line.yaml` | `simulators.transformation_cutting_line` |

Start any packaged engine configuration with:

```bash
python -m industrial_process_engine.simulators.run_engine continuous-line
```

Then run the matching publisher from the table in another terminal. Replace
`continuous-line` with `rolling-mill`, `furnace`, `cnc`, or `cutting-line`. The complete
copy/paste command list is packaged in
[`industrial_process_engine/simulators/README.md`](industrial_process_engine/simulators/README.md).
# Process data contract

The semantic catalog, operational snapshot, locations, conditions, event cursor,
and optional recipe targets are documented in [PROCESS_CONTRACT.md](PROCESS_CONTRACT.md).
This contract supplements the diagnostic and lifecycle APIs described below.
