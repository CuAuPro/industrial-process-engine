# Process data contract

IPE supplies local process meaning. Consumers can combine these records with
other telemetry, MES, maintenance and historian sources. Collect equipment data
here when local attribution, calculation or aggregation is useful.

## Read interfaces

Start an engine and use:

```text
GET /api/v1/catalog
GET /api/v1/overview
GET /api/v1/snapshot
GET /api/v1/events?after=<cursor>&limit=100
```

Process metadata and view settings live under the existing `process` section:
product kind, live context, recipe/step bindings, progress and conditions. The
catalog display label comes from `service.title`; there is no separate label
override. Per-product context remains declared once in `ProductFieldRegistry`.

The catalog contains stable source/process IDs, local locations, measurement
definitions, units when verified, representations, attribution and historian
bindings. It contains no PLC addresses, credentials or asset inventory.
`contract_version` describes the response schema; `catalog_revision` fingerprints
the semantic configuration. Make `process.source_id` unique across instances.
The catalog is assembled automatically from existing mappings, outputs, registered
derived signals and product fields. No second measurement inventory is required.

## Factory overview

Use `/api/v1/overview` for a compact live view of one process. It shares the
snapshot's `session_id`, `revision`, `generated_ts`, and `event_cursor`. Poll
`/api/v1/events` with that cursor to catch transitions. The commissioning log
is available at `/api/v1/diagnostics/events`.

The entire `overview:` YAML setting is a map of group names to lists of
existing mapped or derived signal names. Omit it to use the standard response
alone. Here is a small example using signals from SCL:

```yaml
overview:
  readings: [speed]
  brush_loads: [brusher1_bot_load_act, brusher1_top_load_act]
```

`readings` and `brush_loads` become top-level JSON properties. Each selected
signal has a `value`, `unit`, `quality`, and `observed_ts`. Choose any nonblank
group name that does not match a standard field below. Use each signal name at
most once per group. `/api/v1/snapshot` already includes every mapped and derived
signal under `readings`, including the raw PLC `lot` in SCL.

| Standard response fields | What IPE supplies |
|---|---|
| `process` | Identity, label, model, product kind, motion or other process state, and current run and product references |
| `products` | Current and downstream products, including tracked `product_id`, activity, location or position, recipe, [progress and ETA](#recipes-progress-and-eta) where available |
| `material_presence` | Product presence by configured location |
| `runtime`, `conditions` | Service and input health, and active or unknown conditions |
| `contract_version`, `catalog_revision`, `source_id`, `session_id`, `revision`, `generated_ts`, `event_cursor` | Response version, source, timestamp, and event continuity |

For SCL the tracked coil ID is `products[].product_id` and the ETA is
`products[].completion.expected_finish_ts`. The service's `/docs` lists the
standard response schema with nested fields.

## Live snapshot

Snapshots are detached projections published by the single worker after each
operation and at least once per second. `generated_ts` is publication time;
`state_updated_ts` is the latest worker operation. Neither replaces the individual
observation timestamps. Timestamps use UTC Unix milliseconds. Session IDs change
on service start; snapshot revisions are monotonic within a session.

`runtime.service_state` describes the software. The catalog's `process_state`
identifies the signal behind snapshot `process.state` and how it is used. A
configured `process.operational_state` signal supplies the value directly. With
speed tracking, IPE can instead report `MOVING`, `STOPPED` or `REVERSING` from
the tracking speed and its reading quality. Processes without either source
report MISSING state. Product activity describes membership or tracked material.
Diagnostic `/api/v1/status` retains internal information for commissioning.

## Snapshot structure

| Group | Information |
|---|---|
| Envelope | Contract/catalog version, source/session identity, revision, publication/update timestamps and event cursor |
| `runtime` | Service state, input availability, reconciliation, queue loss and historian availability |
| `process` | Process ID, authoritative state/quality, phase/step, active run and current product references |
| `products` | One record per product/run, with activity, identity, product context, progress and ETA |
| `readings` | One value per mapped/derived signal, keyed by normalized name |
| `material_presence` | Physical/tracked presence with product/run references |
| `conditions` | Active/unknown warnings and their affected products/readings |

Runtime availability and physical process state remain separate. The process view
has no automatic RUNNING/STOPPED inference from software health. Consumers use
`/catalog` for definitions, `/snapshot` for a consistent online view, and
`/events` for transitions. `/status` is the commissioning interface.

Live readings are not repeated under another snapshot context or measurement list.
The catalog's `context_signals` selects the line observations relevant to a compact
view. IPE includes the lifecycle identity, configured speed for speed tracking,
and the state source by default. `semantic.category` can override the default
classification. Entry and exit readings describe the associated location.

## Live process context

Expose optional line observations such as entry/exit coil IDs through existing
normalized mappings. These are live process context, not locations or fields
captured on the currently processing product. Consumers decide how to display
these observations (for example next/previous product); IPE does not infer that
ordering from the names.

```yaml
mappings:
  - {source: mqtt, topic: line/tracking, id: EntryCoil, name: entry_coil, type: string, semantic: {category: context}}
  - {source: mqtt, topic: line/tracking, id: ExitCoil, name: exit_coil, type: string, semantic: {category: context}}
process:
  id: LINE_1
  model: continuous
  stale_after_ms: null  # Default: hold values until changed or invalidated.
  clock_skew_tolerance_ms: 600000  # Default ahead-clock tolerance; 0 is strict.
```

Input/derived `semantic.category: context` selects existing signal names; there is no
second mapping or alias. The catalog lists these names under `context_signals`.
The snapshot contains every live signal once in `readings`, keyed by its existing
name, with value, timestamp, unit and quality. An empty
string remains an observed empty string; missing/stale/invalid readings return
null with their quality. Unconfigured keys are absent. These observations never
open or close executions or change product membership. SCL currently has no
authoritative entry/exit signals and therefore leaves these bindings unconfigured.

Diagnostic `/api/v1/status` reuses the same published context readings, including
quality and freshness. Selection comes from input/derived categories; there is
no separate `status.metrics` configuration. Runtime diagnostics such as uptime
and input connection state remain available in status.

## Tracked product presence

For PLC tracking zones with a product-ID signal, bind the existing normalized
strings directly. These locations have no inferred physical distance and work
with time-based product data too:

```yaml
process:
  id: ROUGHING_1
  model: continuous
  product_kind: plate
  stations:
    CAV4: {piece_id: cav4_piece_id}
    AV5: {piece_id: av5_piece_id}
    AV10: {piece_id: av10_piece_id}
```

Each binding requires a continuously observed string mapping. A good empty or
zero ID means known empty; missing, bad or stale input means unknown. The same
plate may occupy several zones. Matching active identities reference their run;
otherwise the product is online presence with unavailable execution progress.
Presence does not start or end an execution. Tracking mappings need no historian
outputs, and captured online product fields can use `summary=False`.

### Station sensor observations without material coordinates

Every PieceID-bound location also appears in snapshot `station_observations`.
Group its sensors independently of spatial transport:

```yaml
process:
  id: ROUGHING_1
  model: continuous
  stations:
    AV6:
      piece_id: av6_piece_id
      measurements: [pyrometer_av6_5, pyrometer_av6_6]
      # coverage_when: verified_sensor_coverage == True
```

These stations need no offset and do not enable spatial aggregation. Measurements
must reference existing normalized signals, belong to one station, and coverage
expressions must reference known signals. Sensor location comes from this grouping;
each station's piece_id binding supplies its zone occupancy in the same definition.

`tracked_product_id` is the zone's candidate plate. `product_id` is populated only
with good identity and good, true `coverage_when` evidence. Coverage is `UNVERIFIED`
when no expression is configured, `UNKNOWN` for unavailable evidence, `CLEAR` for
false evidence and `CONFIRMED` for true evidence. Attribution is respectively
`zone_association`, `none`, or `direct_product` depending on available identity and
coverage. Neither zone association nor confirmed plate identity claims a material
metre coordinate. An active matching execution supplies `run_id`; observations do
not invent or start executions for waiting/downstream plates.

Station readings include source observation time, value, unit and quality. Samples
older than the current identity observation are unavailable rather than relabelled.
Snapshots apply ordinary freshness and source availability. The existing SQLite
operational event feed records `STATION_OCCUPANCY_CHANGED`.
Occupancy events contain available station readings at the transition, including
timestamps and quality; readings older than the identity observation remain
unavailable. Individual sensor updates do not create operational events.
Measurements remain available through snapshots and configured historian streams.
Station transitions preserve candidate and confirmed identity separately.

Station events use the existing event cursor and retention policy; consumers must
archive them before retention expires for long-term analysis. They are not sent
to QuestDB feature tables. Restored IDs/sensors require live observations; current
state cannot reconstruct past occupancy across outages or out-of-order identity
boundaries. Atomic source batches give the strongest association evidence.

Currently processing products are referenced by `process.current_product_ids`.
All tracked products are exposed once under root `products`, identified by the
combination of `run_id` and `product_id`. Each has activity, identity quality,
position/slot when known, captured/calculated context, recipe, step, progress and
completion estimate. Empty active runs remain represented by `process.active_run_id`
and `process.started_ts`, without inventing a product.

The runtime also projects tracked process material under `material_presence`, including
multiple furnace slabs and coils still occupying downstream stations. The
implicit `process` entry represents material tracked by IPE; there is no
entry/process/exit role configuration. Presence lists product/run references only;
product facts are not repeated at every station. Explicit observations of otherwise
untracked products add PRESENT records to the root product list with unavailable
progress/ETA. These observations do not change lifecycle membership.

Physical stations continue to use the existing layout:

```yaml
spatial:
  origin: process_entry
  line_length_m: 25.0
  stations:
    brush: {offset_m: 6.0}
```

`spatial.stations` remains the single source of physical offsets for aggregation
and presence. Its stations automatically appear in the catalog. The public
snapshot does not use internal `DRAINING` as a user-facing location.

`KNOWN` with an empty product list means observed empty. `UNKNOWN` means the
location has not been observed or its evidence is no longer reliable. `ESTIMATED`
means tracking provides estimated presence. Long material can occupy several
stations simultaneously. Station occupancy uses existing transport and material
extent, not a new material tracker. While material still enters the origin, its
known occupied span extends from the origin to its head. Restored/partial tracking
is not a reconstruction of positions from before service startup.

An application can send
a complete location observation through the worker:

```python
from industrial_process_engine import PresenceUpdate, PresentProduct

engine.observe_presence(PresenceUpdate(
    location_id="brush", timestamp_ms=timestamp_ms,
    products=[PresentProduct(product_id="COIL-12", identity_kind="coil")],
    stale_after_ms=5000,
))
```

Send an empty list for observed empty. Unknown location IDs are rejected. Older
updates are ignored. Explicit observations take precedence over derived presence
at that location and require re-observation after restart. Without re-observation,
last-known products remain visible with unavailable quality.

For batch/pusher products, configure `location_field` and `slot_field` using
declared product input fields. Product enter/update context can carry these
fields. MQTT `product_topics.update_topic` accepts `PRODUCT_UPDATE` and all
product lifecycle topics accept an optional top-level `context` object.

## Measurements and freshness

Lifecycle rules can require `previous_when` as well as `when`, using the
good-quality state immediately before and after an accepted input batch. For
example, `when: pass_number == 1`, `previous_when: pass_number > 1`,
`event: PROCESS_END`, `only_when_active: true` completes a run on pass return,
not on a constant or initial pass 1. Transition rules do not support debounce.
Lifecycle rules are processed before opening the next pass segment.
For non-spatial segmented runs, completion or rollover saves the final partial
window atomically with completion, then ends the still-active segment and emits
SEGMENT_END/after_segment_end. Empty active segments also end; segments already
paused do not emit duplicate end events. Spatial draining keeps its own lifecycle.
`only_when_product_changed: true` restricts a rule to a valid bound ID differing
from the active products. Combined with `only_when_active: true` and a pass-1
condition on PROCESS_START, it uses the existing complete-and-start rollover.
Completion rules evaluated for the old run cannot close its replacement in the
same input batch. A new run takes its initial segment from the live pass signal,
not a pending segment transition belonging to the old run.

The operational feed records `STEP_CHANGED` when an active product first has a
valid configured step or its step changes. Details contain `step` and `previous`;
top-level product/run IDs identify the execution. Unavailable step readings do not
create transitions. These milestones let consumers catch short passes without
polling every sample. Process completion remains a separate lifecycle event.

Non-finite numeric readings and observations beyond the configured ahead-clock
tolerance are invalid in live/derived views. `process.clock_skew_tolerance_ms`
defaults to 600000 (10 minutes); 0 enforces strict clock checks. Original source
timestamps remain intact. Aggregation never applies
a measurement to time/material before its observation; incomplete coverage is
stored as null with data-gap quality.
OPC UA good-quality null Strings are equivalent to empty strings and clear mapped
identities. Bad-quality strings and null numeric values remain invalid; they do not
claim an empty station. This normalization is specific to the OPC UA adapter.

Mapped and derived signals receive default IDs from their normalized names;
product fields default to `product.<name>`. Units, types, calculations and history
bindings are generated from the existing declarations. Captured product fields
automatically retain their values without age expiry. Station-bound signals
default to equipment category and the station location; other signals default to
process category. These defaults are descriptive, not an inference of asset health.
Asset identities, equipment taxonomies, business meaning and display names belong
in the consuming system's asset database. Measurement IDs always use existing
normalized names (or `product.<field>`); aliases and meaning overrides are not
configured here. Optional local metadata is only needed when defaults do not fit:

```yaml
- source: mqtt
  topic: line/process
  id: MotorCurrent
  name: motor_current
  type: float
  unit: A
  station: brush
  semantic: {stale_after_ms: 2000}  # Optional local freshness override.
```

Categories are process, product, equipment, context and consumption. Attribution
is separately process, direct_product, shared, spatial or allocated. A consumer
can map `source_id` plus measurement ID to its own asset identities.
Derived registration and product-field registration also accept optional
`semantic={...}` metadata; do not repeat their definitions in YAML.

Latest values are separate from historian aggregates. Each history binding
specifies table, column, calculation, axis, interval and attribution. A five-second
maximum is not a latest reading. Shared batch windows do not prove an individual
piece was measured. Product context, keyed by registered field name, appears on
root `products` alongside per-product step/recipe/progress/ETA. Its definitions
use `product.<name>` IDs in the catalog, so values from different products remain
separate from process-wide live readings.

Quality is GOOD, MISSING, INVALID, STALE, UNAVAILABLE or ESTIMATED. Live invalid,
stale or unavailable readings return null plus their observation timestamp.
Captured product inputs retain their capture timestamps and normally do not
expire. Inputs default to holding their last value until a value/status
change or disconnect; silence on a change-only subscription does not imply stale
data. The same retention applies to live/derived inputs, time/distance aggregates
and tracking. Explicit finite timeouts require a heartbeat and override this retention.
Age limits default to `process.stale_after_ms` (null). Stream/tracking timeouts
also inherit this value unless explicitly configured. An optional input/derived
`semantic.stale_after_ms` overrides the default; null disables age expiry. Source
connectivity and recovery still affect validity. Derived calculations automatically
reject invalid, stale or excessively future-dated dependencies they access. Captured product
fields do not become live process context merely because their category is context.

## Recipes, progress and ETA

Targets are optional application-owned inputs. They can come from normalized
signals, product context supplied by an application/MES adapter, or operator
product updates. IPE does not need a MES integration or recipe database to use them.

Declare targets without changing the existing historian schema:

```python
product_fields.input("recipe_id", output_type="symbol", capture="start", summary=False)
product_fields.input("expected_length_m", output_type="double", capture="start", summary=False)
```

Then bind the contract:

```yaml
process:
  id: LINE_1
  model: continuous
  product_kind: coil
  recipe_id: {kind: field, name: recipe_id}
  progress:
    basis: distance
    scope: execution
    unit: m
    target: {kind: field, name: expected_length_m}
    rate: {name: speed}
    rate_unit: m/min
```

Bindings use `kind: signal` (default) or `kind: field`. Distance defaults to tracked
position; time defaults to elapsed wall-clock seconds; count requires an explicit
completed binding. Supply `completed` for a process-specific calculation, actual
active duration, quantity or pass completion. Use either a target binding or a
positive `target_value`. A time target can be `expected_duration_s`; count targets
can be expected passes or quantity. Rate units are m/s, m/min, count/s or count/min.
Time estimates assume one elapsed second per second; use `running_when` to gate
them on a fresh authoritative running signal. Wall-clock duration is not active
processing duration through stops: use an explicit active-duration calculation
when that distinction matters.

Estimates use remaining amount/current rate or remaining recipe duration, and
are marked ESTIMATED. They are unavailable for missing/invalid targets, stale or
zero rates, non-current work, reconciliation or lost tracking. A partial startup
run cannot use reconstructed elapsed/distance as full-operation progress.

Configure overall processing under `process.progress` (`scope: execution`, the
default), and current-step processing separately under `process.step_progress`
with `scope: step`. Snapshot products expose `progress`/`completion` and optional
`step_progress`/`step_completion`. A rolling pass's distance fraction is distinct
from completion of the whole plate's pass schedule.

The rolling example derives overall completed passes as:

```text
(current_pass_number - 1) + current_pass_distance_fraction
overall_fraction = completed_passes / planned_pass_count
```

This assumes one-based consecutive passes and weights all passes equally. It is
an estimated pass-count percentage, not a time-weighted percentage or an overall
ETA. Missing/bad/stale pass inputs invalidate it. Overall ETA needs an explicit
count rate or another authoritative duration model; the example leaves it
unavailable. Current-pass ETA can use remaining pass distance/current speed.
Plant pass numbering, completion evidence and reversal semantics must be verified.

Without a calibrated distance axis, a continuous mill can split time windows by
an integer pass signal:

```yaml
streams:
  product_data:
    axis: time
    interval_s: 1.0
    segment_signal: pass_number
```

This requires enabled time aggregation and a subscribed integer mapping on a
continuous process. The initial pass must be positive; changed pass numbers flush
the current partial window and start a new segment. Reused segment numbers are
rejected within a run. Reversals remain normal samples with no distance tracking.
Product-ID lifecycle transitions ignore reappearance of the same active ID, so a
zone clearing and returning does not restart an execution. Configure final exit
separately; a different ID retains the existing configured rollover behavior.

Targets and estimates are per product; there is no inferred process-wide percentage
or ETA for multi-product work. Completion includes `remaining_s`, `expected_finish_ts`,
calculation time, quality and an unavailable reason. Pass-based
examples use `step_progress` with `scope: step`. Configure a step binding plus `step_id`
and `step_label`; its value becomes the step occurrence, such as pass 3.

## Conditions and event catch-up

Process-time collection can use `streams.process_data_time.when` independently
of process alarm/condition definitions. Optional `hold_after_s` keeps collection
active after that expression becomes false or its evidence becomes unavailable.
It requires `when` and defaults to zero. The deadline is checkpointed, so restart
preserves the remaining wall-clock tail without backfilling the outage:

```yaml
streams:
  process_data_time:
    enabled: true
    interval_s: 1
    when: "av5_piece_id != '' and av5_piece_id != '0'"
    hold_after_s: 60
```

Only fresh good-quality signals enable the expression. A fully inactive bucket
is omitted. Within the tail, normal measurement freshness and quality rules still
apply; extending logging does not extend validity of sensor readings.

Configured conditions use normalized signal names and safe comparison/boolean
expressions. `clear_when` supplies hysteresis; `debounce_ms` delays activation.

```yaml
process:
  id: LINE_1
  model: continuous
  conditions:
    - code: process.temperature_high
      label: Temperature exceeds the approved limit
      category: process
      severity: warning
      when: temperature > 950
      clear_when: temperature < 930
      debounce_ms: 1000
      measurement_ids: [temperature]
```

Use real approved limits in production. Shipped `demo.*` conditions are illustrative.
The snapshot contains ACTIVE and UNKNOWN conditions. Missing, invalid or stale
dependencies make evaluation UNKNOWN, never silently CLEARED. Conditions refer
to local locations/measurements and relevant execution context. Built-in
`runtime.*` conditions cover availability,
reconciliation, tracking, processing errors, historian availability and input loss.
Input drop counters are session counters; a loss warning remains active for that
session. Historical events remain after restart.

Take a snapshot and retain its `event_cursor`; poll events after that cursor.
Process every page and persist `next_cursor`, continuing while `has_more` is true.
Ordering is insertion sequence, including equal or out-of-order source timestamps.
Condition transitions and condition state are one SQLite transaction. Lifecycle
events provide notifications; they are not a full event-sourced processor history.

No `after` retrieves the retained event backlog. A malformed cursor returns 422.
A reset, future cursor or retention gap returns 409 with `CURSOR_GAP`; refresh the
snapshot and resume from its cursor. Storage identity persists across service
restart and changes on local reset. Operational events use `event_log_days`.
Active conditions and explicit presence are persisted separately from event retention.

## Deployment and testing

SQLite stores operational metadata, presence, conditions and events. External
consumers should use a read-only gateway allowing snapshot, catalog, event and
history GET endpoints while blocking lifecycle, control and admin routes.

Run packaged demos as described in README and inspect `/api/v1/catalog` and
`/api/v1/snapshot`. For a broker-free lifecycle replay, run
`python -m industrial_process_engine.simulators.lot_change`.

Run `python -m pytest`. Acceptance includes multiple products,
unknown buffers, station overlap, recipe estimates, stale inputs, conditions,
detached snapshots, recovery and event catch-up after retention/reset.
