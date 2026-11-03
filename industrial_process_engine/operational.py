"""Single-writer projection of local process meaning onto the public contract."""
from __future__ import annotations

import hashlib
import json
import math
import threading
import uuid
from typing import TYPE_CHECKING, Any

from industrial_process_engine.processing.lifecycle_rules import SafeCondition
from industrial_process_engine.processing.product_fields import ProductInputField, ProductCalculatedField
from industrial_process_engine.semantic import (
    CompletionEstimate, HistoryBinding, LocationConfig, LocationDefinition, LocationPresence,
    MeasurementDefinition, MeasurementMetadata, MeasurementValue, OperationalCondition,
    PresentProduct, PresenceUpdate, ProcessCatalog, ProcessSnapshot, ProductView, ProductReference,
    MaterialPresence, ProcessView, ReadingValue,
    ProgressValue, RuntimeAvailability, StepView, ValueBinding, StationObservation,
)

if TYPE_CHECKING:
    from industrial_process_engine.engine import ProcessEngine


class OperationalRuntime:
    def __init__(self, engine: ProcessEngine):
        self.engine = engine
        self.processor = engine.processor
        self.config = engine.config.process
        self.locations = {"process": LocationConfig(kind="process")}
        if engine.config.spatial:
            self.locations.update({name: LocationConfig(kind="station", offset_m=station.offset_m)
                                   for name, station in engine.config.spatial.stations.items()})
        for location_id, station in self.config.stations.items():
            if location_id in self.locations:
                raise ValueError(f"station location already defined: {location_id}")
            signal = engine.config.mapping_by_name.get(station.piece_id)
            if signal is None or signal.type != "string":
                raise ValueError(f"station requires a mapped string signal: {station.piece_id}")
            self.locations[location_id] = LocationConfig(kind="station", label=station.name)
        self.session_id = uuid.uuid4().hex
        self.revision = 0
        self._lock = threading.Lock()
        self._snapshot: ProcessSnapshot | None = None
        self._observations: dict[str, dict[str, Any]] = {}
        self._restored_locations: set[str] = set()
        self._conditions: dict[str, OperationalCondition] = {}
        self._start_modes: dict[tuple[str, str], str] = {}
        self._unresolved_runs: set[str] = set()
        self._candidate_since: dict[str, int] = {}
        self._metadata: dict[str, MeasurementMetadata] = {}
        self._field_metadata: dict[str, MeasurementMetadata] = {}
        self._station_occupancy: dict[str, tuple] = {}
        self._steps: dict[tuple[str, str], StepView] = {}
        self._coverage = {name: SafeCondition(station.coverage_when)
                          for name, station in self.config.stations.items() if station.coverage_when}
        self._expressions = {
            c.code: (SafeCondition(c.when), SafeCondition(c.clear_when) if c.clear_when else None)
            for c in self.config.conditions
        }
        self._running = SafeCondition(self.config.progress.running_when) if self.config.progress and self.config.progress.running_when else None
        self._step_running = SafeCondition(self.config.step_progress.running_when) if self.config.step_progress and self.config.step_progress.running_when else None
        self.catalog = self._catalog()
        self._validate()

    def _catalog(self) -> ProcessCatalog:
        config = self.engine.config
        definitions = []
        signals = {**config.mapping_by_name, **self.processor.derived_signals.derived_signals}
        default_timeout = config.process.stale_after_ms
        for name, signal in signals.items():
            station = getattr(signal, "station", None)
            lifecycle_id = config.lifecycle.product_id
            meta = MeasurementMetadata(
                stale_after_ms=config.signal_stale_overrides.get(name, default_timeout),
                category="equipment" if station else "context" if lifecycle_id and name == lifecycle_id.signal else "process",
                location_id=station if station in self.locations else None,
            )
            if signal.semantic:
                meta = meta.model_copy(update=signal.semantic.model_dump(exclude_unset=True))
            for station_id, station_config in self.config.stations.items():
                if name in station_config.measurements:
                    meta = meta.model_copy(update={"location_id": station_id})
            mapping_unit = getattr(signal, "unit", None)
            if meta.unit is None and mapping_unit is not None:
                meta = meta.model_copy(update={"unit": str(mapping_unit)})
            self._metadata[name] = meta
            history = []
            for stream, outputs in (("product_data", signal.outputs.product_data), ("process_data_time", signal.outputs.process_data_time)):
                if stream == "product_data" and not config.aggregation.enabled or stream == "process_data_time" and not config.streams.process_data_time.enabled:
                    continue
                for output in outputs:
                    product_stream = stream == "product_data"
                    axis = config.aggregation.axis if product_stream else "time"
                    spatial = product_stream and config.spatial is not None
                    history.append(HistoryBinding(
                        stream=stream, table=getattr(config.questdb, stream + "_table"),
                        column=output.name or name, calculation=output.calculation, axis=axis,
                        interval=config.aggregation.interval if product_stream else config.streams.process_data_time.interval_s,
                        attribution=("spatial" if spatial else "shared") if product_stream else "process",
                    ))
            definitions.append(MeasurementDefinition(
                id=name, label=name.replace("_", " "),
                category=meta.category, value_type=getattr(signal, "type", getattr(signal, "value_type", "float")),
                unit=meta.unit, location_id=meta.location_id, attribution=meta.attribution,
                representation="calculated" if name in self.processor.derived_signals.derived_signals else "latest",
                stale_after_ms=meta.stale_after_ms, history=history,
            ))
        for name, field in self.processor.product_fields.fields.items():
            captured = isinstance(field, ProductInputField) and field.capture == "start"
            meta = MeasurementMetadata(
                category="context", attribution="direct_product", stale_after_ms=None if captured else default_timeout,
            )
            if field.semantic:
                meta = meta.model_copy(update=field.semantic.model_dump(exclude_unset=True))
            source = config.mapping_by_name.get(field.from_signal) if isinstance(field, ProductInputField) else None
            if meta.unit is None and source and source.unit:
                meta = meta.model_copy(update={"unit": str(source.unit)})
            self._field_metadata[name] = meta
            target = field.summary if hasattr(field, "summary") else True
            history = [HistoryBinding(
                stream="product_summary", table=config.questdb.product_summary_table,
                column=target if isinstance(target, str) else name, calculation="summary", attribution=meta.attribution,
            )] if target else []
            definitions.append(MeasurementDefinition(
                id="product." + name, label=name.replace("_", " "),
                category=meta.category, value_type=field.output_type, unit=meta.unit,
                location_id=meta.location_id, attribution=meta.attribution,
                representation="captured" if captured else "latest" if isinstance(field, ProductInputField) else "calculated" if isinstance(field, ProductCalculatedField) else "managed",
                stale_after_ms=meta.stale_after_ms, history=history,
            ))
        body = dict(
            source_id=self.config.source_id or config.process_id, process_id=config.process_id,
            label=config.service.title, product_kind=self.config.product_kind,
            locations=[LocationDefinition(id=name, label=location.label or name.replace("_", " ").title(), kind=location.kind, offset_m=location.offset_m)
                       for name, location in self.locations.items()],
            measurements=definitions,
            context_signals=[name for name, meta in self._metadata.items() if meta.category == "context"],
            capabilities=["presence", "measurements", "conditions", "events", "history"]
                         + (["station_observations"] if self.config.stations else [])
                         + (["step"] if self.config.step else []) + (["progress", "completion_estimate"] if self.config.progress else [])
                         + (["step_progress", "step_completion"] if self.config.step_progress else []),
        )
        serializable = {**body, "locations": [v.model_dump() for v in body["locations"]],
                        "measurements": [v.model_dump() for v in definitions], "bindings": self.config.model_dump()}
        revision = hashlib.sha256(json.dumps(serializable, sort_keys=True).encode()).hexdigest()[:16]
        return ProcessCatalog(catalog_revision=revision, **body)

    def _validate(self):
        signals, fields = set(self._metadata), set(self._field_metadata)
        ids = [v.id for v in self.catalog.measurements]
        station_measurements = []
        for station_id, station in self.config.stations.items():
            if set(station.measurements) - signals:
                raise ValueError("station references unknown measurements")
            station_measurements.extend(station.measurements)
            if station_id in self._coverage and self._coverage[station_id].names - signals:
                raise ValueError("station coverage references unknown signals")
        if len(station_measurements) != len(set(station_measurements)):
            raise ValueError("each station measurement must belong to one station")
        if len(ids) != len(set(ids)):
            raise ValueError("semantic measurement IDs must be unique")
        for meta in [*self._metadata.values(), *self._field_metadata.values()]:
            if meta.location_id and meta.location_id not in self.locations:
                raise ValueError(f"unknown measurement location: {meta.location_id}")
        for location in self.locations.values():
            if location.offset_m is not None and (not self.engine.config.spatial or location.offset_m > self.engine.config.spatial.line_length_m):
                raise ValueError("station occupancy needs an offset within the tracked line")
        bindings = [self.config.operational_state, self.config.phase, self.config.step, self.config.recipe_id]
        for progress in (self.config.progress, self.config.step_progress):
            if progress:
                bindings += [progress.completed, progress.target, progress.rate]
        for binding in filter(None, bindings):
            if binding.name not in (signals if binding.kind == "signal" else fields):
                raise ValueError(f"unknown {binding.kind} binding: {binding.name}")
        for expression in filter(None, (self._running, self._step_running)):
            if not expression.names <= signals:
                raise ValueError("progress running_when references unknown signals")
        for name in (self.config.location_field, self.config.slot_field):
            if name and name not in fields:
                raise ValueError(f"unknown presence field: {name}")
        codes = [c.code for c in self.config.conditions]
        if len(codes) != len(set(codes)) or any(c.startswith("runtime.") for c in codes):
            raise ValueError("condition codes must be unique and cannot use runtime. prefix")
        for condition in self.config.conditions:
            if condition.location_id and condition.location_id not in self.locations:
                raise ValueError(f"unknown condition location: {condition.location_id}")
            if set(condition.measurement_ids) - set(ids):
                raise ValueError("unknown condition measurement IDs")
        for expression in [e for pair in self._expressions.values() for e in pair if e] + ([self._running] if self._running else []):
            if expression.names - signals:
                raise ValueError(f"unknown condition signals: {sorted(expression.names - signals)}")

    def restore(self):
        self._observations = self.engine.store.load_presence(self.engine.config.process_id)
        self._restored_locations = set(self._observations)
        self._conditions = {code: OperationalCondition.model_validate(value)
                            for code, value in self.engine.store.load_conditions(self.engine.config.process_id).items()}

    def observe_presence(self, update: PresenceUpdate):
        if update.location_id not in self.locations:
            raise ValueError(f"unknown location: {update.location_id}")
        prior = self._observations.get(update.location_id)
        if prior and prior["timestamp_ms"] > update.timestamp_ms:
            return
        self._observations[update.location_id] = update.model_dump()
        self._restored_locations.discard(update.location_id)
        self.engine.store.save_presence(self.engine.config.process_id, update.location_id, update.model_dump())

    def _value(self, name: str, now: int, product=None) -> MeasurementValue:
        meta = (self._field_metadata if product is not None else self._metadata)[name]
        item = product.context.get(name) if product is not None else self.processor.signal_state.get(name)
        quality = "GOOD"
        if item is None:
            quality = "MISSING"
        elif (not item.quality or item.value is None
              or item.timestamp_ms > now + self.engine.config.process.clock_skew_tolerance_ms
              or (isinstance(item.value, float) and not math.isfinite(item.value))):
            quality = "INVALID"
        elif meta.stale_after_ms is not None and now - item.timestamp_ms > meta.stale_after_ms:
            quality = "STALE"
        elif product is None:
            mapping = self.engine.config.mapping_by_name.get(name)
            unavailable = self.processor.lifecycle._recovery_pending or name not in self.processor.observed_signals
            if mapping:
                source = self.engine.datasource_status()[mapping.source]
                unavailable |= source["enabled"] and not source["connected"]
            if unavailable or self.processor.service_state != "RUNNING":
                quality = "UNAVAILABLE"
        elif self.processor.lifecycle._recovery_pending and meta.stale_after_ms is not None:
            quality = "UNAVAILABLE"
        return MeasurementValue(
            measurement_id="product." + name if product is not None else name, value=item.value if item and quality == "GOOD" else None,
            observed_ts=item.timestamp_ms if item else None, quality=quality, unit=meta.unit,
        )

    def _binding(self, binding: ValueBinding | None, now: int, product=None):
        if binding is None or binding.kind == "field" and product is None:
            return None
        return self._value(binding.name, now, product if binding.kind == "field" else None)

    def _bound_value(self, binding, now, product=None):
        value = self._binding(binding, now, product)
        return value.value if value and value.quality == "GOOD" else None

    def _numeric(self, binding, now, product=None):
        value = self._bound_value(binding, now, product)
        return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None

    def _step(self, now, product=None):
        value = self._bound_value(self.config.step, now, product)
        if value is None:
            return None
        return StepView(id=self.config.step_id or self.config.step.name,
                        label=self.config.step_label or self.config.step.name.replace("_", " "), occurrence=value, scope="step")

    def _progress(self, product, position, now, processing, spec, running):
        estimate = CompletionEstimate(calculated_ts=now)
        if spec is None:
            return ProgressValue(), estimate
        if self._start_modes.get((product.run_id, product.product_id)) == "startup_partial" and spec.completed is None:
            return ProgressValue(unavailable_reason="startup_history_incomplete"), CompletionEstimate(
                calculated_ts=now, unavailable_reason="startup_history_incomplete",
            )
        total = self._numeric(spec.target, now, product) if spec.target else spec.target_value
        completed = self._numeric(spec.completed, now, product) if spec.completed else (
            position if spec.basis == "distance" else max(0.0, (now - product.start_ts) / 1000) if spec.basis == "time" else None
        )
        progress = ProgressValue(completed=completed, total=total, unit=spec.unit, basis=spec.basis, scope=spec.scope)
        if total is None or total <= 0 or completed is None or completed < 0:
            progress.unavailable_reason = "missing_or_invalid_target_or_completed"
            estimate.unavailable_reason = progress.unavailable_reason
            return progress, estimate
        if not processing or self.processor.lifecycle._recovery_pending or self.processor.service_state != "RUNNING":
            progress.quality = "UNAVAILABLE"
            progress.unavailable_reason = "execution_not_current_or_reconciling"
            estimate.unavailable_reason = progress.unavailable_reason
            return progress, estimate
        if spec.basis == "distance":
            tracker = self.processor.transport or self.processor.position
            if tracker is None or str(tracker.status) == "LOST":
                progress.quality = "UNAVAILABLE"
                progress.unavailable_reason = "tracking_unavailable"
                estimate.unavailable_reason = progress.unavailable_reason
                return progress, estimate
        progress.fraction = min(1.0, completed / total)
        progress.quality = "ESTIMATED" if spec.basis == "time" or self.engine.config.tracking and self.engine.config.tracking.source == "speed" and spec.basis == "distance" else "GOOD"
        if spec.completed and spec.completed.kind == "signal" and spec.completed.name in self.processor.derived_signals.derived_signals:
            progress.quality = "ESTIMATED"
        progress.unavailable_reason = None
        if running:
            values = {name: self._value(name, now).value for name in running.names}
            if any(value is None for value in values.values()) or not running.evaluate(values):
                estimate.unavailable_reason = "stopped_or_stale_running_input"
                if spec.basis == "time" and spec.completed is None:
                    progress.fraction = None
                    progress.quality = "UNAVAILABLE"
                    progress.unavailable_reason = estimate.unavailable_reason
                return progress, estimate
        rate = self._numeric(spec.rate, now, product) if spec.rate else 1.0 if spec.basis == "time" else None
        if rate is None or rate <= 0:
            estimate.unavailable_reason = "missing_stale_or_stopped_rate"
            return progress, estimate
        if spec.rate_unit and spec.rate_unit.endswith("/min"):
            rate /= 60
        remaining_s = max(0, total - completed) / rate
        estimate = CompletionEstimate(
            expected_finish_ts=now + round(remaining_s * 1000), remaining_s=remaining_s, calculated_ts=now,
            method="recipe_duration" if spec.basis == "time" else "remaining_at_current_rate",
            quality="ESTIMATED", unavailable_reason=None,
        )
        return progress, estimate

    def _present(self, product, position, now, quality, processing=True):
        context = [self._value(name, now, product) for name in self._field_metadata if name in product.context]
        tracker = self.processor.transport or self.processor.position
        observed_ts = tracker.last_ts if tracker and tracker.last_ts is not None else self.processor.last_lifecycle_timestamp_ms
        return PresentProduct(
            product_id=product.product_id, identity_kind=self.config.product_kind,
            identity_resolved=product.run_id not in self._unresolved_runs and product.product_id != self.processor.provisional_product_id,
            start_mode=self._start_modes.get((product.run_id, product.product_id)),
            run_id=product.run_id, phase=self._bound_value(self.config.phase, now, product) if processing else None,
            slot=product.field(self.config.slot_field) if self.config.slot_field else None,
            position_m=position, observed_ts=observed_ts if observed_ts is not None else product.start_ts, quality=quality, context=context,
        )

    @staticmethod
    def _reading(value):
        return ReadingValue.model_validate(value.model_dump(exclude={"measurement_id"}))

    def _station_view(self, station_id: str, timestamp_ms: int) -> StationObservation:
        station = self.config.stations[station_id]
        def reading(name):
            value = self._reading(self._value(name, timestamp_ms))
            if value.observed_ts is not None and value.observed_ts > timestamp_ms:
                value = value.model_copy(update={"quality": "UNAVAILABLE", "value": None})
            return value
        identity = reading(station.piece_id)
        candidate = str(identity.value).strip() if identity.quality == "GOOD" else None
        if candidate in {"", "0"}:
            candidate = None
        coverage = "UNVERIFIED"
        expression = self._coverage.get(station_id)
        if expression is not None:
            values = {name: reading(name) for name in expression.names}
            coverage = "UNKNOWN"
            if all(value.quality == "GOOD" for value in values.values()):
                try:
                    coverage = "CONFIRMED" if expression.evaluate({n: v.value for n, v in values.items()}) else "CLEAR"
                except (TypeError, ValueError, ArithmeticError):
                    pass
        product_id = candidate if coverage == "CONFIRMED" else None
        run_id = next((p.run_id for p in self.processor.current_products if p.product_id == product_id), None)
        measurements = {name: reading(name) for name in station.measurements}
        for name, value in measurements.items():
            if (identity.observed_ts is not None and value.observed_ts is not None
                    and value.observed_ts < identity.observed_ts):
                measurements[name] = value.model_copy(update={"quality": "UNAVAILABLE", "value": None})
        return StationObservation(
            station_id=station_id, tracked_product_id=candidate, product_id=product_id, run_id=run_id,
            occupancy_quality=identity.quality, sensor_coverage=coverage,
            attribution="direct_product" if product_id else "zone_association" if candidate else "none",
            readings=measurements,
        )

    def _station_observations(self, now: int) -> list[StationObservation]:
        observations = []
        for station_id in self.config.stations:
            observation = self._station_view(station_id, now)
            observations.append(observation)
            occupancy = (observation.occupancy_quality, observation.tracked_product_id)
            previous = self._station_occupancy.get(station_id)
            if occupancy != previous:
                if previous is not None or observation.occupancy_quality == "GOOD":
                    self.engine.store.record_operational_event(self.engine.config.process_id, now,
                        "STATION_OCCUPANCY_CHANGED", observation.model_dump())
                self._station_occupancy[station_id] = occupancy
        return observations

    def refresh(self, now: int):
        processor = self.processor
        signal_values = {name: self._value(name, now) for name in self._metadata}
        inputs_available = self.engine.inputs_ready and not self.engine.waiting_for_initial_inputs
        current_keys = {(p.run_id, p.product_id) for p in processor.current_products}
        products = {(p.run_id, p.product_id): p for p in processor.current_products}
        for contexts in processor.spatial_contexts.values():
            products.update({(p.run_id, p.product_id): p for p in contexts})
        self._start_modes = {
            (row["run_id"], row["product_id"]): row["start_mode"]
            for run_id in {p.run_id for p in products.values()}
            for row in self.engine.store.products_for_run(self.engine.config.process_id, run_id)
        }
        self._unresolved_runs = {row["run_id"] for row in self.engine.store.unresolved_runs(self.engine.config.process_id)}
        spatial = processor.spatial_aggregator.products if processor.spatial_aggregator else {}
        tracking_quality = "GOOD"
        if processor.lifecycle._recovery_pending or not inputs_available or processor.service_state != "RUNNING":
            tracking_quality = "UNAVAILABLE"
        elif processor.transport or processor.position:
            tracker = processor.transport or processor.position
            spec = self.engine.config.position
            name = spec.speed_signal if spec.source == "speed" else spec.signal
            reading = signal_values[name]
            if str(tracker.status) == "LOST" or reading.quality != "GOOD":
                tracking_quality = "UNAVAILABLE"
            elif spec.source == "speed" or getattr(tracker, "fallback_active", False):
                tracking_quality = "ESTIMATED"
        presence = []
        for location_id, location in self.locations.items():
            observed = self._observations.get(location_id)
            if observed is not None:
                unknown = (location_id in self._restored_locations or observed["quality"] not in {"GOOD", "ESTIMATED"}
                           or observed["stale_after_ms"] is not None and now - observed["timestamp_ms"] > observed["stale_after_ms"])
                items = [PresentProduct.model_validate(p) for p in observed["products"]]
                for item in items:
                    item.observed_ts = observed["timestamp_ms"]
                    if unknown:
                        item.quality = "UNAVAILABLE"
                observation = "UNKNOWN" if unknown else "ESTIMATED" if observed["quality"] == "ESTIMATED" else "KNOWN"
                presence.append(LocationPresence(location_id=location_id, observation=observation,
                                                 products=items, observed_ts=observed["timestamp_ms"]))
                continue
            if location_id in self.config.stations:
                reading = self._value(self.config.stations[location_id].piece_id, now)
                known = reading.quality == "GOOD"
                piece_id = str(reading.value or "").strip() if known else ""
                matched = next((p for p in products.values() if p.product_id == piece_id), None)
                items = []
                if piece_id and piece_id != "0":
                    items = [self._present(matched, None, now, "GOOD", (matched.run_id, matched.product_id) in current_keys)
                             if matched else PresentProduct(product_id=piece_id, identity_kind=self.config.product_kind,
                                                             observed_ts=reading.observed_ts)]
                presence.append(LocationPresence(location_id=location_id, observation="KNOWN" if known else "UNKNOWN",
                                                 products=items, observed_ts=reading.observed_ts))
                continue
            items = []
            uncertain = tracking_quality == "UNAVAILABLE"
            if location.kind == "process":
                for key, product in products.items():
                    assigned = product.field(self.config.location_field) if self.config.location_field else None
                    if assigned is None and (self.config.location_field or sum(v.kind == "process" for v in self.locations.values()) > 1):
                        uncertain = True
                        continue
                    if assigned is not None and assigned != location_id:
                        continue
                    position = spatial[product.run_id].position_m if product.run_id in spatial else processor.position.position_m if processor.position else None
                    items.append(self._present(product, position, now, tracking_quality, key in current_keys))
            elif location.kind == "station" and location.offset_m is not None:
                for key, product in products.items():
                    material = spatial.get(product.run_id)
                    if material is None:
                        uncertain = True
                        continue
                    head = material.position_m
                    if self._start_modes.get(key) == "startup_partial":
                        uncertain = True
                    # Until origin exit, the material still crosses the origin.
                    tail = head - material.material_length_m if material.material_length_m is not None else 0.0
                    if tail <= location.offset_m <= head:
                        items.append(self._present(product, head, now, tracking_quality, key in current_keys))
            elif self.config.location_field:
                for key, product in products.items():
                    if product.field(self.config.location_field) == location_id:
                        items.append(self._present(product, None, now, tracking_quality, key in current_keys))
            else:
                uncertain = True
            presence.append(LocationPresence(
                location_id=location_id, observation="UNKNOWN" if uncertain else "ESTIMATED" if tracking_quality == "ESTIMATED" else "KNOWN",
                products=items, observed_ts=now,
            ))
        product_views = {}
        for key, product in products.items():
            run_id, product_id = key
            position = spatial[run_id].position_m if run_id in spatial else processor.position.position_m if processor.position else None
            processing = key in current_keys
            observed = self._present(product, position, now, tracking_quality, processing)
            progress, completion = self._progress(product, position, now, processing, self.config.progress, self._running)
            step_progress, step_completion = self._progress(product, position, now, processing, self.config.step_progress, self._step_running) if self.config.step_progress else (None, None)
            product_views[key] = ProductView(
                product_id=product_id, run_id=run_id, start_ts=product.start_ts,
                activity="PROCESSING" if processing else "PRESENT",
                identity_kind=observed.identity_kind, identity_resolved=observed.identity_resolved,
                start_mode=observed.start_mode, observed_ts=observed.observed_ts, quality=observed.quality,
                position_m=position, slot=observed.slot,
                context={value.measurement_id.removeprefix("product."): self._reading(value)
                         for value in observed.context},
                recipe_id=self._bound_value(self.config.recipe_id, now, product),
                phase=observed.phase, step=self._step(now, product) if processing else None,
                progress=progress, completion=completion,
                step_progress=step_progress, step_completion=step_completion,
            )
        # Explicit observations may name material outside the locally tracked runs.
        for location in presence:
            for observed in location.products:
                key = (observed.run_id, observed.product_id)
                if key not in product_views:
                    product_views[key] = ProductView(
                        product_id=observed.product_id, run_id=observed.run_id, activity="PRESENT",
                        identity_kind=observed.identity_kind, identity_resolved=observed.identity_resolved,
                        start_mode=observed.start_mode, observed_ts=observed.observed_ts, quality=observed.quality,
                        position_m=observed.position_m, slot=observed.slot, phase=observed.phase,
                        context={value.measurement_id.removeprefix("product."): self._reading(value)
                                 for value in observed.context},
                        progress=ProgressValue(), completion=CompletionEstimate(calculated_ts=now),
                    )
        material_presence = [MaterialPresence(
            location_id=location.location_id, observation=location.observation, observed_ts=location.observed_ts,
            products=[ProductReference(product_id=p.product_id, run_id=p.run_id) for p in location.products],
        ) for location in presence]
        state = self._binding(self.config.operational_state, now)
        dropped = sum(getattr(source, "dropped_count", 0) for source in (self.engine.mqtt, self.engine.opcua) if source) + self.engine.queue_dropped
        self._update_conditions(signal_values, inputs_available, dropped, now)
        self.revision += 1
        station_observations = self._station_observations(now)
        self._steps = {key: value for key, value in self._steps.items() if key in current_keys}
        for key in current_keys:
            step = product_views[key].step
            if step is not None and step.occurrence is not None and step != self._steps.get(key):
                previous = self._steps.get(key)
                self.engine.store.record_operational_event(
                    self.engine.config.process_id, now, "STEP_CHANGED",
                    {"step": step.model_dump(), "previous": previous.model_dump() if previous else None},
                    product_id=key[1], run_id=key[0],
                )
                self._steps[key] = step
        snapshot = ProcessSnapshot(
            catalog_revision=self.catalog.catalog_revision, source_id=self.catalog.source_id,
            session_id=self.session_id, revision=self.revision,
            generated_ts=now, state_updated_ts=self.engine.state_updated_ts,
            process=ProcessView(
                id=self.catalog.process_id, state=state.value if state else None,
                state_quality=state.quality if state else "MISSING",
                phase=self._bound_value(self.config.phase, now), step=self._step(now),
                active_run_id=processor.lifecycle.active_run_id,
                started_ts=processor.lifecycle.active_start_ts,
                current_product_ids=[p.product_id for p in processor.current_products],
            ),
            runtime=RuntimeAvailability(service_state=str(processor.service_state), inputs_available=inputs_available,
                                        reconciling=processor.lifecycle._recovery_pending, queue_dropped=dropped,
                                        historian_available=self.engine.sink.healthy if self.engine.config.questdb.enabled else None),
            products=list(product_views.values()), material_presence=material_presence,
            station_observations=station_observations,
            readings={name: self._reading(value)
                      for name, value in signal_values.items()},
            conditions=[c for c in self._conditions.values() if c.status != "CLEARED"],
            event_cursor=self.engine.store.operational_cursor(),
        )
        with self._lock:
            self._snapshot = snapshot

    def _update_conditions(self, readings, inputs_available, dropped, now):
        builtins = {
            "runtime.input_unavailable": (not inputs_available, "Input unavailable", "data", "warning"),
            "runtime.reconciling": (self.processor.lifecycle._recovery_pending, "Reconciling process identity", "data", "warning"),
            "runtime.identity_unresolved": (bool(self._unresolved_runs or self.processor.provisional_product_id), "Product identity unresolved", "data", "warning"),
            "runtime.processing_error": (self.processor.service_state == "ERROR", "Processing error", "runtime", "error"),
            "runtime.input_loss": (dropped > 0, "Input updates were lost in this session", "data", "warning"),
            "runtime.sync_unavailable": (self.engine.config.questdb.enabled and not self.engine.sink.healthy, "Historian unavailable", "data", "warning"),
        }
        tracker = self.processor.transport or self.processor.position
        if tracker and self.engine.config.position:
            tracking = self.engine.config.position
            name = tracking.speed_signal if tracking.source == "speed" else tracking.signal
            builtins["runtime.tracking_unreliable"] = (
                str(tracker.status) == "LOST" or bool(self.processor.current_products or self.processor.spatial_contexts) and readings[name].quality != "GOOD",
                "Material position unavailable", "data", "warning",
            )
        for code, (active, label, category, severity) in builtins.items():
            self._condition(code, "ACTIVE" if active else "CLEARED", now, label=label, category=category, severity=severity)
        for spec in self.config.conditions:
            when, clear = self._expressions[spec.code]
            values = {name: readings[name].value for name in when.names | (clear.names if clear else set())}
            if any(value is None for value in values.values()):
                status = "UNKNOWN"
                self._candidate_since.pop(spec.code, None)
            else:
                old = self._conditions.get(spec.code)
                was_active = bool(old and old.first_occurrence_ts is not None and old.status in {"ACTIVE", "UNKNOWN"})
                try:
                    active = not clear.evaluate(values) if was_active and clear else when.evaluate(values)
                except (TypeError, ValueError, ArithmeticError):
                    self._candidate_since.pop(spec.code, None)
                    self._condition(spec.code, "UNKNOWN", now, label=spec.label, category=spec.category,
                                    severity=spec.severity, location_id=spec.location_id, measurement_ids=spec.measurement_ids)
                    continue
                if active:
                    since = self._candidate_since.setdefault(spec.code, now)
                    status = "ACTIVE" if now - since >= spec.debounce_ms else old.status if old else "CLEARED"
                else:
                    self._candidate_since.pop(spec.code, None)
                    status = "CLEARED"
            self._condition(spec.code, status, now, label=spec.label, category=spec.category, severity=spec.severity,
                            location_id=spec.location_id, measurement_ids=spec.measurement_ids)

    def _condition(self, code, status, now, **metadata):
        prior = self._conditions.get(code)
        if prior is None and status == "CLEARED" or prior and prior.status == status:
            return
        first = prior.first_occurrence_ts if prior else None
        if status == "ACTIVE" and (first is None or prior.status == "CLEARED"):
            first = now
        if status == "CLEARED":
            first = None
        if metadata.get("category") in {"product", "process", "equipment"} and self.processor.current_product:
            metadata["run_id"] = self.processor.current_product.run_id
            if metadata.get("category") == "product" and len(self.processor.current_products) == 1:
                metadata["product_id"] = self.processor.current_product.product_id
        condition = OperationalCondition(code=code, status=status, changed_ts=now, first_occurrence_ts=first, **metadata)
        self.engine.store.save_condition(self.engine.config.process_id, condition.model_dump())
        self._conditions[code] = condition

    def snapshot(self) -> ProcessSnapshot:
        with self._lock:
            if self._snapshot is None:
                raise RuntimeError("runtime has not published a snapshot")
            return self._snapshot.model_copy(deep=True)
