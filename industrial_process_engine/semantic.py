"""Public process contract and application-owned semantic configuration.

No company topology or asset inventory belongs in this module.
"""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


class ContractModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class ValueBinding(ContractModel):
    name: str = Field(min_length=1)
    kind: Literal["signal", "field"] = "signal"


class MeasurementMetadata(ContractModel):
    category: Literal["process", "product", "equipment", "context", "consumption"] = "process"
    unit: str | None = None
    location_id: str | None = None
    attribution: Literal["process", "direct_product", "shared", "spatial", "allocated"] = "process"
    stale_after_ms: int | None = Field(default=None, gt=0)


class LocationConfig(ContractModel):
    label: str | None = None
    kind: Literal["process", "station"]
    offset_m: float | None = Field(default=None, ge=0)


class StationObservationConfig(ContractModel):
    name: str | None = Field(default=None, min_length=1)
    piece_id: str = Field(min_length=1)
    measurements: list[str] = Field(default_factory=list)
    coverage_when: str | None = None


class ProgressConfig(ContractModel):
    basis: Literal["distance", "time", "count"]
    scope: Literal["execution", "step"] = "execution"
    unit: str
    completed: ValueBinding | None = None
    target: ValueBinding | None = None
    target_value: float | None = Field(default=None, gt=0)
    rate: ValueBinding | None = None
    rate_unit: Literal["m/s", "m/min", "count/s", "count/min"] | None = None
    running_when: str | None = None

    @model_validator(mode="after")
    def validate_inputs(self):
        if self.basis == "distance" and self.unit != "m" or self.basis == "time" and self.unit != "s":
            raise ValueError("distance progress uses m; time progress uses s")
        if self.target is not None and self.target_value is not None:
            raise ValueError("choose target binding or target_value")
        if self.basis == "count" and self.completed is None:
            raise ValueError("count progress requires a completed binding")
        if self.rate is not None and self.rate_unit is None:
            raise ValueError("ETA rate requires rate_unit")
        if self.rate_unit is not None and self.rate is None:
            raise ValueError("rate_unit requires a rate binding")
        if self.rate_unit and not self.rate_unit.startswith("m/" if self.basis == "distance" else "count/"):
            raise ValueError("rate_unit must match progress basis")
        return self


class ConditionConfig(ContractModel):
    code: str
    label: str
    when: str
    clear_when: str | None = None
    severity: Literal["info", "warning", "error"] = "warning"
    category: Literal["process", "product", "equipment", "data", "runtime"] = "process"
    location_id: str | None = None
    measurement_ids: list[str] = Field(default_factory=list)
    debounce_ms: int = Field(default=0, ge=0)


Quality = Literal["GOOD", "MISSING", "INVALID", "STALE", "UNAVAILABLE", "ESTIMATED"]


class ReadingValue(ContractModel):
    value: Any = None
    observed_ts: int | None = None
    quality: Quality
    unit: str | None = None


class MeasurementValue(ReadingValue):
    measurement_id: str


class StationObservation(ContractModel):
    station_id: str
    tracked_product_id: str | None = None
    product_id: str | None = None
    run_id: str | None = None
    occupancy_quality: Quality
    sensor_coverage: Literal["UNVERIFIED", "CONFIRMED", "CLEAR", "UNKNOWN"]
    attribution: Literal["none", "zone_association", "direct_product"]
    readings: dict[str, ReadingValue] = Field(default_factory=dict)


class HistoryBinding(ContractModel):
    stream: Literal["product_data", "process_data_time", "product_summary"]
    table: str | None
    column: str
    calculation: str
    axis: str | None = None
    interval: float | None = None
    attribution: str


class MeasurementDefinition(ContractModel):
    id: str
    label: str
    category: str
    value_type: str
    unit: str | None = None
    location_id: str | None = None
    attribution: str
    representation: Literal["latest", "captured", "calculated", "managed"]
    stale_after_ms: int | None
    history: list[HistoryBinding] = Field(default_factory=list)


class LocationDefinition(ContractModel):
    id: str
    label: str
    kind: str
    offset_m: float | None = None


class ProcessCatalog(ContractModel):
    contract_version: str = "1.0"
    catalog_revision: str
    source_id: str
    process_id: str
    label: str
    product_kind: str
    locations: list[LocationDefinition]
    measurements: list[MeasurementDefinition]
    context_signals: list[str] = Field(default_factory=list)
    capabilities: list[str]


class PresentProduct(ContractModel):
    product_id: str = Field(min_length=1)
    identity_kind: str = Field(min_length=1)
    identity_resolved: bool = True
    start_mode: str | None = None
    run_id: str | None = None
    phase: Any = None
    slot: Any = None
    position_m: float | None = None
    observed_ts: int | None = None
    quality: Quality = "GOOD"
    context: list[MeasurementValue] = Field(default_factory=list)


class LocationPresence(ContractModel):
    location_id: str
    observation: Literal["KNOWN", "UNKNOWN", "ESTIMATED"]
    observed_ts: int | None = None
    products: list[PresentProduct] = Field(default_factory=list)


class PresenceUpdate(ContractModel):
    """A complete observation of one location; an empty list means known empty."""
    location_id: str
    products: list[PresentProduct] = Field(default_factory=list)
    timestamp_ms: int = Field(ge=0)
    quality: Quality = "GOOD"
    stale_after_ms: int | None = Field(default=None, gt=0)


class ProgressValue(ContractModel):
    completed: float | None = None
    total: float | None = None
    fraction: float | None = None
    unit: str | None = None
    basis: str | None = None
    scope: str = "execution"
    quality: Quality = "MISSING"
    unavailable_reason: str | None = "not_configured"


class CompletionEstimate(ContractModel):
    expected_finish_ts: int | None = None
    remaining_s: float | None = None
    calculated_ts: int
    method: str | None = None
    quality: Quality = "MISSING"
    unavailable_reason: str | None = "not_configured"


class StepView(ContractModel):
    id: str
    label: str
    occurrence: Any = None
    scope: str = "execution"


class ProductView(ContractModel):
    product_id: str
    run_id: str | None = None
    start_ts: int | None = None
    activity: Literal["PROCESSING", "PRESENT"]
    identity_kind: str
    identity_resolved: bool = True
    start_mode: str | None = None
    observed_ts: int | None = None
    quality: Quality
    position_m: float | None = None
    slot: Any = None
    context: dict[str, ReadingValue] = Field(default_factory=dict)
    recipe_id: Any = None
    step: StepView | None = None
    phase: Any = None
    progress: ProgressValue
    completion: CompletionEstimate
    step_progress: ProgressValue | None = None
    step_completion: CompletionEstimate | None = None


class ProductReference(ContractModel):
    product_id: str
    run_id: str | None = None


class MaterialPresence(ContractModel):
    location_id: str
    observation: Literal["KNOWN", "UNKNOWN", "ESTIMATED"]
    observed_ts: int | None = None
    products: list[ProductReference] = Field(default_factory=list)


class ProcessView(ContractModel):
    id: str
    state: Any = None
    state_quality: Quality = "MISSING"
    phase: Any = None
    step: StepView | None = None
    active_run_id: str | None = None
    started_ts: int | None = None
    current_product_ids: list[str] = Field(default_factory=list)


class OperationalCondition(ContractModel):
    code: str
    label: str
    category: str
    severity: str
    status: Literal["ACTIVE", "CLEARED", "UNKNOWN"]
    first_occurrence_ts: int | None = None
    changed_ts: int
    location_id: str | None = None
    run_id: str | None = None
    product_id: str | None = None
    measurement_ids: list[str] = Field(default_factory=list)


class RuntimeAvailability(ContractModel):
    service_state: str
    inputs_available: bool
    reconciling: bool
    queue_dropped: int
    historian_available: bool | None


class ProcessSnapshot(ContractModel):
    contract_version: str = "1.0"
    catalog_revision: str
    source_id: str
    session_id: str
    revision: int
    generated_ts: int
    state_updated_ts: int
    process: ProcessView
    runtime: RuntimeAvailability
    products: list[ProductView]
    material_presence: list[MaterialPresence]
    station_observations: list[StationObservation] = Field(default_factory=list)
    readings: dict[str, ReadingValue]
    conditions: list[OperationalCondition]
    event_cursor: str


class OperationalEvent(ContractModel):
    sequence: int
    timestamp_ms: int
    code: str
    run_id: str | None = None
    product_id: str | None = None
    details: dict[str, Any]


class EventPage(ContractModel):
    events: list[OperationalEvent]
    next_cursor: str
    has_more: bool
