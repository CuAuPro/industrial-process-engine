import pytest

from industrial_process_engine.config import RuleConfig
from industrial_process_engine.domain import EventType, SignalValue
from industrial_process_engine.processing.lifecycle_rules import LifecycleRuleEvaluator, SafeCondition


def test_threshold_debounce_and_rearm():
    evaluator = LifecycleRuleEvaluator([RuleConfig(when="weight > 100 and enabled", event=EventType.PROCESS_START, debounce_ms=1000)])
    state = {"weight": SignalValue(150, True, 0), "enabled": SignalValue(True, True, 0)}
    assert evaluator.update(state, 0) == []
    assert evaluator.update(state, 999) == []
    assert [e.event_type for e in evaluator.update(state, 1000)] == [EventType.PROCESS_START]
    assert evaluator.update(state, 2000) == []
    state["weight"] = SignalValue(0, True, 2100)
    assert evaluator.update(state, 2100) == []
    state["weight"] = SignalValue(150, True, 2200)
    assert evaluator.update(state, 2200) == []
    assert evaluator.update(state, 3200)[0].event_type == EventType.PROCESS_START


def test_unsafe_expression_is_rejected():
    with pytest.raises(ValueError, match="unsupported"):
        SafeCondition("__import__('os').system('whoami')")


def test_idle_start_rule_does_not_restart_active_material():
    evaluator = LifecycleRuleEvaluator([RuleConfig(when="metal == True", event=EventType.PROCESS_START,
                                                   only_when_idle=True)])
    state = {"metal": SignalValue(True, True, 0)}
    assert evaluator.update(state, 0)[0].event_type == EventType.PROCESS_START
    assert not evaluator.update(state, 1000, process_active=True)
    state["metal"] = SignalValue(False, True, 2000)
    assert not evaluator.update(state, 2000, process_active=True)
    state["metal"] = SignalValue(True, True, 3000)
    assert not evaluator.update(state, 3000, process_active=True)
    assert evaluator.update(state, 4000, process_active=False)[0].event_type == EventType.PROCESS_START


@pytest.mark.parametrize("previous, old_quality, quality, active, expected", [
    (18, True, True, True, True), (1, True, True, True, False),
    (18, False, True, True, False), (18, True, False, True, False),
    (18, True, True, False, False), (None, True, True, True, False),
])
def test_pass_return_rule_requires_a_valid_transition(previous, old_quality, quality, active, expected):
    evaluator = LifecycleRuleEvaluator([RuleConfig(
        when="pass_number == 1", previous_when="pass_number > 1",
        event=EventType.PROCESS_END, only_when_active=True,
    )])
    events = evaluator.update({"pass_number": SignalValue(1, quality, 1000)}, 1000,
                              process_active=active,
                              previous_signal_state={"pass_number": SignalValue(previous, old_quality, 0)})
    assert bool(events) is expected


def test_transition_rule_rejects_debounce_and_conflicting_state_guards():
    with pytest.raises(ValueError, match="debounced"):
        RuleConfig(when="p == 1", previous_when="p > 1", event=EventType.PROCESS_END, debounce_ms=10)
    with pytest.raises(ValueError, match="idle and active"):
        RuleConfig(when="p == 1", event=EventType.PROCESS_END, only_when_active=True, only_when_idle=True)
