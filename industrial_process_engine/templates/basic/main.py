from application.consumption_metrics import consumption_metrics
from application.derived_signals import derived_signals
from application.hooks import AppHooks
from application.product_fields import product_fields
from industrial_process_engine import ProcessEngine, load_config, load_env, run_service


def main() -> None:
    load_env()
    config = load_config("config/settings.yaml")
    engine = ProcessEngine(
        config,
        hooks=AppHooks(), derived_signals=derived_signals, product_fields=product_fields,
        consumption_metrics=consumption_metrics,
    )
    run_service(engine)


if __name__ == "__main__":
    main()
