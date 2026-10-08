from industrial_process_engine import ProductFieldRegistry


product_fields = ProductFieldRegistry()
product_fields.input("expected_duration_s", output_type="double", capture="start", summary=False,
                     semantic={"unit": "s", "category": "context", "stale_after_ms": None})
product_fields.input("recipe_id", output_type="symbol", capture="start", summary=False)
