from __future__ import annotations

from collections.abc import Callable
from typing import Any

from .base import ProcessModelController



class TransformationModelController(ProcessModelController):
    explicit_run_boundaries = True
    genealogy = True
    name = "transformation"
    close_on_last_product_exit = False

    def status(self) -> dict[str, Any]:
        return {"genealogy": True, "close_run": "process_end"}

    def validate_enter(
        self,
        product_id: str,
        parent_product_ids: tuple[str, ...],
        active_product_count: int,
        parent_exists: Callable[[str], bool],
        *,
        run_active: bool = False,
    ) -> tuple[str, ...]:
        del active_product_count
        if not run_active:
            raise ValueError("PROCESS_START is required before PRODUCT_ENTER")
        if len(parent_product_ids) != len(set(parent_product_ids)):
            raise ValueError("Duplicate parent_product_ids are not allowed")
        if product_id in parent_product_ids:
            raise ValueError("A product cannot be its own parent")
        missing = [parent for parent in parent_product_ids if not parent_exists(parent)]
        if missing:
            raise ValueError(f"Unknown parent products in current run: {missing}")
        return parent_product_ids
