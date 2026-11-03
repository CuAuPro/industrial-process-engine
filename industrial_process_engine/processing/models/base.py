from __future__ import annotations

from collections.abc import Callable
from typing import Any


class ProcessModelController:
    """Model-specific lifecycle policy composed by the common processor."""

    explicit_run_boundaries = False
    genealogy = False
    name = "base"
    close_on_last_product_exit = True

    def validate_enter(
        self,
        product_id: str,
        parent_product_ids: tuple[str, ...],
        active_product_count: int,
        parent_exists: Callable[[str], bool],
        *,
        run_active: bool = False,
    ) -> tuple[str, ...]:
        del product_id, active_product_count, parent_exists
        if parent_product_ids:
            raise ValueError("parent_product_ids require a transformation process")
        return ()

    def status(self) -> dict[str, Any]:
        return {}
