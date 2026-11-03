from __future__ import annotations

from collections.abc import Callable
from typing import Any


from .base import ProcessModelController



class CycleModelController(ProcessModelController):
    """Piece/batch cycle policy with explicit membership and run closure semantics."""

    name = "cycle"

    def __init__(self, membership: str, close_run: str) -> None:
        self.membership = membership
        self.close_run = close_run

    @property
    def explicit_run_boundaries(self) -> bool:
        return self.close_run == "process_end"

    @property
    def close_on_last_product_exit(self) -> bool:
        return self.close_run == "last_product_exit"

    def validate_enter(
        self,
        product_id: str,
        parent_product_ids: tuple[str, ...],
        active_product_count: int,
        parent_exists: Callable[[str], bool],
        *,
        run_active: bool = False,
    ) -> tuple[str, ...]:
        if self.membership == "single" and active_product_count:
            raise ValueError(
                "A single-membership cycle can contain only one active product"
            )
        if self.close_run == "process_end" and not run_active:
            raise ValueError("PROCESS_START is required before PRODUCT_ENTER")
        return super().validate_enter(
            product_id,
            parent_product_ids,
            active_product_count,
            parent_exists,
            run_active=run_active,
        )

    def status(self) -> dict[str, Any]:
        return {"membership": self.membership, "close_run": self.close_run}
