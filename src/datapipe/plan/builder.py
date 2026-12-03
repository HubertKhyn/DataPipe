"""PlanBuilder and ROWS <-> GROUPED state machine verification."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Literal

from datapipe.plan.scheme import check_group_aggregate_output, derive_output_schema
from datapipe.plan.steps import (
    AggregateStep,
    GroupStep,
    ValidatedPlan,
    ValidatedStep,
    plan_error,
    require_non_empty_str,
)
from datapipe.registry import TransformRegistry

__all__ = ["PlanBuilder"]


class PlanBuilder:
    """Validate raw pipeline steps and enforce the ROWS <-> GROUPED state machine."""

    def build(self, raw_steps: object, registry: TransformRegistry) -> ValidatedPlan:
        if not isinstance(raw_steps, list):
            raise plan_error("steps", "expected a list of steps")

        validated_steps: list[ValidatedStep] = []
        state: Literal["ROWS", "GROUPED"] = "ROWS"
        pending_group: GroupStep | None = None

        for idx, raw_item in enumerate(raw_steps):
            item_path = f"steps[{idx}]"
            if not isinstance(raw_item, Mapping) or len(raw_item) != 1:
                raise plan_error(
                    item_path,
                    "each step must be a single-key mapping 'step_name: params'",
                )

            step_name_raw, step_params = next(iter(raw_item.items()))
            step_name = require_non_empty_str(step_name_raw, item_path)
            step_path = f"{item_path}.{step_name}"

            try:
                registration = registry.get(step_name)
            except KeyError as exc:
                raise plan_error(item_path, f"unknown step {step_name!r}") from exc

            validated_step = registration.validator(step_params, step_path)

            if state == "GROUPED":
                if not isinstance(validated_step, AggregateStep):
                    raise plan_error(
                        step_path,
                        "step 'group' must be immediately followed by 'aggregate'",
                    )
                assert pending_group is not None
                check_group_aggregate_output(pending_group, validated_step, step_path)
                state = "ROWS"
                pending_group = None
            else:
                if isinstance(validated_step, AggregateStep):
                    raise plan_error(
                        step_path,
                        "step 'aggregate' must immediately follow 'group'",
                    )
                if isinstance(validated_step, GroupStep):
                    state = "GROUPED"
                    pending_group = validated_step

            validated_steps.append(validated_step)

        if state == "GROUPED":
            last_idx = len(raw_steps) - 1
            raise plan_error(
                f"steps[{last_idx}].group",
                "trailing 'group' step must be followed by 'aggregate'",
            )

        plan_steps = tuple(validated_steps)
        derive_output_schema(None, plan_steps)
        return ValidatedPlan(steps=plan_steps)