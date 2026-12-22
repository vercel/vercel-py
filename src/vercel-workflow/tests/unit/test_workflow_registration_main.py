"""Registration refuses workflows a run could not re-import."""

from __future__ import annotations

import pytest

from vercel.workflow import Workflows


def test_workflow_defined_in_main_is_rejected_at_registration() -> None:
    registry = Workflows(as_vercel_job=False)

    async def report() -> None:
        return None

    report.__module__ = "__main__"

    with pytest.raises(ValueError, match="'__main__'.*importable module"):
        registry.workflow(report)

    assert registry._workflows == {}


def test_workflow_defined_in_importable_module_registers() -> None:
    registry = Workflows(as_vercel_job=False)

    async def report() -> None:
        return None

    wf = registry.workflow(report)

    assert wf.module == __name__
    assert wf.workflow_id in registry._workflows


def test_step_defined_in_main_is_still_registered() -> None:
    # Steps are looked up by name in the host registry, never re-imported, so
    # only workflows need the importable-module rule.
    registry = Workflows(as_vercel_job=False)

    async def fetch() -> int:
        return 1

    fetch.__module__ = "__main__"

    step = registry.step(fetch)

    assert step.name in registry._steps
