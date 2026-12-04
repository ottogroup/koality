# Copyright (c) 2026 koality maintainers
"""pytest configuration for the doctests in src/ (not part of the koality package)."""

import pytest
from _pytest.doctest import DoctestItem


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark the doctests (the `>>>` docstring examples in src/, collected by --doctest-modules) as unit tests.

    They carry no marker otherwise, so `poe test_unit` (`-m unit`) would skip them. `tryfirst`, so the marker is set
    before pytest deselects by `-m`. It's in src/, so it also applies when only src/ is collected
    (`pytest -m unit src`).
    """
    for item in items:
        if isinstance(item, DoctestItem):
            item.add_marker(pytest.mark.unit)
