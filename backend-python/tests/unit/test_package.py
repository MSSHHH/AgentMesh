"""Unit-test baseline for the Python package."""

import pytest

from shrimpcrab import __version__


@pytest.mark.unit
def test_package_exposes_version() -> None:
    assert __version__ == "0.1.0"
