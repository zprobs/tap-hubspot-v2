from unittest.mock import patch

import pytest


@pytest.fixture(autouse=True)
def no_real_sleep():
    """A retry or poll that reaches time.sleep would stall the suite for minutes; fail it instead."""
    with patch("time.sleep", side_effect=AssertionError("a test slept for real; inject a clock")):
        yield
