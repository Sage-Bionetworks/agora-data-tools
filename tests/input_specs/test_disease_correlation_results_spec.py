"""Tests for the disease_correlation_results input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed disease correlation row."""
    return pd.DataFrame(
        {
            "cluster": ["Consensus Cluster A"],
            "module": ["TCXblue"],
            "mouse_model": ["5xFAD"],
            "sex": ["Female"],
            "age": ["4 months"],
            "correlation": [0.42],
            "adjusted_p_value": [0.001],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed disease correlation row satisfies the spec."""
    validate_inputs({"disease_correlation_results": valid_frame()})


def test_negative_correlation_passes() -> None:
    """Negative correlation values are valid."""
    df = valid_frame()
    df["correlation"] = [-0.42]
    validate_inputs({"disease_correlation_results": df})


def test_non_numeric_correlation_fails() -> None:
    """A non-numeric correlation is reported as numeric."""
    df = valid_frame()
    df["correlation"] = ["not_a_number"]
    with pytest.raises(
        ADTDataValidationError,
        match="'disease_correlation_results', column 'correlation'.*numeric",
    ):
        validate_inputs({"disease_correlation_results": df})


def test_non_numeric_adjusted_p_value_fails() -> None:
    """A non-numeric adjusted_p_value is reported as numeric."""
    df = valid_frame()
    df["adjusted_p_value"] = ["not_a_number"]
    with pytest.raises(
        ADTDataValidationError,
        match="'disease_correlation_results', column 'adjusted_p_value'.*numeric",
    ):
        validate_inputs({"disease_correlation_results": df})


def test_negative_adjusted_p_value_fails() -> None:
    """A negative adjusted_p_value is reported as non_negative."""
    df = valid_frame()
    df["adjusted_p_value"] = [-0.01]
    with pytest.raises(
        ADTDataValidationError,
        match="'disease_correlation_results', column 'adjusted_p_value'.*non_negative",
    ):
        validate_inputs({"disease_correlation_results": df})


@pytest.mark.parametrize("bad_age", ["4months", "1 year", ""])
def test_age_must_match_n_months(bad_age: str) -> None:
    """An age that is not N months fails the age rule."""
    df = valid_frame()
    df["age"] = [bad_age]
    with pytest.raises(
        ADTDataValidationError,
        match="'disease_correlation_results', column 'age'",
    ):
        validate_inputs({"disease_correlation_results": df})
