"""Tests for the variant_maf input spec."""

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed MAF row."""
    return pd.DataFrame(
        {
            "variant_id": ["rs1"],
            "maf": [0.1],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"variant_maf": valid_frame()})


def test_maf_of_zero_passes() -> None:
    """A maf of 0 is non-negative and is accepted."""
    df = valid_frame()
    df["maf"] = [0]
    validate_inputs({"variant_maf": df})


@pytest.mark.parametrize("column", ["variant_id", "maf"])
@pytest.mark.parametrize("blank", ["", None, np.nan])
def test_blank_value_fails_not_empty(column: str, blank: str | float | None) -> None:
    """A blank in either required column is reported as not_empty."""
    df = valid_frame()
    df[column] = [blank]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'variant_maf', column '{column}'.*not_empty",
    ):
        validate_inputs({"variant_maf": df})


def test_non_numeric_maf_fails() -> None:
    """A non-numeric maf is reported as numeric."""
    df = valid_frame()
    df["maf"] = ["rare"]
    with pytest.raises(
        ADTDataValidationError,
        match="'variant_maf', column 'maf'.*numeric",
    ):
        validate_inputs({"variant_maf": df})


def test_negative_maf_fails() -> None:
    """A negative maf is reported as non_negative."""
    df = valid_frame()
    df["maf"] = [-0.1]
    with pytest.raises(
        ADTDataValidationError,
        match="'variant_maf', column 'maf'.*non_negative",
    ):
        validate_inputs({"variant_maf": df})


def test_duplicate_variant_id_fails() -> None:
    """A repeated variant_id is reported as unique."""
    df = pd.concat([valid_frame()] * 2, ignore_index=True)
    with pytest.raises(
        ADTDataValidationError,
        match="'variant_maf', column 'variant_id'.*unique",
    ):
        validate_inputs({"variant_maf": df})
