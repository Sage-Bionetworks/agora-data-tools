"""Tests for the pathology input spec."""

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed pathology row."""
    return pd.DataFrame(
        {
            "model": ["5xFAD"],
            "type": ["Plaque Density"],
            "measurement": [12.3],
            "units": ["percent"],
            "age_death": [4],
            "tissue": ["cerebral cortex"],
            "sex": ["male"],
            "genotype": ["5xFAD_carrier"],
            "individual_id": ["12345"],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed pathology row satisfies the spec."""
    validate_inputs({"pathology": valid_frame()})


@pytest.mark.parametrize("column", ["model", "type", "tissue", "units"])
@pytest.mark.parametrize("blank", ["", None, np.nan])
def test_blank_grouping_key_fails_not_empty(
    column: str, blank: str | float | None
) -> None:
    """A blank grouping key is reported as not_empty."""
    df = valid_frame()
    df[column] = [blank]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'pathology', column '{column}'.*not_empty",
    ):
        validate_inputs({"pathology": df})


@pytest.mark.parametrize("sex", ["female", "male"])
def test_valid_sex_passes(sex: str) -> None:
    """Allowed lowercase sex values pass."""
    df = valid_frame()
    df["sex"] = [sex]
    validate_inputs({"pathology": df})


@pytest.mark.parametrize("bad_sex", ["Male", "unknown", ""])
def test_invalid_sex_fails_one_of(bad_sex: str) -> None:
    """An unexpected sex value is reported as one_of."""
    df = valid_frame()
    df["sex"] = [bad_sex]
    with pytest.raises(
        ADTDataValidationError,
        match="'pathology', column 'sex'.*one_of",
    ):
        validate_inputs({"pathology": df})


@pytest.mark.parametrize("tissue", ["cerebral cortex", "hippocampus"])
def test_valid_tissue_passes(tissue: str) -> None:
    """Allowed lowercase tissue values pass."""
    df = valid_frame()
    df["tissue"] = [tissue]
    validate_inputs({"pathology": df})


@pytest.mark.parametrize("bad_tissue", ["Cerebral Cortex", "plasma"])
def test_invalid_tissue_fails_one_of(bad_tissue: str) -> None:
    """An unexpected tissue value is reported as one_of."""
    df = valid_frame()
    df["tissue"] = [bad_tissue]
    with pytest.raises(
        ADTDataValidationError,
        match="'pathology', column 'tissue'.*one_of",
    ):
        validate_inputs({"pathology": df})


@pytest.mark.parametrize("blank", ["", None, np.nan])
def test_blank_age_death_fails_not_empty(blank: str | float | None) -> None:
    """A blank age_death is reported as not_empty."""
    df = valid_frame()
    df["age_death"] = [blank]
    with pytest.raises(
        ADTDataValidationError,
        match="'pathology', column 'age_death'.*not_empty",
    ):
        validate_inputs({"pathology": df})


def test_non_numeric_age_death_fails() -> None:
    """A non-numeric age_death is reported as numeric."""
    df = valid_frame()
    df["age_death"] = ["4 months"]
    with pytest.raises(
        ADTDataValidationError,
        match="'pathology', column 'age_death'.*numeric",
    ):
        validate_inputs({"pathology": df})


def test_negative_age_death_fails() -> None:
    """A negative age_death is reported as non_negative."""
    df = valid_frame()
    df["age_death"] = [-1]
    with pytest.raises(
        ADTDataValidationError,
        match="'pathology', column 'age_death'.*non_negative",
    ):
        validate_inputs({"pathology": df})
