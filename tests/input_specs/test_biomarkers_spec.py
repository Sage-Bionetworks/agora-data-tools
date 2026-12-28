"""Tests for the biomarkers input spec."""

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed biomarkers row."""
    return pd.DataFrame(
        {
            "model": ["5xFAD"],
            "type": ["Plasma Biomarkers"],
            "measurement": [1.5],
            "units": ["pg/mL"],
            "age_death": [4],
            "tissue": ["plasma"],
            "sex": ["female"],
            "genotype": ["5xFAD_carrier"],
            "individual_id": ["12345"],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed biomarkers row satisfies the spec."""
    validate_inputs({"biomarkers": valid_frame()})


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
        match=f"'biomarkers', column '{column}'.*not_empty",
    ):
        validate_inputs({"biomarkers": df})


@pytest.mark.parametrize("sex", ["female", "male"])
def test_valid_sex_passes(sex: str) -> None:
    """Allowed lowercase sex values pass."""
    df = valid_frame()
    df["sex"] = [sex]
    validate_inputs({"biomarkers": df})


@pytest.mark.parametrize("bad_sex", ["Female", "unknown", ""])
def test_invalid_sex_fails_one_of(bad_sex: str) -> None:
    """An unexpected sex value is reported as one_of."""
    df = valid_frame()
    df["sex"] = [bad_sex]
    with pytest.raises(
        ADTDataValidationError,
        match="'biomarkers', column 'sex'.*one_of",
    ):
        validate_inputs({"biomarkers": df})


@pytest.mark.parametrize("tissue", ["cerebral cortex", "hippocampus", "plasma"])
def test_valid_tissue_passes(tissue: str) -> None:
    """Allowed lowercase tissue values pass."""
    df = valid_frame()
    df["tissue"] = [tissue]
    validate_inputs({"biomarkers": df})


@pytest.mark.parametrize("bad_tissue", ["Plasma", "liver"])
def test_invalid_tissue_fails_one_of(bad_tissue: str) -> None:
    """An unexpected tissue value is reported as one_of."""
    df = valid_frame()
    df["tissue"] = [bad_tissue]
    with pytest.raises(
        ADTDataValidationError,
        match="'biomarkers', column 'tissue'.*one_of",
    ):
        validate_inputs({"biomarkers": df})


@pytest.mark.parametrize("blank", ["", None, np.nan])
def test_blank_age_death_fails_not_empty(blank: str | float | None) -> None:
    """A blank age_death is reported as not_empty."""
    df = valid_frame()
    df["age_death"] = [blank]
    with pytest.raises(
        ADTDataValidationError,
        match="'biomarkers', column 'age_death'.*not_empty",
    ):
        validate_inputs({"biomarkers": df})


def test_non_numeric_age_death_fails() -> None:
    """A non-numeric age_death is reported as numeric."""
    df = valid_frame()
    df["age_death"] = ["4 months"]
    with pytest.raises(
        ADTDataValidationError,
        match="'biomarkers', column 'age_death'.*numeric",
    ):
        validate_inputs({"biomarkers": df})


def test_negative_age_death_fails() -> None:
    """A negative age_death is reported as non_negative."""
    df = valid_frame()
    df["age_death"] = [-1]
    with pytest.raises(
        ADTDataValidationError,
        match="'biomarkers', column 'age_death'.*non_negative",
    ):
        validate_inputs({"biomarkers": df})
