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
            "tissue": ["Plasma"],
            "sex": ["female"],
            "genotype": ["5xFAD_carrier"],
            "individual_id": ["12345"],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed biomarkers row satisfies the spec."""
    validate_inputs({"biomarkers": valid_frame()})


def test_empty_file_with_headers_fails() -> None:
    """A header-only file is rejected as empty."""
    with pytest.raises(
        ADTDataValidationError, match="In dataset 'biomarkers': is empty"
    ):
        validate_inputs({"biomarkers": valid_frame().iloc[:0]})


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
