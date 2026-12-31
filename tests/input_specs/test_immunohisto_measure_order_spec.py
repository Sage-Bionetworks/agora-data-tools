"""Tests for the immunohisto_measure_order input spec."""

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed measure order row, as emitted by read_yaml_into_df."""
    return pd.DataFrame(
        {
            "key": ["pathology"],
            "items": ["Plaque Density"],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed measure order row, as emitted by read_yaml_into_df, satisfies the spec."""
    validate_inputs({"immunohisto_measure_order": valid_frame()})


@pytest.mark.parametrize("column", ["key", "items"])
@pytest.mark.parametrize("blank", ["", None, np.nan])
def test_blank_value_fails_not_empty(column: str, blank: str | float | None) -> None:
    """A blank key or items value is reported as not_empty."""
    df = valid_frame()
    df[column] = [blank]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'immunohisto_measure_order', column '{column}'.*not_empty",
    ):
        validate_inputs({"immunohisto_measure_order": df})
