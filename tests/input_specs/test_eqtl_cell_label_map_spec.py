"""Tests for the eqtl_cell_label_map input spec."""

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.input_specs.eqtl_cell_label_map import COLUMNS
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed cell type label row."""
    return pd.DataFrame(
        {
            "cell_type_id": ["astro"],
            "cell_class": ["Astrocyte"],
            "cell_class_short": ["Astro"],
            "cell_subclass": ["Astrocyte"],
            "cell_subclass_short": ["Astro"],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"eqtl_cell_label_map": valid_frame()})


@pytest.mark.parametrize("column", COLUMNS)
@pytest.mark.parametrize("blank", ["", None, np.nan])
def test_blank_value_fails_not_empty(column: str, blank: str | float | None) -> None:
    """A blank in any required column is reported as not_empty."""
    df = valid_frame()
    df[column] = [blank]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'eqtl_cell_label_map', column '{column}'.*not_empty",
    ):
        validate_inputs({"eqtl_cell_label_map": df})


def test_duplicate_cell_type_id_fails() -> None:
    """A repeated cell_type_id is reported as unique."""
    df = pd.concat([valid_frame()] * 2, ignore_index=True)
    with pytest.raises(
        ADTDataValidationError,
        match="'eqtl_cell_label_map', column 'cell_type_id'.*unique",
    ):
        validate_inputs({"eqtl_cell_label_map": df})
