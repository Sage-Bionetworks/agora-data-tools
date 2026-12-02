"""Tests for the ens_to_symbol_map input spec."""

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.input_specs.ens_to_symbol_map import COLUMNS
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed gene map row."""
    return pd.DataFrame(
        {
            "ensembl_gene_id": ["ENSG00000000001"],
            "hgnc_symbol": ["GENEA"],
            "chromosome_name": ["1"],
            "start_position": [10],
            "end_position": [20],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"ens_to_symbol_map": valid_frame()})


def test_non_numeric_chromosome_passes() -> None:
    """A chromosome name such as X is accepted."""
    df = valid_frame()
    df["chromosome_name"] = ["X"]
    validate_inputs({"ens_to_symbol_map": df})


@pytest.mark.parametrize("column", COLUMNS)
@pytest.mark.parametrize("blank", ["", None, np.nan])
def test_blank_value_fails_not_empty(column: str, blank: str | float | None) -> None:
    """A blank in any required column is reported as not_empty."""
    df = valid_frame()
    df[column] = [blank]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'ens_to_symbol_map', column '{column}'.*not_empty",
    ):
        validate_inputs({"ens_to_symbol_map": df})


@pytest.mark.parametrize("column", ["start_position", "end_position"])
def test_non_numeric_position_fails(column: str) -> None:
    """A non-numeric start or end position is reported as numeric."""
    df = valid_frame()
    df[column] = ["ten"]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'ens_to_symbol_map', column '{column}'.*numeric",
    ):
        validate_inputs({"ens_to_symbol_map": df})


@pytest.mark.parametrize("column", ["ensembl_gene_id", "hgnc_symbol"])
def test_duplicate_id_fails_unique(column: str) -> None:
    """A repeated ensembl_gene_id or hgnc_symbol is reported as unique."""
    df = pd.concat([valid_frame()] * 2, ignore_index=True)
    other = "hgnc_symbol" if column == "ensembl_gene_id" else "ensembl_gene_id"
    df[other] = ["a", "b"]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'ens_to_symbol_map', column '{column}'.*unique",
    ):
        validate_inputs({"ens_to_symbol_map": df})
