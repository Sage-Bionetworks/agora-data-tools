"""Tests for the eqtl_results_file input spec."""

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.input_specs.eqtl_results_file import COLUMNS
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed eqtl results row."""
    return pd.DataFrame(
        {
            "chr": ["1"],
            "start": [100],
            "end": [101],
            "variant_id": ["rs1"],
            "non_assessed_allele": ["A"],
            "assessed_allele": ["G"],
            "target_gene": ["GENEA"],
            "beta": [0.5],
            "p_value": [0.01],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"eqtl_results_file": valid_frame()})


def test_compound_rsid_passes() -> None:
    """A semicolon-separated rsID matches the variant_id regex."""
    df = valid_frame()
    df["variant_id"] = ["rs1;rs2"]
    validate_inputs({"eqtl_results_file": df})


def test_p_value_of_one_passes() -> None:
    """A p_value of 1 is accepted."""
    df = valid_frame()
    df["p_value"] = [1]
    validate_inputs({"eqtl_results_file": df})


def test_p_value_of_zero_passes() -> None:
    """A p_value of 0 is accepted."""
    df = valid_frame()
    df["p_value"] = [0]
    validate_inputs({"eqtl_results_file": df})


@pytest.mark.parametrize("column", COLUMNS)
@pytest.mark.parametrize("blank", ["", None, np.nan])
def test_blank_value_fails_not_empty(column: str, blank: str | float | None) -> None:
    """A blank in any required column is reported as not_empty."""
    df = valid_frame()
    df[column] = [blank]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'eqtl_results_file', column '{column}'.*not_empty",
    ):
        validate_inputs({"eqtl_results_file": df})


@pytest.mark.parametrize("column", ["start", "end", "beta", "p_value"])
def test_non_numeric_value_fails(column: str) -> None:
    """A non-numeric value in a numeric column is reported as numeric."""
    df = valid_frame()
    df[column] = ["not-a-number"]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'eqtl_results_file', column '{column}'.*numeric",
    ):
        validate_inputs({"eqtl_results_file": df})


def test_invalid_variant_id_fails_regex() -> None:
    """A variant_id that is not an rsID fails the regex."""
    df = valid_frame()
    df["variant_id"] = ["chr1:100"]
    with pytest.raises(
        ADTDataValidationError,
        match="'eqtl_results_file', column 'variant_id'.*matches_regex",
    ):
        validate_inputs({"eqtl_results_file": df})


def test_span_not_one_fails() -> None:
    """A row whose end minus start is not 1 is rejected."""
    df = valid_frame()
    df["end"] = [102]
    with pytest.raises(
        ADTDataValidationError,
        match="end - start must equal 1",
    ):
        validate_inputs({"eqtl_results_file": df})


@pytest.mark.parametrize("p_value", [1.1, -0.01])
def test_p_value_outside_unit_interval_fails(p_value: float) -> None:
    """A p_value greater than 1 or negative is rejected."""
    df = valid_frame()
    df["p_value"] = [p_value]
    with pytest.raises(
        ADTDataValidationError,
        match="p_value must be at least 0 and at most 1",
    ):
        validate_inputs({"eqtl_results_file": df})


def test_duplicate_variant_gene_fails() -> None:
    """A repeated (variant_id, target_gene) pair is rejected."""
    df = pd.concat([valid_frame()] * 2, ignore_index=True)
    with pytest.raises(
        ADTDataValidationError,
        match="duplicate \\(variant_id, target_gene\\)",
    ):
        validate_inputs({"eqtl_results_file": df})


def test_same_variant_with_two_genes_is_allowed() -> None:
    """The same variant may associate with two genes."""
    df = pd.concat([valid_frame()] * 2, ignore_index=True)
    df["target_gene"] = ["GENEA", "GENEB"]
    validate_inputs({"eqtl_results_file": df})
