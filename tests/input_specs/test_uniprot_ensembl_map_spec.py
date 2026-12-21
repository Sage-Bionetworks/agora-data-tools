"""Tests for the uniprot_ensembl_map input spec."""

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed UniProt-to-Ensembl row."""
    return pd.DataFrame(
        {
            "uniprot_id": ["P00001"],
            "ensembl_gene_id": ["ENSMUSG00000000001"],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"uniprot_ensembl_map": valid_frame()})


def test_empty_file_with_headers_fails() -> None:
    """A header-only file is rejected as empty."""
    with pytest.raises(
        ADTDataValidationError, match="In dataset 'uniprot_ensembl_map': is empty"
    ):
        validate_inputs({"uniprot_ensembl_map": valid_frame().iloc[:0]})


@pytest.mark.parametrize("column", ["uniprot_id", "ensembl_gene_id"])
@pytest.mark.parametrize("blank", ["", None, np.nan])
def test_blank_value_fails_not_empty(column: str, blank: str | float | None) -> None:
    """A blank in either required column is reported as not_empty."""
    df = valid_frame()
    df[column] = [blank]
    with pytest.raises(
        ADTDataValidationError,
        match=f"'uniprot_ensembl_map', column '{column}'.*not_empty",
    ):
        validate_inputs({"uniprot_ensembl_map": df})


def test_human_ensembl_id_is_allowed() -> None:
    """A human ENSG id is accepted by the ENS(MUS)?G regex.

    A mouse ENSMUSG id is already covered by test_valid_frame_passes.
    """
    df = valid_frame()
    df["ensembl_gene_id"] = ["ENSG00000142192"]
    validate_inputs({"uniprot_ensembl_map": df})


def test_non_ensembl_id_fails_regex() -> None:
    """A transcript id fails the gene-id regex."""
    df = valid_frame()
    df["ensembl_gene_id"] = ["ENSMUST00000000001"]
    with pytest.raises(
        ADTDataValidationError,
        match="'uniprot_ensembl_map', column 'ensembl_gene_id'.*matches_regex",
    ):
        validate_inputs({"uniprot_ensembl_map": df})
