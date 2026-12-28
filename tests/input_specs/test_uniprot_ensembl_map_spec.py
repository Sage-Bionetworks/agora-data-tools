"""Tests for the uniprot_ensembl_map input spec."""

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
