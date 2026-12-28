"""Tests for the uniprot_ensembl_map input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def test_human_ensembl_id_is_allowed(valid_frames: dict[str, pd.DataFrame]) -> None:
    """A human ENSG id is accepted by the ENS(MUS)?G regex.

    A mouse ENSMUSG id is already covered by test_valid_frame_passes.
    """
    df = valid_frames["uniprot_ensembl_map"]
    df["ensembl_gene_id"] = ["ENSG00000142192"]
    validate_inputs({"uniprot_ensembl_map": df})


def test_non_ensembl_id_fails_regex(valid_frames: dict[str, pd.DataFrame]) -> None:
    """A transcript id fails the gene-id regex."""
    df = valid_frames["uniprot_ensembl_map"]
    df["ensembl_gene_id"] = ["ENSMUST00000000001"]
    with pytest.raises(
        ADTDataValidationError,
        match="'uniprot_ensembl_map', column 'ensembl_gene_id'.*matches_regex",
    ):
        validate_inputs({"uniprot_ensembl_map": df})
