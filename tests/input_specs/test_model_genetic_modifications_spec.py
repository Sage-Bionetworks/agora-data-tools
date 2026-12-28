"""Tests for the model_genetic_modifications input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def test_mouse_only_allele_with_null_human_id_passes(
    valid_frames: dict[str, pd.DataFrame]
) -> None:
    """Human identifiers may be null on a mouse-only allele."""
    df = valid_frames["model_genetic_modifications"]
    df["human_gene_symbol"] = [None]
    df["human_ensembl_id"] = [None]
    validate_inputs({"model_genetic_modifications": df})


def test_human_ensembl_id_must_match_ensg(
    valid_frames: dict[str, pd.DataFrame]
) -> None:
    """A mouse Ensembl id in human_ensembl_id fails the ENSG regex."""
    df = valid_frames["model_genetic_modifications"]
    df["human_ensembl_id"] = ["ENSMUSG00000022892"]
    with pytest.raises(
        ADTDataValidationError,
        match="'model_genetic_modifications', column 'human_ensembl_id'.*matches_regex",
    ):
        validate_inputs({"model_genetic_modifications": df})


def test_mouse_ensembl_id_must_match_ensmusg(
    valid_frames: dict[str, pd.DataFrame]
) -> None:
    """A human Ensembl id in mouse_ensembl_id fails the ENSMUSG regex."""
    df = valid_frames["model_genetic_modifications"]
    df["mouse_ensembl_id"] = ["ENSG00000142192"]
    with pytest.raises(
        ADTDataValidationError,
        match="'model_genetic_modifications', column 'mouse_ensembl_id'.*matches_regex",
    ):
        validate_inputs({"model_genetic_modifications": df})
