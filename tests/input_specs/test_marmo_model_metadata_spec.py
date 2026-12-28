"""Tests for the marmo_model_metadata input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def test_blank_model_type_and_study_synid_are_allowed(
    valid_frames: dict[str, pd.DataFrame]
) -> None:
    """model_type and study_synid may be blank."""
    df = valid_frames["marmo_model_metadata"]
    df["model_type"] = [""]
    df["study_synid"] = [""]
    validate_inputs({"marmo_model_metadata": df})


def test_non_marmoset_ensembl_gene_id_fails(
    valid_frames: dict[str, pd.DataFrame]
) -> None:
    """A human ENSG id fails the marmoset ENSCJAG regex."""
    df = valid_frames["marmo_model_metadata"]
    df["ensembl_gene_id"] = ["ENSG00000000001"]
    with pytest.raises(
        ADTDataValidationError,
        match="'marmo_model_metadata', column 'ensembl_gene_id'.*matches_regex",
    ):
        validate_inputs({"marmo_model_metadata": df})


@pytest.mark.parametrize("column", ["model_type", "study_synid"])
def test_model_must_map_to_one_value(
    column: str, valid_frames: dict[str, pd.DataFrame]
) -> None:
    """One model mapping to two values of model_type or study_synid fails."""
    df = pd.concat([valid_frames["marmo_model_metadata"]] * 2, ignore_index=True)
    df["modified_gene"] = ["PSEN1", "APP"]
    df[column] = ["a", "b"]
    with pytest.raises(
        ADTDataValidationError,
        match=f"In dataset 'marmo_model_metadata'.*multiple {column} values",
    ):
        validate_inputs({"marmo_model_metadata": df})
