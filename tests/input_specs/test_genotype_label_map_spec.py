"""Tests for the genotype_label_map input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


@pytest.mark.parametrize("column", ["model_group", "model_type"])
def test_model_must_map_to_one_value(
    column: str, valid_frames: dict[str, pd.DataFrame]
) -> None:
    """One model mapping to two values of model_group or model_type fails."""
    df = pd.concat([valid_frames["genotype_label_map"]] * 2, ignore_index=True)
    # Distinct genotypes so the duplicate (model, genotype) check does not fire first.
    df["genotype"] = ["g1", "g2"]
    df[column] = ["a", "b"]
    with pytest.raises(
        ADTDataValidationError,
        match=f"In dataset 'genotype_label_map'.*multiple {column} values",
    ):
        validate_inputs({"genotype_label_map": df})


def test_duplicate_model_genotype_fails(valid_frames: dict[str, pd.DataFrame]) -> None:
    """A repeated (model, genotype) pair is rejected."""
    df = pd.concat([valid_frames["genotype_label_map"]] * 2, ignore_index=True)
    with pytest.raises(
        ADTDataValidationError,
        match="duplicate \\(model, genotype\\)",
    ):
        validate_inputs({"genotype_label_map": df})


def test_shared_control_genotype_across_models_is_allowed(
    valid_frames: dict[str, pd.DataFrame]
) -> None:
    """The same genotype string may appear under two models."""
    df = pd.concat([valid_frames["genotype_label_map"]] * 2, ignore_index=True)
    df["model"] = ["m1", "m2"]
    df["model_group"] = ["g1", "g2"]
    validate_inputs({"genotype_label_map": df})
