"""Tests for the marmo_genotype_label_map input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed marmoset genotype label map row."""
    return pd.DataFrame(
        {
            "model": ["PSEN1-M146V"],
            "genotype": ["PSEN1-M146V_carrier"],
            "display_label": ["PSEN1-M146V"],
            "result_order": [1],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"marmo_genotype_label_map": valid_frame()})


def test_duplicate_model_genotype_fails() -> None:
    """A repeated (model, genotype) pair is rejected."""
    df = pd.concat([valid_frame()] * 2, ignore_index=True)
    with pytest.raises(
        ADTDataValidationError,
        match="duplicate \\(model, genotype\\)",
    ):
        validate_inputs({"marmo_genotype_label_map": df})
