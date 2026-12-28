"""Tests for the marmo_genotype_label_map input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def test_duplicate_model_genotype_fails(valid_frames: dict[str, pd.DataFrame]) -> None:
    """A repeated (model, genotype) pair is rejected."""
    df = pd.concat([valid_frames["marmo_genotype_label_map"]] * 2, ignore_index=True)
    with pytest.raises(
        ADTDataValidationError,
        match="duplicate \\(model, genotype\\)",
    ):
        validate_inputs({"marmo_genotype_label_map": df})
