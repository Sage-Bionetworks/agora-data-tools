"""Tests for the protein_de_file input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed protein differential-expression row."""
    return pd.DataFrame(
        {
            "protein_id": ["Gnai3|P27144"],
            "diff": [0.5],
            "padj": [0.01],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"protein_de_file": valid_frame()})


def test_empty_file_with_headers_fails() -> None:
    """A header-only file is rejected as empty."""
    with pytest.raises(
        ADTDataValidationError, match="In dataset 'protein_de_file': is empty"
    ):
        validate_inputs({"protein_de_file": valid_frame().iloc[:0]})
