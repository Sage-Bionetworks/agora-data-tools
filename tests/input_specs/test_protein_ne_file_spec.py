"""Tests for the protein_ne_file input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """Wide proteomics file: individualid plus one abundance column per protein."""
    return pd.DataFrame(
        {
            "individualid": ["12345"],
            "Gnai3|P27144": [10.2],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"protein_ne_file": valid_frame()})


def test_empty_file_with_headers_fails() -> None:
    """A header-only file is rejected as empty."""
    with pytest.raises(
        ADTDataValidationError, match="In dataset 'protein_ne_file': is empty"
    ):
        validate_inputs({"protein_ne_file": valid_frame().iloc[:0]})
