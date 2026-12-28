"""Tests for the protein_de_file input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def test_empty_file_with_headers_fails(valid_frames: dict[str, pd.DataFrame]) -> None:
    """A header-only file is rejected as empty."""
    with pytest.raises(
        ADTDataValidationError, match="In dataset 'protein_de_file': is empty"
    ):
        validate_inputs({"protein_de_file": valid_frames["protein_de_file"].iloc[:0]})
