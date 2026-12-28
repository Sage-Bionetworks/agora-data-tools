"""Tests for the rna_de_file input spec."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import validate_inputs


def test_empty_file_with_headers_fails(valid_frames: dict[str, pd.DataFrame]) -> None:
    """A header-only file is rejected as empty."""
    with pytest.raises(
        ADTDataValidationError, match="In dataset 'rna_de_file': is empty"
    ):
        validate_inputs({"rna_de_file": valid_frames["rna_de_file"].iloc[:0]})


@pytest.mark.parametrize("bad_age", ["6months", "1 year", ""])
def test_age_must_match_n_months(
    bad_age: str, valid_frames: dict[str, pd.DataFrame]
) -> None:
    """An age that is not N months fails the age regex."""
    df = valid_frames["rna_de_file"]
    df["age"] = [bad_age]
    with pytest.raises(ADTDataValidationError, match="'rna_de_file', column 'age'"):
        validate_inputs({"rna_de_file": df})
