"""Tests for the load2_harmonized_metadata input spec."""

import pandas as pd

from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed LOAD2 metadata row."""
    return pd.DataFrame(
        {
            "individualid": ["12345"],
            "sex": ["female"],
            "agedeath": ["12 months"],
            "genotype": ["LOAD2_carrier"],
            "tissue": ["hippocampus"],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"load2_harmonized_metadata": valid_frame()})
