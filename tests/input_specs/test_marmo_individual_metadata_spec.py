"""Tests for the marmo_individual_metadata input spec."""

import pandas as pd

from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed individual metadata row."""
    return pd.DataFrame(
        {
            "individualid": ["IND001"],
            "genotype": ["PSEN1-M146V_carrier"],
            "sex": ["female"],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"marmo_individual_metadata": valid_frame()})
