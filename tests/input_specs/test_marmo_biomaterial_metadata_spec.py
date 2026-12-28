"""Tests for the marmo_biomaterial_metadata input spec."""

import pandas as pd

from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """Two well-formed biomaterial rows."""
    return pd.DataFrame(
        {
            "biomaterialid": ["BM001", "BM002"],
            "collectionage": [18, 24],
            "collectionageunits": ["months", "months"],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed frame satisfies the spec."""
    validate_inputs({"marmo_biomaterial_metadata": valid_frame()})


def test_blank_collectionageunits_is_allowed() -> None:
    """collectionageunits may be blank; the transform interprets empty units."""
    df = valid_frame()
    df["collectionageunits"] = ["months", ""]
    validate_inputs({"marmo_biomaterial_metadata": df})
