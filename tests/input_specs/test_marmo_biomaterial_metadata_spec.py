"""Tests for the marmo_biomaterial_metadata input spec."""

import pandas as pd

from agoradatatools.etl.validate import validate_inputs


def test_blank_collectionageunits_is_allowed(
    valid_frames: dict[str, pd.DataFrame]
) -> None:
    """collectionageunits may be blank; the transform interprets empty units."""
    df = valid_frames["marmo_biomaterial_metadata"]
    df["collectionageunits"] = ["months", ""]
    validate_inputs({"marmo_biomaterial_metadata": df})
