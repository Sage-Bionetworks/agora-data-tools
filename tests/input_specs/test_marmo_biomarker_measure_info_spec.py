"""Tests for the marmo_biomarker_measure_info input spec."""

import pandas as pd

from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed measure-info row with a blank units value."""
    return pd.DataFrame(
        {
            "result_column": ["ab42_ab40_ratio"],
            "evidence_type": ["A-beta 42/40 ratio"],
            "units": [""],
            "display_order": [3],
        }
    )


def test_valid_frame_passes() -> None:
    """units may be blank, so the valid frame leaves it empty on purpose."""
    validate_inputs({"marmo_biomarker_measure_info": valid_frame()})
