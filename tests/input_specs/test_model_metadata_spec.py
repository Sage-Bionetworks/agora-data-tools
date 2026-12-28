"""Tests for the model_metadata input spec."""

import pandas as pd

from agoradatatools.etl.validate import validate_inputs


def valid_frame() -> pd.DataFrame:
    """One well-formed model metadata row."""
    return pd.DataFrame(
        {
            "model": ["3xTg-AD"],
            "matched_controls": ["B6129"],
            "model_type": ["Familial AD"],
            "contributing_group": ["UCI"],
            "study_synid": ["syn22964685"],
            "rrid": ["MMRRC_034830-JAX"],
            "jax_id": ["004807"],
            "alzforum_id": ["3xtg"],
            "genotype": ["B6;129-Tg"],
            "aliases": ["3xTg"],
            "transcriptomics": [True],
            "transcriptomics_url_categories_value": ["RNA"],
            "transcriptomics_url_models_value": [""],
            "disease_correlation": [False],
            "pathology": [True],
            "biomarkers": [True],
            "proteomics": [False],
            "proteomics_url_categories_value": [""],
            "proteomics_url_models_value": [""],
        }
    )


def test_valid_frame_passes() -> None:
    """A well-formed row satisfies the spec."""
    validate_inputs({"model_metadata": valid_frame()})
