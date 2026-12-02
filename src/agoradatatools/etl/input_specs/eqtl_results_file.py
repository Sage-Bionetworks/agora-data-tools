"""Input spec for eqtl_results_file. Read by transform_eqtl_results."""

import pandas as pd

from agoradatatools.etl.validation_utils import (
    InputSpec,
    MatchesRegexRule,
    NotEmptyRule,
    NumericRule,
    raise_on_duplicate_keys,
)

COLUMNS = [
    "chr",
    "start",
    "end",
    "variant_id",
    "non_assessed_allele",
    "assessed_allele",
    "target_gene",
    "beta",
    "p_value",
]

RULES = {column: [NotEmptyRule()] for column in COLUMNS}
RULES["start"] = [NotEmptyRule(), NumericRule()]
RULES["end"] = [NotEmptyRule(), NumericRule()]
RULES["beta"] = [NotEmptyRule(), NumericRule()]
RULES["p_value"] = [NotEmptyRule(), NumericRule()]
RULES["variant_id"] = [NotEmptyRule(), MatchesRegexRule(value=r"^rs\d+(;rs\d+)*$")]


def _span_is_one_base(df: pd.DataFrame) -> None:
    """Reject rows where end minus start is not 1."""
    start = pd.to_numeric(df["start"], errors="coerce")
    end = pd.to_numeric(df["end"], errors="coerce")
    if ((end - start) != 1).any():
        raise ValueError("end - start must equal 1")


def _p_value_in_unit_interval(df: pd.DataFrame) -> None:
    """Reject p_value that is not greater than 0 and at most 1."""
    p_value = pd.to_numeric(df["p_value"], errors="coerce")
    if (~((p_value > 0) & (p_value <= 1))).any():
        raise ValueError("p_value must be greater than 0 and at most 1")


CHECKS = [
    _span_is_one_base,
    _p_value_in_unit_interval,
    lambda df: raise_on_duplicate_keys(
        df,
        ["variant_id", "target_gene"],
        "eqtl results file has duplicate (variant_id, target_gene) rows",
    ),
]

SPEC = InputSpec(
    required_columns=COLUMNS,
    column_rules=RULES,
    checks=CHECKS,
)
