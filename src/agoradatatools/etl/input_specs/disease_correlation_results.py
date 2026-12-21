"""Input spec for disease_correlation_results. Read by disease_correlation."""

from agoradatatools.etl.validation_utils import (
    InputSpec,
    MatchesRegexRule,
    NonNegativeRule,
    NotEmptyRule,
    NumericRule,
)

COLUMNS = [
    "cluster",
    "module",
    "mouse_model",
    "sex",
    "age",
    "correlation",
    "adjusted_p_value",
]

# MatchesRegexRule skips nulls, so NotEmptyRule is needed to reject a missing age.
RULES = {
    "age": [NotEmptyRule(), MatchesRegexRule(value=r"\d+ months$")],
    "correlation": [NumericRule()],
    "adjusted_p_value": [NumericRule(), NonNegativeRule()],
}

SPEC = InputSpec(
    required_columns=COLUMNS,
    column_rules=RULES,
)
