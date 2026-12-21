"""Input spec for disease_correlation_results. Read by disease_correlation."""

from agoradatatools.etl.validation_utils import InputSpec, reject_empty_dataframe

COLUMNS = [
    "cluster",
    "module",
    "mouse_model",
    "sex",
    "age",
    "correlation",
    "adjusted_p_value",
]

CHECKS = [reject_empty_dataframe]

SPEC = InputSpec(
    required_columns=COLUMNS,
    checks=CHECKS,
)
