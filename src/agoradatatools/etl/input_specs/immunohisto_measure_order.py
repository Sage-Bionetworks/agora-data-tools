"""Input spec for immunohisto_measure_order.

Read by model_details and immunohisto_transform. read_yaml_into_df emits key
and items; those are renamed to dataset_name and evidence_type later.
"""

from agoradatatools.etl.validation_utils import (
    InputSpec,
    NotEmptyRule,
    reject_empty_dataframe,
)

COLUMNS = [
    "key",
    "items",
]

RULES = {
    "key": [NotEmptyRule()],
    "items": [NotEmptyRule()],
}

CHECKS = [reject_empty_dataframe]

SPEC = InputSpec(
    required_columns=COLUMNS,
    column_rules=RULES,
    checks=CHECKS,
)
