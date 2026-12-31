"""Input spec for variant_maf. Read by transform_eqtl_results."""

from agoradatatools.etl.validation_utils import (
    InputSpec,
    NonNegativeRule,
    NotEmptyRule,
    NumericRule,
    UniqueRule,
)

COLUMNS = [
    "variant_id",
    "maf",
]

RULES = {
    "variant_id": [NotEmptyRule(), UniqueRule()],
    "maf": [NotEmptyRule(), NumericRule(), NonNegativeRule()],
}

SPEC = InputSpec(
    required_columns=COLUMNS,
    column_rules=RULES,
)
