"""Input spec for marmo_individual_metadata.

Read by transform_marmo_details.
"""

from agoradatatools.etl.validation_utils import (
    InputSpec,
    NotEmptyRule,
    OneOfRule,
    UniqueRule,
)

COLUMNS = [
    "individualid",
    "genotype",
    "sex",
]

RULES = {
    "individualid": [NotEmptyRule(), UniqueRule()],
    "genotype": [NotEmptyRule()],
    "sex": [NotEmptyRule(), OneOfRule({"female", "male"})],
}

SPEC = InputSpec(
    required_columns=COLUMNS,
    column_rules=RULES,
)
