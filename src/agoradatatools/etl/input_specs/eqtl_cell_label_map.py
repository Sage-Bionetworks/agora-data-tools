"""Input spec for eqtl_cell_label_map. Read by transform_eqtl_results."""

from agoradatatools.etl.validation_utils import InputSpec, NotEmptyRule, UniqueRule

COLUMNS = [
    "cell_type_id",
    "cell_class",
    "cell_class_short",
    "cell_subclass",
    "cell_subclass_short",
]

RULES = {column: [NotEmptyRule()] for column in COLUMNS}
RULES["cell_type_id"] = [NotEmptyRule(), UniqueRule()]

SPEC = InputSpec(
    required_columns=COLUMNS,
    column_rules=RULES,
)
