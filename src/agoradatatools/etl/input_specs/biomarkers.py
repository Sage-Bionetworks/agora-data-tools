"""Input spec for biomarkers.

Read by model_details and immunohisto_transform. Those rename model to name,
type to evidence_type, measurement to value, and age_death to age; the spec
uses the source names. age_death is still a number here; the transform appends
months later.
"""

from agoradatatools.etl.validation_utils import (
    InputSpec,
    NonNegativeRule,
    NotEmptyRule,
    NumericRule,
    OneOfRule,
)

COLUMNS = [
    "model",
    "type",
    "measurement",
    "units",
    "age_death",
    "tissue",
    "sex",
    "genotype",
    "individual_id",
]

RULES = {
    "model": [NotEmptyRule()],
    "type": [NotEmptyRule()],
    "units": [NotEmptyRule()],
    "age_death": [NotEmptyRule(), NumericRule(), NonNegativeRule()],
    "tissue": [NotEmptyRule(), OneOfRule({"cerebral cortex", "hippocampus", "plasma"})],
    "sex": [OneOfRule({"female", "male"})],
}

SPEC = InputSpec(
    required_columns=COLUMNS,
    column_rules=RULES,
)
