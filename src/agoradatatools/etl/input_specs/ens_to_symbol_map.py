"""Input spec for ens_to_symbol_map. Read by transform_eqtl_results."""

from agoradatatools.etl.validation_utils import (
    InputSpec,
    NotEmptyRule,
    NumericRule,
    UniqueRule,
)

COLUMNS = [
    "ensembl_gene_id",
    "hgnc_symbol",
    "chromosome_name",
    "start_position",
    "end_position",
]

RULES = {
    "ensembl_gene_id": [NotEmptyRule(), UniqueRule()],
    "hgnc_symbol": [NotEmptyRule(), UniqueRule()],
    "chromosome_name": [NotEmptyRule()],
    "start_position": [NotEmptyRule(), NumericRule()],
    "end_position": [NotEmptyRule(), NumericRule()],
}

SPEC = InputSpec(
    required_columns=COLUMNS,
    column_rules=RULES,
)
