"""Tests that run on every input spec.

Tests for behavior specific to one spec are in test_<name>_spec.py.
"""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl import input_specs
from agoradatatools.etl.validate import INPUT_SPECS, load_input_specs, validate_inputs
from agoradatatools.etl.validation_utils import ColumnRule, InputSpec

# Rule name -> columns of values that each break that rule. Every rule type used
# by a real spec needs an entry.
FAILING_COLUMNS: dict[str, list[list]] = {
    "not_empty": [[""], [None], [np.nan]],
    "numeric": [["not_a_number"]],
    "non_negative": [[-1]],
    "one_of": [["not_an_allowed_value"]],
    "contains_substring": [["@@@"]],
    "matches_regex": [["@@@"]],
    "unique": [["same", "same"]],
}

# Spec -> column -> rules it must have. Rules with a value are (rule name, value).
# Maintained by hand on purpose: the generic failing-value test gets its cases from
# the specs, so this table is what catches a rule being removed or changed.
EXPECTED_RULES: dict[str, dict[str, set]] = {
    "biomarkers": {"age_death": {"not_empty", "numeric", "non_negative"}},
    "genotype_label_map": {
        "model": {"not_empty"},
        "model_group": {"not_empty"},
        "display_label": {"not_empty"},
        "genotype": {"not_empty"},
        "result_order": {"not_empty", "numeric"},
        "model_type": {"not_empty"},
    },
    "immunohisto_measure_order": {"key": {"not_empty"}, "items": {"not_empty"}},
    "load2_harmonized_metadata": {
        "individualid": {"not_empty"},
        "genotype": {"not_empty"},
    },
    "marmo_biomarker_measure_info": {
        "result_column": {"not_empty"},
        "evidence_type": {"not_empty"},
        "display_order": {"not_empty", "numeric", "non_negative"},
    },
    "marmo_biomaterial_metadata": {
        "biomaterialid": {"unique"},
        "collectionage": {"numeric", "non_negative"},
    },
    "marmo_genotype_label_map": {
        "model": {"not_empty"},
        "genotype": {"not_empty"},
        "display_label": {"not_empty"},
        "result_order": {"not_empty", "numeric", "non_negative"},
    },
    "marmo_individual_metadata": {
        "individualid": {"not_empty"},
        "genotype": {"not_empty"},
        "sex": {"not_empty"},
    },
    "marmo_model_metadata": {
        "model": {"not_empty"},
        "ensembl_gene_id": {"not_empty", ("matches_regex", r"^ENSCJAG\d+$")},
    },
    "marmo_results": {"biomaterialid": {"not_empty"}, "individualid": {"not_empty"}},
    "model_genetic_modifications": {
        "model": {"not_empty"},
        "mouse_gene_symbol": {"not_empty"},
        "mouse_ensembl_id": {"not_empty", ("matches_regex", r"^ENSMUSG[0-9]+$")},
        "allele": {"not_empty"},
        "allele_type": {"not_empty"},
        "mgi_allele_id": {"not_empty"},
        "human_ensembl_id": {("matches_regex", r"^ENSG[0-9]+$")},
    },
    "model_metadata": {"model": {"not_empty", "unique"}},
    "mouse_gene_metadata": {
        "ensembl_gene_id": {"not_empty", ("matches_regex", r"^ENS(MUS)?G[0-9]+$")},
    },
    "pathology": {"age_death": {"not_empty", "numeric", "non_negative"}},
    "protein_de_file": {
        "protein_id": {"not_empty", ("contains_substring", "|")},
        "diff": {"not_empty"},
    },
    "protein_ne_file": {"individualid": {"not_empty"}},
    "rna_de_file": {"age": {"not_empty", ("matches_regex", r"\d+ months$")}},
    "rna_ne_file": {
        "model": {"not_empty"},
        "age": {"not_empty", ("matches_regex", r"\d+ months$")},
    },
    "uniprot_ensembl_map": {
        "uniprot_id": {"not_empty"},
        "ensembl_gene_id": {"not_empty", ("matches_regex", r"^ENS(MUS)?G[0-9]+$")},
    },
}


def _describe_rule(rule: ColumnRule) -> str | tuple:
    """Return a rule in the form EXPECTED_RULES uses, ignoring the order of allowed values."""
    value = getattr(rule, "value", None)
    if value is None:
        return rule.rule
    return (rule.rule, value if isinstance(value, str) else frozenset(value))


class TestInputSpecRegistry:
    """Tests that every spec module is registered and well-formed."""

    def test_every_module_is_registered_under_its_own_name(self) -> None:
        """Package .py files (except __init__) match the keys load_input_specs returns."""
        package_dir = Path(input_specs.__file__).parent
        module_names = {
            path.stem for path in package_dir.glob("*.py") if path.name != "__init__.py"
        }
        assert module_names
        assert set(load_input_specs()) == module_names

    def test_every_spec_is_an_input_spec_with_required_columns(self) -> None:
        """Every registered SPEC is an InputSpec whose required_columns is a non-empty list."""
        for name, spec in load_input_specs().items():
            assert isinstance(spec, InputSpec), name
            assert isinstance(spec.required_columns, list), name
            assert spec.required_columns, name

    def test_column_rules_only_cover_required_columns(self) -> None:
        """Rule keys are a subset of required_columns, and every rule is a ColumnRule."""
        for name, spec in load_input_specs().items():
            assert set(spec.column_rules) <= set(spec.required_columns), name
            for column, rules in spec.column_rules.items():
                for rule in rules:
                    assert isinstance(rule, ColumnRule), (name, column)

    def test_checks_are_callable(self) -> None:
        """Every whole-frame check on a registered spec is callable."""
        for name, spec in load_input_specs().items():
            for check_fn in spec.checks:
                assert callable(check_fn), name

    def test_expression_shared_inputs_are_registered(self) -> None:
        """Every STATIC_INPUTS name on an expression transform has an input spec."""
        from agoradatatools.etl.transform import (
            protein_de_aggregate,
            protein_de_individual,
            rna_de_aggregate,
            rna_de_individual,
        )

        for module in (
            protein_de_aggregate,
            protein_de_individual,
            rna_de_aggregate,
            rna_de_individual,
        ):
            missing = module.STATIC_INPUTS - INPUT_SPECS.keys()
            assert not missing, (module.__name__, missing)


class TestInputSpecColumns:
    """Tests for the frames and required columns of every spec."""

    @pytest.mark.parametrize("name", sorted(INPUT_SPECS))
    def test_valid_frame_passes(
        self, name: str, valid_frames: dict[str, pd.DataFrame]
    ) -> None:
        """Every spec has an example in valid_frames that satisfies it."""
        assert name in valid_frames, f"Add a valid_frames entry for {name}"
        validate_inputs({name: valid_frames[name]})

    @pytest.mark.parametrize(
        "name, missing_column",
        [
            (name, column)
            for name in sorted(INPUT_SPECS)
            for column in INPUT_SPECS[name].required_columns
        ],
    )
    def test_every_required_column_is_reported_when_missing(
        self, name: str, missing_column: str
    ) -> None:
        """Dropping any required column of any real spec fails with that column named."""
        df = pd.DataFrame(
            {
                column: ["x"]
                for column in INPUT_SPECS[name].required_columns
                if column != missing_column
            }
        )
        with pytest.raises(
            ADTDataValidationError,
            match=f"Missing required columns in {name}.*{missing_column}",
        ):
            validate_inputs({name: df})

    # Listed by hand so that removing the check from a spec fails this test.
    @pytest.mark.parametrize(
        "name", ["protein_de_file", "protein_ne_file", "rna_de_file", "rna_ne_file"]
    )
    def test_empty_data_file_is_rejected(
        self, name: str, valid_frames: dict[str, pd.DataFrame]
    ) -> None:
        """A data file with headers but no rows is rejected as empty."""
        with pytest.raises(
            ADTDataValidationError, match=f"In dataset '{name}': is empty"
        ):
            validate_inputs({name: valid_frames[name].iloc[:0]})


class TestInputSpecColumnRules:
    """Registry-wide tests for the column rules on every real input spec."""

    @pytest.mark.parametrize(
        "name, column, rule_name, values",
        [
            (name, column, rule.rule, values)
            for name in sorted(INPUT_SPECS)
            for column, rules in INPUT_SPECS[name].column_rules.items()
            for rule in rules
            for values in FAILING_COLUMNS.get(rule.rule, [None])
        ],
    )
    def test_every_column_rule_rejects_a_failing_value(
        self, name: str, column: str, rule_name: str, values: list | None
    ) -> None:
        """A value that breaks a rule is reported with its spec, column and rule.

        The placeholder values in other columns may break their own rules. Only the
        message for this column and rule is checked.
        """
        assert values is not None, f"Add a FAILING_COLUMNS entry for {rule_name}"
        df = pd.DataFrame(
            {col: ["x"] * len(values) for col in INPUT_SPECS[name].required_columns}
        )
        df[column] = values
        with pytest.raises(
            ADTDataValidationError,
            match=f"'{name}', column '{column}': .* violate rule '{rule_name}'",
        ):
            validate_inputs({name: df})

    @pytest.mark.parametrize("name", sorted(INPUT_SPECS.keys() | EXPECTED_RULES.keys()))
    def test_column_rules_match_expected(self, name: str) -> None:
        """Each spec has exactly the rules in EXPECTED_RULES.

        If a rule change is intentional, update EXPECTED_RULES to match.
        """
        actual = {
            column: {_describe_rule(rule) for rule in rules}
            for column, rules in INPUT_SPECS[name].column_rules.items()
        }
        assert actual == EXPECTED_RULES.get(name, {})
