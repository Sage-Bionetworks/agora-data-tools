"""Tests for the input validation stage."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl import input_specs
from agoradatatools.etl.validate import (
    INPUT_SPECS,
    _validate_one,
    load_input_specs,
    validate_inputs,
)
from agoradatatools.etl.validation_utils import (
    ColumnRule,
    InputSpec,
    NotEmptyRule,
    NumericRule,
    validate_one_to_one_mapping,
)


def _require_one_col_b_per_col_a(df: pd.DataFrame) -> None:
    """Reject a frame where one colA value maps to more than one colB."""
    validate_one_to_one_mapping(df, "colA", "colB")


# Injected into unit tests so they do not depend on the real registry.
TEST_SPECS: dict[str, InputSpec] = {
    "data_1": InputSpec(
        required_columns=["colA", "colB"],
        column_rules={
            "colA": [NotEmptyRule()],
            "colB": [NotEmptyRule(), NumericRule()],
        },
        checks=[_require_one_col_b_per_col_a],
    ),
    "data_2": InputSpec(required_columns=["colC", "colD"]),
}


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


class TestLoadInputSpecs:
    """Tests for load_input_specs and the specs it registers."""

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

    def test_every_spec_has_a_dedicated_test_file(self) -> None:
        """Each registered spec has a matching tests/input_specs/test_<name>_spec.py."""
        spec_test_dir = Path(__file__).parent / "input_specs"
        for name in INPUT_SPECS:
            path = spec_test_dir / f"test_{name}_spec.py"
            assert path.is_file(), path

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


class TestValidateOne:
    """Tests for validating one frame against one spec."""

    def test_missing_column_is_reported_alone(self) -> None:
        """The frame is missing colA and has an empty colB; only the missing column is reported."""
        df = pd.DataFrame({"colB": [""]})
        messages = _validate_one("data_1", df, TEST_SPECS["data_1"])
        assert len(messages) == 1
        assert "Missing required columns in data_1" in messages[0]
        assert "colA" in messages[0]
        assert "not_empty" not in messages[0]

    def test_failing_check_function_reports_error(self) -> None:
        """A check that raises ValueError is reported with the dataset name."""

        def failing_check(df: pd.DataFrame) -> None:
            raise ValueError("boom")

        spec = InputSpec(required_columns=["a"], checks=(failing_check,))
        messages = _validate_one("custom", pd.DataFrame({"a": [1]}), spec)
        assert messages == ["In dataset 'custom': boom"]

    def test_rule_and_check_violations_are_collected_together(self) -> None:
        """When columns exist, rule and check failures are both returned."""
        df = pd.DataFrame({"colA": ["x", "x"], "colB": [1, 2]})
        messages = _validate_one("data_1", df, TEST_SPECS["data_1"])
        joined = "\n".join(messages)
        assert "not_empty" not in joined
        assert "multiple colB values" in joined


class TestValidateInputs:
    """Tests for validate_inputs across a dict of frames."""

    def test_empty_datasets_pass(self) -> None:
        """An empty datasets dict is a no-op."""
        validate_inputs({}, specs=TEST_SPECS)

    def test_unregistered_input_passes_through(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A name with no spec is logged and skipped."""
        with caplog.at_level("INFO"):
            validate_inputs(
                {"not_registered": pd.DataFrame({"a": [None]})}, specs=TEST_SPECS
            )
        assert "No input validation spec registered for not_registered" in caplog.text

    def test_valid_frames_pass(self) -> None:
        """Frames that satisfy TEST_SPECS raise nothing."""
        validate_inputs(
            {
                "data_1": pd.DataFrame({"colA": ["x"], "colB": [1]}),
                "data_2": pd.DataFrame({"colC": ["c"], "colD": ["d"]}),
            },
            specs=TEST_SPECS,
        )

    def test_violations_from_several_inputs_are_aggregated(self) -> None:
        """One raise lists every input's violations: data_1 has a blank colA (not_empty); data_2 is missing colD."""
        datasets = {
            "data_1": pd.DataFrame({"colA": [""], "colB": [1]}),
            "data_2": pd.DataFrame({"colC": [1]}),
        }
        with pytest.raises(ADTDataValidationError) as excinfo:
            validate_inputs(datasets, specs=TEST_SPECS)
        message = str(excinfo.value)
        assert "'data_1', column 'colA'" in message
        assert "not_empty" in message
        assert "Missing required columns in data_2 dataset: colD" in message

    def test_default_registry_is_input_specs(self) -> None:
        """Omitting specs uses the real INPUT_SPECS registry."""
        name = next(iter(INPUT_SPECS))
        with pytest.raises(ADTDataValidationError, match=name):
            validate_inputs({name: pd.DataFrame()})

    def test_schemas_map_input_name_to_shared_spec(self):
        """A schemas entry looks the input up under the shared spec key."""
        with pytest.raises(
            ADTDataValidationError,
            match="Missing required columns in jax_5xFAD_de dataset: colD",
        ):
            validate_inputs(
                {"jax_5xFAD_de": pd.DataFrame({"colC": ["c"]})},
                schemas={"jax_5xFAD_de": "data_2"},
                specs=TEST_SPECS,
            )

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
