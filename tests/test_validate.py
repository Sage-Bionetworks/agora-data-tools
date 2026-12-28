"""Tests for the input validation stage."""

import pandas as pd
import pytest

from agoradatatools.errors import ADTDataValidationError
from agoradatatools.etl.validate import (
    INPUT_SPECS,
    _validate_one,
    validate_inputs,
)
from agoradatatools.etl.validation_utils import (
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
