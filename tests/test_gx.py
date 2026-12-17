import os
import shutil
import json
from unittest import mock
from unittest.mock import patch

import pandas as pd

from agoradatatools.reporter import DatasetReport

import pytest
from great_expectations import get_context
from great_expectations.checkpoint.types.checkpoint_result import CheckpointResult
from great_expectations.checkpoint import Checkpoint
from great_expectations.data_context import FileDataContext
from great_expectations.data_context.types.resource_identifiers import (
    ValidationResultIdentifier,
)
from synapseclient import Synapse
from synapseclient.models import Activity, UsedURL

from agoradatatools import gx
from agoradatatools.etl.load import df_to_csv
from agoradatatools.gx import GreatExpectationsRunner


class TestGreatExpectationsRunner:
    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self, syn):
        self.good_runner = GreatExpectationsRunner(
            syn=syn,
            dataset_path="./tests/test_assets/gx/metabolomics.json",
            dataset_name="metabolomics",
            staging_path="./test_staging",
            upload_folder="test_folder",
            nested_columns=None,
        )
        self.bad_runner = GreatExpectationsRunner(
            syn=syn,
            dataset_path="./tests/test_assets/gx/not_supported_dataset.json",
            dataset_name="not_supported_dataset",
            staging_path="./test_staging",
            upload_folder="test_folder",
            nested_columns=None,
        )
        self.passed_checkpoint_result = CheckpointResult(
            **json.load(open("./tests/test_assets/gx/checkpoint_result_pass.json"))
        )
        self.failed_checkpoint_result = CheckpointResult(
            **json.load(open("./tests/test_assets/gx/checkpoint_result_fail.json"))
        )

    def test_that_an_initialized_runner_has_the_attributes_it_should(self, syn):
        assert self.good_runner.failures is False
        assert self.good_runner.failure_message is None
        assert self.good_runner.warnings is False
        assert self.good_runner.warning_message is None
        assert self.good_runner.report_file is None
        assert self.good_runner.report_version is None
        assert self.good_runner.report_link is None

        assert self.good_runner.syn == syn
        assert (
            self.good_runner.dataset_path == "./tests/test_assets/gx/metabolomics.json"
        )
        assert self.good_runner.dataset_name == "metabolomics"
        assert self.good_runner.expectation_suite_name == "metabolomics"
        assert self.good_runner.staging_path == "./test_staging"
        assert self.good_runner.upload_folder == "test_folder"
        assert self.good_runner.nested_columns is None
        assert (
            self.good_runner.validations_path
            == self.good_runner.gx_project_dir
            + "/gx/uncommitted/data_docs/local_site/validations"
        )
        assert (
            self.good_runner.gx_project_dir
            == self.good_runner._get_data_context_location()
        )
        assert isinstance(self.good_runner.context, FileDataContext)

    def test_that_get_data_context_location_returns_the_path_to_the_gx_directory(
        self,
    ):
        expected_end = os.path.join("agoradatatools", "great_expectations")
        result = self.good_runner._get_data_context_location()
        assert result.endswith(expected_end)

    def test_explicit_expectation_suite_name_overrides_dataset_name(self, syn):
        runner = GreatExpectationsRunner(
            syn=syn,
            dataset_path="./tests/test_assets/gx/metabolomics.json",
            dataset_name="metabolomics",
            expectation_suite_name="shared_suite",
            staging_path="./test_staging",
            upload_folder="test_folder",
            nested_columns=None,
        )
        assert runner.dataset_name == "metabolomics"
        assert runner.expectation_suite_name == "shared_suite"

    def test_check_if_expectation_suite_exists_returns_false_when_the_expectation_suite_does_not_exist(
        self,
    ):
        assert self.bad_runner.check_if_expectation_suite_exists() is False

    def test_check_if_expectation_suite_exists_returns_true_when_the_expectation_suite_exists(
        self,
    ):
        assert self.good_runner.check_if_expectation_suite_exists() is True

    def test_get_results_path_uses_build_report_name_for_the_filename(self):
        """Verifies get_results_path() delegates filename construction to
        _build_report_name() and copies the report to the name it returns. The naming
        convention itself (matching vs. differing dataset/suite names) is covered
        separately by TestBuildReportName, which needs none of this mocking.
        """
        expected = (
            self.good_runner.validations_path + "/test/path/to/mocked_report.html"
        )
        mocked_checkpoint_result = mock.create_autospec(CheckpointResult)
        mocked_validation_result_identifier = mock.create_autospec(
            ValidationResultIdentifier(
                expectation_suite_identifier="test_expectation_suite_identifier",
                run_id="test_run_id",
                batch_identifier="test_batch_identifier",
            )
        )
        mocked_checkpoint_result.list_validation_result_identifiers.return_value = [
            mocked_validation_result_identifier
        ]
        with patch.object(
            mocked_validation_result_identifier,
            "to_tuple",
            return_value=("test", "path", "to", "file"),
        ) as patch_list_validation_result_identifiers, patch.object(
            shutil, "copy"
        ) as patch_copy, patch.object(
            self.good_runner, "_build_report_name", return_value="mocked_report.html"
        ) as patch_build_report_name:
            result = self.good_runner.get_results_path(mocked_checkpoint_result)
            patch_list_validation_result_identifiers.assert_called_once()
            patch_build_report_name.assert_called_once_with(
                self.good_runner.dataset_name, self.good_runner.expectation_suite_name
            )
            patch_copy.assert_called_once_with(
                self.good_runner.validations_path + "/test/path/to/file.html",
                self.good_runner.validations_path + "/test/path/to/mocked_report.html",
            )
            assert result == expected

    def test_write_report_to_staging(self):
        results_path = "/path/to/validations/metabolomics.html"
        expected_dir = os.path.join(self.good_runner.staging_path, "gx_reports")
        expected_path = os.path.join(expected_dir, "metabolomics.html")
        with patch.object(os, "makedirs") as patch_makedirs, patch.object(
            shutil, "copy"
        ) as patch_copy:
            result = self.good_runner.write_report_to_staging(results_path)
            patch_makedirs.assert_called_once_with(expected_dir, exist_ok=True)
            patch_copy.assert_called_once_with(results_path, expected_path)
            assert result == expected_path

    def test_write_report_to_staging_is_called_even_without_upload_folder(self):
        self.good_runner.upload_folder = None
        results_path = "/path/to/validations/metabolomics.html"
        expected_path = os.path.join(
            self.good_runner.staging_path, "gx_reports", "metabolomics.html"
        )
        with patch.object(os, "makedirs"), patch.object(shutil, "copy") as patch_copy:
            result = self.good_runner.write_report_to_staging(results_path)
            patch_copy.assert_called_once_with(results_path, expected_path)
            assert result == expected_path

    def test_upload_results_file_to_synapse(self):
        mock_stored_file = mock.MagicMock(id="syn123", version_number=1)
        mock_file_instance = mock.MagicMock()
        mock_file_instance.store.return_value = mock_stored_file
        with patch.object(
            gx, "File", return_value=mock_file_instance
        ) as patch_file_class:
            self.good_runner.upload_results_file_to_synapse("test_path")
            patch_file_class.assert_called_once_with(
                path="test_path",
                activity=Activity(
                    name=f"Great Expectations {self.good_runner.expectation_suite_name} results",
                    executed=[
                        UsedURL(
                            url="https://github.com/Sage-Bionetworks/agora-data-tools"
                        )
                    ],
                ),
                force_version=True,
            )
            store_call_kwargs = mock_file_instance.store.call_args.kwargs
            assert store_call_kwargs["parent"].id == self.good_runner.upload_folder
            assert store_call_kwargs["synapse_client"] is self.good_runner.syn
            assert self.good_runner.report_file == "syn123"
            assert self.good_runner.report_version == 1
            assert self.good_runner.report_link == DatasetReport.format_link(
                syn_id="syn123", version=1
            )

    def test_that_convert_nested_columns_to_json_converts_nested_columns_to_json(self):
        df = pd.DataFrame({"a": [[1, 2, 3]], "b": [[4, 5, 6]]})
        expected = pd.DataFrame({"a": [[1, 2, 3]], "b": ["[4, 5, 6]"]})
        result = self.good_runner.convert_nested_columns_to_json(df, ["b"])
        assert json.loads(result["b"][0]) == [4, 5, 6]
        pd.testing.assert_frame_equal(result, expected)

    def test_that_convert_nested_columns_to_json_does_nothing_if_no_nested_columns(
        self,
    ):
        df = pd.DataFrame({"a": [[1, 2, 3]], "b": [[4, 5, 6]]})
        result = self.good_runner.convert_nested_columns_to_json(df, [])
        pd.testing.assert_frame_equal(result, df)

    def test_read_csv_dataset_reads_only_empty_fields_as_null(self, tmp_path):
        """Only empty fields are read as null; strings like "NA" and "None" are kept."""
        # GIVEN a CSV written by df_to_csv with a missing value, an empty string,
        # NA-like strings, and numbers
        csv_path = df_to_csv(
            pd.DataFrame(
                {
                    "missing": ["A", None],
                    "empty_string": ["A", ""],
                    "na_like": ["NA", "None"],
                    "number": [1.5, 2.5],
                }
            ),
            str(tmp_path),
            "dataset.csv",
        )
        # WHEN the CSV is read for validation
        df = GreatExpectationsRunner.read_csv_dataset(csv_path)
        # THEN the missing value and the empty string are both read as null
        assert df["missing"].isna().tolist() == [False, True]
        assert df["empty_string"].isna().tolist() == [False, True]
        # AND the NA-like strings are kept as written
        assert df["na_like"].tolist() == ["NA", "None"]
        # AND numbers are still read as numbers
        assert df["number"].tolist() == [1.5, 2.5]

    def test_read_csv_dataset_missing_values_fail_not_null_expectations(self, tmp_path):
        """A not-null expectation fails on a missing CSV value and passes on "NA"."""
        # GIVEN a CSV written by df_to_csv with a missing value and an "NA" string
        csv_path = df_to_csv(
            pd.DataFrame({"missing": ["A", None], "na_like": ["NA", "None"]}),
            str(tmp_path),
            "dataset.csv",
        )
        # WHEN the CSV is read for validation and checked with GX
        validator = get_context(mode="ephemeral").sources.pandas_default.read_dataframe(
            GreatExpectationsRunner.read_csv_dataset(csv_path)
        )
        # THEN the missing value fails the not-null expectation
        assert not validator.expect_column_values_to_not_be_null("missing").success
        # AND the NA-like strings pass it
        assert validator.expect_column_values_to_not_be_null("na_like").success

    def test_generate_message_returns_formatted_strings_as_expected(self):
        result_dict = {
            "test_suite": {
                "test_column": [
                    {
                        "expectation": "expect_column_values_to_be_unique",
                        "observed_ratio": None,
                        "threshold": None,
                    }
                ]
            }
        }
        test_warn_message, test_warn_status = self.good_runner._generate_message(
            result_dict, "warnings"
        )
        assert (
            test_warn_message
            == "Great Expectations data validation has the following warnings:\n"
            "  - test_suite / 'test_column': expect_column_values_to_be_unique failed"
        )
        assert test_warn_status is True

        test_fail_message, test_fail_status = self.good_runner._generate_message(
            result_dict, "failures"
        )
        assert (
            test_fail_message
            == "Great Expectations data validation has the following failures:\n"
            "  - test_suite / 'test_column': expect_column_values_to_be_unique failed"
        )
        assert test_fail_status is True

    def test_generate_message_returns_none_if_no_messages(self):
        result_dict = {}
        test_warn_message, test_warn_status = self.good_runner._generate_message(
            result_dict, "warnings"
        )
        assert test_warn_message is None
        assert test_warn_status is False

        test_fail_message, test_fail_status = self.good_runner._generate_message(
            result_dict, "failures"
        )
        assert test_fail_message is None
        assert test_fail_status is False

    def test_set_warnings_and_failures_changes_no_attributes_if_everything_passes(self):
        self.good_runner.set_warnings_and_failures(self.passed_checkpoint_result)
        assert self.good_runner.warnings is False
        assert self.good_runner.warning_message is None
        assert self.good_runner.failures is False
        assert self.good_runner.failure_message is None

    def test_set_warnings_and_failures_changes_attributes_if_there_are_warnings_and_failures(
        self,
    ):
        self.good_runner.set_warnings_and_failures(self.failed_checkpoint_result)
        assert self.good_runner.warnings is True
        assert self.good_runner.warning_message == (
            "Great Expectations data validation has the following warnings:\n"
            "  - metabolomics / 'ensembl_gene_id': expect_column_value_lengths_to_equal failed"
        )
        assert self.good_runner.failures is True
        assert self.good_runner.failure_message == (
            "Great Expectations data validation has the following failures:\n"
            "  - metabolomics / 'ensembl_gene_id': expect_column_values_to_match_regex failed"
        )

    def test_run_when_expectation_suite_exists_and_nested_columns(
        self,
    ):
        with patch.object(
            self.good_runner, "check_if_expectation_suite_exists", return_value=True
        ) as patch_check_if_expectation_suite_exists, patch.object(
            pd, "read_json", return_value=pd.DataFrame()
        ) as patch_read_json, patch.object(
            self.good_runner,
            "convert_nested_columns_to_json",
            return_value=pd.DataFrame(),
        ) as patch_convert_nested_columns_to_json, patch.object(
            self.good_runner, "get_results_path", return_value="test_path"
        ) as patch_get_results_path, patch.object(
            self.good_runner,
            "write_report_to_staging",
            return_value="test_staging/gx_reports/metabolomics.html",
        ) as patch_write_report_to_staging, patch.object(
            self.good_runner, "upload_results_file_to_synapse", return_value=None
        ) as patch_upload_results_file_to_synapse, patch.object(
            Checkpoint,
            "run",
            return_value=self.passed_checkpoint_result,
        ) as patch_checkpoint_run, patch.object(
            self.good_runner, "set_warnings_and_failures"
        ) as patch_set_warnings_and_failures:
            self.good_runner.nested_columns = ["a"]
            self.good_runner.run()
            patch_check_if_expectation_suite_exists.assert_called_once()
            patch_read_json.assert_called_once_with(
                self.good_runner.dataset_path, dtype=False
            )
            patch_convert_nested_columns_to_json.assert_called_once()
            patch_checkpoint_run.assert_called_once()
            patch_get_results_path.assert_called_once()
            patch_write_report_to_staging.assert_called_once_with("test_path")
            patch_upload_results_file_to_synapse.assert_called_once_with("test_path")
            patch_set_warnings_and_failures.assert_called_once_with(
                patch_checkpoint_run.return_value
            )

    def test_run_without_upload_folder_writes_report_locally_only(self):
        """With no upload_folder, run() writes the report to staging and uploads nothing."""
        # GIVEN a runner with no upload folder and no Synapse client
        self.good_runner.upload_folder = None
        self.good_runner.syn = None
        with patch.object(
            self.good_runner, "check_if_expectation_suite_exists", return_value=True
        ), patch.object(pd, "read_json", return_value=pd.DataFrame()), patch.object(
            self.good_runner, "get_results_path", return_value="test_path"
        ), patch.object(
            self.good_runner,
            "write_report_to_staging",
            return_value="test_staging/gx_reports/metabolomics.html",
        ) as patch_write_report_to_staging, patch.object(
            self.good_runner, "upload_results_file_to_synapse"
        ) as patch_upload_results_file_to_synapse, patch.object(
            Checkpoint, "run", return_value=self.passed_checkpoint_result
        ), patch.object(
            self.good_runner, "set_warnings_and_failures"
        ):
            # WHEN the runner is run
            self.good_runner.run()

        # THEN the report is only written locally
        patch_write_report_to_staging.assert_called_once_with("test_path")
        patch_upload_results_file_to_synapse.assert_not_called()

    def test_run_when_expectation_suite_exists_and_dataset_path_is_csv(
        self,
    ):
        """`run()` branches on `dataset_path`'s extension to decide how to load the dataset --
        this is our own dispatch logic, not something GX itself is aware of. The `.csv` branch
        must use `pd.read_csv` (not `pd.read_json`) and must never call
        `convert_nested_columns_to_json`, since CSV output has already been fully flattened by
        `df_to_csv()` before being written (list values comma-joined, link fields collapsed to a
        single string) -- there's nothing nested left to convert. `nested_columns` is deliberately
        set here to confirm the CSV branch ignores it even if a dataset's config mistakenly sets
        `gx_nested_columns` (a setting intended only for JSON datasets).

        The dataset_path below is never actually read from disk -- `pd.read_csv` is mocked below,
        so this is just a placeholder string exercising the `.csv`-suffix branch.
        """
        self.good_runner.dataset_path = "./not_a_real_file.csv"
        with patch.object(
            self.good_runner, "check_if_expectation_suite_exists", return_value=True
        ) as patch_check_if_expectation_suite_exists, patch.object(
            pd, "read_csv", return_value=pd.DataFrame()
        ) as patch_read_csv, patch.object(
            pd, "read_json", return_value=pd.DataFrame()
        ) as patch_read_json, patch.object(
            self.good_runner,
            "convert_nested_columns_to_json",
            return_value=pd.DataFrame(),
        ) as patch_convert_nested_columns_to_json, patch.object(
            self.good_runner, "get_results_path", return_value="test_path"
        ) as patch_get_results_path, patch.object(
            self.good_runner, "write_report_to_staging", return_value=None
        ) as patch_write_report_to_staging, patch.object(
            self.good_runner, "upload_results_file_to_synapse", return_value=None
        ) as patch_upload_results_file_to_synapse, patch.object(
            Checkpoint,
            "run",
            return_value=self.passed_checkpoint_result,
        ) as patch_checkpoint_run, patch.object(
            self.good_runner, "set_warnings_and_failures"
        ) as patch_set_warnings_and_failures:
            self.good_runner.nested_columns = ["a"]
            self.good_runner.run()
            patch_check_if_expectation_suite_exists.assert_called_once()
            patch_read_csv.assert_called_once_with(
                self.good_runner.dataset_path, keep_default_na=False, na_values=[""]
            )
            patch_read_json.assert_not_called()
            patch_convert_nested_columns_to_json.assert_not_called()
            patch_checkpoint_run.assert_called_once()
            patch_get_results_path.assert_called_once()
            patch_write_report_to_staging.assert_called_once_with("test_path")
            patch_upload_results_file_to_synapse.assert_called_once_with("test_path")
            patch_set_warnings_and_failures.assert_called_once_with(
                patch_checkpoint_run.return_value
            )

    def test_run_when_expectation_suite_exists_and_no_nested_columns(
        self,
    ):
        with patch.object(
            self.good_runner, "check_if_expectation_suite_exists", return_value=True
        ) as patch_check_if_expectation_suite_exists, patch.object(
            pd, "read_json", return_value=pd.DataFrame()
        ) as patch_read_json, patch.object(
            self.good_runner,
            "convert_nested_columns_to_json",
            return_value=pd.DataFrame(),
        ) as patch_convert_nested_columns_to_json, patch.object(
            self.good_runner, "get_results_path", return_value="test_path"
        ) as patch_get_results_path, patch.object(
            self.good_runner, "write_report_to_staging", return_value=None
        ) as patch_write_report_to_staging, patch.object(
            self.good_runner, "upload_results_file_to_synapse", return_value=None
        ) as patch_upload_results_file_to_synapse, patch.object(
            Checkpoint,
            "run",
            return_value=self.passed_checkpoint_result,
        ) as patch_checkpoint_run, patch.object(
            self.good_runner, "set_warnings_and_failures"
        ) as patch_set_warnings_and_failures:
            self.good_runner.run()
            patch_check_if_expectation_suite_exists.assert_called_once()
            patch_read_json.assert_called_once_with(
                self.good_runner.dataset_path, dtype=False
            )
            patch_convert_nested_columns_to_json.assert_not_called()
            patch_checkpoint_run.assert_called_once()
            patch_get_results_path.assert_called_once()
            patch_write_report_to_staging.assert_called_once_with("test_path")
            patch_upload_results_file_to_synapse.assert_called_once_with("test_path")
            patch_set_warnings_and_failures.assert_called_once_with(
                self.passed_checkpoint_result
            )

    def test_that_run_does_not_complete_when_check_if_expectation_suite_exists_is_false(
        self,
    ):
        with patch.object(
            self.good_runner, "check_if_expectation_suite_exists", return_value=False
        ) as patch_check_if_expectation_suite_exists, patch.object(
            pd, "read_json", return_value=pd.DataFrame()
        ) as patch_read_json, patch.object(
            self.good_runner,
            "convert_nested_columns_to_json",
            return_value=pd.DataFrame(),
        ) as patch_convert_nested_columns_to_json, patch.object(
            self.good_runner, "get_results_path", return_value="test_path"
        ) as patch_get_results_path, patch.object(
            self.good_runner, "write_report_to_staging", return_value=None
        ) as patch_write_report_to_staging, patch.object(
            self.good_runner, "upload_results_file_to_synapse", return_value=None
        ) as patch_upload_results_file_to_synapse, patch.object(
            Checkpoint,
            "run",
        ) as patch_checkpoint_run, patch.object(
            self.good_runner, "set_warnings_and_failures"
        ) as patch_set_warnings_and_failures:
            self.good_runner.run()
            patch_check_if_expectation_suite_exists.assert_called_once()
            patch_read_json.assert_not_called()
            patch_convert_nested_columns_to_json.assert_not_called()
            patch_checkpoint_run.assert_not_called()
            patch_get_results_path.assert_not_called()
            patch_write_report_to_staging.assert_not_called()
            patch_upload_results_file_to_synapse.assert_not_called()
            patch_set_warnings_and_failures.assert_not_called()

    def test_run_when_validation_fails_and_has_warnings(
        self,
    ):
        with patch.object(
            self.good_runner, "check_if_expectation_suite_exists", return_value=True
        ) as patch_check_if_expectation_suite_exists, patch.object(
            pd, "read_json", return_value=pd.DataFrame()
        ) as patch_read_json, patch.object(
            self.good_runner,
            "convert_nested_columns_to_json",
            return_value=pd.DataFrame(),
        ) as patch_convert_nested_columns_to_json, patch.object(
            self.good_runner, "get_results_path", return_value="test_path"
        ) as patch_get_results_path, patch.object(
            self.good_runner, "write_report_to_staging", return_value=None
        ) as patch_write_report_to_staging, patch.object(
            self.good_runner, "upload_results_file_to_synapse", return_value=None
        ) as patch_upload_results_file_to_synapse, patch.object(
            Checkpoint,
            "run",
            return_value=self.failed_checkpoint_result,
        ) as patch_checkpoint_run, patch.object(
            self.good_runner, "set_warnings_and_failures"
        ) as patch_set_warnings_and_failures:
            self.good_runner.run()
            patch_check_if_expectation_suite_exists.assert_called_once()
            patch_read_json.assert_called_once_with(
                self.good_runner.dataset_path, dtype=False
            )
            patch_convert_nested_columns_to_json.assert_not_called()
            patch_checkpoint_run.assert_called_once()
            patch_get_results_path.assert_called_once()
            patch_write_report_to_staging.assert_called_once_with("test_path")
            patch_upload_results_file_to_synapse.assert_called_once_with("test_path")
            patch_set_warnings_and_failures.assert_called_once_with(
                patch_checkpoint_run.return_value
            )

    def test_that_that_files_are_not_uploaded_when_upload_folder_is_none(
        self,
    ):
        with patch.object(
            self.good_runner, "check_if_expectation_suite_exists", return_value=True
        ) as patch_check_if_expectation_suite_exists, patch.object(
            pd, "read_json", return_value=pd.DataFrame()
        ) as patch_read_json, patch.object(
            self.good_runner,
            "convert_nested_columns_to_json",
            return_value=pd.DataFrame(),
        ) as patch_convert_nested_columns_to_json, patch.object(
            self.good_runner, "get_results_path", return_value="test_path"
        ) as patch_get_results_path, patch.object(
            self.good_runner, "write_report_to_staging", return_value=None
        ) as patch_write_report_to_staging, patch.object(
            self.good_runner, "upload_results_file_to_synapse", return_value=None
        ) as patch_upload_results_file_to_synapse, patch.object(
            Checkpoint,
            "run",
            return_value=self.passed_checkpoint_result,
        ) as patch_checkpoint_run, patch.object(
            self.good_runner, "set_warnings_and_failures"
        ) as patch_set_warnings_and_failures:
            self.good_runner.upload_folder = None
            self.good_runner.run()
            patch_check_if_expectation_suite_exists.assert_called_once()
            patch_read_json.assert_called_once_with(
                self.good_runner.dataset_path, dtype=False
            )
            patch_convert_nested_columns_to_json.assert_not_called()
            patch_checkpoint_run.assert_called_once()
            patch_get_results_path.assert_called_once()
            patch_write_report_to_staging.assert_called_once_with("test_path")
            patch_upload_results_file_to_synapse.assert_not_called()
            patch_set_warnings_and_failures.assert_called_once_with(
                self.passed_checkpoint_result
            )


class TestBuildReportName:
    """Tests for GreatExpectationsRunner._build_report_name(), the pure naming
    decision get_results_path() delegates to. No CheckpointResult/shutil mocking
    needed since this is just a string-in, string-out function.
    """

    def test_uses_dataset_name_when_suite_matches(self):
        assert (
            GreatExpectationsRunner._build_report_name("metabolomics", "metabolomics")
            == "metabolomics.html"
        )

    def test_combines_dataset_and_suite_name_when_they_differ(self):
        assert (
            GreatExpectationsRunner._build_report_name("metabolomics", "shared_suite")
            == "metabolomics_with_suite_shared_suite.html"
        )


class TestCustomJSONSchemaRulesRunner:
    """Tests for GreatExpectationsRunner with custom nested column expectations.

    Verifies that custom expectations (ExpectColumnNestedObjectStringLength,
    ExpectColumnNestedObjectNotNull, ExpectColumnNestedObjectRegexRule) surface
    the nested target_field name, observed ratio, and threshold in failure and
    warning messages generated by set_warnings_and_failures().
    """

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self, syn: Synapse) -> None:
        self.bad_runner = GreatExpectationsRunner(
            syn=syn,
            dataset_path="./tests/test_assets/gx/test_nested_columns.json",
            dataset_name="test_nested_columns",
            staging_path="./test_staging",
            upload_folder="test_folder",
            nested_columns=["columns"],
        )
        self.good_runner = GreatExpectationsRunner(
            syn=syn,
            dataset_path="./tests/test_assets/gx/test_nested_columns.json",
            dataset_name="test_nested_columns",
            staging_path="./test_staging",
            upload_folder="test_folder",
            nested_columns=["columns"],
        )

        with open("./tests/test_assets/gx/checkpoint_result_nested_fail.json") as f:
            self.failed_checkpoint_result = CheckpointResult(**json.load(f))

        with open("./tests/test_assets/gx/checkpoint_result_nested_pass.json") as f:
            self.passed_checkpoint_result = CheckpointResult(**json.load(f))

    def test_failure_message_includes_observed_and_threshold_for_custom_nested_expectations(
        self,
    ) -> None:
        """Verifies that set_warnings_and_failures() produces failure messages that include
        the nested target_field name, observed ratio, and threshold for all three custom
        nested expectations (string_length, not_null, regex_rule).
        """
        self.bad_runner.set_warnings_and_failures(self.failed_checkpoint_result)
        assert self.bad_runner.failures is True
        string_length_line = (
            "  - test_nested_columns / 'columns.tooltip': "
            "expect_column_nested_object_string_length failed "
            "(required: 0.9, observed: 0.8)"
        )
        not_null_line = (
            "  - test_nested_columns / 'columns.tooltip': "
            "expect_column_nested_object_not_null failed "
            "(required: 0.9, observed: 0.8)"
        )
        regex_rule_line = (
            "  - test_nested_columns / 'columns.data_key': "
            "expect_column_nested_object_regex_rule failed "
            "(required: 0.9, observed: 0.0)"
        )
        expected_message = (
            "Great Expectations data validation has the following failures:\n"
            + "\n".join([string_length_line, not_null_line, regex_rule_line])
        )
        assert self.bad_runner.failure_message == expected_message

    def test_no_failures_or_warnings_when_all_custom_nested_expectations_pass(
        self,
    ) -> None:
        """Verifies that set_warnings_and_failures() sets failures and warnings to False
        with no messages when all custom nested expectations pass, ensuring the changes
        to nested field handling introduce no regressions on passing runs.
        """
        self.good_runner.set_warnings_and_failures(self.passed_checkpoint_result)
        assert self.good_runner.failures is False
        assert self.good_runner.failure_message is None
        assert self.good_runner.warnings is False
        assert self.good_runner.warning_message is None
