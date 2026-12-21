import json
import logging
import os
import shutil
import typing
from typing import Optional

import great_expectations as gx
import pandas as pd
from great_expectations.checkpoint.types.checkpoint_result import CheckpointResult
from synapseclient import Synapse
from synapseclient.models import Activity, File, Folder, UsedURL

from agoradatatools.reporter import DatasetReport

logger = logging.getLogger(__name__)
logging.getLogger("great_expectations").setLevel(logging.WARNING)


class GreatExpectationsRunner:
    """Class to run great expectations on a dataset and upload the HTML report to Synapse

    Attributes:
        failures (bool): Whether the GX run had any failed expectations.
        failure_message (str): Message of the GX run if any expectations failed.
        warnings (bool): Whether the GX run had any warnings.
        warning_message (str): Summary message for the GX run if any expectations had warnings.
        report_file (str): Synapse ID of the GX report file.
        report_version (int): Version number of the GX report file.
        report_link (str): URL of the specific version of the GX report file.
    """

    failures: bool = False
    failure_message: Optional[str] = None
    warnings: bool = False
    warning_message: Optional[str] = None
    report_file: Optional[str] = None
    report_version: Optional[int] = None
    report_link: Optional[str] = None

    def __init__(
        self,
        syn: Optional[Synapse],
        dataset_path: str,
        dataset_name: str,
        staging_path: str,
        upload_folder: str = None,
        nested_columns: typing.List[str] = None,
        expectation_suite_name: Optional[str] = None,
    ):
        """Initialize the class"""
        self.syn = syn
        self.dataset_path = dataset_path
        self.dataset_name = dataset_name
        self.expectation_suite_name = expectation_suite_name or dataset_name
        self.staging_path = staging_path
        self.upload_folder = upload_folder
        self.nested_columns = nested_columns
        self.gx_project_dir = self._get_data_context_location()

        self.context = gx.get_context(project_root_dir=self.gx_project_dir)
        self.validations_path = os.path.join(
            self.gx_project_dir, "gx/uncommitted/data_docs/local_site/validations"
        )
        from expectations.expect_column_values_to_have_list_length import (
            ExpectColumnValuesToHaveListLength,
        )
        from expectations.expect_column_values_to_have_list_length_in_range import (
            ExpectColumnValuesToHaveListLengthInRange,
        )
        from expectations.expect_column_values_to_have_list_members import (
            ExpectColumnValuesToHaveListMembers,
        )
        from expectations.expect_column_values_to_have_list_members_of_type import (
            ExpectColumnValuesToHaveListMembersOfType,
        )
        from expectations.expect_column_values_to_have_unique_list_members import (
            ExpectColumnValuesToHaveUniqueListMembers,
        )
        from expectations.expect_column_values_to_have_list_of_dict_with_expected_values import (
            ExpectColumnValuesToHaveListOfDictWithExpectedValues,
        )
        from expectations.expect_column_nested_field_values_to_be_mostly_not_null import (
            ExpectColumnNestedObjectNotNull,
        )
        from expectations.expect_column_nested_field_values_mostly_meet_string_requirement import (
            ExpectColumnNestedObjectStringLength,
        )
        from expectations.expect_column_nested_field_values_mostly_regex import (
            ExpectColumnNestedObjectRegexRule,
        )

    def _get_data_context_location(self) -> str:
        """Gets the path to the great_expectations directory"""
        script_dir = os.path.dirname(os.path.realpath(__file__))
        gx_directory = os.path.join(script_dir, "great_expectations")
        return gx_directory

    def check_if_expectation_suite_exists(self) -> bool:
        """Checks if the expectation suite exists in the great_expectations workspace"""
        exists = (
            self.expectation_suite_name in self.context.list_expectation_suite_names()
        )
        if not exists:
            logger.info(
                f"Expectation suite {self.expectation_suite_name} does not exist. Data validation will not be performed."
            )
        return exists

    @staticmethod
    def _build_report_name(dataset_name: str, expectation_suite_name: str) -> str:
        """Builds the Synapse-API friendly report file name for a dataset/suite pairing.

        Args:
            dataset_name (str): The dataset's name.
            expectation_suite_name (str): The expectation suite's name.

        Returns:
            str: `<dataset_name>.html` if the suite shares the dataset's name, otherwise
                `<dataset_name>_with_suite_<expectation_suite_name>.html`.
        """
        if dataset_name == expectation_suite_name:
            return dataset_name + ".html"
        return f"{dataset_name}_with_suite_{expectation_suite_name}.html"

    def get_results_path(self, checkpoint_result: CheckpointResult) -> str:
        """Gets the path to the most recent HTML report for a checkpoint,
        copies it to a Synapse-API friendly name, and returns the new path

        Args:
            checkpoint_result (CheckpointResult): CheckpointResult object from GX validation run.
        """
        validation_results = checkpoint_result.list_validation_result_identifiers()
        latest_validation_result = validation_results[0]

        original_results_path_items = list(latest_validation_result.to_tuple())
        original_results_path_items[-1] = original_results_path_items[-1] + ".html"
        original_results_path = os.path.join(
            self.validations_path,
            *original_results_path_items,
        )

        report_name = self._build_report_name(
            self.dataset_name, self.expectation_suite_name
        )
        new_results_path_items = original_results_path_items
        new_results_path_items[-1] = report_name
        new_results_path = os.path.join(
            self.validations_path,
            *new_results_path_items,
        )

        shutil.copy(original_results_path, new_results_path)
        return new_results_path

    def write_report_to_staging(self, results_path: str) -> str:
        """Copies the GX HTML report into a `gx_reports` subdirectory of the staging
        directory so it can be viewed locally regardless of whether results are
        uploaded to Synapse.

        Args:
            results_path (str): Path to the GX report file.

        Returns:
            str: Path to the report copied into the staging directory.
        """
        gx_reports_dir = os.path.join(self.staging_path, "gx_reports")
        os.makedirs(gx_reports_dir, exist_ok=True)
        staging_report_path = os.path.join(
            gx_reports_dir, os.path.basename(results_path)
        )
        shutil.copy(results_path, staging_report_path)
        return staging_report_path

    def upload_results_file_to_synapse(self, results_path: str) -> None:
        """Uploads a results file to Synapse. Assigns class attributes associated
        with the report file.

        Args:
            results_path (str): Path to the GX report file.
        """
        file = File(
            path=results_path,
            activity=Activity(
                name=f"Great Expectations {self.expectation_suite_name} results",
                executed=[
                    UsedURL(url="https://github.com/Sage-Bionetworks/agora-data-tools")
                ],
            ),
            force_version=True,
        )

        file = file.store(parent=Folder(id=self.upload_folder), synapse_client=self.syn)

        self.report_file = file.id
        self.report_version = file.version_number
        self.report_link = DatasetReport.format_link(
            syn_id=file.id, version=file.version_number
        )

    @staticmethod
    def convert_nested_columns_to_json(
        df: pd.DataFrame, nested_columns: typing.List[str]
    ) -> pd.DataFrame:
        """Converts nested columns in a DataFrame to JSON-parseable strings

        Args:
            df (pd.DataFrame): DataFrame
            nested_columns (typing.List[str]): List of nested columns

        Returns:
            df (pd.DataFrame): DataFrame with nested columns converted to JSON-parseable strings
        """
        df = df.copy()
        for column in nested_columns:
            df[column] = df[column].apply(json.dumps)
        return df

    @staticmethod
    def read_csv_dataset(dataset_path: str) -> pd.DataFrame:
        """Reads a CSV dataset for validation, treating only empty fields as null.

        By default, pandas also reads strings like "NA", "None", and "null" as NaN, which would
        make not-null expectations fail on real values. Only empty fields are read as null
        here, so a missing value is still null (GX counts NaN as null) and any other string
        is kept as written. CSV can't distinguish an empty string from a missing value, since
        df_to_csv writes both as an empty field, so both are read as null.

        Args:
            dataset_path (str): Path to the CSV dataset

        Returns:
            pd.DataFrame: The dataset, with empty fields as NaN
        """
        return pd.read_csv(dataset_path, keep_default_na=False, na_values=[""])

    def set_warnings_and_failures(self, checkpoint_result: CheckpointResult) -> None:
        """Sets class attributes for warnings and failures given a CheckpointResult

        Args:
            checkpoint_result (CheckpointResult): CheckpointResult object
        """
        warning_dict = {self.expectation_suite_name: {}}
        fail_dict = {self.expectation_suite_name: {}}
        expectation_results = checkpoint_result.list_validation_results()[0]["results"]
        for result in expectation_results:
            kwargs = result["expectation_config"]["kwargs"]
            column = kwargs.get(
                "column",
                "/".join(kwargs.get("column_list", [])),
            )
            target_field = kwargs.get("target_field", None)
            if target_field:
                column = f"{column}.{target_field}"
            expectation = result["expectation_config"]["expectation_type"]
            result_data = result["result"]
            observed_ratio = (
                result_data.get("observed_valid_ratio")
                if "observed_valid_ratio" in result_data
                else result_data.get("observed_not_null_ratio")
            )
            threshold = (
                kwargs.get("valid_threshold")
                if "valid_threshold" in kwargs
                else kwargs.get("non_null_threshold")
            )
            entry = {
                "expectation": expectation,
                "observed_ratio": observed_ratio,
                "threshold": threshold,
            }
            if result["success"]:
                if result_data.get("partial_unexpected_list", None):
                    warning_dict[self.expectation_suite_name].setdefault(
                        column, []
                    ).append(entry)
            else:
                fail_dict[self.expectation_suite_name].setdefault(column, []).append(
                    entry
                )
        self.warning_message, self.warnings = self._generate_message(
            warning_dict, "warnings"
        )
        self.failure_message, self.failures = self._generate_message(
            fail_dict, "failures"
        )

    def _generate_message(
        self, result_dict: dict, message_type: str
    ) -> typing.Tuple[Optional[str], bool]:
        """Generate message and status for warnings or failures."""
        messages = []
        for suite_name, fields_dict in result_dict.items():
            for field, expectation_list in fields_dict.items():
                for exp in expectation_list:
                    expectation_name = exp["expectation"]
                    observed = exp["observed_ratio"]
                    threshold = exp["threshold"]
                    detail = (
                        f" (required: {threshold}, observed: {observed})"
                        if observed is not None and threshold is not None
                        else ""
                    )
                    messages.append(
                        f"  - {suite_name} / '{field}': {expectation_name} failed{detail}"
                    )
        message = (
            f"Great Expectations data validation has the following {message_type}:\n"
            + "\n".join(messages)
            if messages
            else None
        )
        return message, bool(message)

    def run(self) -> None:
        """Run great expectations on a dataset and upload the results to Synapse."""

        if not self.check_if_expectation_suite_exists():
            return

        logger.info(
            f"Running the {self.expectation_suite_name} data validation suite on dataset {self.dataset_name}"
        )

        if self.dataset_path.endswith(".csv"):
            # CSV output has no nested structures to flatten; list values are converted to
            # comma-joined strings by df_to_csv, so nested_columns handling isn't required.
            gx_df = self.read_csv_dataset(self.dataset_path)
        else:
            # Do not infer dtype from fields like strings that have numbers in them. The .replace is
            # necessary because without dtype inference, all JSON nulls are read in as pd.NA, which
            # causes issues with GX expectations expecting these values to be None.
            gx_df = pd.read_json(self.dataset_path, dtype=False).replace({pd.NA: None})
            if self.nested_columns:
                gx_df = self.convert_nested_columns_to_json(
                    df=gx_df, nested_columns=self.nested_columns
                )

        validator = self.context.sources.pandas_default.read_dataframe(gx_df)
        expectation_suite = self.context.get_expectation_suite(
            self.expectation_suite_name
        )
        validator.expectation_suite = expectation_suite
        validator.validate()
        checkpoint = self.context.add_or_update_checkpoint(
            name=self.expectation_suite_name,
            validator=validator,
        )
        checkpoint_result = checkpoint.run()
        logger.info(
            f"GX Data validation complete for {self.dataset_name} with suite: {self.expectation_suite_name}."
        )
        latest_results_path = self.get_results_path(checkpoint_result)
        self.set_warnings_and_failures(checkpoint_result)

        # Always write the report locally so it can be viewed without uploading.
        staging_report_path = self.write_report_to_staging(latest_results_path)

        if self.upload_folder:
            logger.info(
                f"Uploading GX report for {self.dataset_name} to Synapse folder {self.upload_folder}."
            )
            self.upload_results_file_to_synapse(latest_results_path)
        else:
            logger.info(
                f"Upload disabled; GX report for {self.expectation_suite_name} written to {staging_report_path}."
            )
