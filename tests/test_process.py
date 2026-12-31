import copy
import logging
from contextlib import nullcontext as does_not_raise
from pathlib import Path
from typing import Any, Callable, ContextManager, Dict
from unittest import mock
from unittest.mock import MagicMock, patch
from agoradatatools.etl import transform
import pandas as pd
import pytest

from synapseclient.api.entity_services import EntityHeader
from typer.testing import CliRunner

from agoradatatools import process
from agoradatatools.errors import ADTDataProcessingError, ADTDataValidationError
from agoradatatools.etl import load, utils, extract
from agoradatatools.etl.validation_utils import InputSpec
from agoradatatools.reporter import DatasetReport, ADTGXReporter
from agoradatatools.constants import Platform
from agoradatatools.gx import GreatExpectationsRunner
import synapseclient

STAGING_PATH = "./staging"
GX_FOLDER = "test_folder"


@pytest.fixture
def dataset_object_no_provenance():
    """Dataset object without provenance configuration."""
    return {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "destination": "syn1111113",
            "gx_enabled": False,
        }
    }


@pytest.fixture
def dataset_provenance_file_ids_mismatch():
    """Dataset object with mismatched provenance and file IDs."""
    return {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111.1", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn1111111.18"],
            "destination": "syn1111113",
            "gx_enabled": False,
        }
    }


@pytest.fixture
def dataset_object_with_provenance():
    """Dataset object with provenance configuration."""
    return {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn11111145"],
            "destination": "syn1111113",
            "gx_enabled": False,
        }
    }


@pytest.fixture
def dataset_object_with_duplicated_provenance():
    """Dataset object with duplicated provenance IDs."""
    return {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn11111145", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn11111145", "syn11111145"],
            "destination": "syn1111113",
            "gx_enabled": False,
        }
    }


@pytest.fixture
def dataset_object_provenance_mix_list():
    """Dataset object with mixed provenance configuration."""
    return {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "destination": "syn1111113",
            "provenance": [
                ["syn11111145", "syn11111145"],
                ["syn11111146"],
                "syn11111147",
            ],
            "gx_enabled": False,
        }
    }


class TestUploadDataversionMetadata:
    file_id = "syn1111111"
    file_version = "1"
    team_images_id = "syn12861877"
    destination = "syn1111113"
    dataversion_dict_with_team_images_id = {
        "data_file": file_id,
        "data_version": file_version,
        "team_images_id": team_images_id,
    }
    dataversion_dict_without_team_images_id = {
        "data_file": file_id,
        "data_version": file_version,
    }

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        self.patch_dict_to_json = patch.object(
            load, "dict_to_json", return_value="path/to/json"
        ).start()
        self.patch_load = patch.object(load, "load", return_value=("syn123", 1)).start()

    def test_upload_dataversion_metadata_with_team_images_id(
        self, syn: synapseclient.Synapse
    ):
        # WHEN I call upload_dataversion_metadata with a team_images_id
        process.upload_dataversion_metadata(
            syn=syn,
            file_id=self.file_id,
            file_version=self.file_version,
            team_images_id=self.team_images_id,
            staging_path=STAGING_PATH,
            destination=self.destination,
        )
        # THEN I expect the dict_to_json function to be called with the correct arguments
        self.patch_dict_to_json.assert_called_once_with(
            data_as_dict=self.dataversion_dict_with_team_images_id,
            staging_path=STAGING_PATH,
            filename="dataversion.json",
        )
        # AND I expect the load function to be called with the correct arguments
        self.patch_load.assert_called_once_with(
            file_path="path/to/json",
            provenance=[self.file_id],
            destination=self.destination,
            syn=syn,
        )

    def test_upload_dataversion_metadata_without_team_images_id(
        self, syn: synapseclient.Synapse
    ):
        # WHEN I call upload_dataversion_metadata without a team_images_id
        process.upload_dataversion_metadata(
            syn=syn,
            file_id=self.file_id,
            file_version=self.file_version,
            staging_path=STAGING_PATH,
            destination=self.destination,
            team_images_id=None,
        )
        # THEN I expect the dict_to_json function to be called with the correct arguments
        self.patch_dict_to_json.assert_called_once_with(
            data_as_dict=self.dataversion_dict_without_team_images_id,
            staging_path=STAGING_PATH,
            filename="dataversion.json",
        )
        # AND I expect the load function to be called with the correct arguments
        self.patch_load.assert_called_once_with(
            file_path="path/to/json",
            provenance=[self.file_id],
            destination=self.destination,
            syn=syn,
        )


class TestCheckProvenanceIdFileIdConsistency:
    """Test suite for check_provenance_id_file_id_consistency function."""

    def test_no_provenance_ids(self):
        """Test that empty provenance list returns without error."""
        file_ids = ["syn123.4", "syn456.2"]
        provenance_ids = []

        # Should not raise any exception
        process.check_provenance_id_file_id_consistency(provenance_ids, file_ids)

    def test_both_lists_empty(self):
        """Test with both lists empty."""
        file_ids = []
        provenance_ids = []

        # Should not raise
        process.check_provenance_id_file_id_consistency(provenance_ids, file_ids)

    def test_matching_versions(self):
        """Test that matching versions pass validation."""
        file_ids = ["syn123.4", "syn456.2"]
        provenance_ids = ["syn123.4", "syn789.1"]

        # Should not raise any exception
        process.check_provenance_id_file_id_consistency(provenance_ids, file_ids)

    def test_no_overlap_between_ids(self):
        """Test that non-overlapping IDs pass validation."""
        file_ids = ["syn123.4", "syn456.2"]
        provenance_ids = ["syn789.1", "syn999.3"]  # No overlap

        # Should not raise any exception
        process.check_provenance_id_file_id_consistency(provenance_ids, file_ids)

    def test_version_mismatch_raises_error(self):
        """Test that different versions for same entity raise ValueError."""
        file_ids = ["syn123.4", "syn456.2"]
        provenance_ids = ["syn123.5", "syn789.1"]  # syn123 versions differ

        with pytest.raises(ValueError) as exc_info:
            process.check_provenance_id_file_id_consistency(provenance_ids, file_ids)

        assert "Version mismatch" in str(exc_info.value)
        assert "syn123.5" in str(exc_info.value)
        assert "syn123.4" in str(exc_info.value)


class TestGetProvenanceIds:
    def test_get_provenance_ids_no_provenance(
        self, dataset_object_no_provenance: dict[str, Any]
    ) -> None:
        """Test that when no provenance is provided in the config, only file ids are returned."""
        file_ids = ["syn1111111"]
        expected_provenance_ids = ["syn1111111"]
        provenance_ids = process.get_provenance_ids(
            dataset_object_no_provenance,
            dataset_name="neuropath_corr",
            file_ids=file_ids,
        )
        assert provenance_ids == expected_provenance_ids

    def test_get_provenance_ids_with_provenance(
        self, dataset_object_with_provenance: dict[str, Any]
    ) -> None:
        """Test that when provenance is provided in the config, both file ids and provenance ids are returned."""
        file_ids = ["syn1111111"]
        expected_provenance_ids = ["syn1111111", "syn11111145"]
        provenance_ids = process.get_provenance_ids(
            dataset_object_with_provenance,
            dataset_name="neuropath_corr",
            file_ids=file_ids,
        )
        assert sorted(provenance_ids) == sorted(expected_provenance_ids)

    def test_get_provenance_ids_with_duplicated_provenance(
        self, dataset_object_with_duplicated_provenance: dict[str, Any]
    ) -> None:
        """Test that when duplicated provenance is provided as both file id and provenance, unique values are returned."""
        file_ids = ["syn11111145"]
        expected_provenance_ids = ["syn11111145"]
        provenance_ids = process.get_provenance_ids(
            dataset_object_with_duplicated_provenance,
            dataset_name="neuropath_corr",
            file_ids=file_ids,
        )
        assert provenance_ids == expected_provenance_ids

    def test_error_get_provenance_ids_empty_dataset(self) -> None:
        """Test that an error is raised when the dataset object is empty."""
        file_ids = ["syn1111111"]
        wrong_format_dataset_obj = {
            "neuropath_corr": {
                "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
                "final_format": "json",
                "provenance": "not a list",
                "destination": "syn1111113",
                "gx_enabled": False,
            }
        }
        with pytest.raises(
            ValueError, match="Provenance for dataset 'neuropath_corr' must be a list"
        ):
            process.get_provenance_ids(
                wrong_format_dataset_obj,
                dataset_name="neuropath_corr",
                file_ids=file_ids,
            )

    def test_get_provenance_ids_mixed_list(
        self, dataset_object_provenance_mix_list: dict[str, Any]
    ) -> None:
        """Test that when provenance is provided as a mix of lists and strings, all values are flattened and returned."""
        file_ids = ["syn1111111"]
        expected_provenance_ids = [
            "syn1111111",
            "syn11111145",
            "syn11111146",
            "syn11111147",
        ]
        provenance_ids = process.get_provenance_ids(
            dataset_object_provenance_mix_list,
            dataset_name="neuropath_corr",
            file_ids=file_ids,
        )
        assert sorted(provenance_ids) == sorted(expected_provenance_ids)

    def test_get_provenance_ids_mismatch_file_ids_version(
        self, dataset_provenance_file_ids_mismatch: dict[str, Any]
    ) -> None:
        """Test that when file IDs and provenance IDs have mismatched versions, an error is raised."""
        file_ids = ["syn1111111.1"]
        with pytest.raises(ValueError, match="Version mismatch: "):
            process.get_provenance_ids(
                dataset_provenance_file_ids_mismatch,
                dataset_name="neuropath_corr",
                file_ids=file_ids,
            )


class TestProcessProvenance:
    def setup_method(self):
        # patch.object(...).start() returns the mock, not the patcher -- keep each patcher too,
        # since only the patcher's own .stop() actually undoes the patch (calling .stop() on the
        # mock is a silent no-op, as MagicMock accepts any attribute access).
        self._download_entity_patcher = patch.object(
            extract, "download_entity", return_value=MagicMock()
        )
        self.patch_download_entity = self._download_entity_patcher.start()
        self._entity_to_df_patcher = patch.object(
            extract, "entity_to_df", return_value=pd.DataFrame
        )
        self.patch_entity_to_df = self._entity_to_df_patcher.start()
        self._standardize_column_names_patcher = patch.object(
            utils, "standardize_column_names", return_value=pd.DataFrame
        )
        self.patch_standardize_column_names = (
            self._standardize_column_names_patcher.start()
        )
        self._standardize_values_patcher = patch.object(
            utils, "standardize_values", return_value=pd.DataFrame
        )
        self.patch_standardize_values = self._standardize_values_patcher.start()
        self._df_to_json_patcher = patch.object(
            load, "df_to_json", return_value="path/to/json"
        )
        self.patch_df_to_json = self._df_to_json_patcher.start()
        self._dict_to_json_patcher = patch.object(
            load, "dict_to_json", return_value="path/to/json"
        )
        self.patch_dict_to_json = self._dict_to_json_patcher.start()
        self._load_patcher = patch.object(load, "load", return_value=("syn123", 1))
        self.patch_load = self._load_patcher.start()

    def teardown_method(self):
        self._download_entity_patcher.stop()
        self._entity_to_df_patcher.stop()
        self._standardize_column_names_patcher.stop()
        self._standardize_values_patcher.stop()
        self._df_to_json_patcher.stop()
        self._dict_to_json_patcher.stop()
        self._load_patcher.stop()

    def test_upload_data_without_provenance(
        self, syn: synapseclient.Synapse, dataset_object_no_provenance: dict[str, Any]
    ) -> None:
        """Test that when no provenance is provided in the config, the file id is used as provenance."""
        # WHEN I call upload_data_without_provenance
        process.process_dataset(
            syn=syn,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            upload=True,
            dataset_obj=dataset_object_no_provenance,
        )
        # THEN I expect the load function to be called with file id
        self.patch_load.assert_called_once_with(
            file_path="path/to/json",
            provenance=["syn1111111"],
            destination=dataset_object_no_provenance["neuropath_corr"]["destination"],
            syn=syn,
        )

    def test_upload_data_with_provenance(
        self, syn: synapseclient.Synapse, dataset_object_with_provenance: dict[str, Any]
    ) -> None:
        """Test that when provenance is provided in the config, it is used in the upload."""
        # WHEN I call upload_data_with_provenance
        process.process_dataset(
            syn=syn,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            upload=True,
            dataset_obj=dataset_object_with_provenance,
        )
        # THEN I expect the load function to be called with file id and provenance from config
        call_args = self.patch_load.call_args
        assert call_args[1]["file_path"] == "path/to/json"
        assert sorted(call_args[1]["provenance"]) == sorted(
            ["syn1111111", "syn11111145"]
        )
        assert (
            call_args[1]["destination"]
            == dataset_object_with_provenance["neuropath_corr"]["destination"]
        )

    def test_upload_data_with_duplicated_provenance(
        self,
        syn: synapseclient.Synapse,
        dataset_object_with_duplicated_provenance: dict[str, Any],
    ) -> None:
        """Test that when duplicated provenance is provided in the config, unique values are used in the upload."""
        # WHEN I call upload_data_with_duplicated_provenance
        process.process_dataset(
            syn=syn,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            upload=True,
            dataset_obj=dataset_object_with_duplicated_provenance,
        )
        # THEN I expect the load function to be called with file id and unique provenance from config
        self.patch_load.assert_called_once_with(
            file_path="path/to/json",
            provenance=["syn11111145"],
            destination=dataset_object_with_duplicated_provenance["neuropath_corr"][
                "destination"
            ],
            syn=syn,
        )

    def test_get_provenance_ids_mixed_list(
        self, dataset_object_provenance_mix_list: dict[str, Any]
    ) -> None:
        """Test that when provenance is provided as a mix of lists and strings, all values are flattened and returned."""
        file_ids = ["syn1111111"]
        expected_provenance_ids = [
            "syn1111111",
            "syn11111145",
            "syn11111146",
            "syn11111147",
        ]
        provenance_ids = process.get_provenance_ids(
            dataset_object_provenance_mix_list,
            dataset_name="neuropath_corr",
            file_ids=file_ids,
        )
        assert sorted(provenance_ids) == sorted(expected_provenance_ids)


class TestApplyCustomTransformations:
    """Test the apply_custom_transformations function."""

    @pytest.fixture(scope="function", autouse=True)
    def standard_transform_function(
        self,
    ) -> Callable[[pd.DataFrame, str, Dict[str, pd.DataFrame]], pd.DataFrame]:
        """mock simple transform function that uses standard parameters such as dataframe, dataset_name, datasets"""

        def _standard_transform_function(
            df: pd.DataFrame, dataset_name: str, datasets: Dict[str, pd.DataFrame]
        ) -> pd.DataFrame:
            """mock simple transform function"""
            if dataset_name in datasets:
                aggregated_value = datasets[dataset_name]["value_column"].sum()
                df["aggregated_value"] = aggregated_value
            return df.assign(new_key=dataset_name + "_new_key")

        return _standard_transform_function

    @pytest.fixture(scope="function", autouse=True)
    def special_transform_function(
        self,
    ) -> Callable[[pd.DataFrame, int, Dict[str, pd.DataFrame]], pd.DataFrame]:
        """mock transform function that uses additional parameters"""

        def _mock_transform_with_args(
            df: pd.DataFrame, test_threshold: int
        ) -> pd.DataFrame:
            """mock transform function that takes test_threshold as an argument"""
            return df.assign(new_key=test_threshold)

        return _mock_transform_with_args

    @pytest.mark.parametrize(
        "example_config_with_custom_transform,expected_error",
        # Fails because mock_transform_function_false doesn't exist
        [
            (
                {
                    "neuropath_corr": {
                        "files": [
                            {"name": "test_file_1", "id": "syn1111111", "format": "csv"}
                        ],
                        "final_format": "json",
                        "provenance": ["syn1111111"],
                        "destination": "syn1111113",
                        "gx_enabled": False,
                        "custom_transformations": {
                            "mock_transform_function_false": {
                                "test_threshold": 1,
                                "test_p_value": 2,
                            }
                        },
                    }
                },
                pytest.raises(AttributeError, match="mock_transform_function_false"),
            ),
            # Fails because mock_transform_function_false doesn't exist
            (
                {
                    "neuropath_corr": {
                        "files": [
                            {"name": "test_file_1", "id": "syn1111111", "format": "csv"}
                        ],
                        "final_format": "json",
                        "provenance": ["syn1111111"],
                        "destination": "syn1111113",
                        "gx_enabled": False,
                        "custom_transformations": "mock_transform_function_false",
                    },
                },
                pytest.raises(AttributeError, match="mock_transform_function_false"),
            ),
            # Fails because custom_transformation is mapped to an integer, not a function
            (
                {
                    "neuropath_corr": {
                        "files": [
                            {"name": "test_file_1", "id": "syn1111111", "format": "csv"}
                        ],
                        "final_format": "json",
                        "provenance": ["syn1111111"],
                        "destination": "syn1111113",
                        "gx_enabled": False,
                        "custom_transformations": 1,
                    },
                },
                pytest.raises(
                    TypeError,
                    match="Custom transformation in the config for dataset 'neuropath_corr' should be mapped to a function name with custom parameters if needed. Received: int",
                ),
            ),
        ],
        ids=[
            "invalid_custom_transformations_with_special_params",
            "invalid_custom_transformations_with_standard_params",
            "invalid_type",
        ],
    )
    def test_apply_invalid_custom_transformations(
        self,
        example_config_with_custom_transform: Dict[str, Any],
        expected_error: Exception,
    ) -> None:
        """Test that invalid custom transformations raise an error."""
        with expected_error:
            process.apply_custom_transformations(
                datasets={"test_file_1": pd.DataFrame()},
                dataset_name="neuropath_corr",
                dataset_obj=example_config_with_custom_transform["neuropath_corr"],
            )

    def test_apply_invalid_multi_custom_transformations(
        self,
        special_transform_function: Callable[
            [pd.DataFrame, str, Dict[str, pd.DataFrame]], pd.DataFrame
        ],
    ):
        """Test that when the config file contains multiple custom transformations, the first one gets used and a warning is raised"""
        example_config_with_custom_transform = {
            "neuropath_corr": {
                "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
                "final_format": "json",
                "provenance": ["syn1111111"],
                "destination": "syn1111113",
                "gx_enabled": False,
                "custom_transformations": {
                    "special_transform_function": {"test_threshold": 1},
                    "mock_transform_function_false": {
                        "test_threshold": 1,
                        "test_p_value": 2,
                    },
                },
            },
        }
        with pytest.warns(
            UserWarning,
            match="Please provide a single custom transformation function in the configuration file. * ",
        ):
            with patch.object(
                transform,
                "special_transform_function",
                special_transform_function,
                create=True,
            ):
                process.apply_custom_transformations(
                    datasets={"test_file_1": pd.DataFrame()},
                    dataset_name="neuropath_corr",
                    dataset_obj=example_config_with_custom_transform["neuropath_corr"],
                )

    @pytest.mark.parametrize(
        "example_config_with_custom_transform, function_name, expectation, transformed_df",
        [
            (
                # valid custom transformations with standard parameters
                {
                    "neuropath_corr": {
                        "files": [
                            {"name": "test_file_1", "id": "syn1111111", "format": "csv"}
                        ],
                        "final_format": "json",
                        "provenance": ["syn1111111"],
                        "destination": "syn1111113",
                        "gx_enabled": False,
                        "custom_transformations": "standard_transform_function",
                    }
                },
                "standard_transform_function",
                does_not_raise(),
                pd.DataFrame(
                    {
                        "test_key": ["test_value1", "test_value2"],
                        "value_column": [1, 2],
                        "aggregated_value": [3, 3],
                        "new_key": ["test_file_1_new_key", "test_file_1_new_key"],
                    }
                ),
            ),
            (
                # valid custom transformations with additional parameters
                {
                    "neuropath_corr": {
                        "files": [
                            {"name": "test_file_1", "id": "syn1111111", "format": "csv"}
                        ],
                        "final_format": "json",
                        "provenance": ["syn1111111"],
                        "destination": "syn1111113",
                        "gx_enabled": False,
                        "custom_transformations": {
                            "special_transform_function": {"test_threshold": 1}
                        },
                    }
                },
                "special_transform_function",
                does_not_raise(),
                pd.DataFrame(
                    {
                        "test_key": ["test_value1", "test_value2"],
                        "value_column": [1, 2],
                        "new_key": [1, 1],
                    }
                ),
            ),
        ],
        ids=[
            "valid_custom_transformations_standard_params",
            "valid_custom_transformations_special_params",
        ],
    )
    def test_apply_valid_custom_transformations(
        self,
        standard_transform_function: Callable[
            [pd.DataFrame, str, Dict[str, pd.DataFrame]], pd.DataFrame
        ],
        special_transform_function: Callable[
            [pd.DataFrame, str, Dict[str, pd.DataFrame]], pd.DataFrame
        ],
        function_name: str,
        example_config_with_custom_transform: Dict[str, Any],
        expectation: ContextManager[None],
        transformed_df: pd.DataFrame,
    ) -> None:
        """Test that transformations are applied correctly when a valid transformation function is provided."""

        if function_name == "special_transform_function":
            mocked_transform = special_transform_function
        else:
            mocked_transform = standard_transform_function
        with patch.object(transform, function_name, mocked_transform, create=True):
            with expectation:
                df_transformed = process.apply_custom_transformations(
                    datasets={
                        "test_file_1": pd.DataFrame(
                            {
                                "test_key": ["test_value1", "test_value2"],
                                "value_column": [1, 2],
                            }
                        ),
                    },
                    dataset_name="test_file_1",
                    dataset_obj=example_config_with_custom_transform["neuropath_corr"],
                )
                assert df_transformed.equals(transformed_df)


class TestUploadManifestAndDataversion:
    file_id = "syn123"
    file_version = 1
    team_images_id = "syn987"
    destination = "syn1111113"
    manifest_path = "path/to/manifest"
    manifest_df = pd.DataFrame({"id": ["a", "b", "c"]})

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        # patch.object(...).start() returns the mock, not the patcher -- keep each patcher too,
        # since only the patcher's own .stop() actually undoes the patch (calling .stop() on the
        # mock is a silent no-op, as MagicMock accepts any attribute access).
        self._upload_dataversion_metadata_patcher = patch.object(
            process, "upload_dataversion_metadata", return_value=None
        )
        self.patch_upload_dataversion_metadata = (
            self._upload_dataversion_metadata_patcher.start()
        )
        self._load_patcher = patch.object(
            load, "load", return_value=(self.file_id, self.file_version)
        )
        self.patch_load = self._load_patcher.start()
        yield
        self._upload_dataversion_metadata_patcher.stop()
        self._load_patcher.stop()

    def test_upload_manifest_and_dataversion(self, syn: synapseclient.Synapse) -> None:
        """Test that upload_manifest_and_dataversion calls load.load and upload_dataversion_metadata with correct arguments."""
        process.upload_manifest_and_dataversion(
            syn=syn,
            manifest_path=self.manifest_path,
            manifest_df=self.manifest_df,
            destination=self.destination,
            team_images_id=self.team_images_id,
            staging_path=STAGING_PATH,
        )
        self.patch_load.assert_called_once_with(
            file_path=self.manifest_path,
            provenance=self.manifest_df.id.tolist(),
            destination=self.destination,
            syn=syn,
        )
        self.patch_upload_dataversion_metadata.assert_called_once_with(
            syn=syn,
            file_id=self.file_id,
            file_version=self.file_version,
            team_images_id=self.team_images_id,
            staging_path=STAGING_PATH,
            destination=self.destination,
        )


class TestWriteOutput:
    WRITERS = ("df_to_csv", "dict_to_json", "list_to_json", "df_to_json")

    def setup_method(self):
        self.writers = {
            name: patch.object(load, name, return_value=f"staging/out.{name}").start()
            for name in self.WRITERS
        }

    def teardown_method(self):
        mock.patch.stopall()

    def _write(self, transform_result, final_format):
        return process._write_output(
            transform_result=transform_result,
            final_format=final_format,
            staging_path="staging",
            filename=f"my_dataset.{final_format}",
            dataset_name="my_dataset",
        )

    @pytest.mark.parametrize(
        "final_format, transform_result, expected_writer",
        [
            ("csv", pd.DataFrame({"a": [1]}), "df_to_csv"),
            ("json", {"a": 1}, "dict_to_json"),
            ("json", [{"a": 1}], "list_to_json"),
            ("json", pd.DataFrame({"a": [1]}), "df_to_json"),
        ],
    )
    def test_uses_the_writer_for_the_format_and_result_type(
        self, final_format, transform_result, expected_writer
    ):
        """Test that each format and result type combination uses its own writer."""
        # GIVEN a transform result and a final_format
        # WHEN the output is written
        result = self._write(transform_result, final_format)
        # THEN only the expected writer is called, with the staging path and filename
        for name, writer in self.writers.items():
            if name == expected_writer:
                writer.assert_called_once()
                assert writer.call_args.kwargs["staging_path"] == "staging"
                assert (
                    writer.call_args.kwargs["filename"] == f"my_dataset.{final_format}"
                )
            else:
                writer.assert_not_called()
        # AND the writer's returned path is passed back
        assert result == f"staging/out.{expected_writer}"

    @pytest.mark.parametrize("transform_result", [{"a": 1}, [{"a": 1}]])
    def test_csv_with_dict_or_list_result_raises(self, transform_result):
        """Test that a dict or list result can't be written as a csv."""
        # GIVEN a dict or list transform result
        # WHEN it's written with final_format "csv"
        # THEN it raises an ADTDataProcessingError naming the dataset and result type
        with pytest.raises(ADTDataProcessingError) as exc_info:
            self._write(transform_result, "csv")
        assert "'my_dataset'" in str(exc_info.value)
        assert type(transform_result).__name__ in str(exc_info.value)
        # AND nothing is written
        for writer in self.writers.values():
            writer.assert_not_called()


class TestProcessDataset:
    dataset_object = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
        }
    }

    dataset_object_col_rename = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
            "column_rename": {"col_1": "new_col_1", "col_2": "new_col_2"},
        }
    }

    dataset_object_custom_transform = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
            "custom_transformations": "test_transformation",
        }
    }

    dataset_object_agora_rename = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
            "agora_rename": {"col_1": "new_col_1", "col_2": "new_col_2"},
        }
    }

    dataset_object_gx_enabled = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
            "gx_enabled": True,
        }
    }

    dataset_object_gx_suite = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
            "gx_enabled": True,
            "gx_suite": "shared_suite",
        }
    }

    dataset_object_gx_disabled = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "json",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
            "gx_enabled": False,
        }
    }

    dataset_object_csv = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "csv",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
        }
    }

    dataset_object_csv_with_custom_transform = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "csv",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
            "custom_transformations": "test_transformation",
        }
    }

    dataset_object_tsv = {
        "neuropath_corr": {
            "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
            "final_format": "tsv",
            "provenance": ["syn1111111"],
            "destination": "syn1111113",
        }
    }

    def setup_method(self):
        # patch.object(...).start() returns the mock, not the patcher -- keep each patcher too,
        # since only the patcher's own .stop() actually undoes the patch (calling .stop() on the
        # mock is a silent no-op, as MagicMock accepts any attribute access).
        self._download_entity_patcher = patch.object(
            extract, "download_entity", return_value=MagicMock()
        )
        self.patch_download_entity = self._download_entity_patcher.start()
        self._entity_to_df_patcher = patch.object(
            extract, "entity_to_df", return_value=pd.DataFrame
        )
        self.patch_entity_to_df = self._entity_to_df_patcher.start()
        self._standardize_column_names_patcher = patch.object(
            utils, "standardize_column_names", return_value=pd.DataFrame
        )
        self.patch_standardize_column_names = (
            self._standardize_column_names_patcher.start()
        )
        self._standardize_values_patcher = patch.object(
            utils, "standardize_values", return_value=pd.DataFrame
        )
        self.patch_standardize_values = self._standardize_values_patcher.start()
        self._rename_columns_patcher = patch.object(
            utils, "rename_columns", return_value=pd.DataFrame
        )
        self.patch_rename_columns = self._rename_columns_patcher.start()
        self._df_to_json_patcher = patch.object(
            load, "df_to_json", return_value="path/to/json"
        )
        self.patch_df_to_json = self._df_to_json_patcher.start()
        self._df_to_csv_patcher = patch.object(
            load, "df_to_csv", return_value="path/to/csv"
        )
        self.patch_df_to_csv = self._df_to_csv_patcher.start()
        self._load_patcher = patch.object(load, "load", return_value=("syn123", 1))
        self.patch_load = self._load_patcher.start()
        self._custom_transform_patcher = patch.object(
            process, "apply_custom_transformations", return_value=pd.DataFrame()
        )
        self.patch_custom_transform = self._custom_transform_patcher.start()
        self._dict_to_json_patcher = patch.object(
            load, "dict_to_json", return_value="path/to/json"
        )
        self.patch_dict_to_json = self._dict_to_json_patcher.start()
        self._list_to_json_patcher = patch.object(
            load, "list_to_json", return_value="path/to/json"
        )
        self.patch_list_to_json = self._list_to_json_patcher.start()
        self._gx_runner_run_patcher = patch.object(
            GreatExpectationsRunner,
            "run",
        )
        self.patch_gx_runner_run = self._gx_runner_run_patcher.start()
        self._set_attributes_patcher = patch.object(DatasetReport, "set_attributes")
        self.patch_set_attributes = self._set_attributes_patcher.start()
        self._format_link_patcher = patch.object(
            DatasetReport, "format_link", return_value="test_link"
        )
        self.patch_format_link = self._format_link_patcher.start()

    def teardown_method(self):
        self._download_entity_patcher.stop()
        self._entity_to_df_patcher.stop()
        self._standardize_column_names_patcher.stop()
        self._standardize_values_patcher.stop()
        self._rename_columns_patcher.stop()
        self._df_to_json_patcher.stop()
        self._df_to_csv_patcher.stop()
        self._load_patcher.stop()
        self._custom_transform_patcher.stop()
        self._dict_to_json_patcher.stop()
        self._list_to_json_patcher.stop()
        self._gx_runner_run_patcher.stop()
        self._set_attributes_patcher.stop()
        self._format_link_patcher.stop()

    def test_process_dataset_upload_false_gx_not_specified(
        self, syn: synapseclient.Synapse
    ):
        process.process_dataset(
            dataset_obj=self.dataset_object,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_df_to_json.assert_called_once_with(
            data_as_df=pd.DataFrame,
            staging_path=STAGING_PATH,
            filename="neuropath_corr.json",
        )
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_set_attributes.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_load.assert_not_called()

    def test_process_dataset_upload_false_gx_not_specified_column_rename(
        self, syn: synapseclient.Synapse
    ):
        process.process_dataset(
            dataset_obj=self.dataset_object_col_rename,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_called_once_with(
            data=pd.DataFrame, column_map={"col_1": "new_col_1", "col_2": "new_col_2"}
        )
        self.patch_custom_transform.assert_not_called()

        self.patch_df_to_json.assert_called_once()
        _, kwargs = self.patch_df_to_json.call_args

        assert kwargs["staging_path"] == STAGING_PATH
        assert kwargs["filename"] == "neuropath_corr.json"
        df = kwargs["data_as_df"]
        pd.testing.assert_frame_equal(df(), pd.DataFrame())

        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_set_attributes.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_load.assert_not_called()

    def test_process_dataset_upload_false_gx_not_specified_custom_transformations(
        self, syn: synapseclient.Synapse
    ):
        process.process_dataset(
            dataset_obj=self.dataset_object_custom_transform,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_not_called()

        self.patch_custom_transform.assert_called_once_with(
            datasets={"test_file_1": pd.DataFrame},
            dataset_name="neuropath_corr",
            dataset_obj={
                "files": [{"name": "test_file_1", "id": "syn1111111", "format": "csv"}],
                "final_format": "json",
                "provenance": ["syn1111111"],
                "destination": "syn1111113",
                "custom_transformations": "test_transformation",
            },
        )
        self.patch_df_to_json.assert_called_once()
        _, kwargs = self.patch_df_to_json.call_args

        assert kwargs["staging_path"] == STAGING_PATH
        assert kwargs["filename"] == "neuropath_corr.json"
        pd.testing.assert_frame_equal(kwargs["data_as_df"], pd.DataFrame())
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_set_attributes.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_load.assert_not_called()

    # This test looks like a duplicate of test_process_dataset_upload_false_gx_disabled
    # but it uses the agora_rename configuration with the same util function
    def test_process_dataset_upload_false_gx_not_specified_with_agora_rename(
        self, syn: synapseclient.Synapse
    ):
        process.process_dataset(
            dataset_obj=self.dataset_object_col_rename,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_called_once_with(
            data=pd.DataFrame, column_map={"col_1": "new_col_1", "col_2": "new_col_2"}
        )
        self.patch_custom_transform.assert_not_called()

        self.patch_df_to_json.assert_called_once()
        _, kwargs = self.patch_df_to_json.call_args

        assert kwargs["staging_path"] == STAGING_PATH
        assert kwargs["filename"] == "neuropath_corr.json"
        df = kwargs["data_as_df"]
        pd.testing.assert_frame_equal(df(), pd.DataFrame())

        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_set_attributes.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_load.assert_not_called()

    def test_process_dataset_upload_false_gx_not_specified_type_dict(
        self, syn: synapseclient.Synapse
    ):
        self.patch_standardize_values.return_value = dict()
        process.process_dataset(
            dataset_obj=self.dataset_object,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_df_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_dict_to_json.assert_called_once_with(
            data_as_dict={}, staging_path=STAGING_PATH, filename="neuropath_corr.json"
        )
        self.patch_gx_runner_run.assert_not_called()
        self.patch_set_attributes.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_load.assert_not_called()

    def test_process_dataset_upload_false_gx_not_specified_type_list(
        self, syn: synapseclient.Synapse
    ):
        self.patch_standardize_values.return_value = list()
        process.process_dataset(
            dataset_obj=self.dataset_object,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_df_to_json.assert_not_called()
        self.patch_dict_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_list_to_json.assert_called_once_with(
            data_as_list=[], staging_path=STAGING_PATH, filename="neuropath_corr.json"
        )
        self.patch_gx_runner_run.assert_not_called()
        self.patch_set_attributes.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_load.assert_not_called()

    def test_process_dataset_upload_true_gx_disabled(self, syn: synapseclient.Synapse):
        process.process_dataset(
            dataset_obj=self.dataset_object_gx_disabled,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_df_to_json.assert_called_once_with(
            data_as_df=pd.DataFrame,
            staging_path=STAGING_PATH,
            filename="neuropath_corr.json",
        )
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_set_attributes.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_load.assert_called_once_with(
            file_path=self.patch_dict_to_json.return_value,
            provenance=self.dataset_object["neuropath_corr"]["provenance"],
            destination=self.dataset_object["neuropath_corr"]["destination"],
            syn=syn,
        )

    def test_process_dataset_upload_true_gx_enabled(self, syn: synapseclient.Synapse):
        process.process_dataset(
            dataset_obj=self.dataset_object_gx_enabled,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_df_to_json.assert_called_once_with(
            data_as_df=pd.DataFrame,
            staging_path=STAGING_PATH,
            filename="neuropath_corr.json",
        )
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_called_once()
        self.patch_set_attributes.assert_called()
        self.patch_format_link.assert_called()
        self.patch_load.assert_called_once_with(
            file_path=self.patch_dict_to_json.return_value,
            provenance=self.dataset_object["neuropath_corr"]["provenance"],
            destination=self.dataset_object["neuropath_corr"]["destination"],
            syn=syn,
        )

    def test_process_dataset_gx_suite_defaults_to_dataset_name(
        self, syn: synapseclient.Synapse
    ):
        """When `gx_suite` is omitted, the expectation suite name should default to the
        dataset's own name, preserving today's behavior for every existing dataset."""
        with patch.object(process, "GreatExpectationsRunner") as mock_gx_runner_cls:
            process.process_dataset(
                dataset_obj=self.dataset_object_gx_enabled,
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=True,
            )
        assert (
            mock_gx_runner_cls.call_args.kwargs["expectation_suite_name"]
            == "neuropath_corr"
        )

    def test_process_dataset_gx_suite_overrides_dataset_name(
        self, syn: synapseclient.Synapse
    ):
        """An explicitly configured `gx_suite` should be passed through as the expectation
        suite name, letting a dataset validate against a suite named differently from
        itself."""
        with patch.object(process, "GreatExpectationsRunner") as mock_gx_runner_cls:
            process.process_dataset(
                dataset_obj=self.dataset_object_gx_suite,
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=True,
            )
        assert (
            mock_gx_runner_cls.call_args.kwargs["expectation_suite_name"]
            == "shared_suite"
        )
        assert mock_gx_runner_cls.call_args.kwargs["dataset_name"] == "neuropath_corr"

    def test_process_dataset_passes_gx_nested_columns_to_runner(
        self, syn: synapseclient.Synapse
    ):
        """The dataset's gx_nested_columns are passed to the GX runner."""
        # GIVEN a GX-enabled dataset with nested columns
        dataset_obj = copy.deepcopy(self.dataset_object_gx_enabled)
        dataset_obj["neuropath_corr"]["gx_nested_columns"] = ["a", "b"]

        # WHEN the dataset is processed
        with patch.object(process, "GreatExpectationsRunner") as mock_runner_cls:
            process.process_dataset(
                dataset_obj=dataset_obj,
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
            )

        # THEN the runner gets the nested columns from the config
        assert mock_runner_cls.call_args.kwargs["nested_columns"] == ["a", "b"]

    def test_process_dataset_upload_false_gx_enabled(self, syn: synapseclient.Synapse):
        process.process_dataset(
            dataset_obj=self.dataset_object_gx_enabled,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_df_to_json.assert_called_once_with(
            data_as_df=pd.DataFrame,
            staging_path=STAGING_PATH,
            filename="neuropath_corr.json",
        )
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_called_once()
        self.patch_set_attributes.assert_called()
        self.patch_format_link.assert_called()
        self.patch_load.assert_not_called()

    def test_process_dataset_skip_gx_overrides_gx_enabled(
        self, syn: synapseclient.Synapse
    ):
        # GIVEN a dataset with gx_enabled: true in the config
        # WHEN process_dataset is called with skip_gx=True
        result = process.process_dataset(
            dataset_obj=self.dataset_object_gx_enabled,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
            skip_gx=True,
        )

        # THEN the dataset is still transformed and written to staging
        self.patch_df_to_json.assert_called_once_with(
            data_as_df=pd.DataFrame,
            staging_path=STAGING_PATH,
            filename="neuropath_corr.json",
        )
        # AND GX does not run, no report is produced, and nothing is uploaded
        self.patch_gx_runner_run.assert_not_called()
        self.patch_set_attributes.assert_not_called()
        self.patch_load.assert_not_called()
        assert result is None

    def test_process_dataset_input_validation_runs_before_rename_and_transform(
        self, syn: synapseclient.Synapse, monkeypatch: pytest.MonkeyPatch
    ):
        """A registered input missing a required column fails before rename or transform.

        The patched frame contains column "a" so the error naming column "b" and
        Columns found: a proves validation saw this frame, not an empty one.
        setup_method starts these patches and teardown_method stops them, so
        the return_value override does not leak to other tests.
        """
        monkeypatch.setattr(
            process.validate,
            "INPUT_SPECS",
            {"genotype_label_map": InputSpec(required_columns=["a", "b"])},
        )
        dataset_object = {
            "rna_de_individual": {
                "files": [
                    {"name": "genotype_label_map", "id": "syn1111111", "format": "csv"}
                ],
                "final_format": "json",
                "destination": "syn1111113",
                "column_rename": {"model": "name"},
                "custom_transformations": "test_transformation",
            }
        }
        self.patch_standardize_values.return_value = pd.DataFrame({"a": ["m"]})
        with pytest.raises(
            ADTDataValidationError,
            match=(
                "Missing required columns in genotype_label_map dataset: b.*"
                "Columns found: a"
            ),
        ):
            process.process_dataset(
                dataset_obj=dataset_object,
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
            )
        self.patch_rename_columns.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_df_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()

    def test_process_dataset_schema_key_selects_shared_spec(
        self, syn: synapseclient.Synapse, monkeypatch: pytest.MonkeyPatch
    ):
        """schema selects the shared spec even when a same-named spec also exists.

        The frame is missing both spec_col and extra_col. The error names
        spec_col from schema_spec, not extra_col from named_dataset.
        """
        monkeypatch.setattr(
            process.validate,
            "INPUT_SPECS",
            {
                "schema_spec": InputSpec(required_columns=["spec_col"]),
                "named_dataset": InputSpec(required_columns=["extra_col"]),
            },
        )
        dataset_object = {
            "named_dataset": {
                "files": [
                    {
                        "name": "named_dataset",
                        "id": "syn1111111",
                        "format": "csv",
                        "schema": "schema_spec",
                    }
                ],
                "final_format": "json",
                "destination": "syn1111113",
                "custom_transformations": "test_transformation",
            }
        }
        self.patch_standardize_values.return_value = pd.DataFrame({"model": ["m"]})
        with pytest.raises(ADTDataValidationError, match="spec_col") as exc_info:
            process.process_dataset(
                dataset_obj=dataset_object,
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
            )
        assert "extra_col" not in str(exc_info.value)
        self.patch_rename_columns.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_df_to_json.assert_not_called()

    def test_process_dataset_schema_key_ignores_name_spec(
        self, syn: synapseclient.Synapse, monkeypatch: pytest.MonkeyPatch
    ):
        """A frame that satisfies schema_spec is not checked against named_dataset."""
        monkeypatch.setattr(
            process.validate,
            "INPUT_SPECS",
            {
                "schema_spec": InputSpec(required_columns=["spec_col"]),
                "named_dataset": InputSpec(required_columns=["extra_col"]),
            },
        )
        dataset_object = {
            "named_dataset": {
                "files": [
                    {
                        "name": "named_dataset",
                        "id": "syn1111111",
                        "format": "csv",
                        "schema": "schema_spec",
                    }
                ],
                "final_format": "json",
                "destination": "syn1111113",
                "custom_transformations": "test_transformation",
            }
        }
        self.patch_standardize_values.return_value = pd.DataFrame(
            {"model": ["m"], "spec_col": ["value"]}
        )
        process.process_dataset(
            dataset_obj=dataset_object,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )

    def test_process_dataset_upload_false_gx_not_specified_final_format_csv(
        self, syn: synapseclient.Synapse
    ):
        process.process_dataset(
            dataset_obj=self.dataset_object_csv,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )
        self.patch_download_entity.assert_called_once_with(syn_id="syn1111111", syn=syn)
        self.patch_entity_to_df.assert_called_once_with(
            entity=self.patch_download_entity.return_value,
            syn_id="syn1111111",
            source="csv",
            syn=syn,
        )
        self.patch_standardize_column_names.assert_called_once_with(
            df=self.patch_entity_to_df.return_value
        )
        self.patch_standardize_values.assert_called_once_with(
            df=self.patch_standardize_column_names.return_value
        )
        self.patch_rename_columns.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_df_to_csv.assert_called_once_with(
            df=pd.DataFrame,
            staging_path=STAGING_PATH,
            filename="neuropath_corr.csv",
        )
        self.patch_df_to_json.assert_not_called()
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_set_attributes.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_load.assert_not_called()

    def test_process_dataset_upload_true_gx_disabled_final_format_csv(
        self, syn: synapseclient.Synapse
    ):
        dataset_object_csv_gx_disabled = {
            "neuropath_corr": {
                **self.dataset_object_csv["neuropath_corr"],
                "gx_enabled": False,
            }
        }
        process.process_dataset(
            dataset_obj=dataset_object_csv_gx_disabled,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
        )
        self.patch_df_to_csv.assert_called_once_with(
            df=pd.DataFrame,
            staging_path=STAGING_PATH,
            filename="neuropath_corr.csv",
        )
        self.patch_df_to_json.assert_not_called()
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_load.assert_called_once_with(
            file_path=self.patch_df_to_csv.return_value,
            provenance=self.dataset_object_csv["neuropath_corr"]["provenance"],
            destination=self.dataset_object_csv["neuropath_corr"]["destination"],
            syn=syn,
        )

    def test_process_dataset_upload_true_gx_enabled_final_format_csv(
        self, syn: synapseclient.Synapse
    ):
        dataset_object_csv_gx_disabled = {
            "neuropath_corr": {
                **self.dataset_object_csv["neuropath_corr"],
                "gx_enabled": True,
            }
        }
        process.process_dataset(
            dataset_obj=dataset_object_csv_gx_disabled,
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
        )
        self.patch_df_to_csv.assert_called_once_with(
            df=pd.DataFrame,
            staging_path=STAGING_PATH,
            filename="neuropath_corr.csv",
        )
        self.patch_df_to_json.assert_not_called()
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_gx_runner_run.assert_called_once()
        self.patch_load.assert_called_once_with(
            file_path=self.patch_df_to_csv.return_value,
            provenance=self.dataset_object_csv["neuropath_corr"]["provenance"],
            destination=self.dataset_object_csv["neuropath_corr"]["destination"],
            syn=syn,
        )

    def test_process_dataset_type_dict_final_format_csv_failure(
        self, syn: synapseclient.Synapse
    ):
        # Introduces a mismatch between the custom transform's return type and the supported csv output type (dataframe)
        self.patch_custom_transform.return_value = dict()
        with pytest.raises(
            ADTDataProcessingError,
            match="has final_format 'csv' but its transform produced a dict,",
        ):
            process.process_dataset(
                dataset_obj=self.dataset_object_csv_with_custom_transform,
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
            )
        self.patch_custom_transform.assert_called_once()
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_load.assert_not_called()

    def test_process_dataset_type_list_final_format_csv_failure(
        self, syn: synapseclient.Synapse
    ):
        # Introduces a mismatch between the custom transform's return type and the supported csv output type (dataframe)
        self.patch_custom_transform.return_value = list()
        with pytest.raises(
            ADTDataProcessingError,
            match="has final_format 'csv' but its transform produced a list,",
        ):
            process.process_dataset(
                dataset_obj=self.dataset_object_csv_with_custom_transform,
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
            )
        self.patch_custom_transform.assert_called_once()
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_load.assert_not_called()

    @pytest.mark.parametrize("final_format", ["tsv", "zip", "foo"])
    def test_process_dataset_unsupported_final_format_fails_fast(
        self, syn: synapseclient.Synapse, final_format: str
    ):
        """Test that an unsupported final_format fails before anything is processed.

        The check runs before the transform, so the transform's result type (DataFrame,
        dict or list) can't affect it; only the final_format value is varied.
        """
        # GIVEN a dataset configured with an unsupported final_format
        dataset_obj = copy.deepcopy(self.dataset_object_tsv)
        dataset_obj["neuropath_corr"]["final_format"] = final_format
        # WHEN process_dataset is called
        # THEN it raises an ADTDataProcessingError
        with pytest.raises(ADTDataProcessingError):
            process.process_dataset(
                dataset_obj=dataset_obj,
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
            )
        # AND nothing was downloaded, transformed, written, validated or uploaded
        self.patch_download_entity.assert_not_called()
        self.patch_entity_to_df.assert_not_called()
        self.patch_standardize_column_names.assert_not_called()
        self.patch_standardize_values.assert_not_called()
        self.patch_custom_transform.assert_not_called()
        self.patch_dict_to_json.assert_not_called()
        self.patch_list_to_json.assert_not_called()
        self.patch_df_to_json.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_gx_runner_run.assert_not_called()
        self.patch_load.assert_not_called()


class TestCreateDataManifest:
    walk_children = [
        EntityHeader(
            id="syn123",
            name="not_a_manifest",
            type="org.sagebionetworks.repo.model.FileEntity",
            version_number=1,
        ),
        EntityHeader(
            id="syn456",
            name="data_manifest.csv",
            type="org.sagebionetworks.repo.model.FileEntity",
            version_number=1,
        ),
    ]
    manifest_rows = [
        {"id": "syn123", "version": 1},
        {"id": "syn456", "version": 2},
    ]

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        self.mock_folder_instance = mock.MagicMock()
        self.mock_folder_instance.get.return_value = self.mock_folder_instance
        self.mock_folder_instance.walk.return_value = iter(
            [(("parent_name", "syn1111111"), [], self.walk_children)]
        )
        self.patch_folder_class = patch.object(
            process, "Folder", return_value=self.mock_folder_instance
        ).start()

    def teardown_method(self):
        mock.patch.stopall()

    def test_create_data_manifest_parent_none(self, syn: synapseclient.Synapse):
        # WHEN I call create_data_manifest with a parent of None
        result = process.create_data_manifest(syn=syn, parent=None)
        # THEN I expect the result to be None
        assert result is None
        # AND I expect the Folder class to never be constructed
        self.patch_folder_class.assert_not_called()

    def test_create_data_manifest_with_string_parent(self, syn: synapseclient.Synapse):
        # WHEN I call create_data_manifest with a synapse id string as the parent
        result_df = process.create_data_manifest(syn=syn, parent="syn1111111")
        # THEN I expect a Folder to be constructed for that id and fetched with the
        # caller's syn session
        self.patch_folder_class.assert_called_once_with(id="syn1111111")
        self.mock_folder_instance.get.assert_called_once_with(synapse_client=syn)
        # AND I expect walk() to be called non-recursively, also using that session
        self.mock_folder_instance.walk.assert_called_once_with(
            recursive=False, synapse_client=syn
        )
        # AND I expect the result to be a dataframe with the correct rows
        # Including incrementing the version number for the data_manifest.csv file
        pd.testing.assert_frame_equal(result_df, pd.DataFrame(self.manifest_rows))

    def test_create_data_manifest_with_folder_parent(self, syn: synapseclient.Synapse):
        # WHEN I call create_data_manifest with an already-constructed Folder as the parent
        folder_parent = mock.MagicMock()
        folder_parent.walk.return_value = iter(
            [(("parent_name", "syn1111111"), [], self.walk_children)]
        )
        result_df = process.create_data_manifest(syn=syn, parent=folder_parent)
        # THEN I expect it to be walked directly, without being re-fetched via Folder(...)
        self.patch_folder_class.assert_not_called()
        folder_parent.get.assert_not_called()
        folder_parent.walk.assert_called_once_with(recursive=False, synapse_client=syn)
        # AND I expect the result to be a dataframe with the correct rows
        pd.testing.assert_frame_equal(result_df, pd.DataFrame(self.manifest_rows))


class TestProcessAllFiles:
    config_path = "./path/to/config"

    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self):
        self.test_reporter = DatasetReport(
            data_set="test_dataset",
            gx_report_file="syn123",
            gx_report_version=1,
            gx_report_link="test_link",
            gx_failures=False,
            gx_failure_message="test_message",
            adt_output_file="syn456",
            adt_output_version=1,
            adt_output_link="test_link",
        )
        self.patch_get_config = patch.object(
            utils,
            "_get_config",
            return_value={
                "destination": "destination",
                "gx_folder": GX_FOLDER,
                "gx_table": "syn321",
                "staging_path": STAGING_PATH,
                "team_images_id": "syn987",
                "datasets": [{"a": {"b": "c"}}, {"d": {"e": "f"}}, {"g": {"h": "i"}}],
            },
        ).start()
        self.patch_create_temp_location = patch.object(
            load, "create_temp_location", return_value=None
        ).start()
        self.patch_process_dataset = patch.object(
            process, "process_dataset", return_value=self.test_reporter
        ).start()
        self.patch_add_report = patch.object(
            ADTGXReporter,
            "add_report",
        ).start()
        self.patch_format_link = patch.object(
            DatasetReport, "format_link", return_value="test_link"
        ).start()
        self.patch_create_data_manifest = patch.object(
            process,
            "create_data_manifest",
            return_value=pd.DataFrame({"id": ["a", "b", "c"]}),
        ).start()
        self.patch_df_to_csv = patch.object(
            load, "df_to_csv", return_value="path/to/csv"
        ).start()
        self.patch_upload_manifest_and_dataversion = patch.object(
            process,
            "upload_manifest_and_dataversion",
            return_value=("syn123", 1),
        ).start()
        self.patch_update_table = patch.object(
            ADTGXReporter,
            "update_table",
        ).start()

    def teardown_method(self):
        mock.patch.stopall()

    def test_process_all_files_upload_false(self, syn: synapseclient.Synapse):
        # WHEN process_all_files is called with upload=False
        process.process_all_files(
            syn=syn,
            config_path=self.config_path,
            platform=Platform.LOCAL,
            run_id="123",
            upload=False,
        )
        # THEN each dataset is processed with upload=False
        self.patch_get_config.assert_called_once_with(config_path=self.config_path)
        self.patch_create_temp_location.assert_called_once_with(
            staging_path=STAGING_PATH
        )
        self.patch_process_dataset.assert_any_call(
            dataset_obj={"a": {"b": "c"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
            skip_gx=False,
        )
        self.patch_process_dataset.assert_any_call(
            dataset_obj={"d": {"e": "f"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
            skip_gx=False,
        )
        self.patch_process_dataset.assert_any_call(
            dataset_obj={"g": {"h": "i"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
            skip_gx=False,
        )
        self.patch_add_report.assert_any_call(self.patch_process_dataset.return_value)
        # AND the manifest is not created or uploaded
        self.patch_create_data_manifest.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_upload_manifest_and_dataversion.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_update_table.assert_called_once()

    def test_process_all_files_upload_true(self, syn: synapseclient.Synapse):
        # WHEN process_all_files is called with upload=True and skip_manifest=False (default)
        process.process_all_files(
            syn=syn,
            config_path=self.config_path,
            platform=Platform.LOCAL,
            run_id="123",
            upload=True,
        )
        # THEN each dataset is processed with upload=True
        self.patch_get_config.assert_called_once_with(config_path=self.config_path)
        self.patch_create_temp_location.assert_called_once_with(
            staging_path=STAGING_PATH
        )
        self.patch_process_dataset.assert_any_call(
            dataset_obj={"a": {"b": "c"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
            skip_gx=False,
        )
        self.patch_process_dataset.assert_any_call(
            dataset_obj={"d": {"e": "f"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
            skip_gx=False,
        )
        self.patch_process_dataset.assert_any_call(
            dataset_obj={"g": {"h": "i"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
            skip_gx=False,
        )
        self.patch_add_report.assert_any_call(self.patch_process_dataset.return_value)
        # AND the manifest CSV is created locally
        self.patch_create_data_manifest.assert_called_once_with(
            parent="destination", syn=syn
        )
        self.patch_df_to_csv.assert_called_once_with(
            df=self.patch_create_data_manifest.return_value,
            staging_path=STAGING_PATH,
            filename="data_manifest.csv",
        )
        # AND the manifest and dataversion.json are uploaded to Synapse
        self.patch_upload_manifest_and_dataversion.assert_called_once_with(
            syn=syn,
            staging_path=STAGING_PATH,
            manifest_path="path/to/csv",
            manifest_df=self.patch_create_data_manifest.return_value,
            team_images_id="syn987",
            destination="destination",
        )

        self.patch_format_link.assert_called_once_with(syn_id="syn123", version=1)
        self.patch_update_table.assert_called_once()

    def test_process_all_files_skip_gx(self, syn: synapseclient.Synapse):
        # WHEN process_all_files is called with skip_gx=True and upload=False
        process.process_all_files(
            syn=syn,
            config_path=self.config_path,
            platform=Platform.LOCAL,
            run_id="123",
            upload=False,
            skip_gx=True,
        )

        # THEN every dataset is processed with skip_gx=True
        assert self.patch_process_dataset.call_count == 3
        for dataset_obj in [{"a": {"b": "c"}}, {"d": {"e": "f"}}, {"g": {"h": "i"}}]:
            self.patch_process_dataset.assert_any_call(
                dataset_obj=dataset_obj,
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
                skip_gx=True,
            )

    def test_process_all_files_skip_gx_with_upload_raises(
        self, syn: synapseclient.Synapse
    ):
        # WHEN process_all_files is called with both skip_gx=True and upload=True
        # THEN it refuses to run, so unvalidated data cannot be uploaded
        with pytest.raises(ValueError, match="--no-gx"):
            process.process_all_files(
                syn=syn,
                config_path=self.config_path,
                platform=Platform.LOCAL,
                run_id="123",
                upload=True,
                skip_gx=True,
            )

        # AND no datasets are processed and nothing is written to Synapse
        self.patch_process_dataset.assert_not_called()
        self.patch_upload_manifest_and_dataversion.assert_not_called()
        self.patch_update_table.assert_not_called()

    def test_process_all_files_upload_true_skip_manifest(
        self, syn: synapseclient.Synapse
    ):
        # WHEN process_all_files is called with upload=True and skip_manifest=True
        process.process_all_files(
            syn=syn,
            config_path=self.config_path,
            platform=Platform.LOCAL,
            run_id="123",
            upload=True,
            skip_manifest=True,
        )
        # THEN the manifest is not created or uploaded
        self.patch_create_data_manifest.assert_not_called()
        self.patch_df_to_csv.assert_not_called()
        self.patch_upload_manifest_and_dataversion.assert_not_called()
        self.patch_format_link.assert_not_called()
        self.patch_update_table.assert_called_once()

    def test_process_all_files_defaults_staging_path_when_undefined(
        self, syn: synapseclient.Synapse
    ):
        config_without_staging_path = {
            "destination": "destination",
            "gx_folder": GX_FOLDER,
            "gx_table": "syn321",
            "team_images_id": "syn987",
            "datasets": [{"a": {"b": "c"}}],
        }
        with patch.object(
            utils, "_get_config", return_value=config_without_staging_path
        ):
            process.process_all_files(
                syn=syn,
                config_path=self.config_path,
                platform=Platform.LOCAL,
                run_id="123",
                upload=False,
            )
        self.patch_create_temp_location.assert_called_once_with(
            staging_path="./staging"
        )
        self.patch_process_dataset.assert_any_call(
            dataset_obj={"a": {"b": "c"}},
            staging_path="./staging",
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
            skip_gx=False,
        )

    def test_process_all_files_upload_false_gx_failure(
        self, syn: synapseclient.Synapse
    ):
        with pytest.raises(
            ADTDataProcessingError,
            match="\nData Processing has failed for one or more data sources. Refer to the list of errors below to address issues:",
        ):
            self.patch_process_dataset.return_value.gx_failures = True
            process.process_all_files(
                syn=syn,
                config_path=self.config_path,
                platform=Platform.LOCAL,
                run_id="123",
                upload=False,
            )
            self.patch_get_config.assert_called_once_with(config_path=self.config_path)
            self.patch_create_temp_location.assert_called_once_with(
                staging_path=STAGING_PATH
            )
            self.patch_process_dataset.assert_any_call(
                dataset_obj={"a": {"b": "c"}},
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
                skip_gx=False,
            )
            self.patch_process_dataset.assert_any_call(
                dataset_obj={"d": {"e": "f"}},
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
                skip_gx=False,
            )
            self.patch_process_dataset.assert_any_call(
                dataset_obj={"g": {"h": "i"}},
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
                skip_gx=False,
            )
            self.patch_add_report.assert_any_call(
                self.patch_process_dataset.return_value
            )
            self.patch_create_data_manifest.assert_not_called()
            self.patch_df_to_csv.assert_not_called()
            self.patch_upload_manifest_and_dataversion.assert_not_called()
            self.patch_format_link.assert_not_called()
            self.patch_update_table.assert_called_once()

    def test_process_all_files_upload_false_process_dataset_fail(
        self, syn: synapseclient.Synapse
    ):
        with pytest.raises(ADTDataProcessingError, match="test"):
            self.patch_process_dataset.side_effect = Exception("test")
            process.process_all_files(
                syn=syn,
                config_path=self.config_path,
                platform=Platform.LOCAL,
                run_id="123",
                upload=False,
            )
            self.patch_get_config.assert_called_once_with(config_path=self.config_path)
            self.patch_create_temp_location.assert_called_once_with(
                staging_path=STAGING_PATH
            )
            self.patch_process_dataset.assert_any_call(
                dataset_obj={"a": {"b": "c"}},
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
                skip_gx=False,
            )
            self.patch_process_dataset.assert_any_call(
                dataset_obj={"d": {"e": "f"}},
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
                skip_gx=False,
            )
            self.patch_process_dataset.assert_any_call(
                dataset_obj={"g": {"h": "i"}},
                staging_path=STAGING_PATH,
                gx_folder=GX_FOLDER,
                syn=syn,
                upload=False,
                skip_gx=False,
            )
            self.patch_add_report.assert_any_call(
                self.patch_process_dataset.return_value
            )
            self.patch_create_data_manifest.assert_not_called()
            self.patch_df_to_csv.assert_not_called()
            self.patch_upload_manifest_and_dataversion.assert_not_called()
            self.patch_format_link.assert_not_called()
            self.patch_update_table.assert_called_once()

    def test_process_all_files_filter_datasets(
        self, syn: synapseclient.Synapse
    ) -> None:
        """Verify that only the specified dataset is processed when filter_datasets is set to a single name.
        The config contains three datasets ("a", "d", "g"), but only "a" should be processed.
        """
        # WHEN process_all_files is called with filter_datasets=["a"]
        process.process_all_files(
            syn=syn,
            config_path=self.config_path,
            platform=Platform.LOCAL,
            filter_datasets=["a"],
            run_id="123",
        )

        # THEN the config is loaded and the staging location is created as normal
        self.patch_get_config.assert_called_once_with(config_path=self.config_path)
        self.patch_create_temp_location.assert_called_once_with(
            staging_path=STAGING_PATH
        )

        # AND only dataset "a" is processed — "d" and "g" are skipped
        called_dataset = [
            list(call.kwargs["dataset_obj"].keys())[0]
            for call in self.patch_process_dataset.call_args_list
        ]
        assert called_dataset == ["a"]
        assert self.patch_process_dataset.call_count == 1
        self.patch_process_dataset.assert_called_once_with(
            dataset_obj={"a": {"b": "c"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
            skip_gx=False,
        )

    def test_process_all_files_filter_datasets_no_match(
        self, syn: synapseclient.Synapse
    ) -> None:
        """Verify that a ValueError is raised when filter_datasets contains names not present in the config."""
        # WHEN process_all_files is called with a dataset name that does not exist in the config
        # THEN a ValueError is raised with a message identifying the unmatched names
        with pytest.raises(
            ValueError, match="No datasets found matching: \\['non_existent_dataset'\\]"
        ):
            process.process_all_files(
                syn=syn,
                config_path=self.config_path,
                platform=Platform.LOCAL,
                filter_datasets=["non_existent_dataset"],
                run_id="123",
            )

    def test_process_multiple_files_filter_datasets(
        self, syn: synapseclient.Synapse
    ) -> None:
        """Verify that multiple datasets are processed when filter_datasets contains more than one name.
        The config contains three datasets ("a", "d", "g"), and only "a" and "d" should be processed.
        """
        # WHEN process_all_files is called with filter_datasets=["a", "d"]
        process.process_all_files(
            syn=syn,
            config_path=self.config_path,
            platform=Platform.LOCAL,
            filter_datasets=["a", "d"],
            run_id="123",
        )

        # THEN the config is loaded and the staging location is created as normal
        self.patch_get_config.assert_called_once_with(config_path=self.config_path)
        self.patch_create_temp_location.assert_called_once_with(
            staging_path=STAGING_PATH
        )

        # AND exactly "a" and "d" are processed in config order — "g" is skipped
        called_dataset = [
            list(call.kwargs["dataset_obj"].keys())[0]
            for call in self.patch_process_dataset.call_args_list
        ]
        assert called_dataset == ["a", "d"]
        assert self.patch_process_dataset.call_count == 2
        self.patch_process_dataset.assert_any_call(
            dataset_obj={"a": {"b": "c"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
            skip_gx=False,
        )
        self.patch_process_dataset.assert_any_call(
            dataset_obj={"d": {"e": "f"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
            skip_gx=False,
        )

    def test_process_duplicated_dataset_names_filter_datasets(
        self, syn: synapseclient.Synapse
    ) -> None:
        """Verify that a dataset is not processed more than once when its name appears multiple times in filter_datasets.
        This guards against double-processing when a user passes --dataset a --dataset a or --dataset a,a.
        """
        # WHEN process_all_files is called with a duplicated dataset name in filter_datasets
        process.process_all_files(
            syn=syn,
            config_path=self.config_path,
            platform=Platform.LOCAL,
            filter_datasets=["a", "a"],
            run_id="123",
        )

        # THEN the config is loaded and the staging location is created as normal
        self.patch_get_config.assert_called_once_with(config_path=self.config_path)
        self.patch_create_temp_location.assert_called_once_with(
            staging_path=STAGING_PATH
        )

        # AND dataset "a" is processed exactly once despite appearing twice in the filter
        called_dataset = [
            list(call.kwargs["dataset_obj"].keys())[0]
            for call in self.patch_process_dataset.call_args_list
        ]
        assert called_dataset == ["a"]
        assert self.patch_process_dataset.call_count == 1
        self.patch_process_dataset.assert_called_once_with(
            dataset_obj={"a": {"b": "c"}},
            staging_path=STAGING_PATH,
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=True,
            skip_gx=False,
        )

    def test_process_all_files_rejects_unexpanded_folders(
        self, syn: synapseclient.Synapse
    ) -> None:
        """adt process fails before download if the config still has a folders key."""
        self.patch_get_config.return_value = {
            "destination": "destination",
            "gx_folder": GX_FOLDER,
            "gx_table": "syn321",
            "staging_path": STAGING_PATH,
            "datasets": [
                {"keep": {"files": []}},
                {
                    "needs_expand": {
                        "files": [],
                        "folders": [
                            {
                                "name": "results_file",
                                "id": "synFOLDER",
                                "format": "tsv",
                            }
                        ],
                    }
                },
            ],
        }
        with pytest.raises(ValueError, match="adt expand"):
            process.process_all_files(
                syn=syn,
                config_path=self.config_path,
                platform=Platform.LOCAL,
                upload=False,
            )
        self.patch_create_temp_location.assert_not_called()
        self.patch_process_dataset.assert_not_called()


class TestProcessCLI:
    """Tests for the `process` CLI command"""

    runner = CliRunner()

    @pytest.fixture(autouse=True)
    def patch_dependencies(self):
        with (
            patch.object(utils, "_login_to_synapse", return_value=None) as mock_login,
            patch.object(process, "process_all_files") as mock_process_all_files,
        ):
            self.mock_login = mock_login
            self.mock_process_all_files = mock_process_all_files
            yield

    def test_process_cli_no_dataset_flag(self) -> None:
        """When --dataset is omitted, filter_datasets should be None (process all)."""
        # WHEN the CLI is invoked without a --dataset flag
        result = self.runner.invoke(process.app, ["process", "path/to/config"])

        # THEN the command succeeds and filter_datasets is None, meaning all datasets are processed
        assert result.exit_code == 0
        self.mock_process_all_files.assert_called_once()
        assert self.mock_process_all_files.call_args.kwargs["filter_datasets"] is None

    def test_process_cli_single_dataset(self) -> None:
        """A single --dataset flag passes a one-element list to process_all_files."""
        # WHEN the CLI is invoked with a single --dataset flag
        result = self.runner.invoke(
            process.app, ["process", "path/to/config", "--dataset", "gene_info"]
        )

        # THEN the command succeeds and filter_datasets contains exactly the specified dataset name
        assert result.exit_code == 0
        assert self.mock_process_all_files.call_args.kwargs["filter_datasets"] == [
            "gene_info"
        ]

    def test_process_cli_repeated_dataset_flags(self) -> None:
        """Repeated --dataset flags are combined into a list."""
        # WHEN the CLI is invoked with --dataset specified multiple times
        result = self.runner.invoke(
            process.app,
            [
                "process",
                "path/to/config",
                "--dataset",
                "gene_info",
                "--dataset",
                "team_info",
            ],
        )

        # THEN the command succeeds and filter_datasets contains all specified dataset names
        assert result.exit_code == 0
        assert self.mock_process_all_files.call_args.kwargs["filter_datasets"] == [
            "gene_info",
            "team_info",
        ]

    def test_process_cli_comma_separated_datasets(self) -> None:
        """A comma-separated value in --dataset is split into individual names."""
        # WHEN the CLI is invoked with a comma-separated list of dataset names in a single --dataset flag
        result = self.runner.invoke(
            process.app,
            ["process", "path/to/config", "--dataset", "gene_info,team_info"],
        )

        # THEN the command succeeds and filter_datasets contains each name as a separate entry
        assert result.exit_code == 0
        assert self.mock_process_all_files.call_args.kwargs["filter_datasets"] == [
            "gene_info",
            "team_info",
        ]

    def test_process_cli_comma_separated_with_spaces(self) -> None:
        """Whitespace around comma-separated names is stripped."""
        # WHEN the CLI is invoked with a comma-separated list that includes surrounding whitespace
        result = self.runner.invoke(
            process.app,
            ["process", "path/to/config", "--dataset", "gene_info, team_info"],
        )

        # THEN the command succeeds and dataset names are trimmed before being passed to process_all_files
        assert result.exit_code == 0
        assert self.mock_process_all_files.call_args.kwargs["filter_datasets"] == [
            "gene_info",
            "team_info",
        ]

    def test_process_cli_no_gx_flag_omitted(self) -> None:
        """Without --no-gx, GX runs as configured for each dataset."""
        # WHEN the CLI is invoked without --no-gx
        result = self.runner.invoke(process.app, ["process", "path/to/config"])

        # THEN skip_gx is False
        assert result.exit_code == 0
        assert self.mock_process_all_files.call_args.kwargs["skip_gx"] is False

    def test_process_cli_no_gx(self) -> None:
        """--no-gx passes skip_gx=True to process_all_files."""
        # WHEN the CLI is invoked with --no-gx
        result = self.runner.invoke(
            process.app, ["process", "path/to/config", "--no-gx"]
        )

        # THEN the command succeeds and skip_gx is True
        assert result.exit_code == 0
        assert self.mock_process_all_files.call_args.kwargs["skip_gx"] is True


class TestFindDataset:
    """Tests for `_find_dataset`"""

    CONFIG = {"datasets": [{"gene_info": {"files": []}}, {"team_info": {}}]}

    def test_returns_dataset_entry(self) -> None:
        # WHEN the dataset is in the config
        result = process._find_dataset(self.CONFIG, "team_info")

        # THEN its single-key entry is returned
        assert result == {"team_info": {}}

    def test_raises_when_dataset_missing(self) -> None:
        # WHEN no dataset in the config has the given name
        # THEN a ValueError names the missing dataset
        with pytest.raises(ValueError, match="'model_details' was not found"):
            process._find_dataset(self.CONFIG, "model_details")


class TestGetGxNestedColumns:
    """Tests for `_get_gx_nested_columns`"""

    def test_returns_nested_columns(self) -> None:
        # WHEN the dataset sets gx_nested_columns
        result = process._get_gx_nested_columns(
            {"model_details": {"gx_nested_columns": ["biomarkers", "pathology"]}}
        )

        # THEN its list is returned
        assert result == ["biomarkers", "pathology"]

    def test_returns_none_when_not_set(self) -> None:
        # WHEN the dataset doesn't set gx_nested_columns
        result = process._get_gx_nested_columns({"gene_info": {"files": []}})

        # THEN None is returned
        assert result is None


class TestValidateCLI:
    """Tests for the `validate` CLI command"""

    runner = CliRunner()

    @pytest.fixture(autouse=True)
    def setup(self, tmp_path):
        self.data_file = tmp_path / "model_details.json"
        self.data_file.write_text("[]")
        with patch.object(process, "GreatExpectationsRunner") as mock_runner_cls:
            self.mock_runner_cls = mock_runner_cls
            self.mock_runner = mock_runner_cls.return_value
            self.mock_runner.check_if_expectation_suite_exists.return_value = True
            self.mock_runner.failures = False
            self.mock_runner.failure_message = None
            self.mock_runner.warning_message = None
            yield

    def test_suite_defaults_to_file_name(self) -> None:
        # WHEN validate is invoked without --suite or --config
        result = self.runner.invoke(process.app, ["validate", str(self.data_file)])

        # THEN it validates against the suite named like the file, locally only
        assert result.exit_code == 0
        self.mock_runner_cls.assert_called_once_with(
            syn=None,
            dataset_path=str(self.data_file),
            dataset_name="model_details",
            staging_path=process.DEFAULT_STAGING_PATH,
            upload_folder=None,
            nested_columns=None,
            expectation_suite_name="model_details",
        )
        self.mock_runner.run.assert_called_once()

    def test_suite_option_overrides_file_name(self) -> None:
        # WHEN validate is invoked with --suite
        result = self.runner.invoke(
            process.app, ["validate", str(self.data_file), "--suite", "other_suite"]
        )

        # THEN that suite is used, and the dataset is still named after the file
        assert result.exit_code == 0
        kwargs = self.mock_runner_cls.call_args.kwargs
        assert kwargs["expectation_suite_name"] == "other_suite"
        assert kwargs["dataset_name"] == "model_details"

    def test_config_supplies_nested_columns_and_staging_path(self) -> None:
        # GIVEN a config that defines the dataset's gx_nested_columns and a staging path
        config = {
            "staging_path": "./staging/model_ad",
            "datasets": [{"model_details": {"gx_nested_columns": ["biomarkers"]}}],
        }
        with patch.object(utils, "_get_config", return_value=config):
            # WHEN validate is invoked with --config
            result = self.runner.invoke(
                process.app,
                ["validate", str(self.data_file), "--config", "path/to/config"],
            )

        # THEN the nested columns and staging path come from the config
        assert result.exit_code == 0
        kwargs = self.mock_runner_cls.call_args.kwargs
        assert kwargs["nested_columns"] == ["biomarkers"]
        assert kwargs["staging_path"] == "./staging/model_ad"

    def test_config_gx_suite_is_used(self) -> None:
        # GIVEN a config whose dataset sets gx_suite
        config = {
            "datasets": [
                {
                    "model_details": {
                        "gx_suite": "shared_suite",
                        "gx_nested_columns": ["biomarkers"],
                    }
                }
            ],
        }
        with patch.object(utils, "_get_config", return_value=config):
            # WHEN validate is invoked with --config and no --suite
            result = self.runner.invoke(
                process.app,
                ["validate", str(self.data_file), "--config", "path/to/config"],
            )

        # THEN the configured suite is used for the dataset named after the file
        assert result.exit_code == 0
        kwargs = self.mock_runner_cls.call_args.kwargs
        assert kwargs["dataset_name"] == "model_details"
        assert kwargs["expectation_suite_name"] == "shared_suite"
        assert kwargs["nested_columns"] == ["biomarkers"]

    def test_config_without_gx_suite_defaults_to_file_name(self) -> None:
        # GIVEN a config whose dataset doesn't set gx_suite
        config = {"datasets": [{"model_details": {}}]}
        with patch.object(utils, "_get_config", return_value=config):
            # WHEN validate is invoked with --config and no --suite
            result = self.runner.invoke(
                process.app,
                ["validate", str(self.data_file), "--config", "path/to/config"],
            )

        # THEN the suite named like the file is used
        assert result.exit_code == 0
        assert (
            self.mock_runner_cls.call_args.kwargs["expectation_suite_name"]
            == "model_details"
        )

    def test_suite_option_overrides_config_gx_suite(self) -> None:
        # GIVEN a config whose dataset sets gx_suite
        config = {
            "staging_path": "./staging/model_ad",
            "datasets": [
                {
                    "model_details": {
                        "gx_suite": "shared_suite",
                        "gx_nested_columns": ["biomarkers"],
                    }
                }
            ],
        }
        with patch.object(utils, "_get_config", return_value=config):
            # WHEN validate is invoked with both --suite and --config
            result = self.runner.invoke(
                process.app,
                [
                    "validate",
                    str(self.data_file),
                    "--suite",
                    "other_suite",
                    "--config",
                    "path/to/config",
                ],
            )

        # THEN --suite wins, and the nested columns and staging path still come from the file's dataset
        assert result.exit_code == 0
        kwargs = self.mock_runner_cls.call_args.kwargs
        assert kwargs["dataset_name"] == "model_details"
        assert kwargs["expectation_suite_name"] == "other_suite"
        assert kwargs["nested_columns"] == ["biomarkers"]
        assert kwargs["staging_path"] == "./staging/model_ad"
        self.mock_runner.run.assert_called_once()

    def test_config_lookup_uses_file_name_not_suite(self) -> None:
        # GIVEN a config with a dataset named like the --suite value but not like the file
        config = {"datasets": [{"model_overview": {}}]}
        with patch.object(utils, "_get_config", return_value=config):
            # WHEN validate is invoked on model_details.json with --suite model_overview and --config
            result = self.runner.invoke(
                process.app,
                [
                    "validate",
                    str(self.data_file),
                    "--suite",
                    "model_overview",
                    "--config",
                    "path/to/config",
                ],
            )

        # THEN the file's dataset isn't found, so it exits with a usage error before running GX
        assert result.exit_code == 2
        self.mock_runner_cls.assert_not_called()

    def test_dataset_missing_from_config_is_rejected(self) -> None:
        # GIVEN a config without the dataset
        config = {"datasets": [{"gene_info": {}}]}
        with patch.object(utils, "_get_config", return_value=config):
            # WHEN validate is invoked with that config
            result = self.runner.invoke(
                process.app,
                ["validate", str(self.data_file), "--config", "path/to/config"],
            )

        # THEN it exits with a usage error before running GX
        assert result.exit_code == 2
        self.mock_runner_cls.assert_not_called()

    def test_missing_suite_is_rejected(self) -> None:
        # GIVEN no expectation suite with the requested name
        self.mock_runner.check_if_expectation_suite_exists.return_value = False
        self.mock_runner.context.list_expectation_suite_names.return_value = [
            "gene_info",
            "metabolomics",
        ]

        # WHEN validate is invoked
        result = self.runner.invoke(process.app, ["validate", str(self.data_file)])

        # THEN it exits with a usage error listing the available suites, without running GX
        assert result.exit_code == 2
        assert "gene_info, metabolomics" in result.output
        self.mock_runner.run.assert_not_called()

    def test_failures_raise_data_validation_error(self) -> None:
        # GIVEN a validation run with failed expectations
        self.mock_runner.failures = True
        self.mock_runner.failure_message = "failures"

        # WHEN validate is invoked
        result = self.runner.invoke(process.app, ["validate", str(self.data_file)])

        # THEN it raises the same error `adt process` uses for GX failures, and exits with code 1
        assert isinstance(result.exception, ADTDataValidationError)
        assert str(result.exception) == "failures"
        assert result.exit_code == 1

    def test_warnings_only_exit_with_code_0(self) -> None:
        # GIVEN a validation run with warnings but no failures
        self.mock_runner.warnings = True
        self.mock_runner.warning_message = "warnings"

        # WHEN validate is invoked
        result = self.runner.invoke(process.app, ["validate", str(self.data_file)])

        # THEN it exits with code 0
        assert result.exit_code == 0

    def test_missing_file_is_rejected(self, tmp_path) -> None:
        # WHEN validate is invoked with a file that doesn't exist
        result = self.runner.invoke(
            process.app, ["validate", str(tmp_path / "missing.json")]
        )

        # THEN it exits with a usage error without running GX
        assert result.exit_code == 2
        self.mock_runner_cls.assert_not_called()


def test_process_dataset_reads_gzipped_tsv(syn: synapseclient.Synapse, tmp_path):
    """A .tsv.gz source file is extracted, standardized, and written as JSON."""
    source = pd.DataFrame({"gene": ["A", "B"], "value": [1, 2]})
    gzipped_path = tmp_path / "test_file.tsv.gz"
    source.to_csv(gzipped_path, sep="\t", index=False)
    staging = tmp_path / "staging"
    staging.mkdir()

    # Input validation is patched out because the test file has no input spec.
    with patch.object(
        extract, "get", return_value=mock.MagicMock(path=str(gzipped_path))
    ), patch.object(process.validate, "validate_inputs"):
        process.process_dataset(
            dataset_obj={
                "test_dataset": {
                    "files": [
                        {
                            "name": "test_file_1",
                            "id": "syn1111111",
                            "format": "tsv",
                        }
                    ],
                    "final_format": "json",
                    "destination": "syn1111113",
                    "gx_enabled": False,
                }
            },
            staging_path=str(staging),
            gx_folder=GX_FOLDER,
            syn=syn,
            upload=False,
        )

    output = pd.read_json(staging / "test_dataset.json", orient="records")
    pd.testing.assert_frame_equal(output, source)


class TestAutoDelete:
    """Optional cleanup of downloaded inputs and staging JSON."""

    @pytest.fixture(autouse=True)
    def _mock_io(self):
        """Patch extract and load calls shared across auto-delete tests."""
        df = pd.DataFrame({"a": [1]})
        with (
            patch.object(
                extract, "download_entity", return_value=MagicMock()
            ) as download_mock,
            patch.object(extract, "entity_to_df", return_value=df) as to_df_mock,
            patch.object(
                extract, "delete_cached_download", return_value=True
            ) as delete_input_mock,
            patch.object(load, "load", return_value=("synOUT", 1)) as load_mock,
        ):
            self.download_mock = download_mock
            self.to_df_mock = to_df_mock
            self.delete_input_mock = delete_input_mock
            self.load_mock = load_mock
            yield

    def _dataset(self, files: list, **extra) -> dict[str, Any]:
        body = {
            "files": files,
            "final_format": "json",
            "destination": "synDEST",
            "gx_enabled": False,
        }
        body.update(extra)
        return {"chunk": body}

    def _process(
        self,
        syn: synapseclient.Synapse,
        staging: Path,
        files: list,
        upload: bool = False,
        gx_runner: MagicMock | None = None,
        load_side_effect: Callable | None = None,
        **extra,
    ):
        """Run process_dataset for a test chunk using the shared I/O mocks."""
        if load_side_effect is not None:
            self.load_mock.side_effect = load_side_effect
        gx_ctx = (
            patch.object(process, "GreatExpectationsRunner", return_value=gx_runner)
            if gx_runner is not None
            else does_not_raise()
        )
        with gx_ctx:
            result = process.process_dataset(
                dataset_obj=self._dataset(files, **extra),
                staging_path=str(staging),
                gx_folder="synGX",
                syn=syn,
                upload=upload,
            )
        return result, self.load_mock

    def test_calls_delete_cached_download_when_auto_delete_true(
        self, syn: synapseclient.Synapse, tmp_path: Path
    ):
        staging = tmp_path / "staging"
        staging.mkdir()
        self._process(
            syn,
            staging,
            [
                {
                    "name": "input_file",
                    "id": "syn1",
                    "format": "csv",
                    "auto_delete": True,
                }
            ],
        )
        self.download_mock.assert_called_once_with(syn_id="syn1", syn=syn)
        self.to_df_mock.assert_called_once_with(
            entity=self.download_mock.return_value,
            syn_id="syn1",
            source="csv",
            syn=syn,
        )
        self.delete_input_mock.assert_called_once_with(
            entity=self.download_mock.return_value,
            syn_id="syn1",
            source="csv",
            syn=syn,
        )

    def test_skips_delete_cached_download_when_auto_delete_omitted(
        self, syn: synapseclient.Synapse, tmp_path: Path
    ):
        staging = tmp_path / "staging"
        staging.mkdir()
        self._process(
            syn,
            staging,
            [{"name": "input_file", "id": "syn1", "format": "csv"}],
        )
        self.delete_input_mock.assert_not_called()

    def test_auto_delete_output_true_removes_staging_json(
        self,
        syn: synapseclient.Synapse,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ):
        staging = tmp_path / "staging"
        staging.mkdir()
        with caplog.at_level(logging.INFO):
            self._process(
                syn,
                staging,
                [{"name": "input_file", "id": "syn1", "format": "csv"}],
                auto_delete_output=True,
            )
        assert not (staging / "chunk.json").exists()
        assert "Deleted staging output" in caplog.text

    def test_auto_delete_output_omitted_leaves_staging_json(
        self, syn: synapseclient.Synapse, tmp_path: Path
    ):
        staging = tmp_path / "staging"
        staging.mkdir()
        self._process(
            syn,
            staging,
            [{"name": "input_file", "id": "syn1", "format": "csv"}],
        )
        assert (staging / "chunk.json").exists()

    def test_auto_delete_output_runs_gx_and_upload_before_delete(
        self, syn: synapseclient.Synapse, tmp_path: Path
    ):
        staging = tmp_path / "staging"
        staging.mkdir()
        json_path = staging / "chunk.json"
        seen: dict[str, bool] = {}
        runner = MagicMock()
        runner.failures = False
        runner.run.side_effect = lambda: seen.__setitem__("gx", json_path.exists())

        def fake_load(**kwargs):
            seen["upload"] = Path(kwargs["file_path"]).exists()
            return ("synOUT", 1)

        self._process(
            syn,
            staging,
            [{"name": "input_file", "id": "syn1", "format": "csv"}],
            upload=True,
            gx_runner=runner,
            load_side_effect=fake_load,
            gx_enabled=True,
            auto_delete_output=True,
        )
        runner.run.assert_called_once()
        assert seen.get("gx") is True
        assert seen.get("upload") is True
        assert not json_path.exists()

    def test_auto_delete_output_when_gx_fails(
        self, syn: synapseclient.Synapse, tmp_path: Path
    ):
        staging = tmp_path / "staging"
        staging.mkdir()
        runner = MagicMock()
        runner.failures = True
        _, load_mock = self._process(
            syn,
            staging,
            [{"name": "input_file", "id": "syn1", "format": "csv"}],
            upload=True,
            gx_runner=runner,
            gx_enabled=True,
            auto_delete_output=True,
        )
        runner.run.assert_called_once()
        load_mock.assert_not_called()
        assert not (staging / "chunk.json").exists()

    def test_auto_delete_output_failed_unlink_warns_and_completes(
        self,
        syn: synapseclient.Synapse,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ):
        staging = tmp_path / "staging"
        staging.mkdir()
        failing_path = MagicMock()
        failing_path.unlink.side_effect = OSError("nope")
        with (
            patch.object(extract, "Path", return_value=failing_path),
            caplog.at_level(logging.WARNING),
        ):
            self._process(
                syn,
                staging,
                [{"name": "input_file", "id": "syn1", "format": "csv"}],
                auto_delete_output=True,
            )
        assert "Failed to delete" in caplog.text
        assert (staging / "chunk.json").exists()
