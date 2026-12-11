import os
import json

import pandas as pd
import pytest

from agoradatatools.etl.transform.model_details import (
    REQUIRED_INPUT,
    add_result_order,
    transform_model_details,
)


def _load_test_measure_order_config():
    """Load the test measure order config from test assets as a DataFrame."""
    from agoradatatools.etl.extract import read_yaml_into_df

    config_path = os.path.join(
        "tests/test_assets/model_details/input",
        "immunohisto_measure_order.yaml",
    )

    config_df = read_yaml_into_df(config_path)
    # Rename generic columns from read_yaml_into_df to expected names
    config_df = config_df.rename(
        columns={"key": "dataset_name", "items": "evidence_type"}
    )
    return config_df


class TestAddResultOrder:
    def test_add_result_order_placed_before_data(self):
        """
        'result_order' is inserted directly before 'data' rather than
        appended after it.
        """
        entries = [{"name": "3xTg-AD", "data": []}]
        add_result_order(entries, ["B6129", "3xTg-AD"])

        assert list(entries[0].keys()) == ["name", "result_order", "data"]

    def test_add_result_order_missing_genotype_label_map_adds_empty_list(self):
        """
        An empty 'result_order' list is added when the genotype_label_map
        is missing for a model.
        """
        entries = [{"data": []}]
        add_result_order(entries, [])

        assert entries[0]["result_order"] == []


class TestTransformModelDetails:
    data_files_path = "tests/test_assets/model_details"
    pass_test_data = [
        (
            # Pass with good test data
            {
                "biomarkers": "model_details_biomarkers_good_test_input.csv",
                "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
                "model_metadata": "model_details_model_metadata_good_test_input.csv",
                "pathology": "model_details_pathology_good_test_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_good_test_input.csv",
            },
            "model_details_transform_good_test_output.json",
        ),
        (
            # Pass with good test data requiring special URLs for gene expression
            {
                "biomarkers": "model_details_biomarkers_good_test_input.csv",
                "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
                "model_metadata": "model_details_model_metadata_url_test_good_input.csv",
                "pathology": "model_details_pathology_good_test_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_good_test_input.csv",
            },
            "model_details_transform_url_test_good_output.json",
        ),
        (
            # Pass with missing data in some fields
            {
                "biomarkers": "model_details_biomarkers_missing_data_input.csv",
                "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
                "model_metadata": "model_details_model_metadata_missing_data_input.csv",
                "pathology": "model_details_pathology_good_test_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_good_test_input.csv",
            },
            "model_details_transform_missing_data_output.json",
        ),
        (
            # Pass with empty biomarkers and pathology
            {
                "biomarkers": "model_details_biomarkers_empty_input.csv",
                "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
                "model_metadata": "model_details_model_metadata_empty_measurements_input.csv",
                "pathology": "model_details_pathology_empty_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_good_test_input.csv",
            },
            "model_details_transform_empty_measurements_output.json",
        ),
        (
            # Pass with extra columns
            {
                "biomarkers": "model_details_biomarkers_extra_column_input.csv",
                "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
                "model_metadata": "model_details_model_metadata_extra_column_input.csv",
                "pathology": "model_details_pathology_good_test_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_good_test_input.csv",
            },
            "model_details_transform_extra_column_output.json",
        ),
        (
            # Pass with extra models in model_genetic_modifications, biomarkers, and pathology source files
            {
                "biomarkers": "model_details_biomarkers_extra_models_input.csv",
                "model_genetic_modifications": "model_details_model_genetic_modifications_extra_models_input.csv",
                "model_metadata": "model_details_model_metadata_good_test_input.csv",
                "pathology": "model_details_pathology_extra_models_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_good_test_input.csv",
            },
            # Extra models not present in model_metadata are dropped in the output, so the expected output is the same
            # as the good test output
            "model_details_transform_good_test_output.json",
        ),
        (
            # Pass with a " (UCI)" suffix on a display_label, which should be stripped so
            # result_order matches the same output as the unsuffixed good test data
            {
                "biomarkers": "model_details_biomarkers_good_test_input.csv",
                "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
                "model_metadata": "model_details_model_metadata_good_test_input.csv",
                "pathology": "model_details_pathology_good_test_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_uci_suffix_test_input.csv",
            },
            "model_details_transform_good_test_output.json",
        ),
        (
            # Pass with genotype_label_map's 'model' column already renamed to 'name', as
            # adt process hands it to this transform
            {
                "biomarkers": "model_details_biomarkers_good_test_input.csv",
                "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
                "model_metadata": "model_details_model_metadata_good_test_input.csv",
                "pathology": "model_details_pathology_good_test_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_name_column_test_input.csv",
            },
            # The transform renames the column back to 'model', so the expected output is the
            # same as the good test output
            "model_details_transform_good_test_output.json",
        ),
    ]
    pass_test_ids = [
        "Pass with good test data",
        "Pass with good test data requiring special URLs for gene expression link",
        "Pass with missing data in some fields",
        "Pass with empty biomarkers and pathology",
        "Pass with extra columns",
        "Pass with extra models in model_genetic_modifications, biomarkers, and pathology source files",
        "Pass with (UCI) suffix normalized out of display_label",
        "Pass with genotype_label_map's 'model' column already renamed to 'name'",
    ]
    fail_test_data = [
        (
            # Fail with missing biomarkers dataset
            {
                "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
                "model_metadata": "model_details_model_metadata_good_test_input.csv",
                "pathology": "model_details_pathology_good_test_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_good_test_input.csv",
            },
            ValueError,
            "Missing required datasets: biomarkers",
        ),
        (
            # Fail with a model that has zero rows in the label map
            {
                "biomarkers": "model_details_biomarkers_good_test_input.csv",
                "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
                "model_metadata": "model_details_model_metadata_good_test_input.csv",
                "pathology": "model_details_pathology_good_test_input.csv",
                "genotype_label_map": "model_details_genotype_label_map_missing_model_test_input.csv",
            },
            ValueError,
            "biomarkers/pathology for model '3xTg-AD' references genotypes that are not "
            "present in genotype_label_map",
        ),
    ]
    fail_test_ids = [
        "Fail with missing biomarkers dataset",
        "Fail with missing model in the genotype_label_map",
    ]

    @pytest.mark.parametrize(
        "input_files, expected_output_file",
        pass_test_data,
        ids=pass_test_ids,
    )
    def test_model_details_transform_should_pass(
        self, input_files, expected_output_file
    ):
        # Create datasets dictionary
        datasets = {}
        for dataset_name, file_name in input_files.items():
            datasets[dataset_name] = pd.read_csv(
                os.path.join(self.data_files_path, "input", file_name)
            )

        # Add measure order config
        datasets["immunohisto_measure_order"] = _load_test_measure_order_config()

        # Transform data
        output_data = transform_model_details(datasets=datasets)

        # Load expected output
        with open(
            os.path.join(self.data_files_path, "output", expected_output_file)
        ) as f:
            expected_data = json.load(f)

        # Sort biomarkers and pathology by age to make comparison deterministic
        for model in output_data:
            model["biomarkers"] = sorted(
                model["biomarkers"],
                key=lambda x: (x["name"], x["evidence_type"], x["tissue"], x["age"]),
            )
            model["pathology"] = sorted(
                model["pathology"],
                key=lambda x: (x["name"], x["evidence_type"], x["tissue"], x["age"]),
            )

        for model in expected_data:
            model["biomarkers"] = sorted(
                model["biomarkers"],
                key=lambda x: (x["name"], x["evidence_type"], x["tissue"], x["age"]),
            )
            model["pathology"] = sorted(
                model["pathology"],
                key=lambda x: (x["name"], x["evidence_type"], x["tissue"], x["age"]),
            )

        # Compare output with expected
        assert output_data == expected_data

    @pytest.mark.parametrize(
        "input_files, error_type, error_msg",
        fail_test_data,
        ids=fail_test_ids,
    )
    def test_model_details_transform_should_fail(
        self, input_files, error_type, error_msg
    ):
        # Create datasets dictionary
        datasets = {}
        for dataset_name, file_name in input_files.items():
            datasets[dataset_name] = pd.read_csv(
                os.path.join(self.data_files_path, "input", file_name)
            )

        # Add measure order config
        datasets["immunohisto_measure_order"] = _load_test_measure_order_config()

        # Expect transformation to raise the specified error
        with pytest.raises(error_type, match=error_msg):
            transform_model_details(datasets=datasets)

    def test_model_details_result_order_shared_across_group(self):
        """Test that two models sharing a model_group receive the same, complete result_order,
        that a harmonized name matching the model_group itself (not a member model) also
        resolves it, and that a model's own data can carry a sibling model's display_label.

        This covers a regression where result_order is computed per-model instead of
        per-group: LOAD2 and LOAD3 both belong to model_group 'LOAD-Combo', with their
        result_order values interleaved across genotype_label_map rows (1, 1, 2, 3) so the
        correct order ('Control', 'LOAD3', 'LOAD2') can't be derived by looking at either
        model's rows alone. Every biomarkers and pathology entry for both models should
        carry the full, identically-ordered label list.
        """
        input_files = {
            "biomarkers": "model_details_biomarkers_shared_group_test_input.csv",
            "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
            "model_metadata": "model_details_model_metadata_shared_group_test_input.csv",
            "pathology": "model_details_pathology_shared_group_test_input.csv",
            "genotype_label_map": "model_details_genotype_label_map_shared_group_test_input.csv",
        }
        datasets = {}
        for dataset_name, file_name in input_files.items():
            datasets[dataset_name] = pd.read_csv(
                os.path.join(self.data_files_path, "input", file_name)
            )
        datasets["immunohisto_measure_order"] = _load_test_measure_order_config()

        output_data = transform_model_details(datasets=datasets)

        expected_order = ["Control", "LOAD3", "LOAD2"]
        models_by_name = {model["name"]: model for model in output_data}
        assert set(models_by_name) == {"LOAD2", "LOAD3", "LOAD-Combo"}
        load2_genotypes = {
            record["genotype"]
            for entry in models_by_name["LOAD2"]["biomarkers"]
            for record in entry["data"]
        }
        assert load2_genotypes == {"LOAD2", "LOAD3"}
        for model in models_by_name.values():
            assert model["biomarkers"], "expected at least one biomarkers entry"
            assert model["pathology"], "expected at least one pathology entry"
            for entry in model["biomarkers"] + model["pathology"]:
                assert entry["result_order"] == expected_order

    @pytest.mark.parametrize(
        "dataset, missing_column",
        [
            (dataset, column)
            for dataset, columns in REQUIRED_INPUT.items()
            for column in columns
        ],
    )
    def test_model_details_fails_on_missing_required_columns(
        self, dataset: str, missing_column: str
    ) -> None:
        """Tests that the transform raises a ValueError when any required column is missing from a dataset"""

        files = {
            "biomarkers": "model_details_biomarkers_good_test_input.csv",
            "model_genetic_modifications": "model_details_model_genetic_modifications_good_test_input.csv",
            "model_metadata": "model_details_model_metadata_good_test_input.csv",
            "pathology": "model_details_pathology_good_test_input.csv",
            "genotype_label_map": "model_details_genotype_label_map_good_test_input.csv",
        }
        datasets = {}
        for dataset_name, file_name in files.items():
            datasets[dataset_name] = pd.read_csv(
                os.path.join(self.data_files_path, "input", file_name)
            )

        datasets["immunohisto_measure_order"] = _load_test_measure_order_config()

        datasets[dataset] = datasets[dataset].drop(columns=[missing_column])

        with pytest.raises(
            ValueError,
            match=f"Missing required columns in {dataset} dataset: {missing_column}",
        ):
            transform_model_details(datasets)
