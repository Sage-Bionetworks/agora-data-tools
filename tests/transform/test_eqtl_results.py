"""Tests for transform_eqtl_results."""

import json
import logging
import os

import pandas as pd
import pytest

from agoradatatools.etl import extract
from agoradatatools.etl.transform.eqtl_results import (
    OUTPUT_COLUMNS,
    transform_eqtl_results,
)


class TestTransformEqtlResults:
    """Pass and fail paths for transform_eqtl_results using eqtl_results fixtures."""

    data_files_path = "tests/test_assets/eqtl_results"

    @staticmethod
    def _load_datasets(
        results_file: str = "eqtl_results_file.tsv",
        maf_file: str = "variant_maf.tsv",
        genes_file: str = "ens_to_symbol_map.csv",
        labels_file: str = "eqtl_cell_label_map.csv",
    ) -> dict[str, pd.DataFrame]:
        input_path = os.path.join(TestTransformEqtlResults.data_files_path, "input")
        return {
            "eqtl_results_file": extract.read_tsv_into_df(
                os.path.join(input_path, results_file)
            ),
            "variant_maf": extract.read_tsv_into_df(os.path.join(input_path, maf_file)),
            "ens_to_symbol_map": extract.read_csv_into_df(
                os.path.join(input_path, genes_file)
            ),
            "eqtl_cell_label_map": extract.read_csv_into_df(
                os.path.join(input_path, labels_file)
            ),
        }

    def test_transform_eqtl_results_should_pass(self, caplog) -> None:
        """Positive, negative and zero beta rows are kept; compound rsIDs and no-MAF rows are dropped."""
        datasets = self._load_datasets()
        with caplog.at_level(logging.INFO):
            output_df = transform_eqtl_results(datasets, cell_type_id="astro")
        expected_path = os.path.join(
            self.data_files_path, "output", "eqtl_results_good_output.json"
        )
        with open(expected_path) as handle:
            expected_df = pd.DataFrame(json.load(handle))
        pd.testing.assert_frame_equal(output_df, expected_df)
        assert list(output_df.columns) == OUTPUT_COLUMNS
        assert "Dropped 1 variant(s) (1 row(s)) with no MAF" in caplog.text
        assert "rs4;rs5" not in set(output_df["variant"])
        assert "rs6" not in set(output_df["variant"])

    def test_unknown_cell_type_id_fails(self) -> None:
        """A cell_type_id that is not in the label map is rejected."""
        datasets = self._load_datasets()
        with pytest.raises(
            ValueError,
            match="cell types that are not present in eqtl_cell_label_map",
        ):
            transform_eqtl_results(datasets, cell_type_id="not_a_cell")

    def test_gene_missing_from_map_fails(self) -> None:
        """A target_gene that is not in the gene map is rejected."""
        datasets = self._load_datasets(
            results_file="eqtl_results_file_missing_gene.tsv"
        )
        with pytest.raises(
            ValueError,
            match="genes that are not present in ens_to_symbol_map",
        ):
            transform_eqtl_results(datasets, cell_type_id="astro")
