"""Tests for transform_eqtl_results."""

import json
import logging
import os

import numpy as np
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
        ensembl_only = output_df.loc[output_df["variant"] == "rs7"].iloc[0]
        assert ensembl_only["gene_symbol"] == "GENEC"
        assert ensembl_only["ensembl_gene_id"] == "ENSG00000000003"

    @pytest.mark.parametrize(
        "filename_cell_type, expected_id",
        [
            ("Astro", "astro"),
            ("EN_L2_3_IT", "enl23it"),
            ("IN_CGE_LAMP5_RELN", "incgelamp5reln"),
        ],
    )
    def test_filename_cell_type_matches_label_map(
        self, filename_cell_type: str, expected_id: str
    ) -> None:
        """A cell type taken from a results filename resolves to its label map id."""
        datasets = self._load_datasets()
        labels = datasets["eqtl_cell_label_map"].head(1).copy()
        labels["cell_type_id"] = expected_id
        datasets["eqtl_cell_label_map"] = labels
        output_df = transform_eqtl_results(datasets, cell_type_id=filename_cell_type)
        assert set(output_df["cell_type_id"]) == {expected_id}

    def test_unknown_cell_type_id_fails(self) -> None:
        """A cell_type_id that is not in the label map is rejected."""
        datasets = self._load_datasets()
        with pytest.raises(
            ValueError,
            match="cell types that are not present in eqtl_cell_label_map",
        ):
            transform_eqtl_results(datasets, cell_type_id="not_a_cell")

    def test_gene_missing_from_map_fails(self) -> None:
        """A target_gene that matches neither hgnc_symbol nor ensembl_gene_id is rejected."""
        datasets = self._load_datasets(
            results_file="eqtl_results_file_missing_gene.tsv"
        )
        with pytest.raises(
            ValueError,
            match="genes that are not present in ens_to_symbol_map",
        ):
            transform_eqtl_results(datasets, cell_type_id="astro")

    def test_zero_p_value_sorts_before_smallest_positive(self) -> None:
        """A p_value of 0 stays 0.0 on display and sorts before every positive p."""
        datasets = self._load_datasets()
        datasets["eqtl_results_file"] = datasets["eqtl_results_file"].copy()
        datasets["eqtl_results_file"].loc[0, "p_value"] = 0
        output_df = transform_eqtl_results(datasets, cell_type_id="astro")
        zero_row = output_df.loc[output_df["assoc_p_val"] == "0.0"].iloc[0]
        positive = output_df.loc[
            output_df["assoc_p_val"] != "0.0", "assoc_p_val_numeric"
        ]
        assert np.isfinite(zero_row["assoc_p_val_numeric"])
        assert zero_row["assoc_p_val_numeric"] < positive.min()

    def test_beta_and_maf_sort_keys_preserve_order(self) -> None:
        """Sort keys order like the original values, including tiny ones and 0."""
        datasets = self._load_datasets()
        template = datasets["eqtl_results_file"].iloc[[0]]
        betas = [-2.5, -0.05, -1e-19, -1e-25, 0.0, 1e-25, 1e-19, 0.05, 2.5]
        mafs = [0.0, 1e-25, 1e-19, 3.501e-4, 0.01, 0.1, 0.25, 0.4996, 0.5]
        variants = [f"rs{i}" for i in range(1, len(betas) + 1)]
        datasets["eqtl_results_file"] = pd.concat(
            [template] * len(betas), ignore_index=True
        ).assign(variant_id=variants, beta=betas)
        datasets["variant_maf"] = pd.DataFrame({"variant_id": variants, "maf": mafs})

        output_df = transform_eqtl_results(datasets, cell_type_id="astro")

        assert output_df["beta"].astype(float).tolist() == betas
        for column in ("beta_numeric", "maf_numeric"):
            assert np.isfinite(output_df[column]).all()
            assert (output_df[column].diff().dropna() > 0).all()
        assert output_df.loc[betas.index(0.0), "beta_numeric"] == 0
        assert output_df.loc[mafs.index(0.0), "maf_numeric"] == 0
