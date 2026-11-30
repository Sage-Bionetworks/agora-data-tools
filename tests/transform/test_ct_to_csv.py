import pandas as pd
import pytest

from agoradatatools.etl.transform import ct_to_csv


def _ui_config_df(entries):
    return pd.DataFrame(entries)


class TestFlattenLinkField:
    def test_no_row_value_and_no_ui_config_link_url_returns_none(self):
        assert (
            ct_to_csv.flatten_link_field(
                value=None,
                ui_config_link_url=None,
                ui_config_link_text=None,
                ui_config_type="link_internal",
                expansion_prefix="https://example.org/",
            )
            is None
        )

    def test_force_link_text_returns_row_link_text(self):
        result = ct_to_csv.flatten_link_field(
            value={"link_url": "models/LOAD2", "link_text": "LOAD2_text"},
            ui_config_link_url=None,
            ui_config_link_text="LOAD2_ui_config_text",
            ui_config_type="link_internal",
            expansion_prefix="https://example.org/",
            force_link_text=True,
        )
        assert result == "LOAD2_text"

    def test_force_link_text_returns_ui_config_link_text_when_no_row_link_url(self):
        result = ct_to_csv.flatten_link_field(
            value={"link_url": "models/LOAD2"},
            ui_config_link_url=None,
            ui_config_link_text="LOAD2_ui_config_text",
            ui_config_type="link_external",
            expansion_prefix="https://example.org/",
            force_link_text=True,
        )
        assert result == "LOAD2_ui_config_text"

    def test_ui_config_link_url_used_when_no_row_link_url(self):
        result = ct_to_csv.flatten_link_field(
            value=None,
            ui_config_link_url="https://adknowledgeportal.synapse.org/...?Study=syn123",
            ui_config_link_text=None,
            ui_config_type="link_external",
            expansion_prefix="https://example.org/",
        )
        assert result == "https://adknowledgeportal.synapse.org/...?Study=syn123"

    def test_row_link_url_overrides_ui_config_link_url_when_both_present(self):
        result = ct_to_csv.flatten_link_field(
            value={"link_url": "https://adknowledgeportal.synapse.org/row-specific"},
            ui_config_link_url="https://adknowledgeportal.synapse.org/ui-config-constant",
            ui_config_link_text=None,
            ui_config_type="link_external",
            expansion_prefix="https://example.org/",
        )
        assert result == "https://adknowledgeportal.synapse.org/row-specific"

    def test_link_internal_expands_row_link_url_with_prefix(self):
        result = ct_to_csv.flatten_link_field(
            value={"link_url": "models/LOAD2/pathology_row"},
            ui_config_link_url="models/LOAD2/pathology_ui_config",
            ui_config_link_text=None,
            ui_config_type="link_internal",
            expansion_prefix="https://modeladexplorer.org/",
        )
        assert result == "https://modeladexplorer.org/models/LOAD2/pathology_row"

    def test_link_internal_expands_ui_config_link_url_with_prefix(self):
        result = ct_to_csv.flatten_link_field(
            value=None,
            ui_config_link_url="models/LOAD2/pathology_ui_config",
            ui_config_link_text=None,
            ui_config_type="link_internal",
            expansion_prefix="https://modeladexplorer.org/",
        )
        assert result == "https://modeladexplorer.org/models/LOAD2/pathology_ui_config"

    def test_link_external_returns_merged_url_unchanged(self):
        result = ct_to_csv.flatten_link_field(
            value={
                "link_url": "https://adknowledgeportal.synapse.org/Explore/Studies_row"
            },
            ui_config_link_url="https://adknowledgeportal.synapse.org/Explore/Studies_ui_config",
            ui_config_link_text=None,
            ui_config_type="link_external",
            expansion_prefix="https://modeladexplorer.org/",
        )
        assert result == "https://adknowledgeportal.synapse.org/Explore/Studies_row"


class TestTransformCtToCsv:
    def test_columns_are_exploded_into_rows(self):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES", "Cluster A"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "cluster", "type": "text", "is_exported": True},
                        {"data_key": "IFG", "type": "heat_map", "is_exported": True},
                        {"data_key": "model_type", "type": "text", "is_exported": True},
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [
                {
                    "name": "LOAD2",
                    "cluster": "Cluster A",
                    "model_type": "Familial AD",
                    "IFG": {"correlation": 0.5, "adj_p_val": 0.01},
                    "PHG": {"correlation": 0.7, "adj_p_val": 0.02},
                }
            ]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "disease_correlation": source},
            ui_config_page="Disease Correlation",
            ui_config_dropdown="CONSENSUS NETWORK MODULES",
            explode_fields=["correlation", "adj_p_val"],
        )
        assert list(result.columns) == [
            "name",
            "cluster",
            "heatmap",
            "correlation",
            "adj_p_val",
            "model_type",
        ]
        assert len(result) == 2
        assert set(result["heatmap"]) == {"IFG", "PHG"}
        ifg_row = result[result["heatmap"] == "IFG"].iloc[0]
        assert ifg_row["correlation"] == 0.5
        assert ifg_row["adj_p_val"] == 0.01
        assert ifg_row["name"] == "LOAD2"
        phg_row = result[result["heatmap"] == "PHG"].iloc[0]
        assert phg_row["correlation"] == 0.7
        assert phg_row["adj_p_val"] == 0.02
        assert phg_row["name"] == "LOAD2"

    def test_no_exported_explode_columns_emits_one_row_per_record(self):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Mouse Model Overview",
                    "dropdowns": [],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "model_type", "type": "text", "is_exported": True},
                    ],
                }
            ]
        )
        source = pd.DataFrame([{"name": "LOAD2", "model_type": "Familial AD"}])
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "model_overview": source},
            ui_config_page="Mouse Model Overview",
        )
        assert list(result.columns) == ["name", "model_type"]
        assert len(result) == 1
        assert result.iloc[0]["name"] == "LOAD2"

    def test_is_exported_false_drops_column(self):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Differential Expression",
                    "dropdowns": [
                        "RNA - DIFFERENTIAL EXPRESSION",
                        "Tissue - Hemibrain",
                    ],
                    "columns": [
                        {
                            "data_key": "gene_symbol",
                            "type": "primary",
                            "is_exported": True,
                        },
                        {
                            "data_key": "model_group",
                            "type": "text",
                            "is_exported": False,
                        },
                        {"data_key": "model_type", "type": "text", "is_exported": True},
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [
                {
                    "gene_symbol": "APOE",
                    "model_group": "5XFAD",
                    "model_type": "Familial AD",
                }
            ]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "rna_de_aggregate": source},
            ui_config_page="Differential Expression",
            ui_config_dropdown="RNA - DIFFERENTIAL EXPRESSION",
        )
        assert list(result.columns) == ["gene_symbol", "model_type"]

    def test_ui_config_dropdown_matches_first_element_only(self):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Differential Expression",
                    "dropdowns": [
                        "RNA - DIFFERENTIAL EXPRESSION",
                        "Tissue - Hemibrain",
                    ],
                    "columns": [
                        {
                            "data_key": "gene_symbol",
                            "type": "primary",
                            "is_exported": True,
                        },
                    ],
                },
                {
                    "page": "Differential Expression",
                    "dropdowns": [
                        "PROTEIN - DIFFERENTIAL EXPRESSION",
                        "Tissue - Hemibrain",
                    ],
                    "columns": [
                        {
                            "data_key": "display_symbol",
                            "type": "primary",
                            "is_exported": True,
                        },
                    ],
                },
            ]
        )
        source = pd.DataFrame([{"display_symbol": "APOE"}])
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "protein_de_aggregate": source},
            ui_config_page="Differential Expression",
            ui_config_dropdown="PROTEIN - DIFFERENTIAL EXPRESSION",
        )
        assert list(result.columns) == ["display_symbol"]

    def test_link_text_fields_override_bypasses_ui_config_resolution(self):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Differential Expression",
                    "dropdowns": [
                        "RNA - DIFFERENTIAL EXPRESSION",
                        "Tissue - Hemibrain",
                    ],
                    "columns": [
                        {
                            "data_key": "name",
                            "type": "link_internal",
                            "is_exported": True,
                        },
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [{"name": {"link_url": "models/LOAD2", "link_text": "LOAD2"}}]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "rna_de_aggregate": source},
            ui_config_page="Differential Expression",
            ui_config_dropdown="RNA - DIFFERENTIAL EXPRESSION",
            link_text_fields=["name"],
            expansion_prefix="https://modeladexplorer.org/",
        )
        assert result.iloc[0]["name"] == "LOAD2"

    def test_row_level_link_url_precedence(self):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Marmoset Model Overview",
                    "dropdowns": [],
                    "columns": [
                        {
                            "data_key": "study_data",
                            "type": "link_external",
                            "is_exported": True,
                            "link_url": "https://adknowledgeportal.synapse.org/...?Study=syn61849889_ui_config",
                        },
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [
                {
                    "study_data": {
                        "link_url": "https://adknowledgeportal.synapse.org/...?Study=syn61849889_row"
                    }
                }
            ]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "marmo_overview": source},
            ui_config_page="Marmoset Model Overview",
        )
        assert (
            result.iloc[0]["study_data"]
            == "https://adknowledgeportal.synapse.org/...?Study=syn61849889_row"
        )

    def test_ui_config_link_url_fallback(self):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Marmoset Model Overview",
                    "dropdowns": [],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {
                            "data_key": "study_data",
                            "type": "link_external",
                            "is_exported": True,
                            "link_url": "https://adknowledgeportal.synapse.org/...?Study=syn61849889_ui_config",
                        },
                    ],
                }
            ]
        )
        source = pd.DataFrame([{"name": "PSEN1"}])
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "marmo_overview": source},
            ui_config_page="Marmoset Model Overview",
        )
        assert (
            result.iloc[0]["study_data"]
            == "https://adknowledgeportal.synapse.org/...?Study=syn61849889_ui_config"
        )

    def test_no_matching_ui_config_entry_raises(self):
        ui_config = _ui_config_df(
            [{"page": "Mouse Model Overview", "dropdowns": [], "columns": []}]
        )
        source = pd.DataFrame([{"name": "LOAD2"}])
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={"ui_config": ui_config, "model_overview": source},
                ui_config_page="Nonexistent Page",
            )

    def test_missing_ui_config_dataset_raises(self):
        source = pd.DataFrame([{"name": "LOAD2"}])
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={"model_overview": source},
                ui_config_page="Mouse Model Overview",
            )

    def test_more_than_two_datasets_raises(self):
        ui_config = _ui_config_df(
            [{"page": "Mouse Model Overview", "dropdowns": [], "columns": []}]
        )
        source = pd.DataFrame([{"name": "LOAD2"}])
        extra = pd.DataFrame([{"name": "LOAD2"}])
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={
                    "ui_config": ui_config,
                    "model_overview": source,
                    "extra_dataset": extra,
                },
                ui_config_page="Mouse Model Overview",
            )

    def test_link_text_fields_entry_not_a_link_column_raises(self):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Mouse Model Overview",
                    "dropdowns": [],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                    ],
                }
            ]
        )
        source = pd.DataFrame([{"name": "LOAD2"}])
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={"ui_config": ui_config, "model_overview": source},
                ui_config_page="Mouse Model Overview",
                link_text_fields=["name"],  # not a link column
            )

    def test_heat_map_column_without_explode_fields_raises(self):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "IFG", "type": "heat_map", "is_exported": True},
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [{"name": "LOAD2", "IFG": {"correlation": 0.5, "adj_p_val": 0.01}}]
        )
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={"ui_config": ui_config, "disease_correlation": source},
                ui_config_page="Disease Correlation",
                ui_config_dropdown="CONSENSUS NETWORK MODULES",
                # explode_fields intentionally omitted
            )

    def test_heat_map_column_with_is_exported_false_does_not_require_explode_fields(
        self,
    ):
        ui_config = _ui_config_df(
            [
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "IFG", "type": "heat_map", "is_exported": False},
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [{"name": "LOAD2", "IFG": {"correlation": 0.5, "adj_p_val": 0.01}}]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "disease_correlation": source},
            ui_config_page="Disease Correlation",
            ui_config_dropdown="CONSENSUS NETWORK MODULES",
        )
        assert list(result.columns) == ["name"]
