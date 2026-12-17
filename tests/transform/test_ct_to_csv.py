import pandas as pd
import pytest

from agoradatatools.etl.transform import ct_to_csv


def _ui_config_df(entries):
    return pd.DataFrame(entries)


class TestFlattenLinkField:
    def test_no_row_value_and_no_ui_config_link_url_returns_none(self):
        """A link with no link_url in the row or in ui_config flattens to None."""
        assert (
            ct_to_csv.flatten_link_field(
                value=None,
                link_col={"type": "link_internal"},
                link_internal_base_url="https://example.org/",
            )
            is None
        )

    def test_ui_config_link_url_used_when_no_row_link_url(self):
        """The ui_config link_url is used when the row has no link_url."""
        result = ct_to_csv.flatten_link_field(
            value=None,
            link_col={
                "type": "link_external",
                "link_url": "https://adknowledgeportal.synapse.org/...?Study=syn123/ui_config",
            },
            link_internal_base_url="https://example.org/",
        )
        assert (
            result == "https://adknowledgeportal.synapse.org/...?Study=syn123/ui_config"
        )

    def test_row_link_url_overrides_ui_config_link_url_when_both_present(self):
        """The row's link_url takes precedence over the ui_config link_url."""
        result = ct_to_csv.flatten_link_field(
            value={"link_url": "https://adknowledgeportal.synapse.org/row"},
            link_col={
                "type": "link_external",
                "link_url": "https://adknowledgeportal.synapse.org/ui_config",
            },
            link_internal_base_url="https://example.org/",
        )
        assert result == "https://adknowledgeportal.synapse.org/row"

    def test_link_internal_expands_row_link_url_with_base_url(self):
        """A link_internal row link_url is prefixed with link_internal_base_url."""
        result = ct_to_csv.flatten_link_field(
            value={"link_url": "models/LOAD2/pathology/row"},
            link_col={
                "type": "link_internal",
                "link_url": "models/LOAD2/pathology/ui_config",
            },
            link_internal_base_url="https://example.org/",
        )
        assert result == "https://example.org/models/LOAD2/pathology/row"

    def test_link_internal_expands_ui_config_link_url_with_base_url(self):
        """A link_internal ui_config link_url gets link_internal_base_url prepended."""
        result = ct_to_csv.flatten_link_field(
            value=None,
            link_col={
                "type": "link_internal",
                "link_url": "models/LOAD2/pathology/ui_config",
            },
            link_internal_base_url="https://example.org/",
        )
        assert result == "https://example.org/models/LOAD2/pathology/ui_config"

    def test_link_external_works_without_link_internal_base_url(self):
        """A link_external link_url is exported as-is when link_internal_base_url isn't
        set."""
        result = ct_to_csv.flatten_link_field(
            value={
                "link_url": "https://adknowledgeportal.synapse.org/Explore/Studies_row"
            },
            link_col={"type": "link_external"},
        )
        assert result == "https://adknowledgeportal.synapse.org/Explore/Studies_row"

    def test_force_link_text_no_row_link_text_and_no_ui_config_link_text_returns_none(
        self,
    ):
        """A link with no link_text in the row or in ui_config flattens to None when
        force_link_text is True."""
        result = ct_to_csv.flatten_link_field(
            value={"link_url": "models/LOAD2/row"},
            link_col={"type": "link_internal"},
            link_internal_base_url="https://example.org/",
            force_link_text=True,
        )
        assert result is None

    def test_force_link_text_returns_row_link_text(self):
        """The row's link_text takes precedence over the ui_config link_text when
        force_link_text is True."""
        result = ct_to_csv.flatten_link_field(
            value={"link_url": "models/LOAD2/row", "link_text": "LOAD2_row_text"},
            link_col={
                "type": "link_internal",
                "link_url": "models/LOAD2/ui_config",
                "link_text": "LOAD2_ui_config_text",
            },
            link_internal_base_url="https://example.org/",
            force_link_text=True,
        )
        assert result == "LOAD2_row_text"

    def test_force_link_text_returns_ui_config_link_text_when_no_row_link_text(self):
        """The ui_config link_text is used when the row has no link_text and
        force_link_text is True."""
        result = ct_to_csv.flatten_link_field(
            value={"link_url": "models/LOAD2/row"},
            link_col={
                "type": "link_external",
                "link_url": "models/LOAD2/ui_config",
                "link_text": "LOAD2_ui_config_text",
            },
            link_internal_base_url="https://example.org/",
            force_link_text=True,
        )
        assert result == "LOAD2_ui_config_text"


class TestCheckLinkParams:
    LINK_COLUMNS = {
        "name": {
            "data_key": "name",
            "type": "link_internal",
            "is_exported": True,
        },
        "biomarkers": {
            "data_key": "biomarkers",
            "type": "link_internal",
            "is_exported": True,
        },
        "jax_link": {
            "data_key": "jax_link",
            "type": "link_external",
            "is_exported": True,
        },
    }

    def _check(
        self, link_columns, export_link_text_fields=(), link_internal_base_url=""
    ):
        ct_to_csv._check_link_params(
            link_columns=link_columns,
            export_link_text_fields=set(export_link_text_fields),
            link_internal_base_url=link_internal_base_url,
            ui_config_page="Example",
            ui_config_dropdown=None,
        )

    def test_valid_params_do_not_raise(self):
        """Link parameters that fit the link columns pass the check."""
        # GIVEN two link_internal columns and one link_external column
        # WHEN one link_internal column is in export_link_text_fields and link_internal_base_url is set
        # THEN no error is raised
        self._check(
            self.LINK_COLUMNS,
            export_link_text_fields=["name"],
            link_internal_base_url="https://example.org/",
        )

    def test_no_link_columns_and_no_params_do_not_raise(self):
        """A page with no link columns needs no link parameters."""
        # GIVEN no link columns
        # WHEN neither export_link_text_fields nor link_internal_base_url is set
        # THEN no error is raised
        self._check({})

    def test_unknown_export_link_text_fields_raise_and_list_every_unknown_field(self):
        """Entries in export_link_text_fields that aren't link columns raise."""
        # GIVEN the link columns name, biomarkers and jax_link
        # WHEN export_link_text_fields has two names that aren't link columns
        with pytest.raises(ValueError, match="not link_internal or link_external") as e:
            self._check(
                self.LINK_COLUMNS,
                export_link_text_fields=["name", "not_a_column", "also_not_a_column"],
                link_internal_base_url="https://example.org/",
            )
        # THEN the error lists both unknown names
        assert "['also_not_a_column', 'not_a_column']" in str(e.value)
        # AND it lists the available link columns
        assert "Available link columns: ['biomarkers', 'jax_link', 'name']" in str(
            e.value
        )

    def test_link_internal_url_without_link_internal_base_url_raises_and_lists_columns(
        self,
    ):
        """A link_internal column exported as a URL requires link_internal_base_url."""
        # GIVEN two link_internal columns, name and biomarkers
        # WHEN only name is in export_link_text_fields and link_internal_base_url isn't set
        with pytest.raises(
            ValueError, match="no link_internal_base_url was configured"
        ) as e:
            self._check(self.LINK_COLUMNS, export_link_text_fields=["name"])
        # THEN the error lists only biomarkers, the column still exported as a URL
        assert "['biomarkers']" in str(e.value)

    def test_link_internal_columns_all_in_export_link_text_fields_do_not_need_base_url(
        self,
    ):
        """The link_internal columns exported as text don't require
        link_internal_base_url."""
        # GIVEN two link_internal columns, name and biomarkers
        # WHEN both are in export_link_text_fields and link_internal_base_url isn't set
        # THEN no error is raised
        self._check(self.LINK_COLUMNS, export_link_text_fields=["name", "biomarkers"])

    def test_link_external_column_does_not_need_base_url(self):
        """A link_external column doesn't require link_internal_base_url."""
        # GIVEN only a link_external column
        # WHEN link_internal_base_url isn't set
        # THEN no error is raised
        self._check({"jax_link": self.LINK_COLUMNS["jax_link"]})

    def test_unknown_export_link_text_fields_are_reported_before_missing_base_url(self):
        """The unknown export_link_text_fields error is raised before the missing
        link_internal_base_url error."""
        # GIVEN link_internal columns that would also need link_internal_base_url
        # WHEN export_link_text_fields has an unknown name and link_internal_base_url isn't set
        # THEN the unknown export_link_text_fields error is the one raised
        with pytest.raises(ValueError, match="not_a_column"):
            self._check(self.LINK_COLUMNS, export_link_text_fields=["not_a_column"])


class TestSplitDatasets:
    REQUIRED_INPUT = {"ui_config": ["page", "dropdowns", "columns"]}
    UI_CONFIG = pd.DataFrame([{"page": "Example", "dropdowns": [], "columns": []}])

    def test_returns_ui_config_and_source(self):
        """The inputs are split into ui_config and the source dataset."""
        # GIVEN ui_config and one source dataset, with the source listed first
        source = pd.DataFrame([{"name": "Model A"}])
        # WHEN _split_datasets is called
        ui_config_df, source_df = ct_to_csv._split_datasets(
            {"source": source, "ui_config": self.UI_CONFIG}, self.REQUIRED_INPUT
        )
        # THEN ui_config is returned first
        assert ui_config_df is self.UI_CONFIG
        # AND the source dataset second
        assert source_df is source

    @pytest.mark.parametrize(
        "names",
        [["ui_config"], ["source", "other"], ["ui_config", "source", "other"]],
    )
    def test_wrong_datasets_raise(self, names):
        """Inputs other than ui_config plus exactly one dataset raise."""
        # GIVEN only ui_config, no ui_config, or ui_config plus two datasets
        datasets = {name: self.UI_CONFIG for name in names}
        # WHEN _split_datasets is called
        # THEN it raises a ValueError
        with pytest.raises(ValueError, match="requires exactly two datasets"):
            ct_to_csv._split_datasets(datasets, self.REQUIRED_INPUT)


class TestCheckExplodeParams:
    HEAT_MAP_COLUMNS = {
        "name": {"data_key": "name", "type": "primary", "is_exported": True},
        "ifg": {"data_key": "IFG", "type": "heat_map", "is_exported": True},
    }
    PLAIN_COLUMNS = {
        "name": {"data_key": "name", "type": "primary", "is_exported": True},
    }

    def _check(self, exported_columns, explode_fields, explode_column_name=None):
        return ct_to_csv._check_explode_params(
            exported_columns=exported_columns,
            explode_fields=explode_fields,
            explode_column_name=explode_column_name,
            ui_config_page="Example",
            ui_config_dropdown=None,
        )

    def test_heat_map_without_explode_fields_raises(self):
        """An exported heat_map column requires explode_fields."""
        # GIVEN an exported heat_map column
        # WHEN explode_fields is empty
        # THEN it raises a ValueError
        with pytest.raises(ValueError, match="no explode_fields were configured"):
            self._check(self.HEAT_MAP_COLUMNS, explode_fields=[])

    def test_default_explode_column_name_is_the_type(self):
        """The explode_column_name defaults to the exploded column's type."""
        # GIVEN an exported heat_map column
        # WHEN explode_column_name isn't set
        result = self._check(self.HEAT_MAP_COLUMNS, ["log2_fc"])
        # THEN the returned name is the type, "heat_map"
        assert result == "heat_map"

    def test_configured_explode_column_name_is_kept(self):
        """A configured explode_column_name is returned unchanged."""
        # GIVEN an exported heat_map column
        # WHEN explode_column_name is set to "heatmap"
        result = self._check(self.HEAT_MAP_COLUMNS, ["log2_fc"], "heatmap")
        # THEN "heatmap" is returned
        assert result == "heatmap"

    def test_no_heat_map_columns_need_no_explode_fields(self):
        """A page without heat_map columns needs no explode parameters."""
        # GIVEN no exported heat_map columns
        # WHEN explode_fields is empty and explode_column_name isn't set
        result = self._check(self.PLAIN_COLUMNS, explode_fields=[])
        # THEN no error is raised and no explode column name is returned
        assert result is None


class TestOutputColumns:
    def test_heat_map_columns_collapse_into_one_block_in_place(self):
        """The heat_map columns become one block where the first one was."""
        # GIVEN an entry with name, two heat_map columns, Sex, and an unexported column
        entry = {
            "columns": [
                {"data_key": "name", "type": "primary", "is_exported": True},
                {"data_key": "IFG", "type": "heat_map", "is_exported": True},
                {"data_key": "PHG", "type": "heat_map", "is_exported": True},
                {"data_key": "Sex", "type": "text", "is_exported": True},
                {"data_key": "notes", "type": "text", "is_exported": False},
            ]
        }
        # WHEN _output_columns is called
        result = ct_to_csv._output_columns(
            [entry],
            ct_to_csv._get_exported_columns([entry]),
            explode_column_name="heatmap",
            explode_fields=["correlation", "adj_p_val"],
        )
        # THEN IFG and PHG are replaced by one heatmap block, in IFG's position
        # AND Sex is standardized and stays after the block
        # AND the unexported column is left out
        assert result == ["name", "heatmap", "correlation", "adj_p_val", "sex"]

    def test_order_comes_from_first_entry_with_a_heat_map_column(self):
        """The column order comes from the first entry with a heat_map column."""
        # GIVEN a first entry without heat_map columns, ordered sex, name
        no_heat_map = {
            "columns": [
                {"data_key": "sex", "type": "text", "is_exported": True},
                {"data_key": "name", "type": "primary", "is_exported": True},
            ]
        }
        # AND a second entry with a heat_map column, ordered name, IFG, sex
        with_heat_map = {
            "columns": [
                {"data_key": "name", "type": "primary", "is_exported": True},
                {"data_key": "IFG", "type": "heat_map", "is_exported": True},
                {"data_key": "sex", "type": "text", "is_exported": True},
            ]
        }
        entries = [no_heat_map, with_heat_map]
        # WHEN _output_columns is called
        result = ct_to_csv._output_columns(
            entries,
            ct_to_csv._get_exported_columns(entries),
            explode_column_name="heat_map",
            explode_fields=["log2_fc"],
        )
        # THEN the columns follow the second entry's order
        assert result == ["name", "heat_map", "log2_fc", "sex"]


class TestSplitRecord:
    EXPORTED_COLUMNS = {
        "name": {"data_key": "name", "type": "primary", "is_exported": True},
        "details": {
            "data_key": "details",
            "type": "link_internal",
            "is_exported": True,
        },
        "4_months": {"data_key": "4 months", "type": "heat_map", "is_exported": True},
        "ifg": {"data_key": "IFG", "type": "heat_map", "is_exported": True},
    }

    def test_sorts_plain_values_and_heat_map_cells(self):
        """A record is sorted into plain values and heat_map cells."""
        # GIVEN a record with a plain column, an unexported column, a link column,
        # a heat_map cell, and a heat_map column with no measurement
        record = {
            "name": "Model A",
            "internal_id": "a-001",
            "details": {"link_url": "models/model-a"},
            "4_months": {"log2_fc": -1.2},
            "ifg": None,
        }
        # WHEN _split_record is called
        fixed_values, cells = ct_to_csv._split_record(record, self.EXPORTED_COLUMNS)
        # THEN only the plain column is in fixed_values; the unexported and link columns
        # are skipped
        assert fixed_values == {"name": "Model A"}
        # AND only the measured heat_map cell is kept, labeled with its original data_key
        assert cells == [("4 months", {"log2_fc": -1.2})]

    def test_dict_in_plain_column_raises(self):
        """A dict value in a plain column raises."""
        # GIVEN name, a primary (plain) column
        # WHEN the record has a dict value for name
        # THEN it raises a ValueError
        with pytest.raises(ValueError, match="has a dict value"):
            ct_to_csv._split_record({"name": {"oops": 1}}, self.EXPORTED_COLUMNS)


class TestExplodeRows:
    def test_no_cells_gives_one_row(self):
        """A record with no heat_map cells becomes one row."""
        # GIVEN a record's plain values and no heat_map cells
        # WHEN _explode_rows is called
        rows = ct_to_csv._explode_rows({"name": "Model A"}, [], None, [])
        # THEN one row of the plain values is returned
        assert rows == [{"name": "Model A"}]

    def test_one_row_per_cell_with_explode_fields(self):
        """Each heat_map cell becomes its own row with the explode_fields values."""
        # GIVEN a record's plain values and two heat_map cells
        fixed_values = {"name": "Model A"}
        cells = [
            ("IFG", {"log2_fc": 0.5, "adj_p_val": 0.01, "extra": "ignored"}),
            ("4 months", {"log2_fc": -1.2}),
        ]
        # WHEN _explode_rows is called with explode_fields log2_fc and adj_p_val
        rows = ct_to_csv._explode_rows(
            fixed_values,
            cells,
            explode_column_name="heatmap",
            explode_fields=["log2_fc", "adj_p_val"],
        )
        # THEN there is one row per cell, with its label and only the explode_fields
        # AND a field missing from a cell is None
        assert rows == [
            {"name": "Model A", "heatmap": "IFG", "log2_fc": 0.5, "adj_p_val": 0.01},
            {
                "name": "Model A",
                "heatmap": "4 months",
                "log2_fc": -1.2,
                "adj_p_val": None,
            },
        ]
        # AND fixed_values itself is unchanged, since each row is a copy
        assert fixed_values == {"name": "Model A"}


class TestTransformCtToCsv:
    # --- Step 1: datasets dict validation ---

    def test_only_ui_config_dataset_raises(self):
        """Only ui_config, with no source dataset to transform, raises. This checks that
        the transform runs the datasets check; TestSplitDatasets covers its cases."""
        ui_config = _ui_config_df(
            [{"page": "Mouse Model Overview", "dropdowns": [], "columns": []}]
        )
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={"ui_config": ui_config},
                ui_config_page="Mouse Model Overview",
            )

    @pytest.mark.parametrize(
        "dataset, missing_column",
        [
            (dataset, column)
            for dataset, columns in ct_to_csv.REQUIRED_INPUT.items()
            for column in columns
        ],
    )
    def test_fails_on_missing_required_columns(self, dataset, missing_column):
        """The transform raises a ValueError when any required column is missing from a
        required dataset."""
        datasets = {
            "ui_config": pd.DataFrame(
                [{"page": "Mouse Model Overview", "dropdowns": [], "columns": []}]
            ),
            "model_overview": pd.DataFrame([{"name": "LOAD2"}]),
        }
        datasets[dataset] = datasets[dataset].drop(columns=[missing_column])
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets=datasets,
                ui_config_page="Mouse Model Overview",
            )

    # --- Step 2: resolving matching ui_config entries (page/dropdown) ---

    def test_no_matching_ui_config_page_raises(self):
        """A ui_config_page with no matching ui_config entry raises."""
        ui_config = _ui_config_df(
            [{"page": "Mouse Model Overview", "dropdowns": [], "columns": []}]
        )
        source = pd.DataFrame([{"name": "LOAD2"}])
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={"ui_config": ui_config, "model_overview": source},
                ui_config_page="Nonexistent Page",
            )

    def test_no_matching_ui_config_entry_dropdown_raises(self):
        """A ui_config_dropdown with no matching ui_config entry on the page raises."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Differential Expression",
                    "dropdowns": ["RNA - DIFFERENTIAL EXPRESSION"],
                    "columns": [],
                }
            ]
        )
        source = pd.DataFrame([{"name": "LOAD2"}])
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={"ui_config": ui_config, "rna_de_aggregate": source},
                ui_config_page="Differential Expression",
                ui_config_dropdown="PROTEIN - DIFFERENTIAL EXPRESSION",
            )

    def test_ui_config_dropdown_matches_first_element_only(self):
        """A ui_config_dropdown is matched against dropdowns[0] only. Both entries share
        dropdowns[1], so only the first element can select the protein entry."""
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

    def test_omitted_dropdown_matches_all_entries_when_dropdowns_agree(self):
        """Mirrors Disease Correlation's real shape: multiple entries for the same page share the
        same dropdowns[0] (only dropdowns[1], the cluster, differs) -- omitting ui_config_dropdown
        is unambiguous here and should match every entry, not raise."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES", "Cluster A"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "IFG", "type": "heat_map", "is_exported": True},
                    ],
                },
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES", "Cluster B"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "PHG", "type": "heat_map", "is_exported": True},
                    ],
                },
            ]
        )
        source = pd.DataFrame(
            [
                {
                    "name": "LOAD2",
                    "ifg": {"correlation": 0.5, "adj_p_val": 0.01},
                    "phg": {"correlation": 0.7, "adj_p_val": 0.02},
                }
            ]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "disease_correlation": source},
            ui_config_page="Disease Correlation",
            # ui_config_dropdown intentionally omitted
            explode_fields=["correlation", "adj_p_val"],
        )
        assert len(result) == 2
        assert set(result["heat_map"]) == {"IFG", "PHG"}

    def test_omitted_dropdown_with_differing_entries_raises(self):
        """Mirrors Differential Expression's real shape: RNA and protein entries for the same page
        have genuinely different dropdowns[0] values. Omitting ui_config_dropdown must raise rather
        than silently merging these two unrelated views' columns together."""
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
        source = pd.DataFrame([{"gene_symbol": "APOE"}])
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={"ui_config": ui_config, "rna_de_aggregate": source},
                ui_config_page="Differential Expression",
                # ui_config_dropdown intentionally omitted
            )

    # --- Step 3: determining exported columns across matching entries ---

    def test_is_exported_false_drops_column(self):
        """A column marked is_exported: False is left out of the output."""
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

    def test_conflicting_declaration_across_entries_first_one_wins(self):
        """If the same data_key is declared differently across matching entries (e.g. a
        different `type`), `_get_exported_columns`'s `setdefault` means the first entry's
        declaration wins, silently ignoring the later, conflicting one. Note that this is
        not an expected scenario."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES", "Cluster A"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "extra", "type": "text", "is_exported": True},
                    ],
                },
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES", "Cluster B"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {
                            "data_key": "extra",
                            "type": "heat_map",
                            "is_exported": True,
                        },
                    ],
                },
            ]
        )
        source = pd.DataFrame([{"name": "LOAD2", "extra": "some text value"}])
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "disease_correlation": source},
            ui_config_page="Disease Correlation",
            ui_config_dropdown="CONSENSUS NETWORK MODULES",
        )
        # The first entry's declaration (type "text", a fixed column) wins, so "extra" is
        # exported as a plain column rather than being treated as a heat_map column to explode.
        assert list(result.columns) == ["name", "extra"]
        assert len(result) == 1
        assert result.iloc[0]["extra"] == "some text value"

    # --- Step 4: config internal-consistency validation ---

    def test_multiple_unknown_export_link_text_fields_raises(self):
        """The error lists every non-link export_link_text_fields entry."""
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
        with pytest.raises(ValueError) as exc_info:
            ct_to_csv.transform_ct_to_csv(
                datasets={"ui_config": ui_config, "model_overview": source},
                ui_config_page="Mouse Model Overview",
                export_link_text_fields=[
                    "name",
                    "not_a_real_field",
                ],  # neither is a link column
            )
        assert "'name'" in str(exc_info.value)
        assert "'not_a_real_field'" in str(exc_info.value)

    def test_heat_map_column_with_is_exported_false_does_not_require_explode_fields(
        self,
    ):
        """A heat_map column with is_exported: False doesn't require explode_fields and
        isn't exploded."""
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
        # Source column is already standardized ("ifg"), matching what the real pipeline produces
        # for ui_config's "IFG" data_key. `_get_exported_columns` never stores a column declared
        # with `is_exported: False` in the first place, so this is skipped the same way as an
        # undeclared key (see test_undeclared_dict_valued_key_is_skipped) -- this test instead
        # covers that an *explicitly excluded* heat_map column (as opposed to one never mentioned
        # in ui_config at all) is also correctly skipped rather than exploded.
        source = pd.DataFrame(
            [{"name": "LOAD2", "ifg": {"correlation": 0.5, "adj_p_val": 0.01}}]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "disease_correlation": source},
            ui_config_page="Disease Correlation",
            ui_config_dropdown="CONSENSUS NETWORK MODULES",
        )
        assert list(result.columns) == ["name"]
        # The excluded heatmap must not contribute a row of its own.
        assert len(result) == 1
        assert result.iloc[0]["name"] == "LOAD2"

    def test_explode_fields_required_check_spans_non_first_matching_entry(self):
        """The heat_map column only appears (and is exported) in the second matching
        entry, not the first -- confirms the explode_fields-required check is based on
        exported columns gathered across every matching entry, not just the first one
        used for column order."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES", "Cluster A"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                    ],
                },
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES", "Cluster B"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "IFG", "type": "heat_map", "is_exported": True},
                    ],
                },
            ]
        )
        source = pd.DataFrame(
            [{"name": "LOAD2", "ifg": {"correlation": 0.5, "adj_p_val": 0.01}}]
        )
        with pytest.raises(ValueError):
            ct_to_csv.transform_ct_to_csv(
                datasets={"ui_config": ui_config, "disease_correlation": source},
                ui_config_page="Disease Correlation",
                ui_config_dropdown="CONSENSUS NETWORK MODULES",
                # explode_fields intentionally omitted
            )

    # --- Step 5: building the output column order ---

    def test_explode_column_name_can_be_set_explicitly(self):
        """An explode_column_name overrides the default name of the exploded label
        column."""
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
            [{"name": "LOAD2", "ifg": {"correlation": 0.5, "adj_p_val": 0.01}}]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "disease_correlation": source},
            ui_config_page="Disease Correlation",
            ui_config_dropdown="CONSENSUS NETWORK MODULES",
            explode_fields=["correlation", "adj_p_val"],
            explode_column_name="brain_region",
        )
        assert list(result.columns) == [
            "name",
            "brain_region",
            "correlation",
            "adj_p_val",
        ]
        assert result.iloc[0]["brain_region"] == "IFG"

    def test_empty_source_returns_empty_dataframe_with_correct_columns(self):
        """An empty source returns an empty DataFrame with the ui_config-derived
        columns."""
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
        source = pd.DataFrame(columns=["name", "model_type"])
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "model_overview": source},
            ui_config_page="Mouse Model Overview",
        )
        assert list(result.columns) == ["name", "model_type"]
        assert len(result) == 0

    # --- Steps 6-7: per-record classification and row emission ---

    def test_dict_value_for_excluded_non_explode_column_does_not_raise(self):
        """An excluded (`is_exported: False`) column is skipped entirely before its type
        is ever inspected, so a dict value there must not trigger the non-explode-type
        dict check."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Mouse Model Overview",
                    "dropdowns": [],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {
                            "data_key": "metadata",
                            "type": "text",
                            "is_exported": False,
                        },
                    ],
                }
            ]
        )
        source = pd.DataFrame([{"name": "LOAD2", "metadata": {"foo": "bar"}}])
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "model_overview": source},
            ui_config_page="Mouse Model Overview",
        )
        assert list(result.columns) == ["name"]
        assert len(result) == 1
        assert result.iloc[0]["name"] == "LOAD2"

    def test_undeclared_dict_valued_key_is_skipped(self):
        """A dict-valued source column not declared in ui_config is skipped, rather than
        raising or exploding."""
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
        source = pd.DataFrame(
            [{"name": "LOAD2", "undeclared_field": {"some": "value"}}]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "model_overview": source},
            ui_config_page="Mouse Model Overview",
        )
        assert list(result.columns) == ["name"]
        assert len(result) == 1
        assert result.iloc[0]["name"] == "LOAD2"

    def test_excluded_link_column_with_dict_value_does_not_explode(self):
        """A dict-valued link column with is_exported: False is skipped rather than
        exploded."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Mouse Model Overview",
                    "dropdowns": [],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {
                            "data_key": "internal_notes",
                            "type": "link_internal",
                            "is_exported": False,
                        },
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [
                {
                    "name": "LOAD2",
                    "internal_notes": {"link_url": "models/LOAD2/notes"},
                }
            ]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "model_overview": source},
            ui_config_page="Mouse Model Overview",
        )
        assert list(result.columns) == ["name"]
        # The excluded link's dict value must not be misclassified as a heatmap to explode.
        assert len(result) == 1
        assert result.iloc[0]["name"] == "LOAD2"

    def test_multiple_excluded_heat_map_columns_emit_one_fixed_row(self):
        """Several heat_map columns with is_exported: False still yield one row per
        record."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "IFG", "type": "heat_map", "is_exported": False},
                        {"data_key": "PHG", "type": "heat_map", "is_exported": False},
                        {"data_key": "TCX", "type": "heat_map", "is_exported": False},
                    ],
                }
            ]
        )
        # Source columns are already standardized, matching what the real pipeline produces for
        # ui_config's "IFG"/"PHG"/"TCX" data_key values.
        source = pd.DataFrame(
            [
                {
                    "name": "LOAD2",
                    "ifg": {"correlation": 0.5, "adj_p_val": 0.01},
                    "phg": {"correlation": 0.6, "adj_p_val": 0.02},
                    "tcx": {"correlation": 0.7, "adj_p_val": 0.03},
                }
            ]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "disease_correlation": source},
            ui_config_page="Disease Correlation",
            ui_config_dropdown="CONSENSUS NETWORK MODULES",
        )
        assert list(result.columns) == ["name"]
        # Three excluded heatmaps on the same record must not multiply into three rows.
        assert len(result) == 1
        assert result.iloc[0]["name"] == "LOAD2"

    def test_matches_standardized_source_column_and_restores_original_heatmap_value(
        self,
    ):
        """Regression test: `process_dataset()` runs every source DataFrame through
        `utils.standardize_column_names()` before this transform runs, so a ui_config `data_key`
        with a space/mixed case (e.g. "4 months") must still match the resulting standardized
        source column ("4_months") -- and the `heat_map` column must still show the *original*
        ui_config label ("4 months"), matching the CT application's own CSV export, not the
        standardized form used only for matching."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Differential Expression",
                    "dropdowns": ["RNA - DIFFERENTIAL EXPRESSION"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {
                            "data_key": "4 months",
                            "type": "heat_map",
                            "is_exported": True,
                        },
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [{"name": "LOAD2", "4_months": {"log2_fc": 1.2, "adj_p_val": 0.03}}]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "rna_de_aggregate": source},
            ui_config_page="Differential Expression",
            ui_config_dropdown="RNA - DIFFERENTIAL EXPRESSION",
            explode_fields=["log2_fc", "adj_p_val"],
        )
        assert len(result) == 1
        assert result.iloc[0]["heat_map"] == "4 months"
        assert result.iloc[0]["log2_fc"] == 1.2
        assert result.iloc[0]["adj_p_val"] == 0.03

    def test_missing_measurement_for_one_exploded_column_is_skipped_without_error(self):
        """Regression test: a record doesn't necessarily have every possible dynamic column
        populated (e.g. a model with no measurement for one particular age timepoint) -- such
        columns hold NaN/None rather than a dict. This previously raised
        `AttributeError: 'float' object has no attribute 'get'` against real rna_de_aggregate
        data; it must instead simply contribute no row for that column, while other populated
        columns on the same record still explode normally."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Differential Expression",
                    "dropdowns": ["RNA - DIFFERENTIAL EXPRESSION"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {
                            "data_key": "4 months",
                            "type": "heat_map",
                            "is_exported": True,
                        },
                        {
                            "data_key": "12 months",
                            "type": "heat_map",
                            "is_exported": True,
                        },
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [
                {
                    "name": "LOAD2",
                    "4_months": {"log2_fc": 1.2, "adj_p_val": 0.03},
                    "12_months": float("nan"),
                }
            ]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "rna_de_aggregate": source},
            ui_config_page="Differential Expression",
            ui_config_dropdown="RNA - DIFFERENTIAL EXPRESSION",
            explode_fields=["log2_fc", "adj_p_val"],
        )
        assert len(result) == 1
        assert result.iloc[0]["heat_map"] == "4 months"
        assert result.iloc[0]["log2_fc"] == 1.2

    def test_columns_are_exploded_into_rows(self):
        """Each heat_map cell becomes its own row, with the record's fixed values
        repeated on each."""
        # Two entries match the same (page, dropdowns[0]) -- mirroring the real shape where each
        # cluster/tissue view declares a different subset of dynamic column names. Since
        # "PHG" is only declared in the second entry, this verifies that column metadata
        # is gathered across every matching entry, not just the first.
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
                },
                {
                    "page": "Disease Correlation",
                    "dropdowns": ["CONSENSUS NETWORK MODULES", "Cluster B"],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {"data_key": "cluster", "type": "text", "is_exported": True},
                        {"data_key": "PHG", "type": "heat_map", "is_exported": True},
                        {"data_key": "model_type", "type": "text", "is_exported": True},
                    ],
                },
            ]
        )
        # Source column names are already standardized (lowercase), matching what
        # `utils.standardize_column_names` produces upstream in `process_dataset` -- ui_config's
        # "IFG"/"PHG" `data_key` values are display labels and are never standardized themselves.
        source = pd.DataFrame(
            [
                {
                    "name": "LOAD2",
                    "cluster": "Cluster A",
                    "model_type": "Familial AD",
                    "ifg": {"correlation": 0.5, "adj_p_val": 0.01},
                    "phg": {"correlation": 0.7, "adj_p_val": 0.02},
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
            "heat_map",
            "correlation",
            "adj_p_val",
            "model_type",
        ]
        assert len(result) == 2
        assert set(result["heat_map"]) == {"IFG", "PHG"}
        ifg_row = result[result["heat_map"] == "IFG"].iloc[0]
        assert ifg_row["correlation"] == 0.5
        assert ifg_row["adj_p_val"] == 0.01
        assert ifg_row["name"] == "LOAD2"
        phg_row = result[result["heat_map"] == "PHG"].iloc[0]
        assert phg_row["correlation"] == 0.7
        assert phg_row["adj_p_val"] == 0.02
        assert phg_row["name"] == "LOAD2"

    def test_no_exported_explode_columns_emits_one_row_per_record(self):
        """A page with no heat_map columns emits one row per record."""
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

    def test_multiple_link_columns_resolve_independently(self):
        """Mirrors model_overview's real shape, which has several link_internal/link_external
        columns on the same record. Confirms each resolves correctly without interfering with
        the other."""
        ui_config = _ui_config_df(
            [
                {
                    "page": "Mouse Model Overview",
                    "dropdowns": [],
                    "columns": [
                        {"data_key": "name", "type": "primary", "is_exported": True},
                        {
                            "data_key": "pathology",
                            "type": "link_internal",
                            "is_exported": True,
                        },
                        {
                            "data_key": "study_data",
                            "type": "link_external",
                            "is_exported": True,
                        },
                    ],
                }
            ]
        )
        source = pd.DataFrame(
            [
                {
                    "name": "LOAD2",
                    "pathology": {"link_url": "models/LOAD2/pathology"},
                    "study_data": {
                        "link_url": "https://adknowledgeportal.synapse.org/Explore/Studies?Study=syn123"
                    },
                }
            ]
        )
        result = ct_to_csv.transform_ct_to_csv(
            datasets={"ui_config": ui_config, "model_overview": source},
            ui_config_page="Mouse Model Overview",
            link_internal_base_url="https://modeladexplorer.org/",
        )
        assert (
            result.iloc[0]["pathology"]
            == "https://modeladexplorer.org/models/LOAD2/pathology"
        )
        assert (
            result.iloc[0]["study_data"]
            == "https://adknowledgeportal.synapse.org/Explore/Studies?Study=syn123"
        )

    def test_export_link_text_fields_exports_link_text(self):
        """A link column listed in export_link_text_fields exports its link_text instead
        of its URL."""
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
            export_link_text_fields=["name"],
            link_internal_base_url="https://modeladexplorer.org/",
        )
        assert result.iloc[0]["name"] == "LOAD2"

    def test_ui_config_link_url_fallback(self):
        """A link column missing from the row uses the ui_config link_url."""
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
