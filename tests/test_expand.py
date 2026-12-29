import logging
from unittest.mock import MagicMock, patch

import pytest
import yaml
from synapseclient.api.entity_services import EntityHeader
from typer.testing import CliRunner

from agoradatatools import expand as expand_mod
from agoradatatools import process
from agoradatatools.etl import utils
from agoradatatools.expand import (
    _list_folder_files,
    assert_no_unexpanded_folders,
    expand_and_write,
    expand_config,
)


def _config(datasets: list) -> dict:
    return {
        "destination": "synDEST",
        "staging_path": "./staging",
        "gx_folder": "synGX",
        "gx_table": "synTABLE",
        "datasets": datasets,
    }


def _folder_dataset(
    name: str,
    folder_id: str,
    file_format: str,
    pattern: str | None,
    transform,
    extra: dict | None = None,
    files: list | None = None,
) -> dict:
    body = {
        "files": (
            files
            if files is not None
            else [{"name": "ref", "format": "csv", "id": "synREF.1"}]
        ),
        "folders": [
            {
                "name": "results_file",
                "id": folder_id,
                "format": file_format,
            }
        ],
        "custom_transformations": transform,
        "final_format": "json",
        "destination": "synDEST",
        "gx_enabled": False,
    }
    if pattern is not None:
        body["folders"][0]["pattern"] = pattern
    if extra:
        body.update(extra)
    return {name: body}


def _leftover() -> dict:
    return {
        "leftover": {
            "files": [{"name": "ui_config", "format": "json", "id": "synUI.1"}],
            "final_format": "json",
            "destination": "synDEST",
            "gx_enabled": True,
        }
    }


def _dataset_names(config: dict) -> list[str]:
    return [next(iter(entry)) for entry in config["datasets"]]


def _body(config: dict, name: str) -> dict:
    for entry in config["datasets"]:
        if name in entry:
            return entry[name]
    raise AssertionError(f"dataset {name} not in config")


class TestExpandConfig:
    def test_happy_path_pins_files_and_passes_named_groups(self, caplog):
        config = _config(
            [
                _leftover(),
                _folder_dataset(
                    "cohort_data",
                    "synFOLDER1",
                    "tsv",
                    r"^(?P<cohort>.+)_chr(?P<chrom>[0-9]+)\.tsv\.gz$",
                    "transform_whatever",
                ),
                _folder_dataset(
                    "sample_data",
                    "synFOLDER2",
                    "csv",
                    r"^(?P<tissue>.+)_n(?P<rep>[0-9]+)\.csv$",
                    "transform_other",
                    files=[],
                ),
            ]
        )
        files = {
            "synFOLDER1": [
                ("skip_me.txt", "syn999", 1),
                ("Astro_chr2.tsv.gz", "syn222", 3),
                ("Astro_chr1.tsv.gz", "syn111", 2),
            ],
            "synFOLDER2": [
                ("PFC_n2.csv", "syn444", 1),
                ("PFC_n1.csv", "syn333", 4),
            ],
        }
        syn = MagicMock()

        with (
            patch.object(
                expand_mod,
                "_list_folder_files",
                side_effect=lambda _syn, folder_id: files[folder_id],
            ),
            caplog.at_level(logging.INFO),
        ):
            expanded = expand_config(config, syn)

        assert "Skipped skip_me.txt (did not match pattern)" in caplog.text
        assert _dataset_names(expanded) == [
            "leftover",
            "Astro_chr1_transform_whatever",
            "Astro_chr2_transform_whatever",
            "PFC_n1_transform_other",
            "PFC_n2_transform_other",
        ]
        assert expanded["datasets"][0] == _leftover()

        first = _body(expanded, "Astro_chr1_transform_whatever")
        assert "folders" not in first
        assert first["files"] == [
            {"name": "ref", "format": "csv", "id": "synREF.1"},
            {"name": "results_file", "format": "tsv", "id": "syn111.2"},
        ]
        assert first["custom_transformations"] == {
            "transform_whatever": {"cohort": "Astro", "chrom": "1"}
        }
        assert first["gx_suite"] == "cohort_data"
        assert first["gx_enabled"] is False

        sample = _body(expanded, "PFC_n2_transform_other")
        assert sample["files"] == [
            {"name": "results_file", "format": "csv", "id": "syn444.1"}
        ]
        assert sample["custom_transformations"] == {
            "transform_other": {"tissue": "PFC", "rep": "2"}
        }
        assert sample["gx_suite"] == "sample_data"

    def test_copies_auto_delete_from_folders_entry(self):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^Astro_chr1\.tsv\.gz$",
                    "transform_whatever",
                    extra={"auto_delete_output": True},
                )
            ]
        )
        config["datasets"][0]["results"]["folders"][0]["auto_delete"] = True
        with patch.object(
            expand_mod,
            "_list_folder_files",
            return_value=[("Astro_chr1.tsv.gz", "syn111", 2)],
        ):
            expanded = expand_config(config, MagicMock())
        body = _body(expanded, "Astro_chr1_transform_whatever")
        assert body["files"][-1] == {
            "name": "results_file",
            "format": "tsv",
            "id": "syn111.2",
            "auto_delete": True,
        }
        assert body["auto_delete_output"] is True

    def test_keeps_existing_gx_suite_and_merges_transform_params(self):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^(?P<cohort>.+)\.tsv$",
                    {"transform_whatever": {"already": "set"}},
                    extra={"gx_suite": "shared_suite"},
                )
            ]
        )
        with patch.object(
            expand_mod,
            "_list_folder_files",
            return_value=[("Astro.tsv", "syn111", 1)],
        ):
            expanded = expand_config(config, MagicMock())
        body = _body(expanded, "Astro_transform_whatever")
        assert body["gx_suite"] == "shared_suite"
        assert body["custom_transformations"] == {
            "transform_whatever": {"already": "set", "cohort": "Astro"}
        }

    def test_omits_gx_suite_when_gx_enabled_not_present(self):
        dataset = _folder_dataset(
            "results",
            "synFOLDER",
            "tsv",
            r"^Astro\.tsv$",
            "transform_whatever",
        )
        del dataset["results"]["gx_enabled"]
        with patch.object(
            expand_mod,
            "_list_folder_files",
            return_value=[("Astro.tsv", "syn111", 1)],
        ):
            expanded = expand_config(_config([dataset]), MagicMock())
        body = _body(expanded, "Astro_transform_whatever")
        assert "gx_suite" not in body

    def test_without_pattern_keeps_matching_format_and_skips_others(self, caplog):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    None,
                    "transform_whatever",
                )
            ]
        )
        with (
            patch.object(
                expand_mod,
                "_list_folder_files",
                return_value=[
                    ("README.md", "syn9", 1),
                    ("b.tsv", "syn2", 1),
                    ("a.tsv.gz", "syn1", 2),
                ],
            ),
            caplog.at_level(logging.INFO),
        ):
            expanded = expand_config(config, MagicMock())
        assert "Skipped README.md (does not match format tsv)" in caplog.text
        assert _dataset_names(expanded) == [
            "a_transform_whatever",
            "b_transform_whatever",
        ]
        assert _body(expanded, "a_transform_whatever")["custom_transformations"] == (
            "transform_whatever"
        )

    def test_no_transform_names_dataset_with_dataset_name_result(self):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^a\.tsv$",
                    None,
                )
            ]
        )
        with patch.object(
            expand_mod,
            "_list_folder_files",
            return_value=[("a.tsv", "syn1", 1)],
        ):
            expanded = expand_config(config, MagicMock())
        assert _dataset_names(expanded) == ["a_results_result"]

    def test_named_groups_have_no_fixed_vocabulary(self):
        config = _config(
            [
                _folder_dataset(
                    "left",
                    "synA",
                    "tsv",
                    r"^(?P<alpha>.+)_x(?P<n>[0-9]+)\.tsv$",
                    "transform_left",
                    files=[],
                ),
                _folder_dataset(
                    "right",
                    "synB",
                    "csv",
                    r"^(?P<region>.+)__(?P<label>.+)\.csv$",
                    "transform_right",
                    files=[],
                ),
            ]
        )
        files = {
            "synA": [("foo_x9.tsv", "syn1", 1)],
            "synB": [("cortex__layer.csv", "syn2", 1)],
        }
        with patch.object(
            expand_mod,
            "_list_folder_files",
            side_effect=lambda _syn, fid: files[fid],
        ):
            expanded = expand_config(config, MagicMock())
        assert _body(expanded, "foo_x9_transform_left")["custom_transformations"] == {
            "transform_left": {"alpha": "foo", "n": "9"}
        }
        assert _body(expanded, "cortex__layer_transform_right")[
            "custom_transformations"
        ] == {"transform_right": {"region": "cortex", "label": "layer"}}

    def test_empty_dataset_body_does_not_crash(self):
        config = _config([{"empty_entry": None}])
        expanded = expand_config(config, MagicMock())
        assert _dataset_names(expanded) == ["empty_entry"]


class TestExpandFailures:
    def test_no_file_matches(self):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^keep_.+\.tsv$",
                    "transform_whatever",
                )
            ]
        )
        with (
            patch.object(
                expand_mod,
                "_list_folder_files",
                return_value=[("skip.tsv", "syn1", 1)],
            ),
            pytest.raises(ValueError, match="no file in folder synFOLDER matched"),
        ):
            expand_config(config, MagicMock())

    def test_matching_name_wrong_format(self):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^(?P<x>.+)\.txt$",
                    "transform_whatever",
                )
            ]
        )
        with (
            patch.object(
                expand_mod,
                "_list_folder_files",
                return_value=[("foo.txt", "syn1", 1)],
            ),
            pytest.raises(ValueError, match="matches the file extension"),
        ):
            expand_config(config, MagicMock())

    def test_duplicate_dataset_names(self):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^a\.tsv(\.gz)?$",
                    "transform_whatever",
                )
            ]
        )
        with (
            patch.object(
                expand_mod,
                "_list_folder_files",
                return_value=[
                    ("a.tsv", "syn1", 1),
                    ("a.tsv.gz", "syn2", 1),
                ],
            ),
            pytest.raises(ValueError, match="same dataset name a_transform_whatever"),
        ):
            expand_config(config, MagicMock())

    @pytest.mark.parametrize(
        "bad_name", ["bad,name.tsv", "bad name.tsv", "bad+name.tsv"]
    )
    def test_unsafe_dataset_name_rejected(self, bad_name):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^(?P<x>.+)\.tsv$",
                    "transform_whatever",
                )
            ]
        )
        with (
            patch.object(
                expand_mod,
                "_list_folder_files",
                return_value=[(bad_name, "syn1", 1)],
            ),
            pytest.raises(ValueError, match="unsafe"),
        ):
            expand_config(config, MagicMock())

    def test_named_groups_without_transform(self):
        config = _config(
            [
                {
                    "results": {
                        "files": [],
                        "folders": [
                            {
                                "name": "results_file",
                                "id": "synFOLDER",
                                "format": "tsv",
                                "pattern": r"^(?P<cohort>.+)\.tsv$",
                            }
                        ],
                        "final_format": "json",
                        "destination": "synDEST",
                    }
                }
            ]
        )
        with (
            patch.object(expand_mod, "_list_folder_files") as mock_list,
            pytest.raises(ValueError, match="no custom_transformations function"),
        ):
            expand_config(config, MagicMock())
        mock_list.assert_not_called()

    def test_named_group_collides_with_existing_param(self):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^(?P<cohort>.+)\.tsv$",
                    {"transform_whatever": {"cohort": "already"}},
                )
            ]
        )
        with (
            patch.object(expand_mod, "_list_folder_files") as mock_list,
            pytest.raises(ValueError, match="collide"),
        ):
            expand_config(config, MagicMock())
        mock_list.assert_not_called()

    def test_more_than_one_folders_entry(self):
        dataset = _folder_dataset(
            "results",
            "synFOLDER",
            "tsv",
            r"^.+\.tsv$",
            "transform_whatever",
        )
        dataset["results"]["folders"].append(
            {
                "name": "other_file",
                "id": "synOTHER",
                "format": "tsv",
            }
        )
        with (
            patch.object(expand_mod, "_list_folder_files") as mock_list,
            pytest.raises(ValueError, match="exactly one folders entry"),
        ):
            expand_config(_config([dataset]), MagicMock())
        mock_list.assert_not_called()

    def test_invalid_pattern_raises_with_dataset_name_before_listing(self):
        config = _config(
            [
                _folder_dataset(
                    "valid_first",
                    "synFOLDER1",
                    "tsv",
                    r"^.+\.tsv$",
                    "transform_whatever",
                ),
                _folder_dataset(
                    "bad_regex",
                    "synFOLDER2",
                    "tsv",
                    r"[unclosed",
                    "transform_whatever",
                ),
            ]
        )
        with (
            patch.object(expand_mod, "_list_folder_files") as mock_list,
            pytest.raises(ValueError, match="bad_regex has invalid pattern"),
        ):
            expand_config(config, MagicMock())
        mock_list.assert_not_called()

    @pytest.mark.parametrize(
        "bad_transform",
        [
            {"fn_one": {}, "fn_two": {}},
            ["fn_one"],
        ],
    )
    def test_malformed_custom_transformations_raises(self, bad_transform):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^.+\.tsv$",
                    bad_transform,
                )
            ]
        )
        with (
            patch.object(expand_mod, "_list_folder_files") as mock_list,
            pytest.raises(
                ValueError, match="custom_transformations must name a single"
            ),
        ):
            expand_config(config, MagicMock())
        mock_list.assert_not_called()

    def test_optional_named_group_matching_none_raises(self):
        config = _config(
            [
                _folder_dataset(
                    "results",
                    "synFOLDER",
                    "tsv",
                    r"^(?P<cohort>Astro)(?:_(?P<subcohort>[A-Z]+))?\.tsv$",
                    "transform_whatever",
                )
            ]
        )
        with (
            patch.object(
                expand_mod,
                "_list_folder_files",
                return_value=[("Astro.tsv", "syn1", 1)],
            ),
            pytest.raises(ValueError, match="pattern group 'subcohort' did not match"),
        ):
            expand_config(config, MagicMock())


class TestExpandAndWrite:
    def test_writes_header_and_round_trips_through_get_config(self, tmp_path, caplog):
        input_path = tmp_path / "expand.yaml"
        output_path = tmp_path / "expanded.yaml"
        input_path.write_text(
            yaml.safe_dump(
                _config(
                    [
                        _leftover(),
                        _folder_dataset(
                            "cohort_data",
                            "synFOLDER",
                            "tsv",
                            r"^(?P<cohort>.+)_chr(?P<chrom>[0-9]+)\.tsv\.gz$",
                            "transform_whatever",
                        ),
                    ]
                )
            )
        )
        with (
            patch.object(
                expand_mod,
                "_list_folder_files",
                return_value=[
                    ("notes.txt", "syn9", 1),
                    ("Astro_chr1.tsv.gz", "syn111", 2),
                ],
            ),
            caplog.at_level(logging.INFO),
        ):
            expand_and_write(
                input_path=str(input_path),
                output_path=str(output_path),
                syn=MagicMock(),
            )
        text = output_path.read_text()
        assert text.startswith(
            f"# GENERATED by: adt expand --input {input_path} --output {output_path}\n"
        )
        assert "Do not edit by hand." in text.splitlines()[1]
        assert "Skipped notes.txt (did not match pattern)" in caplog.text

        loaded = utils._get_config(config_path=str(output_path))
        chrom = _body(loaded, "Astro_chr1_transform_whatever")[
            "custom_transformations"
        ]["transform_whatever"]["chrom"]
        assert chrom == "1"
        assert isinstance(chrom, str)

    @pytest.mark.parametrize(
        "bad_input, bad_output, match",
        [
            ("", "out.yaml", "non-empty"),
            ("in.yaml", "", "non-empty"),
            ("same.yaml", "same.yaml", "must not be the same"),
        ],
    )
    def test_rejects_empty_or_identical_paths(
        self, tmp_path, bad_input, bad_output, match
    ):
        same = tmp_path / "same.yaml"
        same.write_text("sentinel")
        in_arg = str(same) if bad_input == "same.yaml" else bad_input
        out_arg = str(same) if bad_output == "same.yaml" else bad_output
        with pytest.raises(ValueError, match=match):
            expand_and_write(
                input_path=in_arg,
                output_path=out_arg,
                syn=MagicMock(),
            )
        assert same.read_text() == "sentinel"

    @pytest.mark.parametrize(
        "config, files, match",
        [
            (
                _config(
                    [
                        _folder_dataset(
                            "results",
                            "synFOLDER",
                            "tsv",
                            r"^keep_.+\.tsv$",
                            "transform_whatever",
                        )
                    ]
                ),
                [("skip.tsv", "syn1", 1)],
                "no file in folder",
            ),
            (
                _config(
                    [
                        _folder_dataset(
                            "results",
                            "synFOLDER",
                            "tsv",
                            r"^(?P<x>.+)\.txt$",
                            "transform_whatever",
                        )
                    ]
                ),
                [("foo.txt", "syn1", 1)],
                "matches the file extension",
            ),
            (
                _config(
                    [
                        _folder_dataset(
                            "results",
                            "synFOLDER",
                            "tsv",
                            r"^a\.tsv(\.gz)?$",
                            "transform_whatever",
                        )
                    ]
                ),
                [("a.tsv", "syn1", 1), ("a.tsv.gz", "syn2", 1)],
                "same dataset name",
            ),
            (
                _config(
                    [
                        _folder_dataset(
                            "results",
                            "synFOLDER",
                            "tsv",
                            r"^(?P<x>.+)\.tsv$",
                            "transform_whatever",
                        )
                    ]
                ),
                [("bad,name.tsv", "syn1", 1)],
                "unsafe",
            ),
            (
                _config(
                    [
                        {
                            "results": {
                                "files": [],
                                "folders": [
                                    {
                                        "name": "results_file",
                                        "id": "synFOLDER",
                                        "format": "tsv",
                                        "pattern": r"^(?P<cohort>.+)\.tsv$",
                                    }
                                ],
                                "final_format": "json",
                                "destination": "synDEST",
                            }
                        }
                    ]
                ),
                [("Astro.tsv", "syn1", 1)],
                "no custom_transformations function",
            ),
            (
                _config(
                    [
                        _folder_dataset(
                            "results",
                            "synFOLDER",
                            "tsv",
                            r"^(?P<cohort>.+)\.tsv$",
                            {"transform_whatever": {"cohort": "already"}},
                        )
                    ]
                ),
                [("Astro.tsv", "syn1", 1)],
                "collide",
            ),
        ],
    )
    def test_failure_does_not_write_output(self, tmp_path, config, files, match):
        input_path = tmp_path / "expand.yaml"
        output_path = tmp_path / "expanded.yaml"
        output_path.write_text("sentinel")
        input_path.write_text(yaml.safe_dump(config))
        with (
            patch.object(expand_mod, "_list_folder_files", return_value=files),
            pytest.raises(ValueError, match=match),
        ):
            expand_and_write(
                input_path=str(input_path),
                output_path=str(output_path),
                syn=MagicMock(),
            )
        assert output_path.read_text() == "sentinel"


class TestListFolderFiles:
    def test_lists_files_not_subfolders(self):
        walk_children = [
            EntityHeader(
                id="syn123",
                name="a.tsv",
                type="org.sagebionetworks.repo.model.FileEntity",
                version_number=2,
            ),
            EntityHeader(
                id="syn456",
                name="b.tsv.gz",
                type="org.sagebionetworks.repo.model.FileEntity",
                version_number=1,
            ),
        ]
        folder = MagicMock()
        folder.get.return_value = folder
        folder.walk.return_value = iter(
            [(("parent", "synFOLDER"), ["subdir"], walk_children)]
        )
        syn = MagicMock()
        with patch.object(expand_mod, "Folder", return_value=folder) as folder_cls:
            result = _list_folder_files(syn, "synFOLDER")
        folder_cls.assert_called_once_with(id="synFOLDER")
        folder.get.assert_called_once_with(synapse_client=syn)
        folder.walk.assert_called_once_with(recursive=False, synapse_client=syn)
        assert result == [("a.tsv", "syn123", 2), ("b.tsv.gz", "syn456", 1)]


class TestExpandCLI:
    runner = CliRunner()

    def test_expand_cli_passes_paths_and_token(self, tmp_path):
        input_path = tmp_path / "in.yaml"
        output_path = tmp_path / "out.yaml"
        input_path.write_text("destination: synDEST\n")
        with (
            patch.object(utils, "_login_to_synapse", return_value="syn") as login,
            patch.object(process, "expand_and_write") as mock_expand,
        ):
            result = self.runner.invoke(
                process.app,
                [
                    "expand",
                    "--input",
                    str(input_path),
                    "--output",
                    str(output_path),
                    "--token",
                    "tok",
                ],
            )
        assert result.exit_code == 0, result.output
        login.assert_called_once_with(token="tok")
        mock_expand.assert_called_once_with(
            input_path=str(input_path),
            output_path=str(output_path),
            syn="syn",
        )


class TestProcessGuard:
    def test_assert_no_unexpanded_folders_passes_ordinary_config(self):
        assert_no_unexpanded_folders(_config([_leftover()]))

    def test_assert_no_unexpanded_folders_handles_empty_dataset_body(self):
        assert_no_unexpanded_folders(_config([{"empty_entry": None}]))

    def test_assert_no_unexpanded_folders_fails_on_folders_key(self):
        with pytest.raises(ValueError, match="adt expand"):
            assert_no_unexpanded_folders(
                _config(
                    [
                        _folder_dataset(
                            "results",
                            "synFOLDER",
                            "tsv",
                            r"^.+\.tsv$",
                            "transform_whatever",
                        )
                    ]
                )
            )
