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
    assert_no_unexpanded_folders,
    expand_and_write,
    expand_config,
    list_folder_files,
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
    return [list(entry.keys())[0] for entry in config["datasets"]]


def _body(config: dict, name: str) -> dict:
    for entry in config["datasets"]:
        if name in entry:
            return entry[name]
    raise AssertionError(f"dataset {name} not in config")


class TestExpandConfig:
    def test_happy_path_pins_files_and_passes_named_groups(self):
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

        expanded, skipped = expand_config(
            config, list_files=lambda folder_id: files[folder_id]
        )

        assert skipped == ["skip_me.txt"]
        assert _dataset_names(expanded) == [
            "leftover",
            "cohort_data_Astro_chr1",
            "cohort_data_Astro_chr2",
            "sample_data_PFC_n1",
            "sample_data_PFC_n2",
        ]
        assert expanded["datasets"][0] == _leftover()

        first = _body(expanded, "cohort_data_Astro_chr1")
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

        sample = _body(expanded, "sample_data_PFC_n2")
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
        expanded, skipped = expand_config(
            config, list_files=lambda _: [("Astro_chr1.tsv.gz", "syn111", 2)]
        )
        assert skipped == []
        body = _body(expanded, "results_Astro_chr1")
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
        expanded, skipped = expand_config(
            config, list_files=lambda _: [("Astro.tsv", "syn111", 1)]
        )
        assert skipped == []
        body = _body(expanded, "results_Astro")
        assert body["gx_suite"] == "shared_suite"
        assert body["custom_transformations"] == {
            "transform_whatever": {"already": "set", "cohort": "Astro"}
        }

    def test_without_pattern_keeps_every_file(self):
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
        expanded, skipped = expand_config(
            config,
            list_files=lambda _: [
                ("b.tsv", "syn2", 1),
                ("a.tsv.gz", "syn1", 2),
            ],
        )
        assert skipped == []
        assert _dataset_names(expanded) == ["results_a", "results_b"]
        assert _body(expanded, "results_a")["custom_transformations"] == (
            "transform_whatever"
        )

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
        expanded, _ = expand_config(config, list_files=lambda fid: files[fid])
        assert _body(expanded, "left_foo_x9")["custom_transformations"] == {
            "transform_left": {"alpha": "foo", "n": "9"}
        }
        assert _body(expanded, "right_cortex__layer")["custom_transformations"] == {
            "transform_right": {"region": "cortex", "label": "layer"}
        }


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
        with pytest.raises(ValueError, match="no file in folder synFOLDER matched"):
            expand_config(config, list_files=lambda _: [("skip.tsv", "syn1", 1)])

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
        with pytest.raises(ValueError, match="does not end in .tsv or .tsv.gz"):
            expand_config(config, list_files=lambda _: [("foo.txt", "syn1", 1)])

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
        with pytest.raises(ValueError, match="same dataset name results_a"):
            expand_config(
                config,
                list_files=lambda _: [
                    ("a.tsv", "syn1", 1),
                    ("a.tsv.gz", "syn2", 1),
                ],
            )

    def test_unsafe_comma_in_name(self):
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
        with pytest.raises(ValueError, match="unsafe"):
            expand_config(config, list_files=lambda _: [("bad,name.tsv", "syn1", 1)])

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
        with pytest.raises(ValueError, match="no custom_transformations function"):
            expand_config(config, list_files=lambda _: [("Astro.tsv", "syn1", 1)])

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
        with pytest.raises(ValueError, match="collide"):
            expand_config(config, list_files=lambda _: [("Astro.tsv", "syn1", 1)])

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
        with pytest.raises(ValueError, match="exactly one folders entry"):
            expand_config(
                _config([dataset]),
                list_files=lambda _: [("a.tsv", "syn1", 1)],
            )


class TestExpandAndWrite:
    def test_writes_header_and_round_trips_string_groups(self, tmp_path, caplog):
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
        with caplog.at_level(logging.INFO):
            expand_and_write(
                input_path=str(input_path),
                output_path=str(output_path),
                list_files=lambda _: [
                    ("notes.txt", "syn9", 1),
                    ("Astro_chr1.tsv.gz", "syn111", 2),
                ],
            )
        text = output_path.read_text()
        assert text.startswith(
            f"# GENERATED by: adt expand --input {input_path} --output {output_path}\n"
        )
        assert "Do not edit by hand." in text.splitlines()[1]
        assert "Skipped notes.txt (did not match pattern)" in caplog.text

        loaded = yaml.safe_load(text)
        chrom = _body(loaded, "cohort_data_Astro_chr1")["custom_transformations"][
            "transform_whatever"
        ]["chrom"]
        assert chrom == "1"
        assert isinstance(chrom, str)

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
                "does not end in .tsv",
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
        with pytest.raises(ValueError, match=match):
            expand_and_write(
                input_path=str(input_path),
                output_path=str(output_path),
                list_files=lambda _: files,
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
            result = list_folder_files(syn, "synFOLDER")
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
