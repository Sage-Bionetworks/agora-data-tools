from unittest.mock import patch

import pytest
from synapseclient.core.exceptions import SynapseHTTPError
from synapseclient.models import File, Table

from agoradatatools import audit
from agoradatatools.audit import (
    AuditResult,
    OutdatedRef,
    SourceRef,
    _label,
    _split_syn_id,
    _summary,
    _table,
    audit_config,
    collect_source_refs,
    format_report,
    get_latest_file_version,
)


def _config(*datasets: dict) -> dict:
    return {"files": [], "datasets": list(datasets)}


def _dataset(name: str, files: list[dict], **extra) -> dict:
    return {name: {"files": files, "final_format": "json", **extra}}


def _file(name: str, syn_id: str) -> dict:
    return {"name": name, "id": syn_id, "format": "csv"}


class TestSplitSynId:
    @pytest.mark.parametrize(
        "syn_id, expected",
        [
            ("syn123.4", ("syn123", 4)),
            ("syn123.10", ("syn123", 10)),
            ("syn123", ("syn123", None)),
        ],
    )
    def test_splits_id_and_version(
        self, syn_id: str, expected: tuple[str, int | None]
    ) -> None:
        """An id is split into its base id and version, or None when unversioned."""
        # GIVEN a Synapse id with or without a version
        # WHEN it is split
        result = _split_syn_id("gene_info", syn_id)

        # THEN the base id and the version (as an int) are returned
        assert result == expected

    @pytest.mark.parametrize(
        "syn_id", ["syn123.latest", "syn123.4.5", "syn123.-1", "syn123."]
    )
    def test_invalid_version_raises(self, syn_id: str) -> None:
        """A version that isn't a whole number raises a ValueError naming the dataset and id."""
        # GIVEN a Synapse id whose version part isn't a whole number
        # WHEN it is split
        # THEN a ValueError names the dataset and the id
        with pytest.raises(ValueError, match=f"gene_info references '{syn_id}'"):
            _split_syn_id("gene_info", syn_id)


class TestLabel:
    def test_single_name(self) -> None:
        """A ref's label is its id followed by its config name."""
        # GIVEN a ref with one config name
        ref = SourceRef("syn2", None, ["ui_config"], ["eqtl"])

        # WHEN it is labelled
        label = _label(ref)

        # THEN the label is the id with the name in parentheses
        assert label == "syn2 (ui_config)"

    def test_several_names(self) -> None:
        """A ref used under several config names lists all of them."""
        # GIVEN a ref that appears under two config names
        ref = SourceRef("syn2", None, ["ui_config", "ui_config_v2"], ["eqtl"])

        # WHEN it is labelled
        label = _label(ref)

        # THEN both names are listed, comma-separated
        assert label == "syn2 (ui_config, ui_config_v2)"


class TestTable:
    def test_pads_columns_to_widest_value(self) -> None:
        """Each column is padded to its widest value, header included."""
        # GIVEN headers and rows whose values are wider or narrower than the headers
        headers = ("Id", "Version", "Used by")
        rows = [("syn22017882", "5", "a"), ("syn1", "11", "bb")]

        # WHEN they are formatted as a table
        lines = _table(headers, rows)

        # THEN every column starts at the same position, indented by two spaces
        assert lines == [
            "  Id           Version  Used by",
            "  syn22017882  5        a",
            "  syn1         11       bb",
        ]

    def test_no_trailing_spaces(self) -> None:
        """The last column isn't padded, so lines don't end in spaces."""
        # GIVEN a last column whose header is wider than its value
        headers = ("Id", "Used by")
        rows = [("syn1", "a")]

        # WHEN they are formatted as a table
        lines = _table(headers, rows)

        # THEN no line ends in a space
        assert all(not line.endswith(" ") for line in lines)

    def test_header_only_when_no_rows(self) -> None:
        """With no rows, only the header line is returned."""
        # GIVEN headers and no rows
        headers = ("Id", "Used by")

        # WHEN they are formatted as a table
        lines = _table(headers, [])

        # THEN only the header line is returned
        assert lines == ["  Id  Used by"]


class TestCollectSourceRefs:
    def test_splits_versioned_and_unversioned_ids(self) -> None:
        """Pinned ids keep their version; unpinned ids get version None."""
        # GIVEN a dataset with one pinned and one unpinned file
        config = _config(
            _dataset("gene_info", [_file("a", "syn1.4"), _file("b", "syn2")])
        )

        # WHEN the source refs are collected
        refs = collect_source_refs(config)

        # THEN the pinned id keeps its version and the unpinned id has version None
        assert refs == [
            SourceRef("syn1", 4, ["a"], ["gene_info"]),
            SourceRef("syn2", None, ["b"], ["gene_info"]),
        ]

    def test_ignores_provenance(self) -> None:
        """Provenance ids aren't collected; only files are audited."""
        # GIVEN a dataset with one file and a provenance id
        config = _config(
            _dataset("gene_info", [_file("a", "syn1.4")], provenance=["syn3.1"])
        )

        # WHEN the source refs are collected
        refs = collect_source_refs(config)

        # THEN only the file is included
        assert [ref.syn_id for ref in refs] == ["syn1"]

    def test_same_id_and_version_is_merged(self) -> None:
        """An id pinned at the same version by several datasets is listed once."""
        # GIVEN two datasets that pin the same file at the same version
        config = _config(
            _dataset("gene_info", [_file("a", "syn1.4")]),
            _dataset("drug_info", [_file("a", "syn1.4")]),
        )

        # WHEN the source refs are collected
        refs = collect_source_refs(config)

        # THEN it appears once, listing both datasets
        assert refs == [SourceRef("syn1", 4, ["a"], ["gene_info", "drug_info"])]

    def test_same_id_at_two_versions_stays_separate(self) -> None:
        """An id pinned at two different versions is listed once per version."""
        # GIVEN two datasets that pin the same file at different versions
        config = _config(
            _dataset("gene_info", [_file("a", "syn1.4")]),
            _dataset("drug_info", [_file("a", "syn1.5")]),
        )

        # WHEN the source refs are collected
        refs = collect_source_refs(config)

        # THEN each version is a separate ref
        assert [(ref.syn_id, ref.version) for ref in refs] == [("syn1", 4), ("syn1", 5)]

    def test_ignores_top_level_anchor_files(self) -> None:
        """Top-level file anchors that no dataset uses aren't collected."""
        # GIVEN a top-level files anchor that no dataset uses
        config = {
            "files": [_file("unused", "syn9.1")],
            "datasets": [_dataset("gene_info", [_file("a", "syn1.4")])],
        }

        # WHEN the source refs are collected
        refs = collect_source_refs(config)

        # THEN the unused anchor isn't included
        assert [ref.syn_id for ref in refs] == ["syn1"]

    def test_non_numeric_version_raises(self) -> None:
        """A version that isn't a whole number raises a ValueError naming the dataset."""
        # GIVEN a file id whose version isn't a whole number
        config = _config(_dataset("gene_info", [_file("a", "syn1.latest")]))

        # WHEN the source refs are collected
        # THEN a ValueError names the dataset and the id
        with pytest.raises(ValueError, match="gene_info.*syn1.latest"):
            collect_source_refs(config)


class TestGetLatestFileVersion:
    def test_file_returns_version_without_downloading(self, syn) -> None:
        """A file's latest version and modified date are looked up without downloading it."""
        # GIVEN a Synapse id that is a file
        entity = File(
            id="syn1", version_number=12, modified_on="2026-06-30T23:02:05.055Z"
        )

        # WHEN its latest version is looked up
        with patch.object(audit, "get", return_value=entity) as mock_get:
            result = get_latest_file_version(syn, "syn1")

        # THEN get() is called without downloading, and the version and modified date are returned
        assert result == (12, "2026-06-30")
        kwargs = mock_get.call_args.kwargs
        assert kwargs["synapse_id"] == "syn1"
        assert kwargs["file_options"].download_file is False

    def test_file_without_modified_on_returns_empty_date(self, syn) -> None:
        """A file with no modified_on gets an empty date instead of raising."""
        # GIVEN a file whose modified_on is None
        entity = File(id="syn1", version_number=12)

        # WHEN its latest version is looked up
        with patch.object(audit, "get", return_value=entity):
            result = get_latest_file_version(syn, "syn1")

        # THEN the version is returned with an empty date
        assert result == (12, "")

    def test_table_returns_none_and_type(self, syn) -> None:
        """A table returns no version, only its type, so it's never compared."""
        # GIVEN a Synapse id that is a table, whose current version is the unpinnable "in progress" version
        entity = Table(id="syn2", version_number=14)

        # WHEN its latest version is looked up
        with patch.object(audit, "get", return_value=entity):
            result = get_latest_file_version(syn, "syn2")

        # THEN no version is returned, only the entity type
        assert result == (None, "Table")


class TestAuditConfig:
    @pytest.fixture(autouse=True)
    def patch_get(self):
        entities = {
            "syn1": File(
                id="syn1", version_number=12, modified_on="2026-06-30T00:00:00.000Z"
            ),
            "syn2": File(
                id="syn2", version_number=3, modified_on="2026-01-01T00:00:00.000Z"
            ),
            "syn3": Table(id="syn3", version_number=14),
        }

        def fake_get(synapse_id, **kwargs):
            if synapse_id not in entities:
                raise SynapseHTTPError(
                    f"404 Client Error: Resource: '{synapse_id}' does not exist\ndetails"
                )
            return entities[synapse_id]

        with patch.object(audit, "get", side_effect=fake_get) as mock_get:
            self.mock_get = mock_get
            yield

    def test_classifies_each_ref(self, syn) -> None:
        """Each ref is sorted into outdated, unpinned, skipped or errors."""
        # GIVEN a config with an outdated file, a latest file, an unpinned file, a table and a missing id
        config = _config(
            _dataset(
                "gene_info",
                [
                    _file("old", "syn1.11"),
                    _file("current", "syn2.3"),
                    _file("unpinned", "syn1"),
                    {"name": "scores", "id": "syn3.13", "format": "table"},
                    _file("missing", "syn404.1"),
                ],
            )
        )

        # WHEN the config is audited
        result = audit_config(syn, config)

        # THEN each lands in the right list, and only the two pinned files count as checked
        assert result.checked == 2
        assert [(item.ref.syn_id, item.latest_version) for item in result.outdated] == [
            ("syn1", 12)
        ]
        assert [ref.syn_id for ref in result.unpinned] == ["syn1"]
        assert [(ref.syn_id, kind) for ref, kind in result.skipped] == [
            ("syn3", "Table")
        ]
        assert [(ref.syn_id, message) for ref, message in result.errors] == [
            ("syn404", "404 Client Error: Resource: 'syn404' does not exist")
        ]

    def test_looks_up_each_id_once(self, syn) -> None:
        """An id used at several versions is looked up in Synapse only once."""
        # GIVEN one id pinned at two versions and used by two datasets
        config = _config(
            _dataset("gene_info", [_file("a", "syn1.11")]),
            _dataset("drug_info", [_file("a", "syn1.12")]),
        )

        # WHEN the config is audited
        result = audit_config(syn, config)

        # THEN Synapse is asked about that id only once, and both versions are compared
        self.mock_get.assert_called_once()
        assert result.checked == 2
        assert [item.ref.version for item in result.outdated] == [11]

    def test_unpinned_ids_are_not_looked_up(self, syn) -> None:
        """Unpinned ids aren't looked up, since they always process the latest version."""
        # GIVEN a config whose only file has no version
        config = _config(_dataset("gene_info", [_file("a", "syn1")]))

        # WHEN the config is audited
        result = audit_config(syn, config)

        # THEN Synapse isn't called, and the id is listed as unpinned
        self.mock_get.assert_not_called()
        assert [ref.syn_id for ref in result.unpinned] == ["syn1"]


class TestSummary:
    def test_counts_every_outcome(self) -> None:
        """The summary gives the total and a count per outcome, which add up to it."""
        # GIVEN an audit with files in every outcome: 3 checked (1 of them outdated), 1 unpinned,
        # 1 skipped and 1 that couldn't be checked
        ref = SourceRef("syn1", 1, ["a"], ["gene_info"])
        result = AuditResult(
            checked=3,
            outdated=[OutdatedRef(ref, 2, "2026-06-30")],
            unpinned=[ref],
            skipped=[(ref, "Table")],
            errors=[(ref, "404 Client Error")],
        )

        # WHEN the summary is built
        summary = _summary(result, "configs/x.yaml")

        # THEN the total is 6 and each outcome is counted
        assert summary == (
            "Audited 6 unique source files in configs/x.yaml: "
            "1 outdated, 2 up to date, 1 not pinned, 1 skipped, 1 could not check."
        )

    def test_leaves_out_zero_counts(self) -> None:
        """Outcomes with no files aren't listed."""
        # GIVEN an audit with one outdated file, two up-to-date files and one skipped table
        ref = SourceRef("syn1", 1, ["a"], ["gene_info"])
        result = AuditResult(
            checked=3,
            outdated=[OutdatedRef(ref, 2, "2026-06-30")],
            skipped=[(ref, "Table")],
        )

        # WHEN the summary is built
        summary = _summary(result, "configs/x.yaml")

        # THEN only the non-zero outcomes are listed
        assert summary == (
            "Audited 4 unique source files in configs/x.yaml: 1 outdated, 2 up to date, 1 skipped."
        )

    def test_one_source_file_is_singular(self) -> None:
        """A total of one says "file", not "files"."""
        # GIVEN an audit with a single unpinned file
        result = AuditResult(
            unpinned=[SourceRef("syn2", None, ["ui_config"], ["eqtl"])]
        )

        # WHEN the summary is built
        summary = _summary(result, "configs/x.yaml")

        # THEN it says "1 source file"
        assert (
            summary == "Audited 1 unique source file in configs/x.yaml: 1 not pinned."
        )

    def test_no_source_files(self) -> None:
        """A config with no source files gives a total of 0 and no outcome list."""
        # GIVEN an empty audit
        result = AuditResult()

        # WHEN the summary is built
        summary = _summary(result, "configs/x.yaml")

        # THEN it gives a total of 0 and no outcome list
        assert summary == "Audited 0 unique source files in configs/x.yaml."


class TestFormatReport:
    def test_all_up_to_date(self) -> None:
        """With nothing outdated, unpinned, skipped or failed, the report is just the summary."""
        # GIVEN an audit where every checked file is the latest version
        result = AuditResult(checked=5)

        # WHEN the report is formatted
        report = format_report(result, "configs/x.yaml")

        # THEN the report is only the summary line
        assert (
            report == "Audited 5 unique source files in configs/x.yaml: 5 up to date."
        )

    def test_every_section(self) -> None:
        """After the summary, outdated, unpinned, skipped and failed ids each get their own section."""
        # GIVEN an audit with an outdated, an unpinned, a skipped and a failed id
        outdated = SourceRef(
            "syn1", 11, ["drug_metadata"], ["drug_info", "nominated_drugs"]
        )
        result = AuditResult(
            checked=3,
            outdated=[OutdatedRef(outdated, 12, "2026-06-30")],
            unpinned=[SourceRef("syn2", None, ["ui_config"], ["eqtl"])],
            skipped=[
                (SourceRef("syn3", 13, ["overall_scores"], ["gene_info"]), "Table")
            ],
            errors=[
                (SourceRef("syn4", 1, ["missing"], ["gene_info"]), "404 Client Error")
            ],
        )

        # WHEN the report is formatted
        report = format_report(result, "configs/x.yaml")

        # THEN a summary comes first, then each appears in its own section, with the outdated file in a table
        assert report.splitlines() == [
            "Audited 6 unique source files in configs/x.yaml: "
            "1 outdated, 2 up to date, 1 not pinned, 1 skipped, 1 could not check.",
            "Outdated:",
            "  Synapse ID  Name           Config version  Latest version  Last modified  Used by",
            "  syn1        drug_metadata  11              12              2026-06-30     drug_info, nominated_drugs",
            "Not pinned to a version (always processes the latest): syn2 (ui_config)",
            "Skipped (not a file): syn3 (overall_scores, Table)",
            "Could not check:",
            "  syn4 (missing): 404 Client Error",
        ]

    def test_outdated_table_columns_line_up(self) -> None:
        """Outdated table columns are padded to the widest value so they line up."""
        # GIVEN two outdated files whose ids, names and versions have different lengths
        result = AuditResult(
            checked=2,
            outdated=[
                OutdatedRef(
                    SourceRef(
                        "syn22017882",
                        5,
                        ["neuropath_regression_results"],
                        ["neuropath_corr"],
                    ),
                    6,
                    "2024-05-10",
                ),
                OutdatedRef(
                    SourceRef("syn1", 11, ["drug_metadata"], ["drug_info"]),
                    12,
                    "2026-06-30",
                ),
            ],
        )

        # WHEN the report is formatted
        report = format_report(result, "configs/x.yaml")

        # THEN every column starts at the same position on each line
        assert report.splitlines()[2:] == [
            "  Synapse ID   Name                          Config version  Latest version  Last modified  Used by",
            "  syn22017882  neuropath_regression_results  5               6               2024-05-10     neuropath_corr",
            "  syn1         drug_metadata                 11              12              2026-06-30     drug_info",
        ]
