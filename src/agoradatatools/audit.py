"""Check whether the source files a config pins are the latest versions in Synapse.

Used by `adt audit`. Only reads from Synapse; nothing is downloaded or uploaded.
"""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import synapseclient
from synapseclient.core.exceptions import SynapseHTTPError
from synapseclient.models import File
from synapseclient.operations import FileOptions, get


_OUTDATED_HEADERS = (
    "Synapse ID",
    "Name",
    "Config version",
    "Latest version",
    "Last modified",
    "Used by",
)


@dataclass
class SourceRef:
    """One Synapse id and version listed under a config's datasets' files.

    Attributes:
        syn_id: Synapse id without a version, e.g. syn73724873.
        version: Pinned version, or None when the config gives no version.
        names: The files entries' names the id appears under.
        used_by: Names of the datasets that reference it.
    """

    syn_id: str
    version: int | None
    names: list[str] = field(default_factory=list)
    used_by: list[str] = field(default_factory=list)


@dataclass
class OutdatedRef:
    """A pinned source file that has a newer version in Synapse."""

    ref: SourceRef
    latest_version: int
    latest_modified_on: str


@dataclass
class AuditResult:
    """The outcome of auditing a config.

    Attributes:
        checked: Number of pinned source files compared with their latest version.
        outdated: Pinned files that have a newer version.
        unpinned: Ids without a version, which always process the latest version.
        skipped: Ids that aren't files (e.g. tables), with their entity type.
        errors: Ids that couldn't be looked up, with the error message.
    """

    checked: int = 0
    outdated: list[OutdatedRef] = field(default_factory=list)
    unpinned: list[SourceRef] = field(default_factory=list)
    skipped: list[tuple[SourceRef, str]] = field(default_factory=list)
    errors: list[tuple[SourceRef, str]] = field(default_factory=list)


def _split_syn_id(dataset_name: str, syn_id: str) -> tuple[str, int | None]:
    """Splits a config id into its Synapse id and pinned version.

    "syn123.4" becomes ("syn123", 4), and "syn123" becomes ("syn123", None).

    Args:
        dataset_name: Name of the dataset that references the id; used in the error message.
        syn_id: Id from the config, with or without a version.

    Returns:
        The Synapse id without a version, and the version, or None if the id isn't pinned.

    Raises:
        ValueError: If there's a version part that isn't a whole number, e.g. "syn123.x" or "syn123.".
    """
    base_id, separator, version = str(syn_id).partition(".")
    if not separator:
        return base_id, None
    if not version.isdigit():
        raise ValueError(
            f"Dataset {dataset_name} references {syn_id!r}, whose version isn't a whole number."
        )
    return base_id, int(version)


def collect_source_refs(config: dict[str, Any]) -> list[SourceRef]:
    """Collects every Synapse id under the config's datasets' files, with its pinned version.

    Only each dataset's files ids are read; provenance ids aren't checked. The top-level files anchor list isn't
    read either, so an anchor no dataset uses isn't reported. An id pinned at the same version by several datasets
    appears once, with all their names; the same id pinned at two different versions appears twice.

    Args:
        config: Loaded ADT config.

    Returns:
        One SourceRef per distinct (id, version), in the order first seen.
    """
    refs: dict[tuple[str, int | None], SourceRef] = {}

    def add(dataset_name: str, syn_id: str, name: str) -> None:
        """Records one files entry in refs, merging it into the existing SourceRef for the same (id, version).

        Args:
            dataset_name: Name of the dataset the entry belongs to; added to used_by.
            syn_id: The entry's id, with or without a version (e.g. syn123 or syn123.4).
            name: The entry's name, or the dataset name if it has none; added to names.
        """
        base_id, version = _split_syn_id(dataset_name, syn_id)
        ref = refs.setdefault((base_id, version), SourceRef(base_id, version))
        if name not in ref.names:
            ref.names.append(name)
        if dataset_name not in ref.used_by:
            ref.used_by.append(dataset_name)

    for dataset in config.get("datasets") or []:
        dataset_name = next(iter(dataset))
        dataset_obj = dataset[dataset_name] or {}
        for file_entry in dataset_obj.get("files") or []:
            add(dataset_name, file_entry["id"], file_entry.get("name", dataset_name))
    return list(refs.values())


def get_latest_file_version(
    syn: synapseclient.Synapse, syn_id: str
) -> tuple[int, str] | tuple[None, str]:
    """Looks up the latest version of a Synapse file without downloading it.

    Only files are compared. For a table, get() returns the current editable version (e.g. 14, labelled
    "in progress"), which can't be pinned, rather than the newest snapshot (e.g. 13), so comparing it would
    always report the table as outdated.

    Args:
        syn: Logged-in Synapse client.
        syn_id: Synapse id without a version.

    Returns:
        (latest version, date it was modified) for a file, or (None, entity type) for anything else.

    Raises:
        SynapseHTTPError: If the id doesn't exist or can't be accessed.
    """
    entity = get(
        synapse_id=syn_id,
        synapse_client=syn,
        file_options=FileOptions(download_file=False),
    )
    if not isinstance(entity, File):
        return None, type(entity).__name__
    # modified_on is an ISO timestamp. Show only the date in report.
    modified = (
        datetime.fromisoformat(entity.modified_on).date().isoformat()
        if entity.modified_on
        else ""
    )
    return entity.version_number, modified


def audit_config(syn: synapseclient.Synapse, config: dict[str, Any]) -> AuditResult:
    """Compares each pinned source file in the config with its latest version in Synapse.

    Each id is looked up once, however many datasets or versions reference it. A lookup that fails is recorded
    in the result's errors, and the rest of the audit continues.

    Args:
        syn: Logged-in Synapse client.
        config: Loaded ADT config.

    Returns:
        The audit result.
    """
    result = AuditResult()
    lookups: dict[str, tuple[int | None, str] | SynapseHTTPError] = {}

    for ref in collect_source_refs(config):
        # No version in the config: processing always uses the latest version, so there's nothing to compare.
        if ref.version is None:
            result.unpinned.append(ref)
            continue

        # Store a failed lookup instead of raising, so one missing or inaccessible id doesn't stop the audit.
        if ref.syn_id not in lookups:
            try:
                lookups[ref.syn_id] = get_latest_file_version(syn, ref.syn_id)
            except SynapseHTTPError as e:
                lookups[ref.syn_id] = e
        lookup = lookups[ref.syn_id]

        # The lookup failed: report the first line of the error.
        if isinstance(lookup, SynapseHTTPError):
            result.errors.append((ref, str(lookup).splitlines()[0]))
            continue

        latest_version, detail = lookup

        # Not a file (e.g. a table): its version can't be compared with the pinned one, so skip it.
        if latest_version is None:
            result.skipped.append((ref, detail))
            continue

        # A pinned file: count it as checked, and if its version is older than the latest, mark it as outdated.
        result.checked += 1
        if ref.version < latest_version:
            result.outdated.append(OutdatedRef(ref, latest_version, detail))
    return result


def _label(ref: SourceRef) -> str:
    """Formats a source ref as its Synapse id followed by its config names, e.g. syn123 (ui_config, networks).

    Args:
        ref: Source ref to label.

    Returns:
        The label.
    """
    return f"{ref.syn_id} ({', '.join(ref.names)})"


def _table(headers: tuple[str, ...], rows: list[tuple[str, ...]]) -> list[str]:
    """Formats a header row and data rows as aligned plain-text columns.

    Each column is padded to the width of its widest value, including the header. Columns are separated by two
    spaces, every line is indented by two spaces, and trailing spaces are stripped.

    Args:
        headers: Column headers.
        rows: Data rows, each with one value per header.

    Returns:
        One line per row, the header line first.
    """
    widths = [max(len(value) for value in column) for column in zip(headers, *rows)]
    return [
        "  "
        + "  ".join(value.ljust(width) for value, width in zip(row, widths)).rstrip()
        for row in (headers, *rows)
    ]


def _summary(result: AuditResult, config_path: str) -> str:
    """Summarises how many source files fell into each outcome; the counts add up to the total.

    Files are counted once per unique id and version, so a file listed by several datasets counts once. Outcomes
    with a count of zero are left out, e.g.
    "Audited 4 unique source files in configs/x.yaml: 1 outdated, 2 up to date, 1 skipped."
    """
    counts = [
        ("outdated", len(result.outdated)),
        ("up to date", result.checked - len(result.outdated)),
        ("not pinned", len(result.unpinned)),
        ("skipped", len(result.skipped)),
        ("could not check", len(result.errors)),
    ]
    total = sum(count for _, count in counts)
    line = f"Audited {total} unique source {'file' if total == 1 else 'files'} in {config_path}"
    parts = [f"{count} {outcome}" for outcome, count in counts if count]
    return f"{line}: {', '.join(parts)}." if parts else f"{line}."


def format_report(result: AuditResult, config_path: str) -> str:
    """Formats an audit result as plain text for the console.

    Args:
        result: The audit result.
        config_path: Path of the audited config, shown in the report.

    Returns:
        The report.
    """
    lines = [_summary(result, config_path)]
    if result.outdated:
        lines.append("Outdated:")
        rows = [
            (
                item.ref.syn_id,
                ", ".join(item.ref.names),
                str(item.ref.version),
                str(item.latest_version),
                item.latest_modified_on,
                ", ".join(item.ref.used_by),
            )
            for item in result.outdated
        ]
        lines.extend(_table(_OUTDATED_HEADERS, rows))
    if result.unpinned:
        lines.append(
            "Not pinned to a version (always processes the latest): "
            + "; ".join(_label(ref) for ref in result.unpinned)
        )
    if result.skipped:
        lines.append(
            "Skipped (not a file): "
            + "; ".join(
                f"{ref.syn_id} ({', '.join(ref.names)}, {kind})"
                for ref, kind in result.skipped
            )
        )
    if result.errors:
        lines.append("Could not check:")
        lines.extend(f"  {_label(ref)}: {message}" for ref, message in result.errors)
    return "\n".join(lines)
