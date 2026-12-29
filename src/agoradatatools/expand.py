import copy
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import synapseclient
import yaml
from synapseclient.models import Folder

from agoradatatools.etl import extract, utils

logger = logging.getLogger(__name__)

FolderFile = tuple[str, str, int]

_SAFE_NAME = re.compile(r"[A-Za-z0-9_.-]+")


@dataclass(frozen=True)
class _FolderSpec:
    """Validated configuration for a single dataset that has a folders key."""

    dataset_name: str
    dataset_obj: dict[str, Any]
    folder: dict[str, Any]
    folder_name: str
    folder_id: str
    folder_format: str
    pattern: re.Pattern[str] | None
    transform_fn: str | None
    transform_params: dict[str, Any]


def _list_folder_files(syn: synapseclient.Synapse, folder_id: str) -> list[FolderFile]:
    """List files directly inside a Synapse folder, not subfolders.

    Args:
        syn: Authenticated Synapse client.
        folder_id: Synapse ID of the folder to list.

    Returns:
        Tuples of (name, syn_id, version_number) for each file in the folder.
    """
    folder = Folder(id=folder_id).get(synapse_client=syn)
    files: list[FolderFile] = []
    for _, _, nondirs in folder.walk(recursive=False, synapse_client=syn):
        files.extend((f.name, f.id, f.version_number) for f in nondirs)
    return files


def assert_no_unexpanded_folders(config: dict[str, Any]) -> None:
    """Raise if any dataset still has a folders key.

    adt process must not run an expand config; the engine does not read folders.

    Args:
        config: Loaded ADT configuration.

    Raises:
        ValueError: If any dataset still contains a folders key.
    """
    offenders = []
    for dataset in config.get("datasets") or []:
        name = next(iter(dataset))
        dataset_obj = dataset[name] or {}
        if "folders" in dataset_obj:
            offenders.append(name)
    if offenders:
        raise ValueError(
            "Config still contains a folders key on dataset(s): "
            + ", ".join(offenders)
            + ". Run adt expand before processing."
        )


def expand_config(config: dict[str, Any], syn: synapseclient.Synapse) -> dict[str, Any]:
    """Expand each dataset that has a folders key into one dataset per matching file.

    Validates every dataset with a folders key before listing any Synapse folder
    so configuration errors fail fast without making network calls.

    Args:
        config: Loaded expand configuration.
        syn: Authenticated Synapse client used to list folder contents.

    Returns:
        The expanded configuration dictionary.

    Raises:
        ValueError: If expansion cannot produce a valid config. Nothing is written
            by the caller in that case.
    """
    parsed_items: list[tuple[str, dict[str, Any], _FolderSpec | None]] = []
    for dataset_entry in config.get("datasets") or []:
        dataset_name = next(iter(dataset_entry))
        dataset_obj = dataset_entry[dataset_name] or {}
        if "folders" not in dataset_obj:
            parsed_items.append((dataset_name, dataset_entry, None))
        else:
            spec = _parse_folder_spec(dataset_name, dataset_obj)
            parsed_items.append((dataset_name, dataset_entry, spec))

    new_datasets: list[dict[str, Any]] = []
    used_names: set[str] = set()
    for dataset_name, dataset_entry, spec in parsed_items:
        if spec is None:
            used_names = _remember_name(used_names, dataset_name)
            new_datasets.append(copy.deepcopy(dataset_entry))
            continue
        entries, used_names = _expand_dataset(spec, syn, used_names)
        new_datasets.extend(entries)

    expanded = copy.deepcopy(config)
    expanded["datasets"] = new_datasets
    return expanded


def expand_and_write(
    input_path: str,
    output_path: str,
    syn: synapseclient.Synapse,
) -> None:
    """Load an expand config, expand it, and write the expanded config.

    Args:
        input_path: Path to the expand config.
        output_path: Path to write the expanded config. Written only after
            expansion succeeds.
        syn: Authenticated Synapse client used to list folders.

    Raises:
        ValueError: If input_path or output_path is empty, if output_path
            resolves to input_path, or if expansion fails. output_path is not
            written on failure.
    """
    if not input_path or not output_path:
        raise ValueError("input_path and output_path must be non-empty.")
    if Path(input_path).resolve() == Path(output_path).resolve():
        raise ValueError("output_path must not be the same as input_path.")

    config = utils._get_config(config_path=input_path)
    expanded = expand_config(config, syn)
    _write_expanded_config(expanded, input_path, output_path)


def _write_expanded_config(
    config: dict[str, Any], input_path: str, output_path: str
) -> None:
    """Write the expanded config with a generated-file header.

    Args:
        config: Expanded ADT configuration dictionary.
        input_path: Source expand config path recorded in the header comment.
        output_path: Destination file path to write.
    """
    header = (
        f"# GENERATED by: adt expand --input {input_path} --output {output_path}\n"
        f"# Do not edit by hand. Edit {input_path} and run the command again.\n"
    )
    body = yaml.safe_dump(
        config,
        default_flow_style=False,
        sort_keys=False,
        allow_unicode=True,
    )
    with open(output_path, "w") as handle:
        handle.write(header)
        handle.write(body)


def _parse_folder_spec(dataset_name: str, dataset_obj: dict[str, Any]) -> _FolderSpec:
    """Validate and parse a dataset's folders entry, pattern, and transform config.

    Args:
        dataset_name: Name of the dataset in the expand config.
        dataset_obj: Configuration dictionary for the dataset.

    Returns:
        A validated _FolderSpec ready for folder listing and entry building.

    Raises:
        ValueError: If the folders entry is missing required keys or has != 1
            entry, if pattern is not a valid regex string, if
            custom_transformations has an unexpected shape, or if named pattern
            groups lack a transform or collide with existing transform parameters.
    """
    folders = dataset_obj["folders"]
    if not isinstance(folders, list) or len(folders) != 1:
        raise ValueError(f"Dataset {dataset_name} must have exactly one folders entry.")
    folder = folders[0]
    try:
        folder_name = folder["name"]
        folder_id = folder["id"]
        folder_format = folder["format"]
    except KeyError as exc:
        raise ValueError(
            f"Dataset {dataset_name} folders entry is missing required key "
            f"{exc.args[0]}."
        ) from exc

    pattern_text = folder.get("pattern")
    pattern: re.Pattern[str] | None = None
    if pattern_text is not None:
        if not isinstance(pattern_text, str):
            raise ValueError(f"Dataset {dataset_name} pattern must be a string.")
        if pattern_text:
            try:
                pattern = re.compile(pattern_text)
            except re.error as exc:
                raise ValueError(
                    f"Dataset {dataset_name} has invalid pattern "
                    f"{pattern_text!r}: {exc}"
                ) from exc

    transform_fn, transform_params = _parse_custom_transform(
        dataset_name, dataset_obj.get("custom_transformations")
    )
    named_group_keys = set(pattern.groupindex) if pattern else set()
    _validate_named_groups(
        dataset_name, named_group_keys, transform_fn, transform_params
    )

    return _FolderSpec(
        dataset_name=dataset_name,
        dataset_obj=dataset_obj,
        folder=folder,
        folder_name=folder_name,
        folder_id=folder_id,
        folder_format=folder_format,
        pattern=pattern,
        transform_fn=transform_fn,
        transform_params=transform_params,
    )


def _validate_named_groups(
    dataset_name: str,
    named_group_keys: set[str],
    transform_fn: str | None,
    transform_params: dict[str, Any],
) -> None:
    """Validate that named regex groups can be passed to custom_transformations.

    Rules enforced:
    1. Named groups in pattern become keyword arguments to the transform function.
    2. If pattern declares named groups, the dataset must have a
       custom_transformations function to receive them.
    3. Named group names must not collide with transform parameters already
       defined in the config.

    Args:
        dataset_name: Name of the dataset being validated.
        named_group_keys: Named group keys declared in the pattern regex.
        transform_fn: Parsed custom_transformations function name, or None.
        transform_params: Existing transform parameters from the config.

    Raises:
        ValueError: If named groups exist without a transform function or
            collide with existing transform parameters.
    """
    if not named_group_keys:
        return
    if not transform_fn:
        raise ValueError(
            f"Dataset {dataset_name} pattern has named groups but no "
            "custom_transformations function to receive them."
        )
    overlap = named_group_keys & set(transform_params)
    if overlap:
        raise ValueError(
            f"Dataset {dataset_name}: pattern group(s) "
            f"{sorted(overlap)} collide with transform parameters already "
            "in the config."
        )


def _expand_dataset(
    spec: _FolderSpec,
    syn: synapseclient.Synapse,
    used_names: set[str],
) -> tuple[list[dict[str, Any]], set[str]]:
    """Expand one validated folder dataset into one dataset per matching file.

    Steps:
    1. List files directly inside the Synapse folder and filter them by pattern
       (or by declared format when no pattern is given), validating file names
       and uniqueness.
    2. Build one ordinary dataset entry per kept file, pinning synID.version,
       merging named groups into custom_transformations, and setting gx_suite
       when gx_enabled is present.

    Args:
        spec: Validated folder specification for the dataset.
        syn: Authenticated Synapse client used to list folder contents.
        used_names: Set of dataset names already claimed in the expanded config.

    Returns:
        Tuple of (expanded dataset entries, updated used_names set).

    Raises:
        ValueError: If no files match, if a pattern-matched file does not match
            the declared format, if a named group matches None, or if a
            generated dataset name is unsafe or duplicated.
    """
    kept, used_names = _find_matching_files(spec, syn, used_names)
    entries = _build_entries(spec, kept)
    return entries, used_names


def _find_matching_files(
    spec: _FolderSpec,
    syn: synapseclient.Synapse,
    used_names: set[str],
) -> tuple[list[tuple[str, str, int, dict[str, str]]], set[str]]:
    """List, filter, and validate files in a Synapse folder for one dataset.

    Args:
        spec: Validated folder specification for the dataset.
        syn: Authenticated Synapse client used to list folder contents.
        used_names: Set of dataset names already claimed in the expanded config.

    Returns:
        Tuple of (kept file tuples (out_name, syn_id, version, groups),
        updated used_names set).

    Raises:
        ValueError: If no files match, if a pattern-matched file does not match
            the declared format, if an optional named group matched None, or if
            a generated dataset name is unsafe or duplicated.
    """
    kept: list[tuple[str, str, int, dict[str, str]]] = []
    for name, syn_id, version in sorted(
        _list_folder_files(syn, spec.folder_id), key=lambda item: item[0]
    ):
        groups: dict[str, str] = {}
        # Check pattern before format so non-matching files (e.g. a README) are
        # skipped and logged rather than failing the whole expansion.
        if spec.pattern:
            match = spec.pattern.fullmatch(name)
            if not match:
                logger.info("Skipped %s (did not match pattern)", name)
                continue
            for key, value in match.groupdict().items():
                if value is None:
                    raise ValueError(
                        f"Dataset {spec.dataset_name}: pattern group {key!r} "
                        f"did not match in file {name}."
                    )
                groups[key] = value
            extract._assert_path_matches_format(name, spec.folder_format)
        else:
            # Without a pattern, format acts as the filter so non-data files
            # (e.g. README, .md5, manifests) are skipped and logged.
            try:
                extract._assert_path_matches_format(name, spec.folder_format)
            except ValueError:
                logger.info(
                    "Skipped %s (does not match format %s)",
                    name,
                    spec.folder_format,
                )
                continue

        stem = _stem_without_format_extensions(name, spec.folder_format)
        suffix = spec.transform_fn or f"{spec.dataset_name}_result"
        out_name = f"{stem}_{suffix}"
        _check_dataset_name_is_safe(out_name)
        used_names = _remember_name(used_names, out_name)
        kept.append((out_name, syn_id, version, groups))

    if not kept:
        raise ValueError(
            f"Dataset {spec.dataset_name}: no file in folder {spec.folder_id} "
            "matched the pattern."
        )
    return kept, used_names


def _build_entries(
    spec: _FolderSpec,
    kept: list[tuple[str, str, int, dict[str, str]]],
) -> list[dict[str, Any]]:
    """Build one expanded dataset entry per kept file.

    Args:
        spec: Validated folder specification for the dataset.
        kept: Tuples of (out_name, syn_id, version, groups) for matched files.

    Returns:
        List of expanded dataset dictionaries.
    """
    entries: list[dict[str, Any]] = []
    for out_name, syn_id, version, groups in kept:
        body = copy.deepcopy(spec.dataset_obj)
        del body["folders"]
        body_files = list(body.get("files") or [])
        file_entry: dict[str, Any] = {
            "name": spec.folder_name,
            "format": spec.folder_format,
            "id": f"{syn_id}.{version}",
        }
        if "auto_delete" in spec.folder:
            file_entry["auto_delete"] = spec.folder["auto_delete"]
        body_files.append(file_entry)
        body["files"] = body_files
        if groups:
            body["custom_transformations"] = {
                spec.transform_fn: {**spec.transform_params, **groups}
            }
        # Default gx_suite to the original dataset name so every expanded chunk
        # validates against the same suite as its parent dataset.
        if "gx_enabled" in body and "gx_suite" not in body:
            body["gx_suite"] = spec.dataset_name
        entries.append({out_name: body})
    return entries


def _parse_custom_transform(
    dataset_name: str,
    function_info: Any,
) -> tuple[str | None, dict[str, Any]]:
    """Parse custom_transformations into (function_name, params).

    Supports the three valid config forms:
    a) Not listed (None / empty): returns (None, {}).
    b) Transform name only (str): returns (name, {}).
    c) Name with arguments (single-key dict): returns (name, params_dict).

    Args:
        dataset_name: Name of the dataset, used in error messages.
        function_info: Value of custom_transformations from the dataset config.

    Returns:
        Tuple of (transform function name or None, parameter dictionary).

    Raises:
        ValueError: If function_info has an unexpected shape (e.g. a dict with
            more than one key, a list, or a non-string scalar).
    """
    if not function_info:
        return None, {}
    if isinstance(function_info, str):
        return function_info, {}
    if isinstance(function_info, dict) and len(function_info) == 1:
        name, params = next(iter(function_info.items()))
        return name, dict(params or {})
    raise ValueError(
        f"Dataset {dataset_name} custom_transformations must name a single "
        "transform function (a string or a single-key mapping)."
    )


def _stem_without_format_extensions(filename: str, file_format: str) -> str:
    """Strip the format suffix and an optional compression suffix from filename.

    Args:
        filename: File name from the Synapse folder.
        file_format: Declared file format without leading dot (e.g. tsv).

    Returns:
        File name with the matching format and optional compression suffix
        removed.
    """
    possible_suffixes = [
        f".{file_format}{comp}" for comp in extract.COMPRESSION_SUFFIXES
    ] + [f".{file_format}"]
    for suffix in possible_suffixes:
        if filename.endswith(suffix):
            return filename.removesuffix(suffix)
    return filename


def _check_dataset_name_is_safe(name: str) -> None:
    """Raise if name is empty or contains characters outside [A-Za-z0-9_.-].

    Args:
        name: Candidate expanded dataset name.

    Raises:
        ValueError: If name is empty or contains disallowed characters.
    """
    if not name:
        raise ValueError("Dataset name is unsafe (name is empty).")
    if _SAFE_NAME.fullmatch(name) is None:
        raise ValueError(
            f"Dataset name {name} is unsafe (only ASCII letters, digits, "
            "underscores, hyphens, and dots are allowed)."
        )


def _remember_name(used_names: set[str], name: str) -> set[str]:
    """Record a dataset name, failing if it was already used.

    Args:
        used_names: Set of dataset names already claimed.
        name: New dataset name to record.

    Returns:
        Updated set of used dataset names.

    Raises:
        ValueError: If name is already in used_names.
    """
    if name in used_names:
        raise ValueError(f"Two files produce the same dataset name {name}.")
    return used_names | {name}
