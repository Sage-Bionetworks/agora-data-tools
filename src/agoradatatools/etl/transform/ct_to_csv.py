"""
Generically transforms "Comparison Tool" (CT) JSON datasets into their CSV export shape.

Transform parameters:
- ui_config_page (required)
  The `page` value of the corresponding `ui_config` object(s)
- ui_config_dropdown (required if ui_config.dropdowns[0] is populated with >1 value for the specified ui_config_page)
  The `dropdowns[0]` value of the corresponding `ui_config` object(s)
- link_internal_base_url (required if link_internal columns export a link_url)
  The base URL to prepend to internal URL fragments
- export_link_text_fields (optional)
  A list of standardized link column names to export with link_text instead of link_url values
- explode_column_name (optional)
  The column name to use for the explode column; defaults to the column's type
- explode_fields (required if nested Dicts are configured for export)
  A list of the nested Dict fields to explode on export

Column order and column inclusion are driven by the corresponding `ui_config`
object(s), as specified by the `ui_config_page` & `ui_config_dropdown` transform parameters. This
ensures that the csv files generated here align with the csv files that are dynamically generated
by the corresponding CT interface at runtime.

For link type columns, any `link_text` or `link_url` values defined in `ui_config` are merged
with any row-level values. The row-level values take precedence if both are populated.

By default, the resolved `link_url` value is exported. Columns with the `link_external` type are
exported as-is, while columns with the `link_internal` type are prepended with the value of the
`link_internal_base_url` transform parameter to produce absolute, rather than relative, URLs.

To export the resolved `link_text` instead of the resolved `link_url` for any link column, list that column's
name in the `export_link_text_fields` transform parameter.

To export non-link columns that contain nested fields, that column's type must be specified in _EXPLODE_TYPES,
and you must specify at least one nested field to export using the `explode_fields` transform parameter.
The resulting csv will contain a row for each exploded column in a record, as well as an additional column
that's populated with the exploded column's `data_key` across all exploded rows. That additional column's
name defaults to the column's type, but can be explicitly set using the `explode_column_name` transform parameter.

Any other exported column (one not typed in `_EXPLODE_TYPES` or a link type) is expected to hold a
scalar value. A dict value found there raises a `ValueError`, since that signals a mismatch across ui_config
and the data (e.g. a column typed "text" that actually holds nested data) rather than being silently
written into the csv as the dict's string representation.

Required Inputs:
    - ui_config: The corresponding application's ui_config dataset
    - <dataset>: Exactly one CT dataset
"""

from typing import Any, Dict, List, Optional

import pandas as pd

from agoradatatools.etl.utils import (
    check_required_datasets_and_columns,
    standardize_column_name,
)

# All ct_to_csv datasets require these ui_config columns; the columns in the
# input CT JSON datasets vary so we don't attempt input data validation.
REQUIRED_INPUT = {
    "ui_config": ["page", "dropdowns", "columns"],
}

_LINK_TYPES = ("link_internal", "link_external")
_EXPLODE_TYPES = ("heat_map",)


def _split_datasets(
    datasets: dict[str, pd.DataFrame],
    required_input: dict[str, list[str]],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Splits the transform's inputs into ui_config and the source dataset.

    Args:
        datasets: Dictionary mapping dataset names to DataFrames. Must hold exactly "ui_config"
            and one other entry, the dataset's own JSON source.
        required_input: Required datasets and columns, checked with
            check_required_datasets_and_columns.

    Returns:
        tuple[pd.DataFrame, pd.DataFrame]: The ui_config DataFrame and the source DataFrame.

    Raises:
        ValueError: If datasets doesn't hold exactly "ui_config" and one other entry.
        ValueError: If a required dataset or column is missing.
    """
    if "ui_config" not in datasets or len(datasets) != 2:
        raise ValueError(
            'transform_ct_to_csv requires exactly two datasets: "ui_config" and the dataset\'s '
            f"own JSON source. Found: {sorted(datasets.keys())}."
        )
    check_required_datasets_and_columns(datasets, required_input)

    source_key = next(key for key in datasets if key != "ui_config")
    return datasets["ui_config"], datasets[source_key]


def _matching_ui_config_entries(
    ui_config_df: pd.DataFrame,
    ui_config_page: str,
    ui_config_dropdown: Optional[str],
) -> List[Dict[str, Any]]:
    """Returns every ui_config page entry matching (ui_config_page, ui_config_dropdown).

    A page with dynamic (e.g. `heat_map`) columns is typically declared as several entries (e.g. one
    per cluster/tissue), each covering a different subset of dynamic column names -- so a single
    entry's `columns` doesn't necessarily cover every key that can appear in the source data.

    Args:
        ui_config_df: The application's ui_config.
        ui_config_page: The `page` value to match.
        ui_config_dropdown: The first `dropdowns` entry to match. Only the first
            element can change a dataset's fixed column set, so additional elements
            are ignored. None to match on page name alone for CTs with no dropdowns,
            or only a single dropdowns[0] value.

    Returns:
        List[Dict[str, Any]]: Every matching entry, in their original order.

    Raises:
        ValueError: If no ui_config entry matches (page, ui_config_dropdown).
        ValueError: If `ui_config_dropdown` is None but the page has entries with more than one
            distinct `dropdowns[0]` value -- omitting it would silently merge unrelated views
            (e.g. RNA vs. protein differential expression) instead of failing loudly.
    """
    matches = []
    for entry in ui_config_df.to_dict(orient="records"):
        if entry.get("page") != ui_config_page:
            continue
        dropdowns = entry.get("dropdowns") or []
        if ui_config_dropdown is not None and (
            not dropdowns or dropdowns[0] != ui_config_dropdown
        ):
            continue
        matches.append(entry)
    if not matches:
        raise ValueError(
            f"No ui_config entry found for page={ui_config_page!r}, "
            f"dropdown={ui_config_dropdown!r}."
        )
    if ui_config_dropdown is None:
        distinct_first_dropdowns = {
            entry["dropdowns"][0] for entry in matches if entry.get("dropdowns")
        }
        if len(distinct_first_dropdowns) > 1:
            raise ValueError(
                f"ui_config page={ui_config_page!r} has entries with different dropdowns "
                f"({sorted(distinct_first_dropdowns)}), so ui_config_dropdown must be "
                "specified to select one of them."
            )
    return matches


def _get_exported_columns(
    ui_config_entries: List[Dict[str, Any]],
) -> Dict[str, Dict[str, Any]]:
    """Returns every exported column declared across all matching ui_config entries.

    This is the single source of truth for "is this column exported, and what type is it" during
    row processing: a key not in this mapping is simply not exported (whether because ui_config
    marks it `is_exported: False`, or because it's not declared in ui_config at all), and should be
    skipped. Spans every matching entry (not just the first) because a page with dynamic
    (`heat_map`) columns is typically declared as several entries (e.g. one per cluster/tissue),
    each covering a different subset of dynamic column names -- so a single entry's `columns`
    doesn't necessarily cover every key that can appear in the source data.

    The mapping is keyed by `standardize_column_name(data_key)` rather than the raw `data_key`,
    since the source DataFrame's columns have already been through
    `agoradatatools.etl.utils.standardize_column_names()` (in `process_dataset()`) by the time
    they reach this transform, while ui_config's `data_key` values can be authored as display
    labels (e.g. `"IFG"`, `"4 months"`) and never go through that same normalization. Each stored
    column definition still has its original, un-normalized `data_key`, so callers that need the
    original display label for output (rather than for matching) can read it from there.

    Args:
        ui_config_entries: Matching ui_config page entries, as returned by
            `_matching_ui_config_entries`.

    Returns:
        Dict[str, Dict[str, Any]]: Maps each exported column's standardized `data_key` to its
        column definition (which still holds the original `data_key`). If a key is declared
        differently across entries, the first declaration encountered wins.
    """
    exported_columns: Dict[str, Dict[str, Any]] = {}
    for entry in ui_config_entries:
        for col in entry.get("columns", []):
            if col.get("is_exported"):
                exported_columns.setdefault(
                    standardize_column_name(col["data_key"]), col
                )
    return exported_columns


def _check_link_params(
    link_columns: dict[str, dict[str, Any]],
    export_link_text_fields: set[str],
    link_internal_base_url: str,
    ui_config_page: str,
    ui_config_dropdown: str | None,
) -> None:
    """Checks that the link transform parameters fit the matched ui_config link columns.

    Args:
        link_columns: The exported link_internal/link_external columns, keyed by standardized
            data_key.
        export_link_text_fields: Standardized names of the link columns to export as link_text.
        link_internal_base_url: The base URL prepended to link_internal URLs.
        ui_config_page: The matched ui_config.page value, used in error messages.
        ui_config_dropdown: The matched dropdowns[0] value, used in error messages.

    Raises:
        ValueError: If a export_link_text_fields entry isn't a link column on the matched ui_config.
        ValueError: If a link_internal column is exported as a URL (it isn't in
            export_link_text_fields) but link_internal_base_url is empty.
    """
    where = f"page={ui_config_page!r}, dropdown={ui_config_dropdown!r}"

    unknown_export_link_text_fields = export_link_text_fields - link_columns.keys()
    if unknown_export_link_text_fields:
        raise ValueError(
            f"export_link_text_fields entries {sorted(unknown_export_link_text_fields)} are not link_internal or "
            f"link_external columns on the matched ui_config page ({where}). "
            f"Available link columns: {sorted(link_columns)}."
        )

    # A link_internal column in export_link_text_fields exports its link_text, so its link_url is never
    # expanded and it doesn't need link_internal_base_url.
    urls_to_expand = sorted(
        key
        for key, col in link_columns.items()
        if col["type"] == "link_internal" and key not in export_link_text_fields
    )
    if urls_to_expand and not link_internal_base_url:
        raise ValueError(
            f"ui_config {where} exports link_internal column(s) {urls_to_expand} as URLs, but no "
            "link_internal_base_url was configured. A link_internal column's relative link_url can't "
            "be expanded into an absolute URL without one."
        )


def _check_explode_params(
    exported_columns: dict[str, dict[str, Any]],
    explode_fields: list[str],
    explode_column_name: str | None,
    ui_config_page: str,
    ui_config_dropdown: str | None,
) -> str | None:
    """Checks the explode parameters against ui_config, and returns the explode column name.

    Args:
        exported_columns: Every exported column, keyed by standardized data_key.
        explode_fields: The fields to take from each exploded cell's value dict.
        explode_column_name: The configured name of the column holding each exploded cell's
            label, or None to use the default.
        ui_config_page: The matched ui_config.page value, used in error messages.
        ui_config_dropdown: The matched dropdowns[0] value, used in error messages.

    Returns:
        str | None: explode_column_name if it was set; otherwise the explode type of the
        exported columns (e.g. "heat_map"), or None if no exported column is exploded.

    Raises:
        ValueError: If an exported column is exploded but explode_fields is empty.
    """
    explode_types = {
        col["type"]
        for col in exported_columns.values()
        if col["type"] in _EXPLODE_TYPES
    }
    if explode_types and not explode_fields:
        raise ValueError(
            f"ui_config page={ui_config_page!r}, dropdown={ui_config_dropdown!r} has a column "
            f"to explode (type in {_EXPLODE_TYPES}), but no explode_fields were configured."
        )
    if explode_column_name is None and explode_types:
        return next(iter(explode_types))
    return explode_column_name


def _output_columns(
    ui_config_entries: list[dict[str, Any]],
    exported_columns: dict[str, dict[str, Any]],
    explode_column_name: str | None,
    explode_fields: list[str],
) -> list[str]:
    """Works out the CSV columns from ui_config.

    The columns follow the exported columns of one matching ui_config entry, in ui_config order.
    Plain and link columns keep their standardized names. All exploded (e.g. heat_map) columns
    are replaced by one block, explode_column_name followed by explode_fields, at the position
    of the first exploded column. For example, with explode_fields ["correlation", "adj_p_val"]:

        ["name", "IFG", "PHG", "sex"] -> ["name", "heatmap", "correlation", "adj_p_val", "sex"]

    Args:
        ui_config_entries: Matching ui_config page entries, as returned by
            _matching_ui_config_entries.
        exported_columns: Every exported column, keyed by standardized data_key, as returned
            by _get_exported_columns.
        explode_column_name: Name of the column holding each exploded cell's label.
        explode_fields: The fields to take from each exploded cell's value dict.

    Returns:
        list[str]: The CSV column names, in order.
    """
    # Fixed-column ordering is stable across all matching ui_config entries (by design to ensure
    # consistent UX). Any entry with an exported dynamic column is used to build column order
    # rather than assuming ui_config_entries[0] has one -- this is a defensive generalization, not
    # a response to an observed real ui_config shape: if the group's entries are dynamic, every
    # entry is expected to declare at least one dynamic column, just not necessarily the same
    # ones. But if that ever didn't hold, picking an entry with none would silently omit the
    # dynamic block from the output even though its values are still computed per-record.
    column_order_entry = next(
        (
            entry
            for entry in ui_config_entries
            if any(
                col.get("is_exported") and col.get("type") in _EXPLODE_TYPES
                for col in entry.get("columns", [])
            )
        ),
        ui_config_entries[0],
    )
    column_order = [
        col for col in column_order_entry.get("columns", []) if col.get("is_exported")
    ]

    output_columns: list[str] = []
    exploded_columns_inserted = False
    for col in column_order:
        key = standardize_column_name(col["data_key"])
        # Resolved via `exported_columns` (not `col["type"]` directly) so a conflicting
        # declaration is classified consistently with how _split_record treats the same
        # key -- `column_order_entry` may differ from whichever entry's declaration won.
        if exported_columns[key]["type"] in _EXPLODE_TYPES:
            if not exploded_columns_inserted:
                output_columns.append(explode_column_name)
                output_columns.extend(explode_fields)
                exploded_columns_inserted = True
        else:
            output_columns.append(key)
    return output_columns


def _split_record(
    record: dict[str, Any],
    exported_columns: dict[str, dict[str, Any]],
) -> tuple[dict[str, Any], list[tuple[str, dict[str, Any]]]]:
    """Sorts one source record's values into plain values and exploded cells.

    Keys that aren't exported are skipped, and link columns are skipped too, since the caller
    flattens them with flatten_link_field. A plain column's value is copied as-is. An exploded
    (e.g. heat_map) column's value is kept as a cell, if it's a dict; NaN/None means the
    record has no measurement for that column, so it's skipped.

    Args:
        record: One source record, keyed by standardized column name.
        exported_columns: Every exported column, keyed by standardized data_key, as returned
            by _get_exported_columns.

    Returns:
        tuple: The record's plain values, keyed by standardized column name, and its exploded
        cells as (original ui_config data_key, value dict) pairs.

    Raises:
        ValueError: If a plain column (neither a link nor an exploded type) holds a dict.
    """
    fixed_values: dict[str, Any] = {}
    columns_to_explode: list[tuple[str, dict[str, Any]]] = []
    for key, value in record.items():
        col = exported_columns.get(key)
        if col is None:
            # Do not export a column if `is_exported: False`, or if not declared in ui_config at all
            continue
        elif col["type"] in _LINK_TYPES:
            continue  # handled by flatten_link_field in the caller
        elif col["type"] in _EXPLODE_TYPES:
            # A record doesn't necessarily have every possible dynamic column populated
            # (e.g. a model with no measurement for this particular brain region/age) --
            # such records hold NaN/None rather than a dict, and contribute no row for
            # this column at all, the same as if the key were absent entirely.
            if isinstance(value, dict):
                # Use the original, un-standardized data_key (e.g. "IFG", "4 months") for
                # the exported heatmap value, matching the CT application's own CSV export --
                # not `key`, which is the real (already-standardized) record key used only
                # for the ui_config lookup above.
                columns_to_explode.append((col["data_key"], value))
        elif isinstance(value, dict):
            # A link or _EXPLODE_TYPES column would have been handled above, so any other
            # exported column should never hold a dict value.
            raise ValueError(
                f"Column {key!r} (ui_config type {col['type']!r}) has a dict value "
                f"{value!r}, but only columns typed {_EXPLODE_TYPES} are expected to hold "
                "dict values. Check whether this column's ui_config type is correct."
            )
        else:
            fixed_values[key] = value
    return fixed_values, columns_to_explode


def flatten_link_field(
    value: Any,
    link_col: dict[str, Any],
    link_internal_base_url: str = "",
    force_link_text: bool = False,
) -> str | None:
    """Flattens a link field into one string for CSV export.

    What gets exported for a link column:

        Is the column in export_link_text_fields (force_link_text)?
        ├─ yes → link_text                              e.g. "See details"
        └─ no  → link_url (None if there isn't one)
                 ├─ link_internal → link_internal_base_url + link_url
                 │                  e.g. "https://modeladexplorer.org/" + "models/model-a"
                 └─ link_external → link_url as-is
                                    e.g. "https://www.jax.org/strain/000001"

    Args:
        value: The row's raw value for this field, which may include link_url, link_text,
            both, or neither, including None, NaN, or any other non-dict type. Values specified
            in the row data take precedence over values specified in ui_config; each subfield's
            value is resolved independently.
        link_col: This field's column definition in ui_config. Its type must be link_internal
            or link_external, and it may declare a default link_url and link_text, used when
            the row doesn't have one. If the type is link_internal, the resolved link_url is a
            relative fragment that gets link_internal_base_url prepended; if link_external, it's
            already an absolute URL, exported as-is.
        link_internal_base_url: Base URL for this dataset's application, used for expanding
            link_internal fields. Ignored for link_external fields, so it's safe to omit
            (defaults to "") for datasets with no link_internal columns.
        force_link_text: Explicit per-column override: always return the resolved link_text
            instead of the default resolved link_url.

    Returns:
        str | None: The flattened string value, or None if the export field is not
        specified after value resolution.
    """
    row = value if isinstance(value, dict) else {}
    link_url = (
        row.get("link_url")
        if row.get("link_url") is not None
        else link_col.get("link_url")
    )
    link_text = (
        row.get("link_text")
        if row.get("link_text") is not None
        else link_col.get("link_text")
    )

    if force_link_text:
        return link_text
    if link_url is None:
        return None
    if link_col["type"] == "link_internal":
        return link_internal_base_url + link_url
    return link_url


def _explode_rows(
    fixed_values: dict[str, Any],
    columns_to_explode: list[tuple[str, dict[str, Any]]],
    explode_column_name: str | None,
    explode_fields: list[str],
) -> list[dict[str, Any]]:
    """Builds the CSV rows for one source record.

    Each exploded cell becomes its own row: a copy of fixed_values, plus the cell's label under
    explode_column_name and each of explode_fields taken from the cell's value dict. A record
    with no exploded cells becomes a single row of fixed_values.

    Args:
        fixed_values: The record's plain and link values, keyed by standardized column name.
        columns_to_explode: The record's exploded cells, as (label, value dict) pairs.
        explode_column_name: Name of the column holding each exploded cell's label.
        explode_fields: The fields to take from each exploded cell's value dict.

    Returns:
        list[dict[str, Any]]: The record's CSV rows.
    """
    if not columns_to_explode:
        return [fixed_values]

    rows = []
    for column_name, column_value in columns_to_explode:
        row = dict(fixed_values)
        row[explode_column_name] = column_name
        for field in explode_fields:
            row[field] = column_value.get(field)
        rows.append(row)
    return rows


def transform_ct_to_csv(
    datasets: Dict[str, pd.DataFrame],
    ui_config_page: str,
    ui_config_dropdown: Optional[str] = None,
    explode_fields: Optional[List[str]] = None,
    export_link_text_fields: Optional[List[str]] = None,
    link_internal_base_url: str = "",
    explode_column_name: Optional[str] = None,
    required_input: Dict[str, List[str]] = REQUIRED_INPUT,
) -> pd.DataFrame:
    """Reshapes a CT dataset's JSON output into its CSV export shape, driven by ui_config.

    This function transforms a single source dataset's JSON output into the flat, "Comparison
    Tool" CSV shape the CT interface generates at runtime, using ui_config to determine which
    columns to export, in what order, and how to treat link and dynamic (`heat_map`) columns.

    The transform runs in five stages. Stages 1-4 use only ui_config and the transform
    parameters; stage 5 is the only one that reads the source records.

    1. Split the inputs (_split_datasets): check that datasets holds exactly "ui_config" and
       one other entry, the dataset's own JSON source.
    2. Find what ui_config exports (_matching_ui_config_entries, _get_exported_columns): every
       ui_config entry matching ui_config_page and ui_config_dropdown (a page with heat_map
       columns may have several entries, one per cluster/tissue), every exported column across
       those entries, and which of them are links (link_internal/link_external).
    3. Check the parameters against ui_config (_check_link_params, _check_explode_params), so a
       config mistake fails before any record is processed:
       - every export_link_text_fields entry is a link column
       - link_internal_base_url is set if a link_internal column is exported as a URL
       - explode_fields is set if a heat_map column is exported
       This stage also sets the default explode_column_name.
    4. Work out the CSV columns (_output_columns): the exported columns of one matching entry,
       in ui_config order, with all heat_map columns replaced by one block (explode_column_name
       plus explode_fields) at the position of the first one.
    5. Turn each source record into CSV rows:
       - _split_record sorts the record into plain values and heat_map cells, skipping columns
         that aren't exported
       - flatten_link_field turns each link column into one string
       - _explode_rows emits one row per heat_map cell, or one row if the record has none
       The rows are returned as a DataFrame with the stage 4 columns.

    Args:
        datasets: Dictionary mapping dataset names to DataFrames. Must include:
            - ui_config
            - Exactly one other entry, the dataset's own JSON source
        ui_config_page: The `ui_config.page` value for the dataset's CT
        ui_config_dropdown: The first `dropdowns` value for the dataset's CT view.
            None for CT pages with no dropdowns or only a single dropdowns[0] value.
        explode_fields: The value field names to pull out of each column being exploded (e.g.
            `["correlation", "adj_p_val"]` or `["log2_fc", "adj_p_val"]`). The declared fields
            are extracted from each exploded column's value dict. Empty for datasets with
            nothing to explode.
        export_link_text_fields: Standardized column names for link columns that should export `link_text`
            rather than the default `link_url`.
        link_internal_base_url: The base URL for this dataset's Explorer application,
            used to expand `link_internal` relative URLs to absolute URLs. Empty string if no link_internal
            column's link_url is exported.
        explode_column_name: Output column name for the column that contains each
            exploded column's name (e.g. brain region, module name, or age time point). Defaults
            to the exploded column's ui_config `type` (e.g. "heat_map").
        required_input: Required datasets and columns (overridable in tests).

    Returns:
        pd.DataFrame: The reshaped CSV-ready DataFrame, in ui_config-derived column order.

    Raises:
        ValueError: If `datasets` doesn't contain exactly `"ui_config"` and one other entry
        ValueError: If `ui_config` is missing its `page`, `dropdowns`, or `columns` column
        ValueError: If no ui_config entry matches (`ui_config_page`, `ui_config_dropdown`)
        ValueError: If `ui_config_dropdown` is None but the page has entries with different dropdowns
        ValueError: If a `export_link_text_fields` entry isn't a `link_internal`/`link_external` column on the matched ui_config
        ValueError: If the matched ui_config has a `link_internal` column that exports `link_url` but no `link_internal_base_url` was configured
        ValueError: If the matched ui_config has a column to explode but `explode_fields` is empty
        ValueError: If a record has a dict value for an exported column with a type that's neither a link nor in `_EXPLODE_TYPES`
    """
    explode_fields = list(explode_fields or [])
    export_link_text_fields = set(export_link_text_fields or [])

    # Stage 1: split the inputs into ui_config and the source dataset
    ui_config_df, source_df = _split_datasets(datasets, required_input)

    # Stage 2: find which columns ui_config exports, and which of them are links
    ui_config_entries = _matching_ui_config_entries(
        ui_config_df, ui_config_page, ui_config_dropdown
    )
    exported_columns = _get_exported_columns(ui_config_entries)
    link_columns = {
        key: col for key, col in exported_columns.items() if col["type"] in _LINK_TYPES
    }

    # Stage 3: check the parameters against ui_config. This ensures that export_link_text_fields,
    # link_internal_base_url and explode_fields fit the columns ui_config exports, so a config mistake
    # fails here, before any record is processed.
    _check_link_params(
        link_columns,
        export_link_text_fields,
        link_internal_base_url,
        ui_config_page,
        ui_config_dropdown,
    )
    explode_column_name = _check_explode_params(
        exported_columns,
        explode_fields,
        explode_column_name,
        ui_config_page,
        ui_config_dropdown,
    )

    # Stage 4: work out the CSV columns, in ui_config order, with heat map columns collapsed
    # into one block
    output_columns = _output_columns(
        ui_config_entries, exported_columns, explode_column_name, explode_fields
    )

    # Stage 5: turn each source record into one or more CSV rows
    output_rows: list[dict[str, Any]] = []
    for record in source_df.to_dict(orient="records"):
        fixed_values, columns_to_explode = _split_record(record, exported_columns)

        # Processed from `link_columns` rather than `record.items()`, ensuring that column-level constants
        # defined in ui_config resolve even when the row omits that key entirely.
        for key, link_col in link_columns.items():
            fixed_values[key] = flatten_link_field(
                value=record.get(key),
                link_col=link_col,
                link_internal_base_url=link_internal_base_url,
                force_link_text=key in export_link_text_fields,
            )

        output_rows.extend(
            _explode_rows(
                fixed_values, columns_to_explode, explode_column_name, explode_fields
            )
        )

    return pd.DataFrame(output_rows, columns=output_columns)
