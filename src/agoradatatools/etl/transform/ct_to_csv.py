"""
Generically transforms "Comparison Tool" (CT) JSON datasets into their CSV export shape.

Column order and column inclusion are driven by the corresponding `ui_config`
object, as specified by the `ui_config_page` & `ui_config_dropdown` transform parameters. This
ensures that the csv files generated here align with the csv files that are dynamically generated
by the corresponding CT interface at runtime.

For link type columns, any `link_text` or `link_url` values defined in `ui_config` are merged
with the row-level values, with the row-level values taking precedence if both are populated.

By default, the resolved `link_url` value is exported. Columns with the `link_external` type are
exported as-is, while columns with the `link_internal` type are prepended with the value of the
`expansion_prefix` transform parameter to produce absolute, rather than relative, URLs.

List a link type column's name in the `link_text_fields` transform parameter to export the resolved
`link_text` instead of the `link_url` for that column.

To export non-link type columns that contain nested fields, you must specify at least one nested field
to export using the `explode_fields` transform parameter. The resulting csv will contain a row for each
specified nested field.

"""

from typing import Any, Dict, List, Optional

import pandas as pd

_LINK_TYPES = ("link_internal", "link_external")
_EXPLODE_TYPES = ("heat_map",)


def flatten_link_field(
    value: Any,
    ui_config_link_url: Optional[str],
    ui_config_link_text: Optional[str],
    ui_config_type: str,
    expansion_prefix: str,
    force_link_text: bool = False,
) -> Optional[str]:
    """Flattens a link field into one string for CSV export.

    Args:
        value: The row's raw value for this field, which may include `link_url`, `link_text`,
            both, or neither, including None, NaN, or any other non-dict type. Values specified
            in the row data take precedence over values specified in ui_config; each subfield's
             value is resolved independently.
        ui_config_link_url: This field's `link_url` if declared in ui_config, or None.
        ui_config_link_text: This field's `link_text` if declared in ui_config, or None.
        ui_config_type: This field's `type` in ui_config, `link_internal` or `link_external`.
            If `link_internal`, the resolved `link_url` is a relative fragment that gets
            `expansion_prefix` prepended; if `link_external`, it's already an absolute URL,
            exported as-is.
        expansion_prefix: Base URL for this dataset's application, used for expanding
            `link_internal` fields.
        force_link_text: Explicit per-column override: always return the resolved `link_text`
            instead of the default resolved `link_url`.

    Returns:
        Optional[str]: The flattened string value, or None if the export field is not
        specified after value resolution.
    """
    row = value if isinstance(value, dict) else {}
    link_url = (
        row.get("link_url") if row.get("link_url") is not None else ui_config_link_url
    )
    link_text = (
        row.get("link_text")
        if row.get("link_text") is not None
        else ui_config_link_text
    )

    if force_link_text:
        return link_text
    if link_url is None:
        return None
    if ui_config_type == "link_internal":
        return expansion_prefix + link_url
    return link_url


def _get_ui_config_columns(
    ui_config_df: pd.DataFrame,
    ui_config_page: str,
    ui_config_dropdown: Optional[str],
) -> List[Dict[str, Any]]:
    """Returns an ordered list of column definitions from the targeted ui_config, excluding any that
        are not configured for export.

    Args:
        ui_config_df: The application's ui_config.
        ui_config_page: The `page` value to match.
        ui_config_dropdown: The first `dropdowns` entry to match. Only the first
            element can change a dataset's fixed column set, so additional elements
            are ignored. None to match on page name alone for CTs with no dropdowns.

    Returns:
        List[Dict[str, Any]]: The matching page's `columns`, filtered to `is_exported` and in
        their declared order.

    Raises:
        ValueError: If no ui_config entry matches (page, ui_config_dropdown).
    """
    for entry in ui_config_df.to_dict(orient="records"):
        if entry.get("page") != ui_config_page:
            continue
        dropdowns = entry.get("dropdowns") or []
        if ui_config_dropdown is not None and (
            not dropdowns or dropdowns[0] != ui_config_dropdown
        ):
            continue
        return [col for col in entry.get("columns", []) if col.get("is_exported")]
    raise ValueError(
        f"No ui_config entry found for page={ui_config_page!r}, "
        f"dropdown={ui_config_dropdown!r}."
    )


def transform_ct_to_csv(
    datasets: Dict[str, pd.DataFrame],
    ui_config_page: str,
    ui_config_dropdown: Optional[str] = None,
    explode_fields: Optional[List[str]] = None,
    link_text_fields: Optional[List[str]] = None,
    expansion_prefix: str = "",
    explode_column_name: str = "heatmap",
) -> pd.DataFrame:
    """Reshapes a CT dataset's JSON output into its CSV export shape, driven by ui_config.

    Splits each source record's top-level keys into columns to explode (dict-valued, and not a
    `link_internal`/`link_external` column per ui_config) and fixed values (everything else,
    flattened through `flatten_link_field()` for any ui_config link column). Emits one row per
    column found -- `{explode_column_name: <column name>}` plus that column's own
    `explode_fields` plus all fixed values -- projected onto the ui_config-derived column order,
    with the exploded columns inserted at the position of the first `_EXPLODE_TYPES`-typed
    ui_config column. A record emits a single row if there are no columns to explode. Raises
    `ValueError` if ui_config declares a column to explode but `explode_fields` is empty.

    Args:
        datasets: Dictionary mapping dataset names to DataFrames. Must include:
            - ui_config
            - Exactly one other entry, the dataset's own JSON source
        ui_config_page: The `ui_config.page` value for the dataset's CT
        ui_config_dropdown: The first `dropdowns` value for the dataset's CT view.
            None for CT pages with no dropdowns.
        explode_fields: The value field names to pull out of each column being exploded (e.g.
            `["correlation", "adj_p_val"]` or `["log2_fc", "adj_p_val"]`). The declared fields
            are extracted from each exploded column's value dict. Empty for datasets with
            nothing to explode.
        link_text_fields (Optional[List[str]]): Fields that should export `link_text`
            rather than the usual ui_config/type-based resolution (see `flatten_link_field`).
        expansion_prefix (str): The base URL for this dataset's Explorer application,
            used to expand `link_internal` relative URLs to absolute URLs.
        explode_column_name (str): Output column name for the column that contains each
            exploded column's name (e.g. brain region, module name, or age time point). Defaults
            to "heatmap".

    Returns:
        pd.DataFrame: The reshaped CSV-ready DataFrame, in ui_config-derived column order.

    Raises:
        ValueError:
            - If `datasets` doesn't contain exactly `"ui_config"` and one other entry
            - If no ui_config entry matches (`ui_config_page`, `ui_config_dropdown`)
            - If the matched ui_config has a column to explode but `explode_fields` is empty
            - If a `link_text_fields` entry isn't a `link_internal`/`link_external` column on the matched ui_config
    """
    explode_fields = list(explode_fields or [])
    link_text_fields = set(link_text_fields or [])

    if "ui_config" not in datasets or len(datasets) != 2:
        raise ValueError(
            'transform_ct_to_csv requires exactly two datasets: "ui_config" and the dataset\'s '
            f"own JSON source. Found: {sorted(datasets.keys())}."
        )

    ui_config_df = datasets["ui_config"]
    source_key = next(key for key in datasets if key != "ui_config")
    source_df = datasets[source_key]

    columns = _get_ui_config_columns(ui_config_df, ui_config_page, ui_config_dropdown)
    link_columns = {
        col["data_key"]: col for col in columns if col.get("type") in _LINK_TYPES
    }

    unknown_link_text_fields = link_text_fields - link_columns.keys()
    if unknown_link_text_fields:
        raise ValueError(
            f"link_text_fields {sorted(unknown_link_text_fields)} are not link_internal/"
            f"link_external columns on the matched ui_config page (page={ui_config_page!r}, "
            f"dropdown={ui_config_dropdown!r}). Available link columns: {sorted(link_columns)}."
        )

    if any(col.get("type") in _EXPLODE_TYPES for col in columns) and not explode_fields:
        raise ValueError(
            f"ui_config page={ui_config_page!r}, dropdown={ui_config_dropdown!r} has a column "
            f"to explode (type in {_EXPLODE_TYPES}), but no explode_fields were configured."
        )

    output_columns: List[str] = []
    exploded_columns_inserted = False
    for col in columns:
        if col.get("type") in _EXPLODE_TYPES:
            if not exploded_columns_inserted:
                output_columns.append(explode_column_name)
                output_columns.extend(explode_fields)
                exploded_columns_inserted = True
        else:
            output_columns.append(col["data_key"])

    output_rows: List[Dict[str, Any]] = []
    for record in source_df.to_dict(orient="records"):
        fixed_values: Dict[str, Any] = {}
        columns_to_explode: List[tuple] = []
        for key, value in record.items():
            if key in link_columns:
                continue
            elif isinstance(value, dict):
                columns_to_explode.append((key, value))
            else:
                fixed_values[key] = value

        # Processed from `link_columns` rather than `record.items()` so that a link field ui_config
        # declares a constant for still resolves even when the row omits that key entirely.
        for key, link_col in link_columns.items():
            fixed_values[key] = flatten_link_field(
                value=record.get(key),
                ui_config_link_url=link_col.get("link_url"),
                ui_config_link_text=link_col.get("link_text"),
                ui_config_type=link_col["type"],
                expansion_prefix=expansion_prefix,
                force_link_text=key in link_text_fields,
            )

        if columns_to_explode:
            for column_name, column_value in columns_to_explode:
                row = dict(fixed_values)
                row[explode_column_name] = column_name
                for field in explode_fields:
                    row[field] = column_value.get(field)
                output_rows.append(row)
        else:
            output_rows.append(fixed_values)

    return pd.DataFrame(output_rows, columns=output_columns)
