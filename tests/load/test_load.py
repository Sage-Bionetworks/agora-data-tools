import json
import os
from unittest import mock
from unittest.mock import ANY, patch

import pandas as pd
import pytest
from synapseclient.models import Activity, UsedEntity

from agoradatatools.etl import load, utils


def test_create_temp_location_success():
    load.create_temp_location(staging_path="./test_staging_dir")
    assert os.path.exists("./test_staging_dir")
    os.rmdir("./test_staging_dir")


def test_create_temp_location_with_subfolder_success():
    load.create_temp_location(
        staging_path="./test_staging_dir_with_subfolder/subfolder"
    )
    assert os.path.exists("./test_staging_dir_with_subfolder/subfolder")
    os.rmdir("./test_staging_dir_with_subfolder/subfolder")
    os.rmdir("./test_staging_dir_with_subfolder")


def test_remove_non_values():
    example_dict = {
        "a": {"b": "c"},  # is dictionary
        "d": {"e": "f", "g": None},  # is dictinoary with nested none
        "h": ["i", "j", "k"],  # is list
        "l": ["m", "n", {"o": None}],  # is list with nested dict
        "q": None,  # is none
        "r": "s",  # is anything else
    }
    cleaned_dict = load.remove_non_values(example_dict)
    assert isinstance(cleaned_dict, dict)
    assert cleaned_dict["a"] == example_dict["a"]
    assert cleaned_dict["d"] == {"e": "f"}
    assert cleaned_dict["h"] == example_dict["h"]
    assert cleaned_dict["l"] == ["m", "n"]
    assert "q" not in cleaned_dict.keys()
    assert cleaned_dict["r"] == example_dict["r"]


class TestLoad:
    @pytest.fixture(scope="function", autouse=True)
    def setup_method(self, syn):
        self.patch_syn_login = patch.object(
            utils, "_login_to_synapse", return_value=syn
        ).start()
        self.mock_stored_file = mock.MagicMock(id="syn1111114", version_number=1)
        self.mock_file_instance = mock.MagicMock()
        self.mock_file_instance.store.return_value = self.mock_stored_file
        self.patch_file_class = patch.object(
            load, "File", return_value=self.mock_file_instance
        ).start()

    def teardown_method(self):
        mock.patch.stopall()

    def test_load(self, syn):
        test_tuple = load.load(
            file_path="fake/path/to/fake/file",
            provenance=["syn1111111", "syn1111112"],
            destination="syn1111113",
            syn=syn,
        )
        self.patch_syn_login.assert_not_called()
        # File must be constructed with `path=`, not positionally (that binds to `id`
        # on the new models.File, which raises "Cannot store file" at store time)
        # Activity.used must be UsedEntity objects, not bare strings: Activity silently
        # drops any entry in `used` that isn't a UsedEntity/UsedURL when it builds the
        # Synapse request, so passing strings directly produces an empty provenance trail.
        self.patch_file_class.assert_called_once_with(
            path="fake/path/to/fake/file",
            activity=Activity(
                used=[
                    UsedEntity(target_id="syn1111111", target_version_number=None),
                    UsedEntity(target_id="syn1111112", target_version_number=None),
                ]
            ),
            force_version=False,
        )
        # store() must receive the caller's syn session explicitly, not rely on
        # whatever Synapse instance happens to be cached globally
        store_call_kwargs = self.mock_file_instance.store.call_args.kwargs
        assert store_call_kwargs["parent"].id == "syn1111113"
        assert store_call_kwargs["synapse_client"] is syn
        assert test_tuple == ("syn1111114", 1)

    def test_load_parses_version_suffix_into_used_entity(self, syn):
        """A provenance id like "syn123.4" must split into target_id="syn123" and
        target_version_number=4, not be passed through as a single opaque string."""
        load.load(
            file_path="fake/path/to/fake/file",
            provenance=["syn1111111.4", "syn1111112"],
            destination="syn1111113",
            syn=syn,
        )
        self.patch_file_class.assert_called_once_with(
            path="fake/path/to/fake/file",
            activity=Activity(
                used=[
                    UsedEntity(target_id="syn1111111", target_version_number=4),
                    UsedEntity(target_id="syn1111112", target_version_number=None),
                ]
            ),
            force_version=False,
        )


class TestDFToJSON:
    def setup_method(self):
        self.patch_normalize_null_values = patch.object(
            # Function belongs to utils but is imported into "load", so we must patch load
            load,
            "normalize_null_values",
            return_value=pd.DataFrame(),
        ).start()
        self.patch_to_dict = patch.object(
            pd.DataFrame, "to_dict", return_value=dict()
        ).start()
        self.patch_json_dump = patch.object(json, "dump", return_value=None).start()
        self.patch_NumpyEncoder = patch.object(load, "NumpyEncoder").start()

    def teardown_method(self):
        mock.patch.stopall()

    def test_df_to_json_success(self):
        json_name = load.df_to_json(
            data_as_df=pd.DataFrame(), staging_path="./staging", filename="test.json"
        )
        self.patch_normalize_null_values.assert_called_once()
        self.patch_to_dict.assert_called_once_with(orient="records")
        self.patch_json_dump.assert_called_once_with(
            self.patch_to_dict.return_value,
            ANY,  # without mocking open() I was unable to get anything equating to `temp_json` to go here, it was failing even when the 'Expected call' and the 'Actual call' appeared to match perfectly
            cls=self.patch_NumpyEncoder,
            indent=2,
        )
        assert json_name == "./staging/test.json"


class TestDFToCSV:
    def setup_method(self):
        # patch.object(...).start() returns the mock, not the patcher -- keep the patcher itself
        # too, since only the patcher's own .stop() actually undoes the patch (calling .stop() on
        # the mock is a silent no-op, as MagicMock accepts any attribute access).
        self._to_csv_patcher = patch.object(pd.DataFrame, "to_csv", return_value=dict())
        self.patch_to_csv = self._to_csv_patcher.start()

    def teardown_method(self):
        self._to_csv_patcher.stop()

    def test_df_to_csv_success(self):
        csv_name = load.df_to_csv(
            df=pd.DataFrame(), staging_path="./staging", filename="test.json"
        )
        self.patch_to_csv.assert_called_once_with(
            path_or_buf=ANY,  # without mocking open() I was unable to get anything equating to `temp_json` to go here
            index=False,
        )
        assert csv_name == "./staging/test.json"

    def test_df_to_csv_joins_list_valued_cells(self, tmp_path):
        self._to_csv_patcher.stop()  # undo the mocked to_csv from setup_method for this test
        df = pd.DataFrame(
            {
                "hgnc_symbol": ["APOE"],
                "nominating_teams": [["ASU", "Duke", "Emory-Sage-SGC"]],
                "total_nominations": [5],
            }
        )
        csv_path = load.df_to_csv(
            df=df, staging_path=str(tmp_path), filename="test.csv"
        )
        written_csv = pd.read_csv(csv_path)
        assert written_csv.loc[0, "nominating_teams"] == "ASU,Duke,Emory-Sage-SGC"

    def test_df_to_csv_preserves_nullable_int_dtype(self, tmp_path):
        """Regression guard: an earlier implementation processed the whole DataFrame with
        df.map() to join list-valued cells, which silently coerces nullable extension dtypes
        like "Int64" back to float64 (reintroducing a trailing ".0" on export) -- even on a
        DataFrame with no list-valued columns at all, since df.map() re-infers dtypes for
        every column it touches, unconditionally. Checking the raw text (not a value parsed
        back via pd.read_csv) matters here: read_csv would infer "2009.0" back to the float
        2009.0, which compares equal to 2009 and would mask the regression."""
        self._to_csv_patcher.stop()  # undo the mocked to_csv from setup_method for this test
        df = pd.DataFrame(
            {
                "common_name": ["Agomelatine", "Amibegron"],
                "year_of_first_approval": pd.array([2009, pd.NA], dtype="Int64"),
            }
        )
        csv_path = load.df_to_csv(
            df=df, staging_path=str(tmp_path), filename="test.csv"
        )
        with open(csv_path) as f:
            written_text = f.read()
        assert "2009.0" not in written_text
        assert "2009" in written_text
        written_csv = pd.read_csv(csv_path)
        assert pd.isna(written_csv.loc[1, "year_of_first_approval"])

    def test_df_to_csv_formats_whole_number_float_column_without_trailing_zero(
        self, tmp_path
    ):
        """A column that round-tripped through JSON (e.g. a nullable int read back via
        pd.read_json) arrives as float64 rather than Int64, but should still export as a
        plain integer rather than "2009.0"."""
        self._to_csv_patcher.stop()  # undo the mocked to_csv from setup_method for this test
        df = pd.DataFrame(
            {
                "common_name": ["Agomelatine", "Amibegron"],
                "year_of_first_approval": pd.array(
                    [2009.0, float("nan")], dtype="float64"
                ),
            }
        )
        assert df["year_of_first_approval"].dtype == "float64"
        csv_path = load.df_to_csv(
            df=df, staging_path=str(tmp_path), filename="test.csv"
        )
        with open(csv_path) as f:
            written_text = f.read()
        assert "2009.0" not in written_text
        assert "2009" in written_text

    def test_df_to_csv_leaves_genuine_fractional_float_column_unchanged(self, tmp_path):
        self._to_csv_patcher.stop()  # undo the mocked to_csv from setup_method for this test
        df = pd.DataFrame(
            {
                "name": ["LOAD2", "LOAD1"],
                "correlation": pd.array([0.5, float("nan")], dtype="float64"),
            }
        )
        csv_path = load.df_to_csv(
            df=df, staging_path=str(tmp_path), filename="test.csv"
        )
        written_csv = pd.read_csv(csv_path)
        assert written_csv.loc[0, "correlation"] == 0.5
        assert pd.isna(written_csv.loc[1, "correlation"])

    def test_df_to_csv_leaves_out_of_int64_range_whole_number_float_column_unchanged(
        self, tmp_path
    ):
        """A whole-number float column outside the signed 64-bit integer range (e.g. 1e20 or
        -1e20) must not be cast to Int64, since that cast raises rather than producing a valid
        CSV. Covers both the upper (< 2**63) and lower (>= -(2**63)) bound checks.
        """
        self._to_csv_patcher.stop()  # undo the mocked to_csv from setup_method for this test
        df = pd.DataFrame(
            {
                "name": ["LOAD2", "LOAD1"],
                "big_number": pd.array([1e20, float("nan")], dtype="float64"),
                "negative_big_number": pd.array([-1e20, float("nan")], dtype="float64"),
            }
        )
        csv_path = load.df_to_csv(
            df=df, staging_path=str(tmp_path), filename="test.csv"
        )
        written_csv = pd.read_csv(csv_path)
        assert written_csv.loc[0, "big_number"] == 1e20
        assert pd.isna(written_csv.loc[1, "big_number"])
        assert written_csv.loc[0, "negative_big_number"] == -1e20
        assert pd.isna(written_csv.loc[1, "negative_big_number"])

    def test_df_to_csv_does_not_raise_with_all_nan_column(self, tmp_path):
        """An entirely-NaN float column has no non-null values to evaluate, so both the
        whole-number-int-cast check and the list-detection check must handle the empty
        `dropna()` result gracefully rather than raising."""
        self._to_csv_patcher.stop()  # undo the mocked to_csv from setup_method for this test
        df = pd.DataFrame(
            {
                "name": ["LOAD2", "LOAD1"],
                "year_of_first_approval": pd.array(
                    [2009.0, float("nan")], dtype="float64"
                ),
                "all_nan_column": pd.array(
                    [float("nan"), float("nan")], dtype="float64"
                ),
            }
        )
        csv_path = load.df_to_csv(
            df=df, staging_path=str(tmp_path), filename="test.csv"
        )
        written_csv = pd.read_csv(csv_path)
        assert written_csv.loc[0, "year_of_first_approval"] == 2009
        assert pd.isna(written_csv.loc[1, "year_of_first_approval"])
        assert pd.isna(written_csv.loc[0, "all_nan_column"])
        assert pd.isna(written_csv.loc[1, "all_nan_column"])


class TestDictToJSON:
    df_dict = {"a": "b", "c": {"d": "e"}}

    def setup_method(self):
        self.patch_remove_non_values = patch.object(
            load, "remove_non_values", return_value=dict()
        ).start()
        self.patch_json_dump = patch.object(json, "dump", return_value=None).start()
        self.patch_NumpyEncoder = patch.object(load, "NumpyEncoder").start()

    def teardown_method(self):
        mock.patch.stopall()

    def test_dict_to_json_success(self):
        json_name = load.dict_to_json(
            data_as_dict=self.df_dict, staging_path="./staging", filename="test.json"
        )
        self.patch_remove_non_values.assert_called_once_with({"d": "e"})
        self.patch_json_dump.assert_called_once_with(
            [{"a": "b", "c": {}}],
            ANY,  # without mocking open() I was unable to get anything equating to `temp_json` to go here
            cls=self.patch_NumpyEncoder,
            indent=2,
        )
        assert json_name == "./staging/test.json"


class TestListToJSON:
    test_list = [{"a": "b", "c": "d"}, {"e": "f", "g": "h"}]

    def setup_method(self):
        self.patch_json_dump = patch.object(json, "dump", return_value=None).start()
        self.patch_NumpyEncoder = patch.object(load, "NumpyEncoder").start()

    def teardown_method(self):
        mock.patch.stopall()

    def test_list_to_json_success(self):
        json_name = load.list_to_json(
            data_as_list=self.test_list, staging_path="./staging", filename="test.json"
        )
        self.patch_json_dump.assert_called_once_with(
            self.test_list,
            ANY,  # without mocking open() I was unable to get anything equating to `temp_json` to go here
            cls=self.patch_NumpyEncoder,
            indent=2,
        )
        assert json_name == "./staging/test.json"
