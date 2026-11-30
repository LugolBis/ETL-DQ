from datetime import datetime
from zoneinfo import ZoneInfo

import polars as pl
import pytest

from remediation.conformite import text_format_remediation
from remediation.journal import (
    ALL_COLUMNS,
    JOURNAL_SCHEMA,
    count_changes,
    journal_entries,
)


class TestCountChanges:
    def test_counts_only_modified_values(self):
        before = pl.DataFrame({"a": ["x", "y", "z"], "b": [1, 2, 3]})
        after = pl.DataFrame({"a": ["x", "Y", "Z"], "b": [1, 2, 3]})

        assert count_changes(before, after, ["a", "b"]) == {"a": 2, "b": 0}

    def test_null_filled_counts_as_a_change(self):
        before = pl.DataFrame({"a": [1.0, None, None]})
        after = pl.DataFrame({"a": [1.0, 5.0, None]})

        assert count_changes(before, after, ["a"]) == {"a": 1}

    def test_two_nulls_are_not_a_change(self):
        before = pl.DataFrame({"a": [None, None]})
        after = pl.DataFrame({"a": [None, None]})

        assert count_changes(before, after, ["a"]) == {"a": 0}

    def test_different_height_is_rejected(self):
        with pytest.raises(ValueError):
            count_changes(pl.DataFrame({"a": [1, 2]}), pl.DataFrame({"a": [1]}), ["a"])

    def test_with_a_real_remediation(self):
        before = pl.DataFrame({"rue": ["belgrand", "BROCA", None]})
        after = text_format_remediation(before, ["rue"], r"^[A-Z ]+$", "to_upper")

        assert count_changes(before, after, ["rue"]) == {"rue": 1}


class TestJournalEntries:
    def test_one_row_per_column_with_the_expected_schema(self):
        ts = datetime(2026, 11, 1, tzinfo=ZoneInfo("UTC"))

        df = journal_entries(
            "csp3", "Complétude", "mice", {"Salaire_Moyen": 1, "Salaire_Min": 0}, 6, ts
        )

        assert df.schema == JOURNAL_SCHEMA
        assert df.height == 2
        assert df["column_name"].to_list() == ["Salaire_Moyen", "Salaire_Min"]
        assert df["nb_modifiees"].to_list() == [1, 0]
        assert df["nb_total"].to_list() == [6, 6]
        assert df["timestamp"].to_list() == [ts, ts]

    def test_row_level_operation(self):
        df = journal_entries(
            "population1", "Unicité", "deduplication_dfa", {ALL_COLUMNS: 3}, 20
        )

        assert df["column_name"].to_list() == ["*"]
        assert df["nb_modifiees"].to_list() == [3]

    def test_empty_changes_give_an_empty_frame_with_the_schema(self):
        df = journal_entries("csp3", "Complétude", "mice", {}, 6)

        assert df.height == 0
        assert df.schema == JOURNAL_SCHEMA
