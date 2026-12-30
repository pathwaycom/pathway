# Copyright © 2026 Pathway

import pandas as pd
import pytest

import pathway as pw
from pathway.tests.utils import assert_stream_equality, assert_table_equality


class PetSchema(pw.Schema):
    pet: str
    age: int


def _pets_df() -> pd.DataFrame:
    return pd.DataFrame({"pet": ["Dog", "Cat", "Fox"], "age": [10, 8, 3]})


def test_from_pandas_matches_debug_table_from_pandas():
    new = pw.Table.from_pandas(_pets_df())
    old = pw.debug.table_from_pandas(_pets_df())

    assert new._universe.is_equal_to(old._universe)
    assert_table_equality(new, old)


def test_from_pandas_with_id_from_and_schema():
    by_id_from = pw.Table.from_pandas(_pets_df(), id_from=["pet"])

    class KeyedSchema(pw.Schema):
        pet: str = pw.column_definition(primary_key=True)
        age: int

    by_schema = pw.Table.from_pandas(_pets_df(), schema=KeyedSchema)

    assert_table_equality(
        by_id_from, pw.debug.table_from_pandas(_pets_df(), id_from=["pet"])
    )
    assert_table_equality(by_schema, by_id_from)


def test_from_rows_matches_debug_table_from_rows():
    rows = [("Dog", 10), ("Cat", 8)]
    new = pw.Table.from_rows(PetSchema, rows)
    old = pw.debug.table_from_rows(PetSchema, rows)

    assert new._universe.is_equal_to(old._universe)
    assert_table_equality(new, old)


def test_from_rows_stream_matches_debug_table_from_rows():
    class KeyedSchema(pw.Schema):
        pet: str = pw.column_definition(primary_key=True)
        age: int

    rows = [("Dog", 10, 2, 1), ("Cat", 8, 4, 1), ("Dog", 10, 6, -1)]

    assert_stream_equality(
        pw.Table.from_rows(KeyedSchema, rows, is_stream=True),
        pw.debug.table_from_rows(KeyedSchema, rows, is_stream=True),
    )


def test_from_markdown_matches_debug_table_from_markdown():
    definition = """
      | pet | age
    1 | Dog | 10
    2 | Cat | 8
    """
    new = pw.Table.from_markdown(definition)
    old = pw.debug.table_from_markdown(definition)

    assert new._universe.is_equal_to(old._universe)
    assert_table_equality(new, old)


def test_from_markdown_keeps_whitespace_inside_values():
    t = pw.Table.from_markdown(
        """
        name         | age
        Big Dog      | 10
        """,
        split_on_whitespace=False,
    )

    assert pw.debug.table_to_pandas(t, include_id=False).to_dict("records") == [
        {"name": "Big Dog", "age": 10}
    ]


def test_from_parquet_matches_debug_table_from_parquet(tmp_path):
    path = tmp_path / "pets.parquet"
    _pets_df().to_parquet(path)

    new = pw.Table.from_parquet(path)
    old = pw.debug.table_from_parquet(path)

    assert new._universe.is_equal_to(old._universe)
    assert_table_equality(new, old)


@pytest.mark.parametrize("use_table_method", [True, False])
def test_from_parquet_respects_id_from(tmp_path, use_table_method):
    path = tmp_path / "pets.parquet"
    _pets_df().to_parquet(path)

    if use_table_method:
        t = pw.Table.from_parquet(path, id_from=["pet"])
    else:
        t = pw.debug.table_from_parquet(path, id_from=["pet"])

    assert_table_equality(t, pw.debug.table_from_pandas(_pets_df(), id_from=["pet"]))


def test_from_methods_take_options_as_keywords_only():
    with pytest.raises(TypeError):
        pw.Table.from_pandas(_pets_df(), ["pet"])  # type: ignore[misc]


@pytest.mark.parametrize(
    "make_table",
    [
        lambda: pw.Table.from_pandas(
            pd.DataFrame({"pet": ["Dog"], "age": [10], "__time__": [1]})
        ),
        lambda: pw.Table.from_markdown(
            """
            pet | age | __time__
            Dog | 10  | 1
            """
        ),
        lambda: pw.Table.from_rows(PetSchema, [("Dog", 10, 1, 1)], is_stream=True),
    ],
    ids=["from_pandas", "from_markdown", "from_rows"],
)
def test_from_methods_attribute_warnings_to_caller(make_table):
    with pytest.warns(UserWarning, match="timestamps are required to be even") as w:
        make_table()

    assert [x.filename for x in w if "even" in str(x.message)] == [__file__]
