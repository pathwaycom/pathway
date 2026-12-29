# Copyright © 2026 Pathway

import datetime
import json
import random

import pandas as pd
import pytest

import pathway as pw
from pathway.internals import api
from pathway.tests.utils import only_with_license_key

ERROR = "error"


def _to_python(value):
    if value is api.ERROR:
        return ERROR
    if value is None:
        return None
    assert isinstance(value, pd.Timestamp)
    return value.to_pydatetime()


def _read_strings(columns: dict[str, tuple[type, str]], rows: list[dict]) -> list:
    """Reads `rows` of strings with the python connector into columns with the
    given types and formats, and returns the parsed rows in input order."""
    schema = pw.schema_builder(
        {
            "row_id": pw.column_definition(dtype=int, primary_key=True),
            **{
                name: pw.column_definition(dtype=dtype | None, format=format)
                for name, (dtype, format) in columns.items()
            },
        }
    )

    class Subject(pw.io.python.ConnectorSubject):
        def run(self):
            for row_id, row in enumerate(rows):
                self.next(row_id=row_id, **{name: row.get(name) for name in columns})

    table = pw.io.python.read(Subject(), schema=schema)
    _, values = pw.debug.table_to_dicts(table, terminate_on_error=False)
    by_id = {values["row_id"][key]: key for key in values["row_id"]}
    return [
        {name: _to_python(values[name][by_id[row_id]]) for name in columns}
        for row_id in range(len(rows))
    ]


def _strptime(value: str, format: str):
    """What `datetime.strptime` reads, as a naive datetime in UTC for formats with
    a UTC offset, or `ERROR` if it rejects the value."""
    try:
        parsed = datetime.datetime.strptime(value, format)
    except ValueError:
        return ERROR
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(datetime.timezone.utc)
    return parsed


def _parsed(value: str, format: str):
    dtype = pw.DateTimeUtc if "%z" in format else pw.DateTimeNaive
    [row] = _read_strings({"value": (dtype, format)}, [{"value": value}])
    result = row["value"]
    if isinstance(result, datetime.datetime) and result.tzinfo is not None:
        result = result.astimezone(datetime.timezone.utc)
    return result


def test_csv_reads_datetimes_with_format(tmp_path):
    path = tmp_path / "input.csv"
    path.write_text(
        "id,local,utc,optional\n"
        "1,05/01/24 01:30 PM,2024-02-29 13:07:03+05:30,31/12/99 12:00 AM\n"
        "2,31/12/99 12:00 AM,2024-02-29 13:07:03Z,\n"
    )

    class InputSchema(pw.Schema):
        id: int = pw.column_definition(primary_key=True)
        local: pw.DateTimeNaive = pw.column_definition(format="%d/%m/%y %I:%M %p")
        utc: pw.DateTimeUtc = pw.column_definition(format="%Y-%m-%d %H:%M:%S%z")
        optional: pw.DateTimeNaive | None = pw.column_definition(
            format="%d/%m/%y %I:%M %p"
        )

    table = pw.io.csv.read(path, schema=InputSchema, mode="static")
    result = pw.debug.table_to_pandas(table).set_index("id").sort_index()

    assert list(result["local"]) == [
        pd.Timestamp("2024-01-05 13:30:00"),
        pd.Timestamp("1999-12-31 00:00:00"),
    ]
    assert list(result["utc"]) == [
        pd.Timestamp("2024-02-29 07:37:03", tz="UTC"),
        pd.Timestamp("2024-02-29 13:07:03", tz="UTC"),
    ]
    assert result["optional"][1] == pd.Timestamp("1999-12-31 00:00:00")
    assert pd.isna(result["optional"][2])


def test_jsonlines_reads_datetimes_with_format(tmp_path):
    path = tmp_path / "input.jsonl"
    rows = [
        {
            "id": 1,
            "local": "Thursday February 29 2024",
            "utc": "29/02/2024 13:07:03.5 -0800",
        },
        {"id": 2, "local": "MONDAY JANUARY 01 1900", "utc": None},
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))

    class InputSchema(pw.Schema):
        id: int = pw.column_definition(primary_key=True)
        local: pw.DateTimeNaive = pw.column_definition(format="%A %B %d %Y")
        utc: pw.DateTimeUtc | None = pw.column_definition(
            format="%d/%m/%Y %H:%M:%S.%f %z"
        )

    table = pw.io.jsonlines.read(path, schema=InputSchema, mode="static")
    result = pw.debug.table_to_pandas(table).set_index("id").sort_index()

    assert list(result["local"]) == [
        pd.Timestamp("2024-02-29"),
        pd.Timestamp("1900-01-01"),
    ]
    assert result["utc"][1] == pd.Timestamp("2024-02-29 21:07:03.5", tz="UTC")
    assert pd.isna(result["utc"][2])


def test_python_connector_reads_strings_with_format_and_keeps_datetime_objects():
    class InputSchema(pw.Schema):
        local: pw.DateTimeNaive = pw.column_definition(format="%Y %j")

    class Subject(pw.io.python.ConnectorSubject):
        def run(self):
            self.next(local="2024 060")
            self.next(local=datetime.datetime(2023, 1, 1, 12, 30))

    table = pw.io.python.read(Subject(), schema=InputSchema)
    result = pw.debug.table_to_pandas(table)

    assert sorted(result["local"]) == [
        pd.Timestamp("2023-01-01 12:30:00"),
        pd.Timestamp("2024-02-29"),
    ]


def test_value_that_does_not_match_format_is_reported_with_column_and_format(
    tmp_path, caplog
):
    path = tmp_path / "input.csv"
    path.write_text("local\n2024-02-29\n29/02/2024\n")

    class InputSchema(pw.Schema):
        local: pw.DateTimeNaive = pw.column_definition(format="%d/%m/%Y")

    table = pw.io.csv.read(path, schema=InputSchema, mode="static")
    result = pw.debug.table_to_pandas(table)

    assert list(result["local"]) == [pd.Timestamp("2024-02-29")]
    assert (
        'failed to parse value "2024-02-29" at field "local" according to the type'
        ' DateTimeNaive in schema: parse error: date "2024-02-29" does not match'
        ' format "%d/%m/%Y"'
    ) in caplog.text


# Each case is read as `datetime.strptime` reads it, unless marked as an error.
@pytest.mark.parametrize(
    "format,value,expected",
    [
        ("%Y-%m-%d %H:%M:%S", "2024-02-29 13:07:03", "strptime"),
        ("%Y-%m-%d %H:%M:%S", "2024-2-9 3:7:3", "strptime"),
        ("%H:%M:%S", "13:07:03", "strptime"),
        ("%Y-%m-%dT%H:%M:%S.%f", "2024-02-29T13:07:03.120000", "strptime"),
        ("%Y-%m-%dT%H:%M:%S.%f", "2024-02-29T13:07:03.12", "strptime"),
        ("%Y-%m-%dT%H:%M:%S.%f", "2024-02-29T13:07:03.1234567", ERROR),
        ("%d/%m/%y", "05/01/68", "strptime"),
        ("%d/%m/%y", "05/01/69", "strptime"),
        ("%Y-%m-%d %I:%M", "2024-01-05 12:30", "strptime"),
        ("%Y-%m-%d %I:%M %p", "2024-01-05 12:30 am", "strptime"),
        ("%Y-%m-%d %I:%M %p", "2024-01-05 12:30 PM", "strptime"),
        ("%a, %d %b %Y %H:%M:%S %z", "Fri, 29 Feb 2024 13:07:03 +0530", "strptime"),
        ("%Y-%m-%d %H:%M:%S%z", "2024-02-29 13:07:03Z", "strptime"),
        ("%Y-%m-%d %H:%M:%S%z", "2024-02-29 13:07:03+05:30", "strptime"),
        ("%Y-%m-%d %H:%M:%S%z", "2024-02-29 13:07:03-05:30:15.5", "strptime"),
        ("%Y-%m-%d %H:%M:%S%z", "2024-02-29 13:07:03+05:3015", ERROR),
        ("%Y-%m-%d %H:%M:%S%z", "2024-02-29 13:07:03z", ERROR),
        ("%Y-%m-%d %H:%M:%S%z", "2024-02-29 13:07:03+2400", ERROR),
        ("%Y %j", "2023 366", "strptime"),
        ("%G-W%V-%u", "2020-W53-7", "strptime"),
        ("%G-W%V-%u", "2023-W53-1", ERROR),
        ("%Y %U %w", "2024 00 1", "strptime"),
        ("%Y %W %a", "2024 52 sun", "strptime"),
        ("%B %Y", "february 2024", "strptime"),
        ("%d %b %Y", "29 FEB 2024", "strptime"),
        ("%d %b %Y", "29 February 2024", ERROR),
        ("%Y-%m-%d %H:%M:%S", "2024-02-29  \t13:07:03", "strptime"),
        ("%Y-%m-%d %H:%M:%S", "2024-02-29\x1c13:07:03", "strptime"),
        ("%Y-%m-%d %H:%M:%S", " 2024-02-29 13:07:03", ERROR),
        ("%Y-%m-%d %H:%M:%S", "2024-02-29 13:07:03 ", ERROR),
        ("%Y-%m-%d %H:%M:%S", "2024-02-29 23:59:60", ERROR),
        ("%Y-%m-%d %H:%M:%S", "2023-02-29 13:07:03", ERROR),
        ("%Y-%m-%d %H:%M:%S", "2024-02-29 24:00:00", ERROR),
        ("%Y-%m-%dT%H:%M", "2024-02-28t10:00", "strptime"),
        ("%Y-%m-%d %%", "2024-02-29 %", "strptime"),
        # Python 3.13 and later accept a space-padded hour, earlier versions don't.
        ("%Y-%m-%d_%H", "2024-02-29_ 5", ERROR),
        # Only ASCII digits are accepted.
        ("%Y-%m-%d", "2024-02-2\u0669", ERROR),
        # Out of the range of Pathway's date-time types.
        ("%Y-%m-%d", "2300-01-01", ERROR),
    ],
)
def test_format_reads_values_as_strptime(format, value, expected):
    result = _parsed(value, format)
    if expected == ERROR:
        assert result == ERROR
    else:
        reference = _strptime(value, format)
        assert reference != ERROR
        assert result == reference


def test_format_agrees_with_strptime_on_random_values():
    rng = random.Random(0)
    formats = [
        "%Y-%m-%d %H:%M:%S.%f",
        "%d/%m/%y %I:%M:%S %p",
        "%a, %d %b %Y %H:%M:%S %z",
        "%A %B %d %Y %H%M",
        "%Y %j %H:%M:%S.%f%z",
        "%G-W%V-%u",
        "%Y %U %w %I%p",
        "%Y %W %a",
        "%y%m%d%H%M%S",
        "%m/%Y",
    ]
    columns = {
        f"c{index}": (pw.DateTimeUtc if "%z" in format else pw.DateTimeNaive, format)
        for index, format in enumerate(formats)
    }
    start = datetime.datetime(1700, 1, 1)
    span = int((datetime.datetime(2250, 1, 1) - start).total_seconds())

    def random_value(format: str) -> tuple[str, bool]:
        value = start + datetime.timedelta(
            seconds=rng.randrange(span), microseconds=rng.randrange(10**6)
        )
        if "%z" in format:
            offset = datetime.timedelta(seconds=rng.randrange(-86399, 86400))
            value = value.replace(tzinfo=datetime.timezone(offset))
        text = value.strftime(format)
        if rng.random() < 0.5:
            return text, True
        position = rng.randrange(len(text))
        mutation = rng.choice(["drop", "insert", "case", "space"])
        if mutation == "drop":
            text = text[:position] + text[position + 1 :]
        elif mutation == "insert":
            text = text[:position] + rng.choice("0123456789 :Z") + text[position:]
        elif mutation == "case":
            text = text.swapcase()
        else:
            text = text[:position] + " " + text[position:]
        return text, False

    rows, unmutated = [], []
    for _ in range(200):
        row, row_unmutated = {}, {}
        for name, (_, format) in columns.items():
            row[name], row_unmutated[name] = random_value(format)
        rows.append(row)
        unmutated.append(row_unmutated)

    results = _read_strings(columns, rows)

    accepted = 0
    for row, row_unmutated, result in zip(rows, unmutated, results):
        for name, (_, format) in columns.items():
            parsed = result[name]
            if isinstance(parsed, datetime.datetime) and parsed.tzinfo is not None:
                parsed = parsed.astimezone(datetime.timezone.utc).replace(tzinfo=None)
            reference = _strptime(row[name], format)
            if isinstance(reference, datetime.datetime):
                reference = reference.replace(tzinfo=None)
            if parsed != ERROR:
                accepted += 1
                assert parsed == reference, (format, row[name])
            elif row_unmutated[name]:
                # Values written by `strftime` are always read back.
                assert reference == ERROR, (format, row[name])
    assert accepted > 1000


@pytest.mark.parametrize(
    "dtype,format,message",
    [
        (pw.DateTimeNaive, "%Y-%m-%d %H:%M:%S%z", "describes a DateTimeUtc value"),
        (pw.DateTimeUtc, "%Y-%m-%d %H:%M:%S", r"has no UTC offset \('%z'\)"),
        (str, "%Y-%m-%d", "only be given for DateTimeNaive and DateTimeUtc columns"),
        (pw.DateTimeNaive, "%Y-%m-%d %H:%M:%S%", "ends with a stray '%'"),
        (pw.DateTimeNaive, "%Y-%m-%e", "uses '%e', which is not supported"),
        (pw.DateTimeNaive, "%c", "uses '%c', which is not supported"),
        (pw.DateTimeUtc, "%Y-%m-%d %H:%M:%S %Z", "uses '%Z', which is not supported"),
        (pw.DateTimeNaive, "%Y %y", "uses both '%Y' and '%y'"),
        (pw.DateTimeNaive, "%H:%M:%M", "uses '%M' more than once"),
        (pw.DateTimeNaive, "%m/%d", "uses '%d' without a year"),
        (
            pw.DateTimeNaive,
            "%G-W%V",
            "must be used together and with a day of the week",
        ),
        (pw.DateTimeNaive, "%Y-W%V-%u", "must be used together"),
        (pw.DateTimeNaive, "%G-W%V-%u %m", "together with the ISO 8601 directives"),
        (pw.DateTimeNaive, "%Y %U", "without a day of the week"),
        (pw.DateTimeNaive, "%Y %j %d", "uses both '%j' and '%d'"),
    ],
)
def test_schema_rejects_unsupported_format(dtype, format, message):
    with pytest.raises(ValueError, match=f"column `ts`: .*{message}"):

        class InputSchema(pw.Schema):
            ts: dtype = pw.column_definition(format=format)  # type: ignore[valid-type]


class _FormattedSchema(pw.Schema):
    ts: pw.DateTimeNaive = pw.column_definition(format="%d.%m.%Y")


@pytest.mark.parametrize(
    "connector_name,read",
    [
        (
            "sqlite",
            lambda tmp_path: pw.io.sqlite.read(
                tmp_path / "db.sqlite", "events", _FormattedSchema
            ),
        ),
        (
            "deltalake",
            lambda tmp_path: pw.io.deltalake.read(tmp_path, _FormattedSchema),
        ),
        (
            "debezium",
            lambda tmp_path: pw.io.debezium.read(
                {"bootstrap.servers": "localhost:9092", "group.id": "group"},
                "events",
                schema=_FormattedSchema,
            ),
        ),
        (
            "pulsar-avro",
            lambda tmp_path: pw.io.pulsar.read(
                "pulsar://localhost:6650",
                "events",
                format="avro",
                schema=_FormattedSchema,
            ),
        ),
    ],
    ids=["sqlite", "deltalake", "debezium", "pulsar-avro"],
)
@only_with_license_key("connector_name", ["deltalake", "pulsar-avro"])
def test_connector_that_does_not_read_strings_rejects_format(
    tmp_path, connector_name, read
):
    with pytest.raises(ValueError, match="column `ts` has a date-time format, but"):
        read(tmp_path)


def test_format_is_kept_by_schema_transformations():
    class InputSchema(pw.Schema):
        ts: pw.DateTimeNaive = pw.column_definition(format="%d/%m/%Y")
        other: int

    from_dict = pw.schema_from_dict(
        {"ts": {"dtype": pw.DateTimeNaive, "format": "%d/%m/%Y"}}
    )
    assert from_dict.columns()["ts"].format == "%d/%m/%Y"
    assert InputSchema.without("other").columns()["ts"].format == "%d/%m/%Y"
    assert (
        InputSchema.columns()["ts"].to_json_serializable_dict()["format"] == "%d/%m/%Y"
    )
    assert "format='%d/%m/%Y'" in InputSchema.generate_class()

    with pytest.raises(ValueError, match="column `ts`: .*has no UTC offset"):
        InputSchema.with_types(ts=pw.DateTimeUtc)
