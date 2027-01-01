"""CSV, TSV and JSON Lines text as a table: parse, sort and filter.

Everything stays the text it was in the file. A cell is read as a number only
to compare it, so an ID keeps its leading zeros and its last digits.
"""

import csv
import io
import json
import os
import re
from decimal import Decimal, InvalidOperation
from dataclasses import dataclass

CSV, TSV, JSONL = "csv", "tsv", "jsonl"
_BY_EXT = {".csv": CSV, ".tsv": TSV, ".tab": TSV, ".jsonl": JSONL,
           ".ndjson": JSONL}
_BY_TYPE = {"text/csv": CSV, "text/tab-separated-values": TSV,
            "application/jsonl": JSONL, "application/x-jsonlines": JSONL,
            "application/x-ndjson": JSONL, "application/ndjson": JSONL}
# Past this it is not something one reads as a table, and each column has a
# filter box of its own.
MAX_COLUMNS = 500
_NUMBER = re.compile(r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d{1,6})?",
                     re.ASCII)
_OPERATORS = (">=", "<=", "!=", ">", "<", "=")


def table_format(key, content_type="") -> str:
    """"csv", "tsv", "jsonl", or "" for what is not shown as a table. The
    Content-Type is asked only when the name has no extension."""
    ext = os.path.splitext(str(key or ""))[1].lower()
    if ext:
        return _BY_EXT.get(ext, "")
    return _BY_TYPE.get(str(content_type or "").split(";")[0].strip().lower(),
                        "")


@dataclass
class Table:
    """
    ``rows`` are lists, or ``{column index: text}`` for JSON Lines, where a
    row may name few of many columns. Short rows are not padded: cell() is
    how to read one. ``numbers`` says where in the file each row was.
    """
    columns: list
    rows: list
    numbers: object
    decimal_comma: bool = False
    skipped: int = 0

    def cell(self, row, column) -> str:
        values = self.rows[row]
        if isinstance(values, dict):
            return values.get(column, "")
        return values[column] if column < len(values) else ""

    def number(self, text):
        return as_number(text, self.decimal_comma)


def as_number(text, decimal_comma=False):
    """The Decimal *text* spells, or None. Decimal, because two long IDs that
    differ in the last digit are one float."""
    text = text.strip()
    if decimal_comma and "." not in text:
        text = text.replace(",", ".", 1)
    if not _NUMBER.fullmatch(text):
        return None
    try:
        return Decimal(text)
    except InvalidOperation:
        return None


def parse_table(text, kind, *, header=True, truncated=False) -> Table:
    """
    *text* as a Table. With *truncated* the last record is left out: it was
    cut somewhere, and half a number looks like a whole one.

    Raises ValueError when there is no table in it.
    """
    text = text.removeprefix("\ufeff")
    if kind == JSONL:
        table = _parse_json_lines(text, truncated)
    else:
        table = _parse_separated(text, kind, header, truncated)
    if not table.columns:
        raise ValueError("there are no rows in it")
    if len(table.columns) > MAX_COLUMNS:
        raise ValueError(f"it has more than {MAX_COLUMNS} columns")
    return table


def guess_delimiter(text) -> str:
    """
    What a .csv separates its fields with: whichever splits the first line
    most, a comma when nothing does. Spreadsheets write semicolons wherever
    the comma is the decimal sign.
    """
    first = next((line for line in io.StringIO(text) if line.strip()), "")

    def fields(delimiter):
        return len(next(csv.reader([first], delimiter=delimiter), []))

    return max(",;\t|", key=fields)


def _parse_separated(text, kind, header, truncated) -> Table:
    try:
        delimiter = "\t" if kind == TSV else guess_delimiter(text)
        rows = [row for row in csv.reader(
            io.StringIO(text, newline=""), delimiter=delimiter) if row]
    except csv.Error as exc:
        raise ValueError(str(exc)) from exc
    if truncated:
        rows = rows[:-1]
    names = rows.pop(0) if header and rows else []
    width = max((len(row) for row in rows), default=0)
    columns = [name.strip() or f"Column {index}"
               for index, name in enumerate(names, 1)]
    columns += [f"Column {index}"
                for index in range(len(columns) + 1, width + 1)]
    return Table(columns, rows, range(1, len(rows) + 1),
                 decimal_comma=delimiter == ";")


class _Float(float):
    """A float that remembers how it was written: 1.10, not 1.1."""

    def __new__(cls, text):
        self = super().__new__(cls, text)
        self.text = text
        return self


def _json_text(value) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, _Float):
        return value.text
    return json.dumps(value, ensure_ascii=False)


def _parse_json_lines(text, truncated) -> Table:
    """One row a line: an object by its keys, an array by position, anything
    else as the one column "value"."""
    # Not splitlines(): U+2028 is legal inside a JSON string.
    lines = text.split("\n")
    if truncated:
        lines.pop()
    index, rows, numbers, skipped = {}, [], [], 0
    for number, line in enumerate(lines, 1):
        if not line.strip():
            continue
        try:
            value = json.loads(line, parse_float=_Float)
            if isinstance(value, list):
                value = {f"Column {at}": item
                         for at, item in enumerate(value, 1)}
            elif not isinstance(value, dict):
                value = {"value": value}
            row = {name: _json_text(item) for name, item in value.items()}
        except (ValueError, RecursionError):
            skipped += 1
            continue
        rows.append({index.setdefault(name, len(index)): item
                     for name, item in row.items()})
        numbers.append(number)
        if len(index) > MAX_COLUMNS:
            break
    if skipped > len(rows):
        raise ValueError("most of its lines are not JSON")
    return Table(list(index), rows, numbers, skipped=skipped)


def make_filter(text, table):
    """
    ``passes(cell)`` for what was typed over a column, or None for no filter.

    Plain text is looked for anywhere in the cell, whatever the case. ``>``,
    ``>=``, ``<`` and ``<=`` compare numbers with numbers and otherwise text
    with text, which puts ISO dates in order. ``=`` and ``!=`` want the whole
    cell; with nothing after them, an empty one.
    """
    text = text.strip()
    operator = next((op for op in _OPERATORS if text.startswith(op)), "")
    wanted = text[len(operator):].strip().casefold()
    if operator in ("=", "!="):
        amount = table.number(wanted)

        def equal(cell):
            cell = cell.strip()
            return cell.casefold() == wanted or (
                amount is not None and table.number(cell) == amount)

        return equal if operator == "=" else lambda cell: not equal(cell)
    if not wanted:
        return None
    if not operator:
        return lambda cell: wanted in cell.casefold()
    amount = table.number(wanted)

    def ordered(cell):
        if not cell.strip():
            return False
        if amount is None:
            left, right = cell.strip().casefold(), wanted
        else:
            left, right = table.number(cell), amount
            if left is None:
                return False
        if left == right:
            return operator in (">=", "<=")
        return (left > right) == (operator[0] == ">")

    return ordered


def visible_rows(table, filters=None, sort_column=-1, descending=False) -> list:
    """
    The row indexes to show, in order. *filters* is ``{column: text}``; a row
    has to pass all of them.

    Numbers sort by value and before text. Empty cells come last either way:
    they are not what anyone sorts a column to see.
    """
    tests = [(column, passes) for column, passes in (
        (column, make_filter(text, table))
        for column, text in (filters or {}).items()) if passes is not None]
    rows = [row for row in range(len(table.rows))
            if all(passes(table.cell(row, column)) for column, passes in tests)]
    if not 0 <= sort_column < len(table.columns):
        return rows
    keyed, empty = [], []
    for row in rows:
        cell = table.cell(row, sort_column)
        if not cell.strip():
            empty.append(row)
            continue
        amount = table.number(cell)
        keyed.append(((0, amount, "") if amount is not None
                      else (1, 0, cell.casefold()), row))
    keyed.sort(key=lambda pair: pair[0], reverse=descending)
    return [row for _key, row in keyed] + empty
