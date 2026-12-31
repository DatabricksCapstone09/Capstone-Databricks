"""Render and run the SQL files in sql/.

Placeholders: {{gold}} is a schema, {{gold.fact_sales}} a table, {{catalog}} the catalog,
and any other name comes from the values passed in. An unknown placeholder raises an error.

A first line such as  -- @foreach scope, region  repeats the file for every combination of those lists.
"""
import itertools
import re
from pathlib import Path

PLACEHOLDER = re.compile(r"\{\{\s*([\w.]+)\s*\}\}")
FOREACH = re.compile(r"^--\s*@foreach\s+([\w, ]+?)\s*$", re.MULTILINE)


def render(text, names, values):
    def lookup(match):
        key = match.group(1)
        if key in values:
            return str(values[key])
        if key == "catalog":
            return names.catalog
        layer, _, table = key.partition(".")
        if layer not in names.config["schemas"] or (table and table not in names.config["tables"][layer]):
            raise KeyError(f"Unknown placeholder {{{{{key}}}}}")
        return names.table(layer, table) if table else names.schema(layer)

    return PLACEHOLDER.sub(lookup, text)


def split_statements(text):
    """Split on ';' but not inside quotes, comments or $$ blocks. Drops comments between statements."""
    token = re.compile(r"\$\$.*?\$\$|'(?:[^'\\]|\\.)*'|`[^`]*`|--[^\n]*|;", re.DOTALL)
    statements, current, position = [], [], 0
    for match in token.finditer(text):
        current.append(text[position:match.start()])
        position = match.end()
        if match.group() == ";":
            statements.append("".join(current).strip())
            current = []
        elif not match.group().startswith("--"):
            current.append(match.group())
    current.append(text[position:])
    statements.append("".join(current).strip())
    return [statement for statement in statements if statement]


def load_statements(path, names, values=None, lists=None):
    text = Path(path).read_text(encoding="utf-8")
    values, lists = values or {}, lists or {}
    loop = FOREACH.search(text)
    keys = [key.strip() for key in loop.group(1).split(",")] if loop else []
    result = []
    for combination in itertools.product(*(lists[key] for key in keys)):
        result += split_statements(render(text, names, {**values, **dict(zip(keys, combination))}))
    return result


def run_folder(spark, folder, names, audit, values=None, lists=None):
    """Run every .sql file of a folder in name order, one audit row per file."""
    files = sorted(Path(folder).glob("*.sql"))
    if not files:
        raise FileNotFoundError(f"No .sql files in {folder}")
    for path in files:
        with audit.stage(path.stem) as stage:
            statements = load_statements(path, names, values, lists)
            for statement in statements:
                spark.sql(statement)
            stage.message = f"{len(statements)} statements"
