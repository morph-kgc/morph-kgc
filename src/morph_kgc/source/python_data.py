from __future__ import annotations

__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
In-memory / Python data adapter
==================================
Implements DataSourceAdapter for in-memory data structures passed directly
to morph-kgc (PYTHON_SOURCE, DATAFRAME, DICTIONARY, JSON_STRING).

The four IN_MEMORY_TYPES strings are registered in source/__init__.py.
"""

import json
from typing import Any

import pandas as pd
from ..constants.misc import RECORD_INDEX_COLUMN
from .file import (
    alias_json_root_references, explode_filter_references, is_filter_reference,
    json_object_kept, keep_missing_fields, select_json_objects, strip_json_root, with_record_index,
)


def _check_if_json(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        json.loads(value)
        return True
    except ValueError:
        return False


def _read_inmemory_json(
    source_value: str,
    rml_rule,
    references: list[str],
    record_column: str | None = None,
    keep_missing: set[str] = frozenset(),
) -> pd.DataFrame:
    # TODO: this method repeats code from _read_json() in source/file.py
    json_data = json.loads(source_value)

    filter_references = [reference for reference in references if is_filter_reference(reference)]
    plain_references = [reference for reference in references if not is_filter_reference(reference)]
    stripped_references = [strip_json_root(reference) for reference in plain_references]

    # select only the objects of the references to reduce intermediate results (THIS IS NOT STRICTLY NECESSARY)
    # normalize and remove nulls
    json_df = pd.json_normalize([
        json_object
        for json_object in select_json_objects(
            json_data, rml_rule.logical_source.iterator, stripped_references, filter_references,
            record_column,
        )
        if json_object_kept(json_object, stripped_references, keep_missing_fields(plain_references, keep_missing))
    ])
    json_df = alias_json_root_references(json_df, plain_references)
    if record_column is not None:
        references = references + [record_column]

    # add columns with null values for those references in the mapping rule that are not present in the data file
    missing_references_in_df = list(set(references).difference(set(json_df.columns)))
    json_df[missing_references_in_df] = None
    json_df = json_df.dropna(axis=0, how='any',
                             subset=[r for r in json_df.columns if r not in keep_missing])

    return explode_filter_references(json_df, filter_references)


class PythonDataAdapter:
    """DataSourceAdapter for in-memory Python data structures."""

    def get_data(
        self,
        config: Any,
        rml_rule: Any,
        references: set[str],
        python_source: dict | None = None,
        rml_mapping: Any | None = None,
        keep_missing: set[str] = frozenset(),
    ) -> pd.DataFrame:
        source_key  = rml_rule.logical_source.value[1:-1]   # strip enclosing braces/quotes
        source_val  = (python_source or {})[source_key]
        # the position of each record (blank nodes without expression)
        record_index = RECORD_INDEX_COLUMN in references
        refs = [reference for reference in references if reference != RECORD_INDEX_COLUMN]
        record_column = RECORD_INDEX_COLUMN if record_index else None

        # format could also be done checking reference formulations
        if isinstance(source_val, pd.DataFrame):
            # A string value wrapped in double quotes is read without them;
            # quotes inside a value are kept (#381).
            df = source_val.copy()
            for col in df.select_dtypes(include=["object", "string"]).columns:
                df[col] = df[col].apply(
                    lambda x: x[1:-1]
                    if isinstance(x, str) and len(x) >= 2 and x.startswith('"') and x.endswith('"')
                    else x
                )
            return with_record_index(df, refs) if record_index else df[refs]
        elif isinstance(source_val, (list, tuple)):
            if record_index:
                rows = list(source_val)
                data = pd.DataFrame(rows, columns=refs) if refs else pd.DataFrame(index=range(len(rows)))
                return with_record_index(data, refs)
            return pd.DataFrame(list(source_val), columns=refs)
        elif isinstance(source_val, dict):
            return _read_inmemory_json(json.dumps(source_val), rml_rule, refs, record_column, keep_missing)
        elif _check_if_json(source_val):
            return _read_inmemory_json(source_val, rml_rule, refs, record_column, keep_missing)
        else:
            raise ValueError(
                f"PythonDataAdapter: unsupported in-memory data structure "
                f"{type(source_val).__name__!r} for source key {source_key!r}."
            )
