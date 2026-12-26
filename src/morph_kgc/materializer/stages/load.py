__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
Stage 1 — Data Loading
======================
Fetches raw data for a mapping rule from the appropriate source and
preprocesses it into a clean, string-typed, deduplicated DataFrame.

Public API
----------
load_data(config, rule, references, python_source=None, rml_mapping=None, null_tolerant=frozenset()) -> pd.DataFrame
"""

import hashlib
import json
import os

import pandas as pd

from ...constants import RDB, PGDB, ORACLE, FILE_SOURCE_TYPES, IN_MEMORY_TYPES, RECORD_INDEX_COLUMN, RML_SOURCE
from ...mapping.model import RMLRule
from ...utils import normalize_oracle_identifier_casing, remove_null_values_from_dataframe
from ...source import get_adapter


def _fetch(config, rule: RMLRule, references: set[str], python_source, rml_mapping, null_tolerant) -> pd.DataFrame:
    adapter = get_adapter(rule.logical_source.format_)
    if null_tolerant:
        # the adapters reading JSON leave out the records where a value is
        # missing unless told to keep them
        return adapter.get_data(config, rule, references, python_source, rml_mapping, keep_missing=null_tolerant)
    return adapter.get_data(config, rule, references, python_source, rml_mapping)


def _preprocess(
    data: pd.DataFrame, rule: RMLRule, references: set[str], config, null_tolerant: set[str] = frozenset(),
) -> pd.DataFrame:
    if rule.logical_source.format_ == RDB:
        db_url = config.get_db_url(rule.logical_source.config_section_name)
        if db_url.lower().startswith(ORACLE.lower()):
            data = normalize_oracle_identifier_casing(data, references)
    # The records where a value is missing (None, NaN, NA, NaT) are left out before
    # the values become strings: na_values and rml:null list strings of the source.
    data = data.dropna(axis=0, how='any', subset=[ref for ref in references if ref not in null_tolerant])
    null_tolerant = [column for column in data.columns if column in null_tolerant]
    missing = data[null_tolerant].isna().to_numpy() if null_tolerant else None
    # Every value as a string. DataFrame.map would turn a nullable integer column
    # holding a missing value into floats, writing 10 as '10.0'.
    data = data.astype(object).where(data.notna(), float('nan')).map(str)
    # The references only a null test reads (rml-fn:isNull, rml-fn:isNotNull)
    # keep their records: a missing value, an na_values one or an rml:null one
    # is None there, which the test sees as missing.
    tolerant_values = None
    if null_tolerant:
        null_values = list(config.na_values or []) + (
            json.loads(rule.logical_source.null_values) if rule.logical_source.null_values else []
        )
        tolerant_values = data[null_tolerant]
        tolerant_values = tolerant_values.mask(missing | tolerant_values.isin(null_values).to_numpy(), None)
        data = data.drop(columns=null_tolerant)
        references = set(references) - set(null_tolerant)
    # The position of a record (blank nodes without expression) is not a value
    # of the source: na_values never apply to it.
    record_index = None
    if RECORD_INDEX_COLUMN in data.columns:
        record_index = data.pop(RECORD_INDEX_COLUMN)
        references = set(references) - {RECORD_INDEX_COLUMN}
    set_aside = record_index is not None or tolerant_values is not None
    if set_aside:
        # the columns set aside are put back by position: exploded values repeat the index
        data = data.reset_index(drop=True)
    data = remove_null_values_from_dataframe(data, config, references)
    data = _remove_source_null_values(data, rule, references)
    data = data.convert_dtypes()  # every value is a string here, so no column turns into booleans
    data = data.astype(str)
    if set_aside:
        kept = data.index.to_numpy()
        if record_index is not None:
            # the record within its logical source: a triples map with several sources (or
            # iterators) numbers the records of each from 0, so the source is part of it
            data[RECORD_INDEX_COLUMN] = _logical_source_tag(rule) + "-" + record_index.astype(str).to_numpy()[kept]
        if tolerant_values is not None:
            for column in null_tolerant:
                data[column] = tolerant_values[column].to_numpy()[kept]
    return data.drop_duplicates()


def _logical_source_tag(rule: RMLRule) -> str:
    """
    A short tag of the logical source of *rule* (its source, iterator, reference
    formulation and options), part of the record identity of blank nodes without
    expression: records at the same position of two sources of one triples map
    are different records.

    The tag is that of the data read, not of how the mapping writes it: a removed
    self-join, or a triple-term map without join condition, builds the blank node
    of its parent from its own records, from a logical source that may only be
    written differently (no reference formulation, "./data.csv" for "data.csv").
    So it covers what _remove_self_joins_no_condition compares (the source, the
    iterator and the RML-IO options), with a file path normalized.
    """
    logical_source = rule.logical_source
    value = str(logical_source.value)
    if logical_source.value_type == RML_SOURCE and "://" not in value:
        value = os.path.normpath(value)
    identity = repr((
        value, str(logical_source.iterator), logical_source.null_values, logical_source.encoding,
        logical_source.compression, logical_source.xpath_namespaces, logical_source.csv_dialect,
    ))
    return hashlib.sha1(identity.encode("utf-8")).hexdigest()[:8]


def _remove_source_null_values(data: pd.DataFrame, rule: RMLRule, references: set[str]) -> pd.DataFrame:
    """
    Drop the rows where a reference has one of the ``rml:null`` values of the
    source description (RML-IO), as the ``na_values`` of the configuration are.
    """
    null_values = rule.logical_source.null_values
    if not null_values:
        return data
    return data.mask(data.isin(json.loads(null_values))).dropna(axis=0, how='any', subset=list(references))


def load_data(
    config,
    rule: RMLRule,
    references: set[str],
    python_source=None,
    rml_mapping=None,
    null_tolerant: set[str] = frozenset(),
) -> pd.DataFrame:
    """
    Fetch and preprocess source data for *rule*. The records where a reference
    is missing (or has one of the na_values or rml:null values) are dropped,
    but for the *null_tolerant* references (see
    references.null_tolerant_references), which are None there.
    """
    data = _fetch(config, rule, references, python_source, rml_mapping, null_tolerant)
    return _preprocess(data, rule, references, config, null_tolerant)
