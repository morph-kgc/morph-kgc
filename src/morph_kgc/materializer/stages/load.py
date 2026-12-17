__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
Stage 1 — Data Loading
======================
Fetches raw data for a mapping rule from the appropriate source and
preprocesses it into a clean, string-typed, deduplicated DataFrame.

Public API
----------
load_data(config, rule, references, python_source=None) -> pd.DataFrame
"""

import json

import pandas as pd

from ...constants import RDB, PGDB, ORACLE, FILE_SOURCE_TYPES, IN_MEMORY_TYPES, RECORD_INDEX_COLUMN
from ...mapping.model import RMLRule
from ...utils import normalize_oracle_identifier_casing, remove_null_values_from_dataframe
from ...source import get_adapter


def _fetch(config, rule: RMLRule, references: set[str], python_source, rml_mapping) -> pd.DataFrame:
    adapter = get_adapter(rule.logical_source.format_)
    return adapter.get_data(config, rule, references, python_source, rml_mapping)


def _preprocess(data: pd.DataFrame, rule: RMLRule, references: set[str], config) -> pd.DataFrame:
    if rule.logical_source.format_ == RDB:
        db_url = config.get_db_url(rule.logical_source.config_section_name)
        if db_url.lower().startswith(ORACLE.lower()):
            data = normalize_oracle_identifier_casing(data, references)
    # Every value as a string, a missing one (None, NaN, NA, NaT) as 'nan', which
    # the default na_values removes. DataFrame.map would turn a nullable integer
    # column holding a missing value into floats, writing 10 as '10.0'.
    data = data.astype(object).where(data.notna(), float('nan')).map(str)
    # The position of a record (blank nodes without expression) is not a value
    # of the source: na_values never apply to it.
    record_index = None
    if RECORD_INDEX_COLUMN in data.columns:
        # exploded values repeat the index, which the column is put back on
        data = data.reset_index(drop=True)
        record_index = data.pop(RECORD_INDEX_COLUMN)
        references = set(references) - {RECORD_INDEX_COLUMN}
    data = remove_null_values_from_dataframe(data, config, references)
    data = _remove_source_null_values(data, rule, references)
    if record_index is not None:
        data[RECORD_INDEX_COLUMN] = record_index
    data = data.convert_dtypes(convert_boolean=False)
    data = data.astype(str)
    return data.drop_duplicates()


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
) -> pd.DataFrame:
    """Fetch and preprocess source data for *rule*."""
    data = _fetch(config, rule, references, python_source, rml_mapping)
    return _preprocess(data, rule, references, config)
