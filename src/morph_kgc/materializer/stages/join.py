__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
Stage 4 — Join
==============
Merges child and parent DataFrames on one or more join conditions.

Public API
----------
merge_data(child, parent, join_conditions, ..., rml_mapping=None, config=None) -> pd.DataFrame
with_child_join_columns(child, join_conditions, ...) -> pd.DataFrame
"""

import pandas as pd

from ...mapping.model import JoinCondition
from .references import join_pairs, join_column
from ...constants import RML_REFERENCE, RML_CONSTANT, RML_EXECUTION
from ...utils import parse_template
from ...functions.executor import execute_fnml


def _with_join_column(data: pd.DataFrame, value: str, value_type: str, prefix: str) -> pd.DataFrame:
    """*data* with the column join_column(value, value_type): the string values of a
    template (references read from the columns, with *prefix*) or of a constant."""
    column = prefix + join_column(value, value_type)
    if column in data.columns:
        return data
    data = data.copy()
    if value_type == RML_CONSTANT:
        data[column] = value
        return data
    values = pd.Series("", index=data.index)
    for text, is_reference in parse_template(value):
        values = values + (data[prefix + text].astype(str) if is_reference else text)
    data[column] = values
    return data


def _with_function_join_column(data: pd.DataFrame, execution_id: str, prefix: str, rml_mapping, config) -> pd.DataFrame:
    """*data* with the column join_column(execution_id, rml:functionExecution): the
    string values of the function execution (an rml:childMap or rml:parentMap of
    RML-FNML), whose references are read from the columns with *prefix*. A row
    the function gives no value for joins nothing, and a list value joins on
    each of its items."""
    column = prefix + join_column(execution_id, RML_EXECUTION)
    if column in data.columns:
        return data
    execution = rml_mapping.fnml_executions.get(execution_id) if rml_mapping is not None else None
    if execution is None:
        raise KeyError(f'Function execution {execution_id!r} of a join condition not found in the mapping.')
    data = execute_fnml(data.copy(), execution, config, columns_alias=prefix)
    data = data.dropna(subset=[execution_id])  # e.g. an empty list value
    data[column] = data.pop(execution_id).astype(str)
    return data


def with_child_join_columns(
    child: pd.DataFrame,
    join_conditions: list[JoinCondition],
    child_prefix: str = "",
    rml_mapping=None,
    config=None,
) -> pd.DataFrame:
    """*child* with the columns of the child sides of *join_conditions* given by a
    template, a constant or a function execution (rml:childMap). merge_data adds
    the missing ones; computing them first, once, spares evaluating a child
    function again for each logical source of the parent."""
    for jc in join_conditions:
        if jc.child_type == RML_EXECUTION:
            child = _with_function_join_column(child, jc.child_value, child_prefix, rml_mapping, config)
        elif jc.child_type != RML_REFERENCE:
            child = _with_join_column(child, jc.child_value, jc.child_type, child_prefix)
    return child


def merge_data(
    child: pd.DataFrame,
    parent: pd.DataFrame,
    join_conditions: list[JoinCondition],
    parent_prefix: str = "parent_",
    child_prefix: str = "",
    rml_mapping=None,
    config=None,
) -> pd.DataFrame:
    """
    Inner-join *child* and *parent* DataFrames on *join_conditions*.
    Parent columns are prefixed with *parent_prefix* to avoid name collisions.
    Uses index-join when there is exactly one condition (faster path).

    *child_prefix* names the prefix the child side of the join already carries.
    It is empty for a join against the rule's own logical source, and set when
    joining onto columns an earlier join brought in, which is what a chain of
    nested triple terms does.

    *rml_mapping* and *config* are needed for a side given by a function
    execution, which is evaluated on the side's own columns.
    """
    # a side given by a template, a constant or a function execution
    # (rml:childMap, rml:parentMap) is joined on a column of its values
    child = with_child_join_columns(child, join_conditions, child_prefix, rml_mapping, config)
    for jc in join_conditions:
        if jc.parent_type == RML_EXECUTION:
            parent = _with_function_join_column(parent, jc.parent_value, "", rml_mapping, config)
        elif jc.parent_type != RML_REFERENCE:
            parent = _with_join_column(parent, jc.parent_value, jc.parent_type, "")
    parent = parent.add_prefix(parent_prefix)
    child_refs, parent_refs = join_pairs(join_conditions)
    child_refs     = [child_prefix + r for r in child_refs]
    parent_refs_pf = [parent_prefix + r for r in parent_refs]

    if len(child_refs) == 1:
        child  = child.set_index(child_refs, drop=False)
        parent = parent.set_index(parent_refs_pf, drop=False)
        return child.join(parent, how="inner")

    return child.merge(parent, how="inner",
                       left_on=child_refs, right_on=parent_refs_pf)
