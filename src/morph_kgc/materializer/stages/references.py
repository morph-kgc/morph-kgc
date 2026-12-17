__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
Stage 2 — Reference Collection
===============================
Determines which source columns are needed to materialize a rule, including
join-condition columns and recursively nested FNML / triple-term maps.

Public API
----------
collect_references(rule, rml_mapping, only_subject_map=False) -> set[str]
null_tolerant_references(rule, rml_mapping, only_subject_map=False) -> set[str]
join_pairs(join_conditions) -> (list[str], list[str])
"""
    
from ...constants import (
    RML_TEMPLATE, RML_REFERENCE, RML_EXECUTION, RML_CONSTANT,
    RML_TRIPLE_TERM_MAP, RML_PARENT_TRIPLES_MAP,
    MORPH_RECORD_BLANK_NODE, RECORD_INDEX_COLUMN,
    RML_FN_IS_NULL, RML_FN_IS_NOT_NULL,
)
from ...functions.model import FNMLExecution
from ...mapping.model import RMLMapping, RMLRule, TermMap, JoinCondition
from ...utils import get_references_in_template


def join_pairs(join_conditions: list[JoinCondition]) -> tuple[list[str], list[str]]:
    """Unpack a list of JoinCondition into (child_refs, parent_refs): the columns
    the join is made on (for an expression map, the column merge_data computes)."""
    return (
        [join_column(jc.child_value, jc.child_type) for jc in join_conditions],
        [join_column(jc.parent_value, jc.parent_type) for jc in join_conditions],
    )


def join_column(value: str, value_type: str) -> str:
    """The column of one side of a join condition: the reference itself, or the
    column that merge_data computes for a template, a constant or a function
    execution."""
    return value if value_type == RML_REFERENCE else f"__join__{value_type}__{value}"


def join_side_references(value: str, value_type: str, rml_mapping: RMLMapping | None = None) -> list[str]:
    """The source references one side of a join condition reads (those of the
    function execution, nested ones included, when it is one)."""
    if value_type == RML_TEMPLATE:
        return get_references_in_template(value)
    if value_type == RML_REFERENCE:
        return [value]
    if value_type == RML_EXECUTION and rml_mapping is not None:
        return [ref for ref, _ in _uses_from_fnml(rml_mapping, value)]
    return []


# The functions that test whether their value is missing: a reference they read
# directly keeps the records whose value is missing (see null_tolerant_references).
_NULL_TESTS = frozenset({RML_FN_IS_NULL, RML_FN_IS_NOT_NULL})

# One use of a reference: the reference, and whether it is a direct value of a
# null test, which must see the records whose value is missing.
_Use = tuple[str, bool]


def _uses_from_execution(execution: FNMLExecution) -> list[_Use]:
    """Uses of source references by *execution*, nested executions included."""
    uses = []
    null_test = execution.function_iri in _NULL_TESTS
    for input_binding in execution.inputs:
        for value in input_binding.values:
            if value.map_type == RML_TEMPLATE:
                uses.extend((ref, False) for ref in get_references_in_template(value.map_value))
            elif value.map_type == RML_REFERENCE:
                uses.append((value.map_value, null_test))
            elif value.map_type == RML_EXECUTION and value.nested_execution is not None:
                uses.extend(_uses_from_execution(value.nested_execution))
    return uses


def _uses_from_fnml(rml_mapping: RMLMapping, execution_id: str) -> list[_Use]:
    execution = rml_mapping.fnml_executions.get(execution_id)
    return _uses_from_execution(execution) if execution is not None else []


def _uses_from_expression(
    map_type: str | None,
    map_value: str | None,
    rml_mapping: RMLMapping,
) -> list[_Use]:
    """Uses of source references by a term map, or by a language, datatype or direction map."""
    if not map_value:
        return []
    if map_type == RML_TEMPLATE:
        return [(ref, False) for ref in get_references_in_template(map_value)]
    if map_type == RML_REFERENCE:
        return [(map_value, False)]
    if map_type == RML_EXECUTION:
        return _uses_from_fnml(rml_mapping, map_value)
    if map_type == MORPH_RECORD_BLANK_NODE:
        # a new blank node for every record: the position of the record
        return [(RECORD_INDEX_COLUMN, False)]
    return []


def _uses_from_term_map(tm: TermMap | None, rml_mapping: RMLMapping) -> list[_Use]:
    if tm is None:
        return []
    return _uses_from_expression(tm.map_type, tm.map_value, rml_mapping)


def _reference_uses(
    rule: RMLRule,
    rml_mapping: RMLMapping,
    only_subject_map: bool = False,
) -> list[_Use]:
    """Every use of a source reference that materializing *rule* reads from its data."""
    uses: list[_Use] = []

    term_maps = (
        [rule.subject]
        if only_subject_map
        else [rule.subject, rule.predicate, rule.object_, rule.graph]
    )
    for tm in term_maps:
        uses.extend(_uses_from_term_map(tm, rml_mapping))

    if not only_subject_map and rule.object_ is not None:
        om = rule.object_
        uses.extend(_uses_from_expression(
            om.lang_datatype_map_type, om.lang_datatype_map_value, rml_mapping,
        ))
        uses.extend(_uses_from_expression(
            om.direction_map_type, om.direction_map_value, rml_mapping,
        ))

        if om.map_type == RML_TRIPLE_TERM_MAP:
            if om.join_conditions:
                # the base triples map is read from its own logical source, so
                # only the child side of the join comes from this rule's data
                for jc in om.join_conditions:
                    uses.extend((ref, False) for ref in join_side_references(jc.child_value, jc.child_type, rml_mapping))
            else:
                # same logical iteration: the base triples map's term maps are
                # evaluated on this rule's own data, so every reference of
                # every one of its rules must be present here
                for base_rule in rml_mapping.get_rules(om.map_value):
                    uses.extend(_reference_uses(base_rule, rml_mapping))

        elif om.map_type == RML_PARENT_TRIPLES_MAP:
            parent_rule = rml_mapping.get_rule(om.map_value)
            if om.join_conditions:
                # only need the join child-side columns here; parent-side
                # columns are collected separately when loading parent_data
                for jc in om.join_conditions:
                    uses.extend((ref, False) for ref in join_side_references(jc.child_value, jc.child_type, rml_mapping))
            else:
                # same logical source, row-aligned: parent's subject-map
                # references must be present in THIS rule's own data
                uses.extend(_reference_uses(parent_rule, rml_mapping, only_subject_map=True))

    return uses


def collect_references(
    rule: RMLRule,
    rml_mapping: RMLMapping,
    only_subject_map: bool = False,
) -> set[str]:
    """Return all source-column references needed to materialize *rule*."""
    return {ref for ref, _ in _reference_uses(rule, rml_mapping, only_subject_map)}


def null_tolerant_references(
    rule: RMLRule,
    rml_mapping: RMLMapping,
    only_subject_map: bool = False,
) -> set[str]:
    """
    The references among collect_references(rule, ...) that only a null test
    (rml-fn:isNull, rml-fn:isNotNull) reads, as the reference of its input
    value map, directly or within another function. A record whose value of
    one of them is missing is kept, so that the test can see it: load_data
    gives them None there. Any other use of a reference (a term, a template, a
    join condition, another function) drops the records where it is missing.
    """
    tolerant: set[str] = set()
    required: set[str] = set()
    for ref, null_test in _reference_uses(rule, rml_mapping, only_subject_map):
        (tolerant if null_test else required).add(ref)
    return tolerant - required


def collect_parent_references_in_join_conditions(
    join_conditions: list[JoinCondition],
    rml_mapping: RMLMapping | None = None,
) -> set[str]:
    """
    Return the set of parent references used in the given join conditions.

    For each JoinCondition(child_value=..., parent_value=...), this returns
    {parent_value}.
    """
    refs: set[str] = set()

    for jc in join_conditions:
        refs.update(join_side_references(jc.parent_value, jc.parent_type, rml_mapping))

    return refs