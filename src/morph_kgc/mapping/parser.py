"""
Orchestrates loading, normalization, RMLMapping construction,
and partitioning of RML 1.2 mapping rules.
"""

__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

import json

from typing import Optional

from collections import defaultdict

from ..constants import *
from ..utils import *
from ..source.relational import get_rdb_reference_datatype
from .model import (
    RMLMapping,
    RMLRule,
    LogicalSource,
    TermMap,
    JoinCondition,
    HTTPAPIEntry,
    HTTPAPIHeader,
)
from ..functions.model import FNMLExecution, InputBinding, ValueBinding
from .normalizer import normalize_mapping_graph, validate_mapping, mark_record_blank_nodes, get_triples_maps
from .formats.rml import parse_rml_file, normalize_rml_file_graph, uses_legacy_vocabulary, csv_dialect
from .formats.r2rml import r2rml_to_rml
from .formats.yarrrml import load_yarrrml
from .partitioner import MappingPartitioner

LOGGER = logging.getLogger(LOGGING_NAMESPACE)

##############################################################################
# Public entry point
##############################################################################

def retrieve_mappings(config) -> RMLMapping:
    """
    Parse all mapping files defined in *config* and return the processed
    mapping representation.

    Returns
    -------
    RMLMapping
        An :class:`~mapping.model.RMLMapping` instance containing typed
        :class:`~mapping.model.RMLRule` objects, plus the
        :class:`~functions.model.FNMLExecution` registry and the
        :class:`~mapping.model.HTTPAPIEntry` list.
    """
    parser = MappingParser(config)
    start = time.time()
    rml_mapping = parser.parse_mappings()
    LOGGER.info(f'Mappings processed in {get_delta_time(start)} seconds.')
    return rml_mapping


##############################################################################
########################   RML PARSING QUERIES   #############################
##############################################################################

# The rules of the mapping, one row per triples map x predicate-object map x
# predicate map x object map x graph map (x rdf:type). It is the slowest step of
# parsing a large mapping, so it only matches term map nodes and their
# expressions: the logical source (its source, query or table, iterator,
# reference formulation and RML-IO options) and the term types are read from the
# graph afterwards, once per node (see _LogicalSourceReader and _term_type).
#
# A predicate-object map can hold object maps of both kinds, referencing object
# maps and the others, so they are matched by a UNION: two OPTIONALs binding
# the same ?object_map would drop the rows of the second kind.
_RML_PARSING_QUERY = """
    prefix rml: <http://w3id.org/rml/>

    SELECT DISTINCT
        ?triples_map_id ?triples_map_type ?logical_source
        ?subject_map_type ?subject_map_value ?subject_map
        ?predicate_map_type ?predicate_map_value ?predicate_map
        ?object_map_type ?object_map_value ?object_map
        ?lang_datatype ?lang_datatype_map_type ?lang_datatype_map_value
        ?direction_map_type ?direction_map_value
        ?graph_map_type ?graph_map_value ?graph_map

    WHERE {
        ?triples_map_id rml:logicalSource ?logical_source ;
                        a ?triples_map_type .

    # Subject -----------------------------------------------------------------------
        ?triples_map_id rml:subjectMap ?subject_map .
        ?subject_map ?subject_map_type ?subject_map_value .
        FILTER ( ?subject_map_type IN (
            rml:constant, rml:template, rml:reference, rml:functionExecution,
            <RECORD_BLANK_NODE> ) ) .

    # Predicate ---------------------------------------------------------------------
        OPTIONAL {
            ?triples_map_id rml:predicateObjectMap ?_pom .
            ?_pom rml:predicateMap ?predicate_map .
            ?predicate_map ?predicate_map_type ?predicate_map_value .
            FILTER ( ?predicate_map_type IN (
                rml:constant, rml:template, rml:reference, rml:functionExecution ) ) .

    # Object ------------------------------------------------------------------------
            OPTIONAL {
                ?_pom rml:objectMap ?object_map .
                {
                    ?object_map ?object_map_type ?object_map_value .
                    FILTER ( ?object_map_type IN (
                        rml:constant, rml:template, rml:reference,
                        rml:tripleTermMap, rml:functionExecution,
                        <RECORD_BLANK_NODE> ) ) .
                    OPTIONAL {
                        ?object_map ?lang_datatype ?_ld_map .
                        ?_ld_map ?lang_datatype_map_type ?lang_datatype_map_value .
                        FILTER ( ?lang_datatype_map_value !=
                                 <http://www.w3.org/2001/XMLSchema#string> ) .
                        FILTER ( ?lang_datatype_map_type IN (
                            rml:constant, rml:template, rml:reference,
                            rml:functionExecution ) ) .
                        FILTER ( ?lang_datatype IN (
                            rml:languageMap, rml:datatypeMap ) ) .
                    }
                    OPTIONAL {
                        ?object_map rml:directionMap ?_dir_map .
                        ?_dir_map ?direction_map_type ?direction_map_value .
                        FILTER ( ?direction_map_type IN (
                            rml:constant, rml:template, rml:reference ) ) .
                    }
                } UNION {
                    ?object_map rml:parentTriplesMap ?object_map_value .
                    BIND ( rml:parentTriplesMap AS ?object_map_type ) .
                }
            }
            OPTIONAL {
                ?_pom rml:graphMap ?graph_map .
                ?graph_map ?graph_map_type ?graph_map_value .
                FILTER ( ?graph_map_type IN (
                    rml:constant, rml:template, rml:reference,
                    rml:functionExecution, <RECORD_BLANK_NODE> ) ) .
            }
        }
    }
""".replace('<RECORD_BLANK_NODE>', f'<{MORPH_RECORD_BLANK_NODE}>')

_RML_JOIN_CONDITION_PARSING_QUERY = """
    prefix rml: <http://w3id.org/rml/>

    SELECT DISTINCT ?term_map ?join_condition ?child_value ?parent_value ?child_type ?parent_type
    WHERE {
        ?term_map rml:joinCondition ?join_condition .
        # rml:child and rml:parent, or the expression maps rml:childMap and
        # rml:parentMap of RML-Core (a reference, a template, a constant or a
        # function execution of RML-FNML)
        {
            ?join_condition rml:child ?child_value .
            BIND(rml:reference AS ?child_type)
        } UNION {
            ?join_condition rml:childMap ?_child_map .
            ?_child_map ?child_type ?child_value .
            FILTER ( ?child_type IN (
                rml:reference, rml:template, rml:constant, rml:functionExecution ) ) .
        }
        {
            ?join_condition rml:parent ?parent_value .
            BIND(rml:reference AS ?parent_type)
        } UNION {
            ?join_condition rml:parentMap ?_parent_map .
            ?_parent_map ?parent_type ?parent_value .
            FILTER ( ?parent_type IN (
                rml:reference, rml:template, rml:constant, rml:functionExecution ) ) .
        }
    }
"""


##############################################################################
# FNML graph-level translation
##############################################################################

_FNML_FUNCTION_QUERY = """
PREFIX fnml: <http://semweb.mmlab.be/ns/fnml#>
PREFIX rdf:  <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
PREFIX rml:  <http://w3id.org/rml/>
PREFIX rr:   <http://www.w3.org/ns/r2rml#>
PREFIX fno:  <https://w3id.org/function/ontology#>

SELECT *
WHERE {
  ?functionCaller fnml:functionValue [
    rml:predicateObjectMap
      [ rml:predicateMap/rml:constant fno:executes ;
        rml:objectMap/rml:constant    ?functionID ],
      [ rml:predicateMap [ rml:constant ?parameter ] ;
        rml:objectMap   [ ?_objectConnector ?_objectValue ] ]
  ] .
  OPTIONAL { ?_callingOM fnml:functionValue ?_objectValue . }

  # The YARRRML converter emits rr:-namespaced predicates for these
  # structural triples, so parameters in that namespace must be excluded.
  FILTER (!STRSTARTS(str(?parameter), str(rr:)))
  FILTER (?parameter != fno:executes)
  FILTER (?_objectConnector != rml:termType)
  FILTER (?_objectConnector != rdf:type)

  BIND (IF(?_objectConnector = fnml:functionValue, rml:functionExecution, ?_objectConnector) AS ?objectConnector)
  BIND (IF(?_objectConnector = fnml:functionValue, ?_callingOM, ?_objectValue) AS ?objectValue)
}
ORDER BY ?functionCaller ?parameter
"""

_FNML_DELETE_QUERY = """
PREFIX fnml: <http://semweb.mmlab.be/ns/fnml#>
PREFIX rml:  <http://w3id.org/rml/>

DELETE {
  ?functionCaller fnml:functionValue ?functionValue .
  ?functionValue ?functionMap ?POMMaps .
  ?POMMaps ?DeeperMaps ?PredicateAndObjectMaps .
}
WHERE {
  ?functionCaller fnml:functionValue ?functionValue .
  ?functionValue ?functionMap ?POMMaps .
  ?POMMaps ?DeeperMaps ?PredicateAndObjectMaps .
  FILTER (?functionMap != rml:logicalSource)
}
"""

# SPARQL query that extracts all HTTP-API source descriptions from the graph.
_HTTP_API_QUERY = """
PREFIX rml:   <http://w3id.org/rml/>
PREFIX htv:   <http://www.w3.org/2011/http#>
PREFIX rdf:   <http://www.w3.org/1999/02/22-rdf-syntax-ns#>

SELECT DISTINCT ?source ?absolute_path ?field_name ?field_value
WHERE {
  ?source htv:absoluteURI ?absolute_path .

  OPTIONAL {
    ?source htv:headers/rdf:rest*/rdf:first ?headerNode .
    ?headerNode htv:fieldName ?field_name .
    ?headerNode htv:fieldValue ?field_value .
  }
}
"""


def _translate_fnml_to_rml(mapping_graph: rdflib.Graph) -> rdflib.Graph:
    """Translate FNML function mappings to their RML 1.2 equivalents."""
    qres = mapping_graph.query(_FNML_FUNCTION_QUERY)
    prev_caller = prev_fn_id = None
    blank_exec = blanknode_fnmap = None
    inner_fns: dict = {}

    for row in qres:
        if prev_fn_id != row.functionID:
            prev_fn_id = row.functionID
            blanknode_fnmap = rdflib.BNode()
        if prev_caller != row.functionCaller:
            prev_caller = row.functionCaller
            blank_exec = rdflib.BNode()
            # The caller is a blank node whenever the calling term map is
            # written inline, so it is used as returned: wrapping it in URIRef
            # would attach the execution to a node absent from the graph.
            mapping_graph.add((
                row.functionCaller,
                rdflib.term.URIRef(RML_EXECUTION),
                blank_exec,
            ))
        mapping_graph.add((blank_exec, rdflib.URIRef(RML_FUNCTION_MAP), blanknode_fnmap))
        mapping_graph.add((blanknode_fnmap, rdflib.URIRef(RML_CONSTANT), row.functionID))

        blank_input = rdflib.BNode()
        mapping_graph.add((blank_exec, rdflib.term.URIRef(RML_INPUT), blank_input))
        blank_value_map = rdflib.BNode()
        mapping_graph.add((blank_input, rdflib.term.URIRef(RML_VALUE_MAP), blank_value_map))

        # Nested calls are only visible through the BIND-resolved variables,
        # which rewrite fnml:functionValue into rml:functionExecution and point
        # at the object map issuing the inner call.
        if 'functionExecution' in str(row.objectConnector):
            inner_fns[row.objectValue] = blank_value_map
        else:
            mapping_graph.add((blank_value_map, rdflib.term.URIRef(str(row.objectConnector)), row.objectValue))

        blank_pm = rdflib.BNode()
        mapping_graph.add((blank_input, rdflib.URIRef(RML_PARAMETER_MAP), blank_pm))
        mapping_graph.add((blank_pm, rdflib.term.URIRef(RML_CONSTANT), row.parameter))

    for inner_om, outer_bn in inner_fns.items():
        # Also a blank node for an inline object map, hence used as returned.
        inner_blanks = list(mapping_graph.objects(
            inner_om,
            rdflib.term.URIRef(RML_EXECUTION),
        ))
        if inner_blanks:
            mapping_graph.add((
                outer_bn,
                rdflib.term.URIRef(RML_EXECUTION),
                inner_blanks[0],
            ))

    function_values = set(mapping_graph.objects(None, rdflib.URIRef(FNML_FUNCTION_VALUE)))
    mapping_graph.update(_FNML_DELETE_QUERY)
    # The delete query keeps the rml:logicalSource of a function value (its source description may be
    # shared with the calling triples map), and the rml:TriplesMap type a subject map gave it. Left
    # without subject map and predicate-object maps, the node is no triples map: those two links are
    # dropped, so that it is not validated as one.
    for function_value in function_values:
        if (function_value, rdflib.URIRef(RML_SUBJECT_MAP), None) in mapping_graph \
                or (function_value, rdflib.URIRef(RML_PREDICATE_OBJECT_MAP), None) in mapping_graph:
            continue
        mapping_graph.remove((function_value, rdflib.URIRef(RML_LOGICAL_SOURCE), None))
        for triples_map_class in (RML_TRIPLES_MAP_CLASS, RML_NON_ASSERTED_TRIPLES_MAP_CLASS):
            mapping_graph.remove((function_value, rdflib.RDF.type, rdflib.URIRef(triples_map_class)))
    return mapping_graph


##############################################################################
# Row-level helpers for SPARQL result conversion
##############################################################################

def _str_row(row: dict) -> dict[str, Optional[str]]:
    """Convert a SPARQL result binding row to {str_key: str_value | None}."""
    return {str(k): (str(v) if v is not None else None) for k, v in row.items()}


def _req(row: dict[str, Optional[str]], key: str) -> str:
    """Return a required field value, raising clearly if absent."""
    value = row.get(key)
    if value is None:
        raise ValueError(
            f"Required SPARQL binding {key!r} is missing or None in row {row}."
        )
    return value


##############################################################################
# Join-condition helpers
##############################################################################

def _get_join_conditions_dict(join_query_results) -> dict:
    jc_dict: dict = {}
    for jc in join_query_results:
        if jc.term_map not in jc_dict:
            jc_dict[jc.term_map] = {}
        jc_dict[jc.term_map][str(jc.join_condition)] = {
            'child_value':  str(jc.child_value),
            'parent_value': str(jc.parent_value),
            'child_type':   str(jc.child_type),
            'parent_type':  str(jc.parent_type),
        }
    return jc_dict


def _check_join_conditions(mapping_graph: rdflib.Graph, jc_dict: dict) -> None:
    """
    Raise ``ValueError`` for a join condition that the join condition query does
    not read: one without a child or a parent, or whose expression map is of a
    kind not supported. Dropping it would join every record of the child with
    every record of the parent, or evaluate the parent's subject map on the
    child's records.
    """
    read = {join_condition for conditions in jc_dict.values() for join_condition in conditions}
    for term_map, join_condition in mapping_graph.subject_objects(rdflib.URIRef(RML_JOIN_CONDITION)):
        if str(join_condition) in read:
            continue
        triples_maps = sorted(
            str(triples_map)
            for pom in mapping_graph.subjects(rdflib.URIRef(RML_OBJECT_MAP), term_map)
            for triples_map in mapping_graph.subjects(rdflib.URIRef(RML_PREDICATE_OBJECT_MAP), pom)
        ) or [str(term_map)]
        raise ValueError(
            f'A join condition of triples map(s) {", ".join(map(repr, triples_maps))} has no '
            'supported child or parent: give it rml:child and rml:parent, or rml:childMap and '
            'rml:parentMap with an rml:reference, rml:template, rml:constant or '
            'rml:functionExecution.'
        )


def _build_join_conditions(join_dict_entry) -> list[JoinCondition]:
    if not join_dict_entry:
        return []
    return [
        JoinCondition(child_value=v['child_value'], parent_value=v['parent_value'],
                      child_type=v['child_type'], parent_type=v['parent_type'])
        for v in join_dict_entry.values()
    ]


##############################################################################
# Graph → RMLMapping conversion
##############################################################################

def _function_return(mapping_graph, term_map) -> str:
    """
    The output a function-valued term map selects with rml:returnMap
    (rml:return), or '' when it selects none (the first output). PR #419
    """
    return_maps = list(mapping_graph.objects(term_map, rdflib.URIRef(RML_RETURN_MAP)))
    if not return_maps:
        return ""
    if len(return_maps) > 1:
        raise ValueError(
            f"Term map {str(term_map)!r} has {len(return_maps)} rml:returnMap: a "
            "function-valued term map selects a single output of its function."
        )
    output = mapping_graph.value(return_maps[0], rdflib.URIRef(RML_CONSTANT))
    if output is None:
        raise ValueError(
            f"The rml:returnMap of term map {str(term_map)!r} is not constant-valued: "
            "it must name an output of the function, as in `rml:return <output IRI>`."
        )
    return str(output)


def _split_function_executions_by_return(mapping_graph: rdflib.Graph) -> tuple[rdflib.Graph, dict[str, str]]:
    """
    Give every function execution a single output to take its result from.

    rml:return sits on the term maps executing a function (rml:functionExecution),
    not on the execution: an execution executed by term maps selecting different
    outputs is copied, so that each copy is executed by the term maps selecting
    one of them. PR #419

    Returns the graph and, for every copy, the execution of the mapping it was
    copied from, which errors name.
    """
    execution_property = rdflib.URIRef(RML_EXECUTION)
    executions: dict = defaultdict(lambda: defaultdict(list))
    for term_map, execution in list(mapping_graph.subject_objects(execution_property)):
        executions[execution][_function_return(mapping_graph, term_map)].append(term_map)

    origins: dict[str, str] = {}
    for execution, by_return in executions.items():
        # the term maps selecting the first output (in IRI order) keep the execution
        for output in sorted(by_return)[1:]:
            copy = rdflib.BNode()
            origins[str(copy)] = str(execution)
            for predicate, object_ in list(mapping_graph.predicate_objects(execution)):
                mapping_graph.add((copy, predicate, object_))
            for term_map in by_return[output]:
                mapping_graph.remove((term_map, execution_property, execution))
                mapping_graph.add((term_map, execution_property, copy))
    return mapping_graph, origins


def _parse_fnml_execution(
    mapping_graph,
    execution_node,
    cache,
    visiting=None,
):
    if visiting is None:
        visiting = set()

    execution_id = str(execution_node)

    if execution_id in cache:
        return cache[execution_id]

    if execution_id in visiting:
        raise ValueError(
            f"Cyclic FNML execution detected at {execution_id!r}."
        )

    visiting.add(execution_id)

    function_map = mapping_graph.value(
        execution_node,
        rdflib.URIRef(RML_FUNCTION_MAP),
    )
    if function_map is None:
        raise ValueError(
            f"Execution {execution_id!r} has no rml:functionMap."
        )

    function_iri = mapping_graph.value(
        function_map,
        rdflib.URIRef(RML_CONSTANT),
    )
    if function_iri is None:
        raise ValueError(
            f"Execution {execution_id!r} has no function IRI."
        )

    # after _split_function_executions_by_return, every term map executing it
    # selects the same output
    outputs = {
        _function_return(mapping_graph, term_map)
        for term_map in mapping_graph.subjects(rdflib.URIRef(RML_EXECUTION), execution_node)
    }
    if len(outputs) > 1:
        raise ValueError(
            f"Execution {execution_id!r} is executed by term maps selecting different "
            f"outputs (rml:return): {', '.join(sorted(o or '(first output)' for o in outputs))}."
        )

    execution = FNMLExecution(
        execution_id=execution_id,
        function_iri=str(function_iri),
        inputs=[],
        return_iri=outputs.pop() if outputs else "",
    )

    cache[execution_id] = execution

    for input_node in mapping_graph.objects(
        execution_node,
        rdflib.URIRef(RML_INPUT),
    ):
        parameter_map = mapping_graph.value(
            input_node,
            rdflib.URIRef(RML_PARAMETER_MAP),
        )
        if parameter_map is None:
            raise ValueError(
                f"Execution {execution_id!r} has an input "
                "without rml:parameterMap."
            )

        parameter_iri = mapping_graph.value(
            parameter_map,
            rdflib.URIRef(RML_CONSTANT),
        )
        if parameter_iri is None:
            raise ValueError(
                f"Execution {execution_id!r} has a parameter map "
                "without rml:constant."
            )

        input_binding = InputBinding(
            parameter_iri=str(parameter_iri),
            values=[],
        )

        for value_map in mapping_graph.objects(
            input_node,
            rdflib.URIRef(RML_VALUE_MAP),
        ):
            input_binding.values.append(
                _parse_fnml_value_map(
                    mapping_graph,
                    value_map,
                    cache,
                    visiting,
                )
            )

        execution.inputs.append(input_binding)

    visiting.remove(execution_id)
    return execution


def _parse_fnml_value_map(
    mapping_graph,
    value_map,
    cache,
    visiting,
):
    candidates = []

    for map_type in (
        RML_CONSTANT,
        RML_TEMPLATE,
        RML_REFERENCE,
        RML_EXECUTION,
    ):
        for map_value in mapping_graph.objects(
            value_map,
            rdflib.URIRef(map_type),
        ):
            candidates.append((map_type, map_value))

    if len(candidates) != 1:
        raise ValueError(
            f"Expected one value-map predicate for {value_map!r}, "
            f"found {candidates!r}."
        )

    map_type, map_value = candidates[0]

    if map_type == RML_EXECUTION:
        nested_execution = _parse_fnml_execution(
            mapping_graph=mapping_graph,
            execution_node=map_value,
            cache=cache,
            visiting=visiting,
        )

        return ValueBinding(
            map_type=map_type,
            map_value=str(map_value),
            nested_execution=nested_execution,
        )

    term_type = mapping_graph.value(value_map, rdflib.URIRef(RML_TERM_TYPE))
    return ValueBinding(
        map_type=map_type,
        map_value=str(map_value),
        term_type=str(term_type) if term_type is not None else "",
    )


##############################################################################
# RML-IO source options
##############################################################################

_VALID_ENCODINGS = (RML_UTF8, RML_UTF16)
_VALID_COMPRESSIONS = (
    RML_COMPRESSION_NONE, RML_COMPRESSION_GZIP, RML_COMPRESSION_ZIP,
    RML_COMPRESSION_TAR_XZ, RML_COMPRESSION_TAR_GZ,
)


def _get_single_source_option(mapping_graph, nodes, option, valid_values, triples_map_id) -> Optional[str]:
    """The value of a single-valued source option (rml:encoding, rml:compression), checked."""
    values = {str(v) for node in nodes for v in mapping_graph.objects(node, rdflib.URIRef(option))}
    if not values:
        return None
    if len(values) > 1:
        raise ValueError(
            f'The logical source of triples map {triples_map_id} has several values for '
            f'<{option}>: {sorted(values)}. Give exactly one.'
        )
    value = values.pop()
    if value not in valid_values:
        raise ValueError(
            f'The logical source of triples map {triples_map_id} has the unsupported value '
            f'{value!r} for <{option}>. Supported values: {", ".join(valid_values)}.'
        )
    return value


def _get_logical_source_options(mapping_graph, logical_source_node, triples_map_id) -> dict[str, str]:
    """
    The RML-IO options of a logical source, as the LogicalSource fields they fill:

    - ``rml:null``, ``rml:encoding`` and ``rml:compression`` of its source
      description (``formats/rml.py`` moves them to the logical source when it
      replaces a path description by its path; other descriptions keep them);
    - the ``rml:namespace`` declarations of an ``rml:XPathReferenceFormulation``
      given as a resource of its own: the source is then read as XPath;
    - the CSVW dialect of a ``csvw:Table`` source (``formats/rml.py`` links it
      to the logical source).

    Options that are absent are left out of the dict.
    """
    options: dict[str, str] = {}
    if logical_source_node is None:
        return options

    nodes = [logical_source_node] + [
        source for source in mapping_graph.objects(logical_source_node, rdflib.URIRef(RML_SOURCE))
        if not isinstance(source, rdflib.Literal)
    ]

    null_values = {str(v) for node in nodes for v in mapping_graph.objects(node, rdflib.URIRef(RML_NULL))}
    if null_values:
        options['null_values'] = json.dumps(sorted(null_values))
    encoding = _get_single_source_option(mapping_graph, nodes, RML_ENCODING, _VALID_ENCODINGS, triples_map_id)
    if encoding:
        options['encoding'] = encoding
    compression = _get_single_source_option(
        mapping_graph, nodes, RML_COMPRESSION, _VALID_COMPRESSIONS, triples_map_id)
    if compression:
        options['compression'] = compression
    dialect = csv_dialect(mapping_graph, nodes, triples_map_id)  # of a csvw:Table source
    if dialect:
        options['csv_dialect'] = dialect

    reference_formulation = mapping_graph.value(logical_source_node, rdflib.URIRef(RML_REFERENCE_FORMULATION))
    if reference_formulation is not None and reference_formulation != rdflib.URIRef(RML_XPATH):
        declarations = list(mapping_graph.objects(reference_formulation, rdflib.URIRef(RML_NAMESPACE_PROPERTY)))
        is_xpath = (reference_formulation, rdflib.RDF.type,
                    rdflib.URIRef(RML_XPATH_REFERENCE_FORMULATION_CLASS)) in mapping_graph
        if is_xpath or declarations:
            options['reference_formulation'] = RML_XPATH
        namespaces: dict[str, str] = {}
        for declaration in declarations:
            prefix = mapping_graph.value(declaration, rdflib.URIRef(RML_NAMESPACE_PREFIX))
            url = mapping_graph.value(declaration, rdflib.URIRef(RML_NAMESPACE_URL))
            if prefix is None or url is None:
                raise ValueError(
                    f'An rml:namespace of the reference formulation of triples map {triples_map_id} '
                    f'lacks rml:namespacePrefix or rml:namespaceURL.'
                )
            if namespaces.get(str(prefix), str(url)) != str(url):
                raise ValueError(
                    f'The reference formulation of triples map {triples_map_id} declares the namespace '
                    f'prefix {str(prefix)!r} twice, with different URLs.'
                )
            namespaces[str(prefix)] = str(url)
        if namespaces:
            options['xpath_namespaces'] = json.dumps(namespaces, sort_keys=True)

    return options


def _get_logical_source_descriptions(mapping_graph, logical_source_node, triples_map_id) -> list[dict]:
    """
    The descriptions of a logical source, as the LogicalSource fields they fill
    (but ``config_section_name`` and ``format_``): one per value of its source,
    iterator and reference formulation (there is normally one of each).

    Its source is its ``rml:query`` when it has one (an ``rml:source`` next to
    it names the database or the files the query reads, it is not read on its
    own), else its ``rml:source`` or ``rml:tableName``. The ``sd:name`` of an
    in-memory source is written ``{name}``.
    """
    queries = sorted(str(q) for q in mapping_graph.objects(logical_source_node, rdflib.URIRef(RML_QUERY)))
    if queries:
        sources = [(RML_QUERY, query) for query in queries]
    else:
        sources = []
        for value_type in (RML_SOURCE, RML_TABLE_NAME):
            for value in mapping_graph.objects(logical_source_node, rdflib.URIRef(value_type)):
                in_memory_name = mapping_graph.value(value, rdflib.URIRef(SD_NAME))
                sources.append((value_type, f'{{{in_memory_name}}}' if in_memory_name is not None else str(value)))
        sources.sort()
    if not sources:
        raise ValueError(
            f'The logical source of triples map {triples_map_id!r} has no rml:source, '
            f'rml:query or rml:tableName.'
        )

    options = _get_logical_source_options(mapping_graph, logical_source_node, triples_map_id)
    iterators = sorted(
        str(i) for i in mapping_graph.objects(logical_source_node, rdflib.URIRef(RML_ITERATOR))) or [None]
    reference_formulations = [options['reference_formulation']] if 'reference_formulation' in options else (
        sorted(str(r) for r in mapping_graph.objects(
            logical_source_node, rdflib.URIRef(RML_REFERENCE_FORMULATION))) or [None])

    return [
        {
            'value_type': value_type,
            'value': value,
            'iterator': iterator,
            'reference_formulation': reference_formulation,
            'null_values': options.get('null_values'),
            'encoding': options.get('encoding'),
            'compression': options.get('compression'),
            'xpath_namespaces': options.get('xpath_namespaces'),
            'csv_dialect': options.get('csv_dialect'),
        }
        for value_type, value in sources
        for iterator in iterators
        for reference_formulation in reference_formulations
    ]


def _graph_to_rml_mapping(
    mapping_graph: rdflib.Graph,
    section_name: str,
) -> RMLMapping:
    """
    Convert a normalized rdflib mapping graph directly to an RMLMapping.

    All three result sets (RML rules, FNML entries, HTTP-API entries) are
    built as typed dataclass instances.
    """
    mapping_graph, execution_origins = _split_function_executions_by_return(mapping_graph)
    rml_qr  = mapping_graph.query(_RML_PARSING_QUERY)
    join_qr = mapping_graph.query(_RML_JOIN_CONDITION_PARSING_QUERY)

    jc_dict = _get_join_conditions_dict(join_qr)
    _check_join_conditions(mapping_graph, jc_dict)

    # ── RML rules ─────────────────────────────────────────────────────────
    rules: list[RMLRule] = []
    logical_sources: dict = {}  # logical source node -> its descriptions
    term_types: dict = {}  # term map node -> its rml:termType, or None

    def term_type(term_map_node) -> Optional[str]:
        if term_map_node not in term_types:
            value = mapping_graph.value(term_map_node, rdflib.URIRef(RML_TERM_TYPE))
            term_types[term_map_node] = str(value) if value is not None else None
        return term_types[term_map_node]

    for row in rml_qr.bindings:
        s = _str_row(row)
        triples_map_id = _req(s, 'triples_map_id')
        logical_source_node = row.get('logical_source')
        if logical_source_node not in logical_sources:
            logical_sources[logical_source_node] = _get_logical_source_descriptions(
                mapping_graph, logical_source_node, triples_map_id)

        for description in logical_sources[logical_source_node]:
            rules.append(RMLRule(
                triples_map_id   = triples_map_id,
                triples_map_type = _req(s, 'triples_map_type'),
                logical_source=LogicalSource(
                    format_             = '',   # resolved later in _complete_source_types
                    config_section_name = section_name,
                    **description,
                ),
                subject=TermMap(
                    map_type       = _req(s, 'subject_map_type'),
                    map_value      = _req(s, 'subject_map_value'),
                    term_type      = term_type(row.get('subject_map')),
                    join_conditions= _build_join_conditions(
                        jc_dict.get(row.get('subject_map'))
                    ),
                ),
                predicate=TermMap(
                    map_type  = _req(s, 'predicate_map_type'),
                    map_value = _req(s, 'predicate_map_value'),
                    term_type = term_type(row.get('predicate_map')) or RML_IRI,
                ) if s.get('predicate_map_type') else None,
                #  use underscore to avoid using the bare name object which is a Python built-in type
                object_=TermMap(
                    map_type              = _req(s, 'object_map_type'),
                    map_value             = _req(s, 'object_map_value'),
                    term_type             = term_type(row.get('object_map')),
                    join_conditions       = _build_join_conditions(
                        jc_dict.get(row.get('object_map'))
                    ),
                    lang_datatype         = s.get('lang_datatype'),
                    lang_datatype_map_type= s.get('lang_datatype_map_type'),
                    lang_datatype_map_value=s.get('lang_datatype_map_value'),
                    direction_map_type    = s.get('direction_map_type'),
                    direction_map_value   = s.get('direction_map_value'),
                ) if s.get('object_map_type') else None,
                graph=TermMap(
                    map_type  = _req(s, 'graph_map_type'),
                    map_value = _req(s, 'graph_map_value'),
                    term_type = term_type(row.get('graph_map')) or RML_IRI,
                ) if s.get('graph_map_type') else None,
            ))

    # ── FNML executions ───────────────────────────────────────────────────
    # The execution registry holds the (possibly nested) FNMLExecution objects.
    fnml_executions: dict[str, FNMLExecution] = {}

    for execution_node in set(
        mapping_graph.subjects(
            rdflib.URIRef(RML_FUNCTION_MAP),
            None,
        )
    ):
        _parse_fnml_execution(
            mapping_graph=mapping_graph,
            execution_node=execution_node,
            cache=fnml_executions,
        )

    # ── HTTP-API entries ──────────────────────────────────────────────────
    http_api_map: dict[tuple[str, str], list[tuple[str | None, str | None]]] = defaultdict(list)

    for row in mapping_graph.query(_HTTP_API_QUERY).bindings:
        s = _str_row(row)
        source = _req(s, "source")
        absolute_path = _req(s, "absolute_path")
        field_name = s.get("field_name")
        field_value = s.get("field_value")

        http_api_map[(source, absolute_path)].append((field_name, field_value))

    http_api_entries: list[HTTPAPIEntry] = []
    for (source, absolute_path), pairs in http_api_map.items():
        headers = [
            HTTPAPIHeader(field_name=fn, field_value=fv)
            for fn, fv in pairs
            if fn is not None and fv is not None
        ]
        http_api_entries.append(
            HTTPAPIEntry(
                source=source,
                absolute_path=absolute_path,
                headers=headers,
            )
        )

    return RMLMapping(
        rules=rules,
        fnml_executions=fnml_executions,
        http_api_entries=http_api_entries,
        execution_origins=execution_origins,
    )


##############################################################################
# Rule identity helpers
##############################################################################

def _get_term_map_identity(term_map: Optional[TermMap]) -> Optional[tuple]:
    """
    Hashable identity of a term map.

    Every attribute that can make two term maps yield different RDF terms is
    part of the identity: two object maps over the same reference but with
    distinct language tags, datatypes, base directions or join conditions are
    different term maps and must not be considered equal.

    Join conditions are conjunctive, so their order carries no meaning: they
    are sorted to keep the identity stable regardless of the order in which
    the SPARQL parsing queries returned them.
    """
    if term_map is None:
        return None

    return (
        term_map.map_type,
        term_map.map_value,
        term_map.term_type,
        term_map.lang_datatype,
        term_map.lang_datatype_map_type,
        term_map.lang_datatype_map_value,
        term_map.direction_map_type,
        term_map.direction_map_value,
        tuple(sorted(
            (jc.child_type, jc.child_value, jc.parent_type, jc.parent_value)
            for jc in term_map.join_conditions
        )),
    )


def _get_logical_source_identity(logical_source: LogicalSource) -> tuple:
    """
    Hashable identity of a logical source.

    ``format_`` is left out: it is still empty at deduplication time and is
    derived from the remaining attributes later in ``_complete_source_types``.
    ``config_section_name`` is part of the identity because the same logical
    source declared under two config sections can resolve to different data
    (e.g. a different database or file path).
    """
    return (
        logical_source.config_section_name,
        logical_source.value_type,
        logical_source.value,
        logical_source.iterator,
        logical_source.reference_formulation,
        *_get_logical_source_options_identity(logical_source),
    )


def _get_logical_source_options_identity(logical_source: LogicalSource) -> tuple:
    """The RML-IO options of a logical source, which change the data read from it."""
    return (
        logical_source.null_values,
        logical_source.encoding,
        logical_source.compression,
        logical_source.xpath_namespaces,
        logical_source.csv_dialect,
    )


##############################################################################
# Identifier helpers
##############################################################################

def _is_delimited_identifier(identifier: str) -> bool:
    return len(identifier) > 2 and identifier[0] == '"' and identifier[-1] == '"'


def _get_undelimited_identifier(identifier: str) -> str:
    return identifier[1:-1] if _is_delimited_identifier(identifier) else identifier


def _get_valid_template_identifiers(template: str) -> str:
    return template.replace('{"', '{').replace('"}', '}')


def _depends_only_on(term_map: Optional[TermMap], references: set) -> bool:
    """
    Whether the term map is a template or a reference whose references are all
    among *references*, so that rows with the same values of them give the same
    term, and a row with an empty one gives none. Anything else (a constant, a
    function execution, a blank node without expression) is not known to.
    """
    if term_map is None:
        return False
    if term_map.map_type == RML_TEMPLATE:
        template_references = get_references_in_template(term_map.map_value)
        return bool(template_references) and set(template_references) <= references
    if term_map.map_type == RML_REFERENCE:
        return term_map.map_value in references
    return False


def _is_constant_or_depends_only_on(term_map: Optional[TermMap], references: set) -> bool:
    if term_map is None:
        return True
    return term_map.map_type == RML_CONSTANT or _depends_only_on(term_map, references)


##############################################################################
# MappingParser
##############################################################################

class MappingParser:

    def __init__(self, config):
        self.rml_mapping = RMLMapping()
        self.config = config
        # mapping file -> whether it uses the legacy RML or the R2RML vocabulary
        self.legacy_mapping_files: dict[str, bool] = {}
        # the triples maps of the mapping graphs of all the data source sections
        self.triples_maps: set[str] = set()

    def __str__(self):
        return str([str(r) for r in self.rml_mapping.rules])

    def __len__(self):
        return len(self.rml_mapping)

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    def parse_mappings(self) -> RMLMapping:
        self._load_and_parse_all_sources()
        self._preprocess_mappings()
        self._infer_datatypes()
        self.validate_mappings()
        LOGGER.info(f'{len(self.rml_mapping)} mapping rules retrieved.')
        if not self.rml_mapping.rules:
            if self.triples_maps:
                # validate_mapping rejects the triples maps that give no rules
                # (no logical source or subject map), so this is not expected
                raise ValueError(
                    f'The triples maps {", ".join(map(repr, sorted(self.triples_maps)))} '
                    'give no mapping rules. Check their logical sources and subject maps.'
                )
            # empty mapping files, YARRRML documents without mappings: nothing
            # to partition nor to materialize
            LOGGER.warning(
                'The mappings of the configuration (data source sections '
                f'{", ".join(map(repr, self.config.get_data_sources_sections())) or "none"}) '
                'give no mapping rules: the knowledge graph is empty.'
            )
            return self.rml_mapping
        MappingPartitioner(self.rml_mapping, self.config).partition_mappings()
        return self.rml_mapping

    # ------------------------------------------------------------------
    # Internal – loading
    # ------------------------------------------------------------------

    def _load_and_parse_all_sources(self):
        for section_name in self.config.get_data_sources_sections():
            partial = self._parse_data_source_mapping_files(section_name)
            self.rml_mapping.rules.extend(partial.rules)
            self.rml_mapping.fnml_executions.update(partial.fnml_executions)
            self.rml_mapping.http_api_entries.extend(partial.http_api_entries)
            self.rml_mapping.execution_origins.update(partial.execution_origins)

    def _parse_data_source_mapping_files(self, section_name: str) -> RMLMapping:
        g, declaring_files = self._load_mapping_graph(section_name)
        g = r2rml_to_rml(g)
        g = normalize_mapping_graph(g)
        g = _translate_fnml_to_rml(g)
        g = mark_record_blank_nodes(g)
        g = validate_mapping(g)
        self.triples_maps.update(str(triples_map) for triples_map in get_triples_maps(g))
        mapping = _graph_to_rml_mapping(g, section_name)
        # The files declaring each triples map, which the reconciliation report
        # names (a triples map may be declared across several files of the section).
        for rule in mapping.rules:
            rule.mapping_files = "\n".join(sorted(declaring_files.get(rule.triples_map_id, ())))
            # rml:baseIRI of the triples map (RML-Core)
            base_iri = g.value(rdflib.URIRef(rule.triples_map_id), rdflib.URIRef(RML_BASE_IRI))
            if base_iri is not None:
                rule.base_iri = str(base_iri)
        return mapping

    def _load_mapping_graph(self, section_name: str) -> tuple[rdflib.Graph, dict[str, set[str]]]:
        """
        The merged graph of the mapping files of *section_name*, and the files
        each of its subjects (its triples maps among them) is declared in.
        """
        g = rdflib.Graph()
        declaring_files: dict[str, set[str]] = {}
        # rdflib normalizes the lexical form of typed literals it parses
        # ("1.50"^^xsd:double becomes "1.5", "+12"^^xsd:integer becomes "12"),
        # but a constant term gives the literal written in the mapping (Y7)
        normalize_literals = rdflib.NORMALIZE_LITERALS
        rdflib.NORMALIZE_LITERALS = False
        try:
            for f in self.config.get_mappings_files(section_name):
                if f.endswith(('.yarrrml', '.yml', '.yaml')):
                    file_graph = load_yarrrml(f)
                    self.legacy_mapping_files[f] = uses_legacy_vocabulary(file_graph)
                else:
                    file_graph = parse_rml_file(f)
                    # decided before the legacy predicates are rewritten
                    self.legacy_mapping_files[f] = uses_legacy_vocabulary(file_graph)
                    file_graph = normalize_rml_file_graph(file_graph, f)
                for subject in set(file_graph.subjects()):
                    declaring_files.setdefault(str(subject), set()).add(f)
                g += file_graph
        finally:
            rdflib.NORMALIZE_LITERALS = normalize_literals
        return g, declaring_files

    # ------------------------------------------------------------------
    # Internal – preprocessing
    # ------------------------------------------------------------------

    def _preprocess_mappings(self):
        self._drop_duplicates()
        self._complete_rml_source_with_config_file_paths()
        self._complete_source_types()
        self._remove_delimiters_from_mappings()
        # before the self-join removal, which copies the subject map of the
        # parent, key included
        self._assign_record_blank_node_keys()
        self._remove_self_joins_no_condition()

    def _drop_duplicates(self):
        """
        Drop rules that are duplicates of an earlier rule, keeping the first
        occurrence of each.

        Two rules are duplicates only when their triples map, logical source
        and every term map are identical. Anything less than the full term map
        identity would discard rules that generate different triples, and,
        since the surviving rule is whichever the SPARQL parsing query returned
        first, would do so unpredictably.
        """
        seen: set[tuple] = set()
        unique: list[RMLRule] = []
        for rule in self.rml_mapping.rules:
            key = (
                rule.triples_map_id,
                rule.triples_map_type,
                _get_logical_source_identity(rule.logical_source),
                _get_term_map_identity(rule.subject),
                _get_term_map_identity(rule.predicate),
                _get_term_map_identity(rule.object_),
                _get_term_map_identity(rule.graph),
            )
            if key not in seen:
                seen.add(key)
                unique.append(rule)
        self.rml_mapping.rules = unique

    def _complete_rml_source_with_config_file_paths(self):
        for section in self.config.get_data_sources_sections():
            if self.config.has_file_path(section):
                fp = self.config.get_file_path(section)
                for rule in self.rml_mapping.rules:
                    if rule.logical_source.config_section_name == section:
                        rule.logical_source.value_type  = RML_SOURCE
                        rule.logical_source.value = fp

    def _complete_source_types(self):
        # A logical source whose value is the request described with htv:
        # properties is an HTTP API, whatever its reference formulation: the
        # formulation says how the response is read, not where it comes from.
        http_api_sources = {entry.source for entry in self.rml_mapping.http_api_entries}

        for rule in self.rml_mapping.rules:
            section  = rule.logical_source.config_section_name
            ls       = rule.logical_source
            ref_form = ls.reference_formulation

            if str(ls.value) in http_api_sources:
                ls.format_ = HTTPAPI
            elif self.config.has_db_url(section):
                if ref_form and 'SQL' in ref_form.upper():
                    ls.format_ = RDB
                elif ref_form and any(x in ref_form.upper() for x in ('CYPHER', 'GQL')):
                    ls.format_ = PGDB
                else:
                    ls.format_ = RDB
            elif getattr(ls, 'value_type', '') == RML_QUERY:
                ls.format_ = CSV
            elif ls.format_.startswith('{') and ls.value.endswith('}'):
                ls.format_ = PYTHON_SOURCE
            else:
                ext = os.path.splitext(str(ls.value))[1][1:].strip()
                if ref_form and GEOPARQUET in ref_form.upper():
                    ls.format_ = GEOPARQUET
                elif ext.upper() in FILE_SOURCE_TYPES:
                    ls.format_ = ext.upper()
                elif ref_form:
                    ls.format_ = ref_form.replace(RML_NAMESPACE, '').upper()
                else:
                    raise Exception(
                        f'No source type could be determined for rule '
                        f'{rule.triples_map_id}.'
                    )

    def _remove_delimiters_from_mappings(self):
        for rule in self.rml_mapping.rules:
            ls = rule.logical_source
            if getattr(ls, 'value_type', '') == RML_TABLE_NAME:
                ls.value = _get_undelimited_identifier(ls.value)

            if rule.subject.map_type == RML_TEMPLATE:
                rule.subject.map_value = _get_valid_template_identifiers(rule.subject.map_value)
            elif rule.subject.map_type == RML_REFERENCE:
                rule.subject.map_value = _get_undelimited_identifier(rule.subject.map_value)

            if rule.object_ and rule.object_.map_type == RML_TEMPLATE:
                rule.object_.map_value = _get_valid_template_identifiers(rule.object_.map_value)
            elif rule.object_ and rule.object_.map_type == RML_REFERENCE:
                rule.object_.map_value = _get_undelimited_identifier(rule.object_.map_value)

    def _remove_self_joins_no_condition(self):
        for rule in self.rml_mapping.rules:
            if rule.object_ and rule.object_.map_type == RML_PARENT_TRIPLES_MAP:
                parent_rules = [
                    r for r in self.rml_mapping.rules
                    if r.triples_map_id == rule.object_.map_value
                ]
                if not parent_rules:
                    continue
                if len({_get_logical_source_identity(r.logical_source) for r in parent_rules}) > 1:
                    # several sources (or iterators...) of the parent: the
                    # referencing object map joins the records of all of them
                    continue
                parent = parent_rules[0]
                if rule.logical_source.value != parent.logical_source.value:
                    continue
                if str(rule.logical_source.iterator) != str(parent.logical_source.iterator):
                    continue
                if _get_logical_source_options_identity(rule.logical_source) != \
                        _get_logical_source_options_identity(parent.logical_source):
                    continue

                jcs    = rule.object_.join_conditions
                remove = all(jc.child_value == jc.parent_value and jc.child_type == jc.parent_type == RML_REFERENCE
                             for jc in jcs) if jcs else True
                if remove and jcs:
                    # Joining each row with itself only is right when all the rows that
                    # share the join values give the same parent subject, or give the
                    # same child subject, predicate and graph; otherwise a row is joined
                    # with every row with the same join values (RMLTC0033a).
                    join_references = {jc.child_value for jc in jcs}
                    remove = _depends_only_on(parent.subject, join_references) or (
                        _depends_only_on(rule.subject, join_references)
                        and _is_constant_or_depends_only_on(rule.predicate, join_references)
                        and _is_constant_or_depends_only_on(rule.graph, join_references)
                    )
                if remove and jcs:
                    rule.object_.map_type        = parent.subject.map_type
                    rule.object_.map_value       = parent.subject.map_value
                    rule.object_.term_type       = parent.subject.term_type
                    rule.object_.join_conditions = []

    def _assign_record_blank_node_keys(self):
        """
        Replace the value of every blank-node term map without expression (the
        term map node, see ``mark_record_blank_nodes``) by a short key, unique
        in the mapping for each term map and triples map: its blank nodes are
        labelled with that key and the position of the record, so that those of
        different term maps never share a label, nor those of a term map node
        shared by several triples maps, whose records are different (ENG-2).
        The rules of a triples map (one per predicate-object map) share its
        keys, and so do the referencing object maps evaluating the subject map
        of their parent (the parent's rule, or a copy of it made afterwards by
        ``_remove_self_joins_no_condition``).
        """
        term_maps = [
            (rule.triples_map_id, term_map)
            for rule in self.rml_mapping.rules
            for term_map in (rule.subject, rule.object_, rule.graph)
            if term_map is not None and term_map.map_type == MORPH_RECORD_BLANK_NODE
        ]
        keys = {
            identity: str(key)
            for key, identity in enumerate(sorted({(tm.map_value, tm_id) for tm_id, tm in term_maps}))
        }
        for triples_map_id, term_map in term_maps:
            term_map.map_value = keys[(term_map.map_value, triples_map_id)]

    def _infer_datatypes(self):
        """
        Infer XSD datatypes for object maps that carry no explicit datatype:
        the natural datatype of JSON integers (RML-Core), and, when
        `infer_sql_datatypes` is enabled, those of RDB columns.
        """
        self._infer_json_datatypes()

        if not self.config.infer_sql_datatypes:
            return

        # inspect the schema of each table only once
        columns_cache: dict = {}

        for rule in self.rml_mapping.rules:
            if rule.logical_source.format_ != RDB:
                continue
            if rule.object_ is None:
                continue
            if rule.object_.term_type != RML_LITERAL:
                continue  # datatypes only apply to literals
            if rule.object_.lang_datatype is not None:
                continue  # already has an explicit lang/datatype annotation
            if rule.object_.map_type == RML_REFERENCE:
                inferred = get_rdb_reference_datatype(
                    self.config,
                    rule.logical_source,
                    rule.object_.map_value,
                    columns_cache,
                )
                # xsd:string is the datatype of simple literals in RDF 1.1,
                # annotating it explicitly would be redundant
                if inferred and inferred != XSD_STRING:
                    rule.object_.lang_datatype           = RML_DATATYPE_MAP
                    rule.object_.lang_datatype_map_type  = RML_CONSTANT
                    rule.object_.lang_datatype_map_value = inferred

    def _infer_json_datatypes(self):
        """
        Give the natural datatype of RML-Core to the literal references of JSON
        sources whose values are all JSON integers: xsd:integer ("10", not
        "10.0"). Only for mappings written in the vocabulary of the W3C
        KG-Construct CG: the references of legacy RML and R2RML mappings give
        simple literals. The datatype is decided per reference, not per value:
        one value of the reference in the source that is not an integer gives
        simple literals for all of them. Values that are dropped as missing (the
        ``rml:null`` values of the source and the ``na_values`` of the
        configuration) give no literal, so they do not count.
        """
        from jsonpath import JSONPath
        from ..source.file import load_json_source, json_reference_values

        candidates = defaultdict(list)  # (source, iterator) -> rules
        for rule in self.rml_mapping.rules:
            if rule.logical_source.format_ not in JSON or rule.logical_source.value_type != RML_SOURCE:
                continue
            if rule.object_ is None or rule.object_.term_type != RML_LITERAL:
                continue
            if rule.object_.lang_datatype is not None or rule.object_.map_type != RML_REFERENCE:
                continue
            files = [f for f in (rule.mapping_files or '').split('\n') if f]
            if not files or any(self.legacy_mapping_files.get(f, False) for f in files):
                continue
            candidates[(str(rule.logical_source.value), str(rule.logical_source.iterator),
                        rule.logical_source.encoding, rule.logical_source.compression,
                        rule.logical_source.null_values)].append(rule)

        # each JSON source is parsed once, and the values of each reference are
        # looked at on their own: read together, a record missing one reference
        # would be left out for all of them, so a reference matching nothing
        # would hide the integers of the others, and the values of a reference
        # in the records left out (a JSON string, say) would go unseen
        for rules in candidates.values():
            try:
                records = JSONPath(rules[0].logical_source.iterator).parse(load_json_source(rules[0]))
            except Exception:
                continue
            # the values that load_data drops as missing, compared as it does, as strings;
            # None (a reference without value) still counts: it turns integers into floats
            missing = set(self.config.na_values or [])
            if rules[0].logical_source.null_values:
                missing.update(json.loads(rules[0].logical_source.null_values))
            is_integer: dict[str, bool] = {}
            for rule in rules:
                reference = rule.object_.map_value
                if reference not in is_integer:
                    try:
                        values = json_reference_values(records, reference)
                    except Exception:
                        values = []
                    values = [value for value in values if value is None or str(value) not in missing]
                    # bool is a subclass of int, but JSON true is not an integer
                    is_integer[reference] = bool(values) and all(type(value) is int for value in values)
                if is_integer[reference]:
                    rule.object_.lang_datatype           = RML_DATATYPE_MAP
                    rule.object_.lang_datatype_map_type  = RML_CONSTANT
                    rule.object_.lang_datatype_map_value = XSD_INTEGER

    def validate_mappings(self):
        """
        Validate cross-source uniqueness of triples map identifiers.

        A triples map ID may appear in multiple rules of the *same* data
        source (one row per predicate-object map), but MUST NOT appear in
        more than one data source section.

        Also checks FNML integrity: every ``rml:functionExecution`` reference
        in a subject or object map must resolve to an execution of the
        mapping's FNML execution registry.
        """
        seen: dict[str, str] = {}  # triples_map_id → logical_source.name

        for rule in self.rml_mapping.rules:
            tid = rule.triples_map_id
            src = rule.logical_source.config_section_name
            if tid in seen and seen[tid] != src:
                raise Exception(
                    f'Triples map {tid!r} appears in more than one data source '
                    f'({seen[tid]!r} and {src!r}). Each triples map must belong '
                    f'to exactly one data source.'
                )
            seen[tid] = src

        known_executions = set(self.rml_mapping.fnml_executions)
        for rule in self.rml_mapping.rules:
            for label, tm in (('subject', rule.subject), ('object', rule.object_)):
                if tm and tm.map_type == RML_EXECUTION:
                    if tm.map_value not in known_executions:
                        raise Exception(
                            f'Triples map {rule.triples_map_id!r} references unknown '
                            f'function execution {tm.map_value!r} in {label} map.'
                        )

        self._validate_triple_term_maps()
        self._validate_direction_maps()
        self._validate_function_returns()
        self._validate_record_blank_nodes()

    def _validate_function_returns(self):
        """
        Check that the output each function execution selects (rml:return) is
        one its function declares, before any data is read. A function that is
        unknown here (or declares no output) is left to execution. PR #419
        """
        from ..functions.registry import FunctionRegistry

        executions = self.rml_mapping.fnml_executions
        origins = self.rml_mapping.execution_origins
        for execution in executions.values():
            if not execution.return_iri:
                continue
            registered = FunctionRegistry.try_get(execution.function_iri, self.config)
            if registered is None:
                continue
            # the error names the execution of the mapping (not the copy made for
            # its rml:return) and the triples maps executing it, ENG-7
            execution_id = origins.get(execution.execution_id, execution.execution_id)
            try:
                registered.output_position(execution.return_iri, execution_id)
            except ValueError as error:
                triples_maps = sorted(self._triples_maps_executing(execution.execution_id))
                raise ValueError(
                    f'{error} It is executed in triples map(s) {", ".join(map(repr, triples_maps))}.'
                ) from None

    def _triples_maps_executing(self, execution_id: str) -> set[str]:
        """The triples maps with a term map executing *execution_id*, directly or nested."""
        executions = self.rml_mapping.fnml_executions

        def executes(top_execution_id: str, visited: set) -> bool:
            if top_execution_id == execution_id:
                return True
            execution = executions.get(top_execution_id)
            if execution is None or top_execution_id in visited:
                return False
            visited.add(top_execution_id)
            return any(
                value.nested_execution is not None
                and executes(value.nested_execution.execution_id, visited)
                for input_binding in execution.inputs for value in input_binding.values
            )

        return {
            rule.triples_map_id
            for rule in self.rml_mapping.rules
            for term_map in (rule.subject, rule.predicate, rule.object_, rule.graph)
            if term_map is not None and term_map.map_type == RML_EXECUTION
            and executes(term_map.map_value, set())
        }

    def _validate_record_blank_nodes(self):
        """
        A blank-node term map without expression gives a new blank node for
        every record of the logical source, the same one in every rule of the
        triples map: the record is identified by its position in the source, so
        the source must give its records in a stable order. Files and in-memory
        data do; database tables and queries, rml:query views and HTTP APIs
        do not.
        """
        for rule in self.rml_mapping.rules:
            if not any(
                term_map is not None and term_map.map_type == MORPH_RECORD_BLANK_NODE
                for term_map in (rule.subject, rule.object_, rule.graph)
            ):
                continue
            logical_source = rule.logical_source
            if logical_source.value_type != RML_QUERY and (
                logical_source.format_ in FILE_SOURCE_TYPES
                or logical_source.format_ in IN_MEMORY_TYPES
            ):
                continue
            raise ValueError(
                f'Triples map {rule.triples_map_id!r} has a blank-node term map without '
                f'expression (rml:termType rml:BlankNode alone), which generates a new '
                f'blank node for every record, but its logical source (data source '
                f'{logical_source.config_section_name!r}) has no stable record order: '
                f'only files and in-memory data are supported. Give the term map a '
                f'template or a reference that identifies the record.'
            )

    def _validate_triple_term_maps(self):
        """
        Check the RML 1.2 rules on ``rml:tripleTermMap`` that hold for the
        mapping as a whole: every reference resolves, and the directed graph of
        references across all triples maps is acyclic. A cycle would describe a
        triple term that contains itself.
        """
        known_triples_maps = {rule.triples_map_id for rule in self.rml_mapping.rules}
        references: dict[str, set[str]] = defaultdict(set)

        for rule in self.rml_mapping.rules:
            object_map = rule.object_
            if object_map is None or object_map.map_type != RML_TRIPLE_TERM_MAP:
                continue
            if object_map.map_value not in known_triples_maps:
                raise Exception(
                    f'Triples map {rule.triples_map_id!r} has an rml:tripleTermMap '
                    f'pointing to unknown triples map {object_map.map_value!r}.'
                )
            references[rule.triples_map_id].add(object_map.map_value)

        visiting: list[str] = []
        visited: set[str] = set()

        def walk(triples_map_id: str):
            if triples_map_id in visiting:
                cycle = ' -> '.join(visiting[visiting.index(triples_map_id):] + [triples_map_id])
                raise Exception(
                    f'The rml:tripleTermMap references of the mapping form a cycle: '
                    f'{cycle}. This graph must be acyclic.'
                )
            if triples_map_id in visited:
                return
            visiting.append(triples_map_id)
            for referenced in references[triples_map_id]:
                walk(referenced)
            visiting.pop()
            visited.add(triples_map_id)

        for triples_map_id in list(references):
            walk(triples_map_id)

    def _validate_direction_maps(self):
        """
        Check the RML 1.2 rules on base directions: a direction is only
        meaningful next to a language, and a constant one must be a direction
        token that RDF 1.2 defines. Reference- and template-valued direction
        maps are checked per row while the terms are materialized.
        """
        for rule in self.rml_mapping.rules:
            object_map = rule.object_
            if object_map is None or object_map.direction_map_type is None:
                continue

            if object_map.lang_datatype != RML_LANGUAGE_MAP:
                raise Exception(
                    f'The object map of triples map {rule.triples_map_id!r} has a base '
                    f'direction but no language. rml:directionMap and rml:direction '
                    f'require rml:languageMap or rml:language on the same object map.'
                )

            if (
                object_map.direction_map_type == RML_CONSTANT
                and object_map.direction_map_value not in VALID_DIRECTIONS
            ):
                raise Exception(
                    f'Invalid base direction {object_map.direction_map_value!r} in triples '
                    f'map {rule.triples_map_id!r}. A direction must be one of '
                    f'{" or ".join(VALID_DIRECTIONS)}.'
                )
