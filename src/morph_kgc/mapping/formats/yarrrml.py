__author__ = "Julián Arenas-Guerrero"
__credits__ = ["Julián Arenas-Guerrero"]

__license__ = "Apache-2.0"
__maintainer__ = "Julián Arenas-Guerrero"
__email__ = "arenas.guerrero.julian@outlook.com"


import logging
import rdflib

from ruamel.yaml import YAML
from ruamel.yaml.constructor import SafeConstructor
from copy import deepcopy
import json
from pathlib import Path
import re
from urllib.parse import quote, urlparse

from ...constants import *
from .rml import normalize_rml_file_graph


LOGGER = logging.getLogger(LOGGING_NAMESPACE)


# dictionary mapping reference formulations in YARRRML to RML
REFERENCE_FORMULATION_DICT = {
    'csv': RML_CSV,
    'jsonpath': RML_JSONPATH,
    'xpath': RML_XPATH,
    'cypher': RML_CYPHER,
    'sql2008': RML_SQL2008,
    # the reference formulations of YARRRML 2 for a query or a table of a database (PR #419)
    'sql2008query': RML_SQL2008,
    'sql2008table': RML_SQL2008,
    'geoparquet': RML_GEOPARQUET,
    'shapefile': RML_SHP
}

# an external reference, optionally escaped as `$(\_name)`
YARRRML_EXTERNAL_REFERENCE = re.compile(r'\$\((\\?)_([^)]*)\)')

# IRI schemes that a YARRRML value may spell out in full. Values that expand from a prefix are
# recognized as IRIs by `_PrefixedIRI` instead, so this only needs the schemes commonly written
# out by hand: anything else stays a literal, as YARRRML requires `~iri` to force an IRI.
WRITTEN_OUT_IRI_SCHEMES = ('http://', 'https://', 'ftp://', 'ftps://')

# built-in function used to only generate a term when a condition holds: grel:controls_if gives
# grel:any_true when grel:bool_b is true, and no term otherwise (#330)
GREL_CONTROLS_IF = f'{GREL_NAMESPACE}controls_if'
GREL_BOOL_B = f'{GREL_NAMESPACE}bool_b'
GREL_ANY_TRUE = f'{GREL_NAMESPACE}any_true'


class _PrefixedIRI(str):
    """A value that came from expanding a YARRRML prefix, and is therefore known to be an IRI.

    YARRRML gives no other way of telling an IRI apart from a literal that happens to contain a
    colon, so the information is kept on the string itself when the prefix is expanded.
    """


def _as_list(yarrrml_value):
    # YARRRML allows most values to be given either on their own or as a list of them
    if yarrrml_value is None:
        return []
    return yarrrml_value if type(yarrrml_value) is list else [yarrrml_value]


def _escape_rml_template(constant_string):
    # curly braces delimit references in an RML template but are literal characters in YARRRML,
    # so they have to be escaped when crossing over
    return constant_string.replace('\\', '\\\\').replace('{', '\\{').replace('}', '\\}')


def _yarrrml_references(yarrrml_template):
    """
    The `$(...)` of a YARRRML template, as (start, end, reference) tuples; the
    reference is None for an escaped `\\$(`, which is the constant string `$(`.
    A reference ends at the `)` that balances its `(`, so it may hold
    parentheses, e.g. the JSONPath filter of
    `$(MetaData[?(@.Variable.Id==357)].Nombre)` or the column of
    `$(Price (EUR))`. When they do not balance, the first `)` ends it.
    """
    # the `)` that balances each `(`, and the first `)` from each position on
    closing, open_parentheses = {}, []
    next_closing = [-1] * (len(yarrrml_template) + 1)
    escaped = set()
    for match in re.finditer(r'\\.', yarrrml_template):
        escaped.add(match.start() + 1)
    for i, character in enumerate(yarrrml_template):
        if i in escaped:
            continue
        if character == '(':
            open_parentheses.append(i)
        elif character == ')' and open_parentheses:
            closing[open_parentheses.pop()] = i
    for i in range(len(yarrrml_template) - 1, -1, -1):
        next_closing[i] = i if yarrrml_template[i] == ')' and i not in escaped else next_closing[i + 1]

    position = 0
    while True:
        start = yarrrml_template.find('$(', position)
        if start < 0:
            return
        if start in escaped:
            yield start - 1, start + 2, None
            position = start + 2
            continue

        end = closing.get(start + 1, next_closing[start + 2])
        if end < 0:
            # a `$(` that is never closed is constant text
            position = start + 2
            continue
        yield start, end + 1, yarrrml_template[start + 2:end]
        position = end + 1


def _single_reference(yarrrml_template):
    """The reference of a YARRRML template made up of exactly one reference and nothing else, or None."""
    references = list(_yarrrml_references(yarrrml_template))
    if len(references) == 1:
        start, end, reference = references[0]
        if start == 0 and end == len(yarrrml_template):
            return reference
    return None


def _template_to_rml(yarrrml_template):
    rml_template = ''

    constant_ini_pos = 0
    for start, end, reference in _yarrrml_references(yarrrml_template):
        rml_template += _escape_rml_template(yarrrml_template[constant_ini_pos:start])
        if reference is None:
            # an escaped `$(` does not start a reference, it is the constant string `$(`
            rml_template += '$('
        else:
            rml_template += f'{{{reference}}}'
        constant_ini_pos = end

    # final constant string
    rml_template += _escape_rml_template(yarrrml_template[constant_ini_pos:])

    return rml_template


def _has_reference(yarrrml_template):
    # escaped `$(` are matched as well, they are constant strings and not references
    return any(reference is not None for _, _, reference in _yarrrml_references(yarrrml_template))


def _add_source(mapping_graph, source, source_bnode):
    if 'access' in source:
        mapping_graph.add((source_bnode, rdflib.term.URIRef(RML_SOURCE), rdflib.term.Literal(source['access'])))
    if 'query' in source:
        mapping_graph.add((source_bnode, rdflib.term.URIRef(RML_QUERY), rdflib.term.Literal(source['query'])))
    if 'table' in source:
        mapping_graph.add((source_bnode, rdflib.term.URIRef(RML_TABLE_NAME), rdflib.term.Literal(source['table'])))
    if 'iterator' in source:
        mapping_graph.add((source_bnode, rdflib.term.URIRef(RML_ITERATOR), rdflib.term.Literal(source['iterator'])))
    if 'referenceFormulation' in source:
        reference_formulation = str(source['referenceFormulation'])
        if reference_formulation.lower() not in REFERENCE_FORMULATION_DICT:
            raise ValueError(f'Found an invalid reference formulation `{reference_formulation}` in YARRRML mapping. '
                             f'Valid reference formulations are: {", ".join(sorted(REFERENCE_FORMULATION_DICT))}.')
        mapping_graph.add((source_bnode, rdflib.term.URIRef(RML_REFERENCE_FORMULATION),
                           rdflib.term.URIRef(REFERENCE_FORMULATION_DICT[reference_formulation.lower()])))

    return mapping_graph


def _is_iri(yarrrml_template):
    if re.search(r'\s', yarrrml_template):
        # whitespace is not allowed in an IRI, so this is a literal that only happens to start
        # with something that looks like a prefix or a scheme
        return False
    # a value that expanded from a prefix is an IRI, and so is one that spells out its scheme
    return isinstance(yarrrml_template, _PrefixedIRI) or yarrrml_template.startswith(WRITTEN_OUT_IRI_SCHEMES)


def _add_template(mapping_graph, term_map_bnode, yarrrml_template, constant_is_iri=False):
    if isinstance(yarrrml_template, bool):
        # the lexical form of an xsd:boolean, and not Python's True or False
        yarrrml_template = 'true' if yarrrml_template else 'false'
    if not isinstance(yarrrml_template, str):
        # YAML gives numbers and booleans their Python type, but a term map value is always a string
        yarrrml_template = str(yarrrml_template)

    single_reference = _single_reference(yarrrml_template)
    if single_reference is not None:
        # a YARRRML template may be composed of simply one reference
        # in that case the YARRRML template corresponds to an RML reference
        mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_REFERENCE), rdflib.term.Literal(single_reference)))
    elif _has_reference(yarrrml_template):
        rml_template = _template_to_rml(yarrrml_template)
        mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_TEMPLATE), rdflib.term.Literal(rml_template)))
    elif 'a' == yarrrml_template:
        mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_CONSTANT), rdflib.term.URIRef(RDF_TYPE)))
    else:
        # a YARRRML template may have 0 references
        # in that case the YARRRML template corresponds to an RML constant
        constant = yarrrml_template.replace('\\$(', '$(')
        # subjects, predicates and graphs are never literals, objects are unless they are IRIs
        if constant_is_iri or _is_iri(yarrrml_template):
            mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_CONSTANT), rdflib.term.URIRef(constant)))
        else:
            mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_CONSTANT), rdflib.term.Literal(constant)))

    return mapping_graph


# the short keys of YARRRML, which are the same key as the long one. They only apply to the keys
# that structure a document, never to data written by the user (PR #419)
_ROOT_KEY_ALIASES = {
    'mapping': 'mappings', 'm': 'mappings', 'source': 'sources',
    'author': 'authors', 'a': 'authors', 'target': 'targets', 't': 'targets',
}
_KEY_ALIASES = {
    'mapping': 'mappings', 'm': 'mappings', 'source': 'sources',
    'subject': 'subjects', 's': 'subjects', 'predicateobject': 'predicateobjects',
    'po': 'predicateobjects', 'predicate': 'predicates', 'p': 'predicates',
    'inversepredicate': 'inversepredicates', 'i': 'inversepredicates',
    'object': 'objects', 'o': 'objects', 'graph': 'graphs', 'g': 'graphs',
    'fn': 'function', 'f': 'function', 'pms': 'parameters', 'pm': 'parameter',
    'v': 'value', 'conditions': 'condition', 'c': 'condition', 'target': 'targets', 't': 'targets',
}
_SOURCE_KEY_ALIASES = {'nullValue': 'nullValues'}
# keys whose values are data written by the user: their keys are names, such as the prefix `s` of an
# XML namespace, and not keys of YARRRML
_DATA_KEYS = ('prefixes', 'external', 'authors', 'targets', 'namespaces', 'credentials')


def _normalize_keys(yarrrml_dict, aliases):
    result = {}
    for key, item in yarrrml_dict.items():
        normalized = aliases.get(key, key)
        if normalized in result:
            LOGGER.warning(f'YARRRML uses both a key and a shortcut for `{normalized}`, the last value is used.')
        result[normalized] = item
    return result


def _normalize_source_key_names(source):
    if isinstance(source, list):
        return [_normalize_source_key_names(item) for item in source]
    if isinstance(source, dict):
        # the values of a source, such as its namespaces or credentials, are data
        return _normalize_keys(source, _SOURCE_KEY_ALIASES)
    return source


def _normalize_structure_key_names(value):
    if isinstance(value, list):
        return [_normalize_structure_key_names(item) for item in value]
    if not isinstance(value, dict):
        return value

    result = {}
    for key, item in _normalize_keys(value, _KEY_ALIASES).items():
        if key == 'sources':
            result[key] = _normalize_source_key_names(item)
        elif key in _DATA_KEYS:
            result[key] = item
        else:
            result[key] = _normalize_structure_key_names(item)
    return result


def _normalize_yarrrml_key_names(document):
    result = {}
    for key, item in _normalize_keys(document, _ROOT_KEY_ALIASES).items():
        if key == 'mappings':
            if item is None:
                # an empty `mappings` key is a document without mappings (see load_yarrrml)
                item = {}
            if not isinstance(item, dict):
                raise ValueError('YARRRML mappings must be a YAML mapping.')
            result[key] = {name: _normalize_structure_key_names(mapping) for name, mapping in item.items()}
        elif key == 'sources' and isinstance(item, dict):
            result[key] = {name: _normalize_source_key_names(source) for name, source in item.items()}
        else:
            # prefixes, external, authors, targets, base and ruleBase are data
            result[key] = item
    return result


# ── Unknown keys ─────────────────────────────────────────────────────────────

# the keys of each position of a YARRRML document (after the short keys are replaced by their long
# key): those of YARRRML 2, of its extensions (remote files, Web of Things, views) and of older
# Morph-KGC documents (external, query, table, queryFormulation, the type, language and datatype of a
# predicate-object combination). YARRRML 2: a processor SHOULD warn about any other key (PR #419)
_ROOT_KEYS = frozenset({'prefixes', 'base', 'ruleBase', 'sources', 'targets', 'mappings', 'authors', 'external'})
_SOURCE_KEYS = frozenset({
    'access', 'type', 'referenceFormulation', 'iterator', 'delimiter', 'encoding', 'compression', 'nullValues',
    'root', 'namespaces', 'credentials', 'query', 'table', 'queryFormulation',
    'viewOn', 'fields', 'leftJoin', 'innerJoin', 'annotations', 'contentType', 'operationType', 'security',
})
_MAPPING_KEYS = frozenset({'sources', 'subjects', 'predicateobjects', 'graphs', 'condition', 'base'})
_PREDICATE_OBJECT_KEYS = frozenset({'predicates', 'objects', 'graphs', 'inversepredicates', 'condition', 'type',
                                    'language', 'datatype', 'targets'})
# a subject, predicate, object, graph, datatype or language, also one with a function
_TERM_KEYS = frozenset({'value', 'type', 'datatype', 'language', 'function', 'parameters', 'return', 'condition',
                        'targets', 'mappings'})
# a function of a condition
_FUNCTION_KEYS = frozenset({'function', 'parameters', 'return'})
_PARAMETER_KEYS = frozenset({'parameter', 'value', 'type', 'from'})


def _warn_unknown_keys(document):
    """Warn about every key that neither YARRRML 2 nor an extension defines, as the key is ignored."""

    def check(value, keys, where):
        for key in value:
            if key not in keys:
                LOGGER.warning(f'Found the unknown key `{key}` {where}, it is ignored.')

    def source(value, where):
        if isinstance(value, list):
            for item in value:
                source(item, where)
        elif isinstance(value, dict):
            check(value, _SOURCE_KEYS, where)

    def parameters(value, label):
        for parameter in _as_list(value):
            if isinstance(parameter, dict):
                check(parameter, _PARAMETER_KEYS, f'in a function parameter of {label}')
                term(parameter.get('value'), label)
            elif isinstance(parameter, list):
                for item in parameter[1:]:
                    term(item, label)

    def condition(value, label):
        for item in _as_list(value):
            if isinstance(item, dict):
                check(item, _FUNCTION_KEYS, f'in a condition of {label}')
                parameters(item.get('parameters'), label)
            elif isinstance(item, list):
                for expression in item:
                    term(expression, label)

    def term(value, label, position='term'):
        if isinstance(value, list):
            for item in value:
                term(item, label, position)
        elif isinstance(value, dict):
            check(value, _TERM_KEYS, f'in the {"function" if "function" in value else position} of {label}')
            parameters(value.get('parameters'), label)
            condition(value.get('condition'), label)
            for key in ('datatype', 'language'):
                if isinstance(value.get(key), dict):
                    term(value[key], label, key)

    check(document, _ROOT_KEYS, 'at the root of the YARRRML document')
    if isinstance(document.get('sources'), dict):
        for name, value in document['sources'].items():
            source(value, f'in the YARRRML source `{name}`')
    for name, mapping in (document.get('mappings') or {}).items():
        if not isinstance(mapping, dict):
            continue
        label = f'the YARRRML mapping `{name}`'
        check(mapping, _MAPPING_KEYS, f'in {label}')
        source(mapping.get('sources'), f'in a source of {label}')
        condition(mapping.get('condition'), label)
        for key, position in (('subjects', 'subject'), ('graphs', 'graph')):
            term(mapping.get(key), label, position)
        for po in _as_list(mapping.get('predicateobjects')):
            if isinstance(po, dict):
                check(po, _PREDICATE_OBJECT_KEYS, f'in a predicate-object combination of {label}')
                condition(po.get('condition'), label)
                for key, position in (('predicates', 'predicate'), ('inversepredicates', 'predicate'),
                                      ('objects', 'object'), ('graphs', 'graph')):
                    term(po.get(key), label, position)
                for key in ('datatype', 'language'):
                    if isinstance(po.get(key), dict):
                        term(po[key], label, key)
            elif isinstance(po, list):
                term(po, label)


def _add_default_prefixes(mappings):
    default_prefixes = {
        'rml': RML_NAMESPACE,
        'fno': FNO_NAMESPACE,
        'xsd': XSD_NAMESPACE,
        'rdfs': RDFS_NAMESPACE,
        'as': 'https://www.w3.org/ns/activitystreams#',
        'csvw': 'http://www.w3.org/ns/csvw#',
        'dcat': 'http://www.w3.org/ns/dcat#',
        'dqv': 'http://www.w3.org/ns/dqv#',
        'duv': 'https://www.w3.org/ns/duv#',
        'grddl': 'http://www.w3.org/2003/g/data-view#',
        'jsonld': 'http://www.w3.org/ns/json-ld#',
        'ldp': 'http://www.w3.org/ns/ldp#',
        'ma': 'http://www.w3.org/ns/ma-ont#',
        'oa': 'http://www.w3.org/ns/oa#',
        'odrl': 'http://www.w3.org/ns/odrl/2/',
        'org': 'http://www.w3.org/ns/org#',
        'owl': 'http://www.w3.org/2002/07/owl#',
        'prov': 'http://www.w3.org/ns/prov#',
        'qb': 'http://purl.org/linked-data/cube#',
        'rdf': 'http://www.w3.org/1999/02/22-rdf-syntax-ns#',
        'rdfa': 'http://www.w3.org/ns/rdfa#',
        'rif': 'http://www.w3.org/2007/rif#',
        'rr': 'http://www.w3.org/ns/r2rml#',
        'sd': 'http://www.w3.org/ns/sparql-service-description#',
        'skos': 'http://www.w3.org/2004/02/skos/core#',
        'skosxl': 'http://www.w3.org/2008/05/skos-xl#',
        'ssn': 'http://www.w3.org/ns/ssn/',
        'sosa': 'http://www.w3.org/ns/sosa/',
        'time': 'http://www.w3.org/2006/time#',
        'void': 'http://rdfs.org/ns/void#',
        'wdr': 'http://www.w3.org/2007/05/powder#',
        'wdrs': 'http://www.w3.org/2007/05/powder-s#',
        'xhv': 'http://www.w3.org/1999/xhtml/vocab#',
        'xml': 'http://www.w3.org/XML/1998/namespace',
        'cc': 'http://creativecommons.org/ns#',
        'ctag': 'http://commontag.org/ns#',
        'dc': 'http://purl.org/dc/terms/',
        'dcterms': 'http://purl.org/dc/terms/',
        'dc11': 'http://purl.org/dc/elements/1.1/',
        'foaf': 'http://xmlns.com/foaf/0.1/',
        'gr': 'http://purl.org/goodrelations/v1#',
        'ical': 'http://www.w3.org/2002/12/cal/icaltzd#',
        'og': 'http://ogp.me/ns#',
        'rev': 'http://purl.org/stuff/rev#',
        'sioc': 'http://rdfs.org/sioc/ns#',
        'v': 'http://rdf.data-vocabulary.org/#',
        'vcard': 'http://www.w3.org/2006/vcard/ns#',
        'schema': 'http://schema.org/'
    }
    # the prefixes declared in the mapping take precedence over the default ones
    mappings['prefixes'] = {**default_prefixes, **mappings['prefixes']} if 'prefixes' in mappings else default_prefixes

    return mappings


def _replace_yarrrml_external_references(mappings, external_references):
    if type(mappings) is dict:
        for key, value in mappings.items():
            mappings[key] = _replace_yarrrml_external_references(value, external_references)
    elif type(mappings) is list:
        for i, value in enumerate(mappings):
            mappings[i] = _replace_yarrrml_external_references(value, external_references)
    elif type(mappings) is str:
        for external_references_key, external_references_value in external_references.items():
            if mappings == f'$(_{external_references_key})':
                # the whole value is an external reference, keep the type it was given in YAML
                return external_references_value

        def _replace_external_reference(external_reference):
            escaped, external_references_key = external_reference.group(1), external_reference.group(2)
            if escaped:
                # comply with example 110 in YARRRML spec
                return f'$(_{external_references_key})'
            elif external_references_key in external_references:
                return str(external_references[external_references_key])
            return external_reference.group(0)

        # external references can also be embedded in a template, e.g. `http://$(_host)/$(id)`
        mappings = YARRRML_EXTERNAL_REFERENCE.sub(_replace_external_reference, mappings)

    return mappings


def _expand_prefix(yarrrml_value, prefixes):
    # `type` and not `isinstance`, an already expanded value must not be expanded again
    if type(yarrrml_value) is not str or re.search(r'\s', yarrrml_value.split('(')[0]):
        # a prefixed name never has whitespace in it, so a value that does is a literal that only
        # happens to start with something that looks like a prefix. An inline function is a
        # prefixed name too, its arguments are what may have whitespace inside the parenthesis.
        return yarrrml_value

    for prefix_key, prefix_value in prefixes.items():
        if yarrrml_value.startswith(f'{prefix_key}:'):
            # only the leading prefix is expanded, the rest of the value is left untouched. The
            # prefixed names within the arguments of an inline function are expanded when the
            # inline function is parsed, in `_normalize_function_parameters`.
            return _PrefixedIRI(f'{prefix_value}{yarrrml_value[len(prefix_key) + 1:]}')

    return yarrrml_value


def _expand_prefixes_in_yarrrml_templates(mappings, prefixes):
    if type(mappings) is dict:
        for key, value in mappings.items():
            mappings[key] = _expand_prefixes_in_yarrrml_templates(value, prefixes)
    elif type(mappings) is list:
        for i, value in enumerate(mappings):
            mappings[i] = _expand_prefixes_in_yarrrml_templates(value, prefixes)
    else:
        mappings = _expand_prefix(mappings, prefixes)

    return mappings


def _expand_source_shortcut(source_value):
    if type(source_value) is list:
        if '~' in source_value[0]:
            access, reference_formulation = source_value[0].split('~')
            source_value_dict = {'access': access, 'referenceFormulation': reference_formulation}
        else:
            source_value_dict = {'access': source_value[0]}

        if len(source_value) == 2:
            source_value_dict['iterator'] = source_value[1]

        return source_value_dict
    return source_value


def _normalize_property_in_mapping(mappings, property):
    # expand list of the property (e.g. sources, subjects) inside a mapping with independent mappings for each property
    for mapping_key, mapping_value in mappings['mappings'].copy().items():
        if property in mapping_value and type(mapping_value[property]) is list:
            for i, property_value in enumerate(mapping_value[property]):
                # a deep copy, otherwise the expanded mappings share their nested values and
                # normalizing one of them corrupts its siblings
                aux_mapping_value = deepcopy(mapping_value)
                aux_mapping_value[property] = property_value
                mappings['mappings'][f'{mapping_key}_-_-_{property}{i}'] = aux_mapping_value
            mappings['mappings'].pop(mapping_key)

    return mappings


def _normalize_property_in_predicateobjects(mappings, property):
    # expand list of the property (e.g. predicate, objects, graphs) inside a preicateobject with independent mappings for each property
    for mapping_key, mapping_value in mappings['mappings'].copy().items():
        if 'predicateobjects' in mapping_value and property in mapping_value['predicateobjects']:
            if type(mapping_value['predicateobjects'][property]) is list:
                for i, property_value in enumerate(mapping_value['predicateobjects'][property]):
                    # a deep copy, otherwise the expanded mappings share their nested values and
                    # normalizing one of them corrupts its siblings
                    aux_mapping_value = deepcopy(mapping_value)
                    aux_mapping_value['predicateobjects'][property] = property_value
                    mappings['mappings'][f'{mapping_key}_-_-_{property}{i}'] = aux_mapping_value
                mappings['mappings'].pop(mapping_key)

    return mappings


def _yarrrml_condition_parameters(condition):
    # the parameters of a condition can be given as a `[parameter, value]` shortcut or as a
    # `{parameter: ..., value: ...}` dictionary
    for parameter in condition['parameters'] if 'parameters' in condition else []:
        if type(parameter) is dict:
            yield parameter['parameter'], parameter['value']
        else:
            yield parameter[0], parameter[1]


def _term_type(term_map, position):
    """
    The term type that a term map without `type` gives, which has to be written out when its
    value is wrapped in a function, as a function gives literals: subjects, predicates and graphs
    give IRIs; objects give literals for a reference, a function, a language or datatype, or a
    constant that is not an IRI, and IRIs for a template or a constant IRI (`a` included).
    """
    if position != 'objects':
        return 'iri'
    if 'function' in term_map or 'language' in term_map or 'datatype' in term_map:
        return 'literal'
    value = term_map['value']
    if not isinstance(value, str) or _single_reference(value) is not None:
        return 'literal'
    if value == 'a' or _has_reference(value) or _is_iri(value):
        return 'iri'
    return 'literal'


def _apply_value_conditions(term_map, value_conditions, position):
    """
    Wraps a term map in a grel:controls_if function for each condition that is not a join, so that
    the term is only generated when every one of the conditions holds. Conditions are nested, and
    nesting them gives the conjunction of all of them.
    """
    term_type = term_map.get('type', _term_type(term_map, position))
    if 'function' in term_map:
        conditioned_value = {yarrrml_key: term_map[yarrrml_key]
                             for yarrrml_key in ('function', 'parameters', 'return') if yarrrml_key in term_map}
        any_true = {'parameter': GREL_ANY_TRUE, 'value': conditioned_value}
    else:
        conditioned_value = term_map['value']
        # the value map of the input generates the IRI, percent-encoding a template and resolving
        # a relative IRI against the base IRI, as the term map would without the condition
        any_true = {'parameter': GREL_ANY_TRUE, 'value': conditioned_value, 'iri': term_type == 'iri'}

    for value_condition in value_conditions:
        conditioned_value = {
            'function': GREL_CONTROLS_IF,
            'parameters': [any_true, {'parameter': GREL_BOOL_B, 'value': value_condition}]
        }
        any_true = {'parameter': GREL_ANY_TRUE, 'value': conditioned_value}

    # keep the term type, datatype and language of the original term map, replace its value
    conditioned_term_map = {yarrrml_key: yarrrml_value for yarrrml_key, yarrrml_value in term_map.items()
                            if yarrrml_key not in ('condition', 'value', 'function', 'parameters', 'return')}
    if 'type' not in conditioned_term_map and term_type == 'iri':
        # a function gives literals, an IRI has to be written out
        conditioned_term_map['type'] = 'iri'
    conditioned_term_map.update(conditioned_value)

    return conditioned_term_map


def _normalize_conditional_mappings(mappings):
    """
    Normalizes the conditions of the term maps of every mapping. A condition with the `equal`
    function is a join condition and is kept as such (as a list, a join can have several of them).
    Any other condition restricts when the term is generated, and is turned into a
    grel:controls_if function wrapping the value of the term map.
    """
    for mapping_key, mapping_value in mappings['mappings'].items():
        term_maps = []
        if type(mapping_value.get('subjects')) is dict:
            term_maps.append((mapping_value, 'subjects'))
        if 'predicateobjects' in mapping_value:
            predicateobjects = mapping_value['predicateobjects']
            if 'condition' in predicateobjects and type(predicateobjects.get('objects')) is dict:
                # a condition next to `objects` applies to the object term map
                objects = predicateobjects['objects']
                objects['condition'] = _as_list(objects.get('condition')) + _as_list(predicateobjects['condition'])
                predicateobjects.pop('condition')
            for position in ('predicates', 'objects', 'graphs'):
                if type(predicateobjects.get(position)) is dict:
                    term_maps.append((predicateobjects, position))

        for term_map_holder, term_map_key in term_maps:
            term_map = term_map_holder[term_map_key]
            if 'condition' not in term_map:
                continue

            join_conditions, value_conditions = [], []
            for condition in _as_list(term_map['condition']):
                # `equal` is the only condition that is a join, the rest restrict the term
                if type(condition) is dict and condition.get('function') == 'equal':
                    join_conditions.append(condition)
                else:
                    value_conditions.append(condition)

            if value_conditions and ('mapping' in term_map or 'mappings' in term_map):
                raise ValueError(f'Found a condition that is not a join (`equal`) on the referencing object map '
                                 f'of the YARRRML mapping `{mapping_key.split("_-_-_")[0]}`, which only supports '
                                 f'join conditions.')
            if value_conditions:
                term_map = _apply_value_conditions(term_map, value_conditions, term_map_key)
            else:
                term_map = {yarrrml_key: yarrrml_value for yarrrml_key, yarrrml_value in term_map.items()
                            if yarrrml_key != 'condition'}
            if join_conditions:
                term_map['condition'] = join_conditions
            term_map_holder[term_map_key] = term_map

    return mappings


def _split_inline_function_inputs(inline_inputs):
    # split the inputs of an inline function on the commas that are not inside a quoted value
    inputs, input, quote = [], '', None
    for character in inline_inputs:
        if quote:
            quote = None if character == quote else quote
            input += character
        elif character in ('"', "'"):
            quote = character
            input += character
        elif character == ',':
            inputs.append(input)
            input = ''
        else:
            input += character

    if input.strip():
        inputs.append(input)

    return inputs


def _split_inline_function_input(input, inline_function):
    # split an input of an inline function on the first `=` that is not inside a quoted value
    quote = None
    for i, character in enumerate(input):
        if quote:
            quote = None if character == quote else quote
        elif character in ('"', "'"):
            quote = character
        elif character == '=':
            return input[:i].strip(), input[i + 1:].strip()

    raise ValueError(f'Found the input `{input.strip()}` without a value in the inline function '
                     f'`{inline_function}` in YARRRML mapping.')


def _normalize_function_parameters(term_map, prefixes):
    if type(term_map) is dict and 'parameters' in term_map:
        if type(term_map['parameters']) is list:
            for i, parameter in enumerate(term_map['parameters']):
                if type(parameter) is list:
                    term_map['parameters'][i] = {'parameter': parameter[0], 'value': parameter[1]}

                if type(term_map['parameters'][i]['value']) is dict and 'function' in term_map['parameters'][i]['value']:
                    # the value of a parameter can be another function (a composite function)
                    term_map['parameters'][i]['value'] = _normalize_function_parameters(
                        term_map['parameters'][i]['value'], prefixes)
    elif type(term_map) is dict and isinstance(term_map.get('function'), str) and term_map['function'].endswith(')'):
        # inline function examples 99 & 101 YARRRML spec
        inline_function = term_map['function']
        function_id_end_pos = inline_function.find('(')
        function_id = inline_function[:function_id_end_pos].strip()
        # get the parameters by removing the function id and the enclosing parenthesis
        inline_inputs = inline_function[function_id_end_pos + 1:-1]

        inline_parameters = []
        for input in _split_inline_function_inputs(inline_inputs):
            input_parameter, input_value = _split_inline_function_input(input, inline_function)
            # the prefixed names of an inline function are within its arguments, so they are only
            # expanded now, once the arguments have been parsed. A quoted value is a literal and
            # never starts with a prefix, so it is left alone.
            input_parameter, input_value = _expand_prefix(input_parameter, prefixes), _expand_prefix(input_value, prefixes)
            if len(input_value) > 1 and (input_value.startswith('"') and input_value.endswith('"') or
                                         input_value.startswith("'") and input_value.endswith("'")):
                # remove the quotes from the value
                input_value = input_value[1:-1]
            if not input_parameter.startswith('http') and ':' not in input_parameter:
                # the prefix of the parameter is the same as the prefix of the function
                for included_prefix in prefixes.values():
                    if function_id.startswith(included_prefix):
                        input_parameter = included_prefix + input_parameter
                        break
            inline_parameters.append({'parameter': input_parameter, 'value': input_value})

        # final normalized term map
        term_map = {'function': function_id}
        if inline_parameters:
            term_map['parameters'] = inline_parameters

    return term_map


def _normalize_yarrrml_mapping(mappings, prefixes):

    #############################################################################
    ############################ NORMALIZE SOURCES ##############################
    #############################################################################

    # expand sources outside mapping
    if 'sources' in mappings:
        for source_key in mappings['sources']:
            mappings['sources'][source_key] = _expand_source_shortcut(mappings['sources'][source_key])

    # expand sources inside mapping
    for mapping_key, mapping_value in mappings['mappings'].items():
        if 'sources' not in mapping_value:
            raise ValueError(f'Found the mapping `{mapping_key}` without a source in YARRRML mapping.')
        if type(mapping_value['sources']) is list:
            for i, source in enumerate(mapping_value['sources']):
                mapping_value['sources'][i] = _expand_source_shortcut(source)

    # replace sources references with actual sources inside the mapping
    if 'sources' in mappings:
        for mapping_key, mapping_value in mappings['mappings'].items():
            if isinstance(mapping_value['sources'], str):
                mappings['mappings'][mapping_key]['sources'] = mappings['sources'][mapping_value['sources']]
            elif type(mapping_value['sources']) is list:
                for i, source in enumerate(mapping_value['sources']):
                    if isinstance(source, str):
                        mappings['mappings'][mapping_key]['sources'][i] = mappings['sources'][source]
                    elif type(source) is dict and 'access' in source and source['access'] in mappings['sources']:
                        # Handle expanded shortcuts like {'access': 'source_name'}
                        # Replace with the actual source definition
                        mappings['mappings'][mapping_key]['sources'][i] = mappings['sources'][source['access']]
        mappings.pop('sources')


    #############################################################################
    ############################ NORMALIZE TRIPLES MAPS #########################
    #############################################################################

    for property in ['sources', 'subjects', 'predicateobjects']:
        mappings = _normalize_property_in_mapping(mappings, property)

    # predicateobject shortcuts [foaf: firstName, $(firstname)] to dict
    #- [foaf: firstName, $(firstname), xsd: string]
    #- [[foaf: knows, rdfs: label], $(colleague)~iri]
    #- [[foaf: name, rdfs: label], [$(firstname), $(lastname)]]
    #- [foaf: firstName, $(firstname), en~lang]
    for mapping_key, mapping_value in mappings['mappings'].items():
        if 'predicateobjects' in mapping_value:
            predicateobject = mapping_value['predicateobjects']
            if type(predicateobject) is list:
                if len(predicateobject) == 2:
                    predicates, objects = predicateobject
                    predicateobject_dict = {'predicates': predicates, 'objects': objects}
                else:
                    predicates, objects, lang_datatype = predicateobject
                    predicateobject_dict = {'predicates': predicates, 'objects': {'value': objects}}
                    if lang_datatype.endswith('~lang'):
                        predicateobject_dict['objects']['language'] = lang_datatype[:-5]
                    else:
                        predicateobject_dict['objects']['datatype'] = lang_datatype
                mapping_value['predicateobjects'] = predicateobject_dict

    # move graphs in subjects to predicateobjects
    for mapping_key, mapping_value in mappings['mappings'].items():
        if 'graphs' in mapping_value and 'predicateobjects' in mapping_value:
            if 'graphs' in mapping_value['predicateobjects']:
                # there are graphs in the subjects and the predicateobjects
                graphs_subject_list = mapping_value['graphs'] if type(mapping_value['graphs']) is list else [
                    mapping_value['graphs']]
                mapping_value['predicateobjects']['graphs'] = mapping_value['predicateobjects']['graphs'] if type(
                    mapping_value['predicateobjects']['graphs']) is list else [
                    mapping_value['predicateobjects']['graphs']]
                mapping_value['predicateobjects']['graphs'].extend(graphs_subject_list)
            else:
                mapping_value['predicateobjects']['graphs'] = mapping_value['graphs']
            mapping_value.pop('graphs')

    # expand objects: [[$(firstname), en~lang], [$(lastname), nl~lang]] (Example 83 in YARRRML spec)
    for mapping_key, mapping_value in mappings['mappings'].items():
        if 'predicateobjects' in mapping_value and 'objects' in mapping_value['predicateobjects'] and type(mapping_value['predicateobjects']['objects']) is list:
            if type(mapping_value['predicateobjects']['objects'][0]) is list:
                for i, object in enumerate(mapping_value['predicateobjects']['objects']):
                    value, lang_datatype = object
                    if lang_datatype.endswith('~lang'):
                        mapping_value['predicateobjects']['objects'][i] = {'value': value, 'language': lang_datatype[:-5]}
                    else:
                        mapping_value['predicateobjects']['objects'][i] = {'value': value, 'datatype': lang_datatype}

    # lists of predicates, objects and graphs to independent mappings
    for property in ['predicates', 'objects', 'graphs']:
        mappings = _normalize_property_in_predicateobjects(mappings, property)

    # create `value` in objects and expand ~iri ~blanknode ~literal
    for mapping_key, mapping_value in mappings['mappings'].items():
        if 'predicateobjects' in mapping_value:
            if 'subjects' in mapping_value:
                if isinstance(mapping_value['subjects'], str):
                    if mapping_value['subjects'].endswith(('~iri', '~blanknode')):
                        value, termtype = mapping_value['subjects'].split('~')
                        mapping_value['subjects'] = {'value': value, 'type': termtype}
                    else:
                        mapping_value['subjects'] = {'value': mapping_value['subjects']}
            if 'objects' in mapping_value['predicateobjects']:
                if isinstance(mapping_value['predicateobjects']['objects'], str):
                    if mapping_value['predicateobjects']['objects'].endswith(('~iri', '~literal', '~blanknode')):
                        value, termtype = mapping_value['predicateobjects']['objects'].split('~')
                        mapping_value['predicateobjects']['objects'] = {'value': value, 'type': termtype}
                    else:
                        mapping_value['predicateobjects']['objects'] = {'value': mapping_value['predicateobjects']['objects']}
                elif isinstance(mapping_value['predicateobjects']['objects'], bool):
                    # a YAML boolean, its datatype is added below
                    mapping_value['predicateobjects']['objects'] = {'value': mapping_value['predicateobjects']['objects']}

            # type, datatype, language defined in the predicateobject level (example 68 YARRRML spec)
            for property in ['type', 'datatype', 'language']:
                if property in mapping_value['predicateobjects']:
                    mapping_value['predicateobjects']['objects'][property] = mapping_value['predicateobjects'][property]

            # a YAML boolean or number as the value of an object without datatype, language or another
            # term type is an xsd:boolean, xsd:integer or xsd:double literal, as on the YARRRML 2
            # translator. A number has the lexical form that the YAML constructor gives it
            objects = mapping_value['predicateobjects'].get('objects')
            if (type(objects) is dict and 'function' not in objects and 'datatype' not in objects
                    and 'language' not in objects and objects.get('type', 'literal') == 'literal'):
                if isinstance(objects.get('value'), bool):
                    objects['datatype'] = XSD_BOOLEAN
                elif _is_number(objects.get('value')):
                    objects['datatype'] = objects['value'].datatype

    #############################################################################
    ############################ FUNCTIONS ######################################
    #############################################################################
    mappings = _normalize_conditional_mappings(mappings)
    for mapping_key, mapping_value in mappings['mappings'].items():
        if 'subjects' in mapping_value and type(mapping_value['subjects']) is dict and 'function' in mapping_value['subjects']:
            mapping_value['subjects'] = _normalize_function_parameters(mapping_value['subjects'], prefixes)
        if type(mapping_value) is dict and 'predicateobjects' in mapping_value:
            for position in ['predicates', 'objects', 'graphs']:
                term_map = mapping_value['predicateobjects'].get(position)
                if type(term_map) is dict and 'function' in term_map:
                    term_map.update(_normalize_function_parameters(term_map, prefixes))

    #############################################################################
    ############################ INVERSE PREDICATES #############################
    #############################################################################

    for mapping_key, mapping_value in mappings['mappings'].copy().items():
        if 'predicateobjects' in mapping_value:
            if 'inversepredicates' in mapping_value['predicateobjects']:
                # if inversepredicates is not a list make it a list of one element to simplify processing
                inverse_predicates = _as_list(mapping_value['predicateobjects']['inversepredicates'])
                mapping_value['predicateobjects'].pop('inversepredicates')

                for i, inverse_predicate in enumerate(inverse_predicates):
                    inverse_mapping_value = deepcopy(mapping_value)
                    inverse_mapping_value['subjects'] = deepcopy(mapping_value['predicateobjects']['objects'])
                    inverse_mapping_value['predicateobjects'] = {
                        'predicates': inverse_predicate,
                        'objects': deepcopy(mapping_value['subjects'])
                    }
                    # the id must not contain `_-_-_`, an inverse triples map has its own subject map
                    # and is therefore never the target of a referencing object map
                    mappings['mappings'][f'{mapping_key}_inverse{i}'] = inverse_mapping_value

    return mappings


def _translate_yarrrml_function_to_rml(mapping_graph, function, term_map):
    # the datatype, language and term type of the term map are added by the caller, which is also
    # the one that knows the position (subject, predicate, object or graph) the term map is in

    execution_bnode = rdflib.term.BNode()
    mapping_graph.add((term_map, rdflib.term.URIRef(RML_EXECUTION), execution_bnode))

    function_bnode = rdflib.term.BNode()
    mapping_graph.add((execution_bnode, rdflib.term.URIRef(RML_FUNCTION_MAP), function_bnode))
    mapping_graph.add((function_bnode, rdflib.term.URIRef(RML_CONSTANT), rdflib.term.URIRef(function['function'])))

    if 'parameters' in function:
        for i, parameter in enumerate(function['parameters']):
            input_bnode = rdflib.term.BNode()
            mapping_graph.add((execution_bnode, rdflib.term.URIRef(RML_INPUT), input_bnode))

            parameter_bnode = rdflib.term.BNode()
            mapping_graph.add((input_bnode, rdflib.term.URIRef(RML_PARAMETER_MAP), parameter_bnode))

            value_bnode = rdflib.term.BNode()
            mapping_graph.add((input_bnode, rdflib.term.URIRef(RML_VALUE_MAP), value_bnode))

            if type(parameter['value']) is dict and 'function' in parameter['value']:
                # composite function
                mapping_graph.add((parameter_bnode, rdflib.term.URIRef(RML_CONSTANT), rdflib.term.URIRef(parameter['parameter'])))
                mapping_graph = _translate_yarrrml_function_to_rml(mapping_graph, parameter['value'], value_bnode)
            else:
                mapping_graph.add((parameter_bnode, rdflib.term.URIRef(RML_CONSTANT), rdflib.term.URIRef(parameter['parameter'])))
                mapping_graph = _add_template(mapping_graph, value_bnode, parameter['value'])
                if parameter.get('iri'):
                    # the value of a condition on an IRI term map (see _apply_value_conditions)
                    mapping_graph.add((value_bnode, rdflib.term.URIRef(RML_TERM_TYPE), rdflib.term.URIRef(RML_IRI)))

    return mapping_graph


def _reference_in_condition(condition_value):
    # the operands of a join condition are references, e.g. `$(id)`
    single_reference = _single_reference(str(condition_value))
    return single_reference if single_reference is not None else str(condition_value)


def _add_join_conditions(mapping_graph, term_map_bnode, conditions):
    for condition in conditions:
        children, parents = [], []
        for condition_parameter, condition_value in _yarrrml_condition_parameters(condition):
            if condition_parameter == 'str1':
                children.append(condition_value)
            elif condition_parameter == 'str2':
                parents.append(condition_value)

        # a condition can compare several pairs of references, each of them is a join condition of
        # its own, otherwise which child goes with which parent would be lost
        for child, parent in zip(children, parents):
            join_condition_bnode = rdflib.term.BNode()
            mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_JOIN_CONDITION), join_condition_bnode))
            mapping_graph.add((join_condition_bnode, rdflib.term.URIRef(RML_CHILD),
                               rdflib.term.Literal(_reference_in_condition(child))))
            mapping_graph.add((join_condition_bnode, rdflib.term.URIRef(RML_PARENT),
                               rdflib.term.Literal(_reference_in_condition(parent))))

    return mapping_graph


def _parent_triples_maps(yarrrml_mapping, tm_id_to_norm_tm_ids, parent_mapping_id):
    """
    Returns the triples maps a referencing object map has to join with. A mapping is normalized
    into several triples maps, but only the logical source and the subject map of a triples map
    take part in a join. Triples maps that only differ in their predicate-object maps are
    therefore the same join target and just one of them is kept.
    """
    if parent_mapping_id not in tm_id_to_norm_tm_ids:
        raise ValueError(f'Found a reference to the mapping `{parent_mapping_id}`, '
                         f'which does not exist in YARRRML mapping.')

    parent_triples_maps, join_targets = [], set()
    for norm_tm_id in tm_id_to_norm_tm_ids[parent_mapping_id]:
        norm_tm = yarrrml_mapping['mappings'][norm_tm_id]
        join_target = json.dumps([norm_tm.get('sources'), norm_tm.get('subjects')], sort_keys=True, default=str)
        if join_target not in join_targets:
            join_targets.add(join_target)
            parent_triples_maps.append(norm_tm_id)

    return parent_triples_maps


def _translate_yarrrml_to_rml(yarrrml_mapping):
    tm_id_to_norm_tm_ids = {}
    for mapping_id, mapping_value in yarrrml_mapping['mappings'].items():
        if '_-_-_' in mapping_id:
            orig_mapping_id = mapping_id.split('_-_-_')[0]
        else:
            orig_mapping_id = mapping_id

        # a list and not a set, the triples map a referencing object map joins with must not
        # depend on the iteration order of a set
        if orig_mapping_id in tm_id_to_norm_tm_ids:
            tm_id_to_norm_tm_ids[orig_mapping_id].append(mapping_id)
        else:
            tm_id_to_norm_tm_ids[orig_mapping_id] = [mapping_id]

    mapping_graph = rdflib.Graph()

    ########################################################
    ####################### PREFIXES #######################
    ########################################################

    prefixes_dict = yarrrml_mapping['prefixes'] if 'prefixes' in yarrrml_mapping else {}
    for prefix_key, prefix_value in prefixes_dict.items():
        mapping_graph.bind(prefix_key, rdflib.term.URIRef(prefix_value))


    ########################################################
    ####################### MAPPINGS #######################
    ########################################################

    for mapping_id, mapping_value in yarrrml_mapping['mappings'].items():
        triples_map_iri = rdflib.term.URIRef(mapping_id)

        ####################### SOURCES #####################
        source_bnode = rdflib.BNode()
        mapping_graph.add((triples_map_iri, rdflib.term.URIRef(RML_LOGICAL_SOURCE), source_bnode))
        mapping_graph = _add_source(mapping_graph, mapping_value['sources'], source_bnode)

        ####################### SUBJECTS ####################
        if 'subjects' in mapping_value:
            subject_bnode = rdflib.BNode()
            mapping_graph.add((triples_map_iri, rdflib.term.URIRef(RML_SUBJECT_MAP), subject_bnode))
            if isinstance(mapping_value['subjects'], str):
                mapping_graph = _add_template(mapping_graph, subject_bnode, mapping_value['subjects'], constant_is_iri=True)
            elif type(mapping_value['subjects']) is dict:
                if 'function' in mapping_value['subjects']:
                    mapping_graph = _translate_yarrrml_function_to_rml(mapping_graph, mapping_value['subjects'], subject_bnode)
                else:
                    mapping_graph = _add_template(mapping_graph, subject_bnode, mapping_value['subjects']['value'], constant_is_iri=True)

                if 'condition' in mapping_value['subjects']:
                    mapping_graph = _add_join_conditions(mapping_graph, subject_bnode, mapping_value['subjects']['condition'])
                if 'type' in mapping_value['subjects']:
                    if mapping_value['subjects']['type'] == 'iri':
                        mapping_graph.add((subject_bnode, rdflib.term.URIRef(RML_TERM_TYPE), rdflib.term.URIRef(RML_IRI)))
                    elif mapping_value['subjects']['type'] == 'blanknode':
                        mapping_graph.add((subject_bnode, rdflib.term.URIRef(RML_TERM_TYPE), rdflib.term.URIRef(RML_BLANK_NODE)))
                    else:
                        raise ValueError(f"Found an invalid termtype `{mapping_value['subjects']['type']}` in YARRRML mapping.")
        else:
            # without subjects, every record gets a fresh blank node as subject: a subject map with
            # only the term type, as YARRRML 2 gives it, and not one blank node shared by all of
            # the records (PR #419)
            subject_bnode = rdflib.BNode()
            mapping_graph.add((triples_map_iri, rdflib.term.URIRef(RML_SUBJECT_MAP), subject_bnode))
            mapping_graph.add((subject_bnode, rdflib.term.URIRef(RML_TERM_TYPE), rdflib.term.URIRef(RML_BLANK_NODE)))

        ####################### GRAPHS ####################
        if 'graphs' in mapping_value:
            # graphs are moved to the predicate-object maps when there are any, so this is only
            # reached when the mapping has none. rml:graphMap belongs to the subject map, a
            # triples map cannot have one.
            graph_bnode = rdflib.BNode()
            mapping_graph.add((subject_bnode, rdflib.term.URIRef(RML_GRAPH_MAP), graph_bnode))
            mapping_graph = _add_template(mapping_graph, graph_bnode, mapping_value['graphs'], constant_is_iri=True)

        ####################### PREDICATE OBJECTS ############
        if 'predicateobjects' in mapping_value:
            predicateobject_bnode = rdflib.BNode()
            mapping_graph.add((triples_map_iri, rdflib.term.URIRef(RML_PREDICATE_OBJECT_MAP), predicateobject_bnode))

            for position, property in zip(['predicates', 'objects', 'graphs'], [RML_PREDICATE_MAP, RML_OBJECT_MAP, RML_GRAPH_MAP]):
                if position in mapping_value['predicateobjects']:
                    term_map = mapping_value['predicateobjects'][position]
                    # only objects can be literals, predicates and graphs are always IRIs
                    constant_is_iri = position != 'objects'
                    # a term map is usually translated to one RML term map, but a referencing
                    # object map needs one for each triples map it joins with
                    term_map_bnodes = []

                    if isinstance(term_map, str):
                        # template
                        term_map_bnode = rdflib.BNode()
                        mapping_graph.add((predicateobject_bnode, rdflib.term.URIRef(property), term_map_bnode))
                        mapping_graph = _add_template(mapping_graph, term_map_bnode, term_map, constant_is_iri=constant_is_iri)
                        term_map_bnodes.append(term_map_bnode)
                    elif type(term_map) is dict:
                        if 'function' in term_map:
                            term_map_bnode = rdflib.BNode()
                            mapping_graph.add((predicateobject_bnode, rdflib.term.URIRef(property), term_map_bnode))
                            mapping_graph = _translate_yarrrml_function_to_rml(mapping_graph, term_map, term_map_bnode)
                            term_map_bnodes.append(term_map_bnode)
                        elif 'mappings' in term_map:
                            # referencing object map
                            for parent_triples_map in _parent_triples_maps(yarrrml_mapping, tm_id_to_norm_tm_ids, term_map['mappings']):
                                term_map_bnode = rdflib.BNode()
                                mapping_graph.add((predicateobject_bnode, rdflib.term.URIRef(property), term_map_bnode))
                                mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_PARENT_TRIPLES_MAP),
                                                   rdflib.term.URIRef(parent_triples_map)))
                                term_map_bnodes.append(term_map_bnode)
                        else:
                            # object dict
                            term_map_bnode = rdflib.BNode()
                            mapping_graph.add((predicateobject_bnode, rdflib.term.URIRef(property), term_map_bnode))
                            mapping_graph = _add_template(mapping_graph, term_map_bnode, term_map['value'], constant_is_iri=constant_is_iri)
                            term_map_bnodes.append(term_map_bnode)

                        for term_map_bnode in term_map_bnodes:
                            if 'condition' in term_map:
                                mapping_graph = _add_join_conditions(mapping_graph, term_map_bnode, term_map['condition'])
                            if 'language' in term_map:
                                mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_LANGUAGE_SHORTCUT), rdflib.term.Literal(term_map['language'])))
                            elif 'datatype' in term_map:
                                mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_DATATYPE_SHORTCUT), rdflib.term.URIRef(term_map['datatype'])))
                            elif 'type' in term_map:
                                if term_map['type'] == 'iri':
                                    mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_TERM_TYPE), rdflib.term.URIRef(RML_IRI)))
                                elif term_map['type'] == 'literal':
                                    mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_TERM_TYPE), rdflib.term.URIRef(RML_LITERAL)))
                                elif term_map['type'] == 'blanknode':
                                    mapping_graph.add((term_map_bnode, rdflib.term.URIRef(RML_TERM_TYPE), rdflib.term.URIRef(RML_BLANK_NODE)))
                                else:
                                    raise ValueError(f"Found an invalid termtype `{term_map['type']}` in YARRRML mapping.")

    return mapping_graph




##############################################################################
# ── YARRRML 2 translator (PR #419) ──────────────────────────────────────────
##############################################################################

_TERM_TYPES = {
    'iri': RML_IRI, 'literal': RML_LITERAL, 'blank': RML_BLANK_NODE,
    'blanknode': RML_BLANK_NODE, 'uri': RML_URI,
    'unsafeiri': RML_UNSAFE_IRI, 'unsafeuri': RML_UNSAFE_URI,
}
_TERM_TYPE_NAMES = {
    RML_IRI: 'iri', RML_LITERAL: 'literal', RML_BLANK_NODE: 'blanknode', RML_URI: 'uri',
    RML_UNSAFE_IRI: 'unsafeiri', RML_UNSAFE_URI: 'unsafeuri',
}
_IRI_TERM_TYPES = (RML_IRI, RML_URI, RML_UNSAFE_IRI, RML_UNSAFE_URI)

# the reference formulation of a file without referenceFormulation. A file with another extension
# (.parquet, .xlsx, .tsv...) gets none, and Morph-KGC detects its type from the extension
_FILE_FORMULATIONS = {'.csv': 'csv', '.json': 'jsonpath', '.xml': 'xpath'}
_DATABASE_FORMULATIONS = ('sql2008', 'sql2008query', 'sql2008table')
# the values of `type` of a YARRRML source: the files (remotefile is an extension of YARRRML 2) and
# the databases with a JDBC driver in YARRRML 2
_FILE_SOURCE_TYPES = ('localfile', 'remotefile')
_DATABASE_SOURCE_TYPES = ('mysql', 'postgresql', 'mssql', 'oracle', 'db2')
_ENCODINGS = {'utf-8': RML_UTF8, 'utf-16': RML_UTF16}
_COMPRESSIONS = {
    'none': RML_COMPRESSION_NONE, 'gzip': RML_COMPRESSION_GZIP, 'zip': RML_COMPRESSION_ZIP,
    'targz': RML_COMPRESSION_TAR_GZ, 'tar.gz': RML_COMPRESSION_TAR_GZ,
    'tarxz': RML_COMPRESSION_TAR_XZ, 'tar.xz': RML_COMPRESSION_TAR_XZ,
}
_SOURCE_ROOTS = {'mapping': RML_MAPPING_DIRECTORY, 'cwd': RML_CURRENT_WORKING_DIRECTORY}

# the escapes of an expression: inside a reference \( \) \: and \\, outside a reference only \:
# (and \$( for a `$(` that does not start a reference); any other backslash is a character
_REFERENCE_ESCAPE = re.compile(r'\\([\\():])')
_CONSTANT_ESCAPE = re.compile(r'\\(:|\$\()')


def _unescape_reference(reference):
    return _REFERENCE_ESCAPE.sub(r'\1', reference)


def _unescape_constant(constant):
    return _CONSTANT_ESCAPE.sub(r'\1', constant)


def _iri(constant):
    return rdflib.URIRef(constant)


# ── YAML scalars ─────────────────────────────────────────────────────────────

class _NumericLexicalForm(str):
    """A YAML number: its XSD lexical form, with the XSD datatype it gets as a literal."""

    def __new__(cls, lexical_form, datatype):
        value = super().__new__(cls, lexical_form)
        value.datatype = datatype
        return value

    def __getnewargs__(self):
        return str(self), self.datatype


_YAML_DECIMAL_INT = re.compile(r'[-+]?[0-9]+')
_YAML_OCTAL_INT = re.compile(r'0o[0-7]+')
_YAML_HEXADECIMAL_INT = re.compile(r'0x[0-9a-fA-F]+')
_YAML_FLOAT = re.compile(r'[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?')
_YAML_INFINITY = re.compile(r'([-+]?)\.(inf|Inf|INF)')
_YAML_NAN = re.compile(r'\.(nan|NaN|NAN)')


class _YarrrmlConstructor(SafeConstructor):
    """
    Reads the plain scalars of a YARRRML document with the core schema of YAML 1.2, and keeps the
    text of a number as its lexical form. The forms that only YAML 1.1 has (1_000, 0b11, 1:20,
    timestamps...) are strings, and the lexical forms are always valid XSD ones.
    """

    def construct_yarrrml_int(self, node):
        text = self.construct_scalar(node)
        if _YAML_DECIMAL_INT.fullmatch(text):
            lexical_form = text
        elif _YAML_OCTAL_INT.fullmatch(text):
            lexical_form = str(int(text[2:], 8))
        elif _YAML_HEXADECIMAL_INT.fullmatch(text):
            lexical_form = str(int(text[2:], 16))
        else:
            return text
        return _NumericLexicalForm(lexical_form, _iri(XSD_INTEGER))

    def construct_yarrrml_float(self, node):
        text = self.construct_scalar(node)
        infinity = _YAML_INFINITY.fullmatch(text)
        if infinity:
            lexical_form = '-INF' if infinity.group(1) == '-' else 'INF'
        elif _YAML_NAN.fullmatch(text):
            lexical_form = 'NaN'
        elif _YAML_FLOAT.fullmatch(text):
            lexical_form = text
        else:
            return text
        return _NumericLexicalForm(lexical_form, _iri(XSD_DOUBLE))

    def construct_yarrrml_timestamp(self, node):
        # the core schema has no timestamps
        return self.construct_scalar(node)


_YarrrmlConstructor.add_constructor('tag:yaml.org,2002:int', _YarrrmlConstructor.construct_yarrrml_int)
_YarrrmlConstructor.add_constructor('tag:yaml.org,2002:float', _YarrrmlConstructor.construct_yarrrml_float)
_YarrrmlConstructor.add_constructor('tag:yaml.org,2002:timestamp',
                                    _YarrrmlConstructor.construct_yarrrml_timestamp)


def _is_number(value):
    return isinstance(value, _NumericLexicalForm)


def _is_expression_string(value):
    # a string that may hold references, and not a number
    return isinstance(value, str) and not _is_number(value)


def _is_scalar(value):
    return isinstance(value, (str, int, float, bool))


def _scalar_text(value):
    # the text of a scalar in an IRI, a template or a name: a YAML boolean is true or false, the
    # lexical form of an xsd:boolean, and not Python's True or False
    if isinstance(value, bool):
        return 'true' if value else 'false'
    return str(value)


# ── Names ────────────────────────────────────────────────────────────────────

def _absolute_iri(value):
    return isinstance(value, str) and re.match(r'^[A-Za-z][A-Za-z0-9+.-]*:[^\s]*$', value)


def _rule_name(name):
    # RFC 3987 permits Unicode in the iunreserved production.
    unreserved = re.compile(r'[A-Za-z0-9._~\-\u00A0-\uD7FF\uF900-\uFDCF\uFDF0-\uFFEF]')

    def allowed(character):
        point = ord(character)
        return (unreserved.fullmatch(character) or 0xE1000 <= point <= 0xEFFFD
                or 0x10000 <= point <= 0xDFFFD and (point & 0xFFFF) <= 0xFFFD)

    return ''.join(character if allowed(character) else quote(character, safe='') for character in name)


def _rml_fn_iri(name):
    """A function, parameter or output name: one without a prefix is in the rml-fn namespace."""
    if isinstance(name, _PrefixedIRI) or _absolute_iri(str(name)):
        return str(name)
    return f'{RML_FN_NAMESPACE}{name}'


def _function_iri(name):
    # `equal` is the function of a condition with only parameters, rml-fn:equals in RML
    return RML_FN_EQUALS if str(name) == 'equal' else _rml_fn_iri(name)


def _parameter_iri(name, function_iri):
    if function_iri == RML_FN_EQUALS and str(name) in ('str1', 'str2'):
        # str1 and str2 of `equal` are the parameters of rml-fn:equals
        return RML_FN_PARAM if str(name) == 'str1' else RML_FN_COMPARED
    return _rml_fn_iri(name)


# ── Sources ──────────────────────────────────────────────────────────────────

def _is_remote(access):
    return isinstance(access, str) and re.match(r'^https?://', access, re.IGNORECASE) is not None


def _source_type(source):
    return None if source.get('type') is None else str(source['type']).lower()


def _is_real_database(source):
    # a database that Morph-KGC connects to with the db_url of the configuration, and not a DuckDB
    # query over files. Any type other than localfile and remotefile is a database in YARRRML 2,
    # also one that is not in its table of database types (see _source_descriptions)
    source_type = _source_type(source)
    return ('credentials' in source or (source_type is not None and source_type not in _FILE_SOURCE_TYPES)
            or str(source.get('access', '')).lower().startswith('jdbc:'))


def _is_database_source(source):
    # a remotefile or localfile type is a file, whatever its access; any other type is a database
    return ('query' in source or 'table' in source or _is_real_database(source)
            or str(source.get('referenceFormulation', '')).lower() in _DATABASE_FORMULATIONS)


def _file_formulation(access):
    path = urlparse(access).path if _is_remote(access) else access
    return _FILE_FORMULATIONS.get(Path(path).suffix.lower())


def _valid_formulation(formulation, label):
    if str(formulation).lower() not in REFERENCE_FORMULATION_DICT and str(formulation).lower() != 'tabular':
        raise ValueError(f'Found an invalid reference formulation `{formulation}` in the YARRRML source {label}. '
                         f'Valid reference formulations are: {", ".join(sorted(REFERENCE_FORMULATION_DICT))}.')
    return str(formulation).lower()


def _source_descriptions(value, label, *, named=False):
    """
    The sources of a YARRRML source: a list with a source description for each of its access paths.
    A database source, with a query, a table or a database type, is kept as it is.
    """
    if isinstance(value, list):
        if not 1 <= len(value) <= 2:
            raise ValueError(f'The source shortcut of the YARRRML source {label} takes a path and an '
                             f'optional iterator.')
        sources = _source_descriptions(value[0], label, named=named)
        if len(value) == 2:
            if len(sources) != 1:
                raise ValueError(f'The source shortcut of the YARRRML source {label} with an iterator '
                                 f'takes one path.')
            sources[0]['iterator'] = value[1]
        return sources
    if isinstance(value, str):
        path, separator, formulation = value.rpartition('~')
        if separator:
            value = {'access': path, 'referenceFormulation': formulation}
        elif named:
            value = {'access': value}
        else:
            raise ValueError(f'Found the undefined source `{value}` in the YARRRML source {label}.')
    if not isinstance(value, dict):
        raise ValueError(f'The YARRRML source {label} must be a YAML mapping or a source shortcut.')
    source_type = _source_type(value)
    if source_type is not None and source_type not in _FILE_SOURCE_TYPES + _DATABASE_SOURCE_TYPES:
        # YARRRML 2: another value is a database type too, without a JDBC driver, and SHOULD warn
        LOGGER.warning(f'Found the unknown type `{value["type"]}` in the YARRRML source {label}, which is '
                       f'treated as a database of unknown kind, without a JDBC driver. Known types are: '
                       f'{", ".join(_FILE_SOURCE_TYPES + _DATABASE_SOURCE_TYPES)}.')
    if _is_database_source(value):
        return [dict(value)]

    paths = _as_list(value.get('access'))
    if not paths or any(not isinstance(path, str) or not path for path in paths):
        raise ValueError(f'The YARRRML source {label} requires access with a path.')
    if value.get('referenceFormulation') is not None:
        formulations = {_valid_formulation(value['referenceFormulation'], label)}
    else:
        formulations = {_file_formulation(path) for path in paths}
    if len(formulations) != 1:
        raise ValueError(f'All access paths of the YARRRML source {label} must have the same reference '
                         f'formulation.')
    formulation = formulations.pop()
    return [dict(value, access=path, referenceFormulation=formulation) for path in paths]


def _source_options(source, label):
    """The RML-IO options (encoding, compression, missing values) of a file source."""
    options = []
    if source.get('encoding') is not None:
        encoding = str(source['encoding']).lower()
        if encoding not in _ENCODINGS:
            raise ValueError(f'Found an invalid encoding `{source["encoding"]}` in the YARRRML source {label}. '
                             f'Valid encodings are: {", ".join(_ENCODINGS)}.')
        options.append((_iri(RML_ENCODING), _iri(_ENCODINGS[encoding])))
    if source.get('compression') is not None:
        compression = str(source['compression']).lower()
        if compression not in _COMPRESSIONS:
            raise ValueError(f'Found an invalid compression `{source["compression"]}` in the YARRRML source '
                             f'{label}. Valid compressions are: {", ".join(_COMPRESSIONS)}.')
        options.append((_iri(RML_COMPRESSION), _iri(_COMPRESSIONS[compression])))
    for null_value in _as_list(source.get('nullValues')) if 'nullValues' in source else []:
        if null_value is None:
            LOGGER.warning(f'Found a YAML null in the nullValues of the YARRRML source {label}, which is '
                           f'skipped. Quote it ("NULL") to treat the string as a missing value.')
            continue
        if isinstance(null_value, bool):
            null_value = 'true' if null_value else 'false'
        options.append((_iri(RML_NULL), rdflib.Literal(str(null_value))))
    if 'nullValues' in source and source['nullValues'] is None:
        LOGGER.warning(f'Found a YAML null in the nullValues of the YARRRML source {label}, which is skipped.')
    return options


def _write_database_source(graph, node, source, label):
    # a database or a query (also a DuckDB query over files) is written as Morph-KGC 2.11.0 did
    if 'credentials' in source:
        LOGGER.warning(f'The credentials of the YARRRML source {label} are not used, Morph-KGC connects to '
                       f'the database with the db_url of the configuration.')
    formulation = source.get('referenceFormulation')
    query, table, iterator = source.get('query'), source.get('table'), source.get('iterator')
    if formulation is not None:
        formulation = _valid_formulation(formulation, label)
    if query is None and table is None and iterator is not None and formulation not in ('cypher', 'jsonpath', 'xpath'):
        # YARRRML 2 gives the query (sql2008query, the default) or the table (sql2008table) of a
        # database as its iterator. The iterator of a database with the reference formulation
        # cypher, jsonpath or xpath (of an unknown type, such as a document store) stays one
        if formulation == 'sql2008table':
            table = iterator
        else:
            query = iterator
        iterator = None

    if 'access' in source and (query is None or _is_real_database(source)):
        # a query over files (DuckDB, without a database) gives the data on its own: the file of its
        # access is not a source too, or its rows would be generated next to those of the query
        graph.add((node, _iri(RML_SOURCE), rdflib.Literal(str(source['access']))))
    if query is not None:
        graph.add((node, _iri(RML_QUERY), rdflib.Literal(str(query))))
    if table is not None:
        graph.add((node, _iri(RML_TABLE_NAME), rdflib.Literal(str(table))))
    if iterator is not None:
        graph.add((node, _iri(RML_ITERATOR), rdflib.Literal(str(iterator))))
    if formulation is not None:
        graph.add((node, _iri(RML_REFERENCE_FORMULATION),
                   _iri(REFERENCE_FORMULATION_DICT.get(formulation, RML_CSV))))


def _write_source(graph, node, source, mapping_dir, label):
    if _is_database_source(source):
        _write_database_source(graph, node, source, label)
        return

    options = _source_options(source, label)
    access = source['access']
    delimiter = source.get('delimiter')
    if _is_remote(access):
        # a remote file is read from its URL, as Morph-KGC 2.11.0 did
        graph.add((node, _iri(RML_SOURCE), rdflib.Literal(access)))
        # a URL has no source description to hold the encoding, compression and missing values, so
        # they are written on the logical source, where Morph-KGC reads them as well
        for option_predicate, option_value in options:
            graph.add((node, option_predicate, option_value))
    elif (delimiter is not None and str(delimiter) != ','
          and source.get('referenceFormulation') == 'csv'):
        # another delimiter makes the source a CSVW table, which has no root, so in executable mode
        # a relative path is resolved here as for a file source: against the working directory when
        # the file is there (or root is cwd), else against the folder of the mapping
        if mapping_dir is not None and not Path(access).is_absolute():
            root = source.get('root')
            if root is not None and root not in _SOURCE_ROOTS:
                raise ValueError(f'Found an invalid root `{root}` in the YARRRML source {label}. '
                                 f'Valid roots are: {", ".join(_SOURCE_ROOTS)}.')
            if root == 'mapping' or (root is None and not Path(access).exists()):
                access = str(Path(mapping_dir) / access)
        table = rdflib.BNode()
        dialect = rdflib.BNode()
        graph.add((node, _iri(RML_SOURCE), table))
        graph.add((table, _iri(RDF_TYPE), _iri(CSVW_TABLE)))
        graph.add((table, _iri(CSVW_URL), rdflib.Literal(access)))
        graph.add((table, _iri(CSVW_DIALECT), dialect))
        graph.add((dialect, _iri(RDF_TYPE), _iri(CSVW_DIALECT_CLASS)))
        graph.add((dialect, _iri(CSVW_DELIMITER), rdflib.Literal(str(delimiter))))
        for option_predicate, option_value in options:
            graph.add((table, option_predicate, option_value))
    else:
        root = source.get('root')
        if root is not None and root not in _SOURCE_ROOTS:
            raise ValueError(f'Found an invalid root `{root}` in the YARRRML source {label}. '
                             f'Valid roots are: {", ".join(_SOURCE_ROOTS)}.')
        if root is None:
            # a relative path is relative to the folder of the mapping in YARRRML 2, but to the
            # working directory in Morph-KGC 2.11.0: the working directory is kept when the file is
            # there (PR #419)
            path = Path(access)
            root = 'cwd' if mapping_dir is not None and not path.is_absolute() and path.exists() else 'mapping'
        file = rdflib.BNode()
        graph.add((node, _iri(RML_SOURCE), file))
        graph.add((file, _iri(RDF_TYPE), _iri(RML_FILE_PATH_CLASS)))
        graph.add((file, _iri(RML_PATH), rdflib.Literal(access)))
        graph.add((file, _iri(RML_ROOT), _iri(_SOURCE_ROOTS[root])))
        for option_predicate, option_value in options:
            graph.add((file, option_predicate, option_value))

    formulation = source.get('referenceFormulation')
    if 'namespaces' in source:
        if formulation != 'xpath':
            raise ValueError(f'The namespaces of the YARRRML source {label} require the XPath reference '
                             f'formulation.')
        if not isinstance(source['namespaces'], dict):
            raise ValueError(f'The namespaces of the YARRRML source {label} must be a YAML mapping of '
                             f'prefixes to namespaces.')
        reference_formulation = rdflib.BNode()
        graph.add((reference_formulation, _iri(RDF_TYPE), _iri(RML_XPATH_REFERENCE_FORMULATION_CLASS)))
        for prefix, namespace in source['namespaces'].items():
            declaration = rdflib.BNode()
            graph.add((reference_formulation, _iri(RML_NAMESPACE_PROPERTY), declaration))
            graph.add((declaration, _iri(RDF_TYPE), _iri(RML_NAMESPACE_CLASS)))
            graph.add((declaration, _iri(RML_NAMESPACE_PREFIX), rdflib.Literal(str(prefix))))
            graph.add((declaration, _iri(RML_NAMESPACE_URL), rdflib.Literal(str(namespace))))
        graph.add((node, _iri(RML_REFERENCE_FORMULATION), reference_formulation))
    elif formulation:
        graph.add((node, _iri(RML_REFERENCE_FORMULATION), _iri(REFERENCE_FORMULATION_DICT.get(formulation, RML_CSV))))
    if source.get('iterator') is not None:
        graph.add((node, _iri(RML_ITERATOR), rdflib.Literal(str(source['iterator']))))


# ── Terms ────────────────────────────────────────────────────────────────────

def _term_description(value, label='YARRRML mapping'):
    if isinstance(value, dict):
        return value.copy()
    if isinstance(value, list):
        if len(value) != 2 or not isinstance(value[1], str):
            raise ValueError(f'The object shortcut `{value}` of {label} takes a value and a datatype or language.')
        expression, annotation = value
        if annotation.endswith('~lang'):
            return {'value': expression, 'language': annotation[:-5]}
        return {'value': expression, 'datatype': annotation}
    if _is_expression_string(value):
        expression, separator, term_type = value.rpartition('~')
        if separator and term_type in _TERM_TYPES:
            if isinstance(value, _PrefixedIRI):
                expression = _PrefixedIRI(expression)
            return {'value': expression, 'type': term_type}
    return {'value': value}


def _po_description(value, mapping_name):
    if isinstance(value, dict):
        # its unknown keys are warned about when the document is loaded (_warn_unknown_keys)
        return value
    if not isinstance(value, list) or len(value) not in (2, 3):
        raise ValueError(f'A predicate-object shortcut of the YARRRML mapping `{mapping_name}` takes a predicate, '
                         f'an object and an optional datatype or language.')
    predicates, objects, *annotation = value
    if annotation:
        objects = [_term_description([item, annotation[0]], f'the YARRRML mapping `{mapping_name}`')
                   for item in _as_list(objects)]
    return {'predicates': predicates, 'objects': objects}


def _rdf_type_predicate(predicate):
    return _term_description(predicate).get('value') in ('a', RDF_TYPE)


def _expression_type(term, position, rdf_type=False, label='YARRRML mapping'):
    """
    The term type of a term map. An object without a type keeps the default of Morph-KGC 2.11.0
    (maintainer decision for PR #419): a template or a constant IRI (an expanded prefix or a written
    out http(s)/ftp(s) IRI) is an IRI, and a reference, a function, a literal constant or an object
    with a datatype or language is a literal. The objects of rdf:type are IRIs.
    """
    if 'type' in term:
        term_type = _TERM_TYPES.get(str(term['type']).lower())
        if (term_type is None or term_type == RML_LITERAL and position not in ('objects', 'input', 'language')
                or term_type == RML_BLANK_NODE and position == 'predicates'):
            raise ValueError(f"Found the invalid termtype `{term['type']}` for the {_POSITION_NAMES[position]} "
                             f"of {label}.")
        return term_type
    value = term.get('value')
    if position == 'objects':
        if 'datatype' in term or 'language' in term:
            return RML_LITERAL
        if rdf_type:
            return RML_IRI
        if 'function' in term or not _is_expression_string(value) or _single_reference(value) is not None:
            return RML_LITERAL
        return RML_IRI if _has_reference(value) or _is_iri(value) else RML_LITERAL
    if position == 'input':
        # a function takes the values of its parameters as they are, a constant IRI excepted
        if _is_expression_string(value) and not _has_reference(value) and _is_iri(value):
            return RML_IRI
        return RML_LITERAL
    if position == 'language':
        return RML_LITERAL
    if position in ('subjects', 'graphs') and value is None and 'function' not in term:
        return RML_BLANK_NODE
    return RML_IRI


# the name of a position of a term map, for the messages of errors
_POSITION_NAMES = {
    'subjects': 'subject', 'predicates': 'predicate', 'objects': 'object', 'graphs': 'graph',
    'input': 'value of a function parameter', 'language': 'language', 'datatype': 'datatype',
}


def _resolve_iri(constant, base):
    """
    A constant IRI of the returned RML rules, resolved against the base IRI as Morph-KGC resolves a
    generated IRI (by concatenation, see utils.resolve_relative_iris): a relative IRI is not an RDF
    term, and serialized it would be resolved against the location of the RML file instead.
    """
    if base and not re.match(r'^[A-Za-z][A-Za-z0-9+.-]*:', constant):
        return base + constant
    return constant


def _default_term_type(position, *, value=None, function=False, annotated=False):
    """The term type RML gives a term map without rml:termType, which then needs none."""
    if position == 'objects':
        if function or annotated or (_is_expression_string(value) and _single_reference(value) is not None):
            return RML_LITERAL
        return RML_IRI
    if position in ('input', 'language'):
        return RML_LITERAL
    return RML_IRI


def _write_expression(graph, node, value, term_type, default_term_type, *, predicate=False, annotation=None,
                      position='objects', label='YARRRML mapping', base=None):
    if value is None:
        if term_type != RML_BLANK_NODE:
            raise ValueError(f'The {_POSITION_NAMES.get(position, position)} of {label} requires a value.')
        graph.add((node, _iri(RML_TERM_TYPE), _iri(term_type)))
        return
    if _is_expression_string(value):
        reference = _single_reference(value)
        if reference is not None or _has_reference(value):
            if reference is not None:
                graph.add((node, _iri(RML_REFERENCE), rdflib.Literal(_unescape_reference(reference))))
            else:
                parts, offset = [], 0
                for start, end, reference in _yarrrml_references(value):
                    parts.append(_escape_rml_template(_unescape_constant(value[offset:start])))
                    parts.append('$(' if reference is None else
                                 '{' + _escape_rml_template(_unescape_reference(reference)) + '}')
                    offset = end
                parts.append(_escape_rml_template(_unescape_constant(value[offset:])))
                graph.add((node, _iri(RML_TEMPLATE), rdflib.Literal(''.join(parts))))
            if term_type != default_term_type:
                graph.add((node, _iri(RML_TERM_TYPE), _iri(term_type)))
            return
        value = _unescape_constant(value)

    if term_type == RML_BLANK_NODE:
        raise ValueError(f'The {_POSITION_NAMES.get(position, position)} of {label} is a blank node, and a '
                         f'blank node cannot have the constant value `{_scalar_text(value)}`.')
    if term_type == RML_LITERAL:
        if isinstance(value, bool):
            lexical_form, datatype = ('true' if value else 'false'), _iri(XSD_BOOLEAN)
        elif _is_number(value):
            lexical_form, datatype = str(value), value.datatype
        else:
            lexical_form, datatype = str(value), None
        if isinstance(annotation, rdflib.URIRef):
            constant = rdflib.Literal(lexical_form, datatype=annotation, normalize=False)
        elif isinstance(annotation, rdflib.Literal):
            constant = rdflib.Literal(lexical_form, lang=str(annotation))
        else:
            constant = rdflib.Literal(lexical_form, datatype=datatype, normalize=False)
    else:
        constant = _iri(RDF_TYPE if predicate and value == 'a' else _resolve_iri(_scalar_text(value), base))
    graph.add((node, _iri(RML_CONSTANT), constant))


def _condition_items(condition):
    """
    The conditions of a `condition` key: a condition, or a YAML sequence of conditions. A YAML
    sequence of two expressions is not a sequence of conditions, it is the shortcut of one.
    """
    if condition is None:
        return []
    if isinstance(condition, list):
        if len(condition) == 2 and all(_is_scalar(item) for item in condition):
            return [condition]
        return list(condition)
    return [condition]


def _value_conditions(condition, label):
    """The conditions that restrict when a term is generated, as functions that give a boolean."""
    functions = []
    for item in _condition_items(condition):
        if isinstance(item, list):
            if len(item) != 2 or not all(_is_scalar(value) for value in item):
                raise ValueError(f'A condition shortcut of {label} takes exactly two expressions, such as '
                                 f'[$(type), student].')
            # the shortcut of `equal`, rml-fn:equals with str1 as rml-fn:param and str2 as rml-fn:compared
            functions.append({'function': RML_FN_EQUALS, 'parameters': [
                {'parameter': RML_FN_PARAM, 'value': item[0]}, {'parameter': RML_FN_COMPARED, 'value': item[1]}]})
        elif isinstance(item, dict) and ('function' in item or 'parameters' in item):
            # a condition with only parameters uses the function `equal`
            functions.append(dict(item) if 'function' in item else dict(item, function='equal'))
        else:
            raise ValueError(f'Found an invalid condition `{item}` in {label}: a condition is a function or '
                             f'a pair of expressions.')
    return functions


def _join_pairs(condition, label):
    """
    The (child expression, parent expression) pairs of the join condition of a referencing object.
    YARRRML 2 writes a pair as [$(child), $(parent)]. The `equal` function of older documents is
    accepted as Morph-KGC 2.11.0 did: str1 is the child and str2 the parent, in their order, whether
    the parameters are lists ([str1, $(a)], also with the s or o marker [str1, $(a), s], which 2.11.0
    ignores) or dictionaries ({parameter: str1, value: $(a)}).
    """
    pairs = []
    for item in _condition_items(condition):
        if isinstance(item, dict):
            if 'function' in item and str(item['function']) != 'equal':
                raise ValueError(f'Found the function `{item["function"]}` in the join condition of {label}, '
                                 f'which only takes [child expression, parent expression] pairs.')
            children, parents = [], []
            for parameter in _as_list(item.get('parameters')):
                if isinstance(parameter, dict):
                    name, value = parameter.get('parameter'), parameter.get('value')
                elif isinstance(parameter, list) and len(parameter) in (2, 3):
                    name, value = parameter[0], parameter[1]
                else:
                    raise ValueError(f'Found the invalid parameter `{parameter}` in the join condition of {label}.')
                if name == 'str1':
                    children.append(value)
                elif name == 'str2':
                    parents.append(value)
                else:
                    raise ValueError(f'Found the parameter `{name}` in the join condition of {label}, which only '
                                     f'takes str1 (the child) and str2 (the parent).')
            if not children or len(children) != len(parents):
                raise ValueError(f'The join condition of {label} needs as many str1 (child) as str2 (parent) '
                                 f'parameters.')
            pairs.extend(zip(children, parents))
        elif isinstance(item, list) and len(item) == 2 and all(_is_scalar(value) for value in item):
            pairs.append(tuple(item))
        else:
            raise ValueError(f'Found the invalid join condition `{item}` in {label}: a join condition is a '
                             f'[child expression, parent expression] pair.')
    return pairs


def _conditioned_term(term, conditions, term_type, label='YARRRML mapping', position='objects'):
    """
    Wraps the value of a term map in a grel:controls_if function for each condition, so that the term
    is only generated when every condition holds. Nesting the conditions gives their conjunction.
    """
    if 'function' in term:
        conditioned_value = {key: term[key] for key in ('function', 'parameters', 'return') if key in term}
        any_true = {'parameter': GREL_ANY_TRUE, 'value': conditioned_value}
    else:
        if term.get('value') is None:
            raise ValueError(f'The condition of the {_POSITION_NAMES.get(position, position)} of {label} needs a '
                             f'term with a value, a blank node without a value cannot have one.')
        value = term['value']
        if position == 'predicates' and value == 'a':
            # the short form of rdf:type, as _write_expression writes it without a condition
            value = RDF_TYPE
        any_true = {'parameter': GREL_ANY_TRUE, 'value': value}
        if term_type in _IRI_TERM_TYPES:
            # the value map of the input generates the IRI, percent-encoding a template and resolving
            # a relative IRI against the base IRI, as the term map would without the condition
            any_true['type'] = _TERM_TYPE_NAMES[term_type]

    for condition in conditions:
        conditioned_value = {
            'function': GREL_CONTROLS_IF,
            'parameters': [any_true, {'parameter': GREL_BOOL_B, 'value': condition}],
        }
        any_true = {'parameter': GREL_ANY_TRUE, 'value': conditioned_value}

    # keep the datatype and language of the original term map, replace its value
    conditioned = {key: value for key, value in term.items()
                   if key not in ('condition', 'value', 'function', 'parameters', 'return')}
    conditioned['type'] = _TERM_TYPE_NAMES[term_type]
    conditioned.update(conditioned_value)
    return conditioned


def _write_function(graph, node, term, prefixes, label, base=None):
    term = deepcopy(term)
    function = term['function']
    if isinstance(function, list):
        if len(function) != 2:
            raise ValueError(f'A function of {label} written as a YAML sequence takes the function and its output.')
        function, term['return'] = function
        term['function'] = function
    function_return = term.get('return')
    term = _normalize_function_parameters(term, prefixes)
    function_iri = _function_iri(term['function'])

    execution = rdflib.BNode()
    graph.add((node, _iri(RML_EXECUTION), execution))
    function_map = rdflib.BNode()
    graph.add((execution, _iri(RML_FUNCTION_MAP), function_map))
    graph.add((function_map, _iri(RML_CONSTANT), _iri(function_iri)))
    if function_return is not None:
        return_value = _term_description(function_return, label).get('value')
        return_map = rdflib.BNode()
        graph.add((node, _iri(RML_RETURN_MAP), return_map))
        graph.add((return_map, _iri(RML_CONSTANT), _iri(_rml_fn_iri(return_value))))
    for parameter in term.get('parameters') or []:
        if not isinstance(parameter, dict) or 'parameter' not in parameter:
            raise ValueError(f'Found the invalid parameter `{parameter}` of the function `{term["function"]}` '
                             f'in {label}.')
        input_node = rdflib.BNode()
        graph.add((execution, _iri(RML_INPUT), input_node))
        parameter_map = rdflib.BNode()
        graph.add((input_node, _iri(RML_PARAMETER_MAP), parameter_map))
        graph.add((parameter_map, _iri(RML_CONSTANT), _iri(_parameter_iri(parameter['parameter'], function_iri))))
        if isinstance(parameter.get('value'), list):
            raise ValueError(f'The parameter `{parameter["parameter"]}` of the function `{term["function"]}` in '
                             f'{label} has the value `{parameter["value"]}`, which is a YAML sequence and not an '
                             f'expression or a function.')
        value = _term_description(parameter.get('value'), label)
        if parameter.get('type'):
            value['type'] = parameter['type']
        _write_term(graph, input_node, _iri(RML_VALUE_MAP), value, 'input', prefixes, label=label, base=base)


def _write_term(graph, holder, property_, term, position, prefixes, rdf_type=False, *, label='YARRRML mapping',
                base=None):
    """
    Writes a term map. `base` is the base IRI of the triples map, which its relative constant IRIs are
    resolved against: the returned RML rules (as_rml) need it, and Morph-KGC does not resolve the
    constant IRIs of every position (graphs) when it executes the rules.
    """
    position_name = _POSITION_NAMES.get(position, position)
    if 'function' not in term and term.get('value') is not None and not _is_scalar(term['value']):
        raise ValueError(f'The {position_name} of {label} has the value `{term["value"]}`, which is a YAML '
                         f'{"sequence" if isinstance(term["value"], list) else "mapping"} and not an expression.')
    for key in ('datatype', 'language'):
        if isinstance(term.get(key), list):
            raise ValueError(f'The {position_name} of {label} has the {key} `{term[key]}`, which is a YAML '
                             f'sequence and not one {key}.')
    if term.get('language') is not None and term.get('datatype') is not None:
        raise ValueError(f'The {position_name} of {label} has both a language and a datatype, a literal has '
                         f'only one of them.')
    node = rdflib.BNode()
    graph.add((holder, property_, node))
    term_type = _expression_type(term, position, rdf_type, label)
    language, datatype = term.get('language'), term.get('datatype')
    annotation = 'language' if language is not None else 'datatype' if datatype is not None else None
    constant_annotation = None
    if annotation and _is_expression_string(term[annotation]) and not _has_reference(term[annotation]):
        constant_annotation = (rdflib.Literal(_unescape_constant(language)) if annotation == 'language'
                               else _iri(_unescape_constant(datatype)))
    if term.get('condition') is not None:
        term = _conditioned_term(term, _value_conditions(term['condition'], label), term_type, label, position)

    if 'function' in term:
        _write_function(graph, node, term, prefixes, label, base)
        if term_type != _default_term_type(position, function=True, annotated=annotation is not None):
            graph.add((node, _iri(RML_TERM_TYPE), _iri(term_type)))
    else:
        value = term.get('value')
        if position == 'graphs' and value == 'defaultGraph':
            value = RML_DEFAULT_GRAPH
        default_term_type = _default_term_type(position, value=value, annotated=annotation is not None)
        _write_expression(graph, node, value, term_type, default_term_type,
                          predicate=position == 'predicates', annotation=constant_annotation,
                          position=position, label=label, base=base)
        if constant_annotation is not None and graph.value(node, _iri(RML_CONSTANT)) is not None:
            # the datatype or language is part of the constant literal
            return node

    if annotation:
        if constant_annotation is not None:
            shortcut = RML_LANGUAGE_SHORTCUT if annotation == 'language' else RML_DATATYPE_SHORTCUT
            graph.add((node, _iri(shortcut), constant_annotation))
        else:
            annotation_map = RML_LANGUAGE_MAP if annotation == 'language' else RML_DATATYPE_MAP
            _write_term(graph, node, _iri(annotation_map), _term_description(term[annotation], label), annotation,
                        prefixes, label=label, base=base)
    return node


# ── Rules ────────────────────────────────────────────────────────────────────

# a WebID, the production ABSOLUTE_IRI of the syntax of YARRRML 2: a scheme followed by `://`. Any
# other string (`Dr:Who`, `mailto:x@y.org`) is the short form `name <email> (website)`
_WEB_ID = re.compile(r'[A-Za-z][A-Za-z0-9+.-]*://[^()<>",=\\\s]*')


def _write_authors(graph, dataset, authors, triples_maps):
    graph.add((dataset, _iri(RDF_TYPE), _iri(VOID_DATASET)))
    for triples_map in triples_maps:
        graph.add((dataset, _iri(VOID_EXAMPLE_RESOURCE), triples_map))
    for author in _as_list(authors):
        if isinstance(author, str) and _WEB_ID.fullmatch(author.strip()):
            node = _iri(author.strip())
        else:
            if isinstance(author, str):
                parsed = re.fullmatch(r'(?P<name>[^<()]*?)(?:\s*<(?P<email>[^>]+)>)?'
                                      r'(?:\s*\((?P<website>[^)]+)\))?', author.strip())
                if not parsed:
                    raise ValueError(f'Found the invalid YARRRML author `{author}`, which must be an IRI, a YAML '
                                     f'mapping or `name <email> (website)`.')
                author = parsed.groupdict()
            if not isinstance(author, dict):
                raise ValueError(f'Found the invalid YARRRML author `{author}`.')
            for key in ('email', 'website'):
                if author.get(key) is not None and re.search(r'\s', str(author[key]).strip()):
                    raise ValueError(f'The {key} `{author[key]}` of the YARRRML author `{author.get("name")}` '
                                     f'cannot contain whitespace.')
            node = rdflib.BNode()
            graph.add((node, _iri(RDF_TYPE), _iri(FOAF_PERSON)))
            if author.get('name'):
                graph.add((node, _iri(RDFS_LABEL), rdflib.Literal(str(author['name']))))
            if author.get('email'):
                graph.add((node, _iri(FOAF_MBOX), _iri('mailto:' + str(author['email']).strip())))
            if author.get('website'):
                graph.add((node, _iri(FOAF_HOMEPAGE), _iri(str(author['website']).strip())))
        graph.add((dataset, _iri(DCTERMS_CONTRIBUTOR), node))


def _translate_rules(document, prefixes, mapping_dir):
    """
    Translates a YARRRML 2 document into RML. `mapping_dir` is the folder of the YARRRML file when the
    rules are executed by Morph-KGC, and None when the RML rules are returned (as_rml).

    The constant IRIs that are relative (a prefix with a relative namespace, `~iri` on a name, an
    rdf:type object such as `Thing`) are written resolved against the base of their mapping or of the
    document, so that the returned rules, serialized, give the triples that execution gives. Without
    any base they stay relative, and a serialization of the returned rules resolves them against its
    own location.
    """
    as_rml = mapping_dir is None
    graph = rdflib.Graph()
    graph.bind('rml', RML_NAMESPACE)
    for prefix, namespace in prefixes.items():
        graph.bind(prefix, namespace)
    rule_base = document.get('ruleBase')
    for key in ('ruleBase', 'base'):
        if key in document and not _absolute_iri(document[key]):
            raise ValueError(f'YARRRML {key} must be an absolute IRI.')
    used_names = set()

    def rule_id(name):
        local = _rule_name(_scalar_text(name))
        if local in used_names:
            raise ValueError(f'Duplicate YARRRML rule name `{local}`.')
        used_names.add(local)
        return _iri(f'{rule_base.split("#", 1)[0] if rule_base else ""}#{local}')

    named_sources = {}
    root_sources = document.get('sources') or {}
    if not isinstance(root_sources, dict):
        raise ValueError('YARRRML sources must be a YAML mapping with a key for each source.')
    for name, value in root_sources.items():
        sources = _source_descriptions(value, f'`{name}`', named=True)
        if as_rml:
            nodes = [rule_id(name if len(sources) == 1 else f'{_scalar_text(name)}_{i}') for i in range(len(sources))]
        else:
            # executed rules write the sources as blank nodes, as Morph-KGC 2.11.0 did, so that a source
            # never takes the IRI of a rule, and the sources of two YARRRML files never merge
            nodes = [rdflib.BNode() for _ in sources]
        for node, source in zip(nodes, sources):
            _write_source(graph, node, source, mapping_dir, f'`{name}`')
        named_sources[name] = nodes

    rules = {}
    combinations = {}
    mapping_conditions = {}
    for name, mapping in document.get('mappings', {}).items():
        if not isinstance(mapping, dict) or not mapping:
            raise ValueError(f'The YARRRML mapping `{name}` must have content.')
        if 'base' in mapping and not _absolute_iri(mapping['base']):
            raise ValueError(f'The base of YARRRML mapping `{name}` must be an absolute IRI.')
        sources = []
        source_values = mapping.get('sources')
        if _is_iterator_shortcut(source_values, named_sources):
            # the shortcut [access~jsonpath, iterator] of one source
            source_values = [source_values]
        for source in _as_list(source_values):
            if isinstance(source, str) and source in named_sources:
                sources.extend(named_sources[source])
            else:
                for source_description in _source_descriptions(source, f'of the mapping `{name}`'):
                    node = rdflib.BNode()
                    _write_source(graph, node, source_description, mapping_dir, f'of the mapping `{name}`')
                    sources.append(node)

        mapping_conditions[name] = _condition_items(mapping.get('condition'))
        subjects = [_term_description(subject, f'the YARRRML mapping `{name}`')
                    for subject in (_as_list(mapping.get('subjects')) or [None])]
        graphs = _as_list(mapping['graphs']) or [None] if 'graphs' in mapping else []
        rules[name] = []
        for source in sources or [None]:
            for subject in subjects:
                subject = dict(subject)
                conditions = _condition_items(subject.get('condition')) + mapping_conditions[name]
                predicate_conditions = []
                if conditions and subject.get('value') is None and 'function' not in subject:
                    # a fresh blank node cannot be conditioned, so the conditions of the mapping hold
                    # for its predicates instead: no triples are generated for the record
                    predicate_conditions = conditions
                    subject.pop('condition', None)
                elif conditions:
                    subject['condition'] = conditions
                index = len(rules[name])
                iri = rule_id(name if len(sources or [None]) * len(subjects) == 1 else f'{_scalar_text(name)}_{index}')
                rules[name].append({'iri': iri, 'source': source, 'subject': subject,
                                    'base': mapping.get('base', document.get('base')), 'graphs': graphs,
                                    'predicate_conditions': predicate_conditions})
        combinations[name] = [_po_description(po, name) for po in _as_list(mapping.get('predicateobjects'))]

    def add_subject(iri, source, subject, base, graphs, label):
        graph.add((iri, _iri(RDF_TYPE), _iri(RML_TRIPLES_MAP_CLASS)))
        if source is not None:
            graph.add((iri, _iri(RML_LOGICAL_SOURCE), source))
        if base:
            graph.add((iri, _iri(RML_BASE_IRI), _iri(base)))
        subject_map = _write_term(graph, iri, _iri(RML_SUBJECT_MAP), subject, 'subjects', prefixes, label=label,
                                  base=base)
        for value in graphs:
            _write_term(graph, subject_map, _iri(RML_GRAPH_MAP), _term_description(value, label), 'graphs',
                        prefixes, label=label, base=base)

    def add_pom(iri, predicates, graphs, conditions, label, base):
        pom = rdflib.BNode()
        graph.add((iri, _iri(RML_PREDICATE_OBJECT_MAP), pom))
        for value in predicates:
            term = _term_description(value, label)
            if conditions:
                # a condition of the predicate-object combination is a condition of every predicate map
                term['condition'] = _condition_items(term.get('condition')) + conditions
            _write_term(graph, pom, _iri(RML_PREDICATE_MAP), term, 'predicates', prefixes, label=label,
                        base=base)
        for value in graphs:
            _write_term(graph, pom, _iri(RML_GRAPH_MAP), _term_description(value, label), 'graphs', prefixes,
                        label=label, base=base)
        return pom

    def add_join(pom, parent, pairs, label):
        object_map = rdflib.BNode()
        graph.add((pom, _iri(RML_OBJECT_MAP), object_map))
        graph.add((object_map, _iri(RML_PARENT_TRIPLES_MAP), parent))
        for child, parent_expression in pairs:
            join = rdflib.BNode()
            graph.add((object_map, _iri(RML_JOIN_CONDITION), join))
            for shortcut, expression_map, value in ((RML_CHILD, RML_CHILD_MAP, child),
                                                    (RML_PARENT, RML_PARENT_MAP, parent_expression)):
                reference = _single_reference(value) if _is_expression_string(value) else None
                if reference is not None:
                    graph.add((join, _iri(shortcut), rdflib.Literal(_unescape_reference(reference))))
                else:
                    side = rdflib.BNode()
                    graph.add((join, _iri(expression_map), side))
                    _write_expression(graph, side, value, RML_LITERAL, RML_LITERAL,
                                      position='expression of a join condition', label=label)

    def combination_graphs(po):
        return (_as_list(po['graphs']) or [None]) if 'graphs' in po else []

    def object_terms(po, label):
        for value in _as_list(po.get('objects')):
            term = _term_description(value, label)
            for key in ('type', 'language', 'datatype'):
                if key in po:
                    term[key] = po[key]
            yield term

    def parents(term, label):
        for parent_name in _as_list(term['mappings']):
            if parent_name not in rules:
                raise ValueError(f'Found the undefined parent mapping `{parent_name}` in {label}.')
            if any(parent['predicate_conditions'] for parent in rules[parent_name]):
                # the condition of a mapping without subjects holds for its predicates, as a fresh
                # blank node cannot carry it: a join would link to the blank nodes of every record
                raise ValueError(f'The YARRRML mapping `{parent_name}` has a condition and no subjects, and is '
                                 f'the parent of a join of {label}: the fresh blank node of each of its records '
                                 f'cannot carry the condition into the join. Give `{parent_name}` subjects.')
            yield from rules[parent_name]

    for name, mapping_rules in rules.items():
        label = f'the YARRRML mapping `{name}`'
        for rule in mapping_rules:
            add_subject(rule['iri'], rule['source'], rule['subject'], rule['base'], rule['graphs'], label)
            for po in combinations[name]:
                predicates = _as_list(po.get('predicates'))
                objects = list(object_terms(po, label))
                if not predicates or not objects:
                    if not predicates and not objects:
                        continue
                    raise ValueError(f'A predicate-object combination of {label} needs predicates and objects.')
                # rdf:type changes the default object type; a mixed predicate list can
                # therefore require two combinations for the same object expressions.
                groups = [predicates]
                if any(_rdf_type_predicate(p) for p in predicates) and not all(_rdf_type_predicate(p) for p in predicates):
                    if any(_expression_type(o, 'objects', False, label) != _expression_type(o, 'objects', True, label)
                           for o in objects if 'mappings' not in o):
                        groups = [[p for p in predicates if _rdf_type_predicate(p) == is_type]
                                  for is_type in (True, False)]
                conditions = _condition_items(po.get('condition')) + rule['predicate_conditions']
                for group in groups:
                    terms = [term for term in objects if 'mappings' not in term]
                    if terms:
                        pom = add_pom(rule['iri'], group, combination_graphs(po), conditions, label, rule['base'])
                        for term in terms:
                            _write_term(graph, pom, _iri(RML_OBJECT_MAP), term, 'objects', prefixes,
                                        all(_rdf_type_predicate(p) for p in group), label=label,
                                        base=rule['base'])
                    for term in objects:
                        if 'mappings' in term:
                            # every join is in a predicate-object map of its own, next to no other object
                            # map, as Morph-KGC reads a referencing object map apart from the others
                            pairs = _join_pairs(term.get('condition'), label)
                            for parent in parents(term, label):
                                pom = add_pom(rule['iri'], group, combination_graphs(po), conditions, label,
                                              rule['base'])
                                add_join(pom, parent['iri'], pairs, label)

        inverse_index = 0
        for po in combinations[name]:
            inverses = _as_list(po.get('inversepredicates'))
            if not inverses:
                continue
            graphs = combination_graphs(po)
            for value in mapping_rules[0]['graphs'] + graphs:
                description = _term_description(value, label)
                if (_expression_type(description, 'graphs', False, label) == RML_BLANK_NODE
                        and description.get('value') is None and 'function' not in description):
                    # s p o and o ip s must be in the same graphs, a fresh blank node is a graph of its own
                    raise ValueError(f'An inverse predicate of {label} requires its graphs to have a value, a '
                                     f'blank-node graph without a value differs for the inverse triples.')
            for term in object_terms(po, label):
                joined = 'mappings' in term
                if joined:
                    if mapping_conditions[name] or po.get('condition') is not None:
                        # the inverse triples of a join come from the records of the other mapping
                        raise ValueError(f'Found a condition on {label} or on its predicate-object combination '
                                         f'with inverse predicates and an object that refers to another mapping, '
                                         f'which cannot hold for the inverse triples that come from the records '
                                         f'of the other mapping.')
                    for value in inverses + mapping_rules[0]['graphs'] + graphs:
                        description = _term_description(value, label)
                        expression = description.get('value')
                        if (not _is_expression_string(expression) or _has_reference(expression)
                                or 'function' in description
                                or description.get('type') in ('blank', 'blanknode')):
                            raise ValueError(f'An inverse join of {label} requires constant inverse predicates and '
                                             f'graph names.')
                    targets = [(parent['source'], parent['subject'], parent['base']) for parent in parents(term, label)]
                    pairs = [(parent, child) for child, parent in _join_pairs(term.get('condition'), label)]
                    inverse_conditions = []
                else:
                    predicates = _as_list(po.get('predicates'))
                    term_type = _expression_type(term, 'objects', all(_rdf_type_predicate(p) for p in predicates), label)
                    if term_type == RML_LITERAL:
                        raise ValueError(f'An inverse predicate of {label} requires an IRI or blank-node object.')
                    if term_type == RML_BLANK_NODE and term.get('value') is None and 'function' not in term:
                        raise ValueError(f'An inverse predicate of {label} requires a blank-node object to have a '
                                         f'value.')
                    targets = [(source, term, mapping_rules[0]['base'])
                               for source in dict.fromkeys(rule['source'] for rule in mapping_rules)]
                    # the conditions of the predicate-object combination hold for the inverse triples too
                    inverse_conditions = _condition_items(po.get('condition'))
                for index, (source, subject, base) in enumerate(targets):
                    local_name = f'{_scalar_text(name)}_inverse_{inverse_index}'
                    iri = rule_id(local_name if len(targets) == 1 else f'{local_name}_{index}')
                    add_subject(iri, source, subject, base, mapping_rules[0]['graphs'], label)
                    pom = add_pom(iri, inverses, graphs, inverse_conditions, label, base)
                    for rule in mapping_rules:
                        if joined:
                            add_join(pom, rule['iri'], pairs, label)
                        elif source == rule['source']:
                            original_subject = rule['subject']
                            if (_expression_type(original_subject, 'subjects', False, label) == RML_BLANK_NODE
                                    and original_subject.get('value') is None and 'function' not in original_subject):
                                raise ValueError(f'An inverse predicate of {label} requires a blank-node subject to '
                                                 f'have a value.')
                            object_ = dict(original_subject)
                            object_.setdefault('type', 'iri')
                            _write_term(graph, pom, _iri(RML_OBJECT_MAP), object_, 'objects', prefixes, label=label,
                                        base=base)
                inverse_index += 1

    if document.get('authors'):
        # only returned rules name their metadata, executed ones never take the name of a rule for it
        _write_authors(graph, rule_id('rules') if as_rml else rdflib.BNode(), document['authors'],
                       list(graph.subjects(_iri(RDF_TYPE), _iri(RML_TRIPLES_MAP_CLASS))))
    return graph


def _legacy_source_lists(document):
    # Older Morph-KGC documents used a nested singleton list per file. Keep
    # their historical rule IDs and graph layout for existing callers.
    return any(isinstance(source, list) and len(source) == 1
               for mapping in document.get('mappings', {}).values() if isinstance(mapping, dict)
               for source in _as_list(mapping.get('sources')))


# the keys of a YARRRML 2 source that the translator of older documents cannot write, and would
# silently drop; it ignores the others it does not know, as Morph-KGC 2.11.0 did
_NON_LEGACY_SOURCE_KEYS = ('nullValues', 'encoding', 'compression', 'delimiter', 'root', 'namespaces')


def _is_iterator_shortcut(source_values, named_sources):
    # the shortcut [access~jsonpath, iterator] of one source, and not a list of two sources
    return (isinstance(source_values, list) and len(source_values) == 2
            and all(isinstance(value, str) for value in source_values)
            and source_values[0].lower().endswith(('~jsonpath', '~xpath'))
            and source_values[1] not in named_sources and '~' not in source_values[1])


def _to_legacy_sources(document):
    """
    Writes the sources of a document that goes to the translator of older documents (a mapping uses the
    nested source list [[path~formulation]]) in the forms that translator reads: a source shortcut of
    YARRRML 2 (`path~formulation`, [path~formulation] or [path~jsonpath, iterator]) as a nested list, and
    a YAML mapping as it is. A YAML mapping with a key that the older translator cannot write is
    rejected, as the nested list cannot be mixed with it.
    """
    mappings = document.get('mappings') or {}
    root_sources = document.get('sources') if isinstance(document.get('sources'), dict) else {}
    legacy_mappings = ', '.join(f'`{name}`' for name, mapping in mappings.items() if isinstance(mapping, dict)
                                and any(isinstance(source, list) and len(source) == 1
                                        for source in _as_list(mapping.get('sources'))))

    def legacy_dict(source, label):
        non_legacy = [key for key in source if key in _NON_LEGACY_SOURCE_KEYS]
        if isinstance(source.get('access'), list):
            non_legacy.append('access with several paths')
        if non_legacy:
            raise ValueError(f'The YARRRML mappings {legacy_mappings} use the nested source list [[path~formulation]] '
                             f'of older Morph-KGC documents, which cannot be mixed with the source {label}, which '
                             f'uses {", ".join(f"`{key}`" for key in non_legacy)}. Write every source of the document '
                             f'in the form of YARRRML 2 ([path~formulation] instead of [[path~formulation]]).')
        return source

    def legacy_item(item, label):
        if isinstance(item, str):
            # a named source, or the shortcut `path~formulation` of one
            return item if item in root_sources else [item]
        if isinstance(item, dict):
            return legacy_dict(item, label)
        return item

    for name, source in root_sources.items():
        if isinstance(source, str):
            root_sources[name] = [source]
        elif isinstance(source, dict):
            legacy_dict(source, f'`{name}`')

    for name, mapping in mappings.items():
        if not isinstance(mapping, dict) or 'sources' not in mapping:
            continue
        label = f'of the mapping `{name}`'
        source_values = mapping['sources']
        if _is_iterator_shortcut(source_values, root_sources):
            mapping['sources'] = [source_values]
        elif isinstance(source_values, list):
            mapping['sources'] = [legacy_item(item, label) for item in source_values]
        else:
            mapping['sources'] = [legacy_item(source_values, label)]
    return document


def load_yarrrml(yarrrml_file, *, as_rml=False):
    """
    Load a YARRRML mapping. With as_rml, the RML rules of YARRRML 2 are returned as they are, with
    their RML-IO source descriptions; otherwise the rules that Morph-KGC executes. A document without
    mappings gives no rules, with a warning. The relative constant IRIs of the returned rules are
    resolved against the base of their mapping or document, and stay relative without one.
    """
    yaml = YAML(typ='safe', pure=True)
    yaml.Constructor = _YarrrmlConstructor
    with open(yarrrml_file, encoding='utf-8') as f:
        document = yaml.load(f)
    if not isinstance(document, dict):
        raise ValueError(f'The YARRRML document `{yarrrml_file}` must be a YAML mapping.')

    document = _normalize_yarrrml_key_names(document)
    _warn_unknown_keys(document)
    if document.get('prefixes', {}) is None:
        document.pop('prefixes')
    if any(not prefix or str(prefix).endswith('.') for prefix in document.get('prefixes', {})):
        raise ValueError('YARRRML prefix names cannot be empty or end with a dot.')
    document = _add_default_prefixes(document)
    if 'external' in document:
        document = _replace_yarrrml_external_references(document, document['external'])
        document.pop('external')

    prefixes = document.pop('prefixes')
    if not document.get('mappings'):
        # YARRRML 2: a processor SHOULD warn about a document without mappings, which gives no rules
        LOGGER.warning(f'The YARRRML document `{yarrrml_file}` has no mappings, it generates no RML rules.')
    legacy = not as_rml and _legacy_source_lists(document)
    # Source paths, identifiers, namespaces and metadata are not term
    # expressions. Expand prefixes only inside mapping term descriptions.
    for mapping in document.get('mappings', {}).values():
        if isinstance(mapping, dict):
            for key in ('subjects', 'predicateobjects', 'graphs', 'condition'):
                if key in mapping:
                    mapping[key] = _expand_prefixes_in_yarrrml_templates(mapping[key], prefixes)
    if legacy:
        document = _to_legacy_sources(document)
        return _translate_yarrrml_to_rml(_normalize_yarrrml_mapping(document, prefixes))

    if not as_rml:
        for name, mapping in document.get('mappings', {}).items():
            if isinstance(mapping, dict) and mapping and 'sources' not in mapping:
                raise ValueError(f'Found the mapping `{name}` without a source in YARRRML mapping.')
    mapping_dir = None if as_rml else Path(yarrrml_file).resolve().parent
    graph = _translate_rules(document, prefixes, mapping_dir)
    if as_rml:
        return graph
    # The YARRRML entry in MappingParser receives the executable graph
    # directly, so apply the same file-path normalization as its Turtle entry.
    return normalize_rml_file_graph(graph, yarrrml_file)
