__author__ = "Julián Arenas-Guerrero"
__credits__ = ["Julián Arenas-Guerrero"]

__license__ = "Apache-2.0"
__maintainer__ = "Julián Arenas-Guerrero"
__email__ = "arenas.guerrero.julian@outlook.com"


import rdflib

from ruamel.yaml import YAML
from ruamel.yaml.constructor import SafeConstructor
from copy import deepcopy
import json
from pathlib import Path
import re
from urllib.parse import quote
import warnings

from ...constants import *


# dictionary mapping reference formulations in YARRRML to RML
REFERENCE_FORMULATION_DICT = {
    'csv': RML_CSV,
    'jsonpath': RML_JSONPATH,
    'xpath': RML_XPATH,
    'cypher': RML_CYPHER,
    'sql2008': RML_SQL2008,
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


_KEY_ALIASES = {
    'mapping': 'mappings', 'm': 'mappings', 'source': 'sources',
    'subject': 'subjects', 's': 'subjects', 'predicateobject': 'predicateobjects',
    'po': 'predicateobjects', 'predicate': 'predicates', 'p': 'predicates',
    'inversepredicate': 'inversepredicates', 'i': 'inversepredicates',
    'object': 'objects', 'o': 'objects', 'graph': 'graphs', 'g': 'graphs',
    'fn': 'function', 'f': 'function', 'pms': 'parameters', 'pm': 'parameter',
    'v': 'value', 'author': 'authors', 'a': 'authors',
    'conditions': 'condition', 'c': 'condition',
}


def _normalize_yarrrml_key_names(value, *, root=True):
    if isinstance(value, list):
        return [_normalize_yarrrml_key_names(item, root=False) for item in value]
    if not isinstance(value, dict):
        return value

    result = {}
    for key, item in value.items():
        normalized = _KEY_ALIASES.get(key, key)
        if normalized in result:
            warnings.warn(f'YARRRML uses both a key and a shortcut for `{normalized}`; using the last value.',
                          UserWarning, stacklevel=2)
        if root and normalized == 'mappings':
            if not isinstance(item, dict):
                raise ValueError('YARRRML mappings must be a YAML mapping.')
            result[normalized] = {name: _normalize_yarrrml_key_names(mapping, root=False)
                                  for name, mapping in item.items()}
        elif root and normalized in ('prefixes', 'sources', 'targets', 'external', 'authors'):
            result[normalized] = item
        else:
            result[normalized] = _normalize_yarrrml_key_names(item, root=False)
    return result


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

            # type, datatype, language defined in the predicateobject level (example 68 YARRRML spec)
            for property in ['type', 'datatype', 'language']:
                if property in mapping_value['predicateobjects']:
                    mapping_value['predicateobjects']['objects'][property] = mapping_value['predicateobjects'][property]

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
            # it is a blank node
            subject_bnode = rdflib.BNode()
            mapping_graph.add((triples_map_iri, rdflib.term.URIRef(RML_SUBJECT_MAP), subject_bnode))
            mapping_graph.add((subject_bnode, rdflib.term.URIRef(RML_CONSTANT), rdflib.BNode()))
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


_RML = rdflib.Namespace(RML_NAMESPACE)
_TERM_TYPES = {
    'iri': _RML.IRI, 'literal': _RML.Literal, 'blank': _RML.BlankNode,
    'blanknode': _RML.BlankNode, 'uri': _RML.URI,
    'unsafeiri': _RML.UnsafeIRI, 'unsafeuri': _RML.UnsafeURI,
}
_FILE_FORMULATIONS = {'.csv': 'csv', '.json': 'jsonpath', '.xml': 'xpath'}
_EXPRESSION_ESCAPE = re.compile(r'\\([\\():])')


class _NumericLexicalForm(str):
    """Retain the YAML spelling of a number for RDF literal construction."""

    def __new__(cls, lexical_form, datatype):
        value = super().__new__(cls, lexical_form)
        value.datatype = datatype
        return value

    def __getnewargs__(self):
        return str(self), self.datatype


class _YarrrmlConstructor(SafeConstructor):
    def construct_number(self, node):
        lexical_form = self.construct_scalar(node)
        datatype = rdflib.XSD.integer if node.tag.endswith(':int') else rdflib.XSD.double
        special = {'.inf': 'INF', '+.inf': 'INF', '-.inf': '-INF', '.nan': 'NaN'}
        return _NumericLexicalForm(special.get(lexical_form.lower(), lexical_form), datatype)


for _numeric_tag in ('int', 'float'):
    _YarrrmlConstructor.add_constructor(f'tag:yaml.org,2002:{_numeric_tag}', _YarrrmlConstructor.construct_number)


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


def _normalize_file_sources(value, *, named=False):
    if isinstance(value, list):
        if not 1 <= len(value) <= 2:
            raise ValueError('A source shortcut takes a path and an optional iterator.')
        source = _normalize_file_sources(value[0], named=named)
        if len(value) == 2:
            if len(source) != 1:
                raise ValueError('A source shortcut with an iterator takes one path.')
            source[0]['iterator'] = value[1]
        return source
    if isinstance(value, str):
        path, separator, formulation = value.rpartition('~')
        if separator:
            value = {'access': path, 'referenceFormulation': formulation}
        elif named:
            value = {'access': value}
        else:
            raise ValueError(f'Undefined YARRRML source `{value}`.')
    if not isinstance(value, dict):
        raise ValueError('A YARRRML source must be a mapping or a source shortcut.')
    if 'query' in value or 'table' in value:
        return [value]
    paths = _as_list(value.get('access'))
    if not paths or any(not isinstance(path, str) or not path for path in paths):
        raise ValueError('A YARRRML file source requires access with a path.')
    formulations = {
        str(value.get('referenceFormulation') or _FILE_FORMULATIONS.get(Path(path).suffix.lower(), '')).lower()
        for path in paths
    }
    if len(formulations) != 1:
        raise ValueError('All access paths of a source must have the same reference formulation.')
    formulation = formulations.pop()
    if formulation not in REFERENCE_FORMULATION_DICT and formulation != 'tabular':
        raise ValueError(f'Found an invalid reference formulation `{formulation}` in YARRRML source.')
    return [dict(value, access=path, referenceFormulation=formulation) for path in paths]


def _write_source(graph, node, source, mapping_dir):
    if 'access' not in source:
        _add_source(graph, source, node)
        return
    file = rdflib.BNode()
    graph.add((node, _RML.source, file))
    graph.add((file, rdflib.RDF.type, _RML.FilePath))
    graph.add((file, _RML.path, rdflib.Literal(source['access'])))
    roots = {'mapping': _RML.MappingDirectory, 'cwd': _RML.CurrentWorkingDirectory}
    root = source.get('root', 'mapping')
    if root not in roots:
        raise ValueError(f'Invalid source root `{root}`.')
    if mapping_dir is not None and 'root' not in source:
        # Older Morph-KGC mappings resolved unqualified file paths against
        # the working directory. Preserve that when only the old path exists.
        path = Path(source['access'])
        if not path.is_absolute() and not (mapping_dir / path).exists() and path.is_file():
            root = 'cwd'
    graph.add((file, _RML.root, roots[root]))
    if 'encoding' in source:
        graph.add((file, _RML.encoding, _RML[source['encoding'].upper()]))
    if 'compression' in source:
        graph.add((file, _RML.compression, _RML[source['compression']]))
    for null in _as_list(source.get('nullValues', source.get('nullValue'))):
        graph.add((file, _RML.null, rdflib.Literal(null)))
    formulation = source['referenceFormulation']
    ref = rdflib.URIRef(REFERENCE_FORMULATION_DICT.get(formulation, _RML.CSV))
    if 'namespaces' in source:
        if formulation != 'xpath':
            raise ValueError('Source namespaces require the XPath reference formulation.')
        ref = rdflib.BNode()
        graph.add((ref, rdflib.RDF.type, _RML.XPathReferenceFormulation))
        for prefix, namespace in source['namespaces'].items():
            declaration = rdflib.BNode()
            graph.add((ref, _RML.namespace, declaration))
            graph.add((declaration, rdflib.RDF.type, _RML.Namespace))
            graph.add((declaration, _RML.namespacePrefix, rdflib.Literal(prefix)))
            graph.add((declaration, _RML.namespaceURL, rdflib.Literal(namespace)))
    graph.add((node, _RML.referenceFormulation, ref))
    if 'iterator' in source:
        graph.add((node, _RML.iterator, rdflib.Literal(source['iterator'])))


def _term_description(value):
    if isinstance(value, dict):
        return value.copy()
    if isinstance(value, list):
        if len(value) != 2 or not isinstance(value[1], str):
            raise ValueError('An object shortcut takes a value and a datatype or language.')
        expression, annotation = value
        if annotation.endswith('~lang'):
            return {'value': expression, 'language': annotation[:-5]}
        return {'value': expression, 'datatype': annotation}
    if isinstance(value, str):
        expression, separator, term_type = value.rpartition('~')
        if separator and term_type in _TERM_TYPES:
            if isinstance(value, _PrefixedIRI):
                expression = _PrefixedIRI(expression)
            return {'value': expression, 'type': term_type}
    return {'value': value}


def _po_description(value):
    if isinstance(value, dict):
        allowed = {'predicates', 'objects', 'graphs', 'inversepredicates', 'condition',
                   'type', 'language', 'datatype', 'targets'}
        for key in value.keys() - allowed:
            warnings.warn(f'Unknown YARRRML predicate-object key `{key}` was ignored.',
                          UserWarning, stacklevel=2)
        return value
    if not isinstance(value, list) or len(value) not in (2, 3):
        raise ValueError('A predicate-object shortcut takes a predicate, object and optional annotation.')
    p, o, *annotation = value
    if annotation:
        o = [_term_description([item, annotation[0]]) for item in _as_list(o)]
    return {'predicates': p, 'objects': o}


def _rdf_type_predicate(predicate):
    return _term_description(predicate).get('value') in ('a', RDF_TYPE)


def _expression_type(term, position, rdf_type=False):
    if 'type' in term:
        term_type = _TERM_TYPES.get(term['type'])
        if term_type is None or term_type == _RML.Literal and position not in ('objects', 'input'):
            raise ValueError(f"Found an invalid termtype `{term['type']}` in YARRRML mapping.")
        return term_type
    value = term.get('value')
    if position in ('objects', 'input'):
        if 'datatype' in term or 'language' in term:
            return _RML.Literal
        if rdf_type or isinstance(value, str) and not _has_reference(value) and _is_iri(value):
            return _RML.IRI
        return _RML.Literal
    if position in ('subjects', 'graphs') and value is None and 'function' not in term:
        return _RML.BlankNode
    return _RML.IRI


def _write_expression(graph, node, value, term_type, *, predicate=False, annotation=None):
    if value is None:
        if term_type != _RML.BlankNode:
            raise ValueError('A YARRRML expression requires a value.')
        graph.add((node, _RML.termType, term_type))
        return
    if isinstance(value, str):
        reference = _single_reference(value)
        if reference is not None:
            graph.add((node, _RML.reference, rdflib.Literal(_EXPRESSION_ESCAPE.sub(r'\1', reference))))
            if not annotation:
                graph.add((node, _RML.termType, term_type))
            return
        if _has_reference(value):
            parts = []
            offset = 0
            for start, end, reference in _yarrrml_references(value):
                parts.append(_escape_rml_template(_EXPRESSION_ESCAPE.sub(r'\1', value[offset:start])))
                parts.append('$(' if reference is None else '{' + _escape_rml_template(
                    _EXPRESSION_ESCAPE.sub(r'\1', reference)) + '}')
                offset = end
            parts.append(_escape_rml_template(_EXPRESSION_ESCAPE.sub(r'\1', value[offset:])))
            graph.add((node, _RML.template, rdflib.Literal(''.join(parts))))
            if not annotation:
                graph.add((node, _RML.termType, term_type))
            return
        if not isinstance(value, _NumericLexicalForm):
            value = _EXPRESSION_ESCAPE.sub(r'\1', value.replace('\\$(', '$('))
    if term_type == _RML.BlankNode:
        raise ValueError('A blank node cannot have a constant value in YARRRML.')
    if term_type == _RML.Literal:
        if isinstance(annotation, rdflib.URIRef):
            constant = rdflib.Literal(value, datatype=annotation, normalize=False)
        elif isinstance(annotation, rdflib.Literal):
            constant = rdflib.Literal(value, lang=str(annotation))
        else:
            datatype = value.datatype if isinstance(value, _NumericLexicalForm) else None
            constant = rdflib.Literal(value, datatype=datatype, normalize=False)
    else:
        constant = rdflib.URIRef(RDF_TYPE if predicate and value == 'a' else str(value))
    graph.add((node, _RML.constant, constant))


def _write_term(graph, holder, property_, term, position, prefixes, rdf_type=False):
    node = rdflib.BNode()
    graph.add((holder, property_, node))
    kind = _expression_type(term, position, rdf_type)
    language, datatype = term.get('language'), term.get('datatype')
    annotation = 'language' if language is not None else 'datatype' if datatype is not None else None
    constant_annotation = None
    if annotation and isinstance(term[annotation], str) and not _has_reference(term[annotation]):
        constant_annotation = (rdflib.Literal(language) if annotation == 'language' else rdflib.URIRef(datatype))
    if 'condition' in term:
        condition = _as_list(term['condition'])
        if any(not isinstance(item, dict) for item in condition):
            raise ValueError('A value condition requires a function.')
        term = _apply_value_conditions(term, condition, position)
        kind = _expression_type(term, position, rdf_type)
    if 'function' in term:
        term = term.copy()
        if isinstance(term['function'], list):
            term['function'], term['return'] = term['function']
        term.update(_normalize_function_parameters(term, prefixes))
        execution = rdflib.BNode()
        graph.add((node, _RML.functionExecution, execution))
        _write_term(graph, execution, _RML.functionMap, {'value': term['function']}, 'function', prefixes)
        if 'return' in term:
            _write_term(graph, node, _RML.returnMap, _term_description(term['return']), 'return', prefixes)
        for parameter in term.get('parameters', []):
            input_node = rdflib.BNode()
            graph.add((execution, _RML.input, input_node))
            _write_term(graph, input_node, _RML.parameterMap, {'value': parameter['parameter']}, 'parameter', prefixes)
            value = _term_description(parameter['value'])
            if parameter.get('iri'):
                value['type'] = 'iri'
            _write_term(graph, input_node, _RML.inputValueMap, value, 'input', prefixes)
        if 'type' in term or 'condition' in term:
            graph.add((node, _RML.termType, kind))
    else:
        value = term.get('value')
        if position == 'graphs' and value == 'defaultGraph':
            value = RML_DEFAULT_GRAPH
        _write_expression(graph, node, value, kind, predicate=position == 'predicates', annotation=constant_annotation or annotation)
        if constant_annotation is not None and graph.value(node, _RML.constant) is not None:
            return node
    if annotation:
        value = _term_description(term[annotation])
        if 'value' in value and isinstance(value['value'], str) and not _has_reference(value['value']):
            expression = value['value']
            constant = rdflib.Literal(expression) if annotation == 'language' else rdflib.URIRef(expression)
            graph.add((node, _RML[annotation], constant))
        else:
            if annotation == 'language':
                value['type'] = 'literal'
            _write_term(graph, node, _RML[annotation + 'Map'], value,
                        'input' if annotation == 'language' else 'datatype', prefixes)
    return node


def _join_pairs(condition, *, allow_legacy=False):
    if condition is None:
        return []
    if allow_legacy and isinstance(condition, dict) and condition.get('function') == 'equal':
        # The older explicit join syntax marked which side each parameter
        # came from. Its unmarked spelling is invalid under the current spec.
        parameters = condition.get('parameters', [])
        if parameters and all(isinstance(p, list) and len(p) == 3 and
                              (p[0], p[2]) in (('str1', 's'), ('str2', 'o')) for p in parameters):
            children = [value for name, value, _ in parameters if name == 'str1']
            parents = [value for name, value, _ in parameters if name == 'str2']
            if children and len(children) == len(parents):
                return _join_pairs([list(pair) for pair in zip(children, parents)])
    if not isinstance(condition, list):
        raise ValueError('A join condition requires a pair of expressions.')
    pairs = condition if condition and isinstance(condition[0], list) else [condition]
    if any(not isinstance(pair, list) or len(pair) != 2 or
           not all(isinstance(value, (str, int, float, bool)) for value in pair) for pair in pairs):
        raise ValueError('A join condition requires exactly two expressions per pair.')
    return pairs


def _write_authors(graph, dataset, authors, triples_maps):
    void = rdflib.Namespace('http://rdfs.org/ns/void#')
    graph.add((dataset, rdflib.RDF.type, void.Dataset))
    for triples_map in triples_maps:
        graph.add((dataset, void.exampleResource, triples_map))
    for author in _as_list(authors):
        if _absolute_iri(author):
            node = rdflib.URIRef(author)
        else:
            if isinstance(author, str):
                parsed = re.fullmatch(r'(?P<name>[^<()]*?)(?:\s*<(?P<email>[^>]+)>)?'
                                      r'(?:\s*\((?P<website>[^)]+)\))?', author.strip())
                if not parsed:
                    raise ValueError(f'Invalid YARRRML author `{author}`.')
                author = parsed.groupdict()
            node = rdflib.BNode()
            graph.add((node, rdflib.RDF.type, rdflib.FOAF.Person))
            if author.get('name'):
                graph.add((node, rdflib.RDFS.label, rdflib.Literal(author['name'])))
            if author.get('email'):
                graph.add((node, rdflib.FOAF.mbox, rdflib.URIRef('mailto:' + author['email'])))
            if author.get('website'):
                graph.add((node, rdflib.FOAF.homepage, rdflib.URIRef(author['website'])))
        graph.add((dataset, rdflib.DCTERMS.contributor, node))


def _translate_rules(document, prefixes, mapping_dir):
    graph = rdflib.Graph()
    graph.bind('rml', _RML)
    for prefix, namespace in prefixes.items():
        graph.bind(prefix, namespace)
    rule_base = document.get('ruleBase')
    for key in ('ruleBase', 'base'):
        if key in document and not _absolute_iri(document[key]):
            raise ValueError(f'YARRRML {key} must be an absolute IRI.')
    used_names = set()

    def rule_id(name):
        local = _rule_name(str(name))
        if local in used_names:
            raise ValueError(f'Duplicate YARRRML rule name `{local}`.')
        used_names.add(local)
        return rdflib.URIRef(f'{rule_base.split("#", 1)[0] if rule_base else ""}#{local}')

    named_sources = {}
    for name, value in document.get('sources', {}).items():
        sources = _normalize_file_sources(value, named=True)
        nodes = [rule_id(name if len(sources) == 1 else f'{name}_{i}') for i in range(len(sources))]
        for node, source in zip(nodes, sources):
            _write_source(graph, node, source, mapping_dir)
        named_sources[name] = nodes

    triples_maps = {}
    combinations = {}
    for name, mapping in document.get('mappings', {}).items():
        if not isinstance(mapping, dict) or not mapping:
            raise ValueError(f'The YARRRML mapping `{name}` must have content.')
        if 'base' in mapping and not _absolute_iri(mapping['base']):
            raise ValueError(f'The base of YARRRML mapping `{name}` must be an absolute IRI.')
        sources = []
        source_values = mapping.get('sources')
        if (isinstance(source_values, list) and len(source_values) == 2
                and all(isinstance(value, str) for value in source_values)
                and source_values[0].lower().endswith(('~jsonpath', '~xpath'))
                and source_values[1] not in named_sources and '~' not in source_values[1]):
            source_values = [source_values]
        for source in _as_list(source_values):
            if isinstance(source, str) and source in named_sources:
                sources.extend(named_sources[source])
            else:
                for source_description in _normalize_file_sources(source):
                    node = rdflib.BNode()
                    _write_source(graph, node, source_description, mapping_dir)
                    sources.append(node)
        subjects = [_term_description(s) for s in (_as_list(mapping.get('subjects')) or [None])]
        if 'condition' in mapping:
            for subject in subjects:
                subject['condition'] = _as_list(subject.get('condition')) + _as_list(mapping['condition'])
        graphs = _as_list(mapping['graphs']) or [None] if 'graphs' in mapping else []
        triples_maps[name] = []
        for source in sources or [None]:
            for subject in subjects:
                index = len(triples_maps[name])
                iri = rule_id(name if len(sources or [None]) * len(subjects) == 1 else f'{name}_{index}')
                triples_maps[name].append((iri, source, subject, mapping.get('base', document.get('base')), graphs))
        combinations[name] = [_po_description(po) for po in _as_list(mapping.get('predicateobjects'))]

    def add_subject(iri, source, subject, base, graphs):
        graph.add((iri, rdflib.RDF.type, _RML.TriplesMap))
        if source is not None:
            graph.add((iri, _RML.logicalSource, source))
        if base:
            graph.add((iri, _RML.baseIRI, rdflib.URIRef(base)))
        sm = _write_term(graph, iri, _RML.subjectMap, subject, 'subjects', prefixes)
        for value in graphs:
            _write_term(graph, sm, _RML.graphMap, _term_description(value), 'graphs', prefixes)

    def add_pom(iri, predicates, graphs, condition=None):
        pom = rdflib.BNode()
        graph.add((iri, _RML.predicateObjectMap, pom))
        for value in predicates:
            term = _term_description(value)
            if condition:
                term['condition'] = _as_list(term.get('condition')) + _as_list(condition)
            _write_term(graph, pom, _RML.predicateMap, term, 'predicates', prefixes)
        for value in graphs:
            _write_term(graph, pom, _RML.graphMap, _term_description(value), 'graphs', prefixes)
        return pom

    def add_join(pom, parent, pairs):
        om = rdflib.BNode()
        graph.add((pom, _RML.objectMap, om))
        graph.add((om, _RML.parentTriplesMap, parent))
        for child, parent_expression in pairs:
            join = rdflib.BNode()
            graph.add((om, _RML.joinCondition, join))
            for side, value in ((_RML.childMap, child), (_RML.parentMap, parent_expression)):
                side_node = rdflib.BNode()
                graph.add((join, side, side_node))
                _write_expression(graph, side_node, value, _RML.Literal, annotation=True)

    def combination_graphs(po):
        return (_as_list(po['graphs']) or [None]) if 'graphs' in po else []

    def object_terms(po):
        for value in _as_list(po.get('objects')):
            term = _term_description(value)
            for key in ('type', 'language', 'datatype'):
                if key in po:
                    term[key] = po[key]
            yield term

    def parents(term):
        for name in _as_list(term['mappings']):
            if name not in triples_maps:
                raise ValueError(f'Undefined parent mapping `{name}` in YARRRML.')
            yield from triples_maps[name]

    for name, rules in triples_maps.items():
        for rule in rules:
            add_subject(*rule)
            iri = rule[0]
            for po in combinations[name]:
                predicates = _as_list(po.get('predicates'))
                objects = list(object_terms(po))
                if not predicates or not objects:
                    if not predicates and not objects:
                        continue
                    raise ValueError('A predicate-object combination needs predicates and objects.')
                # rdf:type changes the default object type; a mixed predicate list can
                # therefore require two combinations for the same object expressions.
                groups = [predicates]
                if any(_rdf_type_predicate(p) for p in predicates) and not all(_rdf_type_predicate(p) for p in predicates):
                    if any(_expression_type(o, 'objects') != _expression_type(o, 'objects', True)
                           for o in objects if 'mappings' not in o):
                        groups = [[p for p in predicates if _rdf_type_predicate(p) == is_type]
                                  for is_type in (True, False)]
                for group in groups:
                    pom = add_pom(iri, group, combination_graphs(po), po.get('condition'))
                    for term in objects:
                        if 'mappings' in term:
                            pairs = _join_pairs(term.get('condition'), allow_legacy=mapping_dir is not None)
                            for parent in parents(term):
                                add_join(pom, parent[0], pairs)
                        else:
                            _write_term(graph, pom, _RML.objectMap, term, 'objects', prefixes,
                                        all(_rdf_type_predicate(p) for p in group))

        inverse_index = 0
        for po in combinations[name]:
            inverses = _as_list(po.get('inversepredicates'))
            if not inverses:
                continue
            graphs = combination_graphs(po)
            for term in object_terms(po):
                joined = 'mappings' in term
                if joined:
                    for value in inverses + rules[0][4] + graphs:
                        description = _term_description(value)
                        expression = description.get('value')
                        if (not isinstance(expression, str) or _has_reference(expression)
                                or 'function' in description
                                or description.get('type') in ('blank', 'blanknode')):
                            raise ValueError('An inverse join requires constant inverse predicates and graph names.')
                    targets = [(source, subject, base) for _, source, subject, base, _ in parents(term)]
                    conditions = _join_pairs(term.get('condition'), allow_legacy=mapping_dir is not None)
                    pairs = [(parent, child) for child, parent in conditions]
                else:
                    predicates = _as_list(po.get('predicates'))
                    kind = _expression_type(term, 'objects', all(_rdf_type_predicate(p) for p in predicates))
                    if kind == _RML.Literal:
                        raise ValueError('An inverse predicate requires an IRI or blank-node object.')
                    if kind == _RML.BlankNode and term.get('value') is None and 'function' not in term:
                        raise ValueError('An inverse predicate requires a blank-node object to have a value.')
                    targets = [(source, term, rules[0][3]) for source in dict.fromkeys(rule[1] for rule in rules)]
                for index, (source, subject, base) in enumerate(targets):
                    local_name = f'{name}_inverse_{inverse_index}'
                    iri = rule_id(local_name if len(targets) == 1 else f'{local_name}_{index}')
                    add_subject(iri, source, subject, base, rules[0][4])
                    pom = add_pom(iri, inverses, graphs)
                    for parent, parent_source, original_subject, _, _ in rules:
                        if joined:
                            add_join(pom, parent, pairs)
                        elif source == parent_source:
                            if (_expression_type(original_subject, 'subjects') == _RML.BlankNode
                                    and original_subject.get('value') is None and 'function' not in original_subject):
                                raise ValueError('An inverse predicate requires a blank-node subject to have a value.')
                            object_ = dict(original_subject)
                            object_.setdefault('type', 'iri')
                            _write_term(graph, pom, _RML.objectMap, object_, 'objects', prefixes)
                inverse_index += 1

    if document.get('authors'):
        _write_authors(graph, rule_id('rules'), document['authors'],
                       list(graph.subjects(rdflib.RDF.type, _RML.TriplesMap)))
    return graph


def _legacy_source_lists(document):
    # Older Morph-KGC documents used a nested singleton list per file. Keep
    # their historical rule IDs and graph layout for existing callers.
    return any(isinstance(source, list) and len(source) == 1
               for mapping in document.get('mappings', {}).values() if isinstance(mapping, dict)
               for source in _as_list(mapping.get('sources')))


def load_yarrrml(yarrrml_file, *, as_rml=False):
    """Load a YARRRML mapping. Preserve RML-IO descriptions when as_rml is true."""
    yaml = YAML(typ='safe', pure=True)
    yaml.Constructor = _YarrrmlConstructor
    with open(yarrrml_file, encoding='utf-8') as f:
        document = yaml.load(f)
    if not isinstance(document, dict):
        raise ValueError('A YARRRML document must be a YAML mapping.')

    document = _normalize_yarrrml_key_names(document)
    if any(not prefix or prefix.endswith('.') for prefix in document.get('prefixes', {})):
        raise ValueError('YARRRML prefix names cannot be empty or end with a dot.')
    document = _add_default_prefixes(document)
    if 'external' in document:
        document = _replace_yarrrml_external_references(document, document['external'])
        document.pop('external')

    prefixes = document.pop('prefixes')
    legacy = not as_rml and _legacy_source_lists(document)
    # Source paths, identifiers, namespaces and metadata are not term
    # expressions. Expand prefixes only inside mapping term descriptions.
    for mapping in document.get('mappings', {}).values():
        if isinstance(mapping, dict):
            for key in ('subjects', 'predicateobjects', 'graphs', 'condition'):
                if key in mapping:
                    mapping[key] = _expand_prefixes_in_yarrrml_templates(mapping[key], prefixes)
    if legacy:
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
    from .rml import normalize_rml_file_graph
    return normalize_rml_file_graph(graph, yarrrml_file)
