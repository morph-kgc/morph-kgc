__author__ = "Julián Arenas-Guerrero"
__credits__ = ["Julián Arenas-Guerrero"]

__license__ = "Apache-2.0"
__maintainer__ = "Julián Arenas-Guerrero"
__email__ = "arenas.guerrero.julian@outlook.com"


import re
import os
import logging
import sys
import rdflib
import time
import multiprocessing as mp

from itertools import product
from .constants import LOGGING_NAMESPACE

LOGGER = logging.getLogger(LOGGING_NAMESPACE)


def multiprocessing_context():
    """
    The multiprocessing context of the process pools: fork on Linux, and the
    default of the platform elsewhere. Python 3.14 starts processes on Linux
    with forkserver, which imports the main script again in every worker and so
    fails for a script that materializes without an ``if __name__ ==
    '__main__'`` guard.
    """
    return mp.get_context('fork' if sys.platform.startswith('linux') else None)


def configure_logger(logging_level, logging_file):
    """
    Configures the logger. If a logging file is provided, the logs messages are redirected to it, if not they are
    redirected to stdout. Messages are logged according to the provided logging level.
    """

    logging_level_string_to_numeric = {
        'CRITICAL': logging.CRITICAL,
        'ERROR': logging.ERROR,
        'WARNING': logging.WARNING,
        'INFO': logging.INFO,
        'DEBUG': logging.DEBUG,
        'NOTSET': logging.NOTSET,
    }

    if logging_file:
        logging.basicConfig(filename=logging_file,
                            format='%(levelname)s | %(asctime)s | %(message)s',
                            filemode='w',
                            level=logging_level_string_to_numeric[logging_level.upper()])
    else:
        logging.basicConfig(format='%(levelname)s | %(asctime)s | %(message)s',
                            level=logging_level_string_to_numeric[logging_level.upper()])

    # do not log messages from jsonpath-python library
    logging.getLogger('jsonpath').setLevel(logging.CRITICAL)


def create_dirs_in_path(file_path):
    """
    Checks that directories in a file path exist. If they do not exist, it creates the directories.
    """

    file_path = file_path.strip()
    if not os.path.exists(os.path.dirname(file_path)):
        if os.path.dirname(file_path):
            os.makedirs(os.path.dirname(file_path))


def get_repeated_elements_in_list(input_list):
    """
    Finds repeated elements in a list. Returns a list with the repeated elements.
    """

    elem_count = {}
    for elem in input_list:
        if elem in elem_count:
            elem_count[elem] += 1
        else:
            elem_count[elem] = 1

    repeated_elems = []
    for elem, elem_count in elem_count.items():
        if elem_count > 1:
            repeated_elems.append(elem)

    return repeated_elems


def get_rml_rule(rml_df, triples_map_id):
    """
    Retrieves mapping rule from mapping rules in the input DataFrame by its triples map id.
    """
    rml_rule = rml_df[rml_df['triples_map_id'] == triples_map_id].iloc[0]
    return rml_rule


def parse_template(template):
    """
    The parts of an rml:template, in order, as (text, is_reference) pairs, with
    the escapes of RML-Core resolved: curly braces that do not enclose a
    reference, and those within a reference, are escaped with a backslash
    (\\{, \\}), and a backslash is escaped with another one (\\\\). Any other
    backslash is kept as it is. Consecutive constant characters form one part.

    An empty pair of braces, '{}', encloses no reference: it is kept as the
    constant text '{}', as 2.11.0 wrote it, and so are an unclosed brace and
    the text after it.
    """
    return _scan_template(template)[0]


def is_valid_template(template):
    """
    Whether *template* has a pair of unescaped curly braces: a reference, or an
    empty pair '{}' (constant text, see parse_template).
    """
    parts, empty_pair = _scan_template(template)
    return empty_pair or any(is_reference for _, is_reference in parts)


def _scan_template(template):
    """The parts of *template* (see parse_template), and whether it has an empty pair of braces."""
    parts = []
    text = []
    # the constant text before the opening brace of the reference being read
    before = []
    in_reference = False
    empty_pair = False
    i = 0
    while i < len(template):
        character = template[i]
        if character == '\\' and i + 1 < len(template) and template[i + 1] in '{}\\':
            text.append(template[i + 1])
            i += 2
            continue
        if character == '{' and not in_reference:
            before, text, in_reference = text, [], True
        elif character == '}' and in_reference:
            if text:
                if before:
                    parts.append((''.join(before), False))
                parts.append((''.join(text), True))
                text = []
            else:
                text = before + ['{', '}']
                empty_pair = True
            before, in_reference = [], False
        else:
            text.append(character)
        i += 1
    if in_reference:
        # an unclosed brace is not a reference: its text is kept as constant
        text = before + ['{'] + text
    if text:
        parts.append((''.join(text), False))
    return parts, empty_pair


def get_references_in_template(template):
    """
    Retrieves all reference identifiers in a template-valued term map, in order of appearance, with their escapes
    resolved (see parse_template).
    """
    return [text for text, is_reference in parse_template(template) if is_reference]


def prepare_output_files(config, rml_mapping):
    """
    Remove the files that will be used to store the final knowledge graph. If a file path contains directories that do
    not exist, they are created.
    """

    output_dir = config.output_dir
    if output_dir:
        if not os.path.exists(output_dir):
            os.makedirs(output_dir)

        mapping_groups_names = {rule.mapping_partition for rule in rml_mapping.rules}
        for mapping_group_name in mapping_groups_names:
            mapping_group_file_path = config.get_output_file_path(mapping_group_name)
            if os.path.exists(mapping_group_file_path):
                # always delete output file, so that generated triples are not appended to it
                os.remove(mapping_group_file_path)
    else:
        output_file = config.get_output_file_path()
        create_dirs_in_path(output_file)

        if os.path.exists(output_file):
            # always delete output file, so that generated triples are not appended to it
            os.remove(output_file)


def replace_predicates_in_graph(graph, predicate_to_remove, predicate_to_add):
    """
    Replaces the predicates predicate_to_remove in a graph with the predicate predicate_to_add.
    """

    # get the triples with the predicate to be replaced
    query = f'SELECT ?s ?o WHERE {{?s <{predicate_to_remove}> ?o .}}'
    subjects_objects_matched = graph.query(query)

    # for each triple to be replaced add a similar one (same subject and object) but with the new predicate
    for s, o in subjects_objects_matched:
        graph.add((s, rdflib.term.URIRef(predicate_to_add), o))

    # remove all triples in the graph that have the old predicate
    graph.remove((None, rdflib.term.URIRef(predicate_to_remove), None))

    return graph


def replace_objects_in_graph(graph, object_to_remove, object_to_add):
    """
    Replaces the objects object_to_remove in a graph with the object object_to_add. Both objects must be IRIs.
    """

    # get the triples with the object to be replaced
    query = f'SELECT ?s ?p WHERE {{?s ?p <{object_to_remove}> .}}'
    subjects_predicates_matched = graph.query(query)

    # for each triple to be replaced add a similar one (same subject and predicate) but with the new object
    for s, p in subjects_predicates_matched:
        graph.add((s, p, rdflib.term.URIRef(object_to_add)))

    # remove all triples in the graph that have the old object
    graph.remove((None, None, rdflib.term.URIRef(object_to_remove)))

    return graph


def get_delta_time(start_time):
    return "{:.3f}".format((time.time() - start_time))


def normalize_oracle_identifier_casing(dataframe, references):
    """
    This renames the columns of a DataFrame generated when querying Oracle. This is necessary as Oracle identifier
    casing is inconsistent with SQLAlchemy (https://docs.sqlalchemy.org/en/14/dialects/oracle.html#identifier-casing).
    This function addresses issue #37 (https://github.com/morph-kgc/morph-kgc/issues/37).
    """

    lowercase_references = [reference.lower() for reference in references]
    identifier_normalization_dict = dict(zip(lowercase_references, references))

    # rename those columns matching lowercase references
    dataframe.rename(columns=identifier_normalization_dict, inplace=True)

    return dataframe


def remove_null_values_from_dataframe(data, config, references, column=None):
    if config.na_values:  # if there is some NULL values to replace
        if column:
            # only replace nulls in the given column
            data[column] = data[column].replace(config.na_values, None)
        else:
            data = data.replace(config.na_values, None)
        data = data.dropna(axis=0, how='any', subset=references if isinstance(references, str) else list(references))

    return data


# an absolute IRI starts with a scheme (RFC 3987)
_ABSOLUTE_IRI = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*:")


def resolve_relative_iris(series, base_iri):
    """RML-Core: a generated IRI that is relative is resolved against the base IRI, by
    concatenation (the base IRI of a mapping ends with / or #)."""
    if not base_iri:
        return series
    return series.map(lambda value: value if _ABSOLUTE_IRI.match(value) else base_iri + value)


def normalize_hierarchical_data(data):
    """
    This is taken from
    https://stackoverflow.com/questions/36731480/flatten-nested-json-dict-list-into-list-to-prepare-to-write-into-db#answer-43173998
    """
    if isinstance(data, dict):
        keys = data.keys()
        values = (normalize_hierarchical_data(i) for i in data.values())
        for i in product(*values):
            yield (dict(zip(keys, i)))
    elif isinstance(data, list):
        for i in data:
            yield from normalize_hierarchical_data(i)
    else:
        yield data


def triples_to_file(triples, config, mapping_group=None):
    """
    Writes triples to file.
    """

    from .constants import JELLY
    if config.output_format == JELLY:
        raise RuntimeError(
            "triples_to_file() must not be used with output_format=JELLY. Use RDFLib/pyjelly serializer instead."
        )

    lock = mp.Lock()    # necessary for issue #65
    with lock:
        f = open(config.get_output_file_path(mapping_group), 'a', encoding='utf-8')
        for triple in triples:
            f.write(f'{triple} .\n')
        f.flush()
        os.fsync(f.fileno())
        f.close()
