"""
formats/rml.py – Load an RML 1.0 / RML 1.2 file (or any RDF serialisation)
into an rdflib.Graph.

This module only *loads* the graph from a file; normalisation lives in
normalizer.py so that R2RML, RML-legacy, and YARRRML loaders all pass
through the same pipeline.
"""

__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

import json
import logging
import os
from urllib.parse import urlparse
from urllib.request import url2pathname

import rdflib

from ...constants import (
    RML_LEGACY_LOGICAL_SOURCE, RML_LOGICAL_SOURCE,
    RML_LEGACY_SOURCE,         RML_SOURCE,
    RML_LEGACY_QUERY,          RML_QUERY,
    RML_LEGACY_ITERATOR,       RML_ITERATOR,
    RML_LEGACY_REFERENCE,      RML_REFERENCE,
    RML_LEGACY_REFERENCE_FORMULATION, RML_REFERENCE_FORMULATION,
    RML_LEGACY_SUBJECT_MAP,    RML_SUBJECT_MAP,
    RML_LEGACY_OBJECT_MAP,     RML_OBJECT_MAP,
    FNML_EXECUTION,            RML_EXECUTION,
    FNML_INPUT,                RML_INPUT,
    FNML_FUNCTION_MAP,         RML_FUNCTION_MAP,
    FNML_RETURN_MAP,           RML_RETURN_MAP,
    FNML_PARAMETER_MAP,        RML_PARAMETER_MAP,
    FNML_VALUE_MAP,            RML_VALUE_MAP,
    FNML_FUNCTION_SHORTCUT,    RML_FUNCTION_SHORTCUT,
    FNML_RETURN_SHORTCUT,      RML_RETURN_SHORTCUT,
    FNML_PARAMETER_SHORTCUT,   RML_PARAMETER_SHORTCUT,
    FNML_VALUE_SHORTCUT,       RML_VALUE_SHORTCUT,
    RML_RELATIVE_PATH_SOURCE_CLASS, RML_FILE_PATH_CLASS,
    RML_PATH, RML_ROOT, RML_CURRENT_WORKING_DIRECTORY, RML_MAPPING_DIRECTORY,
    RML_ENCODING, RML_COMPRESSION, RML_NULL, RML_UTF8, RML_UTF16,
    RML_LEGACY_NAMESPACE, R2RML_NAMESPACE,
    CSVW_NAMESPACE, CSVW_TABLE, CSVW_URL, CSVW_DIALECT, CSVW_DELIMITER, CSVW_ENCODING, CSVW_HEADER,
    CSVW_QUOTE_CHAR, CSVW_COMMENT_PREFIX, CSVW_TRIM, CSVW_NULL,
    LOGGING_NAMESPACE,
)
from ...utils import replace_predicates_in_graph

LOGGER = logging.getLogger(LOGGING_NAMESPACE)

_LEGACY_PREDICATE_MAP = {
    # ── RML legacy namespace (semweb.mmlab.be/ns/rml#) ────────────────────
    RML_LEGACY_LOGICAL_SOURCE:        RML_LOGICAL_SOURCE,
    RML_LEGACY_SOURCE:                RML_SOURCE,
    RML_LEGACY_QUERY:                 RML_QUERY,
    RML_LEGACY_ITERATOR:              RML_ITERATOR,
    RML_LEGACY_REFERENCE:             RML_REFERENCE,
    RML_LEGACY_REFERENCE_FORMULATION: RML_REFERENCE_FORMULATION,
    RML_LEGACY_SUBJECT_MAP:           RML_SUBJECT_MAP,
    RML_LEGACY_OBJECT_MAP:            RML_OBJECT_MAP,
    # ── FNML legacy namespace (semweb.mmlab.be/ns/fnml#) ──────────────────
    FNML_EXECUTION:        RML_EXECUTION,
    FNML_INPUT:            RML_INPUT,
    FNML_FUNCTION_MAP:     RML_FUNCTION_MAP,
    FNML_RETURN_MAP:       RML_RETURN_MAP,
    FNML_PARAMETER_MAP:    RML_PARAMETER_MAP,
    FNML_VALUE_MAP:        RML_VALUE_MAP,
    FNML_FUNCTION_SHORTCUT:  RML_FUNCTION_SHORTCUT,
    FNML_RETURN_SHORTCUT:    RML_RETURN_SHORTCUT,
    FNML_PARAMETER_SHORTCUT: RML_PARAMETER_SHORTCUT,
    FNML_VALUE_SHORTCUT:     RML_VALUE_SHORTCUT,
}


def _rml_legacy_to_rml(mapping_graph: rdflib.Graph) -> rdflib.Graph:
    """
    Replace legacy RML / FNML predicate URIs with their current equivalents.
    Called by load_rml_graph immediately after parsing, before any normalisation.
    """
    for legacy, current in _LEGACY_PREDICATE_MAP.items():
        mapping_graph = replace_predicates_in_graph(mapping_graph, legacy, current)
    return mapping_graph


def load_rml_graph(file_path: str) -> rdflib.Graph:
    """
    Parse an RML mapping file and return a normalised rdflib Graph.
    Handles .rml, .ttl, .n3, .nt, .trig, .nq, .jsonld and .owl files.
    Files with an unrecognised extension are attempted as Turtle.
    """
    return normalize_rml_file_graph(parse_rml_file(file_path), file_path)


def parse_rml_file(file_path: str) -> rdflib.Graph:
    """The graph of an RML mapping file, as written."""
    g = rdflib.Graph()
    try:
        g.parse(file_path)
    except Exception:
        # unrecognised extension — fall back to Turtle (issue #80)
        g.parse(file_path, format='turtle')
    return g


def normalize_rml_file_graph(mapping_graph: rdflib.Graph, file_path: str) -> rdflib.Graph:
    """The legacy predicates and the RML-IO sources of a parsed mapping file rewritten."""
    mapping_graph = _rml_legacy_to_rml(mapping_graph)
    mapping_graph = _resolve_csvw_table_sources(mapping_graph, file_path)
    return _resolve_relative_path_sources(mapping_graph, file_path)


def uses_legacy_vocabulary(mapping_graph: rdflib.Graph) -> bool:
    """
    Whether a mapping graph, as written, uses the legacy RML or the R2RML
    vocabulary: a predicate or a class of either. Prefix declarations do not
    count, nor do IRIs used as data, such as the value of a constant.
    """
    namespaces = (RML_LEGACY_NAMESPACE, R2RML_NAMESPACE)
    # str(): URIRef.startswith does not take a tuple of prefixes
    return any(str(p).startswith(namespaces) for p in mapping_graph.predicates(unique=True)) or \
        any(str(c).startswith(namespaces) for c in mapping_graph.objects(predicate=rdflib.RDF.type, unique=True))


# RML-IO options of a source description, which the logical source keeps
# when the description is replaced by its path
_SOURCE_OPTIONS = tuple(rdflib.URIRef(option) for option in (RML_ENCODING, RML_COMPRESSION, RML_NULL))


def _resolve_relative_path_sources(mapping_graph: rdflib.Graph, file_path: str) -> rdflib.Graph:
    """
    Replace every RML-IO source description with an ``rml:path``
    (``rml:RelativePathSource``, ``rml:FilePath``) by the path it denotes,
    resolved against its ``rml:root``:

    - ``rml:MappingDirectory``: the directory of the mapping file;
    - ``rml:CurrentWorkingDirectory`` (the default): the path as it is;
    - a literal: that directory.

    The logical source then has a path literal as ``rml:source``, as in RML 1.0.
    The source options of the description (``rml:encoding``,
    ``rml:compression``, ``rml:null``) are kept by moving them to the logical
    source, where the mapping parser reads them.
    """
    rml_source = rdflib.URIRef(RML_SOURCE)
    rml_path = rdflib.URIRef(RML_PATH)
    rml_root = rdflib.URIRef(RML_ROOT)
    source_classes = {rdflib.URIRef(RML_RELATIVE_PATH_SOURCE_CLASS), rdflib.URIRef(RML_FILE_PATH_CLASS)}
    for logical_source, source in list(mapping_graph.subject_objects(rml_source)):
        if isinstance(source, rdflib.Literal):
            continue
        path = mapping_graph.value(source, rml_path)
        types = set(mapping_graph.objects(source, rdflib.RDF.type))
        if path is None or (types and not types & source_classes):
            continue
        root = mapping_graph.value(source, rml_root)
        if root == rdflib.URIRef(RML_MAPPING_DIRECTORY):
            resolved = os.path.join(os.path.dirname(os.path.abspath(file_path)), str(path))
        elif root is None or root == rdflib.URIRef(RML_CURRENT_WORKING_DIRECTORY):
            resolved = str(path)
        else:
            resolved = os.path.join(str(root), str(path))
        mapping_graph.remove((logical_source, rml_source, source))
        mapping_graph.add((logical_source, rml_source, rdflib.Literal(resolved)))
        for option in _SOURCE_OPTIONS:
            for value in mapping_graph.objects(source, option):
                mapping_graph.add((logical_source, option, value))
        # drop the description if no other logical source shares it
        if (None, rml_source, source) not in mapping_graph:
            for triple in list(mapping_graph.triples((source, None, None))):
                mapping_graph.remove(triple)
    return mapping_graph

# ── CSVW table descriptions (RML-IO-Registry) ─────────────────────────────────

# the csvw:encoding values that have an rml:encoding
_CSVW_ENCODINGS = {'utf-8': RML_UTF8, 'utf8': RML_UTF8, 'utf-16': RML_UTF16, 'utf16': RML_UTF16}


def _csvw_url_path(url: rdflib.term.Node) -> str:
    """The path (or URL) of the CSV file that the csvw:url of a table gives."""
    if isinstance(url, rdflib.URIRef) and str(url).startswith('file:'):
        # file:///D:/data.csv is D:\data.csv on Windows, and escapes such as %20 are resolved
        return url2pathname(urlparse(str(url)).path)
    return str(url)


def _resolve_csvw_table_sources(mapping_graph: rdflib.Graph, file_path: str) -> rdflib.Graph:
    """
    Replace every CSVW table description used as source (``rml:source [ a
    csvw:Table ; csvw:url "path" ; csvw:dialect [ ... ] ]``) by the path of its
    ``csvw:url``, which, as a plain ``rml:source``, is relative to the working
    directory (a CSVW table has no ``rml:root``).

    What the table says about how to read the file is moved to the logical
    source, where the mapping parser reads it:

    - its ``csvw:dialect``, linked as it is (``csv_dialect`` reads it);
    - its ``csvw:null`` values, as ``rml:null`` values;
    - the ``csvw:encoding`` of its dialect, as ``rml:encoding``, unless the table
      has an ``rml:encoding``, which takes precedence (RML-IO);
    - its RML-IO options (``rml:encoding``, ``rml:compression``, ``rml:null``).
    """
    rml_source = rdflib.URIRef(RML_SOURCE)
    csvw_url = rdflib.URIRef(CSVW_URL)
    csvw_dialect = rdflib.URIRef(CSVW_DIALECT)
    rml_encoding = rdflib.URIRef(RML_ENCODING)
    rml_null = rdflib.URIRef(RML_NULL)
    for logical_source, table in list(mapping_graph.subject_objects(rml_source)):
        if isinstance(table, rdflib.Literal):
            continue
        if (table, rdflib.RDF.type, rdflib.URIRef(CSVW_TABLE)) not in mapping_graph and \
                (table, csvw_url, None) not in mapping_graph:
            continue
        urls = list(mapping_graph.objects(table, csvw_url))
        if len(urls) != 1:
            raise ValueError(
                f"A csvw:Table used as rml:source in the mapping file {file_path!r} has "
                f"{'no' if not urls else 'several'} <{CSVW_URL}>: give exactly one, the path or URL of "
                f"its CSV file."
            )
        path = _csvw_url_path(urls[0])
        mapping_graph.remove((logical_source, rml_source, table))
        mapping_graph.add((logical_source, rml_source, rdflib.Literal(path)))
        for option in _SOURCE_OPTIONS:
            for value in mapping_graph.objects(table, option):
                mapping_graph.add((logical_source, option, value))
        for null_value in mapping_graph.objects(table, rdflib.URIRef(CSVW_NULL)):
            mapping_graph.add((logical_source, rml_null, rdflib.Literal(str(null_value))))
        for dialect in mapping_graph.objects(table, csvw_dialect):
            mapping_graph.add((logical_source, csvw_dialect, dialect))
            for encoding in mapping_graph.objects(dialect, rdflib.URIRef(CSVW_ENCODING)):
                if (table, rml_encoding, None) in mapping_graph:
                    continue  # rml:encoding takes precedence over csvw:encoding
                if str(encoding).lower() not in _CSVW_ENCODINGS:
                    raise ValueError(
                        f"The csvw:Table of the source {path!r} in the mapping file {file_path!r} has the "
                        f"unsupported <{CSVW_ENCODING}> {str(encoding)!r}. Supported values: UTF-8, UTF-16."
                    )
                mapping_graph.add((logical_source, rml_encoding,
                                   rdflib.URIRef(_CSVW_ENCODINGS[str(encoding).lower()])))
        # drop the table if no other logical source shares it (its dialect is kept)
        if (None, rml_source, table) not in mapping_graph:
            for triple in list(mapping_graph.triples((table, None, None))):
                mapping_graph.remove(triple)
    return mapping_graph


# the dialect properties that are applied, as the keys of the CSV dialect of a
# logical source; the other CSVW dialect properties are ignored with a warning
_CSVW_DIALECT_KEYS = {
    CSVW_DELIMITER: 'delimiter',
    CSVW_QUOTE_CHAR: 'quoteChar',
    CSVW_COMMENT_PREFIX: 'commentPrefix',
    CSVW_HEADER: 'header',
    CSVW_TRIM: 'trim',
}


def _csvw_boolean(value: rdflib.term.Node, prop: str, triples_map_id: str) -> bool:
    if isinstance(value, rdflib.Literal) and isinstance(value.toPython(), bool):
        return value.toPython()
    if str(value).lower() in ('true', '1'):
        return True
    if str(value).lower() in ('false', '0'):
        return False
    raise ValueError(
        f"The CSVW dialect of the source of triples map {triples_map_id} has the value {str(value)!r} "
        f"for <{prop}>, which is no boolean."
    )


def csv_dialect(mapping_graph: rdflib.Graph, nodes: list, triples_map_id: str) -> str | None:
    """
    The CSV dialect of a logical source, given its node and those of its source
    descriptions in *nodes*: the ``csvw:dialect`` that
    ``_resolve_csvw_table_sources`` linked to it, as a JSON object with the keys
    ``delimiter``, ``quoteChar``, ``commentPrefix`` (strings), ``header`` (a
    boolean) and ``trim`` (true, false, ``"start"`` or ``"end"``) of the
    properties it declares. None when it has no dialect.
    """
    dialects = {d for node in nodes for d in mapping_graph.objects(node, rdflib.URIRef(CSVW_DIALECT))}
    if not dialects:
        return None
    if len(dialects) > 1:
        raise ValueError(f"The source of triples map {triples_map_id} has several <{CSVW_DIALECT}>. Give one.")
    dialect_node = dialects.pop()
    dialect: dict = {}
    for prop, value in mapping_graph.predicate_objects(dialect_node):
        prop = str(prop)
        if prop in _CSVW_DIALECT_KEYS:
            key = _CSVW_DIALECT_KEYS[prop]
            if key in dialect:
                raise ValueError(
                    f"The CSVW dialect of the source of triples map {triples_map_id} has several values "
                    f"for <{prop}>. Give one."
                )
            if key == 'header':
                dialect[key] = _csvw_boolean(value, prop, triples_map_id)
            elif key == 'trim':
                dialect[key] = str(value).lower() if str(value).lower() in ('start', 'end') \
                    else _csvw_boolean(value, prop, triples_map_id)
            elif not str(value):
                raise ValueError(
                    f"The CSVW dialect of the source of triples map {triples_map_id} has an empty <{prop}>."
                )
            else:
                dialect[key] = str(value)
        elif prop.startswith(CSVW_NAMESPACE) and prop != CSVW_ENCODING:
            LOGGER.warning(
                f"The CSVW dialect of the source of triples map {triples_map_id} declares <{prop}>, "
                f"which is not supported and is ignored."
            )
    if len(dialect.get('quoteChar', '"')) != 1:
        raise ValueError(
            f"The CSVW dialect of the source of triples map {triples_map_id} has the quoteChar "
            f"{dialect['quoteChar']!r}; only a single character is supported."
        )
    return json.dumps(dialect, sort_keys=True)
