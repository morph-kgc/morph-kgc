__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
Shared helpers for the YARRRML 2 test cases (PR #419).

Every case directory holds one or more YARRRML mappings, their data and the
expected output (output.nq). The access paths of the mappings are relative to
the folder of the mapping, the default of YARRRML 2, so the cases run from the
repository root like every other test. The helpers are exposed through the
``yarrrml2`` fixture, as ``test/rml12/conftest.py`` does for RML 1.2.
"""

import os
import types

import pytest
import rdflib

import morph_kgc
from morph_kgc.mapping.formats.yarrrml import load_yarrrml
from morph_kgc.testing import assert_isomorphic


@pytest.fixture
def yarrrml2():
    """
    Expose the YARRRML 2 helpers to every test case under ``test/yarrrml2``. They are taken from the
    globals of this module and not from ``sys.modules['conftest']``, which is the last conftest.py
    that pytest imported, maybe the one of another suite.
    """
    return types.SimpleNamespace(**{name: value for name, value in globals().items() if not name.startswith('_')})


def case_path(test_file, *names):
    """A path in the directory of the test case that *test_file* belongs to."""
    return os.path.join(os.path.dirname(os.path.realpath(test_file)), *names)


def config(test_file, mappings='mapping.yml', extra=''):
    mapping_paths = ','.join(case_path(test_file, mapping) for mapping in mappings.split(','))
    return (f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes=1\n'
            f'[DataSource]\nmappings={mapping_paths}\n{extra}')


def materialize(test_file, mappings='mapping.yml', extra=''):
    """The graph that the case's mapping (or comma-separated mappings) generates."""
    return morph_kgc.materialize(config(test_file, mappings, extra))


def expected(test_file, output='output.nq'):
    graph = rdflib.Dataset()
    graph.parse(case_path(test_file, output), format='nquads')
    return graph


def assert_output(test_file, mappings='mapping.yml', output='output.nq', extra=''):
    """Assert that the case's mapping generates exactly the expected output."""
    assert_isomorphic(expected(test_file, output), materialize(test_file, mappings, extra))


def rml(test_file, mapping='mapping.yml', as_rml=True):
    """The RML rules of the case's mapping: as YARRRML 2 gives them, or as Morph-KGC executes them."""
    return load_yarrrml(case_path(test_file, mapping), as_rml=as_rml)


def rml_triples(graph, predicate):
    """The (subject, object) pairs of the triples with *predicate* (a string IRI)."""
    return set(graph.subject_objects(rdflib.URIRef(predicate)))


def rml_objects(graph, predicate):
    return set(graph.objects(None, rdflib.URIRef(predicate)))


def assert_rejected(test_file, mapping, message_fragment, as_rml=False):
    """Assert that the case's mapping is rejected with a ValueError mentioning *message_fragment*."""
    with pytest.raises(ValueError) as error:
        load_yarrrml(case_path(test_file, mapping), as_rml=as_rml)
    assert message_fragment.lower() in str(error.value).lower(), (
        f'expected an error mentioning {message_fragment!r}, got: {error.value}'
    )


def assert_lines(test_file, mappings='mapping.yml', output='output.nq', extra=''):
    """
    Assert that the case's mapping generates exactly the statements of the expected output, compared
    as N-Quads lines, so that lexical forms are compared as written. Only for outputs without blank nodes.
    """
    actual = {statement.strip() for statement in morph_kgc.materialize_set(config(test_file, mappings, extra))}
    with open(case_path(test_file, output), encoding='utf-8') as expected_file:
        expected_lines = {line.strip()[:-1].strip() for line in expected_file if line.strip()}
    assert actual == expected_lines
