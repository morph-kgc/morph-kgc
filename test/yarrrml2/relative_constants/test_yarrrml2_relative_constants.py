__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
The returned RML rules (as_rml) write the relative constant IRIs resolved against the applicable base
(of the mapping, or of the document), as Morph-KGC resolves them when it executes the rules, so the
serialized rules give the same triples. Without any base they stay relative.
"""

import shutil

import rdflib

import morph_kgc
from morph_kgc.constants import RML_CONSTANT
from morph_kgc.testing import assert_isomorphic


def test_yarrrml2_relative_constants(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_relative_constants_serialized(yarrrml2, tmp_path):
    # the serialized rules are read from another folder, where their relative IRIs would be resolved
    shutil.copy(yarrrml2.case_path(__file__, 'people.csv'), tmp_path / 'people.csv')
    rules_path = tmp_path / 'rules.ttl'
    yarrrml2.rml(__file__).serialize(rules_path, format='turtle')
    constants = yarrrml2.rml_objects(rdflib.Graph().parse(rules_path, format='turtle'), RML_CONSTANT)
    assert all(str(constant).startswith('http') for constant in constants if isinstance(constant, rdflib.URIRef))

    actual = morph_kgc.materialize(f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes=1\n'
                                   f'[DataSource]\nmappings={rules_path}')
    assert_isomorphic(yarrrml2.expected(__file__), actual)


def test_yarrrml2_relative_constants_no_base(yarrrml2):
    graph = yarrrml2.rml(__file__, 'mapping_no_base.yml')
    assert rdflib.URIRef('Thing') in yarrrml2.rml_objects(graph, RML_CONSTANT)
