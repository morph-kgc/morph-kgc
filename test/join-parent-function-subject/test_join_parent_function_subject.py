__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def _assert_output(mapping, output):
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, output), format='nquads')
    config = (f'[CONFIGURATION]\noutput_format=N-QUADS\n'
              f'[DataSource]\nmappings={os.path.join(TEST_DIR, mapping)}')
    assert_isomorphic(g, morph_kgc.materialize(config))


def test_join_parent_function_subject():
    """
    A function-valued subject map of the parent of a join (grel:controls_if,
    grel:toUpperCase) reads the parent's columns: only the parents whose
    condition holds are linked (2.11.0 raised KeyError).
    """
    _assert_output('mapping.ttl', 'output.nq')


def test_join_parent_function_subject_yarrrml():
    """A YARRRML condition on a mapping that is the parent of a join (S8)."""
    _assert_output('mapping.yml', 'output-yarrrml.nq')
