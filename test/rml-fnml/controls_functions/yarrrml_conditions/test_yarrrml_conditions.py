__author__ = "Achim Reiz"
__license__ = "Apache-2.0"

"""
A YARRRML condition that is not a join only generates the term when it holds,
translated into the built-in grel:controls_if (#330): on subjects, on
objects, keeping their term type (an IRI template is percent-encoded and
resolved against the base IRI), and several of them together.
"""

import os
import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


def test_yarrrml_conditions():
    g = Dataset()
    g.parse(os.path.join(os.path.dirname(os.path.realpath(__file__)), 'output.nq'))

    mapping_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'mapping.yarrrml')
    csv_path = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), 'cars.csv')
    config = f'[CONFIGURATION]\nbase_iri=http://example.com/base/\n[DataSource]\nmappings:{mapping_path}\nfile_path:{csv_path}'
    g_morph = morph_kgc.materialize(config)

    assert_isomorphic(g, g_morph)
