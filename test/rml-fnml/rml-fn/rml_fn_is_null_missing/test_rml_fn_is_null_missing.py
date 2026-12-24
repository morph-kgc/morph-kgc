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
    # the default na_values, which list the empty string
    config = (f'[CONFIGURATION]\noutput_format=N-QUADS\n'
              f'[DataSource]\nmappings={os.path.join(TEST_DIR, mapping)}')
    assert_isomorphic(g, morph_kgc.materialize(config))


def test_rml_fn_is_null_missing():
    """
    rml-fn:isNull / rml-fn:isNotNull see a JSON null, an absent JSON field, an
    empty string and an empty CSV cell of a reference only they read; a plain
    reference to it still gives no triple for those records.
    """
    _assert_output('mapping.ttl', 'output.nq')


def test_rml_fn_is_null_missing_yarrrml():
    """A YARRRML condition {function: isNull, parameters: [[param, $(nick)]]} holds for missing values."""
    _assert_output('mapping.yml', 'output-yarrrml.nq')
