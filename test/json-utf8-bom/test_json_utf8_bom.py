__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os

import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def test_json_utf8_bom():
    """A JSON file starting with a UTF-8 BOM, as many Windows tools write it, is read (#377)."""
    expected = Dataset()
    expected.parse(os.path.join(TEST_DIR, 'output.nq'))

    g_morph = morph_kgc.materialize(
        f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={os.path.join(TEST_DIR, "mapping.ttl")}'
    )

    assert_isomorphic(expected, g_morph)
