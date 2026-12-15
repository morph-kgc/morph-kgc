__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os

import morph_kgc
import pandas as pd

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def test_dataframe_quotes():
    """
    A string value of a DataFrame wrapped in double quotes is read without
    them, and quotes inside a value are kept (#381).
    """
    expected = Dataset()
    expected.parse(os.path.join(TEST_DIR, 'output.nq'))

    films = pd.DataFrame({
        'id': [1, 2, 3, 4],
        'title': ['The "Big" Sleep', '"Metropolis"', '"', 'Rashomon'],
    })
    g_morph = morph_kgc.materialize(
        f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={os.path.join(TEST_DIR, "mapping.ttl")}',
        {'films': films},
    )

    assert_isomorphic(expected, g_morph)
