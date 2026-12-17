__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import morph_kgc
import pandas as pd

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def test_record_blank_nodes_in_memory():
    """In-memory DataFrames (a non-default index) and dictionaries."""
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, 'output.nq'))
    python_source = {
        'people_df': pd.DataFrame({'name': ['Ann', None, 'Ann']}, index=[7, 7, 3]),
        'people_dict': {'people': [{'name': 'Rex'}, {'age': 3}, {'name': 'Rex'}]},
    }
    mapping_path = os.path.join(TEST_DIR, 'mapping.ttl')
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'
    assert_isomorphic(g, morph_kgc.materialize(config, python_source))
