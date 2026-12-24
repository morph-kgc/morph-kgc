__author__ = "Ioannis Dasoulas"
__credits__ = ["Julián Arenas-Guerrero","Ioannis Dasoulas"]

__license__ = "Apache-2.0"
__maintainer__ = "Ioannis Dasoulas"
__email__ = "ioannis.dasoulas@kuleuven.be"


import os
import pytest
import morph_kgc

from rdflib.graph import Graph
from rdflib import compare
import pandas as pd


def test_RMLTC0012d():
    df = pd.DataFrame({"fname":["Bob","Sue","Bob"],
     "lname":["Smith","Jones","Smith"], "amount":[30,20,30]})
    data_dict = {"variable1": df}

    mapping_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'mapping.ttl')
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'
    # a triples map with two subject maps is an error
    with pytest.raises(ValueError, match='has 2 rml:subjectMap'):
        morph_kgc.materialize(config, data_dict)
