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


def test_RMLTC0012d():
    dict1 = {
    "persons": [
        {"fname":"Bob","lname":"Smith","amount":30},
        {"fname":"Sue","lname":"Jones","amount":20},
        {"fname":"Bob","lname":"Smith","amount":30}
    ]
    }
    data_dict = {"variable1":dict1}

    mapping_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'mapping.ttl')
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'
    # a triples map with two subject maps is an error
    with pytest.raises(ValueError, match='has 2 rml:subjectMap'):
        morph_kgc.materialize(config,data_dict)
