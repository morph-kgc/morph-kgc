__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
An inverse predicate puts s p o and o ip s in the same graphs, which a blank-node graph without a
value (graphs: null, {type: blank}) cannot do: each triples map would get fresh graphs of its own.
"""

import pytest


def test_yarrrml2_inverse_blank_graphs(yarrrml2):
    yarrrml2.assert_output(__file__)


@pytest.mark.parametrize('as_rml', [False, True])
@pytest.mark.parametrize('mapping', ['mapping_mapping_graph.yml', 'mapping_combination_graph.yml'])
def test_yarrrml2_inverse_blank_graphs_rejected(yarrrml2, mapping, as_rml):
    yarrrml2.assert_rejected(__file__, mapping, 'inverse predicate of the YARRRML mapping `person` requires its '
                                                'graphs to have a value', as_rml=as_rml)
