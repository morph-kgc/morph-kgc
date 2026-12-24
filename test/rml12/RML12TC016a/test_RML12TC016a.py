__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
RML12TC016a: Language, direction and datatype maps of the base triples map of a
triple-term map with an rml:joinCondition
"""


def test_RML12TC016a(rml12):
    rml12.assert_matches(__file__, 'output.nt', 'N-TRIPLES')
