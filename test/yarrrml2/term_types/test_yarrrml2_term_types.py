__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Term types of subjects, objects and graphs (PR #419)."""



def test_yarrrml2_term_types(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_term_types_unsafe_iri(yarrrml2):
    yarrrml2.assert_lines(__file__, 'mapping_unsafe.yml', 'output_unsafe.nq')


def test_yarrrml2_term_types_blank_graph(yarrrml2):
    yarrrml2.assert_output(__file__, 'mapping_blank_graph.yml', 'output_blank_graph.nq')
