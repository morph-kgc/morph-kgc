__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""The default term type of objects, as in Morph-KGC 2.11.0 (PR #419)."""


def test_yarrrml2_object_term_types(yarrrml2):
    yarrrml2.assert_output(__file__)
