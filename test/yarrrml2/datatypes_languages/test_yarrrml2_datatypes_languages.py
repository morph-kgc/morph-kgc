__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Datatypes and languages of objects, constant or from the data (PR #419)."""


def test_yarrrml2_datatypes_languages(yarrrml2):
    yarrrml2.assert_output(__file__)
