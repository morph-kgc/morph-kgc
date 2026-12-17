__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""YAML 1.2 core schema scalars in YARRRML (PR #419)."""

import rdflib

from morph_kgc.constants import RML_CONSTANT


def test_yarrrml2_yaml_scalars(yarrrml2):
    yarrrml2.assert_lines(__file__)


def test_yarrrml2_yaml_scalars_well_typed(yarrrml2):
    # no constant of the RML is an ill-typed literal
    for constant in yarrrml2.rml_objects(yarrrml2.rml(__file__), RML_CONSTANT):
        if isinstance(constant, rdflib.Literal) and constant.datatype is not None:
            assert constant.ill_typed is False, constant
