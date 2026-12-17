__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Inverse predicates and their conditions (PR #419)."""

import pytest


def test_yarrrml2_inverse_predicates(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_inverse_predicates_join(yarrrml2):
    yarrrml2.assert_output(__file__, 'mapping_join.yml', 'output_join.nq')


@pytest.mark.parametrize('mapping', ['mapping_join_mapping_condition.yml', 'mapping_join_po_condition.yml'])
@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_inverse_predicates_join_condition(yarrrml2, mapping, as_rml):
    yarrrml2.assert_rejected(__file__, mapping, 'inverse predicates and an object that refers to another mapping',
                             as_rml=as_rml)
