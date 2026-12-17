__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
A mapping with a condition and without subjects that is the parent of a join is rejected: the fresh
blank node of its records cannot carry the condition, so the join would link to every record.
"""

import pytest


@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_subjectless_join_parent(yarrrml2, as_rml):
    yarrrml2.assert_rejected(__file__, 'mapping.yml', 'The YARRRML mapping `student` has a condition and no '
                                                      'subjects, and is the parent of a join of the YARRRML '
                                                      'mapping `teacher`', as_rml=as_rml)
