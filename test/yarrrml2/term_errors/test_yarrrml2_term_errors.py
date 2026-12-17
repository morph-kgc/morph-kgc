__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
The errors on a term name the mapping and the position of the term (subject, predicate, object...),
and a blank-node predicate is rejected by the translator. A ~ that is not a term type is kept.
"""

import pytest


@pytest.mark.parametrize('mapping, message', [
    ('object_null', 'The object of the YARRRML mapping `person` requires a value'),
    ('predicate_null', 'The predicate of the YARRRML mapping `person` requires a value'),
    ('parameter_null', 'The value of a function parameter of the YARRRML mapping `person` requires a value'),
    ('blank_predicate', 'invalid termtype `blank` for the predicate of the YARRRML mapping `person`'),
    ('blank_predicate_reference', 'invalid termtype `blank` for the predicate of the YARRRML mapping `person`'),
    ('blank_inverse_predicate', 'invalid termtype `blank` for the predicate of the YARRRML mapping `person`'),
])
@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_term_errors(yarrrml2, mapping, message, as_rml):
    yarrrml2.assert_rejected(__file__, f'mapping_{mapping}.yml', message, as_rml=as_rml)


def test_yarrrml2_term_errors_tilde(yarrrml2):
    yarrrml2.assert_lines(__file__)
