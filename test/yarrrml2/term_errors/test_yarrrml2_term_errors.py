__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
The errors on a term name the mapping and the position of the term (subject, predicate, object...),
and a blank-node predicate is rejected by the translator, as are a value that is not a scalar, a YAML
sequence as datatype or language, and a term with both a language and a datatype. A ~ that is not a term type is kept.
"""

import pytest


@pytest.mark.parametrize('mapping, message', [
    ('object_null', 'The object of the YARRRML mapping `person` requires a value'),
    ('predicate_null', 'The predicate of the YARRRML mapping `person` requires a value'),
    ('parameter_null', 'The value of a function parameter of the YARRRML mapping `person` requires a value'),
    ('blank_predicate', 'invalid termtype `blank` for the predicate of the YARRRML mapping `person`'),
    ('blank_predicate_reference', 'invalid termtype `blank` for the predicate of the YARRRML mapping `person`'),
    ('blank_inverse_predicate', 'invalid termtype `blank` for the predicate of the YARRRML mapping `person`'),
    # a value that is not a scalar, a YAML sequence as datatype or language, and both of them
    ('object_list', "The object of the YARRRML mapping `person` has the value `['x', 'y']`, which is a YAML sequence"),
    ('object_mapping', 'The object of the YARRRML mapping `person` has the value `{'),
    ('object_mapping', 'which is a YAML mapping and not an expression'),
    ('subject_list', 'The subject of the YARRRML mapping `person` has the value'),
    ('datatype_list', 'The object of the YARRRML mapping `person` has the datatype'),
    ('language_list', "The object of the YARRRML mapping `person` has the language `['en', 'nl']`"),
    ('language_datatype', 'The object of the YARRRML mapping `person` has both a language and a datatype'),
    ('combination_language_datatype', 'The object of the YARRRML mapping `person` has both a language and a datatype'),
    ('parameter_list', "in the YARRRML mapping `person` has the value `['x', 'y']`, which is a YAML sequence"),
])
@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_term_errors(yarrrml2, mapping, message, as_rml):
    yarrrml2.assert_rejected(__file__, f'mapping_{mapping}.yml', message, as_rml=as_rml)


def test_yarrrml2_term_errors_tilde(yarrrml2):
    yarrrml2.assert_lines(__file__)
