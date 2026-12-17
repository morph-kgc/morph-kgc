__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
A key that neither YARRRML 2 nor an extension defines, such as a misspelled key, is ignored with a
warning that names the key and where it is: at the root, in a source, a mapping, a predicate-object
combination, a term, a function, a function parameter or a condition (PR #419).
"""

import logging
import os

import pytest


_WARNINGS = (
    'Found the unknown key `rootUnknown` at the root of the YARRRML document',
    'Found the unknown key `sourceUnknown` in the YARRRML source `people`',
    'Found the unknown key `mappingUnknown` in the YARRRML mapping `person`',
    'Found the unknown key `pos` in the YARRRML mapping `person`',
    'Found the unknown key `subjectUnknown` in the subject of the YARRRML mapping `person`',
    'Found the unknown key `predicateUnknown` in the predicate of the YARRRML mapping `person`',
    'Found the unknown key `objectUnknown` in the object of the YARRRML mapping `person`',
    'Found the unknown key `combinationUnknown` in a predicate-object combination of the YARRRML mapping `person`',
    'Found the unknown key `functionUnknown` in the function of the YARRRML mapping `person`',
    'Found the unknown key `parameterUnknown` in a function parameter of the YARRRML mapping `person`',
    'Found the unknown key `conditionUnknown` in a condition of the YARRRML mapping `person`',
    'Found the unknown key `inlineSourceUnknown` in a source of the YARRRML mapping `inline`',
    'Found the unknown key `graphUnknown` in the graph of the YARRRML mapping `inline`',
)


def test_yarrrml2_unknown_keys(yarrrml2, caplog):
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        yarrrml2.assert_output(__file__)
    for warning in _WARNINGS:
        assert warning in caplog.text
    assert caplog.text.count('unknown key') == len(_WARNINGS)


@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_unknown_keys_rml(yarrrml2, caplog, as_rml):
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        yarrrml2.rml(__file__, as_rml=as_rml)
    assert caplog.text.count('unknown key') == len(_WARNINGS)


def test_yarrrml2_unknown_keys_legacy(yarrrml2, caplog):
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        actual = yarrrml2.materialize(__file__, 'mapping_legacy.yml')
    assert len(actual) == 1
    assert caplog.text.count('unknown key') == 1
    assert 'Found the unknown key `pos` in the YARRRML mapping `person`' in caplog.text


def test_yarrrml2_unknown_keys_none(yarrrml2, caplog):
    # a document with only known keys, short keys included, gives no warning
    key_aliases_test = os.path.join(os.path.dirname(yarrrml2.case_path(__file__)), 'key_aliases', 'test.py')
    with caplog.at_level(logging.WARNING, logger='morph_kgc'):
        yarrrml2.rml(key_aliases_test)
    assert 'unknown key' not in caplog.text
