__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import morph_kgc


TEST_DIR = os.path.dirname(os.path.realpath(__file__))
EX = 'http://example.com/'


def _config(literal_escaping_chars):
    return {
        'CONFIGURATION': {'number_of_processes': '1', 'literal_escaping_chars': literal_escaping_chars},
        'DataSource': {'mappings': os.path.join(TEST_DIR, 'mapping.ttl')},
    }


def test_literal_escaping_chars():
    """
    A tab listed in literal_escaping_chars is written as the escape \\t, which
    N-Quads parsers accept (2.11.0 wrote a backslash followed by a tab), and the
    constant text of literals is not escaped by the option.
    """
    store = morph_kgc.materialize_oxigraph(_config('",\n,\r,\t'))
    values = {quad.predicate.value: quad.object.value for quad in store}
    assert values == {
        EX + 'constant': "it's\ta",
        EX + 'template': "it's\tAnn\tO'Neil",
        EX + 'reference': "Ann\tO'Neil",
    }


def test_literal_escaping_chars_constants():
    """The constant text of a literal keeps its value whatever literal_escaping_chars lists (#321)."""
    statements = morph_kgc.materialize_set(_config('",\''))
    assert {statement.strip() for statement in statements} == {
        f'<{EX}1> <{EX}constant> "it\'s\ta"',
        f'<{EX}1> <{EX}template> "it\'s\tAnn\tO\\\\\'Neil"',
        f'<{EX}1> <{EX}reference> "Ann\tO\\\\\'Neil"',
    }
