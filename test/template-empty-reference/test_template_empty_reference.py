__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import morph_kgc

from morph_kgc.mapping.partitioner import get_invariant_of_template
from morph_kgc.utils import get_references_in_template, parse_template


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def test_template_empty_reference():
    """An empty pair of braces '{}' in a template is the text '{}', as in 2.11.0, not a reference ''."""
    with open(os.path.join(TEST_DIR, 'output.nq'), encoding='utf-8') as output:
        expected = {line.strip() for line in output if line.strip()}

    mapping_path = os.path.join(TEST_DIR, 'mapping.ttl')
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'
    # the IRIs hold '{}', which the RDF parsers reject, so the statements are compared as text
    actual = {statement.strip() + ' .' for statement in morph_kgc.materialize_set(config)}

    assert actual == expected


def test_template_empty_reference_parts():
    assert parse_template('http://ex.com/x{}') == [('http://ex.com/x{}', False)]
    assert parse_template('x{}{v}') == [('x{}', False), ('v', True)]
    assert parse_template('{a}{}{b}') == [('a', True), ('{}', False), ('b', True)]
    assert get_references_in_template('x{}{v}') == ['v']
    assert get_references_in_template('http://ex.com/x{}') == []
    # the partitioner takes a template with only '{}' as constant text
    assert get_invariant_of_template('http://ex.com/x{}') == 'http://ex.com/x{}'
    assert get_invariant_of_template('x{}{v}') == 'x{}'
