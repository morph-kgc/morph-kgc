__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import rdflib
import morph_kgc


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def test_constant_literal_lexical_forms():
    """
    Constant literals keep the lexical form written in the mapping, which rdflib
    normalizes on parse. Compared as strings: isomorphism checks treat the
    normalized and the original lexical forms as the same literal.
    """
    mapping_path = os.path.join(TEST_DIR, 'mapping.ttl')
    config = f'[CONFIGURATION]\noutput_format=N-TRIPLES\n[DataSource]\nmappings={mapping_path}'
    with open(os.path.join(TEST_DIR, 'output.nt'), encoding='utf-8') as expected_file:
        expected = {line.removesuffix(' .') for line in expected_file.read().splitlines() if line.strip()}
    assert {triple.rstrip() for triple in morph_kgc.materialize_set(config)} == expected
    # rdflib normalizes literals again once parsing the mapping is over
    assert rdflib.NORMALIZE_LITERALS
    assert str(rdflib.Literal('1.50', datatype=rdflib.XSD.double)) == '1.5'
