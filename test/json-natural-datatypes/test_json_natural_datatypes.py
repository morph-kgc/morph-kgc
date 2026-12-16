__author__ = "Maxime Lefrançois"
__credits__ = ["Julián Arenas-Guerrero"]

__license__ = "Apache-2.0"


import os
import morph_kgc

from rdflib import Dataset
from morph_kgc.testing import assert_isomorphic


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


def _run(mapping, output):
    g = Dataset()
    g.parse(os.path.join(TEST_DIR, output))
    mapping_path = os.path.join(TEST_DIR, mapping)
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'
    assert_isomorphic(g, morph_kgc.materialize(config))


def test_json_integer_natural_datatype():
    """RML-Core: a JSON integer gives its natural RDF literal, "30"^^xsd:integer (RMLTC0012a-JSON
    of kg-construct/rml-core)."""
    _run('mapping.ttl', 'output.nq')


def test_json_integer_legacy_rml():
    """Legacy RML: the same values give simple literals (RMLTC0012a-JSON of
    RMLio/rml-test-cases)."""
    _run('mapping_legacy.ttl', 'output_legacy.nq')


def test_json_integer_unmatched_reference():
    """Another reference of the source that matches nothing in any record does not hide the
    integers of `year`: each reference is inferred from its own values."""
    _run('mapping_unmatched_reference.ttl', 'output_unmatched_reference.nq')


def test_json_integer_partial_reference():
    """`year` is 1927 in one record and the JSON string "1931" in the other, which has no
    `rating`: the string is not left out of the inference, so `year` gives simple literals."""
    _run('mapping_partial_reference.ttl', 'output_partial_reference.nq')


def test_json_integer_unused_r2rml_prefix():
    """A mapping in the current vocabulary that only declares the R2RML prefix is not a legacy
    mapping: only the IRIs in its triples count."""
    _run('mapping_r2rml_prefix.ttl', 'output_r2rml_prefix.nq')
