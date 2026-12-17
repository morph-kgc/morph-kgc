__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""A query over a file next to its access gives only the rows of the query (DuckDB, without db_url)."""

import pytest

from morph_kgc.constants import RML_QUERY, RML_SOURCE


def test_yarrrml2_file_query(yarrrml2):
    yarrrml2.assert_output(__file__)


@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_file_query_rml(yarrrml2, as_rml):
    graph = yarrrml2.rml(__file__, as_rml=as_rml)
    assert len(yarrrml2.rml_triples(graph, RML_QUERY)) == 3
    # the logical source of a query over a file has no rml:source, which would give the rows of the file
    assert not yarrrml2.rml_triples(graph, RML_SOURCE)
