__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Files whose type follows from their extension, without referenceFormulation (PR #419)."""

import pytest

from morph_kgc.constants import RML_REFERENCE_FORMULATION


def test_yarrrml2_file_extensions(yarrrml2):
    yarrrml2.assert_output(__file__)


@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_file_extensions_no_formulation(yarrrml2, as_rml):
    # no reference formulation is invented for these files
    assert not yarrrml2.rml_objects(yarrrml2.rml(__file__, as_rml=as_rml), RML_REFERENCE_FORMULATION)


def test_yarrrml2_file_extensions_invalid_formulation(yarrrml2):
    yarrrml2.assert_rejected(__file__, 'mapping_invalid.yml', 'invalid reference formulation `parquet` in the '
                                                              'YARRRML source `people`')
