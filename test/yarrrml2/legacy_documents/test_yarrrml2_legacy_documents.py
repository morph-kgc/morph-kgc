__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
A document with the nested source list [[path~formulation]] of older Morph-KGC documents goes to the
older translator as a whole. Its other mappings may use the source shortcuts of YARRRML 2, which are
rewritten for it, while a source option it cannot write is rejected with a clear error. YAML booleans
and numbers are xsd:boolean, xsd:integer and xsd:double literals there too. The access paths are relative to the working directory.
"""


def test_yarrrml2_legacy_documents_mixed_sources(yarrrml2):
    yarrrml2.assert_output(__file__, 'mapping_mixed.yml', 'output_mixed.nq')


def test_yarrrml2_legacy_documents_mixed_rejected(yarrrml2):
    yarrrml2.assert_rejected(__file__, 'mapping_mixed_null_values.yml',
                             'The YARRRML mappings `nested` use the nested source list [[path~formulation]] of '
                             'older Morph-KGC documents, which cannot be mixed with the source of the mapping '
                             '`null_values`, which uses `nullValues`')


def test_yarrrml2_legacy_documents_boolean(yarrrml2):
    yarrrml2.assert_lines(__file__, 'mapping_boolean.yml', 'output_boolean.nq')


def test_yarrrml2_legacy_documents_numbers(yarrrml2):
    yarrrml2.assert_lines(__file__, 'mapping_numbers.yml', 'output_numbers.nq')
