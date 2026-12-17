__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Invalid YARRRML 2 documents are rejected with a ValueError that says why (PR #419)."""

import pytest


@pytest.mark.parametrize('mapping, message', [
    ('empty_mapping', 'must have content'),
    ('undefined_source', 'undefined source `people`'),
    ('undefined_parent', 'undefined parent mapping `nobody`'),
    ('join_three_expressions', 'invalid join condition'),
    ('join_function', 'join condition'),
    ('blank_constant', 'blank node cannot have the constant value `abc`'),
    ('inverse_literal', 'requires an IRI or blank-node object'),
    ('invalid_term_type', 'invalid termtype `literal`'),
    ('empty_prefix', 'prefix names cannot be empty'),
    ('relative_base', 'base must be an absolute IRI'),
    ('mixed_formulations', 'must have the same reference formulation'),
    ('namespaces_csv', 'require the XPath reference formulation'),
    ('invalid_root', 'invalid root `home`'),
    ('condition_shortcut', 'condition shortcut'),
])
@pytest.mark.parametrize('as_rml', [False, True])
def test_yarrrml2_invalid_documents(yarrrml2, mapping, message, as_rml):
    yarrrml2.assert_rejected(__file__, f'mapping_{mapping}.yml', message, as_rml=as_rml)
