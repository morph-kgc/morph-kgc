__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import re
import pytest
import morph_kgc


def test_rml_fn_return_unknown_output_shared():
    """
    The error for an unknown rml:return names the execution of the mapping and
    the triples map, also when the execution is shared with term maps selecting
    another output (and is copied for each output).
    """
    mapping_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'mapping.ttl')
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'
    with pytest.raises(ValueError, match=re.escape("'http://example.org/base/#ParseURL' selects the output "
                                                   "'http://w3id.org/rml/fn/stringOutput'")) as error:
        morph_kgc.materialize(config)
    assert "'http://example.org/base/#TM'" in str(error.value)
