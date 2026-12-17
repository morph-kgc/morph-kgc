__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import pytest
import morph_kgc


def test_rml_fn_return_unknown_output():
    """An rml:return naming an output the function does not declare is rejected, naming the function and the output. PR #419"""
    mapping_path = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'mapping.ttl')
    config = f'[CONFIGURATION]\noutput_format=N-QUADS\n[DataSource]\nmappings={mapping_path}'
    with pytest.raises(ValueError, match='stringOutput.*parseURL'):
        morph_kgc.materialize(config)
