__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import logging
import pytest
import morph_kgc

from morph_kgc.config.loaders import load_config
from morph_kgc.constants import LOGGING_NAMESPACE
from morph_kgc.materializer.pipeline import materialize_pipeline


TEST_DIR = os.path.dirname(os.path.realpath(__file__))


class _Records(logging.Handler):
    def __init__(self):
        super().__init__(logging.WARNING)
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


@pytest.fixture
def warnings_logged():
    handler = _Records()
    logger = logging.getLogger(LOGGING_NAMESPACE)
    logger.addHandler(handler)
    try:
        yield handler.messages
    finally:
        logger.removeHandler(handler)


@pytest.mark.parametrize('mapping_file', ['empty.ttl', 'no_mappings.yml'])
@pytest.mark.parametrize('output_format', ['N-TRIPLES', 'N-QUADS'])
def test_zero_rules(tmp_path, warnings_logged, mapping_file, output_format):
    """Mappings without rules give an empty knowledge graph and a warning, not a partitioner crash."""
    mapping_path = os.path.join(TEST_DIR, mapping_file)
    output = tmp_path / 'output.nt'
    output.write_text('<http://example.com/old> <http://example.com/p> "o" .\n', encoding='utf-8')
    config = (
        f'[CONFIGURATION]\noutput_format={output_format}\noutput_file={output.as_posix()}\n'
        f'[DataSource]\nmappings={mapping_path}'
    )

    assert morph_kgc.materialize_set(config) == set()
    assert len(morph_kgc.materialize(config)) == 0
    assert len(morph_kgc.materialize_oxigraph(config)) == 0
    file_config = load_config(config)
    assert materialize_pipeline(file_config, output='file') == 0
    output_path = file_config.get_output_file_path()
    # the output of an earlier run is removed
    assert not os.path.exists(output_path) or os.path.getsize(output_path) == 0

    assert any('give no mapping rules' in message for message in warnings_logged)
