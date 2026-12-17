__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import configparser
import pytest
import morph_kgc

from morph_kgc.config.loaders import load_config


TEST_DIR = os.path.dirname(os.path.realpath(__file__))
MAPPING_PATH = os.path.join(TEST_DIR, 'mapping.ttl')


def test_long_ini_string():
    """An INI string with a line longer than a path can be is INI text, not a path (OSError: File name too long)."""
    config = f'[CONFIGURATION]\n# {"x" * 300}\nnumber_of_processes=1\n[DataSource]\nmappings={MAPPING_PATH}\n'
    assert morph_kgc.materialize_set(config) == {'<http://example.com/1> <http://example.com/name> "Ann"'}


def test_long_single_line_string():
    """A single-line string too long to be a path is parsed as INI text, which it is not either."""
    with pytest.raises(configparser.MissingSectionHeaderError):
        load_config('x' * 5000)


def test_ini_file_path_string(tmp_path):
    """A string naming an existing file is still read as the path of the config file."""
    config_path = tmp_path / 'config.ini'
    config_path.write_text(f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={MAPPING_PATH}\n',
                           encoding='utf-8')
    assert morph_kgc.materialize_set(str(config_path)) == {'<http://example.com/1> <http://example.com/name> "Ann"'}
