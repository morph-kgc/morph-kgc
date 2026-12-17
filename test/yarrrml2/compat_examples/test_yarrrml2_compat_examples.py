__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
The YARRRML files of the repository give the same triples as Morph-KGC 2.11.0 on the YARRRML 2
translator (PR #419): named source shortcuts, `equal` joins and paths relative to the working
directory. output_json.nq and output_xml.nq are the output of Morph-KGC 2.11.0.
"""

import os

import pytest
import rdflib

import morph_kgc
from morph_kgc.testing import assert_isomorphic

REPOSITORY = os.path.abspath(os.path.join(os.path.dirname(os.path.realpath(__file__)), '..', '..', '..'))


def _materialize(mapping):
    return morph_kgc.materialize(f'[CONFIGURATION]\noutput_format=N-QUADS\nnumber_of_processes=1\n'
                                 f'[DataSource]\nmappings={mapping}')


def _expected(path):
    graph = rdflib.Dataset()
    graph.parse(path, format='nquads')
    return graph


@pytest.mark.parametrize('example', ['json', 'xml'])
def test_yarrrml2_compat_examples(yarrrml2, monkeypatch, example):
    # the examples use paths relative to their own folder, and are run from there
    example_dir = os.path.join(REPOSITORY, 'examples', example)
    monkeypatch.chdir(example_dir)
    actual = _materialize(os.path.join(example_dir, f'mapping.{example}.yaml'))
    assert_isomorphic(_expected(yarrrml2.case_path(__file__, f'output_{example}.nq')), actual)


@pytest.mark.parametrize('from_case_dir', [False, True])
def test_yarrrml2_compat_examples_complex_json(monkeypatch, from_case_dir):
    # data.json is relative to the working directory in Morph-KGC 2.11.0 and to the folder of the
    # mapping in YARRRML 2: both work, and give the output of the equivalent RML mapping
    case_dir = os.path.join(REPOSITORY, 'test', 'rml-core', 'json', 'complex')
    if from_case_dir:
        monkeypatch.chdir(case_dir)
    actual = _materialize(os.path.join(case_dir, 'mapping.yaml'))
    assert_isomorphic(_expected(os.path.join(case_dir, 'output.nq')), actual)
