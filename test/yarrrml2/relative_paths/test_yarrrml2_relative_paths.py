__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""What a relative file path of a YARRRML source is relative to (PR #419)."""

import rdflib

from morph_kgc.constants import RML_CURRENT_WORKING_DIRECTORY, RML_MAPPING_DIRECTORY, RML_ROOT


def test_yarrrml2_relative_paths(yarrrml2):
    yarrrml2.assert_output(__file__)


def test_yarrrml2_relative_paths_working_directory_first(yarrrml2, monkeypatch):
    monkeypatch.chdir(yarrrml2.case_path(__file__, 'cwd'))
    yarrrml2.assert_output(__file__, 'mapping_both.yml', 'output_both.nq')


def test_yarrrml2_relative_paths_as_rml(yarrrml2):
    # the RML of YARRRML 2 always states the root: the folder of the mapping unless root is cwd
    roots = [root for _, root in yarrrml2.rml_triples(yarrrml2.rml(__file__), RML_ROOT)]
    assert sorted(roots) == sorted([rdflib.URIRef(RML_MAPPING_DIRECTORY)] * 3 +
                                   [rdflib.URIRef(RML_CURRENT_WORKING_DIRECTORY)])
