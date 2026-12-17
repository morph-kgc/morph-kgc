__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import os
import pytest
import morph_kgc


TEST_DIR = os.path.dirname(os.path.realpath(__file__))

PREFIXES = """
@prefix rml: <http://w3id.org/rml/> .
@prefix rr: <http://www.w3.org/ns/r2rml#> .
@prefix ql: <http://semweb.mmlab.be/ns/ql#> .
@prefix legacy: <http://semweb.mmlab.be/ns/rml#> .
@prefix ex: <http://example.com/> .
"""

LOGICAL_SOURCE = 'rml:logicalSource [ rml:source "test/invalid-triples-maps/people.csv" ; rml:referenceFormulation rml:CSV ]'
SUBJECT_MAP = 'rml:subjectMap [ rml:template "http://example.com/{id}" ]'
POM = 'rml:predicateObjectMap [ rml:predicate ex:name ; rml:objectMap [ rml:reference "name" ] ]'
VALID_TM = f'ex:Valid a rml:TriplesMap ; {LOGICAL_SOURCE} ; {SUBJECT_MAP} ; {POM} .'

CASES = {
    # RMLTC0012c, alone and next to a valid triples map
    'no_subject_map': (f'ex:TM a rml:TriplesMap ; {LOGICAL_SOURCE} ; {POM} .', 'has no rml:subjectMap'),
    'no_subject_map_next_to_valid': (
        f'ex:TM a rml:TriplesMap ; {LOGICAL_SOURCE} ; {POM} .\n{VALID_TM}', 'has no rml:subjectMap'),
    'untyped_no_subject_map': (f'ex:TM {LOGICAL_SOURCE} ; {POM} .', 'has no rml:subjectMap'),
    'misspelled_logical_source': (
        f'ex:TM a rml:TriplesMap ; {LOGICAL_SOURCE.replace("logicalSource", "logicalSorce")} ; '
        f'{SUBJECT_MAP} ; {POM} .', 'has no rml:logicalSource'),
    'no_logical_source': (f'ex:TM a rml:TriplesMap ; {SUBJECT_MAP} ; {POM} .', 'has no rml:logicalSource'),
    'non_asserted_no_logical_source': (
        f'ex:TM a rml:NonAssertedTriplesMap ; {SUBJECT_MAP} .\n{VALID_TM}', 'has no rml:logicalSource'),
    'two_subject_maps': (
        f'ex:TM a rml:TriplesMap ; {LOGICAL_SOURCE} ; {SUBJECT_MAP} ; rml:subject ex:s ; {POM} .',
        'has 2 rml:subjectMap'),
    'two_logical_sources': (
        f'ex:TM a rml:TriplesMap ; {LOGICAL_SOURCE} ; '
        'rml:logicalSource [ rml:source "test/invalid-triples-maps/people.csv" ] ; '
        f'{SUBJECT_MAP} ; {POM} .', 'has 2 rml:logicalSource'),
    # R2RML and legacy RML are rewritten to RML 1.2 before the check
    'r2rml_no_subject_map': (
        'ex:TM a rr:TriplesMap ; rr:logicalTable [ rr:tableName "people" ] ; '
        'rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ rr:column "name" ] ] .',
        'has no rml:subjectMap'),
    'legacy_rml_no_subject_map': (
        'ex:TM a rr:TriplesMap ; legacy:logicalSource [ legacy:source "test/invalid-triples-maps/people.csv" ; '
        'legacy:referenceFormulation ql:CSV ] ; '
        'rr:predicateObjectMap [ rr:predicate ex:name ; rr:objectMap [ legacy:reference "name" ] ] .',
        'has no rml:subjectMap'),
}


@pytest.mark.parametrize('case', sorted(CASES))
def test_invalid_triples_maps(tmp_path, case):
    """A triples map without exactly one logical source and one subject map is an error naming it."""
    mapping, message = CASES[case]
    mapping_path = tmp_path / 'mapping.ttl'
    mapping_path.write_text(PREFIXES + mapping, encoding='utf-8')
    config = f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={mapping_path.as_posix()}'
    with pytest.raises(ValueError, match=f"Triples map 'http://example.com/TM' {message}"):
        morph_kgc.materialize_set(config)


def test_valid_triples_map():
    """The valid triples map the cases are built from materializes."""
    config = (
        '[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\n'
        f'mappings={os.path.join(TEST_DIR, "valid.ttl")}'
    )
    assert morph_kgc.materialize_set(config) == {'<http://example.com/1> <http://example.com/name> "Ann"'}
