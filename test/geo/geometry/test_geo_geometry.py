__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"


import warnings

import morph_kgc
import pytest

gpd = pytest.importorskip('geopandas')
from shapely.geometry import Point   # noqa: E402


MAPPING = '''
@prefix rml: <http://w3id.org/rml/> .
@prefix ex: <http://example.com/> .

<#CityMapping> a rml:TriplesMap ;
    rml:logicalSource [ rml:source "{source}" ; rml:referenceFormulation {formulation} ] ;
    rml:subjectMap [ rml:template "http://example.com/city/{{id}}" ] ;
    rml:predicateObjectMap [ rml:predicate ex:name ; rml:objectMap [ rml:reference "name" ] ] {geometry} .
'''

GEOMETRY = '; rml:predicateObjectMap [ rml:predicate ex:wkt ; rml:objectMap [ rml:reference "geometry" ] ]'


@pytest.mark.parametrize('file_format', ['parquet', 'shp'])
@pytest.mark.parametrize('with_geometry', [True, False])
def test_geo_geometry(tmp_path, file_format, with_geometry):
    """
    The geometry of a GeoParquet file or a Shapefile is read as WKT when a
    reference reads it, and the GeoDataFrame is not made invalid on the way
    (no 'Geometry column does not contain geometry' warning) (#377).
    """
    cities = gpd.GeoDataFrame(
        {'id': [1, 2], 'name': ['Madrid', 'Leuven']},
        geometry=[Point(-3.7, 40.42), Point(4.7, 50.88)], crs='EPSG:4326',
    )
    source = tmp_path / f'cities.{file_format}'
    if file_format == 'parquet':
        cities.to_parquet(source)
        formulation = 'rml:GeoParquet'
    else:
        cities.to_file(source)
        formulation = 'rml:CSV'   # a Shapefile is recognized by its extension
    mapping = tmp_path / 'mapping.ttl'
    mapping.write_text(MAPPING.format(
        source=source.as_posix(), formulation=formulation, geometry=GEOMETRY if with_geometry else '',
    ), encoding='utf-8')

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        triples = morph_kgc.materialize_set(f'[CONFIGURATION]\nnumber_of_processes=1\n[DataSource]\nmappings={mapping}')

    expected = {
        '<http://example.com/city/1> <http://example.com/name> "Madrid"',
        '<http://example.com/city/2> <http://example.com/name> "Leuven"',
    }
    if with_geometry:
        expected |= {
            '<http://example.com/city/1> <http://example.com/wkt> "POINT (-3.7 40.42)"',
            '<http://example.com/city/2> <http://example.com/wkt> "POINT (4.7 50.88)"',
        }
    assert triples == expected
    assert not [warning for warning in caught if 'does not contain geometry' in str(warning.message)]
