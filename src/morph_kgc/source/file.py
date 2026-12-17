from __future__ import annotations

__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""
File-based data source adapter
================================
Implements DataSourceAdapter for all file formats:
CSV, TSV, Excel, ODS, Parquet, GeoParquet, Shapefile, Feather, ORC,
Stata, SAS, SPSS, JSON/GeoJSON/JSONPath, XML/XPath.

The adapter is registered for every string in FILE_SOURCE_TYPES by
source/__init__.py.
"""

from typing import Any

import duckdb
import json
import re
import pandas as pd
import urllib.request
import xml.etree.ElementTree as et
from io import BytesIO

from jsonpath import JSONPath
from elementpath.xpath3 import XPath3Parser
from pathlib import Path
import elementpath

from ..constants.sources import (
    CSV, TSV, EXCEL, ODS, PARQUET, GEOPARQUET, SHP, FEATHER,
    ORC, STATA, SAS, SPSS, JSON, XML,
)
from ..constants.rml    import RML_QUERY
from ..constants.misc   import RECORD_INDEX_COLUMN
from ..utils            import normalize_hierarchical_data


# ── Internal helpers ──────────────────────────────────────────────────────────

def _source_uri(rml_rule) -> str:
    """Return the resolved file path or URL for the logical source."""
    return rml_rule.logical_source.value


def _read_tabular_view(rml_rule) -> pd.DataFrame:
    """Execute an arbitrary SQL-over-file query via DuckDB."""
    return duckdb.query(rml_rule.logical_source.value).df()


def _read_csv(rml_rule, references: list[str], file_source_type: str) -> pd.DataFrame:
    sep = "\t" if file_source_type == TSV else ","
    source = _source_uri(rml_rule)

    try:
        return pd.read_csv(
            source, usecols=references, sep=sep, dtype=str,
            encoding="utf-8", encoding_errors="strict",
            index_col=False, engine="c",
            keep_default_na=False, na_filter=False,
        )
    except Exception:
        # Declared separator didn't match the actual file (issue #81) —
        # fall back to delimiter auto-detection via the Python engine.
        return pd.read_csv(
            source, usecols=references, sep=None, dtype=str,
            encoding="utf-8", encoding_errors="strict",
            index_col=False, engine="python",
            keep_default_na=False, na_filter=False,
        )


def _read_parquet(rml_rule, references: list[str]) -> pd.DataFrame:
    return pd.read_parquet(_source_uri(rml_rule), columns=references)


def _geodataframe_to_dataframe(gdf, references: list[str]) -> pd.DataFrame:
    """
    A plain DataFrame of *gdf*, with its geometry as WKT strings when a
    reference reads it: writing strings into the geometry column of the
    GeoDataFrame would make it invalid (#377).
    """
    import geopandas as gpd

    if references is None:
        return pd.DataFrame(gdf)
    if isinstance(gdf, gpd.GeoDataFrame) and gdf.geometry.name in references:
        geometry = gdf.geometry
        df = pd.DataFrame(gdf.drop(columns=geometry.name))
        df[geometry.name] = geometry.to_wkt()
        return df[references]
    return pd.DataFrame(gdf)[references]


def _read_geoparquet(rml_rule, references: list[str]) -> pd.DataFrame:
    import geopandas as gpd
    return _geodataframe_to_dataframe(gpd.read_parquet(_source_uri(rml_rule)), references)


def _read_shapefile(rml_rule, references: list[str]) -> pd.DataFrame:
    import geopandas as gpd
    return _geodataframe_to_dataframe(gpd.read_file(_source_uri(rml_rule)), references)


def _read_feather(rml_rule, references: list[str]) -> pd.DataFrame:
    return pd.read_feather(_source_uri(rml_rule), columns=references)


def _read_orc(rml_rule, references: list[str]) -> pd.DataFrame:
    return pd.read_orc(_source_uri(rml_rule), columns=references)


def _read_stata(rml_rule, references: list[str]) -> pd.DataFrame:
    return pd.read_stata(_source_uri(rml_rule), columns=references, convert_categoricals=False)


def _read_sas(rml_rule) -> pd.DataFrame:
    return pd.read_sas(_source_uri(rml_rule))


def _read_spss(rml_rule, references: list[str]) -> pd.DataFrame:
    return pd.read_spss(_source_uri(rml_rule), usecols=references)


def _read_excel(rml_rule, references: list[str]) -> pd.DataFrame:
    return pd.read_excel(_source_uri(rml_rule), usecols=references, dtype=str)


def _read_ods(rml_rule, references: list[str]) -> pd.DataFrame:
    return pd.read_excel(
        _source_uri(rml_rule), usecols=references, dtype=str, engine="odf"
    )


_JSON_ROOT_BRACKET = re.compile(r"""^\$\[(['"])(.+)\1\]$""")


def strip_json_root(reference: str) -> str:
    """
    Removes the leading `$.` of a JSONPath reference, or its bracket notation (`$['name']`).
    References are evaluated relative to the iterator, so `$.name`, `$['name']` and `name`
    select the same field (RML-Core writes references as `$.name`, and `$['Country Code']` for
    a field name with a space).
    """
    if reference.startswith('$.'):
        return reference[2:]
    # the bracket notation of a field: $['Country Code'] or $["Country Code"]
    bracket = _JSON_ROOT_BRACKET.match(reference)
    return bracket.group(2) if bracket else reference


def alias_json_root_references(json_df: pd.DataFrame, references: list[str]) -> pd.DataFrame:
    """Adds a column for every `$.`-prefixed reference, copied from the column of the stripped reference."""
    for reference in references:
        stripped_reference = strip_json_root(reference)
        if stripped_reference != reference and stripped_reference in json_df.columns:
            json_df[reference] = json_df[stripped_reference]
    return json_df


# ── JSONPath filter references ────────────────────────────────────────────────
# A reference such as `MetaData[?(@.Variable.Id==357)].Nombre` is evaluated in
# each record that the iterator selects, as the references of XML sources are,
# and gives a list of values; a column of lists is then exploded, one row for
# each value. The other references are flattened as before.

def is_filter_reference(reference: str) -> bool:
    """Whether a JSONPath reference has a filter expression (`[?(...)]`)."""
    return '[?(' in reference


def _filter_reference_values(record: Any, reference: str) -> list:
    """The values that a filter reference selects in a record: nested arrays are flattened, objects and nulls left out."""
    expression = reference if reference.startswith('$') else '$.' + reference
    values = []
    pending = list(reversed(JSONPath(expression).parse(record)))
    while pending:
        value = pending.pop()
        if isinstance(value, list):
            pending.extend(reversed(value))
        elif value is not None and not isinstance(value, dict):
            values.append(value)
    return values


def select_json_objects(
    json_data: Any, iterator: str, projections: list[str], filter_references: list[str],
    record_column: str | None = None,
) -> list:
    """
    The flattened objects of the records that the iterator selects, holding the
    fields in `projections`. With filter references, every object also holds,
    under each filter reference, the list of the values the filter selects in
    its record, to be exploded with `explode_filter_references`. With
    `record_column`, every object also holds there the position of its record
    among those the iterator selects, all of them, whatever fields they hold.
    """
    if not filter_references and record_column is None:
        jsonpath_expression = iterator + '.(' + ','.join(projections) + ')'
        return list(normalize_hierarchical_data(JSONPath(jsonpath_expression).parse(json_data)))

    projection_expression = '$.(' + ','.join(projections) + ')'
    json_objects = []
    for position, record in enumerate(JSONPath(iterator).parse(json_data)):
        values = {reference: _filter_reference_values(record, reference) for reference in filter_references}
        if record_column is not None:
            values[record_column] = position
        if projections:
            record_objects = normalize_hierarchical_data(JSONPath(projection_expression).parse(record))
        else:
            record_objects = [{}]
        for json_object in record_objects:
            if isinstance(json_object, dict):
                json_objects.append({**json_object, **values})
    return json_objects


def explode_filter_references(json_df: pd.DataFrame, filter_references: list[str]) -> pd.DataFrame:
    """One row for every value of the filter references; a row whose filter selects nothing is removed."""
    if not filter_references:
        return json_df
    for reference in filter_references:
        json_df = json_df.explode(reference)
    json_df = json_df.dropna(axis=0, how='any', subset=filter_references).reset_index(drop=True)
    for reference in filter_references:
        # JSON integers stay integers, as with the other references
        inferred = json_df[reference].infer_objects()
        if pd.api.types.is_integer_dtype(inferred) and not pd.api.types.is_bool_dtype(inferred):
            json_df[reference] = inferred
    return json_df


def load_json_source(rml_rule) -> Any:
    """The parsed JSON document of the logical source of *rml_rule*."""
    source = _source_uri(rml_rule)

    if source.startswith("http://") or source.startswith("https://"):
        with urllib.request.urlopen(source) as r:
            return json.loads(r.read())
    # Read as bytes, so that the encoding is detected and a UTF-8 BOM, which
    # many Windows tools write, is accepted (#377).
    return json.loads(Path(source).read_bytes())


def json_reference_values(records: list, reference: str) -> list:
    """
    The values that *reference* reads in *records* (those the iterator
    selects) when `_read_json` reads it alone, to tell their types: an array
    gives one value per element, and so does a filter. A plain reference also
    gives None, or an object, for a record that holds its first key but not a
    value at its path: `_read_json` then gets a missing value in the column,
    which turns JSON integers into floats.
    """
    if is_filter_reference(reference):
        return [value for record in records for value in _filter_reference_values(record, reference)]
    path = strip_json_root(reference).split('.')
    values = []
    for record in records:
        if not isinstance(record, dict) or record.get(path[0]) is None:
            continue
        for json_object in normalize_hierarchical_data({path[0]: record[path[0]]}):
            if json_object[path[0]] is None:
                continue  # left out by `_read_json`, like a null first key
            value = json_object
            for key in path:
                value = value.get(key) if isinstance(value, dict) else None
            values.append(value)
    return values


def _read_json(rml_rule, references: list[str], record_column: str | None = None) -> pd.DataFrame:
    raw = load_json_source(rml_rule)
    iterator = rml_rule.logical_source.iterator

    filter_references = [reference for reference in references if is_filter_reference(reference)]
    plain_references = [reference for reference in references if not is_filter_reference(reference)]
    stripped_references = [strip_json_root(reference) for reference in plain_references]

    # select only the top level objects of the references to reduce intermediate results (THIS IS NOT STRICTLY NECESSARY)
    projections = [reference.split('.')[0] for reference in stripped_references]
    # normalize and remove nulls
    json_df = pd.json_normalize([
        json_object
        for json_object in select_json_objects(raw, iterator, projections, filter_references, record_column)
        if None not in json_object.values()
           and all(reference.split('.')[0] in json_object for reference in stripped_references)
    ])
    json_df = alias_json_root_references(json_df, plain_references)
    if record_column is not None:
        references = references + [record_column]

    # add columns with null values for those references in the mapping rule that are not present in the data file
    missing_references_in_df = list(set(references).difference(set(json_df.columns)))
    json_df[missing_references_in_df] = None
    json_df.dropna(axis=0, how='any', subset=[r for r in references if r in json_df.columns], inplace=True)

    return explode_filter_references(json_df, filter_references)


def _read_xml(rml_rule, references, record_column=None):
    source = _source_uri(rml_rule)
    iterator = rml_rule.logical_source.iterator

    if source.startswith("http://") or source.startswith("https://"):
        with urllib.request.urlopen(source) as xml_url:
            xml_string = xml_url.read()
        # Turn into file object for compatibility with iterparse
        with BytesIO(xml_string) as xml_file:
            return _parse_xml_file(xml_file, iterator, references, record_column)
    else:
        with Path(source).open(encoding='utf-8') as xml_file:
            return _parse_xml_file(xml_file, iterator, references, record_column)


def _parse_xml_file(xml_file, iterator, references, record_column=None):

    # Collect namespaces from XML document
    namespaces = {}
    for event, element in et.iterparse(xml_file, events=['end', 'start-ns']):
        if event == "start-ns":
            namespaces[element[0]] = element[1]
        elif event == "end":
            el = element
    parsed = et.ElementTree(el)
    xml_root = parsed.getroot()
    xpath_result = elementpath.iter_select(xml_root, iterator, namespaces=namespaces, parser=XPath3Parser)

    # we need to retrieve both ELEMENTS and ATTRIBUTES in the XML
    data_records = []
    for position, e in enumerate(xpath_result):
        data_record = []
        for reference in references:
            data_value = []
            reference = reference.replace('/@', '@')  # deals with `route/stop/@id`

            if reference.startswith('@'):
                element = None
                attribute = reference
            elif '@' in reference:
                element = reference.split('@')[0]
                attribute = reference.split('@')[1]
            else:
                element = reference
                attribute = None

            if element:
                for r in e.findall(element, namespaces=namespaces):
                    if attribute:
                        data_value.append(r.get(attribute))
                    else:
                        data_value.append(r.text)
            else:
                attribute = attribute[1:]  # do not use the starting @ from the attribute
                # A record without the attribute has no value for it, as one
                # whose element lacks it (r.get above): no triple for the rule.
                data_value.append(e.get(attribute))
            data_record.append(data_value)
        if record_column is not None:
            # the position of the record among those the iterator selects
            data_record.append([position])
        data_records.append(data_record)

    # IMPORTANT NOTES
    # XPath 3.0 is used (XPath 3.1 is in the roadmap of the elementpath library)
    # with XPath 3.1 the above could be achieved using just an XPath expression by including the references in it
    # for instance, the XPath expression: /root/[id,creator/name] obtaining for example ["2479", ["Julián", "Jhon"]]

    if record_column is not None:
        references = list(references) + [record_column]
    xml_df = pd.DataFrame.from_records(data_records, columns=references)

    # add columns with null values for those references in the mapping rule that are not present in the data file
    missing_references_in_df = list(set(references).difference(set(xml_df.columns)))
    xml_df[missing_references_in_df] = None
    xml_df.dropna(axis=0, how='any', inplace=True)

    for reference in references:
        xml_df = xml_df.explode(reference)

    return xml_df


# ── Adapter ───────────────────────────────────────────────────────────────────

def _read_tabular(rml_rule, refs: list[str] | None, source_format: str) -> pd.DataFrame:
    """Read a tabular file; *refs* None reads every column."""
    if source_format == GEOPARQUET:
        return _read_geoparquet(rml_rule, refs)
    elif source_format == SHP:
        return _read_shapefile(rml_rule, refs)
    elif source_format in [CSV, TSV]:
        return _read_csv(rml_rule, refs, source_format)
    elif source_format in EXCEL:
        return _read_excel(rml_rule, refs)
    elif source_format in ODS:
        return _read_ods(rml_rule, refs)
    elif source_format == PARQUET:
        return _read_parquet(rml_rule, refs)
    elif source_format in FEATHER:
        return _read_feather(rml_rule, refs)
    elif source_format == ORC:
        return _read_orc(rml_rule, refs)
    elif source_format == STATA:
        return _read_stata(rml_rule, refs)
    elif source_format in SAS:
        return _read_sas(rml_rule)
    elif source_format == SPSS:
        return _read_spss(rml_rule, refs)
    else:
        raise ValueError(
            f"FileAdapter: unrecognised file source type {source_format!r}."
        )


def with_record_index(data: pd.DataFrame, refs: list[str]) -> pd.DataFrame:
    """
    The columns *refs* of *data*, which holds every record of the source in
    order, and the position of each record in RECORD_INDEX_COLUMN.
    """
    data = data[refs].reset_index(drop=True)
    data[RECORD_INDEX_COLUMN] = range(len(data))
    return data


class FileAdapter:
    """DataSourceAdapter for file-based sources."""

    def get_data(
        self,
        config: Any,
        rml_rule: Any,
        references: set[str],
        python_source: dict | None = None,
        rml_mapping: Any | None = None,
    ) -> pd.DataFrame:
        source_format = rml_rule.logical_source.format_
        # the position of each record (blank nodes without expression)
        record_index = RECORD_INDEX_COLUMN in references
        refs = [reference for reference in references if reference != RECORD_INDEX_COLUMN]

        if rml_rule.logical_source.value_type == RML_QUERY:
            if record_index:
                raise ValueError(
                    f"Triples map {rml_rule.triples_map_id!r}: the records of an rml:query "
                    f"have no stable order, so blank nodes without expression cannot be "
                    f"generated for them."
                )
            return _read_tabular_view(rml_rule)
        elif source_format in JSON:
            return _read_json(rml_rule, refs, RECORD_INDEX_COLUMN if record_index else None)
        elif source_format in XML:
            return _read_xml(rml_rule, refs, RECORD_INDEX_COLUMN if record_index else None)
        elif record_index:
            # with no reference, every column is read, to know how many records there are
            return with_record_index(_read_tabular(rml_rule, refs or None, source_format), refs)
        else:
            return _read_tabular(rml_rule, refs, source_format)
