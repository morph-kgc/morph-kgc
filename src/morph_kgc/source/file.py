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

from typing import Any, Optional

import codecs
import duckdb
import gzip
import importlib
import json
import logging
import re
import tarfile
import zipfile
import pandas as pd
import urllib.parse
import urllib.request
import xml.etree.ElementTree as et
from io import BytesIO, StringIO

from jsonpath import JSONPath
from elementpath.xpath3 import XPath3Parser
from pathlib import Path
import elementpath

from ..constants.sources import (
    CSV, TSV, EXCEL, ODS, PARQUET, GEOPARQUET, SHP, FEATHER,
    ORC, STATA, SAS, SPSS, JSON, XML,
)
from ..constants.rml    import (
    RML_QUERY, RML_UTF8, RML_UTF16, RML_ENCODING, RML_COMPRESSION, RML_COMPRESSION_NONE, RML_COMPRESSION_GZIP,
    RML_COMPRESSION_ZIP, RML_COMPRESSION_TAR_XZ, RML_COMPRESSION_TAR_GZ,
)
from ..constants.misc   import LOGGING_NAMESPACE, RECORD_INDEX_COLUMN
from ..utils            import normalize_hierarchical_data

LOGGER = logging.getLogger(LOGGING_NAMESPACE)


# ── Internal helpers ──────────────────────────────────────────────────────────

def _source_uri(rml_rule) -> str:
    """Return the resolved file path or URL for the logical source."""
    return rml_rule.logical_source.value


def _is_url(source: str) -> bool:
    return source.startswith("http://") or source.startswith("https://")


# ── RML-IO source options: encoding and compression ───────────────────────────

_PYTHON_ENCODINGS = {RML_UTF8: "utf-8", RML_UTF16: "utf-16"}

# the file types whose readers take rml:compression and rml:encoding
_DECODED_SOURCE_TYPES = [CSV, TSV] + JSON + XML


def _source_encoding(rml_rule) -> str | None:
    """The Python codec of the rml:encoding of the source, None when it has none."""
    encoding = rml_rule.logical_source.encoding
    return _PYTHON_ENCODINGS[encoding] if encoding else None


def _is_compressed(rml_rule) -> bool:
    """Whether the source declares an rml:compression, rml:none included."""
    return bool(rml_rule.logical_source.compression)


def _archive_member(names: list[str], source: str) -> str:
    """
    The member of an archive that holds the data: its only file, or else its
    first one, leaving out hidden files and macOS resource forks.
    """
    # the '' and '.' components of a name such as './data.csv', which
    # `tar -C dir -czf x.tgz .` writes, are no hidden files
    data_names = [
        name for name in names
        if not any(part.startswith('.') or part == '__MACOSX'
                   for part in name.split('/') if part not in ('', '.'))
    ]
    if not data_names:
        raise ValueError(f"The compressed source {source!r} holds no data file.")
    if len(data_names) > 1:
        LOGGER.warning(
            f"The compressed source {source!r} holds several files; reading the first one, "
            f"{data_names[0]!r}, and ignoring {data_names[1:]}."
        )
    return data_names[0]


def _decompress(data: bytes, compression: str, source: str) -> bytes:
    """The content of a source compressed with an rml:compression algorithm."""
    try:
        if compression == RML_COMPRESSION_NONE:
            return data
        if compression == RML_COMPRESSION_GZIP:
            return gzip.decompress(data)
        if compression == RML_COMPRESSION_ZIP:
            with zipfile.ZipFile(BytesIO(data)) as archive:
                names = [info.filename for info in archive.infolist() if not info.is_dir()]
                return archive.read(_archive_member(names, source))
        if compression in (RML_COMPRESSION_TAR_XZ, RML_COMPRESSION_TAR_GZ):
            mode = "r:xz" if compression == RML_COMPRESSION_TAR_XZ else "r:gz"
            with tarfile.open(fileobj=BytesIO(data), mode=mode) as archive:
                members = {member.name: member for member in archive.getmembers() if member.isfile()}
                return archive.extractfile(members[_archive_member(list(members), source)]).read()
    except (OSError, EOFError, zipfile.BadZipFile, tarfile.TarError) as e:
        raise ValueError(
            f"The source {source!r} could not be decompressed as <{compression}> "
            f"(its <{RML_COMPRESSION}>): {e}"
        ) from e
    raise ValueError(f"Unsupported <{RML_COMPRESSION}> {compression!r} of the source {source!r}.")


def _read_source_bytes(rml_rule) -> bytes:
    """The bytes of a file or URL source, decompressed with its rml:compression."""
    source = _source_uri(rml_rule)
    if _is_url(source):
        with urllib.request.urlopen(source) as r:
            data = r.read()
    else:
        data = Path(source).read_bytes()
    if _is_compressed(rml_rule):
        data = _decompress(data, rml_rule.logical_source.compression, source)
    else:
        data = _decompress_by_extension(data, source)
    return data


# The compressions pandas infers from the extension of a file (compression='infer'), for the sources
# read as bytes here, which declare no rml:compression
_EXTENSION_COMPRESSIONS = (
    (('.tar.gz', '.tgz'), RML_COMPRESSION_TAR_GZ),
    (('.tar.xz', '.txz'), RML_COMPRESSION_TAR_XZ),
    (('.gz',), RML_COMPRESSION_GZIP),
    (('.zip',), RML_COMPRESSION_ZIP),
)
# tar archives and single files that have no rml:compression value
_EXTENSION_TAR_MODES = ((('.tar.bz2', '.tbz2', '.tbz'), 'r:bz2'), (('.tar',), 'r:'))
_EXTENSION_STREAMS = (('.bz2', 'bz2'), ('.xz', 'lzma'))


def _extension_compression(source: str) -> Optional[str]:
    """The extension of *source* (a path or a URL) that tells its compression, if any."""
    name = (urllib.parse.urlparse(source).path if _is_url(source) else source).lower()
    extensions = [e for es, _ in _EXTENSION_COMPRESSIONS + _EXTENSION_TAR_MODES for e in es]
    extensions += [e for e, _ in _EXTENSION_STREAMS]
    return next((e for e in extensions if name.endswith(e)), None)


def _decompress_by_extension(data: bytes, source: str) -> bytes:
    """The content of a source whose file extension tells its compression, as pandas infers it."""
    extension = _extension_compression(source)
    if extension is None:
        return data
    for extensions, compression in _EXTENSION_COMPRESSIONS:
        if extension in extensions:
            return _decompress(data, compression, source)
    try:
        for extensions, mode in _EXTENSION_TAR_MODES:
            if extension in extensions:
                with tarfile.open(fileobj=BytesIO(data), mode=mode) as archive:
                    members = {member.name: member for member in archive.getmembers() if member.isfile()}
                    return archive.extractfile(members[_archive_member(list(members), source)]).read()
        module = dict(_EXTENSION_STREAMS)[extension]
        return importlib.import_module(module).decompress(data)
    except (OSError, EOFError, ValueError, tarfile.TarError) as e:
        if isinstance(e, ValueError) and 'holds no data file' in str(e):
            raise
        raise ValueError(f"The source {source!r} could not be decompressed as its extension {extension!r} "
                         f"says: {e}") from e


def _utf16_codec_without_bom(data: bytes) -> str:
    """
    The byte order of UTF-16 data without a byte order mark: big-endian, which
    RFC 2781 (section 4.3) says it SHOULD be read as, unless the zero bytes of
    its first characters, which most text in a Latin script has as their high
    byte, are those of little-endian, as Windows tools write it.
    """
    head = data[:4096]
    even_zeros = head[0::2].count(0)
    odd_zeros = head[1::2].count(0)
    return "utf-16-le" if odd_zeros > even_zeros else "utf-16-be"


def _decode(data: bytes, encoding: str, source: str) -> str:
    """The text of a source in the Python codec *encoding* of its rml:encoding."""
    codec = encoding
    if encoding == "utf-8":
        # a UTF-8 BOM, which many Windows tools write, is accepted (#377)
        codec = "utf-8-sig"
    elif encoding == "utf-16" and not data.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        codec = _utf16_codec_without_bom(data)
    try:
        return data.decode(codec)
    except UnicodeDecodeError as e:
        byte_order = {"utf-16-be": "; without a byte order mark, it was read as big-endian",
                      "utf-16-le": "; without a byte order mark, it was read as little-endian"}.get(codec, "")
        raise ValueError(
            f"The source {source!r} could not be decoded as {encoding.upper()} "
            f"(its <{RML_ENCODING}>{byte_order}): {e}"
        ) from e


def _read_tabular_view(rml_rule) -> pd.DataFrame:
    """Execute an arbitrary SQL-over-file query via DuckDB."""
    return duckdb.query(rml_rule.logical_source.value).df()


def _read_csv(rml_rule, references: list[str], file_source_type: str) -> pd.DataFrame:
    sep = "\t" if file_source_type == TSV else ","
    declared_encoding = _source_encoding(rml_rule)
    encoding = declared_encoding or "utf-8"
    # the CSVW dialect of a csvw:Table source
    csv_dialect = rml_rule.logical_source.csv_dialect
    dialect = json.loads(csv_dialect) if csv_dialect else None
    # a comment prefix or a delimiter of several characters is handled on the text, which the
    # C engine of pandas then reads (see _rewrite_csv_text)
    rewrite = dialect is not None and ('commentPrefix' in dialect or len(dialect.get('delimiter', sep)) > 1)
    read_sep = None
    if declared_encoding or rewrite:
        # decoded here, as JSON and XML are, to read UTF-16 without a byte order mark
        # (RML-IO rml:encoding), and decompressed whatever the file extension says
        text = _decode(_read_source_bytes(rml_rule), encoding, _source_uri(rml_rule))
        if rewrite:
            text, read_sep = _rewrite_csv_text(
                text, dialect.get('delimiter', sep), dialect.get('quoteChar', '"'),
                dialect.get('commentPrefix'), _source_uri(rml_rule),
            )
        source = lambda: StringIO(text)
    elif _is_compressed(rml_rule):
        # decompressed whatever the file extension says (RML-IO rml:compression)
        content = _read_source_bytes(rml_rule)
        source = lambda: BytesIO(content)
    else:
        source = lambda: _source_uri(rml_rule)

    if dialect is not None:
        return _read_csv_with_dialect(source(), references, dialect, sep, encoding, _source_uri(rml_rule),
                                      read_sep=read_sep)
    try:
        return pd.read_csv(
            source(), usecols=references, sep=sep, dtype=str,
            encoding=encoding, encoding_errors="strict",
            index_col=False, engine="c",
            keep_default_na=False, na_filter=False,
        )
    except Exception:
        # Declared separator didn't match the actual file (issue #81) —
        # fall back to delimiter auto-detection via the Python engine.
        return pd.read_csv(
            source(), usecols=references, sep=None, dtype=str,
            encoding=encoding, encoding_errors="strict",
            index_col=False, engine="python",
            keep_default_na=False, na_filter=False,
        )


# Single characters that stand in for a delimiter of several characters: the
# first one the text does not hold is used.
_SEPARATOR_STAND_INS = ("\x1f", "\x1e", "\x1d", "\x1c", "\x1a", "\x19", "\x18", "\x17",
                        "\x16", "\x15", "\x14", "\x13", "\x12", "\x11", "\x10", "\x0f",
                        "\x0e", "\x08", "\x07", "\x06", "\x05", "\x04", "\x03", "\x02", "\x01")

_LINE_END = re.compile(r"\r\n|\n|\r")
_LINE = re.compile(r"[^\r\n]*(?:\r\n|\n|\r|$)")

# States of _rewrite_csv_text: at the start of a cell, within an unquoted cell,
# within a quoted cell, and just after a quote character within a quoted cell
# (the end of the quoted part, or the first of a doubled quote).
_CELL_START, _UNQUOTED, _QUOTED, _QUOTE_IN_QUOTED = range(4)


def _rewrite_csv_text(text: str, delimiter: str, quote_char: str, comment_prefix: str | None,
                      name: str) -> tuple[str, str]:
    """
    Rewrite the text of a CSV file with a CSVW dialect so that the C engine of
    pandas reads it with a single-character separator, honouring quoted cells.

    - The rows that start with *comment_prefix* are dropped. Only rows are: a
      line within a quoted cell that spans several lines is part of its cell.
    - A *delimiter* of several characters outside quoted cells is replaced by
      a control character that the text does not hold (the regular expression
      separators of the Python engine of pandas ignore quoting).

    A quoted cell is read the way the C engine reads it: a quote character
    opens one only at the start of a cell, a doubled quote character within it
    is an escaped quote, and the characters after its closing quote are part of
    the cell. Returns the rewritten text and the separator to read it with.
    """
    if quote_char in delimiter or "\n" in delimiter or "\r" in delimiter:
        raise ValueError(
            f"The CSVW dialect of the CSV source {name!r} has the delimiter {delimiter!r}, which holds "
            f"its quote character or a line break."
        )
    if len(delimiter) == 1:
        separator = delimiter
    else:
        separator = next((c for c in _SEPARATOR_STAND_INS if c not in text), None)
        if separator is None:
            raise ValueError(
                f"The CSV source {name!r} holds every control character, so its delimiter {delimiter!r} "
                f"of several characters cannot be read."
            )

    if quote_char not in text:
        # no quoted cell: every line is a row (str.splitlines would also break at the Unicode line
        # separators, which do not end a row of a CSV file)
        if comment_prefix is not None:
            text = "".join(line for line in _LINE.findall(text) if not line.startswith(comment_prefix))
        return text.replace(delimiter, separator), separator

    token = re.compile("|".join(re.escape(t) for t in (delimiter, quote_char, "\r\n", "\n", "\r")))
    parts: list[str] = []
    copied = 0              # the text before this position is in parts
    position = 0            # the text before this position is scanned
    state = _CELL_START
    row_start = True
    length = len(text)
    while position < length:
        if row_start:
            row_start = False
            if comment_prefix is not None and text.startswith(comment_prefix, position):
                # a comment row is dropped up to the end of its line
                line_end = _LINE_END.search(text, position)
                parts.append(text[copied:position])
                copied = position = line_end.end() if line_end else length
                row_start = True
                continue
        match = token.search(text, position)
        if match is None:
            break
        found = match.group()
        if state == _QUOTED:
            if found == quote_char:
                state = _QUOTE_IN_QUOTED
        else:
            if match.start() > position and state != _UNQUOTED:
                # characters at the start of a cell, or after the closing quote of a quoted one
                state = _UNQUOTED
            if found == quote_char:
                if state in (_CELL_START, _QUOTE_IN_QUOTED):
                    # an opening quote, or the second of a doubled quote
                    state = _QUOTED
            elif found == delimiter:
                parts.append(text[copied:match.start()])
                parts.append(separator)
                copied = match.end()
                state = _CELL_START
            else:
                # a line break outside a quoted cell ends the row
                state = _CELL_START
                row_start = True
        position = match.end()
    parts.append(text[copied:])
    return "".join(parts), separator


def _read_csv_with_dialect(source, references: list[str] | None, dialect: dict, sep: str, encoding: str,
                           name: str, read_sep: str | None = None) -> pd.DataFrame:
    """
    Read a CSV file with the CSVW dialect of its csvw:Table: the delimiter, the
    quote character and the header that it declares, and no delimiter
    detection. Without a header row, the columns are named ``_col.1``,
    ``_col.2``, … (the default column names of CSVW). Cells (and the titles of
    the header row) are trimmed only when the dialect declares csvw:trim.
    *read_sep* is the separator of a text that _rewrite_csv_text rewrote.
    """
    sep = dialect.get('delimiter', sep)
    header = dialect.get('header', True)
    data = pd.read_csv(
        source, sep=read_sep or sep, dtype=str,
        quotechar=dialect.get('quoteChar', '"'), header=0 if header else None,
        encoding=encoding, encoding_errors="strict",
        index_col=False, engine="c",
        keep_default_na=False, na_filter=False,
    )
    if not header:
        data.columns = [f"_col.{position}" for position in range(1, len(data.columns) + 1)]
    trim = dialect.get('trim', False)
    if trim:
        strip = {'start': str.lstrip, 'end': str.rstrip}.get(trim, str.strip)
        if header:
            data.columns = [strip(str(column)) for column in data.columns]
        data = data.map(lambda value: strip(value) if isinstance(value, str) else value)
    if references is None:
        return data
    missing = sorted(reference for reference in references if reference not in data.columns)
    if missing:
        raise ValueError(
            f"The CSV source {name!r} has no column {', '.join(map(repr, missing))} with the delimiter "
            f"{sep!r} of its CSVW dialect. Its columns are: {', '.join(map(repr, data.columns))}."
        )
    return data[references]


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
    encoding = _source_encoding(rml_rule)

    if encoding or _is_compressed(rml_rule) or _extension_compression(source):
        # RML-IO rml:encoding and rml:compression, or a compression the extension tells
        data = _read_source_bytes(rml_rule)
        return json.loads(_decode(data, encoding, source) if encoding else data)
    if _is_url(source):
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


def json_object_kept(json_object: dict, stripped_references: list[str], keep_missing_fields: set[str]) -> bool:
    """
    Whether a flattened JSON object is read: it has every top-level field of
    the references, none of them null, but for the *keep_missing_fields*, those
    that only read a value to test whether it is missing (rml-fn:isNull).
    """
    return (
        all(value is not None or key in keep_missing_fields for key, value in json_object.items())
        and all(reference.split('.')[0] in json_object
                for reference in stripped_references
                if reference.split('.')[0] not in keep_missing_fields)
    )


def keep_missing_fields(references: list[str], keep_missing: set[str]) -> set[str]:
    """The top-level fields of the references in *keep_missing* that no other reference reads."""
    kept = {strip_json_root(reference).split('.')[0] for reference in references if reference in keep_missing}
    return kept - {strip_json_root(reference).split('.')[0] for reference in references
                   if reference not in keep_missing}


def _read_json(
    rml_rule, references: list[str], record_column: str | None = None, keep_missing: set[str] = frozenset(),
) -> pd.DataFrame:
    """
    The records of a JSON source. A record whose value of a reference is
    missing (null or absent) is left out, but for the references in
    *keep_missing* (only read by rml-fn:isNull and rml-fn:isNotNull), which get
    a missing value there.
    """
    raw = load_json_source(rml_rule)
    iterator = rml_rule.logical_source.iterator

    filter_references = [reference for reference in references if is_filter_reference(reference)]
    plain_references = [reference for reference in references if not is_filter_reference(reference)]
    stripped_references = [strip_json_root(reference) for reference in plain_references]
    kept_fields = keep_missing_fields(plain_references, keep_missing)

    # select only the top level objects of the references to reduce intermediate results (THIS IS NOT STRICTLY NECESSARY)
    projections = [reference.split('.')[0] for reference in stripped_references]
    # normalize and remove nulls
    json_df = pd.json_normalize([
        json_object
        for json_object in select_json_objects(raw, iterator, projections, filter_references, record_column)
        if json_object_kept(json_object, stripped_references, kept_fields)
    ])
    json_df = alias_json_root_references(json_df, plain_references)
    if record_column is not None:
        references = references + [record_column]

    # add columns with null values for those references in the mapping rule that are not present in the data file
    missing_references_in_df = list(set(references).difference(set(json_df.columns)))
    json_df[missing_references_in_df] = None
    json_df = json_df.dropna(axis=0, how='any',
                             subset=[r for r in references if r in json_df.columns and r not in keep_missing])

    return explode_filter_references(json_df, filter_references)


def _read_xml(rml_rule, references, record_column=None):
    source = _source_uri(rml_rule)
    iterator = rml_rule.logical_source.iterator
    # the rml:namespace declarations of an rml:XPathReferenceFormulation
    xpath_namespaces = rml_rule.logical_source.xpath_namespaces
    declared_namespaces = json.loads(xpath_namespaces) if xpath_namespaces else None
    encoding = _source_encoding(rml_rule)

    if encoding or _is_compressed(rml_rule) or _extension_compression(source):
        # RML-IO rml:encoding and rml:compression, or a compression the extension tells
        data = _read_source_bytes(rml_rule)
        if encoding:
            xml_file = StringIO(_decode(data, encoding, source))
        elif _is_url(source):
            xml_file = BytesIO(data)
        else:
            xml_file = StringIO(data.decode('utf-8'))
        with xml_file:
            return _parse_xml_file(xml_file, iterator, references, declared_namespaces, record_column)
    elif _is_url(source):
        with urllib.request.urlopen(source) as xml_url:
            xml_string = xml_url.read()
        # Turn into file object for compatibility with iterparse
        with BytesIO(xml_string) as xml_file:
            return _parse_xml_file(xml_file, iterator, references, declared_namespaces, record_column)
    else:
        with Path(source).open(encoding='utf-8') as xml_file:
            return _parse_xml_file(xml_file, iterator, references, declared_namespaces, record_column)


# the namespace of the prefix xml, which every XML document has (XML Namespaces 1.0)
_XML_PREFIX_NAMESPACE = "http://www.w3.org/XML/1998/namespace"


def _qualified_attribute(attribute: str, namespaces: dict[str, str], reference: str) -> str:
    """
    The name under which ElementTree holds an attribute of an XML reference:
    a prefixed name (``x:id``) becomes ``{namespace}id``, with the namespace of
    the prefix among *namespaces* (the rml:namespace declarations and those of
    the document). An attribute without prefix is in no namespace.
    """
    if ':' not in attribute:
        return attribute
    prefix, local_name = attribute.split(':', 1)
    if prefix == 'xml':
        return f"{{{_XML_PREFIX_NAMESPACE}}}{local_name}"
    if prefix not in namespaces:
        raise ValueError(
            f"The XML reference {reference!r} uses the namespace prefix {prefix!r}, which neither the "
            f"rml:namespace declarations of its reference formulation nor the XML document declare."
        )
    return f"{{{namespaces[prefix]}}}{local_name}"


# XML QName and simple ElementTree relative path patterns (no predicates,
# functions, axes, comments, wildcards, unions, or leading slashes).
_XML_QNAME_RE = re.compile(r"^(?:[^\W\d][\w.-]*:)?[^\W\d][\w.-]*\Z")
_SIMPLE_ET_PATH_RE = re.compile(
    r"^(?:\./)?(?:[^\W\d][\w.-]*:)?[^\W\d][\w.-]*(?:/(?:[^\W\d][\w.-]*:)?[^\W\d][\w.-]*)*\Z"
)
_LEGACY_STEP_SUFFIX_RE = re.compile(r"(?:/|//)(?:[^\W\d][\w.-]*:)?[^\W\d][\w.-]*\Z")


def _scan_top_level_at(expr: str, reference: str) -> list[int]:
    """
    Return the indices of top-level ``@`` tokens in *expr*, outside XPath
    string literals, nested ``(: ... :)`` comments, ``[...]`` predicates, and
    ``(...)`` groups/calls. Raises ``ValueError`` on unbalanced delimiters.
    """
    quote = None
    comment_depth = 0
    bracket_depth = 0
    paren_depth = 0
    top_level_ats: list[int] = []

    idx = 0
    length = len(expr)
    while idx < length:
        if comment_depth > 0:
            if expr.startswith("(:", idx):
                comment_depth += 1
                idx += 2
            elif expr.startswith(":)", idx):
                comment_depth -= 1
                idx += 2
            else:
                idx += 1
            continue

        ch = expr[idx]
        if quote is not None:
            if ch == quote:
                quote = None
            idx += 1
            continue

        if expr.startswith("(:", idx):
            comment_depth += 1
            idx += 2
            continue
        if expr.startswith(":)", idx):
            raise ValueError(
                f"Invalid XML XPath reference {reference!r}: unmatched ':)'."
            )

        if ch in ("'", '"'):
            quote = ch
        elif ch == "[":
            bracket_depth += 1
        elif ch == "]":
            bracket_depth -= 1
            if bracket_depth < 0:
                raise ValueError(
                    f"Invalid XML XPath reference {reference!r}: unmatched ']'."
                )
        elif ch == "(":
            paren_depth += 1
        elif ch == ")":
            paren_depth -= 1
            if paren_depth < 0:
                raise ValueError(
                    f"Invalid XML XPath reference {reference!r}: unmatched ')'."
                )
        elif ch == "@" and bracket_depth == 0 and paren_depth == 0:
            top_level_ats.append(idx)
        idx += 1

    if comment_depth != 0:
        raise ValueError(
            f"Invalid XML XPath reference {reference!r}: unclosed '(: ... :)' comment."
        )
    if quote is not None:
        raise ValueError(
            f"Invalid XML XPath reference {reference!r}: unclosed string literal."
        )
    if bracket_depth != 0:
        raise ValueError(
            f"Invalid XML XPath reference {reference!r}: unclosed '['."
        )
    if paren_depth != 0:
        raise ValueError(
            f"Invalid XML XPath reference {reference!r}: unclosed '('."
        )
    return top_level_ats


def _is_simple_et_path(path: str, namespaces: dict[str, str]) -> bool:
    """
    Whether *path* is a plain relative QName path supported directly by
    ElementTree ``findall`` with every prefix declared in *namespaces*.
    """
    if not _SIMPLE_ET_PATH_RE.match(path):
        return False
    for segment in path.split("/"):
        if ":" in segment:
            prefix, _ = segment.split(":", 1)
            if prefix not in namespaces:
                return False
    return True


def _compile_xpath_selector(expr: str, namespaces: dict[str, str], reference: str):
    try:
        return elementpath.Selector(expr, namespaces=namespaces, parser=XPath3Parser)
    except (
        elementpath.ElementPathError,
        SyntaxError,
        TypeError,
        RecursionError,
        OverflowError,
    ) as exc:
        raise ValueError(
            f"Invalid XML XPath reference {reference!r}: {exc}"
        ) from exc


def _prepare_xml_reference(
    reference: str, namespaces: dict[str, str]
) -> tuple[str, str | None, str | None, Any]:
    """
    Pre-parse an XML XPath reference once and choose its evaluator up front:

    - ``('attr', None, qualified_attr, None)``: direct attribute on the context element.
    - ``('findall', element_expr, qualified_attr_or_None, None)``: simple ElementTree
      relative path (including legacy non-slash ``country@name`` shorthand).
    - ``('selector', None, None, selector)``: full XPath 3.0 ``elementpath.Selector``
      for predicates (including ``@`` inside ``[...]``), functions, axes, comments,
      wildcards, absolute paths, and descendant paths.
    """
    expr = reference.strip()
    if not expr:
        raise ValueError(
            f"Invalid XML XPath reference {reference!r}: reference must not be empty."
        )

    top_level_ats = _scan_top_level_at(expr, reference)

    if len(top_level_ats) == 0:
        if _is_simple_et_path(expr, namespaces):
            return ("findall", expr, None, None)
        return ("selector", None, None, _compile_xpath_selector(expr, namespaces, reference))

    if len(top_level_ats) == 1:
        at_idx = top_level_ats[0]
        before = expr[:at_idx]
        after = expr[at_idx + 1:]

        if _XML_QNAME_RE.match(after):
            qualified_attr = _qualified_attribute(after, namespaces, reference)
            if before in ("", ".", "./"):
                return ("attr", None, qualified_attr, None)
            if not before.endswith("//"):
                cand_elem = before[:-1] if before.endswith("/") else before
                if _is_simple_et_path(cand_elem, namespaces):
                    return ("findall", cand_elem, qualified_attr, None)
            xpath_expr = expr
            if (
                before
                and not before.endswith("/")
                and (before.endswith("]") or _LEGACY_STEP_SUFFIX_RE.search(before))
            ):
                # Legacy morph-kgc non-slash shorthand with a complex step,
                # e.g. `.//meta[@property='og:image']@content` or `.//meta@content`.
                xpath_expr = f"{before}/@{after}"
            return (
                "selector",
                None,
                None,
                _compile_xpath_selector(xpath_expr, namespaces, reference),
            )

    return ("selector", None, None, _compile_xpath_selector(expr, namespaces, reference))


def _parse_xml_file(xml_file, iterator, references, declared_namespaces=None, record_column=None):

    # Collect namespaces from XML document
    namespaces = {}
    for event, element in et.iterparse(xml_file, events=['end', 'start-ns']):
        if event == "start-ns":
            namespaces[element[0]] = element[1]
        elif event == "end":
            el = element
    if declared_namespaces:
        # the prefixes the mapping declares (rml:namespace) take precedence over
        # those of the document for its iterator and references
        namespaces.update(declared_namespaces)
    parsed = et.ElementTree(el)
    xml_root = parsed.getroot()
    xpath_result = elementpath.iter_select(xml_root, iterator, namespaces=namespaces, parser=XPath3Parser)

    # Pre-parse and validate XML references once before iterating over records.
    parsed_references = [
        (orig_reference, *_prepare_xml_reference(orig_reference, namespaces))
        for orig_reference in references
    ]

    # we need to retrieve both ELEMENTS and ATTRIBUTES in the XML
    data_records = []
    for position, e in enumerate(xpath_result):
        data_record = []
        for orig_reference, mode, element_expr, attribute, selector in parsed_references:
            data_value = []

            if mode == "attr":
                # A record without the attribute has no value for it, as one
                # whose element lacks it (r.get below): no triple for the rule.
                data_value.append(e.get(attribute))
            elif mode == "findall":
                for r in e.findall(element_expr, namespaces=namespaces):
                    data_value.append(r.get(attribute) if attribute is not None else r.text)
            else:
                try:
                    for r in selector.iter_select(xml_root, item=e):
                        if isinstance(r, et.Element):
                            data_value.append(r.text)
                        elif r is None:
                            data_value.append(None)
                        else:
                            data_value.append(str(r))
                except (
                    elementpath.ElementPathError,
                    SyntaxError,
                    TypeError,
                    RecursionError,
                    OverflowError,
                ) as exc:
                    raise ValueError(
                        f"Invalid XML XPath reference {orig_reference!r}: {exc}"
                    ) from exc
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
    xml_df = xml_df.dropna(axis=0, how='any')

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
        keep_missing: set[str] = frozenset(),
    ) -> pd.DataFrame:
        """*keep_missing*: the references whose missing values are read (see _read_json)."""
        source_format = rml_rule.logical_source.format_
        # the position of each record (blank nodes without expression)
        record_index = RECORD_INDEX_COLUMN in references
        refs = [reference for reference in references if reference != RECORD_INDEX_COLUMN]

        compression = rml_rule.logical_source.compression
        if compression and compression != RML_COMPRESSION_NONE and source_format not in _DECODED_SOURCE_TYPES:
            raise ValueError(
                f"The source {rml_rule.logical_source.value!r} of triples map {rml_rule.triples_map_id} "
                f"declares <{RML_COMPRESSION}> <{compression}>, which is only supported for CSV, TSV, "
                f"JSON and XML sources."
            )

        if rml_rule.logical_source.csv_dialect and source_format not in (CSV, TSV):
            raise ValueError(
                f"The source {rml_rule.logical_source.value!r} of triples map {rml_rule.triples_map_id} "
                f"is a csvw:Table, but is read as {source_format}: a CSVW table is a CSV file."
            )

        if rml_rule.logical_source.value_type == RML_QUERY:
            if record_index:
                raise ValueError(
                    f"Triples map {rml_rule.triples_map_id!r}: the records of an rml:query "
                    f"have no stable order, so blank nodes without expression cannot be "
                    f"generated for them."
                )
            return _read_tabular_view(rml_rule)
        elif source_format in JSON:
            return _read_json(rml_rule, refs, RECORD_INDEX_COLUMN if record_index else None, keep_missing)
        elif source_format in XML:
            return _read_xml(rml_rule, refs, RECORD_INDEX_COLUMN if record_index else None)
        elif record_index:
            # with no reference, every column is read, to know how many records there are
            return with_record_index(_read_tabular(rml_rule, refs or None, source_format), refs)
        else:
            return _read_tabular(rml_rule, refs, source_format)
