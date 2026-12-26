__license__ = "Apache-2.0"

from io import StringIO

import pandas as pd
import pytest

import morph_kgc
from morph_kgc.source.file import _parse_xml_file


HTML_REPRO = """\
<html id="root_id">
  <head id="head_id">
    <meta property="og:image" content="https://example.test/assets/img.png" />
    <meta property="og:title" lang="en" content="Hello" />
    <meta name="description" content="A page" />
    <meta name="missing_content" />
    <meta name="empty_content" content="" />
    <a rel="canonical" hreflang="en" href="https://example.test/page/1">Canonical</a>
    <user email="a@b.com" id="u1"><name>Alice</name></user>
    <node label="a/@b" id="n1">SlashAt</node>
    <node label="it's" id="n2">Quoted</node>
    <wrap id="w1"><child k="c1">Inner</child></wrap>
  </head>
  <body id="body_id"><p id="p1">BodyText</p></body>
</html>
"""

NS_XML = """\
<root xmlns:og="http://ogp.me/ns#">
  <og:item og:id="1" xml:lang="en">
    <og:tag og:key="k1" og:val="v1">TagText</og:tag>
  </og:item>
</root>
"""

DEFAULT_NS_XML = """\
<root xmlns="http://default.example/" xmlns:a="http://a.example/">
  <item id="1" a:code="A1">
    <meta property="og:image" content="https://example.test/default.png" />
    <name>DefaultName</name>
  </item>
</root>
"""


def test_materialize_issue_382_repro(tmp_path):
    """Exact reproducer from #382: .//meta[@property='og:image']/@content."""
    xml_path = tmp_path / "input.xml"
    xml_path.write_text(
        '<html><head>'
        '<meta property="og:image" content="https://example.test/assets/img.png" />'
        '<meta property="og:missing" />'
        '</head><body/></html>',
        encoding="utf-8",
    )
    mapping_path = tmp_path / "mapping.ttl"
    mapping_path.write_text(
        f"""\
@prefix rr:     <http://www.w3.org/ns/r2rml#> .
@prefix rml:    <http://semweb.mmlab.be/ns/rml#> .
@prefix ql:     <http://semweb.mmlab.be/ns/ql#> .
@prefix schema: <http://schema.org/> .

<#MetaTriplesMap>
  rml:logicalSource [
    rml:source "{xml_path.as_posix()}" ;
    rml:referenceFormulation ql:XPath ;
    rml:iterator "/html/head"
  ] ;
  rr:subjectMap [
    rr:constant <https://example.test/page/1>
  ] ;
  rr:predicateObjectMap [
    rr:predicate schema:image ;
    rr:objectMap [
      rml:reference ".//meta[@property='og:image']/@content"
    ]
  ] ;
  rr:predicateObjectMap [
    rr:predicate schema:caption ;
    rr:objectMap [
      rml:reference ".//meta[@property='og:missing']/@content"
    ]
  ] .
""",
        encoding="utf-8",
    )
    config = (
        "[CONFIGURATION]\n"
        "number_of_processes=1\n"
        "only_printable_characters=no\n"
        "safe_percent_encoding=\n"
        "[DataSource1]\n"
        f"mappings={mapping_path}\n"
    )
    assert morph_kgc.materialize_set(config) == {
        '<https://example.test/page/1> <http://schema.org/image> "https://example.test/assets/img.png"'
    }


@pytest.mark.parametrize(
    "reference, expected",
    [
        (".//meta[@property='og:image']/@content", ["https://example.test/assets/img.png"]),
        ('.//meta[@property="og:image"]/@content', ["https://example.test/assets/img.png"]),
        ("  .//meta[@property='og:image']/@content  ", ["https://example.test/assets/img.png"]),
        (".//meta[@name='description']/@content", ["A page"]),
        (".//meta[@name='empty_content']/@content", [""]),
        (".//a[@rel='canonical'][@hreflang='en']/@href", ["https://example.test/page/1"]),
        (".//meta[@property='og:title' and @lang='en']/@content", ["Hello"]),
        (".//user[@email='a@b.com']/@id", ["u1"]),
        (".//node[@label='a/@b']/@id", ["n1"]),
        (".//node[@label='it''s']/@id", ["n2"]),
        (".//meta[@property='og:image']@content", ["https://example.test/assets/img.png"]),
        (".//a[@rel='canonical']", ["Canonical"]),
        (".//user[@email='a@b.com']/name", ["Alice"]),
        (".//node[@label='a/@b']", ["SlashAt"]),
        (".//a[@rel='canonical' and @hreflang='en']", ["Canonical"]),
        ("/html/head/meta[@property='og:image']/@content", ["https://example.test/assets/img.png"]),
        ("../body/p/@id", ["p1"]),
        ("attribute::id", ["head_id"]),
        ("wrap/child/attribute::k", ["c1"]),
        ("@*", ["head_id"]),
        ("string(@id)", ["head_id"]),
        (
            ".//meta (: comment (: nested :) with @ and 'quote' :) [@property='og:image']/@content",
            ["https://example.test/assets/img.png"],
        ),
        (".//meta[@name='description']/@content (: trailing comment :)", ["A page"]),
    ],
)
def test_parse_xml_xpath_predicates_and_expressions(reference, expected):
    df = _parse_xml_file(StringIO(HTML_REPRO), "/html/head", [reference])
    assert df[reference].tolist() == expected


def test_parse_xml_direct_legacy_and_descendant_attributes():
    xml = (
        '<root id="r0">'
        '<item id="i1" lang="de">'
        '<sub k="v1"/><div class="d1"><sub k="v2"/><span class="s1"/></div>'
        '</item>'
        '<other id="o1" class="other_cls"/>'
        '</root>'
    )
    refs = ["@id", "./@id", ".@lang", "sub/@k", "sub@k", ".//@k", "div//@class", "//@id"]
    df = _parse_xml_file(StringIO(xml), "/root/item", refs)
    assert set(df["@id"]) == {"i1"}
    assert set(df["./@id"]) == {"i1"}
    assert set(df[".@lang"]) == {"de"}
    assert set(df["sub/@k"]) == {"v1"}
    assert set(df["sub@k"]) == {"v1"}
    assert set(df[".//@k"]) == {"v1", "v2"}
    assert set(df["div//@class"]) == {"d1", "s1"}
    assert set(df["//@id"]) == {"r0", "i1", "o1"}


def test_parse_xml_child_only_element_and_missing_attribute_parity():
    df_fast = _parse_xml_file(StringIO(HTML_REPRO), "/html/head", ["wrap"])
    df_sel = _parse_xml_file(StringIO(HTML_REPRO), "/html/head", [".//wrap[@id='w1']"])
    assert pd.isna(df_fast["wrap"]).all()
    assert pd.isna(df_sel[".//wrap[@id='w1']"]).all()

    df_missing_fast = _parse_xml_file(StringIO(HTML_REPRO), "/html/head", ["@missing"])
    df_missing_sel = _parse_xml_file(
        StringIO(HTML_REPRO), "/html/head", [".//meta[@name='missing_content']/@content"]
    )
    assert pd.isna(df_missing_fast["@missing"]).all()
    assert pd.isna(df_missing_sel[".//meta[@name='missing_content']/@content"]).all()


def test_parse_xml_namespaced_and_default_namespace_predicates():
    refs = [
        "@og:id",
        "./@og:id",
        "@xml:lang",
        ".//og:tag[@og:key='k1']/@og:val",
        ".//og:tag[@og:key='k1']",
    ]
    df = _parse_xml_file(StringIO(NS_XML), "/root/og:item", refs)
    assert df["@og:id"].tolist() == ["1"]
    assert df["./@og:id"].tolist() == ["1"]
    assert df["@xml:lang"].tolist() == ["en"]
    assert df[".//og:tag[@og:key='k1']/@og:val"].tolist() == ["v1"]
    assert df[".//og:tag[@og:key='k1']"].tolist() == ["TagText"]

    def_refs = ["name", "@a:code", ".//meta[@property='og:image']/@content"]
    df_def = _parse_xml_file(StringIO(DEFAULT_NS_XML), "/root/item", def_refs)
    assert df_def["name"].tolist() == ["DefaultName"]
    assert df_def["@a:code"].tolist() == ["A1"]
    assert df_def[".//meta[@property='og:image']/@content"].tolist() == [
        "https://example.test/default.png"
    ]

    df_decl = _parse_xml_file(
        StringIO(DEFAULT_NS_XML),
        "/d:root/d:item",
        ["d:name", ".//d:meta[@property='og:image']/@content"],
        declared_namespaces={"d": "http://default.example/"},
    )
    assert df_decl["d:name"].tolist() == ["DefaultName"]
    assert df_decl[".//d:meta[@property='og:image']/@content"].tolist() == [
        "https://example.test/default.png"
    ]


def test_parse_xml_zero_matched_records():
    empty_xml = "<html/>"
    refs = ["@id", ".//meta[@property='og:image']/@content"]
    df = _parse_xml_file(StringIO(empty_xml), "/html/head", refs)
    assert df.empty
    assert list(df.columns) == refs

    with pytest.raises(ValueError, match="unclosed"):
        _parse_xml_file(StringIO(empty_xml), "/html/head", [".//meta[@name='x'"])


@pytest.mark.parametrize(
    "ref",
    [
        ".//og:tag[@og:key='k1']/@zz:val",
        ".//@zz:id",
        "//@zz:id",
    ],
)
def test_undeclared_attribute_prefix_preserves_original_reference(ref):
    with pytest.raises(ValueError, match=r"uses the namespace prefix 'zz'") as exc_info:
        _parse_xml_file(StringIO(NS_XML), "/root/og:item", [ref])
    assert ref in str(exc_info.value)


@pytest.mark.parametrize(
    "bad_ref, pattern",
    [
        ("", r"must not be empty"),
        ("   ", r"must not be empty"),
        (".//meta[@name='description'", r"unclosed '\['"),
        (".//meta@name='description']", r"unmatched '\]'"),
        (".//meta[@name='description]/@content", r"unclosed string literal"),
        ('.//meta[@name="description]/@content', r"unclosed string literal"),
        (".//meta[contains(@name, 'desc']/@content", r"unclosed '\('"),
        (".//meta[@name='description'])/@content", r"unmatched '\)'"),
        (".//meta (: unclosed comment", r"unclosed '\(: \.\.\. :\)' comment"),
        (".//meta :)", r"unmatched ':\)'"),
        ("@", r"Invalid XML XPath reference '@'"),
        (".//meta/@", r"Invalid XML XPath reference '\.//meta/@'"),
        (".//meta/@a b", r"Invalid XML XPath reference"),
        ("@a:b:c", r"Invalid XML XPath reference '@a:b:c'"),
        ("@1abc", r"Invalid XML XPath reference '@1abc'"),
        ("@a @b", r"Invalid XML XPath reference '@a @b'"),
        ("meta @id", r"Invalid XML XPath reference 'meta @id'"),
        (".//meta[]", r"Invalid XML XPath reference '\.//meta\[\]'"),
        ("zz:missing", r"prefix 'zz' is not declared"),
        ("1 idiv 0", r"Invalid XML XPath reference '1 idiv 0'"),
        ("meta\n@name", r"Invalid XML XPath reference"),
        ("(" * 1500 + "meta" + ")" * 1500, r"Invalid XML XPath reference"),
    ],
)
def test_malformed_and_runtime_error_xml_references_raise_value_error(bad_ref, pattern):
    with pytest.raises(ValueError, match=pattern):
        _parse_xml_file(StringIO(HTML_REPRO), "/html/head", [bad_ref])
