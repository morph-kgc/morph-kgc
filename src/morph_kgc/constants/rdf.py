__author__ = "Julián Arenas-Guerrero"
__license__ = "Apache-2.0"

"""Core RDF / RDFS namespace constants."""

RDF_NAMESPACE  = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
RDF_TYPE       = f"{RDF_NAMESPACE}type"
RDF_REIFIES    = f"{RDF_NAMESPACE}reifies"   # RDF 1.2 reification predicate

RDFS_NAMESPACE = "http://www.w3.org/2000/01/rdf-schema#"

# ── Other vocabularies (YARRRML authors metadata) ────────────────────────────
VOID_NAMESPACE    = "http://rdfs.org/ns/void#"
VOID_DATASET      = f"{VOID_NAMESPACE}Dataset"
VOID_EXAMPLE_RESOURCE = f"{VOID_NAMESPACE}exampleResource"
DCTERMS_NAMESPACE = "http://purl.org/dc/terms/"
DCTERMS_CONTRIBUTOR = f"{DCTERMS_NAMESPACE}contributor"
FOAF_NAMESPACE    = "http://xmlns.com/foaf/0.1/"
FOAF_PERSON       = f"{FOAF_NAMESPACE}Person"
FOAF_MBOX         = f"{FOAF_NAMESPACE}mbox"
FOAF_HOMEPAGE     = f"{FOAF_NAMESPACE}homepage"
RDFS_LABEL        = f"{RDFS_NAMESPACE}label"

# ── CSVW (table descriptions of CSV sources, RML-IO-Registry) ────────────────
CSVW_NAMESPACE     = "http://www.w3.org/ns/csvw#"
CSVW_TABLE         = f"{CSVW_NAMESPACE}Table"
CSVW_URL           = f"{CSVW_NAMESPACE}url"
CSVW_DIALECT       = f"{CSVW_NAMESPACE}dialect"
CSVW_DIALECT_CLASS = f"{CSVW_NAMESPACE}Dialect"
CSVW_DELIMITER     = f"{CSVW_NAMESPACE}delimiter"
CSVW_ENCODING      = f"{CSVW_NAMESPACE}encoding"
CSVW_HEADER        = f"{CSVW_NAMESPACE}header"
CSVW_QUOTE_CHAR    = f"{CSVW_NAMESPACE}quoteChar"
CSVW_COMMENT_PREFIX = f"{CSVW_NAMESPACE}commentPrefix"
CSVW_TRIM          = f"{CSVW_NAMESPACE}trim"
CSVW_NULL          = f"{CSVW_NAMESPACE}null"
