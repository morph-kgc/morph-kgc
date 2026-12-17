# Blank nodes without expression

A subject, object or graph map with `rml:termType rml:BlankNode` and no
expression (the RML that YARRRML 2 gives for a mapping without `subjects`, or
for `graphs: null`) generates a new blank node for every record of the logical
source (PR #419). Morph-KGC identifies a record by its position in the source,
so that the same record gets the same blank node in every predicate-object map,
in `rml:class` triples and as the parent of a join, while identical records get
different blank nodes. Sources without a stable record order (databases,
`rml:query`, HTTP APIs) are rejected.

| Case | What it checks |
|---|---|
| `csv` | two predicate-object maps and `rml:class`, identical records, empty values; two triples maps over one file; file output with both partitionings |
| `json` | records missing different keys, a null, an array value, an empty record |
| `xml` | missing elements and attributes, repeated elements, an empty record |
| `join` | a subjectless parent of a join with another file, of a self-join, and of a referencing object map without join condition |
| `multi-source` | a triples map with two sources, the parent of a join: records at the same position of both sources are different records |
| `shared-term-map` | a subject map node shared by two triples maps over different files (each keeps its own blank nodes), and a self-join to one of them |
| `graph-object` | graph and object maps without expression |
| `in-memory` | pandas DataFrame and dictionary sources |
| `unsupported-source` | the error for a database table and an `rml:query` |
| `yarrrml` | a YARRRML 2 mapping without `subjects` and with `graphs: null` |
