# wang-flink

Bounded Apache Flink monitoring and SQL Gateway **synthetic loopback diagnostics** in Wang. No embedded Flink engine, job cancellation/deployment/savepoint trigger, production credentials, remote cluster or verified TLS.

- `JobsLocal` / `DecodeJobOverview`: explicit read-only overview, max 1–1024 jobs, exact 32-hex identity, unique case-insensitive IDs, known lifecycle state, bounded names. `JobLocal` gets detail or checkpoint statistics as owned raw JSON (detail ID must match), preserving exact numeric lexemes instead of silently converting counters.
- `OpenSessionLocal`, `SubmitStatementLocal`: explicit one-dispatch SQL Gateway v2 session and caller-reviewed statement (≤8192 UTF-8 bytes), validated UUID handles. Caller must not pass unsafe SQL or use a real service. Submitting is not inherently read-only; no implicit retries, job mutation endpoints, deployment options, or remote config.
- `FetchPageLocal` / `DecodePage`: one bounded result page as exact owned raw JSON with required `results.columns`/`results.data` arrays for PAYLOAD; NOT_READY must return same token, PAYLOAD advances exactly one, EOS must terminate with explicit null URI. Only the exact same session/operation path and canonical int64 token accepted. Never follow server URL or auto-poll; caller explicitly requests next page. Raw page remains available; use DecodeRows for the bounded scalar subset below.
- `OperationLocal` / `CloseSessionLocal`: caller-driven status and explicit release of known handles, recognized state and exact `CLOSED` response. HTTP 200 without valid shape is not success, unknown mutation outcomes cannot be automatically replayed. Caller owns session lifetime and any explicit reconciliation.
- Exact trusted `127.0.0.1:port` only, one HTTP/1.1 request, 1–60s transport deadline and up to 1 MiB complete response wire cap; duplicate decoded JSON keys and malformed input fail, bounded depth24/tokens32768/object keys512. No credentials, redirects, logging raw body, or remote access.

Protocol basis: [Flink monitoring REST reference](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/rest_api/), [SQL Gateway REST reference](https://nightlies.apache.org/flink/flink-docs-master/docs/sql/interfaces/sql-gateway/rest/) and [SQL Gateway overview](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/sql/interfaces/sql-gateway/overview/). v2 selected for explicit rowFormat=JSON. No real server compatibility claim.

## Install and local verification

`import Flink;` with exact reviewed app lock and Git descriptor `{ git = "https://github.com/neko233-com/wang-flink", branch = "main" }`. This source pins wang-http `10438542735efc1cada32c6839fe6da36e35032d`. Provision the exact cache with `wang get . --install WangHttp --commit 10438542735efc1cada32c6839fe6da36e35032d --reachable`; do not silently repin.

```
wang check . --ownership
wang test tests/Flink.test.wang --strict -j 1
wang test tests/Flink.test.wang --strict --native -j 1
WANG_GATE_COMPILER=wang python3 -B integration/RunLocalPeer.py
```

Actual Mac Wang1.0.10 compiler SHA256 `b0f1664c7dc80e63d75d9bc056843f7ec85a7c25c75868f59c0381fcb2a8baed`: fresh isolated exact HTTP cache, Git disabled after v3 lock; strict package + ordinary integration project, focused VM/native3/3 each; independent Python peer10/10 each including 11-request monitoring/session/SQL/page/status/close lifecycle, raw >Int64 numeric preservation and negative redirect/duplicate/truncate/deadline/cap/foreign page/token skip/wrong job/bad close. Own ephemeral sockets and binary cleaned. No real Flink or external service, SQL execution verification, TLS, multi-platform/performance/production claim.

Bilingual API reference: [English](docs/api/en/index.html) / [简体中文](docs/api/zh-CN/index.html). Compiler source inventory31, curated17, structural14. Regenerate or `--check` with `python3 -B tools/GenerateApi.py --wang-root ../wang --wang /path/to/wang`.

## Lossless scalar changelog row materialization

`DecodeRows(page.Body, expectedSchema, maxColumns, maxRows, maxCellBytes, maxTotalCellBytes)` reads a PAYLOAD page from its original bounded JSON tokens, never numeric DOM values. On first page pass empty schema; retain `SchemaFingerprint` on subsequent pages. Column order, exact unique names, logical type/nullability and decimal/character metadata form a canonical SHA256 fingerprint; JSON key order/whitespace do not affect identity. A changed schema, missing field, mismatched row width, duplicate decoded keys, unsupported logical type/nested cell or exceeded limit rejects the **entire** output (no partial rows/columns). Rows support INSERT, UPDATE_BEFORE, UPDATE_AFTER, DELETE.

- BOOLEAN, TINYINT/SMALLINT/INTEGER/BIGINT exact signed width and original number text; nullable Null distinct from missing/empty String.
- DECIMAL precision1–38/scale0–precision, exact non-exponent number lexeme preserved without rounding; reject excess integer/fraction digits. CHAR/VARCHAR Unicode scalar count checked against declared length, STRING bounded UTF8; unsupported logical metadata rejected.
- FLOAT/DOUBLE expose `NumberText` exactly as bounded original JSON number lexeme, **not** converted to IEEE or validated representability. Temporal, complex/collection and other unsupported logical types stay explicit raw page API or reject typed materialization; no implicit coercion. BINARY/VARBINARY has a separate checked Base64 text projection below.
- Caps: total raw page ≤1MiB, tokens32768/depth24, 1–128 columns, 1–1024 rows, ≤16384 cells, per cell1–64KiB decoded bytes and aggregate 1 byte–1 MiB logical cell bytes. Number lexemes ≤128 bytes. These are logical budgets, not heap/RSS claims. Caller owns schema identity and token/session continuity across pages.

Actual frozen Wang1.0.10 b0f1664c strict9 modules/308 functions/57 structs; Rows3/3 and adjacent Flink3/3 each Mac VM/native. Independent peer10/10 each now happy lifecycle12 HTTP requests with two explicit PAYLOAD pages, reordered schema keys, exact signed >2^53, decimal trailing zeros, raw >Int64 NumberText, nullable field and changelog. No real Flink service or full SQL row type/production proof.

Exact cold public source `9dba1b8626e7e9cce554d76e16a998d189de5a55` + HTTP1043854 fresh root-only v3 lock `10a0a831d50bb12555bd40b962cd0cb49841e94d481fcf02606c541170ed60d8`, Git disabled after acquisition, actual nested installed Rows list JSON3/3 and VM/native3/3 with only fixture import switched to installed alias. Wang1.0.10 b0f1664c, lock unchanged, owned scratch cleaned. Reproduce `WANG_GATE_COMPILER=wang bash integration/RunInstalledRows.sh <reviewed source>`. No live service.

Optional [native HTTPS adapter](https/README.md) shares root operation-specific `Plan*` helpers and checked response decoders. No external raw path/method dispatcher in either module (checked private compile rejection); root plaintext stays synthetic-only. Explicit trusted TLS1.3 and optional Bearer, actual independent native Linux x64 peer19/19, explicit monitoring/SQL lifecycle and scalar page proof; no real Flink/SQL execution or other native target. Root API current compiler42/29 curated/13 structural, optional12/9/3. Exact cold public child graph strict and external raw privacy passed; previous actual native staged-source gate separate.

Optional [HTTPS child](https/README.md) now has actual official bundled stock0 cold native Linux x64 musl synthetic19/19; exact four-row lock, toolchain-free build (Git-only custody), no user archive or real Flink/SQL. Historical external-archive receipt remains separate.

## Canonical migration receipt

Current source requires PascalCase aliases `Flink`, `FlinkHttps`, `WangHttp`, `WangHttps`. Historical lower-alias dependency examples and old HTTP pins above remain historical proof only; current exact HTTP source efa2511f6d8a63b89f3a1be14b043e4e487c2206. CWANG=0 Mac retirement compiler19f2689062bb: root strict ownership clean, 8/8 existing local synthetic VM tests, optional HTTPS local same-candidate graph 11/366/62 ownership clean. No actual cloud/service or new native/TLS peer acceptance.

## Bounded BINARY / VARBINARY row projection

`DecodeRows` accepts BINARY(n) and VARBINARY(n) JSON string cells whose
logical type declares an integer byte length 1..2,147,483,647. The existing
column length participates in schema fingerprinting. Validate standard
canonical Base64 alphabet, four-character groups, terminal padding and
unused bits, with exact inferred decoded length for BINARY(n) or at most
n for VARBINARY(n). Preserve the validated Base64 string in
`Cell.Kind == "BinaryBase64"`, `Cell.Text`, `HasInteger == false`; no
extra decoded binary payload allocation or integer conversion. An empty
VARBINARY string differs from nullable Null; fixed-length empty, invalid
encoding/length, changed schema and exceeded per-cell/aggregate budgets
fail closed without partial output. Budgets measure retained encoded
UTF-8 text bytes, not the smaller decoded length or physical memory.
Temporal and nested types remain separately unsupported.

Apache Flink SQL Gateway JSON row type mapping:
https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/sql/interfaces/sql-gateway/rest/#data-type-mapping
and JSON Base64 / binary type lengths:
https://nightlies.apache.org/flink/flink-docs-release-2.1/docs/connectors/table/formats/json/#data-type-mapping
https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/dev/table/types/

Actual official Wang 1.1.0 Linux x86_64 compiler SHA256
`63412b8b59ceaf38681620231b38f37ca93f5346ed38fa10aa49f06042dce6fc`
(CWANG=0, empty PATH, one worker), exact reviewed WangHttp efa2511f6
private local-path staging (temporary manifest SHA256
`b289d5371385fc98420edcc91188a6547144ff1c2dc438e9a370d16502ac9d10`;
tracked v3 lock checked but not changed or installed). Strict ownership
336 functions/10 modules/0 diagnostics; two new cases in
`tests/BinaryRows.test.wang` pass Source/WBC/native each (6/6, zero
failed/skipped/unsupported); all four commands exit 0 with empty stderr,
owned scratch removed. Tiny synthetic JSON only, no historical suite
rerun, real Flink/SQL service, TLS/network, credentials, storage,
installed consumer or other target/throughput claim.
