# wang-flink

Bounded Apache Flink monitoring and SQL Gateway **synthetic loopback diagnostics** in Wang. No embedded Flink engine, job cancellation/deployment/savepoint trigger, production credentials, remote cluster or verified TLS.

- `JobsLocal` / `DecodeJobOverview`: explicit read-only overview, max 1–1024 jobs, exact 32-hex identity, unique case-insensitive IDs, known lifecycle state, bounded names. `JobLocal` gets detail or checkpoint statistics as owned raw JSON (detail ID must match), preserving exact numeric lexemes instead of silently converting counters.
- `OpenSessionLocal`, `SubmitStatementLocal`: explicit one-dispatch SQL Gateway v2 session and caller-reviewed statement (≤8192 UTF-8 bytes), validated UUID handles. Caller must not pass unsafe SQL or use a real service. Submitting is not inherently read-only; no implicit retries, job mutation endpoints, deployment options, or remote config.
- `FetchPageLocal` / `DecodePage`: one bounded result page as exact owned raw JSON with required `results.columns`/`results.data` arrays for PAYLOAD; NOT_READY must return same token, PAYLOAD advances exactly one, EOS must terminate with explicit null URI. Only the exact same session/operation path and canonical int64 token accepted. Never follow server URL or auto-poll; caller explicitly requests next page. Raw row schema/values are not typed decoding.
- `OperationLocal` / `CloseSessionLocal`: caller-driven status and explicit release of known handles, recognized state and exact `CLOSED` response. HTTP 200 without valid shape is not success, unknown mutation outcomes cannot be automatically replayed. Caller owns session lifetime and any explicit reconciliation.
- Exact trusted `127.0.0.1:port` only, one HTTP/1.1 request, 1–60s transport deadline and up to 1 MiB complete response wire cap; duplicate decoded JSON keys and malformed input fail, bounded depth24/tokens32768/object keys512. No credentials, redirects, logging raw body, or remote access.

Protocol basis: [Flink monitoring REST reference](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/rest_api/), [SQL Gateway REST reference](https://nightlies.apache.org/flink/flink-docs-master/docs/sql/interfaces/sql-gateway/rest/) and [SQL Gateway overview](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/sql/interfaces/sql-gateway/overview/). v2 selected for explicit rowFormat=JSON. No real server compatibility claim.

## Install and local verification

`import flink;` with exact reviewed app lock and Git descriptor `{ git = "https://github.com/neko233-com/wang-flink", branch = "main" }`. This source pins wang-http `10438542735efc1cada32c6839fe6da36e35032d`. Provision the exact cache with `wang get . --install http --commit 10438542735efc1cada32c6839fe6da36e35032d --reachable`; do not silently repin.

```
wang check . --ownership
wang test tests/Flink.test.wang --strict -j 1
wang test tests/Flink.test.wang --strict --native -j 1
WANG_GATE_COMPILER=wang python3 -B integration/RunLocalPeer.py
```

Actual Mac Wang1.0.10 compiler SHA256 `b0f1664c7dc80e63d75d9bc056843f7ec85a7c25c75868f59c0381fcb2a8baed`: fresh isolated exact HTTP cache, Git disabled after v3 lock; strict package + ordinary integration project, focused VM/native3/3 each; independent Python peer10/10 each including 11-request monitoring/session/SQL/page/status/close lifecycle, raw >Int64 numeric preservation and negative redirect/duplicate/truncate/deadline/cap/foreign page/token skip/wrong job/bad close. Own ephemeral sockets and binary cleaned. No real Flink or external service, SQL execution verification, TLS, multi-platform/performance/production claim.

Bilingual API reference: [English](docs/api/en/index.html) / [简体中文](docs/api/zh-CN/index.html). Compiler source inventory30, curated16, structural14. Regenerate or `--check` with `python3 -B tools/GenerateApi.py --wang-root ../wang --wang /path/to/wang`.
