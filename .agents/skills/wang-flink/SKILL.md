---
name: wang-flink
description: Bounded Flink monitoring and explicit SQL Gateway v2 lifecycle helper for synthetic loopback diagnostics in Wang.
---

Read `wang.toml`, `wang.lock`, `src/Lib.wang`, `README.md`, `PLAN.md`. Exact wang-http pin `10438542735efc1cada32c6839fe6da36e35032d`. `import Flink;` after reviewed exact app lock.

- `JobsLocal`, `DecodeJobOverview`, `JobLocal`: bounded read-only monitoring, exact job IDs/known states, detail identity and raw JSON; `ValidJobId` and `ValidHandle` enforce syntax only, not authentication.
- `OpenSessionLocal` then `SubmitStatementLocal` for explicit synthetic local SQL, validated UUID handles, no unsafe SQL or real service; no automatic replay.
- `FetchPageLocal` and `DecodePage`: one raw bounded page, NOT_READY same token, PAYLOAD next exactly +1, EOS explicit null, exact same session/operation path; no server URL following or automatic polling. Preserve raw numeric lexemes. No typed schema or execution guarantee.
- `OperationLocal` reads status or explicitly closes known operation; `CloseSessionLocal` closes known session. Verify CLOSED; unknown action outcome must be reconciled, not replayed.
- `wang check . --ownership`; `wang test tests/Flink.test.wang --strict -j 1` and `--strict --native -j 1`; `WANG_GATE_COMPILER=wang python3 -B integration/RunLocalPeer.py`. Tiny synthetic localhost only. No credentials, TLS, real cluster, production or performance claim. See compiler-backed bilingual docs and `tools/GenerateApi.py --check`.

- `DecodeRows` consumes original bounded PAYLOAD bytes; pass first result SchemaFingerprint to each next page. Exact integer widths, DECIMAL precision/scale text, nullable values, changelog kinds and ordered columns; FLOAT/DOUBLE only NumberText, no coercion; unsupported nested/ambiguous metadata refuses entirely. ≤128 columns/1024 rows/16384 cells/64KiB each/1MiB aggregate logical bytes. Use `tests/Rows.test.wang` for incremental strict VM/native; peer happy mode covers two actual pages with reordered schema keys. No real cluster/full SQL type or throughput claim.
- Optional `wang-flink/https` reuses root pure `PlanJobs`, `PlanJob`, `PlanOpenSession`, `PlanSubmitStatement`, `PlanPage`, `PlanOperation`, `PlanCloseSession` and checked `DecodeRestResponse`, `DecodeJobDetail`, `DecodeHandleReceipt`, `DecodeStatusReceipt`; no arbitrary raw transport dispatch (external private compile rejects). Read child skill `.agents/skills/wang-flink-https/SKILL.md` under `https/` for explicit verified native TLS and actual synthetic19/19. Root remains TLS-free. No real cluster, job deployment/cancel or automatic replay.

- Official optional HTTPS child actual stock0 native cold19/19 synthetic on amd64 guest, compiler-owned TLS; no external archive/toolchain, Git-only custody. See child exact receipt.

- Exact canonical current source 2024d7935841499862af7a997b5fc69231012107, HTTP efa2511; CWANG=0 strict retirement19f primary root 8/8 local VM actual and HTTPS local graph 11/366/62 ownership clean. Historical native/cloud/service proofs stay version-scoped.

- `DecodeRows` BINARY/VARBINARY emits `BinaryBase64` retained canonical Base64 text, checks decoded-length schema, padding/unused bits and text byte budget, no implicit raw decode; null and empty distinct. Exact Linux1.1.0 local HTTP source harness new2/2 Source/WBC/native only. Use `tests/BinaryRows.test.wang` for this slice, no real service or installed claim.
