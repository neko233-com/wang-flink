# Wang Flink agent guidance
Read `.agents/skills/wang-flink/SKILL.md` before changing or consuming this package. Canonical const/var, PascalCase, @Test, exact dependency pins. Use small incremental local tests, no GitHub Actions, real credentials, real cluster or unsafe SQL during tests. Preserve explicit no replay/polling and owned scratch cleanup.

<!-- wang-cwang-policy:v2 -->
## Native dependency policy

- Default validation and final acceptance for every official Wang library/feature, including optional TLS, H2, H3 and QUIC, require explicit `CWANG=0` with compiler-shipped verified target providers. No user-installed external archive, native library or C toolchain for official features. Prefer only affected VM/WBC or supported stock native tests.
- Never silently set `CWANG=1` or retry using a hosted toolchain after a stock failure. Unset transitional behavior or a link-only artifact is not proof of stock native execution. Report unsupported targets and actual gaps honestly.
- `CWANG=1` is restricted to an explicitly selected user-supplied foreign C ABI, dynamic library or external provider. Current official adapters that still need a separately supplied archive may have explicitly selected `CWANG=1` transitional compatibility receipts only; this is not final/default acceptance. Keep exact pins and do not broaden runtime/platform claims.
<!-- /wang-cwang-policy:v2 -->

- Use canonical code-visible aliases `Flink`, `FlinkHttps`, `WangHttp`, `WangHttps`; preserve exact Git origins/subdirectories/locked commits. No retired aliases.

- For BINARY/VARBINARY row materialization validate canonical standard Base64 and declared decoded byte geometry, preserve BinaryBase64 text without a second decoded buffer; charge retained encoded bytes, keep null distinct empty and whole-page failure. Affected `tests/BinaryRows.test.wang` only; no actual Flink, Git-installed, network/TLS or throughput proof.
