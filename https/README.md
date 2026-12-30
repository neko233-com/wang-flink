# wang-flink-https (optional native transport)

Opt-in verified TLS1.3/HTTP1.1 reuse of `wang-http/https`, with root `wang-flink` pure operation-specific plans, receipt decoders and scalar page materialization. Root remains TLS-free; neither root nor child exposes an arbitrary network dispatcher (checked external imports reject both private internal functions).

- `NewEndpoint` copies bounded DER CA; explicit HTTPS origin, independently trusted DNS/IP SAN, exact numeric IPv4 dial endpoint with matching port, 1–60s transport deadline and up to 1MiB complete response cap. Revalidated at every call. Optional Bearer token ≤4096 ASCII allowed token bytes (empty means no authorization); never logged, in URL or sent before verified TLS. No insecure fallback, redirect or retry; root validates identifiers and exact JSON request/response.
- `JobsVerified` / `JobVerified`: read-only monitoring/checked identity. `OpenSessionVerified`, `SubmitStatementVerified`, `FetchPageVerified`, `OperationVerified`, `CloseSessionVerified`: explicit SQL Gateway v2 lifecycle, known UUID handles and page token, one caller action, no implicit polling/close/replay. Caller-reviewed SQL only, SQL is not inherently read-only. Unknown mutation outcome requires reconciliation. No arbitrary job mutation/deployment/savepoint endpoint, no external service trust implied by URI shape.
- Use root `DecodeRows(page.Body, expectedSchema, ...)` for scalar changelog rows, exact integer/decimal/number text and stable schema identity. Read-only monitoring raw job detail retains original numerical lexemes. No full SQL logical type, streaming, DNS/system CA, native platform or production claim beyond actual synthetic proof.

Install root and optional `https` child at one exact reviewed public source snapshot; HTTP root+https exact `10438542735efc1cada32c6839fe6da36e35032d`, one application four-row v3 lock. No tracked impossible self-pinning child lock. Default explicit `CWANG=0` uses compiler-shipped Linux x64 musl TLS provider, no user archives/toolchain. VM/WBC/other targets not established by this gate. `CWANG=0 WANG_GATE_CHECK_ONLY=1 WANG_GATE_COMPILER=/absolute/wang bash scripts/RunNativeGate.sh <reviewed source>` validates cold strict graph/private dispatch without Docker. Full gate requires exact prebuilt independent amd64 peer (`WANG_GATE_PEER` absolute path + `WANG_GATE_PEER_SHA256`), cached idle Kiri, synthetic certificate fixture tooling; only explicit maintainer `WANG_GATE_PREPARE_PEER=1` builds the peer offline. Git is permitted for exact source custody, check/build have Git-only PATH. Explicit external archive `CWANG=1` is historical transitional only, no fallback.

Historical transitional external-archive native gate: actual exact frozen Wang1.0.10 `b0f1664c7dc80e63d75d9bc056843f7ec85a7c25c75868f59c0381fcb2a8baed`, static TLS archive `9bda5bfc1e5182466f9e6c549024d1f9ea379581528a81cf1ae3f8aca7ab0292`, local direct graph (only temporary path manifests, unchanged source imports) strict13/427/69 and two external private dispatch rejections. Native Linux x64 static ELF `c202a19275d0b08de9f083aaf1f3be3599bd6b1c03d01330af5adc67daa1277d`. Independent Go TLS1.3 peer19/19, network-none Kiri1CPU256MiB: authenticated whole 11-request lifecycle, anonymous monitor, wrong CA/name before HTTP, insecure/bad auth/ID no dial, redirect, duplicate handle, status, coding, cap, truncation, deadline, wrong page/token/job/close/handle, no implicit replay/poll. Root plan/receipt2/2 plus adjacent3/3 each VM/native, independent prior local peer10/10 each. Exact cold public graph passed below. No real Flink/SQL execution or remote production use.

Bilingual API: [English](docs/api/en/index.html) / [简体中文](docs/api/zh-CN/index.html); inventory12/9 reviewed/3 structural. Generate from reviewed installed/staged child source via `python3 -B tools/GenerateApi.py --wang-root ../../wang --wang /path/to/wang --project /path/to/reviewed/child`, then repeat `--check`.

Cold exact public source `6756500f59b76df3aa8deb219072e679fd021da6` + HTTP1043854 same-snapshot pairs, fresh four-row v3 lock SHA256 `88acfe1944c0cac158c9ed36475f092b5ec2616515efd53fd181339378a5d36f`, Wang1.0.10 b0f1664c strict13 modules/427 functions/69 structs, Git disabled after lock and both external raw dispatcher privacy rejections actual. Lock unchanged, own isolated cache removed. This cold proof is strict source/privacy, not a repeated native TLS execution; earlier exact staged source actual19/19 above.


## Official bundled stock0 cold native receipt

Same-snapshot public Flink source `0f23474d98ff04fc8fd9cb816e41c561a74a8e7b`
and HTTP `10438542735efc1cada32c6839fe6da36e35032d`, four-row exact v3 lock
SHA256 `85f1c6315e52c30653e8cf1f771c82b4daf90eeffae7d9016fc629f0222c3fe3`
unchanged. Frozen Wang1.0.10 `13d2b4c4cded37d5eb0b22e5f315c7496b8c3f7ef8d158d824357cf8a46dfec4`:
cold strict 13 modules / 433 functions / 69 structs, two external private dispatcher
negative checks. Native build clean HOME, Git-only PATH, networking disabled for
Git after install, explicit CWANG0, no operator archive/foreign compiler;
static ELF x64 SHA256 `f09811ece93a2b2031664f3b447fda9be7ea6fe25a5d6fd6dcacbbbc4297df4b`.
Separate offline maintainer-prepared independent Go peer SHA256
`4a03e2f624f8accb282d7c34aa99700e942e9983a0056c230d03d615d3fb9ba9`.
Actual cached Ubuntu24.04 amd64 guest on AArch64 Kiri host, network-none
1CPU/256MiB, TLS1.3 + ALPN HTTP/1.1, all **19/19** modes (happy full
11-request lifecycle, anonymous, wrong CA/name, insecure/auth/ID, redirect,
duplicate/status/coding/cap/truncated/timeout and scoped page/token/job/close/handle).
No real Flink, remote SQL execution or automatic replay. No user credentials.
This is the stock0 acceptance for this exact native consumer, not the historical
external archive receipt or a physical x64 throughput/platform claim.

## Canonical migration receipt

Current source requires PascalCase aliases `Flink`, `FlinkHttps`, `WangHttp`, `WangHttps`. Historical lower-alias dependency examples and old HTTP pins above remain historical proof only; current exact HTTP source efa2511f6d8a63b89f3a1be14b043e4e487c2206. CWANG=0 Mac retirement compiler19f2689062bb: root strict ownership clean, 8/8 existing local synthetic VM tests, optional HTTPS local same-candidate graph 11/366/62 ownership clean. No actual cloud/service or new native/TLS peer acceptance.

## Exact canonical installed receipt

Current immutable public source 2024d7935841499862af7a997b5fc69231012107, exact application v3 lock 15fc0f086227358b90a44062665b81b8c025c1e607e9c7f51ae06c1604862e6b unchanged, strict retirement19f2689 CWANG=0 Git-only PATH with network denied after acquisition: ok: 12 module(s), 367 function(s), 62 struct(s); ownership: ok (single-owner model). No actual live service/new native claim.
Locked direct package API regenerated: {"curated": 9, "entries": 12, "omittedGlobalDeclarations": 0, "structuralOnly": 3}.
