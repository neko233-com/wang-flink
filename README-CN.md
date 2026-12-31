# wang-flink

仅供合成回环诊断的 Apache Flink 作业监控与 SQL Gateway v2 Wang 客户端，不重写 Flink 引擎。

- `JobsLocal` 和 `JobLocal`：只读作业概览、详情和检查点统计，校验 32 位十六进制作业标识、状态及数量；详情保留原始 JSON 数字。
- `OpenSessionLocal`、`SubmitStatementLocal`：显式单次打开会话、提交调用方审阅的 SQL，验证 UUID 句柄，不自动重放。SQL 并非天然只读，不能接入真实集群用于当前诊断。
- `FetchPageLocal`：一次获取一页，NOT_READY 同 token，PAYLOAD 恰好递增，EOS 显式 null 结束；仅同一会话及操作，不跟随服务器任意 URL，不自动轮询。保留原始数据，不宣称类型解码。
- `OperationLocal`、`CloseSessionLocal`：调用方显式读取状态或关闭已知句柄，关闭响应必须为 CLOSED；不自动重试不确定的结果。

实际 Mac 1.0.10 VM/native 各 3/3，独立 TCP 回环各 10/10（含 11 请求完整会话生命周期）。限制 1 MiB 报文、24 层 JSON、仅 127.0.0.1，无凭据/TLS/真实服务/跨平台/生产声明。 [中文 API](docs/api/zh-CN/index.html) / [English API](docs/api/en/index.html)。请见英文 README 的精确源锁和测试命令。

新增 `DecodeRows`：原始 JSON token 精确读取整数宽度、Decimal38 及保留 FLOAT/DOUBLE 数字文本（不转浮点）；null 与空字符串、缺失明确区分，多页 schema 指纹保持列名/顺序/类型/精度/可空信息一致。限制列128、行1024、总单元16384、正文1MiB；不支持嵌套或不明确类型直接拒绝、无部分输出。实际 Rows3/3 + 原 Flink3/3 VM/native 各通过，独立 peer10/10 各（两页 PAYLOAD，完整12请求）。

精确公共同锁冷安装：Flink9dba1b8 + HTTP1043854 v3 锁，禁用 Git 后嵌套 Rows 测试列表和 VM/native 各3/3，锁未变化。命令 `integration/RunInstalledRows.sh`，未使用真实集群。

可选 [原生 HTTPS 子包](https/README.md)：共享根包的操作专用 Plan/回执校验，无公共任意网络发送器；根包仍不依赖 TLS。实际 Linux x64 合成 TLS1.3 对端19/19、显式会话/分页/关闭，凭据不入日志、不重放，未宣称真实 Flink/SQL 执行或跨平台生产验收。

可选 [HTTPS 子包](https/README.md) 已实际通过官方 bundled stock0 Linux x64 musl 冷安装原生合成19/19；精确四行锁，构建仅Git源码托管，无用户外部归档/编译器，无真实Flink/SQL执行。历史外部归档回执独立。

## Canonical migration receipt

Current source requires PascalCase aliases `Flink`, `FlinkHttps`, `WangHttp`, `WangHttps`. Historical lower-alias dependency examples and old HTTP pins above remain historical proof only; current exact HTTP source efa2511f6d8a63b89f3a1be14b043e4e487c2206. CWANG=0 Mac retirement compiler19f2689062bb: root strict ownership clean, 8/8 existing local synthetic VM tests, optional HTTPS local same-candidate graph 11/366/62 ownership clean. No actual cloud/service or new native/TLS peer acceptance.

## BINARY / VARBINARY 行投影

`DecodeRows` 支持官方 JSON Base64 字符串及 BINARY(n)/VARBINARY(n)
声明的字节长度（1..2147483647），严格检查标准字符表、四字符组、末尾填充及未使用位，
计算解码后长度并验证固定等长或变长上限。保留校验过的编码文本
（Cell.Kind=BinaryBase64、Text），不额外分配解码载荷，不改原 Cell 结构；
空 VARBINARY 与 nullable Null 不同，预算按保留编码文本 UTF-8 字节计算。
长度参与 schema 指纹，坏值、漂移或预算超限拒绝整页；时间、时区及嵌套类型仍待单独实现。
官方 Wang 1.1.0 Linux x86_64、CWANG=0，精确已锁 HTTP 本地路径暂存，
严格336/10/0，新增 Source/WBC/native 各2/2，四命令退出0且stderr为空，
临时目录已清理。仅合成小型 JSON，未重跑历史用例，无 Git 安装、真实服务、网络/TLS、
凭据、存储、其他目标或吞吐量验收。
