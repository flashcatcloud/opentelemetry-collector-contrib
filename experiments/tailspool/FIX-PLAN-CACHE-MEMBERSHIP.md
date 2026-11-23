# Tail spool 决策缓存成员恢复计划（#5）

状态：内置 spool LRU 成员恢复已实施并验证，尚未提交。范围为启用决策缓存的一侧；零缓存侧的活动表进入顺序和缩容由[准入与活动表恢复计划](FIX-PLAN-ADMISSION-RECOVERY.md)处理。指标与内部 span 单独排期。

## 复现与原设计要求

在 `10.98.1.5`、提交 `72b2ace90f1` 上，keep 缓存容量设为 2。依次 keep A、B，命中 A，随后 keep C。三轮连续运行的实际缓存成员均为 A/C，三轮重启后均为 B/C。另用独立样本发送一个无 ERROR 的迟到 A，连续运行导出 1 次，重启导出 0 次。探针与原始结果位于测试机 `/mnt/otelbench/review-72b2ace-UPDTzU/out/{tests.log,last.log}`。以上为修复前基线。

在线 LRU 在命中 A 时更新访问顺序，下一次插入淘汰 B。磁盘 memo 只在决定时更新，按 FIFO 淘汰 A。[原设计](PLAN.md)允许 kill 后近似重建访问顺序，但要求 checkpoint 保存成员和写入顺序，重启时按写入顺序由早到晚重建 LRU。成员差异直接改变重启后的第一次迟到采样。

### 双侧实测与顺序对照

同机同提交、三轮 race：keep、drop 两侧的 A/B/命中 A/C 序列均在线保留 A/C、重启保留 B/C。插入 D 后两者都可能得到 C/D，单看结果集合会漏报。验收必须记录插入前成员与实际被移出的 ID，成员检查使用独立副本。另测先写 A、C，再命中 A：连续运行插入 D 应淘汰 C、留下 A/D；在插入前重启应按写入顺序淘汰 A、留下 C/D。两侧结果一致。日志见测试机 `/mnt/otelbench/review-72b2ace-UPDTzU/out/plan-review-pjAvnN/extra.log`。

## 实施约束

1. 内置 LRU 插入时取得实际移出的键；由 spool 维护可重放的成员及其写入顺序，checkpoint 和后续增量共同恢复该顺序。命中不逐次写 WAL。更新时避免 FIFO 先独立裁掉仍应保留的成员。当前 processor 先 Decide 再更新在线缓存，须同时设计新增决定与实际淘汰的持久化边界。
2. 明确一次缓存成员替换对应的完整 WAL 前缀。可以将相关信息写入同一 CRC 帧，或采用回放等价且可验证的方案。若退出发生在两步之间，checkpoint 加 tail 回放后应得到对应前缀的成员；避免一次替换只恢复了一半。缓存成员淘汰不应改变原记录的 keep/drop、提交或交付状态。沿用已有 WAL 错误和 ACK 契约。
3. 保持快照锁序简单：持有 spool 锁时只读取 spool 自己维护的成员信息。当前锁定的 golang-lru/v2 v2.0.7 在 Add 解锁后调用用户淘汰回调；当前内置包装也未注册回调。若引入通知机制，检查通知与 checkpoint 并发及退出窗口，无需以现有代码发生锁反转为前提。
4. 内置缓存按 trace ID 的右 64 位索引，同键更新未必触发淘汰。如果 WAL 需要完整 ID，可在内部 value 保留代表该键的完整 ID，并定义同键替换与重放语义。keep、drop 分开维护；活动表仍用完整 ID。自定义 cache.Cache 只有 Get/Put，对没有成员或淘汰信息的实现保留现有 FIFO 兼容路径，并明确其恢复精度。旧快照同样只能从已记录成员开始恢复。

## 验收条件

| 场景 | 观察与比较 |
| --- | --- |
| 容量 2，A、B、命中 A、插入 C | 使用右半部不同的 ID。在线运行、正常重启及 kill 后按完整 WAL 前缀恢复时，已记录替换后的成员均为 A/C。keep 与 drop 两侧各跑一组；用独立目录分支验证第一次迟到的 A 命中、B 未命中，并选用会与继承结果相反的策略输入核对 sink 重数。 |
| 恢复后的首次插入按写入顺序淘汰 | 从同一快照另取独立副本，容量 2，幸存成员中 A 先写、C 后写。恢复后直接插入 D；插入前不调用 `Get` 探测 A 或 C，以免改变 LRU 次序。断言实际淘汰 A，余 C/D。keep、drop 缓存各验一次；首次迟到命中的检查使用上一行的独立副本。 |
| checkpoint 和后续增量 | 覆盖替换完全在快照内、完全在 tail 内及操作与快照并发。以实际读回的 CRC 完整前缀为准，在成员替换边界前后退出，检查每个键与原始记录的交付重数。连续命中同一键不新增成员 WAL 帧。 |
| key 与接口兼容 | 两个完整 ID 的右 64 位相同，覆盖同键更新及后续淘汰，恢复后 Get 保持内置缓存的键语义。覆盖仅开启单侧缓存、注入自定义 Get/Put 缓存、读旧格式后再发生一次新替换。 |

实现后运行 processor 模块 race 测试与 WAL 故障回归。逐案记录在线成员、恢复成员、首个迟到 span 的处理和 WAL 前缀；访问顺序近似时，单独说明后续新插入可能选中不同受害者。

## 修复后结果

spool 默认创建的内置 LRU 在插入或同键替换时返回被移出的完整 ID。v3 将该 ID 与新 K/D 一起写入同一条带 CRC 的决定帧，checkpoint 从 spool 的成员表按写入顺序生成。普通内存模式沿用原缓存；只实现 Get/Put 的外部缓存保留 FIFO 恢复路径。

在 `10.98.1.5:/mnt/otelbench/fix-72b2ace-V3H9Wk/out/` 完成三轮 race 专项。keep、drop 两侧均通过两个独立对照：

| 输入 | 连续运行 | 重启恢复 |
| --- | --- | --- |
| 写 A、B，命中 A，写 C | 实际移出 B，成员 A/C | 恢复为 A/C；独立副本插入 D 后余 C/D |
| 写 A、C，再命中 A，插入 D | 移出 C，余 A/D | 首次插入前不查询，移出 A，余 C/D |

`TestCheckpointTailPublishesWholeCacheReplacement` 在静态快照写完后发布 C，同时记录实际应删除的 B。分别在替换帧前、末字节前、完整帧后、全部 tail 后重开，成员依次为 A/B、A/B、A/C、A/C。另测了右 64 位相同的完整 ID 更新后实际报告的受害者。原始日志见 `final-targeted.log`、`final-module.log`。

### 提交前自查

- 从零缓存切换到容量 2 的决策缓存，旧 WAL 已记录 A/B/C 的决定及 V:C。初版提前按新容量回放，最终只留 B；现先应用 v3 日志中的移除，再按新容量保留 A/B。对只有 Get/Put 的缓存，实时选中的 FIFO 淘汰项也写入决定帧，包括同一 ID 改为另一侧决定时挤出的成员。
- 已进入活动表、尚未决定的 U 与随后缓存的 drop 具有相同的右 64 位。初版重启让 U 误继承 drop，连续运行导出一次，重启导出零次。修复后重建旧未决关联校验完整 ID，两条路径均导出一次；新到的独立片段仍按在线缓存键命中 drop。
- 决策 hook 曾在 spool 结算前触发，单条记录的 hook 内观察到未决数为 1。现先结算再运行 hook，keep、drop 两侧观察到的未决数均为 0，hook 改写的策略名仍进入缓存。
- 复现与验收日志在同一验证目录的 `self-before.log`、`self-collision.log`、`self-hook-before.log`、`self-after.log`。随机回放单测额外重复 12 次，见 `self-random.log`。

### 交叉审查后的部分请求恢复

P2。10.98.1.5 连续三次复现。一个登记请求先把错误 span U 加入待决表，随后超大 trace D 发布 drop。两者完整 ID 不同但缓存键相同。D 的决定 Flush 后、整条记录 End 前杀进程，连续运行导出 U 一次，重启导出零次。恢复需要知道请求内哪些关联已进入待决表，并在 checkpoint 中保留该边界。验收同时放入尚未处理的第三个同键片段，验证它仍按在线缓存命中 drop。

修复及验证（10.98.1.5，`/mnt/otelbench/p2-review-E5PZTf/out/`）。v3 的 A 帧保存部分请求已到达的关联下标，恢复和缩容共同使用这一前缀；后续 checkpoint 保留尚未被整条记录水位覆盖的下标。A 与其他帧一起缓冲，每次推进写入 21 字节（含帧头），没有新增 Flush 或 Sync。仓库回归在同一请求内放入三个同键实例。修复前三轮重启都丢失 U；修复后三轮连续运行和强杀恢复均导出 U 一次、D/F 零次。见 `before.log`、`targeted.log`。真实 OTLP 的 160 个请求全部 ACK 后强杀重启，与既有内存基线均为 2,639 个 span，缺失、多出、重复和请求重试均为零，见 `comparison.log`。

### P3 验收完成：同键 U/D/F 的 WAL 前缀、二次崩溃与缩容

仓库回归 `TestRecoveryAliasWALPrefixes` 复用上述子进程强杀现场。从磁盘读回并核对七个完整帧 H、W、T、A:U、A:D、L:D、D。每帧分别保留前 4 字节、截去最后 1 字节、完整保留，用独立副本恢复。每个截点均对照容量 4 与 4→1、直接恢复与 Open 安装 checkpoint 后在 refeed 前再次强杀。下表列出 sink 实际收到的 span，每个列出的 span 都恰好出现一次，D 始终为零。

| 最后一条 CRC 完整的帧 | 容量 4 | 缩到 1 |
| --- | --- | --- |
| T 尚未完整 | 无 | 无 |
| T、A:U 或 A:D | U | 无 |
| L:D（D 自身的关联已结算） | U、F | F |
| D（drop 已进入缓存） | U | U |

- 两种半帧均按前一条完整帧恢复；逐帧仅翻转完整帧的 CRC 时，七次 Open 均报告校验错误，WAL 字节保持原样。
- 截在 A:D 之后，U 和 D 均已进入活动表。容量 1 的 Open 淘汰 U，安装快照后强杀，再以容量 4 启动，sink 仍为空。同一前缀直接以容量 4 恢复会导出 U，可区分缩容淘汰是否已经持久化。
- 10.98.1.5 上 92 个子用例连续三轮开启 race 全部通过，共 276 次。tailsamplingprocessor 全模块 `go test -mod=readonly -race -count=1 ./...` 及 `go vet -mod=readonly ./...` 通过。
- 另用 Go overlay 临时让快照漏写 A 帧。完整 D 前缀、容量 4 时，直接恢复仍导出 U，二次崩溃后实际导出零条，仓库断言按预期报错。正式实现通过同一对照，本次仅补测试。
- 测试机证据目录为 `/mnt/otelbench/alias-prefix-tg8MIP/out/`，包含 `targeted.log`、`module.log`、`vet.log`、`mutation.log`。

### 补充验收：容量 4 安装 checkpoint，二次崩溃后以容量 1 打开

`TestRecoveryAliasWALPrefixes` 对同一组 U/D/F 的七帧、每帧三个截点各增加一条恢复路径。子进程以容量 4 完成 Open，在启动 worker 和重放前强杀；随后处理器以容量 1 打开同一目录，逐个核对 sink 的 span ID 和次数。21 个截点均与上表「缩到 1」列一致。完整 L:D 后只有 F 导出一次；完整 D 后只有 U 导出一次。

另一个用例专门核对淘汰发生的时机。截在完整 A:D 后，U、D 已进入活动表，F 尚未处理。容量 1 的第二次 Open 刚返回时，`ProcessedPrefix` 为 2，留给重放的关联下标只有 1、2（D、F），U 已被淘汰。用 Go overlay 临时跳过 `trimActive` 后，同一前缀的最终导出仍符合预期，但重放前断言读到 0、1、2，准确报错。

10.98.1.5 三轮专项 race 实测中，新增 22 个子例共通过 66 次，整个 U/D/F 前缀回归 114 个子例共通过 342 次。日志在 `/mnt/otelbench/late-shrink-ZRQfuJ/out/`，专项见 `final-targeted.log`，故障注入见 `fault.log`。
最终测试文件的本地与测试机 SHA-256 一致；tailsamplingprocessor 全模块 race 和 go vet 均通过，见同目录的 `final-module.log` 与 `final-vet.log`。

### agy 复审后的两项 P2

1. 零缓存切换为内置容量 3 缓存时，历史决定 A/B/B′ 的 B 与 B′ 共享右半键。加入 D 后，线上仍命中 A，再次重启却丢失 A（10.98.1.5 三轮均为 1→0）。Open 应在应用当前容量、生成启动快照前，按内置缓存键与写入次序留下最后的代表 ID；仅 Get/Put 的外部缓存保留原有 FIFO 语义。验收覆盖零缓存迁移、v2 升级、再次重启及迟到 span 的实际导出。
2. 外部容量 2 LRU 按 X/Y/X/Z 访问后已移除 Y，磁盘 FIFO 仍有旧 keep。新的普通 Y 成为待决实例，磁盘末尾完整 T/A/P 后强杀，重启错误导出 Y（三轮均为 0→1）。在裁剪或装快照前，用已处理前缀内仍开放的关联排除同一完整 ID 的旧决定。仅登记、尚未进入活动表的关联继续走原有恢复逻辑。验收核对实际故障边界及连续运行、强杀恢复的逐 span 结果。

修复已实施。Open 在显式移除回放完成后，分别对内置 keep/drop 缓存按写入顺序保留同键的最新完整 ID，再从已处理且仍开放的关联中清除同 ID 的过期决定，之后才执行缩容和安装 checkpoint。内置 LRU 报告无淘汰时不写 FIFO 受害者。外部缓存继续按完整 ID 维护 FIFO 镜像。

10.98.1.5 实测目录为 `/mnt/otelbench/cache-repair-WX4wp9/out/`。在同一组仓库回归上，修复前连续三轮复现，修复后三轮 race 通过：`TestCacheMigrationWithAliases` 对照 v2/v3、keep/drop、再次重启与连续运行；`TestRecoveryDiscardsOldDecisionForPendingID` 在读取完整 T/A/P 后强杀，恢复后的普通 Y 导出零次。原 U/D/F 前缀矩阵也通过三轮。见 `before.log`、`after.log`。

另用旧版 v2 processor 分别生成 keep 和 drop 快照。在容量 3 下让 B/B′ 在决定前同时进入待决表，实际 WAL 为 H/W/M/M/M，三个 M 分别记录 A、B、B′。使用独立目录副本升级，修复前再次重启使两侧迟到 A 的继承均失败；修复后三轮中，keep 侧普通 A 均导出一次、drop 侧 ERROR A 均导出零次，与连续运行一致。见 `v2-writer.log`、`v2-before.log` 和 `v2-after.log`。processor 全模块 race 及 vet 通过。

### 补充回归：同键代表的完整 ID 与外部 drop 缓存

- `TestCacheMigrationWithAliases` 在首次恢复和再次重启后，按完整 ID 检查在线缓存命中 B′、未命中 B；从启动快照逐帧校验 CRC，断言 B/B′ 对应的 M 帧完整 ID 列表恰为 [B′]。v2/v3、keep/drop、连续运行和再次重启共 8 个子例，在 10.98.1.5 上开启 race 各通过三轮。使用旧版处理器实际生成的 v2 快照，keep/drop 各跑直接升级与升级后再次重启，4 个组合也各通过三轮。
- `TestRecoveryDiscardsOldDecisionForPendingID/old_drop` 注入容量 2 的外部 drop LRU。旧 Y 被在线缓存淘汰后，同 ID 的新 ERROR span 进入待决表。在 WAL 末尾读到完整 T/A/P 时强杀，恢复后新 Y 导出一次，和连续运行一致。与原有 old_keep 分支一起各通过三轮。
- 三个独立 Go overlay 验证断言的区分能力：改为保留最早代表后，在线 B′ 命中断言失败；让快照同时保留 B 和 B′ 后，磁盘断言期望 [B′]、实际 [B,B′]；跳过过期决定清理后，old_drop 在强杀恢复分支期望导出 1 次、实际 0 次。正式实现通过全模块 race 和 vet。
- 测试机证据目录为 `10.98.1.5:/mnt/otelbench/alias-drop-mkvlUx/out/`。正常结果见 `targeted.log`、`v2-real.log`、`module.log`、`vet.log`；故障注入见 `oldest.log`、`both.log`、`stale.log`。

### 容量 2 的同键迁移与外部 drop 缓存的 T/A 崩溃边界

- `TestCacheMigrationAliasShrink` 按 B、A、B′ 写入，迁入容量 2 后，启动快照按写入顺序只含完整 ID [A, B′]。在不刷新 LRU 的情况下核对在线代表，再依次插入 D、E；两次决定帧记录的实际淘汰对象分别为 A 和 B′，且对应完整 ID 已从在线缓存移除。另设 A、B、B′ 对照。对 B、A、B′ 先截末两条也会得到 A、B′；对 A、B、B′ 提前裁剪会丢失 A，因此两组一起验证去重与缩容的先后。v2/v3、keep/drop、两种输入顺序共 8 个子例在 10.98.1.5 开启 race 各通过三轮。
- `TestRecoveryDiscardsOldDecisionForPendingID/old_drop_before_end` 将 ERROR Y 放在请求首个关联，另一个片段 Q 紧随其后。测试子进程在查询 Q 的外部 drop 缓存时停住 sampler，Flush 后强杀。父进程在 Open 之前逐帧验证 CRC，检查 WAL 最后两帧为 T(Y,Q) 及同序号的 A(下标 0)，没有该记录的 P。连续运行和强杀恢复三轮均导出 Y 的 span 99 恰好一次。
- 负对照：提前裁剪时非相邻组仍通过、相邻组失败；倒序装入在线 LRU 后，插入 D 实际淘汰 B′，与期望 A 不符；忽略部分请求的 A 边界时，原 T/A/P 组通过，T/A 组恢复后导出零次。正式实现全模块 race 和 vet 通过。测试机目录为 `10.98.1.5:/mnt/otelbench/alias-ta-TKcQBA/out/`，见 `targeted.log`、`early_trim.log`、`reverse.log`、`ignore_a.log`、`module.log` 和 `vet.log`。
