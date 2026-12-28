# chunk_engine 文档复核笔记（review notes）

> 用途：文档 HTML 化迁移（docs/html/chunk_engine.html）时逐条断言核对记录。
> 上游 rebase 后按此表复查；HTML/瘦身 md 中的行号引用以本表为准确性依据。
>
> - 复核基准：2026-10-24 重新 fetch：上游 `22fca04`，学习分支 HEAD `645732d`（已包含上游）
> - 图例：✅ 断言与代码一致｜💬 补充澄清（原断言不错，但可更精确）｜❌ 原断言有误已修正

## 覆盖进度

| 范围 | 状态 | 会话 |
|---|---|---|
| 2.1 磁盘布局总览（动画 #1 依据） | ✅ 完成，无需修正 | 会话 1 |
| 2.2 Position/GroupId 位编码（动画 #2 依据） | ✅ 完成，无需修正 | 会话 1 |
| 2.3–2.6、第 3 章（动画 #3–#10 依据） | ✅ 已复核并修正，正文与 HTML 同步 | 2026-10-24 |
| 第 4/5 章（留 md 的静态查阅部分） | ✅ 已复核并修正 | 2026-10-24 |

## 2.1 磁盘布局断言

| # | 断言 | 依据 | 结论 |
|---|---|---|---|
| 1 | 磁盘上只有 meta/（RocksDB）+ 11 个 chunkSize 目录 | `core/engine.rs:34`（meta 目录）、`types/constants.rs:8`（NUMBER=11）、`alloc/allocators.rs:14-18`（目录名 = chunkSize 的 to_string） | ✅ |
| 2 | 每 chunkSize 目录 256 个 cluster 数据文件 | `file/clusters.rs:18` | ✅ |
| 3 | 文件名两位十六进制 00…FF | `file/clusters.rs:30`（`{:02X}`） | 💬 实现是**大写**十六进制（`0A` 非 `0a`），md 未标注大小写 |
| 4 | group 是 cluster 文件内的逻辑分区（非独立文件），分配 = fallocate 预留，回收 = PUNCH_HOLE\|KEEP_SIZE 归还 | `file/cluster.rs:9,43-61` | ✅ |
| 5 | 一个 group = chunkSize × 256 字节；编号 24bit，上限 16,777,215 | `types/group_id.rs:13-16,38-40` | ✅ |
| 6 | 档位 64KiB…64MiB 共 11 种（SMALL/NORMAL/LARGE/ULTRA = 64KiB/512KiB/4MiB/64MiB） | `types/constants.rs:3-8` | ✅ CHUNK_SIZE_NORMAL=512KiB（md 示例多用 64KiB 档，无矛盾） |
| 7 | 双 fd 策略：normal_fd 恒 O_SYNC；direct_fd O_DIRECT | `file/cluster.rs`、`file/fs_type.rs` | 💬 O_DIRECT 有 fallback：ZFS 不支持时 direct_fd 退回 O_SYNC（`fs_type.rs:30-32`），md 类图未展开 |
| 8 | pread/pwrite 按缓冲区是否 4KB 对齐选择 fd | `file/cluster.rs:63-105` | ✅ |

## 2.2 位编码断言

| # | 断言 | 依据 | 结论 |
|---|---|---|---|
| 9 | GroupId = 32bit size（字节数原值）+ 24bit group + 8bit cluster | `types/group_id.rs:13-16` | ✅ |
| 10 | Position 复用同一条 u64：24bit size 高位 + 8bit cluster（借 size 字段低 8 位）+ 24bit group + 8bit index | `types/position.rs:13-16` | ✅ |
| 11 | Position 拼装 = `(gid & !0xFF) \| index \| (cluster << 32)`——腾出低 8 位给 index | `types/position.rs:15` | ✅ 注意 Rust 运算符优先级：`!(GroupId::COUNT-1) as u64` 是 u32 取反后拓宽（保留 group 段），`!(x as u64)` 才是 u64 取反 |
| 12 | Position 解码 size = `(u64 >> 40) << 8`（size ≥ 2^16，低 8 位被 cluster 借走后仍无损） | `types/position.rs:24-26` | ✅ |
| 13 | 槽位磁盘偏移 = chunkSize × (group × 256 + index) | `types/position.rs:40-42` | ✅ |
| 14 | group 起始偏移 = chunkSize × 256 × group 编号（GroupId::offset） | `types/group_id.rs:38-40` | ✅ |
| 15 | 参考值：GroupId::new(64KiB, 23, 233) = 0x0001_0000_0000_E917；Position(…, 223) = 0x0001_0017_0000_E9DF | `types/position.rs:94-116`（单测） | ✅ HTML 位编码计算器的"单测用例"按钮即此组值；默认示例（512KiB/cluster 7/group 233/槽 17 → 0x0008_0007_0000_E911）与 md 2.2 Position 段图例一致 |

## 2.1/2.2 的 HTML 实现约定

- 下钻组件（动画 #1）L2 视图中"绿色=已 fallocate"的前 3 个 group、L3 位图占用图案，均为**确定性示意数据**，非真实布局快照；交互文案中已标注"示意图案"。
- 位编码计算器（动画 #2）用 BigInt 精确复现 position.rs:15 的拼装与 position.rs:24-42 的解码公式，与单测参考值双向对拍通过。

## 2026-10-24 扩展复核

2.3–5 的逐项修正、跨模块复核矩阵及验证限制，统一记录于 [最新源码复核报告](latest-code-review.md)。本文件早期“会话”记录保留作历史，后续以最新报告和实际源码为准。
