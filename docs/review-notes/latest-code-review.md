# 学习文档与最新源码复核

复核日期：2026-10-24。工作分支：`feature/learning`。上游：`origin`（deepseek-ai/3FS），已执行 fetch，`origin/main` = `22fca04564c7cc230fd8b9523b8b92864e1dad47`；执行 merge 返回 Already up to date。学习分支包含该提交及文档提交 `645732d`，本次没有新增上游代码差异。

保留原有未提交的 chunk_engine、mgmtd、overview 修改，以及第三方子模块和其他未跟踪文件。本轮修改仅涉及 docs；没有提交或推送。

## 逐篇检查记录

检查按三个层面进行：源码文件/行号与文档链接；核心入口、数据结构与调用链；容易被误解的边界（逻辑 vs 物理、已提交 vs 在写、配置值 vs 示例）。下表给出每篇的核对入口与本次结论。结构脚本检查文件是否存在、行号是否越界，**不会判断一句话的语义是否正确**；短文件名存在重名时需要上下文解析。

| 文档 | 对照的实现入口 | 结论与本轮修改 |
|---|---|---|
| [README](../README.md) | docs 文件与部署/API/spec 链接 | 原来只列官方设计说明；补齐学习顺序、全部模块入口、交互版与本报告。 |
| [overview](../overview.md) | `src/meta/components/ChainAllocator.h:52-77,103-115`；`src/common/net/Transport.cc:75-95`；根 README 的压测描述 | 系统分层与 layout 映射可保留。将 stripeSize=200 从“全局默认”改为配置示例；6.6TiB/s 标注为 README 的指定环境压测结果。 |
| [mgmtd](../mgmtd.md) | `src/mgmtd/ops/SetChainTableOperation.cc:42-75`；`src/mgmtd/store/MgmtdStore.cc`；`src/mgmtd/service/updateChain.cc` | 核对选主、心跳/路由、Chain 与 ChainTable 的版本边界；未发现本轮需要改写的核心机制，保留原有增补。修复目录标题从连字符改为破折号后失效的锚点。最新 #413 对单调版本的要求已包含于基准代码。 |
| [meta](../meta.md) | `src/meta/store/Inode.cc:41-58`；`DirEntry.cc:43-54`；`ops/BatchOperation.cc:107-145,229`；`components/Distributor.cc:88-120`；`FileSession.cc:219` | 模型、批处理/路由与会话分工可保留。不存在独立 Close.cc，改为 BatchOperation；修复重排后残留的 sync/close、rename、truncate、后台任务与 Session 章节链接及其显示编号。 |
| [client](../client.md) | `src/client/storage/TargetSelection.cc:20-42`；`StorageClientImpl.cc:490-645,834-836`；`src/client/mgmtd/MgmtdClient.cc` | 将“LoadBalance 随机挑一个”改为随机初始偏好后按批内、累计 IO 数比较。保留选路/重试外环的解释，补全缩写头文件名。 |
| [fuse](../fuse.md) | `src/fuse/FuseOps.cc:1690-1705,1766,2691-2699`；`FuseClients.cc`；`IoRing.cc:15-45,163-205` | 保留写缓冲与 IoRing 流水线。fsync 不是唯一同步入口：flush 直接调用 hf3fs_fsync，close 也有收尾；修正绝对化描述。批处理超时基于已修正的 IoRing 时间判断。 |
| [lib](../lib.md) | `src/fuse/IoRing.h:55-71,77-118`；`src/lib/api/UsrbIo.cc`；`src/lib/common/Shm.cc:10-65` | 共享内存容量公式、owner 分工、创建/映射/析构入口与当前实现相符。修复一处跨 fuse 进程的说明笔误及目录锚点。 |
| [net](../net.md) | `src/common/net/Client.h:29-56`；`Transport.cc:75-95`；`src/common/net/ib/IBConnect.h` | 保留 RPC/传输/IB 的分层，TCP 用于建连和独立传输路径。移除没有测试条件依据的固定 TCP/RDMA 延迟数值；修复 CQ 小节目录锚点。 |
| [storage](../storage.md) | `src/storage/store/ChunkEngine.h:34-98`；`ChunkEngine.cc`；`src/storage/worker/AllocateWorker.cc:36-57`；Rust alloc/core/meta 源码 | 修正 CXX 函数名、Arc<ChunkPos> 旧设计名、COW 与 safe_write 的适用范围、客户端重试的 updateVer。修正“O_DIRECT 保证原子写”、compact 自动释放物理空间、空槽阈值的单位、compact 不会开新 group 等错误。补充 README 容量表仅为估算。 |
| [chunk_engine](../chunk_engine.md) | `src/storage/chunk_engine/src/{core,alloc,meta,file,types}/`；`cxx.rs`；StorageOperator 与 AioReadWorker | 重点走读全部章节对应机制，修正内容详见下一表；同步补齐 HTML 的 2.3–5 章。 |
| [metrics](../metrics.md) | `src/common/monitor/Recorder.h:351-388`、`Recorder.cc:249-253`；`src/fbs/meta/Utils.h:158-177`；`src/storage/service/Components.cc:252` | 类型及 reset 默认值可保留；`op_duplicated` 实际后缀是 `_duplicate`，已修正；注明动态拼接指标名，补充 target_state 是 LocalTargetState 的源码依据。 |
| [design_notes](../design_notes.md) | `src/meta/store/Inode.cc:41-58`、`DirEntry.cc:43-54`；`src/meta/components/ChainAllocator.h`；`src/storage/worker/AllocateWorker.cc` | 作为上游设计说明保留原文；持久化模型、条带/链设计与代码核对。具体线程命名、ChunkPos 名称、容量估算不能代替当前实现，学习文档已在相应位置区分。 |

## Chunk Engine 关键纠正

| 原表述 | 依据与纠正 |
|---|---|
| 5 类 RocksDB key | `meta/meta_key.rs:7-16,109-131`：6 类业务 key，加 prefix_len/version 两类配置 key；修正 used_size、timestamp、writing 的编码顺序。 |
| chain_ver 与旧 chunk_ver 比较 | `core/engine.rs:351-383`：比较旧 chain_ver；update_ver=0 自动递增，sync 分支可跳连续性校验；expected_tag 仅非空时检查。 |
| 所有写都先分配新槽 | `core/engine.rs:386-434`：删除 clone；容量内追加/截短可复用旧位置；有数据覆盖、同步、超容量才 COW。 |
| 读路径完全无锁 | `core/engine.rs:184-209`、`alloc/allocator.rs:40-48`：元数据条目锁和分配器 Mutex 仍存在；取得 ChunkArc 后读数据不必持续持有写入锁。 |
| 每读一次 position_rc 就 +1 | `alloc/chunk.rs:290-301`：Arc 计数和 Chunk 对应的 position_rc 是两层；Arc clone 本身不会调用 Chunk::clone。 |
| safe_write 物理字节绝不重叠 | `alloc/chunk.rs:235-276`：非对齐追加可读改写旧尾块；保证旧逻辑字节保留，不能推导断电原子性。 |
| 磁盘直接 DMA 到远端应用内存 | `src/storage/service/StorageOperator.cc:139-179`：AIO 先读 Storage localbuf，再 RDMA Write 到客户端；inline 模式另有拷贝。 |
| 空 group 立即 PUNCH_HOLE | `alloc/group_allocator.rs:47-49`、`alloc/allocator.rs:79-100`：先入 allocated_groups 复用池，超池上限的后台 Deallocate 才真正打洞。 |
| compact 总是使用现有 group | `alloc/chunk.rs:65-67`：copy_chunk 调 allocate(true)，可进入新 group 慢路径。 |
| max_reserved 按字节换算 | `AllocateWorker.h:21`、`AllocateWorker.cc:47-51`、`alloc/chunk_allocator.rs:207-210`：原值传到空槽数量比较，没有除以 chunkSize。只记录现状，不修改产品逻辑。 |
| update 后主索引已有未提交数据 | `meta/meta_store.rs:352-360`：persist 只写 writing key；普通 get 仍查旧主索引，新建未提交返回 None。 |
| vacate 清除 writing 日志 | `meta/meta_store.rs:372-445`：仅回撤恢复时的临时位图/反向索引，日志保留以支持连续重启。 |
| C++ 可透传整个 ChunkMeta | `cxx.rs:53-68,406-417`：RawMeta 为固定前缀，etag / uncommitted 单独暴露；RocksDB 使用 derse 序列化。 |
| GroupState level 永远 0–3 | `types/group_state.rs:74-76`：count=256 时 level=4，此状态属于 full_groups。 |

## HTML 交付与验证

- 保留磁盘目录下钻、BigInt 编码计算器、原有写请求定位 stepper；新增位图操作、容量分档、写路径分支、崩溃时间点四个实验。
- 2.3–5 章正文、表格与源码索引从 Markdown 构建，不再使用“制作中”占位；复杂 Mermaid 关系提供静态概念摘要与可展开的原始图定义。
- 支持键盘按钮、焦点指示、字段标签、动态结果提示、减少动效、窄屏表格滚动和打印样式。
- DOM 测试覆盖 256 槽满位、六个容量边界、分支优先级、四个恢复状态、Rust Position 参考值、非法 u64、重复 ID、页内锚点与脚本异常。
- 源码引用检查脚本：`python3 docs/review-notes/check_references.py`。短名称重名的引用保留上下文提示；脚本不把它们误判为源码缺失。
- 本轮没有修改产品源代码，因此没有运行 3FS 编译与集群测试。
- **视觉验证限制**：浏览器安全策略拒绝 `file://` 预览；已做静态与离线 DOM 验证，尚未完成浏览器截图、实际窄屏布局与打印预览检查。

构建与交互测试方式见 [HTML 开发说明](../html/README.md)。
