# Documentation

* [Design Notes](./design_notes.md)
* [Setup Guide](../deploy/README.md)
* [USRBIO API Reference](../src/lib/api/UsrbIo.md)
* [P Specifications](../specs/README.md)

## 源码拆解学习

建议从总览出发，先理解控制面与元数据，再沿客户端读写路径进入本地存储。

| 文档 | 学习内容 |
|---|---|
| [overview](overview.md) | 系统全景、数据组织与跨模块调用 |
| [mgmtd](mgmtd.md) | Lease、心跳、Chain / RoutingInfo |
| [meta](meta.md) | 命名空间、事务、会话、GC |
| [client](client.md) | 选路、批处理、重试与 channel |
| [fuse](fuse.md) | POSIX 入口、写缓冲、IoRing 服务端 |
| [lib](lib.md) | UsrbIo API、共享内存与环生命周期 |
| [net](net.md) | RPC、连接、RDMA 与缓冲区 |
| [storage](storage.md) | 链复制、双引擎、同步与后台任务 |
| [chunk_engine](chunk_engine.md) · [交互手册](html/chunk_engine.html) | 本地磁盘布局、分配、COW、提交与恢复 |
| [metrics](metrics.md) | 指标类型、名称与状态值 |

本轮核对的上游基准为 `22fca04`。逐篇复核依据、修正项和验证记录见 [复核报告](review-notes/latest-code-review.md)。
