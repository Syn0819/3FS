"""Authored visual explanations replacing every fenced prose/pseudocode block."""
from html import escape as esc
import re


def figure(title, body, source):
    source = re.sub(r'([\w/]+\.(?:rs|cc|h)(?::[0-9–-]+)?)', lambda m: '<code>'+m[0]+'</code>', esc(source))
    return (f'<figure class="reading-diagram process-diagram"><div class="diagram-title">{title}</div>'
            + body + f'<figcaption>源码依据：{source}</figcaption></figure>')


def flow(title, steps, source, note=''):
    body = '<ol class="flow-steps">'
    for label, description in steps:
        body += f'<li><strong>{label}</strong><p>{description}</p></li>'
    body += '</ol>'
    if note:
        body += f'<p class="diagram-note">{note}</p>'
    return figure(title, body, source)


def choices(title, question, routes, source, note=''):
    body = f'<div class="decision-question">{question}</div><div class="choice-grid">'
    for condition, outcome in routes:
        body += (f'<div class="choice-path"><div class="choice-condition">{condition}</div>'
                 f'<span class="connector-label" aria-hidden="true">↓</span><div class="choice-result">{outcome}</div></div>')
    body += '</div>'
    if note:
        body += f'<p class="diagram-note">{note}</p>'
    return figure(title, body, source)


def table(title, headers, rows, source):
    body = '<div class="table-scroll"><table class="tbl"><thead><tr>'
    body += ''.join(f'<th scope="col">{h}</th>' for h in headers)+'</tr></thead><tbody>'
    body += ''.join('<tr>'+''.join(f'<td>{v}</td>' for v in row)+'</tr>' for row in rows)
    return figure(title, body+'</tbody></table></div>', source)


def bitmap():
    body = '<div class="bitmap-word-row">'+''.join(f'<div><strong>u64 #{i}</strong><span>64 个槽位的占用位</span></div>' for i in range(4))+'</div>'
    body += '<div class="diagram-equation"><strong>4 × 64 bit = 256 bit = 32 B</strong><span>另有一个 u32 count，缓存已占用槽位数；从位图恢复时重新计算。</span></div>'
    return figure('GroupState：四段位图 + 一个占用计数', body, 'types/group_state.rs:5-30')


def levels():
    body = '<div class="diagram-start">需要分配一个槽位</div><p class="diagram-note">按满度从高到低查找；当前档为空，才继续向右查下一档。</p><div class="priority-track">'
    for level, bounds in [(3,'192–255'), (2,'128–191'), (1,'64–127'), (0,'0–63')]:
        body += f'<div class="priority-level"><strong>level {level}</strong><span>{bounds} 个槽位已占用</span><small>有可用 group？</small></div>'
    body += '</div><div class="flow-join">取第一个非空档中的 group ↓</div><ol class="flow-steps">'
    for label, desc in [('找到第一个空 bit','按 u64 顺序查找，选择最低的空槽位。'),('标记占用并维护分档','置位、增加 count；满组转入 full_groups，否则按新的满度归档。'),('得到 Position','将 group 位置与槽号组合，返回可用的物理位置。')]:
        body += f'<li><strong>{label}</strong><p>{desc}</p></li>'
    body += '</ol><p class="diagram-note">所有 active 档都为空时，转入空 group 池或新 group 慢路径；256 槽全满的 group 不在 active_levels 中。</p>'
    return figure('优先填满已有 group，减少空间碎片', body, 'alloc/chunk_allocator.rs:97-134')


BLOCKS = {
('2.3',0): ('GroupState:', bitmap()),
('2.3',1): ('FOR level', levels()),
('2.6',0): ('一个 WriteBatch', figure('一次原子提交，协调六类元数据变更',
 '<div class="transaction-boundary"><span class="transaction-label">同一个 WriteBatch · 一起生效</span><div class="change-grid">'+''.join(f'<div><strong>{a}</strong><p>{b}</p></div>' for a,b in [
 ('主索引','chunk_id 指向新的 ChunkMeta。'),('反向索引','Position 指向 chunk_id。'),('group 位图','将新位置标记为占用。'),('空间用量','增加该大小档位的占用容量。'),('时间索引','登记 chunk 的时间信息。'),('writing 日志','删除本次未提交记录。')])+'</div></div>', 'meta/meta_store.rs:143-191')),
('3.1',0): ('select_by_size', choices('根据所需长度选择容量档位', '需要容纳的数据终点是多少？', [
 ('不超过 64KiB','选择最小档：Allocator[0] · 64KiB。'),('超过 64KiB，且不超过 64MiB','向上取整到 2 的幂；2ⁿ 字节对应第 n − 16 档。'),('超过 64MiB','没有可用档位，返回 InvalidArg。')], 'alloc/allocators.rs:57-72')),
('3.1',1): ('ChunkAllocator 的内存状态', flow('一次槽位分配示例', [
 ('优先检查 level 3','示例中 group #7、#42 位于最满的活跃档；选择其中一个 group。'),
 ('在 group #7 找空槽','位图返回槽号 185，将对应 bit 置 1，并增加 count。'),
 ('更新 group 所属集合','若已满，移入 full_groups；若跨越满度边界，调整 active_levels。'),
 ('返回可用位置','将 group #7 与槽号 185 组合为 Position，建立位置引用并更新用量计数。')], 'alloc/chunk_allocator.rs:97-134', 'group 编号和槽号为示例；实际选中哪个 group 取决于分配器状态。')),
('3.1',2): ('所有 active_levels 都空', choices('没有活跃槽位时：优先复用已分配空间', 'active group 已全部用尽，空 group 池里还有空间吗？', [
 ('空 group 池非空','直接取出一个已 fallocate 的空 group，不必再申请物理空间。'),
 ('空池，允许分配','复用未分配编号或递增 next_group_id，执行 fallocate。'),
 ('空池，禁止分配','返回 NoSpace；禁止的是新 group 慢路径，已有位置仍可复用。')], 'alloc/group_allocator.rs:29-45')),
('3.1',3): ('size=300KB', flow('完整分配链：从请求长度到物理槽位', [
 ('选容量档','以 300KiB 为例，向上取整为 512KiB，进入 Allocator[3]。'),
 ('进入分配器临界区','取得 ChunkAllocator 的 Mutex，检查活跃 group。'),
 ('优先走已有槽位','从 level 3 向 level 0 找 group，然后由位图找空槽。'),
 ('没有活跃槽位则补充 group','先取空 group 池；空池时再根据开关决定 fallocate 或 NoSpace。'),
 ('形成 Chunk','从 group 与槽号构造 Position，登记位置引用后交给调用方。')], 'alloc/allocators.rs:57-78 · alloc/chunk_allocator.rs:97-134')),
('3.2',0): ('update_chunk(chunk_id', flow('update_chunk：先验证，再准备未提交版本', [
 ('验证请求与数据','校验 chunk_id 长度；有数据时计算 CRC32C。without_checksum 表示回填校验和，否则不一致会报错。'),
 ('读取旧版本','从缓存或主索引取旧 Chunk；create_new 遇到已有对象时拒绝创建。'),
 ('执行版本门控','请求链版本不能落后；普通非零 update_ver 必须连续。同步写采用指定版本，update_ver=0 的普通更新自动递增。非空 expected_tag 必须匹配。'),
 ('选择更新分支','旧对象不存在则分配；删除复用旧位置；同步、数据覆盖或超容量走 COW；其余走 safe_write。'),
 ('登记在写状态','新元数据标为未提交。writing_list 无条目或已有 abort 条目才可登记；活跃的在写条目会被拒绝。'),
 ('持久化 writing 日志','同步写入 writing key，成功后返回 WritingChunk；主索引仍未发布新版本。')], 'core/engine.rs:295-479', 'commit_chunk 是后续独立阶段。发生错误时停止该路径，上层处理错误与恢复。')),
('3.3',0): ('COW:', figure('两种更新方式：换位置，或复用位置',
 '<div class="comparison-lanes"><section><h4>COW · 覆盖写</h4><ol class="flow-steps"><li><strong>提交前</strong><p>主索引 → 位置 A 的旧数据；位置 B 准备新数据。</p></li><li><strong>提交后</strong><p>主索引 → 位置 B；旧读者持有的引用继续指向 A。</p></li><li><strong>旧引用归零</strong><p>位置 A 才能被分配器重新使用。</p></li></ol></section><section><h4>safe_write · 追加</h4><ol class="flow-steps"><li><strong>提交前</strong><p>仍使用位置 P；旧逻辑长度之外写入追加数据。</p></li><li><strong>提交后</strong><p>主索引仍指向 P，发布新的长度和校验和。</p></li><li><strong>非对齐尾部</strong><p>可能读改写旧尾块，保留旧逻辑字节；不能由此推导掉电原子性。</p></li></ol></section></div>', 'alloc/chunk.rs:89-283 · core/engine.rs:481-518')),
('3.3',1): ('① allocate 新 chunk', flow('COW 内部：准备新位置，再完成数据合并', [
 ('为新内容选择容量','容纳旧长度与本次写入终点中的较大者；分配新槽位。'),
 ('决定是否读取旧数据','同步写，或从头完整覆盖旧内容时，可跳过旧数据读取；其余情况先读旧内容。'),
 ('在新位置准备数据','需要合并时，在本地 buffer 中保留旧字节、补零并覆盖新内容；可直接写入的对齐数据可跳过中间合并。'),
 ('写入并设置元数据','写到新 Position。跳过旧读时复用传入 checksum，否则计算合并内容的 checksum；同步写按传入终点设置长度。')], 'alloc/chunk.rs:89-174')),
('3.3',2): ('情况A:', choices('safe_write 的三个处理分支', '依次检查截短条件、对齐条件和长度扩展条件', [
 ('截短到旧长度之前','读取保留前缀，更新长度和校验和；不重写数据。'),
 ('旧长度、offset 和数据地址满足直接路径','需要时先补零，再追加数据并拼接校验和；数据长度仍由 cluster 层决定使用哪个 fd。'),
 ('非直接路径且需要扩展','读旧尾块 → 保留旧字节 → 补零并追加 → 对齐写回；校验和只追加新增逻辑字节。')], 'alloc/chunk.rs:176-283', '最后的空数据分支可能无需数据 IO。上述分支先后有优先级，不是三个任意选择的策略。')),
('3.4',0): ('get(chunk_id)', choices('取得 ChunkArc 后，两条本地读取路径', 'get 先获取缓存条目锁：命中则取得引用；未命中则读取 RocksDB 元数据并建立 Chunk 后入缓存。', [
 ('Rust 封装读取','Chunk::pread 根据 Position 找到 cluster，将磁盘数据读入调用方提供的本机 buffer。'),
 ('返回 fd 与偏移','fd_and_offset 将本机 direct_fd 和偏移交给 C++；C++ AIO 向 Storage 的本地 buffer 读盘。')], 'core/engine.rs:184-209 · alloc/chunk.rs:285-295 · src/storage/store/ChunkEngine.h:34-73', 'direct_fd 在不支持 O_DIRECT 的文件系统上回退为 O_SYNC；远端内存地址不能当成本机读盘指针。')),
('3.4',1): ('客户端发 BatchReadReq', flow('客户端读取的数据路径', [
 ('客户端提交请求','请求携带 chunk 信息和客户端远端内存描述。'),
 ('Storage 准备本地缓冲','分配已注册的 localbuf，取得 ChunkArc、fd 和文件内偏移。'),
 ('本地 AIO 读盘','libaio 或 io_uring 将数据读到 Storage 本机 localbuf。'),
 ('跨主机 RDMA Write','把 localbuf 的数据写入客户端 Iov 或 FUSE 缓冲池。'),
 ('返回结果','RPC 返回后客户端推进完成状态，应用收割 CQE。')], 'src/storage/service/StorageOperator.cc:139-225 · src/storage/aio/AioReadWorker.cc')),
('3.5',0): ('初始:', figure('空槽产生了，但 group 的物理空间还在',
 '<div class="occupancy-compare"><section><h4>覆盖写之前</h4><div class="occupancy-bar" role="img" aria-label="256 个槽位全部占用"><span style="width:100%"></span></div><strong>256 / 256 · full</strong><p>64KiB × 256 = 16MiB 已预留。</p></section><section><h4>100 个 chunk 搬走之后</h4><div class="occupancy-bar" role="img" aria-label="156 个槽位占用，100 个空闲"><span style="width:60.9375%"></span></div><strong>156 占用 + 100 空闲 · level 2</strong><p>16MiB 仍被预留，其中空槽容量为 6.25MiB。</p></section></div><p class="diagram-note">条形表示槽位数量比例，不表示连续空洞；只有旧位置引用归零后，槽位才成为可复用状态。</p>', 'alloc/chunk_allocator.rs:173-223')),
('3.5',1): ('C++ storage 服务启动', flow('空间整理由 C++ 周期任务驱动', [
 ('Storage 启动 AllocateWorker','后台循环按配置维护每个引擎的预分配池。'),
 ('调用 compact_groups','将配置阈值传给 Rust 引擎，检查各大小档位的空槽数量。'),
 ('搬迁并完成任务','冻结稀疏 group → 扫描存活 chunk → 搬迁 → finish_compact_task。')], 'src/storage/worker/AllocateWorker.cc:36-57 · core/engine.rs:117-138')),
('3.5',2): ('get_compact_task', choices('是否开始 compact？', '当前大小档位的空槽数量，是否超过 max_reserved？', [
 ('没有超过','不领取任务，本轮结束。'),
 ('超过阈值且存在 active group','按 level 0 → 1 → 2 → 3 选择较稀疏的 group，移入 frozen_groups，返回任务。'),
 ('超过阈值，但没有 active group','没有可整理的目标，本轮仍不领取任务。')], 'alloc/chunk_allocator.rs:207-223')),
('3.5',3): ('冻结前:', figure('冻结 group：暂停新分配，保留已有引用',
 '<div class="comparison-lanes"><section><h4>冻结前</h4><div class="pool-box"><strong>active_levels[2] / active_groups</strong><span>group #3</span><span class="pool-selected">group #7 · 可分配</span></div></section><section><h4>冻结后</h4><div class="pool-box"><strong>active</strong><span>group #3</span></div><div class="pool-box frozen-pool"><strong>frozen_groups</strong><span>group #7 · 暂停新槽分配</span></div></section></div><p class="diagram-note">group #7 的位图仍在，已有引用和本地 IO 继续受原有规则保护；不再向该组填新槽，才能把它逐步搬空。</p>', 'alloc/chunk_allocator.rs:207-233')),
('3.5',4): ('finish_compact_task', choices('整理结束后，group 去哪里？', 'finish_compact_task 检查目标是否仍在 frozen_groups', [
 ('仍有存活引用或部分 chunk 未迁走','取出剩余位图，放回 active_groups 与对应满度档，恢复正常分配。'),
 ('已经搬空并从 frozen 移出','空 group 已回到 allocated_groups 复用池，finish 不再处理；这不代表已经打洞。')], 'alloc/chunk_allocator.rs:225-233 · alloc/group_allocator.rs:47-49')),
('3.5',5): ('compact_groups(max_reserved)', flow('一次 compact 的完整执行', [
 ('领取大小档位的整理任务','get_allocate_tasks 收集可整理的 group；没有任务则返回。'),
 ('扫描目标 group 的存活 chunk','按 Position 反向索引前缀遍历，逐个调用 move_chunk。'),
 ('记录结果并完成任务','扫描成功则增加完成数，失败则记录错误；两种情况都会调用 finish_compact_task，避免一直冻结。')], 'core/engine.rs:117-138')),
('3.5',6): ('move_chunk(chunk_id)', flow('搬迁一个 chunk：复制 → 校验旧引用 → 发布', [
 ('持有旧 ChunkArc','读取当前版本；Arc 引用保护旧数据，避免搬迁期间位置被提前复用。'),
 ('分配并复制数据','copy_chunk 读取旧数据并写入新位置；保留长度、checksum 与版本，换 pos 并清空 etag。分配允许进入新 group 慢路径。'),
 ('在缓存条目锁下比对 Arc','缓存仍指向原来的旧对象，才继续原子提交；若已被更新或删除，则放弃本次搬迁。'),
 ('切换元数据与缓存','WriteBatch 发布新 Position，再把缓存条目换成新 ChunkArc。'),
 ('逐步释放旧引用','最后一个旧 Chunk 对应的位置引用消失后，旧槽可复用；全空 group 回池，后台超池上限后才删 group key 并打洞。')], 'core/engine.rs:226-248 · alloc/chunk.rs:65-87 · alloc/allocator.rs:79-100')),
('3.5',7): ('一个 WriteBatch', table('搬迁时，哪些索引一起切换？', ['对象','提交后的变化'], [
 ('主索引','chunk_id 指向新 ChunkMeta。'),('旧位置','删除旧 Position 反向索引，释放旧 group 的持久位图标记。'),('新位置','建立新 Position 反向索引，占用新 group 的持久位图标记。'),('用量与时间','位置变化时合并容量差值，并更新时间索引。'),('writing 日志','删除该 chunk 的未提交日志。')], 'meta/meta_store.rs:205-276')),
('3.5',8): ('compact 期间', choices('并发写入遇到搬迁：只发布仍然有效的新副本', '搬迁准备结束时，缓存里的 Arc 还是最初的旧对象吗？', [
 ('是，旧对象未被替换','原子发布新位置；已有读者仍可持有旧版本，直到引用释放。'),
 ('否，其他更新已经生效','放弃这次搬迁，不覆盖别人的新版本；目标 group 随后按剩余状态回池或解冻。')], 'core/engine.rs:226-248', 'frozen 只阻止新槽分配，不禁止已有 chunk 的读取与正常更新。')),
('3.6',0): ('阶段 ', table('数据、主索引和 writing 日志分别何时变化？', ['时间点','数据文件','普通 get 的主索引','writing 日志'], [
 ('update 之前','旧数据或无数据','旧版本或不存在','无'),('数据写完，日志尚未持久化','新数据已经写入','仍为旧版本或不存在','无'),('update 成功返回','新数据已经写入','仍为旧版本或不存在','新元数据，未提交'),('commit 的 WriteBatch 成功','新数据已经写入','发布新版本','同批删除')], 'meta/meta_store.rs:143-191,352-360 · core/engine.rs:481-518')),
('3.6',1): ('update_chunk 尝试写', choices('writing_list 如何决定能否登记这次更新？', '同一 chunk_id 的在写记录处于什么状态？', [
 ('没有记录','插入新 WritingHolder，继续写日志。'),('有记录，abort 为 false','仍有活跃更新，拒绝本次登记并报告 chunk is in writing。'),('有记录，abort 为 true','旧更新已终止或由重启恢复，允许用新 WritingHolder 替换。')], 'core/engine.rs:443-465', '这个检查发生在准备新数据之后；同 chunk 的写入串行化还依赖 C++ 的 chunk 锁。')),
('3.6',2): ('update_chunk() 创建', choices('WritingChunk 析构后的两种结果', 'WritingChunk 离开作用域时，本次 commit 成功了吗？', [
 ('commit 成功','commit_succ 为 true → Drop 移除 writing_list 条目 → 释放本次在写记录。'),
 ('没有成功，且已构造 WritingChunk','出错、正常释放未提交句柄或发生正常析构 → Drop 将 holder 标记为 abort → 后续更新可替换。'),
 ('进程死亡，没有析构','由下一次 Engine::open 扫描持久化 writing 日志，重建 abort holder。')], 'alloc/writing_chunk.rs:35-50 · core/engine.rs:31-77', '正常析构与重启恢复是互补路径；进程 abort、内存泄漏或尚未构造 WritingChunk 的错误不能一概视为已经执行 Drop。')),
}
