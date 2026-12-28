'use strict';
// A pedagogical model, not storage code. Each step redraws a complete state, so reversing is deterministic.
(()=>{
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const modes={alloc:[['cross','191 → 192：level 2 换到 level 3'],['full','255 → 256：移入 full_groups'],['pool','复用已预分配空 group'],['slow','空池：fallocate 新 group'],['denied','空池且禁止分配：NoSpace']],write:[['cow','覆盖写：COW 到新槽'],['append','对齐追加：复用旧槽'],['truncate','截短：只改逻辑长度'],['create','新建 chunk：首次发布'],['remove','删除：移除主索引']],read:[['read','常规 AIO + RDMA 读取']],compact:[['compact','搬迁成功 → 空池 → 打洞'],['held','旧读者尚未释放引用'],['raced','被并发更新抢先替换']],recover:[['recover','COW 日志持久化后崩溃'],['new','新建但尚未 commit'] ]};
const labels={alloc:['请求','选 group','取得 group','找空 bit','置位','换档','返回位置'],write:['旧版本','预留位置','数据 IO','写日志','commit','释放旧引用'],read:['取得引用','提交 AIO','读盘完成','RDMA Write','应用收到'],compact:['稀疏组','冻结','复制','切换索引','释放引用','空组回池','后台打洞'],recover:['崩溃前','进程死亡','临时占位','加载引用','撤销占位','再次重启']};
const pill=(text,kind='')=>`<span class="object-token ${kind}">${esc(text)}</span>`;
const field=(label,value,changed=false)=>`<div class="state-field${changed?' state-changed':''}"><span>${esc(label)}</span><strong>${esc(value)}</strong></div>`;
const zone=(label,body,extra='')=>`<section class="state-zone ${extra}"><h5>${label}</h5>${body}</section>`;
const arrow=(label,active=false)=>`<div class="state-transfer${active?' transfer-active':''}"><span aria-hidden="true">↓</span><strong>${esc(label)}</strong></div>`;
const kv=(rows)=>`<div class="kv-store">${rows.map(([key,value,changed])=>`<div class="kv-row${changed?' state-changed':''}"><span>${esc(key)}</span><b aria-hidden="true">→</b><strong>${esc(value)}</strong></div>`).join('')}</div>`;
function bitgrid(count,selected=-1,changed=false,words=false){
 let cells=Array.from({length:256},(_,i)=>`<span class="bit-cell ${i<count?'bit-used':''} ${i===selected?'bit-selected':''} ${changed&&i===selected?'bit-new':''}" title="槽 ${i}：${i<count?'1 已占用':'0 空闲'}" aria-label="槽 ${i}：${i<count?'1 已占用':'0 空闲'}"></span>`);
 if(words)return '<div class="word-groups">'+Array.from({length:4},(_,w)=>`<div class="word-group"><span>u64[${w}] · bit ${w*64}–${w*64+63}</span><div class="word-bits">${cells.slice(w*64,w*64+64).join('')}</div></div>`).join('')+'</div>';
 return `<div class="physical-slots" role="img" aria-label="256 槽中 ${count} 个已有数据">${cells.join('')}</div>`;
}
function bytes(values,len=values.length,highlight=[]){return '<div class="byte-strip">'+values.map((v,i)=>`<div class="byte-cell${i>=len?' byte-outside':''}${highlight.includes(i)?' byte-new':''}"><small>${i*4}K</small><strong>${esc(v||'∅')}</strong></div>`).join('')+'</div>';}
function slots(values,highlight=[]){return '<div class="byte-strip chunk-slots">'+values.map((v,i)=>`<div class="byte-cell${v==='∅'?' byte-outside':''}${highlight.includes(i)?' byte-new':''}"><small>槽 ${i}</small><strong>${esc(v)}</strong></div>`).join('')+'</div>';}
const sub=(label,body)=>`<div class="state-subsystem"><h6>${label}</h6>${body}</div>`;
function alloc(mode,s){
 const slow=mode==='slow'||mode==='denied', pool=mode==='pool', target=slow?8:pool?20:7;
 const base=slow||pool?0:mode==='full'?255:191;const slot=base;
 const denied=mode==='denied'&&s>=2, acquired=s>=2&&!denied, set=s>=4&&!denied;
 const n=base+(set?1:0), reclass=s>=5&&!denied, result=s>=6&&!denied;
 const levelBefore=Math.floor(base/64),levelAfter=n===256?'full':Math.floor(n/64);
 const levels=Array.from({length:4},(_,i)=>i).reverse().map(l=>{
  let chips=[];
  if(!slow&&!pool&&l===(reclass?levelAfter:levelBefore))chips.push(pill(`g${target} · ${n}/256`,'token-selected'));
  if(acquired&&(slow||pool)&&l===0)chips.push(pill(`g${target} · ${n}/256`,'token-selected'));
  if(!slow&&!pool&&l===2)chips.push(pill('g42 · 150/256'));
  return `<div class="level-bucket ${s>=1&&!slow&&!pool&&l===levelBefore?'bucket-scanned':''}"><strong>level ${l}</strong><div>${chips.join('')||'<span class="empty-set">∅</span>'}</div></div>`;
 }).join('');
 const full=pill('g9 · 256/256')+(reclass&&levelAfter==='full'?pill(`g${target} · 256/256`,'token-selected'):'');
 const collection=`<div class="level-collections">${levels}</div><div class="set-row"><strong>full_groups</strong>${full}</div><div class="set-row"><strong>allocated_groups</strong>${pool&&!acquired?pill('g20 · 空组'):'<span class="empty-set">∅</span>'}</div>`;
 const pos=(65536n<<32n)|(3n<<32n)|(BigInt(target)<<8n)|BigInt(slot);
 const offset=65536*(target*256+slot);
 const mem=zone('进程内存 · Allocator[0] · 64KiB',field('Mutex',s===0?'尚未取得':s<6?'持有中':'本次调用返回',s===1)+collection+
 arrow(`选中 g${target} → 查看它的 GroupState`,s>=2)+sub(`GroupState(g${target}) · 每个格子是一个 bit`,bitgrid(n,s>=3&&!denied?slot:-1,set,true)+field('count',String(n),set)+field('首个空槽',s>=3&&!denied?String(slot):'尚未查找',s===3))+
 sub('position_rc · 位置引用表',kv([[`g${target}/slot${slot}`,result?'1':'无条目',result]]))+field('返回的 Position',result?'0x'+pos.toString(16).toUpperCase().padStart(16,'0'):denied?'NoSpace':'尚未返回',result));
 const reserved=slow?s>=2&&!denied:true;
 const disk=zone('本地磁盘 · 64KiB/03',`<div class="file-ruler"><span>…</span><span>group ${target-1}</span><strong class="${reserved?'region-reserved':'region-hole'}">group ${target}<small>${reserved?'已预留 16MiB':'尚无物理预留'}</small></strong><span>group ${target+1}</span><span>…</span></div>`+
 sub(`group ${target} 内的数据字节`,bitgrid(base,s>=3&&!denied?slot:-1)+field('本次分配写入的数据字节','0 B')+field('槽位起点',`${offset.toLocaleString('en-US')} B`))+
 sub('RocksDB · 持久位图',field(`g${target} 持久位图占用`,slow?'尚无本组已提交位置':base+' / 256')+field('主索引 / writing 日志','本分配步骤不修改')));
 const operations=[['size=64KiB，进入第 0 档分配器','此时尚未查找 group。'],['检查 active_levels，优先选择最满的可用 group',slow||pool?'所有 active 档为空，转向空 group 池。':`level 3 ${base===255?'命中 g7':'为空，level 2 命中 g7'}。`],['取得 group',denied?'禁止新分配且空池为空，返回 NoSpace。':slow?'fallocate 为 group 8 预留 16MiB；没有 pwrite。':pool?'从 allocated_groups 取出 g20；文件已经预留，不需 IO。':'复用现有 active group；磁盘没有 IO。'],['沿 u64[0] → u64[3] 找第一个 0',`本例选中槽 ${slot}，尚未置位。`],['将所选 bit 从 0 置为 1',`count：${base} → ${base+1}；这只是内存预留，不是写数据。`],['更新集合归属',base===255?'g7 从 active 移除，进入 full_groups。':base===191?'g7 从 level 2 移到 level 3。':'g'+target+' 归入 level 0。'],['构造 Position 并登记位置引用','position_rc 新增一条计数 1；返回 Chunk。']];
 return {html:`<div class="machine-columns">${mem}${disk}</div>`,operation:denied?['NoSpace · 没有可用空间','内存位图、磁盘预留、RocksDB 都没有变化。']:operations[s],boundary:'左边是内存位图，右边是磁盘数据。格子占用不是数据写入：只有新 group 慢路径会 fallocate；数据 pwrite 与持久元数据提交发生在后续。逐步拆开的中间状态位于同一 Mutex 临界区内。',metrics:{count:n,slot,level:reclass?String(levelAfter):String(levelBefore),rc:result?1:0,diskBytes:0,fallocate:slow&&reserved}};
}
function write(mode,s){
 const cow=mode==='cow', create=mode==='create', remove=mode==='remove', trunc=mode==='truncate', app=mode==='append';
 const A=create?Array(8).fill('∅'):['A','B','C','D','∅','∅','∅','∅'];let B=['∅','∅','∅','∅','∅','∅','∅','∅'];
 const io=s>=2,log=s>=3&&s<4,commit=s>=4,release=s>=5;
 if(cow&&io)B=['A','X','Y','D','∅','∅','∅','∅'];
 if(create&&io)B=['N','E','W','!','∅','∅','∅','∅'];
 if(app&&io){A[4]='E';A[5]='F';}
 const target=cow||create?'B':'A';const oldLen=create?0:4,newLen=trunc?2:app?6:4;
 const req={cow:'K：覆盖 [4KiB,12KiB)',append:'K：追加 [16KiB,24KiB)',truncate:'K：截短到 8KiB',create:'新建 K：写入 16KiB',remove:'删除 K'}[mode];
 let index=commit?(remove?'不存在':`${target} · ${newLen*4}KiB`):create?'不存在':'A · 16KiB';
 const memory=zone('进程内存 · Chunk / buffer / 引用',field('本次请求',req)+
 `<div class="object-links"><div class="memory-object"><strong>meta_cache[K]</strong><span>${esc(index)}</span></div><div class="reference-arrow">${commit?'新引用 →':'旧引用 →'}</div><div class="memory-object"><strong>Position ${create&&!commit?'—':commit?target:'A'}</strong><span>${commit&&remove?'主索引已删除':`${commit?newLen*4:oldLen*4}KiB 可见长度`}</span></div></div>`+
 sub(s>=3?'WritingChunk · 新版本对象':'Chunk · 准备中的对象',s>=1?kv([['pos',target,s===1],['len',`${(s<2?(cow||create?0:4):newLen)*4}KiB`,s>=2],['uncommitted',s>=2&&!commit?'true':'false',s===2||commit],['chunk_ver',s>=2?(create?'1':'8'):(create?'0':'7'),s>=2]]):'<div class="empty-object">尚未创建</div>')+
 sub('合并/读盘用的本地 buffer',cow&&io?bytes(B.slice(0,4),4,[1,2]):trunc&&io?bytes(['A','B'],2):'<div class="empty-object">本例没有需要展示的合并 buffer</div>')+
 field('旧读者引用',release?'已释放':create?'无旧对象':'仍持有 A',release));
 const data=zone('本地磁盘 · 同一 cluster 文件的两个槽',
 `<div class="disk-slot ${release&&cow?'slot-reusable':''}"><h6>槽 A · 原位置 ${release&&cow?'（可复用）':''}</h6>${bytes(A,commit&&remove?0:commit&&trunc?2:commit&&app?6:create?0:4,app&&io?[4,5]:[])}</div>`+
 `<div class="disk-slot ${s>=1&&(cow||create)?'slot-reserved':''}"><h6>槽 B · ${s>=1&&(cow||create)?'新预留位置':'空闲'}</h6>${bytes(B,io&&(cow||create)?4:0,cow&&io?[1,2]:create&&io?[0,1,2,3]:[])}</div>`+
 field('数据 IO',s===2?(remove?'无数据 IO':trunc?'pread A 的保留前缀；无 pwrite':cow?'pread A → 合并 → pwrite B':app?'pwrite A[16KiB…24KiB)':'pwrite B'):'本阶段不新增数据 IO',s===2));
 const db=zone('持久化元数据 · RocksDB',kv([['主索引 K',index,commit],['writing[K]',log?`${target} · uncommitted`:'不存在',s===3||s===4],['反向索引',commit?(remove?'无':`${target} → K`):create?'无':'A → K',commit],['持久位图',commit?(remove?'A 已释放':`${target} 已占用`):create?'A/B 都未占用':'A 占用；B 未占用',commit]])+`<div class="commit-switch ${commit?'switch-published':''}"><span>${commit?'●':'○'}</span><strong>${commit?'WriteBatch 已切换主索引并清日志':'主索引尚未切换'}</strong></div>`);
 const operations=[['更新前：K 指向旧位置 A','每个数据格代表 4KiB；字母是内容标识。'],['为新版本准备位置',cow||create?'分配新槽 B；磁盘尚未写入新字节。':'复用位置 A，准备新的元数据对象。'],['执行数据 IO',cow?'把 A 的旧字节读入本地 buffer，覆盖中间两格，再写入 B；A 不变。':app?'E/F 写到旧逻辑末尾之后；A/B/C/D 保持不变。':trunc?'读取 A/B 计算前缀校验和；C/D 的磁盘字节不擦除。':remove?'删除不写数据，等待 commit 移除索引。':'首次将 N/E/W/! 写入 B。'],['持久化 writing 日志','磁盘已有新数据（若该分支有写）；普通 get 仍由旧主索引决定。'],['commit · 原子切换 RocksDB',remove?'清除主索引、反向索引、位图与日志。':'发布新 pos/len，更新索引与位图，删除 writing 日志。'],['旧对象引用释放','仅在相应位置引用归零时，旧槽才可复用；磁盘字节不会因释放引用立刻消失。']];
 return {html:`<div class="machine-columns">${memory}${data}</div>${arrow('数据写入和日志持久化完成后，才提交元数据',s===4)}${db}`,operation:operations[s],boundary:'每格为 4KiB，只展示 64KiB 槽的前 32KiB。字母为示意字节内容，框线为物理槽边界。截短只缩小可见长度；删除和释放只回收引用/元数据，不会立即擦除字节。示例不模拟硬件掉电原子性。',metrics:{main:index,log:log?target:null,A:A.slice(0,6).join(''),B:B.slice(0,4).join(''),committed:commit}};
}
function read(mode,s){
 const local=s>=2,remote=s>=3,done=s>=4;
 const html=zone('Storage 主机 · 先读盘，再由网卡跨主机传输',
 `<div class="read-devices"><div class="read-device"><h6>本地磁盘 · slot A</h6>${bytes(['A','B','C','D'])}</div>${arrow('本机 AIO / 磁盘 DMA',s===2)}<div class="read-device"><h6>Storage localbuf · 已注册内存</h6>${bytes(local?['A','B','C','D']:['∅','∅','∅','∅'])}</div>${arrow('网卡 RDMA Write',s===3)}</div>`)+
 zone('客户端主机 · 应用与 FUSE 共享的 Iov',`<div class="remote-memory">${bytes(remote?['A','B','C','D']:['∅','∅','∅','∅'])}</div>`+field('CQE',done?'完成，应用可以收割':'尚未完成',done))+
 zone('控制对象 · 引用保持到读完成',kv([['ChunkArc',s===0?'从 get 取得':done?'本次读取释放':'保持引用'],['fd / offset',s>=1?'本机 cluster fd + Position 偏移':'尚未提交 IO'],['RocksDB / 数据文件','本路径不修改',false]]));
 return {html,operation:[['取得 ChunkArc','缓存命中或从 RocksDB 装载，引用保护 slot A。'],['提交本机 AIO','fd/offset 和 Storage 的 localbuf 交给 libaio 或 io_uring。'],['读盘完成','数据只到 Storage 本机内存，客户端仍未收到。'],['RDMA Write 完成','网卡把 localbuf 的字节传到远端 Iov。'],['RPC / 完成状态推进','客户端推进 CQE，应用收割。']][s],boundary:'两个主机是两个地址空间。本机 pread/AIO 的目标是 localbuf，不是远端 Iov；RDMA Write 是独立的一次跨主机传输。',metrics:{local,remote,done}};
}
function compact(mode,s){
 const copied=s>=2, success=s>=3&&mode!=='raced',released=s>=4&&mode!=='held'&&mode!=='raced',pool=s>=4&&released,hole=s>=6&&pool,frozen=s>=1&&s<5&&!released;
 const group7=['a','∅','b','∅','∅','c','∅','∅'];const others=s>=4&&mode!=='raced';const group3=copied?['a',others?'b':'∅',others?'c':'∅','x','∅','∅','∅','∅']:['∅','∅','∅','x','∅','∅','∅','∅'];
 const memory=zone('进程内存 · group 状态与引用',`<div class="set-row"><strong>active_groups</strong>${pill('g3 · 可接收迁入')}${!frozen&&!pool&&!hole?pill('g7 · 稀疏组'):''}</div><div class="set-row"><strong>frozen_groups</strong>${frozen?pill('g7 · 禁止分配新槽','token-selected'):'∅'}</div><div class="set-row"><strong>allocated_groups</strong>${pool&&!hole?pill('g7 · 全空待复用','token-selected'):'∅'}</div>`+field('旧 group 7 的位置引用',released?'0':mode==='held'&&s>=4?'读者仍持有旧位置':'3 个存活位置',released)+field('缓存 K 的当前对象',mode==='raced'&&s>=3?'并发写入的新对象 C':success?'迁入 group 3 的新对象 B':'group 7 的旧对象 A',s===3));
 const disk=zone('本地磁盘 · 同一大小档位',`<div class="group-slab ${hole?'region-hole':''}"><h6>group 7 · ${hole?'PUNCH_HOLE 后为空洞':'预留空间仍在'}</h6>${slots(hole?Array(8).fill('∅'):group7)}<span>${hole?'物理块已归还文件系统':released?'数据字节还在，但已无存活引用':'零散位置仍保存数据'}</span></div>`+arrow('先迁移 a：pread → 本机 buffer → pwrite',s===2)+`<div class="group-slab"><h6>group 3 · 接收存活数据</h6>${slots(group3,others?[0,1,2]:copied?[0]:[])}</div>`);
 const db=zone('RocksDB · 位置切换',kv([['a / b / c 主索引',success?(others?'a/b/c → group 3':'a → group 3；b/c → group 7'):mode==='raced'&&s>=3?'被并发版本替换；本次放弃':'指向 group 7',success],['持久位置位图',success?'旧槽释放，新槽占用':'尚未切换',success],['group 7 key',hole?'后台删除':'仍存在',hole]])+field('PUNCH_HOLE',hole?'已调用':'尚未调用',hole));
 const ops=[['稀疏 group 7：8 个示意位置中只有 a/b/c 存活','方格表示 chunk 槽位，未占用格仍属于已预留空间。'],['冻结 group 7','将它从 active 移入 frozen；读者引用仍然有效。'],['先复制 chunk a 到 group 3','旧字节留在 group 7，新副本落到 group 3；a 的主索引还没切换，b/c 尚未搬迁。'],['检查 Arc 并原子切换',mode==='raced'?'缓存已被并发写替换，Arc::ptr_eq 失败，本次不发布副本。':'a 仍是旧对象，单个 WriteBatch 发布 a 的新 Position；本次调用仍持有旧 Arc。'],['释放引用，并对 b/c 重复迁移',mode==='held'?'b/c 也各自搬迁提交；a 的旧读者引用未释放，group 7 仍不能全空。':mode==='raced'?'a 被并发版本抢先替换，本次副本未发布；此分支不继续演示 b/c。':'a 的调用结束释放旧 Arc；b/c 分别重复复制、单独提交和释放，group 7 全空后回池。'],['完成 compact',pool?'空 group 7 回到 allocated_groups；物理块仍未释放。':'还有存活位置，finish 将 group 7 解冻回 active。'],['后台池上限检查',hole?'假设空组池超过 max_remain：先删除 group key，再 PUNCH_HOLE。':'该分支没有全空 group，不能对 group 7 打洞。']];
 return {html:`<div class="machine-columns">${memory}${disk}</div>${db}`,operation:ops[s],boundary:'仅展示 8 个代表性槽位，实际每组 256 槽。每个 chunk 分别复制、各自提交 WriteBatch；图中先跟踪 a，再对 b/c 重复。迁移、引用归零、回池和打洞是不同事件；后台超池上限是本例最后一步的额外前提。',metrics:{frozen,pool,hole,success,held:mode==='held'&&s>=4}};
}
function recover(mode,s){
 const dead=s===1||s===5,occupied=s===2||s===3,holder=s===3||s===4;
 const old=mode==='new'?'不存在':'A（旧版本）';
 const memory=zone('进程内存 · 重启会清空这一侧',dead?`<div class="dead-process"><strong>进程不存在</strong><span>缓存、分配器和 writing_list 全部丢失</span></div>`:
 sub('writing_list',kv([['K',holder?'B · abort=true':s===0?'B · abort=false':'尚未重建',holder]]))+sub('位置 B 的内存引用',field('引用',holder?'由恢复 holder 保持':'尚未从磁盘状态加载',holder))+sub('分配器视图',field('B 槽',occupied?'加载时按临时占位保留':holder?'内存引用继续保护':'等待恢复',occupied)));
 const disk=zone('磁盘数据文件 · 不随进程死亡而消失',`<div class="disk-slot"><h6>旧位置 A</h6>${bytes(mode==='new'?['∅','∅','∅','∅']:['A','B','C','D'])}</div><div class="disk-slot slot-reserved"><h6>未提交位置 B</h6>${bytes(['A','X','Y','D'],4,[1,2])}</div>`);
 const db=zone('RocksDB · 重启前后持久状态',kv([['主索引 K',old,false],['writing[K]','B · uncommitted=true · 仍保留',false],['B 的持久位图',occupied?'临时置 1':'未占用',occupied],['B → K 反向索引',occupied?'临时存在':'不存在',occupied]])+`<div class="restart-cycle"><span>日志 B</span><b>→</b><span>临时占位</span><b>→</b><span>加载 holder</span><b>→</b><span>撤销占位</span><b>↺</b></div>`);
 const ops=[['日志已经持久化，但尚未 commit','数据 B 与 writing 日志存在；普通 get 仍查旧主索引。'],['进程崩溃','左侧内存全部消失；右侧数据文件和日志仍在。'],['open：临时占用 B 的持久位置','先补 B 反向索引和持久位图，防止 Allocator 加载时漏掉它。'],['加载 Allocator，并建立 abort holder','内存恢复 B 的引用；允许后续同 chunk 更新替换。'],['vacate：撤销临时占位','只回撤 B 的临时持久位图与反向索引；writing 日志不删除，内存 holder 继续保护 B。'],['恢复后再次崩溃','内存再次清空；writing 日志仍存在，下次 open 可以重复恢复。']];
 return {html:`<div class="machine-columns">${memory}${disk}</div>${db}`,operation:ops[s],boundary:'本例在 writing 日志成功持久化后崩溃。恢复不会把 B 自动发布为已提交版本；普通 get 的主索引始终保持旧版本或不存在。',metrics:{dead,occupied,holder,main:old,log:true}};
}
const engines={alloc,write,read,compact,recover};
for(const root of document.querySelectorAll('[data-execution]')){
 const kind=root.dataset.execution;let mode=root.dataset.mode;let step=Number(root.dataset.initialStep);const select=root.querySelector('.execution-mode');
 for(const [value,label] of modes[kind]){const o=document.createElement('option');o.value=value;o.textContent=label;select.appendChild(o);}select.value=mode;
 const nav=root.querySelector('.execution-timeline');
 const buttons=labels[kind].map((label,i)=>{const b=document.createElement('button');b.type='button';b.textContent=`${i}. ${label}`;b.addEventListener('click',()=>{step=i;render();});nav.appendChild(b);return b;});
 function render(){
  const data=engines[kind](mode,step);root.querySelector('.execution-canvas').innerHTML=data.html;
  root.querySelector('.execution-operation').innerHTML=`<strong>${esc(data.operation[0])}</strong><span>${esc(data.operation[1])}</span>`;
  root.querySelector('.execution-boundary').textContent=data.boundary;
  root.querySelector('.execution-progress').textContent=`${step+1} / ${labels[kind].length}`;
  root.querySelector('.execution-prev').disabled=step===0;root.querySelector('.execution-next').disabled=step===labels[kind].length-1;
  buttons.forEach((b,i)=>{if(i===step)b.setAttribute('aria-current','step');else b.removeAttribute('aria-current');});
  root.dataset.step=String(step);root.dataset.model=JSON.stringify(data.metrics);root.dataset.mode=mode;
 }
 select.addEventListener('change',()=>{mode=select.value;step=0;render();});
 root.querySelector('.execution-prev').addEventListener('click',()=>{step=Math.max(0,step-1);render();});
 root.querySelector('.execution-next').addEventListener('click',()=>{step=Math.min(labels[kind].length-1,step+1);render();});
 root.querySelector('.execution-reset').addEventListener('click',()=>{step=0;render();});render();
}
})();
