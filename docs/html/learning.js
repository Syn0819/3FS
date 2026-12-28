'use strict';
// Pure learning simulations. No disk writes, network requests or persisted user data.
(() => {
  const byId=id=>document.getElementById(id);
  const cells=Array.from({length:256},(_,i)=>i<117 && i%5!==0);
  const grid=byId('bitmap-grid');
  let selectedSlot=null;
  function describeSlot(){if(selectedSlot!==null)byId('bitmap-selection').textContent=`槽 #${selectedSlot} · 第 ${Math.floor(selectedSlot/16)+1} 行 / 第 ${selectedSlot%16+1} 列 · ${cells[selectedSlot]?'已占用':'空闲'}`;}
  function paint(){
    const count=cells.filter(Boolean).length;
    [...grid.children].forEach((b,i)=>{b.setAttribute('aria-pressed',String(cells[i]));b.setAttribute('aria-label',`槽 ${i}，${cells[i]?'已占用':'空闲'}`);});
    byId('bitmap-status').textContent=`${count} / 256 · ${count===256?'full_groups（level() = 4）':`active level ${Math.floor(count/64)}`} · 持久位图 32B`;
    byId('bitmap-allocate').disabled=count===256;describeSlot();
  }
  cells.forEach((_,i)=>{const b=document.createElement('button');b.type='button';b.addEventListener('focus',()=>{selectedSlot=i;describeSlot();});b.addEventListener('mouseenter',()=>{selectedSlot=i;describeSlot();});b.addEventListener('click',()=>{selectedSlot=i;cells[i]=!cells[i];paint();});grid.append(b);});
  byId('bitmap-allocate').addEventListener('click',()=>{const i=cells.indexOf(false);if(i>=0){selectedSlot=i;cells[i]=true;}paint();});
  byId('bitmap-reset').addEventListener('click',()=>{cells.fill(false);paint();});paint();
  function capacity(){
    const n=Number(byId('alloc-size').value);
    byId('alloc-result').textContent=!Number.isSafeInteger(n)||n<0?'请输入非负整数字节数。':n>67108864?'InvalidArg：需要的长度超过 64MiB。':(()=>{const shift=Math.max(16,Math.ceil(Math.log2(Math.max(n,1))));return `Allocator[${shift-16}] · ${2**shift/1024} KiB · 一个 group = ${2**shift*256/1048576} MiB`;})();
  }
  byId('alloc-size').addEventListener('input',capacity);capacity();
  function decision(){
    const [old,cap,offset,len]=['old','cap','offset','length'].map(x=>Number(byId('write-'+x).value));
    let result;
    if([old,cap,offset,len].some(x=>!Number.isSafeInteger(x)||x<0)||old>cap||cap>67108864||cap<65536||!Number.isInteger(Math.log2(cap))||offset+len>67108864)result='请输入有效的非负整数：旧长度 ≤ 旧容量，容量为 64KiB–64MiB 的 2 次幂，终点 ≤ 64MiB。';
    else if(byId('write-remove').checked)result='clone 旧 Chunk → 不写数据；commit 时删除元数据。';
    else if(byId('write-sync').checked)result='COW → is_syncing 优先进入新位置写入，skip_read=true。';
    else if(len>0&&offset<old)result='COW → length > 0 且 offset < old.len，写入新位置。';
    else if(offset+len>cap)result='COW → offset + length 超过旧容量，重新选择大小档。';
    else if(byId('write-truncate').checked&&offset<old)result='safe_write 截短 → 重算保留前缀 checksum，仅更新逻辑长度。';
    else result='safe_write → 复用旧 Position；直接追加或尾块合并取决于实际缓冲区与长度对齐。';
    byId('decision-result').textContent=result;
  }
  byId('decision-lab').querySelectorAll('input').forEach(x=>x.addEventListener('input',decision));decision();
  const crash=[
    ['旧版本 A','无','无 writing 记录可扫描','B 的数据尚未发布；没有日志保护的新槽可被复用。'],
    ['旧版本 A','B，uncommitted=true','临时占位 → 加载 → abort holder','正常 get 读 A；writing 日志描述 B，不代表 B 已进入主索引。'],
    ['新版本 B','已删除','按已提交元数据加载','WriteBatch 把主索引发布与日志删除原子组合；持久性仍取决于 sync 参数和存储栈。'],
    ['旧版本 A','仍保留 B','再次扫描恢复 B 的 holder','vacate 只撤销临时位图与反向索引，不删 writing 日志，所以连续重启仍可恢复。']
  ];
  function showCrash(){const s=crash[Number(byId('crash-stage').value)];['crash-main','crash-log','crash-next','crash-note'].forEach((id,i)=>byId(id).textContent=s[i]);}
  byId('crash-stage').addEventListener('change',showCrash);showCrash();
  const progress=byId('reading-progress');function update(){const max=document.documentElement.scrollHeight-innerHeight;progress.style.width=`${max>0?scrollY/max*100:0}%`;}
  addEventListener('scroll',update,{passive:true});addEventListener('resize',update);update();
})();
