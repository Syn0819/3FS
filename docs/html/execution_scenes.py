"""Spatial, stateful program/memory/disk teaching scenes (deterministic examples)."""
from html import escape

CONFIG = {
 ('2.3',0):('alloc','cross',0), ('2.3',1):('alloc','cross',1),
 ('2.6',0):('write','create',3),
 ('3.1',0):('alloc','cross',0), ('3.1',1):('alloc','full',3),
 ('3.1',2):('alloc','slow',1), ('3.1',3):('alloc','pool',1),
 ('3.2',0):('write','cow',0), ('3.3',0):('write','cow',1),
 ('3.3',1):('write','cow',2), ('3.3',2):('write','append',1),
 ('3.4',0):('read','read',0), ('3.4',1):('read','read',2),
 ('3.5',0):('compact','compact',0), ('3.5',1):('compact','compact',0),
 ('3.5',2):('compact','compact',1), ('3.5',3):('compact','compact',1),
 ('3.5',4):('compact','held',4), ('3.5',5):('compact','compact',2),
 ('3.5',6):('compact','compact',3), ('3.5',7):('compact','compact',3),
 ('3.5',8):('compact','raced',3),
 ('3.6',0):('recover','recover',0), ('3.6',1):('recover','recover',3),
 ('3.6',2):('recover','recover',1),
}

NAMES = {'alloc':'分配器：内存集合与磁盘位置','write':'更新：数据字节与元数据指向','read':'读取：磁盘 → 本机内存 → 远端内存',
         'compact':'Compact：活数据迁移与 group 回收','recover':'恢复：进程消失，磁盘记录仍在'}


def scene(key, title, source):
    kind, mode, step = CONFIG[key]
    body = f'''<div class="execution-scene" data-execution="{kind}" data-mode="{mode}" data-initial-step="{step}">
    <div class="execution-heading"><strong>{NAMES[kind]}</strong><span>确定性教学数据 · 可逐步前进或回退</span></div>
    <div class="execution-controls"><label>示例分支 <select class="execution-mode" aria-label="选择执行分支"></select></label><div class="execution-buttons"><button class="execution-prev" type="button">← 上一步</button><output class="execution-progress"></output><button class="execution-next" type="button">下一步 →</button><button class="execution-reset" type="button">重置</button></div></div>
    <div class="execution-timeline" aria-label="执行阶段"></div>
    <div class="execution-operation" role="status" aria-live="polite"></div>
    <div class="execution-canvas"></div>
    <div class="execution-legend"><span class="dot-old"></span>已有数据 / 引用 <span class="dot-new"></span>本步新增或改变 <span class="dot-empty"></span>未占用 / 可见范围外</div>
    <p class="execution-boundary"></p>
    <noscript><p>此处是程序内存与磁盘状态的逐步模拟，需要 JavaScript。完整机制可阅读配套 Markdown 文档。</p></noscript>
    </div>'''
    return f'<figure class="reading-diagram process-diagram execution-figure"><div class="diagram-title">{title}</div>{body}<figcaption>源码依据：{source}</figcaption></figure>'
