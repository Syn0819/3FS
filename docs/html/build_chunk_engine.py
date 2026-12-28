#!/usr/bin/env python3
"""Build the offline learning page. python -m pip install -r requirements.txt"""
from pathlib import Path
import html
import re
import markdown
from diagram_content import BLOCKS
from execution_scenes import scene

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
md = (HERE.parent / 'chunk_engine.md').read_text()
page = (HERE / 'chunk_engine.template.html').read_text()

def section(key):
    pat = r'^### ' + re.escape(key) + r' .*?(?=^### |^## |\Z)'
    return re.search(pat, md, re.M | re.S).group()

def render(text, key=None):
    # No code blocks in the reading page: every block has an authored visual.
    block_index = 0
    def diagram(m):
        nonlocal block_index
        kind, raw = m.group(1).strip(), m.group(2)
        index = block_index
        block_index += 1
        if kind == 'mermaid':
            snippets = (HERE/'diagrams.html').read_text()
            match = re.search(r'<!-- diagram:' + re.escape(str(key)) + r' -->(.*?)<!-- /diagram -->', snippets, re.S)
            if not match:
                raise ValueError(f'Missing authored diagram for section {key}')
            return match.group(1) + '\n'
        entry = BLOCKS.get((key, index))
        if not entry or entry[0] not in raw:
            raise ValueError(f'Missing or stale visual for section {key}, block {index}: {raw[:70]}')
        content=entry[1]
        title=re.search(r'<div class="diagram-title">(.*?)</div>',content,re.S).group(1)
        source=re.search(r'<figcaption>源码依据：(.*?)</figcaption>',content,re.S).group(1)
        return scene((key,index),title,source) + '\n'
    text = re.sub(r'```([^\n]*)\n(.*?)```', diagram, text, flags=re.S)
    out = markdown.markdown(text, extensions=['tables', 'fenced_code', 'sane_lists'])
    out = re.sub(r'<table>(.*?)</table>', lambda m: '<div class="table-scroll"><table class="tbl">'+m[1]+'</table></div>', out, flags=re.S)
    # Resolve short source references to real repository files, preserving readable labels.
    def source(m):
        value = html.unescape(m.group(1))
        ref = re.fullmatch(r'([\w/]+\.(?:rs|cc|h))(?::([\d/:–-]+))?', value)
        if not ref:
            return m.group(0)
        path = ref.group(1)
        exact = ROOT / path
        matches = [exact] if exact.is_file() else list((ROOT/'src/storage/chunk_engine/src').rglob(path))
        if not matches:
            matches = list((ROOT/'src').rglob(Path(path).name))
        if len(matches) != 1:
            return m.group(0)
        rel = '../../'+str(matches[0].relative_to(ROOT))
        return '<a class="source-link" href="'+rel+'"><code>'+m.group(1)+'</code></a>'
    return re.sub(r'<code>([^<>]+)</code>', source, out)

widgets = {
'2.3': '''<div class="lab" id="bitmap-lab"><div class="lab-head"><span class="eyebrow">实验 03 / 位图</span><strong>从第一个空 bit 开始分配</strong></div><p>点击槽位切换占用；分配按钮复现 trailing_zeros 查找。此处为示意数据。</p><p class="bitmap-legend"><span class="key"></span>空闲<span class="key used"></span>已占用 · 每行 16 槽</p><div id="bitmap-grid" class="bitmap-grid" aria-label="256 个槽位"></div><output id="bitmap-selection" class="bitmap-selection" aria-live="polite">聚焦或点击槽位，查看编号与占用状态。</output><div class="lab-controls"><button id="bitmap-allocate">分配第一个空槽</button><button id="bitmap-reset">重置</button><output id="bitmap-status" aria-live="polite"></output></div></div>''',
'3.1': '''<div class="lab"><div class="lab-head"><span class="eyebrow">实验 04 / 大小分档</span><strong>长度终点 → 分配器容量</strong></div><label for="alloc-size">需要容纳的逻辑长度（字节，offset + length）</label><input id="alloc-size" type="number" min="0" max="67108864" step="1" value="307200"><output id="alloc-result" class="result" aria-live="polite"></output><p class="lab-foot">只计算容量，不模拟真实磁盘占用；超过 64MiB 时 select_by_size 返回 InvalidArg。</p></div>''',
'3.3': '''<div class="lab" id="decision-lab"><div class="lab-head"><span class="eyebrow">实验 05 / 路径选择</span><strong>这次更新会走哪条分支？</strong></div><div class="field-grid"><label>旧长度（字节）<input id="write-old" type="number" min="0" value="65536"></label><label>旧容量（字节）<input id="write-cap" type="number" min="65536" value="131072"></label><label>offset（字节）<input id="write-offset" type="number" min="0" value="65536"></label><label>length（字节）<input id="write-length" type="number" min="0" value="4096"></label></div><div class="lab-controls"><label><input id="write-sync" type="checkbox"> is_syncing</label><label><input id="write-remove" type="checkbox"> is_remove</label><label><input id="write-truncate" type="checkbox"> is_truncate</label></div><output id="decision-result" class="result" aria-live="polite"></output><p class="lab-foot">假设旧 chunk 存在，版本和 checksum 已通过验证。按 engine.rs match 顺序判定。</p></div>''',
'3.6': '''<div class="lab"><div class="lab-head"><span class="eyebrow">实验 06 / 持久化边界</span><strong>在不同时间点停止进程</strong></div><label for="crash-stage">崩溃时间点</label><select id="crash-stage"><option value="0">写数据后，writing 日志前</option><option value="1" selected>writing 日志持久化后，commit 前</option><option value="2">commit 的 WriteBatch 成功后</option><option value="3">open 恢复后，尚未再写</option></select><div class="state-grid"><div><small>普通 get 的主索引</small><output id="crash-main"></output></div><div><small>writing 日志</small><output id="crash-log"></output></div><div><small>再次启动</small><output id="crash-next"></output></div></div><p id="crash-note" class="note" aria-live="polite"></p><p class="lab-foot">以“旧版本 A、COW 新版本 B”为例；模拟索引状态，不模拟硬件掉电与 sync=false 的 WAL 持久性。</p></div>'''
}
for key in ['2.3','2.4','2.5','2.6','3.0','3.1','3.2','3.3','3.4','3.5','3.6']:
    ident='sec-'+key.replace('.','-')
    body=render(section(key), key)
    # Put the interactive exercise immediately after the heading.
    body=re.sub(r'(</h3>)',r'\1'+widgets.get(key,''),body,count=1)
    page=re.sub(r'<section class="subsec" id="'+ident+r'">.*?</section>',lambda _: '<section class="subsec" id="'+ident+'">'+body+'</section>',page,flags=re.S)
for key in ['4','5']:
    part=re.search(r'^## '+key+r'\. .*?(?=^## |\Z)',md,re.M|re.S).group()
    body=render(part)
    # Preserve public deep links used by the Markdown entry.
    body=body.replace('<h3>5.1','<h3 id="sec-5-1">5.1').replace('<h3>5.2','<h3 id="sec-5-2">5.2')
    start=page.index('<section id="sec-'+key+'">')
    end=page.index('<!-- ============================================================ -->',start) if key=='4' else page.index('<footer',start)
    page=page[:start]+'<section id="sec-'+key+'">'+body+'</section>\n\n'+page[end:]
page=page.replace('以下小节的分步推演（stepper）将随后续版本陆续上线，当前为概要与文字版链接。','先看全景，再跟随分配、两阶段写、读和空间整理，最后验证崩溃边界。')
page=page.replace('行号依据 <code>src/storage/chunk_engine/</code> @ commit <code>645732d</code>','源码基准 <code>origin/main · 22fca04</code> · 复核 2026-10-24')
page=page.replace('3FS 自研源码解析 · 交互版试点 chunk_engine · 行号口径 src/storage/chunk_engine/ @ 645732d','3FS 源码学习手册 · 22fca04 · 自包含离线页面 · 内容由 Markdown 构建')
page=page.replace('<h1>Chunk Engine（Rust）交互式源码解析</h1>','''<div class="hero"><div class="eyebrow">3FS ENGINEERING NOTES / 01</div><h1>让一个 Chunk<br>在磁盘上安家。</h1><p class="hero-lead">从 64 位地址到两阶段提交，拆开 3FS 本地存储引擎的每一层。</p><div class="hero-facts"><span><strong>11</strong> 容量档位</span><span><strong>256</strong> 槽位 / group</span><span><strong>2</strong> 阶段更新</span></div><a class="start-link" href="#sec-2-1">从磁盘布局开始 ↘</a></div>''')
page=page.replace('<body>','<body><a class="skip-link" href="#main">跳到正文</a><div id="reading-progress" aria-hidden="true"></div>')
# Theme follows component defaults so tokens override the initial palette.
page=page.replace('</style>', '\n'+(HERE/'learning.css').read_text()+'\n</style>')
page=page.replace('</body>','<script>\n'+(HERE/'learning.js').read_text()+'\n'+(HERE/'execution.js').read_text()+'\n</script>\n</body>')
page = re.sub(r'(?<!<div class="table-scroll">)(<table\b.*?</table>)', lambda m: '<div class="table-scroll">'+m[1]+'</div>', page, flags=re.S)
if re.search(r'<pre\b|class="diagram-source"', page):
    raise ValueError('Code or Mermaid source blocks must not appear in the HTML reading page')
(HERE/'chunk_engine.html').write_text(page)
print('Built',HERE/'chunk_engine.html')
