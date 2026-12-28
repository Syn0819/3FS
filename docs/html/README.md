# Chunk Engine 离线学习手册

直接打开 `chunk_engine.html` 即可阅读完整正文并操作实验，无网络依赖。入口在 [Markdown 文档](../chunk_engine.md)。

## 修改与构建

- 正文：编辑 `../chunk_engine.md`，构建器同步 2.3–5 章。
- 已有磁盘下钻、位编码与定位 stepper：编辑 `chunk_engine.template.html` 的 0–2.2 章与对应脚本。
- 视觉系统：`learning.css`。新增学习实验逻辑：`learning.js`。
- `build_chunk_engine.py` 组装以上内容为单个可离线阅读的 HTML；不要直接修改生成文件。
- 模块关系与操作路径图：编辑 `diagrams.html`。构建器按章节使用显式编写的持有关系、层级或步骤图，不输出 Mermaid 定义或标签堆。
- Markdown 中的伪代码和 ASCII 图：在 `diagram_content.py` 中编写对应的流程图、分支图、状态对照或表格。构建时要求每个代码块都有匹配的可视化，否则报错；HTML 中不输出代码块，Markdown 保留实现细节。
- 定位推演使用 5 个原生 HTML 面板；所有图示均保持正常字号，随容器换行，不使用缩放的 SVG 文字。

```sh
python3 -m venv /tmp/3fs-doc-build
/tmp/3fs-doc-build/bin/pip install -r docs/html/requirements.txt
/tmp/3fs-doc-build/bin/python docs/html/build_chunk_engine.py
python3 docs/review-notes/check_references.py
npm install --prefix docs/html
npm test --prefix docs/html
```

JavaScript 检查使用 jsdom，覆盖数据编码与各实验的边界状态、五步推演的显示与键盘导航、禁用脚本时的完整正文、图示结构、页内锚点及脚本错误。它不验证浏览器排版；桌面、窄屏和打印效果仍应在实际浏览器中检查。详细审阅记录见 [复核报告](../review-notes/latest-code-review.md)。

## 程序与磁盘的执行场景

`execution_scenes.py` 将 25 个机制段落绑定到分配、更新、读取、compact 和恢复的具体示例；`execution.js` 维护确定性的完整状态快照，每次前进或回退都重新绘制内存集合、位图、数据格与 RocksDB key。不是实际运行 Rust，也不读取当前机器的磁盘状态。

- 分配支持换档、满组、空池复用、fallocate 慢路径及 NoSpace；256 个 bit 实际置位，磁盘字节保持不变。
- 更新支持 COW、对齐追加、截短、新建和删除；数据格与主索引/日志独立变化。
- 读取分别画 Storage localbuf 与客户端 Iov 的接收时间点。
- Compact 逐 chunk 搬迁，分别演示读者仍持引用、并发更新胜出、空组回池和后台打洞。
- 恢复演示进程内存消失，而数据与 writing 日志留在磁盘，临时占位加载后只撤销临时状态。

`check_execution.cjs` 检查上述跨层不变量，避免出现“内存 bit 置位等于磁盘数据写入”等错误表达。
