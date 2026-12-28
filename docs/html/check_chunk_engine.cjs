const {JSDOM,VirtualConsole}=require('jsdom');
const fs=require('fs'),assert=require('node:assert/strict');
const file=require('node:path').join(__dirname,'chunk_engine.html');
const errors=[];const vc=new VirtualConsole();vc.on('jsdomError',e=>errors.push(e.message));
const dom=new JSDOM(fs.readFileSync(file,'utf8'),{runScripts:'dangerously',pretendToBeVisual:true,virtualConsole:vc,beforeParse(w){w.matchMedia=()=>({matches:true});}});
const d=dom.window.document; const id=x=>d.getElementById(x);
function input(x,v){id(x).value=v;id(x).dispatchEvent(new dom.window.Event('input',{bubbles:true}));}
function check(x,v){id(x).checked=v;id(x).dispatchEvent(new dom.window.Event('input',{bubbles:true}));}
assert.equal(d.querySelectorAll('#bitmap-grid button').length,256);
id('bitmap-reset').click();assert.match(id('bitmap-status').textContent,/0 \/ 256/);
for(let i=0;i<256;i++)id('bitmap-allocate').click();assert.match(id('bitmap-status').textContent,/full_groups/);assert(id('bitmap-allocate').disabled);
for(const [n,result] of [[0,'Allocator[0]'],[65536,'Allocator[0]'],[65537,'Allocator[1]'],[307200,'Allocator[3]'],[67108864,'Allocator[10]'],[67108865,'InvalidArg']]){input('alloc-size',n);assert(id('alloc-result').textContent.includes(result));}
input('write-offset',0);assert.match(id('decision-result').textContent,/COW/);
input('write-length',0);check('write-truncate',true);assert.match(id('decision-result').textContent,/截短/);
check('write-sync',true);assert.match(id('decision-result').textContent,/COW/);
check('write-remove',true);assert.match(id('decision-result').textContent,/clone/);
input('write-cap',100000);assert.match(id('decision-result').textContent,/请输入/);
for(let i=0;i<4;i++){id('crash-stage').value=String(i);id('crash-stage').dispatchEvent(new dom.window.Event('change'));assert(id('crash-next').textContent.length>0);}
assert.match(id('crash-log').textContent,/仍保留/);
const unit=d.querySelector('[data-ex="test"]');assert(unit);unit.click();assert.match(id('bits-hex').textContent.replace(/\s/g,''),/000100170000E9DF/);
input('in-u64','0');assert.equal(id('in-u64').getAttribute('aria-invalid'),'true');
input('in-u64','0xFFFFFFFFFFFFFFFF');assert.equal(id('in-u64').getAttribute('aria-invalid'),'true');
input('in-group','1.5');assert.equal(id('in-group').getAttribute('aria-invalid'),'true');
input('in-group','16777216');assert.equal(id('in-group').getAttribute('aria-invalid'),'true');
unit.click();
for(let k=0;k<11;k++){
  const size=2**(16+k);const cluster=255,group=16777215,index=255;
  id('in-size').value=String(size);id('in-size').dispatchEvent(new dom.window.Event('change'));
  input('in-cluster',cluster);input('in-group',group);input('in-index',index);
  const expected=((BigInt(size)<<32n)|(BigInt(cluster)<<32n)|(BigInt(group)<<8n)|BigInt(index)).toString(16).toUpperCase().padStart(16,'0');
  assert(id('bits-hex').textContent.replace(/\s/g,'').includes(expected));
}
// Readability regression: each step has a distinct HTML scene; text is never SVG stroked.
const stepper=d.querySelector('[data-stepper]');
const scenes=[...stepper.querySelectorAll('[data-scene-step]')];
const navigation=[...stepper.querySelectorAll('.scene-nav button')];
assert.equal(scenes.length,5);assert.equal(navigation.length,5);
function activeScene(index){
  assert.equal(scenes.filter(s=>!s.hidden).length,1);
  assert(!scenes[index].hidden);
  assert.equal(navigation[index].getAttribute('aria-current'),'step');
  assert.match(stepper.querySelector('.st-progress').textContent,new RegExp(`${index+1} / 5`));
}
for(let i=0;i<5;i++){
  navigation[i].click();activeScene(i);
  assert(scenes[i].querySelector('.st-hl'));
  assert(scenes[i].textContent.trim().length>80);
}
stepper.dispatchEvent(new dom.window.KeyboardEvent('keydown',{key:'ArrowRight',bubbles:true}));activeScene(4);
stepper.querySelector('.reset').click();activeScene(0);
stepper.dispatchEvent(new dom.window.KeyboardEvent('keydown',{key:'ArrowLeft',bubbles:true}));activeScene(0);
stepper.querySelector('.next').click();activeScene(1);
stepper.querySelector('.prev').click();activeScene(0);
assert.equal(d.querySelectorAll('svg').length,0,'Fixed-size SVG labels must not return');
assert.equal(d.querySelectorAll('.concept-flow').length,0,'No disconnected label-cloud diagrams');
assert.equal(d.querySelectorAll('figure.reading-diagram:not(.process-diagram)').length,5);
assert.equal(d.querySelectorAll('figure.reading-diagram:not(.process-diagram) figcaption').length,5);
assert(d.querySelector('.bits-scroll #bits-bar'),'Bit fields must scroll inside their own region');
// Pseudocode and diagram definitions belong in Markdown, never in the reading page.
assert.equal(d.querySelectorAll('pre, .diagram-source').length,0);
assert.equal(d.querySelectorAll('.process-diagram').length,25);
assert.equal(d.querySelectorAll('.process-diagram figcaption').length,25);
const visibleText=d.body.cloneNode(true);visibleText.querySelectorAll('script,style').forEach(n=>n.remove());
for(const marker of ['FOR level','RETURN Position','IF active_levels','查看完整 Mermaid','展开 Mermaid'])assert(!visibleText.textContent.includes(marker));
assert.equal(d.querySelector('#sec-2-3 [data-execution=alloc] .level-collections').children.length,4);
assert(d.querySelector('#sec-2-6 [data-execution=write] .kv-store'));
for(const id of ['sec-2-3','sec-2-6','sec-3-1','sec-3-2','sec-3-3','sec-3-4','sec-3-5','sec-3-6'])assert(d.querySelector('#'+id+' .process-diagram'));
const bits=[...d.querySelectorAll('#bitmap-grid button')];
bits[255].focus();assert.match(id('bitmap-selection').textContent,/槽 #255.*16 行.*16 列/);
assert(bits.every(b=>b.getAttribute('aria-label')));
// Without JavaScript the five panels and their explanations remain in the document.
const staticDom=new JSDOM(fs.readFileSync(file,'utf8'));
assert.equal(staticDom.window.document.querySelectorAll('.scene-panel:not([hidden])').length,5);
staticDom.window.close();
const ids=[...d.querySelectorAll('[id]')].map(x=>x.id);assert.equal(ids.length,new Set(ids).size,'duplicate IDs');
const broken=[...d.querySelectorAll('a[href^="#"]')].filter(a=>!id(decodeURIComponent(a.hash.slice(1)))).map(a=>a.hash);assert.deepEqual(broken,[]);
assert(!d.body.textContent.includes('制作中'));assert(!d.body.textContent.includes('陆续上线'));
assert.deepEqual(errors,[]);console.log('PASS: bitmap 256 slots/full state; capacity boundaries; write decision ordering; 4 crash states; Rust Position reference vector; five readable step scenes/keyboard/boundaries; no fixed SVG or label clouds; 25 visual explanations/no code blocks; bitmap selection; no-JS content; unique IDs; all local anchors; no script errors.');
dom.window.close();
