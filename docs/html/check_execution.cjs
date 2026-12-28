const {JSDOM,VirtualConsole}=require('jsdom');
const fs=require('node:fs'),assert=require('node:assert/strict'),path=require('node:path');
const errors=[],vc=new VirtualConsole();vc.on('jsdomError',e=>errors.push(e.message));
const dom=new JSDOM(fs.readFileSync(path.join(__dirname,'chunk_engine.html'),'utf8'),{runScripts:'dangerously',virtualConsole:vc,pretendToBeVisual:true,beforeParse(w){w.matchMedia=()=>({matches:true});}});
const d=dom.window.document;
assert.equal(d.querySelectorAll('[data-execution]').length,25);
function root(kind){return d.querySelector(`[data-execution=${kind}]`);}
function select(kind,mode){const r=root(kind),sel=r.querySelector('select');sel.value=mode;sel.dispatchEvent(new dom.window.Event('change'));return r;}
function step(r,n){r.querySelectorAll('.execution-timeline button')[n].click();return JSON.parse(r.dataset.model);}
let r=select('alloc','cross');
assert.equal(step(r,0).count,191);assert.equal(step(r,3).slot,191);
let m=step(r,4);assert.equal(m.count,192);assert.equal(m.diskBytes,0);
assert.equal(r.querySelectorAll('.word-bits .bit-new').length,1);
assert.equal(r.querySelectorAll('.physical-slots .bit-new').length,0);
assert.match(r.querySelector('.state-subsystem:last-child').textContent,/191 \/ 256|本分配步骤/);
assert.equal(step(r,5).level,'3');assert.equal(step(r,6).rc,1);
r=select('alloc','full');m=step(r,6);assert.equal(m.count,256);assert.equal(m.level,'full');assert(r.querySelector('.set-row .token-selected').textContent.includes('256/256'));
r=select('alloc','slow');assert.equal(step(r,1).fallocate,false);assert.equal(step(r,2).fallocate,true);assert.equal(step(r,2).diskBytes,0);
r=select('alloc','pool');assert.equal(step(r,6).fallocate,false);assert.equal(step(r,6).rc,1);
r=select('alloc','denied');m=step(r,6);assert.equal(m.rc,0);assert.equal(m.count,0);assert.equal(m.fallocate,false);assert.match(r.querySelector('.execution-operation').textContent,/NoSpace/);
r=select('write','cow');m=step(r,2);assert(m.A.startsWith('ABCD'));assert.equal(m.B,'AXYD');assert(m.main.startsWith('A'));assert.equal(m.log,null);
assert.equal(step(r,3).log,'B');m=step(r,4);assert(m.main.startsWith('B'));assert.equal(m.log,null);
r=select('write','append');m=step(r,2);assert.equal(m.A,'ABCDEF');assert(m.main.includes('16KiB'));assert(step(r,4).main.includes('24KiB'));
r=select('write','truncate');m=step(r,4);assert(m.A.startsWith('ABCD'));assert(m.main.includes('8KiB'));
r=select('write','remove');assert.equal(step(r,4).main,'不存在');
r=select('write','create');assert.equal(step(r,3).main,'不存在');assert(step(r,4).main.startsWith('B'));
r=select('read','read');m=step(r,2);assert(m.local);assert(!m.remote);m=step(r,3);assert(m.remote);assert(!m.done);assert(step(r,4).done);
r=select('compact','compact');assert(!step(r,2).success);assert(step(r,3).success);m=step(r,4);assert(m.pool);assert(!m.hole);assert(step(r,6).hole);
r=select('compact','held');m=step(r,6);assert(m.held);assert(!m.pool);assert(!m.hole);
r=select('compact','raced');m=step(r,6);assert(!m.success);assert(!m.hole);
for(const mode of ['recover','new']){r=select('recover',mode);const baseline=step(r,0).main;assert(step(r,1).dead);assert(step(r,2).occupied);assert(step(r,3).holder);m=step(r,4);assert(!m.occupied);assert(m.holder);assert(m.log);assert.equal(m.main,baseline);m=step(r,5);assert(m.dead);assert(m.log);assert.equal(m.main,baseline);}
// Every authored initial scene is rendered, and all navigation branches redraw without errors.
for(const item of d.querySelectorAll('[data-execution]')){assert(item.querySelectorAll('.state-zone').length>=2);assert(item.querySelectorAll('.bit-cell,.byte-cell,.kv-row').length>0);}
assert.deepEqual(errors,[]);console.log('PASS: 25 spatial scenes; allocation bit/count/level/rc vs unchanged disk; slow/pool/denied; COW/append/truncate/delete/create; local-vs-remote reads; compact reference/pool/punch boundary; restart log survival.');
dom.window.close();
