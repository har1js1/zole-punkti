// Zole server: vairāki turnīri ar parolēm. Palaid no repozitorija saknes:  pnpm dev
// Atjauninājumi uz ierīcēm tiek sūtīti kā mazi "izmaiņu" ziņojumi (nevis viss turnīrs katru reizi).
const http=require('http'),fs=require('fs'),path=require('path'),os=require('os'),crypto=require('crypto'),zlib=require('zlib');
const PORT=process.env.PORT||3000;let F=process.env.DATA_FILE||path.join(__dirname,'data.json');
// Ja norādītā datu faila mape neeksistē (piem. Render vairs nav diska /data), mēģinām to izveidot. Ja rakstīt joprojām nevar,
// strādājam ar noklusēto failu programmas mapē: serverim jābūt ar diska kopiju, nevis mūžīgi jākļūdās rakstīšanā.
try{if(!fs.existsSync(path.dirname(F)))fs.mkdirSync(path.dirname(F),{recursive:true})}catch(e){}
const canWrite=d=>{try{const t=path.join(d,'.zole-write-test');fs.writeFileSync(t,'1');fs.unlinkSync(t);return true}catch(e){return false}};
if(!canWrite(path.dirname(F))){const d2=path.join(__dirname,'data.json');console.log('WARNING: cannot write to '+F+' ('+path.dirname(F)+' is missing or read-only). Using '+d2+' instead. With Upstash configured the durable copy is in Redis.');F=d2}
// Viss, ko serveris izdrukā, tiek pierakstīts arī failā <datu fails>.log, lai pēc turnīra varētu izpētīt, kas notika.
const LOG=F+'.log';{const out=console.log;console.log=(...a)=>{out.apply(console,a);try{fs.appendFileSync(LOG,new Date().toLocaleTimeString('lv-LV',{hour12:false})+' '+a.map(x=>x instanceof Error?(x.stack||x.message):String(x)).join(' ')+'\n')}catch(e){}}}
let st={ts:{},arch:[]};
// Bojāts datu fails netiek izmests: tas tiek paturēts kā <datu fails>.corrupt-<laiks>, un, ja tāda ir, tiek ielādēta iepriekšējā kopija.
function readState(f){let raw;try{raw=fs.readFileSync(f,'utf8')}catch(e){return null}if(!raw.trim())return null;try{const x=JSON.parse(raw);return x&&x.ts?x:null}catch(e){return false}}
let loaded=readState(F);
if(loaded===false){const bad=F+'.corrupt-'+Date.now();let kept=true;try{fs.renameSync(F,bad)}catch(e){try{fs.copyFileSync(F,bad)}catch(_){kept=false}}
  console.log('WARNING: '+F+' cannot be read (damaged file). '+(kept?'The damaged file is kept as '+bad:'Copy it away now: the next save will overwrite it.'))}
if(!loaded&&fs.existsSync(F+'.previous')){loaded=readState(F+'.previous');if(loaded)console.log('Using the previous copy: '+F+'.previous')}
if(loaded){st=loaded;if(!Array.isArray(st.arch))st.arch=[]}
const RU=process.env.UPSTASH_REDIS_REST_URL,RT=process.env.UPSTASH_REDIS_REST_TOKEN;
const rcmd=c=>fetch(RU,{method:'POST',signal:AbortSignal.timeout(4000),headers:{Authorization:'Bearer '+RT,'Content-Type':'application/json'},body:JSON.stringify(c)}).then(r=>r.json());
// Upstash ir otra kopija, nevis primārā: paturam to pusi, kas saglabāta vēlāk.
// Ja Redis neatbild, serveris startē ar diska kopiju (loadRemote nekad nebloķē startu).
async function loadRemote(){if(!RU)return;try{const r=await rcmd(['GET','zole2']);
    if(!r||!r.result){rOk=-1;return console.log('Upstash empty; using '+F)}
    let s=r.result;if(typeof s==='string'&&s.startsWith('gz:'))s=zlib.gunzipSync(Buffer.from(s.slice(3),'base64')).toString();
    const x=JSON.parse(s);if(!x||!x.ts){rOk=-1;return console.log('Upstash payload invalid; using '+F)}
    if(!Array.isArray(x.arch))x.arch=[];
    const rs=+x._saved||0,ls=+st._saved||0;
    if(ls>rs){rOk=-1;return console.log('Upstash copy is older; keeping disk copy ('+F+')')}
    if(fs.existsSync(F))try{fs.copyFileSync(F,F+'.previous')}catch(e){}
    st=x;console.log('Loaded data from Upstash Redis')}catch(e){rOk=-1;console.log('Redis load failed:',e.message)}}
const sha=s=>crypto.createHash('sha256').update(s).digest('hex'),rid=n=>crypto.randomBytes(n).toString('hex');
const ADMIN=process.env.ADMIN_PASSWORD||'',safeEq=(a,b)=>{const h=x=>crypto.createHash('sha256').update(x).digest();return crypto.timingSafeEqual(h(a),h(b))};
// Partijas satura pārbaude: d ir objekts ar galīgiem skaitļiem. Citādi viens bojāts ieraksts salauztu tabulu visās ierīcēs.
function cleanRound(b){if(!b||typeof b!=='object'||!b.d||typeof b.d!=='object'||Array.isArray(b.d))return null;
  const ks=Object.keys(b.d);if(!ks.length||ks.length>12)return null;const d={};
  for(const p of ks){const n=Number(b.d[p]);if(b.d[p]===null||b.d[p]===''||typeof b.d[p]==='boolean'||!isFinite(n)||Math.abs(n)>1e6||p.length>80)return null;d[p]=n}
  const o={d};let c=0;
  for(const k in b){if(k==='d'||k==='id'||k==='tid'||c>=24)continue;const x=b[k];
    if(typeof x==='string')o[k]=x.slice(0,200);else if(typeof x==='number'&&isFinite(x))o[k]=x;else if(typeof x==='boolean')o[k]=x;else continue;c++}
  if(o.nonce!==undefined&&String(o.nonce).length>500)delete o.nonce;
  return o}
const clients={},fails={},stat={start:Date.now(),sse:0,page:0,api:0};
const boot=rid(3),hub={};
const hb=tid=>hub[tid]||(hub[tid]={seq:0,buf:[],snap:null});
// Katrs ziņojums saņem id; pēc atkārtotas pieslēgšanās ierīce saņem tikai nokavētos ziņojumus (ne visu turnīru)
const ACT={add:'hand added',upd:'hand corrected',del:'hand deleted',cfg:'settings or seating changed',gone:'tournament closed'};
function send(tid,msg){const h=hb(tid),set=clients[tid]||new Set();h.seq++;const m='id: '+boot+'-'+h.seq+'\ndata: '+JSON.stringify(msg)+'\n\n';
  if(ACT[msg.type])console.log(ACT[msg.type]+(msg.round?' (table '+((msg.round.table|0)+1)+')':'')+' · '+((st.ts[tid]&&st.ts[tid].cfg&&st.ts[tid].cfg.name)||tid)+' · sent to '+set.size+' device(s)');
  h.buf.push({s:h.seq,m});if(h.buf.length>300)h.buf.shift();h.snap=null;
  stat.sse+=Buffer.byteLength(m)*set.size;set.forEach(c=>{if(c.writableLength>2097152)c.destroy();else c.write(m)});
  if(msg.type==='gone'){set.forEach(c=>c.end());delete clients[tid];delete hub[tid]}}
function hello(tid,t,q,r){const h=hb(tid),last=String(q.headers['last-event-id']||'').split('-'),n=last[0]===boot&&last[1]!==''?+last[1]:-1;
  let out='retry: '+(600+Math.floor(Math.random()*600))+'\n\n';
  if(n>=0&&n<=h.seq&&(n===h.seq||(h.buf.length&&h.buf[0].s<=n+1)))out+=h.buf.filter(x=>x.s>n).map(x=>x.m).join('');
  else{if(!h.snap)h.snap='id: '+boot+'-'+h.seq+'\ndata: '+JSON.stringify({type:'full',cfg:t.cfg,rounds:t.rounds})+'\n\n';out+=h.snap}
  stat.sse+=Buffer.byteLength(out);r.write(out)}
// Saglabāšana: disks — katru izmaiņu uzreiz (sinhroni, atomāri, ar fsync; fails ir mazs), Upstash ne biežāk kā reizi REDIS_SAVE_MS (noklusēti 3 s) un saspiests
const REDIS_MS=+process.env.REDIS_SAVE_MS||3000;let rT=null,rLast=0,sv=0,cache={v:-1,s:''},dOk=-1,wRetry=null,wErr='',wLog=0,rBusy=false,rOk=0;
const dump=()=>{if(cache.v!==sv)cache={v:sv,s:JSON.stringify(st)};return cache.s};
// Datu fails ir mazs, tāpēc katru izmaiņu rakstām uzreiz (pagaidu fails, fsync, tad pārdēvēšana). Partija, ko serveris ir apstiprinājis,
// ir diskā arī tad, ja procesu aizver ar spēku, dators izslēdzas vai pazūd strāva. Ja rakstīšana neizdodas (failu tur cita programma, disks pilns),
// mēģinām atkārtoti pēc 2 s un paziņojam — dati nepazūd klusi.
function flushDisk(){if(wRetry){clearTimeout(wRetry);wRetry=null}try{const fd=fs.openSync(F+'.tmp','w');try{fs.writeFileSync(fd,dump());fs.fsyncSync(fd)}finally{fs.closeSync(fd)}fs.renameSync(F+'.tmp',F);if(wErr){console.log('Disk save works again: '+F);wErr=''}dOk=sv}
  catch(e){const now=Date.now();
    // Vienu un to pašu kļūdu atkārtojam žurnālā ne biežāk kā reizi minūtē, lai tas nepiepildās ar identiskām rindām.
    if(e.message!==wErr||now-wLog>60000){console.log('Disk save failed'+(RU?' (the state is still saved in Upstash)':' (NO second copy: Upstash is not configured)')+': '+e.message+' - retrying every 2 s');wErr=e.message;wLog=now}
    wRetry=setTimeout(flushDisk,2000)}}
async function flushRedis(){rT=null;if(!RU||rBusy)return;rBusy=true;rLast=Date.now();const v=sv;
  try{const gz=await new Promise((ok,no)=>zlib.gzip(dump(),(e,b)=>e?no(e):ok(b)));await rcmd(['SET','zole2','gz:'+gz.toString('base64')]);rOk=v}catch(e){console.log('Redis save failed:',e.message)}finally{rBusy=false}}
// fast=1: strukturālas izmaiņas (izveide, arhivēšana, dzēšana, cfg) raksta Redis ~1,5 s laikā, nevis līdz 15 s
function save(fast){const old=Date.now()-10*864e5;Object.keys(st.ts).forEach(k=>{const t=st.ts[k];if(t.created<old){st.arch=st.arch||[];st.arch.push({id:rid(8),tid:k,name:(t.cfg&&t.cfg.name)||'Turnīrs',savedAt:Date.now(),cfg:t.cfg,rounds:t.rounds||[],hpw:t.hpw||null,pw:t.pw||null,_tok:t.tok,_hk:t.hk});delete st.ts[k];send(k,{type:'gone'})}});st._saved=Date.now();sv++;flushDisk();
  if(RU){const d=fast?1500:Math.max(1500,REDIS_MS-(Date.now()-rLast));if(fast&&rT){clearTimeout(rT);rT=null}if(!rT)rT=setTimeout(flushRedis,d)}}
// Apturot serveri (Ctrl+C, aizvērts konsoles logs Windows, Render restartēšana) dati vienmēr tiek saglabāti: disks (līdz 3 mēģinājumiem),
// tad nogaidām nepabeigto Upstash rakstīšanu un beigās saglabājam tur vēlreiz.
const quit=()=>{[wRetry,rT].forEach(x=>x&&clearTimeout(x));wRetry=null;for(let i=0;i<3;i++){try{flushDisk()}catch(e){}if(!wRetry)break;wRetry=null;Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,300)}
  const t=setTimeout(()=>process.exit(0),4000);(async()=>{for(let i=0;i<30&&rBusy;i++)await new Promise(ok=>setTimeout(ok,100));await flushRedis()})().finally(()=>{clearTimeout(t);process.exit(0)})};
process.on('SIGTERM',quit);process.on('SIGINT',quit);process.on('SIGHUP',quit);process.on('SIGBREAK',quit);
// Neparedzēta kļūda vienā pieprasījumā nedrīkst apturēt turnīru: paziņojam to, pārliecināmies, ka dati ir diskā, un turpinām strādāt.
process.on('uncaughtException',e=>{console.log('ERROR (the server keeps running):',e);try{if(sv!==dOk)flushDisk();if(RU&&sv!==rOk&&!rBusy)flushRedis()}catch(_){}});
process.on('unhandledRejection',e=>{console.log('ERROR (unhandled promise, the server keeps running):',e)});
setInterval(()=>Object.values(clients).forEach(s=>s.forEach(c=>{if(c.writableLength>524288)c.destroy();else c.write('data: {"type":"hb"}\n\n')})),25000);
setInterval(()=>{const o=Date.now()-6e5;for(const k in fails)if(fails[k].t<o)delete fails[k]},6e5);
// Ja pēdējais Upstash ieraksts neizdevās, mēģini vēlreiz arī tad, ja jaunu izmaiņu nav
setInterval(()=>{if(RU&&!rT&&!rBusy&&sv!==rOk)flushRedis()},300000);
const json=(r,c,o)=>{const b=JSON.stringify(o||{});stat.api+=Buffer.byteLength(b);r.writeHead(c,{'Content-Type':'application/json','Cache-Control':'no-store'});r.end(b)};
let idx={m:0,raw:null,gz:null};
const WEB=path.join(__dirname,'..','web','index.html');
function page(q,r){const f=WEB,m=fs.statSync(f).mtimeMs;if(idx.m!==m){idx.raw=fs.readFileSync(f);idx.gz=zlib.gzipSync(idx.raw);idx.et=sha(idx.raw).slice(0,20);idx.m=m}
  const gz=/\bgzip\b/.test(q.headers['accept-encoding']||''),et='"'+idx.et+(gz?'-g':'')+'"';
  // ETag: ierīce, kurai lapa jau ir, saņem 304 bez satura (20 telefoni uz vienu Wi-Fi nevilkš 150 KB katrs)
  if(q.headers['if-none-match']===et){r.writeHead(304,{ETag:et,'Cache-Control':'no-cache',Vary:'Accept-Encoding'});return r.end()}
  r.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache','Vary':'Accept-Encoding',ETag:et,...(gz?{'Content-Encoding':'gzip'}:{})});const pb=gz?idx.gz:idx.raw;stat.page+=pb.length;r.end(pb)}
const server=http.createServer((q,r)=>{q.on('error',()=>{});r.on('error',()=>{});try{
  const url=new URL(q.url,'http://x'),u=url.pathname;
  if(u==='/events'){
    const tid=url.searchParams.get('t'),t=st.ts[tid];
    if(!t||url.searchParams.get('k')!==t.tok){r.writeHead(403);return r.end()}
    r.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache',Connection:'keep-alive','X-Accel-Buffering':'no'});
    hello(tid,t,q,r);(clients[tid]=clients[tid]||new Set()).add(r);q.on('close',()=>clients[tid]&&clients[tid].delete(r));return;
  }
  if(q.method==='GET'&&u==='/health')return json(r,200,{ok:true,up:Math.round((Date.now()-stat.start)/1000),tournaments:Object.keys(st.ts).length,connections:Object.values(clients).reduce((a,x)=>a+x.size,0),savedAt:st._saved||null,redis:RU?{on:true,inSync:sv===rOk,ageSec:rLast?Math.round((Date.now()-rLast)/1000):null}:{on:false}});
  if(q.method==='GET'&&u==='/api/stats'){const mb=n=>Math.round(n/1048.576)/1000;return json(r,200,{uptimeMin:Math.round((Date.now()-stat.start)/6e4),memoryMB:Math.round(process.memoryUsage().rss/1048576),tournaments:Object.keys(st.ts).length,connections:Object.values(clients).reduce((a,x)=>a+x.size,0),sseMB:mb(stat.sse),pageMB:mb(stat.page),apiMB:mb(stat.api)})}
  if(q.method==='GET'&&u==='/api/list')return json(r,200,Object.entries(st.ts).map(([tid,t])=>({tid,name:t.cfg.name})));
  if(q.method==='GET'&&u==='/api/archive')return json(r,200,(st.arch||[]).map(a=>({id:a.id,name:a.name,savedAt:a.savedAt,players:(a.cfg&&a.cfg.players)||[],rounds:a.rounds?a.rounds.length:0})).reverse());
  if(q.method==='GET'&&u.startsWith('/api/archive/')){const id=u.slice(13);const a=(st.arch||[]).find(x=>x.id===id);if(!a)return json(r,404);
    // Tokens are kept with the snapshot so already-joined devices survive a restore, but they must never be public.
    const pub={...a};delete pub._tok;delete pub._hk;return json(r,200,pub)}
  // Snapshot pieprasījums: lapa var ielādēt turnīru arī tad, ja SSE pirmais ziņojums nav atnācis
  if(q.method==='GET'&&/^\/api\/t\/[0-9a-f]+$/.test(u)){
    const t=st.ts[u.slice(7)];if(!t)return json(r,404);
    if(url.searchParams.get('k')!==t.tok)return json(r,403);
    return json(r,200,{cfg:t.cfg,rounds:t.rounds||[]});
  }
  if(q.method==='GET'){try{return page(q,r)}catch(e){console.log('Cannot serve index.html:',e.message);r.writeHead(500,{'Content-Type':'text/plain; charset=utf-8'});return r.end('index.html nav atrasts serverī. Pārbaudi, vai fails apps/web/index.html ir repozitorijā.')}}
  let body='';q.on('data',c=>{body+=c;if(body.length>1e6)q.destroy()});
  q.on('end',()=>{try{
    const b=body?JSON.parse(body):{},tk=q.headers['x-token'],hk=q.headers['x-host'];
    if(u.startsWith('/api/archive/')&&q.method==='DELETE'){
      const id=u.slice(13),a=(st.arch||[]).find(x=>x.id===id);if(!a)return json(r,404);
      if(!ADMIN||!b.password||!safeEq(b.password,ADMIN))return json(r,403);
      st.arch=st.arch.filter(x=>x.id!==id);save(1);return json(r,200)}
    if(q.method==='POST'&&/^\/api\/archive\/[0-9a-f]+\/claim$/.test(u)){
      const id=u.split('/')[3],a=(st.arch||[]).find(x=>x.id===id);if(!a)return json(r,404);
      let ok=false;
      if(ADMIN&&b.password&&safeEq(b.password,ADMIN))ok=true;
      if(a.hpw&&b.password&&sha(a.tid+':h:'+b.password)===a.hpw)ok=true;
      if(!ok)return json(r,403);
      return json(r,200,{tid:a.tid,id:a.id})}
    if(q.method==='POST'&&/^\/api\/archive\/[0-9a-f]+\/restore$/.test(u)){
      const id=u.split('/')[3],a=(st.arch||[]).find(x=>x.id===id);if(!a)return json(r,404);
      let ok=false;
      if(ADMIN&&b.password&&safeEq(b.password,ADMIN))ok=true;
      if(a.hpw&&b.password&&sha(a.tid+':h:'+b.password)===a.hpw)ok=true;
      if(!ok)return json(r,403);
      if(st.ts[a.tid])return json(r,409,{error:'active'});
      // Reuse the tokens from before archiving: devices that already joined keep working after a restore.
      const tok=a._tok||rid(16),hk=a._hk||rid(16);
      const cfg=a.cfg||{};cfg.tid=a.tid;
      st.ts[a.tid]={created:a.savedAt||Date.now(),pw:a.pw||sha(a.tid+':restored'),hpw:a.hpw||null,tok,hk,cfg,rounds:a.rounds||[]};
      st.arch=st.arch.filter(x=>x.id!==id);save(1);
      return json(r,200,{tid:a.tid,token:tok,host:hk,name:(cfg&&cfg.name)||a.name||'Turnīrs'})}
    if(u==='/api/create'&&q.method==='POST'){
      const c=b.cfg;if(!c||!c.tables||!c.limit||!c.players||String(b.password||'').length<3||String(b.hostPassword||'').length<3||b.hostPassword===b.password)return json(r,400);
      const tid=rid(4),t={created:Date.now(),pw:sha(tid+':'+b.password),hpw:sha(tid+':h:'+b.hostPassword),tok:rid(16),hk:rid(16),cfg:{...c,tid},rounds:[]};
      st.ts[tid]=t;save(1);return json(r,200,{tid,token:t.tok,host:t.hk});
    }
    if(u==='/api/admin'&&q.method==='POST'){
      if(!ADMIN)return json(r,404);
      const ip=(q.headers['x-forwarded-for']||q.socket.remoteAddress||'').split(',')[0].trim(),f=fails[ip+'|admin']=fails[ip+'|admin']||{n:0,t:Date.now()};
      if(Date.now()-f.t>6e5){f.n=0;f.t=Date.now()}
      // Parole tiek pārbaudīta vienmēr, arī pēc daudzām kļūdām: pareiza parole vienmēr ieiet. Skaitītājs ietekmē tikai
      // nepareizos mēģinājumus (tie tiek palēnināti pēc 8 kļūdām 10 minūtēs) — tā kāda cita kļūda neaizslēdz rīkotāju.
      if(!safeEq(String(b.password||''),ADMIN)){if(f.n>=8)return json(r,429);f.n++;return json(r,403)}
      f.n=0;
      if(b.tid){const t=st.ts[b.tid];if(!t)return json(r,404);return json(r,200,{token:t.tok,host:t.hk,name:t.cfg.name})}
      return json(r,200,{list:Object.entries(st.ts).map(([tid,t])=>({tid,name:t.cfg.name,players:t.cfg.players.length,round:t.cfg.round,hands:t.rounds.length,created:t.created})),arch:(st.arch||[]).map(a=>({id:a.id,name:a.name,savedAt:a.savedAt,players:(a.cfg&&a.cfg.players)||[],rounds:a.rounds?a.rounds.length:0}))});
    }
    if(u==='/api/join'&&q.method==='POST'){
      const t=st.ts[b.tid];if(!t)return json(r,404);
      const ip=(q.headers['x-forwarded-for']||q.socket.remoteAddress||'').split(',')[0].trim(),k=ip+b.tid,f=fails[k]=fails[k]||{n:0,t:Date.now()};
      if(Date.now()-f.t>6e5){f.n=0;f.t=Date.now()}
      // Pareiza parole tiek pārbaudīta vienmēr: vienā tīklā (vienā adresē) ir visi turnīra dalībnieki, un cita cilvēka
      // nepareizi ierakstīta parole nedrīkst slēgt ieeju pārējiem. Ierobežojums attiecas tikai uz nepareizajiem mēģinājumiem.
      const nm=(t.cfg&&t.cfg.name)||('turnīrs '+b.tid);
      if(sha(b.tid+':'+b.password)===t.pw){f.n=0;console.log('joined as player · '+nm);return json(r,200,{token:t.tok})}
      if(t.hpw&&sha(b.tid+':h:'+b.password)===t.hpw){f.n=0;console.log('joined as host · '+nm);return json(r,200,{token:t.tok,host:t.hk})}
      if(f.n>=8)return json(r,429);
      f.n++;if(f.n>=8)console.log('WARNING: 8 wrong passwords in a row from one address - further wrong attempts from it wait up to 10 minutes · '+nm);return json(r,403);
    }
    const m=u.match(/^\/api\/t\/([0-9a-f]+)(?:\/(cfg|round|order|archive))?(?:\/([^/]+))?$/);
    const t=m&&st.ts[m[1]];if(!t)return json(r,404);
    if(tk!==t.tok)return json(r,403);
    const tid=m[1],a=m[2];
    if(!a&&q.method==='DELETE'){if(hk!==t.hk)return json(r,403);delete st.ts[tid];send(tid,{type:'gone'});save(1);return json(r,200)}
    if(a==='archive'&&q.method==='POST'){if(hk!==t.hk)return json(r,403);const id=rid(8);const snap={id,tid,name:(t.cfg&&t.cfg.name)||'Turnīrs',savedAt:Date.now(),cfg:t.cfg,rounds:t.rounds||[],hpw:t.hpw||null,pw:t.pw||null,_tok:t.tok,_hk:t.hk};st.arch=st.arch||[];st.arch.push(snap);delete st.ts[tid];send(tid,{type:'gone'});save(1);return json(r,200,{id})}
    if(a==='cfg'&&q.method==='POST'){if(hk!==t.hk)return json(r,403);if(!b.tables||!b.limit)return json(r,400);t.cfg={...b,tid};send(tid,{type:'cfg',cfg:t.cfg});save(1);return json(r,200)}
    if(a==='round'&&m[3]&&q.method==='POST'){if(hk!==t.hk)return json(r,403);const x=t.rounds.find(y=>y.id===m[3]);if(!x||!b.d||typeof b.d!=='object')return json(r,400);const d={};for(const p in x.d){const n=Number(b.d[p]);if(b.d[p]===null||b.d[p]===''||!isFinite(n))return json(r,400);d[p]=n}x.d=d;x.ed=Date.now();send(tid,{type:'upd',round:x});save();return json(r,200)}
    // Partijas saturs tiek pārbaudīts (cleanRound). Ja ierīce atkārto to pašu saglabāšanu (dubultpieskāriens, pazaudēta
    // atbilde, automātisks atkārtojums), partija netiek ieskaitīta otrreiz: atgriežam jau saglabāto.
    if(a==='round'&&q.method==='POST'){const v=cleanRound(b);if(!v)return json(r,400);if(v.nonce){const y=t.rounds.find(x=>x.nonce===v.nonce);if(y)return json(r,200,{round:y,dup:1})}
      // Divas ierīces var ievadīt vienu un to pašu partiju (divi pierakstītāji vienā galdā). Ja iepriekšējā šī galda partija ir
      // ar to pašu lielo spēlētāju un to pašu spēli un ievadīta nupat (dalītājs starp tām var būt paspējis pavirzīties), tā ir
      // viena partija: atjauninām punktus, nevis pievienojam otru. Vecās vērtības paliek ierakstā, lai rīkotājs var atgriezt.
      const last=v.table!=null&&v.rd!=null?t.rounds.filter(x=>x.table===v.table&&x.rd===v.rd&&x.at).sort((x,y)=>y.at-x.at)[0]:null;
      if(last&&(last.m||'')===(v.m||'')&&(last.g||'')===(v.g||'')&&Date.now()-last.at<60000){
        last.merged=(last.merged||[]).concat([{d:last.d,o:last.o,t:last.t,at:last.at}]);last.d=v.d;last.o=v.o;last.t=v.t;last.ed=last.at=Date.now();
        console.log('the same hand came from a second device - points updated, not a second hand · '+((t.cfg&&t.cfg.name)||tid));
        send(tid,{type:'upd',round:last});save();return json(r,200,{round:last,merged:1})}
      v.at=Date.now();v.id=rid(6);v.tid=tid;t.rounds.push(v);send(tid,{type:'add',round:v});save();return json(r,200,{round:v})}
    if(a==='round'&&q.method==='DELETE'){t.rounds=t.rounds.filter(x=>x.id!==m[3]);send(tid,{type:'del',id:m[3]});save();return json(r,200)}
    if(a==='order'&&q.method==='POST'){
      const T=t.cfg.tables[b.table];if(!T||!Array.isArray(b.players)||b.players.slice().sort().join('|')!==T.players.slice().sort().join('|'))return json(r,400);
      T.players=b.players;if(b.dealer&&T.players.includes(b.dealer))T.dl=b.dealer;send(tid,{type:'cfg',cfg:t.cfg});save();return json(r,200)}
    json(r,404);
  }catch(e){json(r,400)}});
}catch(e){console.log('Request could not be read:',e.message);try{r.writeHead(400);r.end()}catch(_){}}});
// Render/proxy taimauti: ja Node aizver savienojumu agrāk nekā starpnieks, rodas nejaušas 502 kļūdas.
server.keepAliveTimeout=65000;server.headersTimeout=66000;
if(!fs.existsSync(WEB))console.log('WARNING: index.html not found at '+WEB);
// Ja ports jau aizņemts (serveris jau darbojas citā logā), paziņojam to saprotami, nevis ar kļūdas izvadi.
server.on('error',e=>{console.log(e.code==='EADDRINUSE'?'\nPort '+PORT+' is already in use. The server is probably already running in another window: open http://localhost:'+PORT+' , or close that window and start this one again.\n':'Server error: '+e.message);process.exit(1)});
loadRemote().then(()=>server.listen(PORT,'0.0.0.0',()=>{
  console.log('\nZole is running. Open one of these on your phones/tablets/TV (same Wi-Fi):\n');
  Object.values(os.networkInterfaces()).flat().filter(i=>i.family==='IPv4'&&!i.internal).forEach(i=>console.log('   http://'+i.address+':'+PORT));
  console.log('\n(on this computer: http://localhost:'+PORT+')\nStop with Ctrl+C. Data file: '+F+'\n');
  // Ja Upstash bija tukšs, vecāks vai nepieejams, uzreiz aizsūti diska kopiju
  if(RU&&sv!==rOk)rT=setTimeout(flushRedis,2000);
}));
