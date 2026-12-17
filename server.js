// Masiha Zombie — main server: بازی + سرور پشتیبان روم در یک پورت
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');

const PORT = process.env.PORT || 8077;
const GAME_DIR = path.join(__dirname, '..', 'zombie-game');

// ---------- room relay ----------
const rooms = new Map();
function genCode() {
  const chars = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
  let c;
  do { c=''; for(let i=0;i<5;i++) c+=chars[Math.floor(Math.random()*chars.length)]; } while(rooms.has(c));
  return c;
}
function relay(code, fromPid, data) {
  const room = rooms.get(code);
  if(!room) return;
  const out = JSON.stringify({ t:'msg', from:fromPid, d:data });
  for(const [pid,w] of room.members) {
    if(pid===fromPid) continue;
    if(w.readyState===1) { try{ w.send(out); }catch(e){} }
  }
}
function leaveRoom(ws) {
  if(!ws.roomCode) return;
  const room=rooms.get(ws.roomCode);
  const code=ws.roomCode;
  ws.roomCode=null;
  if(!room) return;
  room.members.delete(ws.pid);
  if(room.members.size===0) rooms.delete(code);
  else relay(code, ws.pid, { t:'peer_left', pid:ws.pid });
}

// ---------- static game ----------
const MIME={'.html':'text/html; charset=utf-8','.js':'application/javascript','.ttf':'font/ttf','.png':'image/png'};
const server=http.createServer((req,res)=>{
  if(req.url==='/health'){ res.writeHead(200); res.end('ok-v2'); return; }
  let f=req.url.split('?')[0];
  if(f==='/') f='/index.html';
  if(f==='/'+'mito'||f==='/'+'mito'+'/'){ f='/'+'mito'+'/index.html'; }
  if(f.startsWith('/mito/')){
    const fp2=path.join(path.join(__dirname,'mito-www'), f.slice('/mito/'.length));
    if(fp2.startsWith(path.join(__dirname,'mito-www'))&&fs.existsSync(fp2)&&fs.statSync(fp2).isFile()){
      res.writeHead(200,{'Content-Type':MIME[path.extname(fp2)]||'application/octet-stream'});
      fs.createReadStream(fp2).pipe(res); return;
    }
    res.writeHead(404); res.end('not found'); return;
  }
  const fp=path.join(GAME_DIR, path.normalize(f).replace(/^([.][.][/\\])+/,''));
  if(fp.startsWith(GAME_DIR)&&fs.existsSync(fp)&&fs.statSync(fp).isFile()){
    res.writeHead(200,{'Content-Type':MIME[path.extname(fp)]||'application/octet-stream'});
    fs.createReadStream(fp).pipe(res);
    return;
  }
  res.writeHead(404); res.end('not found');
});

const {WebSocketServer} = require('ws');
const wssMp = new WebSocketServer({ noServer:true });
server.on('upgrade',(req,socket,head)=>{
  if(req.url.startsWith('/mp-serve')){ wssMp.handleUpgrade(req,socket,head,(ws)=>wssMp.emit('connection',ws,req)); }
  if(req.url.startsWith('/acc-serve')){ wssAcc.handleUpgrade(req,socket,head,(ws)=>wssAcc.emit('connection',ws,req)); }
});

function send(ws,obj){ try{ ws.send(JSON.stringify(obj)); }catch(e){} }

wssMp.on('connection',(ws)=>{
  ws.pid='p'+Math.random().toString(36).slice(2,9);
  ws.roomCode=null;
  ws.on('message',(buf)=>{
    let m; try{ m=JSON.parse(buf.toString()); }catch(e){ return; }
    if(m.t==='join'){
      leaveRoom(ws);
      let code=(m.code||'').toUpperCase().slice(0,8);
      if(m.create||!code){ code=genCode(); rooms.set(code,{members:new Map()}); }
      if(!rooms.has(code)){ code=genCode(); rooms.set(code,{members:new Map()}); }
      const room=rooms.get(code);
      ws.roomCode=code;
      room.members.set(ws.pid,ws);
      send(ws,{t:'joined', pid:ws.pid, room:code});
      relay(code, ws.pid, {t:'peer_join', pid:ws.pid});
      return;
    }
    if(!ws.roomCode) return;
    if(m.t==='leave'){ leaveRoom(ws); return; }
    relay(ws.roomCode, ws.pid, m);
  });
  ws.on('close',()=>leaveRoom(ws));
  ws.on('error',()=>leaveRoom(ws));
});

setInterval(()=>{
  for(const [code,room] of rooms){
    for(const [pid,w] of room.members) if(w.readyState!==1) room.members.delete(pid);
    if(room.members.size===0) rooms.delete(code);
  }
},10000);

// ---------- accounts & friends ----------
const fsacc=require('fs');
const ACC_FILE=path.join(__dirname,'accounts.json');
let accs={};
try{ accs=JSON.parse(fsacc.readFileSync(ACC_FILE,'utf8')); }catch(e){ accs={}; }
setInterval(()=>{ try{ fsacc.writeFileSync(ACC_FILE,JSON.stringify(accs)); }catch(e){} },15000);
function saveAccs(){ try{ fsacc.writeFileSync(ACC_FILE,JSON.stringify(accs)); }catch(e){} }
function accPub(a){ return {name:a.name, online:a.online, friends:a.friends, room:a.room||null}; }

const wssAcc=new WebSocket.Server({ noServer:true });
wssAcc.on('connection',(ws)=>{
  ws.acc=null;
  ws.on('message',(buf)=>{
    let m; try{ m=JSON.parse(buf.toString()); }catch(e){ return; }
    const t=m.t;
    if(t==='register'){
      const name=String(m.name||'').trim().slice(0,16);
      const pass=String(m.pass||'').slice(0,32);
      if(!name||!pass){ send(ws,{t:'reg_fail',why:'نام کاربری و رمز لازم است'}); return; }
      if(!/^[\u0600-\u06FFa-zA-Z0-9_]+$/.test(name)){ send(ws,{t:'reg_fail',why:'فقط حروف فارسی/انگلیسی، عدد و _'}); return; }
      if(accs[name.toLowerCase()]){ send(ws,{t:'reg_fail',why:'این اسم قبلاً ثبت شده'}); return; }
      const acc={name:name, pass:pass, created:Date.now(), friends:[], requests:[], online:true, lastSeen:Date.now(), ws:null};
      accs[name.toLowerCase()]=acc; saveAccs();
      ws.acc=acc; acc.ws=ws;
      send(ws,{t:'reg_ok', me:accPub(acc), friends:(acc.friends||[]), requests:acc.requests||[]});
      notifyFriends(acc);
      return;
    }
    if(t==='login'){
      const name=String(m.name||'').trim().slice(0,16);
      const pass=String(m.pass||'').slice(0,32);
      if(!name||!pass){ send(ws,{t:'reg_fail',why:'نام کاربری و رمز لازم است'}); return; }
      let acc=accs[name.toLowerCase()];
      if(!acc){
        // حساب روی سرور نیست ولی کلاینت محلی ثبت‌نام کرده → خودکار منتقل کن
        acc={name:name, pass:pass, created:m.created||Date.now(), friends:m.friends||[], requests:[], online:true, lastSeen:Date.now(), ws:null};
        accs[name.toLowerCase()]=acc; saveAccs();
      }
      if(acc.pass!==pass){ send(ws,{t:'reg_fail',why:'اسم یا رمز اشتباه است'}); return; }
      if(acc.ws && acc.ws!==ws){ try{ acc.ws.close(); }catch(e){} }
      acc.online=true; acc.lastSeen=Date.now(); acc.ws=ws; ws.acc=acc;
      const friends=(acc.friends||[]).map(n=>{ const f=accs[n]; return f?accPub(f):{name:n,online:false,friends:[],room:null}; });
      send(ws,{t:'login_ok', me:accPub(acc), friends:friends, requests:acc.requests||[], quiet:!!m.quiet});
      notifyFriends(acc);
      return;
    }
    if(!ws.acc){
      // fallback: کلاینت جلو زده — با sname/spass یا name/pass خودکار واردش کن
      let nm=null, pw=null;
      if(m.sname&&m.spass){ nm=String(m.sname).trim().toLowerCase(); pw=String(m.spass); }
      else if(m.name&&m.pass){ nm=String(m.name).trim().toLowerCase(); pw=String(m.pass); }
      if(nm&&pw){
        let a0=accs[nm];
        if(!a0){ a0={name:String(m.sname||m.name).trim(), pass:pw, created:m.created||m.screated||Date.now(), friends:m.friends||m.sfriends||[], requests:[], online:true, lastSeen:Date.now(), ws:null};
          accs[nm]=a0; saveAccs(); }
        if(a0.pass===pw){ a0.online=true; a0.lastSeen=Date.now(); a0.ws=ws; ws.acc=a0; }
      }
    }
    if(!ws.acc) return;
    const me=ws.acc;
    if(t==='search'){
      const q=String(m.q||'').trim().toLowerCase().slice(0,16);
      if(!q){ send(ws,{t:'search_res', results:[]}); return; }
      const res=[];
      for(const k in accs){
        if(k!==me.name.toLowerCase() && k.includes(q)) res.push(accPub(accs[k]));
        if(res.length>=12) break;
      }
      send(ws,{t:'search_res', results:res});
      return;
    }
    if(t==='addfriend'){
      const target=String(m.name||'').trim().toLowerCase();
      const ta=accs[target];
      if(!ta){ send(ws,{t:'af_fail',why:'چنین بازیکنی وجود ندارد'}); return; }
      if(target===me.name.toLowerCase()){ send(ws,{t:'af_fail',why:'خودت!'}); return; }
      if((me.friends||[]).includes(target)){ send(ws,{t:'af_fail',why:'قبلاً دوستید'}); return; }
      if(!ta.requests) ta.requests=[];
      if(ta.requests.includes(me.name)){ send(ws,{t:'af_fail',why:'درخواست قبلاً فرستاده شده'}); return; }
      ta.requests.push(me.name); saveAccs();
      if(ta.ws && ta.ws.readyState===1) send(ta.ws,{t:'new_request', from:me.name});
      send(ws,{t:'af_ok', name:ta.name});
      return;
    }
    if(t==='accept'){
      const from=String(m.from||'').trim().toLowerCase();
      const fa=accs[from];
      if(!fa){ send(ws,{t:'acc_fail',why:'درخواست‌کننده پیدا نشد'}); return; }
      if(!(me.requests||[]).includes(fa.name)){ send(ws,{t:'acc_fail',why:'چنین درخواستی نیست'}); return; }
      me.requests=me.requests.filter(x=>x!==fa.name);
      if(!me.friends) me.friends=[];
      if(!fa.friends) fa.friends=[];
      me.friends.push(from); fa.friends.push(me.name.toLowerCase());
      saveAccs();
      send(ws,{t:'accepted', friends:me.friends.map(n=>{const f=accs[n];return f?accPub(f):{name:n,online:false,friends:[],room:null};})});
      if(fa.ws && fa.ws.readyState===1) send(fa.ws,{t:'accepted', friends:fa.friends.map(n=>{const f=accs[n];return f?accPub(f):{name:n,online:false,friends:[],room:null};})});
      return;
    }
    if(t==='reject'){
      const from=String(m.from||'').trim().toLowerCase();
      me.requests=(me.requests||[]).filter(x=>x!==from); saveAccs();
      send(ws,{t:'rejected'});
      return;
    }
    if(t==='invite'){
      const target=String(m.name||'').trim().toLowerCase();
      const ta=accs[target];
      if(!ta || !(me.friends||[]).includes(target)){ send(ws,{t:'inv_fail',why:'دوستت پیدا نشد'}); return; }
      if(!me.room){ send(ws,{t:'inv_fail',why:'اول یک روم بساز'}); return; }
      if(ta.ws && ta.ws.readyState===1) send(ta.ws,{t:'game_invite', from:me.name, room:me.room});
      send(ws,{t:'inv_ok', name:ta.name});
      return;
    }
    if(t==='setroom'){
      me.room=m.room?String(m.room).slice(0,8):null; saveAccs();
      notifyFriends(me);
      return;
    }
  });
  ws.on('close',()=>{
    const a=ws.acc; if(!a) return;
    a.online=false; a.lastSeen=Date.now(); a.room=null; a.ws=null; saveAccs();
    notifyFriends(a);
  });
});
function notifyFriends(a){
  (a.friends||[]).forEach(n=>{
    const f=accs[n];
    if(f&&f.ws&&f.ws.readyState===1){
      send(f.ws,{t:'friends_upd', friends:(f.friends||[]).map(k=>{const x=accs[k];return x?accPub(x):{name:k,online:false,friends:[],room:null};})});
    }
  });
}

server.listen(PORT,'0.0.0.0',()=>console.log('Game+Relay on '+PORT));
const HEALTH='https://zombie-mp.onrender.com/health';
// ---------- keep-alive: جلوگیری از خواب رفتن سرور روی پلن رایگان ----------
setInterval(()=>{
  try{
    https.get(HEALTH,(r)=>{ r.resume(); }).on('error',()=>{});
  }catch(e){}
},600000);
const https=require('https');
