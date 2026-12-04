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
  if(req.url==='/health'){ res.writeHead(200); res.end('ok'); return; }
  let f=req.url.split('?')[0];
  if(f==='/') f='/index.html';
  const fp=path.join(GAME_DIR, path.normalize(f).replace(/^([.][.][/\\])+/,''));
  if(fp.startsWith(GAME_DIR)&&fs.existsSync(fp)&&fs.statSync(fp).isFile()){
    res.writeHead(200,{'Content-Type':MIME[path.extname(fp)]||'application/octet-stream'});
    fs.createReadStream(fp).pipe(res);
    return;
  }
  res.writeHead(404); res.end('not found');
});

const wss=new WebSocket.Server({ noServer:true });
wss.on('connection',(ws)=>{
  ws.roomCode=null; ws.pid=null;
  ws.on('message',(buf)=>{
    let m; try{ m=JSON.parse(buf.toString()); }catch(e){ return; }
    if(m.t==='join'){
      const want=(m.code||'').trim().toUpperCase();
      if(want){
        let room=rooms.get(want);
        if(!room && m.create){ room={members:new Map(),ts:Date.now()}; rooms.set(want,room); }
        if(!room){ send(ws,{t:'join_fail',why:'روم پیدا نشد — کد را چک کن'}); return; }
        if(room.members.size>=4){ send(ws,{t:'join_fail',why:'روم پر است (حداکثر ۴ نفر)'}); return; }
        ws.pid=crypto.randomBytes(4).toString('hex');
        ws.roomCode=want;
        room.members.set(ws.pid,ws);
      } else {
        const code=genCode();
        rooms.set(code,{members:new Map(),ts:Date.now()});
        ws.pid=crypto.randomBytes(4).toString('hex');
        ws.roomCode=code;
        rooms.get(code).members.set(ws.pid,ws);
        send(ws,{t:'created',room:code});
      }
      send(ws,{t:'joined',room:ws.roomCode,pid:ws.pid,n:rooms.get(ws.roomCode).members.size});
      relay(ws.roomCode, ws.pid, {t:'peer_join',pid:ws.pid});
      return;
    }
    if(m.t==='msg'&&ws.roomCode){ relay(ws.roomCode, ws.pid, m.d); return; }
    if(m.t==='leave'&&ws.roomCode){ leaveRoom(ws); return; }
  });
  ws.on('close',()=>leaveRoom(ws));
  ws.on('error',()=>leaveRoom(ws));
});
function send(ws,obj){ try{ ws.send(JSON.stringify(obj)); }catch(e){} }

// WebSocket upgrade: /mp-serve → relay
server.on('upgrade',(req,socket,head)=>{
  if(req.url.startsWith('/mp-serve')){ wss.handleUpgrade(req,socket,head,(ws)=>wss.emit('connection',ws,req)); }
});

setInterval(()=>{
  for(const [code,room] of rooms){
    for(const [pid,w] of room.members) if(w.readyState!==1) room.members.delete(pid);
    if(room.members.size===0) rooms.delete(code);
  }
},10000);

server.listen(PORT,'0.0.0.0',()=>console.log('Game+Relay on '+PORT));
