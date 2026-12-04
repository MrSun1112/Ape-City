// Ape City multiplayer server: serves the game and relays presence/events between players in named rooms.
const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const PUB=path.join(__dirname,'public'),PORT=process.env.PORT||3000,ROOMS=new Map();let NID=1;
const srv=http.createServer((q,r)=>{const f=q.url.split('?')[0]==='/'?'index.html':null;
 if(!f){r.writeHead(404);return r.end('not found')}
 fs.readFile(path.join(PUB,f),(e,d)=>{if(e){r.writeHead(500);return r.end('error')}r.writeHead(200,{'content-type':'text/html; charset=utf-8'});r.end(d)})});
const wss=new WebSocketServer({server:srv,maxPayload:8192});
const room=n=>{let r=ROOMS.get(n);if(!r){r=new Map();ROOMS.set(n,r)}return r};
const send=(w,o)=>{if(w.readyState===1)w.send(JSON.stringify(o))};
wss.on('connection',ws=>{ws.id='p'+(NID++).toString(36)+Math.random().toString(36).slice(2,5);ws.rooms=new Set();ws.tok=20;ws.alive=true;
 ws.on('pong',()=>ws.alive=true);
 const tk=setInterval(()=>{ws.tok=Math.min(60,ws.tok+30/ 2)},500);
 ws.on('message',raw=>{let m;try{m=JSON.parse(raw)}catch(e){return}if(!m||typeof m.room!=='string'||!/^[a-z0-9_.-]{1,48}$/.test(m.room))return;
  if(m.t==='join'){const r=room(m.room);r.set(ws,{});ws.rooms.add(m.room);send(ws,{t:'peers',room:m.room,peers:[...r].filter(([w])=>w!==ws).map(([w,p])=>({peer:w.id,presence:p}))});return}
  if(!ws.rooms.has(m.room))return;if(--ws.tok<0)return;const r=room(m.room);
  if(m.t==='p'&&m.d&&typeof m.d==='object'){const p=r.get(ws);for(const k in m.d){if(k.length>16)continue;if(m.d[k]===null)delete p[k];else p[k]=m.d[k]}
   for(const [w] of r)if(w!==ws)send(w,{t:'p',room:m.room,peer:ws.id,d:m.d})}
  else if(m.t==='e'&&typeof m.topic==='string'&&m.topic.length<48){for(const [w] of r)if(w!==ws)send(w,{t:'e',room:m.room,peer:ws.id,topic:m.topic,data:m.data})}});
 ws.on('close',()=>{clearInterval(tk);for(const n of ws.rooms){const r=room(n);r.delete(ws);for(const [w] of r)send(w,{t:'l',room:n,peer:ws.id});if(!r.size)ROOMS.delete(n)}});
 ws.on('error',()=>{})});
setInterval(()=>{for(const w of wss.clients){if(!w.alive){w.terminate();continue}w.alive=false;try{w.ping()}catch(e){}}},20000);
srv.listen(PORT,()=>console.log('Ape City on '+PORT));
