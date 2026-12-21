// npm i ws  →  node server.js  (Node 18+)
const http=require('http'),fs=require('fs'),crypto=require('crypto'),{WebSocketServer}=require('ws');
const server=http.createServer((q,r)=>{
 const file=fs.existsSync(__dirname+'/index.html')?'/index.html':'/Шахи (1).html';
 fs.readFile(__dirname+file,(e,d)=>{
  r.writeHead(e?404:200,{'content-type':'text/html; charset=utf-8'});r.end(e?'not found':d)});
});
const wss=new WebSocketServer({server,maxPayload:2048}),rooms=new Map();
const id=n=>crypto.randomBytes(n).toString('hex');
const send=(ws,o)=>ws?.readyState===1&&ws.send(JSON.stringify(o));
const started=g=>g.players.every(p=>p.token);
function clock(g){
 const c=[...g.clock];
 if(g.time&&g.moves.length&&!g.result)c[g.moves.length%2]=Math.max(0,c[g.moves.length%2]-(Date.now()-g.last));
 return c;
}
function sync(g){
 g.used=Date.now();
 g.players.forEach((p,i)=>send(p.ws,{t:'state',color:'wb'[i],no:g.no,started:started(g),moves:g.moves,fen:g.fen,
  time:g.time,inc:g.inc,clock:clock(g),result:g.result,draw:g.draw,rematch:g.rematch}));
}
function finish(g,text,res){clearTimeout(g.timer);g.clock=clock(g);g.result={text,res};g.draw=null;sync(g)}
function flag(g){
 const s=g.moves.length%2,pieces=g.fen.split(' ')[0].replace(/[^a-z]/gi,'');
 const bare=[...pieces].filter(c=>(c===c.toUpperCase())===(s===1)).length===1;
 finish(g,(s?'У чорних':'У білих')+' закінчився час. '+(bare?'Нічия':'Перемогли '+(s?'білі':'чорні')),bare?'½–½':s?'1–0':'0–1');
}
const fresh=g=>Object.assign(g,{moves:[],fen:'',clock:[g.time,g.time],last:0,result:null,draw:null,rematch:null});
wss.on('connection',ws=>{
 let g,p;
 ws.alive=true;ws.on('pong',()=>ws.alive=true);
 const enter=(room,i)=>{p=g.players[i];p.token||=id(16);p.ws?.close(4000);p.ws=ws;
  send(ws,{t:'joined',room,token:p.token});sync(g)};
 ws.on('message',raw=>{
  let d;try{d=JSON.parse(raw)}catch{return}
  if(!d)return;
  if(d.t==='create'&&!g){
   if(rooms.size>5000)return send(ws,{t:'error',text:'Сервер переповнений'});
   const room=id(5),ok=v=>Number.isFinite(v)&&v>=0&&v<=36e5;
   g=fresh({no:1,time:ok(d.time)?d.time:0,inc:ok(d.inc)?d.inc:0,players:[{},{}]});rooms.set(room,g);
   return enter(room,d.color==='w'?0:d.color==='b'?1:crypto.randomInt(2));
  }
  if(d.t==='join'&&!g){
   g=rooms.get(d.room);
   if(!g)return send(ws,{t:'error',text:'Кімнату не знайдено'});
   let i=g.players.findIndex(x=>x.token&&x.token===d.token);
   if(i<0)i=g.players.findIndex(x=>!x.token);
   if(i<0){g=null;return send(ws,{t:'error',text:'У кімнаті вже є двоє гравців'})}
   return enter(d.room,i);
  }
  if(!g||!p||!started(g))return;
  const i=g.players.indexOf(p),me='wb'[i],other=g.players[1-i];
  if(d.t==='move'&&!g.result){
   const sq=v=>Number.isInteger(v)&&v>=0&&v<64;
   // захист від подвійного ходу: черга і номер півходу
   if(g.moves.length%2!==i||d.ply!==g.moves.length||!sq(d.m?.f)||!sq(d.m?.t))return sync(g);
   const c=clock(g);if(g.time&&c[i]<=0)return flag(g);
   if(g.moves.length)c[i]+=g.inc;
   clearTimeout(g.timer);g.clock=c;g.last=Date.now();
   g.moves.push({f:d.m.f,t:d.m.t,pr:['q','r','b','n'].includes(d.m.pr)?d.m.pr:undefined});
   g.fen=String(d.fen);if(g.draw&&g.draw!==me)g.draw=null;
   if(d.end&&['1–0','0–1','½–½'].includes(d.end.res))return finish(g,String(d.end.text).slice(0,80),d.end.res);
   if(g.time)g.timer=setTimeout(flag,c[1-i],g);
   sync(g);
  }else if(d.t==='resign'&&!g.result){
   finish(g,(i?'Чорні':'Білі')+' здалися',i?'1–0':'0–1');
  }else if((d.t==='draw'&&!g.result)||(d.t==='rematch'&&g.result)){
   const k=d.t;
   if(d.ok===false){g[k]=null;send(other.ws,{t:'note',text:'Друг відхилив пропозицію.'});return send(ws,{t:'note',text:'Відхилено.'})}
   if(!g[k]||g[k]===me){g[k]=me;return sync(g)}
   if(k==='draw')return finish(g,'Нічия за згодою','½–½');
   g.players.reverse();g.no++;fresh(g);sync(g); // реванш: кольори міняються
  }
 });
 ws.on('close',()=>{if(p?.ws===ws)p.ws=null});
});
setInterval(()=>{
 wss.clients.forEach(ws=>{if(!ws.alive)return ws.terminate();ws.alive=false;ws.ping()});
 for(const[k,g]of rooms)if(Date.now()-g.used>864e5){clearTimeout(g.timer);rooms.delete(k)}
},30000);
server.listen(process.env.PORT||8080);
