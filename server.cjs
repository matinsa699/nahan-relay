// Private pilot: terminate TLS at the proxy. Never log bodies, tokens or paths.
const {WebSocketServer}=require('ws'),http=require('node:http'),crypto=require('node:crypto');
const valid=s=>typeof s==='string'&&/^[\w-]{43}$/.test(s);
const registrations=new Map(),rooms=new Map();
let db;
if(process.env.RING_DB){
  const {DatabaseSync}=require('node:sqlite');db=new DatabaseSync(process.env.RING_DB);
  db.exec('CREATE TABLE IF NOT EXISTS routes(route TEXT PRIMARY KEY,token TEXT NOT NULL)');
  for(const row of db.prepare('SELECT * FROM routes').all())registrations.set(row.route,row.token);
}
let messaging;
if(process.env.FCM_PROJECT){
  const admin=require('firebase-admin');
  admin.initializeApp({projectId:process.env.FCM_PROJECT,credential:admin.credential.applicationDefault()});
  messaging=admin.messaging();
}
async function send(g,kind){
  await messaging.send({token:g.token,data:{...g.data,kind},android:{priority:'high',ttl:45000}});
}
function finish(g,status){
  if(rooms.get(g.key)!==g)return;
  rooms.delete(g.key);clearTimeout(g.timer);
  if(g.token&&!g.paired)send(g,'cancel').catch(()=>{});
  for(const ws of g.peers){if(status&&ws.readyState===1)ws.send(status);ws.close();}
}
const server=http.createServer(async(req,res)=>{
  const done=code=>{res.writeHead(code);res.end();};
  if(req.method==='GET'&&req.url==='/health'){
    res.writeHead(200,{'Content-Type':'application/json','Cache-Control':'no-store'});
    return res.end(JSON.stringify({service:'nahan',economy:1,pushConfigured:!!messaging}));
  }
  if(req.method!=='POST'||req.headers['content-type']!=='application/json')return done(400);
  try{
    let body='';req.setEncoding('utf8');for await(const chunk of req){body+=chunk;if(body.length>4096)return done(413);}
    const {secret,token,id}=JSON.parse(body);
    if(req.url==='/register'&&valid(secret)&&typeof token==='string'&&token.length>10&&token.length<=2048){
      if(!messaging)return done(503);
      const route=crypto.createHash('sha256').update(secret).digest('base64url');
      if(registrations.size>=5000&&!registrations.has(route))return done(429);
      if(db)db.prepare('INSERT OR REPLACE INTO routes VALUES(?,?)').run(route,token);
      registrations.set(route,token);return done(204);
    }
    if(req.url==='/reject'&&valid(id)){
      const g=rooms.get('call:'+id);if(g&&!g.paired)finish(g,'declined');return done(204);
    }
    done(400);
  }catch{done(400);}
});
const wss=new WebSocketServer({server,maxPayload:65536,perMessageDeflate:false});
wss.on('connection',(ws,req)=>{
  ws.on('error',()=>ws.terminate());
  const match=/^\/(?:(dial|join|eco|accept)\/)?([\w-]{43})$/.exec(req.url);
  if(req.headers.origin!=='https://appassets.androidplatform.net'||!match||wss.clients.size>200)return ws.terminate();
  const [,mode,id]=match,eco=mode==='eco'||mode==='accept',key=(eco?'eco:':mode?'call:':'manual:')+id;
  let g=rooms.get(key);
  if((mode==='accept'&&!g)||(mode==='eco'&&g))return ws.terminate();
  if((mode==='join'&&!g?.token)||(mode==='dial'&&g)||g?.paired)return ws.terminate();
  if(!g){
    g={key,peers:[],paired:false};rooms.set(key,g);
    g.timer=setTimeout(()=>finish(g,'expired'),eco?120000:mode?45000:95000);
  }
  g.peers.push(ws);ws.alive=true;ws.on('pong',()=>ws.alive=true);
  ws.on('close',()=>finish(g));let count=0;
  ws.on('message',(data,binary)=>{
    if(binary||rooms.get(key)!==g)return ws.terminate();
    if(!g.paired){
      if(mode!=='dial'||g.token)return ws.terminate();
      try{
        const {route,ts,tag}=JSON.parse(data.toString());
        if(!valid(route)||!valid(tag)||typeof ts!=='string'||!/^\d{13}$/.test(ts)||Math.abs(Date.now()-Number(ts))>10000)throw Error();
        g.token=registrations.get(route);if(!g.token)return finish(g,'unavailable');
        g.data={route,ts,tag,id};
        send(g,'ring').then(()=>{if(rooms.get(key)===g&&!g.paired)ws.send('ringing');})
          .catch(()=>{if(!g.paired)finish(g,'unavailable');});
      }catch{finish(g,'unavailable');}return;
    }
    if(++count>2)return ws.terminate();
    for(const other of g.peers)if(other!==ws)other.send(data,{binary:false});
  });
  if(mode==='eco')ws.send('eco-ready');
  if(g.peers.length===2){clearTimeout(g.timer);g.paired=true;for(const peer of g.peers)peer.send('paired');}
});
setInterval(()=>{for(const peer of wss.clients){if(!peer.alive)peer.terminate();else{peer.alive=false;peer.ping();}}},25000).unref();
server.listen(Number(process.env.PORT||8787),process.env.MANAGED_TLS==='1'?'0.0.0.0':'127.0.0.1');
