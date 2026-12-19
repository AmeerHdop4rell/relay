// Stickman relay server — no dependencies. Run: node server.js
const http=require('http'),crypto=require('crypto');
const PORT=process.env.PORT||8080;
const subs=new Map(); // topic -> Set(client)
const clients=new Set();
const server=http.createServer((q,r)=>{r.writeHead(200,{'content-type':'text/plain'});r.end('stickman relay ok')});
const GUID='258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function frame(op,buf){const l=buf.length;let h;
 if(l<126)h=Buffer.from([0x80|op,l]);
 else if(l<65536){h=Buffer.alloc(4);h[0]=0x80|op;h[1]=126;h.writeUInt16BE(l,2)}
 else{h=Buffer.alloc(10);h[0]=0x80|op;h[1]=127;h.writeBigUInt64BE(BigInt(l),2)}
 return Buffer.concat([h,buf])}
function send(c,o){if(!c.sock.destroyed)c.sock.write(frame(1,Buffer.from(JSON.stringify(o))))}
function deliver(topic,payload,from){const s=subs.get(topic);if(!s)return;const f=frame(1,Buffer.from(JSON.stringify({op:'msg',topic,payload})));
 for(const c of s)if(c!==from&&!c.sock.destroyed)c.sock.write(f)}
function handle(c,txt){let m;try{m=JSON.parse(txt)}catch(e){return}if(!m)return;
 if(m.op==='sub'&&Array.isArray(m.topics)){for(const t of m.topics.slice(0,20)){if(typeof t!=='string'||!t.startsWith('stsn1/')||t.length>80)continue;
   if(!subs.has(t))subs.set(t,new Set());subs.get(t).add(c);c.topics.add(t)}}
 else if(m.op==='pub'){if(typeof m.topic!=='string'||!m.topic.startsWith('stsn1/')||typeof m.payload!=='string'||m.payload.length>4000)return;deliver(m.topic,m.payload,c)}
 else if(m.op==='will'){if(typeof m.topic==='string'&&m.topic.startsWith('stsn1/')&&typeof m.payload==='string'&&m.payload.length<=1000)c.will={topic:m.topic,payload:m.payload}}
 else if(m.op==='nowill')c.will=null}
function cleanup(c){if(!clients.delete(c))return;
 for(const t of c.topics){const s=subs.get(t);if(s){s.delete(c);if(!s.size)subs.delete(t)}}
 if(c.will){const w=c.will;c.will=null;deliver(w.topic,w.payload,c)}}
function parse(c){
 while(c.buf.length>=2){
  const b0=c.buf[0],b1=c.buf[1],fin=b0&128,op=b0&15,masked=b1&128;let len=b1&127,off=2;
  if(len===126){if(c.buf.length<4)return;len=c.buf.readUInt16BE(2);off=4}
  else if(len===127){if(c.buf.length<10)return;len=Number(c.buf.readBigUInt64BE(2));off=10}
  if(len>65536){c.sock.destroy();return}
  const need=off+(masked?4:0)+len;if(c.buf.length<need)return;
  let p=c.buf.subarray(off+(masked?4:0),need);
  if(masked){const mk=c.buf.subarray(off,off+4);p=Buffer.from(p);for(let i=0;i<p.length;i++)p[i]^=mk[i&3]}
  c.buf=c.buf.subarray(need);
  if(op===8){c.sock.end(frame(8,Buffer.alloc(0)));return}
  if(op===9){c.sock.write(frame(10,p));continue}
  if(op===10)continue;
  if(op===0||op===1){if(op===1)c.frag=[p];else c.frag.push(p);if(fin){const t=Buffer.concat(c.frag).toString();c.frag=[];handle(c,t)}}}}
server.on('upgrade',(req,sock)=>{
 const key=req.headers['sec-websocket-key'];if(!key){sock.destroy();return}
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+crypto.createHash('sha1').update(key+GUID).digest('base64')+'\r\n\r\n');
 sock.setNoDelay(true);
 const c={sock,topics:new Set(),will:null,buf:Buffer.alloc(0),frag:[]};clients.add(c);
 sock.on('data',d=>{c.buf=Buffer.concat([c.buf,d]);parse(c)});
 sock.on('close',()=>cleanup(c));sock.on('error',()=>sock.destroy())});
setInterval(()=>{for(const c of clients)if(!c.sock.destroyed)c.sock.write(frame(9,Buffer.alloc(0)))},20000);
server.listen(PORT,()=>console.log('relay listening on',PORT));
