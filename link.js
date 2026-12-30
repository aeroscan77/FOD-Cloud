import http from 'node:http'
import udp from 'node:dgram'
import WebSocket,{WebSocketServer} from 'ws'
import {SerialPort} from 'serialport'
const [mode,arg]=process.argv.slice(2)
// MAVLink common.xml: message id -> [CRC_EXTRA, base length, max length].
// Permit only parameter reads and mission/fence/rally list and item reads.
const reads=new Map([[20,[214,20,20]],[21,[159,2,2]],[40,[230,4,5]],[43,[132,2,3]],[51,[196,4,5]]])
function allowed(b){
 if(b.length<8||![253,254].includes(b[0]))return false
 const v=b[0]===253,h=v?10:6,n=b[1]
 if(!n||b.length!==h+n+2||(v&&b[2]!==0))return false
 const id=v?b.readUIntLE(7,3):b[5],spec=reads.get(id)
 if(!spec||n>spec[2]||(!v&&n!==spec[1]))return false
 if(n>spec[1]&&b[h+spec[1]]>2)return false
 let crc=65535
 for(const x of [...b.subarray(1,-2),spec[0]]){
  let t=x^(crc&255)
  t^=(t<<4)&255
  crc=(crc>>8)^(t<<8)^(t<<3)^(t>>4)
 }
 return b.readUInt16LE(h+n)===crc
}

const env=process.env
const target=process.argv[4]||'127.0.0.1'
const direct=mode==='direct'
if(direct){
 const ip=target.split('.').map(Number)
 if(target!=='127.0.0.1'&&!(ip.length===4&&ip.join('.')===target&&ip[0]===100&&ip[1]>=64&&ip[1]<=127&&ip.every(n=>Number.isInteger(n)&&n>=0&&n<=255)))throw Error('Use localhost or the receiver Tailscale IPv4 address')
}
const local=direct||env.LOCAL_TEST==='1'
const token=role=>local?'test-'+role:env[role.toUpperCase()+'_KEY']
if(mode==='ports'){console.log(await SerialPort.list());process.exit()}
if(!['relay','source','ground','direct'].includes(mode))throw Error('Use direct COM3, relay, source COM3, ground or ports')
for(const role of mode==='relay'?['source','ground']:[mode]){
 if(!local&&!/^(?:[a-fA-F0-9]{64}|[A-Za-z0-9+/]{43}=)$/.test(token(role)))throw Error('Set '+role.toUpperCase()+'_KEY to a random 256-bit hex or base64 key')
}
if(mode==='relay'){
 if(token('source')===token('ground'))throw Error('Use separate keys')
 const server=http.createServer((req,res)=>res.end('FOD telemetry relay online - readback v2'))
 const wss=new WebSocketServer({noServer:true,maxPayload:4096})
 let source
 server.on('upgrade',(req,socket,head)=>{
  const role=['source','ground'].find(r=>req.url==='/'+r&&req.headers.authorization==='Bearer '+token(r))
  if(!role||req.headers.origin)return socket.destroy()
  wss.handleUpgrade(req,socket,head,ws=>{
   ws.on('error',()=>ws.terminate())
   ws.alive=true
   ws.on('pong',()=>ws.alive=true)
   if(role==='source'){source?.terminate();source=ws}
   ws.role=role
   ws.on('message',(data,binary)=>{
    if(role==='ground'){
     if(binary&&allowed(data)&&source?.readyState===1&&source.bufferedAmount<4096)source.send(data)
     return
    }
    if(ws!==source||!binary)return ws.terminate()
    for(const peer of wss.clients)if(peer.role==='ground'&&peer.readyState===1){
     if(peer.bufferedAmount>32768)peer.terminate()
     else peer.send(data)
    }
   })
  })
 })
 setInterval(()=>{for(const ws of wss.clients){
  if(!ws.alive)ws.terminate()
  else {ws.alive=false;ws.ping()}
 }},10000)
 server.on('error',err=>{
  console.error(local&&err.code==='EADDRINUSE'
   ? 'Port 18765 is busy. If the bridge is already running, use UDP 14550 or stop the first bridge with Ctrl+C before restarting.'
   : err.message)
  process.exit(1)
 })
 server.listen(local?18765:Number(env.PORT||8080),local?'127.0.0.1':'0.0.0.0',()=>{
  console.log('Relay ready')
  process.send?.('ready')
 })
}else{
 const url=local?'ws://127.0.0.1:18765':env.RELAY
 if(!local&&!/^wss:\/\/[\w.-]+(:\d+)?$/.test(url))throw Error('Set RELAY to wss://hostname without trailing slash')
 let link,count=0,last=0
 const out=mode==='ground'?udp.createSocket('udp4'):null
 let serial,requests=0,budget=100
 setInterval(()=>budget=100,1000)
 if(out){
  out.bind(0,'127.0.0.1')
  out.on('message',(b,r)=>{
   if(r.address!=='127.0.0.1'||r.port!==Number(arg||14550)||link?.readyState!==1)return
   while(b.length>=8){
    if(![253,254].includes(b[0]))return
    const size=b[1]+(b[0]===254?8:12+(b[2]&1)*13)
    const frame=b.subarray(0,size)
    if(allowed(frame)&&budget>0&&link.bufferedAmount<4096){budget--;link.send(frame);requests++}
    b=b.subarray(size)
   }
  })
 }
 function connect(){
  const ws=link=new WebSocket(url+'/'+mode,{headers:{Authorization:'Bearer '+token(mode)},handshakeTimeout:8000})
  let ping=Date.now()
  const timer=setInterval(()=>{if(Date.now()-ping>25000)ws.terminate()},5000)
  ws.on('ping',()=>ping=Date.now())
  ws.on('open',()=>console.log(mode,'connected'))
  ws.on('error',e=>console.error(e.message))
  ws.on('close',()=>{clearInterval(timer);console.log('Retrying');setTimeout(connect,3000)})
  if(mode==='source')ws.on('message',(data,binary)=>{
   if(binary&&allowed(data)&&serial?.isOpen&&serial.writableLength<4096&&budget>0){
    budget--;serial.write(data);requests++
   }
  })
  if(out)ws.on('message',data=>{out.send(data,Number(arg||14550),'127.0.0.1');count++;last=Date.now()})
 }
 if(direct){
  const socket=udp.createSocket('udp4')
  link={readyState:1,bufferedAmount:0,send:data=>socket.send(data,14550,target)}
  console.log('Sending UDP to',target,14550)
 }else connect()
 setInterval(()=>{console.log(mode,count,'frames in 5s',Date.now()-last>3000?'STALE':'live','read requests',requests);count=0;requests=0},5000)
 if(!out&&arg==='udp'){ 
  const input=udp.createSocket('udp4')
  input.on('message',data=>{if(link.readyState===1&&data.length<=4096&&link.bufferedAmount<32768){link.send(data);count++;last=Date.now()}})
  input.bind(17852,'127.0.0.1')
 }else if(!out){
  if(!arg)throw Error('Specify USB port')
  function open(){
   let buf=Buffer.alloc(0)
   const port=serial=new SerialPort({path:arg,baudRate:115200,autoOpen:false})
   port.on('error',e=>console.error(e.message))
   port.once('close',()=>setTimeout(open,3000))
   port.open(err=>{if(err){console.error(err.message);setTimeout(open,3000)}})
   port.on('data',chunk=>{
    buf=Buffer.concat([buf,chunk])
    while(buf.length>=3){
     if(buf[0]!==253&&buf[0]!==254){buf=buf.subarray(1);continue}
     const size=buf[1]+(buf[0]===254?8:12+(buf[2]&1)*13)
     if(buf.length<size)break
     if(link.readyState===1&&link.bufferedAmount<32768){link.send(buf.subarray(0,size));count++;last=Date.now()}
     buf=buf.subarray(size)
    }
   })
  }
  open()
 }
}





