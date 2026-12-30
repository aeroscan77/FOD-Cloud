import http from 'node:http'
import udp from 'node:dgram'
import WebSocket,{WebSocketServer} from 'ws'
import {SerialPort} from 'serialport'
const [mode,arg]=process.argv.slice(2)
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
 const server=http.createServer((req,res)=>res.end('FOD telemetry relay online'))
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
 function connect(){
  const ws=link=new WebSocket(url+'/'+mode,{headers:{Authorization:'Bearer '+token(mode)},handshakeTimeout:8000})
  let ping=Date.now()
  const timer=setInterval(()=>{if(Date.now()-ping>25000)ws.terminate()},5000)
  ws.on('ping',()=>ping=Date.now())
  ws.on('open',()=>console.log(mode,'connected'))
  ws.on('error',e=>console.error(e.message))
  ws.on('close',()=>{clearInterval(timer);console.log('Retrying');setTimeout(connect,3000)})
  if(out)ws.on('message',data=>{out.send(data,Number(arg||14550),'127.0.0.1');count++;last=Date.now()})
 }
 if(direct){
  const socket=udp.createSocket('udp4')
  link={readyState:1,bufferedAmount:0,send:data=>socket.send(data,14550,target)}
  console.log('Sending UDP to',target,14550)
 }else connect()
 setInterval(()=>{console.log(mode,count,'frames in 5s',Date.now()-last>3000?'STALE':'live');count=0},5000)
 if(!out&&arg==='udp'){ 
  const input=udp.createSocket('udp4')
  input.on('message',data=>{if(link.readyState===1&&data.length<=4096&&link.bufferedAmount<32768){link.send(data);count++;last=Date.now()}})
  input.bind(17852,'127.0.0.1')
 }else if(!out){
  if(!arg)throw Error('Specify USB port')
  function open(){
   let buf=Buffer.alloc(0)
   const port=new SerialPort({path:arg,baudRate:115200,autoOpen:false})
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




