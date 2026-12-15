import assert from 'node:assert/strict';
import readline from 'node:readline';
import Ajv from 'ajv/dist/2020.js';
import {Client} from '@modelcontextprotocol/sdk/client/index.js';

class NativeTransport {
 async start(){
  this.reader=readline.createInterface({input:process.stdin,crlfDelay:Infinity});
  this.reader.on('line',line=>{try{const data=JSON.parse(line);if(Array.isArray(data.result?.tools)){this.lastTools=data.result.tools;}this.onmessage?.(data);}catch(error){this.onerror?.(error);}});
  this.reader.on('close',()=>this.onclose?.());
 }
 async send(message){process.stdout.write(JSON.stringify(message)+'\n');}
 async close(){this.reader.close();process.stdin.pause();}
}
setTimeout(()=>{process.stderr.write('CONTRACT_FAILURE timeout\n');process.exit(124);},60000).unref();
const client=new Client({name:'desktop-sdk-contract',version:'1.32.2'},{capabilities:{}});
const transport=new NativeTransport();
try {
 await client.connect(transport);
 const list=await client.listTools();
 const ajv=new Ajv({strict:false});
 const invalid=[];
 for(const tool of list.tools){try{ajv.compile(tool.inputSchema);}catch(error){invalid.push({name:tool.name,error:error.message});}}
 if(invalid.length){
  process.stderr.write('CONTRACT_RESULT '+JSON.stringify({passed:false,server:client.getServerVersion(),toolCount:list.tools.length,invalid})+'\n');
  await client.close();process.exit(2);
 }
 assert.equal(list.tools.length,9);
 const call=async(name,args={})=>{
  const result=await client.callTool({name,arguments:args});
  assert(!result.isError,JSON.stringify(result.content));
  return JSON.parse(result.content[0].text);
 };
 const status=await call('herd_status');
 assert.equal(status.client_name,'desktop-sdk-contract');
 assert.equal(status.receiver_version,client.getServerVersion().version);
 if(process.argv.includes('--status-only')){
  process.stderr.write('CONTRACT_RESULT '+JSON.stringify({passed:true,server:client.getServerVersion(),toolCount:list.tools.length,validSchemas:true,statusClient:status.client_name,address:status.address})+'\n');
  await client.close();process.exit(0);
 }
 const sent=await call('herd_send',{to:status.address,body:'Official SDK Desktop contract marker'});
 const received=await call('herd_wait');assert.equal(received.work.id,sent.id);
 const reply=await call('herd_reply',{id:sent.id,body:'Official SDK Desktop contract reply'});
 const stored=await call('herd_read',{id:reply.id});assert.equal(stored.parent_id,sent.id);
 process.stderr.write('CONTRACT_RESULT '+JSON.stringify({passed:true,server:client.getServerVersion(),toolCount:list.tools.length,validSchemas:true,statusClient:status.client_name,sendReceiveReply:true})+'\n');
 await client.close();process.exit(0);
} catch(error){
 const issues=error.issues;
 if(Array.isArray(issues) && issues.length && issues.every(issue=>issue.path?.[0]==='tools' && issue.path?.[2]==='inputSchema' && issue.path?.[3]==='required' && issue.expected==='array')){
  const invalid=issues.map(issue=>({name:transport.lastTools?.[issue.path[1]]?.name,error:issue.message}));
  process.stderr.write('CONTRACT_RESULT '+JSON.stringify({passed:false,phase:'tools/list',officialSdkRejected:true,server:client.getServerVersion(),invalid})+'\n');
  await client.close();process.exit(2);
 }
 process.stderr.write('CONTRACT_FAILURE '+error.stack+'\n');await client.close().catch(()=>{});process.exit(1);
}
