'use strict';
const test=require('node:test');
const assert=require('node:assert/strict');
const express=require('express');
const jwt=require('jsonwebtoken');
const crypto=require('node:crypto');
const {createChatbotRouter,publicClientNetwork}=require('./chatbot');
const {MAX_SOURCES,MAX_TOTAL_CHUNKS}=require('../services/chatbotLimits');

const env={JWT_SECRET:'test-key-chatbot-not-real',GEMINI_API_KEY:'test-key'};
const token=(role='admin',id=1)=>jwt.sign({data:JSON.stringify({id,role})},env.JWT_SECRET,{algorithm:'HS256',expiresIn:'1h'});
const privateId='fe0b7a88-7eec-4f93-8552-6f1510b9f34e';
async function fixture({role='admin',publicMode='hidden',enabled=true,deleted=false,replayRows=null}={}){
  const calls=[];
  let settingsPrompt='PRIVATE ADMIN PROMPT';
  let publicDailyMessageLimit;
  const db={query:async(sql,params=[])=>{
    calls.push({sql,params});
    if(sql.includes('FROM user u JOIN role'))return[deleted?[]:[{id:1,role,enabled:'Y',deleted:'N'}]];
    if(sql.includes('FROM chatbot_settings'))return[[{id:1,enabled:enabled?1:0,public_mode:publicMode,allowed_roles:JSON.stringify(['admin','contentmanager']),system_prompt:settingsPrompt,revision:1,public_daily_message_limit:publicDailyMessageLimit}]];
    if(sql.startsWith('UPDATE chatbot_settings')){settingsPrompt=params[3];publicDailyMessageLimit=params[5]??publicDailyMessageLimit;return[{affectedRows:1}];}
    if(sql.startsWith('INSERT INTO chatbot_audit'))return[{affectedRows:1}];
    if(sql.includes('FROM role'))return[[{id:1,name:'admin'},{id:2,name:'beneficiary'},{id:3,name:'contentmanager'}]];
    if(sql.includes('FROM chatbot_conversation c')){
      const correct=crypto.createHmac('sha256',env.JWT_SECRET).update('user:1').digest('hex');
      if(params[0]===privateId&&params[1]===correct)return[[{id:privateId,owner_key:correct,title:'Mine',preview:'Hello',message_count:2}]];
      return[[]];
    }
    if(sql.includes('FROM chatbot_message'))return[replayRows||[{id:'m1',role:'assistant',content:'Hello',sources:'[]',status:'complete',model:'private-model',input_tokens:99}]];
    throw new Error(`Unexpected SQL: ${sql}`);
  }};
  db.getConnection=async()=>({query:db.query,beginTransaction:async()=>{},commit:async()=>{},rollback:async()=>{},release:()=>{}});
  const app=express();app.use(express.json());app.use('/api/chatbot',createChatbotRouter({pool:db,env}));
  const server=await new Promise(resolve=>{const listening=app.listen(0,'127.0.0.1',()=>resolve(listening));});
  const base=`http://127.0.0.1:${server.address().port}/api/chatbot`;
  return{calls,request:(path,options={})=>fetch(base+path,options),close:async()=>{server.closeAllConnections();await new Promise(resolve=>server.close(resolve));}};
}
test('public rollout is hidden and does not leak the secret prompt or role settings',async()=>{
  const f=await fixture();try{
    const response=await f.request('/config'),data=await response.json();assert.equal(response.status,200);assert.equal(data.visible,false);assert.equal(data.canChat,false);
    assert.equal(data.systemPrompt,undefined);assert.equal(data.allowedRoles,undefined);assert.equal(data.maxMessageChars,2000);
    const conversation=await f.request('/conversations');assert.equal(conversation.status,401);
  }finally{await f.close();}
});
test('public login-required mode exposes only the locked launcher',async()=>{
  const f=await fixture({publicMode:'login_required'});try{
    const data=await(await f.request('/config')).json();assert.equal(data.visible,true);assert.equal(data.requiresLogin,true);assert.equal(data.canChat,false);
  }finally{await f.close();}
});
test('enabled public mode exposes the launcher and daily quotas without a session',async()=>{
  const f=await fixture({publicMode:'enabled'});try{
    const data=await(await f.request('/config')).json();
    assert.equal(data.visible,true);
    assert.equal(data.canChat,true);
    assert.equal(data.requiresLogin,false);
    assert.equal(data.publicDailyMessageLimit,500);
    assert.equal(data.publicDailyMessagesPerIp,20);
    assert.equal(data.publicDailyConversationsPerIp,20);
  }finally{await f.close();}
});
test('client network is derived from a direct peer or a trusted loopback proxy',()=>{
  const request=(remoteAddress,realIp)=>({socket:{remoteAddress},headers:{'x-real-ip':realIp}});
  assert.equal(publicClientNetwork(request('::ffff:127.0.0.1','192.0.2.1')),'192.0.2.1');
  assert.equal(publicClientNetwork(request('192.0.2.1','198.51.100.1')),'192.0.2.1');
  assert.equal(publicClientNetwork(request('::1','2001:db8:0:1::5')),'2001:db8:0:1::/64');
  assert.equal(publicClientNetwork(request('::1','2001:db8:0:1:1000::8')),'2001:db8:0:1::/64');
  assert.equal(publicClientNetwork(request('::1','::ffff:192.0.2.1')),'192.0.2.1');
});
test('current database role wins over stale elevated JWT role',async()=>{
  const f=await fixture({role:'beneficiary'});try{
    const headers={Authorization:`Bearer ${token('admin')}`};
    const data=await(await f.request('/config',{headers})).json();assert.equal(data.visible,false);
    assert.equal((await f.request('/admin/settings',{headers})).status,403);
    assert.equal((await f.request('/conversations',{headers})).status,403);
  }finally{await f.close();}
});
test('disabled/deleted accounts and invalid JWTs cannot obtain config or admin access',async()=>{
  const f=await fixture({deleted:true});try{
    assert.equal((await f.request('/admin/settings',{headers:{Authorization:`Bearer ${token()}`}})).status,401);
    assert.equal((await f.request('/config',{headers:{Authorization:'Bearer broken'}})).status,401);
  }finally{await f.close();}
});
test('admin prompt is available only at admin endpoint; ordinary history omits audit metadata',async()=>{
  const f=await fixture();try{
    const headers={Authorization:`Bearer ${token()}`};
    const data=await(await f.request('/admin/settings',{headers})).json();assert.equal(data.systemPrompt,'PRIVATE ADMIN PROMPT');
    const history=await(await f.request(`/conversations/${privateId}`,{headers})).json();assert.equal(history.messages[0].content,'Hello');assert.equal(history.messages[0].model,undefined);
    assert.ok(f.calls.find(call=>call.sql.includes('AND c.owner_key=?')));
  }finally{await f.close();}
});
test('public users with valid random sessions cannot read another owner conversation',async()=>{
  const f=await fixture({publicMode:'enabled'});try{
    const headers={'X-Chatbot-Session':crypto.randomUUID()};
    assert.equal((await f.request(`/conversations/${privateId}`,{headers})).status,404);
    assert.equal((await f.request('/conversations',{headers:{'X-Chatbot-Session':'predictable'}})).status,400);
    assert.equal((await f.request(`/conversations/${privateId}`)).status,400);
    assert.equal((await f.request('/admin/settings',{headers})).status,403);
  }finally{await f.close();}
});
test('admin write validates all settings before SQL writes; public upload refused before body parsing',async()=>{
  const f=await fixture();try{
    assert.equal((await f.request('/admin/settings',{method:'PUT',headers:{Authorization:`Bearer ${token()}`,'Content-Type':'application/json'},body:JSON.stringify({enabled:true,publicMode:'surprise',allowedRoles:['admin'],systemPrompt:'test'})})).status,400);
    assert.equal((await f.request('/admin/sources',{method:'POST',headers:{'Content-Type':'application/pdf'},body:'invalid-file'})).status,403);
    assert.equal(f.calls.some(call=>call.sql.startsWith('UPDATE')),false);
  }finally{await f.close();}
});

test('admin accepts and preserves all 10000 prompt characters but rejects 10001 before writing',async()=>{
  const f=await fixture();try{
    const body={enabled:true,publicMode:'hidden',allowedRoles:['admin'],systemPrompt:'a'.repeat(9990)+'PROMPT_END'};
    const options={method:'PUT',headers:{Authorization:`Bearer ${token()}`,'Content-Type':'application/json'}};
    const accepted=await f.request('/admin/settings',{...options,body:JSON.stringify(body)});
    assert.equal(accepted.status,200);assert.equal((await accepted.json()).systemPrompt,body.systemPrompt);
    const updates=f.calls.filter(call=>call.sql.startsWith('UPDATE chatbot_settings'));
    assert.equal(updates.length,1);assert.equal(updates[0].params[3],body.systemPrompt);
    const rejected=await f.request('/admin/settings',{...options,body:JSON.stringify({...body,systemPrompt:body.systemPrompt+'a'})});
    assert.equal(rejected.status,400);
    assert.equal(f.calls.filter(call=>call.sql.startsWith('UPDATE chatbot_settings')).length,1);
  }finally{await f.close();}
});
test('only valid integers update the saved public daily budget and legacy saves preserve it',async()=>{
  const f=await fixture();
  const save=body=>f.request('/admin/settings',{method:'PUT',
    headers:{Authorization:`Bearer ${token()}`,'Content-Type':'application/json'},
    body:JSON.stringify({enabled:true,publicMode:'enabled',allowedRoles:['admin'],systemPrompt:'Style',...body})});
  try{
    const response=await save({publicDailyMessageLimit:275});
    assert.equal(response.status,200);
    assert.equal((await response.json()).publicDailyMessageLimit,275);
    assert.equal((await(await save({})).json()).publicDailyMessageLimit,275);
    for(const invalid of [null,0,-1,1.5,'25',100001]){
      assert.equal((await save({publicDailyMessageLimit:invalid})).status,400);
    }
    assert.equal(f.calls.filter(call=>call.sql.startsWith('UPDATE chatbot_settings')).length,2);
    const audits=f.calls.filter(call=>call.sql.startsWith('INSERT INTO chatbot_audit'));
    assert.equal(JSON.parse(audits[0].params[5]).publicDailyMessageLimit,275);
  }finally{await f.close();}
});
test('stable client request UUID replays saved pair without another provider or quota write',async()=>{
  const replayRows=[{id:'user-original',role:'user',content:'Hola',status:'complete',sources:[]},{id:'assistant-original',role:'assistant',content:'¡Hola!',status:'complete',sources:[]}];
  const f=await fixture({replayRows});try{
    const request={method:'POST',headers:{Authorization:`Bearer ${token()}`,'Content-Type':'application/json'},body:JSON.stringify({message:'Hola',locale:'es',clientRequestId:crypto.randomUUID()})};
    const response=await f.request(`/conversations/${privateId}/messages`,request),data=await response.json();
    assert.equal(response.status,200);assert.equal(data.userMessage.id,'user-original');assert.equal(data.assistantMessage.id,'assistant-original');
    assert.equal(f.calls.some(call=>/^(INSERT|UPDATE)/.test(call.sql)),false);
    const conflict=await f.request(`/conversations/${privateId}/messages`,{...request,body:JSON.stringify({...JSON.parse(request.body),message:'Different text'})});
    assert.equal(conflict.status,409);
  }finally{await f.close();}
});

test('anonymous daily budget is shared across networks and charged only before fresh provider work',async()=>{
  const sessions=[crypto.randomUUID(),crypto.randomUUID(),crypto.randomUUID()];
  const conversations=sessions.map(session=>({
    id:crypto.randomUUID(),
    owner_key:crypto.createHmac('sha256',env.JWT_SECRET).update(`guest:${session}`).digest('hex'),
    locale:'en',
    message_count:0
  }));
  const messages=[];
  const configuration={enabled:1,public_mode:'enabled',allowed_roles:'[]',public_daily_message_limit:2,revision:1};
  let providerCalls=0,usage=new Map();
  const query=async(sql,params=[])=>{
    if(sql.includes('FROM chatbot_settings'))return[[configuration]];
    if(sql.includes('FROM chatbot_conversation c'))return[conversations.filter(row=>row.id===params[0]&&row.owner_key===params[1])];
    if(sql.includes('FROM chatbot_message')){
      if(sql.includes('id IN'))return[messages.filter(row=>params.includes(row.id))];
      if(sql.includes('request_id=?'))return[messages.filter(row=>row.conversation_id===params[0]&&row.request_id===params[1])];
      return[[]];
    }
    if(sql.startsWith('UPDATE chatbot_conversation SET processing_token=?')){
      conversations.find(row=>row.id===params[1]).processing_token=params[0];
    }else if(sql.startsWith('SELECT processing_token')){
      return[[conversations.find(row=>row.id===params[0])]];
    }else if(sql.startsWith('INSERT INTO chatbot_usage')){
      const [key,day]=params;
      const bucket=`${key}:${day}`;
      if(!usage.has(bucket))usage.set(bucket,0);
    }else if(sql.startsWith('UPDATE chatbot_usage')){
      const [key,day,limit]=params;
      const bucket=`${key}:${day}`;
      if(usage.get(bucket)>=limit)return[{affectedRows:0}];
      usage.set(bucket,usage.get(bucket)+1);
    }else if(sql.startsWith('INSERT INTO chatbot_message')){
      const [id,conversation_id,content]=params;
      const assistant=sql.includes("'assistant'");
      messages.push({id,conversation_id,content,role:assistant?'assistant':'user',request_id:assistant?params[10]:params[3]});
    }
    return[{affectedRows:1}];
  };
  const pool={query,getConnection:async()=>{
    const before=new Map(usage);
    return{query,beginTransaction:async()=>{},commit:async()=>{},rollback:async()=>{usage=before;},release:()=>{}};
  }};
  const service={model:()=>null,answer:async()=>{
    providerCalls++;
    return{content:'Answer',status:'complete',model:null,sources:[]};
  }};
  const app=express();
  app.use(express.json());
  app.use(createChatbotRouter({pool,env,service}));
  const server=await new Promise(resolve=>{const listening=app.listen(0,'127.0.0.1',()=>resolve(listening));});
  const send=(index,clientRequestId,ip=`192.0.2.${index+1}`)=>fetch(`http://127.0.0.1:${server.address().port}/conversations/${conversations[index].id}/messages`,{
    method:'POST',headers:{'Content-Type':'application/json','X-Chatbot-Session':sessions[index],'X-Real-IP':ip},
    body:JSON.stringify({message:'Where is the next distribution?',clientRequestId})
  });
  try {
    const firstRequest=crypto.randomUUID();
    assert.equal((await send(0,firstRequest)).status,200);
    assert.equal((await send(1,crypto.randomUUID())).status,200);
    const rejected=await send(2,crypto.randomUUID());
    assert.equal(rejected.status,429);
    assert.equal((await rejected.json()).error,'chatbot_daily_limit');
    assert.ok(Number(rejected.headers.get('Retry-After'))>0);
    assert.deepEqual([...usage.values()].sort(),[1,1,2]);
    assert.equal((await send(0,firstRequest)).status,200);
    assert.equal(providerCalls,2);
    // Simulate an accepted message left without its answer after an interrupted attempt.
    messages.splice(messages.findIndex(row=>row.role==='assistant'&&row.request_id===firstRequest),1);
    assert.equal((await send(0,firstRequest)).status,429);
    assert.equal(providerCalls,2);
    assert.deepEqual([...usage.values()].sort(),[1,1,2]);
    configuration.public_daily_message_limit=3;
    assert.equal((await send(0,firstRequest)).status,200);
    assert.equal(providerCalls,3);
    assert.equal(messages.filter(row=>row.role==='user'&&row.request_id===firstRequest).length,1);
    configuration.public_daily_message_limit=10;
    const firstNetwork=crypto.createHmac('sha256',env.JWT_SECRET).update('ip:192.0.2.1').digest('hex');
    const day=new Date().toISOString().slice(0,10);
    usage.set(`${firstNetwork}:${day}`,20);
    assert.equal((await send(2,crypto.randomUUID(),'192.0.2.1')).status,429);
    assert.equal(providerCalls,3);
    assert.deepEqual([...usage.values()].sort((a,b)=>a-b),[1,3,20]);
  }finally{server.closeAllConnections();await new Promise(resolve=>server.close(resolve));}
});

async function sourceFixture({sourceCount=0,chunkCount=0,chunksPerSource=2,concurrentSourceCount,ingestWait}={}){
  const calls=[],sources=new Map();let ingestions=0,commits=0,rollbacks=0;
  const initialSourceCount=sourceCount,initialChunkCount=chunkCount;
  const query=async(sql,params=[])=>{
    calls.push({sql,params});
    if(sql.includes('FROM user u JOIN role'))return[[{id:1,role:'admin',enabled:'Y',deleted:'N'}]];
    if(sql.includes('FROM chatbot_settings'))return[[{id:1}]];
    if(sql.includes('COUNT(*) AS total FROM chatbot_source')){
      assert.match(sql,/status<>'deleted'/);
      return[[{total:sourceCount}]];
    }
    if(sql.includes('COUNT(*) AS total FROM chatbot_chunk'))return[[{total:chunkCount}]];
    if(sql.startsWith('INSERT INTO chatbot_source')){
      const [id,title,kind,url,filename,sha256,chunk_count,metadata]=params;
      sources.set(id,{id,title,kind,url,filename,sha256,chunk_count,metadata,enabled:1,status:'ready'});
      sourceCount++;return[{affectedRows:1}];
    }
    if(sql.startsWith('INSERT INTO chatbot_chunk')){chunkCount+=params[0].length;return[{affectedRows:params[0].length}];}
    if(sql.startsWith('INSERT INTO chatbot_search'))return[{affectedRows:params[2]-params[1]}];
    if(sql.startsWith('INSERT INTO chatbot_audit'))return[{affectedRows:1}];
    if(sql.includes('SELECT * FROM chatbot_source WHERE id=?'))return[[sources.get(params[0])]];
    if(sql.includes("SELECT * FROM chatbot_source WHERE status<>'deleted'")){
      return[[...Array.from({length:initialSourceCount},(_,i)=>({id:`existing-${i}`,title:`Reference ${i}`,enabled:1,status:'ready',chunk_count:1})),...sources.values()]];
    }
    throw new Error(`Unexpected SQL: ${sql}`);
  };
  const db={query,getConnection:async()=>({query,
    beginTransaction:async()=>{if(concurrentSourceCount!==undefined)sourceCount=concurrentSourceCount;},
    commit:async()=>{commits++;},
    rollback:async()=>{rollbacks++;sourceCount=concurrentSourceCount??initialSourceCount;chunkCount=initialChunkCount;sources.clear();},
    release:()=>{}
  })};
  const {ingestSource,uploadedFileKind}=require('../services/chatbotKnowledge');
  const knowledge={uploadedFileKind,ingestSource:async input=>{
    ingestions++;
    if(ingestWait)await ingestWait();
    const kind=input.file?uploadedFileKind(input.file):'url';
    if(kind==='text')return ingestSource(input,{embedder:async pieces=>pieces.map(()=>[.1,.2])});
    return{title:'Nutrition reference',kind,url:input.url,filename:input.file?.originalname,
      chunks:Array.from({length:chunksPerSource},(_,i)=>({text:`Nutrition passage ${i}`,embedding:[.1,.2]}))};
  }};
  const app=express();app.use(express.json());app.use('/api/chatbot',createChatbotRouter({pool:db,env,knowledge}));
  const server=await new Promise(resolve=>{const listening=app.listen(0,'127.0.0.1',()=>resolve(listening));});
  const base=`http://127.0.0.1:${server.address().port}/api/chatbot`;
  const headers={Authorization:`Bearer ${token()}`};
  return{calls,sources,stats:()=>({sourceCount,chunkCount,ingestions,commits,rollbacks}),
    list:()=>fetch(`${base}/admin/sources`,{headers}),
    reindex:id=>fetch(`${base}/admin/sources/${id}/reindex`,{method:'POST',headers}),
    create:(body={url:'https://www.cdc.gov/nutrition/'})=>fetch(`${base}/admin/sources`,{
      method:'POST',headers:body instanceof FormData?headers:{...headers,'Content-Type':'application/json'},
      body:body instanceof FormData?body:JSON.stringify(body)
    }),
    close:async()=>{server.closeAllConnections();await new Promise(resolve=>server.close(resolve));}
  };
}

test('source uploads pass the former 100 cap, 43 topics with 10 references, and 500 references',async()=>{
  for(const sourceCount of [100,429,500,1000,2000,MAX_SOURCES-1]){
    const f=await sourceFixture({sourceCount,chunkCount:25000,chunksPerSource:150});try{
      const response=await f.create(),data=await response.json();
      assert.equal(response.status,201,JSON.stringify(data));
      assert.equal(data.source.chunkCount,150);
      assert.equal(f.stats().sourceCount,sourceCount+1);
      assert.equal(f.stats().chunkCount,25150);
      assert.equal(f.stats().commits,1);
      assert.equal(f.calls.filter(call=>call.sql.startsWith('INSERT INTO chatbot_chunk')).length,2);
      assert.ok(f.calls.find(call=>call.sql.startsWith('INSERT INTO chatbot_audit')&&call.params[2]==='source_created'));
    }finally{await f.close();}
  }
});

test('PDF uploads use the same expanded capacity as URLs',async()=>{
  const f=await sourceFixture({sourceCount:500});try{
    const form=new FormData();form.append('file',new Blob(['%PDF-1.4 mocked extraction'],{type:'application/pdf'}),'reference.pdf');
    const response=await f.create(form),data=await response.json();
    assert.equal(response.status,201);assert.equal(data.source.kind,'pdf');
    assert.equal(data.source.filename,'reference.pdf');assert.equal(f.stats().sourceCount,501);
    const reindex=await f.reindex(data.source.id);
    assert.equal(reindex.status,400);assert.equal((await reindex.json()).error,'chatbot_pdf_reupload_required');
  }finally{await f.close();}
});

test('admin TXT uploads persist searchable chunks and require a new upload to reindex',async()=>{
  const f=await sourceFixture();
  try{
    for(const type of ['text/plain','application/octet-stream']){
      const form=new FormData();
      const reference='Guía aprobada para el equipo de Bienestar. El personal puede consultar los recursos del centro comunitario.';
      form.append('file',new Blob([reference],{type}),'guia.TXT');
      const response=await f.create(form);
      const {source}=await response.json();
      assert.equal(response.status,201);
      assert.equal(source.kind,'text');
      assert.equal(source.filename,'guia.TXT');
      assert.equal(source.url,null);
      assert.ok(f.calls.some(call=>call.sql.startsWith('INSERT INTO chatbot_chunk')&&call.params[0][0][2]===reference));
      assert.ok(f.calls.some(call=>call.sql.startsWith('INSERT INTO chatbot_search')&&call.params[0]===source.id));
      const reindex=await f.reindex(source.id);
      assert.equal(reindex.status,400);
      assert.equal((await reindex.json()).error,'chatbot_text_reupload_required');
    }
    const listing=await (await f.list()).json();
    assert.equal(listing.items.filter(source=>source.kind==='text').length,2);
    assert.equal(f.stats().ingestions,2);
  }finally{await f.close();}
});

test('incompatible TXT media types are rejected before ingestion and release their reservations',async()=>{
  const f=await sourceFixture();
  try{
    for(let i=0;i<3;i++){
      const form=new FormData();
      form.append('file',new Blob(['example'],{type:'image/png'}),'sample.txt');
      const response=await f.create(form);
      assert.equal(response.status,400);
      assert.equal((await response.json()).error,'chatbot_invalid_text');
    }
    assert.equal(f.stats().ingestions,0);
    assert.equal(f.stats().commits,0);
  }finally{await f.close();}
});

test('source list exposes server capacity and all references beyond 500',async()=>{
  const f=await sourceFixture({sourceCount:2000});try{
    const response=await f.list(),data=await response.json();
    assert.equal(response.status,200);assert.equal(data.items.length,2000);
    assert.equal(data.maxSources,10000);assert.equal(data.maxConcurrentImports,2);assert.equal(data.maxChunks,200000);
    assert.ok(data.items.some(source=>source.id==='existing-1999'));
  }finally{await f.close();}
});

test('full source capacity rejects before indexing and releases the upload reservation',async()=>{
  const f=await sourceFixture({sourceCount:MAX_SOURCES});try{
    for(let i=0;i<2;i++){
      const response=await f.create();assert.equal(response.status,400);
      assert.equal((await response.json()).error,'chatbot_source_limit');
    }
    assert.equal(f.stats().ingestions,0);assert.equal(f.stats().commits,0);
    assert.equal(f.calls.some(call=>call.sql.startsWith('INSERT')),false);
  }finally{await f.close();}
});

test('transaction rechecks capacity after a concurrent import fills the final slot',async()=>{
  const f=await sourceFixture({sourceCount:MAX_SOURCES-1,concurrentSourceCount:MAX_SOURCES});try{
    const response=await f.create();assert.equal(response.status,400);
    assert.equal((await response.json()).error,'chatbot_source_limit');
    assert.equal(f.stats().ingestions,1);assert.equal(f.stats().rollbacks,1);
    const lockIndex=f.calls.findIndex(call=>call.sql.includes('FOR UPDATE'));
    const countIndex=f.calls.findLastIndex(call=>call.sql.includes('COUNT(*) AS total FROM chatbot_source'));
    assert.ok(lockIndex>=0&&countIndex>lockIndex);
    assert.equal(f.calls.some(call=>call.sql.startsWith('INSERT')),false);
  }finally{await f.close();}
});

test('expanded chunk capacity accepts its boundary and rolls back overflow with a distinct error',async()=>{
  const allowed=await sourceFixture({sourceCount:550,chunkCount:MAX_TOTAL_CHUNKS-2});try{
    assert.equal((await allowed.create()).status,201);
    assert.equal(allowed.stats().chunkCount,MAX_TOTAL_CHUNKS);
  }finally{await allowed.close();}
  const full=await sourceFixture({sourceCount:550,chunkCount:MAX_TOTAL_CHUNKS-1});try{
    const response=await full.create();assert.equal(response.status,400);
    assert.equal((await response.json()).error,'chatbot_chunk_limit');
    assert.equal(full.stats().commits,0);assert.equal(full.stats().rollbacks,1);
    assert.equal(full.stats().sourceCount,550);assert.equal(full.stats().chunkCount,MAX_TOTAL_CHUNKS-1);
    assert.equal(full.sources.size,0);
  }finally{await full.close();}
});

test('rechecks every cited calendar row and the current health event publication and URL',async()=>{
  for(const revoked of [null,'calendar','health-event','slug']) {
    let processingToken;const messages=[];
    const reply={content:'Calendar overview',status:'complete',model:null,sources:[{id:'calendar:current',url:'/calendar',title:'Calendar'}],
      validationSources:[{id:'calendar:1'},{id:'calendar:2'},{id:'health-event:3',url:'/health-event/community'}],citationIds:['calendar:1','calendar:2','health-event:3']};
    let checked=[], answeredAudit;
    const query=async(sql,params=[])=>{
      if(sql.includes('FROM user u JOIN role'))return[[{id:1,role:'admin'}]];
      if(sql.includes('FROM chatbot_settings'))return[[{enabled:1,public_mode:'hidden',allowed_roles:'["admin"]',system_prompt:'Style',revision:1}]];
      if(sql.includes('FROM chatbot_conversation c'))return[[{id:privateId,message_count:messages.length,locale:'en'}]];
      if(sql.includes('FROM chatbot_message'))return[sql.includes('id IN')?messages:[]];
      if(sql.startsWith('UPDATE chatbot_conversation SET processing_token=?'))processingToken=params[0];
      if(sql.includes('SELECT processing_token'))return[[{processing_token:processingToken}]];
      if(sql.includes('FROM health_event he'))return [revoked==='health-event' ? [] : [{id:3,slug:revoked==='slug'?'changed':'community',end_date:'2099-10-31'}]];
      if(sql.startsWith('SELECT ce.id')){checked=params[0];return[revoked==='calendar'?[{id:1}]:[{id:1},{id:2}]];}
      if(sql.startsWith('INSERT INTO chatbot_audit')&&params[2]==='message_answered')answeredAudit=JSON.parse(params[5]);
      if(sql.startsWith('INSERT INTO chatbot_message')) {
        const assistant=sql.includes("'assistant'");
        messages.push({id:params[0],role:assistant?'assistant':'user',content:params[2],sources:assistant?params[3]:'[]',status:assistant?params[4]:'complete'});
      }
      return[{affectedRows:1}];
    };
    const connection={query,beginTransaction:async()=>{},commit:async()=>{},rollback:async()=>{},release:()=>{}};
    const app=express();app.use(express.json());
    app.use('/api/chatbot',createChatbotRouter({pool:{query,getConnection:async()=>connection},env,service:{answer:async({providerUsage})=>{
      providerUsage.decisionCache='hit';
      return reply;
    },model:()=>null}}));
    const server=await new Promise(resolve=>{const listening=app.listen(0,'127.0.0.1',()=>resolve(listening));});
    try {
      const response=await fetch(`http://127.0.0.1:${server.address().port}/api/chatbot/conversations/${privateId}/messages`,{
        method:'POST',headers:{Authorization:`Bearer ${token()}`,'Content-Type':'application/json'},
        body:JSON.stringify({message:'What are the upcoming distributions?',clientRequestId:crypto.randomUUID()})});
      const data=await response.json();
      assert.equal(response.status,200);
      if(!revoked || revoked==='calendar')assert.deepEqual(checked,[1,2]);
      assert.equal(data.assistantMessage.status,revoked?'no_context':'complete');
      assert.equal(data.assistantMessage.validationSources,undefined);
      assert.equal(data.assistantMessage.providerUsage,undefined);
      assert.deepEqual(answeredAudit.providerUsage,{version:1,calls:[],decisionCache:'hit'});
    } finally {server.closeAllConnections();await new Promise(resolve=>server.close(resolve));}
  }
});


test('two imports run together, a third is rejected, and slots are reusable after errors',async()=>{
  const waiting=[];
  const f=await sourceFixture({ingestWait:()=>new Promise((resolve,reject)=>waiting.push({resolve,reject}))});
  const waitFor=async count=>{for(let i=0;i<100&&waiting.length<count;i++)await new Promise(resolve=>setTimeout(resolve,10));assert.equal(waiting.length,count);};
  try {
    const first=f.create();await waitFor(1);
    const second=f.create();await waitFor(2);
    const third=await f.create();assert.equal(third.status,429);
    assert.equal((await third.json()).error,'chatbot_ingestion_busy');
    waiting[0].reject(Object.assign(new Error('invalid'),{code:'chatbot_invalid_source',status:400}));
    assert.equal((await first).status,400);
    const replacement=f.create();await waitFor(3);
    waiting[1].resolve();waiting[2].resolve();
    assert.equal((await second).status,201);assert.equal((await replacement).status,201);
    assert.equal(f.stats().commits,2);
    assert.equal(f.calls.filter(call=>call.sql.startsWith('INSERT INTO chatbot_search')).length,2);
  }finally{waiting.forEach(item=>item.resolve());await f.close();}
});
