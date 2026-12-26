// SPDX-License-Identifier: AGPL-3.0-only
import test from 'node:test';
import assert from 'node:assert/strict';
import {createServer} from 'node:http';
import {execFileSync} from 'node:child_process';
import {randomBytes} from 'node:crypto';
import {bridge,config} from './server.mjs';

const env={BRIDGE_API_KEY:randomBytes(32).toString('hex'),ZAI_API_KEY:randomBytes(32).toString('hex'),BRIDGE_MODELS:'alpha,group/vision'};
const headers={authorization:'Bearer '+env.BRIDGE_API_KEY,'content-type':'application/json'};
const body={model:'alpha',messages:[{role:'user',content:'Тест'}]};

async function serve(t,server){
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  t.after(()=>{server.closeAllConnections();server.close();});
  return 'http://127.0.0.1:'+server.address().port;
}
async function fixture(t,handler,extra={}){
  const upstream=await serve(t,createServer(handler));
  const base=await serve(t,bridge(config({...env,ZAI_BASE_URL:upstream+'/v1',...extra})));
  return {base,post:(value=body)=>fetch(base+'/v1/chat/completions',{method:'POST',headers,body:JSON.stringify(value)})};
}

test('Для клиента и поставщика нужны разные ключи. Открытый HTTP только локально',()=>{
  for(const settings of [{BRIDGE_API_KEY:'short'},{ZAI_API_KEY:env.BRIDGE_API_KEY},{BRIDGE_MODELS:''},
    {ZAI_BASE_URL:'https://me:pass@host.invalid/'},{ZAI_BASE_URL:'http://api.example.org'},{BRIDGE_PORT:0}])
    assert.throws(()=>config({...env,...settings}));
});
test('Без авторизации доступны только состояние, лицензия и исходники',async t=>{
  const {base}=await fixture(t,()=>assert.fail());
  const health=await fetch(base+'/health');
  assert.equal((await health.json()).source,'/source');
  assert.match(await (await fetch(base+'/license')).text(),/GNU AFFERO/);
  const bytes=Buffer.from(await (await fetch(base+'/source')).arrayBuffer());
  const files=execFileSync('tar',['-tzf','-'],{input:bytes}).toString().trim().split('\n');
  assert.deepEqual(files.sort(),['server.mjs','test.mjs','LICENSE','NOTICE','README.md','package.json','.gitignore'].sort());
  assert.equal((await fetch(base+'/v1/models')).status,401);
  assert.equal((await fetch(base+'/v1/models',{headers:{authorization:'Bearer '+env.ZAI_API_KEY}})).status,401);
  const result=await fetch(base+'/v1/models',{headers});
  assert.match(result.headers.get('link'),/source/);
  assert.deepEqual((await result.json()).data.map(x=>x.id),['alpha','group/vision']);
  assert.equal((await (await fetch(base+'/v1/models/group%2Fvision',{headers})).json()).id,'group/vision');
});
test('Инструменты, JSON, изображение и разделение ключей',async t=>{
  const value={...body,messages:[{role:'user',content:[{type:'image_url',image_url:{url:'data:image/png;base64,AQ=='}}]}],
    tools:[{type:'function',function:{name:'lookup',parameters:{type:'object',properties:{}}}}],
    response_format:{type:'json_object'}};
  const {post}=await fixture(t,async(req,res)=>{
    assert.equal(req.url,'/v1/chat/completions');
    assert.equal(req.headers.authorization,'Bearer '+env.ZAI_API_KEY);
    let data='';for await(const chunk of req)data+=chunk;
    assert.deepEqual(JSON.parse(data),value);
    res.writeHead(200,{'content-type':'application/json'}).end('{"choices":[{"message":{"tool_calls":[]}}]}');
  });
  assert.deepEqual((await (await post(value)).json()).choices[0].message.tool_calls,[]);
});
test('Поток передаётся до окончания генерации',async t=>{
  let finish;
  const {post}=await fixture(t,(req,res)=>{
    res.writeHead(200,{'content-type':'text/event-stream; charset=utf-8'});
    finish=()=>res.end('data: [DONE]\n\n');
    res.write('data: {"choices":[]}\n\n');
  });
  const reader=(await post({...body,stream:true})).body.getReader();
  assert.match(new TextDecoder().decode((await reader.read()).value),/choices/);
  finish();
  assert.match(new TextDecoder().decode((await reader.read()).value),/DONE/);
  assert.equal((await reader.read()).done,true);
});
test('Ошибки не раскрывают секреты и не приводят к повторному запросу',async t=>{
  let calls=0;
  const {post,base}=await fixture(t,(req,res)=>{
    calls++;
    res.writeHead(429,{'content-type':'text/plain'}).end(env.ZAI_API_KEY);
  });
  assert.equal((await post({...body,model:'other'})).status,404);
  assert.equal((await post({...body,messages:[]})).status,400);
  assert.equal((await fetch(base+'/v1/chat/completions',{method:'POST',headers,body:'{'})).status,400);
  const res=await post();
  assert.equal(res.status,429);
  assert.equal((await res.text()).includes(env.ZAI_API_KEY),false);
  assert.equal(calls,1);
});
test('Переадресации запрещены, ожидание ограничено',async t=>{
  const {post}=await fixture(t,(req,res)=>res.writeHead(307,{location:'/other'}).end());
  assert.equal((await post()).status,502);
  const slow=await fixture(t,()=>{},{BRIDGE_TIMEOUT_MS:80});
  assert.equal((await slow.post()).status,504);
});
