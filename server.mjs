// SPDX-License-Identifier: AGPL-3.0-only
import {createServer} from 'node:http';
import {createHash,timingSafeEqual} from 'node:crypto';
import {readFileSync,lstatSync} from 'node:fs';
import {execFileSync} from 'node:child_process';
import {fileURLToPath} from 'node:url';
import {Readable} from 'node:stream';
import {pipeline} from 'node:stream/promises';

const root=fileURLToPath(new URL('.',import.meta.url));
const files=['server.mjs','test.mjs','README.md','LICENSE','NOTICE','package.json','.gitignore'];
const maxInput=16*1024*1024;
const hash=value=>createHash('sha256').update(value).digest();
function integer(value,max){
  const n=Number(value);
  if(!Number.isSafeInteger(n)||n<1||n>max)throw Error('Недопустимый числовой параметр');
  return n;
}
export function config(env=process.env){
  const key=env.BRIDGE_API_KEY, upstreamKey=env.ZAI_API_KEY;
  if(!/^[\x21-\x7e]{32,512}$/.test(key||'') || !/^[\x21-\x7e]{1,2048}$/.test(upstreamKey||'') || key===upstreamKey)
    throw Error('Укажите разные BRIDGE_API_KEY (от 32 символов) и ZAI_API_KEY');
  const raw=env.ZAI_BASE_URL || 'https://api.z.ai/api/paas/v4';
  if(!URL.canParse(raw))throw Error('Проверьте ZAI_BASE_URL');
  const url=new URL(raw);
  if(url.username||url.password||/[?#\\\s]/.test(raw)||
     !(url.protocol==='https:' || (url.protocol==='http:' && ['localhost','127.0.0.1','[::1]'].includes(url.hostname))))
    throw Error('Для внешнего API нужен HTTPS без параметров и данных доступа');
  const ids=new Set((env.BRIDGE_MODELS||'').split(',').map(s=>s.trim()));
  if(ids.size>100 || [...ids].some(id=>!/^[\w][\w.:\-\/]{0,255}$/.test(id)||id.includes('..')||id.endsWith('/')))
    throw Error('Укажите BRIDGE_MODELS через запятую');
  return {port:integer(env.BRIDGE_PORT??18473,65535),keyHash:hash('Bearer '+key),
    upstreamKey,endpoint:url.href.replace(/\/$/,'')+'/chat/completions',
    timeout:integer(env.BRIDGE_TIMEOUT_MS??120000,600000),
    limit:integer(env.BRIDGE_CONCURRENCY??4,64),ids};
}
function sources(){
  // Список фиксирован. Файлы конфигурации и сама рабочая папка не архивируются.
  for(const name of files)if(!lstatSync(root+name).isFile())throw Error('Недоступен исходный файл '+name);
  return execFileSync('tar',['-czf','-',...files],{cwd:root,env:{PATH:process.env.PATH,COPYFILE_DISABLE:'1'}});
}
const model=id=>({id,object:'model',created:0,owned_by:'upstream'});
function send(res,status,value,type='application/json; charset=utf-8'){
  res.writeHead(status,{'Content-Type':type});
  res.end(Buffer.isBuffer(value)?value:JSON.stringify(value));
}
function error(res,status,code){
  send(res,status,{error:{message:code,type:status>=500?'server_error':'invalid_request_error',code}});
}
export function bridge(cfg=config(),fetchImpl=fetch){
  const archive=sources(), license=readFileSync(root+'LICENSE');
  let active=0;
  const server=createServer({requestTimeout:30000,headersTimeout:10000},async(req,res)=>{
    res.setHeader('Link','</source>; rel="source", </license>; rel="license"');
    res.setHeader('Cache-Control','no-store');
    res.setHeader('X-Content-Type-Options','nosniff');
    const path=req.url.split('?')[0], get=req.method==='GET';
    if(get && path==='/health')return send(res,200,{status:'ok',source:'/source',license:'/license'});
    if(get && path==='/license')return send(res,200,license,'text/plain; charset=utf-8');
    if(get && path==='/source'){
      res.setHeader('Content-Disposition','attachment; filename="zcode-bridge.tar.gz"');
      return send(res,200,archive,'application/gzip');
    }
    const token=req.headers.authorization || '';
    if(!timingSafeEqual(hash(token),cfg.keyHash)){
      res.setHeader('WWW-Authenticate','Bearer');
      return error(res,401,'invalid_api_key');
    }
    if(get && path==='/v1/models')return send(res,200,{object:'list',data:[...cfg.ids].map(model)});
    if(get && path.startsWith('/v1/models/')){
      let id;
      try{id=decodeURIComponent(path.slice('/v1/models/'.length));}catch{}
      return cfg.ids.has(id)?send(res,200,model(id)):error(res,404,'model_not_found');
    }
    if(req.method!=='POST'||path!=='/v1/chat/completions')return error(res,404,'not_found');
    if(!/^application\/json(?:\s*;|$)/i.test(req.headers['content-type']||''))return error(res,415,'expected_json');
    if(active>=cfg.limit)return error(res,429,'busy');
    if(Number(req.headers['content-length'])>maxInput)return error(res,413,'body_too_large');
    active++;
    const abort=new AbortController();
    res.once('close',()=>abort.abort());
    try{
      const data=[];
      let n=0,body;
      for await(const buf of req){
        if((n+=buf.length)>maxInput)return error(res,413,'body_too_large');
        data.push(buf);
      }
      try{body=JSON.parse(Buffer.concat(data).toString('utf8'));}catch{return error(res,400,'invalid_json');}
      if(!cfg.ids.has(body?.model))return error(res,404,'model_not_found');
      if(!Array.isArray(body.messages)||!body.messages.length||
         (body.stream!==undefined && typeof body.stream!=='boolean'))return error(res,400,'invalid_request');
      // Адрес, заголовки и ключ поставщика задаёт только оператор сервера.
      const response=await fetchImpl(cfg.endpoint,{method:'POST',redirect:'error',
        signal:AbortSignal.any([abort.signal,AbortSignal.timeout(cfg.timeout)]),
        headers:{authorization:'Bearer '+cfg.upstreamKey,'content-type':'application/json'},
        body:JSON.stringify(body)});
      const type=body.stream?'text/event-stream':'application/json';
      if(!response.ok || !response.body || response.headers.get('content-type')?.split(';')[0].trim().toLowerCase()!==type){
        await response.body?.cancel();
        return error(res,[400,401,403,404,413,422,429,503].includes(response.status)?response.status:502,'upstream_error');
      }
      res.writeHead(200,{'Content-Type':type+'; charset=utf-8','X-Accel-Buffering':'no'});
      await pipeline(Readable.fromWeb(response.body),res);
    }catch(err){
      if(res.headersSent || res.destroyed)res.destroy();
      else error(res,err?.name==='TimeoutError'?504:502,'upstream_unavailable');
    }finally{active--;}
  });
  return server;
}
if(import.meta.main || process.argv[1]===fileURLToPath(import.meta.url)){
  const cfg=config();
  const app=bridge(cfg);
  app.listen(cfg.port,'127.0.0.1',()=>console.log('http://127.0.0.1:'+cfg.port+'/v1   AGPLv3   /source   /license'));
  for(const signal of ['SIGINT','SIGTERM'])process.once(signal,()=>app.close());
}
