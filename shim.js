/* Salon Defteri – bağımsız sürüm: Claude yerine telefonda çalışan depolama ve yapay zekâ köprüsü */
(function(){
const DBN="salon-defteri",ST="kv",AS="blob";
let idb=null;
function open(){if(idb)return idb;idb=new Promise((ok,no)=>{const r=indexedDB.open(DBN,1);r.onupgradeneeded=()=>{const d=r.result;if(!d.objectStoreNames.contains(ST))d.createObjectStore(ST);if(!d.objectStoreNames.contains(AS))d.createObjectStore(AS)};r.onsuccess=()=>ok(r.result);r.onerror=()=>no(r.error)});return idb}
async function tx(store,mode,fn){const d=await open();return new Promise((ok,no)=>{const t=d.transaction(store,mode),s=t.objectStore(store);let out;const q=fn(s);if(q)q.onsuccess=()=>{out=q.result};t.oncomplete=()=>ok(out);t.onerror=()=>no(t.error);t.onabort=()=>no(t.error)})}
const clone=o=>JSON.parse(JSON.stringify(o));
function collection(path){const pre=path.replace(/\/$/,"")+"/";
 return{
  async get(){const d=await open();return new Promise((ok,no)=>{const t=d.transaction(ST,"readonly"),s=t.objectStore(ST),docs=[];const r=s.openCursor();
   r.onsuccess=()=>{const c=r.result;if(c){const k=String(c.key);if(k.startsWith(pre)&&!k.slice(pre.length).includes("/")){const v=c.value,id=k.slice(pre.length);docs.push({id,data:()=>v})}c.continue()}else ok({docs})};r.onerror=()=>no(r.error)})},
  doc(id){const key=pre+id;return{
   set:v=>tx(ST,"readwrite",s=>s.put(clone(v),key)),
   delete:()=>tx(ST,"readwrite",s=>s.delete(key)),
   async get(){const v=await tx(ST,"readonly",s=>s.get(key));return{exists:v!==undefined,id,data:()=>v}}}}}}
/* dosyalar (fotoğraf, rapor) */
const URLS={};
window.BU=id=>URLS[id]||"data:image/gif;base64,R0lGODlhAQABAAAAACH5BAEKAAEALAAAAAABAAEAAAICTAEAOw==";
const blobsReady=(async()=>{try{const d=await open();await new Promise(ok=>{const t=d.transaction(AS,"readonly"),r=t.objectStore(AS).openCursor();r.onsuccess=()=>{const c=r.result;if(c){URLS[c.key]=URL.createObjectURL(c.value);c.continue()}else ok()};r.onerror=()=>ok()})}catch(e){}})();
const assets={
 async upload(blob,o){const id="a-"+Date.now()+"-"+Math.random().toString(36).slice(2,7);const b=blob instanceof Blob?blob:new Blob([blob],{type:o?.type||""});await tx(AS,"readwrite",s=>s.put(b,id));URLS[id]=URL.createObjectURL(b);return{id}},
 async put(id,b){await tx(AS,"readwrite",s=>s.put(b,id));if(URLS[id])URL.revokeObjectURL(URLS[id]);URLS[id]=URL.createObjectURL(b)},
 async delete(id){await tx(AS,"readwrite",s=>s.delete(id));if(URLS[id]){URL.revokeObjectURL(URLS[id]);delete URLS[id]}}};
/* indirme: iPhone'da paylaş menüsü, olmazsa doğrudan indirme */
const downloads={async save({filename,data}){const blob=data instanceof Blob?data:new Blob([data],{type:"application/json"});
 const f=new File([blob],filename,{type:blob.type||"application/json"});
 if(navigator.canShare&&navigator.canShare({files:[f]})){try{await navigator.share({files:[f],title:filename});return}catch(e){if(e&&e.name==="AbortError")return}}
 const a=document.createElement("a");a.href=URL.createObjectURL(blob);a.download=filename;document.body.append(a);a.click();setTimeout(()=>{URL.revokeObjectURL(a.href);a.remove()},4000)}};
/* yapay zekâ: kullanıcının kendi Anthropic API anahtarıyla */
const KEY="salon-defteri-api";
window.SD_KEY={get:()=>{try{return localStorage.getItem(KEY)||""}catch(e){return""}},set:v=>{try{v?localStorage.setItem(KEY,v):localStorage.removeItem(KEY)}catch(e){}}};
const MODEL="claude-sonnet-5-5";
const b64=b=>new Promise((ok,no)=>{const r=new FileReader();r.onload=()=>ok(String(r.result).split(",")[1]);r.onerror=no;r.readAsDataURL(b)});
async function toMsgs(input,images){let msgs=typeof input==="string"?[{role:"user",content:input}]:input.map(m=>({role:m.role,content:m.content}));
 if(images&&images.length){const last=msgs[msgs.length-1];const parts=[];for(const im of images){parts.push({type:"image",source:{type:"base64",media_type:im.type&&/^image\//.test(im.type)?im.type:"image/jpeg",data:await b64(im)}})}
  parts.push({type:"text",text:typeof last.content==="string"?last.content:JSON.stringify(last.content)});last.content=parts}
 return msgs}
async function call(input,o={},jsonMode){const key=SD_KEY.get();if(!key)throw{code:"no_key"};
 if(/^AIza/.test(key))return gemini(key,input,o,jsonMode);
 const messages=await toMsgs(input,o.images);
 const body={model:MODEL,max_tokens:jsonMode?6000:3000,messages,stream:true};
 if(jsonMode)body.system="Yalnızca geçerli JSON döndür. Açıklama, kod bloğu ya da başka metin ekleme.";
 let res;try{res=await fetch("https://api.anthropic.com/v1/messages",{method:"POST",signal:o.signal,headers:{"content-type":"application/json","x-api-key":key,"anthropic-version":"2023-06-01","anthropic-dangerous-direct-browser-access":"true"},body:JSON.stringify(body)})}
 catch(e){if(e&&e.name==="AbortError")throw e;throw{code:"network"}}
 if(!res.ok){const s=res.status;throw{code:s===401||s===403?"bad_key":s===429||s===529?"rate_limited":s===400?"image_rejected":"api"}}
 const rd=res.body.getReader(),dec=new TextDecoder();let buf="",text="";
 for(;;){const {value,done}=await rd.read();if(done)break;buf+=dec.decode(value,{stream:true});let i;
  while((i=buf.indexOf("\n"))>=0){const line=buf.slice(0,i).trim();buf=buf.slice(i+1);if(!line.startsWith("data:"))continue;
   let ev;try{ev=JSON.parse(line.slice(5))}catch(e){continue}
   if(ev.type==="content_block_delta"&&ev.delta?.type==="text_delta"){text+=ev.delta.text;if(o.onText)try{o.onText({text})}catch(e){}}
   else if(ev.type==="error")throw{code:ev.error?.type==="overloaded_error"?"rate_limited":"api"}}}
 return text}
/* Google Gemini (ücretsiz katman) */
const GMODELS=["gemini-flash-latest","gemini-2.5-flash"];
async function gemini(key,input,o,jsonMode){const msgs=await toMsgs(input,o.images);
 const contents=msgs.map(m=>({role:m.role==="assistant"?"model":"user",parts:(typeof m.content==="string"?[{type:"text",text:m.content}]:m.content).map(p=>p.type==="image"?{inline_data:{mime_type:p.source.media_type,data:p.source.data}}:{text:p.text})}));
 const body={contents,generationConfig:{maxOutputTokens:jsonMode?6000:3000}};
 if(jsonMode){body.systemInstruction={parts:[{text:"Yalnızca geçerli JSON döndür. Açıklama, kod bloğu ya da başka metin ekleme."}]};body.generationConfig.responseMimeType="application/json"}
 let res=null;for(const m of GMODELS){try{res=await fetch(`https://generativelanguage.googleapis.com/v1beta/models/${m}:streamGenerateContent?alt=sse`,{method:"POST",signal:o.signal,headers:{"content-type":"application/json","x-goog-api-key":key},body:JSON.stringify(body)})}
  catch(e){if(e&&e.name==="AbortError")throw e;throw{code:"network"}}if(res.status!==404)break}
 if(!res.ok){const s=res.status;throw{code:s===400||s===401||s===403?"bad_key":s===429||s===503?"rate_limited":"api"}}
 const rd=res.body.getReader(),dec=new TextDecoder();let buf="",text="";
 for(;;){const {value,done}=await rd.read();if(done)break;buf+=dec.decode(value,{stream:true});let i;
  while((i=buf.indexOf("\n"))>=0){const line=buf.slice(0,i).trim();buf=buf.slice(i+1);if(!line.startsWith("data:"))continue;let ev;try{ev=JSON.parse(line.slice(5))}catch(e){continue}
   const t=(ev.candidates?.[0]?.content?.parts||[]).map(p=>p.text||"").join("");if(t){text+=t;if(o.onText)try{o.onText({text})}catch(e){}}}}
 return text}
function parseJson(t){const s=t.replace(/^```(?:json)?\s*/i,"").replace(/```\s*$/,"").trim();try{return JSON.parse(s)}catch(e){}
 const a=s.indexOf("{"),b=s.lastIndexOf("}"),c=s.indexOf("["),d=s.lastIndexOf("]");
 const tryP=(x,y)=>{if(x<0||y<=x)return undefined;try{return JSON.parse(s.slice(x,y+1))}catch(e){return undefined}};
 const r=(c>=0&&(a<0||c<a))?(tryP(c,d)??tryP(a,b)):(tryP(a,b)??tryP(c,d));if(r===undefined)throw{code:"bad_json"};return r}
const sample=async(input,o)=>({text:await call(input,o||{},false)});
sample.json=async(input,o)=>parseJson(await call(input,o||{},true));
sample.limits=async()=>({images:{maxCount:4}});
const user={id:async()=>"telefon"};
window.claude={use:async n=>{if(n==="db")return{collection};if(n==="user")return user;if(n==="assets"){await blobsReady;return assets}if(n==="downloads")return downloads;if(n==="sample")return sample;return null}};
window.SD_BLOBS=blobsReady;window.SD_PUT=(id,b)=>assets.put(id,b);
/* kalıcı depolama izni */
try{navigator.storage&&navigator.storage.persist&&navigator.storage.persist()}catch(e){}
if("serviceWorker" in navigator)addEventListener("load",()=>navigator.serviceWorker.register("sw.js").catch(()=>{}));
})();
