(()=>{
'use strict';
const pages={};
const el=id=>document.getElementById(id);
const escape=v=>String(v??'').replace(/[&<>"']/g,x=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[x]);
const stamp=t=>t?new Date(t*1000).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false}):'未知';
function register(name,render){
 const pane=el('tab-'+name);
 let active=false,req=null,timer=0,queued=false,proof='',generation=0;
 async function api(path,body,valid=()=>true){
  const res=await fetch('/'+name+'/'+path,{method:body?'POST':'GET',cache:'no-store',headers:{Accept:'application/json','Content-Type':'application/json','X-Monitor-CSRF':proof},body:body?JSON.stringify(body):undefined,signal:AbortSignal.timeout(15000)});
  const d=await res.json().catch(()=>({}));
  if(!valid())throw Error('当前选择已变更');
  if(!res.ok){if([401,403].includes(res.status)&&d.code!=="network_pending"||res.status===404&&name==='seedance'){proof='';pane.replaceChildren();generation++}
   throw new Error(d.error||'请求失败 '+res.status)}
  if(d.csrf)proof=d.csrf;return d
 }
 function message(t){let box=pane.querySelector('[role=status]');if(!box){box=document.createElement('p');box.setAttribute('role','status');pane.prepend(box)}box.textContent=t}
 function refresh(manual=false){
  clearTimeout(timer);
  if(!active||document.hidden)return;
  if(req){queued=queued||manual;return req}
  const id=generation;
  req=render({pane,api,message,refresh,current:()=>active&&generation===id}).catch(e=>{if(active)message('更新失败 · '+e.message+'。保留上次可用结果。')}).finally(()=>{
   req=null;if(!active)return;
   if(queued){queued=false;refresh()}else timer=setTimeout(refresh,30000)
  });return req
 }
 pages[name]=on=>{if(active!==on)generation++;active=on;clearTimeout(timer);if(on)refresh(true)};
 document.addEventListener('visibilitychange',()=>refresh());window.addEventListener('focus',()=>refresh())
}
window.monitorWorkbenchTab=name=>{for(const [k,f] of Object.entries(pages)){el('tab-'+k).hidden=k!==name;f(name===k)}};
window.addEventListener('hashchange',event=>{
 const tab=url=>new URLSearchParams(new URL(url).hash.slice(1)).get('tab');
 const name=tab(event.newURL),previous=tab(event.oldURL);
 if(!Object.hasOwn(pages,name)&&!Object.hasOwn(pages,previous))return;
 if(name&&Array.from(document.querySelectorAll('.tab[data-tab]')).some(t=>t.dataset.tab===name))switchTab(name,true)
});
window.MonitorWB={register,el,escape,stamp};
})();
