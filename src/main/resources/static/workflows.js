'use strict';
const $=id=>document.getElementById(id);
const text=(id,msg)=>{$(id).textContent=msg};
const show=(id,v)=>{$(id).hidden=!v};
const el=(tag,msg,cls)=>{
  const item=document.createElement(tag);
  if(msg!=null)item.textContent=msg;
  if(cls)item.className=cls;
  return item;
};

const value=id=>$(id).value;
const displayTime=ms=>new Date(ms).toISOString().slice(0,19).replace('T',' ');

const storageKey='eventflow.pending.v1';
let dark=false,pending=null;
try{
  dark=localStorage.dark==='true';
  pending=JSON.parse(sessionStorage.getItem(storageKey));
}catch{}
function theme(d){
  document.body.classList.toggle('dark',d);
  text('theme',d?'Light mode':'Dark mode');
}
theme(location.hash==='#dark'||(!location.hash&&dark));
$('theme').onclick=()=>{
  const d=!document.body.classList.contains('dark');
  theme(d);
  try{localStorage.dark=String(d)}catch{}
};


const money=n=>n==null?'—':(n/100).toLocaleString('en-US',{style:'currency',currency:'USD'});
const name=s=>s.replaceAll('_',' ');
const short=id=>id.slice(0,7);
const messages={
  CREATED:'Request accepted',RESERVED:'Inventory held',PAID:'Payment captured',
  DISPATCH_FAILED:'Shipment failed. Compensation starts here.',REFUNDED:'Funds returned',
  RELEASED:'Inventory returned',CANCELLED:'Order closed',SHIPPED:'Order fulfilled',
  PAYMENT_DENIED:'Capture declined',STOCK_DENIED:'Reservation declined'
};
const reversing=['REFUNDED','RELEASED','CANCELLED'];
let selected='',snapshot=null,audit=null,busy=false,paused=false,offline=false,serial=0,offset=0;
let lastOrders='',lastAudit='',selectedStep=null,review=null;
function remember(order){
  pending=order;
  try{
    if(order)sessionStorage.setItem(storageKey,JSON.stringify(order));
    else sessionStorage.removeItem(storageKey);
  }catch{}
}
function message(msg=''){
  text('error',msg);
  show('error',!!msg);
}
function controls(){
  $('create').querySelector('button').disabled=busy||!!pending;
  $('retry').disabled=busy;
  show('retry',!!pending);
  show('uncertain',!!pending);
  if(pending)text('uncertain','Order #'+short(pending.id)+' has an uncertain outcome. Retry the same ID and inputs.');
  $('previous').disabled=busy||!offset;
  $('next').disabled=busy||!snapshot||offset+50>=snapshot.stats.orders;
  $('replay').disabled=busy||offline||!audit?.valid||!audit.receipts||audit.id!==selected;
  $('export').disabled=!audit||audit.id!==selected;
  $('refresh').disabled=busy;
  for(const b of $('orders').children)b.disabled=busy;
}
async function api(path='',body){
  const opts=body?{method:'POST',headers:{'Content-Type':'application/json','X-Lab':'local'},body:JSON.stringify(body)}:{};
  const response=await fetch('/api'+path,{...opts,cache:'no-store',signal:AbortSignal.timeout(18000)});
  if(!response.ok)throw Object.assign(Error('Check the workflow.'),{status:response.status});
  return response.headers.get('content-type')?.includes('json')?response.json():null;
}
async function create(body){
  if(busy)return;
  busy=true;serial++;remember(body);controls();message();text('notice','Submitting…');
  try{
    await api('',body);
    selected=body.id;
    offset=0;
    selectedStep=null;
    remember(null);
    $('status').value='all';$('search').value='';
    text('notice','Order recorded');
  }catch(e){
    if([400,409,422].includes(e.status)){
      remember(null);message('Rejected. Check units, failure setting and request ID.');
    }
    text('notice','');
  }finally{busy=false;await refresh()}
}
async function replay(){
  const r=review;
  $('review').close();
  if(!r||r.id!==selected||busy)return;
  busy=true;serial++;controls();message();text('notice','Rebuilding…');
  try{
    const d=await api('/'+r.id+'/replay?expectedReceipts='+r.receipts,{});
    text('notice',d.applied+' events replayed');
  }catch(e){
    text('notice','');
    message(e.status===409?'Replay rejected. Review the latest receipt count and audit results.':'Could not confirm replay. Refresh before trying again.');
  }finally{busy=false;await refresh()}
}
function metrics(id,cells){
  const signature=JSON.stringify(cells);
  if($(id).dataset.key===signature)return;
  $(id).dataset.key=signature;
  $(id).replaceChildren(...cells.map(([label,v])=>{
    const group=el('div');
    group.append(el('dt',label),el('dd',v));
    return group;
  }));
}
function list(){
  if(!snapshot)return;
  const q=value('search').trim().toLowerCase(),state=value('status');
  const matches=snapshot.orders.filter(o=>{
    const outcome=['SHIPPED','CANCELLED'].includes(o.state)?o.state.toLowerCase():'active';
    return (state==='all'||state===outcome)&&[o.id,o.fault,o.state].join(' ').toLowerCase().includes(q);
  });
  text('found',matches.length+' shown');
  text('empty',matches.length?'':'No matches on this page.');
  const signature=JSON.stringify([selected,matches]);
  if(signature===lastOrders)return;
  lastOrders=signature;
  const focus=document.activeElement?.dataset.id;
  $('orders').replaceChildren();
  for(const order of matches){
    const b=el('button','#'+short(order.id)+' · '+(order.state||'Waiting'));
    b.dataset.id=order.id;
    b.append(el('small',order.units+' units · '+order.fault));
    b.setAttribute('aria-pressed',String(selected===order.id));
    b.onclick=()=>{
      if(busy)return;
      selected=order.id;
      selectedStep=null;
      controls();
      refresh();
    };
    $('orders').append(b);
    if(focus===order.id)b.focus({preventScroll:true});
  }
}
function steps(){
  const events=audit.timeline;
  const focus=document.activeElement?.dataset.position;
  const active=events.find(e=>e.position===selectedStep)||events.at(-1);
  $('flow').replaceChildren();
  for(const e of events){
    const label=el('div',name(e.step));
    label.append(el('small',messages[e.step]||'Unknown step'));
    const status=e.acknowledged?'Acknowledged':e.receipt?'Receipt saved':'Awaiting receipt';
    const b=el('button');
    b.dataset.position=String(e.position);
    b.append(label,el('span',status,e.acknowledged?'':'pending'));
    b.setAttribute('aria-pressed',String(active===e));
    b.onclick=()=>{selectedStep=e.position;steps()};
    const li=el('li',null,reversing.includes(e.step)?'undo':/FAILED|DENIED/.test(e.step)?'failure':'');
    li.append(b);
    $('flow').append(li);
    if(focus===String(e.position))b.focus({preventScroll:true});
  }
  if(!active){text('detail','Awaiting first event.');return}
  const prior=events.find(e=>e.position===active.position-1);
  $('detail').replaceChildren(
    el('b','Position '+active.position+' · '+(prior?name(prior.step)+' → ':'')+name(active.step)),
    el('p',active.receipt?active.reserved+' reserved · '+money(active.paid)+' captured after this receipt.':'This event has no recorded receipt yet.'),
    el('code','Event '+active.event));
}
function inspect(a){
  show('analysis',!!a);
  if(!a){
    lastAudit='';
    text('title','Order history');
    text('summary','Start a workflow or choose an order.');
    text('guard','');
    $('compare').replaceChildren();
    return;
  }
  const key=JSON.stringify(a);
  if(key===lastAudit)return;
  lastAudit=key;
  const actual=a.actual;
  text('title','Order #'+short(a.id));
  text('summary',a.units+' units · '+money(a.units*1250)+' order value · Simulated failure: '+a.fault);
  text('verdict',!a.valid?'Invalid history':a.reconciled?'Reconciled':'Projection mismatch');
  $('verdict').classList.toggle('flag',!a.valid||!a.reconciled);
  text('state',name(actual.state));
  metrics('position',[['Reserved',actual.reserved],['Captured',money(actual.paid)],['Receipts',a.receipts],['Acknowledged',a.acknowledged]]);
  text('issues',a.issues.join(' · '));
  show('issues',!!a.issues.length);
  const failure=a.timeline.find(e=>/DENIED|FAILED/.test(e.step));
  const undone=a.timeline.filter(e=>e.receipt&&reversing.includes(e.step));
  const details=[];
  if(failure)details.push('Failure: '+name(failure.step)+'.');
  if(undone.length)details.push('Processed: '+undone.map(e=>name(e.step)).join(' → ')+'.');
  details.push(a.obligations.length?'Outstanding: '+a.obligations.join(' → ')+'.':'No outstanding compensation steps.');
  text('obligations',details.join(' '));
  $('obligations').className=a.obligations.length?'warning':'info';
  steps();
  $('compare').replaceChildren();
  for(const [label,v] of [['Stored',a.actual],['Derived',a.expected]]){
    const row=$('compare').insertRow();
    for(const cell of [label,v.position,name(v.state),v.reserved,money(v.paid)])row.insertCell().textContent=cell;
  }
  text('guard',a.valid&&a.receipts?'Rebuild guard · '+a.receipts+' receipts required.':'Rebuild needs valid history and at least one receipt.');
}
async function refresh(){
  if(busy)return;
  const version=++serial;
  try{
    const d=await api('?offset='+offset+'&limit=50');
    if(version!==serial)return;
    if(offset&&offset>=d.stats.orders){offset=0;return refresh()}
    const id=selected||d.orders[0]?.id||'';
    const a=id?await api('/'+id+'/audit'):null;
    if(version!==serial)return;
    selected=id; snapshot=d; audit=a;
    const s=d.stats;
    metrics('stats',[['Orders',s.orders],['Active',s.active],['Shipped',s.shipped],['Cancelled',s.cancelled],['Events',s.events],['Pending',s.pending]]);
    text('health','Kafka '+d.broker+' · '+d.pending+' awaiting delivery');
    show('pagination',s.orders>50);
    text('page',(offset+1)+'–'+(offset+d.orders.length)+' of '+s.orders);
    list();
    inspect(a);
    offline=false;
    show('offline',false);
  }catch{
    if(version!==serial)return;
    offline=true;
    show('offline',true);
    text('health','Unavailable · retrying');
  }finally{if(version===serial)controls()}
}
$('create').oninput=()=>{
  const units=$('create').elements.units;
  text('preview',units.validity.valid?'Synthetic order value · '+money(Number(units.value)*1250):'Choose 1 to 100 units.');
};
$('create').oninput();
$('create').onsubmit=e=>{
  e.preventDefault();
  if(pending)return;
  const input=Object.fromEntries(new FormData(e.currentTarget));
  create({id:crypto.randomUUID(),units:Number(input.units),fault:input.fault});
};
$('retry').onclick=()=>create(pending);
$('replay').onclick=()=>{
  review={id:audit.id,receipts:audit.receipts};
  text('scope','Order '+audit.id+' · '+audit.receipts+' receipts · Expected '+audit.expected.state+'.');
  $('review').showModal();
};
$('confirm').onclick=replay;
$('cancel').onclick=()=>$('review').close();
$('search').oninput=list;
$('status').onchange=list;
$('previous').onclick=()=>{offset=Math.max(0,offset-50);selected='';selectedStep=null;refresh()};
$('next').onclick=()=>{offset+=50;selected='';selectedStep=null;refresh()};
$('refresh').onclick=refresh;
$('pause').onclick=()=>{
  paused=!paused;
  text('pause',paused?'Resume updates':'Pause updates');
  if(!paused)refresh();
};
$('export').onclick=()=>{
  const rows=audit.timeline.map(e=>[audit.id,audit.fault,audit.units,e.position,e.event,e.step,e.receipt,e.acknowledged,e.reserved,e.paid].join(','));
  const csv=['order,fault,units,position,event,step,receipt,acknowledged,reserved,captured_cents',...rows].join('\r\n')+'\r\n';
  const a=el('a');
  a.href=URL.createObjectURL(new Blob([csv],{type:'text/csv;charset=utf-8'}));
  a.download='workflow-'+audit.id+'.csv';
  a.click();
  setTimeout(()=>URL.revokeObjectURL(a.href),30000);
};
controls();
async function poll(){
  if(!busy&&!paused&&!$('review').open)await refresh();
  setTimeout(poll,1000);
}
poll();

