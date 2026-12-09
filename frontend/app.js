const $ = id => document.getElementById(id);
const nf = new Intl.NumberFormat('vi-VN');
const dec = value => value == null ? '—' : new Intl.NumberFormat('vi-VN',{maximumFractionDigits:2}).format(value);
const money = value => value == null ? '—' : '$' + new Intl.NumberFormat('en-US',{maximumFractionDigits:0}).format(value);
const methods={0:'Không phân loại',1:'Thẻ tín dụng',2:'Tiền mặt',3:'Miễn phí',4:'Tranh chấp',5:'Không rõ',6:'Đã hủy'};
const colors=['#d9ad37','#213a55','#94a5b9','#608179','#ad9277','#7f7fa7','#c2cbd6'];
let page=1, total=0, version=0, metadata=null;
let activeFilters = new URLSearchParams({start:'2024-01-01',end:'2024-01-31'});
function inputParams(){const q=new URLSearchParams({start:$('start').value,end:$('end').value});for(const key of ['borough','payment'])if($(key).value)q.set(key,$(key).value);return q;}
async function get(url){const response=await fetch(url);if(!response.ok){let detail;try{detail=(await response.json()).detail}catch{detail=response.statusText}throw new Error(typeof detail==='string'?detail:'Bộ lọc không hợp lệ')}return response.json();}
function safe(value){return String(value??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
function showError(e){$('error').textContent=e.message;$('error').hidden=false;}
function dailyChart(data,grain){
  $('series-title').textContent=grain==='month'?'Lượng chuyến theo tháng':'Lượng chuyến theo ngày';
  $('series-eyebrow').textContent=grain==='month'?'XU HƯỚNG NHIỀU NĂM':'XU HƯỚNG TRONG KỲ';
  if(!data.length){$('daily-chart').innerHTML='<div class="empty">Không có chuyến trong kỳ lọc</div>';return}
  const w=650,h=200,pad=46,bottom=170,max=Math.max(...data.map(x=>x.trips),1)*1.12;
  let grid='';for(let i=0;i<=4;i++){const y=15+i*(bottom-15)/4;grid+=`<line x1="${pad}" y1="${y}" x2="640" y2="${y}" stroke="#edf0f4"/><text x="0" y="${y+4}">${dec(max*(1-i/4)/1000)}k</text>`}
  const points=data.map((x,i)=>[pad+(i/Math.max(data.length-1,1))*(w-pad-12),bottom-x.trips/max*(bottom-15)]);
  const line=points.map(point=>point.join(',')).join(' '),step=Math.max(1,Math.ceil(data.length/6));
  const labels=data.map((x,i)=>{if(i%step!==0&&i!==data.length-1)return '';const label=grain==='month'?x.date.slice(5,7)+'/'+x.date.slice(2,4):x.date.slice(8,10)+'/'+x.date.slice(5,7);return `<text x="${points[i][0]}" y="193" text-anchor="middle">${safe(label)}</text>`}).join('');
  const dots=data.map((x,i)=>`<circle cx="${points[i][0]}" cy="${points[i][1]}" r="4" fill="#d5a52c"><title>${safe(x.date)}: ${nf.format(x.trips)} chuyến</title></circle>`).join('');
  $('daily-chart').innerHTML=`<svg viewBox="0 0 ${w} ${h}" role="img" aria-label="Số chuyến theo ${grain==='month'?'tháng':'ngày'}"><defs><linearGradient id="area" x1="0" x2="0" y1="0" y2="1"><stop offset="0%" stop-color="#efc44e" stop-opacity=".26"/><stop offset="100%" stop-color="#efc44e" stop-opacity=".02"/></linearGradient></defs>${grid}<polygon points="${points[0][0]},${bottom} ${line} ${points.at(-1)[0]},${bottom}" fill="url(#area)"/><polyline points="${line}" fill="none" stroke="#d9ac35" stroke-width="2.5"/>${dots}${labels}</svg>`;
}
function annualChart(data){
  if(!data.length){$('annual-chart').innerHTML='<div class="empty">Không có dữ liệu theo năm</div>';return}
  const max=Math.max(...data.map(x=>x.trips),1);
  $('annual-chart').innerHTML=data.map(x=>`<div class="annual-item"><div class="annual-label"><strong>${safe(x.year)}</strong><span>${nf.format(x.trips)} chuyến · ${money(x.gross_usd)}</span></div><div class="annual-track"><i style="width:${x.trips/max*100}%"></i></div></div>`).join('');
  $('scope-note').textContent=metadata?.months>1&&data.some(x=>x.year===2026)?'Năm 2026 hiện có dữ liệu đến 09/2026; so sánh cả năm cần cùng phạm vi tháng.':'Số liệu áp dụng đúng khoảng ngày đang lọc.';
}
function hourlyChart(data){const max=Math.max(...data.map(x=>x.trips),1);const byHour=new Map(data.map(x=>[x.hour,x.trips]));$('hourly-chart').innerHTML=Array.from({length:24},(_,hour)=>{const trips=byHour.get(hour)||0;return `<div class="hour-bar ${trips===max?'peak':''}" style="height:${trips/max*100}%" title="${hour}:00 · ${nf.format(trips)} chuyến"></div>`}).join('');const peak=data.reduce((a,b)=>a.trips>b.trips?a:b,{hour:0,trips:0});$('peak').textContent=peak.trips?`Cao điểm ${String(peak.hour).padStart(2,'0')}:00–${String(peak.hour+1).padStart(2,'0')}:00 · ${nf.format(peak.trips)} chuyến trong kỳ`:'Không có dữ liệu cho bộ lọc này';}
function zoneChart(data){const max=Math.max(...data.map(x=>x.trips),1);$('zone-chart').innerHTML=data.length?data.map((x,i)=>`<div class="zone-row"><span class="zone-rank">${String(i+1).padStart(2,'0')}</span><div><div class="zone-name" title="${safe(x.zone)}">${safe(x.zone)}</div><div class="zone-bar"><i style="width:${x.trips/max*100}%"></i></div></div><span class="zone-number">${nf.format(x.trips)}</span></div>`).join(''):'<div class="empty">Không có khu vực phù hợp</div>';}
function heatmap(data){const max=Math.max(...data.map(x=>x.trips),1),map=new Map(data.map(x=>[`${x.weekday}-${x.hour}`,x.trips]));let html='<span></span>'+Array.from({length:24},(_,i)=>`<span class="axis">${i%3===0?String(i).padStart(2,'0'):''}</span>`).join('');for(let day=1;day<=7;day++){const label=day===7?'CN':`T${day+1}`;html+=`<span class="axis">${label}</span>`;for(let hour=0;hour<24;hour++){const n=map.get(`${day}-${hour}`)||0;html+=`<div class="heat-cell" style="background:rgba(210,162,26,${n?0.12+n/max*.88:.035})" title="${label} ${hour}:00 · ${nf.format(n)} chuyến"></div>`}}$('heatmap').innerHTML=html;}
function payments(data){const sum=data.reduce((a,b)=>a+b.trips,0);$('payments').innerHTML=data.map((x,i)=>`<span class="payment-item"><i style="background:${colors[i%colors.length]}"></i>${safe(methods[x.payment_type]||'Khác')} <b>${dec(x.trips/Math.max(sum,1)*100)}%</b></span>`).join('');}
function renderRecords(d){total=d.total;$('record-count').textContent=`${nf.format(total)} chuyến theo bộ lọc`;$('records-body').innerHTML=d.records.length?d.records.map(x=>`<tr><td>${safe(x.pickup_at.replace('T',' '))}</td><td>${safe(x.pickup_zone)}</td><td>${safe(x.borough)}</td><td>${dec(x.distance_mi)}</td><td>${dec(x.duration_min)}</td><td>${safe(methods[x.payment_type]||'Khác')}</td><td>$${dec(x.total_amount)}</td></tr>`).join(''):'<tr><td colspan="7">Không có chuyến phù hợp</td></tr>';$('page-label').textContent=`Trang ${page} / ${Math.max(1,Math.ceil(total/15))}`;$('previous').disabled=page<=1;$('next').disabled=page*15>=total;}
async function load(){
  const token=++version,params=inputParams();
  if(params.get('start')>params.get('end')){showError(new Error('Ngày bắt đầu phải trước hoặc bằng ngày kết thúc'));return}
  $('error').hidden=true;$('loading').hidden=false;document.body.classList.add('busy');$('apply').disabled=true;
  try{
    const [data,records]=await Promise.all([get('/api/dashboard?'+params),get('/api/trips?'+params)]);
    if(token!==version)return;
    activeFilters=params;page=1;const s=data.summary;
    $('trips').textContent=nf.format(s.trips);$('gross').textContent=money(s.gross_usd);
    $('avg').textContent=s.avg_total_usd==null?'—':'$'+dec(s.avg_total_usd);
    $('distance').textContent=dec(s.avg_distance_mi)+' dặm / chuyến';$('duration').textContent=dec(s.avg_duration_min);
    $('period').textContent=`${params.get('start')} đến ${params.get('end')}`;
    $('query-time').textContent=`DuckDB · ${dec(data.query_ms)} ms`;
    annualChart(data.annual);dailyChart(data.daily,data.grain);hourlyChart(data.hourly);
    zoneChart(data.zones);heatmap(data.heatmap);payments(data.payments);renderRecords(records);
  }catch(e){if(token===version)showError(e)}finally{if(token===version){$('loading').hidden=true;document.body.classList.remove('busy');$('apply').disabled=false}}
}
async function movePage(step){const old=page;page+=step;const token=version;const params=new URLSearchParams(activeFilters);params.set('page',page);$('previous').disabled=true;$('next').disabled=true;try{const d=await get('/api/trips?'+params);if(token===version)renderRecords(d)}catch(e){page=old;showError(e);$('previous').disabled=page<=1;$('next').disabled=page*15>=total;}}
function selectPreset(preset){
  if(!metadata)return;
  const first=metadata.period_start,last=metadata.period_end,latest=(metadata.periods?.at(-1)||first.slice(0,7))+'-01';
  let start=latest,end=last;
  if(preset==='all')start=first;
  else if(/^20\d\d$/.test(preset)){start=preset+'-01-01';end=preset==='2026'?last:preset+'-12-31'}
  $('start').value=start;$('end').value=end;load();
}
async function init(){
  try{
    metadata=await get('/api/metadata');const m=metadata,first=m.period_start,last=m.period_end;
    for(const id of ['start','end']){$(id).min=first;$(id).max=last}
    $('start').value=(m.periods?.at(-1)||first.slice(0,7))+'-01';$('end').value=last;
    $('period-preset').disabled=!m.periods;
    $('source-scope').innerHTML=`${safe(first)} – ${safe(last)}<br>Taxi & Limousine Commission`;
    $('breadcrumb').textContent=`NYC / YELLOW TAXI / ${first.slice(0,4)}–${last.slice(0,4)}`;
    $('engine').textContent=m.engine.startsWith('spark-yarn')?`Spark / YARN · ${m.months||1} tháng`:'DuckDB local · dữ liệu thực';
    $('quality-heading').textContent=`${nf.format(m.accepted_rows)} / ${nf.format(m.raw_rows)} dòng hợp lệ`;
    const reasons={outside_period:'Ngoài tháng của file',invalid_duration:'Thời lượng',invalid_distance:'Quãng đường',invalid_total:'Tổng tiền',invalid_zone:'Khu vực'};
    $('quality-detail').textContent=`Loại ${nf.format(m.rejected_rows)} dòng (${dec(m.rejected_rows/m.raw_rows*100)}%). `+Object.entries(m.quality).filter(([k])=>k!=='accepted').map(([k,v])=>`${reasons[k]||k}: ${nf.format(v)}`).join(' · ');
    $('built').textContent=`Nguồn: NYC TLC · Bản dựng ${new Date(m.built_at).toLocaleString('vi-VN')}`;
    await load();
  }catch(e){$('engine').textContent='Chưa sẵn sàng';showError(e)}
}
$('filters').addEventListener('submit',e=>{e.preventDefault();load()});
$('period-preset').addEventListener('change',e=>selectPreset(e.target.value));
for(const id of ['start','end'])$(id).addEventListener('change',()=>{$('period-preset').value='custom'});
$('reset').addEventListener('click',()=>{$('borough').value='';$('payment').value='';$('period-preset').value='latest';selectPreset('latest')});
$('export').addEventListener('click',()=>window.location.assign('/api/export?'+activeFilters));
$('previous').addEventListener('click',()=>movePage(-1));$('next').addEventListener('click',()=>movePage(1));
document.querySelectorAll('.nav[href^="#"]').forEach(a=>a.addEventListener('click',()=>{document.querySelectorAll('.nav').forEach(n=>n.classList.remove('active'));a.classList.add('active')}));
init();
