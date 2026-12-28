const WebSocket=require('ws');
const AK="eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InV1bHRxZWZ3YWxoeHZtY3l6aWhsIiwicm9sZSI6ImFub24iLCJpYXQiOjE3ODk2MzA5ODAsImV4cCI6MjEwNTIwNjk4MH0.4eaBFBavT2k89Aveykx9i9NwRM-pF-KpDDXtBnWHJx4";
const URL=`wss://uultqefwalhxvmcyzihl.supabase.co/realtime/v1/websocket?apikey=${AK}&vsn=1.0.0`;
const TARGET=+(process.env.TARGET||1500), JOINS=+(process.env.JOINS||6), REFRESH=+(process.env.REFRESH||3), HOLD=+(process.env.HOLD||12), HOLDJ=+(process.env.HOLDJ||8), DUR=+(process.env.DUR||1500), SHARD=+(process.env.SHARD||0), SHARDS=+(process.env.SHARDS||1), HAND=+(process.env.HAND||15000);
const tables=['profiles','transactions','balances','contracts','payouts','user_turnover','admin_audit_log','internal_transfers','support_tickets','card_views'];
const st={sent:0,opened:0,errors:0,timeouts:0,closed:0,joinsSent:0,repliesOk:0,repliesErr:0,other:0,lat:0,latn:0};
const t0=Date.now(); let stop=false; setTimeout(()=>{stop=true},DUR*1000);
let activeOpen=0, pending=0;
function one(id){
  return new Promise(res=>{
    const t=Date.now(); let settled=false; const ws=new WebSocket(URL,{handshakeTimeout:HAND,perMessageDeflate:false}); let timers=[];
    const fin=()=>{if(!settled){settled=true;res();}};
    const sendJoins=(n)=>{for(let k=0;k<n;k++){const tb=tables[Math.floor(Math.random()*tables.length)]; const cfg={postgres_changes:[{event:'*',schema:'public',table:tb,filter:`id=neq.${Math.floor(Math.random()*1e9)}`}]}; try{ws.send(JSON.stringify({topic:`realtime:public:${tb}`,event:'phx_join',payload:{config:cfg},ref:'r'+SHARD+'_'+id+'_'+k+'_'+Math.random().toString(36).slice(2,7)})); st.joinsSent++;}catch(e){}}};
    ws.on('open',()=>{const dt=Date.now()-t; st.opened++; st.lat+=dt; st.latn++; activeOpen++; sendJoins(JOINS);
      if(REFRESH>0){const iv=setInterval(()=>{if(ws.readyState===1)sendJoins(JOINS);},REFRESH*1000); timers.push(iv);}
      const hold=(HOLD+Math.random()*HOLDJ)*1000;
      const to=setTimeout(()=>{timers.forEach(clearInterval); try{ws.terminate();}catch(e){} st.closed++; activeOpen--;},hold); timers.push(to);
      fin();
    });
    ws.on('message',m=>{const s=String(m); if(s.includes('phx_reply')){ if(s.includes('"status":"ok"')) st.repliesOk++; else st.repliesErr++; } else st.other++;});
    ws.on('error',()=>{ if(!settled){st.errors++;fin();} });
    ws.on('close',()=>{ if(!settled){st.errors++;fin();} });
    const hto=setTimeout(()=>{if(!settled){st.timeouts++;try{ws.terminate();}catch(e){}fin();}},HAND); timers.push(hto);
  });
}
const iv=setInterval(()=>{const el=Math.floor((Date.now()-t0)/1000); console.log(`WSSTAT shard=${SHARD} t=${el} sent=${st.sent} opened=${st.opened} errors=${st.errors} terrs=${st.timeouts} closed=${st.closed} activeOpen=${activeOpen} pending=${pending} joinsSent=${st.joinsSent} rOk=${st.repliesOk} rErr=${st.repliesErr} avgOpen=${(st.lat/Math.max(1,st.latn)/1000).toFixed(2)}s`);},15000);
(async()=>{let id=0;
 while(!stop){ if(pending<TARGET){pending++; one(id++).then(()=>{pending--;}); await new Promise(r=>setTimeout(r,4)); } else await new Promise(r=>setTimeout(r,10)); }
 await new Promise(r=>setTimeout(r,(HOLD+HOLDJ+3)*1000)); clearInterval(iv);
 console.log('WS_FINAL '+JSON.stringify({shard:SHARD,elapsed:Math.floor((Date.now()-t0)/1000),...st})); process.exit(0);})();
