// Dry-run by default. Public schedule metadata only; never prices or account data.
import {readFile} from 'node:fs/promises';
import {prepareReviewedNbaSchedule,publishReviewedNbaSchedule} from '../lib/reviewed-nba-store.mjs';
let client;
try{
 const [file,...flags]=process.argv.slice(2);
 if(!file||flags.some(f=>f!=='--confirm-public-schedule-write')||flags.length>1)throw Error('Explicit schedule file required');
 const rows=prepareReviewedNbaSchedule(JSON.parse(await readFile(file,'utf8')));
 if(!flags.length)console.log(JSON.stringify({status:'validated_without_write',records:rows.length}));
 else{
  if(!process.env.NFL_EDGE_DATABASE_URL)throw Error('Backend configuration required');
  const {Client}=await import('pg');
  client=new Client({connectionString:process.env.NFL_EDGE_DATABASE_URL,ssl:{rejectUnauthorized:true},statement_timeout:8000});
  await client.connect();console.log(JSON.stringify(await publishReviewedNbaSchedule(client,rows)));
 }
}catch{
 process.exitCode=1;console.error('Schedule publication failed; no payload or credentials logged.');
}finally{if(client)await client.end().catch(()=>{});}
