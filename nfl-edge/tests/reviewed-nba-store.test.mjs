import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {mkdtemp,writeFile,rm} from 'node:fs/promises';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';
import {prepareReviewedNbaSchedule as prepare,publishReviewedNbaSchedule as publish,readReviewedNbaSchedule as read} from '../lib/reviewed-nba-store.mjs';
const rows=JSON.parse(readFileSync(new URL('./fixtures/reviewed-nba-nov30.json',import.meta.url),'utf8'));
const now=Date.parse('2026-11-30T02:06:10Z'),execute=promisify(execFile);

test('publication accepts bounded public schedule fields only and requires active reviews',()=>{
 assert.equal(prepare(rows,{now}).length,7);
 for(const bad of [[],Array(33).fill(rows[0]),[{...rows[0],price:-110}],[{...rows[0],owner:'private'}]])assert.throws(()=>prepare(bad,{now}));
 assert.throws(()=>prepare(rows,{now:Date.parse('2026-12-01T01:05:10Z')}));
 assert.throws(()=>prepare(rows,{now:Date.parse('2026-11-30T01:05:09Z')}));
});

test('successful publication is transactional and uses parameters without updating old versions',async()=>{
 const calls=[],client={async query(sql,values){calls.push({sql,values});return {rowCount:1,rows:[]};}};
 const r=await publish(client,rows.slice(0,2),{now});
 assert.equal(r.records,2);assert.equal(calls[0].sql,'BEGIN');assert.equal(calls.at(-1).sql,'COMMIT');
 assert.ok(calls[1].sql.includes('ON CONFLICT (official_event_id,reviewed_at) DO NOTHING'));
 assert.equal(calls[1].values[0],rows[0].official_event_id);
 assert.ok(!calls[1].sql.includes(rows[0].home_team));
});

test('identical existing version is idempotent but conflicting metadata rolls back',async()=>{
 for(const conflict of [false,true]){
  const calls=[],client={async query(sql){calls.push(sql);return sql.startsWith('SELECT')?{rows:[{...rows[0],home_team:conflict?'Different':rows[0].home_team}]}:{rowCount:0};}};
  if(conflict){await assert.rejects(publish(client,[rows[0]],{now}),/Conflicting immutable/);assert.equal(calls.at(-1),'ROLLBACK');assert.ok(!calls.includes('COMMIT'));}
  else{await publish(client,[rows[0]],{now});assert.equal(calls.at(-1),'COMMIT');}
 }
});

test('invalid public payload fails before any database operation',async()=>{
 let calls=0;await assert.rejects(publish({query(){calls++;}},[{...rows[0],apiKey:'never-log-me'}],{now}));assert.equal(calls,0);
});

test('store reader normalizes timestamps and isolates missing or unauthorized optional storage',async()=>{
 const row={...rows[0],kickoff:new Date(rows[0].kickoff),reviewed_at:new Date(rows[0].reviewed_at),review_valid_until:new Date(rows[0].review_valid_until)};
 const r=await read({query:async()=>({rows:[row]})});assert.equal(r.status,'available');assert.equal(r.rows[0].kickoff,'2026-12-01T00:00:00.000Z');
 assert.deepEqual(await read({query:async()=>{const e=Error('missing');e.code='42P01';throw e;}}),{rows:[],status:'not_installed'});
 assert.deepEqual(await read({query:async()=>{const e=Error('denied');e.code='42501';throw e;}}),{rows:[],status:'not_authorized'});
 await assert.rejects(read({query:async()=>{throw Error('fixture failure');}}),/fixture failure/);
});

test('actual publisher defaults to validation with no database dependency or user environment',async()=>{
 const root=await mkdtemp(join(tmpdir(),'nba-publish-'));
 try{
  const file=join(root,'schedule.json'),clock=join(root,'clock.mjs');
  await writeFile(file,JSON.stringify(rows));await writeFile(clock,`Date.now=()=>${now};`);
  const cli=fileURLToPath(new URL('../ops/publish-reviewed-nba-schedule.mjs',import.meta.url));
  const {stdout}=await execute(process.execPath,['--import',clock,cli,file],{cwd:root,env:{NFL_EDGE_DATABASE_URL:'fixture-must-not-be-used'},timeout:10000});
  assert.deepEqual(JSON.parse(stdout),{status:'validated_without_write',records:7});
  await writeFile(file,JSON.stringify([{...rows[0],apiKey:'never-log-me'}]));
  await assert.rejects(execute(process.execPath,['--import',clock,cli,file],{cwd:root,env:{},timeout:10000}),e=>e.code===1&&!String(e.stderr).includes('never-log-me')&&String(e.stderr).includes('no payload or credentials logged'));
 }finally{await rm(root,{recursive:true,force:true});}
});
