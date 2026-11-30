import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp,mkdir,writeFile,readFile,rm} from 'node:fs/promises';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {readFileSync} from 'node:fs';
const slate=JSON.parse(readFileSync(new URL('./fixtures/reviewed-nba-nov30.json',import.meta.url),'utf8'));
const execute=promisify(execFile),now=Date.parse('2026-11-30T02:06:10Z');
const quotes=(g,sport='nba')=>['fanduel','draftkings','pinnacle'].map(book=>({
 sport,home_team:g.home_team,away_team:g.away_team,kickoff:g.kickoff,book_key:book,
 market:'FULL_GAME_TOTAL',selection:'Over',line:220.5,american_odds:110,fair_probability:.55,
 observed_at:new Date(now-1000).toISOString(),
}));

async function route({sport='nba',events=[],quoteRows=[],gameRows=[],failSchedule=false,storeMissing=false,reviewRows=slate}={}){
 const root=await mkdtemp(join(tmpdir(),'nba-route-'));
 try{
  for(const name of ['api/game-cards.js','lib/nba-feed.mjs','lib/game-cards.mjs','lib/reviewed-nba-schedule.mjs','lib/reviewed-nba-store.mjs']){
   await mkdir(join(root,name,'..'),{recursive:true});
   await writeFile(join(root,name),await readFile(new URL('../'+name,import.meta.url),'utf8'));
  }
  await writeFile(join(root,'package.json'),'\u007b"type":"module"\u007d');
  await mkdir(join(root,'node_modules/pg'),{recursive:true});
  await writeFile(join(root,'node_modules/pg/package.json'),JSON.stringify({type:'module',exports:'./index.js'}));
  await writeFile(join(root,'node_modules/pg/index.js'),`export class Client {
   constructor(options){if(options.connectionString!=='fixture-database')throw Error('Fixture only');}
   async connect(){} async end(){}
   async query(sql){if(sql.includes('reviewed_nba_schedule')){if(${storeMissing}){const e=Error('missing');e.code='42P01';throw e;}return {rows:${JSON.stringify(reviewRows)}};}return {rows:sql.includes('FROM public.games')?${JSON.stringify(gameRows)}:${JSON.stringify(quoteRows)}};}
  }`);
  const script=`import assert from 'node:assert/strict';
   Date.now=()=>${now};let requests=0;
   globalThis.fetch=async(value)=>{requests++;const u=new URL(value);assert.equal(u.origin,'https://api.the-odds-api.com');assert.equal(u.pathname,'/v4/sports/basketball_nba/events');if(${failSchedule})throw Error('fixture unavailable');return {ok:true,json:async()=>${JSON.stringify(events)}};};
   const {default:handler}=await import('./api/game-cards.js');
   let status=200,body;const res={setHeader(){},status(n){status=n;return this;},json(value){body=value;return this;}};
   await handler({method:'GET',query:{sport:${JSON.stringify(sport)}},headers:{}},res);
   process.stdout.write(JSON.stringify({status,body,requests}));`;
  // Synthetic database/key only; no user environment or live connections.
  const {stdout}=await execute(process.execPath,['--input-type=module','-e',script],{
   cwd:root,env:{THE_ODDS_API_KEY:'fixture-key',NFL_EDGE_DATABASE_URL:'fixture-database'},timeout:10000,
  });
  return JSON.parse(stdout);
 }finally{await rm(root,{recursive:true,force:true});}
}

test('actual route never attaches matching stored quotes to schedule-only fallbacks',async()=>{
 const r=await route({quoteRows:quotes(slate[0])});
 assert.equal(r.status,200);assert.equal(r.requests,1);assert.equal(r.body.games.length,7);
 assert.ok(r.body.games.every(g=>g.schedule_only&&g.provider_event_id===null&&g.picks.length===0&&g.fresh_quotes===0));
});

test('actual route preserves priced provider card without duplicating official placeholder',async()=>{
 const g=slate[0],r=await route({events:[{id:'synthetic-provider',sport_key:'basketball_nba',home_team:g.home_team,away_team:g.away_team,commence_time:g.kickoff}],quoteRows:quotes(g)});
 assert.equal(r.status,200);assert.equal(r.body.games.length,7);
 assert.equal(r.body.games.filter(g=>g.schedule_only).length,6);
 assert.equal(r.body.games.find(g=>g.provider_event_id==='synthetic-provider').picks.length,1);
});

test('NFL route keeps its original slate and does not request an NBA schedule',async()=>{
 const game={game_id:'synthetic-nfl',home_team:'CLE',away_team:'LV',kickoff:'2026-12-01T01:20:00Z'};
 const r=await route({sport:'nfl',gameRows:[game],quoteRows:quotes(game,'nfl')});
 assert.equal(r.status,200);assert.equal(r.requests,0);assert.equal(r.body.games.length,1);
 assert.equal(r.body.games[0].game_id,'synthetic-nfl');assert.equal(r.body.games[0].picks.length,1);
 assert.equal(r.body.games[0].schedule_only,undefined);
});

test('provider schedule request failure stays unavailable rather than appearing verified',async()=>{
 const r=await route({failSchedule:true});
 assert.equal(r.status,503);assert.equal(r.body.games,undefined);
});

test('uninstalled review store preserves provider cards and reports no fallback availability',async()=>{const g=slate[0];const r=await route({storeMissing:true,events:[{id:'synthetic-provider',sport_key:'basketball_nba',home_team:g.home_team,away_team:g.away_team,commence_time:g.kickoff}],quoteRows:quotes(g)});assert.equal(r.status,200);assert.equal(r.body.games.length,1);assert.equal(r.body.games[0].picks.length,1);assert.equal(r.body.schedule_coverage.reviewed_store,'not_installed');});


test('partial provider slate with ten-minute start conflicts does not hide reviewed games',async()=>{
 const events=[slate[0],slate[2]].map((g,i)=>({id:'synthetic-shifted-'+i,sport_key:'basketball_nba',home_team:g.home_team,away_team:g.away_team,commence_time:new Date(Date.parse(g.kickoff)+600000).toISOString()}));
 const r=await route({events,quoteRows:[...quotes(slate[0]),...quotes(slate[2])]});
 assert.equal(r.status,200);assert.equal(r.requests,1);
 // Seven official games plus two unresolved provider representations, not nine unique games.
 assert.equal(r.body.games.length,9);
 const official=r.body.games.filter(g=>g.schedule_only),provider=r.body.games.filter(g=>!g.schedule_only);
 assert.equal(official.length,7);assert.equal(new Set(official.map(g=>g.official_event_id)).size,7);
 assert.equal(provider.length,2);assert.deepEqual(new Set(provider.map(g=>g.provider_event_id)),new Set(events.map(g=>g.id)));
 assert.ok(official.every(g=>g.provider_event_id===null&&g.picks.length===0&&g.fresh_quotes===0));
 assert.ok(provider.every(g=>g.picks.length===0&&g.fresh_quotes===0));
 assert.ok(events.every(e=>provider.some(g=>g.provider_event_id===e.id&&Date.parse(g.kickoff)===Date.parse(e.commence_time))));
});
