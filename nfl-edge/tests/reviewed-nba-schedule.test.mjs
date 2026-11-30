import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {withReviewedNbaCoverage} from '../lib/reviewed-nba-schedule.mjs';
const rows=JSON.parse(readFileSync(new URL('./fixtures/reviewed-nba-nov30.json',import.meta.url),'utf8'));
const coverage=(cards,options={})=>withReviewedNbaCoverage(cards,{reviewed:rows,...options});
const now=Date.parse('2026-11-30T02:06:10Z');
const provider=(g,changes={})=>({sport:'nba',game_id:'nba-fixture',provider_event_id:'fixture',home_team:g.home_team,away_team:g.away_team,kickoff:g.kickoff,picks:[{synthetic:true}],...changes});

test('all seven missing official games get source-labelled, unpriced coverage',()=>{
 const cards=coverage([],{now});
 assert.equal(cards.length,7);
 assert.equal(new Set(cards.map(c=>c.game_id)).size,7);
 assert.equal(cards.reduce((n,c)=>n+c.shortfall,0),28);
 for(const c of cards){
  assert.equal(c.schedule_only,true);assert.equal(c.provider_event_id,null);
  assert.deepEqual(c.picks,[]);assert.equal(c.stored_quotes,0);assert.equal(c.fresh_quotes,0);
  assert.ok(c.schedule_source_url.startsWith('https://www.nba.com/game/'));
  assert.equal(c.schedule_reviewed_at,'2026-11-30T01:05:10Z');
 }
});

test('unique provider card suppresses only its exact duplicate display placeholder',()=>{
 const card=provider(rows[0]);const result=coverage([card],{now});
 assert.equal(result.length,7);assert.equal(result.find(c=>c.game_id==='nba-fixture'),card);
 assert.deepEqual(card.picks,[{synthetic:true}]);
 assert.ok(!result.some(c=>c.official_event_id===rows[0].official_event_id));
});

test('time, both teams and provider identity are all required for display suppression',()=>{
 for(const changes of [{kickoff:'2026-12-01T00:10:00Z'},{away_team:'Wrong'},{home_team:'Wrong'},{provider_event_id:null}]){
  assert.equal(coverage([provider(rows[0],changes)],{now}).filter(c=>c.schedule_only).length,7);
 }
});

test('ambiguous provider rows and reused provider IDs do not suppress coverage',()=>{
 const a=provider(rows[0]);
 assert.equal(coverage([a,{...a,game_id:'duplicate'}],{now}).filter(c=>c.schedule_only).length,7);
 const b=provider(rows[1],{game_id:'other'});
 assert.equal(coverage([a,b],{now}).filter(c=>c.schedule_only).length,7);
});

test('unreviewed future, expired and already-started schedule entries disappear',()=>{
 assert.equal(coverage([],{now:Date.parse('2026-11-30T01:05:09Z')}).length,0);
 assert.equal(coverage([],{now:Date.parse('2026-12-01T01:05:10Z')}).length,0);
 assert.equal(coverage([],{now:Date.parse(rows[0].kickoff)}).length,5);
 const far={...rows[0],kickoff:'2026-12-09T00:00:00Z'};
 assert.equal(coverage([],{now,reviewed:[far]}).length,0);
});

test('invalid source, naive time, duplicate official IDs and overlong review fail closed',()=>{
 for(const changes of [{source_url:'https://example.com/game/x-0022600312'},
  {source_url:'https://user@www.nba.com/game/x-0022600312'},
  {source_url:rows[0].source_url+'?private=anything'},
  {kickoff:'2026-12-01T00:00:00'},{review_valid_until:'2026-12-02T01:05:10Z'},
  {official_event_id:22600312},{away_team:rows[0].home_team}]){
  assert.throws(()=>coverage([],{now,reviewed:[{...rows[0],...changes}]}));
 }
 assert.throws(()=>coverage([],{now,reviewed:[rows[0],rows[0]]}));
 assert.throws(()=>coverage([{sport:'nfl'}],{now}));
 assert.throws(()=>coverage([],{now:NaN}));
});

test('catalog data cannot inject picks or prices and no input is mutated',()=>{
 const injected=Object.freeze({...rows[0],picks:[{american_odds:999}],fresh_quotes:100});
 const inputs=Object.freeze([Object.freeze(provider(rows[1]))]);
 const result=coverage(inputs,{now,reviewed:Object.freeze([injected])});
 const c=result.find(c=>c.schedule_only);
 assert.deepEqual(c.picks,[]);assert.equal(c.fresh_quotes,0);assert.equal(c.american_odds,undefined);
 assert.equal(inputs.length,1);assert.deepEqual(injected.picks,[{american_odds:999}]);
});

test('production helper has no hardcoded schedule data',()=>assert.deepEqual(withReviewedNbaCoverage([],{now}),[]));
