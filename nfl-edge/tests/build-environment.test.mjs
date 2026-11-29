import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp, mkdir, writeFile, readFile, access, rm} from 'node:fs/promises';
import {execFile} from 'node:child_process';
import {promisify} from 'node:util';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {fileURLToPath} from 'node:url';

const execute=promisify(execFile);
const build=fileURLToPath(new URL('../ops/build.mjs',import.meta.url));
const assets=['index.html','app.js','core.mjs','style.css','ny-picks.js','arb-planner.js','private-research.js',
  'lib/private-leans.mjs','lib/game-cards.mjs','ops/schedule-2026.json',
  'model/reports/2026-09-10-quarter-validation.json'];

async function builtFixture(environment){
  const root=await mkdtemp(join(tmpdir(),'nfl-offline-build-'));
  try{
    for(const name of assets){
      const path=join(root,name);
      await mkdir(join(path,'..'),{recursive:true});
      await writeFile(path,'fixture:'+name);
    }
    const guard=join(root,'network-guard.mjs'),log=join(root,'fetch-attempts');
    await writeFile(guard,"import {appendFileSync} from 'node:fs';\nglobalThis.fetch=async()=>{appendFileSync(process.env.FETCH_AUDIT_FILE,'attempt\\n');throw Error('Network disabled by test');};\n");
    // No user environment or credentials enter this subprocess. The placeholder
    // key exercises the formerly paid production path behind a network guard.
    const env={THE_ODDS_API_KEY:'fixture-not-a-real-key',FETCH_AUDIT_FILE:log};
    if(environment!==undefined)env.VERCEL_ENV=environment;
    await execute(process.execPath,['--import',guard,build],{cwd:root,env,timeout:10000});
    let fetched=false;
    try{await access(log);fetched=true;}catch(error){if(error.code!=='ENOENT')throw error;}
    const receipt=JSON.parse(await readFile(join(root,'dist/odds-check.json'),'utf8'));
    const copied=await readFile(join(root,'dist/index.html'),'utf8');
    const copiedSchedule=await readFile(join(root,'dist/schedule-2026.json'),'utf8');
    return {fetched,receipt,copied,copiedSchedule};
  }finally{await rm(root,{recursive:true,force:true});}
}

test('actual build never calls provider fetch in production or any other environment',async()=>{
  for(const environment of ['production','preview','development',undefined,'Production','custom']){
    const {fetched,receipt}=await builtFixture(environment);
    assert.equal(fetched,false,String(environment));
    assert.equal(receipt.maximum_paid_requests,0);
    assert.equal(receipt.quotes_verified,false);
    assert.equal(receipt.automatic_picks,false);
  }
});

test('offline build preserves static assets and emits an honest unverified receipt',async()=>{
  const {receipt,copied,copiedSchedule}=await builtFixture('production');
  assert.equal(copied,'fixture:index.html');
  assert.equal(copiedSchedule,'fixture:ops/schedule-2026.json');
  assert.equal(receipt.status,'not_checked_during_build');
  assert.ok(Number.isFinite(Date.parse(receipt.generated_at)));
  assert.equal(receipt.checked_at,undefined);
  assert.equal(receipt.event,undefined);
  assert.equal(receipt.pairs,undefined);
  assert.ok(!JSON.stringify(receipt).includes('fixture-not-a-real-key'));
});
