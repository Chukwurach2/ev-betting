import {mkdir,copyFile} from 'node:fs/promises';
await mkdir('dist',{recursive:true});
for(const f of ['index.html','app.js','core.mjs','style.css','ny-picks.js','arb-planner.js','private-research.js'])await copyFile(f,'dist/'+f);
await mkdir('dist/lib',{recursive:true});
await copyFile('lib/private-leans.mjs','dist/lib/private-leans.mjs');
await copyFile('lib/game-cards.mjs','dist/lib/game-cards.mjs');
await copyFile('ops/schedule-2026.json','dist/schedule-2026.json');
console.log('Built static application. Serverless handlers remain under api/.');
const {writeFile}=await import('node:fs/promises');
// Builds are offline in every environment. Provider collection is a separate,
// explicitly authorized operation with its own quota and freshness checks.
const coverage={generated_at:new Date().toISOString(),status:'not_checked_during_build',quotes_verified:false,automatic_picks:false,maximum_paid_requests:0,reason:'Builds do not request provider odds. Use timestamped runtime coverage.'};
await writeFile('dist/odds-check.json',JSON.stringify(coverage));
console.log('Odds coverage:',coverage.status,'Fresh supported pairs:',coverage.pairs?.length||0);

await copyFile('model/reports/2026-09-10-quarter-validation.json','dist/quarter-validation.json');
