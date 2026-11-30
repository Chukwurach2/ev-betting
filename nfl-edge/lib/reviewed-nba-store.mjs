import {withReviewedNbaCoverage} from './reviewed-nba-schedule.mjs';
const fields=['official_event_id','home_team','away_team','kickoff','reviewed_at','review_valid_until','source_url'];
const canonical=g=>Object.fromEntries(fields.map(k=>[k,['kickoff','reviewed_at','review_valid_until'].includes(k)?new Date(g[k]).toISOString():g[k]]));

export function prepareReviewedNbaSchedule(rows,{now=Date.now()}={}){
 if(!Array.isArray(rows)||rows.length<1||rows.length>32||rows.some(g=>!g||Object.keys(g).some(k=>!fields.includes(k))))throw Error('Expected1to32reviewed public schedule records only');
 if(withReviewedNbaCoverage([],{now,reviewed:rows}).length!==rows.length)throw Error('Every record must be reviewed, active and upcoming');
 return rows.map(canonical);
}

export async function readReviewedNbaSchedule(client){
 try{
  const result=await client.query(`SELECT * FROM (
   SELECT DISTINCT ON (official_event_id) official_event_id,home_team,away_team,kickoff,reviewed_at,review_valid_until,source_url
   FROM public.reviewed_nba_schedule WHERE reviewed_at<=now()
   ORDER BY official_event_id,reviewed_at DESC
  ) latest WHERE kickoff>now() AND kickoff<now()+interval '8 days' AND review_valid_until>now()`);
  return {rows:result.rows.map(canonical),status:'available'};
 }catch(error){
  if(error.code==='42P01')return {rows:[],status:'not_installed'};
  if(error.code==='42501')return {rows:[],status:'not_authorized'};
  throw error;
 }
}

export async function publishReviewedNbaSchedule(client,rows,{now=Date.now()}={}){
 const prepared=prepareReviewedNbaSchedule(rows,{now});
 await client.query('BEGIN');
 try{
  for(const g of prepared){
   const values=fields.map(k=>g[k]);
   const inserted=await client.query(`INSERT INTO public.reviewed_nba_schedule
    (official_event_id,home_team,away_team,kickoff,reviewed_at,review_valid_until,source_url)
    VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (official_event_id,reviewed_at) DO NOTHING RETURNING official_event_id`,values);
   if(inserted.rowCount===0){
    const old=await client.query('SELECT official_event_id,home_team,away_team,kickoff,reviewed_at,review_valid_until,source_url FROM public.reviewed_nba_schedule WHERE official_event_id=$1 AND reviewed_at=$2',[g.official_event_id,g.reviewed_at]);
    if(old.rows.length!==1||JSON.stringify(canonical(old.rows[0]))!==JSON.stringify(g))throw Error('Conflicting immutable review version');
   }
  }
  await client.query('COMMIT');return {status:'published',records:prepared.length};
 }catch(error){await client.query('ROLLBACK').catch(()=>{});throw error;}
}
