// Manually reviewed public schedule facts; never a provider event/quote mapping.
const awareTime=value=>typeof value==='string'&&/(?:Z|[+-]\d{2}:\d{2})$/.test(value)&&Number.isFinite(Date.parse(value));
export function withReviewedNbaCoverage(cards,{now=Date.now(),reviewed=[]}={}){
 if(!Number.isFinite(now)||!Array.isArray(cards)||!Array.isArray(reviewed)||cards.some(c=>c.sport!=='nba'))throw Error('NBA cards and finite review time required');
 const ids=new Set(),extra=[];
 for(const g of reviewed){
  let source;try{source=new URL(g.source_url);}catch{throw Error('Official schedule source required');}
  if(typeof g.official_event_id!=='string'||!/^\d{10}$/.test(g.official_event_id)||ids.has(g.official_event_id)||
   typeof g.home_team!=='string'||!g.home_team.trim()||typeof g.away_team!=='string'||!g.away_team.trim()||g.home_team===g.away_team||
   !awareTime(g.kickoff)||!awareTime(g.reviewed_at)||!awareTime(g.review_valid_until)||
   source.origin!=='https://www.nba.com'||source.username||source.password||!source.pathname.startsWith('/game/')||!source.pathname.endsWith('-'+g.official_event_id)||source.search||source.hash||
   Date.parse(g.review_valid_until)<=Date.parse(g.reviewed_at)||Date.parse(g.review_valid_until)-Date.parse(g.reviewed_at)>86400000)throw Error('Complete unique reviewed schedule required');
  ids.add(g.official_event_id);
  const start=Date.parse(g.kickoff),review=Date.parse(g.reviewed_at),until=Date.parse(g.review_valid_until);
  if(review>now||now>=until||start<=now||start>=now+8*86400000)continue;
  // Suppress a duplicate display placeholder only. Do not adopt a provider ID,
  // attach quotes, alter priced cards, or infer settlement compatibility.
  const present=cards.filter(c=>c.home_team===g.home_team&&c.away_team===g.away_team&&Date.parse(c.kickoff)===start&&typeof c.provider_event_id==='string'&&c.provider_event_id);
  if(present.length===1&&cards.filter(c=>c.provider_event_id===present[0].provider_event_id).length===1)continue;
  extra.push({sport:'nba',game_id:'nba-official-'+g.official_event_id,
   official_event_id:g.official_event_id,provider_event_id:null,home_team:g.home_team,away_team:g.away_team,kickoff:g.kickoff,
   schedule_only:true,schedule_source_url:g.source_url,schedule_reviewed_at:g.reviewed_at,schedule_review_valid_until:g.review_valid_until,
   picks:[],coverage_target:4,shortfall:4,stored_quotes:0,fresh_quotes:0});
 }
 return [...cards,...extra].sort((a,b)=>Date.parse(a.kickoff)-Date.parse(b.kickoff));
}
