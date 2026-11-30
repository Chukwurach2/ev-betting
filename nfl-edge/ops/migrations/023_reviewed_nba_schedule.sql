-- Original reviewed schedule metadata only. No quotes, provider IDs or journals.
CREATE TABLE IF NOT EXISTS public.reviewed_nba_schedule (
 official_event_id text NOT NULL CHECK (official_event_id ~ '^[0-9]{10}$'),
 home_team text NOT NULL CHECK (length(btrim(home_team))>0),
 away_team text NOT NULL CHECK (length(btrim(away_team))>0 AND away_team<>home_team),
 kickoff timestamptz NOT NULL,
 reviewed_at timestamptz NOT NULL,
 review_valid_until timestamptz NOT NULL,
 source_url text NOT NULL CHECK (source_url LIKE 'https://www.nba.com/game/%'),
 PRIMARY KEY (official_event_id,reviewed_at),
 CHECK (review_valid_until>reviewed_at AND review_valid_until<=reviewed_at+interval '24 hours')
);
ALTER TABLE public.reviewed_nba_schedule ENABLE ROW LEVEL SECURITY;
