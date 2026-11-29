"""Registered development diagnostic. No downloader, price model or cutoff search."""
import csv
import hashlib
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from math import ceil, isfinite
from pathlib import Path
from random import Random
from zoneinfo import ZoneInfo

ID = 'nhl-prior-overtime-calibration-v1'
SOURCE_SHA256 = '459588b31cf4dd543f745910b018d42aa6c7ac4cbf53c9b2068e549dcb62b345'
EASTERN = ZoneInfo('America/New_York')
UTC = timezone.utc


def normalized(row):
    t = datetime.fromisoformat(row['start_time_utc'].replace('Z', '+00:00'))
    if t.tzinfo is None or t.utcoffset() is None:
        raise ValueError('Aware start required')
    t = t.astimezone(UTC)
    if (row['season'] != '2025-26' or
            not datetime(2025, 7, 1, tzinfo=UTC) <= t < datetime(2026, 7, 1, tzinfo=UTC) or
            t.astimezone(EASTERN).date().isoformat() != row['date_et']):
        raise ValueError('Registered season/Eastern date required')
    p = float(row['close_home_win_prob'])
    if not isfinite(p) or not 0 < p < 1:
        raise ValueError('Finite closing probability in (0,1) required')
    ot = str(row['overtime']).lower()
    if ot not in ('true', 'false'):
        raise ValueError('Known overtime flag required')
    gid, h, a = row['game_id'], row['home_team_id'], row['away_team_id']
    if not gid or not h or not a or h == a or not row['home_team'] or not row['away_team']:
        raise ValueError('Complete distinct identities required')
    return dict(gid=gid, home=h, away=a, t=t, p=p, ot=ot == 'true', raw=row)


def audit_rows(rows):
    if any(r['season_type'] not in ('regular', 'postseason') for r in rows):
        raise ValueError('Known season type required')
    games = [normalized(r) for r in rows if r['season_type'] == 'regular']
    if len(games) != 1312:
        raise ValueError('Require1312regular games')
    seen, starts, names, counts = set(), set(), {}, Counter()
    for g in games:
        if g['gid'] in seen:
            raise ValueError('Duplicate game ID')
        seen.add(g['gid'])
        for side in ('home', 'away'):
            team, name = g[side], g['raw'][side + '_team']
            if (team, g['t']) in starts or (team in names and names[team] != name):
                raise ValueError('Conflicting team identity/start')
            starts.add((team, g['t']))
            names[team] = name
            counts[team] += 1
    if len(counts) != 32 or set(counts.values()) != {82}:
        raise ValueError('Require32teams/82games each')
    return sorted(games, key=lambda g: (g['t'], g['gid']))


def assignments(games):
    """Use strictly prior starts and overtime; never read candidate scores/winner."""
    prior, selected, exclusions = {}, [], Counter()
    for g in sorted(games, key=lambda x: (x['t'], x['gid'])):
        previous = [prior.get(g[s]) for s in ('home', 'away')]
        if any(x is None for x in previous):
            exclusions['missing_same_season_prior'] += 1
        else:
            if any(x['t'] >= g['t'] for x in previous):
                raise ValueError('Prior must strictly precede candidate')
            eligible = []
            for i, side in enumerate(('home', 'away')):
                prev, opp = previous[i], previous[1-i]
                gap = g['t'] - prev['t']
                day_gap = (g['t'].astimezone(EASTERN).date() -
                           prev['t'].astimezone(EASTERN).date()).days
                if (timedelta(hours=18) <= gap <= timedelta(hours=36) and day_gap == 1
                        and g['t'] - opp['t'] >= timedelta(hours=48)):
                    eligible.append((side, prev))
            if len(eligible) == 1:
                side, prev = eligible[0]
                selected.append(dict(game=g, side=side, team=g[side],
                                     prior_game=prev['gid'], treated=prev['ot']))
            else:
                exclusions['no_unique_short_rest_vs_rested_opponent'] += 1
        for side in ('home', 'away'):
            prior[g[side]] = g
    return selected, dict(exclusions)


def monday(t):
    day = t.astimezone(EASTERN).date()
    return day - timedelta(days=day.weekday())


def week_vectors(records, first, last):
    sums = defaultdict(lambda: [0., 0, 0., 0])
    for r in records:
        idx = 0 if r['treated'] else 2
        bucket = sums[monday(r['t'])]
        bucket[idx] += r['residual']
        bucket[idx+1] += 1
    week, end, result = monday(first), monday(last), []
    while week <= end:
        result.append((week.isoformat(), *sums[week]))
        week += timedelta(weeks=1)
    return result


def uncertainty(weeks):
    if not weeks:
        raise ValueError('Nonempty full calendar required')
    rng, values, n = Random(20261129), [], len(weeks)
    for _ in range(20000):
        indices = []
        while len(indices) < n:
            start = rng.randrange(n)
            indices.extend((start+j) % n for j in range(4))
        totals = [sum(weeks[i][j] for i in indices[:n]) for j in range(1, 5)]
        if totals[1] and totals[3]:
            values.append(totals[0]/totals[1] - totals[2]/totals[3])
    values.sort()
    def interval(q):
        return ([values[ceil(x*len(values))-1] for x in q]
                if len(values) == 20000 else None)
    return dict(method='four_week_circular_bootstrap', seed=20261129,
                calendar_weeks=n, draws=20000, valid_draws=len(values),
                skipped_empty_group=20000-len(values),
                interval95=interval((.025, .975)), interval995=interval((.0025, .9975)))


def endpoint_record(selection):
    g, side = selection['game'], selection['side']
    scores = [float(g['raw'][k]) for k in ('home_score', 'away_score')]
    if any(not isfinite(x) or x < 0 or not x.is_integer() for x in scores) or scores[0] == scores[1]:
        raise ValueError('Valid unequal integer finals required')
    home_won = scores[0] > scores[1]
    winner = g['raw'].get('moneyline_winner')
    if winner and winner != ('home' if home_won else 'away'):
        raise ValueError('Winner conflicts with final')
    won = int(home_won if side == 'home' else not home_won)
    p = g['p'] if side == 'home' else 1-g['p']
    return dict(game_id=g['gid'], t=g['t'], side=side, treated=selection['treated'],
                won=won, probability=p, residual=won-p, brier=(won-p)**2)


def evaluate(rows):
    games = audit_rows(rows)
    selected, exclusions = assignments(games)
    treated = [s for s in selected if s['treated']]
    controls = [s for s in selected if not s['treated']]
    weeks = week_vectors([], games[0]['t'], games[-1]['t'])
    audit = dict(regular_games=len(games), teams=32, games_per_team=82,
                 excluded_postseason=len(rows)-len(games), eligible=len(selected),
                 treated=len(treated), controls=len(controls),
                 treated_teams=len({s['team'] for s in treated}), calendar_weeks=len(weeks),
                 exclusions=exclusions)
    passed = len(treated) >= 50 and len(controls) >= 150 and audit['treated_teams'] >= 15 and len(weeks) >= 12
    audit['feature_gate'] = 'sufficient' if passed else 'insufficient'
    report = dict(experiment=ID, role='exploratory_reused_development_only', audit=audit,
                  status='insufficient_feature_coverage_no_endpoint_inspection', endpoint=None,
                  groups=None, uncertainty=None, endpoint_evaluated=False,
                  strategy_validated=False, executable_roi=None)
    if not passed:
        return report
    records = [endpoint_record(s) for s in selected]
    groups = {}
    for flag, name in ((True, 'treated'), (False, 'controls')):
        group = [r for r in records if r['treated'] == flag]
        groups[name] = dict(n=len(group), wins=sum(r['won'] for r in group),
                            home=sum(r['side'] == 'home' for r in group),
                            **{key: sum(r[key] for r in group)/len(group)
                               for key in ('probability', 'residual', 'brier')})
    contrast = groups['treated']['residual'] - groups['controls']['residual']
    bounds = uncertainty(week_vectors(records, games[0]['t'], games[-1]['t']))
    interval = bounds['interval995']
    lead = interval is not None and contrast <= -.03 and interval[1] < 0
    report.update(status='exploratory_replication_lead_only' if lead else 'not_supported',
                  endpoint=contrast, groups=groups, uncertainty=bounds, endpoint_evaluated=True)
    return report


def main():
    source, output = map(Path, sys.argv[1:])
    raw = source.read_bytes()
    if len(raw) != 335103 or hashlib.sha256(raw).hexdigest() != SOURCE_SHA256:
        raise ValueError('Registered source fingerprint required')
    result = evaluate(list(csv.DictReader(raw.decode().splitlines())))
    result['source_sha256'] = SOURCE_SHA256
    with output.open('x') as f:
        json.dump(result, f, indent=2)
        f.write('\n')


if __name__ == '__main__':
    main()
