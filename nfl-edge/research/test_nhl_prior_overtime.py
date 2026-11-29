import unittest
from datetime import datetime, timedelta, timezone
from research.nhl_prior_overtime import (
    normalized, assignments, audit_rows, evaluate, endpoint_record,
    week_vectors, uncertainty, EASTERN,
)


def row(gid, t, home, away, ot=False, p='.6', hs='3', aws='2'):
    return dict(game_id=gid, start_time_utc=t.isoformat(),
                date_et=t.astimezone(EASTERN).date().isoformat(), season='2025-26',
                season_type='regular', home_team_id=home, away_team_id=away,
                home_team=home, away_team=away, overtime=str(ot), close_home_win_prob=p,
                home_score=hs, away_score=aws, moneyline_winner='home')


def small(gap=24, opponent_gap=72, away=False):
    t = datetime(2026, 1, 4, 20, tzinfo=timezone.utc)
    return [row('prior-a', t-timedelta(hours=gap), 'A', 'X', True),
            row('prior-b', t-timedelta(hours=opponent_gap), 'B', 'Y'),
            row('candidate', t, *('B', 'A') if away else ('A', 'B'))]


def selections(rows):
    return assignments([normalized(r) for r in rows])[0]


def full():
    t = datetime(2025, 10, 1, 20, tzinfo=timezone.utc)
    return [row(f'{day}-{pair}', t+timedelta(days=day*2), str(2*pair), str(2*pair+1))
            for day in range(82) for pair in range(16)]


class PriorOvertimeTests(unittest.TestCase):
    def test_prior_flag_and_away_orientation(self):
        selected = selections(small())
        self.assertEqual(len(selected), 1)
        self.assertTrue(selected[0]['treated'])
        self.assertEqual(selected[0]['prior_game'], 'prior-a')
        self.assertAlmostEqual(endpoint_record(selected[0])['residual'], .4)
        away = endpoint_record(selections(small(away=True))[0])
        self.assertEqual(away['won'], 0)
        self.assertAlmostEqual(away['probability'], .4)
        self.assertAlmostEqual(away['residual'], -.4)

    def test_current_or_future_overtime_cannot_change_past_exposure(self):
        rows = small()
        rows[-1]['overtime'] = 'True'
        self.assertTrue(selections(rows)[0]['treated'])
        rows[-1]['overtime'] = 'False'
        future = row('future', datetime(2026, 1, 8, 20, tzinfo=timezone.utc), 'A', 'B', True)
        result = selections(list(reversed(rows+[future])))
        self.assertEqual([(s['game']['gid'], s['treated']) for s in result], [('candidate', True)])
        rows[0]['overtime'] = 'False'
        self.assertFalse(selections(rows)[0]['treated'])

    def test_fixed_gap_boundaries_and_same_eastern_day_rejection(self):
        for gap in (18, 36):
            self.assertEqual(len(selections(small(gap=gap, opponent_gap=48))), 1)
        for gap, opp in ((17.99, 72), (36.01, 72), (24, 47.99), (24, 24)):
            self.assertEqual(selections(small(gap, opp)), [])
        rows = small(gap=18)
        rows[0] = row('prior-a', datetime(2026, 1, 4, 10, tzinfo=timezone.utc), 'A', 'X', True)
        rows[-1] = row('candidate', datetime(2026, 1, 5, 4, tzinfo=timezone.utc), 'A', 'B')
        # 18h start gap but both starts fall on January4Eastern.
        self.assertEqual(selections(rows), [])

    def test_missing_prior_does_not_borrow_future_history(self):
        rows = small()
        selected, counts = assignments([normalized(r) for r in rows[1:]])
        self.assertEqual(selected, [])
        self.assertEqual(counts['missing_same_season_prior'], 2)

    def test_feature_gate_can_abort_without_candidate_score_fields(self):
        rows = full()
        for r in rows:
            for key in ('home_score', 'away_score', 'moneyline_winner'):
                del r[key]
        report = evaluate(rows)
        self.assertFalse(report['endpoint_evaluated'])
        self.assertIsNone(report['groups'])
        self.assertIsNone(report['uncertainty'])
        self.assertEqual(report['audit']['eligible'], 0)
        self.assertEqual(sum(report['audit']['exclusions'].values()), 1312)

    def test_coverage_duplicates_and_unstable_team_identity_fail(self):
        rows = full()
        self.assertEqual(len(audit_rows(rows)), 1312)
        with self.assertRaises(ValueError): audit_rows(rows[:-1])
        rows[1]['game_id'] = rows[0]['game_id']
        with self.assertRaisesRegex(ValueError, 'Duplicate'): audit_rows(rows)
        rows = full()
        rows[0]['home_team'] = 'changed-name'
        with self.assertRaisesRegex(ValueError, 'Conflicting'): audit_rows(rows)
        rows = full()
        rows[16]['start_time_utc'] = rows[0]['start_time_utc']
        rows[16]['date_et'] = rows[0]['date_et']
        with self.assertRaisesRegex(ValueError, 'Conflicting'): audit_rows(rows)

    def test_registered_inputs_reject_invalid_flags_dates_and_probability(self):
        for key, value in [('overtime', ''), ('close_home_win_prob', 'nan'),
                           ('season', '2024-25'), ('date_et', '2024-01-04'),
                           ('start_time_utc', '2026-01-04T20:00:00')]:
            r = small()[-1]
            r[key] = value
            with self.subTest(key=key), self.assertRaises(ValueError): normalized(r)

    def test_invalid_endpoint_or_winner_conflict_fails(self):
        for key, value in [('away_score', '3'), ('home_score', 'nan'),
                           ('home_score', '-1'), ('moneyline_winner', 'away')]:
            rows = small()
            rows[-1][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                endpoint_record(selections(rows)[0])

    def test_full_calendar_retains_empty_leading_and_trailing_weeks(self):
        first = datetime(2025, 10, 6, tzinfo=timezone.utc)
        last = datetime(2025, 10, 28, tzinfo=timezone.utc)
        records = [dict(t=datetime(2025, 10, 14, tzinfo=timezone.utc), treated=True, residual=.3)]
        weeks = week_vectors(records, first, last)
        self.assertEqual(len(weeks), 5)  # firstUTCstart is still SundayEastern
        self.assertEqual(weeks[0][1:], (0., 0, 0., 0))
        self.assertEqual(weeks[-1][1:], (0., 0, 0., 0))

    def test_seeded_intervals_and_missing_group_draws(self):
        weeks = [('2026-01-05', .2, 2, .0, 4)]
        a = uncertainty(weeks)
        self.assertEqual(a, uncertainty(weeks))
        self.assertEqual(a['valid_draws'], 20000)
        self.assertEqual(a['interval95'], [.1, .1])
        self.assertEqual(a['interval995'], [.1, .1])
        sparse = [('a', 0., 0, 0., 1)]*8
        sparse[0] = ('a', .2, 1, 0., 1)
        b = uncertainty(sparse)
        self.assertGreater(b['skipped_empty_group'], 0)
        self.assertIsNone(b['interval995'])


if __name__ == '__main__':
    unittest.main()
