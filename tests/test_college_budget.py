"""The CollegeFootballData / CollegeBasketballData monthly budget (#337).

On 2026-11-09 every NCAAF and NCAAM /rankings call had answered 429 `Monthly
call quota exceeded.` since November 1. CFBD's /info: free tier, 1,000 calls a
MONTH in one pool for both APIs, all used. The sources assumed 1k a day and
asked about ten questions on each of 9 to 28 refreshes a day.
"""

import collections
import importlib
import json
import os
from datetime import datetime, timedelta, timezone

import pytest
from tests.conftest import stub_requests_get

UTC = timezone.utc
NOW = datetime(2026, 11, 9, 22, 0, tzinfo=UTC)
KEY = "cfbd-k3y-that-must-never-be-written"
BASE = "https://api.collegefootballdata.com"
POLL = [{"week": 11, "polls": [{"poll": "AP Top 25", "ranks": [{"school": "Georgia", "rank": 1}]}]}]


@pytest.fixture
def college():
    return importlib.import_module("dispatcharr_ranked_matchups.sources._college_data")


class FakeResp:
    def __init__(self, status=200, body=None, remaining="900"):
        self.status_code = status
        self._body = POLL if body is None else body
        self.headers = {"X-CallLimit-Remaining": remaining} if remaining is not None else {}

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests
            raise requests.HTTPError(str(self.status_code), response=self)

    def json(self):
        return self._body


QUOTA = FakeResp(429, {"message": "Monthly call quota exceeded."}, remaining="0")


@pytest.fixture
def http(college, monkeypatch):
    """Records every request; `queue` holds the answers to hand out."""
    calls, queue = [], []

    def get(url, params=None, headers=None, timeout=None):
        calls.append((url, dict(params or {}), dict(headers or {})))
        answer = queue.pop(0) if queue else FakeResp()
        if isinstance(answer, Exception):
            raise answer
        return answer

    stub_requests_get(monkeypatch, get)
    return calls, queue


def _ask(college, now=NOW, key=KEY, path="/rankings", params=None, stale_for=None):
    kw = {} if stale_for is None else {"stale_for": stale_for}
    return college.get_json(BASE, path, params or {"year": 2026}, key, timeout=15, log_tag="t",
                            check=college.require_rows, now=now, **kw)


def test_an_answer_is_kept_for_a_day(college, http):
    """FRESH_FOR is 24 h since #363 (12 h before): see the module docstring's budget."""
    calls, _ = http
    assert _ask(college, path='/games') == POLL
    assert _ask(college, path='/games', now=NOW + timedelta(hours=23, minutes=59)) == POLL
    assert len(calls) == 1
    _ask(college, path='/games', now=NOW + timedelta(hours=24))
    assert len(calls) == 2


def test_the_key_goes_in_a_header_and_never_into_a_file(college, http):
    calls, queue = http
    _ask(college)
    queue.append(QUOTA)
    with pytest.raises(college.CollegeDataUnavailable):
        _ask(college, path="/games")
    (_url, params, headers), _ = calls
    assert headers == {"Authorization": f"Bearer {KEY}"} and KEY not in json.dumps(params)
    for name in os.listdir(college.CACHE_DIR):
        raw = open(os.path.join(college.CACHE_DIR, name), "rb").read()
        assert KEY.encode() not in raw, name


def test_the_used_up_month_stops_every_question_until_the_reset(college, http, caplog):
    calls, queue = http
    queue.append(QUOTA)
    with pytest.raises(college.CollegeDataUnavailable, match="used up until 2026-12-01T00:00:00") as exc:
        _ask(college)
    assert "1,000 calls a month" in str(exc.value)
    assert not caplog.records  # the refresh owns the single hold warning
    for later in (NOW + timedelta(hours=1), NOW + timedelta(days=10)):
        with pytest.raises(college.CollegeDataUnavailable, match="not asked"):
            _ask(college, now=later, path="/games")
    assert len(calls) == 1
    _ask(college, now=datetime(2026, 12, 1, 0, 0, 1, tzinfo=UTC))   # the new month asks again
    assert len(calls) == 2


def test_the_wait_belongs_to_the_key_that_ran_out(college, http):
    calls, queue = http
    queue.append(QUOTA)
    with pytest.raises(college.CollegeDataUnavailable):
        _ask(college)
    assert _ask(college, key="a-new-key", now=NOW + timedelta(minutes=1)) == POLL
    assert len(calls) == 2


def test_control_another_429_is_a_failure_not_a_month_long_wait(college, http):
    calls, queue = http
    queue.append(FakeResp(429, {"message": "Too many requests, slow down"}))
    with pytest.raises(college.CollegeDataUnavailable, match="HTTP 429"):
        _ask(college)
    _ask(college, now=NOW + timedelta(minutes=1))
    assert len(calls) == 2


def test_a_far_future_wait_is_ignored(college, http):
    calls, _ = http
    os.makedirs(college.CACHE_DIR, exist_ok=True)
    key_id = importlib.import_module("dispatcharr_ranked_matchups._util").key_id
    json.dump({"waits": {key_id(KEY): "2099-01-01T00:00:00+00:00"}},
              open(os.path.join(college.CACHE_DIR, "quota.json"), "w"))
    _ask(college)
    assert len(calls) == 1


def test_an_answer_clears_the_wait_and_records_the_calls_left(college, http):
    _calls, queue = http
    queue.append(QUOTA)
    with pytest.raises(college.CollegeDataUnavailable):
        _ask(college)
    _ask(college, key="a-new-key", now=NOW + timedelta(minutes=1))
    quota = json.load(open(os.path.join(college.CACHE_DIR, "quota.json")))
    key_id = importlib.import_module("dispatcharr_ranked_matchups._util").key_id
    assert quota["waits"] == {key_id(KEY): "2026-12-01T00:00:00+00:00"}   # only the new key's answer
    assert quota["calls_remaining"] == "900"


def test_another_keys_answer_does_not_clear_this_keys_wait(college, http):
    """A, then B, then A: B's answer is not A's month coming back (round-1 review)."""
    calls, queue = http
    queue.append(QUOTA)
    with pytest.raises(college.CollegeDataUnavailable):
        _ask(college)
    _ask(college, key="a-new-key", now=NOW + timedelta(minutes=1))
    with pytest.raises(college.CollegeDataUnavailable, match="not asked"):
        _ask(college, path="/games", now=NOW + timedelta(minutes=2))
    assert len(calls) == 2


def test_a_successful_answer_clears_only_its_own_keys_wait(college, http):
    calls, queue = http
    queue.append(QUOTA)
    with pytest.raises(college.CollegeDataUnavailable):
        _ask(college)
    _ask(college, now=datetime(2026, 12, 1, 0, 5, tzinfo=UTC))   # the new month
    quota = json.load(open(os.path.join(college.CACHE_DIR, "quota.json")))
    assert quota["waits"] == {}


def test_a_kept_poll_stands_in_for_a_week_and_no_longer(college, http):
    """The poll is published weekly: last week's ranks new games, where failing
    would hold the label and add none (#240)."""
    import requests
    calls, queue = http
    _ask(college, stale_for=college.POLL_STANDS_IN)
    queue.append(requests.ConnectionError("refused"))
    assert _ask(college, now=NOW + timedelta(days=7), stale_for=college.POLL_STANDS_IN) == POLL
    queue.append(QUOTA)
    assert _ask(college, now=NOW + timedelta(days=7, hours=1), stale_for=college.POLL_STANDS_IN) == POLL
    with pytest.raises(college.CollegeDataUnavailable):
        _ask(college, now=NOW + timedelta(days=8, hours=1), stale_for=college.POLL_STANDS_IN)


def test_control_without_a_stand_in_a_failure_raises_however_recent_the_answer(college, http):
    """Season reads, windows and lines have fallbacks of their own (the season
    store, the lost-day hold): the cache never answers for them after a failure."""
    import requests
    calls, queue = http
    _ask(college, path="/games")
    queue.append(requests.ConnectionError("refused"))
    with pytest.raises(college.CollegeDataUnavailable, match="request failed"):
        _ask(college, path="/games", now=NOW + timedelta(hours=25))


def test_a_malformed_poll_never_replaces_a_good_one(college, http, monkeypatch):
    """WITNESS (round-1 review): `{"poll": "AP Top 25", "ranks": null}` passed the
    shape check, was kept, and replayed for twelve hours. The parser is the check."""
    calls, queue = http
    ncaaf = importlib.import_module("dispatcharr_ranked_matchups.sources.ncaaf")
    clock = {"now": NOW}
    monkeypatch.setattr(college, "_now", lambda: clock["now"])
    assert ncaaf.NcaafSource(api_key=KEY)._fetch_rankings(2026) == {"Georgia": 1}
    clock["now"] = NOW + timedelta(hours=25)
    queue.append(FakeResp(200, [{"week": 12, "polls": [{"poll": "AP Top 25", "ranks": None}]}]))
    assert ncaaf.NcaafSource(api_key=KEY)._fetch_rankings(2026) == {"Georgia": 1}   # the kept poll
    clock["now"] = NOW + timedelta(hours=25, minutes=5)
    fixed = [{"week": 12, "polls": [{"poll": "AP Top 25", "ranks": [{"school": "Ohio State", "rank": 1}]}]}]
    queue.append(FakeResp(200, fixed))
    assert ncaaf.NcaafSource(api_key=KEY)._fetch_rankings(2026) == {"Ohio State": 1}
    assert len(calls) == 3


def test_an_ncaam_poll_with_no_readable_rank_is_not_kept(college, http, monkeypatch):
    calls, queue = http
    ncaam = importlib.import_module("dispatcharr_ranked_matchups.sources.ncaam")
    queue.append(FakeResp(200, [{"pollType": "AP Top 25", "week": 3, "team": "Duke", "ranking": "NR"}]))
    with pytest.raises(Exception, match="no readable rank"):
        ncaam.NcaamSource(api_key=KEY)._fetch_rankings(2027)
    queue.append(FakeResp(200, [{"pollType": "AP Top 25", "week": 3, "team": "Duke", "ranking": 4}]))
    assert ncaam.NcaamSource(api_key=KEY)._fetch_rankings(2027) == {"Duke": 4}
    assert len(calls) == 2


def test_a_cached_season_does_not_restart_the_season_stores_clock(college, http, monkeypatch):
    """WITNESS (round-1 review): a season fetched at hour 0 and read from the
    cache at hour 11 was remembered as an hour-11 read, so an outage at hour
    46 still simulated it. The store dates it by the answer."""
    import requests
    calls, queue = http
    store = importlib.import_module("dispatcharr_ranked_matchups.sources._season_store")
    ncaaf = importlib.import_module("dispatcharr_ranked_matchups.sources.ncaaf")
    clock = {"now": NOW}
    monkeypatch.setattr(college, "_now", lambda: clock["now"])
    monkeypatch.setattr(store, "_now", lambda: clock["now"])
    monkeypatch.setattr(ncaaf.NcaafSource, "_current_season_year", staticmethod(lambda: 2026))
    season = [{"id": 1, "homeTeam": "Georgia", "awayTeam": "Samford", "homeClassification": "fbs",
               "awayClassification": "fcs", "homePoints": 45, "awayPoints": 3, "completed": True,
               "startDate": "2026-09-06T23:00:00.000Z"}]
    queue.append(FakeResp(200, season))
    ncaaf.NcaafSource(api_key=KEY, divisions="fbs")._fetch_games_cached()
    clock["now"] = NOW + timedelta(hours=11)
    ncaaf.NcaafSource(api_key=KEY, divisions="fbs")._fetch_games_cached()   # from the cache
    assert len(calls) == 1
    key = ncaaf.NcaafSource(api_key=KEY, divisions="fbs").season_store_key()
    assert store.recall(key).read_at == NOW
    clock["now"] = NOW + timedelta(hours=46)
    queue.append(requests.ConnectionError("refused"))
    later = ncaaf.NcaafSource(api_key=KEY, divisions="fbs")
    assert later._fetch_games_cached() == [] and later.season_fallback() is None


def test_a_null_row_is_a_failure_and_is_not_kept(college, http):
    """WITNESS (round-2 review): `[null]` passed a list-only check, was kept, and
    crashed the source's loop (AttributeError) on every refresh for twelve hours."""
    calls, queue = http
    queue.append(FakeResp(200, [None]))
    with pytest.raises(college.CollegeDataUnavailable, match="a row is not an object"):
        _ask(college, path="/games")
    assert _ask(college, path="/games", now=NOW + timedelta(minutes=1)) == POLL   # asked again
    assert len(calls) == 2


def test_an_ncaam_season_chunk_of_null_rows_takes_the_season_failure_path(college, http):
    from dispatcharr_ranked_matchups.sources.base import SeasonUnavailable
    _calls, queue = http
    ncaam = importlib.import_module("dispatcharr_ranked_matchups.sources.ncaam")
    src = ncaam.NcaamSource(api_key=KEY)
    src._poll_memo = (src._season(), {"Duke": 1})
    queue.append(FakeResp(200, [None]))
    with pytest.raises(SeasonUnavailable):
        src._fetch_full_season_games()


def test_a_game_with_null_lines_has_no_spread(college, http):
    _calls, queue = http
    ncaaf = importlib.import_module("dispatcharr_ranked_matchups.sources.ncaaf")
    queue.append(FakeResp(200, [{"id": 1, "lines": None}, {"id": 3, "lines": 1},
                                {"id": 2, "lines": [None, {"provider": "consensus", "spread": -3.5}]}]))
    assert ncaaf.NcaafSource(api_key=KEY)._fetch_spreads(2026, [{"id": 1}, {"id": 2}, {"id": 3}]) == {2: 3.5}


def test_an_ncaam_game_with_non_list_lines_has_no_spread(college, http):
    from datetime import date
    _calls, queue = http
    ncaam = importlib.import_module("dispatcharr_ranked_matchups.sources.ncaam")
    queue.append(FakeResp(200, [{"gameId": 1, "lines": 1}, {"gameId": 2, "lines": None},
                                {"gameId": 3, "lines": [{"spread": -2.0}]}]))
    assert ncaam.NcaamSource(api_key=KEY)._fetch_spreads(date(2026, 11, 9), date(2026, 11, 12)) == {3: 2.0}


def test_a_wrong_shape_is_a_failure_and_is_not_kept(college, http):
    calls, queue = http
    queue.append(FakeResp(200, {"message": "Unauthorized"}))
    with pytest.raises(college.CollegeDataUnavailable, match="not a list"):
        _ask(college)
    assert _ask(college, now=NOW + timedelta(minutes=1)) == POLL   # asked again, not replayed
    assert len(calls) == 2


@pytest.mark.parametrize("now,reset", [
    (datetime(2026, 11, 9, 22, 0, tzinfo=UTC), datetime(2026, 12, 1, tzinfo=UTC)),
    (datetime(2026, 12, 31, 23, 59, tzinfo=UTC), datetime(2027, 1, 1, tzinfo=UTC)),
    (datetime(2027, 1, 31, 12, 0, tzinfo=UTC), datetime(2027, 2, 1, tzinfo=UTC)),
])
def test_the_reset_is_the_first_of_the_next_month(college, now, reset):
    assert college._next_reset(now) == reset


def test_a_month_of_refreshes_fits_the_pool(college, monkeypatch):
    """The budget the module docstring promises, measured through both real
    sources' fetch_upcoming and season walks: 31 days of a refresh every two
    hours, the longest lookahead the plugin allows (90 days, so NCAAF's window
    spans many weeks), and the NCAAM window moving every day."""
    calls = []

    def get(url, params=None, headers=None, timeout=None):
        calls.append(url)
        if url.endswith("/rankings") and "basketball" in url:
            return FakeResp(200, [{"pollType": "AP Top 25", "week": 3, "team": "Duke", "ranking": 1}])
        if url.endswith("/rankings"):
            return FakeResp(200, POLL)
        if url.endswith("/games") and "basketball" in url:
            # a game at the end of the asked window, so NCAAM goes on to ask /lines too
            return FakeResp(200, [{"id": 1, "homeTeam": "Duke", "awayTeam": "UNC",
                                   "startDate": params["endDateRange"] + "T23:00:00Z"}])
        if url.endswith("/games") and "football" in url:
            return FakeResp(200, [{"id": w, "week": w, "homeTeam": "Georgia", "awayTeam": f"Opp{w}",
                                   "homeClassification": "fbs", "awayClassification": "fbs",
                                   "startDate": (NOW + timedelta(days=7 * w)).isoformat()}
                                  for w in range(1, 13)])
        return FakeResp(200, [])

    stub_requests_get(monkeypatch, get)
    ncaaf = importlib.import_module("dispatcharr_ranked_matchups.sources.ncaaf")
    ncaam = importlib.import_module("dispatcharr_ranked_matchups.sources.ncaam")
    espn = importlib.import_module("dispatcharr_ranked_matchups.sources._espn")
    clock = {"now": NOW}
    monkeypatch.setattr(college, "_now", lambda: clock["now"])
    monkeypatch.setattr(ncaaf.NcaafSource, "_current_season_year", staticmethod(lambda: 2026))
    monkeypatch.setattr(ncaaf.NcaafPlayoffSource, "_current_season_year", staticmethod(lambda: 2026))
    monkeypatch.setattr(ncaam.NcaamSource, "_current_season_year", staticmethod(lambda: 2027))

    class _Clock(datetime):   # the windows (NCAAM's via _espn, NCAAF's own) move with the clock
        @classmethod
        def now(cls, tz=None):
            return clock["now"] if tz is not None else clock["now"].replace(tzinfo=None)

    monkeypatch.setattr(espn, "datetime", _Clock)
    monkeypatch.setattr(ncaaf, "datetime", _Clock)
    for step in range(31 * 12):
        clock["now"] = NOW + timedelta(hours=2 * step)
        for src in (ncaaf.NcaafSource(api_key=KEY),
                    ncaaf.NcaafPlayoffSource(api_key=KEY),
                    ncaam.NcaamSource(api_key=KEY)):
            try:
                src.fetch_upcoming(days_ahead=90)
            except Exception:
                pass
            # The playoff source has no regular-season walk to seed strengths
            # from (stage-only, no simulation); the two regular sources do.
            fetch_games = getattr(src, "_fetch_games_cached", None)
            if fetch_games is not None:
                fetch_games()
    by_path = collections.Counter(u.split(".com")[0][-8:] + u.split(".com")[1] for u in calls)
    print("calls in 31 days:", len(calls), dict(by_path))
    assert 250 <= len(calls) <= 350, (len(calls), by_path)   # all ten questions, ~312 measured at 24 h (#363, JAKE-2341)


def test_no_other_module_calls_the_college_apis_directly():
    """Every CFBD/CBBD request goes through `_college_data`, or a new call site
    spends the month's pool outside the budget."""
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    offenders = []
    for dirpath, dirnames, files in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in (".git", "tests", "__pycache__", "tools")]
        for name in files:
            if name.endswith(".py") and name != "_college_data.py":
                text = open(os.path.join(dirpath, name), encoding="utf-8").read()
                if ("collegefootballdata.com" in text or "collegebasketballdata.com" in text) and (
                        "get_within_deadline" in text or "import requests" in text):
                    offenders.append(name)
    assert offenders == []


@pytest.mark.parametrize('sport', ['ncaaf', 'ncaam'])
@pytest.mark.parametrize('prior', [False, True])
def test_quota_refresh_holds_previous_games_with_one_warning(
        college, http, monkeypatch, refresh_env, plugin, caplog, sport, prior):
    """A monthly refusal currently logs at the source AND refresh with a traceback."""
    import logging
    module = importlib.import_module(f'dispatcharr_ranked_matchups.sources.{sport}')
    cls = module.NcaafSource if sport == 'ncaaf' else module.NcaamSource
    write, run, read = refresh_env
    src = cls(api_key=KEY)
    if prior:
        from tests.test_keep_on_air import _row
        write([_row(plugin, 'Alabama', 'Georgia', datetime.now(UTC) + timedelta(hours=2),
                    label=src.sport_label, prefix=src.sport_prefix, cfbd_id=401, channel_id=5)])
    calls, queue = http
    queue.append(QUOTA)
    started = datetime.now(UTC)
    for _ in range(2):  # the first 429 and the already-known quota wait
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            result = run([cls(api_key=KEY)])
        warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert len(warnings) == 1, caplog.text
        assert warnings[0].levelno == logging.WARNING
        assert warnings[0].exc_info is None
        assert 'held' in warnings[0].getMessage()
        # This refresh runs on the real clock, so the reset is the first of the
        # month after TODAY. A literal date passed with that month (JAKE-1673:
        # '2026-12-01' failed every run from 2026-12-01 on).
        # Either side of a month boundary the run may straddle.
        resets = {college._next_reset(t).date().isoformat() for t in (started, datetime.now(UTC))}
        assert any(r in warnings[0].getMessage() for r in resets), resets
        assert result['status'] != 'error'
        if prior:
            assert [g['home'] for g in read()['games']] == ['Alabama']
    assert len(calls) == 1


def test_quota_kept_poll_logs_one_warning_without_traceback(college, http, caplog):
    import logging
    _calls, queue = http
    _ask(college)
    queue.append(QUOTA)
    with caplog.at_level(logging.WARNING):
        assert _ask(college, now=NOW + timedelta(hours=25), stale_for=college.POLL_STANDS_IN) == POLL
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1, caplog.text
    assert warnings[0].levelno == logging.WARNING and warnings[0].exc_info is None
    assert 'using the answer kept' in warnings[0].getMessage()


@pytest.mark.parametrize('sport', ['ncaaf', 'ncaam'])
@pytest.mark.parametrize('cached_games', [False, True])
def test_quota_refresh_combines_cached_poll_and_missing_feed_warnings(
        college, http, monkeypatch, refresh_env, caplog, sport, cached_games):
    """A kept poll and missing games/odds share the same expected quota hold."""
    import logging
    module = importlib.import_module(f'dispatcharr_ranked_matchups.sources.{sport}')
    cls = module.NcaafSource if sport == 'ncaaf' else module.NcaamSource
    clock = {'now': NOW}
    monkeypatch.setattr(college, '_now', lambda: clock['now'])
    src = cls(api_key=KEY)
    calls, queue = http
    if sport == 'ncaam':
        queue.append(FakeResp(body=[{'pollType': 'AP Top 25', 'week': 3,
                                    'team': 'Duke', 'ranking': 1}]))
    src._fetch_rankings(src._season())
    clock['now'] += timedelta(hours=25)
    if cached_games:
        # The real games readers take their answer from disk. Only the poll
        # and odds need to stand in / degrade when this quota wait is active.
        body = [{'id': 1, 'homeTeam': 'Duke', 'awayTeam': 'UNC',
                 'homeClassification': 'fbs', 'awayClassification': 'fbs',
                 'startDate': (datetime.now(UTC) + timedelta(hours=2)).isoformat()}]
        queue.append(FakeResp(body=body))
        if sport == 'ncaaf':
            src._fetch_raw_season(src._season())
        else:
            window = module.upcoming_window(7)
            src._fetch_games(window.first_day, window.last_day)
    kid = importlib.import_module('dispatcharr_ranked_matchups._util').key_id(KEY)
    college._record_quota(clock['now'], kid, wait_until=datetime(2026, 12, 1, tzinfo=UTC))
    before = len(calls)
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        result = refresh_env[1]([cls(api_key=KEY)])
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1, caplog.text
    assert warnings[0].levelno == logging.WARNING and warnings[0].exc_info is None
    assert '2026-12-01' in warnings[0].getMessage()
    assert result['status'] != 'error'
    assert len(calls) == before


def test_poll_is_fetched_once_a_day(college, http):
    calls, _queue = http
    _ask(college)
    _ask(college, now=NOW + timedelta(hours=23, minutes=59))
    assert len(calls) == 1
    _ask(college, now=NOW + timedelta(days=1))
    assert len(calls) == 2


def test_monthly_attempt_ceiling_counts_failures_across_both_apis(college, http):
    """Bad payloads and timeouts spend calls too, even though they are not cached."""
    import requests
    calls, queue = http
    for i in range(760):
        queue.append(requests.Timeout('deadline'))
        with pytest.raises(college.CollegeDataUnavailable):
            college.get_json(BASE if i % 2 else 'https://api.collegebasketballdata.com',
                             '/games', {'question': i}, KEY, timeout=1, log_tag='t',
                             check=college.require_rows, now=NOW)
    assert len(calls) == 750
    # The counter survives the next interpreter / refresh and is shared by both APIs.
    quota = json.load(open(os.path.join(college.CACHE_DIR, 'quota.json')))
    assert 750 in [u['attempts'] for u in quota['usage'].values()]
    queue.clear()
    _ask(college, now=datetime(2026, 12, 1, tzinfo=UTC), path='/games')
    assert len(calls) == 751


@pytest.mark.parametrize('sport', ['ncaaf', 'ncaam'])
def test_season_read_preserves_the_expected_quota_hold(college, http, caplog, sport):
    """A fresh poll may be cached when the season read uses the last call."""
    module = importlib.import_module(f'dispatcharr_ranked_matchups.sources.{sport}')
    cls = module.NcaafSource if sport == 'ncaaf' else module.NcaamSource
    src = cls(api_key=KEY)
    if sport == 'ncaam':
        src._poll_memo = (src._season(), {'Duke': 1})
    _calls, queue = http
    queue.append(QUOTA)
    with pytest.raises(college.CollegeQuotaUnavailable):
        src.require_season()
    assert not caplog.records  # the refresh will log the hold once


def test_unexpected_source_failure_keeps_its_traceback(refresh_env, http, caplog):
    import logging
    from dispatcharr_ranked_matchups.sources.ncaaf import NcaafSource
    from requests import ConnectionError
    _calls, queue = http
    queue.append(ConnectionError('refused'))
    with caplog.at_level(logging.WARNING):
        refresh_env[1]([NcaafSource(api_key=KEY)])
    assert any(r.levelno == logging.ERROR and r.exc_info for r in caplog.records)
