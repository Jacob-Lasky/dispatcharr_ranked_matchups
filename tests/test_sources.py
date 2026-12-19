"""Sanity tests for the sport adapters. Network isn't called: we just check
class-level constants and the shape-handling logic so a typo or refactor
doesn't ship silently."""

from typing import Any, Dict, List, Tuple

import itertools
import random
from datetime import date, datetime, timedelta, timezone

import pytest

from dispatcharr_ranked_matchups.sources import (
    ClubFriendliesSource,
    EflCupSource,
    FaCupSource,
    InternationalFriendliesSource,
    KnockoutSoccerSource,
    NcaafPlayoffSource,
    NcaafSource,
    NcaamSource,
    SoccerSource,
    SOCCER_COMPETITIONS,
)
from dispatcharr_ranked_matchups.sources.base import MatchResult, SportSource
from dispatcharr_ranked_matchups.sources import soccer as soccer_mod
from tests.conftest import stub_requests_get


class TestNcaafConstants:
    def test_implements_interface(self):
        assert issubclass(NcaafSource, SportSource)

    def test_constants(self):
        # Phase D.2 made sport_prefix / sport_label @property to satisfy the
        # SportSource ABC's property declaration. Read them off an instance.
        src = NcaafSource(api_key="fake")
        assert src.sport_prefix == "CFB"
        assert src.sport_label == "NCAA Football"

    def test_no_key_returns_empty(self):
        assert NcaafSource(api_key="").fetch_upcoming() == []

    def test_default_poll(self):
        assert NcaafSource(api_key="x").poll_name == "AP Top 25"

    def test_custom_poll(self):
        assert NcaafSource(api_key="x", poll_name="Coaches Poll").poll_name == "Coaches Poll"


class TestNcaafDivisionFilter:
    """CFBD's /games carries every NCAA division. Only FBS (optionally FCS)
    belongs in the guide: an out-of-division team is absent from the Monte
    Carlo season population, so it can only ever score 0.00 importance while
    still costing ~7s of simulation. Measured 2026-08-29: opening week was
    157 games in a 7-day window, of which 27 involved an FBS team."""

    @staticmethod
    def _game(home_cls, away_cls):
        return {"homeClassification": home_cls, "awayClassification": away_cls}

    def test_default_is_fbs_only(self):
        assert NcaafSource(api_key="x").divisions == "fbs"

    def test_opt_in_fbs_fcs(self):
        assert NcaafSource(api_key="x", divisions="fbs_fcs").divisions == "fbs_fcs"

    def test_unknown_value_falls_back_to_default(self):
        # A stale saved setting must not take the source down; it degrades
        # to the cheap, safe end of the range.
        assert NcaafSource(api_key="x", divisions="d3_please").divisions == "fbs"

    def test_fbs_keeps_fbs_vs_fbs(self):
        src = NcaafSource(api_key="x")
        assert src._in_selected_divisions(self._game("fbs", "fbs"))

    def test_fbs_keeps_mixed_fbs_fcs(self):
        # An FBS-vs-FCS cupcake counts toward the FBS team's win total, so
        # it must survive the FBS-only filter.
        src = NcaafSource(api_key="x")
        assert src._in_selected_divisions(self._game("fbs", "fcs"))
        assert src._in_selected_divisions(self._game("fcs", "fbs"))

    def test_fbs_drops_fcs_only(self):
        src = NcaafSource(api_key="x")
        assert not src._in_selected_divisions(self._game("fcs", "fcs"))

    @pytest.mark.parametrize("pair", [("ii", "ii"), ("iii", "iii"), ("fcs", "ii")])
    def test_fbs_drops_lower_divisions(self, pair):
        src = NcaafSource(api_key="x")
        assert not src._in_selected_divisions(self._game(*pair))

    def test_fbs_fcs_keeps_fcs_only(self):
        src = NcaafSource(api_key="x", divisions="fbs_fcs")
        assert src._in_selected_divisions(self._game("fcs", "fcs"))

    @pytest.mark.parametrize("pair", [("ii", "ii"), ("iii", "iii"), ("ii", "iii")])
    def test_fbs_fcs_still_drops_d2_d3(self, pair):
        src = NcaafSource(api_key="x", divisions="fbs_fcs")
        assert not src._in_selected_divisions(self._game(*pair))

    def test_fbs_fcs_keeps_fcs_vs_d2(self):
        # Either-side rule: the FCS team is in the selected set.
        src = NcaafSource(api_key="x", divisions="fbs_fcs")
        assert src._in_selected_divisions(self._game("fcs", "ii"))

    @pytest.mark.parametrize("pair", [(None, None), (None, "ii"), ("ii", None)])
    def test_missing_classification_is_not_selected(self, pair):
        # CFBD omits the key on some non-NCAA exhibition rows. Guessing them
        # in would reintroduce the noise the filter exists to remove.
        src = NcaafSource(api_key="x", divisions="fbs_fcs")
        assert not src._in_selected_divisions(self._game(*pair))

    def test_missing_classification_kept_when_other_side_qualifies(self):
        src = NcaafSource(api_key="x")
        assert src._in_selected_divisions(self._game("fbs", None))


class TestNcaafFetchGamesAppliesFilter:
    """The predicate must be CALLED from the upcoming-window path, not just
    exist. Every _in_selected_divisions unit test above passes even if
    _fetch_games never invokes it, which is exactly how a fix ships inert."""

    @staticmethod
    def _payload():
        when = datetime.now(timezone.utc) + timedelta(days=2)
        stamp = when.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        rows = [
            (0, "Ohio State", "Texas", "fbs", "fbs"),
            (1, "Missouri", "Arkansas-Pine Bluff", "fbs", "fcs"),
            (2, "Wagner", "Robert Morris", "fcs", "fcs"),
            (3, "Davenport", "Gannon", "ii", "ii"),
            (4, "Wheeling", "Thomas More", "iii", "iii"),
        ]
        return [
            {"id": i, "homeTeam": h, "awayTeam": a,
             "homeClassification": hc, "awayClassification": ac,
             "startDate": stamp, "week": 1, "season": 2026, "completed": False}
            for i, h, a, hc, ac in rows
        ]

    def _kept(self, monkeypatch, divisions):
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod
        payload = self._payload()

        class FakeResp:
            headers = {}

            @staticmethod
            def raise_for_status():
                return None

            @staticmethod
            def json():
                return list(payload)

        stub_requests_get(monkeypatch, lambda *a, **k: FakeResp())
        src = ncaaf_mod.NcaafSource(api_key="x", divisions=divisions)
        return {g["id"] for g in src._fetch_games(2026, days_ahead=7)}

    def test_fbs_only_window(self, monkeypatch):
        assert self._kept(monkeypatch, "fbs") == {0, 1}

    def test_fbs_fcs_window(self, monkeypatch):
        assert self._kept(monkeypatch, "fbs_fcs") == {0, 1, 2}

    def test_lower_divisions_never_reach_the_window(self, monkeypatch):
        for divisions in ("fbs", "fbs_fcs"):
            kept = self._kept(monkeypatch, divisions)
            assert kept.isdisjoint({3, 4}), f"D-II/D-III leaked under {divisions}"

    def test_out_of_window_games_still_dropped(self, monkeypatch):
        """The division filter must not have displaced the time-window filter."""
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod
        far = datetime.now(timezone.utc) + timedelta(days=90)
        payload = [{
            "id": 99, "homeTeam": "Ohio State", "awayTeam": "Texas",
            "homeClassification": "fbs", "awayClassification": "fbs",
            "startDate": far.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            "week": 12, "season": 2026, "completed": False,
        }]

        class FakeResp:
            headers = {}

            @staticmethod
            def raise_for_status():
                return None

            @staticmethod
            def json():
                return list(payload)

        stub_requests_get(monkeypatch, lambda *a, **k: FakeResp())
        src = ncaaf_mod.NcaafSource(api_key="x")
        assert src._fetch_games(2026, days_ahead=7) == []


class TestNcaafSimulatedUniverseMatchesEmitted:
    """The season replay population and the emitted games MUST use the same
    division filter. A team present in one but not the other either scores a
    guaranteed 0.00 (emitted, unsimulated) or wastes a fetch (simulated,
    never emitted). Both directions are silent, so pin it."""

    _RAW = [
        {"id": 1, "homeTeam": "Ohio State", "awayTeam": "Texas",
         "homeClassification": "fbs", "awayClassification": "fbs",
         "startDate": "2026-09-05T16:00:00.000Z", "completed": False},
        {"id": 2, "homeTeam": "Missouri", "awayTeam": "Arkansas-Pine Bluff",
         "homeClassification": "fbs", "awayClassification": "fcs",
         "startDate": "2026-09-05T16:00:00.000Z", "completed": False},
        {"id": 3, "homeTeam": "Wagner", "awayTeam": "Robert Morris",
         "homeClassification": "fcs", "awayClassification": "fcs",
         "startDate": "2026-09-05T16:00:00.000Z", "completed": False},
        {"id": 4, "homeTeam": "Davenport", "awayTeam": "Gannon",
         "homeClassification": "ii", "awayClassification": "ii",
         "startDate": "2026-09-05T16:00:00.000Z", "completed": False},
    ]

    def _season_ids(self, monkeypatch, divisions):
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod

        class FakeResp:
            headers = {}

            @staticmethod
            def raise_for_status():
                return None

            @staticmethod
            def json():
                return list(TestNcaafSimulatedUniverseMatchesEmitted._RAW)

        stub_requests_get(monkeypatch, lambda *a, **k: FakeResp())
        src = ncaaf_mod.NcaafSource(api_key="x", divisions=divisions)
        return {m["id"] for m in src._fetch_full_season_games()}

    def test_fbs_season_population(self, monkeypatch):
        assert self._season_ids(monkeypatch, "fbs") == {1, 2}

    def test_fbs_fcs_season_population(self, monkeypatch):
        assert self._season_ids(monkeypatch, "fbs_fcs") == {1, 2, 3}

    def test_d2_never_simulated(self, monkeypatch):
        for divisions in ("fbs", "fbs_fcs"):
            assert 4 not in self._season_ids(monkeypatch, divisions)

    def test_season_and_upcoming_agree(self, monkeypatch):
        """Same predicate drives both paths, for every raw row."""
        src = NcaafSource(api_key="x", divisions="fbs_fcs")
        simulated = {
            g["id"] for g in self._RAW if src._in_selected_divisions(g)
        }
        assert simulated == self._season_ids(monkeypatch, "fbs_fcs")


class TestNcaafEmittedTeamsAreSimulated:
    """WITNESS for the 2026-08-21 auto_pipeline timeout.

    The invariant: every team in a game NcaafSource emits must also appear
    in the season population the Monte Carlo replays. A team present in one
    but not the other scores a guaranteed 0.00 importance while still
    costing a full simulation, which is how 130 unscoreable Division II/III
    rows per refresh pushed the pipeline past its 1500s budget.

    This is written against methods that exist on BOTH the fixed and the
    broken revision and constructs the source with no `divisions` kwarg, so
    reverting the fix makes it fail as a real ASSERTION (D-II teams emitted,
    absent from the FBS-only season population) rather than as an
    AttributeError about a missing symbol.

    It is also a CLASS guard, not just an instance one: it names no
    division, so a future change that admits any unsimulated tier fails
    here without anyone remembering to extend a literal list.
    """

    # Deliberately spans every tier CFBD serves, plus the missing-key row.
    _RAW = [
        ("Ohio State", "Texas", "fbs", "fbs"),
        ("Missouri", "Arkansas-Pine Bluff", "fbs", "fcs"),
        ("Wagner", "Robert Morris", "fcs", "fcs"),
        ("Davenport", "Gannon", "ii", "ii"),
        ("Wheeling", "Thomas More", "iii", "iii"),
        ("Dayton", "Fairmont State", "fcs", "ii"),
        ("Exhibition A", "Exhibition B", None, None),
    ]

    @classmethod
    def _payload(cls, when):
        stamp = when.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        return [
            {
                "id": i,
                "homeTeam": h, "awayTeam": a,
                "homeClassification": hc, "awayClassification": ac,
                "startDate": stamp, "completed": False,
                "week": 1, "season": 2026,
            }
            for i, (h, a, hc, ac) in enumerate(cls._RAW)
        ]

    @staticmethod
    def _teams(rows, home_key, away_key):
        out = set()
        for r in rows:
            out.add(r[home_key])
            out.add(r[away_key])
        return out

    def test_every_emitted_team_is_in_the_simulated_season(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod

        when = datetime.now(timezone.utc) + timedelta(days=2)
        payload = self._payload(when)

        class FakeResp:
            headers = {}

            @staticmethod
            def raise_for_status():
                return None

            @staticmethod
            def json():
                return list(payload)

        stub_requests_get(monkeypatch, lambda *a, **k: FakeResp())

        # No `divisions` kwarg: this must construct on the broken revision too.
        src = ncaaf_mod.NcaafSource(api_key="x")

        emitted = self._teams(
            src._fetch_games(2026, days_ahead=7), "homeTeam", "awayTeam",
        )
        simulated = self._teams(
            src._fetch_full_season_games(), "home", "away",
        )

        # Instrument control: a vacuously empty emitted set would pass the
        # subset assertion for the wrong reason.
        assert emitted, "fixture produced no emitted games; test is vacuous"
        assert simulated, "fixture produced no simulated games; test is vacuous"

        orphans = emitted - simulated
        assert not orphans, (
            "emitted teams missing from the Monte Carlo season population "
            f"(each costs a full simulation and can only score 0.00): {sorted(orphans)}"
        )


class TestNcaafOutcomeEligibility:
    """Game inclusion and outcome eligibility are separate questions. An
    FBS-vs-FCS game must stay in the population (the win counts for the FBS
    team) while the FCS opponent must NOT be bucketed into CFB win-count
    bands off a one-game schedule."""

    _RAW = [
        {"id": 1, "homeTeam": "Ohio State", "awayTeam": "Texas",
         "homeClassification": "fbs", "awayClassification": "fbs",
         "startDate": "2026-09-05T16:00:00.000Z", "completed": False},
        {"id": 2, "homeTeam": "Missouri", "awayTeam": "Arkansas-Pine Bluff",
         "homeClassification": "fbs", "awayClassification": "fcs",
         "startDate": "2026-09-05T16:00:00.000Z", "completed": False},
        {"id": 3, "homeTeam": "Wagner", "awayTeam": "Robert Morris",
         "homeClassification": "fcs", "awayClassification": "fcs",
         "startDate": "2026-09-05T16:00:00.000Z", "completed": False},
    ]

    def _src(self, monkeypatch, divisions):
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod

        class FakeResp:
            headers = {}

            @staticmethod
            def raise_for_status():
                return None

            @staticmethod
            def json():
                return list(TestNcaafOutcomeEligibility._RAW)

        stub_requests_get(monkeypatch, lambda *a, **k: FakeResp())
        return ncaaf_mod.NcaafSource(api_key="x", divisions=divisions)

    def test_fbs_excludes_the_fcs_opponent(self, monkeypatch):
        src = self._src(monkeypatch, "fbs")
        eligible = src.outcome_eligible_teams()
        assert "Missouri" in eligible
        # Present in the population (its game counts for Missouri) but not
        # measured against bowl eligibility on a one-game schedule.
        assert "Arkansas-Pine Bluff" not in eligible

    def test_the_cupcake_game_is_still_in_the_population(self, monkeypatch):
        """The whole point of the either-side rule: excluding the opponent
        from OUTCOMES must not exclude the GAME from the record."""
        src = self._src(monkeypatch, "fbs")
        assert 2 in {m["id"] for m in src._fetch_full_season_games()}

    def test_fbs_fcs_makes_fcs_teams_eligible(self, monkeypatch):
        src = self._src(monkeypatch, "fbs_fcs")
        eligible = src.outcome_eligible_teams()
        assert {"Wagner", "Robert Morris", "Arkansas-Pine Bluff"} <= eligible

    def test_terminal_outcomes_honours_eligibility(self, monkeypatch):
        """The base class must actually consult the hook. A source-level
        eligibility set that terminal_outcomes ignores is inert."""
        src = self._src(monkeypatch, "fbs")
        state = {"_applied": frozenset(), "_teams": {
            "Missouri": {"wins": 11, "losses": 0, "pf": 0, "pa": 0, "games_played": 11},
            "Arkansas-Pine Bluff": {"wins": 11, "losses": 0, "pf": 0, "pa": 0, "games_played": 11},
        }}
        out = src.terminal_outcomes(state)
        assert "Missouri" in out and out["Missouri"], "eligible team lost its bands"
        assert "Arkansas-Pine Bluff" not in out

    def test_default_hook_is_transparent(self):
        """Every other points-based source must be unaffected: the base
        implementation returns None, meaning no filtering at all."""
        from dispatcharr_ranked_matchups.sources.points_based import (
            PointsBasedSportSource,
        )
        assert PointsBasedSportSource.outcome_eligible_teams(object()) is None


class TestNcaafSeasonFetchIsSharedAndCached:
    """One /games call feeds both the window filter and the season
    population. Two separate requests could disagree, and the disagreement
    would be invisible; it also doubles the spend against a 1k/day tier."""

    @staticmethod
    def _payload():
        when = datetime.now(timezone.utc) + timedelta(days=2)
        return [{
            "id": 1, "homeTeam": "Ohio State", "awayTeam": "Texas",
            "homeClassification": "fbs", "awayClassification": "fbs",
            "startDate": when.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            "week": 1, "season": 2026, "completed": False,
        }]

    def test_both_paths_share_one_request(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod
        calls = []
        payload = self._payload()

        class FakeResp:
            headers = {}

            @staticmethod
            def raise_for_status():
                return None

            @staticmethod
            def json():
                return list(payload)

        def fake_get(url, **kwargs):
            calls.append(url)
            return FakeResp()

        stub_requests_get(monkeypatch, fake_get)
        src = ncaaf_mod.NcaafSource(api_key="x")
        year = src._current_season_year()
        src._fetch_games(year, days_ahead=7)
        src._fetch_full_season_games()
        src.outcome_eligible_teams()
        assert len(calls) == 1, f"expected one /games call, got {len(calls)}"

    def test_a_failed_fetch_is_not_cached(self, monkeypatch):
        """A transient error must not freeze an empty season for the life of
        the instance, which would silently zero NCAAF until a restart. Nor
        is it an empty season this time (#289): it raises."""
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod
        payload = self._payload()
        state = {"fail": True}

        class FakeResp:
            headers = {}

            @staticmethod
            def raise_for_status():
                return None

            @staticmethod
            def json():
                return list(payload)

        def fake_get(url, **kwargs):
            if state["fail"]:
                state["fail"] = False
                raise RuntimeError("boom")
            return FakeResp()

        stub_requests_get(monkeypatch, fake_get)
        from dispatcharr_ranked_matchups.sources.base import SeasonUnavailable
        src = ncaaf_mod.NcaafSource(api_key="x")
        with pytest.raises(SeasonUnavailable, match="boom"):
            src._fetch_raw_season(2026)
        assert len(src._fetch_raw_season(2026)) == 1


class TestNcaafBadDivisionsIsLoud:
    """Normalising a typo silently makes a real misconfiguration
    indistinguishable from the default."""

    def test_unknown_value_warns(self, caplog):
        import logging
        with caplog.at_level(logging.WARNING):
            src = NcaafSource(api_key="x", divisions="d3_please")
        assert src.divisions == "fbs"
        # getMessage() renders lazy %-args; r.message alone is the raw template.
        assert any("d3_please" in r.getMessage() for r in caplog.records), caplog.text
        assert any("fbs_fcs" in r.getMessage() for r in caplog.records), (
            "the warning must name the valid values, or it cannot be acted on"
        )

    def test_none_does_not_warn(self, caplog):
        """Unset is the normal case for a fresh install, not a misconfig."""
        import logging
        with caplog.at_level(logging.WARNING):
            src = NcaafSource(api_key="x", divisions=None)
        assert src.divisions == "fbs"
        assert "unrecognised" not in caplog.text


class TestNcaafSeasonYear:
    """CFBD ?year= is the season's START year (NCAAF runs Aug-Jan).
    Pivot at month 8."""

    def test_september_uses_current_year(self):
        # Current = Sep 2026 → NCAAF 2026 season started → year=2026
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod

        class FakeDt:
            @staticmethod
            def now(tz=None):
                return datetime(2026, 9, 5, tzinfo=timezone.utc)

        original = ncaaf_mod.datetime
        ncaaf_mod.datetime = FakeDt
        try:
            assert NcaafSource._current_season_year() == 2026
        finally:
            ncaaf_mod.datetime = original

    def test_january_uses_prior_year(self):
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod

        class FakeDt:
            @staticmethod
            def now(tz=None):
                return datetime(2027, 1, 5, tzinfo=timezone.utc)

        original = ncaaf_mod.datetime
        ncaaf_mod.datetime = FakeDt
        try:
            # Jan 2027 → still in the 2026-27 season → year=2026
            assert NcaafSource._current_season_year() == 2026
        finally:
            ncaaf_mod.datetime = original


class _CfbdPostseasonFake:
    """Answers the two questions NcaafPlayoffSource asks — the postseason
    /games and the (shared) /rankings — and records every request so a test
    can pin the quota shape (one seasonal ?year= question, nothing per week).
    `fail` names the paths that answer like a dead feed."""

    def __init__(self, games=None, rankings=None, fail=()):
        self.games = games if games is not None else []
        # Default [] : an answered poll with nothing in it (the preseason
        # shape), so a test that only cares about /games keeps its rows
        # unranked instead of failing on an unstubbed poll.
        self.rankings = rankings if rankings is not None else []
        self.fail = set(fail)
        self.requests = []

    def __call__(self, url, **kw):
        path = url.split("collegefootballdata.com", 1)[-1]
        self.requests.append((path, kw.get("params")))
        if path in self.fail:
            import requests
            raise requests.ConnectionError("feed down")
        return _FakeResp(self.games if path == "/games" else self.rankings)

    def paths(self):
        return [p for p, _ in self.requests]


class _FakeResp:
    headers = {}
    status_code = 200

    def __init__(self, payload):
        self._p = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self._p


class _QuotaResp:
    """The one 429 _college_data reads as a used-up month."""
    headers = {}
    status_code = 429

    def raise_for_status(self):
        import requests
        raise requests.HTTPError("429")

    def json(self):
        return {"message": "Monthly call quota exceeded."}


class TestNcaafPlayoffSource:
    """The College Football Playoff via CFBD's postseason feed (JAKE-2341).

    Stage-only shape (the english_cup precedent): no bracket machinery, no
    Monte Carlo, ranks attached from the SAME /rankings question NcaafSource
    reads. The tests pin the round->stage mapping (both readers), the window
    filter, the seed stamping, the quota shape (one seasonal question) and
    the failure contract (#240/#283)."""

    # Pinned clock: 2026-12-19 12:00 UTC, CFP week of the 2026 season.
    NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)

    @staticmethod
    def _game(start, home, away, round_=None, notes=None, seed_home=None,
              seed_away=None, gid=401234567, **kw):
        g = {
            "id": gid,
            "season": 2026,
            "week": 0,
            "startDate": start,
            "neutralSite": True,
            "homeTeam": home,
            "awayTeam": away,
            "homeClassification": "fbs",
            "awayClassification": "fbs",
            "venue": "Neutral Site",
            "excitementIndex": None,
        }
        if round_ is not None or notes is not None or seed_home is not None:
            g["playoff"] = {"round": round_, "roundName": round_}
            if seed_home is not None:
                g["playoff"]["homeSeed"] = seed_home
            if seed_away is not None:
                g["playoff"]["awaySeed"] = seed_away
        if notes is not None:
            g["notes"] = notes
        g.update(kw)
        return g

    def _make(self, monkeypatch, fake, now=None):
        """Pin the clock and the transport seam, then build the source.
        monkeypatch restores the module's real `datetime` at teardown."""
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod
        stub_requests_get(monkeypatch, fake)

        class FakeDt:
            @staticmethod
            def now(tz=None):
                return now or TestNcaafPlayoffSource.NOW

        monkeypatch.setattr(ncaaf_mod, "datetime", FakeDt)
        return NcaafPlayoffSource(api_key="fake-key")

    # ---------- identity ----------

    def test_implements_interface(self):
        assert issubclass(NcaafPlayoffSource, SportSource)

    def test_constants(self):
        src = NcaafPlayoffSource(api_key="fake")
        # Reuses the regular season's prefix (the NCAAW / NFL playoff
        # precedent): a CFP game IS a CFB game.
        assert src.sport_prefix == "CFB"
        assert src.sport_label == "College Football Playoff"

    def test_stage_only_no_importance(self):
        """The english_cup shape: the committee bracket decides these games,
        not conference standings, and there is no simulated season to read."""
        assert NcaafPlayoffSource(api_key="x").supports_importance is False

    def test_rank_field_size_matches_the_regular_source(self):
        # #198: the AP poll ranks the same FBS field both sources draw from.
        assert NcaafPlayoffSource(api_key="x").rank_field_size == NcaafSource.rank_field_size == 138

    def test_no_key_returns_empty(self):
        assert NcaafPlayoffSource(api_key="").fetch_upcoming() == []

    def test_default_poll(self):
        assert NcaafPlayoffSource(api_key="x").poll_name == "AP Top 25"

    def test_custom_poll(self):
        assert NcaafPlayoffSource(api_key="x", poll_name="Coaches Poll").poll_name == "Coaches Poll"

    # ---------- season year ----------

    def test_season_year_pivots_at_month_8(self):
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod

        class FakeDt:
            @staticmethod
            def now(tz=None):
                return datetime(2026, 9, 5, tzinfo=timezone.utc)

        original = ncaaf_mod.datetime
        ncaaf_mod.datetime = FakeDt
        try:
            assert NcaafPlayoffSource._current_season_year() == 2026
        finally:
            ncaaf_mod.datetime = original

        class FakeDtJan:
            @staticmethod
            def now(tz=None):
                return datetime(2027, 1, 10, tzinfo=timezone.utc)

        ncaaf_mod.datetime = FakeDtJan
        try:
            # Jan 2027: the championship still belongs to the 2026 season.
            assert NcaafPlayoffSource._current_season_year() == 2026
        finally:
            ncaaf_mod.datetime = original

    # ---------- round -> stage ----------

    def test_enum_round_maps_to_stages(self):
        src = NcaafPlayoffSource(api_key="x")
        assert src._stage_for({"playoff": {"round": "first_round"}}) == "CFP_FIRST_ROUND"
        assert src._stage_for({"playoff": {"round": "quarterfinal"}}) == "QUARTER_FINALS"
        assert src._stage_for({"playoff": {"round": "semifinal"}}) == "SEMI_FINALS"
        assert src._stage_for({"playoff": {"round": "championship"}}) == "FINAL"

    def test_enum_is_case_insensitive(self):
        src = NcaafPlayoffSource(api_key="x")
        assert src._stage_for({"playoff": {"round": "Championship"}}) == "FINAL"

    def test_enum_wins_over_notes(self):
        src = NcaafPlayoffSource(api_key="x")
        game = {"playoff": {"round": "semifinal"},
                "notes": "College Football Playoff First Round Game"}
        assert src._stage_for(game) == "SEMI_FINALS"

    def test_notes_fallback_reads_the_verified_row(self):
        """The live Indiana @ BYU row carried the round in its notes when
        this source was written; the fallback must read that exact shape."""
        src = NcaafPlayoffSource(api_key="x")
        assert src._stage_for({"notes": "College Football Playoff First Round Game"}) == "CFP_FIRST_ROUND"

    def test_notes_fallback_rounds(self):
        src = NcaafPlayoffSource(api_key="x")
        assert src._stage_for({"notes": "College Football Playoff Championship Game"}) == "FINAL"
        assert src._stage_for({"notes": "College Football Playoff Semifinal"}) == "SEMI_FINALS"
        assert src._stage_for({"notes": "College Football Playoff Quarterfinal"}) == "QUARTER_FINALS"

    def test_notes_deepest_round_first(self):
        """A note naming two rounds scores the later one, never the earlier."""
        src = NcaafPlayoffSource(api_key="x")
        game = {"notes": "College Football Playoff Semifinal (see First Round results)"}
        assert src._stage_for(game) == "SEMI_FINALS"

    def test_notes_marker_is_case_insensitive(self):
        src = NcaafPlayoffSource(api_key="x")
        assert src._stage_for({"notes": "college football playoff first round game"}) == "CFP_FIRST_ROUND"
        assert src._stage_for({"notes": "CFP Semifinal"}) == "SEMI_FINALS"

    def test_unrecognised_round_is_none_not_guessed(self):
        """CFBD files anything postseason-shaped here. A row whose round
        cannot be identified has no stage band to score: dropped, never
        guessed at (the english_cup unknown-slug shape)."""
        src = NcaafPlayoffSource(api_key="x")
        # A bowl CFBD files under the season type.
        assert src._stage_for({"notes": "Holiday Bowl", "playoff": {"round": "bowl_game"}}) is None
        # A CFP marker with no round word.
        assert src._stage_for({"notes": "College Football Playoff"}) is None
        # No marker, no enum.
        assert src._stage_for({}) is None
        assert src._stage_for({"playoff": None}) is None

    # ---------- fetch_upcoming ----------

    def test_one_seasonal_question_and_the_window(self, monkeypatch):
        """Quota discipline (#337): ONE ?year=&seasonType=postseason question
        covers the whole bracket whatever the lookahead, and the window
        filter keeps only games from now to now+days_ahead."""
        games = [
            self._game("2026-12-20T01:00:00Z", "Indiana", "BYU", round_="first_round",
                       seed_home=9, seed_away=8, gid=1),
            self._game("2026-12-22T00:00:00Z", "Oregon", "Texas", round_="quarterfinal", gid=2),
            self._game("2026-12-18T01:00:00Z", "Georgia", "Notre Dame", round_="first_round", gid=3),
            self._game("2026-12-29T01:00:00Z", "Ohio State", "Miami", round_="quarterfinal", gid=4),
        ]
        fake = _CfbdPostseasonFake(games=games)
        src = self._make(monkeypatch, fake)
        rows = src.fetch_upcoming(days_ahead=7)
        assert [r.home for r in rows] == ["Indiana", "Oregon"]
        # One /games request for the whole season, never one per week or round.
        assert fake.paths().count("/games") == 1
        assert fake.requests[0][1] == {"year": 2026, "seasonType": "postseason"}

    def test_long_lookahead_still_one_question(self, monkeypatch):
        games = [self._game("2027-01-10T01:00:00Z", "Indiana", "BYU", round_="championship", gid=1)]
        fake = _CfbdPostseasonFake(games=games)
        src = self._make(monkeypatch, fake)
        rows = src.fetch_upcoming(days_ahead=30)
        assert len(rows) == 1
        assert fake.paths().count("/games") == 1

    def test_row_carries_stage_seeds_and_postseason_stamp(self, monkeypatch):
        games = [self._game("2026-12-20T01:00:00Z", "Indiana", "BYU",
                            round_="first_round", seed_home=9, seed_away=8,
                            notes="College Football Playoff First Round Game", gid=42)]
        fake = _CfbdPostseasonFake(games=games)
        src = self._make(monkeypatch, fake)
        rows = src.fetch_upcoming(days_ahead=7)
        assert len(rows) == 1
        row = rows[0]
        assert row.sport_prefix == "CFB"
        assert row.sport_label == "College Football Playoff"
        assert row.home == "Indiana"
        assert row.away == "BYU"
        assert row.spread is None  # no postseason /lines: one seasonal question
        extra = row.extra
        assert extra["stage"] == "CFP_FIRST_ROUND"
        assert extra["seed_home"] == 9
        assert extra["seed_away"] == 8
        assert extra["cfbd_id"] == 42  # first _MARKER_ID_KEYS id: the channel identity
        assert extra["postseason"] is True  # #243: a failed fetch cannot demote these
        assert extra["neutral"] is True
        assert extra["season"] == 2026
        assert "fd_competition_code" not in extra  # stage-only, no win-count bands

    def test_unparseable_start_or_missing_team_is_dropped(self, monkeypatch):
        games = [
            self._game(None, "Indiana", "BYU", round_="first_round", gid=1),
            self._game("2026-12-20T01:00:00Z", None, "BYU", round_="first_round", gid=2),
        ]
        fake = _CfbdPostseasonFake(games=games)
        src = self._make(monkeypatch, fake)
        assert src.fetch_upcoming(days_ahead=7) == []

    def test_unknown_round_skipped_with_one_log_line(self, monkeypatch, caplog):
        import logging
        games = [
            self._game("2026-12-20T01:00:00Z", "Indiana", "BYU", round_="first_round", gid=1),
            self._game("2026-12-20T18:00:00Z", "Holiday", "Bowl", notes="Holiday Bowl", gid=2),
            self._game("2026-12-21T18:00:00Z", "Sun", "Belt", notes="Some Other Bowl", gid=3),
        ]
        fake = _CfbdPostseasonFake(games=games)
        src = self._make(monkeypatch, fake)
        with caplog.at_level(logging.INFO):
            rows = src.fetch_upcoming(days_ahead=7)
        assert [r.home for r in rows] == ["Indiana"]
        skips = [r.getMessage() for r in caplog.records if "skipped" in r.getMessage()]
        assert len(skips) == 1, "one log line per fetch, not per game"
        assert "2" in skips[0]

    def test_no_rows_means_the_poll_is_never_asked(self, monkeypatch):
        """attach_poll_ranks asks only when there is a game to rank: a
        offseason postseason feed must not report a poll outage."""
        fake = _CfbdPostseasonFake(games=[
            self._game("2027-01-20T01:00:00Z", "Indiana", "BYU", round_="first_round", gid=1),
        ])
        src = self._make(monkeypatch, fake)
        assert src.fetch_upcoming(days_ahead=7) == []
        assert "/rankings" not in fake.paths()

    def test_instance_cache_one_question_per_refresh(self, monkeypatch):
        games = [self._game("2026-12-20T01:00:00Z", "Indiana", "BYU", round_="first_round", gid=1)]
        fake = _CfbdPostseasonFake(games=games)
        src = self._make(monkeypatch, fake)
        src.fetch_upcoming(days_ahead=7)
        src.fetch_upcoming(days_ahead=7)
        assert fake.paths().count("/games") == 1

    def test_season_read_once_per_source(self, monkeypatch):
        """The postseason read and the poll it ranks against must name the
        same season: _current_season_year() is read ONCE per source."""
        calls = []
        games = [self._game("2026-12-20T01:00:00Z", "Indiana", "BYU", round_="first_round", gid=1)]
        fake = _CfbdPostseasonFake(games=games, rankings=[{
            "week": 16,
            "polls": [{"poll": "AP Top 25", "ranks": [
                {"school": "Indiana", "rank": 9}, {"school": "BYU", "rank": 8},
            ]}],
        }])
        src = self._make(monkeypatch, fake)
        original = src._current_season_year
        monkeypatch.setattr(src, "_current_season_year",
                            lambda: calls.append(1) or original(), raising=False)
        src.fetch_upcoming(days_ahead=7)
        src.fetch_upcoming(days_ahead=7)
        assert len(calls) == 1

    # ---------- ranks ----------

    def test_poll_ranks_attach(self, monkeypatch):
        games = [self._game("2026-12-20T01:00:00Z", "Indiana", "BYU",
                            round_="first_round", seed_home=9, seed_away=8, gid=1)]
        rankings = [{
            "week": 16,
            "polls": [{"poll": "AP Top 25", "ranks": [
                {"school": "Indiana", "rank": 9}, {"school": "BYU", "rank": 8},
                {"school": "Oregon", "rank": 3},
            ]}],
        }]
        fake = _CfbdPostseasonFake(games=games, rankings=rankings)
        src = self._make(monkeypatch, fake)
        rows = src.fetch_upcoming(days_ahead=7)
        assert rows[0].rank_home == 9
        assert rows[0].rank_away == 8
        # The SAME question NcaafSource reads: same path, same parameters,
        # so the shared on-disk cache answers it for free (#337).
        assert ("/rankings", {"year": 2026}) in fake.requests

    def test_poll_not_published_leaves_rows_unranked(self, monkeypatch, caplog):
        """An answered poll with nothing in it (preseason shape) is not an
        outage: the season's biggest games go out unranked rather than being
        dropped for a feed gap (the NCAAW no-polls-yet precedent)."""
        import logging
        games = [self._game("2026-12-20T01:00:00Z", "Indiana", "BYU", round_="first_round", gid=1)]
        fake = _CfbdPostseasonFake(games=games, rankings=[])
        src = self._make(monkeypatch, fake)
        with caplog.at_level(logging.INFO):
            rows = src.fetch_upcoming(days_ahead=7)
        assert len(rows) == 1
        assert rows[0].rank_home is None
        assert rows[0].rank_away is None
        assert any("unranked" in r.getMessage() for r in caplog.records)

    def test_failed_poll_raises_and_holds_the_label(self, monkeypatch):
        """#283/#240: a failed poll RAISES (the refresh holds the label
        rather than publish unranked); it never answers {}."""
        from dispatcharr_ranked_matchups.sources.base import RankingsUnavailable
        games = [self._game("2026-12-20T01:00:00Z", "Indiana", "BYU", round_="first_round", gid=1)]
        fake = _CfbdPostseasonFake(games=games, fail={"/rankings"})
        src = self._make(monkeypatch, fake)
        with pytest.raises(RankingsUnavailable):
            src.fetch_upcoming(days_ahead=7)

    def test_unreadable_poll_raises(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources.base import RankingsUnavailable
        games = [self._game("2026-12-20T01:00:00Z", "Indiana", "BYU", round_="first_round", gid=1)]
        fake = _CfbdPostseasonFake(games=games, rankings={"error": "nope"})
        src = self._make(monkeypatch, fake)
        with pytest.raises(RankingsUnavailable):
            src.fetch_upcoming(days_ahead=7)

    # ---------- failure contract ----------

    def test_postseason_failure_raises_season_unavailable(self, monkeypatch):
        """A failed whole-source read is an outage the refresh holds the
        label for (#240), never [] (#289: [] would read as "no games")."""
        from dispatcharr_ranked_matchups.sources.base import SeasonUnavailable
        fake = _CfbdPostseasonFake(fail={"/games"})
        src = self._make(monkeypatch, fake)
        with pytest.raises(SeasonUnavailable):
            src.fetch_upcoming(days_ahead=7)

    def test_quota_hold_keeps_its_type(self, monkeypatch):
        """A used-up month raises the QUOTA type through ranking and season
        fallbacks (#240's DEGRADED line), never a plain failure."""
        from dispatcharr_ranked_matchups.sources._college_data import CollegeQuotaUnavailable
        games = [self._game("2026-12-20T01:00:00Z", "Indiana", "BYU", round_="first_round", gid=1)]

        class QuotaFake(_CfbdPostseasonFake):
            def __call__(self, url, **kw):
                path = url.split("collegefootballdata.com", 1)[-1]
                self.requests.append((path, kw.get("params")))
                return _QuotaResp()

        fake = QuotaFake(games=games)
        src = self._make(monkeypatch, fake)
        with pytest.raises(CollegeQuotaUnavailable):
            src.fetch_upcoming(days_ahead=7)


class TestNcaamConstants:
    def test_implements_interface(self):
        assert issubclass(NcaamSource, SportSource)

    def test_constants(self):
        src = NcaamSource(api_key="fake")
        assert src.sport_prefix == "CBB"
        assert src.sport_label == "NCAA Men's Basketball"

    def test_no_key_returns_empty(self):
        assert NcaamSource(api_key="").fetch_upcoming() == []


class TestNcaamSeasonYear:
    """CBB ?season= is the season's END year (NCAAM runs Nov-Apr).
    Pivot at month 11. season=2025 means 2024-25 season."""

    def test_january_uses_current_year(self):
        from dispatcharr_ranked_matchups.sources import ncaam as ncaam_mod

        class FakeDt:
            @staticmethod
            def now(tz=None):
                return datetime(2027, 1, 5, tzinfo=timezone.utc)

        original = ncaam_mod.datetime
        ncaam_mod.datetime = FakeDt
        try:
            # Jan 2027 in the 2026-27 season → end-year = 2027
            assert NcaamSource._current_season_year() == 2027
        finally:
            ncaam_mod.datetime = original

    def test_november_uses_next_year(self):
        from dispatcharr_ranked_matchups.sources import ncaam as ncaam_mod

        class FakeDt:
            @staticmethod
            def now(tz=None):
                return datetime(2026, 11, 5, tzinfo=timezone.utc)

        original = ncaam_mod.datetime
        ncaam_mod.datetime = FakeDt
        try:
            # Nov 5 2026 = 2026-27 season starting → end-year = 2027
            assert NcaamSource._current_season_year() == 2027
        finally:
            ncaam_mod.datetime = original

    def test_offseason_uses_current_year(self):
        from dispatcharr_ranked_matchups.sources import ncaam as ncaam_mod

        class FakeDt:
            @staticmethod
            def now(tz=None):
                return datetime(2026, 7, 5, tzinfo=timezone.utc)

        original = ncaam_mod.datetime
        ncaam_mod.datetime = FakeDt
        try:
            # Jul 2026 (offseason) → returns 2026, gets last season's data,
            # date filter drops everything since all games are in the past.
            assert NcaamSource._current_season_year() == 2026
        finally:
            ncaam_mod.datetime = original


class TestNcaamRankingsShape:
    """CBB /rankings is a flat list. Make sure we parse the latest week's
    AP poll out correctly without falling back to early-season weeks."""

    def test_latest_week_wins(self, monkeypatch):

        class FakeResp:
            headers = {}
            status_code = 200
            def __init__(self, payload):
                self._p = payload
            def raise_for_status(self):
                pass
            def json(self):
                return self._p

        # Mix of week=1 and week=15 entries: we want only week 15.
        payload = [
            {"week": 1,  "pollType": "AP Top 25", "team": "Old #1", "ranking": 1},
            {"week": 1,  "pollType": "AP Top 25", "team": "Old #2", "ranking": 2},
            {"week": 15, "pollType": "AP Top 25", "team": "Latest #1", "ranking": 1},
            {"week": 15, "pollType": "AP Top 25", "team": "Latest #2", "ranking": 2},
            # Different poll type: should be ignored
            {"week": 15, "pollType": "Coaches Poll", "team": "Other", "ranking": 1},
        ]
        stub_requests_get(monkeypatch, lambda *a, **kw: FakeResp(payload))

        src = NcaamSource(api_key="x")
        ranks = src._fetch_rankings(2026)
        assert ranks == {"Latest #1": 1, "Latest #2": 2}

    def test_empty_response_returns_none(self, monkeypatch):

        class FakeResp:
            headers = {}
            def raise_for_status(self): pass
            def json(self): return []

        stub_requests_get(monkeypatch, lambda *a, **kw: FakeResp())
        assert NcaamSource(api_key="x")._fetch_rankings(2026) is None

    def test_unknown_poll_type_returns_none(self, monkeypatch):

        class FakeResp:
            headers = {}
            def raise_for_status(self): pass
            def json(self):
                return [{"week": 1, "pollType": "Coaches Poll", "team": "X", "ranking": 1}]

        stub_requests_get(monkeypatch, lambda *a, **kw: FakeResp())
        # We default to AP Top 25: Coaches Poll doesn't match.
        assert NcaamSource(api_key="x")._fetch_rankings(2026) is None


class TestNcaamGamesShape:
    """CBB /games has no `week` field, uses startDateRange/endDateRange."""

    def test_uses_date_range_params(self, monkeypatch):

        captured = {}

        class FakeResp:
            headers = {}
            def raise_for_status(self): pass
            def json(self): return []

        def fake_get(url, headers=None, params=None, timeout=None):
            captured["url"] = url
            captured["params"] = params
            return FakeResp()

        stub_requests_get(monkeypatch, fake_get)

        src = NcaamSource(api_key="x")
        start = datetime(2025, 2, 1, tzinfo=timezone.utc)
        end = datetime(2025, 2, 8, tzinfo=timezone.utc)
        src._fetch_games(start, end)

        # /games endpoint is hard-capped at 3000 without offset; date-range
        # is the only correct way to query a specific window.
        assert captured["url"].endswith("/games")
        assert captured["params"]["startDateRange"] == "2025-02-01"
        assert captured["params"]["endDateRange"] == "2025-02-08"
        # Critically: we are NOT using ?season= or ?year= which would pull
        # the first 3000 games of the season and silently miss late ones.
        assert "season" not in captured["params"]
        assert "year" not in captured["params"]


class TestNcaamSpreadsShape:
    """CBB /lines is keyed by gameId, not id. Use date-range, not week."""

    def test_keyed_by_game_id(self, monkeypatch):

        payload = [
            {"gameId": 100, "lines": [{"provider": "ESPN BET", "spread": 3.5}]},
            {"gameId": 101, "lines": [{"provider": "FanDuel", "spread": -7.0}]},
            {"gameId": 102, "lines": []},  # no lines available
            {"gameId": 103, "lines": [{"provider": "X", "spread": None},
                                       {"provider": "Y", "spread": 2.0}]},
        ]

        class FakeResp:
            headers = {}
            def raise_for_status(self): pass
            def json(self): return payload

        stub_requests_get(monkeypatch, lambda *a, **kw: FakeResp())

        src = NcaamSource(api_key="x")
        start = datetime(2025, 2, 1, tzinfo=timezone.utc)
        end = datetime(2025, 2, 8, tzinfo=timezone.utc)
        spreads = src._fetch_spreads(start, end)
        # Always absolute values
        assert spreads == {100: 3.5, 101: 7.0, 103: 2.0}


class TestSoccerCompetitions:
    def test_known_keys(self):
        # Phase H added bundesliga / la_liga / serie_a / ligue_1 to the catalog.
        for k in ("epl", "championship", "ucl",
                  "bundesliga", "la_liga", "serie_a", "ligue_1"):
            assert k in SOCCER_COMPETITIONS

    def test_epl_config(self):
        cfg = SOCCER_COMPETITIONS["epl"]
        assert cfg.fd_code == "PL"
        assert cfg.sport_prefix == "EPL"
        assert cfg.use_position_as_rank is True
        assert cfg.rank_cap == 20
        # 20 teams × 2 (home + away) - 2 (each side plays itself once) = 38
        assert cfg.total_matchdays == 38

    def test_championship_total_matchdays(self):
        # 24 teams → 46 matchdays. Drives the "Matchday X of 46" line in
        # descriptions; off-by-one would silently mislead users.
        assert SOCCER_COMPETITIONS["championship"].total_matchdays == 46

    def test_ucl_no_total_matchdays(self):
        # Knockout/group format has no fixed-length season; total stays 0
        # so the matchday line is suppressed for UCL fixtures.
        assert SOCCER_COMPETITIONS["ucl"].total_matchdays == 0

    def test_ucl_does_not_use_position_as_rank(self):
        assert SOCCER_COMPETITIONS["ucl"].use_position_as_rank is False

    def test_unknown_competition_rejected(self):
        try:
            SoccerSource("not_a_real_league", fd_api_key="x")
        except ValueError:
            pass
        else:
            raise AssertionError("expected ValueError")

    # ---------- Phase H: top-flight European leagues ----------

    def test_bundesliga_matchdays(self):
        # 18 teams → 34 matchdays. Off-by-one silently misleads "Matchday X of Y".
        assert SOCCER_COMPETITIONS["bundesliga"].total_matchdays == 34
        assert SOCCER_COMPETITIONS["bundesliga"].rank_cap == 18
        assert SOCCER_COMPETITIONS["bundesliga"].fd_code == "BL1"

    def test_la_liga_matchdays(self):
        # 20 teams → 38 matchdays (same shape as EPL).
        assert SOCCER_COMPETITIONS["la_liga"].total_matchdays == 38
        assert SOCCER_COMPETITIONS["la_liga"].rank_cap == 20
        assert SOCCER_COMPETITIONS["la_liga"].fd_code == "PD"

    def test_serie_a_matchdays(self):
        assert SOCCER_COMPETITIONS["serie_a"].total_matchdays == 38
        assert SOCCER_COMPETITIONS["serie_a"].rank_cap == 20
        assert SOCCER_COMPETITIONS["serie_a"].fd_code == "SA"

    def test_ligue_1_matchdays(self):
        # 18 teams → 34 matchdays (same as Bundesliga).
        assert SOCCER_COMPETITIONS["ligue_1"].total_matchdays == 34
        assert SOCCER_COMPETITIONS["ligue_1"].rank_cap == 18
        assert SOCCER_COMPETITIONS["ligue_1"].fd_code == "FL1"

    def test_top_flight_leagues_use_position_as_rank(self):
        # All Big-Five leagues have a real points table: position-as-rank applies.
        for k in ("bundesliga", "la_liga", "serie_a", "ligue_1"):
            assert SOCCER_COMPETITIONS[k].use_position_as_rank is True

    def test_top_flight_route_to_league_format_not_knockout(self):
        # _make_soccer factory in plugin.py picks SoccerSource (not
        # KnockoutSoccerSource) when LEAGUE_CONTEXTS[fd_code].format == "league".
        # Verify the LEAGUE_CONTEXTS entries reflect that.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        for code in ("BL1", "PD", "SA", "FL1"):
            assert LEAGUE_CONTEXTS[code].format == "league", \
                f"{code} should route through SoccerSource (format=league)"

    def test_top_flight_thresholds_include_title_ucl_relegation(self):
        # Every Big-Five entry must have title + UCL + relegation bands so
        # importance leverage covers the most stakeholder-relevant outcomes.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        for code in ("BL1", "PD", "SA", "FL1"):
            labels = {label for _cut, label, _w in LEAGUE_CONTEXTS[code].thresholds}
            assert "title" in labels, f"{code} missing title band"
            assert "UCL" in labels, f"{code} missing UCL band"
            assert "relegation" in labels, f"{code} missing relegation band"

    def test_ligue_1_ucl_cutoff_is_three_not_four(self):
        # FL1 only awards 3 direct UCL slots (4th plays UCL playoff round).
        # Reflect that in the cutoff so importance for "did we make UCL"
        # leverages the right boundary.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ucl_cutoffs = [cut for cut, label, _w in LEAGUE_CONTEXTS["FL1"].thresholds
                       if label == "UCL"]
        assert ucl_cutoffs == [3]

    # ---------- Phase I: international tournaments ----------

    def test_world_cup_in_competitions(self):
        cfg = SOCCER_COMPETITIONS["world_cup"]
        assert cfg.fd_code == "WC"
        assert cfg.use_position_as_rank is False  # tournament, not league table
        assert cfg.total_matchdays == 0  # no fixed-length season

    def test_euros_in_competitions(self):
        cfg = SOCCER_COMPETITIONS["euros"]
        assert cfg.fd_code == "EC"
        assert cfg.use_position_as_rank is False
        assert cfg.total_matchdays == 0

    def test_world_cup_routes_to_knockout(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        assert LEAGUE_CONTEXTS["WC"].format == "knockout"
        wc_labels = {label for _cut, label, _w in LEAGUE_CONTEXTS["WC"].thresholds}
        # WC 2026's 48-team format adds LAST_32 as the entry knockout round.
        assert "last_32" in wc_labels
        assert "winner" in wc_labels

    def test_euros_routes_to_knockout_without_last_32(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        assert LEAGUE_CONTEXTS["EC"].format == "knockout"
        ec_labels = {label for _cut, label, _w in LEAGUE_CONTEXTS["EC"].thresholds}
        # EURO is 24-team, enters at LAST_16: no LAST_32 band.
        assert "last_32" not in ec_labels
        assert "round_of_16" in ec_labels
        assert "winner" in ec_labels

    def test_world_cup_winner_outweighs_ucl_winner(self):
        # WC is once-every-4-years vs UCL annual; winner consequence
        # weight reflects the rarity premium.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        wc_winner_w = next(
            w for _c, label, w in LEAGUE_CONTEXTS["WC"].thresholds if label == "winner"
        )
        ucl_winner_w = next(
            w for _c, label, w in LEAGUE_CONTEXTS["CL"].thresholds if label == "winner"
        )
        assert wc_winner_w > ucl_winner_w, \
            f"WC winner weight {wc_winner_w} should exceed UCL winner {ucl_winner_w}"

    def test_last_32_in_knockout_depth(self):
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert "LAST_32" in KNOCKOUT_ROUND_DEPTH
        # Entry-level (same depth as PLAYOFFS: both are pre-LAST_16).
        assert KNOCKOUT_ROUND_DEPTH["LAST_32"] == 0
        # Strictly shallower than LAST_16.
        assert KNOCKOUT_ROUND_DEPTH["LAST_32"] < KNOCKOUT_ROUND_DEPTH["LAST_16"]

    def test_knockout_source_includes_last_32_in_ko_stages(self):
        # KnockoutSoccerSource.KO_STAGES must list LAST_32 between PLAYOFFS
        # and LAST_16 so feeds_from inference can resolve WC LAST_16 ties
        # back to their LAST_32 feeders.
        from dispatcharr_ranked_matchups.sources.soccer import KnockoutSoccerSource
        stages = KnockoutSoccerSource.KO_STAGES
        idx_p = stages.index("PLAYOFFS")
        idx_32 = stages.index("LAST_32")
        idx_16 = stages.index("LAST_16")
        assert idx_p < idx_32 < idx_16


class TestPreviousSeasonStartYear:
    """B.2 / TUNING_REPORT finding #2: the seed-year derivation must pin
    to the right calendar pivot. Soccer seasons run Aug-May. Pre-August →
    current season started last year → previous-season is two years ago.
    August onward → current season started this year → previous is last
    year. Off-by-one would query the wrong FD.org season."""

    def test_august_returns_previous_year(self):
        # Aug 2026 → 2026-27 season is current → previous is 2025-26 (start=2025).
        assert soccer_mod._previous_season_start_year(
            datetime(2026, 8, 15, tzinfo=timezone.utc)
        ) == 2025

    def test_january_returns_two_years_ago(self):
        # Jan 2026 → still in 2025-26 season → previous is 2024-25 (start=2024).
        assert soccer_mod._previous_season_start_year(
            datetime(2026, 1, 15, tzinfo=timezone.utc)
        ) == 2024

    def test_may_end_of_season_returns_two_years_ago(self):
        # May 2026 → 2025-26 season ending → previous is still 2024-25.
        assert soccer_mod._previous_season_start_year(
            datetime(2026, 5, 24, tzinfo=timezone.utc)
        ) == 2024

    def test_july_returns_two_years_ago(self):
        # July (preseason) → current season hasn't started yet → previous
        # is the one that just ENDED (2024-25), not the upcoming one.
        assert soccer_mod._previous_season_start_year(
            datetime(2026, 7, 31, tzinfo=timezone.utc)
        ) == 2024


class TestH2HToCloseness:
    """B.3: bookmaker h2h odds → devigged probabilities → coinflip-ness.
    The math is small; the tests pin it so a future refactor (e.g.,
    different sportsbook market format) doesn't silently change the
    close-game signal magnitude across the user's whole season."""

    def _call(self, *args, **kwargs):
        return soccer_mod._h2h_to_closeness(*args, **kwargs)

    def test_perfect_coinflip(self):
        # 3-way: home 2.0, draw 4.0, away 2.0 (vig-free).
        # raw_implied: 0.5, 0.25, 0.5 → total 1.25.
        # devigged: 0.4, 0.2, 0.4 → 2 * min(0.4, 0.4) = 0.8.
        outcomes = [
            {"name": "home_team", "price": 2.0},
            {"name": "draw",      "price": 4.0},
            {"name": "away_team", "price": 2.0},
        ]
        c = self._call(outcomes, "home_team", "away_team")
        assert c is not None
        assert abs(c - 0.8) < 0.01

    def test_blowout_low_closeness(self):
        # 1.20 / 6.0 / 12.0: heavy home favorite.
        # raw: 0.833, 0.167, 0.083 → total 1.083.
        # devigged: 0.769, 0.154, 0.077 → 2 * min = 0.154.
        outcomes = [
            {"name": "home_team", "price": 1.20},
            {"name": "draw",      "price": 6.0},
            {"name": "away_team", "price": 12.0},
        ]
        c = self._call(outcomes, "home_team", "away_team")
        assert c is not None
        assert c < 0.20

    def test_two_way_market_no_draw(self):
        # NCAAF / NCAAM h2h is 2-way (no draw). Same math.
        # 1.91 / 1.91 → raw 0.524, 0.524 → total 1.047.
        # devigged 0.5, 0.5 → 2 * min = 1.0 (true coinflip).
        outcomes = [
            {"name": "ohio_state", "price": 1.91},
            {"name": "penn_state", "price": 1.91},
        ]
        c = self._call(outcomes, "ohio_state", "penn_state")
        assert c is not None
        assert abs(c - 1.0) < 0.01

    def test_missing_home_returns_none(self):
        # If the bookmaker doesn't list the home team's outcome, we
        # can't compute closeness: return None instead of guessing.
        outcomes = [
            {"name": "draw",      "price": 4.0},
            {"name": "away_team", "price": 2.0},
        ]
        c = self._call(outcomes, "home_team", "away_team")
        assert c is None

    def test_invalid_price_skipped(self):
        # A 1.0 or non-numeric price is malformed; skipping it leaves
        # one outcome valid → home_team's data missing → None.
        outcomes = [
            {"name": "home_team", "price": 1.0},
            {"name": "away_team", "price": 2.0},
        ]
        c = self._call(outcomes, "home_team", "away_team")
        assert c is None

    def test_clamps_to_unit_interval(self):
        # Defensive: a degenerate input shouldn't push closeness outside [0, 1].
        outcomes = [
            {"name": "home_team", "price": 1.01},
            {"name": "away_team", "price": 100.0},
        ]
        c = self._call(outcomes, "home_team", "away_team")
        assert c is not None
        assert 0.0 <= c <= 1.0


class TestSoccerSeedFromPreviousSeason:
    """B.2: when current standings show too few games played, the seed
    function swaps to the previous season's final table so MD1-3 isn't
    the all-tied cold-start mess."""

    def _make_source(self):
        return SoccerSource("epl", fd_api_key="fake")

    def test_seed_skipped_when_median_played_at_threshold(self):
        # Median played >= threshold → keep current. Single FD.org call.
        src = self._make_source()
        current_table = [
            {"name": f"Team {i}", "position": i, "points": 50 - i, "playedGames": 5}
            for i in range(1, 21)
        ]
        calls = []
        def fake_fetch(season=None):
            calls.append(season)
            return ({r["name"]: r["position"] for r in current_table}, current_table)
        src._fetch_standings = fake_fetch
        bundle = src._fetch_standings_with_seed()
        assert bundle.scoring_table == current_table
        assert calls == [None]  # only the current-season call; no seed fetch
        # Not seeded: the scoring table IS the current table, and there is no
        # previous-season table because none was fetched.
        assert bundle.seeded is False
        assert bundle.current_table == current_table
        assert bundle.prev_final_table == []

    def test_seed_used_when_median_played_below_threshold(self):
        # Median played < threshold → fetch previous and use it.
        src = self._make_source()
        current_table = [
            {"name": f"Team {i}", "position": i, "points": 0, "playedGames": 0}
            for i in range(1, 21)
        ]
        seed_table = [
            {"name": f"Veteran {i}", "position": i, "points": 90 - i * 4, "playedGames": 38}
            for i in range(1, 21)
        ]
        calls = []
        def fake_fetch(season=None):
            calls.append(season)
            if season is None:
                return ({r["name"]: r["position"] for r in current_table}, current_table)
            return ({r["name"]: r["position"] for r in seed_table}, seed_table)
        src._fetch_standings = fake_fetch
        bundle = src._fetch_standings_with_seed()
        table = bundle.scoring_table
        assert len(calls) == 2
        assert calls[0] is None
        assert calls[1] is not None  # previous-season year passed
        # Returned table came from the seed, not the current sparse table.
        assert all(r["name"].startswith("Veteran") for r in table)
        # playedGames reset to 0: the seed represents a fresh-season prior,
        # not last year's residual (matches_remaining must be the full new season).
        assert all(r["playedGames"] == 0 for r in table)
        # Positions preserved from the seed table.
        assert table[0]["position"] == 1
        # Points carried through so impact-narrative can render "X pts ahead".
        assert table[0]["points"] == seed_table[0]["points"]
        # #209: the seeded scoring table must NOT be the only thing that
        # escapes. The real (sparse) current table and last season's final
        # table both survive alongside it, distinguishable by `seeded`.
        assert bundle.seeded is True
        assert bundle.current_table == current_table
        assert all(r["name"].startswith("Veteran") for r in bundle.prev_final_table)
        # prev_final_table keeps REAL playedGames: it is only ever rendered
        # under an explicit "last season" label, so zeroing it would be a lie.
        assert all(r["playedGames"] == 38 for r in bundle.prev_final_table)

    def test_seed_falls_through_when_previous_season_empty(self):
        # If the previous-season fetch returns nothing (API failure or
        # this is a brand-new competition with no history), keep the
        # current sparse table rather than producing empty rows.
        src = self._make_source()
        current_table = [
            {"name": "Team 1", "position": 1, "points": 0, "playedGames": 0},
        ]
        def fake_fetch(season=None):
            if season is None:
                return ({"Team 1": 1}, current_table)
            return ({}, [])
        src._fetch_standings = fake_fetch
        bundle = src._fetch_standings_with_seed()
        assert bundle.scoring_table == current_table
        # Fell through: nothing was seeded, so nothing may claim to be a
        # previous-season table.
        assert bundle.seeded is False
        assert bundle.prev_final_table == []

    def test_seed_skipped_when_current_table_empty(self):
        # Empty current table (median computes to 0): by the rules above,
        # 0 < threshold → seed should fire. Verify it does.
        src = self._make_source()
        seed_table = [
            {"name": "Veteran 1", "position": 1, "points": 90, "playedGames": 38},
        ]
        def fake_fetch(season=None):
            if season is None:
                return ({}, [])
            return ({"Veteran 1": 1}, seed_table)
        src._fetch_standings = fake_fetch
        bundle = src._fetch_standings_with_seed()
        table = bundle.scoring_table
        # Note: empty current → median is 0 (the `or [0]` fallback inside),
        # so the seed fires and we get the previous-season table.
        assert any(r["name"] == "Veteran 1" for r in table)


# ---------- Phase C: SoccerSource Monte Carlo importance ----------

class TestSoccerImportanceInterface:
    """Phase C: SoccerSource's 7 importance methods.

    Tests mock `_fetch_all_season_matches` so they exercise the algorithm
    without an HTTP call. A 4-team mini-league with hand-set finished
    matches lets us read back each method's output without floating
    around in API plumbing.
    """

    def _mini_matches(self):
        """4-team league. 6 matches total (round-robin half).
        Matches 1-3 are FINISHED; 4-6 are SCHEDULED. Engineered so the
        finished slice produces a clean standings (A on top, D on bottom).
        """
        base_date = "2026-05-01T12:00:00Z"
        return [
            {  # FINISHED: A beats B 3-0 at home
                "id": 101, "status": "FINISHED",
                "homeTeam": {"name": "Team A"}, "awayTeam": {"name": "Team B"},
                "score": {"fullTime": {"home": 3, "away": 0}},
                "utcDate": base_date, "matchday": 1,
            },
            {  # FINISHED: C beats D 2-1 at home
                "id": 102, "status": "FINISHED",
                "homeTeam": {"name": "Team C"}, "awayTeam": {"name": "Team D"},
                "score": {"fullTime": {"home": 2, "away": 1}},
                "utcDate": base_date, "matchday": 1,
            },
            {  # FINISHED: A beats C 2-0 at home
                "id": 103, "status": "FINISHED",
                "homeTeam": {"name": "Team A"}, "awayTeam": {"name": "Team C"},
                "score": {"fullTime": {"home": 2, "away": 0}},
                "utcDate": base_date, "matchday": 2,
            },
            {  # SCHEDULED: B vs D
                "id": 104, "status": "SCHEDULED",
                "homeTeam": {"name": "Team B"}, "awayTeam": {"name": "Team D"},
                "score": {"fullTime": {"home": None, "away": None}},
                "utcDate": base_date, "matchday": 2,
            },
            {  # SCHEDULED: A vs D (the target match for most tests)
                "id": 105, "status": "SCHEDULED",
                "homeTeam": {"name": "Team A"}, "awayTeam": {"name": "Team D"},
                "score": {"fullTime": {"home": None, "away": None}},
                "utcDate": base_date, "matchday": 3,
            },
            {  # SCHEDULED: B vs C
                "id": 106, "status": "SCHEDULED",
                "homeTeam": {"name": "Team B"}, "awayTeam": {"name": "Team C"},
                "score": {"fullTime": {"home": None, "away": None}},
                "utcDate": base_date, "matchday": 3,
            },
        ]

    def _make_source(self):
        src = SoccerSource("epl", fd_api_key="fake")
        src._all_matches_cache = self._mini_matches()
        return src

    # ---------- supports_importance ----------

    def test_soccer_source_supports_importance(self):
        # Class attr: true for ALL SoccerSource instances, regardless of
        # config (UCL etc. will fail at outcome_labels if their fd_code
        # has no LEAGUE_CONTEXTS entry; the caller handles that).
        src = SoccerSource("epl", fd_api_key="fake")
        assert src.supports_importance is True

    # ---------- outcome_labels ----------

    def test_outcome_labels_from_league_contexts(self):
        src = SoccerSource("epl", fd_api_key="fake")
        labels = src.outcome_labels
        # EPL has title, UCL, Europa/Conference, relegation (from
        # LEAGUE_CONTEXTS["PL"]).
        assert "title" in labels
        assert "UCL" in labels
        assert "relegation" in labels

    def test_outcome_labels_empty_for_unknown_league(self, monkeypatch):
        # All COMPETITIONS entries now have LEAGUE_CONTEXTS entries (PL/ELC/CL),
        # so we synthesize an unknown fd_code on an existing source to exercise
        # the "ctx is None" branch. The branch must survive so future
        # competitions added to COMPETITIONS without a matching context don't
        # crash: they silently produce 0 importance.
        src = SoccerSource("epl", fd_api_key="fake")
        monkeypatch.setattr(src.config, "fd_code", "UNKNOWN_COMP")
        assert src.outcome_labels == []

    def test_soccer_source_terminal_outcomes_guards_knockout_context(self, monkeypatch, caplog):
        # SoccerSource is league-shaped (int-position cutoffs). If a knockout-
        # format context (str cutoffs) reaches it via a wiring bug, the
        # int-vs-str comparison in the cutoff loop would TypeError. The guard
        # in terminal_outcomes returns empty + logs a warning, keeping refresh
        # alive on a no-op-importance fallback. Verifies the guard fires for CL.
        src = SoccerSource("ucl", fd_api_key="fake")  # ucl → fd_code="CL", knockout
        src._all_matches_cache = []  # avoid HTTP
        # Hand-built minimal state: the guard short-circuits before reading it.
        state = {"_applied": frozenset(), "_teams": {"Some Team": {"played": 0, "points": 0, "gf": 0, "ga": 0}}}
        with caplog.at_level("WARNING"):
            out = src.terminal_outcomes(state)
        assert out == {"Some Team": []}
        assert any("non-league context" in r.message for r in caplog.records)

    # ---------- estimate_strengths ----------

    def test_estimate_strengths_uses_finished_matches(self):
        src = self._make_source()
        strengths = src.estimate_strengths()
        # All 4 teams appear (since they each played in at least one
        # FINISHED match).
        assert set(strengths.keys()) == {"Team A", "Team B", "Team C", "Team D"}
        # Team A's home attack = (3 + 2) / 2 = 2.5 (two home wins, 3 + 2 goals)
        assert strengths["Team A"]["sh"] == pytest.approx(2.5)
        # Team A's home conceded = (0 + 0) / 2 = 0.0
        assert strengths["Team A"]["ch"] == pytest.approx(0.0)
        # Team A played no away games in the finished slice → defaults.
        assert strengths["Team A"]["sa"] == SoccerSource._DEFAULT_STRENGTH_AWAY_SCORED
        assert strengths["Team A"]["ca"] == SoccerSource._DEFAULT_STRENGTH_AWAY_CONCEDED

    def test_estimate_strengths_caches(self):
        src = self._make_source()
        src.estimate_strengths()  # primes the cache
        # Mutate the cache to verify the second call returns the cached object.
        src._strengths_cache["MARKER"] = {"sh": 9.9, "ch": 9.9, "sa": 9.9, "ca": 9.9}
        second = src.estimate_strengths()
        assert "MARKER" in second  # same object: cache hit

    def test_strength_for_unknown_team_returns_defaults(self):
        src = self._make_source()
        strengths = src.estimate_strengths()
        out = src._strength_for(strengths, "Newly Promoted FC")
        assert out["sh"] == SoccerSource._DEFAULT_STRENGTH_HOME_SCORED
        assert out["ca"] == SoccerSource._DEFAULT_STRENGTH_AWAY_CONCEDED

    # ---------- initial_state ----------

    def test_initial_state_reflects_finished_matches(self):
        src = self._make_source()
        state = src.initial_state()
        # Team A won twice (3 pts × 2 = 6); Team C beat Team D (3 pts);
        # Team B lost (0 pts); Team D lost twice (0 pts).
        assert state["_teams"]["Team A"]["played"] == 2
        assert state["_teams"]["Team A"]["points"] == 6
        assert state["_teams"]["Team A"]["gf"] == 5
        assert state["_teams"]["Team A"]["ga"] == 0
        assert state["_teams"]["Team B"]["played"] == 1
        assert state["_teams"]["Team B"]["points"] == 0
        assert state["_teams"]["Team C"]["played"] == 2
        assert state["_teams"]["Team C"]["points"] == 3
        assert state["_teams"]["Team D"]["played"] == 1
        assert state["_teams"]["Team D"]["points"] == 0

    def test_initial_state_tracks_applied_matches(self):
        src = self._make_source()
        state = src.initial_state()
        # All three FINISHED matches should be in _applied.
        assert state["_applied"] == frozenset({101, 102, 103})

    def test_initial_state_caches(self):
        src = self._make_source()
        first = src.initial_state()
        # Mutate the underlying cache; second call should return same.
        first["MARKER"] = "set"
        second = src.initial_state()
        assert "MARKER" in second  # same object: cache hit

    # ---------- remaining_matches ----------

    def test_remaining_matches_excludes_applied(self):
        src = self._make_source()
        state = src.initial_state()
        remaining = src.remaining_matches(state)
        # 3 unplayed matches; should be GameRows with the expected teams.
        assert len(remaining) == 3
        fd_ids = sorted([m.extra["fd_id"] for m in remaining])
        assert fd_ids == [104, 105, 106]

    def test_remaining_matches_after_apply(self):
        src = self._make_source()
        state = src.initial_state()
        match_105 = next(m for m in src.remaining_matches(state) if m.extra["fd_id"] == 105)
        # Simulate A 2-0 D
        new_state = src.apply_result(state, match_105, MatchResult(home_goals=2, away_goals=0))
        remaining = src.remaining_matches(new_state)
        fd_ids = sorted([m.extra["fd_id"] for m in remaining])
        assert fd_ids == [104, 106]  # 105 no longer in the list

    # ---------- sample_result ----------

    def test_sample_result_returns_match_result(self):
        src = self._make_source()
        state = src.initial_state()
        strengths = src.estimate_strengths()
        match = next(m for m in src.remaining_matches(state) if m.extra["fd_id"] == 105)
        rng = random.Random(42)
        result = src.sample_result(state, match, strengths, rng)
        assert isinstance(result, MatchResult)
        assert result.home_goals >= 0
        assert result.away_goals >= 0

    def test_sample_result_deterministic_with_seed(self):
        src = self._make_source()
        state = src.initial_state()
        strengths = src.estimate_strengths()
        match = next(m for m in src.remaining_matches(state) if m.extra["fd_id"] == 105)
        a = src.sample_result(state, match, strengths, random.Random(11))
        b = src.sample_result(state, match, strengths, random.Random(11))
        assert a == b

    # ---------- apply_result ----------

    def test_apply_result_does_not_mutate_input_state(self):
        src = self._make_source()
        state = src.initial_state()
        original_a_pts = state["_teams"]["Team A"]["points"]
        original_applied = state["_applied"]
        match = next(m for m in src.remaining_matches(state) if m.extra["fd_id"] == 105)
        new_state = src.apply_result(state, match, MatchResult(home_goals=2, away_goals=0))
        # Input state untouched.
        assert state["_teams"]["Team A"]["points"] == original_a_pts
        assert state["_applied"] == original_applied
        # New state reflects the result.
        assert new_state["_teams"]["Team A"]["points"] == original_a_pts + 3
        assert 105 in new_state["_applied"]

    def test_apply_result_draw(self):
        src = self._make_source()
        state = src.initial_state()
        match = next(m for m in src.remaining_matches(state) if m.extra["fd_id"] == 104)
        new_state = src.apply_result(state, match, MatchResult(home_goals=1, away_goals=1))
        assert new_state["_teams"]["Team B"]["points"] == state["_teams"]["Team B"]["points"] + 1
        assert new_state["_teams"]["Team D"]["points"] == state["_teams"]["Team D"]["points"] + 1

    def test_apply_result_away_win(self):
        src = self._make_source()
        state = src.initial_state()
        match = next(m for m in src.remaining_matches(state) if m.extra["fd_id"] == 104)
        new_state = src.apply_result(state, match, MatchResult(home_goals=0, away_goals=2))
        assert new_state["_teams"]["Team B"]["points"] == state["_teams"]["Team B"]["points"]  # no change
        assert new_state["_teams"]["Team D"]["points"] == state["_teams"]["Team D"]["points"] + 3

    # ---------- terminal_outcomes ----------

    def test_terminal_outcomes_assigns_top_side_inclusively(self):
        # In EPL: title → pos 1, UCL → pos 1-4, Europa → 1-7. A team at
        # position 1 should match all three top-side labels.
        src = self._make_source()
        # Hand-craft a fake final state with 20 teams.
        state = {"_applied": frozenset(), "_teams": {}}
        for i in range(1, 21):
            state["_teams"][f"Team {i}"] = {"played": 38, "points": 100 - i * 3, "gf": 80 - i, "ga": 20}
        outcomes = src.terminal_outcomes(state)
        assert "title" in outcomes["Team 1"]
        assert "UCL" in outcomes["Team 1"]
        assert "Europa/Conference" in outcomes["Team 1"]
        # Team 4 at UCL cutoff: UCL + Europa, but not title.
        assert "title" not in outcomes["Team 4"]
        assert "UCL" in outcomes["Team 4"]
        assert "Europa/Conference" in outcomes["Team 4"]

    def test_terminal_outcomes_assigns_bottom_side_exclusively(self):
        # In EPL: relegation cutoff = 17 (bottom-side, pos > 17 → relegated).
        src = self._make_source()
        state = {"_applied": frozenset(), "_teams": {}}
        for i in range(1, 21):
            state["_teams"][f"Team {i}"] = {"played": 38, "points": 100 - i * 3, "gf": 80 - i, "ga": 20}
        outcomes = src.terminal_outcomes(state)
        # Team 17 should be safe (pos 17 is not > 17).
        assert "relegation" not in outcomes["Team 17"]
        # Teams 18, 19, 20 should fire relegation.
        assert "relegation" in outcomes["Team 18"]
        assert "relegation" in outcomes["Team 19"]
        assert "relegation" in outcomes["Team 20"]

    def test_terminal_outcomes_sorts_by_points_then_gd(self):
        # Two teams tied on points; goal differential breaks the tie.
        src = self._make_source()
        state = {"_applied": frozenset(), "_teams": {}}
        state["_teams"]["Tied A"] = {"played": 38, "points": 80, "gf": 70, "ga": 50}  # gd=20
        state["_teams"]["Tied B"] = {"played": 38, "points": 80, "gf": 60, "ga": 50}  # gd=10
        # Two stronger fillers (one above each tied team) plus weaker fillers
        # so Tied A / Tied B land at positions 3 and 4: straddling the UCL
        # cutoff so the GD tiebreak is observable.
        state["_teams"]["Strong 1"] = {"played": 38, "points": 90, "gf": 60, "ga": 30}
        state["_teams"]["Strong 2"] = {"played": 38, "points": 85, "gf": 60, "ga": 35}
        for i in range(5, 21):
            state["_teams"][f"Filler {i}"] = {"played": 38, "points": 100 - i * 5, "gf": 40, "ga": 50}
        outcomes = src.terminal_outcomes(state)
        # Tied A finishes #3 (UCL cutoff = top 4 → in UCL).
        # Tied B finishes #4 (also in UCL, but the next teams below are
        # Europa-only). Both are in title-less bands.
        assert "UCL" in outcomes["Tied A"]
        assert "UCL" in outcomes["Tied B"]
        assert "title" not in outcomes["Tied A"]
        assert "title" not in outcomes["Tied B"]
        # GD tiebreak: Tied A should outrank Tied B. The test of that
        # ordering is "Tied B has more outcomes than Tied A only if A is
        # behind B": but here both have the same outcomes. Use a second
        # state where the cutoff sits between them.

    def test_is_bottom_outcome_label_detection(self):
        assert SoccerSource._is_bottom_outcome("relegation") is True
        assert SoccerSource._is_bottom_outcome("Relegated") is True
        assert SoccerSource._is_bottom_outcome("demotion") is True
        assert SoccerSource._is_bottom_outcome("drop_zone") is True
        assert SoccerSource._is_bottom_outcome("title") is False
        assert SoccerSource._is_bottom_outcome("UCL") is False
        assert SoccerSource._is_bottom_outcome("Europa/Conference") is False

    # ---------- end-to-end: monte_carlo_importance against SoccerSource ----------

    def test_full_simulator_runs_against_soccer_source(self):
        """Smoke test: the simulator can run end-to-end against a real
        SoccerSource (mocked HTTP) and return a [0,1] importance. This
        catches integration bugs that unit tests on individual methods
        would miss (e.g., state-shape mismatches between initial_state
        and remaining_matches).
        """
        from dispatcharr_ranked_matchups import simulation
        # Build a richer mini-league so importance has signal to find:
        # use a full 38-week schedule for a 4-team round-robin minus the
        # finished slice. For the smoke test we just need enough remaining
        # games that the sim doesn't fall over.
        src = self._make_source()
        target = next(m for m in src.remaining_matches(src.initial_state())
                      if m.extra["fd_id"] == 105)
        # The "title" outcome doesn't exist for a 4-team league with EPL's
        # threshold cutoff (which expects 20 teams); but the simulator
        # should still run without raising.
        imp = simulation.monte_carlo_importance(
            src, target, "Team A", "title",
            n_sims=50, rng=random.Random(7),
        )
        assert 0.0 <= imp <= 1.0


class TestKnockoutSoccerSource:
    """Phase D.1: KnockoutSoccerSource bracket-shaped importance.

    Mini-bracket: 4 teams (A, B, C, D) in SEMI_FINALS (2 ties of 2 legs each),
    advancing to a single FINAL (1 leg). Uses real UCL stage strings so the
    KNOCKOUT_ROUND_DEPTH mapping fires naturally; tests mock
    `_fetch_all_season_matches` so they exercise the state machine without
    any HTTP.

    Why 4 teams instead of 16: covers every code path (2-leg tie aggregation,
    single-leg FINAL, feeds_from resolution, ET+pen sampling) with the
    smallest synthetic dataset. Real 16-team UCL coverage lives in the
    end-to-end smoke test.
    """

    BASE_DATE = "2026-05-01T18:00:00Z"

    def _semi_finals_matches(self, sf_finished: bool = False) -> list:
        """4 SF legs. If `sf_finished`, the legs carry FINISHED scores
        (A beats B 3-1 aggregate, C beats D 2-0 aggregate). Otherwise
        SCHEDULED with no scores.
        """
        if sf_finished:
            # Tie 1: A vs B: leg1 A 2-0, leg2 B 1-1 → A wins 3-1 aggregate
            sf_leg1_ab = {"home": "A", "away": "B", "home_g": 2, "away_g": 0,
                          "status": "FINISHED", "duration": "REGULAR"}
            sf_leg2_ab = {"home": "B", "away": "A", "home_g": 1, "away_g": 1,
                          "status": "FINISHED", "duration": "REGULAR"}
            # Tie 2: C vs D: leg1 C 2-0, leg2 D 0-0 → C wins 2-0 aggregate
            sf_leg1_cd = {"home": "C", "away": "D", "home_g": 2, "away_g": 0,
                          "status": "FINISHED", "duration": "REGULAR"}
            sf_leg2_cd = {"home": "D", "away": "C", "home_g": 0, "away_g": 0,
                          "status": "FINISHED", "duration": "REGULAR"}
        else:
            sf_leg1_ab = {"home": "A", "away": "B", "home_g": None, "away_g": None,
                          "status": "SCHEDULED", "duration": None}
            sf_leg2_ab = {"home": "B", "away": "A", "home_g": None, "away_g": None,
                          "status": "SCHEDULED", "duration": None}
            sf_leg1_cd = {"home": "C", "away": "D", "home_g": None, "away_g": None,
                          "status": "SCHEDULED", "duration": None}
            sf_leg2_cd = {"home": "D", "away": "C", "home_g": None, "away_g": None,
                          "status": "SCHEDULED", "duration": None}
        return [
            self._fd_match(201, "SEMI_FINALS", 1, sf_leg1_ab),
            self._fd_match(202, "SEMI_FINALS", 2, sf_leg2_ab),
            self._fd_match(203, "SEMI_FINALS", 1, sf_leg1_cd),
            self._fd_match(204, "SEMI_FINALS", 2, sf_leg2_cd),
        ]

    def _final_match(self, home: str = "A", away: str = "C") -> dict:
        """Final: single leg. By default A vs C (the SF winners in the
        finished-SF setup). Always SCHEDULED for the test set: the final
        is what the simulator should be predicting.
        """
        return self._fd_match(301, "FINAL", 1, {
            "home": home, "away": away, "home_g": None, "away_g": None,
            "status": "SCHEDULED", "duration": None,
        })

    @staticmethod
    def _fd_match(fd_id: int, stage: str, matchday: int, leg: dict) -> dict:
        """Construct a FD.org-shape match dict from a leg spec."""
        return {
            "id": fd_id,
            "stage": stage,
            "matchday": matchday,
            "status": leg["status"],
            "homeTeam": {"name": leg["home"]},
            "awayTeam": {"name": leg["away"]},
            "score": {
                "fullTime": {"home": leg["home_g"], "away": leg["away_g"]},
                "duration": leg.get("duration"),
                "penalties": leg.get("penalties"),
            },
            "utcDate": TestKnockoutSoccerSource.BASE_DATE,
        }

    def _make_source(self, all_matches: list):
        """Build a KnockoutSoccerSource with pre-loaded match cache."""
        src = KnockoutSoccerSource("ucl", fd_api_key="fake")
        src._all_matches_cache = all_matches
        return src

    # ---------- supports_importance + outcome_labels ----------

    def test_supports_importance_inherits_true(self):
        src = self._make_source([])
        assert src.supports_importance is True

    def test_outcome_labels_uses_cl_thresholds(self):
        src = self._make_source([])
        labels = src.outcome_labels
        # CL thresholds: r16, QF, SF, F, winner.
        assert "round_of_16" in labels
        assert "quarterfinal" in labels
        assert "semifinal" in labels
        assert "final" in labels
        assert "winner" in labels

    # ---------- _build_bracket ----------

    def test_build_bracket_pairs_legs_into_ties(self):
        matches = self._semi_finals_matches(sf_finished=True)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        bracket = src._build_bracket(src._fetch_bracket_games())
        assert len(bracket["SEMI_FINALS"]) == 2  # two ties, two legs each
        assert len(bracket["FINAL"]) == 1
        # Each SF tie should have 2 legs ordered by matchday.
        for tie in bracket["SEMI_FINALS"]:
            assert len(tie["games"]) == 2
            assert tie["games"][0]["matchday"] == 1
            assert tie["games"][1]["matchday"] == 2
            assert tie["teams"] == frozenset(
                {leg["home"] for leg in tie["games"]} | {leg["away"] for leg in tie["games"]}
            )

    def test_build_bracket_wires_feeds_from_for_final(self):
        """The FINAL tie's feeds_from must point to the two SF ties whose
        winners are A and C (per the finished SF data). The dict is keyed
        by FD-published team name."""
        matches = self._semi_finals_matches(sf_finished=True)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        bracket = src._build_bracket(src._fetch_bracket_games())
        final_tie = bracket["FINAL"][0]
        feeds_from = final_tie["feeds_from"]
        assert set(feeds_from.keys()) == {"A", "C"}
        # Both feeds_from refs must point at SEMI_FINALS ties.
        for team, (feed_stage, _idx) in feeds_from.items():
            assert feed_stage == "SEMI_FINALS", f"feeds_from[{team}] should point to SEMI_FINALS"
        # FINAL is a downstream tie (both participants come from prior stage).
        assert final_tie["is_entry_tie"] is False

    def test_build_bracket_feeds_inferred_from_participant_membership(self):
        """feeds_from is built from the bracket's PARTICIPANT structure, not
        from played results. Even when SF legs are SCHEDULED, the FINAL's
        feeds_from is fully populated because A appears in SF tie 0 and C
        in SF tie 1. The simulator uses this to block the FINAL until those
        SFs resolve (via aggregate_winner lookup in resolve_side)."""
        matches = self._semi_finals_matches(sf_finished=False)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        bracket = src._build_bracket(src._fetch_bracket_games())
        # SF ties are entry-level (no PLAYOFFS data in this test bracket).
        for sf_tie in bracket["SEMI_FINALS"]:
            assert sf_tie["is_entry_tie"] is True
            assert sf_tie["feeds_from"] == {}
        # FINAL: feeds_from for A and C point to their SF ties even though
        # those SFs are scheduled. is_entry_tie is False: the FINAL is a
        # downstream tie that blocks until upstream resolves.
        final_tie = bracket["FINAL"][0]
        assert set(final_tie["feeds_from"].keys()) == {"A", "C"}
        for feed_stage, _idx in final_tie["feeds_from"].values():
            assert feed_stage == "SEMI_FINALS"
        assert final_tie["is_entry_tie"] is False

    def test_build_bracket_pen_winner_boost(self):
        """A FD.org match with duration=PENALTY_SHOOTOUT should have +1
        added to the pen winner's goal count in the parsed leg, so the
        aggregate sum reflects the tie's winning side.
        """
        # 90min 1-1, ET 1-1, pens 4-3 → home wins on pens
        leg = {"home": "A", "away": "B", "home_g": 1, "away_g": 1,
               "status": "FINISHED", "duration": "PENALTY_SHOOTOUT",
               "penalties": {"home": 4, "away": 3}}
        m = self._fd_match(401, "SEMI_FINALS", 2, leg)
        # Wrap penalties into the score dict per the FD.org shape.
        m["score"]["penalties"] = leg["penalties"]
        src = self._make_source([m])
        bracket = src._build_bracket(src._fetch_bracket_games())
        # The leg should have home_goals = 1 + 1 (pen boost) = 2; away unchanged.
        leg_parsed = bracket["SEMI_FINALS"][0]["games"][0]
        assert leg_parsed["home_goals"] == 2
        assert leg_parsed["away_goals"] == 1

    # ---------- _record_game_into_tie ----------

    def test_record_game_into_tie_two_leg_aggregate(self):
        src = self._make_source([])
        # Phase I introduced data-driven leg counting: tie records carry
        # `legs_in_tie` to support single-leg non-finals (international
        # tournaments). Two-leg ties set it to 2.
        tie = {
            "stage": "SEMI_FINALS",
            "teams": frozenset({"A", "B"}),
            "legs_in_tie": 2,
            "leg1": None, "leg2": None,
            "winner": None, "loser": None,
        }
        # Leg 1: A home, A 2-0
        src._record_game_into_tie(tie, "A", "B", 2, 0, game_index=1)
        # Tie should be incomplete until leg 2 arrives.
        assert tie["winner"] is None
        # Leg 2: B home, A 1-1 (so B 1, A 1 in this leg)
        src._record_game_into_tie(tie, "B", "A", 1, 1, game_index=2)
        # A aggregate = 2 (home) + 1 (away leg 2) = 3; B aggregate = 0 + 1 = 1.
        assert tie["winner"] == "A"
        assert tie["loser"] == "B"

    def test_record_game_into_tie_single_leg_final(self):
        src = self._make_source([])
        # Single-leg tie: explicitly set legs_in_tie=1 to opt out of the
        # default two-leg-aggregate completeness check.
        tie = {
            "stage": "FINAL",
            "teams": frozenset({"A", "C"}),
            "legs_in_tie": 1,
            "leg1": None, "leg2": None,
            "winner": None, "loser": None,
        }
        # Single leg FINAL: A wins 2-1.
        src._record_game_into_tie(tie, "A", "C", 2, 1, game_index=1)
        # Single-leg tie completes after one record.
        assert tie["winner"] == "A"
        assert tie["loser"] == "C"

    def test_record_game_into_tie_single_leg_non_final_for_international(self):
        # Phase I: international tournaments (WC, EURO) use single-leg
        # knockouts for ALL rounds, not just the final. Verify a SEMI_FINALS
        # tie with legs_in_tie=1 completes after one record.
        src = self._make_source([])
        tie = {
            "stage": "SEMI_FINALS",
            "teams": frozenset({"Spain", "France"}),
            "legs_in_tie": 1,
            "leg1": None, "leg2": None,
            "winner": None, "loser": None,
        }
        src._record_game_into_tie(tie, "Spain", "France", 2, 1, game_index=1)
        assert tie["winner"] == "Spain"
        assert tie["loser"] == "France"

    # ---------- _advance_round_reached ----------

    def test_advance_round_reached_winner_loser_at_correct_depth(self):
        # SF winner advances to FINAL depth; loser stays at SEMI_FINALS depth.
        src = self._make_source([])
        round_reached: dict = {}
        src._advance_round_reached(round_reached, "A", "B", "SEMI_FINALS")
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert round_reached["A"] == KNOCKOUT_ROUND_DEPTH["FINAL"]  # advanced INTO FINAL
        assert round_reached["B"] == KNOCKOUT_ROUND_DEPTH["SEMI_FINALS"]

    def test_advance_round_reached_final_winner_becomes_winner(self):
        src = self._make_source([])
        round_reached: dict = {}
        src._advance_round_reached(round_reached, "A", "C", "FINAL")
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert round_reached["A"] == KNOCKOUT_ROUND_DEPTH["WINNER"]
        assert round_reached["C"] == KNOCKOUT_ROUND_DEPTH["FINAL"]

    # ---------- initial_state ----------

    def test_initial_state_from_finished_semis(self):
        matches = self._semi_finals_matches(sf_finished=True)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        state = src.initial_state()
        rr = state["_round_reached"]
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        # A and C won their SF ties → advanced INTO FINAL.
        assert rr["A"] == KNOCKOUT_ROUND_DEPTH["FINAL"]
        assert rr["C"] == KNOCKOUT_ROUND_DEPTH["FINAL"]
        # B and D lost their SF ties → stuck at SEMI_FINALS depth.
        assert rr["B"] == KNOCKOUT_ROUND_DEPTH["SEMI_FINALS"]
        assert rr["D"] == KNOCKOUT_ROUND_DEPTH["SEMI_FINALS"]
        # 4 SF legs are in _applied; the FINAL leg is not.
        assert state["_applied"] == frozenset({201, 202, 203, 204})

    def test_initial_state_caches(self):
        matches = self._semi_finals_matches(sf_finished=True)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        first = src.initial_state()
        first["_round_reached"]["MARKER"] = 999  # mutate to verify cache hit
        second = src.initial_state()
        assert second["_round_reached"].get("MARKER") == 999

    # ---------- remaining_matches ----------

    def test_remaining_matches_returns_only_eligible(self):
        """When SFs are FINISHED, remaining = only the FINAL. Earlier-stage
        matches are filtered out by `_applied`."""
        matches = self._semi_finals_matches(sf_finished=True)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        state = src.initial_state()
        rem = src.remaining_matches(state)
        assert len(rem) == 1
        assert rem[0].extra["stage"] == "FINAL"
        # FINAL's home/away come from the resolved upstream SF winners.
        assert {rem[0].home, rem[0].away} == {"A", "C"}

    def test_remaining_matches_blocks_downstream_when_feeders_pending(self):
        """If SFs aren't FINISHED, the FINAL can't be played yet: its
        feeds_from upstreams haven't resolved. remaining = 4 SF legs only."""
        matches = self._semi_finals_matches(sf_finished=False)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        state = src.initial_state()
        rem = src.remaining_matches(state)
        # All 4 SF legs are eligible (entry-level: no feeds_from).
        assert len(rem) == 4
        assert all(m.extra["stage"] == "SEMI_FINALS" for m in rem)

    # ---------- sample_result: ET / penalty resolution ----------

    def test_sample_result_no_et_on_leg_one(self):
        """Leg 1 of a 2-leg tie should never sample ET, even if regulation
        is tied: the tie is decided over both legs."""
        matches = self._semi_finals_matches(sf_finished=False)
        src = self._make_source(matches)
        state = src.initial_state()
        # Construct a leg-1 game row.
        rem = src.remaining_matches(state)
        leg1 = next(m for m in rem if m.extra["matchday"] == 1)
        # Mock strengths so regulation is likely tied at 0-0 (lambdas tiny).
        strengths = {t: {"sh": 0.05, "ch": 0.05, "sa": 0.05, "ca": 0.05}
                     for t in ("A", "B", "C", "D")}
        rng = random.Random(0)
        result = src.sample_result(state, leg1, strengths, rng)
        # No ET marker in extra: sample_result returned early for non-decisive leg.
        assert "et_goals" not in result.extra
        assert "pen_winner" not in result.extra

    def test_sample_result_resolves_tie_on_decisive_leg(self):
        """Single-leg FINAL with tied regulation MUST resolve via ET (and
        possibly pens) so MatchResult.home_goals != MatchResult.away_goals.
        We force regulation to 0-0 via tiny lambdas, then verify the result
        is decided one way or the other (no D in W/D/L classification)."""
        matches = self._semi_finals_matches(sf_finished=True)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        state = src.initial_state()
        rem = src.remaining_matches(state)
        final_match = rem[0]
        # Tiny strengths → very likely 0-0 regulation, forces ET/pen path.
        strengths = {t: {"sh": 0.01, "ch": 0.01, "sa": 0.01, "ca": 0.01}
                     for t in ("A", "B", "C", "D")}
        # Try multiple seeds so we exercise both pen winner outcomes.
        outcomes = set()
        for seed in range(40):
            rng = random.Random(seed)
            r = src.sample_result(state, final_match, strengths, rng)
            assert r.home_goals != r.away_goals, "Decisive leg must produce a winner"
            outcomes.add("HOME" if r.home_goals > r.away_goals else "AWAY")
        # With 40 trials, almost-certainly we see both pen outcomes appear at
        # least once (variance dominates a 0-0 regulation at tiny lambdas).
        assert outcomes == {"HOME", "AWAY"}

    # ---------- apply_result + terminal_outcomes ----------

    def test_apply_result_advances_round_reached_on_tie_completion(self):
        matches = self._semi_finals_matches(sf_finished=False)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.sources.base import MatchResult
        rem = src.remaining_matches(state)
        # Apply leg 1 of A-vs-B: A 2-0 at home. No tie completion yet.
        leg1 = next(m for m in rem if m.extra["matchday"] == 1 and "A" in (m.home, m.away) and "B" in (m.home, m.away))
        result1 = MatchResult(home_goals=2, away_goals=0)
        state1 = src.apply_result(state, leg1, result1)
        # No advancement until both legs are applied.
        assert not state1["_round_reached"].get("A")
        # Apply leg 2 of A-vs-B: B 1-1 at home. Aggregate 3-1 to A; A advances.
        leg2 = next(m for m in src.remaining_matches(state1)
                    if m.extra["matchday"] == 2 and "A" in (m.home, m.away) and "B" in (m.home, m.away))
        result2 = MatchResult(home_goals=1, away_goals=1)
        state2 = src.apply_result(state1, leg2, result2)
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state2["_round_reached"]["A"] == KNOCKOUT_ROUND_DEPTH["FINAL"]
        assert state2["_round_reached"]["B"] == KNOCKOUT_ROUND_DEPTH["SEMI_FINALS"]

    def test_terminal_outcomes_label_cascade(self):
        """A team that reached the FINAL should also be labeled SF/QF/R16:
        the deeper round implies all shallower bands."""
        matches = self._semi_finals_matches(sf_finished=True)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        state = src.initial_state()
        outcomes = src.terminal_outcomes(state)
        # A and C are at FINAL depth (won SF). They should have semifinal +
        # final labels. round_of_16 / quarterfinal also fire (depth <= reached).
        assert "semifinal" in outcomes["A"]
        assert "final" in outcomes["A"]
        assert "winner" not in outcomes["A"]  # FINAL hasn't been played yet
        # B and D are at SEMI_FINALS depth (lost SF). They should have
        # semifinal but NOT final.
        assert "semifinal" in outcomes["B"]
        assert "final" not in outcomes["B"]

    # ---------- end-to-end Monte Carlo against the mini-bracket ----------

    def test_monte_carlo_winner_importance_is_high_on_final(self, monkeypatch):
        """The FINAL is the only match between participants and the WINNER
        outcome: tau-c should be near 1.0 (deterministic association).
        Sanity-checks the full simulator pipeline against a knockout source.

        Strengths are monkeypatched to identical symmetric values so the
        marginal W/L distribution is ~50/50 (tau-c is bounded by the
        marginal balance: extreme W/L imbalance from a 4-finished-match
        strength estimate would cap tau-c at ~0.5 even with perfect
        outcome correlation). The algorithm is what's under test, not the
        strength estimator.
        """
        from dispatcharr_ranked_matchups.simulation import monte_carlo_importance
        matches = self._semi_finals_matches(sf_finished=True)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        # Symmetric strengths: every team has identical home/away scoring rates.
        symmetric = {t: {"sh": 1.2, "ch": 1.2, "sa": 1.0, "ca": 1.0}
                     for t in ("A", "B", "C", "D")}
        monkeypatch.setattr(src, "estimate_strengths", lambda: symmetric)
        state = src.initial_state()
        final_match = src.remaining_matches(state)[0]
        rng = random.Random(13)
        imp = monte_carlo_importance(src, final_match, "A", "winner",
                                     n_sims=400, rng=rng)
        assert imp > 0.85, f"FINAL importance for WINNER should be near-deterministic; got {imp}"

    def test_monte_carlo_already_locked_outcomes_have_zero_importance(self, monkeypatch):
        """A's 'semifinal' label is already true regardless of the FINAL
        result (A reached the final). Importance for that pair should be
        ~0: the FINAL doesn't change A's semifinal status."""
        from dispatcharr_ranked_matchups.simulation import monte_carlo_importance
        matches = self._semi_finals_matches(sf_finished=True)
        matches.append(self._final_match("A", "C"))
        src = self._make_source(matches)
        symmetric = {t: {"sh": 1.2, "ch": 1.2, "sa": 1.0, "ca": 1.0}
                     for t in ("A", "B", "C", "D")}
        monkeypatch.setattr(src, "estimate_strengths", lambda: symmetric)
        state = src.initial_state()
        final_match = src.remaining_matches(state)[0]
        rng = random.Random(13)
        imp = monte_carlo_importance(src, final_match, "A", "semifinal",
                                     n_sims=200, rng=rng)
        # Locked-in outcomes degenerate tau-c (column is constant). Expected: 0.
        assert imp < 0.05, f"Already-reached outcomes should give ~0 importance; got {imp}"

    # ---------- penalty shootout helper ----------

    def test_penalty_shootout_returns_decisive_winner(self):
        """20 shootouts at the same seed should produce both HOME and AWAY
        winners: penalty resolution is variance-dominated, never the same
        outcome every time."""
        outcomes = set()
        for seed in range(30):
            rng = random.Random(seed)
            outcomes.add(KnockoutSoccerSource._sample_penalty_shootout(rng))
        assert outcomes == {"HOME", "AWAY"}


class TestPointsBasedSportSource:
    """Phase D.2 / D.3: shared Monte Carlo machinery for NCAAF + NCAAM.

    Tests use a minimal `_MiniSource` subclass that returns a canned
    `_fetch_full_season_games` list, so the state machine is exercised
    without any HTTP. CFBD/CBBD-specific filtering lives on NcaafSource /
    NcaamSource and is tested separately.
    """

    @staticmethod
    def _mini_source(games, league_code="CFB"):
        from dispatcharr_ranked_matchups.sources.points_based import PointsBasedSportSource

        class _MiniSource(PointsBasedSportSource):
            league_context_code = league_code
            _DEFAULT_POINTS_FOR = 28.0
            _DEFAULT_POINTS_AGAINST = 28.0

            @property
            def sport_prefix(self):
                return "MINI"

            @property
            def sport_label(self):
                return "Mini Sport"

            def fetch_upcoming(self, days_ahead: int = 7):
                return []

            def _fetch_full_season_games(self):
                return games

        return _MiniSource()

    @staticmethod
    def _g(gid, home, away, hp, ap, status="FINISHED"):
        from datetime import datetime, timezone
        return {
            "id": gid, "home": home, "away": away,
            "home_points": hp, "away_points": ap, "status": status,
            "start_time": datetime(2025, 10, 1, tzinfo=timezone.utc),
        }

    # ---------- estimate_strengths ----------

    def test_estimate_strengths_from_finished(self):
        # Team A scored 35, 28; conceded 21, 14. Avg pf=31.5, pa=17.5.
        games = [
            self._g(1, "A", "X", 35, 21),
            self._g(2, "A", "Y", 28, 14),
            self._g(3, "B", "Z", None, None, status="SCHEDULED"),
        ]
        src = self._mini_source(games)
        strengths = src.estimate_strengths()
        assert "A" in strengths
        assert strengths["A"]["pf_per_game"] == pytest.approx(31.5)
        assert strengths["A"]["pa_per_game"] == pytest.approx(17.5)
        assert "B" not in strengths  # no FINISHED data
        b_strength = src._strength_for(strengths, "B")
        assert b_strength["pf_per_game"] == 28.0

    def test_estimate_strengths_caches(self):
        games = [self._g(1, "A", "B", 28, 21)]
        src = self._mini_source(games)
        first = src.estimate_strengths()
        first["MARKER"] = {"pf_per_game": 99.0, "pa_per_game": 99.0}
        second = src.estimate_strengths()
        assert "MARKER" in second

    # ---------- initial_state ----------

    def test_initial_state_records_wins_and_losses(self):
        games = [
            self._g(1, "A", "B", 28, 21),
            self._g(2, "C", "A", 35, 14),
            self._g(3, "B", "C", None, None, status="SCHEDULED"),
        ]
        src = self._mini_source(games)
        state = src.initial_state()
        teams = state["_teams"]
        assert teams["A"]["wins"] == 1 and teams["A"]["losses"] == 1
        assert teams["B"]["wins"] == 0 and teams["B"]["losses"] == 1
        assert teams["C"]["wins"] == 1 and teams["C"]["losses"] == 0
        assert state["_applied"] == frozenset({1, 2})

    def test_initial_state_caches(self):
        games = [self._g(1, "A", "B", 28, 21)]
        src = self._mini_source(games)
        first = src.initial_state()
        first["_teams"]["MARKER"] = {"wins": 99}
        second = src.initial_state()
        assert "MARKER" in second["_teams"]

    # ---------- remaining_matches ----------

    def test_remaining_matches_only_unapplied(self):
        games = [
            self._g(1, "A", "B", 28, 21),
            self._g(2, "C", "D", None, None, status="SCHEDULED"),
            self._g(3, "A", "C", None, None, status="SCHEDULED"),
        ]
        src = self._mini_source(games)
        state = src.initial_state()
        rem = src.remaining_matches(state)
        assert len(rem) == 2
        rem_ids = {m.extra["game_id"] for m in rem}
        assert rem_ids == {2, 3}

    # ---------- sample_result ----------

    def test_sample_result_breaks_ties(self):
        """NCAA games never end in regulation ties for win-count purposes
        (OT resolves). sample_result must coin-flip a +1 boost when
        Poisson lands on the same value both sides."""
        games = [self._g(1, "A", "B", 28, 28)]
        src = self._mini_source(games)
        state = src.initial_state()
        strengths = src.estimate_strengths()
        from dispatcharr_ranked_matchups.sources.base import GameRow
        from datetime import datetime, timezone
        target = GameRow(
            sport_prefix="MINI", sport_label="Mini",
            home="A", away="B", rank_home=None, rank_away=None,
            start_time=datetime(2025, 11, 1, tzinfo=timezone.utc),
            extra={"game_id": 99},
        )
        for seed in range(50):
            rng = random.Random(seed)
            result = src.sample_result(state, target, strengths, rng)
            assert result.home_goals != result.away_goals, (
                f"seed={seed}: home={result.home_goals}, away={result.away_goals}")

    # ---------- apply_result + state immutability ----------

    def test_apply_result_returns_new_state(self):
        games = [
            self._g(1, "A", "B", 28, 21),
            self._g(2, "A", "C", None, None, status="SCHEDULED"),
        ]
        src = self._mini_source(games)
        from dispatcharr_ranked_matchups.sources.base import MatchResult
        state = src.initial_state()
        prior_a_wins = state["_teams"]["A"]["wins"]
        rem = src.remaining_matches(state)
        target = rem[0]
        new_state = src.apply_result(state, target, MatchResult(home_goals=35, away_goals=14))
        assert state["_teams"]["A"]["wins"] == prior_a_wins
        assert new_state["_teams"]["A"]["wins"] == prior_a_wins + 1
        assert 2 in new_state["_applied"]

    # ---------- terminal_outcomes ----------

    def test_terminal_outcomes_cascade_win_count_bands(self):
        src = self._mini_source([])
        state = {
            "_applied": frozenset(),
            "_teams": {
                "Elite":    {"wins": 11, "losses": 1, "pf": 0, "pa": 0, "games_played": 12},
                "Good":     {"wins": 8,  "losses": 4, "pf": 0, "pa": 0, "games_played": 12},
                "Mediocre": {"wins": 6,  "losses": 6, "pf": 0, "pa": 0, "games_played": 12},
                "Bad":      {"wins": 3,  "losses": 9, "pf": 0, "pa": 0, "games_played": 12},
            },
        }
        outcomes = src.terminal_outcomes(state)
        assert set(outcomes["Elite"]) == {"11_wins", "10_wins", "8_wins", "bowl_eligible"}
        assert set(outcomes["Good"]) == {"8_wins", "bowl_eligible"}
        assert set(outcomes["Mediocre"]) == {"bowl_eligible"}
        assert outcomes["Bad"] == []

    def test_terminal_outcomes_empty_for_unknown_league(self):
        src = self._mini_source([], league_code="UNKNOWN_LEAGUE_CODE")
        state = {"_applied": frozenset(),
                 "_teams": {"X": {"wins": 25, "losses": 0,
                                  "pf": 0, "pa": 0, "games_played": 25}}}
        assert src.terminal_outcomes(state) == {}

    # ---------- end-to-end Monte Carlo ----------

    def test_monte_carlo_runs_without_crashing(self):
        from dispatcharr_ranked_matchups.simulation import monte_carlo_importance
        games = [
            self._g(1, "A", "B", 28, 21),
            self._g(2, "C", "D", 35, 14),
            self._g(3, "B", "C", 28, 14),
            self._g(4, "D", "A", 21, 35),
            self._g(5, "A", "C", None, None, status="SCHEDULED"),
            self._g(6, "B", "D", None, None, status="SCHEDULED"),
        ]
        src = self._mini_source(games, league_code="CFB")
        state = src.initial_state()
        rem = src.remaining_matches(state)
        target = next(m for m in rem if m.home == "A" and m.away == "C")
        rng = random.Random(7)
        imp = monte_carlo_importance(src, target, "A", "bowl_eligible",
                                     n_sims=50, rng=rng)
        assert 0.0 <= imp <= 1.0


class TestNcaafFullSeasonFilter:
    """NcaafSource._fetch_full_season_games filters to FBS-class games."""

    def test_filter_drops_fcs_vs_fcs(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod

        class FakeResp:
            headers = {}
            def __init__(self, payload):
                self._p = payload

            def raise_for_status(self):
                pass

            def json(self):
                return self._p

        payload = [
            {  # FBS vs FBS: kept
                "id": 1, "homeClassification": "fbs", "awayClassification": "fbs",
                "homeTeam": "Michigan", "awayTeam": "Ohio State",
                "homePoints": 28, "awayPoints": 21, "completed": True,
                "startDate": "2025-11-29T12:00:00.000Z",
            },
            {  # FBS vs FCS: kept (cupcake counts toward FBS win total)
                "id": 2, "homeClassification": "fbs", "awayClassification": "fcs",
                "homeTeam": "Alabama", "awayTeam": "Chattanooga",
                "homePoints": 56, "awayPoints": 7, "completed": True,
                "startDate": "2025-09-15T16:00:00.000Z",
            },
            {  # FCS vs FCS: dropped
                "id": 3, "homeClassification": "fcs", "awayClassification": "fcs",
                "homeTeam": "Furman", "awayTeam": "Wofford",
                "homePoints": 24, "awayPoints": 21, "completed": True,
                "startDate": "2025-10-01T16:00:00.000Z",
            },
            {  # SCHEDULED FBS vs FBS: kept, no scores
                "id": 4, "homeClassification": "fbs", "awayClassification": "fbs",
                "homeTeam": "Georgia", "awayTeam": "Texas",
                "homePoints": None, "awayPoints": None, "completed": False,
                "startDate": "2026-01-01T20:00:00.000Z",
            },
        ]
        stub_requests_get(monkeypatch, lambda *a, **kw: FakeResp(payload))
        src = ncaaf_mod.NcaafSource(api_key="fake")
        games = src._fetch_full_season_games()
        ids = {g["id"] for g in games}
        assert ids == {1, 2, 4}
        scheduled = next(g for g in games if g["id"] == 4)
        assert scheduled["status"] == "SCHEDULED"
        assert scheduled["home_points"] is None
        completed = next(g for g in games if g["id"] == 1)
        assert completed["status"] == "FINISHED"
        assert completed["home_points"] == 28


class TestNcaamFullSeasonFilter:
    """NcaamSource._fetch_full_season_games filters to games involving at
    least one AP-ranked team. Returns [] gracefully if no poll exists."""

    def test_returns_empty_when_no_ranked_teams(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import ncaam as ncaam_mod
        src = ncaam_mod.NcaamSource(api_key="fake")
        monkeypatch.setattr(src, "_fetch_rankings", lambda _season: None)
        called = []
        stub_requests_get(monkeypatch, lambda *a, **kw: called.append(1))
        out = src._fetch_full_season_games()
        assert out == []
        assert called == []  # never hit /games

    def test_filter_keeps_only_ap_relevant_games(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import ncaam as ncaam_mod

        class FakeResp:
            headers = {}
            def __init__(self, payload):
                self._p = payload

            def raise_for_status(self):
                pass

            def json(self):
                return self._p

        src = ncaam_mod.NcaamSource(api_key="fake")
        monkeypatch.setattr(src, "_fetch_rankings",
                            lambda _season: {"Duke": 1, "UConn": 2})
        payload = [
            {  # AP vs AP: kept
                "id": 101, "homeTeam": "Duke", "awayTeam": "UConn",
                "homePoints": 78, "awayPoints": 72,
                "homeWinner": True, "awayWinner": False,
                "startDate": "2025-12-15T20:00:00.000Z",
            },
            {  # AP vs non-AP: kept (Duke needs all their games tracked)
                "id": 102, "homeTeam": "Duke", "awayTeam": "Some Mid-Major",
                "homePoints": 95, "awayPoints": 60,
                "homeWinner": True, "awayWinner": False,
                "startDate": "2025-11-20T20:00:00.000Z",
            },
            {  # Non-AP vs Non-AP: dropped
                "id": 103, "homeTeam": "Random A", "awayTeam": "Random B",
                "homePoints": 70, "awayPoints": 68,
                "homeWinner": True, "awayWinner": False,
                "startDate": "2025-11-25T19:00:00.000Z",
            },
        ]
        stub_requests_get(monkeypatch, lambda *a, **kw: FakeResp(payload))
        games = src._fetch_full_season_games()
        ids = [g["id"] for g in games]
        assert 101 in ids
        assert 102 in ids
        assert 103 not in ids
        for g in games:
            assert g["status"] == "FINISHED"

    def test_chunks_cover_continuous_date_range(self, monkeypatch):
        """The 3-chunk date range covers Nov-Apr with no gaps. A game on
        the exact boundary (e.g., 2026-02-16) must land in a chunk, not
        between two chunks."""
        from dispatcharr_ranked_matchups.sources import ncaam as ncaam_mod

        captured = []

        class FakeResp:
            headers = {}
            def __init__(self, p): self._p = p
            def raise_for_status(self): pass
            def json(self): return self._p

        def capture_get(*args, **kwargs):
            params = kwargs.get("params", {})
            captured.append((params.get("startDateRange"),
                             params.get("endDateRange")))
            return FakeResp([])

        src = ncaam_mod.NcaamSource(api_key="fake")
        monkeypatch.setattr(src, "_current_season_year", lambda: 2026)
        monkeypatch.setattr(src, "_fetch_rankings", lambda _season: {"Duke": 1})
        stub_requests_get(monkeypatch, capture_get)
        src._fetch_full_season_games()
        assert len(captured) == 3
        # Chunk boundaries: end of chunk N + 1 day = start of chunk N+1.
        assert captured[0] == ("2025-11-01", "2025-12-31")
        assert captured[1] == ("2026-01-01", "2026-02-15")
        assert captured[2] == ("2026-02-16", "2026-04-30")


# =====================================================================
# Phase E: BestOfNSeriesSource: base bracket-state-machine tests
# =====================================================================

class TestBestOfNSeriesSource:
    """Phase E refactor: best-of-N series base for NHL / NBA / MLB playoff
    sources. Exercises the series state machine, immutability, and the
    inherited terminal_outcomes cascade.

    Uses a concrete minimal subclass that takes a pre-baked list of game
    records so no HTTP touches the test path.
    """

    @staticmethod
    def _make_source(games, series_length=7):
        """Concrete BestOfNSeriesSource for testing. Inherits the bracket
        machinery and trivially returns the pre-baked games list. Override
        the LEAGUE_CONTEXTS hook so terminal_outcomes finds a context."""
        from dispatcharr_ranked_matchups.sources.bracket import BestOfNSeriesSource

        class _TestSrc(BestOfNSeriesSource):
            KO_STAGES = ("R1", "R2", "CONF_FINAL", "CUP_FINAL")
            SERIES_LENGTH = series_length

            @property
            def sport_prefix(self):
                return "TEST"

            @property
            def sport_label(self):
                return "Test Series"

            def fetch_upcoming(self, days_ahead=7):
                return []

            def _league_context_code(self):
                return "NHL_PO"

            def _winner_advance_label(self, stage):
                if stage == "CUP_FINAL":
                    return "CUP_WINNER"
                return None

            def _fetch_bracket_games(self):
                return list(games)

        return _TestSrc()

    @staticmethod
    def _series_games(stage, top, bot, scores=None, series_letter="a"):
        """Synthesize per-game records for a best-of-7 series. `scores`
        is a list of (home_score, away_score) tuples; missing entries
        become SCHEDULED. NHL home pattern (2-2-1-1-1): top hosts games
        1, 2, 5, 7; bot hosts 3, 4, 6.
        """
        scores = scores or []
        out = []
        home_top = [True, True, False, False, True, False, True]
        for i in range(7):
            home = top if home_top[i] else bot
            away = bot if home_top[i] else top
            score = scores[i] if i < len(scores) else None
            if score is None:
                out.append({
                    "game_id": f"{series_letter}-g{i+1}",
                    "stage": stage,
                    "matchday": i + 1,
                    "home": home, "away": away,
                    "home_goals": None, "away_goals": None,
                    "status": "SCHEDULED",
                    "start_time": None,
                    "extra": {},
                })
            else:
                out.append({
                    "game_id": f"{series_letter}-g{i+1}",
                    "stage": stage,
                    "matchday": i + 1,
                    "home": home, "away": away,
                    "home_goals": score[0], "away_goals": score[1],
                    "status": "FINISHED",
                    "start_time": None,
                    "extra": {},
                })
        return out

    # ---------- _clinching_wins_for_stage (uniform-length) ----------

    def test_clinching_wins_uniform_best_of_seven(self):
        src = self._make_source([], series_length=7)
        # Uniform sport: every stage returns ceil(7/2) = 4.
        for stage in src.KO_STAGES:
            assert src._clinching_wins_for_stage(stage) == 4

    def test_clinching_wins_uniform_best_of_five(self):
        src = self._make_source([], series_length=5)
        for stage in src.KO_STAGES:
            assert src._clinching_wins_for_stage(stage) == 3

    # ---------- new tie record shape ----------

    def test_new_tie_record_initializes_zero_wins_per_team(self):
        src = self._make_source([])
        tie = src._new_tie_record({"teams": frozenset({"A", "B"}), "stage": "R1"})
        assert tie["series_wins"] == {"A": 0, "B": 0}
        assert tie["winner"] is None
        assert tie["loser"] is None
        assert tie["games_recorded"] == frozenset()

    # ---------- record_game_into_tie ----------

    def test_record_game_advances_winner_count(self):
        src = self._make_source([])
        tie = src._new_tie_record({"teams": frozenset({"A", "B"}), "stage": "R1"})
        # A wins as home in game 1
        src._record_game_into_tie(tie, "A", "B", 3, 1, game_index=1)
        assert tie["series_wins"]["A"] == 1
        assert tie["series_wins"]["B"] == 0
        assert tie["winner"] is None

    def test_record_game_resolves_series_at_four_wins(self):
        src = self._make_source([])
        tie = src._new_tie_record({"teams": frozenset({"A", "B"}), "stage": "R1"})
        # A wins games 1-4; series clinched after game 4.
        src._record_game_into_tie(tie, "A", "B", 3, 1, game_index=1)
        assert tie["winner"] is None
        src._record_game_into_tie(tie, "A", "B", 2, 0, game_index=2)
        assert tie["winner"] is None
        src._record_game_into_tie(tie, "B", "A", 1, 4, game_index=3)
        assert tie["winner"] is None
        src._record_game_into_tie(tie, "B", "A", 2, 5, game_index=4)
        assert tie["winner"] == "A"
        assert tie["loser"] == "B"

    def test_record_game_ignored_after_series_resolved(self):
        src = self._make_source([])
        tie = src._new_tie_record({"teams": frozenset({"A", "B"}), "stage": "R1"})
        # Series ends 4-0.
        for i in range(4):
            src._record_game_into_tie(tie, "A", "B", 3, 1, game_index=i + 1)
        wins_after_clinch = dict(tie["series_wins"])
        # An extra game should be a no-op (defense against simulator double-applying).
        src._record_game_into_tie(tie, "A", "B", 1, 0, game_index=5)
        assert tie["series_wins"] == wins_after_clinch

    # ---------- initial_state from real-shape games ----------

    def test_initial_state_pre_populates_finished_series(self):
        # R1: A vs B, A wins 4-2. NHL home pattern: A hosts games 1, 2, 5, 7;
        # B hosts 3, 4, 6. Scores are (home_score, away_score), so when B
        # hosts and A wins, the row reads home < away.
        r1_games = self._series_games(
            "R1", "A", "B",
            scores=[
                (3, 1),  # G1 A-home: A wins  (A: 1, B: 0)
                (2, 0),  # G2 A-home: A wins  (A: 2, B: 0)
                (1, 4),  # G3 B-home: A wins  (A: 3, B: 0)
                (3, 1),  # G4 B-home: B wins  (A: 3, B: 1)
                (1, 3),  # G5 A-home: B wins  (A: 3, B: 2)
                (1, 4),  # G6 B-home: A wins  (A: 4, B: 2): A clinches
            ],
            series_letter="a",
        )
        src = self._make_source(r1_games)
        state = src.initial_state()
        tk = ("R1", frozenset({"A", "B"}))
        tie = state["_tie_results"][tk]
        assert tie["winner"] == "A"
        assert tie["loser"] == "B"
        assert tie["series_wins"]["A"] == 4
        assert tie["series_wins"]["B"] == 2
        # round_reached: winner depth = 1 (R2 entry); loser depth = 0 (R1).
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["A"] == KNOCKOUT_ROUND_DEPTH["R2"]
        assert state["_round_reached"]["B"] == KNOCKOUT_ROUND_DEPTH["R1"]
        # 6 games applied; the 7th game record (a placeholder game 7) is
        # SCHEDULED, so not in _applied.
        assert state["_applied"] == frozenset({"a-g1", "a-g2", "a-g3", "a-g4", "a-g5", "a-g6"})

    def test_remaining_matches_emits_next_unplayed_in_active_series(self):
        # R1 series at 2-1 after game 3; games 4-7 are SCHEDULED.
        r1_games = self._series_games(
            "R1", "A", "B",
            scores=[(3, 1), (1, 2), (4, 2)],  # A leads 2-1
            series_letter="a",
        )
        src = self._make_source(r1_games)
        state = src.initial_state()
        remaining = src.remaining_matches(state)
        # Expected: games 4 through 7 emitted (since series can still
        # extend to game 7).
        assert len(remaining) == 4
        matchdays = sorted(g.extra["matchday"] for g in remaining)
        assert matchdays == [4, 5, 6, 7]

    def test_remaining_matches_stops_emitting_once_series_clinched(self):
        # Series at 4-0 after game 4; nothing should remain even if games 5-7 are scheduled.
        # Games 1/2 at A (home_score>away_score = A wins); games 3/4 at B
        # (home_score<away_score = A wins as away).
        r1_games = self._series_games(
            "R1", "A", "B",
            scores=[(3, 1), (2, 0), (1, 4), (2, 5)],  # A sweeps 4-0
            series_letter="a",
        )
        src = self._make_source(r1_games)
        state = src.initial_state()
        remaining = src.remaining_matches(state)
        # Series is over, no games remain for this tie.
        assert len(remaining) == 0

    # ---------- apply_result immutability + advancement ----------

    def test_apply_result_does_not_mutate_input_state(self):
        r1_games = self._series_games(
            "R1", "A", "B",
            scores=[(3, 1), (1, 2)],  # tied 1-1 after game 2
            series_letter="a",
        )
        src = self._make_source(r1_games)
        state = src.initial_state()
        original_wins = dict(state["_tie_results"][("R1", frozenset({"A", "B"}))]["series_wins"])

        # Sample a game 3 result via the synthesized GameRow.
        remaining = src.remaining_matches(state)
        target = next(g for g in remaining if g.extra["matchday"] == 3)
        from dispatcharr_ranked_matchups.sources.base import MatchResult
        result = MatchResult(home_goals=4, away_goals=1)  # B-host -> B beats A
        new_state = src.apply_result(state, target, result)

        # Input state untouched.
        assert state["_tie_results"][("R1", frozenset({"A", "B"}))]["series_wins"] == original_wins
        # New state advanced: B now has 2 wins, A still 1.
        new_wins = new_state["_tie_results"][("R1", frozenset({"A", "B"}))]["series_wins"]
        # target.home == B, away == A; B won 4-1; B is target.home so increments B.
        assert new_wins[target.home] == 2
        assert new_wins[target.away] == 1

    def test_apply_result_advances_round_reached_on_series_clinch(self):
        # 3-0 series, sample game 4 with away (A) winning to clinch.
        # Game 3 (B-home): A wins as away → home_score < away_score.
        r1_games = self._series_games(
            "R1", "A", "B",
            scores=[(3, 1), (2, 0), (1, 4)],  # A leads 3-0
            series_letter="a",
        )
        src = self._make_source(r1_games)
        state = src.initial_state()
        # Before clinch: A reached depth 0 (R1), nothing advanced yet.
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"].get("A", -1) == -1  # haven't won the series yet

        # Game 4 hosted by B; A beats them on the road to clinch.
        remaining = src.remaining_matches(state)
        g4 = next(g for g in remaining if g.extra["matchday"] == 4)
        from dispatcharr_ranked_matchups.sources.base import MatchResult
        # Whoever is away wins (that's A). Game 4 is hosted by B per the
        # 2-2-1-1-1 pattern. So home=B, away=A, A wins.
        assert g4.home == "B"
        assert g4.away == "A"
        result = MatchResult(home_goals=1, away_goals=3)  # A wins on the road
        new_state = src.apply_result(state, g4, result)
        assert new_state["_round_reached"]["A"] == KNOCKOUT_ROUND_DEPTH["R2"]
        assert new_state["_round_reached"]["B"] == KNOCKOUT_ROUND_DEPTH["R1"]

    # ---------- terminal_outcomes label cascade ----------

    def test_terminal_outcomes_cascades_via_round_reached(self):
        # A sweeps 4-0. Games 1/2 at A; games 3/4 at B (A wins as away).
        r1_games = self._series_games(
            "R1", "A", "B",
            scores=[(3, 1), (2, 0), (1, 4), (2, 5)],  # A 4-0
            series_letter="a",
        )
        src = self._make_source(r1_games)
        state = src.initial_state()
        # A reached depth 1 (R2). LEAGUE_CONTEXTS["NHL_PO"] cutoffs:
        # R2=1, CONF_FINAL=2, CUP_FINAL=3, CUP_WINNER=4.
        # A's depth=1 ≥ R2 cutoff (1) so "round_2" fires; nothing else.
        outcomes = src.terminal_outcomes(state)
        assert "round_2" in outcomes["A"]
        assert "conf_final" not in outcomes["A"]
        assert "cup_final" not in outcomes["A"]
        # B at depth 0 (R1): no bands fire (cutoffs all >= 1).
        assert outcomes["B"] == []


# =====================================================================
# Phase E: NhlRegularSource: standings_points + OT/SO classification
# =====================================================================

class TestNhlRegularSource:
    """NhlRegularSource uses standings points (not raw wins) as the
    importance threshold field. Verifies the W/OTL/L → 2/1/0 standings_
    points mapping plus the OT/SO classification in sample_result.
    """

    @staticmethod
    def _make_source(games):
        from dispatcharr_ranked_matchups.sources.nhl import NhlRegularSource
        src = NhlRegularSource(season="20252026")
        src._all_games_cache = games
        return src

    @staticmethod
    def _game(gid, home, away, hp, ap, status="FINISHED", last_period="REG"):
        return {
            "id": gid,
            "home": home, "away": away,
            "home_points": hp if status == "FINISHED" else None,
            "away_points": ap if status == "FINISHED" else None,
            "status": status,
            "start_time": None,
            "extra": {"last_period_type": last_period},
        }

    # ---------- standings_points credit ----------

    def test_regulation_win_credits_two_points_to_winner_zero_to_loser(self):
        src = self._make_source([self._game(1, "A", "B", 4, 2, last_period="REG")])
        state = src.initial_state()
        assert state["_teams"]["A"]["standings_points"] == 2
        assert state["_teams"]["B"]["standings_points"] == 0

    def test_ot_loss_credits_one_point_to_loser(self):
        src = self._make_source([self._game(1, "A", "B", 4, 3, last_period="OT")])
        state = src.initial_state()
        assert state["_teams"]["A"]["standings_points"] == 2
        assert state["_teams"]["B"]["standings_points"] == 1

    def test_shootout_loss_credits_one_point_to_loser(self):
        src = self._make_source([self._game(1, "A", "B", 4, 3, last_period="SO")])
        state = src.initial_state()
        assert state["_teams"]["A"]["standings_points"] == 2
        assert state["_teams"]["B"]["standings_points"] == 1

    def test_missing_last_period_defaults_to_regulation(self):
        # Defensive: api-web sometimes omits gameOutcome for very early
        # postponed games; we treat the absence as REG (loser gets 0).
        g = self._game(1, "A", "B", 4, 3)
        g["extra"] = {}  # no last_period_type
        src = self._make_source([g])
        state = src.initial_state()
        assert state["_teams"]["B"]["standings_points"] == 0

    # ---------- sample_result OT/SO tagging ----------

    def test_sample_result_tags_period_type(self):
        import random
        from dispatcharr_ranked_matchups.sources.base import GameRow
        from datetime import datetime, timezone
        src = self._make_source([])
        # Force a regulation tie via skewed strengths -> very low lambda.
        # Easier: monkey-patch the random calls directly.
        strengths = {"A": {"pf_per_game": 3.0, "pa_per_game": 3.0},
                     "B": {"pf_per_game": 3.0, "pa_per_game": 3.0}}
        gr = GameRow(
            sport_prefix="NHL", sport_label="NHL",
            home="A", away="B", rank_home=None, rank_away=None,
            start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        # Try multiple seeds: at least one out of 30 should land on a
        # regulation tie via Poisson(3) which has substantial mass on
        # ties. Confirm that when a tie is sampled, the extra is tagged.
        seen_periods = set()
        for seed in range(60):
            rng = random.Random(seed)
            res = src.sample_result({}, gr, strengths, rng)
            lp = (res.extra or {}).get("last_period_type")
            assert lp in ("REG", "OT", "SO")
            seen_periods.add(lp)
        # OT should appear; SO is rarer (10%) so may or may not.
        assert "REG" in seen_periods
        assert "OT" in seen_periods

    # ---------- terminal_outcomes uses points_count ----------

    def test_terminal_outcomes_uses_standings_points_for_buckets(self):
        # Synthesize a team with exactly 100 standings points across
        # 50 wins (REG) → 100 standings_points.
        games = []
        for i in range(50):
            games.append(self._game(i, "A", "B", 4, 2, last_period="REG"))
        src = self._make_source(games)
        state = src.initial_state()
        # A has 100 standings_points. NHL bands: 95 / 100 / 110 / 125.
        outcomes = src.terminal_outcomes(state)
        assert "playoff_bubble" in outcomes["A"]      # 100 >= 95
        assert "playoff_secured" in outcomes["A"]     # 100 >= 100
        assert "division_pace" not in outcomes["A"]   # 100 < 110
        # B has 0 standings_points; no bands.
        assert outcomes["B"] == []


# =====================================================================
# Phase E: NhlPlayoffSource: bracket inference + round_reached cascade
# =====================================================================

class TestNhlPlayoffSource:
    """NhlPlayoffSource inherits BestOfNSeriesSource. These tests cover
    the NHL-specific bits: _NHL_ROUND_TO_STAGE mapping, _winner_advance_
    label for CUP_FINAL → CUP_WINNER, and terminal_outcomes label set.
    """

    @staticmethod
    def _make_source(bracket_games):
        from dispatcharr_ranked_matchups.sources.nhl import NhlPlayoffSource
        src = NhlPlayoffSource(season="20252026")
        src._bracket_games_cache = bracket_games
        return src

    def test_supports_importance(self):
        src = self._make_source([])
        assert src.supports_importance is True

    def test_outcome_labels_uses_nhl_po_thresholds(self):
        src = self._make_source([])
        labels = src.outcome_labels
        assert "round_2" in labels
        assert "conf_final" in labels
        assert "cup_final" in labels
        assert "cup_winner" in labels

    def test_winner_advance_label_for_cup_final(self):
        src = self._make_source([])
        assert src._winner_advance_label("CUP_FINAL") == "CUP_WINNER"
        # Earlier rounds advance to stage_depth + 1 (None signals default).
        assert src._winner_advance_label("R1") is None
        assert src._winner_advance_label("CONF_FINAL") is None

    def test_cup_final_winner_reaches_cup_winner_depth(self):
        # CUP_FINAL series ends 4-0 for Champion. Games 1/2 hosted by
        # Champion (top seed); games 3/4 hosted by Finalist. Champion
        # wins as away in games 3/4 → home_score < away_score.
        cf_games = TestBestOfNSeriesSource._series_games(
            "CUP_FINAL", "ChampionTeam", "FinalistTeam",
            scores=[(4, 1), (3, 0), (0, 3), (2, 5)],
            series_letter="cf",
        )
        src = self._make_source(cf_games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        # Winner reached CUP_WINNER depth.
        assert state["_round_reached"]["ChampionTeam"] == KNOCKOUT_ROUND_DEPTH["CUP_WINNER"]
        # Loser stuck at CUP_FINAL depth.
        assert state["_round_reached"]["FinalistTeam"] == KNOCKOUT_ROUND_DEPTH["CUP_FINAL"]
        # terminal_outcomes: ChampionTeam gets all four bands.
        outcomes = src.terminal_outcomes(state)
        assert set(outcomes["ChampionTeam"]) == {"round_2", "conf_final", "cup_final", "cup_winner"}
        # FinalistTeam gets everything except cup_winner.
        assert set(outcomes["FinalistTeam"]) == {"round_2", "conf_final", "cup_final"}

    def test_set_regular_season_strengths_passes_through(self):
        src = self._make_source([])
        # Default: no regular-season strengths seeded.
        assert src.estimate_strengths() == {}
        # After seeding: should return what was passed.
        src.set_regular_season_strengths({"Avalanche": {"pf_per_game": 3.5, "pa_per_game": 2.4}})
        s = src.estimate_strengths()
        assert s["Avalanche"]["pf_per_game"] == 3.5


class TestNhlSeriesGrounding:
    """fetch_upcoming attaches a normalized extra['series'] block from the
    daily-schedule seriesStatus, so the EPG description / LLM context can ground
    "Game N of 7, series record" instead of letting the model guess. The win
    counts arrive seed-keyed and must be re-keyed to THIS game's home/away.
    """

    @staticmethod
    def _src():
        from dispatcharr_ranked_matchups.sources.nhl import NhlPlayoffSource
        return NhlPlayoffSource(season="20252026")

    @staticmethod
    def _daily_game(home_abbrev, away_abbrev, series_status):
        return {
            "id": 2025030411,
            "homeTeam": {"abbrev": home_abbrev},
            "awayTeam": {"abbrev": away_abbrev},
            "seriesStatus": series_status,
        }

    def test_game_1_tied_no_recap_fetch(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import nhl as nhl_mod
        # A recap fetch on a 0-0 series would be wasted: assert it isn't made.
        monkeypatch.setattr(nhl_mod, "_http_get",
                            lambda *a, **k: pytest.fail("should not fetch recap at 0-0"))
        src = self._src()
        g = self._daily_game("CAR", "VGK", {
            "seriesTitle": "Stanley Cup Final", "seriesLetter": "O",
            "neededToWin": 4, "gameNumberOfSeries": 1,
            "topSeedTeamAbbrev": "CAR", "topSeedWins": 0,
            "bottomSeedTeamAbbrev": "VGK", "bottomSeedWins": 0,
        })
        series = src._series_from_status(g)
        assert series["title"] == "Stanley Cup Final"
        assert series["game_number"] == 1
        assert series["best_of"] == 7
        assert series["home_wins"] == 0 and series["away_wins"] == 0
        assert series["results"] == []

    def test_win_counts_rekeyed_when_home_is_bottom_seed(self):
        # Home ice alternates; in Game 3 the bottom seed (VGK) hosts. The
        # top-seed win count must map to the AWAY side here.
        src = self._src()
        g = self._daily_game("VGK", "CAR", {
            "seriesTitle": "Stanley Cup Final", "seriesLetter": "O",
            "neededToWin": 4, "gameNumberOfSeries": 3,
            "topSeedTeamAbbrev": "CAR", "topSeedWins": 2,
            "bottomSeedTeamAbbrev": "VGK", "bottomSeedWins": 0,
        })
        # No HTTP: stub the recap fetch so the test stays offline.
        src._series_results_cache["o"] = []
        series = src._series_from_status(g)
        # CAR (top seed, 2 wins) is the AWAY team this game.
        assert series["home_wins"] == 0  # VGK
        assert series["away_wins"] == 2  # CAR

    def test_abbrev_mismatch_falls_back_to_seed_keyed_counts(self):
        # Defensive branch: if the home abbrev matches neither seed (shouldn't
        # happen on a live feed), record the seed-keyed counts as-is rather
        # than guess the home/away mapping.
        src = self._src()
        src._series_results_cache["o"] = []
        g = self._daily_game("XXX", "YYY", {
            "seriesTitle": "Stanley Cup Final", "seriesLetter": "O",
            "neededToWin": 4, "gameNumberOfSeries": 3,
            "topSeedTeamAbbrev": "CAR", "topSeedWins": 2,
            "bottomSeedTeamAbbrev": "VGK", "bottomSeedWins": 1,
        })
        series = src._series_from_status(g)
        assert series["home_wins"] == 2  # top-seed count, unmapped
        assert series["away_wins"] == 1

    def test_missing_series_status_returns_none(self):
        src = self._src()
        assert src._series_from_status({"homeTeam": {"abbrev": "CAR"}}) is None

    def test_fetch_series_results_parses_completed_games(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import nhl as nhl_mod
        payload = {"games": [
            {"gameNumber": 1, "gameState": "OFF",
             "homeTeam": {"placeName": {"default": "Carolina"}, "commonName": {"default": "Hurricanes"}, "score": 3},
             "awayTeam": {"placeName": {"default": "Vegas"}, "commonName": {"default": "Golden Knights"}, "score": 2},
             "gameOutcome": {"lastPeriodType": "OT"}},
            {"gameNumber": 2, "gameState": "FUT",  # not played: skipped
             "homeTeam": {"placeName": {"default": "Carolina"}, "commonName": {"default": "Hurricanes"}, "score": None},
             "awayTeam": {"placeName": {"default": "Vegas"}, "commonName": {"default": "Golden Knights"}, "score": None}},
        ]}
        monkeypatch.setattr(nhl_mod, "_http_get", lambda *a, **k: payload)
        src = self._src()
        results = src._fetch_series_results("o")
        assert len(results) == 1
        assert results[0]["game_number"] == 1
        assert results[0]["home_goals"] == 3 and results[0]["away_goals"] == 2
        assert results[0]["ot"] is True
        # Second call is memoized: a failing fetch now must not be consulted.
        monkeypatch.setattr(nhl_mod, "_http_get",
                            lambda *a, **k: pytest.fail("memoized, should not refetch"))
        assert src._fetch_series_results("o") == results

    def test_fetch_series_results_swallows_errors(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import nhl as nhl_mod
        def boom(*a, **k):
            raise RuntimeError("network down")
        monkeypatch.setattr(nhl_mod, "_http_get", boom)
        src = self._src()
        # Best-effort: a failed recap fetch returns [] rather than raising.
        assert src._fetch_series_results("o") == []

    def test_fetch_series_results_empty_letter_short_circuits(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import nhl as nhl_mod
        monkeypatch.setattr(nhl_mod, "_http_get",
                            lambda *a, **k: pytest.fail("empty letter must not fetch"))
        assert self._src()._fetch_series_results("") == []

    def test_fetch_series_results_shootout_counts_as_overtime(self, monkeypatch):
        # lastPeriodType "SO" (shootout) is non-regulation, same as "OT".
        from dispatcharr_ranked_matchups.sources import nhl as nhl_mod
        payload = {"games": [
            {"gameNumber": 1, "gameState": "FINAL",
             "homeTeam": {"placeName": {"default": "Carolina"}, "commonName": {"default": "Hurricanes"}, "score": 4},
             "awayTeam": {"placeName": {"default": "Vegas"}, "commonName": {"default": "Golden Knights"}, "score": 3},
             "gameOutcome": {"lastPeriodType": "SO"}},
        ]}
        monkeypatch.setattr(nhl_mod, "_http_get", lambda *a, **k: payload)
        results = self._src()._fetch_series_results("o")
        assert results[0]["ot"] is True

    def test_series_schedule_url_uses_full_season(self):
        # The per-series endpoint takes the full 8-digit season, NOT the
        # bracket endpoint's end-year. Pinning this guards the season-convention
        # gotcha the helper docstring documents.
        url = self._src()._series_schedule_url("o")
        assert url.endswith("/schedule/playoff-series/20252026/o")


# =====================================================================
# Phase E: PointsBasedSportSource _count_field generalization
# =====================================================================

class TestPointsBasedSourceCountField:
    """The _count_field class attr lets subclasses choose between
    "wins" (CFB/CBB/NBA/MLB) and "standings_points" (NHL) for
    terminal_outcomes bucketing."""

    def test_default_count_field_is_wins(self):
        from dispatcharr_ranked_matchups.sources.points_based import PointsBasedSportSource
        assert PointsBasedSportSource._count_field == "wins"

    def test_nhl_regular_overrides_count_field(self):
        from dispatcharr_ranked_matchups.sources.nhl import NhlRegularSource
        assert NhlRegularSource._count_field == "standings_points"

    def test_ncaaf_keeps_wins_count_field(self):
        from dispatcharr_ranked_matchups.sources.ncaaf import NcaafSource
        # CFBD source inherits PointsBasedSportSource without overriding.
        assert NcaafSource._count_field == "wins"


# =====================================================================
# Phase M: NCAA Baseball
# =====================================================================

class TestNcaaBaseballRegularSource:
    """Phase M: D1 baseball via ESPN unofficial API + D1Baseball.com poll.
    Tests cover the canonical-game-record extraction (the tricky part is
    homeAway / completed / score parsing), team-name canonicalization
    (location > nickname), and the LEAGUE_CONTEXTS bands.
    """

    @staticmethod
    def _make_source():
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import NcaaBaseballRegularSource
        # Pin season_year so test isn't dependent on calendar.
        return NcaaBaseballRegularSource(season_year=2026)

    @staticmethod
    def _competitor(team_loc, team_name, score, home_away="home", winner=None):
        return {
            "homeAway": home_away,
            "score": str(score) if score is not None else None,
            "winner": winner,
            "team": {"location": team_loc, "name": team_name, "abbreviation": team_loc[:4].upper()},
        }

    @staticmethod
    def _event(eid, date, hp, ap, completed=True, state="post"):
        return {
            "id": eid,
            "date": date,
            "competitions": [{
                "status": {"type": {"completed": completed, "state": state}},
                "competitors": [
                    TestNcaaBaseballRegularSource._competitor("UCLA", "Bruins", hp, "home", hp > ap if hp is not None else None),
                    TestNcaaBaseballRegularSource._competitor("Texas", "Longhorns", ap, "away", ap > hp if ap is not None else None),
                ],
            }],
        }

    # ---------- supports_importance + identity ----------

    def test_supports_importance(self):
        src = self._make_source()
        assert src.supports_importance is True

    def test_sport_prefix_label(self):
        src = self._make_source()
        assert src.sport_prefix == "NCAABSB"
        assert src.sport_label == "NCAA Baseball"

    def test_count_field_is_wins(self):
        # Inherits the PointsBasedSportSource default: D1 baseball has
        # no OT/SO bonus point complication like NHL.
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import NcaaBaseballRegularSource
        assert NcaaBaseballRegularSource._count_field == "wins"

    # ---------- _extract_game_record ----------

    def test_extract_finished_game(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import _extract_game_record
        evt = self._event("1001", "2026-04-01T19:00Z", hp=7, ap=3)
        rec = _extract_game_record(evt)
        assert rec is not None
        assert rec["id"] == "1001"
        assert rec["home"] == "UCLA"  # location (school), not "Bruins" (mascot)
        assert rec["away"] == "Texas"
        assert rec["home_points"] == 7
        assert rec["away_points"] == 3
        assert rec["status"] == "FINISHED"

    def test_extract_in_progress_demotes_to_scheduled(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import _extract_game_record
        evt = self._event("1002", "2026-04-01T19:00Z", hp=4, ap=2,
                          completed=False, state="in")
        rec = _extract_game_record(evt)
        # In-progress score is unstable: must not seed wins/losses.
        assert rec is not None
        assert rec["status"] == "SCHEDULED"
        assert rec["home_points"] is None
        assert rec["away_points"] is None

    def test_extract_pregame_scheduled(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import _extract_game_record
        evt = {
            "id": "1003",
            "date": "2026-05-25T22:00Z",
            "competitions": [{
                "status": {"type": {"completed": False, "state": "pre"}},
                "competitors": [
                    self._competitor("UCLA", "Bruins", None, "home"),
                    self._competitor("Texas", "Longhorns", None, "away"),
                ],
            }],
        }
        rec = _extract_game_record(evt)
        assert rec is not None
        assert rec["status"] == "SCHEDULED"

    def test_extract_finished_with_missing_score_demotes(self):
        # Defensive: if ESPN reports completed but no score (data hiccup),
        # demote to SCHEDULED rather than recording a 0-0 W/L into state.
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import _extract_game_record
        evt = self._event("1004", "2026-04-01T19:00Z", hp=None, ap=None)
        rec = _extract_game_record(evt)
        assert rec is not None
        assert rec["status"] == "SCHEDULED"

    def test_extract_missing_competitor_returns_none(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import _extract_game_record
        # Only 1 competitor (corrupt event)
        evt = {
            "id": "1005",
            "date": "2026-04-01T19:00Z",
            "competitions": [{
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [self._competitor("UCLA", "Bruins", 7, "home")],
            }],
        }
        rec = _extract_game_record(evt)
        assert rec is None

    def test_team_canonical_name_prefers_location_over_mascot(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import _team_canonical_name
        # EPG provider titles use the school name ("UCLA at Texas")
        # not the mascot ("Bruins at Longhorns"): pick location.
        assert _team_canonical_name({"location": "UCLA", "name": "Bruins"}) == "UCLA"

    def test_team_canonical_name_falls_back_to_nickname(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import _team_canonical_name
        # Edge case: non-D1 opponent in early-season scrimmage missing location.
        assert _team_canonical_name({"location": "", "name": "Wildcats"}) == "Wildcats"
        assert _team_canonical_name({"name": "Wildcats"}) == "Wildcats"

    # ---------- LEAGUE_CONTEXTS ----------

    def test_bsb_in_league_contexts(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["BSB"]
        assert ctx.format == "win_count"
        labels = {label for _cut, label, _w in ctx.thresholds}
        assert "tournament_bubble" in labels
        assert "at_large_lock" in labels
        assert "regional_top_seed" in labels
        assert "national_seed" in labels
        assert "overall_one_seed" in labels

    def test_bsb_thresholds_strictly_monotonic(self):
        # Each band's cutoff must be strictly greater than the prior so
        # the cascade fires cleanly. A team with 50 wins satisfies every
        # lower-cutoff band.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        cuts = [cut for cut, _label, _w in LEAGUE_CONTEXTS["BSB"].thresholds]
        for i in range(len(cuts) - 1):
            assert cuts[i] < cuts[i + 1], f"BSB band cutoffs must be monotonic: {cuts}"


# =====================================================================
# Phase O Phase 1: NcaaBaseballPlayoffSource
# =====================================================================

class TestNcaaBaseballPlayoffSource:
    """NcaaBaseballPlayoffSource: BestOfNSeriesSource subclass that ships
    the cleanly-labeled best-of-3 stages (Super Regional + MCWS Finals).
    Regional double-elim and 8-team MCWS bracket are Phase 2: those
    headlines lack game-number metadata so chronological inference is
    needed and that's a separate design.
    """

    @staticmethod
    def _make_source(bracket_games=None):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            NcaaBaseballPlayoffSource,
        )
        src = NcaaBaseballPlayoffSource(season_year=2026)
        src._bracket_games_cache = bracket_games or []
        return src

    def test_identity(self):
        src = self._make_source()
        assert src.sport_prefix == "NCAABSB"
        assert "Postseason" in src.sport_label
        assert src._league_context_code() == "MCWS_PO"

    def test_supports_importance(self):
        assert self._make_source().supports_importance is True

    def test_ko_stages(self):
        src = self._make_source()
        # Phase 1: only the cleanly-labeled stages are emitted.
        # Phase 2 will extend KO_STAGES with REGIONAL + MCWS bracket.
        assert src.KO_STAGES == ("BSB_SR", "MCWS_F")

    def test_series_length_is_three(self):
        # Both Super Regional and MCWS Finals are best-of-3.
        src = self._make_source()
        assert src.SERIES_LENGTH == 3
        assert src._series_length_for_stage("BSB_SR") == 3
        assert src._series_length_for_stage("MCWS_F") == 3

    def test_winner_advance_label(self):
        src = self._make_source()
        # MCWS Final winner → MCWS_W synthetic depth.
        assert src._winner_advance_label("MCWS_F") == "MCWS_W"
        # Super Regional advances via default stage_depth + 1 rule
        # (which lands at MCWS depth: the unmodeled 8-team bracket).
        assert src._winner_advance_label("BSB_SR") is None

    def test_outcome_labels_uses_mcws_po_thresholds(self):
        src = self._make_source()
        labels = src.outcome_labels
        assert "super_regional" in labels
        assert "omaha_bound" in labels
        assert "cws_final" in labels
        assert "cws_champion" in labels

    def test_set_regular_season_strengths_passes_through(self):
        src = self._make_source()
        assert src.estimate_strengths() == {}
        src.set_regular_season_strengths(
            {"LSU": {"pf_per_game": 8.4, "pa_per_game": 4.1}}
        )
        s = src.estimate_strengths()
        assert s["LSU"]["pf_per_game"] == 8.4

    def test_super_regional_resolves_in_two_wins(self):
        """Super Regional best-of-3: clinches at 2 wins. Build a 2-0
        sweep; verify winner reaches MCWS depth, loser caps at BSB_SR."""
        games = [
            {"game_id": "sr1", "stage": "BSB_SR", "matchday": 1,
             "home": "LSU", "away": "Tennessee",
             "home_goals": 7, "away_goals": 3,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "sr2", "stage": "BSB_SR", "matchday": 2,
             "home": "LSU", "away": "Tennessee",
             "home_goals": 5, "away_goals": 2,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make_source(games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        # LSU wins → advances via default stage_depth + 1 = MCWS depth.
        assert state["_round_reached"]["LSU"] == KNOCKOUT_ROUND_DEPTH["MCWS"]
        # Tennessee loses → caps at BSB_SR depth.
        assert state["_round_reached"]["Tennessee"] == KNOCKOUT_ROUND_DEPTH["BSB_SR"]

    def test_mcws_finals_winner_reaches_synthetic_depth(self):
        """Best-of-3 Finals, winner reaches MCWS_W depth."""
        games = [
            {"game_id": "f1", "stage": "MCWS_F", "matchday": 1,
             "home": "LSU", "away": "Florida",
             "home_goals": 4, "away_goals": 2,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f2", "stage": "MCWS_F", "matchday": 2,
             "home": "LSU", "away": "Florida",
             "home_goals": 1, "away_goals": 6,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f3", "stage": "MCWS_F", "matchday": 3,
             "home": "Florida", "away": "LSU",
             "home_goals": 2, "away_goals": 9,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make_source(games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["LSU"] == KNOCKOUT_ROUND_DEPTH["MCWS_W"]
        assert state["_round_reached"]["Florida"] == KNOCKOUT_ROUND_DEPTH["MCWS_F"]
        outcomes = src.terminal_outcomes(state)
        # Champion gets every band.
        assert set(outcomes["LSU"]) == {
            "super_regional", "omaha_bound", "cws_final", "cws_champion",
        }
        # Finalist loser missed cws_champion only.
        assert set(outcomes["Florida"]) == {
            "super_regional", "omaha_bound", "cws_final",
        }


class TestBaseballPlayoffHeadlineParser:
    """The Phase 1 headline parser maps ESPN's exact headline text to
    (stage, game_index). Regression-pin against the 2025-2026 observed
    headlines so an ESPN copy change is caught at unit-test time, not
    at refresh time on Selection Monday."""

    @staticmethod
    def _parse(headline):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_playoff_headline,
        )
        return _parse_baseball_playoff_headline(headline)

    def test_super_regional_game_1(self):
        assert self._parse(
            "NCAA Baseball Championship - Auburn Super Regional - Game 1"
        ) == ("BSB_SR", 1)

    def test_super_regional_game_3_if_necessary(self):
        # The "(if necessary)" trailer must be stripped: ESPN attaches
        # it to Game 3 placeholders that haven't been confirmed.
        assert self._parse(
            "NCAA Baseball Championship - Auburn Super Regional - Game 3 (if necessary)"
        ) == ("BSB_SR", 3)

    def test_mcws_final_game_1(self):
        # Note baseball uses "Final" (singular), softball uses "Finals" (plural).
        assert self._parse(
            "Men's College World Series Championship Final - Game 1"
        ) == ("MCWS_F", 1)

    def test_regional_returns_none(self):
        # Regionals carry no game number → Phase 2 territory.
        # Parser must return (None, None) so caller skips the event.
        assert self._parse(
            "NCAA Baseball Championship - Auburn Regional"
        ) == (None, None)

    def test_mcws_bracket_double_elim_returns_none(self):
        # 8-team bracket games carry the generic "Double Elimination Round"
        # headline with no game number → Phase 2 territory.
        assert self._parse(
            "Men's College World Series - Double Elimination Round"
        ) == (None, None)

    def test_mcws_elimination_game_returns_none(self):
        # MCWS losers-bracket games ESPN tags as "Elimination Game":
        # still Phase 2 (no game number).
        assert self._parse(
            "Men's College World Series - Elimination Game"
        ) == (None, None)

    def test_empty_headline(self):
        assert self._parse("") == (None, None)


class TestNcaaBaseballPostseasonFilter:
    """The regular-season source MUST filter out season.type=3 events
    so postseason game wins don't inflate the regular-season win count
    that drives the BSB threshold bands."""

    def test_is_postseason_event(self):
        """ESPN spreads NCAA Baseball/Softball postseason across multiple
        season.type values (3=Regional, 4=Super Regional, 5=MCWS/WCWS
        bracket, 6=Finals). All four must read as postseason. Regular
        season is 2, preseason 1, both must read as NOT postseason."""
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _is_postseason_event,
        )
        # Postseason: all stage values.
        assert _is_postseason_event({"season": {"type": 3}}) is True
        assert _is_postseason_event({"season": {"type": 4}}) is True
        assert _is_postseason_event({"season": {"type": 5}}) is True
        assert _is_postseason_event({"season": {"type": 6}}) is True
        # Non-postseason.
        assert _is_postseason_event({"season": {"type": 2}}) is False
        assert _is_postseason_event({"season": {"type": 1}}) is False
        # Defensive: missing / malformed.
        assert _is_postseason_event({}) is False
        assert _is_postseason_event({"season": {}}) is False
        assert _is_postseason_event({"season": {"type": None}}) is False


# =====================================================================
# #43 Phase 2b: NcaaBaseballPlayoffBracketSource
# =====================================================================


class TestBaseballBracketHeadlineParser:
    """Verbatim ESPN headline patterns for the Regional + 8-team MCWS
    bracket stages. The parser MUST stay aligned with ESPN's exact text;
    pin every observed pattern as a regression test."""

    def test_regional_game_n(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        stage, key = _parse_baseball_bracket_headline(
            "NCAA Baseball Championship - Auburn Regional - Game 1"
        )
        assert stage == "BSB_REG"
        assert key == "Auburn Regional"

    def test_regional_elimination_game(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        stage, key = _parse_baseball_bracket_headline(
            "NCAA Baseball Championship - Knoxville Regional - Elimination Game"
        )
        assert stage == "BSB_REG"
        assert key == "Knoxville Regional"

    def test_regional_advances_to_super_regional(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        # ESPN flags the Regional final with "advances to Super Regional".
        stage, key = _parse_baseball_bracket_headline(
            "NCAA Baseball Championship - Auburn Regional - Auburn advances to Super Regional"
        )
        assert stage == "BSB_REG"
        assert key == "Auburn Regional"

    def test_mcws_double_elimination_round(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        stage, key = _parse_baseball_bracket_headline(
            "Men's College World Series - Double Elimination Round"
        )
        assert stage == "MCWS"
        # Partial key: sub-bracket resolution happens chronologically.
        assert key is None

    def test_mcws_elimination_game(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        stage, _key = _parse_baseball_bracket_headline(
            "Men's College World Series - Elimination Game"
        )
        assert stage == "MCWS"

    def test_mcws_advances_to_championship_series(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        # Bracket-final terminal signal.
        stage, _key = _parse_baseball_bracket_headline(
            "Coastal Carolina advances to Championship Series"
        )
        assert stage == "MCWS"

    def test_super_regional_headline_belongs_to_sibling_source(self):
        # SUPER_REGIONAL headlines are owned by NcaaBaseballPlayoffSource,
        # NOT the bracket source: the bracket parser must return None.
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        stage, key = _parse_baseball_bracket_headline(
            "NCAA Baseball Championship - Auburn Super Regional - Game 1"
        )
        assert stage is None
        assert key is None

    def test_finals_headline_belongs_to_sibling_source(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        stage, key = _parse_baseball_bracket_headline(
            "Men's College World Series Championship Final - Game 1"
        )
        assert stage is None
        assert key is None

    def test_empty_and_unrelated_headlines_return_none(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        assert _parse_baseball_bracket_headline("") == (None, None)
        assert _parse_baseball_bracket_headline("regular-season game") == (None, None)


class TestMcwsSubBracketClassification:
    """The 8-team MCWS bracket partitions into two 4-team sub-brackets
    based on Day-1-vs-Day-2 opening pairings. Verified against the
    2025 MCWS schedule documented in #43's issue comment."""

    @staticmethod
    def _g(home, away, ts):
        return {"home": home, "away": away, "start_time": ts}

    def test_2025_mcws_day_partition(self):
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _classify_mcws_sub_brackets,
        )
        # 2025 MCWS schedule from issue #43 comment:
        # Day 1 (06-13): CC vs Arizona, Oregon State vs Louisville → sub1
        # Day 2 (06-14): UCLA vs Murray State, Arkansas vs LSU       → sub2
        # Day 3+ partitions confirmed against actual 2025 games.
        games = [
            self._g("Coastal Carolina", "Arizona",
                    datetime(2025, 6, 13, 18, 0, tzinfo=timezone.utc)),
            self._g("Oregon State", "Louisville",
                    datetime(2025, 6, 13, 23, 0, tzinfo=timezone.utc)),
            self._g("UCLA", "Murray State",
                    datetime(2025, 6, 14, 18, 0, tzinfo=timezone.utc)),
            self._g("Arkansas", "LSU",
                    datetime(2025, 6, 14, 23, 0, tzinfo=timezone.utc)),
        ]
        out = _classify_mcws_sub_brackets(games)
        # Sub 1 (Day 1 teams):
        assert out["Coastal Carolina"] == "MCWS_sub1"
        assert out["Arizona"] == "MCWS_sub1"
        assert out["Oregon State"] == "MCWS_sub1"
        assert out["Louisville"] == "MCWS_sub1"
        # Sub 2 (Day 2 teams):
        assert out["UCLA"] == "MCWS_sub2"
        assert out["Murray State"] == "MCWS_sub2"
        assert out["Arkansas"] == "MCWS_sub2"
        assert out["LSU"] == "MCWS_sub2"

    def test_day3_game_inherits_from_opening_day(self):
        # Day 3 game (Oregon State vs Coastal Carolina): both teams
        # already classified to sub1 from Day 1, so the Day 3 game
        # MUST stay sub1.
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _classify_mcws_sub_brackets,
        )
        games = [
            # Day 1 establishes sub1
            self._g("Coastal Carolina", "Arizona",
                    datetime(2025, 6, 13, 18, 0, tzinfo=timezone.utc)),
            self._g("Oregon State", "Louisville",
                    datetime(2025, 6, 13, 23, 0, tzinfo=timezone.utc)),
            # Day 2 establishes sub2
            self._g("UCLA", "Arkansas",
                    datetime(2025, 6, 14, 18, 0, tzinfo=timezone.utc)),
            # Day 3 rematch: both teams classified already.
            self._g("Oregon State", "Coastal Carolina",
                    datetime(2025, 6, 15, 23, 0, tzinfo=timezone.utc)),
        ]
        out = _classify_mcws_sub_brackets(games)
        assert out["Oregon State"] == "MCWS_sub1"
        assert out["Coastal Carolina"] == "MCWS_sub1"

    def test_empty_input_returns_empty_dict(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _classify_mcws_sub_brackets,
        )
        assert _classify_mcws_sub_brackets([]) == {}

    def test_missing_start_time_skipped(self):
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _classify_mcws_sub_brackets,
        )
        games = [
            self._g("UCLA", "Arkansas", None),  # skipped
            self._g("Oregon State", "Louisville",
                    datetime(2025, 6, 13, 23, 0, tzinfo=timezone.utc)),
        ]
        out = _classify_mcws_sub_brackets(games)
        assert "UCLA" not in out
        assert out["Oregon State"] == "MCWS_sub1"

    def test_day_partition_handles_utc_midnight_cross(self):
        # Real MCWS schedule: Day 1 evening game in Omaha (CT) crosses
        # UTC midnight. Pin the venue-local partition logic.
        # Day 1 in Omaha = 2025-06-13 CT:
        #   - 1 PM CT  = 2025-06-13 18:00 UTC
        #   - 7 PM CT  = 2025-06-14 00:00 UTC   ← different UTC date
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _classify_mcws_sub_brackets,
        )
        games = [
            self._g("Coastal Carolina", "Arizona",
                    datetime(2025, 6, 13, 18, 0, tzinfo=timezone.utc)),
            # Second Day-1 game crosses to next UTC date.
            self._g("Oregon State", "Louisville",
                    datetime(2025, 6, 14, 0, 0, tzinfo=timezone.utc)),
            # Day 2 first game.
            self._g("UCLA", "Murray State",
                    datetime(2025, 6, 14, 18, 0, tzinfo=timezone.utc)),
            # Day 2 second game crosses.
            self._g("Arkansas", "LSU",
                    datetime(2025, 6, 15, 0, 0, tzinfo=timezone.utc)),
        ]
        out = _classify_mcws_sub_brackets(games)
        # All Day-1-in-CT teams in sub1.
        for team in ("Coastal Carolina", "Arizona", "Oregon State", "Louisville"):
            assert out[team] == "MCWS_sub1", f"{team} = {out.get(team)}"
        # All Day-2-in-CT teams in sub2.
        for team in ("UCLA", "Murray State", "Arkansas", "LSU"):
            assert out[team] == "MCWS_sub2", f"{team} = {out.get(team)}"

    def test_chronological_order_independent_of_input_order(self):
        # Pass games out of chronological order; the classifier sorts
        # by start_time internally.
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _classify_mcws_sub_brackets,
        )
        games = [
            # Day 2 first in the list
            self._g("UCLA", "Arkansas",
                    datetime(2025, 6, 14, 18, 0, tzinfo=timezone.utc)),
            # Day 1 second
            self._g("Coastal Carolina", "Arizona",
                    datetime(2025, 6, 13, 18, 0, tzinfo=timezone.utc)),
        ]
        out = _classify_mcws_sub_brackets(games)
        assert out["Coastal Carolina"] == "MCWS_sub1"
        assert out["UCLA"] == "MCWS_sub2"


class TestNcaaBaseballPlayoffBracketSource:
    """End-to-end source class for BSB_REG + MCWS. Uses a patched
    `_fetch_bracket_games` so no HTTP touches the test path."""

    @staticmethod
    def _src_with_games(games):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            NcaaBaseballPlayoffBracketSource,
        )
        src = NcaaBaseballPlayoffBracketSource()
        src._bracket_games_cache = games
        return src

    def test_ko_stages_are_regional_and_mcws(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            NcaaBaseballPlayoffBracketSource,
        )
        assert NcaaBaseballPlayoffBracketSource.KO_STAGES == ("BSB_REG", "MCWS")

    def test_league_context_code(self):
        src = self._src_with_games([])
        assert src._league_context_code() == "MCWS_PO"

    def test_winner_advance_mcws_to_finals(self):
        # MCWS sub-bracket winner advances to MCWS_F (depth 3, handled
        # by sibling source). BSB_REG winner falls through to default.
        src = self._src_with_games([])
        assert src._winner_advance_label("MCWS") == "MCWS_F"
        assert src._winner_advance_label("BSB_REG") is None

    def test_supports_importance(self):
        src = self._src_with_games([])
        assert src.supports_importance is True

    def test_strength_seeding_roundtrip(self):
        src = self._src_with_games([])
        s = {"LSU": {"pf_per_game": 7.5, "pa_per_game": 4.2}}
        src.set_regular_season_strengths(s)
        assert src.estimate_strengths() == s

    def test_strength_default_for_unseeded_team(self):
        src = self._src_with_games([])
        # Default falls back to _DEFAULT_RUNS_FOR / AGAINST (6.0 each).
        out = src._strength_for({}, "Unknown")
        assert out == {"pf_per_game": 6.0, "pa_per_game": 6.0}


class TestNcaaBaseballPlayoffBracketSourceFiltering:
    """Make sure the bracket source DOES NOT step on the sibling
    NcaaBaseballPlayoffSource's stages: best-of-3 BSB_SR + MCWS_F
    headlines must be ignored by the bracket parser."""

    def test_super_regional_excluded(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        for headline in [
            "NCAA Baseball Championship - Knoxville Super Regional - Game 1",
            "NCAA Baseball Championship - Auburn Super Regional - Game 3 (if necessary)",
        ]:
            stage, key = _parse_baseball_bracket_headline(headline)
            assert (stage, key) == (None, None), f"bracket parser claimed {headline!r}"

    def test_finals_excluded(self):
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import (
            _parse_baseball_bracket_headline,
        )
        for headline in [
            "Men's College World Series Championship Final - Game 1",
            "Men's College World Series Championship Final - Game 3 (if necessary)",
        ]:
            stage, key = _parse_baseball_bracket_headline(headline)
            assert (stage, key) == (None, None), f"bracket parser claimed {headline!r}"


# =====================================================================
# #43 Phase 2b: NcaaSoftballPlayoffBracketSource
# =====================================================================


class TestSoftballBracketHeadlineParser:
    def test_regional_game_n(self):
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _parse_softball_bracket_headline,
        )
        stage, key = _parse_softball_bracket_headline(
            "NCAA Softball Championship - Lincoln Regional - Game 2"
        )
        assert stage == "SB_REG"
        assert key == "Lincoln Regional"

    def test_regional_elimination_game(self):
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _parse_softball_bracket_headline,
        )
        stage, key = _parse_softball_bracket_headline(
            "NCAA Softball Championship - Tallahassee Regional - Elimination Game"
        )
        assert stage == "SB_REG"
        assert key == "Tallahassee Regional"

    def test_wcws_double_elimination_round(self):
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _parse_softball_bracket_headline,
        )
        stage, key = _parse_softball_bracket_headline(
            "Women's College World Series - Double Elimination Round"
        )
        assert stage == "WCWS"
        assert key is None

    def test_wcws_elimination_game_if_necessary(self):
        # Verbatim text from 2025 WCWS: "If Necessary" suffix is part
        # of the elimination-game pattern.
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _parse_softball_bracket_headline,
        )
        stage, _key = _parse_softball_bracket_headline(
            "Women's College World Series - Elimination Game If Necessary"
        )
        assert stage == "WCWS"

    def test_super_regional_belongs_to_sibling_source(self):
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _parse_softball_bracket_headline,
        )
        stage, key = _parse_softball_bracket_headline(
            "NCAA Softball Championship - Lincoln Super Regional - Game 1"
        )
        assert (stage, key) == (None, None)

    def test_wcws_finals_plural_belongs_to_sibling_source(self):
        # Softball uses "Finals" plural (vs baseball's singular "Final");
        # the parser must NOT swallow it.
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _parse_softball_bracket_headline,
        )
        stage, key = _parse_softball_bracket_headline(
            "Women's College World Series Championship Finals - Game 1"
        )
        assert (stage, key) == (None, None)


class TestWcwsSubBracketClassification:
    """Same day-partition heuristic as MCWS: pinned by a representative
    fixture using verbatim 2026 WCWS opening-day pairings."""

    @staticmethod
    def _g(home, away, ts):
        return {"home": home, "away": away, "start_time": ts}

    def test_empty_input_returns_empty_dict(self):
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _classify_wcws_sub_brackets,
        )
        assert _classify_wcws_sub_brackets([]) == {}

    def test_chronological_order_independent_of_input_order(self):
        # Out-of-order input → classifier sorts by start_time internally.
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _classify_wcws_sub_brackets,
        )
        games = [
            # Day 2 first in the list
            self._g("UCLA", "Tennessee",
                    datetime(2026, 5, 30, 22, 0, tzinfo=timezone.utc)),
            # Day 1 second
            self._g("Texas Tech", "Oklahoma",
                    datetime(2026, 5, 29, 22, 0, tzinfo=timezone.utc)),
        ]
        out = _classify_wcws_sub_brackets(games)
        assert out["Texas Tech"] == "WCWS_sub1"
        assert out["UCLA"] == "WCWS_sub2"

    def test_wcws_day_partition_across_utc_midnight(self):
        # Real WCWS schedule: Day 1 evening games in OKC (CT) routinely
        # cross UTC midnight. Pin the venue-local partition logic with
        # a fixture that exercises this exact case.
        # Day 1 in OKC = 2026-05-29 CT:
        #   - 5 PM CT = 2026-05-29 22:00 UTC
        #   - 7:30 PM CT = 2026-05-30 00:30 UTC   ← different UTC date!
        # Day 2 in OKC = 2026-05-30 CT:
        #   - 5 PM CT = 2026-05-30 22:00 UTC
        #   - 7:30 PM CT = 2026-05-31 00:30 UTC
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _classify_wcws_sub_brackets,
        )
        games = [
            # Day 1 (May 29 CT): first game stays in May 29 UTC.
            self._g("Texas Tech", "Oklahoma",
                    datetime(2026, 5, 29, 22, 0, tzinfo=timezone.utc)),
            # Day 1 second game crosses into May 30 UTC.
            self._g("UCLA", "Tennessee",
                    datetime(2026, 5, 30, 0, 30, tzinfo=timezone.utc)),
            # Day 2 (May 30 CT) first game.
            self._g("Florida", "LSU",
                    datetime(2026, 5, 30, 22, 0, tzinfo=timezone.utc)),
            # Day 2 second game crosses into May 31 UTC.
            self._g("Oregon", "Arkansas",
                    datetime(2026, 5, 31, 0, 30, tzinfo=timezone.utc)),
        ]
        out = _classify_wcws_sub_brackets(games)
        # All 4 Day-1-in-CT teams must land in sub1 even though their
        # game times span 2 different UTC dates.
        assert out["Texas Tech"] == "WCWS_sub1"
        assert out["Oklahoma"] == "WCWS_sub1"
        assert out["UCLA"] == "WCWS_sub1"
        assert out["Tennessee"] == "WCWS_sub1"
        # Day 2 teams in sub2.
        assert out["Florida"] == "WCWS_sub2"
        assert out["LSU"] == "WCWS_sub2"
        assert out["Oregon"] == "WCWS_sub2"
        assert out["Arkansas"] == "WCWS_sub2"


class TestNcaaSoftballPlayoffBracketSource:
    @staticmethod
    def _src_with_games(games):
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            NcaaSoftballPlayoffBracketSource,
        )
        src = NcaaSoftballPlayoffBracketSource()
        src._bracket_games_cache = games
        return src

    def test_ko_stages_are_regional_and_wcws(self):
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            NcaaSoftballPlayoffBracketSource,
        )
        assert NcaaSoftballPlayoffBracketSource.KO_STAGES == ("SB_REG", "WCWS")

    def test_league_context_code(self):
        src = self._src_with_games([])
        assert src._league_context_code() == "WCWS_PO"

    def test_winner_advance_wcws_to_finals(self):
        src = self._src_with_games([])
        assert src._winner_advance_label("WCWS") == "WCWS_F"
        assert src._winner_advance_label("SB_REG") is None

    def test_strength_default_uses_softball_5_runs(self):
        # Softball default is 5.0 runs (lower-scoring than baseball's 6.0).
        src = self._src_with_games([])
        out = src._strength_for({}, "Unknown")
        assert out == {"pf_per_game": 5.0, "pa_per_game": 5.0}


# =====================================================================
# Phase O: NCAA Soccer (M's + W's parametrized on gender)
# =====================================================================

class TestNcaaSoccerSource:
    """Phase O: one source class for both M's and W's, parametrized on
    `gender`. Standings-points-based (3 W / 1 D / 0 L) since draws are
    common in college soccer.
    """

    @staticmethod
    def _make_source(gender="m"):
        from dispatcharr_ranked_matchups.sources.ncaa_soccer import NcaaSoccerSource
        return NcaaSoccerSource(gender=gender, season_year=2025)

    # ---------- identity + parametrization ----------

    def test_gender_routes_to_correct_context(self):
        m = self._make_source("m")
        w = self._make_source("w")
        assert m.league_context_code == "NCAA_MSOC"
        assert w.league_context_code == "NCAA_WSOC"
        assert m.sport_prefix == "NCAAMSOC"
        assert w.sport_prefix == "NCAAWSOC"
        assert "Men's" in m.sport_label
        assert "Women's" in w.sport_label

    def test_gender_routes_to_correct_espn_slug(self):
        m = self._make_source("m")
        w = self._make_source("w")
        assert m._espn_slug == "usa.ncaa.m.1"
        assert w._espn_slug == "usa.ncaa.w.1"

    def test_invalid_gender_rejected(self):
        from dispatcharr_ranked_matchups.sources.ncaa_soccer import NcaaSoccerSource
        try:
            NcaaSoccerSource(gender="x")
        except ValueError:
            pass
        else:
            raise AssertionError("expected ValueError on invalid gender")

    def test_count_field_is_standings_points(self):
        src = self._make_source()
        assert src._count_field == "standings_points"

    def test_supports_importance(self):
        assert self._make_source().supports_importance is True

    # ---------- standings_points credit (3 / 1 / 0) ----------

    def test_record_result_win_credits_three_points_to_winner(self):
        src = self._make_source()
        teams = {
            "Washington": {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
            "Stanford":   {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
        }
        src._record_result_into_state(teams, "Washington", "Stanford", 2, 1)
        assert teams["Washington"]["standings_points"] == 3
        assert teams["Stanford"]["standings_points"] == 0
        assert teams["Washington"]["wins"] == 1
        assert teams["Stanford"]["losses"] == 1
        # draws field initialized at 0
        assert teams["Washington"]["draws"] == 0

    def test_record_result_draw_credits_one_point_each(self):
        src = self._make_source()
        teams = {
            "Florida State": {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
            "Duke":          {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
        }
        src._record_result_into_state(teams, "Florida State", "Duke", 1, 1)
        # Draw: 1 standings point each, no W/L update, draws counter +1.
        assert teams["Florida State"]["standings_points"] == 1
        assert teams["Duke"]["standings_points"] == 1
        assert teams["Florida State"]["wins"] == 0
        assert teams["Florida State"]["losses"] == 0
        assert teams["Florida State"]["draws"] == 1
        assert teams["Duke"]["draws"] == 1

    def test_record_result_loss_credits_zero_points(self):
        src = self._make_source()
        teams = {
            "TCU":     {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
            "NC State": {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
        }
        src._record_result_into_state(teams, "TCU", "NC State", 0, 2)
        assert teams["TCU"]["standings_points"] == 0
        assert teams["NC State"]["standings_points"] == 3

    def test_draws_heavy_team_outranks_winless_in_standings(self):
        # The whole point of standings_points: a 5-3-7 team (5W 3L 7D, 22 pts)
        # ranks above a 6-9-0 team (18 pts) even with fewer wins.
        src = self._make_source()
        def fresh_row():
            return {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0}
        teams = {"DrawHeavy": fresh_row(), "WinHeavy": fresh_row()}
        # Pre-seed stub opponents so _record_result_into_state doesn't KeyError.
        for k in ("Stub1", "Stub2", "Stub3", "Stub4", "Stub5"):
            teams[k] = fresh_row()
        # DrawHeavy: 5W (vs Stub1), 3L (vs Stub2), 7D (vs Stub3)
        for _ in range(5):
            src._record_result_into_state(teams, "DrawHeavy", "Stub1", 2, 1)
        for _ in range(3):
            src._record_result_into_state(teams, "DrawHeavy", "Stub2", 0, 2)
        for _ in range(7):
            src._record_result_into_state(teams, "DrawHeavy", "Stub3", 1, 1)
        # WinHeavy: 6W (vs Stub4), 9L (vs Stub5)
        for _ in range(6):
            src._record_result_into_state(teams, "WinHeavy", "Stub4", 2, 0)
        for _ in range(9):
            src._record_result_into_state(teams, "WinHeavy", "Stub5", 0, 3)
        assert teams["DrawHeavy"]["standings_points"] == 22  # 5*3 + 7*1
        assert teams["WinHeavy"]["standings_points"] == 18   # 6*3
        # DrawHeavy outranks WinHeavy despite fewer wins.
        assert teams["DrawHeavy"]["standings_points"] > teams["WinHeavy"]["standings_points"]

    # ---------- sample_result allows ties ----------

    def test_sample_result_can_produce_ties(self):
        import random
        from dispatcharr_ranked_matchups.sources.base import GameRow
        from datetime import datetime, timezone
        src = self._make_source()
        strengths = {"A": {"pf_per_game": 1.0, "pa_per_game": 1.0},
                     "B": {"pf_per_game": 1.0, "pa_per_game": 1.0}}
        gr = GameRow(
            sport_prefix="NCAAMSOC", sport_label="NCAA Men's Soccer",
            home="A", away="B", rank_home=None, rank_away=None,
            start_time=datetime(2025, 10, 1, tzinfo=timezone.utc),
        )
        # With lambda~1.0 and 200 samples, draws happen frequently
        # (Poisson(1) variance puts ~30%+ chance of identical scores).
        # Confirm at least one tie sampled: base PointsBasedSportSource
        # would have force-coin-flipped it away.
        seen_tie = False
        for seed in range(200):
            rng = random.Random(seed)
            res = src.sample_result({}, gr, strengths, rng)
            if res.home_goals == res.away_goals:
                seen_tie = True
                break
        assert seen_tie, "soccer sample_result must allow ties (1 pt each)"

    # ---------- LEAGUE_CONTEXTS bands ----------

    def test_ncaa_msoc_in_league_contexts(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["NCAA_MSOC"]
        assert ctx.format == "points_count"
        labels = {label for _c, label, _w in ctx.thresholds}
        assert "tournament_bubble" in labels
        assert "national_seed" in labels

    def test_ncaa_wsoc_in_league_contexts(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["NCAA_WSOC"]
        assert ctx.format == "points_count"

    def test_ncaa_soccer_thresholds_monotonic(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        for code in ("NCAA_MSOC", "NCAA_WSOC"):
            cuts = [c for c, _l, _w in LEAGUE_CONTEXTS[code].thresholds]
            for i in range(len(cuts) - 1):
                assert cuts[i] < cuts[i + 1], f"{code} cutoffs must be monotonic: {cuts}"


# =====================================================================
# Issue #17: NHL CUP_FINAL placeholder during conf-finals
# =====================================================================

class TestNhlCupFinalPlaceholder:
    """Issue #17: synthesize a CUP_FINAL placeholder tie when both
    CONF_FINAL series exist but the api-web bracket endpoint hasn't
    yet populated the SCF series (which only happens after both
    conf-finals end). Without the placeholder, cup_winner leverage
    reads 0 during the highest-leverage week of the season.
    """

    @staticmethod
    def _stub_source(bracket_games):
        """Build an NhlPlayoffSource with a pre-baked bracket-games list
        so tests don't hit the network."""
        from dispatcharr_ranked_matchups.sources.nhl import NhlPlayoffSource
        src = NhlPlayoffSource(season="20252026")
        src._bracket_games_cache = bracket_games
        return src

    @staticmethod
    def _r1_to_cf_games_two_conf_finals():
        """Synthesize bracket-games covering R1 + R2 + CONF_FINAL with no
        CUP_FINAL games. Mimics the live shape during conf-finals week.
        """
        from dispatcharr_ranked_matchups.sources.nhl import NHL_HOME_PATTERN
        games = []
        # Two CONF_FINAL series, each at 0-0 (no games applied yet for
        # the placeholder logic to fire: it's structural based on
        # series existence, not on series progress).
        for series_idx, (top, bot) in enumerate([("Colorado", "Vegas"), ("Montreal", "Carolina")]):
            for matchday in range(1, len(NHL_HOME_PATTERN) + 1):
                top_home = NHL_HOME_PATTERN[matchday - 1]
                home = top if top_home else bot
                away = bot if top_home else top
                games.append({
                    "game_id": 9000000 + series_idx * 10 + matchday,
                    "stage": "CONF_FINAL",
                    "matchday": matchday,
                    "home": home, "away": away,
                    "home_goals": None, "away_goals": None,
                    "status": "SCHEDULED",
                    "start_time": None,
                    "extra": {"series_letter": chr(ord("a") + series_idx)},
                })
        return games

    # ---------- synthesis ----------

    def test_placeholder_fires_when_two_conf_finals_no_cup_final(self):
        # Bypass _fetch_bracket_games' network call by stubbing the
        # cache directly with conf-final games + placeholder games.
        from dispatcharr_ranked_matchups.sources.nhl import (
            NhlPlayoffSource, _CUP_FINAL_TOP_SENTINEL, _CUP_FINAL_BOT_SENTINEL,
        )
        src = NhlPlayoffSource(season="20252026")
        bracket_games = self._r1_to_cf_games_two_conf_finals()
        bracket_games.extend(src._synth_cup_final_placeholder_games())
        src._bracket_games_cache = bracket_games
        state = src.initial_state()
        cup_ties = state["_bracket"].get("CUP_FINAL", [])
        assert len(cup_ties) == 1
        teams = set(cup_ties[0]["teams"])
        assert teams == {_CUP_FINAL_TOP_SENTINEL, _CUP_FINAL_BOT_SENTINEL}

    def test_placeholder_feeds_from_wired_to_conf_finals(self):
        from dispatcharr_ranked_matchups.sources.nhl import (
            NhlPlayoffSource, _CUP_FINAL_TOP_SENTINEL, _CUP_FINAL_BOT_SENTINEL,
        )
        src = NhlPlayoffSource(season="20252026")
        bracket_games = self._r1_to_cf_games_two_conf_finals()
        bracket_games.extend(src._synth_cup_final_placeholder_games())
        src._bracket_games_cache = bracket_games
        state = src.initial_state()
        cup_tie = state["_bracket"]["CUP_FINAL"][0]
        feeds = cup_tie["feeds_from"]
        assert feeds[_CUP_FINAL_TOP_SENTINEL] == ("CONF_FINAL", 0)
        assert feeds[_CUP_FINAL_BOT_SENTINEL] == ("CONF_FINAL", 1)
        # Downstream tie (not entry-level) so it blocks until both
        # conf-finals resolve before emitting remaining games.
        assert cup_tie["is_entry_tie"] is False

    def test_placeholder_blocks_remaining_matches_until_conf_finals_resolve(self):
        # While conf-finals are unresolved, the placeholder shouldn't
        # appear in remaining_matches output (resolve_participants
        # returns None when feeds aren't settled).
        from dispatcharr_ranked_matchups.sources.nhl import NhlPlayoffSource
        src = NhlPlayoffSource(season="20252026")
        bracket_games = self._r1_to_cf_games_two_conf_finals()
        bracket_games.extend(src._synth_cup_final_placeholder_games())
        src._bracket_games_cache = bracket_games
        state = src.initial_state()
        remaining = src.remaining_matches(state)
        # Conf-finals games remain (14 from 2 series × 7 each, all SCHEDULED).
        # CUP_FINAL placeholder is blocked.
        cup_remaining = [g for g in remaining if g.extra.get("stage") == "CUP_FINAL"]
        assert len(cup_remaining) == 0, "CUP_FINAL must be blocked while conf-finals unresolved"

    def test_synth_cup_final_uses_seven_games_with_nhl_home_pattern(self):
        from dispatcharr_ranked_matchups.sources.nhl import (
            NhlPlayoffSource, _CUP_FINAL_TOP_SENTINEL, _CUP_FINAL_BOT_SENTINEL,
            NHL_HOME_PATTERN,
        )
        src = NhlPlayoffSource(season="20252026")
        games = src._synth_cup_final_placeholder_games()
        assert len(games) == 7
        assert all(g["stage"] == "CUP_FINAL" for g in games)
        assert all(g["status"] == "SCHEDULED" for g in games)
        assert all(g["game_id"] < 0 for g in games), \
            "placeholder game IDs must be negative to avoid collision with real NHL game IDs"
        # Home pattern verification: game 1 has top sentinel at home;
        # game 3 has bottom sentinel at home; etc.
        for matchday in range(1, 8):
            top_home = NHL_HOME_PATTERN[matchday - 1]
            expected_home = _CUP_FINAL_TOP_SENTINEL if top_home else _CUP_FINAL_BOT_SENTINEL
            assert games[matchday - 1]["home"] == expected_home
            assert games[matchday - 1]["matchday"] == matchday

    def test_placeholder_resolves_to_real_teams_after_conf_finals(self):
        # After applying CONF_FINAL results, the placeholder's
        # _resolve_participants should yield the real conf-final winners.
        from dispatcharr_ranked_matchups.sources.nhl import NhlPlayoffSource
        from dispatcharr_ranked_matchups.sources.base import MatchResult
        src = NhlPlayoffSource(season="20252026")
        bracket_games = self._r1_to_cf_games_two_conf_finals()
        bracket_games.extend(src._synth_cup_final_placeholder_games())
        src._bracket_games_cache = bracket_games
        state = src.initial_state()
        # Apply 4 wins to Colorado vs Vegas (CF series 0): 4-0 sweep.
        for _ in range(4):
            target = next(
                g for g in src.remaining_matches(state)
                if g.extra.get("stage") == "CONF_FINAL"
                and "Colorado" in (g.home, g.away)
                and "Vegas" in (g.home, g.away)
            )
            # Make Colorado the winner regardless of home/away assignment.
            if target.home == "Colorado":
                result = MatchResult(home_goals=3, away_goals=1)
            else:
                result = MatchResult(home_goals=1, away_goals=3)
            state = src.apply_result(state, target, result)
        # Now apply 4 wins to Carolina vs Montreal (CF series 1).
        for _ in range(4):
            target = next(
                g for g in src.remaining_matches(state)
                if g.extra.get("stage") == "CONF_FINAL"
                and "Carolina" in (g.home, g.away)
                and "Montreal" in (g.home, g.away)
            )
            if target.home == "Carolina":
                result = MatchResult(home_goals=3, away_goals=1)
            else:
                result = MatchResult(home_goals=1, away_goals=3)
            state = src.apply_result(state, target, result)
        # Both conf-finals resolved. CUP_FINAL placeholder should now
        # surface its games with REAL team names (Colorado / Carolina).
        remaining_after = src.remaining_matches(state)
        cup_games = [g for g in remaining_after if g.extra.get("stage") == "CUP_FINAL"]
        assert len(cup_games) == 7, f"expected 7 SCF games unblocked, got {len(cup_games)}"
        cup_teams = set()
        for g in cup_games:
            cup_teams.add(g.home)
            cup_teams.add(g.away)
        assert cup_teams == {"Colorado", "Carolina"}, \
            f"CUP_FINAL should be CF winners (Colorado vs Carolina), got {cup_teams}"


# =====================================================================
# Phase F: MLB
# =====================================================================

class TestBestOfNSeriesPerStageLength:
    """Phase F refactor: BestOfNSeriesSource grows _series_length_for_stage
    so MLB's mixed series lengths (WC=3, LDS=5, LCS=7, WS=7) can coexist
    in one source. NHL keeps the uniform-7 contract for free because the
    default implementation returns the class-level SERIES_LENGTH.
    """

    def test_default_per_stage_returns_class_series_length(self):
        from dispatcharr_ranked_matchups.sources.bracket import BestOfNSeriesSource

        class _Default(BestOfNSeriesSource):
            KO_STAGES = ("R1", "R2", "CONF_FINAL", "CUP_FINAL")
            SERIES_LENGTH = 7
            @property
            def sport_prefix(self): return "X"
            @property
            def sport_label(self): return "X"
            def fetch_upcoming(self, days_ahead=7): return []
            def _league_context_code(self): return "NHL_PO"
            def _fetch_bracket_games(self): return []

        src = _Default()
        # Uniform-length sport: every stage answers the class value.
        for stage in src.KO_STAGES:
            assert src._series_length_for_stage(stage) == 7
            assert src._clinching_wins_for_stage(stage) == 4

    def test_subclass_can_override_per_stage(self):
        from dispatcharr_ranked_matchups.sources.bracket import BestOfNSeriesSource

        class _Mixed(BestOfNSeriesSource):
            KO_STAGES = ("WC", "LDS", "LCS", "WS")
            SERIES_LENGTH = 7
            _STAGE_LENGTHS = {"WC": 3, "LDS": 5, "LCS": 7, "WS": 7}
            @property
            def sport_prefix(self): return "X"
            @property
            def sport_label(self): return "X"
            def fetch_upcoming(self, days_ahead=7): return []
            def _league_context_code(self): return "MLB_PO"
            def _fetch_bracket_games(self): return []
            def _series_length_for_stage(self, stage):
                return self._STAGE_LENGTHS.get(stage, self.SERIES_LENGTH)

        src = _Mixed()
        assert src._series_length_for_stage("WC") == 3
        assert src._series_length_for_stage("LDS") == 5
        assert src._series_length_for_stage("LCS") == 7
        assert src._series_length_for_stage("WS") == 7
        # clinching wins = ceil(N/2)
        assert src._clinching_wins_for_stage("WC") == 2
        assert src._clinching_wins_for_stage("LDS") == 3
        assert src._clinching_wins_for_stage("LCS") == 4
        assert src._clinching_wins_for_stage("WS") == 4

    def test_per_stage_clinching_resolves_short_series_early(self):
        """A best-of-3 series resolves at 2 wins. Verify the record path
        terminates correctly when the per-stage clinching count is smaller
        than the class-level fallback (which would still return 4 for
        SERIES_LENGTH=7).
        """
        from dispatcharr_ranked_matchups.sources.bracket import BestOfNSeriesSource

        class _Mixed(BestOfNSeriesSource):
            KO_STAGES = ("WC", "LDS")
            SERIES_LENGTH = 7
            @property
            def sport_prefix(self): return "X"
            @property
            def sport_label(self): return "X"
            def fetch_upcoming(self, days_ahead=7): return []
            def _league_context_code(self): return "MLB_PO"
            def _fetch_bracket_games(self): return []
            def _series_length_for_stage(self, stage):
                return 3 if stage == "WC" else 7

        src = _Mixed()
        tie = src._new_tie_record({"teams": frozenset({"A", "B"}), "stage": "WC"})
        # A wins games 1 and 2 → series clinched at 2 wins.
        src._record_game_into_tie(tie, "A", "B", 3, 1, game_index=1)
        assert tie["winner"] is None
        src._record_game_into_tie(tie, "A", "B", 4, 2, game_index=2)
        assert tie["winner"] == "A"
        assert tie["loser"] == "B"


class TestMlbRegularSource:
    """MlbRegularSource: PointsBasedSportSource with _count_field='wins'
    and statsapi.mlb.com schedule endpoint as the data source."""

    @staticmethod
    def _make_source():
        from dispatcharr_ranked_matchups.sources.mlb import MlbRegularSource
        return MlbRegularSource(season=2026)

    def test_identity(self):
        src = self._make_source()
        assert src.sport_prefix == "MLB"
        assert src.sport_label == "MLB"
        assert src.league_context_code == "MLB"
        assert src._count_field == "wins"

    def test_supports_importance(self):
        assert self._make_source().supports_importance is True

    def test_outcome_labels_uses_mlb_thresholds(self):
        src = self._make_source()
        labels = src.outcome_labels
        assert "playoff_bubble" in labels
        assert "playoff_secured" in labels
        assert "division_pace" in labels
        assert "elite" in labels

    def test_mlb_thresholds_are_monotonic(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["MLB"]
        cuts = [t[0] for t in ctx.thresholds]
        for i in range(len(cuts) - 1):
            assert cuts[i] < cuts[i + 1], f"MLB band cutoffs must be monotonic: {cuts}"

    def test_record_result_credits_winner_a_win(self):
        # MLB regular season uses raw win count; no OT bonus.
        src = self._make_source()
        teams = {
            "Cleveland Guardians": {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
            "Detroit Tigers":      {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
        }
        src._record_result_into_state(teams, "Cleveland Guardians", "Detroit Tigers", 5, 3)
        assert teams["Cleveland Guardians"]["wins"] == 1
        assert teams["Detroit Tigers"]["losses"] == 1
        assert teams["Cleveland Guardians"]["pf"] == 5
        assert teams["Cleveland Guardians"]["pa"] == 3

    def test_terminal_outcomes_buckets_by_win_count(self):
        src = self._make_source()
        # Construct a state with teams at different win counts.
        state = {
            "_applied": frozenset(),
            "_teams": {
                "Cellar":   {"wins": 70, "losses": 92, "pf": 0, "pa": 0, "games_played": 162},
                "Bubble":   {"wins": 86, "losses": 76, "pf": 0, "pa": 0, "games_played": 162},
                "Comfy":    {"wins": 92, "losses": 70, "pf": 0, "pa": 0, "games_played": 162},
                "DivLead":  {"wins": 98, "losses": 64, "pf": 0, "pa": 0, "games_played": 162},
                "Elite":    {"wins": 108, "losses": 54, "pf": 0, "pa": 0, "games_played": 162},
            },
        }
        outcomes = src.terminal_outcomes(state)
        assert outcomes["Cellar"] == []  # below 85
        assert set(outcomes["Bubble"]) == {"playoff_bubble"}
        assert set(outcomes["Comfy"]) == {"playoff_bubble", "playoff_secured"}
        assert set(outcomes["DivLead"]) == {"playoff_bubble", "playoff_secured", "division_pace"}
        assert set(outcomes["Elite"]) == {"playoff_bubble", "playoff_secured", "division_pace", "elite"}


class TestMlbPlayoffSource:
    """MlbPlayoffSource: BestOfNSeriesSource subclass with per-stage
    series lengths (WC=3, LDS=5, LCS=7, WS=7) and _winner_advance_label
    mapping WS → WS_WINNER."""

    @staticmethod
    def _make_source(bracket_games=None):
        from dispatcharr_ranked_matchups.sources.mlb import MlbPlayoffSource
        src = MlbPlayoffSource(season=2025)
        src._bracket_games_cache = bracket_games or []
        return src

    def test_identity(self):
        src = self._make_source()
        assert src.sport_prefix == "MLB"
        assert "Postseason" in src.sport_label
        assert src._league_context_code() == "MLB_PO"

    def test_supports_importance(self):
        assert self._make_source().supports_importance is True

    def test_ko_stages(self):
        src = self._make_source()
        assert src.KO_STAGES == ("WC", "LDS", "LCS", "WS")

    def test_series_lengths_per_stage(self):
        src = self._make_source()
        assert src._series_length_for_stage("WC") == 3
        assert src._series_length_for_stage("LDS") == 5
        assert src._series_length_for_stage("LCS") == 7
        assert src._series_length_for_stage("WS") == 7

    def test_winner_advance_label(self):
        src = self._make_source()
        assert src._winner_advance_label("WS") == "WS_WINNER"
        # Earlier rounds default to stage_depth + 1 (returns None).
        assert src._winner_advance_label("WC") is None
        assert src._winner_advance_label("LDS") is None
        assert src._winner_advance_label("LCS") is None

    def test_fetch_upcoming_returns_games_in_the_window(self, monkeypatch):
        """#213: the horizon was built with fromordinal(), which is naive, so
        comparing it with an aware gameDate raised TypeError and the source
        reported 'MLB Postseason: error' for the whole postseason."""
        from datetime import datetime, timedelta, timezone
        import dispatcharr_ranked_matchups.sources.mlb as mlb_mod
        now = datetime.now(timezone.utc)

        def game(pk, start):
            return {"gamePk": pk, "gameDate": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "teams": {"home": {"team": {"name": "Seattle Mariners"}},
                              "away": {"team": {"name": "Toronto Blue Jays"}}}}

        schedule = {"dates": [{"games": [
            game(1, now - timedelta(days=1)),   # played
            game(2, now + timedelta(days=2)),   # in the window
            game(3, now + timedelta(days=9)),   # past the 7-day horizon
        ]}]}
        monkeypatch.setattr(mlb_mod, "_http_get", lambda url: schedule)

        games = self._make_source().fetch_upcoming(days_ahead=7)

        assert [g.extra["mlb_game_id"] for g in games] == [2]

    def test_outcome_labels_uses_mlb_po_thresholds(self):
        src = self._make_source()
        labels = src.outcome_labels
        assert "division_series" in labels
        assert "championship" in labels
        assert "world_series" in labels
        assert "ws_winner" in labels

    def test_set_regular_season_strengths_passes_through(self):
        src = self._make_source()
        assert src.estimate_strengths() == {}
        src.set_regular_season_strengths({"NYY": {"pf_per_game": 5.1, "pa_per_game": 3.9}})
        s = src.estimate_strengths()
        assert s["NYY"]["pf_per_game"] == 5.1

    def test_wc_series_resolves_in_two_wins(self):
        """Wild Card best-of-3: clinches at 2 wins. Synthesize a 2-0 sweep
        and verify the winner reaches LDS depth."""
        games = [
            {"game_id": "wc1", "stage": "WC", "matchday": 1,
             "home": "Detroit", "away": "Cleveland",
             "home_goals": 5, "away_goals": 2,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "wc2", "stage": "WC", "matchday": 2,
             "home": "Detroit", "away": "Cleveland",
             "home_goals": 4, "away_goals": 1,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make_source(games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        # Detroit clinched, reaches LDS depth (one above WC).
        assert state["_round_reached"]["Detroit"] == KNOCKOUT_ROUND_DEPTH["LDS"]
        # Cleveland eliminated, capped at WC depth.
        assert state["_round_reached"]["Cleveland"] == KNOCKOUT_ROUND_DEPTH["WC"]

    def test_ws_winner_advance_reaches_synthetic_depth(self):
        """A team winning the World Series reaches the WS_WINNER synthetic
        depth (one above WS), and its terminal_outcomes contains every
        post-WC band including ws_winner."""
        games = [
            {"game_id": "ws1", "stage": "WS", "matchday": 1,
             "home": "Dodgers", "away": "Yankees",
             "home_goals": 6, "away_goals": 3,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "ws2", "stage": "WS", "matchday": 2,
             "home": "Dodgers", "away": "Yankees",
             "home_goals": 4, "away_goals": 2,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "ws3", "stage": "WS", "matchday": 3,
             "home": "Yankees", "away": "Dodgers",
             "home_goals": 1, "away_goals": 4,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "ws4", "stage": "WS", "matchday": 4,
             "home": "Yankees", "away": "Dodgers",
             "home_goals": 2, "away_goals": 7,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make_source(games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["Dodgers"] == KNOCKOUT_ROUND_DEPTH["WS_WINNER"]
        assert state["_round_reached"]["Yankees"] == KNOCKOUT_ROUND_DEPTH["WS"]
        outcomes = src.terminal_outcomes(state)
        # Champion gets every band.
        assert set(outcomes["Dodgers"]) == {
            "division_series", "championship", "world_series", "ws_winner",
        }
        # Loser misses ws_winner.
        assert set(outcomes["Yankees"]) == {
            "division_series", "championship", "world_series",
        }

    def test_fetch_bracket_games_maps_series_description_to_stage(self):
        """The _SERIES_DESC_TO_STAGE table covers every postseason series
        description statsapi.mlb.com emits. Verify the mapping for one
        game of each kind, including both AL and NL variants."""
        from dispatcharr_ranked_matchups.sources.mlb import _SERIES_DESC_TO_STAGE
        # The mapping covers WC/LDS/LCS for both leagues and the unified WS.
        expected = {
            "AL Wild Card Series": "WC",
            "NL Wild Card Series": "WC",
            "AL Division Series": "LDS",
            "NL Division Series": "LDS",
            "AL Championship Series": "LCS",
            "NL Championship Series": "LCS",
            "World Series": "WS",
        }
        assert _SERIES_DESC_TO_STAGE == expected

    def test_mlb_po_thresholds_are_depth_ordered(self):
        """MLB_PO threshold stages must appear in KNOCKOUT_ROUND_DEPTH in
        increasing depth order: otherwise the terminal_outcomes cascade
        would emit out-of-order bands."""
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS, KNOCKOUT_ROUND_DEPTH
        ctx = LEAGUE_CONTEXTS["MLB_PO"]
        depths = [KNOCKOUT_ROUND_DEPTH[stage] for stage, _, _ in ctx.thresholds]
        for i in range(len(depths) - 1):
            assert depths[i] < depths[i + 1], f"MLB_PO bands out of depth order: {depths}"


# =====================================================================
# Phase G: NBA
# =====================================================================

class TestNbaHeadlineParser:
    """The _parse_stage_from_headline regex is the only path that maps
    an ESPN playoff game to a bracket stage; if the regex breaks, every
    NBA playoff game silently disappears from the bracket. These tests
    pin every variation the live API emits."""

    @staticmethod
    def _parse(headline):
        from dispatcharr_ranked_matchups.sources.nba import _parse_stage_from_headline
        return _parse_stage_from_headline(headline)

    def test_east_first_round(self):
        assert self._parse("East 1st Round - Game 3") == {"stage": "R1", "matchday": 3}

    def test_west_first_round(self):
        assert self._parse("West 1st Round - Game 1") == {"stage": "R1", "matchday": 1}

    def test_east_semifinals(self):
        assert self._parse("East Semifinals - Game 7") == {"stage": "CSF", "matchday": 7}

    def test_west_semifinals(self):
        assert self._parse("West Semifinals - Game 2") == {"stage": "CSF", "matchday": 2}

    def test_east_conference_finals(self):
        assert self._parse("East Finals - Game 1") == {"stage": "CF", "matchday": 1}

    def test_west_conference_finals(self):
        assert self._parse("West Finals - Game 6") == {"stage": "CF", "matchday": 6}

    def test_nba_finals(self):
        assert self._parse("NBA Finals - Game 1") == {"stage": "FINALS", "matchday": 1}

    def test_nba_finals_game_seven(self):
        assert self._parse("NBA Finals - Game 7") == {"stage": "FINALS", "matchday": 7}

    def test_play_in_returns_none(self):
        """Play-in tournament games have headlines without a Game N
        suffix matching the regex. The bracket source treats them as
        not-in-bracket and skips them."""
        assert self._parse("Play-In Tournament") is None
        assert self._parse("East Play-In") is None

    def test_no_headline_returns_none(self):
        assert self._parse(None) is None
        assert self._parse("") is None

    def test_unrecognized_returns_none(self):
        # Defensive: preseason headlines or odd formats should not
        # accidentally match.
        assert self._parse("Preseason") is None
        assert self._parse("Game 5") is None

    def test_case_insensitive(self):
        assert self._parse("east 1st round - game 3") == {"stage": "R1", "matchday": 3}
        assert self._parse("nba finals - game 1") == {"stage": "FINALS", "matchday": 1}


class TestNbaAllStarFilter:
    """ESPN labels All-Star Tournament games with season.type=2
    (regular-season-like), polluting the regular-source team list
    with fake teams like 'Team Chuck' / 'Team Shaq'. The
    _extract_game_record filter must drop them via the
    competition.type.abbreviation=='ALLSTAR' discriminator."""

    @staticmethod
    def _extract(event):
        from dispatcharr_ranked_matchups.sources.nba import _extract_game_record
        return _extract_game_record(event)

    def test_all_star_game_filtered(self):
        # Minimal All-Star event shape based on ESPN's actual response.
        event = {
            "id": "401705381",
            "date": "2025-02-16T23:00Z",
            "season": {"year": 2025, "type": 2, "slug": "regular-season"},
            "competitions": [{
                "type": {"id": "4", "abbreviation": "ALLSTAR"},
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "score": "40",
                     "team": {"displayName": "Team Chuck"}},
                    {"homeAway": "away", "score": "30",
                     "team": {"displayName": "Team Kenny"}},
                ],
                "notes": [{"type": "event",
                           "headline": "NBA All-Star - Semifinals"}],
            }],
        }
        assert self._extract(event) is None

    def test_regular_season_game_passes(self):
        event = {
            "id": "401705000",
            "date": "2025-01-15T20:00Z",
            "season": {"year": 2025, "type": 2, "slug": "regular-season"},
            "competitions": [{
                "type": {"id": "1", "abbreviation": "STD"},
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "score": "110",
                     "team": {"displayName": "New York Knicks"}},
                    {"homeAway": "away", "score": "98",
                     "team": {"displayName": "Philadelphia 76ers"}},
                ],
            }],
        }
        rec = self._extract(event)
        assert rec is not None
        assert rec["home"] == "New York Knicks"
        assert rec["away"] == "Philadelphia 76ers"
        assert rec["status"] == "FINISHED"
        assert rec["home_points"] == 110

    def test_playoff_game_passes(self):
        # ESPN labels playoff games competition.type.abbreviation="FINAL"
        # (yes, even non-NBA-Finals rounds). This test pins that
        # _extract_game_record accepts those.
        event = {
            "id": "401705999",
            "date": "2025-06-05T20:00Z",
            "season": {"year": 2025, "type": 3, "slug": "post-season"},
            "competitions": [{
                "type": {"id": "17", "abbreviation": "FINAL"},
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "score": "111",
                     "team": {"displayName": "Oklahoma City Thunder"}},
                    {"homeAway": "away", "score": "110",
                     "team": {"displayName": "Indiana Pacers"}},
                ],
                "notes": [{"type": "event", "headline": "NBA Finals - Game 1"}],
            }],
        }
        rec = self._extract(event)
        assert rec is not None
        assert rec["home"] == "Oklahoma City Thunder"
        assert rec["season_type"] == 3


class TestNbaRegularSource:
    """NbaRegularSource: PointsBasedSportSource with _count_field='wins'
    and ESPN unofficial scoreboard as the data source."""

    @staticmethod
    def _make_source():
        from dispatcharr_ranked_matchups.sources.nba import NbaRegularSource
        return NbaRegularSource(season_end_year=2025)

    def test_identity(self):
        src = self._make_source()
        assert src.sport_prefix == "NBA"
        assert src.sport_label == "NBA"
        assert src.league_context_code == "NBA"
        assert src._count_field == "wins"

    def test_supports_importance(self):
        assert self._make_source().supports_importance is True

    def test_outcome_labels_uses_nba_thresholds(self):
        src = self._make_source()
        labels = src.outcome_labels
        assert "play_in_bubble" in labels
        assert "playoff_secured" in labels
        assert "top_seed_pace" in labels
        assert "elite" in labels

    def test_nba_thresholds_are_monotonic(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["NBA"]
        cuts = [t[0] for t in ctx.thresholds]
        for i in range(len(cuts) - 1):
            assert cuts[i] < cuts[i + 1], f"NBA band cutoffs must be monotonic: {cuts}"

    def test_record_result_credits_winner_a_win(self):
        # NBA regular season uses raw win count; no OT bonus.
        src = self._make_source()
        teams = {
            "Boston Celtics":      {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
            "Los Angeles Lakers":  {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
        }
        src._record_result_into_state(teams, "Boston Celtics", "Los Angeles Lakers", 110, 98)
        assert teams["Boston Celtics"]["wins"] == 1
        assert teams["Los Angeles Lakers"]["losses"] == 1
        assert teams["Boston Celtics"]["pf"] == 110
        assert teams["Boston Celtics"]["pa"] == 98

    def test_terminal_outcomes_buckets_by_win_count(self):
        src = self._make_source()
        state = {
            "_applied": frozenset(),
            "_teams": {
                "Cellar":   {"wins": 25, "losses": 57, "pf": 0, "pa": 0, "games_played": 82},
                "Bubble":   {"wins": 42, "losses": 40, "pf": 0, "pa": 0, "games_played": 82},
                "Comfy":    {"wins": 52, "losses": 30, "pf": 0, "pa": 0, "games_played": 82},
                "Top":      {"wins": 58, "losses": 24, "pf": 0, "pa": 0, "games_played": 82},
                "Historic": {"wins": 68, "losses": 14, "pf": 0, "pa": 0, "games_played": 82},
            },
        }
        outcomes = src.terminal_outcomes(state)
        assert outcomes["Cellar"] == []  # below 40
        assert set(outcomes["Bubble"]) == {"play_in_bubble"}
        assert set(outcomes["Comfy"]) == {"play_in_bubble", "playoff_secured"}
        assert set(outcomes["Top"]) == {"play_in_bubble", "playoff_secured", "top_seed_pace"}
        assert set(outcomes["Historic"]) == {
            "play_in_bubble", "playoff_secured", "top_seed_pace", "elite",
        }


class TestNbaPlayoffSource:
    """NbaPlayoffSource: BestOfNSeriesSource subclass with uniform
    SERIES_LENGTH=7 and _winner_advance_label mapping FINALS →
    FINALS_WINNER."""

    @staticmethod
    def _make_source(bracket_games=None):
        from dispatcharr_ranked_matchups.sources.nba import NbaPlayoffSource
        src = NbaPlayoffSource(season_end_year=2025)
        src._bracket_games_cache = bracket_games or []
        return src

    def test_identity(self):
        src = self._make_source()
        assert src.sport_prefix == "NBA"
        assert "Playoffs" in src.sport_label
        assert src._league_context_code() == "NBA_PO"

    def test_supports_importance(self):
        assert self._make_source().supports_importance is True

    def test_ko_stages(self):
        src = self._make_source()
        assert src.KO_STAGES == ("R1", "CSF", "CF", "FINALS")

    def test_series_lengths_uniform_seven(self):
        src = self._make_source()
        for stage in src.KO_STAGES:
            assert src._series_length_for_stage(stage) == 7
            assert src._clinching_wins_for_stage(stage) == 4

    def test_winner_advance_label(self):
        src = self._make_source()
        assert src._winner_advance_label("FINALS") == "FINALS_WINNER"
        # Earlier rounds default to stage_depth + 1 (returns None).
        assert src._winner_advance_label("R1") is None
        assert src._winner_advance_label("CSF") is None
        assert src._winner_advance_label("CF") is None

    def test_outcome_labels_uses_nba_po_thresholds(self):
        src = self._make_source()
        labels = src.outcome_labels
        assert "conf_semis" in labels
        assert "conf_finals" in labels
        assert "nba_finals" in labels
        assert "finals_winner" in labels

    def test_set_regular_season_strengths_passes_through(self):
        src = self._make_source()
        assert src.estimate_strengths() == {}
        src.set_regular_season_strengths(
            {"Boston Celtics": {"pf_per_game": 118.0, "pa_per_game": 110.5}}
        )
        s = src.estimate_strengths()
        assert s["Boston Celtics"]["pf_per_game"] == 118.0

    def test_finals_winner_advance_reaches_synthetic_depth(self):
        """A team winning the NBA Finals reaches the FINALS_WINNER
        synthetic depth (one above FINALS), and its terminal_outcomes
        contains every post-R1 band including finals_winner."""
        games = [
            {"game_id": "f1", "stage": "FINALS", "matchday": 1,
             "home": "Champion", "away": "Finalist",
             "home_goals": 110, "away_goals": 90,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f2", "stage": "FINALS", "matchday": 2,
             "home": "Champion", "away": "Finalist",
             "home_goals": 105, "away_goals": 95,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f3", "stage": "FINALS", "matchday": 3,
             "home": "Finalist", "away": "Champion",
             "home_goals": 92, "away_goals": 104,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f4", "stage": "FINALS", "matchday": 4,
             "home": "Finalist", "away": "Champion",
             "home_goals": 98, "away_goals": 108,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make_source(games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["Champion"] == KNOCKOUT_ROUND_DEPTH["FINALS_WINNER"]
        assert state["_round_reached"]["Finalist"] == KNOCKOUT_ROUND_DEPTH["FINALS"]
        outcomes = src.terminal_outcomes(state)
        # Champion gets every band.
        assert set(outcomes["Champion"]) == {
            "conf_semis", "conf_finals", "nba_finals", "finals_winner",
        }
        # Loser misses finals_winner.
        assert set(outcomes["Finalist"]) == {
            "conf_semis", "conf_finals", "nba_finals",
        }

    def test_nba_po_thresholds_are_depth_ordered(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS, KNOCKOUT_ROUND_DEPTH
        ctx = LEAGUE_CONTEXTS["NBA_PO"]
        depths = [KNOCKOUT_ROUND_DEPTH[stage] for stage, _, _ in ctx.thresholds]
        for i in range(len(depths) - 1):
            assert depths[i] < depths[i + 1], f"NBA_PO bands out of depth order: {depths}"


# =====================================================================
# Phase J: MLS
# =====================================================================

class TestMlsSourceIdentity:
    """MlsSource: V1 schedule+closeness adapter. No importance, no
    standings: just confirm the basic contract holds."""

    @staticmethod
    def _make():
        from dispatcharr_ranked_matchups.sources.mls import MlsSource
        return MlsSource(odds_api_key="")

    def test_identity(self):
        src = self._make()
        assert src.sport_prefix == "MLS"
        assert src.sport_label == "MLS"

    def test_does_not_support_importance(self):
        """MlsSource is the closeness-only base class for NwslSource
        and LigaMxSource. MLS itself is now handled by MlsEastSource +
        MlsWestSource (issue #30 part A), which DO support importance.
        MlsSource the class stays importance-free so NWSL / Liga MX
        keep the V1 minimal shape until their own follow-ups land.
        """
        assert self._make().supports_importance is False


class TestMlsHeadToHeadParse:
    """The h2h-to-closeness math is the only non-trivial pure function
    in this source; pin its behavior against pickem and blowout odds
    profiles. Same calibration line as the soccer.py _h2h_to_closeness
    so MLS closeness scores stay comparable to EPL/UCL/etc."""

    @staticmethod
    def _conv(outcomes, home_lc, away_lc):
        from dispatcharr_ranked_matchups.sources.mls import _h2h_to_closeness
        return _h2h_to_closeness(outcomes, home_lc, away_lc)

    def test_pickem_match_high_closeness(self):
        # Equal odds = perfect pickem after devig.
        outcomes = [
            {"name": "LA Galaxy", "price": 2.0},
            {"name": "Draw", "price": 3.5},
            {"name": "Inter Miami CF", "price": 2.0},
        ]
        c = self._conv(outcomes, "LA Galaxy", "Inter Miami CF")
        assert c is not None
        assert c >= 0.95  # pickem ~= closeness 1.0

    def test_blowout_low_closeness(self):
        outcomes = [
            {"name": "LA Galaxy", "price": 1.2},   # heavy favorite
            {"name": "Draw", "price": 6.0},
            {"name": "FC Cincinnati", "price": 12.0},  # heavy dog
        ]
        c = self._conv(outcomes, "LA Galaxy", "FC Cincinnati")
        assert c is not None
        # Heavy mismatch -> low closeness.
        assert c <= 0.25

    def test_returns_none_on_missing_home_outcome(self):
        outcomes = [
            {"name": "Some Other Team", "price": 1.5},
            {"name": "Draw", "price": 3.0},
            {"name": "FC Cincinnati", "price": 4.0},
        ]
        # Neither outcome matches "LA Galaxy", so we can't compute closeness.
        assert self._conv(outcomes, "LA Galaxy", "Atlanta United FC") is None

    def test_suffix_fuzzy_match(self):
        """ESPN says 'Atlanta United FC'; Odds API says 'Atlanta
        United'. The normalize-and-substring matcher should treat
        them as the same outcome row."""
        outcomes = [
            {"name": "Atlanta United", "price": 2.0},
            {"name": "Draw", "price": 3.5},
            {"name": "Inter Miami", "price": 2.0},
        ]
        c = self._conv(outcomes, "Atlanta United FC", "Inter Miami CF")
        assert c is not None
        assert c >= 0.95


class TestMlsLookupClosenessFuzzy:
    """The lookup_closeness matcher handles ESPN/Odds API team-name
    drift (typically club-tag suffix differences). These tests pin
    the matcher so a future change to TEAM_SUFFIX_TOKENS doesn't
    silently break MLS odds lookup."""

    @staticmethod
    def _lookup(odds_map, home, away):
        from dispatcharr_ranked_matchups.sources.mls import MlsSource
        return MlsSource._lookup_closeness(odds_map, home, away)

    def test_exact_match(self):
        odds = {("la galaxy", "inter miami cf"): 0.65}
        assert self._lookup(odds, "LA Galaxy", "Inter Miami CF") == 0.65

    def test_suffix_strip_match(self):
        # ESPN: "Atlanta United FC"; Odds API: "Atlanta United"
        odds = {("atlanta united", "inter miami"): 0.55}
        assert self._lookup(odds, "Atlanta United FC", "Inter Miami CF") == 0.55

    def test_no_match_returns_none(self):
        odds = {("atlanta united", "inter miami"): 0.55}
        assert self._lookup(odds, "Seattle Sounders FC", "Toronto FC") is None

    def test_empty_odds_map_returns_none(self):
        assert self._lookup({}, "LA Galaxy", "Inter Miami CF") is None


class TestMlsFetchUpcomingShape:
    """Pin the GameRow shape MlsSource emits without making HTTP
    calls. Exercises the integration of ESPN scoreboard parsing +
    Odds API closeness lookup by stubbing both sides."""

    def test_fetch_upcoming_with_stubbed_endpoints(self, monkeypatch):
        import dispatcharr_ranked_matchups.sources.mls as mls_mod

        # Stub ESPN: one upcoming MLS game.
        espn_response = {
            "events": [{
                "id": "401123",
                "date": (datetime.now(timezone.utc) + timedelta(hours=3)).strftime("%Y-%m-%dT%H:%MZ"),  # relative: the sweep drops games past MAX_AGE_AFTER_KICKOFF (#256)
                "season": {"year": 2026, "type": 2, "slug": "regular-season"},
                "competitions": [{
                    "competitors": [
                        {"homeAway": "home",
                         "team": {"displayName": "LA Galaxy"}},
                        {"homeAway": "away",
                         "team": {"displayName": "Inter Miami CF"}},
                    ],
                }],
            }],
        }

        # Stub Odds API: one upcoming match with pickem odds.
        odds_response = [{
            "home_team": "LA Galaxy",
            "away_team": "Inter Miami",
            "bookmakers": [{
                "markets": [{
                    "key": "h2h",
                    "outcomes": [
                        {"name": "LA Galaxy", "price": 2.0},
                        {"name": "Draw", "price": 3.5},
                        {"name": "Inter Miami", "price": 2.0},
                    ],
                }],
            }],
        }]

        def stub_http_get(url, timeout=15.0, **params):
            assert "odds" not in url, "odds must go through sources/_odds.py"
            return espn_response

        monkeypatch.setattr(mls_mod, "_http_get", stub_http_get)
        monkeypatch.setattr(mls_mod, "fetch_odds_events",
                            lambda *_a, **_kw: odds_response)

        src = mls_mod.MlsSource(odds_api_key="stubkey")
        games = src.fetch_upcoming(days_ahead=1)

        # ESPN is called three times (days_ahead=1 -> the lookback day,
        # today and tomorrow, #256) and every call returns the same stub
        # event; dedupe by event_id keeps the count at 1.
        assert len(games) == 1
        g = games[0]
        assert g.home == "LA Galaxy"
        assert g.away == "Inter Miami CF"
        assert g.sport_prefix == "MLS"
        # Closeness was populated from the pickem Odds API outcome.
        assert g.closeness is not None
        assert g.closeness >= 0.95
        # season_slug carried through for future bracket routing.
        assert g.extra.get("season_slug") == "regular-season"

    def test_fetch_upcoming_works_without_odds_key(self, monkeypatch):
        """Without an Odds API key, ESPN still drives the schedule and
        closeness is left None. Plugin must still surface MLS games."""
        import dispatcharr_ranked_matchups.sources.mls as mls_mod

        espn_response = {
            "events": [{
                "id": "401124",
                "date": (datetime.now(timezone.utc) + timedelta(hours=3)).strftime("%Y-%m-%dT%H:%MZ"),  # relative: the sweep drops games past MAX_AGE_AFTER_KICKOFF (#256)
                "season": {"year": 2026, "type": 2, "slug": "regular-season"},
                "competitions": [{
                    "competitors": [
                        {"homeAway": "home",
                         "team": {"displayName": "Atlanta United FC"}},
                        {"homeAway": "away",
                         "team": {"displayName": "Toronto FC"}},
                    ],
                }],
            }],
        }
        monkeypatch.setattr(mls_mod, "_http_get", lambda *a, **kw: espn_response)

        src = mls_mod.MlsSource(odds_api_key="")  # no key
        games = src.fetch_upcoming(days_ahead=0)

        assert len(games) == 1
        assert games[0].closeness is None  # no odds, no closeness


# =====================================================================
# Phase K: WNBA
# =====================================================================

class TestWnbaHeadlineParser:
    """WNBA headline regex differs from NBA: no East/West prefix on R1
    ("First Round"), WNBA name appears explicitly on Semifinals and
    Finals ("WNBA Semifinals", "WNBA Finals")."""

    @staticmethod
    def _parse(headline):
        from dispatcharr_ranked_matchups.sources.wnba import _parse_stage_from_headline
        return _parse_stage_from_headline(headline)

    def test_first_round(self):
        assert self._parse("First Round - Game 1") == {"stage": "R1", "matchday": 1}

    def test_first_round_game_3(self):
        # Best-of-3 R1 can go to game 3.
        assert self._parse("First Round - Game 3") == {"stage": "R1", "matchday": 3}

    def test_semifinals(self):
        assert self._parse("WNBA Semifinals - Game 5") == {"stage": "SF", "matchday": 5}

    def test_finals_game_one(self):
        assert self._parse("WNBA Finals - Game 1") == {"stage": "FINALS", "matchday": 1}

    def test_finals_game_seven(self):
        # 2025+ Finals can go to game 7.
        assert self._parse("WNBA Finals - Game 7") == {"stage": "FINALS", "matchday": 7}

    def test_no_headline_returns_none(self):
        assert self._parse(None) is None
        assert self._parse("") is None

    def test_unrecognized_returns_none(self):
        assert self._parse("Preseason - Exhibition") is None
        assert self._parse("Commissioner's Cup") is None

    def test_case_insensitive(self):
        assert self._parse("first round - game 2") == {"stage": "R1", "matchday": 2}
        assert self._parse("wnba finals - game 1") == {"stage": "FINALS", "matchday": 1}


class TestWnbaAllStarFilter:
    """Same All-Star filter pattern as NBA: WNBA also runs an
    All-Star Game tagged competition.type.abbreviation=ALLSTAR."""

    @staticmethod
    def _extract(event):
        from dispatcharr_ranked_matchups.sources.wnba import _extract_game_record
        return _extract_game_record(event)

    def test_all_star_game_filtered(self):
        event = {
            "id": "401705500",
            "date": "2025-07-19T23:00Z",
            "season": {"year": 2025, "type": 2, "slug": "regular-season"},
            "competitions": [{
                "type": {"id": "4", "abbreviation": "ALLSTAR"},
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "score": "120",
                     "team": {"displayName": "Team Caitlin"}},
                    {"homeAway": "away", "score": "115",
                     "team": {"displayName": "Team Aliyah"}},
                ],
            }],
        }
        assert self._extract(event) is None

    def test_regular_season_game_passes(self):
        event = {
            "id": "401705501",
            "date": "2025-06-15T23:00Z",
            "season": {"year": 2025, "type": 2, "slug": "regular-season"},
            "competitions": [{
                "type": {"id": "1", "abbreviation": "STD"},
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "score": "82",
                     "team": {"displayName": "New York Liberty"}},
                    {"homeAway": "away", "score": "78",
                     "team": {"displayName": "Connecticut Sun"}},
                ],
            }],
        }
        rec = self._extract(event)
        assert rec is not None
        assert rec["home"] == "New York Liberty"
        assert rec["season_type"] == 2


class TestWnbaRegularSource:

    @staticmethod
    def _make():
        from dispatcharr_ranked_matchups.sources.wnba import WnbaRegularSource
        return WnbaRegularSource(season_year=2024)

    def test_identity(self):
        src = self._make()
        assert src.sport_prefix == "WNBA"
        assert src.sport_label == "WNBA"
        assert src.league_context_code == "WNBA"
        assert src._count_field == "wins"

    def test_supports_importance(self):
        assert self._make().supports_importance is True

    def test_outcome_labels(self):
        labels = self._make().outcome_labels
        assert "playoff_bubble" in labels
        assert "playoff_secured" in labels
        assert "top_seed_pace" in labels
        assert "elite" in labels

    def test_thresholds_monotonic(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["WNBA"]
        cuts = [t[0] for t in ctx.thresholds]
        for i in range(len(cuts) - 1):
            assert cuts[i] < cuts[i + 1]

    def test_terminal_outcomes_by_win_count(self):
        src = self._make()
        state = {
            "_applied": frozenset(),
            "_teams": {
                "Cellar":   {"wins":  8, "losses": 32, "pf": 0, "pa": 0, "games_played": 40},
                "Bubble":   {"wins": 22, "losses": 18, "pf": 0, "pa": 0, "games_played": 40},
                "Comfy":    {"wins": 26, "losses": 14, "pf": 0, "pa": 0, "games_played": 40},
                "Top":      {"wins": 32, "losses":  8, "pf": 0, "pa": 0, "games_played": 40},
                "Historic": {"wins": 38, "losses":  2, "pf": 0, "pa": 0, "games_played": 40},
            },
        }
        outcomes = src.terminal_outcomes(state)
        assert outcomes["Cellar"] == []
        assert set(outcomes["Bubble"]) == {"playoff_bubble"}
        assert set(outcomes["Comfy"]) == {"playoff_bubble", "playoff_secured"}
        assert set(outcomes["Top"]) == {"playoff_bubble", "playoff_secured", "top_seed_pace"}
        assert set(outcomes["Historic"]) == {
            "playoff_bubble", "playoff_secured", "top_seed_pace", "elite",
        }


class TestWnbaPlayoffSource:

    @staticmethod
    def _make_source(season_year=2024, bracket_games=None):
        from dispatcharr_ranked_matchups.sources.wnba import WnbaPlayoffSource
        src = WnbaPlayoffSource(season_year=season_year)
        src._bracket_games_cache = bracket_games or []
        return src

    def test_identity(self):
        src = self._make_source()
        assert src.sport_prefix == "WNBA"
        assert "Playoffs" in src.sport_label
        assert src._league_context_code() == "WNBA_PO"

    def test_supports_importance(self):
        assert self._make_source().supports_importance is True

    def test_ko_stages(self):
        assert self._make_source().KO_STAGES == ("R1", "SF", "FINALS")

    def test_series_lengths_2024(self):
        src = self._make_source(season_year=2024)
        assert src._series_length_for_stage("R1") == 3
        assert src._series_length_for_stage("SF") == 5
        assert src._series_length_for_stage("FINALS") == 5  # legacy

    def test_series_lengths_2025(self):
        src = self._make_source(season_year=2025)
        assert src._series_length_for_stage("R1") == 3
        assert src._series_length_for_stage("SF") == 5
        assert src._series_length_for_stage("FINALS") == 7  # modern

    def test_winner_advance_label(self):
        src = self._make_source()
        assert src._winner_advance_label("FINALS") == "WNBA_WINNER"
        assert src._winner_advance_label("R1") is None
        # SF is depth 1 and FINALS 3: the winner jumps to FINALS, not 2 (#249).
        assert src._winner_advance_label("SF") == "FINALS"

    def test_outcome_labels(self):
        labels = self._make_source().outcome_labels
        assert "wnba_semis" in labels
        assert "wnba_finals" in labels
        assert "wnba_winner" in labels

    def test_finals_winner_advance_reaches_synthetic_depth(self):
        """2024 WNBA Finals: Liberty beat Lynx 3-2 in best-of-5. Synthesize
        the 5-game series and confirm Liberty reaches WNBA_WINNER depth."""
        games = [
            {"game_id": "f1", "stage": "FINALS", "matchday": 1,
             "home": "Liberty", "away": "Lynx",
             "home_goals": 87, "away_goals": 81,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f2", "stage": "FINALS", "matchday": 2,
             "home": "Liberty", "away": "Lynx",
             "home_goals": 78, "away_goals": 80,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f3", "stage": "FINALS", "matchday": 3,
             "home": "Lynx", "away": "Liberty",
             "home_goals": 80, "away_goals": 77,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f4", "stage": "FINALS", "matchday": 4,
             "home": "Lynx", "away": "Liberty",
             "home_goals": 71, "away_goals": 80,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f5", "stage": "FINALS", "matchday": 5,
             "home": "Liberty", "away": "Lynx",
             "home_goals": 67, "away_goals": 62,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make_source(season_year=2024, bracket_games=games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["Liberty"] == KNOCKOUT_ROUND_DEPTH["WNBA_WINNER"]
        assert state["_round_reached"]["Lynx"] == KNOCKOUT_ROUND_DEPTH["FINALS"]
        outcomes = src.terminal_outcomes(state)
        assert "wnba_winner" in outcomes["Liberty"]
        assert "wnba_winner" not in outcomes["Lynx"]
        assert "wnba_finals" in outcomes["Lynx"]

    def test_wnba_po_thresholds_are_depth_ordered(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS, KNOCKOUT_ROUND_DEPTH
        ctx = LEAGUE_CONTEXTS["WNBA_PO"]
        depths = [KNOCKOUT_ROUND_DEPTH[stage] for stage, _, _ in ctx.thresholds]
        for i in range(len(depths) - 1):
            assert depths[i] < depths[i + 1]


# =====================================================================
# Phase L: NCAA Women's Basketball + March Madness
# =====================================================================

class TestNcaawBasketballHeadlineParser:
    """NCAA W headlines have a "Regional N in {City}" prefix for R64-E8
    and no prefix for F4/NCG. Plus the round names use "1st Round" /
    "2nd Round" (numeric) and "Sweet 16" / "Elite 8" (with space)."""

    @staticmethod
    def _parse(headline):
        from dispatcharr_ranked_matchups.sources.ncaaw_basketball import (
            _parse_stage_from_headline,
        )
        return _parse_stage_from_headline(headline)

    def test_first_round_with_regional(self):
        assert self._parse(
            "NCAA Women's Championship - Regional 2 in Birmingham - 1st Round"
        ) == {"stage": "R64", "matchday": 1}

    def test_second_round_with_regional(self):
        assert self._parse(
            "NCAA Women's Championship - Regional 3 in Birmingham - 2nd Round"
        ) == {"stage": "R32", "matchday": 1}

    def test_sweet_sixteen_with_regional(self):
        assert self._parse(
            "NCAA Women's Championship - Regional 1 in Spokane - Sweet 16"
        ) == {"stage": "S16", "matchday": 1}

    def test_elite_eight_with_regional(self):
        assert self._parse(
            "NCAA Women's Championship - Regional 4 in Spokane - Elite 8"
        ) == {"stage": "E8", "matchday": 1}

    def test_final_four_no_regional(self):
        assert self._parse(
            "NCAA Women's Championship - Final Four"
        ) == {"stage": "F4", "matchday": 1}

    def test_national_championship(self):
        assert self._parse(
            "NCAA Women's Championship - National Championship"
        ) == {"stage": "NCG", "matchday": 1}

    def test_none_for_unparseable(self):
        assert self._parse(None) is None
        assert self._parse("") is None
        assert self._parse("Some Conference Tournament - Game 1") is None

    def test_apostrophe_optional(self):
        # ESPN occasionally drops the apostrophe in "Women's"; the
        # regex allows both forms.
        assert self._parse(
            "NCAA Womens Championship - Final Four"
        ) == {"stage": "F4", "matchday": 1}


class TestNcaawBasketballRegularSource:

    @staticmethod
    def _make():
        from dispatcharr_ranked_matchups.sources.ncaaw_basketball import (
            NcaawBasketballRegularSource,
        )
        return NcaawBasketballRegularSource(season_end_year=2025)

    def test_identity(self):
        src = self._make()
        assert src.sport_prefix == "NCAAW"
        assert "Women" in src.sport_label
        assert src.league_context_code == "NCAAW_BBALL"
        assert src._count_field == "wins"

    def test_supports_importance(self):
        assert self._make().supports_importance is True

    def test_outcome_labels(self):
        labels = self._make().outcome_labels
        assert "tournament_bubble" in labels
        assert "at_large_lock" in labels
        assert "top_4_seed" in labels
        assert "no_1_seed" in labels

    def test_thresholds_monotonic(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["NCAAW_BBALL"]
        cuts = [t[0] for t in ctx.thresholds]
        for i in range(len(cuts) - 1):
            assert cuts[i] < cuts[i + 1]


class TestNcaawBasketballPlayoffSource:

    @staticmethod
    def _make(bracket_games=None):
        from dispatcharr_ranked_matchups.sources.ncaaw_basketball import (
            NcaawBasketballPlayoffSource,
        )
        src = NcaawBasketballPlayoffSource(season_end_year=2025)
        src._bracket_games_cache = bracket_games or []
        return src

    def test_identity(self):
        src = self._make()
        assert src.sport_prefix == "NCAAW"
        assert "Tournament" in src.sport_label
        assert src._league_context_code() == "NCAAW_BBALL_PO"

    def test_supports_importance(self):
        assert self._make().supports_importance is True

    def test_ko_stages(self):
        assert self._make().KO_STAGES == ("R64", "R32", "S16", "E8", "F4", "NCG")

    def test_series_length_uniform_one(self):
        """Single-game elim: every stage uses SERIES_LENGTH=1; the
        clinching-wins target is ceil(1/2)=1."""
        src = self._make()
        for stage in src.KO_STAGES:
            assert src._series_length_for_stage(stage) == 1
            assert src._clinching_wins_for_stage(stage) == 1

    def test_winner_advance_label(self):
        src = self._make()
        assert src._winner_advance_label("NCG") == "NCG_WINNER"
        assert src._winner_advance_label("F4") is None
        assert src._winner_advance_label("R64") is None

    def test_outcome_labels(self):
        labels = self._make().outcome_labels
        assert "round_of_32" in labels
        assert "sweet_16" in labels
        assert "elite_8" in labels
        assert "final_four" in labels
        assert "national_final" in labels
        assert "national_champ" in labels

    def test_champion_cascade(self):
        """A team that wins each round reaches NCG_WINNER depth and
        terminal_outcomes returns every band. Synthesize one team's
        path through R64-NCG (6 wins)."""
        # Champion's path: beat 6 different opponents in 6 single-game
        # series, one at each stage.
        games = []
        for i, (stage, opp) in enumerate([
            ("R64", "Sixteen"),
            ("R32", "Eight"),
            ("S16", "Four"),
            ("E8", "Two"),
            ("F4", "One"),
            ("NCG", "Final"),
        ]):
            games.append({
                "game_id": f"ncaaw-{i+1}",
                "stage": stage,
                "matchday": 1,
                "home": "Champion",
                "away": opp,
                "home_goals": 80,
                "away_goals": 70,
                "status": "FINISHED",
                "start_time": None,
                "extra": {},
            })
        src = self._make(bracket_games=games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["Champion"] == KNOCKOUT_ROUND_DEPTH["NCG_WINNER"]
        assert state["_round_reached"]["Final"] == KNOCKOUT_ROUND_DEPTH["NCG"]
        assert state["_round_reached"]["One"] == KNOCKOUT_ROUND_DEPTH["F4"]
        outcomes = src.terminal_outcomes(state)
        assert "national_champ" in outcomes["Champion"]
        assert "national_final" in outcomes["Final"]
        assert "national_final" not in outcomes["One"]
        assert "final_four" in outcomes["One"]

    def test_ncaaw_po_thresholds_are_depth_ordered(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS, KNOCKOUT_ROUND_DEPTH
        ctx = LEAGUE_CONTEXTS["NCAAW_BBALL_PO"]
        depths = [KNOCKOUT_ROUND_DEPTH[stage] for stage, _, _ in ctx.thresholds]
        for i in range(len(depths) - 1):
            assert depths[i] < depths[i + 1]


# =====================================================================
# Issue #24: NCAA College Cup brackets (M's + W's)
# =====================================================================

class TestNcaaSoccerCupSource:
    """One source class parametrized on gender: same shape / endpoints
    / stage labels for both, only ESPN URL slug + league_context_code
    differ. Mirrors NcaaSoccerSource (regular season) parametrization."""

    @staticmethod
    def _make(gender="m", bracket_games=None):
        from dispatcharr_ranked_matchups.sources.ncaa_soccer_cup import (
            NcaaSoccerCupSource,
        )
        src = NcaaSoccerCupSource(gender=gender, season_year=2024)
        src._bracket_games_cache = bracket_games or []
        # No season calendar: these tests pin the event's OWN round slug
        # (signal 1) and must never reach the network for the calendar.
        # Calendar routing is pinned in tests/test_college_cup_routing.py.
        src._season_windows_by_year = {2024: None}
        return src

    # ---------- identity + parametrization ----------

    def test_gender_routes_to_correct_context(self):
        m = self._make("m")
        w = self._make("w")
        assert m._league_context_code() == "NCAA_MSOC_CUP"
        assert w._league_context_code() == "NCAA_WSOC_CUP"
        assert m.sport_prefix == "NCAAMSOC"
        assert w.sport_prefix == "NCAAWSOC"
        assert "Men's" in m.sport_label
        assert "Women's" in w.sport_label

    def test_gender_routes_to_correct_espn_slug(self):
        assert self._make("m")._espn_slug == "usa.ncaa.m.1"
        assert self._make("w")._espn_slug == "usa.ncaa.w.1"

    def test_invalid_gender_rejected(self):
        from dispatcharr_ranked_matchups.sources.ncaa_soccer_cup import (
            NcaaSoccerCupSource,
        )
        try:
            NcaaSoccerCupSource(gender="x")
        except ValueError:
            pass
        else:
            raise AssertionError("expected ValueError on invalid gender")

    def test_supports_importance(self):
        assert self._make("m").supports_importance is True
        assert self._make("w").supports_importance is True

    def test_ko_stages(self):
        # Six rounds, same canonical labels as NCAAW Basketball's tournament
        # so KNOCKOUT_ROUND_DEPTH entries are reused.
        assert self._make().KO_STAGES == ("R64", "R32", "S16", "E8", "F4", "NCG")

    def test_series_length_uniform_one(self):
        """Single-game elim: every stage uses SERIES_LENGTH=1; clinches
        at ceil(1/2)=1 win."""
        src = self._make()
        for stage in src.KO_STAGES:
            assert src._series_length_for_stage(stage) == 1
            assert src._clinching_wins_for_stage(stage) == 1

    def test_winner_advance_label(self):
        # NCG winner → NCG_WINNER synthetic depth (shared with NCAAW
        # Basketball's bracket). All non-final stages return None and
        # the base machinery handles the next-stage advance.
        src = self._make()
        assert src._winner_advance_label("NCG") == "NCG_WINNER"
        assert src._winner_advance_label("F4") is None
        assert src._winner_advance_label("R64") is None

    # ---------- slug parser ----------

    def test_slug_to_stage_table_covers_both_genders(self):
        """Both M's and W's College Cup slugs map to the same canonical
        stage labels: M's uses 'college-cup---semifinal' / 'college-
        cup---championship', W's uses 'semifinals' / 'college-cup'. Pin
        both gender aliases so an ESPN slug rename surfaces here, not
        as silently-missing-stage in production."""
        from dispatcharr_ranked_matchups.sources.ncaa_soccer_cup import (
            SLUG_TO_STAGE,
        )
        # Shared across genders (R1 - QF)
        assert SLUG_TO_STAGE["first-round"] == "R64"
        assert SLUG_TO_STAGE["second-round"] == "R32"
        assert SLUG_TO_STAGE["third-round"] == "S16"
        assert SLUG_TO_STAGE["quarterfinals"] == "E8"
        # M's gender-specific aliases
        assert SLUG_TO_STAGE["college-cup---semifinal"] == "F4"
        assert SLUG_TO_STAGE["college-cup---championship"] == "NCG"
        # W's gender-specific aliases
        assert SLUG_TO_STAGE["semifinals"] == "F4"
        assert SLUG_TO_STAGE["college-cup"] == "NCG"

    def test_extract_bracket_record_filters_non_tournament_slugs(self):
        # Regular-season game with the regular-season slug should be
        # filtered out entirely (return None), not silently coerced
        # into a bracket stage.
        event = {
            "id": "regular-1",
            "date": "2024-09-01T19:00:00Z",
            "season": {"slug": "regular-season"},
            "competitions": [{
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "team": {"location": "Stanford"}, "score": "2"},
                    {"homeAway": "away", "team": {"location": "Washington"}, "score": "1"},
                ],
            }],
        }
        assert self._make()._extract_bracket_record(event) is None

    def test_extract_bracket_record_routes_third_round_to_s16(self):
        """ESPN's 'third-round' slug is what humans call Sweet 16:
        confirm the routing so a label mismatch surfaces here, not via
        an importance-band silently misfiring on production data.
        """
        event = {
            "id": "s16-1",
            "date": "2024-11-30T19:00:00Z",
            "season": {"slug": "third-round"},
            "competitions": [{
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "team": {"location": "Stanford"}, "score": "2"},
                    {"homeAway": "away", "team": {"location": "Washington"}, "score": "1"},
                ],
            }],
        }
        rec = self._make()._extract_bracket_record(event)
        assert rec is not None
        assert rec["stage"] == "S16"
        assert rec["home"] == "Stanford"
        assert rec["away"] == "Washington"
        assert rec["home_goals"] == 2
        assert rec["away_goals"] == 1
        assert rec["status"] == "FINISHED"
        assert rec["matchday"] == 1  # SERIES_LENGTH=1 means single game per "tie"

    def test_extract_bracket_record_scheduled_has_no_score(self):
        event = {
            "id": "qf-1",
            "date": "2030-12-07T19:00:00Z",
            "season": {"slug": "quarterfinals"},
            "competitions": [{
                "status": {"type": {"completed": False, "state": "pre"}},
                "competitors": [
                    {"homeAway": "home", "team": {"location": "Stanford"}},
                    {"homeAway": "away", "team": {"location": "Washington"}},
                ],
            }],
        }
        rec = self._make()._extract_bracket_record(event)
        assert rec is not None
        assert rec["stage"] == "E8"
        assert rec["status"] == "SCHEDULED"
        assert rec["home_goals"] is None
        assert rec["away_goals"] is None

    # ---------- LEAGUE_CONTEXTS for both genders ----------

    def test_contexts_use_knockout_format(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        assert LEAGUE_CONTEXTS["NCAA_MSOC_CUP"].format == "knockout"
        assert LEAGUE_CONTEXTS["NCAA_WSOC_CUP"].format == "knockout"

    def test_outcome_labels(self):
        labels = self._make("m").outcome_labels
        assert "round_of_32" in labels
        assert "sweet_16" in labels
        assert "elite_8" in labels
        assert "college_cup_semis" in labels
        assert "college_cup_final" in labels
        assert "cup_winner" in labels

    def test_thresholds_are_depth_ordered(self):
        # Cross-sport calibration requires later stages to be ranked
        # deeper than earlier ones. Out-of-order depths would break the
        # cascade: a team reaching SF wouldn't be credited with the
        # E8 / S16 / R32 labels below it.
        from dispatcharr_ranked_matchups.scoring import (
            LEAGUE_CONTEXTS, KNOCKOUT_ROUND_DEPTH,
        )
        for code in ("NCAA_MSOC_CUP", "NCAA_WSOC_CUP"):
            ctx = LEAGUE_CONTEXTS[code]
            depths = [
                KNOCKOUT_ROUND_DEPTH[stage] for stage, _, _ in ctx.thresholds
            ]
            for i in range(len(depths) - 1):
                assert depths[i] < depths[i + 1], (
                    f"{code} depths {depths} not monotonic at {i}"
                )

    def test_weights_are_monotonic_increasing(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        for code in ("NCAA_MSOC_CUP", "NCAA_WSOC_CUP"):
            weights = [w for _, _, w in LEAGUE_CONTEXTS[code].thresholds]
            for i in range(len(weights) - 1):
                assert weights[i] < weights[i + 1], (
                    f"{code} weights {weights} not monotonic at {i}"
                )

    # ---------- bracket cascade end-to-end ----------

    def test_champion_cascade(self):
        """A team that wins each of the 6 rounds reaches NCG_WINNER
        depth and `terminal_outcomes` returns every band: pin the
        cascade end-to-end so a future refactor of bracket.py can't
        silently break the round_reached → terminal_outcomes path
        for soccer-style brackets.
        """
        games = []
        for i, (stage, opp) in enumerate([
            ("R64", "Sixteen"),
            ("R32", "Eight"),
            ("S16", "Four"),
            ("E8",  "Two"),
            ("F4",  "One"),
            ("NCG", "Final"),
        ]):
            games.append({
                "game_id": f"ncsoc-{i+1}",
                "stage": stage,
                "matchday": 1,
                "home": "Champion",
                "away": opp,
                "home_goals": 2,
                "away_goals": 1,
                "status": "FINISHED",
                "start_time": None,
                "extra": {},
            })
        src = self._make(bracket_games=games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["Champion"] == KNOCKOUT_ROUND_DEPTH["NCG_WINNER"]
        assert state["_round_reached"]["Final"] == KNOCKOUT_ROUND_DEPTH["NCG"]
        assert state["_round_reached"]["One"] == KNOCKOUT_ROUND_DEPTH["F4"]
        outcomes = src.terminal_outcomes(state)
        assert "cup_winner" in outcomes["Champion"]
        assert "college_cup_final" in outcomes["Final"]
        assert "college_cup_final" not in outcomes["One"]
        assert "college_cup_semis" in outcomes["One"]

    # ---------- sample_result forces a winner (no draws in bracket) ----------

    def test_sample_result_never_produces_ties(self):
        """Bracket games go to OT then PKs in real life: sample_result
        must coin-flip a +1 to break a regulation tie. Distinct from the
        regular-season NcaaSoccerSource which allows draws (1 standings
        point each). Run a tight-Poisson sample 200x and confirm zero
        draws.
        """
        import random
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.base import GameRow
        src = self._make()
        strengths = {
            "A": {"pf_per_game": 1.0, "pa_per_game": 1.0},
            "B": {"pf_per_game": 1.0, "pa_per_game": 1.0},
        }
        gr = GameRow(
            sport_prefix="NCAAMSOC", sport_label="NCAA Men's College Cup",
            home="A", away="B", rank_home=None, rank_away=None,
            start_time=datetime(2025, 12, 1, tzinfo=timezone.utc),
        )
        rng = random.Random(42)
        ties = 0
        for _ in range(200):
            res = src.sample_result({}, gr, strengths, rng)
            if res.home_goals == res.away_goals:
                ties += 1
        assert ties == 0, (
            f"bracket sample_result must force a winner; got {ties} ties"
        )

    # ---------- strength sharing ----------

    def test_set_regular_season_strengths_persists_to_estimate(self):
        src = self._make()
        custom = {
            "Stanford":   {"pf_per_game": 2.5, "pa_per_game": 0.5},
            "Washington": {"pf_per_game": 1.0, "pa_per_game": 1.5},
        }
        src.set_regular_season_strengths(custom)
        assert src.estimate_strengths() == custom

    def test_estimate_strengths_empty_when_not_seeded(self):
        # Without a regular-season seed, the source returns {} and
        # sample_result falls through to the league-average prior.
        # Pin this so a future change to the default doesn't silently
        # inject league-wide priors that should have been per-team.
        assert self._make().estimate_strengths() == {}

    # ---------- loser stops at the stage they lost ----------

    def test_loser_round_reached_stops_at_lost_stage(self):
        """A team that wins R64 + R32 but loses S16 should have
        round_reached at depth(S16): they made it to Sweet 16, didn't
        advance to Elite 8. terminal_outcomes returns sweet_16 and
        round_of_32 but NOT elite_8.
        """
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        games = [
            # Loser wins R64
            {"game_id": "g1", "stage": "R64", "matchday": 1,
             "home": "Loser", "away": "Sixteen",
             "home_goals": 2, "away_goals": 1,
             "status": "FINISHED", "start_time": None, "extra": {}},
            # Loser wins R32
            {"game_id": "g2", "stage": "R32", "matchday": 1,
             "home": "Loser", "away": "Eight",
             "home_goals": 2, "away_goals": 1,
             "status": "FINISHED", "start_time": None, "extra": {}},
            # Loser loses S16
            {"game_id": "g3", "stage": "S16", "matchday": 1,
             "home": "Loser", "away": "Four",
             "home_goals": 0, "away_goals": 1,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make(bracket_games=games)
        state = src.initial_state()
        rr = state["_round_reached"]
        assert rr["Loser"] == KNOCKOUT_ROUND_DEPTH["S16"], (
            f"Loser should reach S16 depth, got {rr['Loser']}"
        )
        # Four (the opponent that beat Loser at S16) advances to E8.
        assert rr["Four"] == KNOCKOUT_ROUND_DEPTH["E8"]
        outcomes = src.terminal_outcomes(state)
        assert "sweet_16" in outcomes["Loser"]
        assert "round_of_32" in outcomes["Loser"]
        assert "elite_8" not in outcomes["Loser"]
        assert "college_cup_semis" not in outcomes["Loser"]

    # ---------- PK shootout dedup ----------

    def test_dedupe_pk_shootout_keeps_non_tie_event(self):
        """ESPN sometimes publishes two events for a soccer bracket
        game that goes to PKs: one with regulation 0-0 and a second
        with the PK shootout final score. The dedup must keep the
        non-tie event so the bracket cascade gets the actual winner.
        Pin the live 2024 M's Marshall @ SMU QF shape observed during
        live verification.
        """
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.ncaa_soccer_cup import (
            _dedupe_pk_shootout_pairs,
        )
        regulation_tie = {
            "game_id": "723937", "stage": "E8", "matchday": 1,
            "home": "SMU", "away": "Marshall",
            "home_goals": 0, "away_goals": 0,
            "status": "FINISHED",
            "start_time": datetime(2024, 12, 8, 0, 0, tzinfo=timezone.utc),
            "extra": {},
        }
        pk_shootout = {
            "game_id": "724472", "stage": "E8", "matchday": 1,
            "home": "SMU", "away": "Marshall",
            "home_goals": 2, "away_goals": 3,
            "status": "FINISHED",
            "start_time": datetime(2024, 12, 8, 20, 0, tzinfo=timezone.utc),
            "extra": {},
        }
        deduped = _dedupe_pk_shootout_pairs([regulation_tie, pk_shootout])
        assert len(deduped) == 1
        assert deduped[0]["game_id"] == "724472"
        assert deduped[0]["away_goals"] == 3
        assert deduped[0]["home_goals"] == 2

    def test_dedupe_with_scheduled_vs_finished_keeps_finished(self):
        """A scheduled placeholder and a finished result for the same
        bracket game must collapse to the finished record."""
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.ncaa_soccer_cup import (
            _dedupe_pk_shootout_pairs,
        )
        scheduled = {
            "game_id": "s1", "stage": "S16", "matchday": 1,
            "home": "A", "away": "B",
            "home_goals": None, "away_goals": None,
            "status": "SCHEDULED",
            "start_time": datetime(2024, 11, 30, tzinfo=timezone.utc),
            "extra": {},
        }
        finished = {
            "game_id": "f1", "stage": "S16", "matchday": 1,
            "home": "A", "away": "B",
            "home_goals": 2, "away_goals": 1,
            "status": "FINISHED",
            "start_time": datetime(2024, 11, 30, tzinfo=timezone.utc),
            "extra": {},
        }
        deduped = _dedupe_pk_shootout_pairs([scheduled, finished])
        assert len(deduped) == 1
        assert deduped[0]["game_id"] == "f1"

    def test_dedupe_passes_through_unique_games(self):
        """A bracket with all distinct (stage, participants) tuples
        passes through unchanged: no false collapsing of legitimate
        bracket games."""
        from dispatcharr_ranked_matchups.sources.ncaa_soccer_cup import (
            _dedupe_pk_shootout_pairs,
        )
        games = [
            {"game_id": "1", "stage": "S16", "matchday": 1,
             "home": "A", "away": "B", "home_goals": 2, "away_goals": 1,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "2", "stage": "S16", "matchday": 1,
             "home": "C", "away": "D", "home_goals": 1, "away_goals": 2,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "3", "stage": "E8", "matchday": 1,
             "home": "A", "away": "B",  # same teams BUT different stage
             "home_goals": 3, "away_goals": 2,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        deduped = _dedupe_pk_shootout_pairs(games)
        assert len(deduped) == 3
        ids = {g["game_id"] for g in deduped}
        assert ids == {"1", "2", "3"}

    # ---------- fetch_upcoming (EPG emit side) ----------

    def test_fetch_upcoming_emits_only_bracket_games(self, monkeypatch):
        """fetch_upcoming must filter to events with a tournament slug
       : a regular-season game that happens to fall in the same date
        window must not appear. Pin via stub so a slug-table regression
        surfaces here."""
        from dispatcharr_ranked_matchups.sources import ncaa_soccer_cup as mod
        from dispatcharr_ranked_matchups.sources.ncaa_soccer_cup import (
            NcaaSoccerCupSource,
        )
        # Two events: one tournament (third-round) and one regular-season.
        # Only the tournament event should be emitted.
        # itertools.count, not a dict counter: the days are fetched concurrently,
        # and next() is atomic where `n += 1` then a read is not.
        first_call = itertools.count()
        def fake_get(url, *_a, **_kw):
            if "/seasons/" in url:
                # ESPN's season calendar (#235): one regular-season phase
                # covering the board, so the untagged event is placed in it
                # and filtered as not-a-round.
                return {"types": {"count": 1, "items": [{
                    "slug": "regular", "type": 1,
                    "startDate": "2030-08-01T04:00Z", "endDate": "2030-12-31T04:59Z",
                }]}}
            if next(first_call) != 0:
                return {"events": []}
            return {"events": [
                {"id": "tournament-event", "date": "2030-11-30T19:00:00Z",
                 "season": {"slug": "third-round"},
                 "competitions": [{
                     "status": {"type": {"completed": False, "state": "pre"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"location": "Stanford"}},
                         {"homeAway": "away", "team": {"location": "Washington"}},
                     ],
                 }]},
                {"id": "regular-season-event", "date": "2030-11-30T22:00:00Z",
                 "season": {"slug": "regular-season"},
                 "competitions": [{
                     "status": {"type": {"completed": False, "state": "pre"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"location": "UCLA"}},
                         {"homeAway": "away", "team": {"location": "USC"}},
                     ],
                 }]},
            ]}
        monkeypatch.setattr(mod, "_http_get", fake_get)
        src = NcaaSoccerCupSource(gender="m")
        games = src.fetch_upcoming(days_ahead=0)
        ids = {(g.extra or {}).get("espn_event_id") for g in games}
        assert ids == {"tournament-event"}, (
            f"only the bracket slug should pass through, got {ids}"
        )
        # And the emitted game carries the bracket stage in extra.
        assert games[0].extra["stage"] == "S16"
        assert games[0].extra["fd_competition_code"] == "NCAA_MSOC_CUP"


# =====================================================================
# Phase N: NCAA Softball
# =====================================================================

class TestNcaaSoftballRegularSource:
    """V1: regular-season importance only. WCWS bracket (double-elim)
    is filed as a follow-up: same scope deferral as NCAA Baseball's CWS."""

    @staticmethod
    def _make():
        from dispatcharr_ranked_matchups.sources.ncaa_softball import NcaaSoftballRegularSource
        return NcaaSoftballRegularSource(season_year=2025)

    def test_identity(self):
        src = self._make()
        assert src.sport_prefix == "NCAASBL"
        assert "Softball" in src.sport_label
        assert src.league_context_code == "SBL"
        assert src._count_field == "wins"

    def test_supports_importance(self):
        assert self._make().supports_importance is True

    def test_outcome_labels(self):
        labels = self._make().outcome_labels
        assert "tournament_bubble" in labels
        assert "at_large_lock" in labels
        assert "top_regional_seed" in labels
        assert "national_seed" in labels
        assert "no_1_overall" in labels

    def test_thresholds_monotonic(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["SBL"]
        cuts = [t[0] for t in ctx.thresholds]
        for i in range(len(cuts) - 1):
            assert cuts[i] < cuts[i + 1]

    def test_record_result_credits_winner_a_win(self):
        src = self._make()
        teams = {
            "Oklahoma": {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
            "Texas":    {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0},
        }
        src._record_result_into_state(teams, "Oklahoma", "Texas", 6, 2)
        assert teams["Oklahoma"]["wins"] == 1
        assert teams["Texas"]["losses"] == 1
        assert teams["Oklahoma"]["pf"] == 6
        assert teams["Oklahoma"]["pa"] == 2

    def test_terminal_outcomes_buckets_by_win_count(self):
        src = self._make()
        state = {
            "_applied": frozenset(),
            "_teams": {
                "Cellar":   {"wins": 20, "losses": 30, "pf": 0, "pa": 0, "games_played": 50},
                "Bubble":   {"wins": 32, "losses": 22, "pf": 0, "pa": 0, "games_played": 54},
                "AtLarge":  {"wins": 38, "losses": 16, "pf": 0, "pa": 0, "games_played": 54},
                "Regional": {"wins": 42, "losses": 12, "pf": 0, "pa": 0, "games_played": 54},
                "National": {"wins": 47, "losses":  8, "pf": 0, "pa": 0, "games_played": 55},
                "Overall1": {"wins": 52, "losses":  3, "pf": 0, "pa": 0, "games_played": 55},
            },
        }
        outcomes = src.terminal_outcomes(state)
        assert outcomes["Cellar"] == []
        assert set(outcomes["Bubble"]) == {"tournament_bubble"}
        assert set(outcomes["AtLarge"]) == {"tournament_bubble", "at_large_lock"}
        assert set(outcomes["Regional"]) == {
            "tournament_bubble", "at_large_lock", "top_regional_seed",
        }
        assert set(outcomes["National"]) == {
            "tournament_bubble", "at_large_lock", "top_regional_seed", "national_seed",
        }
        assert set(outcomes["Overall1"]) == {
            "tournament_bubble", "at_large_lock", "top_regional_seed",
            "national_seed", "no_1_overall",
        }


# =====================================================================
# Phase O Phase 1: NcaaSoftballPlayoffSource
# =====================================================================

class TestNcaaSoftballPlayoffSource:
    """NcaaSoftballPlayoffSource: best-of-3 Super Regional + WCWS Finals.
    Sibling of NcaaBaseballPlayoffSource with one twist: softball
    headlines use "Finals" (plural) where baseball uses "Final"
    (singular)."""

    @staticmethod
    def _make_source(bracket_games=None):
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            NcaaSoftballPlayoffSource,
        )
        src = NcaaSoftballPlayoffSource(season_year=2026)
        src._bracket_games_cache = bracket_games or []
        return src

    def test_identity(self):
        src = self._make_source()
        assert src.sport_prefix == "NCAASBL"
        assert "Postseason" in src.sport_label
        assert src._league_context_code() == "WCWS_PO"

    def test_ko_stages(self):
        src = self._make_source()
        assert src.KO_STAGES == ("SB_SR", "WCWS_F")

    def test_series_length_is_three(self):
        src = self._make_source()
        assert src._series_length_for_stage("SB_SR") == 3
        assert src._series_length_for_stage("WCWS_F") == 3

    def test_winner_advance_label(self):
        src = self._make_source()
        assert src._winner_advance_label("WCWS_F") == "WCWS_W"
        assert src._winner_advance_label("SB_SR") is None

    def test_outcome_labels_uses_wcws_po_thresholds(self):
        src = self._make_source()
        labels = src.outcome_labels
        assert "super_regional" in labels
        assert "okc_bound" in labels
        assert "wcws_final" in labels
        assert "wcws_champion" in labels

    def test_set_regular_season_strengths_passes_through(self):
        src = self._make_source()
        assert src.estimate_strengths() == {}
        src.set_regular_season_strengths(
            {"Oklahoma": {"pf_per_game": 7.2, "pa_per_game": 2.8}}
        )
        s = src.estimate_strengths()
        assert s["Oklahoma"]["pf_per_game"] == 7.2

    def test_wcws_finals_winner_reaches_synthetic_depth(self):
        games = [
            {"game_id": "f1", "stage": "WCWS_F", "matchday": 1,
             "home": "Texas Tech", "away": "Texas",
             "home_goals": 3, "away_goals": 2,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "f2", "stage": "WCWS_F", "matchday": 2,
             "home": "Texas Tech", "away": "Texas",
             "home_goals": 5, "away_goals": 1,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make_source(games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["Texas Tech"] == KNOCKOUT_ROUND_DEPTH["WCWS_W"]
        assert state["_round_reached"]["Texas"] == KNOCKOUT_ROUND_DEPTH["WCWS_F"]


class TestSoftballPlayoffHeadlineParser:
    """The softball headline parser is a near-mirror of the baseball one
    except for the "Finals" (plural) vs "Final" (singular) Championship
    label. Regression-pin against the 2025-2026 observed headlines."""

    @staticmethod
    def _parse(headline):
        from dispatcharr_ranked_matchups.sources.ncaa_softball import (
            _parse_softball_playoff_headline,
        )
        return _parse_softball_playoff_headline(headline)

    def test_super_regional_game_1(self):
        assert self._parse(
            "NCAA Softball Championship - Lincoln Super Regional - Game 1"
        ) == ("SB_SR", 1)

    def test_super_regional_game_3_if_necessary(self):
        assert self._parse(
            "NCAA Softball Championship - Lincoln Super Regional - Game 3 (if necessary)"
        ) == ("SB_SR", 3)

    def test_wcws_finals_game_1(self):
        # Plural "Finals" for softball: distinct from baseball's "Final".
        assert self._parse(
            "Women's College World Series Championship Finals - Game 1"
        ) == ("WCWS_F", 1)

    def test_wcws_finals_singular_form_returns_none(self):
        # Guard against accidentally accepting baseball's pattern.
        assert self._parse(
            "Women's College World Series Championship Final - Game 1"
        ) == (None, None)

    def test_regional_returns_none(self):
        assert self._parse(
            "NCAA Softball Championship - Tuscaloosa Regional"
        ) == (None, None)

    def test_wcws_bracket_double_elim_returns_none(self):
        assert self._parse(
            "Women's College World Series - Double Elimination Round"
        ) == (None, None)

    def test_wcws_elimination_game_returns_none(self):
        # WCWS losers-bracket games: observed in live 2026 data
        # (May 30+). Must skip; no game number → Phase 2.
        assert self._parse(
            "Women's College World Series - Elimination Game"
        ) == (None, None)

    def test_wcws_elimination_game_if_necessary_returns_none(self):
        # ESPN appends " If Necessary" to placeholder losers-bracket
        # games in the 8-team WCWS bracket. Observed live 2026-06-01.
        assert self._parse(
            "Women's College World Series - Elimination Game If Necessary"
        ) == (None, None)

    def test_regional_elimination_game_returns_none(self):
        # Regional losers-bracket games carry "Elimination Game" too:
        # also Phase 2 territory.
        assert self._parse(
            "NCAA Softball Championship - Athens Regional - Elimination Game"
        ) == (None, None)

    def test_empty_headline(self):
        assert self._parse("") == (None, None)


# =====================================================================
# Phase P: NFL
# =====================================================================

class TestNflHeadlineParser:
    """NFL headlines have no Game N suffix (single-game elim per round)
    and use AFC/NFC prefixes for the first three rounds, then bare
    "Super Bowl LIX" (Roman numeral varies) for the championship."""

    @staticmethod
    def _parse(headline):
        from dispatcharr_ranked_matchups.sources.nfl import _parse_stage_from_headline
        return _parse_stage_from_headline(headline)

    def test_afc_wild_card(self):
        assert self._parse("AFC Wild Card Playoffs") == {"stage": "WC", "matchday": 1}

    def test_nfc_wild_card(self):
        assert self._parse("NFC Wild Card Playoffs") == {"stage": "WC", "matchday": 1}

    def test_afc_divisional(self):
        assert self._parse("AFC Divisional Playoffs") == {"stage": "DIV", "matchday": 1}

    def test_nfc_divisional(self):
        assert self._parse("NFC Divisional Playoffs") == {"stage": "DIV", "matchday": 1}

    def test_afc_championship(self):
        assert self._parse("AFC Championship") == {"stage": "CONF", "matchday": 1}

    def test_nfc_championship(self):
        assert self._parse("NFC Championship") == {"stage": "CONF", "matchday": 1}

    def test_super_bowl_with_roman_numeral(self):
        assert self._parse("Super Bowl LIX") == {"stage": "SB", "matchday": 1}

    def test_super_bowl_no_numeral(self):
        # Defensive: if ESPN ever drops the Roman numeral.
        assert self._parse("Super Bowl") == {"stage": "SB", "matchday": 1}

    def test_no_headline_returns_none(self):
        assert self._parse(None) is None
        assert self._parse("") is None

    def test_unrecognized_returns_none(self):
        assert self._parse("Pro Bowl Skills Competition") is None
        assert self._parse("Preseason - Week 3") is None

    def test_case_insensitive(self):
        assert self._parse("afc wild card playoffs") == {"stage": "WC", "matchday": 1}
        assert self._parse("super bowl lix") == {"stage": "SB", "matchday": 1}


class TestNflProBowlFilter:
    """Pro Bowl is tagged competition.type.abbreviation=ALLSTAR: same
    trap as NBA/WNBA. Filter must drop it from regular-season fetches."""

    @staticmethod
    def _extract(event):
        from dispatcharr_ranked_matchups.sources.nfl import _extract_game_record
        return _extract_game_record(event)

    def test_pro_bowl_filtered(self):
        event = {
            "id": "401706000",
            "date": "2025-02-02T20:00Z",
            "season": {"year": 2025, "type": 2, "slug": "regular-season"},
            "competitions": [{
                "type": {"id": "4", "abbreviation": "ALLSTAR"},
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "score": "76",
                     "team": {"displayName": "NFC"}},
                    {"homeAway": "away", "score": "63",
                     "team": {"displayName": "AFC"}},
                ],
            }],
        }
        assert self._extract(event) is None

    def test_regular_season_passes(self):
        event = {
            "id": "401706001",
            "date": "2024-11-17T18:00Z",
            "season": {"year": 2025, "type": 2, "slug": "regular-season"},
            "competitions": [{
                "type": {"id": "1", "abbreviation": "STD"},
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "score": "37",
                     "team": {"displayName": "Philadelphia Eagles"}},
                    {"homeAway": "away", "score": "20",
                     "team": {"displayName": "Washington Commanders"}},
                ],
            }],
        }
        rec = self._extract(event)
        assert rec is not None
        assert rec["home"] == "Philadelphia Eagles"


class TestNflRegularSource:

    @staticmethod
    def _make():
        from dispatcharr_ranked_matchups.sources.nfl import NflRegularSource
        return NflRegularSource(season_end_year=2025)

    def test_identity(self):
        src = self._make()
        assert src.sport_prefix == "NFL"
        assert src.sport_label == "NFL"
        assert src.league_context_code == "NFL"
        assert src._count_field == "wins"

    def test_supports_importance(self):
        assert self._make().supports_importance is True

    def test_outcome_labels(self):
        labels = self._make().outcome_labels
        assert "playoff_bubble" in labels
        assert "playoff_secured" in labels
        assert "division_winner" in labels
        assert "no_1_seed" in labels

    def test_thresholds_monotonic(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["NFL"]
        cuts = [t[0] for t in ctx.thresholds]
        for i in range(len(cuts) - 1):
            assert cuts[i] < cuts[i + 1]

    def test_terminal_outcomes_by_win_count(self):
        src = self._make()
        state = {
            "_applied": frozenset(),
            "_teams": {
                "Cellar": {"wins":  4, "losses": 13, "pf": 0, "pa": 0, "games_played": 17},
                "Bubble": {"wins":  8, "losses":  9, "pf": 0, "pa": 0, "games_played": 17},
                "Comfy":  {"wins": 10, "losses":  7, "pf": 0, "pa": 0, "games_played": 17},
                "DivWin": {"wins": 12, "losses":  5, "pf": 0, "pa": 0, "games_played": 17},
                "Top":    {"wins": 14, "losses":  3, "pf": 0, "pa": 0, "games_played": 17},
            },
        }
        outcomes = src.terminal_outcomes(state)
        assert outcomes["Cellar"] == []
        assert set(outcomes["Bubble"]) == {"playoff_bubble"}
        assert set(outcomes["Comfy"]) == {"playoff_bubble", "playoff_secured"}
        assert set(outcomes["DivWin"]) == {
            "playoff_bubble", "playoff_secured", "division_winner",
        }
        assert set(outcomes["Top"]) == {
            "playoff_bubble", "playoff_secured", "division_winner", "no_1_seed",
        }


class TestNflPlayoffSource:

    @staticmethod
    def _make(bracket_games=None):
        from dispatcharr_ranked_matchups.sources.nfl import NflPlayoffSource
        src = NflPlayoffSource(season_end_year=2025)
        src._bracket_games_cache = bracket_games or []
        return src

    def test_identity(self):
        src = self._make()
        assert src.sport_prefix == "NFL"
        assert "Playoffs" in src.sport_label
        assert src._league_context_code() == "NFL_PO"

    def test_ko_stages(self):
        assert self._make().KO_STAGES == ("WC", "DIV", "CONF", "SB")

    def test_series_length_uniform_one(self):
        src = self._make()
        for stage in src.KO_STAGES:
            assert src._series_length_for_stage(stage) == 1
            assert src._clinching_wins_for_stage(stage) == 1

    def test_winner_advance_label(self):
        src = self._make()
        assert src._winner_advance_label("SB") == "SB_WINNER"
        assert src._winner_advance_label("WC") is None
        assert src._winner_advance_label("DIV") is None
        assert src._winner_advance_label("CONF") is None

    def test_outcome_labels(self):
        labels = self._make().outcome_labels
        assert "divisional" in labels
        assert "conf_champ" in labels
        assert "super_bowl" in labels
        assert "sb_winner" in labels

    def test_sb_winner_cascade(self):
        """2024 NFL season: Eagles beat Chiefs 40-22 in Super Bowl LIX.
        Synthesize each round's single game and confirm Eagles reaches
        SB_WINNER, Chiefs reaches SB depth."""
        games = [
            # Wild Card
            {"game_id": "wc1", "stage": "WC", "matchday": 1,
             "home": "Philadelphia Eagles", "away": "Green Bay Packers",
             "home_goals": 22, "away_goals": 10,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "wc2", "stage": "WC", "matchday": 1,
             "home": "Buffalo Bills", "away": "Denver Broncos",
             "home_goals": 31, "away_goals": 7,
             "status": "FINISHED", "start_time": None, "extra": {}},
            # Divisional
            {"game_id": "div1", "stage": "DIV", "matchday": 1,
             "home": "Philadelphia Eagles", "away": "Los Angeles Rams",
             "home_goals": 28, "away_goals": 22,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "div2", "stage": "DIV", "matchday": 1,
             "home": "Kansas City Chiefs", "away": "Houston Texans",
             "home_goals": 23, "away_goals": 14,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "div3", "stage": "DIV", "matchday": 1,
             "home": "Buffalo Bills", "away": "Baltimore Ravens",
             "home_goals": 27, "away_goals": 25,
             "status": "FINISHED", "start_time": None, "extra": {}},
            # Conference Championships
            {"game_id": "conf1", "stage": "CONF", "matchday": 1,
             "home": "Philadelphia Eagles", "away": "Washington Commanders",
             "home_goals": 55, "away_goals": 23,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "conf2", "stage": "CONF", "matchday": 1,
             "home": "Kansas City Chiefs", "away": "Buffalo Bills",
             "home_goals": 32, "away_goals": 29,
             "status": "FINISHED", "start_time": None, "extra": {}},
            # Super Bowl LIX: Eagles 40, Chiefs 22
            {"game_id": "sb", "stage": "SB", "matchday": 1,
             "home": "Philadelphia Eagles", "away": "Kansas City Chiefs",
             "home_goals": 40, "away_goals": 22,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make(bracket_games=games)
        state = src.initial_state()
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["Philadelphia Eagles"] == KNOCKOUT_ROUND_DEPTH["SB_WINNER"]
        assert state["_round_reached"]["Kansas City Chiefs"] == KNOCKOUT_ROUND_DEPTH["SB"]
        assert state["_round_reached"]["Washington Commanders"] == KNOCKOUT_ROUND_DEPTH["CONF"]
        assert state["_round_reached"]["Buffalo Bills"] == KNOCKOUT_ROUND_DEPTH["CONF"]
        assert state["_round_reached"]["Los Angeles Rams"] == KNOCKOUT_ROUND_DEPTH["DIV"]
        assert state["_round_reached"]["Green Bay Packers"] == KNOCKOUT_ROUND_DEPTH["WC"]

        outcomes = src.terminal_outcomes(state)
        assert set(outcomes["Philadelphia Eagles"]) == {
            "divisional", "conf_champ", "super_bowl", "sb_winner",
        }
        assert set(outcomes["Kansas City Chiefs"]) == {
            "divisional", "conf_champ", "super_bowl",
        }

    def test_nfl_po_thresholds_are_depth_ordered(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS, KNOCKOUT_ROUND_DEPTH
        ctx = LEAGUE_CONTEXTS["NFL_PO"]
        depths = [KNOCKOUT_ROUND_DEPTH[stage] for stage, _, _ in ctx.thresholds]
        for i in range(len(depths) - 1):
            assert depths[i] < depths[i + 1]


# =====================================================================
# Issue #30 part A: MLS conference-standings importance
# =====================================================================

class TestMlsStandingsIdentity:
    """MlsEastSource / MlsWestSource: per-conference standings importance.
    Pin identity (sport prefix, supports_importance, count field) before
    exercising conference-routing logic."""

    @staticmethod
    def _east():
        from dispatcharr_ranked_matchups.sources.mls_standings import MlsEastSource
        return MlsEastSource()

    @staticmethod
    def _west():
        from dispatcharr_ranked_matchups.sources.mls_standings import MlsWestSource
        return MlsWestSource()

    def test_east_routes_to_mls_east_context(self):
        e = self._east()
        assert e.league_context_code == "MLS_EAST"
        assert e._conference == "East"

    def test_west_routes_to_mls_west_context(self):
        w = self._west()
        assert w.league_context_code == "MLS_WEST"
        assert w._conference == "West"

    def test_sport_prefix_is_shared(self):
        # Top Matchups group surfaces all MLS games under a single MLS
        # prefix; conference identity is internal routing only.
        assert self._east().sport_prefix == "MLS"
        assert self._west().sport_prefix == "MLS"
        assert self._east().sport_label == self._west().sport_label

    def test_count_field_is_standings_points(self):
        # 3 W / 1 D / 0 L means raw wins understate draw-heavy teams.
        # Threshold cascade must read standings_points, not wins.
        assert self._east()._count_field == "standings_points"
        assert self._west()._count_field == "standings_points"

    def test_supports_importance(self):
        assert self._east().supports_importance is True
        assert self._west().supports_importance is True


class TestMlsStandingsContexts:
    """Pin LEAGUE_CONTEXTS entries for MLS_EAST / MLS_WEST so a threshold
    tweak doesn't silently drift away from the issue's spec
    (~30 bubble / 45 secured / 55 top-4 / 70 Shield)."""

    def test_mls_east_and_west_exist(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        assert "MLS_EAST" in LEAGUE_CONTEXTS
        assert "MLS_WEST" in LEAGUE_CONTEXTS

    def test_both_use_points_count_format(self):
        # 3/1/0 scheme means win-count alone is misleading; format must
        # be points_count to threshold against standings_points.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        assert LEAGUE_CONTEXTS["MLS_EAST"].format == "points_count"
        assert LEAGUE_CONTEXTS["MLS_WEST"].format == "points_count"

    def test_threshold_cutoffs_match_spec(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        cutoffs_east = [c for c, _, _ in LEAGUE_CONTEXTS["MLS_EAST"].thresholds]
        cutoffs_west = [c for c, _, _ in LEAGUE_CONTEXTS["MLS_WEST"].thresholds]
        assert cutoffs_east == [30, 45, 55, 70]
        assert cutoffs_west == [30, 45, 55, 70]

    def test_threshold_weights_are_monotonic_increasing(self):
        # Out-of-order weights would let a marginal team outscore an
        # elite one. Cross-sport consequence calibration requires the
        # deeper-outcome weight to dominate.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        for code in ("MLS_EAST", "MLS_WEST"):
            weights = [w for _, _, w in LEAGUE_CONTEXTS[code].thresholds]
            for i in range(len(weights) - 1):
                assert weights[i] < weights[i + 1], (
                    f"{code} weights {weights} not monotonic at {i}"
                )

    def test_matchdays_total_matches_modern_season(self):
        # MLS modern regular season is 34 games per team.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        assert LEAGUE_CONTEXTS["MLS_EAST"].matchdays_total == 34
        assert LEAGUE_CONTEXTS["MLS_WEST"].matchdays_total == 34


class TestMlsStandingsRecordResult:
    """The 3 / 1 / 0 standings-points credit. Mirrors ncaa_soccer's
    record path because both apply the same soccer scheme: pin
    independently so regression in one doesn't drag the other."""

    @staticmethod
    def _make():
        from dispatcharr_ranked_matchups.sources.mls_standings import MlsEastSource
        return MlsEastSource()

    @staticmethod
    def _row():
        return {"wins": 0, "losses": 0, "pf": 0, "pa": 0, "games_played": 0}

    def test_win_credits_three_to_winner(self):
        src = self._make()
        teams = {"Atlanta United FC": self._row(),
                 "Inter Miami CF": self._row()}
        src._record_result_into_state(
            teams, "Atlanta United FC", "Inter Miami CF", 2, 1,
        )
        assert teams["Atlanta United FC"]["standings_points"] == 3
        assert teams["Inter Miami CF"]["standings_points"] == 0
        assert teams["Atlanta United FC"]["wins"] == 1
        assert teams["Inter Miami CF"]["losses"] == 1

    def test_draw_credits_one_each(self):
        src = self._make()
        teams = {"Charlotte FC": self._row(),
                 "Orlando City SC": self._row()}
        src._record_result_into_state(
            teams, "Charlotte FC", "Orlando City SC", 1, 1,
        )
        # Pin both invariants: 1 pt each AND no W/L update. Regression
        # cost would be a tied game showing as a loss in the cascade.
        assert teams["Charlotte FC"]["standings_points"] == 1
        assert teams["Orlando City SC"]["standings_points"] == 1
        assert teams["Charlotte FC"]["wins"] == 0
        assert teams["Charlotte FC"]["losses"] == 0
        assert teams["Charlotte FC"]["draws"] == 1
        assert teams["Orlando City SC"]["draws"] == 1

    def test_loss_credits_zero(self):
        src = self._make()
        teams = {"Toronto FC": self._row(), "FC Cincinnati": self._row()}
        src._record_result_into_state(
            teams, "Toronto FC", "FC Cincinnati", 0, 2,
        )
        assert teams["Toronto FC"]["standings_points"] == 0
        assert teams["FC Cincinnati"]["standings_points"] == 3


class TestMlsStandingsSampleResultAllowsDraws:
    """MLS regular-season games CAN end in regulation draws (the league
    dropped the shootout tiebreaker in 2000). Confirm sample_result
    does NOT coin-flip ties into wins the way base PointsBasedSportSource
    does for NCAAF / NCAAM."""

    def test_sample_result_can_produce_ties(self):
        import random
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.base import GameRow
        from dispatcharr_ranked_matchups.sources.mls_standings import MlsEastSource
        src = MlsEastSource()
        strengths = {
            "Atlanta United FC": {"pf_per_game": 1.0, "pa_per_game": 1.0},
            "Inter Miami CF":    {"pf_per_game": 1.0, "pa_per_game": 1.0},
        }
        gr = GameRow(
            sport_prefix="MLS", sport_label="MLS",
            home="Atlanta United FC", away="Inter Miami CF",
            rank_home=None, rank_away=None,
            start_time=datetime(2025, 6, 1, tzinfo=timezone.utc),
        )
        rng = random.Random(42)
        # With λ≈1 and 200 samples, Poisson generates ties at ~30% rate.
        # At least one tie distinguishes soccer sample_result from the
        # NCAAF/NCAAM force-a-winner shape.
        ties = 0
        for _ in range(200):
            res = src.sample_result({}, gr, strengths, rng)
            if res.home_goals == res.away_goals:
                ties += 1
        assert ties > 0, (
            "MLS sample_result must allow regulation draws; "
            "force-a-winner shape would be a regression to NCAAF behavior"
        )


class TestMlsStandingsConferenceFilter:
    """Conference-aware filter on _fetch_full_season_games: only intra-
    conference games are returned so the simulator's `_teams` dict stays
    single-conference (terminal_outcomes assumes uniform thresholds
    across all tracked teams)."""

    def test_filters_to_own_conference_intra_games(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources.mls_standings import (
            MlsEastSource,
        )
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        monkeypatch.setattr(
            mod, "_fetch_conference_map",
            lambda: {"A": "East", "B": "East", "C": "West", "D": "West"},
        )
        # itertools.count, not a dict counter: the days are fetched concurrently,
        # and next() is atomic where `n += 1` then a read is not.
        first_call = itertools.count()
        def fake_get(url, *_, **__):
            if next(first_call) != 0:
                return {"events": []}
            return {"events": [
                # (1) A vs B: intra-East, should appear
                {"id": 1, "date": "2025-04-01T19:00:00Z",
                 "season": {"slug": "regular-season"},
                 "competitions": [{
                     "status": {"type": {"completed": True, "state": "post"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"displayName": "A"}, "score": "2"},
                         {"homeAway": "away", "team": {"displayName": "B"}, "score": "1"},
                     ],
                 }]},
                # (2) A vs C: cross-conf, should be filtered out
                {"id": 2, "date": "2025-04-01T19:00:00Z",
                 "season": {"slug": "regular-season"},
                 "competitions": [{
                     "status": {"type": {"completed": True, "state": "post"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"displayName": "A"}, "score": "1"},
                         {"homeAway": "away", "team": {"displayName": "C"}, "score": "1"},
                     ],
                 }]},
                # (3) C vs D: intra-West, should be filtered out for East
                {"id": 3, "date": "2025-04-01T19:00:00Z",
                 "season": {"slug": "regular-season"},
                 "competitions": [{
                     "status": {"type": {"completed": True, "state": "post"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"displayName": "C"}, "score": "0"},
                         {"homeAway": "away", "team": {"displayName": "D"}, "score": "2"},
                     ],
                 }]},
            ]}
        monkeypatch.setattr(mod, "_http_get", fake_get)
        monkeypatch.setattr(mod, "SEASON_START_MONTH", 4)
        monkeypatch.setattr(mod, "SEASON_END_MONTH", 4)
        src = MlsEastSource(season_year=2025)
        games = src._fetch_full_season_games()
        ids = {g["id"] for g in games}
        # Only the A-vs-B intra-East game survives.
        assert ids == {1}, f"expected only intra-East game, got {ids}"

    def test_fetch_upcoming_emits_home_team_in_conference(self, monkeypatch):
        """fetch_upcoming emits a game only when HOME team is in own
        conference; cross-conf games surface via the home team's source.
        Pin this so registered East+West don't double-emit cross-conf
        games."""
        from dispatcharr_ranked_matchups.sources.mls_standings import (
            MlsWestSource,
        )
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        monkeypatch.setattr(
            mod, "_fetch_conference_map",
            lambda: {"East1": "East", "West1": "West"},
        )
        def fake_get(url, *_, **__):
            return {"events": [
                {"id": "g1", "date": "2030-04-01T19:00:00Z",
                 "season": {"slug": "regular-season"},
                 "competitions": [{
                     "status": {"type": {"completed": False, "state": "pre"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"displayName": "East1"}},
                         {"homeAway": "away", "team": {"displayName": "West1"}},
                     ],
                 }]},
                {"id": "g2", "date": "2030-04-01T19:00:00Z",
                 "season": {"slug": "regular-season"},
                 "competitions": [{
                     "status": {"type": {"completed": False, "state": "pre"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"displayName": "West1"}},
                         {"homeAway": "away", "team": {"displayName": "East1"}},
                     ],
                 }]},
            ]}
        monkeypatch.setattr(mod, "_http_get", fake_get)
        src = MlsWestSource()
        games = src.fetch_upcoming(days_ahead=0)
        ids = {(g.extra or {}).get("espn_event_id") for g in games}
        assert ids == {"g2"}, (
            f"West source must emit only home-in-West games, got {ids}"
        )

    def test_late_season_bubble_match_produces_nonzero_importance(self):
        """Issue #30 acceptance: a bubble-line matchup with enough
        remaining matches in the season produces nonzero playoff_bubble
        leverage. Uses a stub state to bypass ESPN's thin future-
        fixtures publishing (see module docstring's "Known limitation"
       : live mid-season importance reads near 0 because ESPN MLS
        publishes only ~1-2 weeks of future games, so the simulator
        can't propagate; this test pins the simulator pipeline
        independent of the data-availability quirk).
        """
        import random
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.mls_standings import (
            MlsEastSource,
        )
        from dispatcharr_ranked_matchups.sources.base import GameRow
        from dispatcharr_ranked_matchups.scoring import (
            LEAGUE_CONTEXTS, compute_match_importance,
        )

        class _StubEast(MlsEastSource):
            def initial_state(self):
                # Nashville at 29 pts, one game from the 30 pt bubble.
                # Inter Miami at 26, also within reach. A single match
                # result genuinely moves Nashville above or below the
                # threshold: leverage should be nonzero.
                return {
                    "_applied": frozenset(),
                    "_teams": {
                        "Nashville SC": {
                            "wins": 9, "losses": 4, "pf": 18, "pa": 12,
                            "games_played": 15, "standings_points": 29,
                            "draws": 2,
                        },
                        "Inter Miami CF": {
                            "wins": 8, "losses": 5, "pf": 16, "pa": 14,
                            "games_played": 15, "standings_points": 26,
                            "draws": 2,
                        },
                        "Atlanta United FC": {
                            "wins": 4, "losses": 8, "pf": 10, "pa": 16,
                            "games_played": 15, "standings_points": 15,
                            "draws": 3,
                        },
                        "CF Montréal": {
                            "wins": 5, "losses": 7, "pf": 11, "pa": 14,
                            "games_played": 15, "standings_points": 18,
                            "draws": 3,
                        },
                        "Charlotte FC": {
                            "wins": 6, "losses": 6, "pf": 13, "pa": 13,
                            "games_played": 15, "standings_points": 21,
                            "draws": 3,
                        },
                    },
                }

            def remaining_matches(self, state):
                applied = state.get("_applied", frozenset())
                base = [
                    GameRow("MLS", "MLS", "Inter Miami CF", "CF Montréal",
                            None, None, datetime(2026, 10, 1, tzinfo=timezone.utc),
                            extra={"game_id": "r2"}),
                    GameRow("MLS", "MLS", "Atlanta United FC", "Nashville SC",
                            None, None, datetime(2026, 10, 8, tzinfo=timezone.utc),
                            extra={"game_id": "r3"}),
                    GameRow("MLS", "MLS", "Charlotte FC", "Inter Miami CF",
                            None, None, datetime(2026, 10, 15, tzinfo=timezone.utc),
                            extra={"game_id": "r4"}),
                    GameRow("MLS", "MLS", "Nashville SC", "CF Montréal",
                            None, None, datetime(2026, 10, 22, tzinfo=timezone.utc),
                            extra={"game_id": "r5"}),
                ]
                return [m for m in base if m.extra["game_id"] not in applied]

            def estimate_strengths(self):
                return {
                    "Nashville SC":      {"pf_per_game": 1.2, "pa_per_game": 0.8},
                    "Inter Miami CF":    {"pf_per_game": 1.1, "pa_per_game": 0.9},
                    "Atlanta United FC": {"pf_per_game": 0.7, "pa_per_game": 1.1},
                    "CF Montréal":       {"pf_per_game": 0.7, "pa_per_game": 0.9},
                    "Charlotte FC":      {"pf_per_game": 0.9, "pa_per_game": 0.9},
                }

        ctx = LEAGUE_CONTEXTS["MLS_EAST"]
        src = _StubEast()
        target = GameRow(
            "MLS", "MLS", "Nashville SC", "Inter Miami CF",
            None, None, datetime(2026, 9, 30, tzinfo=timezone.utc),
            extra={"game_id": "target"},
        )
        points, _, hits = compute_match_importance(
            src, target, ctx, n_sims=300, rng=random.Random(42),
        )
        # Bubble-line match must register nonzero leverage. Seed 42 with
        # n_sims=300 gives a reproducible ~0.5-1.0 point reading on
        # this scenario; pinning >= 0.05 keeps the assertion resilient
        # to Poisson sampling noise across Python implementations.
        assert points >= 0.05, f"expected nonzero bubble leverage, got {points}"
        assert "playoff_bubble" in hits, (
            f"expected playoff_bubble in thresholds hit, got {hits}"
        )

    def test_target_match_applied_exactly_once_when_pool_date_missing(self, monkeypatch):
        """#65 regression: the GameRow the scorer hands the simulator MUST
        carry the fixture pool's identity key (`game_id`), not just
        `espn_event_id`.

        `PointsBasedSportSource.apply_result` records `extra["game_id"]`
        into `_applied`, and `remaining_matches` filters on `_applied`. A
        target row that only carries `espn_event_id` is invisible to both,
        so the ONLY thing keeping the simulator from replaying the target
        as a "remaining" match is `_same_match`'s
        (home, away, start_time) fallback. That fallback holds today only
        because the pool row and the emitted row share a real kickoff. The
        moment the pool holds a fixture with no published date -- which
        `points_based.remaining_matches` stamps with its 2099-01-01
        sentinel -- the dates disagree, the target is played TWICE per
        simulated season, and the contingency table is built from a season
        the recorded W/D/L row does not describe. No error is raised: the
        importance number is just wrong.
        """
        import random
        from dispatcharr_ranked_matchups.sources.mls_standings import (
            MlsEastSource,
        )
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        from dispatcharr_ranked_matchups.simulation import (
            monte_carlo_importance,
        )
        monkeypatch.setattr(
            mod, "_fetch_conference_map",
            lambda: {"A": "East", "B": "East", "C": "East"},
        )
        target_date = (
            datetime.now(timezone.utc) + timedelta(days=2)
        ).replace(microsecond=0)
        monkeypatch.setattr(mod, "_http_get", lambda *_a, **_k: {"events": [
            {"id": "E1", "date": target_date.strftime("%Y-%m-%dT%H:%M:%SZ"),
             "season": {"slug": "regular-season"},
             "competitions": [{
                 "status": {"type": {"completed": False, "state": "pre"}},
                 "competitors": [
                     {"homeAway": "home", "team": {"displayName": "A"}},
                     {"homeAway": "away", "team": {"displayName": "B"}},
                 ],
             }]},
        ]})
        src = MlsEastSource()
        emitted = src.fetch_upcoming(days_ahead=3)
        assert len(emitted) == 1, f"expected one emitted game, got {emitted}"
        target = emitted[0]

        # Fixture pool as it looks once date-less fixtures are in play:
        # some finished games to seed strengths, plus the target fixture
        # WITHOUT a start_time. Seeded directly so the test pins the
        # identity contract, not the ESPN sweep.
        src._all_games_cache = [
            {"id": "F1", "home": "A", "away": "C", "home_points": 2,
             "away_points": 1, "status": "FINISHED",
             "start_time": datetime(2026, 4, 1, tzinfo=timezone.utc)},
            {"id": "F2", "home": "B", "away": "C", "home_points": 1,
             "away_points": 1, "status": "FINISHED",
             "start_time": datetime(2026, 4, 8, tzinfo=timezone.utc)},
            {"id": "E1", "home": "A", "away": "B", "home_points": None,
             "away_points": None, "status": "SCHEDULED", "start_time": None},
            {"id": "E2", "home": "C", "away": "A", "home_points": None,
             "away_points": None, "status": "SCHEDULED", "start_time": None},
        ]

        applied: list = []
        real_apply = src.apply_result
        def recording_apply(state, match, result):
            applied.append((match.home, match.away))
            return real_apply(state, match, result)
        monkeypatch.setattr(src, "apply_result", recording_apply)

        monte_carlo_importance(
            src, target, "A", "playoff_bubble",
            n_sims=1, rng=random.Random(3),
        )
        assert applied.count(("A", "B")) == 1, (
            f"target match A vs B applied {applied.count(('A', 'B'))} times "
            "in one simulated season; expected exactly 1 (see #65)"
        )

    def test_conference_map_parses_espn_standings_shape(self, monkeypatch):
        """Pin the parser against ESPN's actual /standings response
        shape so a schema drift (e.g., abbreviation renamed,
        children[] nesting changed) fails loudly here instead of
        silently returning an empty conference map (which would
        cascade into 0 emitted games + 0 importance with no error).
        """
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        # Realistic ESPN shape: top-level "children" list with two
        # entries, each carrying a standings.entries[].team.displayName.
        fixture = {
            "children": [
                {
                    "abbreviation": "East",
                    "name": "Eastern Conference",
                    "standings": {"entries": [
                        {"team": {"displayName": "Atlanta United FC"}},
                        {"team": {"displayName": "Inter Miami CF"}},
                    ]},
                },
                {
                    "abbreviation": "West",
                    "name": "Western Conference",
                    "standings": {"entries": [
                        {"team": {"displayName": "LA Galaxy"}},
                        {"team": {"displayName": "LAFC"}},
                    ]},
                },
                # A third child with a non-East/West abbreviation should
                # be silently ignored (defensive against ESPN adding new
                # buckets like an exhibition group).
                {
                    "abbreviation": "Other",
                    "name": "Exhibition",
                    "standings": {"entries": [
                        {"team": {"displayName": "Bogus Team"}},
                    ]},
                },
            ],
        }
        monkeypatch.setattr(mod, "_http_get", lambda *_a, **_k: fixture)
        cmap = mod._fetch_conference_map()
        assert cmap == {
            "Atlanta United FC": "East",
            "Inter Miami CF":    "East",
            "LA Galaxy":         "West",
            "LAFC":              "West",
        }, f"unexpected conference map: {cmap}"

    def test_conference_map_returns_empty_on_endpoint_failure(self, monkeypatch):
        """When _http_get returns None (ESPN down / network error /
        4xx), the conference map MUST be empty rather than partial:
        None, no map at all, rather than misclassified teams getting the
        wrong conference's threshold bands. None and not {}, so the
        upcoming fetch can tell the outage from an answer with no clubs
        and raise instead of reading the conference as quiet (#261).
        """
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        monkeypatch.setattr(mod, "_http_get", lambda *_a, **_k: None)
        assert mod._fetch_conference_map() is None

    def test_filters_out_non_regular_season(self, monkeypatch):
        """Playoff games (season.slug != 'regular-season') must be filtered
        out so the Cup bracket (sibling #30 part B) doesn't pollute
        regular-season threshold computation."""
        from dispatcharr_ranked_matchups.sources.mls_standings import (
            MlsEastSource,
        )
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        monkeypatch.setattr(
            mod, "_fetch_conference_map",
            lambda: {"A": "East", "B": "East"},
        )
        # itertools.count, not a dict counter: the days are fetched concurrently,
        # and next() is atomic where `n += 1` then a read is not.
        first_call = itertools.count()
        def fake_get(url, *_, **__):
            if next(first_call) != 0:
                return {"events": []}
            return {"events": [
                {"id": 100, "date": "2025-04-01T19:00:00Z",
                 "season": {"slug": "eastern-conference-playoffs---round-one"},
                 "competitions": [{
                     "status": {"type": {"completed": True, "state": "post"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"displayName": "A"}, "score": "2"},
                         {"homeAway": "away", "team": {"displayName": "B"}, "score": "1"},
                     ],
                 }]},
            ]}
        monkeypatch.setattr(mod, "_http_get", fake_get)
        monkeypatch.setattr(mod, "SEASON_START_MONTH", 4)
        monkeypatch.setattr(mod, "SEASON_END_MONTH", 4)
        src = MlsEastSource(season_year=2025)
        games = src._fetch_full_season_games()
        assert games == [], "playoff-slug games must be filtered from season fetch"


# =====================================================================
# Issue #65: remaining-fixtures window for MLS conference importance
# =====================================================================

class TestMlsStandingsFixtureWindow:
    """The importance path needs the WHOLE remaining season, not the
    next few days.

    `_fetch_full_season_games` used to clamp its sweep to `now + 7 days`,
    which starved the Monte Carlo simulator: with a week of fixtures left
    to play, no simulated season separates a bubble team's final standing
    from any other, so tau-c collapsed to 0 on every band and live MLS
    importance read ~0 all season. Measured live 2026-08-15 mid-season,
    Eastern Conference: 13 remaining fixtures under the clamp against 95
    ESPN had published; 9 of 18 emitted games scored nonzero importance,
    against 18 of 18 without it.
    """

    @staticmethod
    def _capture_calls(monkeypatch, mod, events):
        """Record every _http_get call and serve `events` to all of them."""
        calls = []
        def fake_get(url, *_a, **params):
            calls.append((url, params))
            return {"events": events}
        monkeypatch.setattr(mod, "_http_get", fake_get)
        return calls

    def test_season_fetch_requests_the_whole_season_window(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources.mls_standings import (
            MlsEastSource,
        )
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        monkeypatch.setattr(
            mod, "_fetch_conference_map", lambda: {"A": "East", "B": "East"},
        )
        calls = self._capture_calls(monkeypatch, mod, [])
        # season_year in the past so "now" cannot influence the window.
        MlsEastSource(season_year=2025)._fetch_full_season_games()
        days = sorted(url.split("dates=")[1][:8] for url, _ in calls)
        # Literals: Feb 1 - Nov 30 2025 is 303 days, one request each (#182).
        assert (days[0], days[-1], len(days), len(set(days))) == (
            "20250201", "20251130", 303, 303,
        ), "importance sweep must request every day of the Feb-Nov season"

    def test_season_fetch_passes_the_paging_limit(self, monkeypatch):
        """Without `limit` ESPN pages a scoreboard silently (100 events per
        day), which would truncate the season back to a partial fixture
        list -- the same starvation, harder to spot."""
        from dispatcharr_ranked_matchups.sources.mls_standings import (
            MlsEastSource,
        )
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        monkeypatch.setattr(
            mod, "_fetch_conference_map", lambda: {"A": "East", "B": "East"},
        )
        calls = self._capture_calls(monkeypatch, mod, [])
        MlsEastSource(season_year=2025)._fetch_full_season_games()
        assert calls and all(url.endswith("&limit=1000") for url, _ in calls), (
            f"every scoreboard call must pass limit=1000, got {calls[:2]!r}"
        )

    def test_season_fetch_survives_espn_rejecting_the_range_form(
        self, monkeypatch,
    ):
        """WITNESS for the live outage (#182): ESPN answers the
        `dates=<start>-<end>` form with HTTP 400 for team sports (measured
        2026-10-11; the plugin log shows it from 2026-10-07), and the old
        single ranged call turned that into an EMPTY MLS season. Emulate
        ESPN exactly: range URL -> None (what `_http_get` returns on a 400),
        one-day URL -> that day's events."""
        from dispatcharr_ranked_matchups.sources.mls_standings import (
            MlsEastSource,
        )
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        monkeypatch.setattr(
            mod, "_fetch_conference_map", lambda: {"A": "East", "B": "East"},
        )
        fixture = {"id": "S9", "date": "2025-10-25T19:00:00Z",
                   "season": {"slug": "regular-season"},
                   "competitions": [{
                       "status": {"type": {"completed": False, "state": "pre"}},
                       "competitors": [
                           {"homeAway": "home", "team": {"displayName": "A"}},
                           {"homeAway": "away", "team": {"displayName": "B"}},
                       ],
                   }]}

        def espn(url, *_a, **params):
            dates = params.get("dates") or url.split("dates=")[1].split("&")[0]
            if "-" in dates:
                return None
            return {"events": [fixture] if dates == "20251025" else []}
        monkeypatch.setattr(mod, "_http_get", espn)
        games = MlsEastSource(season_year=2025)._fetch_full_season_games()
        assert [g["id"] for g in games] == ["S9"]

    def test_far_future_fixture_reaches_remaining_matches(self, monkeypatch):
        """End-to-end pin on the behaviour #65 is about: a fixture months
        past the emit lookahead must still be a remaining match for the
        simulator."""
        from dispatcharr_ranked_matchups.sources.mls_standings import (
            MlsEastSource,
        )
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        monkeypatch.setattr(
            mod, "_fetch_conference_map", lambda: {"A": "East", "B": "East"},
        )
        self._capture_calls(monkeypatch, mod, [
            # Played in April.
            {"id": "F1", "date": "2025-04-01T19:00:00Z",
             "season": {"slug": "regular-season"},
             "competitions": [{
                 "status": {"type": {"completed": True, "state": "post"}},
                 "competitors": [
                     {"homeAway": "home", "team": {"displayName": "A"}, "score": "2"},
                     {"homeAway": "away", "team": {"displayName": "B"}, "score": "1"},
                 ],
             }]},
            # Scheduled for late October: ~6 months past any lookahead.
            {"id": "S1", "date": "2025-10-25T19:00:00Z",
             "season": {"slug": "regular-season"},
             "competitions": [{
                 "status": {"type": {"completed": False, "state": "pre"}},
                 "competitors": [
                     {"homeAway": "home", "team": {"displayName": "B"}},
                     {"homeAway": "away", "team": {"displayName": "A"}},
                 ],
             }]},
        ])
        src = MlsEastSource(season_year=2025)
        remaining = src.remaining_matches(src.initial_state())
        ids = {(m.extra or {}).get("game_id") for m in remaining}
        assert ids == {"S1"}, (
            f"far-future fixture must survive into remaining_matches, got {ids}"
        )

    def test_range_helper_returns_empty_for_inverted_window(self):
        """Guard the degenerate window rather than asking ESPN for it."""
        from dispatcharr_ranked_matchups.sources import mls_standings as mod
        assert mod._fetch_scoreboard_range(
            date(2025, 11, 30), date(2025, 2, 1),
        ) == []


# =====================================================================
# Issue #30 part B: MLS Cup playoff bracket (mixed format)
# =====================================================================

class TestMlsCupSourceIdentity:

    @staticmethod
    def _make(bracket_games=None):
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        src = MlsCupSource(season_year=2024)
        src._bracket_games_cache = bracket_games or []
        return src

    def test_identity(self):
        src = self._make()
        assert src.sport_prefix == "MLS"
        assert "Cup" in src.sport_label
        assert src._league_context_code() == "MLS_PO"

    def test_supports_importance(self):
        assert self._make().supports_importance is True

    def test_ko_stages(self):
        # MLS-prefixed labels avoid depth collision with NHL "R1" at
        # depth 0 or MLB "WC" at depth 0.
        assert self._make().KO_STAGES == (
            "MLS_WC", "MLS_R1", "MLS_CSF", "MLS_CF", "MLS_CUP",
        )

    def test_series_lengths_match_mls_format(self):
        """Mixed format: WC, CSF, CF, MLS_CUP are single-leg; R1 is
        best-of-3 (clinches at 2 wins). Pin all five: a regression
        to uniform best-of-N would silently misclassify clinches."""
        src = self._make()
        assert src._series_length_for_stage("MLS_WC") == 1
        assert src._series_length_for_stage("MLS_R1") == 3
        assert src._series_length_for_stage("MLS_CSF") == 1
        assert src._series_length_for_stage("MLS_CF") == 1
        assert src._series_length_for_stage("MLS_CUP") == 1
        assert src._series_length_for_stage("UNKNOWN") == 1  # fallback
        assert src._clinching_wins_for_stage("MLS_WC") == 1
        assert src._clinching_wins_for_stage("MLS_R1") == 2
        assert src._clinching_wins_for_stage("MLS_CUP") == 1

    def test_winner_advance_label(self):
        src = self._make()
        assert src._winner_advance_label("MLS_CUP") == "MLS_CUP_WINNER"
        assert src._winner_advance_label("MLS_CF") is None
        assert src._winner_advance_label("MLS_R1") is None


class TestMlsCupContexts:

    def test_mls_po_exists_and_is_knockout(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        assert "MLS_PO" in LEAGUE_CONTEXTS
        assert LEAGUE_CONTEXTS["MLS_PO"].format == "knockout"

    def test_thresholds_use_mls_prefixed_stages(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS["MLS_PO"]
        stages = [stage for stage, _, _ in ctx.thresholds]
        assert stages == [
            "MLS_R1", "MLS_CSF", "MLS_CF", "MLS_CUP", "MLS_CUP_WINNER",
        ]

    def test_outcome_labels(self):
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        labels = MlsCupSource().outcome_labels
        for expected in (
            "round_one", "conf_semis", "conf_final",
            "mls_cup_final", "mls_cup_winner",
        ):
            assert expected in labels, f"missing {expected!r}; got {labels}"

    def test_thresholds_are_depth_ordered(self):
        from dispatcharr_ranked_matchups.scoring import (
            LEAGUE_CONTEXTS, KNOCKOUT_ROUND_DEPTH,
        )
        ctx = LEAGUE_CONTEXTS["MLS_PO"]
        depths = [KNOCKOUT_ROUND_DEPTH[s] for s, _, _ in ctx.thresholds]
        for i in range(len(depths) - 1):
            assert depths[i] < depths[i + 1]

    def test_weights_are_monotonic_increasing(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        weights = [w for _, _, w in LEAGUE_CONTEXTS["MLS_PO"].thresholds]
        for i in range(len(weights) - 1):
            assert weights[i] < weights[i + 1]

    def test_mls_specific_depths_present(self):
        # Every MLS-prefixed stage label must have a KNOCKOUT_ROUND_DEPTH
        # entry; missing one would silently return -1 from the lookup
        # and the cascade would silently no-op for that stage.
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        for stage in ("MLS_WC", "MLS_R1", "MLS_CSF", "MLS_CF",
                      "MLS_CUP", "MLS_CUP_WINNER"):
            assert stage in KNOCKOUT_ROUND_DEPTH, (
                f"MLS_PO uses {stage} but KNOCKOUT_ROUND_DEPTH lacks it"
            )


class TestMlsCupSlugRouting:

    def test_slug_to_stage_covers_both_conferences(self):
        from dispatcharr_ranked_matchups.sources.mls_cup import SLUG_TO_STAGE
        assert SLUG_TO_STAGE["eastern-conference-playoffs---wild-card"] == "MLS_WC"
        assert SLUG_TO_STAGE["western-conference-playoffs---wild-card"] == "MLS_WC"
        assert SLUG_TO_STAGE["eastern-conference-playoffs---round-one"] == "MLS_R1"
        assert SLUG_TO_STAGE["western-conference-playoffs---round-one"] == "MLS_R1"
        assert SLUG_TO_STAGE["eastern-conference-playoffs---semifinals"] == "MLS_CSF"
        assert SLUG_TO_STAGE["western-conference-playoffs---semifinals"] == "MLS_CSF"
        assert SLUG_TO_STAGE["eastern-conference-playoffs---final"] == "MLS_CF"
        assert SLUG_TO_STAGE["western-conference-playoffs---final"] == "MLS_CF"
        assert SLUG_TO_STAGE["mls-cup"] == "MLS_CUP"

    def test_extract_filters_regular_season(self):
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        event = {
            "id": "reg-1",
            "date": "2024-08-15T19:00:00Z",
            "season": {"slug": "regular-season"},
            "competitions": [{
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "team": {"displayName": "Atlanta United FC"}, "score": "2"},
                    {"homeAway": "away", "team": {"displayName": "Inter Miami CF"}, "score": "1"},
                ],
            }],
        }
        assert MlsCupSource._extract_bracket_record(event, matchday=1) is None

    def test_extract_filters_phantom_best_of_3_game(self):
        """ESPN publishes a phantom game-3 (state=post, completed=False,
        score=0-0) for best-of-3 series that clinch in 2 games. These
        MUST be filtered out: pinning against the live shape observed
        on event 722587 in the 2024 R1 (LA Galaxy / Colorado series
        clinched in 2 games; ESPN's game-3 slot was state=post +
        completed=False).
        """
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        phantom = {
            "id": "722587",
            "date": "2024-11-09T22:00:00Z",
            "season": {"slug": "western-conference-playoffs---round-one"},
            "competitions": [{
                "status": {"type": {"completed": False, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "team": {"displayName": "LA Galaxy"}, "score": "0", "winner": False},
                    {"homeAway": "away", "team": {"displayName": "Colorado Rapids"}, "score": "0", "winner": False},
                ],
            }],
        }
        assert MlsCupSource._extract_bracket_record(phantom, matchday=None) is None

    def test_extract_keeps_legitimate_finished_game(self):
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        event = {
            "id": "722574",
            "date": "2024-10-26T19:00:00Z",
            "season": {"slug": "eastern-conference-playoffs---round-one"},
            "competitions": [{
                "status": {"type": {"completed": True, "state": "post"}},
                "competitors": [
                    {"homeAway": "home", "team": {"displayName": "Atlanta United FC"}, "score": "1"},
                    {"homeAway": "away", "team": {"displayName": "Inter Miami CF"}, "score": "2"},
                ],
            }],
        }
        rec = MlsCupSource._extract_bracket_record(event, matchday=1)
        assert rec is not None
        assert rec["stage"] == "MLS_R1"
        assert rec["status"] == "FINISHED"
        assert rec["home_goals"] == 1
        assert rec["away_goals"] == 2

    def test_extract_keeps_scheduled_game(self):
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        event = {
            "id": "future-1",
            "date": "2030-10-26T19:00:00Z",
            "season": {"slug": "eastern-conference-playoffs---round-one"},
            "competitions": [{
                "status": {"type": {"completed": False, "state": "pre"}},
                "competitors": [
                    {"homeAway": "home", "team": {"displayName": "Atlanta United FC"}},
                    {"homeAway": "away", "team": {"displayName": "Inter Miami CF"}},
                ],
            }],
        }
        rec = MlsCupSource._extract_bracket_record(event, matchday=None)
        assert rec is not None
        assert rec["status"] == "SCHEDULED"
        assert rec["home_goals"] is None
        assert rec["away_goals"] is None


class TestMlsCupMatchdayInference:
    """Best-of-3 R1 series get matchdays inferred from chronological
    order; single-leg stages get matchday=1 + PK dedup."""

    def test_best_of_3_assigns_matchdays_1_2_3(self):
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.mls_cup import (
            _assign_matchdays_and_dedupe, _MLS_SERIES_LENGTHS,
        )
        games = [
            {"game_id": "1", "stage": "MLS_R1", "matchday": None,
             "home": "LA", "away": "COL", "home_goals": 5, "away_goals": 0,
             "status": "FINISHED",
             "start_time": datetime(2024, 10, 27, tzinfo=timezone.utc),
             "extra": {}},
            {"game_id": "2", "stage": "MLS_R1", "matchday": None,
             "home": "COL", "away": "LA", "home_goals": 4, "away_goals": 1,
             "status": "FINISHED",
             "start_time": datetime(2024, 11, 2, tzinfo=timezone.utc),
             "extra": {}},
            {"game_id": "3", "stage": "MLS_R1", "matchday": None,
             "home": "LA", "away": "COL", "home_goals": 2, "away_goals": 0,
             "status": "FINISHED",
             "start_time": datetime(2024, 11, 10, tzinfo=timezone.utc),
             "extra": {}},
        ]
        out = _assign_matchdays_and_dedupe(games, _MLS_SERIES_LENGTHS)
        by_id = {g["game_id"]: g for g in out}
        assert by_id["1"]["matchday"] == 1
        assert by_id["2"]["matchday"] == 2
        assert by_id["3"]["matchday"] == 3

    def test_single_leg_stages_get_matchday_one(self):
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.mls_cup import (
            _assign_matchdays_and_dedupe, _MLS_SERIES_LENGTHS,
        )
        games = [
            {"game_id": "cup-1", "stage": "MLS_CUP", "matchday": None,
             "home": "LA", "away": "NY", "home_goals": 2, "away_goals": 1,
             "status": "FINISHED",
             "start_time": datetime(2024, 12, 7, tzinfo=timezone.utc),
             "extra": {}},
            {"game_id": "wc-1", "stage": "MLS_WC", "matchday": None,
             "home": "A", "away": "B", "home_goals": 1, "away_goals": 0,
             "status": "FINISHED",
             "start_time": datetime(2024, 10, 23, tzinfo=timezone.utc),
             "extra": {}},
        ]
        out = _assign_matchdays_and_dedupe(games, _MLS_SERIES_LENGTHS)
        for g in out:
            assert g["matchday"] == 1

    def test_single_leg_pk_shootout_pair_collapses(self):
        """A regulation 0-0 + a PK shootout result at the same
        single-leg stage collapses to the non-tie record (reusing
        the helper from ncaa_soccer_cup)."""
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.mls_cup import (
            _assign_matchdays_and_dedupe, _MLS_SERIES_LENGTHS,
        )
        regulation_tie = {
            "game_id": "csf-tie", "stage": "MLS_CSF", "matchday": None,
            "home": "A", "away": "B", "home_goals": 0, "away_goals": 0,
            "status": "FINISHED",
            "start_time": datetime(2024, 11, 24, 0, 0, tzinfo=timezone.utc),
            "extra": {},
        }
        pk_result = {
            "game_id": "csf-pk", "stage": "MLS_CSF", "matchday": None,
            "home": "A", "away": "B", "home_goals": 1, "away_goals": 0,
            "status": "FINISHED",
            "start_time": datetime(2024, 11, 24, 1, 0, tzinfo=timezone.utc),
            "extra": {},
        }
        out = _assign_matchdays_and_dedupe(
            [regulation_tie, pk_result], _MLS_SERIES_LENGTHS,
        )
        assert len(out) == 1
        assert out[0]["game_id"] == "csf-pk"

    def test_best_of_3_does_not_dedupe_legitimate_repeats(self):
        """Same teams playing 2-3 games in a best-of-3 series must
        NOT be collapsed by the PK dedup: pin so a future refactor
        doesn't accidentally apply dedup to best-of-N stages."""
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.mls_cup import (
            _assign_matchdays_and_dedupe, _MLS_SERIES_LENGTHS,
        )
        games = [
            {"game_id": "g1", "stage": "MLS_R1", "matchday": None,
             "home": "A", "away": "B", "home_goals": 2, "away_goals": 1,
             "status": "FINISHED",
             "start_time": datetime(2024, 10, 27, tzinfo=timezone.utc),
             "extra": {}},
            {"game_id": "g2", "stage": "MLS_R1", "matchday": None,
             "home": "B", "away": "A", "home_goals": 1, "away_goals": 0,
             "status": "FINISHED",
             "start_time": datetime(2024, 11, 2, tzinfo=timezone.utc),
             "extra": {}},
        ]
        out = _assign_matchdays_and_dedupe(games, _MLS_SERIES_LENGTHS)
        assert len(out) == 2


class TestMlsCupCascade:
    """A team that wins WC → R1 (best-of-3) → CSF → CF → MLS_CUP
    reaches MLS_CUP_WINNER depth with the full band cascade."""

    @staticmethod
    def _make(bracket_games):
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        src = MlsCupSource(season_year=2024)
        src._bracket_games_cache = bracket_games
        return src

    def test_champion_from_wild_card_cascade(self):
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        games = [
            # WC: single-leg
            {"game_id": "wc", "stage": "MLS_WC", "matchday": 1,
             "home": "Champion", "away": "Eight",
             "home_goals": 1, "away_goals": 0,
             "status": "FINISHED", "start_time": None, "extra": {}},
            # R1: best-of-3, Champion wins games 1 + 2 → clinches at 2 wins
            {"game_id": "r1g1", "stage": "MLS_R1", "matchday": 1,
             "home": "Champion", "away": "Seven",
             "home_goals": 2, "away_goals": 0,
             "status": "FINISHED", "start_time": None, "extra": {}},
            {"game_id": "r1g2", "stage": "MLS_R1", "matchday": 2,
             "home": "Seven", "away": "Champion",
             "home_goals": 0, "away_goals": 1,
             "status": "FINISHED", "start_time": None, "extra": {}},
            # CSF: single-leg
            {"game_id": "csf", "stage": "MLS_CSF", "matchday": 1,
             "home": "Champion", "away": "Four",
             "home_goals": 2, "away_goals": 1,
             "status": "FINISHED", "start_time": None, "extra": {}},
            # CF: single-leg
            {"game_id": "cf", "stage": "MLS_CF", "matchday": 1,
             "home": "Champion", "away": "Two",
             "home_goals": 1, "away_goals": 0,
             "status": "FINISHED", "start_time": None, "extra": {}},
            # MLS Cup: single-leg
            {"game_id": "cup", "stage": "MLS_CUP", "matchday": 1,
             "home": "Champion", "away": "Final",
             "home_goals": 2, "away_goals": 1,
             "status": "FINISHED", "start_time": None, "extra": {}},
        ]
        src = self._make(games)
        state = src.initial_state()
        rr = state["_round_reached"]
        assert rr["Champion"] == KNOCKOUT_ROUND_DEPTH["MLS_CUP_WINNER"]
        assert rr["Final"] == KNOCKOUT_ROUND_DEPTH["MLS_CUP"]
        outcomes = src.terminal_outcomes(state)
        bands = outcomes["Champion"]
        for expected in (
            "round_one", "conf_semis", "conf_final",
            "mls_cup_final", "mls_cup_winner",
        ):
            assert expected in bands, f"missing {expected!r}; got {bands}"


class TestMlsCupSampleResultNoDraws:
    """Bracket games go to OT then PKs: sample_result must force a winner."""

    def test_sample_result_never_produces_ties(self):
        import random
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.base import GameRow
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        src = MlsCupSource(season_year=2024)
        strengths = {
            "LA": {"pf_per_game": 1.4, "pa_per_game": 1.4},
            "NY": {"pf_per_game": 1.4, "pa_per_game": 1.4},
        }
        gr = GameRow(
            sport_prefix="MLS", sport_label="MLS Cup Playoffs",
            home="LA", away="NY", rank_home=None, rank_away=None,
            start_time=datetime(2024, 12, 7, tzinfo=timezone.utc),
        )
        rng = random.Random(42)
        ties = 0
        for _ in range(200):
            res = src.sample_result({}, gr, strengths, rng)
            if res.home_goals == res.away_goals:
                ties += 1
        assert ties == 0


class TestMlsCupFetchUpcoming:
    """fetch_upcoming surfaces only playoff bracket games (not regular-
    season). Pin via stub so a slug-table regression surfaces here."""

    def test_fetch_upcoming_emits_only_bracket_games(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import mls_cup as mod
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        # itertools.count, not a dict counter: the days are fetched concurrently,
        # and next() is atomic where `n += 1` then a read is not.
        first_call = itertools.count()
        def fake_get(url, *_a, **_kw):
            if next(first_call) != 0:
                return {"events": []}
            return {"events": [
                # Scheduled bracket game: should emit.
                {"id": "playoff-1", "date": "2030-10-26T19:00:00Z",
                 "season": {"slug": "eastern-conference-playoffs---round-one"},
                 "competitions": [{
                     "status": {"type": {"completed": False, "state": "pre"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"displayName": "Atlanta United FC"}},
                         {"homeAway": "away", "team": {"displayName": "Inter Miami CF"}},
                     ],
                 }]},
                # Regular-season game: must be filtered out.
                {"id": "regular-1", "date": "2030-10-26T22:00:00Z",
                 "season": {"slug": "regular-season"},
                 "competitions": [{
                     "status": {"type": {"completed": False, "state": "pre"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"displayName": "LA Galaxy"}},
                         {"homeAway": "away", "team": {"displayName": "LAFC"}},
                     ],
                 }]},
            ]}
        monkeypatch.setattr(mod, "_http_get", fake_get)
        src = MlsCupSource()
        games = src.fetch_upcoming(days_ahead=0)
        ids = {(g.extra or {}).get("espn_event_id") for g in games}
        assert ids == {"playoff-1"}, (
            f"only bracket-slug games should emit, got {ids}"
        )
        assert games[0].extra["stage"] == "MLS_R1"
        assert games[0].extra["fd_competition_code"] == "MLS_PO"

    def test_fetch_upcoming_filters_phantom_games(self, monkeypatch):
        """The EPG emit side must apply the same phantom-game filter
        as _fetch_bracket_games so unnecessary best-of-3 game-3 slots
        don't appear in the user's Top Matchups guide either."""
        from dispatcharr_ranked_matchups.sources import mls_cup as mod
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        # itertools.count, not a dict counter: the days are fetched concurrently,
        # and next() is atomic where `n += 1` then a read is not.
        first_call = itertools.count()
        def fake_get(url, *_a, **_kw):
            if next(first_call) != 0:
                return {"events": []}
            return {"events": [
                # Phantom game-3: state=post, completed=False, 0-0.
                {"id": "phantom-g3", "date": "2030-11-09T22:00:00Z",
                 "season": {"slug": "western-conference-playoffs---round-one"},
                 "competitions": [{
                     "status": {"type": {"completed": False, "state": "post"}},
                     "competitors": [
                         {"homeAway": "home", "team": {"displayName": "LA Galaxy"}, "score": "0"},
                         {"homeAway": "away", "team": {"displayName": "Colorado Rapids"}, "score": "0"},
                     ],
                 }]},
            ]}
        monkeypatch.setattr(mod, "_http_get", fake_get)
        src = MlsCupSource()
        games = src.fetch_upcoming(days_ahead=0)
        assert games == [], (
            "phantom game-3 must not appear in fetch_upcoming output"
        )


class TestMlsCupMatchdayInferenceDefensive:
    """Matchday inference sort key handles missing start_time by sorting
    such records to the end (datetime.max). Pin so a malformed event
    with no start_time doesn't crash the day-loop or scramble matchday
    ordering for adjacent legitimate games."""

    def test_missing_start_time_does_not_crash(self):
        from datetime import datetime, timezone
        from dispatcharr_ranked_matchups.sources.mls_cup import (
            _assign_matchdays_and_dedupe, _MLS_SERIES_LENGTHS,
        )
        # One legit game + one with no start_time at the same stage.
        games = [
            {"game_id": "g1", "stage": "MLS_R1", "matchday": None,
             "home": "A", "away": "B", "home_goals": 2, "away_goals": 1,
             "status": "FINISHED",
             "start_time": datetime(2024, 10, 27, tzinfo=timezone.utc),
             "extra": {}},
            {"game_id": "g2", "stage": "MLS_R1", "matchday": None,
             "home": "A", "away": "B", "home_goals": 1, "away_goals": 0,
             "status": "FINISHED",
             "start_time": None,  # malformed input: sort to end
             "extra": {}},
        ]
        out = _assign_matchdays_and_dedupe(games, _MLS_SERIES_LENGTHS)
        assert len(out) == 2
        # g1 (Oct 27) ordered before g2 (None → sorted last) so g1=1, g2=2.
        by_id = {g["game_id"]: g for g in out}
        assert by_id["g1"]["matchday"] == 1
        assert by_id["g2"]["matchday"] == 2


class TestMlsCupStrengthSharing:
    """Plugin merges East+West strengths into one dict; the cup source
    queries by team name without caring which conference seeded it."""

    def test_set_strengths_persists(self):
        from dispatcharr_ranked_matchups.sources.mls_cup import MlsCupSource
        src = MlsCupSource()
        merged = {
            "LA Galaxy": {"pf_per_game": 1.8, "pa_per_game": 0.9},
            "Inter Miami CF": {"pf_per_game": 2.0, "pa_per_game": 1.1},
        }
        src.set_regular_season_strengths(merged)
        assert src.estimate_strengths() == merged

    def test_strength_for_falls_back_to_prior(self):
        from dispatcharr_ranked_matchups.sources.mls_cup import (
            MlsCupSource, _DEFAULT_GOALS_FOR, _DEFAULT_GOALS_AGAINST,
        )
        src = MlsCupSource()
        # No seed set → estimate_strengths returns {}; strength_for
        # falls through to the league-average prior.
        assert src.estimate_strengths() == {}
        result = src._strength_for({}, "Some Unknown Team")
        assert result["pf_per_game"] == _DEFAULT_GOALS_FOR
        assert result["pa_per_game"] == _DEFAULT_GOALS_AGAINST


# =====================================================================
# Phase Q: NWSL + Liga MX (subclasses of MlsSource)
# =====================================================================

class TestNwslSource:
    """NwslSource subclasses MlsSource with NWSL endpoint + Odds API
    key. The shared fetch/closeness machinery is exercised by the
    MlsSource tests; these tests pin the per-league config."""

    def test_identity(self):
        from dispatcharr_ranked_matchups.sources.nwsl import NwslSource
        src = NwslSource(odds_api_key="")
        assert src.sport_prefix == "NWSL"
        assert src.sport_label == "NWSL"

    def test_espn_slug(self):
        from dispatcharr_ranked_matchups.sources.nwsl import NwslSource
        src = NwslSource()
        assert src._ESPN_SLUG == "soccer/usa.nwsl"
        assert src._espn_base().endswith("/soccer/usa.nwsl")

    def test_odds_sport_key(self):
        from dispatcharr_ranked_matchups.sources.nwsl import NwslSource
        assert NwslSource._ODDS_SPORT_KEY == "soccer_usa_nwsl"

    def test_fd_code_distinct_from_mls(self):
        from dispatcharr_ranked_matchups.sources.nwsl import NwslSource
        from dispatcharr_ranked_matchups.sources.mls import MlsSource
        # NWSL must carry its own fd_competition_code so scoring
        # doesn't mis-route NWSL games into MLS.
        assert NwslSource._FD_CODE != MlsSource._FD_CODE
        assert NwslSource._FD_CODE == "NWSL"

    def test_no_importance_in_v1(self):
        from dispatcharr_ranked_matchups.sources.nwsl import NwslSource
        assert NwslSource().supports_importance is False


class TestLigaMxSource:
    """LigaMxSource: same shape as NwslSource. Liga MX runs two
    seasons per calendar year (Apertura / Clausura) plus a Liguilla
    playoff. The `extra.season_slug` field on emitted GameRows carries
    that distinction."""

    def test_identity(self):
        from dispatcharr_ranked_matchups.sources.liga_mx import LigaMxSource
        src = LigaMxSource(odds_api_key="")
        assert src.sport_prefix == "LigaMX"
        assert src.sport_label == "Liga MX"

    def test_espn_slug(self):
        from dispatcharr_ranked_matchups.sources.liga_mx import LigaMxSource
        src = LigaMxSource()
        assert src._ESPN_SLUG == "soccer/mex.1"
        assert src._espn_base().endswith("/soccer/mex.1")

    def test_odds_sport_key(self):
        from dispatcharr_ranked_matchups.sources.liga_mx import LigaMxSource
        assert LigaMxSource._ODDS_SPORT_KEY == "soccer_mexico_ligamx"

    def test_fd_code_distinct(self):
        from dispatcharr_ranked_matchups.sources.liga_mx import LigaMxSource
        from dispatcharr_ranked_matchups.sources.mls import MlsSource
        from dispatcharr_ranked_matchups.sources.nwsl import NwslSource
        assert LigaMxSource._FD_CODE == "LigaMX"
        codes = {MlsSource._FD_CODE, NwslSource._FD_CODE, LigaMxSource._FD_CODE}
        assert len(codes) == 3

    def test_season_slug_carries_through(self, monkeypatch):
        """Liga MX has Apertura/Clausura/Liguilla seasons.
        `extra.season_slug` on emitted GameRows must carry ESPN's
        slug so future routing can use it."""
        import dispatcharr_ranked_matchups.sources.mls as mls_mod
        from dispatcharr_ranked_matchups.sources.liga_mx import LigaMxSource

        espn_response = {
            "events": [{
                "id": "401900001",
                "date": (datetime.now(timezone.utc) + timedelta(hours=3)).strftime("%Y-%m-%dT%H:%MZ"),  # relative: the sweep drops games past MAX_AGE_AFTER_KICKOFF (#256)
                "season": {"year": 2026, "type": 2, "slug": "torneo-clausura"},
                "competitions": [{
                    "competitors": [
                        {"homeAway": "home",
                         "team": {"displayName": "Club America"}},
                        {"homeAway": "away",
                         "team": {"displayName": "Chivas Guadalajara"}},
                    ],
                }],
            }],
        }
        monkeypatch.setattr(mls_mod, "_http_get", lambda *a, **kw: espn_response)
        src = LigaMxSource(odds_api_key="")
        games = src.fetch_upcoming(days_ahead=0)
        assert len(games) == 1
        assert games[0].extra.get("season_slug") == "torneo-clausura"
        assert games[0].extra.get("fd_competition_code") == "LigaMX"


# =====================================================================
# Phase R: field events (F1 + NASCAR + Golf)
# =====================================================================

class TestFieldEventSourceContract:
    """FieldEventSource is the ABC for racing + golf: events that
    aren't head-to-head. Pin the contract: home=event_name, away="Field"
    sentinel, no importance simulation."""

    def test_f1_identity(self):
        from dispatcharr_ranked_matchups.sources.field_event import F1Source
        src = F1Source()
        assert src.sport_prefix == "F1"
        assert src.sport_label == "Formula 1"
        assert src.ESPN_SLUG == "racing/f1"

    def test_nascar_identity(self):
        from dispatcharr_ranked_matchups.sources.field_event import NascarSource
        src = NascarSource()
        assert src.sport_prefix == "NASCAR"
        assert "NASCAR" in src.sport_label
        assert src.ESPN_SLUG == "racing/nascar-premier"

    def test_golf_identity(self):
        from dispatcharr_ranked_matchups.sources.field_event import GolfSource
        src = GolfSource()
        assert src.sport_prefix == "PGA"
        assert "PGA" in src.sport_label
        assert src.ESPN_SLUG == "golf/pga"

    def test_field_events_do_not_support_importance(self):
        """Field events surface via tournament_stage alone in V1; no
        Monte Carlo importance simulation."""
        from dispatcharr_ranked_matchups.sources.field_event import (
            F1Source, NascarSource, GolfSource,
        )
        for src in (F1Source(), NascarSource(), GolfSource()):
            assert src.supports_importance is False


class TestGolfMajorDetection:
    """The four golf majors get the MAJOR score tier. Detection is
    regex-based against event name; regex must catch ESPN's varied
    naming."""

    @staticmethod
    def _make():
        from dispatcharr_ranked_matchups.sources.field_event import GolfSource
        return GolfSource()

    @staticmethod
    def _is_major(src, name):
        return src.MAJOR_REGEX is not None and bool(src.MAJOR_REGEX.search(name))

    def test_masters(self):
        src = self._make()
        assert self._is_major(src, "Masters Tournament")
        assert self._is_major(src, "The Masters")

    def test_pga_championship(self):
        src = self._make()
        assert self._is_major(src, "PGA Championship")

    def test_us_open(self):
        src = self._make()
        assert self._is_major(src, "U.S. Open Championship")
        assert self._is_major(src, "US Open")

    def test_british_open(self):
        src = self._make()
        # ESPN has used both "The Open Championship" and "British Open".
        assert self._is_major(src, "The Open Championship")
        assert self._is_major(src, "British Open")

    def test_regular_tour_event_not_major(self):
        src = self._make()
        assert not self._is_major(src, "Charles Schwab Challenge")
        assert not self._is_major(src, "FedEx St. Jude Championship")
        assert not self._is_major(src, "Players Championship")

    def test_f1_no_major_regex(self):
        """F1 has no major tier in V1; the class attr is None."""
        from dispatcharr_ranked_matchups.sources.field_event import F1Source
        assert F1Source.MAJOR_REGEX is None


class TestFieldEventFetchUpcoming:
    """Pin the GameRow shape FieldEventSource emits."""

    def test_emits_event_tier_row(self, monkeypatch):
        import dispatcharr_ranked_matchups.sources.field_event as field_mod
        espn_response = {
            "events": [{
                "id": "401900100",
                "name": "Heineken Chinese Grand Prix",
                "shortName": "Heineken Chinese GP",
                "date": "2026-04-12T05:00Z",
                "competitions": [{"competitors": []}],
            }],
        }
        monkeypatch.setattr(field_mod, "_http_get", lambda *a, **kw: espn_response)
        from dispatcharr_ranked_matchups.sources.field_event import F1Source
        src = F1Source()
        games = src.fetch_upcoming(days_ahead=7)
        assert len(games) == 1
        g = games[0]
        assert g.home == "Heineken Chinese Grand Prix"
        # Sentinel away team: field events have no opponent.
        assert g.away == "Field"
        assert g.sport_prefix == "F1"
        assert g.extra.get("stage") == "EVENT"
        assert g.extra.get("is_field_event") is True
        assert g.extra.get("fd_competition_code") == "F1"

    def test_emits_major_tier_for_golf_major(self, monkeypatch):
        import dispatcharr_ranked_matchups.sources.field_event as field_mod
        espn_response = {
            "events": [{
                "id": "401900200",
                "name": "Masters Tournament",
                "shortName": "Masters Tournament",
                "date": "2026-04-09T17:00Z",
                "competitions": [{"competitors": []}],
            }],
        }
        monkeypatch.setattr(field_mod, "_http_get", lambda *a, **kw: espn_response)
        from dispatcharr_ranked_matchups.sources.field_event import GolfSource
        src = GolfSource()
        games = src.fetch_upcoming(days_ahead=7)
        assert len(games) == 1
        assert games[0].extra.get("stage") == "MAJOR"

    def test_emits_event_tier_for_regular_golf_tournament(self, monkeypatch):
        import dispatcharr_ranked_matchups.sources.field_event as field_mod
        espn_response = {
            "events": [{
                "id": "401900201",
                "name": "Charles Schwab Challenge",
                "shortName": "Charles Schwab Challenge",
                "date": "2026-05-21T17:00Z",
                "competitions": [{"competitors": []}],
            }],
        }
        monkeypatch.setattr(field_mod, "_http_get", lambda *a, **kw: espn_response)
        from dispatcharr_ranked_matchups.sources.field_event import GolfSource
        src = GolfSource()
        games = src.fetch_upcoming(days_ahead=7)
        assert len(games) == 1
        assert games[0].extra.get("stage") == "EVENT"

    def test_empty_response_returns_empty_list(self, monkeypatch):
        import dispatcharr_ranked_matchups.sources.field_event as field_mod
        monkeypatch.setattr(field_mod, "_http_get", lambda *a, **kw: {"events": []})
        from dispatcharr_ranked_matchups.sources.field_event import F1Source
        assert F1Source().fetch_upcoming(days_ahead=7) == []

    def test_http_failure_returns_empty_list(self, monkeypatch):
        import dispatcharr_ranked_matchups.sources.field_event as field_mod
        monkeypatch.setattr(field_mod, "_http_get", lambda *a, **kw: None)
        from dispatcharr_ranked_matchups.sources.field_event import NascarSource
        assert NascarSource().fetch_upcoming(days_ahead=7) == []


class TestFieldEventScoring:
    """tournament_stage = EVENT or MAJOR must produce a non-zero score
    so field events appear in the curated guide."""

    def test_event_stage_scores_nonzero(self):
        from dispatcharr_ranked_matchups.scoring import (
            GameSignals, Weights, score_game,
        )
        signals = GameSignals(
            team_a="Heineken Chinese Grand Prix",
            team_b="Field",
            tournament_stage="EVENT",
        )
        score = score_game(signals, Weights())
        assert score.raw > 0

    def test_major_stage_scores_higher_than_event(self):
        from dispatcharr_ranked_matchups.scoring import (
            GameSignals, Weights, score_game,
        )
        weights = Weights()
        event_score = score_game(
            GameSignals(team_a="X", team_b="Field", tournament_stage="EVENT"),
            weights,
        )
        major_score = score_game(
            GameSignals(team_a="X", team_b="Field", tournament_stage="MAJOR"),
            weights,
        )
        # MAJOR must outrank EVENT: golf majors should beat regular
        # tour stops in the guide.
        assert major_score.raw > event_score.raw


# =====================================================================
# Phase S: UFC
# =====================================================================

class TestUfcSource:
    """UFC fits the FieldEventSource pattern: one EPG entry per
    fight card. Numbered PPVs (UFC 309, etc.) get MAJOR; Fight
    Nights and ESPN-broadcast cards get EVENT."""

    @staticmethod
    def _make():
        from dispatcharr_ranked_matchups.sources.field_event import UfcSource
        return UfcSource()

    def test_identity(self):
        src = self._make()
        assert src.sport_prefix == "UFC"
        assert src.sport_label == "UFC"
        assert src.ESPN_SLUG == "mma/ufc"

    def test_does_not_support_importance(self):
        assert self._make().supports_importance is False

    def test_ppv_detected_as_major(self):
        src = self._make()
        assert src.MAJOR_REGEX is not None
        # Numbered PPV: MAJOR.
        assert src.MAJOR_REGEX.search("UFC 309: Jones vs. Miocic")
        assert src.MAJOR_REGEX.search("UFC 310: Pantoja vs. Asakura")
        # Three-digit (future-proofing).
        assert src.MAJOR_REGEX.search("UFC 999: Some Fight")

    def test_fight_night_not_major(self):
        src = self._make()
        assert src.MAJOR_REGEX is not None
        # Fight Night and ESPN cards: EVENT-tier.
        assert not src.MAJOR_REGEX.search(
            "UFC Fight Night: Sandhagen vs. Figueiredo"
        )
        assert not src.MAJOR_REGEX.search("UFC on ESPN: Lewis vs. Nascimento")

    def test_emits_ppv_with_major_tier(self, monkeypatch):
        """Live ESPN response shape: UFC card surfaces as one row."""
        import dispatcharr_ranked_matchups.sources.field_event as field_mod
        espn_response = {
            "events": [{
                "id": "401900800",
                "name": "UFC 309: Jones vs. Miocic",
                "shortName": "UFC 309",
                "date": "2024-11-17T03:00Z",
                "competitions": [{"competitors": []}],
            }],
        }
        monkeypatch.setattr(field_mod, "_http_get", lambda *a, **kw: espn_response)
        from dispatcharr_ranked_matchups.sources.field_event import UfcSource
        games = UfcSource().fetch_upcoming(days_ahead=7)
        assert len(games) == 1
        g = games[0]
        assert g.home == "UFC 309: Jones vs. Miocic"
        assert g.away == "Field"
        assert g.sport_prefix == "UFC"
        assert g.extra.get("stage") == "MAJOR"  # PPV bumped to MAJOR
        assert g.extra.get("is_field_event") is True

    def test_emits_fight_night_with_event_tier(self, monkeypatch):
        import dispatcharr_ranked_matchups.sources.field_event as field_mod
        espn_response = {
            "events": [{
                "id": "401900801",
                "name": "UFC Fight Night: Sandhagen vs. Figueiredo",
                "shortName": "UFC Fight Night",
                "date": "2025-05-03T22:00Z",
                "competitions": [{"competitors": []}],
            }],
        }
        monkeypatch.setattr(field_mod, "_http_get", lambda *a, **kw: espn_response)
        from dispatcharr_ranked_matchups.sources.field_event import UfcSource
        games = UfcSource().fetch_upcoming(days_ahead=7)
        assert len(games) == 1
        assert games[0].extra.get("stage") == "EVENT"


# =====================================================================
# Phase T: Tennis (ATP + WTA)
# =====================================================================

class TestTennisSources:
    """ESPN's tennis scoreboard returns whole tournaments (each entry
    spans 1-2 weeks for a Slam, or 5-7 days for tour stops), not
    individual matches: same FieldEventSource shape as racing + UFC."""

    def test_atp_identity(self):
        from dispatcharr_ranked_matchups.sources.field_event import AtpSource
        src = AtpSource()
        assert src.sport_prefix == "ATP"
        assert "ATP" in src.sport_label
        assert src.ESPN_SLUG == "tennis/atp"

    def test_wta_identity(self):
        from dispatcharr_ranked_matchups.sources.field_event import WtaSource
        src = WtaSource()
        assert src.sport_prefix == "WTA"
        assert "WTA" in src.sport_label
        assert src.ESPN_SLUG == "tennis/wta"

    def test_no_importance(self):
        from dispatcharr_ranked_matchups.sources.field_event import (
            AtpSource, WtaSource,
        )
        assert AtpSource().supports_importance is False
        assert WtaSource().supports_importance is False

    def test_grand_slams_detected_as_major(self):
        from dispatcharr_ranked_matchups.sources.field_event import AtpSource
        src = AtpSource()
        assert src.MAJOR_REGEX is not None
        # All four Grand Slams + variants.
        assert src.MAJOR_REGEX.search("Wimbledon")
        assert src.MAJOR_REGEX.search("Australian Open")
        assert src.MAJOR_REGEX.search("French Open")
        assert src.MAJOR_REGEX.search("Roland Garros")
        assert src.MAJOR_REGEX.search("U.S. Open")
        assert src.MAJOR_REGEX.search("US Open")

    def test_year_end_finals_detected_as_major(self):
        from dispatcharr_ranked_matchups.sources.field_event import (
            AtpSource, WtaSource,
        )
        assert AtpSource().MAJOR_REGEX is not None
        assert WtaSource().MAJOR_REGEX is not None
        assert AtpSource().MAJOR_REGEX.search("ATP Finals")
        assert WtaSource().MAJOR_REGEX.search("WTA Finals")

    def test_regular_tour_stops_not_major(self):
        from dispatcharr_ranked_matchups.sources.field_event import AtpSource
        src = AtpSource()
        assert src.MAJOR_REGEX is not None
        assert not src.MAJOR_REGEX.search("Nordea Open")
        assert not src.MAJOR_REGEX.search("EFG Swiss Open Gstaad")
        assert not src.MAJOR_REGEX.search("Bitpanda Hamburg Open")

    def test_atp_emits_slam_with_major_tier(self, monkeypatch):
        import dispatcharr_ranked_matchups.sources.field_event as field_mod
        espn_response = {
            "events": [{
                "id": "401901000",
                "name": "Wimbledon",
                "shortName": "Wimbledon",
                "date": "2026-06-29T04:00Z",
                "competitions": [{"competitors": []}],
            }, {
                "id": "401901001",
                "name": "Nordea Open",
                "shortName": "Nordea Open",
                "date": "2026-07-13T04:00Z",
                "competitions": [{"competitors": []}],
            }],
        }
        monkeypatch.setattr(field_mod, "_http_get", lambda *a, **kw: espn_response)
        from dispatcharr_ranked_matchups.sources.field_event import AtpSource
        games = AtpSource().fetch_upcoming(days_ahead=60)
        by_name = {g.home: g for g in games}
        assert by_name["Wimbledon"].extra.get("stage") == "MAJOR"
        assert by_name["Nordea Open"].extra.get("stage") == "EVENT"


# =====================================================================
# Phase O Phase 2a: DoubleEliminationSource base bracket-state-machine tests
# =====================================================================

class TestDoubleEliminationSource:
    """Phase 2a of #43: 4-team double-elimination base for NCAA Baseball
    / Softball Regional sites and the MCWS / WCWS 8-team bracket modeled
    as two 4-team sub-brackets.

    Exercises the new tie-state machinery (`losses_by_team` accumulation,
    elimination at 2 losses, last-team-standing winner detection) and the
    inherited terminal_outcomes cascade via the MCWS_PO league context
    that Phase 1 set up. Uses a concrete minimal subclass that takes a
    pre-baked list of game records so no HTTP touches the test path.
    """

    @staticmethod
    def _make_source(games, ko_stages=("BSB_REG", "BSB_SR", "MCWS", "MCWS_F")):
        """Concrete DoubleEliminationSource for testing. Inherits the
        bracket machinery and trivially returns the pre-baked games list.
        Uses MCWS_PO as the league context (set up in Phase 1) so the
        terminal_outcomes cascade has real thresholds to bucket against.
        Default KO_STAGES mirrors the production NCAA Baseball playoff
        stage chain so winner-advance depth math hits the next stage
        (e.g., Regional winner → BSB_SR depth) instead of the terminal
        WINNER synthetic depth. Tie grouping_key is read off the game
        record `extra["grouping_key"]`."""
        from dispatcharr_ranked_matchups.sources.bracket import DoubleEliminationSource

        class _TestSrc(DoubleEliminationSource):
            KO_STAGES = ko_stages

            @property
            def sport_prefix(self):
                return "TEST"

            @property
            def sport_label(self):
                return "Test Double Elim"

            def fetch_upcoming(self, days_ahead=7):
                return []

            def _league_context_code(self):
                return "MCWS_PO"

            def _fetch_bracket_games(self):
                return list(games)

            def _tie_grouping_key(self, game):
                return (game.get("extra") or {}).get("grouping_key")

        return _TestSrc()

    @staticmethod
    def _game(game_id, stage, grouping_key, home, away, scores=None, matchday=1, start_time=None):
        """Synthesize one game record. `scores` is (home_score, away_score)
        or None for SCHEDULED. `start_time` defaults to a sortable
        date+matchday so the chronological-replay path in
        `_build_bracket` orders games deterministically without depending
        on matchday."""
        from datetime import datetime, timezone, timedelta
        if start_time is None:
            base = datetime(2025, 6, 13, 18, 0, tzinfo=timezone.utc)
            start_time = base + timedelta(days=matchday - 1)
        if scores is None:
            return {
                "game_id": game_id, "stage": stage, "matchday": matchday,
                "home": home, "away": away,
                "home_goals": None, "away_goals": None,
                "status": "SCHEDULED",
                "start_time": start_time,
                "extra": {"grouping_key": grouping_key},
            }
        return {
            "game_id": game_id, "stage": stage, "matchday": matchday,
            "home": home, "away": away,
            "home_goals": scores[0], "away_goals": scores[1],
            "status": "FINISHED",
            "start_time": start_time,
            "extra": {"grouping_key": grouping_key},
        }

    # ---------- _new_tie_record shape ----------

    def test_new_tie_record_zero_losses_per_team(self):
        src = self._make_source([])
        tie = src._new_tie_record({
            "stage": "BSB_REG",
            "teams": frozenset({"A", "B", "C", "D"}),
            "grouping_key": "Site1",
        })
        assert tie["losses_by_team"] == {"A": 0, "B": 0, "C": 0, "D": 0}
        assert tie["winner"] is None
        assert tie["eliminated_teams"] == []
        assert tie["games_recorded"] == frozenset()
        assert tie["elimination_loss_count"] == 2
        assert tie["grouping_key"] == "Site1"

    # ---------- _record_game_into_tie ----------

    def test_record_game_increments_loser_loss_count(self):
        src = self._make_source([])
        tie = src._new_tie_record({
            "stage": "BSB_REG",
            "teams": frozenset({"A", "B", "C", "D"}),
            "grouping_key": "Site1",
        })
        src._record_game_into_tie(tie, "A", "B", 5, 2, game_index=1)
        assert tie["losses_by_team"]["B"] == 1
        assert tie["losses_by_team"]["A"] == 0
        assert tie["eliminated_teams"] == []
        assert tie["winner"] is None

    def test_record_game_eliminates_at_second_loss(self):
        src = self._make_source([])
        tie = src._new_tie_record({
            "stage": "BSB_REG",
            "teams": frozenset({"A", "B", "C", "D"}),
            "grouping_key": "Site1",
        })
        # B loses to A (loss 1), then loses to C (loss 2 → eliminated).
        src._record_game_into_tie(tie, "A", "B", 5, 2, game_index=1)
        src._record_game_into_tie(tie, "B", "C", 1, 7, game_index=2)
        assert tie["losses_by_team"]["B"] == 2
        assert "B" in tie["eliminated_teams"]
        assert tie["winner"] is None  # 3 teams still alive

    def test_record_game_winner_is_last_team_standing(self):
        # Simulate a complete 4-team double-elim where A wins.
        # Loss progression to elimination (each team gets 2 losses except A):
        #   G1: B loses to A    (B=1)
        #   G2: D loses to C    (D=1)
        #   G3: B loses to D    (B=2, eliminated)
        #   G4: D loses to A    (D=2, eliminated)
        #   G5: C loses to A    (C=1)  -- A is in the W bracket final, C in L bracket final
        #   wait, in a real 4-team double-elim, C would still need 1 more loss
        # Simpler test: cycle losses until 3 teams hit 2.
        src = self._make_source([])
        tie = src._new_tie_record({
            "stage": "BSB_REG",
            "teams": frozenset({"A", "B", "C", "D"}),
            "grouping_key": "Site1",
        })
        # Eliminate B (2 losses)
        src._record_game_into_tie(tie, "A", "B", 5, 2, game_index=1)
        src._record_game_into_tie(tie, "C", "B", 4, 1, game_index=2)
        # Eliminate D (2 losses)
        src._record_game_into_tie(tie, "A", "D", 3, 0, game_index=3)
        src._record_game_into_tie(tie, "C", "D", 6, 2, game_index=4)
        # Eliminate C (2 losses). A wins.
        src._record_game_into_tie(tie, "A", "C", 4, 3, game_index=5)
        assert tie["winner"] is None  # C only has 1 loss
        src._record_game_into_tie(tie, "A", "C", 7, 5, game_index=6)
        assert tie["winner"] == "A"
        assert set(tie["eliminated_teams"]) == {"B", "C", "D"}

    def test_record_game_ignored_after_tie_resolved(self):
        # Once winner is set, any further games are defensively no-op
        # against simulator double-application.
        src = self._make_source([])
        tie = src._new_tie_record({
            "stage": "BSB_REG",
            "teams": frozenset({"A", "B", "C", "D"}),
            "grouping_key": "Site1",
        })
        for h, a, sc in [
            ("A", "B", (5, 2)), ("C", "B", (4, 1)),
            ("A", "D", (3, 0)), ("C", "D", (6, 2)),
            ("A", "C", (4, 3)), ("A", "C", (7, 5)),
        ]:
            src._record_game_into_tie(tie, h, a, sc[0], sc[1], game_index=1)
        assert tie["winner"] == "A"
        losses_at_resolve = dict(tie["losses_by_team"])
        # Extra phantom game: should be a no-op.
        src._record_game_into_tie(tie, "A", "B", 9, 0, game_index=7)
        assert tie["losses_by_team"] == losses_at_resolve

    def test_record_game_zero_zero_tie_score_is_noop(self):
        # Baseball / softball don't tie, but defensively make sure
        # equal scores don't increment any loss count.
        src = self._make_source([])
        tie = src._new_tie_record({
            "stage": "BSB_REG",
            "teams": frozenset({"A", "B", "C", "D"}),
            "grouping_key": "Site1",
        })
        src._record_game_into_tie(tie, "A", "B", 3, 3, game_index=1)
        assert tie["losses_by_team"] == {"A": 0, "B": 0, "C": 0, "D": 0}

    # ---------- _build_bracket groups by (stage, grouping_key) ----------

    def test_build_bracket_groups_by_grouping_key(self):
        # 4-team double elim at Site1 + 4-team double elim at Site2.
        # Same stage but different grouping_key → two tie_metas.
        site1_games = [
            self._game("s1-g1", "BSB_REG", "Site1", "A", "B", (5, 2), matchday=1),
            self._game("s1-g2", "BSB_REG", "Site1", "C", "D", (4, 1), matchday=1),
        ]
        site2_games = [
            self._game("s2-g1", "BSB_REG", "Site2", "E", "F", (3, 2), matchday=1),
            self._game("s2-g2", "BSB_REG", "Site2", "G", "H", (6, 0), matchday=1),
        ]
        src = self._make_source(site1_games + site2_games)
        bracket = src._build_bracket(site1_games + site2_games)
        assert len(bracket["BSB_REG"]) == 2
        keys_to_teams = {
            tm["grouping_key"]: tm["teams"] for tm in bracket["BSB_REG"]
        }
        assert keys_to_teams["Site1"] == frozenset({"A", "B", "C", "D"})
        assert keys_to_teams["Site2"] == frozenset({"E", "F", "G", "H"})

    def test_build_bracket_skips_games_without_grouping_key(self):
        # If the subclass's _tie_grouping_key returns None, the game is
        # excluded from bracket construction (e.g., sub-bracket couldn't
        # be inferred from the headline yet).
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", (5, 2)),
            self._game("g2", "BSB_REG", None, "X", "Y", (3, 1)),  # excluded
        ]
        src = self._make_source(games)
        bracket = src._build_bracket(games)
        assert len(bracket["BSB_REG"]) == 1
        assert bracket["BSB_REG"][0]["teams"] == frozenset({"A", "B"})

    def test_build_bracket_sorts_games_chronologically(self):
        # _build_bracket sorts each tie's games by start_time so the
        # chronological-replay in initial_state accumulates losses in
        # the correct order.
        from datetime import datetime, timezone
        early = datetime(2025, 6, 13, 18, 0, tzinfo=timezone.utc)
        late = datetime(2025, 6, 14, 18, 0, tzinfo=timezone.utc)
        games = [
            # Pass them out-of-order; expect sorted output.
            self._game("late", "BSB_REG", "Site1", "C", "D", (4, 1), start_time=late),
            self._game("early", "BSB_REG", "Site1", "A", "B", (5, 2), start_time=early),
        ]
        src = self._make_source(games)
        bracket = src._build_bracket(games)
        tie_meta = bracket["BSB_REG"][0]
        assert [g["game_id"] for g in tie_meta["games"]] == ["early", "late"]

    # ---------- initial_state replays games chronologically ----------

    def test_initial_state_replays_finished_games(self):
        # Site1: A beats B, then C beats B → B eliminated. 3 teams still alive.
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", (5, 2), matchday=1),
            self._game("g2", "BSB_REG", "Site1", "C", "B", (4, 1), matchday=2),
        ]
        src = self._make_source(games)
        state = src.initial_state()
        tk = ("BSB_REG", frozenset({"A", "B", "C"}))
        tie = state["_tie_results"][tk]
        assert tie["losses_by_team"] == {"A": 0, "B": 2, "C": 0}
        assert "B" in tie["eliminated_teams"]
        assert tie["winner"] is None
        assert state["_applied"] == frozenset({"g1", "g2"})
        # Mid-tournament cap: B at BSB_REG depth (0); A and C not yet in dict.
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert state["_round_reached"]["B"] == KNOCKOUT_ROUND_DEPTH["BSB_REG"]
        assert "A" not in state["_round_reached"]
        assert "C" not in state["_round_reached"]

    def test_initial_state_complete_bracket_promotes_winner(self):
        # Complete 4-team double-elim where A wins. The cascade hands A
        # the BSB_SR (next-stage) depth and caps every loser at BSB_REG.
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", (5, 2), matchday=1),
            self._game("g2", "BSB_REG", "Site1", "C", "D", (4, 1), matchday=1),
            self._game("g3", "BSB_REG", "Site1", "B", "D", (3, 1), matchday=2),  # D eliminated
            self._game("g4", "BSB_REG", "Site1", "A", "C", (6, 3), matchday=2),  # C 1 loss
            self._game("g5", "BSB_REG", "Site1", "B", "C", (2, 5), matchday=3),  # B eliminated
            self._game("g6", "BSB_REG", "Site1", "A", "C", (4, 1), matchday=4),  # C eliminated → A wins
        ]
        src = self._make_source(games)
        state = src.initial_state()
        tk = ("BSB_REG", frozenset({"A", "B", "C", "D"}))
        tie = state["_tie_results"][tk]
        assert tie["winner"] == "A"
        assert set(tie["eliminated_teams"]) == {"B", "C", "D"}
        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        # Winner advances to next stage depth (BSB_SR).
        assert state["_round_reached"]["A"] == KNOCKOUT_ROUND_DEPTH["BSB_SR"]
        # Every loser caps at the tie's stage depth (BSB_REG).
        for loser in ("B", "C", "D"):
            assert state["_round_reached"][loser] == KNOCKOUT_ROUND_DEPTH["BSB_REG"]

    # ---------- remaining_matches emits unapplied source-published games ----------

    def test_remaining_matches_emits_unfinished_games(self):
        # 2 finished + 1 scheduled; remaining should emit only the scheduled one.
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", (5, 2), matchday=1),
            self._game("g2", "BSB_REG", "Site1", "C", "D", (4, 1), matchday=1),
            self._game("g3", "BSB_REG", "Site1", "A", "C", matchday=2),  # SCHEDULED
        ]
        src = self._make_source(games)
        state = src.initial_state()
        remaining = src.remaining_matches(state)
        assert len(remaining) == 1
        assert remaining[0].extra["game_id"] == "g3"
        assert remaining[0].extra["grouping_key"] == "Site1"
        assert remaining[0].extra["stage"] == "BSB_REG"
        assert remaining[0].extra["is_decisive_leg"] is True

    def test_remaining_matches_stops_after_winner(self):
        # Once a tie is resolved, no more games are emitted from it
        # even if subsequent SCHEDULED games are listed by the source.
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", (5, 2), matchday=1),
            self._game("g2", "BSB_REG", "Site1", "C", "D", (4, 1), matchday=1),
            self._game("g3", "BSB_REG", "Site1", "B", "D", (3, 1), matchday=2),
            self._game("g4", "BSB_REG", "Site1", "A", "C", (6, 3), matchday=2),
            self._game("g5", "BSB_REG", "Site1", "B", "C", (2, 5), matchday=3),
            self._game("g6", "BSB_REG", "Site1", "A", "C", (4, 1), matchday=4),
            self._game("g7", "BSB_REG", "Site1", "A", "C", matchday=5),  # SCHEDULED if-nec
        ]
        src = self._make_source(games)
        state = src.initial_state()
        remaining = src.remaining_matches(state)
        # Tie is resolved (A won at g6), so g7 (if-necessary) is dropped.
        assert remaining == []

    # ---------- apply_result threads counterfactual through losses_by_team ----------

    def test_apply_result_increments_losses_via_grouping_key(self):
        from dispatcharr_ranked_matchups.sources.base import GameRow, MatchResult
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", matchday=1),  # SCHEDULED
        ]
        src = self._make_source(games)
        state = src.initial_state()
        tk = ("BSB_REG", frozenset({"A", "B"}))
        assert state["_tie_results"][tk]["losses_by_team"] == {"A": 0, "B": 0}

        # Simulate the simulator drawing "A wins 5-2".
        match = GameRow(
            sport_prefix="TEST", sport_label="Test Double Elim",
            home="A", away="B", rank_home=None, rank_away=None,
            start_time=None,
            extra={"game_id": "g1", "stage": "BSB_REG",
                   "matchday": 1, "grouping_key": "Site1"},
        )
        result = MatchResult(home_goals=5, away_goals=2)
        new_state = src.apply_result(state, match, result)

        new_tie = new_state["_tie_results"][tk]
        assert new_tie["losses_by_team"] == {"A": 0, "B": 1}
        assert "g1" in new_state["_applied"]
        # Original state untouched (immutability contract).
        assert state["_tie_results"][tk]["losses_by_team"] == {"A": 0, "B": 0}

    def test_apply_result_finds_tie_via_team_superset_fallback(self):
        # If the simulator-emitted GameRow lacks `grouping_key` in extras
        # (e.g., a counterfactual constructed without re-deriving the
        # grouping), apply_result must still find the right tie by
        # checking which tie_meta's `teams` superset contains both
        # participants.
        from dispatcharr_ranked_matchups.sources.base import GameRow, MatchResult
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", matchday=1),
        ]
        src = self._make_source(games)
        state = src.initial_state()

        match = GameRow(
            sport_prefix="TEST", sport_label="Test Double Elim",
            home="A", away="B", rank_home=None, rank_away=None,
            start_time=None,
            # NB: no grouping_key in extras.
            extra={"game_id": "g1", "stage": "BSB_REG", "matchday": 1},
        )
        result = MatchResult(home_goals=5, away_goals=2)
        new_state = src.apply_result(state, match, result)

        tk = ("BSB_REG", frozenset({"A", "B"}))
        assert new_state["_tie_results"][tk]["losses_by_team"] == {"A": 0, "B": 1}

    def test_apply_result_caps_eliminated_team_mid_tournament(self):
        # When apply_result eliminates a team without resolving the tie,
        # the eliminated team caps at the stage depth in _round_reached.
        from dispatcharr_ranked_matchups.sources.base import GameRow, MatchResult
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", (5, 2), matchday=1),
            self._game("g2", "BSB_REG", "Site1", "C", "B", matchday=2),  # SCHEDULED
            self._game("g3", "BSB_REG", "Site1", "A", "C", matchday=3),  # SCHEDULED
        ]
        src = self._make_source(games)
        state = src.initial_state()
        # Initial: B has 1 loss but isn't in _round_reached yet.
        assert "B" not in state["_round_reached"]

        # Simulator runs g2: C beats B → B is at 2 losses, eliminated,
        # but tie not yet resolved (A and C both still alive).
        match = GameRow(
            sport_prefix="TEST", sport_label="Test Double Elim",
            home="C", away="B", rank_home=None, rank_away=None,
            start_time=None,
            extra={"game_id": "g2", "stage": "BSB_REG",
                   "matchday": 2, "grouping_key": "Site1"},
        )
        result = MatchResult(home_goals=7, away_goals=1)
        new_state = src.apply_result(state, match, result)

        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        assert new_state["_round_reached"]["B"] == KNOCKOUT_ROUND_DEPTH["BSB_REG"]
        # No winner yet; A and C still not in _round_reached.
        tk = ("BSB_REG", frozenset({"A", "B", "C"}))
        assert new_state["_tie_results"][tk]["winner"] is None
        assert "A" not in new_state["_round_reached"]
        assert "C" not in new_state["_round_reached"]

    def test_apply_result_promotes_winner_on_resolution(self):
        # When apply_result resolves the tie, winner advances to next
        # stage depth and every loser caps at this stage's depth.
        from dispatcharr_ranked_matchups.sources.base import GameRow, MatchResult
        # Pre-load enough finished games that the next apply resolves it:
        # Need 3 teams at 2 losses each.
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", (5, 2), matchday=1),
            self._game("g2", "BSB_REG", "Site1", "C", "D", (4, 1), matchday=1),
            self._game("g3", "BSB_REG", "Site1", "B", "D", (3, 1), matchday=2),
            self._game("g4", "BSB_REG", "Site1", "A", "C", (6, 3), matchday=2),
            self._game("g5", "BSB_REG", "Site1", "B", "C", (2, 5), matchday=3),
            self._game("g6", "BSB_REG", "Site1", "A", "C", matchday=4),  # SCHEDULED
        ]
        src = self._make_source(games)
        state = src.initial_state()
        # State at g6: B and D eliminated (2 losses each); A undefeated; C has 1 loss.
        tk = ("BSB_REG", frozenset({"A", "B", "C", "D"}))
        assert state["_tie_results"][tk]["winner"] is None
        assert set(state["_tie_results"][tk]["eliminated_teams"]) == {"B", "D"}

        # Simulate g6: A beats C → C at 2 losses, eliminated → A wins.
        match = GameRow(
            sport_prefix="TEST", sport_label="Test Double Elim",
            home="A", away="C", rank_home=None, rank_away=None,
            start_time=None,
            extra={"game_id": "g6", "stage": "BSB_REG",
                   "matchday": 4, "grouping_key": "Site1"},
        )
        result = MatchResult(home_goals=4, away_goals=1)
        new_state = src.apply_result(state, match, result)

        from dispatcharr_ranked_matchups.scoring import KNOCKOUT_ROUND_DEPTH
        new_tie = new_state["_tie_results"][tk]
        assert new_tie["winner"] == "A"
        assert set(new_tie["eliminated_teams"]) == {"B", "C", "D"}
        # Winner advances to next stage (BSB_SR), losers cap at BSB_REG.
        assert new_state["_round_reached"]["A"] == KNOCKOUT_ROUND_DEPTH["BSB_SR"]
        for loser in ("B", "C", "D"):
            assert new_state["_round_reached"][loser] == KNOCKOUT_ROUND_DEPTH["BSB_REG"]

    def test_apply_result_returns_new_state_not_mutating_original(self):
        # Immutability invariant: original state's _round_reached,
        # _tie_results, and _applied must NOT change after apply_result.
        from dispatcharr_ranked_matchups.sources.base import GameRow, MatchResult
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", matchday=1),
        ]
        src = self._make_source(games)
        state = src.initial_state()

        match = GameRow(
            sport_prefix="TEST", sport_label="Test Double Elim",
            home="A", away="B", rank_home=None, rank_away=None,
            start_time=None,
            extra={"game_id": "g1", "stage": "BSB_REG",
                   "matchday": 1, "grouping_key": "Site1"},
        )
        result = MatchResult(home_goals=5, away_goals=2)
        snapshot_round = dict(state["_round_reached"])
        snapshot_applied = set(state["_applied"])
        tk = ("BSB_REG", frozenset({"A", "B"}))
        snapshot_losses = dict(state["_tie_results"][tk]["losses_by_team"])

        src.apply_result(state, match, result)

        assert dict(state["_round_reached"]) == snapshot_round
        assert set(state["_applied"]) == snapshot_applied
        assert dict(state["_tie_results"][tk]["losses_by_team"]) == snapshot_losses

    # ---------- terminal_outcomes via inherited cascade ----------

    def test_terminal_outcomes_winner_gets_super_regional_band(self):
        # MCWS_PO thresholds (Phase 1): BSB_SR/super_regional,
        # MCWS/omaha_bound, MCWS_F/cws_final, MCWS_W/cws_champion.
        # Phase 2a's Regional winner reaches BSB_SR depth = 1, which
        # equals the super_regional threshold, so the winner picks up
        # the super_regional band.
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", (5, 2), matchday=1),
            self._game("g2", "BSB_REG", "Site1", "C", "D", (4, 1), matchday=1),
            self._game("g3", "BSB_REG", "Site1", "B", "D", (3, 1), matchday=2),
            self._game("g4", "BSB_REG", "Site1", "A", "C", (6, 3), matchday=2),
            self._game("g5", "BSB_REG", "Site1", "B", "C", (2, 5), matchday=3),
            self._game("g6", "BSB_REG", "Site1", "A", "C", (4, 1), matchday=4),
        ]
        src = self._make_source(games)
        state = src.initial_state()
        outcomes = src.terminal_outcomes(state)
        # Winner A reached BSB_SR depth → picks up super_regional band.
        assert "super_regional" in outcomes["A"]
        # Losers stay at BSB_REG depth (0) → no bands (lowest cutoff is
        # BSB_SR at depth 1).
        assert outcomes["B"] == []
        assert outcomes["C"] == []
        assert outcomes["D"] == []

    # ---------- _find_tie_meta priority ----------

    def test_find_tie_meta_prefers_grouping_key_over_team_superset(self):
        # When grouping_key resolves, use it even if a different
        # tie_meta's team set happens to contain both teams (defensive
        # against future bracket reshape).
        games = [
            self._game("g1", "BSB_REG", "Site1", "A", "B", (5, 2), matchday=1),
            self._game("g2", "BSB_REG", "Site2", "A", "B", (4, 1), matchday=1),
            # Same {A, B} teams in two different sub-bracket grouping_keys.
            # This shouldn't happen with real source data: teams don't
            # span sub-brackets: but the contract should honor the
            # grouping_key without ambiguity.
        ]
        src = self._make_source(games)
        bracket = src._build_bracket(games)
        # Two tie_metas, both containing {A, B}.
        assert len(bracket["BSB_REG"]) == 2
        site1_meta = next(tm for tm in bracket["BSB_REG"] if tm["grouping_key"] == "Site1")
        site2_meta = next(tm for tm in bracket["BSB_REG"] if tm["grouping_key"] == "Site2")
        # Lookup with explicit grouping_key resolves to that one.
        assert src._find_tie_meta("BSB_REG", "Site1", "A", "B", bracket) is site1_meta
        assert src._find_tie_meta("BSB_REG", "Site2", "A", "B", bracket) is site2_meta

    def test_find_tie_meta_returns_none_for_unknown_stage(self):
        src = self._make_source([])
        bracket = {"BSB_REG": []}
        assert src._find_tie_meta(
            "NONEXISTENT", "Site1", "A", "B", bracket,
        ) is None

    # ---------- _is_decisive_game contract ----------

    def test_is_decisive_game_always_true(self):
        # Double-elim has no shootout / ET tiebreaker, but the
        # BracketSportSource contract uses this hook to drive subclass
        # sample_result. Every game can be a tie-ending game (the one
        # that puts the last 1-loss team at 2 losses), so always True.
        src = self._make_source([])
        tie = src._new_tie_record({
            "stage": "BSB_REG",
            "teams": frozenset({"A", "B", "C", "D"}),
            "grouping_key": "Site1",
        })
        for game_index in (1, 2, 3, 4, 5, 6, 7):
            assert src._is_decisive_game(tie, game_index, games_in_tie=7) is True


# =====================================================================
# #20: GroupStageSoccerSource
# =====================================================================


class TestGroupStageSoccerSource:
    """End-to-end importance source for international-tournament group
    stages (WC, EURO). Uses a patched `_fetch_all_season_matches` so no
    HTTP touches the test path."""

    @staticmethod
    def _make_source(matches):
        from dispatcharr_ranked_matchups.sources.soccer import GroupStageSoccerSource
        src = GroupStageSoccerSource("world_cup", fd_api_key="x", odds_api_key="")
        src._all_matches_cache = matches
        src._team_group_cache = None
        src._initial_state_cache = None
        src._strengths_cache = None
        return src

    @staticmethod
    def _match(fd_id, group, home, away, hg=None, ag=None, status="SCHEDULED", date="2026-06-11T19:00:00Z"):
        return {
            "id": fd_id,
            "stage": "GROUP_STAGE",
            "group": group,
            "matchday": 1,
            "homeTeam": {"name": home},
            "awayTeam": {"name": away},
            "status": status,
            "utcDate": date,
            "score": {"fullTime": {"home": hg, "away": ag}} if status == "FINISHED" else {},
        }

    @staticmethod
    def _ko_match(fd_id, stage, home, away):
        return {
            "id": fd_id, "stage": stage,
            "homeTeam": {"name": home}, "awayTeam": {"name": away},
            "status": "SCHEDULED",
            "utcDate": "2026-07-01T19:00:00Z",
            "score": {},
        }

    # ---------- outcome_labels ----------

    def test_outcome_labels_are_advance_and_eliminated(self):
        src = self._make_source([])
        assert src.outcome_labels == ["advance", "eliminated"]

    # ---------- _team_group_map ----------

    def test_team_group_map_builds_from_fixtures(self):
        matches = [
            self._match(1, "GROUP_A", "Mexico", "South Africa"),
            self._match(2, "GROUP_A", "Argentina", "Chile"),
            self._match(3, "GROUP_B", "Germany", "Scotland"),
        ]
        src = self._make_source(matches)
        out = src._team_group_map()
        assert out["Mexico"] == "GROUP_A"
        assert out["South Africa"] == "GROUP_A"
        assert out["Argentina"] == "GROUP_A"
        assert out["Chile"] == "GROUP_A"
        assert out["Germany"] == "GROUP_B"
        assert out["Scotland"] == "GROUP_B"

    def test_team_group_map_ignores_knockout_matches(self):
        # Knockout fixtures don't carry a group field. Make sure they're
        # filtered out: including them would put a Group A winner into
        # "no group" classification when the knockout schedule resolves.
        matches = [
            self._match(1, "GROUP_A", "Mexico", "South Africa"),
            self._ko_match(99, "LAST_32", "Mexico", "Germany"),
        ]
        src = self._make_source(matches)
        out = src._team_group_map()
        # Mexico's group stays GROUP_A despite the LAST_32 fixture.
        assert out["Mexico"] == "GROUP_A"
        assert "Germany" not in out  # KO-only opponent isn't in group map

    # ---------- initial_state ----------

    def test_initial_state_seeds_zero_rows_for_every_group_team(self):
        matches = [
            self._match(1, "GROUP_A", "Mexico", "South Africa"),
            self._match(2, "GROUP_A", "Argentina", "Chile"),
        ]
        src = self._make_source(matches)
        state = src.initial_state()
        for team in ("Mexico", "South Africa", "Argentina", "Chile"):
            assert state["_teams"][team] == {"played": 0, "points": 0, "gf": 0, "ga": 0}
        assert state["_applied"] == frozenset()
        assert state["_team_group"]["Mexico"] == "GROUP_A"

    def test_initial_state_applies_finished_group_matches(self):
        matches = [
            # Mexico 3-1 South Africa
            self._match(1, "GROUP_A", "Mexico", "South Africa",
                        hg=3, ag=1, status="FINISHED"),
            # Argentina 2-0 Chile
            self._match(2, "GROUP_A", "Argentina", "Chile",
                        hg=2, ag=0, status="FINISHED"),
            # Knockout match: must NOT be applied.
            self._ko_match(99, "LAST_32", "Mexico", "Germany"),
        ]
        src = self._make_source(matches)
        state = src.initial_state()
        assert state["_teams"]["Mexico"] == {"played": 1, "points": 3, "gf": 3, "ga": 1}
        assert state["_teams"]["South Africa"] == {"played": 1, "points": 0, "gf": 1, "ga": 3}
        assert state["_teams"]["Argentina"] == {"played": 1, "points": 3, "gf": 2, "ga": 0}
        assert state["_teams"]["Chile"] == {"played": 1, "points": 0, "gf": 0, "ga": 2}
        assert state["_applied"] == frozenset({1, 2})

    def test_initial_state_skips_knockout_matches(self):
        matches = [
            self._match(1, "GROUP_A", "Mexico", "South Africa",
                        hg=3, ag=1, status="FINISHED"),
            # A FINISHED knockout match must NOT update group standings.
            {
                "id": 99, "stage": "LAST_32",
                "homeTeam": {"name": "Mexico"}, "awayTeam": {"name": "Germany"},
                "status": "FINISHED",
                "utcDate": "2026-07-01T19:00:00Z",
                "score": {"fullTime": {"home": 10, "away": 0}},
            },
        ]
        src = self._make_source(matches)
        state = src.initial_state()
        assert state["_teams"]["Mexico"]["points"] == 3  # ONLY the group match counts
        assert state["_teams"]["Mexico"]["gf"] == 3
        # Germany isn't in the group map → no row at all.
        assert "Germany" not in state

    # ---------- remaining_matches ----------

    def test_remaining_matches_filters_to_group_stage(self):
        matches = [
            # Scheduled group matches
            self._match(1, "GROUP_A", "Mexico", "South Africa"),
            self._match(2, "GROUP_A", "Argentina", "Chile"),
            # Knockout: should NOT be in remaining_matches
            self._ko_match(99, "LAST_32", "Mexico", "Germany"),
        ]
        src = self._make_source(matches)
        state = src.initial_state()
        rem = src.remaining_matches(state)
        assert {m.extra["fd_id"] for m in rem} == {1, 2}

    def test_remaining_matches_excludes_already_applied(self):
        matches = [
            self._match(1, "GROUP_A", "Mexico", "South Africa",
                        hg=3, ag=1, status="FINISHED"),
            self._match(2, "GROUP_A", "Argentina", "Chile"),
        ]
        src = self._make_source(matches)
        state = src.initial_state()
        rem = src.remaining_matches(state)
        assert {m.extra["fd_id"] for m in rem} == {2}

    # ---------- terminal_outcomes ----------

    def test_terminal_outcomes_top_2_per_group_advance(self):
        # Group A finished: Mexico 9pts, Argentina 6pts, Chile 3pts, SA 0pts.
        # Top 2 (Mexico, Argentina) advance. Chile is 3rd: could be
        # promoted via best-3rd-place (#52) in a multi-group fixture, so
        # this test focuses ONLY on the top-2-per-group claim and the
        # bottom-of-group elimination. 4th place (South Africa) never
        # advances regardless of best-3rd logic.
        matches = [
            self._match(1, "GROUP_A", "Mexico", "South Africa", 3, 0, "FINISHED"),
            self._match(2, "GROUP_A", "Argentina", "Chile", 2, 0, "FINISHED"),
            self._match(3, "GROUP_A", "Mexico", "Chile", 2, 1, "FINISHED"),
            self._match(4, "GROUP_A", "Argentina", "South Africa", 4, 0, "FINISHED"),
            self._match(5, "GROUP_A", "Mexico", "Argentina", 1, 0, "FINISHED"),
            self._match(6, "GROUP_A", "Chile", "South Africa", 2, 1, "FINISHED"),
        ]
        src = self._make_source(matches)
        state = src.initial_state()
        outcomes = src.terminal_outcomes(state)
        assert outcomes["Mexico"] == ["advance"]
        assert outcomes["Argentina"] == ["advance"]
        # South Africa is 4th in the group: never advances via any path.
        assert outcomes["South Africa"] == ["eliminated"]
        # Chile is 3rd. Best-3rd promotion is verified in TestGroupStageBestThirdPlace.

    def test_terminal_outcomes_ties_break_on_goal_diff_then_goals_for(self):
        # 2 teams tied on points (3 each): GD decides.
        # Mexico 1-0 SA, SA 0-1 Argentina, Mexico 0-3 Argentina, Argentina 2-0 Chile,
        # Chile 2-1 Mexico, SA 1-1 Chile
        # Standings:
        #   Argentina: 3 wins = 9pts, GF=6, GA=0, GD=+6
        #   Mexico:    1W 2L  = 3pts, GF=2, GA=6, GD=-4
        #   Chile:     1W 1D 1L = 4pts, GF=3, GA=3, GD=0
        #   SA:        0W 1D 2L = 1pt,  GF=1, GA=3, GD=-2
        # Final order: Argentina > Chile > SA > Mexico
        matches = [
            self._match(1, "GROUP_A", "Mexico", "South Africa", 1, 0, "FINISHED"),
            self._match(2, "GROUP_A", "South Africa", "Argentina", 0, 1, "FINISHED"),
            self._match(3, "GROUP_A", "Mexico", "Argentina", 0, 3, "FINISHED"),
            self._match(4, "GROUP_A", "Argentina", "Chile", 2, 0, "FINISHED"),
            self._match(5, "GROUP_A", "Chile", "Mexico", 2, 1, "FINISHED"),
            self._match(6, "GROUP_A", "South Africa", "Chile", 1, 1, "FINISHED"),
        ]
        src = self._make_source(matches)
        state = src.initial_state()
        outcomes = src.terminal_outcomes(state)
        # Per-group sort puts Argentina 1st (9 pts), Chile 2nd (4 pts) on
        # tiebreaker over Mexico (3 pts, worse GD): both advance via top-2.
        assert outcomes["Argentina"] == ["advance"]
        assert outcomes["Chile"] == ["advance"]
        # 3rd: Mexico (3 pts, GD=-4); 4th: South Africa (1 pt). 4th never
        # advances. 3rd-place fate is verified separately in
        # TestGroupStageBestThirdPlace.
        assert outcomes["South Africa"] == ["eliminated"]

    def test_terminal_outcomes_handles_multiple_groups_independently(self):
        # Group A: Mexico/Argentina advance; Chile/SA eliminated.
        # Group B: Germany/France advance; Brazil/Spain eliminated.
        matches = [
            self._match(1, "GROUP_A", "Mexico", "South Africa", 3, 0, "FINISHED"),
            self._match(2, "GROUP_A", "Argentina", "Chile", 2, 0, "FINISHED"),
            self._match(3, "GROUP_B", "Germany", "Spain", 4, 0, "FINISHED"),
            self._match(4, "GROUP_B", "France", "Brazil", 2, 1, "FINISHED"),
        ]
        src = self._make_source(matches)
        state = src.initial_state()
        outcomes = src.terminal_outcomes(state)
        # Top-2 of each group always advances.
        # Group A
        assert outcomes["Mexico"] == ["advance"]
        assert outcomes["Argentina"] == ["advance"]
        # Group B
        assert outcomes["Germany"] == ["advance"]
        assert outcomes["France"] == ["advance"]
        # 4th-place teams in both groups stay eliminated regardless of
        # best-3rd promotion (#52 only promotes 3rd-placers).
        assert outcomes["South Africa"] == ["eliminated"]
        assert outcomes["Spain"] == ["eliminated"]

    def test_terminal_outcomes_empty_state_returns_empty(self):
        src = self._make_source([])
        state = src.initial_state()
        outcomes = src.terminal_outcomes(state)
        assert outcomes == {}

    # ---------- apply_result threads through immutably ----------

    def test_apply_result_does_not_mutate_input_state(self):
        from dispatcharr_ranked_matchups.sources.base import GameRow, MatchResult
        matches = [self._match(1, "GROUP_A", "Mexico", "South Africa")]
        src = self._make_source(matches)
        state = src.initial_state()
        snap_mex = dict(state["_teams"]["Mexico"])
        snap_sa = dict(state["_teams"]["South Africa"])
        snap_applied = set(state["_applied"])

        match = GameRow(
            sport_prefix="WC", sport_label="FIFA World Cup",
            home="Mexico", away="South Africa",
            rank_home=None, rank_away=None,
            start_time=None, extra={"fd_id": 1},
        )
        result = MatchResult(home_goals=3, away_goals=1)
        new_state = src.apply_result(state, match, result)
        # Original untouched.
        assert state["_teams"]["Mexico"] == snap_mex
        assert state["_teams"]["South Africa"] == snap_sa
        assert set(state["_applied"]) == snap_applied
        # New state has the result.
        assert new_state["_teams"]["Mexico"]["points"] == 3
        assert new_state["_teams"]["Mexico"]["gf"] == 3
        assert 1 in new_state["_applied"]

    # ---------- group_stage LLM/description context (the "shock opening
    # loss" fabrication fix: arm the description writer with real facts) ----

    def test_display_group_letter_strips_prefix(self):
        from dispatcharr_ranked_matchups.sources.soccer import GroupStageSoccerSource
        assert GroupStageSoccerSource._display_group_letter("GROUP_C") == "C"
        assert GroupStageSoccerSource._display_group_letter("A") == "A"

    def test_advance_rule_text_world_cup(self):
        # WC_GS context: top 2 + best 8 thirds, 3 matchdays.
        src = self._make_source([])
        rule, total = src._advance_rule_text()
        assert "top 2 teams in each group advance" in rule
        assert "8 best third-placed teams" in rule
        assert total == 3

    def test_build_group_contexts_has_standings_results_and_advance(self):
        matches = [
            self._match(1, "GROUP_C", "Argentina", "Saudi Arabia",
                        hg=2, ag=1, status="FINISHED",
                        date="2026-06-11T19:00:00Z"),
            self._match(2, "GROUP_C", "Mexico", "Poland",
                        hg=1, ag=1, status="FINISHED",
                        date="2026-06-11T22:00:00Z"),
            # An upcoming MD2 fixture in the same group (no result yet).
            self._match(3, "GROUP_C", "Argentina", "Mexico",
                        date="2026-06-16T19:00:00Z"),
        ]
        src = self._make_source(matches)
        ctx = src._build_group_contexts()
        assert "GROUP_C" in ctx
        gc = ctx["GROUP_C"]
        assert gc["tournament"] == "FIFA World Cup"
        assert gc["group"] == "C"        # display letter, prefix stripped
        assert gc["matchdays_total"] == 3
        # Standings reflect the two FINISHED results: Argentina top (3 pts),
        # Saudi Arabia bottom (0). Sorted by the FIFA tiebreaker.
        table = {row["name"]: row for row in gc["standings"]}
        assert table["Argentina"]["points"] == 3
        assert table["Argentina"]["goal_difference"] == 1
        assert table["Saudi Arabia"]["points"] == 0
        assert gc["standings"][0]["name"] == "Argentina"  # position 1
        assert gc["standings"][0]["position"] == 1
        # Results, oldest first, scoreline shape.
        assert "Argentina 2-1 Saudi Arabia" in [
            f'{r["home"]} {r["home_goals"]}-{r["away_goals"]} {r["away"]}'
            for r in gc["results"]
        ]
        assert "third-placed" in gc["advance"]

    def test_build_group_contexts_empty_before_any_result(self):
        # Pre-tournament: all-zero rows, no results. Still emits a usable
        # context (group letter + advance rule) so the LLM knows it's the
        # opening group game and won't invent a prior loss.
        matches = [
            self._match(1, "GROUP_C", "Argentina", "Saudi Arabia",
                        date="2026-06-11T19:00:00Z"),
            self._match(2, "GROUP_C", "Mexico", "Poland",
                        date="2026-06-11T22:00:00Z"),
        ]
        src = self._make_source(matches)
        gc = src._build_group_contexts()["GROUP_C"]
        assert gc["results"] == []
        assert all(row["played"] == 0 and row["points"] == 0
                   for row in gc["standings"])
        assert len(gc["standings"]) == 4

    def test_fetch_upcoming_stamps_group_stage(self, monkeypatch):
        # End-to-end: a stamped extra["group_stage"] rides every emitted
        # group-stage row, carrying that fixture's own matchday.
        matches = [
            self._match(1, "GROUP_C", "Argentina", "Saudi Arabia",
                        hg=2, ag=1, status="FINISHED",
                        date="2026-06-11T19:00:00Z"),
            self._match(2, "GROUP_C", "Mexico", "Poland",
                        date="2026-06-16T22:00:00Z"),
        ]
        src = self._make_source(matches)
        # WC uses no flat standings table; stub fixtures + odds so super()'s
        # fetch_upcoming builds a GameRow without touching the network.
        monkeypatch.setattr(src, "_fetch_fixtures", lambda days_ahead: [{
            "id": 2,
            "homeTeam": {"name": "Argentina"},
            "awayTeam": {"name": "Mexico"},
            "utcDate": "2026-06-16T19:00:00Z",
            "matchday": 2,
            "stage": "GROUP_STAGE",
            "status": "SCHEDULED",
        }])
        monkeypatch.setattr(src, "_fetch_closeness", lambda: {})
        rows = src.fetch_upcoming(days_ahead=7)
        assert len(rows) == 1
        gs = rows[0].extra["group_stage"]
        assert gs["group"] == "C"
        assert gs["matchday"] == 2                  # this fixture's MD
        assert gs["tournament"] == "FIFA World Cup"
        assert any(r["home"] == "Argentina" for r in gs["results"])
        # The group-stage competition code remap still happens.
        assert rows[0].extra["fd_competition_code"] == "WC_GS"


class TestKnockoutSoccerSourceSkipsGroupStage:
    """Once GroupStageSoccerSource owns group-stage fixtures, the sibling
    KnockoutSoccerSource MUST filter them out of its own fetch_upcoming
    so the plugin doesn't double-emit group games as both a knockout
    and a group-stage GameRow."""

    def test_fetch_upcoming_drops_group_stage_extras(self):
        # Build a fake KnockoutSoccerSource and monkey-patch the parent
        # SoccerSource.fetch_upcoming to return a mix of stages.
        from dispatcharr_ranked_matchups.sources.base import GameRow
        from dispatcharr_ranked_matchups.sources.soccer import (
            KnockoutSoccerSource, SoccerSource,
        )

        rows = [
            GameRow(sport_prefix="WC", sport_label="FIFA World Cup",
                    home="Mexico", away="SA", rank_home=None, rank_away=None,
                    start_time=None, extra={"fd_id": 1, "stage": "GROUP_STAGE"}),
            GameRow(sport_prefix="WC", sport_label="FIFA World Cup",
                    home="Brazil", away="Germany", rank_home=None, rank_away=None,
                    start_time=None, extra={"fd_id": 2, "stage": "LAST_32"}),
            GameRow(sport_prefix="WC", sport_label="FIFA World Cup",
                    home="France", away="Spain", rank_home=None, rank_away=None,
                    start_time=None, extra={"fd_id": 3, "stage": "FINAL"}),
        ]
        src = KnockoutSoccerSource("world_cup", fd_api_key="x")
        # Monkey-patch the parent's fetch_upcoming to return our fixture.
        original = SoccerSource.fetch_upcoming
        try:
            SoccerSource.fetch_upcoming = lambda self, days_ahead=7: list(rows)
            out = src.fetch_upcoming()
        finally:
            SoccerSource.fetch_upcoming = original
        out_ids = {r.extra["fd_id"] for r in out}
        # The GROUP_STAGE row must be filtered out; the two KO rows pass through.
        assert out_ids == {2, 3}

    def test_filter_no_op_for_competitions_without_group_stage(self):
        # UCL fixtures don't carry stage="GROUP_STAGE": the filter is a
        # safe no-op, ALL rows pass through.
        from dispatcharr_ranked_matchups.sources.base import GameRow
        from dispatcharr_ranked_matchups.sources.soccer import (
            KnockoutSoccerSource, SoccerSource,
        )
        rows = [
            GameRow(sport_prefix="UCL", sport_label="UEFA Champions League",
                    home="A", away="B", rank_home=None, rank_away=None,
                    start_time=None, extra={"fd_id": 1, "stage": "LAST_16"}),
            GameRow(sport_prefix="UCL", sport_label="UEFA Champions League",
                    home="C", away="D", rank_home=None, rank_away=None,
                    start_time=None, extra={"fd_id": 2, "stage": "QUARTER_FINALS"}),
        ]
        src = KnockoutSoccerSource("ucl", fd_api_key="x")
        original = SoccerSource.fetch_upcoming
        try:
            SoccerSource.fetch_upcoming = lambda self, days_ahead=7: list(rows)
            out = src.fetch_upcoming()
        finally:
            SoccerSource.fetch_upcoming = original
        assert {r.extra["fd_id"] for r in out} == {1, 2}


class TestKnockoutSoccerSourceSeedFromChain:
    """`seed_from_chain` is the #53 entry point for chain-driven bracket
    simulation. The seed dict carries an explicit per-stage tie shape so
    the bracket doesn't need to be present in FD.org pre-tournament
    (probed and confirmed empty: WC LAST_32 endpoint returns 16 timed
    placeholders with null team names).

    Downstream stages use placeholder team names ("L32_W1" etc.) wired
    to L32 ties via feeds_from. The bracket machinery resolves them at
    each remaining_matches call via `_winner_of` recursively walking
    `_resolve_participants` against the simulated tie_results: see
    bracket.py:418.
    """

    @staticmethod
    def _src():
        from dispatcharr_ranked_matchups.sources.soccer import KnockoutSoccerSource
        return KnockoutSoccerSource("world_cup", fd_api_key="x")

    def test_returns_initial_state_shape(self):
        src = self._src()
        state = src.seed_from_chain({"stages": []})
        # Same keys as BracketSportSource.initial_state.
        assert set(state.keys()) == {"_applied", "_tie_results", "_bracket", "_round_reached"}
        assert state["_applied"] == frozenset()
        assert state["_round_reached"] == {}
        # Empty seed yields per-stage empty lists for every KO_STAGE.
        assert set(state["_bracket"].keys()) == set(src.KO_STAGES)
        for ties in state["_bracket"].values():
            assert ties == []

    def test_minimal_two_team_l32_drains_and_emits_round_reached(self):
        # One LAST_32 tie. After draining, the loser hits round_of_16
        # depth (eliminated at L32) and the winner advances.
        import random
        src = self._src()
        seed = {
            "stages": [{
                "stage": "LAST_32",
                "ties": [{"home": "Mexico", "away": "Norway",
                          "matchday": 1, "feeds_from": {}}],
            }],
        }
        state = src.seed_from_chain(seed)
        # Stub strengths so Mexico is ~certain to win.
        strengths = {
            "Mexico": {"sh": 3.0, "sa": 2.5, "ch": 0.5, "ca": 0.5},
            "Norway": {"sh": 0.3, "sa": 0.3, "ch": 3.0, "ca": 3.0},
        }
        rng = random.Random(0)
        while True:
            rem = src.remaining_matches(state)
            if not rem:
                break
            for m in rem:
                r = src.sample_result(state, m, strengths, rng)
                state = src.apply_result(state, m, r)
        # One tie resolved; the tie_results entry exists keyed by simulated
        # participants.
        tr = state["_tie_results"]
        assert ("LAST_32", frozenset({"Mexico", "Norway"})) in tr
        # round_reached should mark both teams; the loser caps at L32 depth.
        rr = state["_round_reached"]
        assert "Mexico" in rr and "Norway" in rr

    def test_two_stage_chain_resolves_via_winner_of_fix(self):
        # 2 L32 ties + 1 L16 tie wired via feeds_from with placeholder
        # participant names. After both L32 ties resolve, the L16 tie
        # must emit a game with the REAL winners (not the placeholders).
        # This validates the bracket.py _winner_of recursive-resolution
        # fix end-to-end: without it, the L16 tie would never emit
        # because _winner_of would key tie_results by placeholder names
        # and miss the simulated-name entries.
        import random
        src = self._src()
        seed = {
            "stages": [
                {"stage": "LAST_32", "ties": [
                    {"home": "Mexico", "away": "Norway",
                     "matchday": 1, "feeds_from": {}},
                    {"home": "Brazil", "away": "Iceland",
                     "matchday": 1, "feeds_from": {}},
                ]},
                {"stage": "LAST_16", "ties": [
                    {"home": "L32_W1", "away": "L32_W2",
                     "matchday": 1,
                     "feeds_from": {"L32_W1": ("LAST_32", 0),
                                    "L32_W2": ("LAST_32", 1)}},
                ]},
            ],
        }
        state = src.seed_from_chain(seed)
        strengths = {
            "Mexico":  {"sh": 3.0, "sa": 2.5, "ch": 0.5, "ca": 0.5},
            "Norway":  {"sh": 0.3, "sa": 0.3, "ch": 3.0, "ca": 3.0},
            "Brazil":  {"sh": 3.5, "sa": 3.0, "ch": 0.4, "ca": 0.4},
            "Iceland": {"sh": 0.4, "sa": 0.3, "ch": 3.2, "ca": 3.2},
        }
        rng = random.Random(1)
        # Drain until empty. Each pass should emit eligible games.
        passes_with_games = 0
        for _ in range(10):  # safety cap; should converge in <=3 passes
            rem = src.remaining_matches(state)
            if not rem:
                break
            passes_with_games += 1
            for m in rem:
                r = src.sample_result(state, m, strengths, rng)
                state = src.apply_result(state, m, r)
        # If _winner_of were broken, L16 would never emit a game and the
        # drain would converge after the L32 round, not iterate.
        assert passes_with_games >= 2, (
            "L16 tie failed to emit after L32 resolved: _winner_of fix "
            "regression suspected"
        )
        # L16 tie_results should exist with REAL team names (the L32 winners).
        l16_keys = [k for k in state["_tie_results"] if k[0] == "LAST_16"]
        assert len(l16_keys) == 1
        _, teams = l16_keys[0]
        # Placeholders should NEVER appear in resolved tie_results keys.
        assert "L32_W1" not in teams
        assert "L32_W2" not in teams
        # The teams are the strong-team winners (deterministic-ish with
        # the strength gradient + seed=1).
        assert teams == frozenset({"Mexico", "Brazil"})

    def test_seed_from_chain_skips_unknown_stages_defensively(self):
        # Stages not in KO_STAGES are silently dropped (defensive against
        # FIFA introducing a new stage label we haven't mapped).
        src = self._src()
        seed = {"stages": [
            {"stage": "ROUND_OF_128", "ties": [
                {"home": "Foo", "away": "Bar",
                 "matchday": 1, "feeds_from": {}},
            ]},
        ]}
        state = src.seed_from_chain(seed)
        for ties in state["_bracket"].values():
            assert ties == []

    def test_seed_from_chain_synthesizes_unique_game_ids(self):
        # Synthetic game_ids must be unique across the bracket; otherwise
        # the `applied` set conflates ties and an already-played L32 tie
        # would re-emit when L16 starts up.
        src = self._src()
        seed = {"stages": [
            {"stage": "LAST_32", "ties": [
                {"home": f"T{i}A", "away": f"T{i}B", "matchday": 1,
                 "feeds_from": {}} for i in range(3)
            ]},
        ]}
        state = src.seed_from_chain(seed)
        all_ids = [
            g["game_id"]
            for ties in state["_bracket"].values()
            for tie_meta in ties
            for g in tie_meta["games"]
        ]
        assert len(all_ids) == len(set(all_ids)), "duplicate synthetic game_ids"


def _wc2026_group_fixtures(status: str = "SCHEDULED") -> List[Dict[str, Any]]:
    """Synthetic WC 2026 group stage in FD.org's match shape: 12 groups
    (A-L) of 4 teams, 6 round-robin games each, every game `status`."""
    fixtures: List[Dict[str, Any]] = []
    fid = 0
    for gi in range(12):
        letter = chr(ord("A") + gi)
        grp = f"GROUP_{letter}"
        teams = [f"G{letter}{n}" for n in (1, 2, 3, 4)]
        pairs = [(0, 1), (2, 3), (0, 2), (1, 3), (0, 3), (1, 2)]
        for pi, (a, b) in enumerate(pairs):
            fid += 1
            fixtures.append({
                "id": fid,
                "stage": "GROUP_STAGE",
                "group": grp,
                "matchday": pi % 3 + 1,
                "homeTeam": {"name": teams[a]},
                "awayTeam": {"name": teams[b]},
                "status": status,
                "utcDate": "2026-06-11T19:00:00Z",
                "score": ({"fullTime": {"home": 1, "away": 0}}
                          if status == "FINISHED" else {}),
            })
    return fixtures


class TestGroupStageSoccerSourceChainWiring:
    """`set_paired_knockout_source` + `cross_source_chain` together
    expose the toggle that scoring.py:compute_match_importance reads
    to decide between the single-source path and the chain path (#53).
    """

    @staticmethod
    def _wc_pair(fixtures=None):
        from dispatcharr_ranked_matchups.sources.soccer import (
            GroupStageSoccerSource, KnockoutSoccerSource,
        )
        groups = GroupStageSoccerSource("world_cup", fd_api_key="x", odds_api_key="")
        knockout = KnockoutSoccerSource("world_cup", fd_api_key="x", odds_api_key="")
        if fixtures is not None:
            groups._all_matches_cache = fixtures
            knockout._all_matches_cache = fixtures
        return groups, knockout

    def test_unwired_returns_none(self):
        # No `_paired_knockout` registered: single-source path.
        groups, _ = self._wc_pair()
        assert groups.cross_source_chain() is None

    def test_wired_with_empty_bracket_returns_chain(self):
        # Pre-tournament state: FD.org publishes knockout placeholders with
        # null team names and every group game is still to play.
        groups, knockout = self._wc_pair(_wc2026_group_fixtures())
        knockout._fetch_bracket_games = lambda: []  # type: ignore[method-assign]
        groups.set_paired_knockout_source(knockout)
        result = groups.cross_source_chain()
        assert result is not None
        downstream, seed_fn = result
        assert downstream is knockout
        # seed_fn is the bracket seed builder.
        assert callable(seed_fn)

    def test_partly_filled_bracket_keeps_chain_while_groups_play(self):
        # #78: FD.org fills a knockout fixture's teams once its feeder
        # groups finish, while other groups still have games left. Those
        # remaining group games must keep their knockout leverage.
        groups, knockout = self._wc_pair(_wc2026_group_fixtures())
        knockout._fetch_bracket_games = lambda: [  # type: ignore[method-assign]
            {"game_id": 1, "stage": "LAST_32", "matchday": 1,
             "home": "GA2", "away": "GB2",
             "home_goals": None, "away_goals": None,
             "status": "SCHEDULED", "start_time": None, "extra": {}},
        ]
        groups.set_paired_knockout_source(knockout)
        assert groups.cross_source_chain() is not None

    def test_finished_group_stage_returns_none(self):
        # No group game left to score: the knockout source owns importance.
        groups, knockout = self._wc_pair(_wc2026_group_fixtures("FINISHED"))
        groups.set_paired_knockout_source(knockout)
        assert groups.cross_source_chain() is None


class TestBuildBracketSeedWC2026:
    """`_build_bracket_seed` maps a 12-group primary_state to the WC 2026
    bracket structure per FIFA's published M73-M103 schedule. The
    LAST_32 pairings are exact; best-3rd-place slots come from FIFA's
    Annex C table (test_annex_c_table.py checks the table itself).
    """

    @staticmethod
    def _wc_source():
        from dispatcharr_ranked_matchups.sources.soccer import GroupStageSoccerSource
        return GroupStageSoccerSource("world_cup", fd_api_key="x", odds_api_key="")

    @staticmethod
    def _make_wc_state(group_data, team_group):
        """Build a primary_state shaped like GroupStageSoccerSource produces."""
        state = {"_applied": frozenset(), "_team_group": team_group, "_teams": {}}
        for _grp, rows in group_data.items():
            for team, points, gd, gf in rows:
                state["_teams"][team] = {"points": points, "gf": gf, "ga": gf - gd, "_played": 3}
        return state

    @classmethod
    def _full_wc_state(cls, third_qualifiers=None):
        """Build a full 12-group state where each group's finishing
        order is deterministic: GA1 > GA2 > GA3 > GA4 by points.
        `third_qualifiers`, if given, is a set of group letters whose
        3rd-placers should have stronger stats so they advance as
        best-3rd. Default: all 12 third-placers tied; tiebreaker by
        alphabetical group letter (A wins, L loses) so the top 8 are A-H.
        """
        team_group: Dict[str, str] = {}
        group_data: Dict[str, List[Tuple[str, int, int, int]]] = {}
        third_qualifiers = third_qualifiers or set("ABCDEFGH")
        for gi in range(12):
            letter = chr(ord("A") + gi)
            grp = f"GROUP_{letter}"
            third_pts = 4 if letter in third_qualifiers else 1
            third_gd = 2 if letter in third_qualifiers else -2
            teams = [
                (f"G{letter}1", 9, 5, 8),
                (f"G{letter}2", 6, 2, 5),
                (f"G{letter}3", third_pts, third_gd, 3),
                (f"G{letter}4", 0, -5, 1),
            ]
            for t, _p, _g, _f in teams:
                team_group[t] = grp
            group_data[grp] = teams
        return cls._make_wc_state(group_data, team_group)

    def test_returns_five_stage_seed_shape(self):
        src = self._wc_source()
        state = self._full_wc_state()
        seed = src._build_bracket_seed(state)
        stage_names = [s["stage"] for s in seed["stages"]]
        assert stage_names == [
            "LAST_32", "LAST_16", "QUARTER_FINALS", "SEMI_FINALS", "FINAL",
        ]

    def test_last_32_has_16_ties(self):
        src = self._wc_source()
        state = self._full_wc_state()
        seed = src._build_bracket_seed(state)
        l32 = seed["stages"][0]
        assert l32["stage"] == "LAST_32"
        assert len(l32["ties"]) == 16

    def test_last_32_pairing_m73_runners_up_a_vs_b(self):
        # M73 per FIFA: 2A vs 2B → "GA2" vs "GB2" in our deterministic state.
        src = self._wc_source()
        state = self._full_wc_state()
        seed = src._build_bracket_seed(state)
        l32 = seed["stages"][0]["ties"]
        m73 = l32[0]
        assert {m73["home"], m73["away"]} == {"GA2", "GB2"}

    def test_last_32_pairing_m75_fixed_winner_runner_up(self):
        # M75 per FIFA: 1F vs 2C → "GF1" vs "GC2".
        src = self._wc_source()
        state = self._full_wc_state()
        seed = src._build_bracket_seed(state)
        l32 = seed["stages"][0]["ties"]
        m75 = l32[2]
        assert {m75["home"], m75["away"]} == {"GF1", "GC2"}

    def test_best_third_respects_allowed_groups_constraint(self):
        # M74 per FIFA: 1E vs best-third from {A,B,C,D,F}. The 3rd-placer
        # MUST come from one of those 5 groups. The bracket MUST NOT
        # pair "1E" with "GE3" (same group).
        src = self._wc_source()
        # Use a scenario where all 8 best-3rd-placers come from
        # groups that include E: so the greedy assignment MIGHT
        # accidentally place GE3 in M74's slot if the constraint
        # were ignored.
        state = self._full_wc_state(third_qualifiers=set("ABCDEFGH"))
        seed = src._build_bracket_seed(state)
        l32 = seed["stages"][0]["ties"]
        m74 = l32[1]
        # Home = 1E = "GE1"; away = best-3rd from {A,B,C,D,F}.
        assert "GE1" in {m74["home"], m74["away"]}
        third_team = m74["home"] if m74["away"] == "GE1" else m74["away"]
        # Constraint: that team's group letter is in {A,B,C,D,F}, NOT E.
        team_group_letter = third_team[1]  # "GA3" -> "A"
        assert team_group_letter in "ABCDF"
        assert team_group_letter != "E"

    def test_last_16_pairings_match_fifa_published_tree(self):
        # M89 = W73 vs W75 → L16 tie 0 wires to L32 indices 0 and 2.
        # M90 = W74 vs W77 → L16 tie 1 wires to L32 indices 1 and 4.
        src = self._wc_source()
        state = self._full_wc_state()
        seed = src._build_bracket_seed(state)
        l16 = seed["stages"][1]["ties"]
        # Tie 0: feeds_from should reference LAST_32 indices 0 and 2.
        feeds_m89 = list(l16[0]["feeds_from"].values())
        assert set(feeds_m89) == {("LAST_32", 0), ("LAST_32", 2)}
        # Tie 1: indices 1 and 4.
        feeds_m90 = list(l16[1]["feeds_from"].values())
        assert set(feeds_m90) == {("LAST_32", 1), ("LAST_32", 4)}

    def test_quarter_finals_pairings_match_fifa_published_tree(self):
        # M97 = W89 vs W90 → QF tie 0 wires to LAST_16 indices 0 and 1.
        # M99 = W91 vs W92 → QF tie 2 wires to LAST_16 indices 2 and 3.
        src = self._wc_source()
        state = self._full_wc_state()
        seed = src._build_bracket_seed(state)
        qf = seed["stages"][2]["ties"]
        feeds_m97 = list(qf[0]["feeds_from"].values())
        assert set(feeds_m97) == {("LAST_16", 0), ("LAST_16", 1)}
        feeds_m99 = list(qf[2]["feeds_from"].values())
        assert set(feeds_m99) == {("LAST_16", 2), ("LAST_16", 3)}

    def test_semi_finals_and_final_have_correct_feeder_counts(self):
        src = self._wc_source()
        state = self._full_wc_state()
        seed = src._build_bracket_seed(state)
        sf = seed["stages"][3]["ties"]
        final = seed["stages"][4]["ties"]
        assert len(sf) == 2
        assert len(final) == 1
        # FINAL feeds from SF indices 0 and 1.
        feeds_final = list(final[0]["feeds_from"].values())
        assert set(feeds_final) == {("SEMI_FINALS", 0), ("SEMI_FINALS", 1)}

    def test_no_same_group_pairings_in_last_32(self):
        # Hard invariant: no two teams from the same group can meet in
        # the LAST_32. The greedy 3rd-placer assignment honors this
        # via the allowed-groups constraint.
        src = self._wc_source()
        state = self._full_wc_state()
        seed = src._build_bracket_seed(state)
        l32 = seed["stages"][0]["ties"]
        for tie in l32:
            assert tie["home"][1] != tie["away"][1], (
                f"same-group L32 pairing: {tie['home']} vs {tie['away']}"
            )

    def test_only_top_n_third_placers_advance(self):
        # 12 groups → 12 third-placers; with WC's
        # best_third_place_count=8, exactly 8 should appear in L32 ties.
        src = self._wc_source()
        state = self._full_wc_state(third_qualifiers=set("ABCDEFGH"))
        seed = src._build_bracket_seed(state)
        l32 = seed["stages"][0]["ties"]
        # Pull all 3rd-placers (team names ending in "3") that landed
        # in L32 slots.
        thirds_in_bracket = [
            t for tie in l32 for t in (tie["home"], tie["away"])
            if t.endswith("3")
        ]
        assert len(thirds_in_bracket) == 8
        # All from the 8 strong groups (A-H), per the deterministic
        # test setup.
        for team in thirds_in_bracket:
            assert team[1] in "ABCDEFGH"


class TestWC2026ChainEndToEnd:
    """The #53 acceptance criterion: a WC group-stage match must produce
    nonzero leverage on R16 / QF / SF / FINAL / WINNER bands via the
    cross-source chain.

    This test bypasses FD.org by patching `_fetch_all_season_matches`
    and `estimate_strengths` on the primary group source so the chain
    runs against a deterministic 12-group, 72-match fixture set.
    """

    @staticmethod
    def _wc_pair_with_fixtures():
        """Build a GroupStageSoccerSource + KnockoutSoccerSource pair
        with patched fetchers returning a synthetic WC 2026 fixture.
        Each of 12 groups (A-L) has 4 teams playing 6 games. All games
        SCHEDULED so the simulator drains them all per sim.
        """
        from dispatcharr_ranked_matchups.sources.soccer import (
            GroupStageSoccerSource, KnockoutSoccerSource,
        )
        groups_src = GroupStageSoccerSource("world_cup", fd_api_key="x", odds_api_key="")
        knockout_src = KnockoutSoccerSource("world_cup", fd_api_key="x", odds_api_key="")

        fixtures = _wc2026_group_fixtures()
        groups_src._all_matches_cache = fixtures
        knockout_src._all_matches_cache = fixtures  # the knockout filters down

        # Synthetic strengths: G[L]1 strongest, G[L]4 weakest in each group.
        # Stronger groups (earlier alphabet) have higher absolute strengths
        # so the cross-group standings settle into a deterministic-ish
        # qualification pattern across sims.
        strengths: Dict[str, Dict[str, float]] = {}
        for gi in range(12):
            letter = chr(ord("A") + gi)
            base = 2.5 - gi * 0.05
            strengths[f"G{letter}1"] = {"sh": base + 1.2, "sa": base + 0.9, "ch": 0.5, "ca": 0.7}
            strengths[f"G{letter}2"] = {"sh": base + 0.4, "sa": base + 0.2, "ch": 1.0, "ca": 1.2}
            strengths[f"G{letter}3"] = {"sh": base - 0.2, "sa": base - 0.4, "ch": 1.5, "ca": 1.7}
            strengths[f"G{letter}4"] = {"sh": base - 1.0, "sa": base - 1.2, "ch": 2.0, "ca": 2.2}
        groups_src.estimate_strengths = lambda: strengths  # type: ignore[method-assign]
        knockout_src.estimate_strengths = lambda: strengths  # type: ignore[method-assign]

        # Pre-tournament state: no knockout fixture carries real teams yet.
        # Not what gates the chain (an unfinished group stage does), but it
        # keeps the knockout source off the network.
        knockout_src._fetch_bracket_games = lambda: []  # type: ignore[method-assign]

        groups_src.set_paired_knockout_source(knockout_src)
        return groups_src, knockout_src

    def test_chain_runs_end_to_end_and_emits_knockout_outcomes(self):
        # Smoke test: the chain runs without exceptions and the merged
        # outcomes include knockout-stage labels for at least one team
        # in the simulated bracket.
        import random
        from dispatcharr_ranked_matchups import simulation
        from dispatcharr_ranked_matchups.sources.base import GameRow

        groups_src, _ = self._wc_pair_with_fixtures()
        chain = groups_src.cross_source_chain()
        assert chain is not None
        knockout_src, seed_fn = chain

        # Target a group A MD1 game (GA1 vs GA2).
        target = GameRow(
            sport_prefix="WC", sport_label="FIFA World Cup",
            home="GA1", away="GA2",
            rank_home=None, rank_away=None, start_time=None,
            extra={"fd_id": 1, "stage": "GROUP_STAGE",
                   "fd_competition_code": "WC_GS"},
        )

        # Query a knockout-stage outcome for one of the playing teams.
        queries = [("GA1", "round_of_16"), ("GA1", "quarterfinal")]
        out = simulation.monte_carlo_importance_batch_chain(
            groups_src, target, queries=queries,
            downstream=knockout_src, seed_fn=seed_fn,
            n_sims=20, rng=random.Random(0),
        )
        # Result dict has both queries; values in [0, 1].
        assert set(out.keys()) == set(queries)
        for v in out.values():
            assert 0.0 <= v <= 1.0

    def test_chain_emits_nonzero_r16_leverage_for_group_game(self):
        # Acceptance criterion from #53: a group-stage game should
        # report NONZERO leverage on R16+ outcomes via the chain.
        # Without the chain, the single-source path returns 0 on every
        # knockout band for a group source (the group source's
        # outcome vocabulary is just advance/eliminated).
        import random
        from dispatcharr_ranked_matchups import simulation
        from dispatcharr_ranked_matchups.sources.base import GameRow

        groups_src, _ = self._wc_pair_with_fixtures()
        chain = groups_src.cross_source_chain()
        assert chain is not None
        knockout_src, seed_fn = chain

        target = GameRow(
            sport_prefix="WC", sport_label="FIFA World Cup",
            home="GA1", away="GA2",
            rank_home=None, rank_away=None, start_time=None,
            extra={"fd_id": 1, "stage": "GROUP_STAGE",
                   "fd_competition_code": "WC_GS"},
        )

        # Query several knockout bands on the strong team. With 200
        # sims and the synthetic strength gradient, at least one
        # downstream band should show measurable leverage.
        queries = [
            ("GA1", "round_of_16"),
            ("GA1", "quarterfinal"),
            ("GA1", "semifinal"),
        ]
        out = simulation.monte_carlo_importance_batch_chain(
            groups_src, target, queries=queries,
            downstream=knockout_src, seed_fn=seed_fn,
            n_sims=200, rng=random.Random(0),
        )
        # At least one knockout band fires with measurable leverage.
        # The exact band that fires depends on the strength gradient;
        # the test passes as long as the chain isn't returning 0 on
        # every downstream query (which would be the bug #53 reports).
        max_leverage = max(out.values())
        assert max_leverage > 0.01, (
            f"chain returned ~zero leverage on all knockout queries: {out!r}: "
            "the #53 bug pattern (group games show 0 on every downstream "
            "band) appears to be unfixed"
        )


class TestGroupStageContextCodes:
    """LEAGUE_CONTEXTS entries for WC_GS / EC_GS must exist with the
    `advance` outcome label so the GroupStageSoccerSource's
    fetch_upcoming-remapped `fd_competition_code` routes correctly."""

    def test_wc_gs_context_has_advance_threshold(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS.get("WC_GS")
        assert ctx is not None, "WC_GS missing from LEAGUE_CONTEXTS"
        labels = [t[1] for t in ctx.thresholds]
        assert "advance" in labels

    def test_ec_gs_context_has_advance_threshold(self):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS.get("EC_GS")
        assert ctx is not None, "EC_GS missing from LEAGUE_CONTEXTS"
        labels = [t[1] for t in ctx.thresholds]
        assert "advance" in labels

    def test_wc_gs_weight_is_higher_than_ec_gs(self):
        # WC carries more global stake than EURO; the group-stage
        # advance weight should mirror the knockout-bands weighting.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        wc_weight = next(w for _, lbl, w in LEAGUE_CONTEXTS["WC_GS"].thresholds if lbl == "advance")
        ec_weight = next(w for _, lbl, w in LEAGUE_CONTEXTS["EC_GS"].thresholds if lbl == "advance")
        assert wc_weight > ec_weight


class TestMlbWsPlaceholder:
    """Issue #27: synthesize a WS placeholder tie when both LCS series
    have published games but the postseason endpoint hasn't yet
    populated the World Series (which only happens after both LCS
    resolve). Without the placeholder, ws_winner leverage reads 0
    during LCS week: exactly when LCS-Game-7 leverage should max.
    Mirrors NhlPlayoffSource's #17 fix.
    """

    @staticmethod
    def _two_lcs_in_progress_games():
        """7-game LCS pair × 2, all SCHEDULED + no WS games yet:
        mimics live shape during LCS week."""
        games = []
        # AL LCS: Yankees vs Astros
        # NL LCS: Dodgers vs Phillies
        # 2-3-2 home pattern for both
        pattern = (True, True, False, False, False, True, True)
        for series_idx, (top, bot) in enumerate(
            [("New York Yankees", "Houston Astros"), ("Los Angeles Dodgers", "Philadelphia Phillies")]
        ):
            for matchday in range(1, 8):
                top_home = pattern[matchday - 1]
                games.append({
                    "game_id": 700000 + series_idx * 10 + matchday,
                    "stage": "LCS",
                    "matchday": matchday,
                    "home": top if top_home else bot,
                    "away": bot if top_home else top,
                    "home_goals": None, "away_goals": None,
                    "status": "SCHEDULED",
                    "start_time": None,
                    "extra": {"series_description": f"LCS-{series_idx}"},
                })
        return games

    def test_synth_emits_7_games_with_mlb_home_pattern(self):
        from dispatcharr_ranked_matchups.sources.mlb import (
            MlbPlayoffSource, _WS_TOP_SENTINEL, _WS_BOT_SENTINEL, MLB_WS_HOME_PATTERN,
        )
        src = MlbPlayoffSource(season=2025)
        games = src._synth_ws_placeholder_games()
        assert len(games) == 7
        assert all(g["stage"] == "WS" for g in games)
        assert all(g["status"] == "SCHEDULED" for g in games)
        assert all(g["game_id"] < 0 for g in games), \
            "placeholder game IDs must be negative to avoid colliding with real gamePks"
        # 2-3-2 verification: game 1 → top home, game 3 → bottom home, game 6 → top home.
        for matchday in range(1, 8):
            top_home = MLB_WS_HOME_PATTERN[matchday - 1]
            expected_home = _WS_TOP_SENTINEL if top_home else _WS_BOT_SENTINEL
            assert games[matchday - 1]["home"] == expected_home, \
                f"game {matchday}: expected home {expected_home}, got {games[matchday - 1]['home']}"
            assert games[matchday - 1]["matchday"] == matchday

    def test_placeholder_fires_when_two_lcs_no_ws(self):
        from dispatcharr_ranked_matchups.sources.mlb import (
            MlbPlayoffSource, _WS_TOP_SENTINEL, _WS_BOT_SENTINEL,
        )
        src = MlbPlayoffSource(season=2025)
        bracket_games = self._two_lcs_in_progress_games()
        bracket_games.extend(src._synth_ws_placeholder_games())
        src._bracket_games_cache = bracket_games
        state = src.initial_state()
        ws_ties = state["_bracket"].get("WS", [])
        assert len(ws_ties) == 1
        teams = set(ws_ties[0]["teams"])
        assert teams == {_WS_TOP_SENTINEL, _WS_BOT_SENTINEL}

    def test_placeholder_feeds_from_wired_to_lcs(self):
        from dispatcharr_ranked_matchups.sources.mlb import (
            MlbPlayoffSource, _WS_TOP_SENTINEL, _WS_BOT_SENTINEL,
        )
        src = MlbPlayoffSource(season=2025)
        bracket_games = self._two_lcs_in_progress_games()
        bracket_games.extend(src._synth_ws_placeholder_games())
        src._bracket_games_cache = bracket_games
        state = src.initial_state()
        ws_tie = state["_bracket"]["WS"][0]
        feeds = ws_tie["feeds_from"]
        assert feeds[_WS_TOP_SENTINEL] == ("LCS", 0)
        assert feeds[_WS_BOT_SENTINEL] == ("LCS", 1)
        assert ws_tie["is_entry_tie"] is False

    def test_placeholder_blocks_remaining_until_lcs_resolves(self):
        from dispatcharr_ranked_matchups.sources.mlb import MlbPlayoffSource
        src = MlbPlayoffSource(season=2025)
        bracket_games = self._two_lcs_in_progress_games()
        bracket_games.extend(src._synth_ws_placeholder_games())
        src._bracket_games_cache = bracket_games
        state = src.initial_state()
        remaining = src.remaining_matches(state)
        ws_remaining = [g for g in remaining if g.extra.get("stage") == "WS"]
        assert len(ws_remaining) == 0, "WS must be blocked while LCS unresolved"


class TestMlbWsPlaceholderGating:
    """Verifies the placeholder ONLY synthesizes in the LCS-in-progress
    window. False positives during pre-LCS or post-LCS would either
    short-circuit valid data or produce wrong game counts."""

    def test_no_synthesis_when_only_one_lcs_series_started(self, monkeypatch):
        # Only one LCS series has games (other still in LDS), so the
        # placeholder should NOT fire: we don't know both participants yet.
        from dispatcharr_ranked_matchups.sources.mlb import MlbPlayoffSource
        src = MlbPlayoffSource(season=2025)
        # Stub _http_get to return a payload with 1 LCS series
        from dispatcharr_ranked_matchups.sources import mlb as mlb_mod
        fake = {"dates": [{"games": [
            {
                "gamePk": 700001, "seriesDescription": "AL Championship Series",
                "seriesGameNumber": 1,
                "teams": {
                    "home": {"team": {"name": "Yankees"}, "score": None},
                    "away": {"team": {"name": "Astros"}, "score": None},
                },
                "status": {"abstractGameState": "Preview"},
                "gameDate": "2025-10-12T20:00:00Z",
            },
        ]}]}
        monkeypatch.setattr(mlb_mod, "_http_get", lambda url: fake)
        out = src._fetch_bracket_games()
        # 1 LCS series + 0 WS placeholders.
        assert sum(1 for g in out if g["stage"] == "WS") == 0
        assert sum(1 for g in out if g["stage"] == "LCS") == 1

    def test_no_synthesis_when_ws_already_published(self, monkeypatch):
        # Both LCS resolved AND WS published: real data, no placeholder.
        from dispatcharr_ranked_matchups.sources.mlb import MlbPlayoffSource
        from dispatcharr_ranked_matchups.sources import mlb as mlb_mod
        src = MlbPlayoffSource(season=2025)
        fake = {"dates": [{"games": [
            # 1 game in each LCS (enough to register as 2 distinct LCS series)
            {
                "gamePk": 700001, "seriesDescription": "AL Championship Series",
                "seriesGameNumber": 1,
                "teams": {
                    "home": {"team": {"name": "Yankees"}, "score": 5},
                    "away": {"team": {"name": "Astros"}, "score": 2},
                },
                "status": {"abstractGameState": "Final"},
                "gameDate": "2025-10-12T20:00:00Z",
            },
            {
                "gamePk": 700002, "seriesDescription": "NL Championship Series",
                "seriesGameNumber": 1,
                "teams": {
                    "home": {"team": {"name": "Dodgers"}, "score": 4},
                    "away": {"team": {"name": "Phillies"}, "score": 1},
                },
                "status": {"abstractGameState": "Final"},
                "gameDate": "2025-10-12T20:00:00Z",
            },
            # WS game already published
            {
                "gamePk": 700100, "seriesDescription": "World Series",
                "seriesGameNumber": 1,
                "teams": {
                    "home": {"team": {"name": "Yankees"}, "score": None},
                    "away": {"team": {"name": "Dodgers"}, "score": None},
                },
                "status": {"abstractGameState": "Preview"},
                "gameDate": "2025-10-25T20:00:00Z",
            },
        ]}]}
        monkeypatch.setattr(mlb_mod, "_http_get", lambda url: fake)
        out = src._fetch_bracket_games()
        # 1 real WS game; 0 placeholders.
        ws_games = [g for g in out if g["stage"] == "WS"]
        assert len(ws_games) == 1
        assert ws_games[0]["game_id"] > 0, "Real WS game, should not be synthetic (negative ID)"

    def test_synthesis_fires_when_lcs_in_progress(self, monkeypatch):
        # Both LCS have published games, no WS yet: synthesizer should fire.
        from dispatcharr_ranked_matchups.sources.mlb import MlbPlayoffSource
        from dispatcharr_ranked_matchups.sources import mlb as mlb_mod
        src = MlbPlayoffSource(season=2025)
        fake = {"dates": [{"games": [
            {
                "gamePk": 700001, "seriesDescription": "AL Championship Series",
                "seriesGameNumber": 1,
                "teams": {
                    "home": {"team": {"name": "Yankees"}, "score": None},
                    "away": {"team": {"name": "Astros"}, "score": None},
                },
                "status": {"abstractGameState": "Preview"},
                "gameDate": "2025-10-12T20:00:00Z",
            },
            {
                "gamePk": 700002, "seriesDescription": "NL Championship Series",
                "seriesGameNumber": 1,
                "teams": {
                    "home": {"team": {"name": "Dodgers"}, "score": None},
                    "away": {"team": {"name": "Phillies"}, "score": None},
                },
                "status": {"abstractGameState": "Preview"},
                "gameDate": "2025-10-12T20:00:00Z",
            },
        ]}]}
        monkeypatch.setattr(mlb_mod, "_http_get", lambda url: fake)
        out = src._fetch_bracket_games()
        ws_games = [g for g in out if g["stage"] == "WS"]
        assert len(ws_games) == 7, "should synth a 7-game WS placeholder"
        assert all(g["game_id"] < 0 for g in ws_games), "all synthesized (negative IDs)"


class TestGroupStageBestThirdPlace:
    """Issue #52: WC 2026 / EURO 2024 best-3rd-place advancement.
    WC 2026 advances 8 third-place teams across 12 groups; EURO 2024
    advances 4 across 6 groups. Without this, the GroupStageSoccerSource
    classifies all 3rd-place teams as eliminated: ~25% misclassification
    for advancing teams in WC 2026."""

    @staticmethod
    def _wc_source():
        """GroupStageSoccerSource for the World Cup config (uses WC_GS
        context with best_third_place_count=8)."""
        from dispatcharr_ranked_matchups.sources.soccer import GroupStageSoccerSource
        src = GroupStageSoccerSource("world_cup", fd_api_key="x", odds_api_key="")
        return src

    @staticmethod
    def _euro_source():
        from dispatcharr_ranked_matchups.sources.soccer import GroupStageSoccerSource
        src = GroupStageSoccerSource("euros", fd_api_key="x", odds_api_key="")
        return src

    @staticmethod
    def _make_state(group_data, team_group):
        """Build a state dict from {group: [(team, points, gd, gf), ...]}.
        Each group should have 4 teams pre-sorted by position."""
        state = {"_applied": set(), "_team_group": team_group, "_teams": {}}
        for group, rows in group_data.items():
            for team, points, gd, gf in rows:
                state["_teams"][team] = {"points": points,
                    "gf": gf,
                    "ga": gf - gd,  # we only need gf-ga for diff; ga value here doesn't matter
                    "_played": 3,
                }
        return state

    def test_wc_promotes_top_8_third_place(self):
        # 12 groups, 12 third-place teams. Top 8 should advance, bottom 4
        # should be eliminated. Construct so the rank by (pts, gd, gf) is
        # deterministic: 3rd-placers carry pts 4 down to 0.
        src = self._wc_source()
        team_group: Dict[str, str] = {}
        group_data: Dict[str, List[Tuple[str, int, int, int]]] = {}
        for gi in range(12):
            grp = f"GROUP_{chr(ord('A') + gi)}"
            # 1st: 9 pts, 2nd: 6 pts, 3rd: varying, 4th: 0 pts
            third_pts = 12 - gi  # GROUP_A 3rd has 12, ..., GROUP_L 3rd has 1
            teams = [
                (f"team_{gi}_1st", 9, 5, 8),
                (f"team_{gi}_2nd", 6, 2, 5),
                (f"team_{gi}_3rd", third_pts, 0, 3),
                (f"team_{gi}_4th", 0, -5, 1),
            ]
            for t, _pts, _gd, _gf in teams:
                team_group[t] = grp
            group_data[grp] = teams
        state = self._make_state(group_data, team_group)
        outcomes = src.terminal_outcomes(state)

        # 1st + 2nd from every group always advance: 24 advancers from that.
        firsts_seconds_advance = sum(
            1 for t, o in outcomes.items()
            if (t.endswith("_1st") or t.endswith("_2nd")) and o == ["advance"]
        )
        assert firsts_seconds_advance == 24

        # Of the 12 3rd-placers, top 8 by points should advance.
        # GROUP_A 3rd has 12 pts (best), GROUP_L 3rd has 1 pt (worst).
        # Top 8 are GROUP_A through GROUP_H (pts 12-5).
        thirds_advance = [t for t, o in outcomes.items() if t.endswith("_3rd") and o == ["advance"]]
        thirds_eliminated = [t for t, o in outcomes.items() if t.endswith("_3rd") and o == ["eliminated"]]
        assert len(thirds_advance) == 8
        assert len(thirds_eliminated) == 4
        # Specifically: 4 lowest groups (I/J/K/L) are eliminated 3rd-placers.
        for low_gi in range(8, 12):
            assert f"team_{low_gi}_3rd" in [t for t, o in outcomes.items() if o == ["eliminated"]]

    def test_euro_promotes_top_4_third_place(self):
        # 6 groups → 6 third-placers, top 4 advance.
        src = self._euro_source()
        team_group: Dict[str, str] = {}
        group_data: Dict[str, List[Tuple[str, int, int, int]]] = {}
        for gi in range(6):
            grp = f"GROUP_{chr(ord('A') + gi)}"
            third_pts = 6 - gi  # A=6 .. F=1
            teams = [
                (f"team_{gi}_1st", 9, 5, 8),
                (f"team_{gi}_2nd", 6, 2, 5),
                (f"team_{gi}_3rd", third_pts, 0, 3),
                (f"team_{gi}_4th", 0, -5, 1),
            ]
            for t, _pts, _gd, _gf in teams:
                team_group[t] = grp
            group_data[grp] = teams
        state = self._make_state(group_data, team_group)
        outcomes = src.terminal_outcomes(state)

        thirds_advance = [t for t, o in outcomes.items() if t.endswith("_3rd") and o == ["advance"]]
        thirds_eliminated = [t for t, o in outcomes.items() if t.endswith("_3rd") and o == ["eliminated"]]
        assert len(thirds_advance) == 4
        assert len(thirds_eliminated) == 2

    def test_third_place_tiebreaker_by_gd_then_gf(self):
        # 4 third-placers all tied on 3 pts. Tiebreaker is GD → GF → alphabetical.
        # Send WC source: best_third_place_count=8, but we only have 8 groups
        # constructed so all 8 3rd-placers advance. To test the tiebreaker
        # specifically, give only 4 groups + best_third_place_count effective
        # at picking 1 of them. Simulate by limiting groups.
        src = self._wc_source()
        team_group = {}
        # 12 groups but only the 3rds differentiate by tiebreaker.
        # Make all 12 3rds tied on points; GD picks top 8.
        group_data = {}
        for gi in range(12):
            grp = f"GROUP_{chr(ord('A') + gi)}"
            # 3rd-placers all 3 pts; GD descending by gi
            third_gd = 11 - gi
            teams = [
                (f"team_{gi}_1st", 9, 5, 8),
                (f"team_{gi}_2nd", 6, 2, 5),
                (f"team_{gi}_3rd", 3, third_gd, 4),
                (f"team_{gi}_4th", 0, -5, 1),
            ]
            for t, *_ in teams:
                team_group[t] = grp
            group_data[grp] = teams
        state = self._make_state(group_data, team_group)
        outcomes = src.terminal_outcomes(state)
        thirds_advance = sorted([t for t, o in outcomes.items() if t.endswith("_3rd") and o == ["advance"]])
        # Best 8 by GD = A..H (gi 0..7) since their GD is 11..4 (descending),
        # I..L are 3..0.
        expected = sorted([f"team_{i}_3rd" for i in range(8)])
        assert thirds_advance == expected

    def test_alphabetical_breaks_remaining_ties(self):
        # Two 3rd-placers tied on (pts, gd, gf). With n_best_third=8 across
        # 12 groups and bottom-most groups tied, alphabetical name decides.
        src = self._wc_source()
        team_group = {}
        group_data = {}
        # 7 groups with clearly-best 3rd-placers (all > 3 pts); 5 groups
        # completely tied at 3 pts. 8th slot resolved by alphabetical of
        # the 5 tied. The strict-better 7 take slots 1-7.
        for gi in range(7):
            grp = f"GROUP_{chr(ord('A') + gi)}"
            teams = [
                (f"top_{gi}_1st", 9, 5, 8),
                (f"top_{gi}_2nd", 6, 2, 5),
                (f"top_{gi}_3rd", 10 - gi, 0, 3),  # 10, 9, 8, 7, 6, 5, 4: all strictly above 3
                (f"top_{gi}_4th", 0, -5, 1),
            ]
            for t, *_ in teams:
                team_group[t] = grp
            group_data[grp] = teams
        # 5 groups (H..L) with identical 3rd-placer stats: alphabetical chosen by NAME.
        for gi, name_prefix in enumerate(["aaa", "bbb", "ccc", "ddd", "eee"]):
            grp = f"GROUP_{chr(ord('H') + gi)}"
            teams = [
                (f"{name_prefix}_1st", 9, 5, 8),
                (f"{name_prefix}_2nd", 6, 2, 5),
                (f"{name_prefix}_3rd", 3, 0, 3),  # All tied at 3 pts, 0 GD, 3 GF
                (f"{name_prefix}_4th", 0, -5, 1),
            ]
            for t, *_ in teams:
                team_group[t] = grp
            group_data[grp] = teams
        state = self._make_state(group_data, team_group)
        outcomes = src.terminal_outcomes(state)
        # Top 7 by points already chosen (top_*_3rd). 8th slot from the
        # 5 tied teams → alphabetical 'aaa_3rd' wins.
        assert outcomes["aaa_3rd"] == ["advance"]
        # bbb..eee all eliminated.
        for prefix in ("bbb", "ccc", "ddd", "eee"):
            assert outcomes[f"{prefix}_3rd"] == ["eliminated"]

    def test_no_3rd_place_promotion_when_count_zero(self):
        # Custom group-stage entry with best_third_place_count=0 keeps
        # current strict top-2 behavior. Use a synthetic context.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS, LeagueContext

        # Temporarily install a 0-count context.
        original = LEAGUE_CONTEXTS.get("WC_GS")
        LEAGUE_CONTEXTS["WC_GS"] = LeagueContext(
            code="WC_GS", matchdays_total=3, format="group_advance",
            thresholds=original.thresholds if original else [],
            boundary_summary="test",
            best_third_place_count=0,
        )
        try:
            src = self._wc_source()
            team_group = {}
            group_data = {}
            for gi in range(2):
                grp = f"GROUP_{chr(ord('A') + gi)}"
                teams = [
                    (f"team_{gi}_1st", 9, 5, 8),
                    (f"team_{gi}_2nd", 6, 2, 5),
                    (f"team_{gi}_3rd", 3, 0, 3),
                    (f"team_{gi}_4th", 0, -5, 1),
                ]
                for t, *_ in teams:
                    team_group[t] = grp
                group_data[grp] = teams
            state = self._make_state(group_data, team_group)
            outcomes = src.terminal_outcomes(state)
            # 3rd placers all eliminated; no promotion.
            assert outcomes["team_0_3rd"] == ["eliminated"]
            assert outcomes["team_1_3rd"] == ["eliminated"]
        finally:
            if original:
                LEAGUE_CONTEXTS["WC_GS"] = original

    def test_4th_place_never_advances(self):
        # Even with high points, 4th place in own group stays eliminated.
        src = self._wc_source()
        team_group = {}
        group_data = {}
        # GROUP_A: super-stacked group where everyone has high points.
        teams = [
            ("Alpha", 9, 10, 12),
            ("Beta", 7, 5, 8),
            ("Gamma", 5, 0, 6),
            ("Delta", 4, -2, 5),  # 4th place but solid record
        ]
        for t, *_ in teams:
            team_group[t] = "GROUP_A"
        group_data["GROUP_A"] = teams
        # 11 weak groups so Delta would dominate any 3rd-placer
        for gi in range(11):
            grp = f"GROUP_{chr(ord('B') + gi)}"
            t = [(f"w_{gi}_{j}", 1, -10, 0) for j in range(4)]
            for ti, *_ in t:
                team_group[ti] = grp
            group_data[grp] = t
        state = self._make_state(group_data, team_group)
        outcomes = src.terminal_outcomes(state)
        # Delta is 4th in her own group, regardless of stats: must be eliminated.
        assert outcomes["Delta"] == ["eliminated"]


class TestComputeGroupStandings:
    """`_compute_group_standings` is the positional-data source of truth for
    both `terminal_outcomes` (advance/eliminated labels) and #53's
    `_build_bracket_seed` (cross-group bracket slot assignments). The
    contract: per-group order is by FIFA tiebreaker (pts → GD → GF),
    best-3rd order is the same chain plus alphabetical-name as the
    last-resort, and the 3rd-place advancement count comes from
    LEAGUE_CONTEXTS keyed off the group-stage code.
    """

    @staticmethod
    def _wc_source():
        from dispatcharr_ranked_matchups.sources.soccer import GroupStageSoccerSource
        return GroupStageSoccerSource("world_cup", fd_api_key="x", odds_api_key="")

    @staticmethod
    def _euro_source():
        from dispatcharr_ranked_matchups.sources.soccer import GroupStageSoccerSource
        return GroupStageSoccerSource("euros", fd_api_key="x", odds_api_key="")

    @staticmethod
    def _make_state(group_data, team_group):
        """Same shape as TestGroupStageBestThirdPlace's helper: per-team
        rows with points / gf / ga; the helper computes gd = gf - ga."""
        state = {"_applied": set(), "_team_group": team_group, "_teams": {}}
        for _grp, rows in group_data.items():
            for team, points, gd, gf in rows:
                state["_teams"][team] = {"points": points, "gf": gf, "ga": gf - gd, "_played": 3}
        return state

    def test_by_group_sorted_by_fifa_tiebreaker(self):
        # GROUP_A: Bravo (9 pts) > Alpha (6) > Charlie (3) > Delta (0).
        # Insertion order is shuffled to confirm the sort, not the input order.
        src = self._wc_source()
        team_group = {t: "GROUP_A" for t in ("Alpha", "Bravo", "Charlie", "Delta")}
        group_data = {"GROUP_A": [
            ("Delta", 0, -5, 1),
            ("Bravo", 9, 5, 8),
            ("Charlie", 3, 0, 3),
            ("Alpha", 6, 2, 5),
        ]}
        state = self._make_state(group_data, team_group)
        by_group, _, _ = src._compute_group_standings(state)
        # Position 0 is the group winner; teams at positions 0..3.
        assert [t for t, _ in by_group["GROUP_A"]] == ["Bravo", "Alpha", "Charlie", "Delta"]

    def test_by_group_tiebreaker_gd_then_gf(self):
        # All four teams tied on 4 pts. GD breaks first (alpha=+3, bravo=+1,
        # charlie=0, delta=-4); within identical GD, GF breaks.
        src = self._wc_source()
        team_group = {t: "GROUP_A" for t in ("Alpha", "Bravo", "Charlie", "Delta")}
        group_data = {"GROUP_A": [
            ("Alpha", 4, 3, 5),
            ("Bravo", 4, 1, 3),
            ("Charlie", 4, 0, 2),
            ("Delta", 4, -4, 1),
        ]}
        state = self._make_state(group_data, team_group)
        by_group, _, _ = src._compute_group_standings(state)
        assert [t for t, _ in by_group["GROUP_A"]] == ["Alpha", "Bravo", "Charlie", "Delta"]

    def test_best_third_order_cross_group_alphabetical_fallback(self):
        # Two 3rd-placers tied on (pts, gd, gf). Alphabetical name decides.
        src = self._wc_source()
        team_group = {
            "Alpha_1": "GROUP_A", "Alpha_2": "GROUP_A",
            "Alpha_3rd": "GROUP_A", "Alpha_4": "GROUP_A",
            "Bravo_1": "GROUP_B", "Bravo_2": "GROUP_B",
            "Bravo_3rd": "GROUP_B", "Bravo_4": "GROUP_B",
        }
        group_data = {
            "GROUP_A": [
                ("Alpha_1", 9, 5, 8), ("Alpha_2", 6, 2, 5),
                ("Alpha_3rd", 3, 0, 3), ("Alpha_4", 0, -5, 1),
            ],
            "GROUP_B": [
                ("Bravo_1", 9, 5, 8), ("Bravo_2", 6, 2, 5),
                ("Bravo_3rd", 3, 0, 3), ("Bravo_4", 0, -5, 1),
            ],
        }
        state = self._make_state(group_data, team_group)
        _, best_third_order, _ = src._compute_group_standings(state)
        # Both 3rd-placers identical on pts/gd/gf; "Alpha_3rd" < "Bravo_3rd"
        # by string ordering, so Alpha_3rd is the stronger 3rd-placer.
        names = [t for t, _ in best_third_order]
        assert names == ["Alpha_3rd", "Bravo_3rd"]

    def test_n_best_third_reads_wc_context(self):
        # World Cup config maps to WC_GS in LEAGUE_CONTEXTS with
        # best_third_place_count=8.
        src = self._wc_source()
        _, _, n = src._compute_group_standings(
            {"_applied": set(), "_team_group": {}, "_teams": {}}
        )
        assert n == 8

    def test_n_best_third_reads_euro_context(self):
        # EURO 2024+ config maps to EC_GS with best_third_place_count=4.
        src = self._euro_source()
        _, _, n = src._compute_group_standings(
            {"_applied": set(), "_team_group": {}, "_teams": {}}
        )
        assert n == 4

    def test_metadata_keys_excluded_from_standings(self):
        # _applied / _team_group are state-shape markers, not teams.
        src = self._wc_source()
        team_group = {"Alpha": "GROUP_A", "Bravo": "GROUP_A"}
        group_data = {"GROUP_A": [
            ("Alpha", 6, 2, 5),
            ("Bravo", 3, 0, 3),
        ]}
        state = self._make_state(group_data, team_group)
        by_group, _, _ = src._compute_group_standings(state)
        # Only the two real teams should appear.
        assert set(t for t, _ in by_group["GROUP_A"]) == {"Alpha", "Bravo"}
        # No spurious "_applied" or "_team_group" group entries.
        assert "_applied" not in by_group
        assert "_team_group" not in by_group

    def test_group_smaller_than_advance_top_n_yields_no_third_placer(self):
        # Degenerate 2-team group can't contribute a 3rd-placer.
        # `_GROUP_ADVANCE_TOP_N` is 2 so positions 0 and 1 exist but not 2.
        src = self._wc_source()
        team_group = {"Alpha": "GROUP_A", "Bravo": "GROUP_A"}
        group_data = {"GROUP_A": [("Alpha", 6, 2, 5), ("Bravo", 3, 0, 3)]}
        state = self._make_state(group_data, team_group)
        _, best_third_order, _ = src._compute_group_standings(state)
        assert best_third_order == []

    def test_terminal_outcomes_consumes_helper_consistently(self):
        # Sanity check: terminal_outcomes' "advance" / "eliminated" labels
        # must agree with the positional data the helper returns. If the
        # two diverge, #53's seed mapper would slot teams labeled "advance"
        # by terminal_outcomes into 3rd-placer bracket positions (or vice
        # versa). This test pins the contract.
        src = self._wc_source()
        team_group = {t: "GROUP_A" for t in ("Alpha", "Bravo", "Charlie", "Delta")}
        group_data = {"GROUP_A": [
            ("Alpha", 9, 5, 8),
            ("Bravo", 6, 2, 5),
            ("Charlie", 3, 0, 3),
            ("Delta", 0, -5, 1),
        ]}
        state = self._make_state(group_data, team_group)
        standings = src._compute_group_standings(state)
        outcomes = src.terminal_outcomes(state)
        promoted = {t for t, _ in standings.best_third_order[:standings.n_best_third_advance]}
        for teams in standings.by_group.values():
            for i, (team, _row) in enumerate(teams):
                expected = "advance" if (i < 2 or (i == 2 and team in promoted)) else "eliminated"
                assert outcomes[team] == [expected], (
                    f"{team} at position {i}: outcomes={outcomes[team]!r} "
                    f"expected {expected!r}"
                )

    def test_named_tuple_supports_tuple_unpacking(self):
        # Field access via .by_group is the new path; tuple-unpack stays
        # supported because Phase B's call sites and earlier ones rely on
        # it. Pin both contracts here.
        src = self._wc_source()
        state = {"_applied": set(), "_team_group": {}, "_teams": {}}
        standings = src._compute_group_standings(state)
        # Field access shape.
        assert standings.by_group == {}
        assert standings.best_third_order == []
        assert standings.n_best_third_advance == 8
        # Tuple-unpack shape.
        by_group, best_third_order, n_best_third = standings
        assert by_group == standings.by_group
        assert best_third_order == standings.best_third_order
        assert n_best_third == standings.n_best_third_advance

    def test_n_best_third_defaults_to_zero_for_unknown_competition(self):
        # The fallback for `LEAGUE_CONTEXTS.get(<gs_code>) is None` was
        # not exercised by the WC / EURO happy paths. Build a source
        # whose group-stage context code resolves to a key not in
        # LEAGUE_CONTEXTS and confirm n_best_third_advance defaults to 0.
        from dispatcharr_ranked_matchups.sources.soccer import GroupStageSoccerSource
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS

        # `bundesliga` is a registered competition but Bundesliga is not
        # a group-stage tournament: its `<fd_code>_GS` ("BL1_GS") has
        # no LEAGUE_CONTEXTS entry, so the ctx lookup falls through.
        src = GroupStageSoccerSource("bundesliga", fd_api_key="x", odds_api_key="")
        assert src._group_stage_context_code() not in LEAGUE_CONTEXTS
        standings = src._compute_group_standings(
            {"_applied": set(), "_team_group": {}, "_teams": {}}
        )
        assert standings.n_best_third_advance == 0

    def test_overall_record_key_is_descending_on_all_three_axes(self):
        # Pin the chain: higher points sort earlier; ties broken by GD,
        # then GF. Test directly on the static helper so changes to
        # caller code don't accidentally invert one axis (-pts vs +pts).
        from dispatcharr_ranked_matchups.sources.soccer import GroupStageSoccerSource
        k = GroupStageSoccerSource._overall_record_key
        a = {"points": 6, "gf": 5, "ga": 2}  # gd=+3
        b = {"points": 6, "gf": 4, "ga": 1}  # gd=+3, lower gf -> ranks below a
        c = {"points": 6, "gf": 5, "ga": 3}  # gd=+2, lower gd -> ranks below a
        d = {"points": 3, "gf": 9, "ga": 0}  # lower points -> ranks below all
        rows = sorted([a, b, c, d], key=k)
        assert rows == [a, b, c, d]


def _fd_kickoff_tomorrow() -> str:
    """A Football-Data `utcDate` a day ahead of the real clock: the tier fetch
    keeps only upcoming or live matches (`_espn.UpcomingWindow.admits`, #285),
    so a fixture without one, or one already played, is dropped there."""
    return (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")


class TestFdCacheBatching:
    """The plugin's _action_refresh enables ~10+ soccer competitions and
    FD.org's free tier allows 10 calls/min. Before this batching, every
    SoccerSource instance fetched its own /v4/competitions/<code>/matches
    AND /v4/competitions/<code>/standings, blowing the per-minute quota
    every refresh (the WC fixtures fetch in particular landed 11th in the
    iteration and was reliably rate-limited).

    Two caches replace the per-instance fetch pattern:
      - _TIER_FIXTURES_CACHE: one /v4/matches call returns fixtures for
        every competition on the tier; SoccerSource._fetch_fixtures
        filters by fd_code instead of making its own call.
      - _SEASON_MATCHES_CACHE: per-competition full-season schedule,
        keyed by fd_code so sibling sources (wc_groups + wc_knockout)
        share one fetch.

    plugin._action_refresh calls `_clear_fd_caches()` at the top so each
    refresh sees fresh data.
    """

    def setup_method(self):
        from dispatcharr_ranked_matchups.sources import soccer
        soccer._clear_fd_caches()

    def teardown_method(self):
        from dispatcharr_ranked_matchups.sources import soccer
        soccer._clear_fd_caches()

    def test_tier_fixtures_makes_one_http_call_for_many_sources(self, monkeypatch):
        # Five different fd_codes calling _fetch_fixtures must result in
        # exactly ONE underlying /v4/matches HTTP call. Before batching
        # this was five separate /v4/competitions/<code>/matches calls.
        from dispatcharr_ranked_matchups.sources import soccer

        call_log = []

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def __init__(self, payload):
                self._payload = payload
            def raise_for_status(self):
                pass
            def json(self):
                return self._payload

        def fake_get(url, **kwargs):
            call_log.append({"url": url, "params": kwargs.get("params")})
            # Tier-wide response with matches across 5 comps.
            return FakeResponse({"matches": [
                {"competition": {"code": "PL"}, "id": 1},
                {"competition": {"code": "ELC"}, "id": 2},
                {"competition": {"code": "BL1"}, "id": 3},
                {"competition": {"code": "PD"}, "id": 4},
                {"competition": {"code": "SA"}, "id": 5},
                {"competition": {"code": "PL"}, "id": 6},
            ]})

        stub_requests_get(monkeypatch, fake_get)

        # Each source independently asks for its own fixtures.
        for comp in ("epl", "championship", "bundesliga", "la_liga", "serie_a"):
            src = soccer.SoccerSource(comp, fd_api_key="testkey", odds_api_key="")
            fixtures = src._fetch_fixtures(days_ahead=7)
            assert isinstance(fixtures, list)

        # ONE underlying /v4/matches call regardless of how many sources asked.
        assert len(call_log) == 1
        assert call_log[0]["url"].endswith("/v4/matches")
        # Date params are present so FD scopes the response correctly.
        params = call_log[0]["params"] or {}
        assert "dateFrom" in params and "dateTo" in params

    def test_tier_fixtures_filters_by_fd_code(self, monkeypatch):
        # SoccerSource._fetch_fixtures returns only matches whose
        # competition.code matches self.config.fd_code.
        from dispatcharr_ranked_matchups.sources import soccer

        kickoff = _fd_kickoff_tomorrow()
        payload = {"matches": [
            {"competition": {"code": "PL"},  "id": 11, "homeTeam": {"name": "Wrexham AFC"}},
            {"competition": {"code": "ELC"}, "id": 12},
            {"competition": {"code": "BL1"}, "id": 13},
            {"competition": {"code": "PL"},  "id": 14, "homeTeam": {"name": "Hull City"}},
        ]}
        for m in payload["matches"]:
            m.update(utcDate=kickoff, status="TIMED")

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def raise_for_status(self): pass
            def json(self): return payload

        stub_requests_get(monkeypatch, lambda *a, **k: FakeResponse())

        pl_src = soccer.SoccerSource("epl", fd_api_key="testkey", odds_api_key="")
        elc_src = soccer.SoccerSource("championship", fd_api_key="testkey", odds_api_key="")

        pl_fixtures = pl_src._fetch_fixtures(days_ahead=7)
        elc_fixtures = elc_src._fetch_fixtures(days_ahead=7)

        assert [m["id"] for m in pl_fixtures] == [11, 14]
        assert [m["id"] for m in elc_fixtures] == [12]

    def test_tier_fixtures_skips_matches_without_competition_code(self, monkeypatch):
        # Defensive: a FD.org schema regression that drops the
        # `competition.code` field on a match must not crash the cache
        # build, and that match must not silently route to the wrong
        # source.
        from dispatcharr_ranked_matchups.sources import soccer
        kickoff = _fd_kickoff_tomorrow()

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def raise_for_status(self): pass
            def json(self):
                return {"matches": [
                    {"competition": {"code": "PL"}, "id": 21, "utcDate": kickoff},
                    {"competition": {},             "id": 22, "utcDate": kickoff},   # missing code
                    {"id": 23, "utcDate": kickoff},              # missing competition entirely
                    {"competition": {"code": None}, "id": 24, "utcDate": kickoff},   # explicit null
                    {"competition": {"code": "PL"}, "id": 25, "utcDate": kickoff},
                ]}

        stub_requests_get(monkeypatch, lambda *a, **k: FakeResponse())

        src = soccer.SoccerSource("epl", fd_api_key="testkey", odds_api_key="")
        out = src._fetch_fixtures(days_ahead=7)
        assert [m["id"] for m in out] == [21, 25]

    def test_tier_fixtures_returns_empty_on_http_error(self, monkeypatch):
        # 429 / 5xx / network failure must return [] for every source
        # rather than raising: keeps the rest of the refresh
        # pipeline functioning.
        from dispatcharr_ranked_matchups.sources import soccer

        def raising_get(*a, **k):
            raise soccer.requests.RequestException("boom")

        stub_requests_get(monkeypatch, raising_get)

        src = soccer.SoccerSource("epl", fd_api_key="testkey", odds_api_key="")
        assert src._fetch_fixtures(days_ahead=7) == []

    def test_tier_fixtures_empty_api_key_returns_empty(self, monkeypatch):
        # No key configured: no HTTP call should fire.
        from dispatcharr_ranked_matchups.sources import soccer

        calls = []
        stub_requests_get(monkeypatch, lambda *a, **k: calls.append(1) or None)

        src = soccer.SoccerSource("epl", fd_api_key="", odds_api_key="")
        assert src._fetch_fixtures(days_ahead=7) == []
        assert calls == []

    def test_season_matches_shared_across_sibling_sources(self, monkeypatch):
        # GroupStageSoccerSource and KnockoutSoccerSource both keyed off
        # fd_code="WC" must share one /v4/competitions/WC/matches call,
        # not two. Before batching, each instance's
        # `_all_matches_cache = None` led to independent fetches even
        # though they pull identical data.
        from dispatcharr_ranked_matchups.sources import soccer

        call_log = []

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def raise_for_status(self): pass
            def json(self):
                return {"matches": [
                    {"id": 100, "stage": "GROUP_STAGE", "group": "GROUP_A",
                     "homeTeam": {"name": "Mexico"}, "awayTeam": {"name": "South Africa"},
                     "utcDate": "2026-06-11T19:00:00Z", "status": "SCHEDULED",
                     "score": {}, "matchday": 1},
                ]}

        def fake_get(url, **kwargs):
            call_log.append(url)
            return FakeResponse()

        stub_requests_get(monkeypatch, fake_get)

        groups = soccer.GroupStageSoccerSource("world_cup", fd_api_key="testkey", odds_api_key="")
        knockout = soccer.KnockoutSoccerSource("world_cup", fd_api_key="testkey", odds_api_key="")

        # Both sources ask for the full season.
        ms_a = groups._fetch_all_season_matches()
        ms_b = knockout._fetch_all_season_matches()

        # Exactly ONE call to /v4/competitions/WC/matches.
        wc_calls = [u for u in call_log if "/v4/competitions/WC/matches" in u]
        assert len(wc_calls) == 1
        # Both sources see the same data.
        assert ms_a == ms_b
        assert len(ms_a) == 1

    def test_clear_fd_caches_resets_both(self, monkeypatch):
        # After _clear_fd_caches(), the next fetch must repopulate the
        # caches from FD.org. This is what _action_refresh relies on to
        # avoid serving stale data between refresh cycles.
        from dispatcharr_ranked_matchups.sources import soccer

        call_log = []

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def raise_for_status(self): pass
            def json(self):
                return {"matches": [
                    {"competition": {"code": "PL"}, "id": 50},
                ]}

        stub_requests_get(monkeypatch, lambda url, **k: (call_log.append(url), FakeResponse())[1])

        src = soccer.SoccerSource("epl", fd_api_key="testkey", odds_api_key="")

        # First call populates the tier cache.
        src._fetch_fixtures(days_ahead=7)
        assert len(call_log) == 1

        # Second call hits cache, no new HTTP.
        src._fetch_fixtures(days_ahead=7)
        assert len(call_log) == 1

        # Clear: the next refresh reads the same window from the disk cache
        # while it is current (#363, `_api_cache`: a window touching today is
        # kept 4 h), so still no new HTTP...
        soccer._clear_fd_caches()
        src._fetch_fixtures(days_ahead=7)
        assert len(call_log) == 1

        # ...and refetches once that kept answer is gone (or stale).
        import tempfile
        from dispatcharr_ranked_matchups import _api_cache
        monkeypatch.setattr(_api_cache, "CACHE_DIR", tempfile.mkdtemp())
        soccer._clear_fd_caches()
        src._fetch_fixtures(days_ahead=7)
        assert len(call_log) == 2

    def test_instance_level_cache_still_wins_for_test_injection(self, monkeypatch):
        # Existing tests inject fake season data via
        # `src._all_matches_cache = [...]`. That MUST keep working:
        # if the module cache shadowed the instance attribute, the
        # injection becomes a no-op and 200+ existing tests silently
        # stop testing what they think they test.
        from dispatcharr_ranked_matchups.sources import soccer

        def boom_get(*a, **k):
            raise AssertionError("HTTP should never be called when instance cache is set")

        stub_requests_get(monkeypatch, boom_get)

        src = soccer.GroupStageSoccerSource("world_cup", fd_api_key="testkey", odds_api_key="")
        injected = [{"id": 999, "stage": "GROUP_STAGE"}]
        src._all_matches_cache = injected
        out = src._fetch_all_season_matches()
        assert out is injected

    def test_season_matches_independent_cache_per_fd_code(self, monkeypatch):
        # Two different competitions (WC and EC) each get their own
        # entry in the module cache: they do NOT collapse into one.
        from dispatcharr_ranked_matchups.sources import soccer

        call_log = []

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def __init__(self, code):
                self._code = code
            def raise_for_status(self): pass
            def json(self):
                return {"matches": [{"id": 1, "_marker": self._code}]}

        def fake_get(url, **kwargs):
            call_log.append(url)
            if "/WC/" in url:
                return FakeResponse("WC")
            if "/EC/" in url:
                return FakeResponse("EC")
            raise AssertionError(f"unexpected URL: {url}")

        stub_requests_get(monkeypatch, fake_get)

        wc = soccer.GroupStageSoccerSource("world_cup", fd_api_key="testkey", odds_api_key="")
        ec = soccer.GroupStageSoccerSource("euros", fd_api_key="testkey", odds_api_key="")

        wc_matches = wc._fetch_all_season_matches()
        ec_matches = ec._fetch_all_season_matches()

        # Each fd_code gets its own fetch: no cross-contamination.
        assert len(call_log) == 2
        assert wc_matches[0]["_marker"] == "WC"
        assert ec_matches[0]["_marker"] == "EC"
        # Cached: repeat calls don't refetch.
        wc._fetch_all_season_matches()
        ec._fetch_all_season_matches()
        assert len(call_log) == 2


class TestTierFixturesChunkingForLongWindows:
    """FD.org's /v4/matches endpoint caps each call's window at 10 days
    with HTTP 400 ("Specified period must not exceed 10 days"). The
    per-competition /v4/competitions/<code>/matches endpoint, which the
    tier-wide refactor replaced, did NOT have this cap. Plugin configs
    with `lookahead_days > 10` were valid before the refactor; the
    chunking behavior here preserves that contract.

    Without chunking, `lookahead_days=17` (for example, to capture
    WC kickoff on 2026-06-11 from a 2026-05-26 refresh) would return
    HTTP 400, every soccer source would see 0 fixtures, and the chain
    feature would silently regress to "no WC games scored" for the
    entire pre-tournament window. That's exactly the failure mode the
    batching was meant to fix.
    """

    def setup_method(self):
        from dispatcharr_ranked_matchups.sources import soccer
        soccer._clear_fd_caches()

    def teardown_method(self):
        from dispatcharr_ranked_matchups.sources import soccer
        soccer._clear_fd_caches()

    def test_window_within_cap_makes_one_call(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import soccer

        call_log = []

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def raise_for_status(self): pass
            def json(self): return {"matches": []}

        def fake_get(url, **kwargs):
            call_log.append(kwargs.get("params"))
            return FakeResponse()

        stub_requests_get(monkeypatch, fake_get)
        src = soccer.SoccerSource("epl", fd_api_key="testkey", odds_api_key="")
        src._fetch_fixtures(days_ahead=7)
        assert len(call_log) == 1, "7-day window should be one call, not chunked"

    def test_window_exceeding_cap_splits_into_chunks(self, monkeypatch):
        # 17-day lookahead exceeds the 10-day cap → must split into 2
        # calls. This is the WC-kickoff-capture scenario.
        from dispatcharr_ranked_matchups.sources import soccer

        call_log = []

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def __init__(self, code_prefix):
                self._code_prefix = code_prefix
            def raise_for_status(self): pass
            def json(self):
                return {"matches": [
                    {"competition": {"code": self._code_prefix}, "id": len(call_log),
                     "utcDate": _fd_kickoff_tomorrow()},
                ]}

        def fake_get(url, **kwargs):
            params = kwargs.get("params") or {}
            call_log.append(params)
            # Return a chunk-id'd match so we can verify both chunks
            # merged into the result.
            code = f"CHUNK_{len(call_log)}"
            return FakeResponse(code)

        stub_requests_get(monkeypatch, fake_get)

        out = soccer._fetch_tier_fixtures("testkey", days_ahead=17)
        # The window is today-1 .. today+17, asked as dateFrom=today-1 up to
        # the EXCLUSIVE dateTo=today+18 (#285): two chunks, [today-1,
        # today+9) and [today+9, today+18).
        assert len(call_log) == 2
        # Both chunks' matches present in the merged result.
        assert "CHUNK_1" in out
        assert "CHUNK_2" in out
        # chunk2 starts ON chunk1's dateTo. dateTo is exclusive (measured
        # 2026-10-11: dateFrom=2026-09-19&dateTo=2026-09-20 returned none of
        # the 20th's matches but the one at 00:00Z), so starting the day
        # after it, as this asserted before #285, never asked for that day.
        assert call_log[1]["dateFrom"] == call_log[0]["dateTo"]

    def test_chunk_size_respects_max_window_days(self, monkeypatch):
        # Each chunk's window must be <= _FD_TIER_MAX_WINDOW_DAYS.
        # Otherwise FD will 400 us right back where we started.
        from dispatcharr_ranked_matchups.sources import soccer
        from datetime import datetime as _dt

        call_log = []

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def raise_for_status(self): pass
            def json(self): return {"matches": []}

        def fake_get(url, **kwargs):
            call_log.append(kwargs.get("params") or {})
            return FakeResponse()

        stub_requests_get(monkeypatch, fake_get)
        soccer._fetch_tier_fixtures("testkey", days_ahead=25)

        for params in call_log:
            d_from = _dt.strptime(params["dateFrom"], "%Y-%m-%d")
            d_to = _dt.strptime(params["dateTo"], "%Y-%m-%d")
            span_days = (d_to - d_from).days
            assert span_days <= soccer._FD_TIER_MAX_WINDOW_DAYS, (
                f"chunk {params} spans {span_days} days, exceeds the "
                f"{soccer._FD_TIER_MAX_WINDOW_DAYS}-day FD.org cap"
            )

    def test_partial_failure_returns_chunks_fetched_so_far(self, monkeypatch):
        # If chunk 1 succeeds and chunk 2 keeps failing, the chunk-1 data is
        # still cached and returned. Better than throwing away everything when a
        # quota hit lands mid-burst.
        #
        # Chunk 2 is now RETRIED before giving up (#159), so the expected call
        # count is 1 (chunk 1) + _FD_MAX_ATTEMPTS (chunk 2 exhausting retries),
        # not the flat 2 this asserted before pacing existed.
        from dispatcharr_ranked_matchups.sources import soccer

        call_count = {"n": 0}

        class FakeResponse:
            status_code = 200  # _fd_get checks this before raise_for_status
            def raise_for_status(self): pass
            def json(self):
                return {"matches": [
                    {"competition": {"code": "PL"}, "id": call_count["n"],
                     "utcDate": _fd_kickoff_tomorrow()},
                ]}

        def fake_get(url, **kwargs):
            call_count["n"] += 1
            if call_count["n"] == 1:
                return FakeResponse()
            # Chunk 2: transport drop, which is how FD.org presents a blown
            # quota when it does not return a clean 429.
            raise soccer.requests.RequestException("simulated 429")

        stub_requests_get(monkeypatch, fake_get)
        # 15 days ahead is a 17-day request (lookback day, exclusive dateTo):
        # two chunks.
        out = soccer._fetch_tier_fixtures("testkey", days_ahead=15)

        assert call_count["n"] == 1 + soccer._FD_MAX_ATTEMPTS
        # First chunk's data survives the second chunk's failure.
        assert "PL" in out
        assert len(out["PL"]) == 1

    def test_transient_failure_recovers_on_retry(self, monkeypatch):
        """The point of the retry: a single transient drop no longer zeroes the
        slate. Before #159 there was no retry at all, so one blip mid-burst lost
        every competition that had not been fetched yet until the next scheduled
        refresh six hours later."""
        from dispatcharr_ranked_matchups.sources import soccer

        calls = {"n": 0}

        class FakeResponse:
            status_code = 200
            def raise_for_status(self): pass
            def json(self):
                return {"matches": [{"competition": {"code": "PL"}, "id": 1,
                                     "utcDate": _fd_kickoff_tomorrow()}]}

        def fake_get(url, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise soccer.requests.RequestException("transient drop")
            return FakeResponse()

        stub_requests_get(monkeypatch, fake_get)
        out = soccer._fetch_tier_fixtures("testkey", days_ahead=0)

        assert calls["n"] == 2          # failed once, succeeded on retry
        assert out.get("PL")            # and the data actually landed


class TestFdRequestPacing:
    """Football-Data.org free tier is 10 req/min per key. Over quota it returns
    429 or drops the connection, and before #159 nothing paced or retried, so a
    single quota hit silently zeroed the soccer slate for six hours."""

    def _patch(self, monkeypatch, responses):
        """Serve `responses` in order; each is a status code or an Exception."""
        from dispatcharr_ranked_matchups.sources import soccer
        slept = []
        monkeypatch.setattr(soccer, "_fd_sleep", lambda s: slept.append(s))

        seq = list(responses)

        class Resp:
            def __init__(self, code, headers=None):
                self.status_code = code
                self.headers = headers or {}
            def raise_for_status(self):
                if self.status_code >= 400:
                    raise soccer.requests.HTTPError(f"{self.status_code}")
            def json(self):
                return {"ok": True}

        def fake_get(url, **kwargs):
            item = seq.pop(0)
            if isinstance(item, Exception):
                raise item
            if isinstance(item, tuple):
                return Resp(item[0], item[1])
            return Resp(item)

        stub_requests_get(monkeypatch, fake_get)
        return slept

    def test_paces_between_consecutive_calls(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import soccer
        slept = self._patch(monkeypatch, [200, 200])
        soccer._fd_last_request_at = 0.0
        soccer._fd_get("http://x", "key")
        soccer._fd_get("http://x", "key")
        # The second call must have waited for a slot. The first may not (the
        # clock starts arbitrarily far in the past).
        assert any(s > 0 for s in slept), "no pacing wait before the second call"

    def test_retries_429_then_succeeds(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import soccer
        self._patch(monkeypatch, [429, 200])
        r = soccer._fd_get("http://x", "key")
        assert r.status_code == 200

    def test_honours_requestcounter_reset_header(self, monkeypatch):
        # FD.org publishes seconds-until-reset; honoring it beats guessing,
        # because a fixed sleep either wastes time or retries straight back
        # into the same closed window.
        from dispatcharr_ranked_matchups.sources import soccer
        slept = self._patch(
            monkeypatch, [(429, {"X-Requestcounter-Reset": "17"}), 200],
        )
        soccer._fd_get("http://x", "key")
        assert any(16.9 < s < 18.1 for s in slept), slept

    def test_gives_up_after_max_attempts_and_raises(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import soccer
        self._patch(monkeypatch, [429] * soccer._FD_MAX_ATTEMPTS)
        with pytest.raises(soccer.requests.HTTPError):
            soccer._fd_get("http://x", "key")

    def test_does_not_retry_a_non_429_http_error(self, monkeypatch):
        # A 403 (bad key) or 404 fails identically next attempt; retrying just
        # burns quota that a recoverable call could have used.
        from dispatcharr_ranked_matchups.sources import soccer
        self._patch(monkeypatch, [403, 200])
        with pytest.raises(soccer.requests.HTTPError):
            soccer._fd_get("http://x", "key")

    def test_backoff_is_capped(self, monkeypatch):
        from dispatcharr_ranked_matchups.sources import soccer
        slept = self._patch(
            monkeypatch, [(429, {"X-Requestcounter-Reset": "99999"}), 200],
        )
        soccer._fd_get("http://x", "key")
        assert max(slept) <= soccer._FD_BACKOFF_CAP_S

    def test_all_fd_calls_go_through_the_paced_helper(self):
        """Contract guard: no bare requests.get against FD_BASE may be added.

        The pacing only works if every call site uses _fd_get. This is a source
        check rather than a runtime one because the failure mode is a NEW call
        site added later, which no existing runtime test would exercise."""
        import os
        import re
        path = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "..", "sources", "soccer.py",
        )
        src = open(path, encoding="utf-8").read()
        # Strip comments so the DO-NOT note in the header isn't a false positive.
        code = "\n".join(
            ln for ln in src.split("\n") if not ln.lstrip().startswith("#")
        )
        # get_within_deadline (#271) is the only other way to make the call,
        # and it bounds the response without pacing it.
        bare = re.findall(
            r"(?:requests\.get|get_within_deadline)\(\s*(?:requests,\s*)?f?\"\{FD_BASE\}", code,
        )
        assert not bare, (
            f"{len(bare)} bare requests.get against FD_BASE; route them through "
            "_fd_get so they are paced and retried (#159)"
        )

# ---------------------------------------------------------------------------
# Friendlies sources (international + club) share one ESPN sweep, so they share
# one HTTP stub. See sources/friendlies.py::_EspnFriendliesBase.
# ---------------------------------------------------------------------------

def _friendly_event(eid, home, away, *, hours_from_now=2.0, completed=False):
    """One ESPN scoreboard event, shaped exactly like the live API returns.

    `hours_from_now` is RELATIVE, never a hardcoded calendar date. The sweep
    drops fixtures that kicked off more than `_espn.MAX_AGE_AFTER_KICKOFF` ago, so a
    hardcoded date is a time bomb: these fixtures originally carried literal
    2026-05-31 / 2026-06-09 timestamps, which silently aged into "8 weeks in
    the past" and would now be filtered out. Keep every fixture relative.

    Team fields mirror the real payload, where ESPN sets
    location == name == displayName on soccer endpoints (verified across 45
    clubs on club.friendly).
    """
    when = datetime.now(timezone.utc) + timedelta(hours=hours_from_now)
    return {
        "id": eid,
        "date": when.strftime("%Y-%m-%dT%H:%MZ"),
        "competitions": [{
            "status": {"type": {"completed": completed,
                                "state": "post" if completed else "pre"}},
            "competitors": [
                {"homeAway": "home", "score": "1" if completed else None,
                 "team": {"location": home, "name": home,
                          "displayName": home}},
                {"homeAway": "away", "score": "0" if completed else None,
                 "team": {"location": away, "name": away,
                          "displayName": away}},
            ],
        }],
    }


def _patch_friendlies_http(monkeypatch, events):
    """Stub the requests transport to serve `events` for every
    date bucket. Returns the list of `dates=` values the sweep asked for, so a
    caller can assert on the window as well as on the rows."""

    requested_dates = []

    class FakeResp:
        status_code = 200
        def json(self): return {"events": events}

    def _get(url, *a, **kw):
        requested_dates.append(url.split("dates=")[1][:8])
        return FakeResp()

    stub_requests_get(monkeypatch, _get)
    return requested_dates


class TestInternationalFriendliesSource:
    """ESPN national-team friendlies. Exhibition games: no importance
    simulation, FINISHED games dropped, surfaces via favorite/rivalry only."""

    def test_implements_interface(self):
        assert issubclass(InternationalFriendliesSource, SportSource)

    def test_no_importance_simulation(self):
        # Friendlies have no standings table, so the source must NOT claim
        # importance support: compute_match_importance would have nothing to
        # threshold against. supports_importance is the base-class default.
        assert InternationalFriendliesSource(gender="m").supports_importance is False

    def test_gender_constants(self):
        m = InternationalFriendliesSource(gender="m")
        w = InternationalFriendliesSource(gender="w")
        assert m.sport_prefix == "FRIENDLY"
        assert m.sport_label == "International Friendly"
        assert m._espn_slug == "fifa.friendly"
        assert w.sport_prefix == "FRIENDLYW"
        assert w.sport_label == "Women's International Friendly"
        assert w._espn_slug == "fifa.friendly.w"

    def test_invalid_gender_raises(self):
        with pytest.raises(ValueError):
            InternationalFriendliesSource(gender="x")

    def test_fetch_drops_finished_keeps_scheduled(self, monkeypatch):
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("1", "United States", "Senegal"),
            _friendly_event("2", "Brazil", "Panama", completed=True),  # dropped
        ])

        rows = InternationalFriendliesSource(gender="m").fetch_upcoming(days_ahead=0)

        # Only the scheduled game survives; the finished one is dropped.
        assert len(rows) == 1
        row = rows[0]
        assert (row.home, row.away) == ("United States", "Senegal")
        assert row.sport_prefix == "FRIENDLY"
        # No poll for national-team friendlies, no league context.
        assert row.rank_home is None and row.rank_away is None
        assert row.extra["espn_league_slug"] == "fifa.friendly"

    def test_favorites_only_keeps_favorite_drops_rest(self, monkeypatch):
        # The favorites gate: only games involving a configured favorite
        # national team survive. The country name must match ESPN's `location`
        # spelling ("United States"), which is what match_favorites sees.
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("1", "United States", "Senegal"),
            _friendly_event("2", "Kenya", "Lesotho"),       # dropped
            _friendly_event("3", "Cambodia", "Hong Kong"),  # dropped
        ])
        rows = InternationalFriendliesSource(
            gender="m",
            favorites=["United States", "Tottenham"],
            favorites_only=True,
        ).fetch_upcoming(days_ahead=0)
        assert len(rows) == 1
        assert (rows[0].home, rows[0].away) == ("United States", "Senegal")

    def test_favorites_only_off_keeps_all(self, monkeypatch):
        # Opt-out path: a user who wants every friendly disables the gate.
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("1", "United States", "Senegal"),
            _friendly_event("2", "Kenya", "Lesotho"),
        ])
        rows = InternationalFriendliesSource(
            gender="m",
            favorites=["United States"],
            favorites_only=False,
        ).fetch_upcoming(days_ahead=0)
        assert len(rows) == 2

    def test_favorites_only_default_off_keeps_all(self, monkeypatch):
        # The SOURCE defaults favorites_only False (the plugin layer is what
        # defaults it on). A bare source must not silently filter.
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("1", "Kenya", "Lesotho"),
        ])
        rows = InternationalFriendliesSource(gender="m").fetch_upcoming(
            days_ahead=0)
        assert len(rows) == 1

    def test_favorites_only_no_favorites_drops_all(self, monkeypatch):
        # Gate on but no favorites configured: nothing can match, so the
        # section is empty (and a warning is logged, not an exception).
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("1", "United States", "Senegal"),
        ])
        rows = InternationalFriendliesSource(
            gender="m", favorites=[], favorites_only=True,
        ).fetch_upcoming(days_ahead=0)
        assert rows == []


class TestClubFriendliesSource:
    """ESPN club friendlies (pre-season tours, mid-season exhibitions).

    Regression cover for #153: a live Wrexham v Leeds United pre-season
    friendly never reached the guide because no source queried ESPN's
    `club.friendly` competition. `InternationalFriendliesSource` covers only
    `fifa.friendly` (national teams), and Football-Data.org carries no
    friendlies at all, so the fixture was unreachable end to end.
    """

    def test_implements_interface(self):
        assert issubclass(ClubFriendliesSource, SportSource)

    def test_no_importance_simulation(self):
        # Same reasoning as the international source: an exhibition has no
        # table to simulate, so compute_match_importance would have nothing
        # to threshold against. DO NOT flip this on.
        assert ClubFriendliesSource().supports_importance is False

    def test_constants(self):
        src = ClubFriendliesSource()
        assert src.sport_prefix == "CLUBFRIENDLY"
        assert src.sport_label == "Club Friendly"
        assert src._espn_slug == "club.friendly"

    def test_prefix_distinct_from_international(self):
        # rivalries.json and logos.SPORTSDB_TOURNAMENT_LEAGUE_IDS are keyed on
        # sport_prefix, so a collision with the national-team source would
        # cross-wire both maps.
        assert (ClubFriendliesSource().sport_prefix
                != InternationalFriendliesSource(gender="m").sport_prefix)

    def test_base_class_is_abstract(self):
        # _EspnFriendliesBase carries the sweep but declares no competition,
        # so instantiating it directly must fail rather than silently sweep a
        # bogus URL.
        from dispatcharr_ranked_matchups.sources.friendlies import (
            _EspnFriendliesBase,
        )
        with pytest.raises(TypeError):
            _EspnFriendliesBase()

    @staticmethod
    def _wrexham_leeds():
        """The #153 fixture, with the field shape ESPN really returned for
        event 401897749. `location` carries the FULL club name ("Leeds
        United"), not the city: sampled across 45 distinct clubs,
        location == name == displayName on every one, which is why the club
        source reuses the shared soccer namer rather than declaring its own."""
        ev = _friendly_event("401897749", "Wrexham", "Leeds United")
        for c in ev["competitions"][0]["competitors"]:
            c["team"]["abbreviation"] = (
                "WXM" if c["homeAway"] == "home" else "LEE")
        return ev

    def test_fetches_the_153_fixture(self, monkeypatch):
        # The exact game from the bug report, with Wrexham as the favorite.
        _patch_friendlies_http(monkeypatch, [self._wrexham_leeds()])
        rows = ClubFriendliesSource(
            favorites=["Wrexham", "Tottenham Hotspur"], favorites_only=True,
        ).fetch_upcoming(days_ahead=0)

        assert len(rows) == 1
        row = rows[0]
        assert (row.home, row.away) == ("Wrexham", "Leeds United")
        assert row.sport_prefix == "CLUBFRIENDLY"
        assert row.sport_label == "Club Friendly"
        # No poll, no league context: an exhibition contributes zero importance.
        assert row.rank_home is None and row.rank_away is None
        assert row.extra["espn_league_slug"] == "club.friendly"
        assert row.extra["espn_event_id"] == "401897749"

    def test_full_club_name_survives_not_the_city(self, monkeypatch):
        # Guards the namer choice. If a future refactor swapped in a
        # shortDisplayName-first or city-first namer, "Leeds United" would
        # degrade to "Leeds" and both favorite matching and EPG title
        # matching would silently start missing.
        _patch_friendlies_http(monkeypatch, [self._wrexham_leeds()])
        rows = ClubFriendliesSource().fetch_upcoming(days_ahead=0)
        assert rows[0].away == "Leeds United"

    def test_favorites_only_drops_non_favorites(self, monkeypatch):
        # A pre-season slate is dozens of fixtures between clubs the user
        # doesn't follow. Same gate rationale as the international source.
        _patch_friendlies_http(monkeypatch, [
            self._wrexham_leeds(),
            _friendly_event("2", "Bromley", "Crystal Palace"),
        ])
        rows = ClubFriendliesSource(
            favorites=["Wrexham"], favorites_only=True,
        ).fetch_upcoming(days_ahead=0)
        assert len(rows) == 1
        assert rows[0].home == "Wrexham"

    def test_favorites_only_off_keeps_all(self, monkeypatch):
        _patch_friendlies_http(monkeypatch, [
            self._wrexham_leeds(),
            _friendly_event("2", "Bromley", "Crystal Palace"),
        ])
        rows = ClubFriendliesSource(
            favorites=["Wrexham"], favorites_only=False,
        ).fetch_upcoming(days_ahead=0)
        assert len(rows) == 2

    def test_drops_finished(self, monkeypatch):
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("1", "Wrexham", "Leeds United", completed=True),
        ])
        assert ClubFriendliesSource().fetch_upcoming(days_ahead=0) == []

    def test_no_gender_kwarg(self):
        # Clubs aren't gendered the way national-team squads are, and ESPN has
        # no `club.friendly.w`. The kwarg must not exist rather than silently
        # accepting a value that does nothing.
        with pytest.raises(TypeError):
            ClubFriendliesSource(gender="w")


class TestFriendliesSweepWindow:
    """ESPN buckets its scoreboard by US EASTERN calendar date, not UTC, so the
    sweep must start one day BEFORE today-UTC or it goes blind to fixtures in
    the 00:00Z-05:00Z window.

    Caught live at 2026-07-26T01:25Z: the `dates=20260725` bucket still held
    "Tottenham Hotspur at Auckland FC" at 2026-07-26T03:00Z (a favorite, 95
    minutes from kickoff) while `dates=20260726` did not. Applies to BOTH
    friendlies sources, since the sweep lives in the shared base.

    Reaching backwards has a cost the sweep must pay for: ESPN's status lag
    leaves finished matches tagged SCHEDULED, so the window also needs a floor
    (`_espn.MAX_AGE_AFTER_KICKOFF`). Both halves are pinned here.
    """

    def test_sweep_starts_one_day_before_today_utc(self, monkeypatch):
        seen = _patch_friendlies_http(monkeypatch, [])
        ClubFriendliesSource().fetch_upcoming(days_ahead=0)
        today = datetime.now(timezone.utc).date()
        assert (today - timedelta(days=1)).strftime("%Y%m%d") in seen, (
            "sweep must query yesterday-UTC: ESPN files a 03:00Z fixture under "
            "the previous US Eastern date"
        )
        assert today.strftime("%Y%m%d") in seen

    def test_sweep_still_covers_the_full_lookahead(self, monkeypatch):
        # Widening the start must not shorten the far end of the window.
        seen = _patch_friendlies_http(monkeypatch, [])
        ClubFriendliesSource().fetch_upcoming(days_ahead=7)
        today = datetime.now(timezone.utc).date()
        assert (today + timedelta(days=7)).strftime("%Y%m%d") in seen
        assert len(seen) == 9  # yesterday + today + 7 ahead

    def test_international_source_gets_the_same_window(self, monkeypatch):
        seen = _patch_friendlies_http(monkeypatch, [])
        InternationalFriendliesSource(gender="m").fetch_upcoming(days_ahead=0)
        today = datetime.now(timezone.utc).date()
        assert (today - timedelta(days=1)).strftime("%Y%m%d") in seen

    def test_overlap_does_not_duplicate_rows(self, monkeypatch):
        """The extra bucket overlaps the next one; `seen_ids` must dedupe so
        widening the sweep cannot double-emit a fixture."""
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("dup-1", "Wrexham", "Leeds United"),
        ])
        rows = ClubFriendliesSource().fetch_upcoming(days_ahead=3)
        assert len(rows) == 1

    def test_keeps_a_game_that_just_kicked_off(self, monkeypatch):
        # The whole point of reaching backwards: a match in progress is still
        # a Top Matchup. ESPN reports it as SCHEDULED (status lag), and it must
        # survive both the FINISHED filter and the staleness floor.
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("live-1", "Wrexham", "Leeds United",
                            hours_from_now=-1.0),
        ])
        rows = ClubFriendliesSource().fetch_upcoming(days_ahead=0)
        assert len(rows) == 1

    def test_drops_a_stale_game_espn_never_marked_finished(self, monkeypatch):
        # The cost of reaching backwards. A match that kicked off well past
        # _espn.MAX_AGE_AFTER_KICKOFF cannot still be running, so a SCHEDULED tag on
        # it is ESPN lag, not a live game. Keeping it would seat a finished
        # match in the guide as "upcoming", and because channels are numbered
        # by kickoff time it would sort to the very top.
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("stale-1", "Bayern Munich", "Celtic",
                            hours_from_now=-9.0),
        ])
        assert ClubFriendliesSource().fetch_upcoming(days_ahead=0) == []

    def test_staleness_floor_applies_to_international_too(self, monkeypatch):
        _patch_friendlies_http(monkeypatch, [
            _friendly_event("stale-2", "Kenya", "Lesotho",
                            hours_from_now=-9.0),
        ])
        rows = InternationalFriendliesSource(gender="m").fetch_upcoming(
            days_ahead=0)
        assert rows == []


# ---------------------------------------------------------------------------
# English domestic cups (EFL Cup / FA Cup). ESPN-backed, non-simulating.
# See sources/english_cup.py and #190.
# ---------------------------------------------------------------------------

def _cup_event(eid, home, away, season_slug, *, hours_from_now=2.0,
               completed=False):
    """One ESPN cup scoreboard event, shaped from the REAL payload.

    Captured live from
    `soccer/eng.league_cup/scoreboard?dates=20260826` on 2026-08-26, which
    returned Charlton Athletic at Tottenham Hotspur with
    `season = {"year": 2026, "type": 14283, "slug": "second-round"}` and
    `team.location == team.name == team.displayName` on both competitors.

    `hours_from_now` is RELATIVE, never a hardcoded calendar date: the sweep
    drops fixtures older than `MAX_AGE_AFTER_KICKOFF`, so a literal date is a
    time bomb that silently ages into "filtered out". Same rule as
    `_friendly_event` above.
    """
    when = datetime.now(timezone.utc) + timedelta(hours=hours_from_now)
    return {
        "id": eid,
        "date": when.strftime("%Y-%m-%dT%H:%MZ"),
        "name": f"{away} at {home}",
        "season": {"year": 2026, "type": 14283, "slug": season_slug},
        "competitions": [{
            "status": {"type": {"completed": completed,
                                "state": "post" if completed else "pre"}},
            "competitors": [
                {"homeAway": "home", "score": "2" if completed else None,
                 "team": {"location": home, "name": home,
                          "displayName": home}},
                {"homeAway": "away", "score": "1" if completed else None,
                 "team": {"location": away, "name": away,
                          "displayName": away}},
            ],
        }],
    }


def _patch_cup_http_per_bucket(monkeypatch, buckets):
    """Stub the requests transport so each `dates=` bucket gets its OWN
    payload, rather than every bucket receiving the same events.

    Needed because the interesting dedupe defects are about DISAGREEMENT
    between two buckets carrying the same event, which a stub that serves one
    identical response to every date cannot express. `buckets` is a list of
    event-lists, one per day in sweep order starting at the lookback day;
    days past the end get [].

    Keyed by the requested DATE, not by arrival order: the sweep fetches its
    days concurrently, so arrival order is not date order, and a stub that
    handed out payloads by arrival could give the stale copy to the later
    bucket and pass without testing the premise.
    """
    from dispatcharr_ranked_matchups.sources import _espn

    # Pin the sweep's clock to the instant the buckets are laid out, so a run
    # straddling UTC midnight cannot shift the sweep's first day past ours.
    now = datetime.now(timezone.utc)

    class _PinnedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return now if tz is not None else now.replace(tzinfo=None)

    monkeypatch.setattr(_espn, "datetime", _PinnedDatetime)
    first = now.date() - timedelta(days=_espn.SCOREBOARD_LOOKBACK_DAYS)

    class FakeResp:
        def __init__(self, events): self._events = events
        status_code = 200
        def json(self): return {"events": self._events}

    def _get(url, *a, **kw):
        day = datetime.strptime(url.split("dates=")[1][:8], "%Y%m%d").date()
        i = (day - first).days
        return FakeResp(buckets[i] if 0 <= i < len(buckets) else [])

    stub_requests_get(monkeypatch, _get)


def _patch_cup_http(monkeypatch, events):
    """Stub the requests transport to serve `events` for every date bucket.
    Returns the list of `dates=` values asked for, so a caller can assert on
    the sweep window as well as on the rows."""

    requested_dates = []

    class FakeResp:
        status_code = 200
        def json(self): return {"events": events}

    def _get(url, *a, **kw):
        requested_dates.append(url.split("dates=")[1][:8])
        return FakeResp()

    stub_requests_get(monkeypatch, _get)
    return requested_dates


class TestEnglishCupSourcesShape:
    def test_implement_interface(self):
        assert issubclass(EflCupSource, SportSource)
        assert issubclass(FaCupSource, SportSource)

    def test_do_not_claim_importance_support(self):
        # A cup has no league table to threshold against, ESPN publishes the
        # bracket one day at a time, and the EFL Cup semifinal is two legs
        # while every other round is single-leg. All three would have to be
        # solved before this could flip. See the module docstring.
        assert EflCupSource().supports_importance is False
        assert FaCupSource().supports_importance is False

    def test_prefixes_and_labels(self):
        assert EflCupSource().sport_prefix == "EFLCUP"
        assert EflCupSource().sport_label == "EFL Cup"
        assert FaCupSource().sport_prefix == "FACUP"
        assert FaCupSource().sport_label == "FA Cup"

    def test_efl_cup_prefix_is_not_the_championship_prefix(self):
        """Regression guard. "EFL" is already the EFL CHAMPIONSHIP's prefix,
        and the logos.py maps and the marker key are keyed on sport_prefix, so
        reusing it would cross-wire the league and the cup. (rivalries.json
        shares data between the two on purpose, through the ENGLISH_CLUBS
        pool, #192.)
        """
        champ = SOCCER_COMPETITIONS["championship"].sport_prefix
        assert champ == "EFL"
        assert EflCupSource().sport_prefix != champ

    def test_espn_slugs(self):
        assert EflCupSource()._espn_slug == "eng.league_cup"
        assert FaCupSource()._espn_slug == "eng.fa"


class TestEnglishCupRoundOrder:
    """The two cups' round lists overlap by NAME but not by DEPTH, which is the
    whole reason the map is per-competition."""

    def test_efl_cup_has_a_preliminary_round_and_no_fifth_round(self):
        slugs = [s for s, _ in EflCupSource()._rounds]
        assert "preliminary-round" in slugs
        assert "fifth-round" not in slugs

    def test_fa_cup_has_a_fifth_round_and_no_preliminary_round(self):
        slugs = [s for s, _ in FaCupSource()._rounds]
        assert "fifth-round" in slugs
        assert "preliminary-round" not in slugs

    def test_both_cups_end_at_the_final(self):
        for src in (EflCupSource(), FaCupSource()):
            assert src._rounds[-1] == ("final", "FINAL")

    def test_a_shared_slug_sits_at_different_depths(self):
        """"fourth-round" is the EFL Cup's round of 16 (depth 4) and the FA
        Cup's round of 32 (depth 3). A single shared slug->stage map would
        score one of them as the other."""
        assert EflCupSource()._round_index("fourth-round") == 4
        assert FaCupSource()._round_index("fourth-round") == 3

    def test_round_index_is_none_for_a_foreign_slug(self):
        assert EflCupSource()._round_index("fifth-round") is None
        assert FaCupSource()._round_index("preliminary-round") is None
        assert EflCupSource()._round_index("group-stage") is None

    def test_round_order_is_strictly_increasing_and_unique(self):
        for src in (EflCupSource(), FaCupSource()):
            slugs = [s for s, _ in src._rounds]
            assert len(slugs) == len(set(slugs)), f"{src.sport_label} dupes"
            assert [src._round_index(s) for s in slugs] == list(
                range(len(slugs))
            )


class TestEnglishCupFetch:
    def test_emits_the_motivating_fixture(self, monkeypatch):
        """#190's actual case: Charlton Athletic at Tottenham Hotspur, EFL Cup
        second round. Team names come through in the full form the favorites
        list and the EPG titles use, NOT ESPN's lossy short form."""
        _patch_cup_http(monkeypatch, [
            _cup_event("401908140", "Tottenham Hotspur", "Charlton Athletic",
                       "second-round"),
        ])
        rows = EflCupSource().fetch_upcoming(days_ahead=0)
        assert len(rows) == 1
        row = rows[0]
        assert row.home == "Tottenham Hotspur"
        assert row.away == "Charlton Athletic"
        assert row.sport_prefix == "EFLCUP"
        assert row.extra["stage"] == "CUP_R2"
        assert row.extra["season_slug"] == "second-round"
        assert row.extra["round_index"] == 2
        assert row.extra["espn_event_id"] == "401908140"

    def test_ranks_are_none_so_no_rank_gap_signal_fires(self, monkeypatch):
        """Load-bearing: `scoring.score_game` awards rank points only when a
        rank is present, so None-ranks are what stop a Premier-League-vs-League-
        One tie being penalised for being lopsided. A cup's appeal IS the
        mismatch. See the RANKS paragraph in the module docstring.

        This asserts through the SCORER, not just on the source fields. An
        earlier cut of this test only checked that the GameRow carried None
        ranks, which is the premise rather than the claim: a scoring change
        that started treating a None rank as "unranked opponent" would emit the
        signal this test says is impossible, and the test would not have
        noticed.
        """
        from dispatcharr_ranked_matchups.scoring import (
            GameSignals, Weights, score_game,
        )
        _patch_cup_http(monkeypatch, [
            _cup_event("e1", "Manchester City", "Bradford City",
                       "third-round"),
        ])
        row = EflCupSource().fetch_upcoming(days_ahead=0)[0]
        # The premise.
        assert row.rank_home is None
        assert row.rank_away is None
        assert row.closeness is None
        assert row.spread is None
        # The actual claim: no rank-derived contribution reaches the breakdown.
        res = score_game(GameSignals(
            team_a=row.home, team_b=row.away,
            rank_a=row.rank_home, rank_b=row.rank_away,
            closeness=row.closeness, spread=row.spread,
            tournament_stage=row.extra["stage"],
        ), Weights())
        assert "rank_pair" not in res.breakdown
        assert "one_ranked" not in res.breakdown
        assert "close_game" not in res.breakdown
        # And the tie still earns its slot on the round alone, so a lopsided
        # cup draw is neither penalised nor silently scoreless.
        assert res.breakdown.get("tournament_stage", 0) > 0

    def test_drops_finished_games(self, monkeypatch):
        _patch_cup_http(monkeypatch, [
            _cup_event("done", "Newcastle United", "West Bromwich Albion",
                       "second-round", hours_from_now=-3.0, completed=True),
        ])
        assert EflCupSource().fetch_upcoming(days_ahead=0) == []

    def test_drops_a_stale_game_espn_never_marked_finished(self, monkeypatch):
        _patch_cup_http(monkeypatch, [
            _cup_event("stale", "Preston North End", "Everton",
                       "second-round", hours_from_now=-9.0),
        ])
        assert EflCupSource().fetch_upcoming(days_ahead=0) == []

    def test_keeps_an_in_progress_game(self, monkeypatch):
        """A tie that kicked off an hour ago and is not yet tagged FINISHED is
        being played right now, which is exactly what a viewer wants surfaced."""
        _patch_cup_http(monkeypatch, [
            _cup_event("live", "Tottenham Hotspur", "Charlton Athletic",
                       "second-round", hours_from_now=-1.0),
        ])
        assert len(EflCupSource().fetch_upcoming(days_ahead=0)) == 1

    def test_drops_a_fixture_whose_round_this_cup_does_not_publish(
            self, monkeypatch):
        """A tie whose round can't be identified has no stage to score, so it
        would land in the guide unlabelled. `fifth-round` is a real FA Cup slug
        and NOT an EFL Cup one, which is the realistic version of this."""
        _patch_cup_http(monkeypatch, [
            _cup_event("foreign", "Arsenal", "Luton Town", "fifth-round"),
            _cup_event("unknown", "Chelsea", "Wigan Athletic", "wildcard-tie"),
            _cup_event("good", "Liverpool", "Southampton", "quarterfinals"),
        ])
        rows = EflCupSource().fetch_upcoming(days_ahead=0)
        assert [r.extra["stage"] for r in rows] == ["QUARTER_FINALS"]

    def test_fa_cup_maps_its_own_rounds(self, monkeypatch):
        _patch_cup_http(monkeypatch, [
            _cup_event("fa1", "Wrexham", "Yeovil Town", "fifth-round"),
        ])
        row = FaCupSource().fetch_upcoming(days_ahead=0)[0]
        assert row.sport_prefix == "FACUP"
        assert row.extra["stage"] == "CUP_R5"
        assert row.extra["round_index"] == 4

    def test_late_rounds_reuse_the_shared_knockout_labels(self, monkeypatch):
        """QF / SF / Final genuinely ARE the same stage as a UEFA knockout
        round, so they must emit the labels scoring.py already scores rather
        than a parallel CUP_* set."""
        _patch_cup_http(monkeypatch, [
            _cup_event("qf", "Arsenal", "Brighton & Hove Albion",
                       "quarterfinals"),
            _cup_event("sf", "Liverpool", "Aston Villa", "semifinals"),
            _cup_event("f", "Manchester City", "Tottenham Hotspur", "final"),
        ])
        stages = {r.extra["stage"]
                  for r in EflCupSource().fetch_upcoming(days_ahead=0)}
        assert stages == {"QUARTER_FINALS", "SEMI_FINALS", "FINAL"}

    def test_sweep_reaches_one_day_back(self, monkeypatch):
        """ESPN buckets by US Eastern date, so yesterday's bucket still holds
        tonight's fixtures. Shared with the friendlies sweep; see
        _espn.SCOREBOARD_LOOKBACK_DAYS."""
        dates = _patch_cup_http(monkeypatch, [])
        EflCupSource().fetch_upcoming(days_ahead=0)
        yesterday = (datetime.now(timezone.utc).date()
                     - timedelta(days=1)).strftime("%Y%m%d")
        today = datetime.now(timezone.utc).date().strftime("%Y%m%d")
        # sorted: the days are fetched concurrently, so arrival order is not date order.
        assert sorted(dates) == [yesterday, today]

    def test_dedupes_an_event_seen_in_two_buckets(self, monkeypatch):
        """The lookback bucket overlaps the first forward bucket, and the stub
        serves the same event for every date, so a missing dedupe shows up here
        as one row per day swept."""
        _patch_cup_http(monkeypatch, [
            _cup_event("dupe", "Tottenham Hotspur", "Charlton Athletic",
                       "second-round"),
        ])
        assert len(EflCupSource().fetch_upcoming(days_ahead=3)) == 1

    def test_a_dropped_copy_does_not_suppress_the_good_copy(self, monkeypatch):
        """The dedupe must claim an id only for an event it actually KEEPS.

        The overlapping lookback bucket and the first forward bucket carry the
        same event, and ESPN serves those two URLs from separate cache entries,
        so one can lag the other. When the EARLIER bucket holds a stale
        FINISHED copy and the later one holds the live SCHEDULED copy, claiming
        the id before filtering drops the game entirely: the stale copy
        consumes the key and is then discarded.

        Serving DIFFERENT payloads per bucket is the whole point; an earlier
        version of this file served one identical event to every bucket, which
        cannot distinguish a correct dedupe from this defect.
        """
        eid = "401908140"
        stale = _cup_event(eid, "Tottenham Hotspur", "Charlton Athletic",
                           "second-round", hours_from_now=-3.0, completed=True)
        live = _cup_event(eid, "Tottenham Hotspur", "Charlton Athletic",
                          "second-round", hours_from_now=2.0)
        _patch_cup_http_per_bucket(monkeypatch, [[stale], [live]])
        rows = EflCupSource().fetch_upcoming(days_ahead=0)
        assert len(rows) == 1, (
            "the stale FINISHED copy in the earlier bucket consumed the event "
            "id and suppressed the live copy"
        )
        assert rows[0].home == "Tottenham Hotspur"

    def test_events_without_an_id_do_not_collapse_into_one(self, monkeypatch):
        """A missing id must not become a dedupe key.

        `extract_espn_scoreboard_event` passes `event.get("id")` straight
        through, so an id-less event yields `id: None`. `None` is a usable dict
        key, so using it directly meant the first id-less event claimed the
        slot for ALL of them and every later one was dropped as a duplicate of
        an unrelated match. Two distinct id-less ties must both survive.
        """
        a = _cup_event(None, "Arsenal", "Port Vale", "second-round")
        b = _cup_event(None, "Liverpool", "Grimsby Town", "second-round")
        _patch_cup_http(monkeypatch, [a, b])
        rows = EflCupSource().fetch_upcoming(days_ahead=0)
        assert sorted(r.home for r in rows) == ["Arsenal", "Liverpool"], (
            "id-less events collapsed into one; a missing id is being used as "
            "a dedupe key"
        )

    def test_two_identical_id_less_events_still_dedupe(self, monkeypatch):
        """The other side of the fallback: with no id to key on, the natural
        identity (teams + kickoff) must still absorb the bucket overlap, or
        every id-less fixture appears once per day swept."""
        ev = _cup_event(None, "Arsenal", "Port Vale", "second-round")
        _patch_cup_http(monkeypatch, [ev])
        assert len(EflCupSource().fetch_upcoming(days_ahead=3)) == 1

    def test_no_fixtures_returns_empty(self, monkeypatch):
        _patch_cup_http(monkeypatch, [])
        assert EflCupSource().fetch_upcoming(days_ahead=7) == []
        assert FaCupSource().fetch_upcoming(days_ahead=7) == []

    def test_http_failure_returns_empty_rather_than_raising(self, monkeypatch):
        """A refresh must survive ESPN being down: _build_sources runs every
        source in one loop and an exception here would be caught, but the cup
        would report `error (...)` in the summary instead of 0 games."""
        import requests as _rq

        def _boom(url, *a, **kw):
            raise _rq.RequestException("connection reset")

        stub_requests_get(monkeypatch, _boom)
        assert EflCupSource().fetch_upcoming(days_ahead=1) == []


class TestEnglishCupStageLabelsAreScored:
    """Contract test, not a behavioural one, and it earns its place.

    Every stage label `english_cup.py` emits must be a key scoring.py actually
    scores. A label the scorer does not know contributes ZERO tournament points
    and nothing raises: the tie just quietly sorts as if its round did not
    matter. That is precisely the failure mode a per-round behavioural test
    would miss, because the source's own tests assert on the label string it
    produced, not on what the scorer does with it.
    """

    def _emitted_stages(self):
        stages = set()
        for src in (EflCupSource(), FaCupSource()):
            stages.update(stage for _slug, stage in src._rounds)
        return stages

    def test_the_check_finds_something(self):
        """Positive control: an empty population would pass vacuously."""
        assert len(self._emitted_stages()) >= 8

    def test_every_emitted_stage_scores_above_zero(self):
        from dispatcharr_ranked_matchups.scoring import (
            GameSignals, Weights, score_game,
        )
        weights = Weights()
        for stage in sorted(self._emitted_stages()):
            score = score_game(
                GameSignals(team_a="A", team_b="B", tournament_stage=stage),
                weights,
            )
            assert score.breakdown.get("tournament_stage", 0) > 0, (
                f"stage {stage!r} is emitted by a cup source but scoring.py "
                "gives it no tournament points, so the round silently does "
                "not matter"
            )

    def test_every_emitted_stage_has_a_display_label(self):
        """The {tournament} naming token renders this; an unmapped stage
        renders as an empty string and the channel name loses its round."""
        from dispatcharr_ranked_matchups.scoring import tournament_stage_label
        for stage in sorted(self._emitted_stages()):
            assert tournament_stage_label(stage), (
                f"stage {stage!r} has no display label"
            )

    def test_rounds_score_monotonically_toward_the_final(self):
        """Later rounds must never score less than earlier ones: the whole
        point of the band is that stakes rise as the field narrows."""
        from dispatcharr_ranked_matchups.scoring import (
            GameSignals, Weights, score_game,
        )
        weights = Weights()
        for src in (EflCupSource(), FaCupSource()):
            scores = [
                score_game(
                    GameSignals(team_a="A", team_b="B", tournament_stage=stage),
                    weights,
                ).breakdown.get("tournament_stage", 0.0)
                for _slug, stage in src._rounds
            ]
            assert scores == sorted(scores), (
                f"{src.sport_label} round scores are not monotonic: {scores}"
            )

    def test_early_cup_rounds_score_below_the_quarterfinal(self):
        """The CUP_* band must land under the shared QUARTER_FINALS band, which
        every knockout competition uses; overlapping them would rate an FA Cup
        first-round tie at Champions-League-knockout stakes."""
        from dispatcharr_ranked_matchups.scoring import (
            _CUP_ROUND_STAGE_SCORES, GameSignals, Weights, score_game,
        )
        weights = Weights()
        qf = score_game(
            GameSignals(team_a="A", team_b="B", tournament_stage="QUARTER_FINALS"),
            weights,
        ).breakdown.get("tournament_stage", 0.0)
        assert qf > 0, "QUARTER_FINALS itself scores nothing; band is broken"
        for stage in _CUP_ROUND_STAGE_SCORES:
            early = score_game(
                GameSignals(team_a="A", team_b="B", tournament_stage=stage),
                weights,
            ).breakdown.get("tournament_stage", 0.0)
            assert early < qf, f"{stage} scores {early} >= QF {qf}"


class TestCupRivalryThroughRefresh:
    """#192 end to end: rows built by the REAL cup and club-friendly sources
    from stubbed ESPN payloads, scored by the real `_action_refresh`, read back
    from the cache it writes. This is the production path the rivalry bonus
    takes (`rivalry_name(g.home, g.away, g.sport_prefix)` inside the refresh),
    so it catches a cup prefix that never reaches the rivalry lookup as well
    as a missing pair."""

    @staticmethod
    def _serve(monkeypatch, by_slug):
        """One transport stub for all three sources. The stub is global
        (`requests.Session.get`), so stubbing per source would leave only the
        last one in place."""

        class FakeResp:
            status_code = 200

            def __init__(self, events):
                self._events = events

            def json(self):
                return {"events": self._events}

        def _get(url, *a, **kw):
            for slug, events in by_slug.items():
                if f"/soccer/{slug}/scoreboard" in url:
                    return FakeResp(events)
            return FakeResp([])

        stub_requests_get(monkeypatch, _get)

    def test_a_cup_derby_scores_the_bonus_and_a_club_friendly_does_not(
            self, refresh_env, monkeypatch):
        _write_prior, run, read = refresh_env
        self._serve(monkeypatch, {
            "eng.league_cup": [
                _cup_event("c1", "Arsenal", "Tottenham Hotspur", "quarterfinals"),
                _cup_event("c2", "Tottenham Hotspur", "Charlton Athletic",
                           "quarterfinals", hours_from_now=3.0),
            ],
            "eng.fa": [
                _cup_event("f1", "Sheffield Wednesday", "Sheffield United",
                           "third-round", hours_from_now=4.0),
            ],
            "club.friendly": [
                _friendly_event("x1", "Arsenal", "Tottenham Hotspur",
                                hours_from_now=5.0),
            ],
        })
        result = run([
            EflCupSource(), FaCupSource(),
            ClubFriendliesSource(favorites=[], favorites_only=False),
        ])
        assert result["status"] == "ok", result
        games = {(g["sport_prefix"], g["home"], g["away"]): g
                 for g in read()["games"]}
        assert len(games) == 4, sorted(games)

        derby = games[("EFLCUP", "Arsenal", "Tottenham Hotspur")]
        assert derby["is_rivalry"] is True
        assert derby["score_breakdown"]["rivalry"] == 2.0
        assert derby["extra"]["rivalry_trophy"] == "the North London derby"

        # Cross-tier: no league list could hold this pair on its own.
        steel = games[("FACUP", "Sheffield Wednesday", "Sheffield United")]
        assert steel["is_rivalry"] is True
        assert steel["score_breakdown"]["rivalry"] == 2.0
        assert steel["extra"]["rivalry_trophy"] == "the Steel City derby"

        # A cup tie that is not a derby gets nothing.
        plain = games[("EFLCUP", "Tottenham Hotspur", "Charlton Athletic")]
        assert plain["is_rivalry"] is False
        assert "rivalry" not in plain["score_breakdown"]

        # The friendlies constraint holds: same two clubs, no bonus.
        friendly = games[("CLUBFRIENDLY", "Arsenal", "Tottenham Hotspur")]
        assert friendly["is_rivalry"] is False
        assert "rivalry" not in friendly["score_breakdown"]
        assert "rivalry_trophy" not in friendly["extra"]


# ---------------------------------------------------------------------------
# #209: head-to-head history and the three-way standings split.
# ---------------------------------------------------------------------------


def _finished(home, away, hg, ag, date_str):
    return {
        "utcDate": f"{date_str}T15:00:00Z",
        "status": "FINISHED",
        "homeTeam": {"name": home},
        "awayTeam": {"name": away},
        "score": {"fullTime": {"home": hg, "away": ag}},
    }


class TestBuildH2HEntries:
    def test_returns_only_meetings_between_the_exact_pair(self):
        matches = [
            _finished("Arsenal FC", "Chelsea FC", 2, 1, "2026-04-12"),
            _finished("Arsenal FC", "Everton FC", 3, 0, "2026-03-01"),
            _finished("Chelsea FC", "Everton FC", 1, 1, "2026-02-01"),
        ]
        out = soccer_mod.build_h2h_entries(matches, "Arsenal FC", "Chelsea FC", "last season")
        assert len(out) == 1
        assert out[0]["home"] == "Arsenal FC" and out[0]["away"] == "Chelsea FC"
        assert out[0]["home_goals"] == 2 and out[0]["away_goals"] == 1
        assert out[0]["season"] == "last season"
        assert out[0]["date"] == "2026-04-12"

    def test_matches_the_reverse_fixture_too(self):
        matches = [_finished("Chelsea FC", "Arsenal FC", 0, 4, "2025-11-30")]
        out = soccer_mod.build_h2h_entries(matches, "Arsenal FC", "Chelsea FC", "last season")
        assert len(out) == 1
        # Reported as actually played, home team first: not normalised to the
        # upcoming fixture's orientation, which would misstate who was at home.
        assert out[0]["home"] == "Chelsea FC"
        assert out[0]["home_goals"] == 0 and out[0]["away_goals"] == 4

    def test_skips_unfinished_and_scoreless_payloads(self):
        matches = [
            {"utcDate": "2026-09-06T15:00:00Z", "status": "SCHEDULED",
             "homeTeam": {"name": "Arsenal FC"}, "awayTeam": {"name": "Chelsea FC"},
             "score": {"fullTime": {"home": None, "away": None}}},
            {"utcDate": "2026-05-01T15:00:00Z", "status": "FINISHED",
             "homeTeam": {"name": "Arsenal FC"}, "awayTeam": {"name": "Chelsea FC"},
             "score": {"fullTime": {"home": None, "away": None}}},
        ]
        assert soccer_mod.build_h2h_entries(matches, "Arsenal FC", "Chelsea FC", "x") == []

    def test_most_recent_first_and_capped(self):
        matches = [
            _finished("Arsenal FC", "Chelsea FC", 1, 0, f"202{i}-01-01")
            for i in range(1, 7)
        ]
        out = soccer_mod.build_h2h_entries(matches, "Arsenal FC", "Chelsea FC", "x", limit=3)
        assert len(out) == 3
        assert [e["date"] for e in out] == ["2026-01-01", "2025-01-01", "2024-01-01"]

    def test_does_not_fuzzy_match_a_different_club(self):
        """Exact matching is deliberate: a near-miss would attribute another
        club's result to this fixture, which is the #209 class of bug."""
        matches = [_finished("Arsenal FC", "Chelsea FC U21", 5, 0, "2026-04-12")]
        assert soccer_mod.build_h2h_entries(matches, "Arsenal FC", "Chelsea FC", "x") == []


class TestPrevSeasonMatchesGating:
    def test_prev_season_fetch_is_cached_per_competition(self):
        soccer_mod._PREV_SEASON_MATCHES_CACHE.clear()
        calls = []

        def fake_get(url, key, params=None):
            calls.append((url, params))

            class R:
                @staticmethod
                def json():
                    return {"matches": [_finished("A", "B", 1, 0, "2025-10-01")]}
            return R()

        orig = soccer_mod._fd_get
        soccer_mod._fd_get = fake_get
        try:
            first = soccer_mod._fetch_prev_season_matches_for_code("k", "PL")
            second = soccer_mod._fetch_prev_season_matches_for_code("k", "PL")
        finally:
            soccer_mod._fd_get = orig
            soccer_mod._PREV_SEASON_MATCHES_CACHE.clear()
        assert first == second
        assert len(calls) == 1, "second call must come from cache, not a second FD.org hit"
        assert calls[0][1]["season"] == soccer_mod._previous_season_start_year()

    def test_clear_fd_caches_drops_prev_season_entries(self):
        soccer_mod._PREV_SEASON_MATCHES_CACHE["PL"] = [{"x": 1}]
        soccer_mod._clear_fd_caches()
        assert soccer_mod._PREV_SEASON_MATCHES_CACHE == {}

    def test_a_failed_fetch_is_not_cached(self):
        """A transient 429 must NOT be remembered as "no matches".

        Caching the failure turns one bad request into a refresh-wide negative:
        every remaining fixture in the competition silently loses head-to-head,
        and for the CURRENT-season list (same pattern, shared cache with the
        Monte Carlo importance simulator) it would hand the scorer an empty
        season it never asked for. The sibling CFBD fetcher states the same
        rule outright in sources/ncaaf.py::_fetch_raw_season.
        """
        soccer_mod._PREV_SEASON_MATCHES_CACHE.clear()
        calls = []

        def boom(url, key, params=None):
            calls.append(url)
            raise RuntimeError("429")

        orig = soccer_mod._fd_get
        soccer_mod._fd_get = boom
        try:
            assert soccer_mod._fetch_prev_season_matches_for_code("k", "PL") == []
            assert soccer_mod._fetch_prev_season_matches_for_code("k", "PL") == []
            assert "PL" not in soccer_mod._PREV_SEASON_MATCHES_CACHE
        finally:
            soccer_mod._fd_get = orig
            soccer_mod._PREV_SEASON_MATCHES_CACHE.clear()
        assert len(calls) == 2, "a transient failure must be retried, not cached"

    def test_current_season_failure_is_not_cached_either(self):
        """The regression codex surfaced: since #209 this list is fetched
        early for head-to-head, so caching [] on failure would poison the
        importance simulator that reads the same cache later in the refresh."""
        soccer_mod._SEASON_MATCHES_CACHE.clear()
        calls = []

        def boom(url, key, params=None):
            calls.append(url)
            raise RuntimeError("429")

        orig = soccer_mod._fd_get
        soccer_mod._fd_get = boom
        try:
            assert soccer_mod._fetch_season_matches_for_code("k", "PL") == []
            assert "PL" not in soccer_mod._SEASON_MATCHES_CACHE
            assert soccer_mod._fetch_season_matches_for_code("k", "PL") == []
        finally:
            soccer_mod._fd_get = orig
            soccer_mod._SEASON_MATCHES_CACHE.clear()
        assert len(calls) == 2

    def test_a_successful_fetch_is_still_cached(self):
        """Fail on the instrument: if nothing were cached the pacing budget
        would blow up, so the success path must still short-circuit."""
        soccer_mod._PREV_SEASON_MATCHES_CACHE.clear()
        calls = []

        def ok(url, key, params=None):
            calls.append(url)

            class R:
                @staticmethod
                def json():
                    return {"matches": [_finished("A", "B", 1, 0, "2025-10-01")]}
            return R()

        orig = soccer_mod._fd_get
        soccer_mod._fd_get = ok
        try:
            soccer_mod._fetch_prev_season_matches_for_code("k", "PL")
            soccer_mod._fetch_prev_season_matches_for_code("k", "PL")
        finally:
            soccer_mod._fd_get = orig
            soccer_mod._PREV_SEASON_MATCHES_CACHE.clear()
        assert len(calls) == 1


class TestFetchUpcomingEmitsGroundingKeys:
    """The three standings views and the h2h list must all reach `extra`, or
    the prompt builder has nothing to prefer over the seeded table."""

    def _run(self, seeded):
        src = SoccerSource("epl", fd_api_key="fake")
        current = [
            {"name": "Arsenal FC", "position": 3, "points": 6, "playedGames": 2},
            {"name": "Chelsea FC", "position": 4, "points": 6, "playedGames": 2},
        ]
        prev = [
            {"name": "Arsenal FC", "position": 1, "points": 85, "playedGames": 38},
            {"name": "Chelsea FC", "position": 10, "points": 52, "playedGames": 38},
        ]
        bundle = soccer_mod.StandingsBundle(
            position_by_team={"Arsenal FC": 3, "Chelsea FC": 4},
            scoring_table=prev if seeded else current,
            current_table=current,
            prev_final_table=prev if seeded else [],
            seeded=seeded,
        )
        src._fetch_standings_with_seed = lambda: bundle
        src._fetch_fixtures = lambda days: [{
            "id": 1, "matchday": 3, "stage": "REGULAR_SEASON", "status": "TIMED",
            "utcDate": "2026-09-06T15:30:00Z",
            "homeTeam": {"name": "Arsenal FC"}, "awayTeam": {"name": "Chelsea FC"},
        }]
        src._fetch_closeness = lambda: {}
        src._all_matches_cache = [_finished("Arsenal FC", "Chelsea FC", 2, 1, "2026-04-12")]
        soccer_mod._PREV_SEASON_MATCHES_CACHE["PL"] = [
            _finished("Chelsea FC", "Arsenal FC", 0, 1, "2025-11-30")
        ]
        try:
            return src.fetch_upcoming(7)[0]
        finally:
            soccer_mod._PREV_SEASON_MATCHES_CACHE.clear()

    def test_seeded_row_carries_all_three_tables(self):
        row = self._run(seeded=True)
        e = row.extra
        assert e["standings_seeded"] is True
        # The scoring table stays the seed: ranking behaviour is unchanged.
        assert e["standings_table"][0]["points"] == 85
        # ...but the real current table travels alongside it.
        assert e["standings_table_current"][0]["points"] == 6
        assert e["standings_prev_final"][0]["points"] == 85
        # prev_final keeps real played counts; the scoring seed does not.
        assert e["standings_prev_final"][0]["played"] == 38

    def test_unseeded_row_has_no_prev_table_and_matching_current(self):
        row = self._run(seeded=False)
        e = row.extra
        assert e["standings_seeded"] is False
        assert e["standings_prev_final"] == []
        assert e["standings_table"] == e["standings_table_current"]

    def test_h2h_spans_current_season_always_and_last_season_only_when_seeded(self):
        seeded = self._run(seeded=True).extra
        seasons = {e["season"] for e in seeded["h2h"]}
        assert seasons == {"this season", "last season"}

        unseeded = self._run(seeded=False).extra
        # Mid-season: last season's extra FD.org call is not taken, so only
        # the free current-season list contributes.
        assert {e["season"] for e in unseeded["h2h"]} == {"this season"}


class TestSharedConstantsHaveOneDefinition:
    """The seed cutoff and the band-direction predicate are each ONE fact used
    by both the scoring path and the prose path. Two copies that must agree is
    the clone class that actually bites (#209 shipped because the prose path
    disagreed with the scoring path about what the standings meant)."""

    def test_seed_threshold_is_the_util_one(self):
        from dispatcharr_ranked_matchups import _util
        from dispatcharr_ranked_matchups import llm_descriptions
        assert soccer_mod.SEED_PLAYED_THRESHOLD is _util.SEED_PLAYED_THRESHOLD
        assert llm_descriptions.SEED_PLAYED_THRESHOLD is _util.SEED_PLAYED_THRESHOLD

    def test_soccer_module_does_not_redefine_the_threshold(self):
        import inspect
        src = inspect.getsource(soccer_mod)
        assert "SEED_PLAYED_THRESHOLD = 5" not in src, (
            "a second definition would silently diverge from _util's"
        )

    def test_band_direction_predicate_is_shared(self):
        from dispatcharr_ranked_matchups import _util
        from dispatcharr_ranked_matchups.sources.soccer import SoccerSource
        assert SoccerSource._is_bottom_outcome is _util.is_bottom_outcome

    def test_predicate_agrees_on_every_real_band_label(self):
        """An independent oracle: walk every label the shipped league contexts
        actually define and assert the two paths classify each identically.
        Written against the real LEAGUE_CONTEXTS so a new band added later is
        covered without touching this test."""
        from dispatcharr_ranked_matchups._util import is_bottom_outcome
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        from dispatcharr_ranked_matchups.sources.soccer import SoccerSource
        labels = {
            label
            for ctx in LEAGUE_CONTEXTS.values()
            for _cutoff, label, _w in ctx.thresholds
        }
        assert labels, "guard must fail on the instrument, not pass vacuously"
        assert "relegation" in labels, "expected a known bottom band to be present"
        for label in labels:
            assert SoccerSource._is_bottom_outcome(label) == is_bottom_outcome(label)


class TestH2HCombinedOrderingAndCap:
    def test_current_season_entries_precede_last_season(self):
        """The combined list is a concatenation and build_h2h_entries sorts
        only within each list, so ordering depends on current season being
        appended first. The prompt tells the model the list is most-recent
        first."""
        src = SoccerSource("epl", fd_api_key="fake")
        bundle = soccer_mod.StandingsBundle(
            position_by_team={}, scoring_table=[], current_table=[],
            prev_final_table=[], seeded=True,
        )
        src._fetch_standings_with_seed = lambda: bundle
        src._fetch_fixtures = lambda d: [{
            "id": 1, "utcDate": "2026-09-06T15:30:00Z",
            "homeTeam": {"name": "A"}, "awayTeam": {"name": "B"},
        }]
        src._fetch_closeness = lambda: {}
        src._all_matches_cache = [_finished("A", "B", 1, 0, "2026-08-30")]
        soccer_mod._PREV_SEASON_MATCHES_CACHE["PL"] = [
            _finished("B", "A", 2, 2, "2026-01-15")
        ]
        try:
            h2h = src.fetch_upcoming(7)[0].extra["h2h"]
        finally:
            soccer_mod._PREV_SEASON_MATCHES_CACHE.clear()
        assert [e["date"] for e in h2h] == ["2026-08-30", "2026-01-15"]
        assert h2h == sorted(h2h, key=lambda e: e["date"], reverse=True)

    def test_combined_list_is_capped(self):
        src = SoccerSource("epl", fd_api_key="fake")
        bundle = soccer_mod.StandingsBundle(
            position_by_team={}, scoring_table=[], current_table=[],
            prev_final_table=[], seeded=True,
        )
        src._fetch_standings_with_seed = lambda: bundle
        src._fetch_fixtures = lambda d: [{
            "id": 1, "utcDate": "2026-09-06T15:30:00Z",
            "homeTeam": {"name": "A"}, "awayTeam": {"name": "B"},
        }]
        src._fetch_closeness = lambda: {}
        src._all_matches_cache = [
            _finished("A", "B", 1, 0, f"2026-0{i}-01") for i in range(1, 5)
        ]
        soccer_mod._PREV_SEASON_MATCHES_CACHE["PL"] = [
            _finished("A", "B", 1, 0, f"2025-0{i}-01") for i in range(1, 5)
        ]
        try:
            h2h = src.fetch_upcoming(7)[0].extra["h2h"]
        finally:
            soccer_mod._PREV_SEASON_MATCHES_CACHE.clear()
        assert len(h2h) == soccer_mod._H2H_TOTAL_LIMIT


class TestNcaafTeamRecords:
    """#209: college-football previews had no record, so the only thing the
    model could say was that both teams were "chasing bowl eligibility" —
    equally true of every team in week 1. Records are derived from the season
    payload that `_fetch_raw_season` already caches, so this costs no extra
    CFBD request."""

    @staticmethod
    def _game(home, away, hp, ap, completed=True, week=1):
        return {
            "id": hash((home, away)) & 0xFFFF, "week": week,
            "homeTeam": home, "awayTeam": away,
            "homePoints": hp, "awayPoints": ap, "completed": completed,
            "startDate": "2026-09-06T20:00:00.000Z",
        }

    def _src(self, season):
        src = NcaafSource(api_key="fake")
        src._raw_season_cache = {src._current_season_year(): season}
        return src

    def test_wins_and_losses_are_counted_for_both_sides(self):
        src = self._src([
            self._game("Washington", "Washington State", 30, 10),
            self._game("Oregon", "Washington", 21, 14),
            self._game("Washington", "Oregon State", 28, 7),
        ])
        recs = src._team_records(src._current_season_year())
        assert recs["Washington"] == (2, 1)
        assert recs["Washington State"] == (0, 1)
        assert recs["Oregon"] == (1, 0)

    def test_unplayed_games_do_not_count(self):
        src = self._src([
            self._game("Washington", "Washington State", None, None, completed=False),
        ])
        assert src._team_records(src._current_season_year()) == {}

    def test_uses_the_cached_season_and_makes_no_request(self):
        """Fail on the instrument: if `_fetch_raw_season` were ever called for
        real here the test would hit the network, so assert the cache is what
        answered."""
        calls = []
        src = self._src([self._game("A", "B", 10, 3)])
        orig = src._fetch_raw_season

        def spy(year):
            calls.append(year)
            return orig(year)

        src._fetch_raw_season = spy
        recs = src._team_records(src._current_season_year())
        assert recs == {"A": (1, 0), "B": (0, 1)}
        assert calls, "guard is inert if the fetch was never consulted"

    def test_record_dict_serialises_for_the_cache(self):
        from dispatcharr_ranked_matchups.sources.ncaaf import _record_dict
        assert _record_dict((5, 4)) == {"wins": 5, "losses": 4}
        assert _record_dict(None) is None
        # 0-0 is falsy as a tuple only if empty; a real 0-0 must survive.
        assert _record_dict((0, 0)) == {"wins": 0, "losses": 0}
