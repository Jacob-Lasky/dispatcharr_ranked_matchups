"""Tests for plugin.py helpers that DON'T touch Django.

We import the helpers individually so we can sidestep the package's
__init__.py (which imports Plugin → starts the scheduler thread → imports
Django models). The conftest registers the package without exec-ing
__init__.py."""

import json
import os
import re
import types
from datetime import timezone

import pytest
from dispatcharr_ranked_matchups._util import current_standings_table

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
PKG_NAME = os.path.basename(REPO_ROOT)


class TestActionRefreshClearsFdCaches:
    """The FD.org batching refactor pins module-level caches into
    `sources/soccer.py` and relies on `_action_refresh` to wipe them at
    the top of every refresh. Without the wipe, a long-running plugin
    instance serves stale fixtures on the second and later refreshes:
    silent staleness, no error.

    This integration test asserts the contract directly: pre-populate
    the caches with sentinel data, invoke `_action_refresh` (with
    `_build_sources` stubbed to return [] so we short-circuit before
    hitting Django / FD.org), then verify both caches were cleared.

    A future refactor that removes the `_clear_fd_caches()` call from
    `_action_refresh` would silently regress to stale-cache behavior
    and pass every unit-level cache test. This test is the safety net.
    """

    def test_action_refresh_clears_tier_fixtures_cache(self, plugin, monkeypatch):
        from dispatcharr_ranked_matchups.sources import soccer

        # Pre-populate both caches with sentinel data.
        sentinel_tier = (("sentinel-key", "2026-01-01", "2026-01-08"), {"PL": [{"id": 999}]})
        soccer._TIER_FIXTURES_CACHE = sentinel_tier
        soccer._SEASON_MATCHES_CACHE["SENTINEL"] = [{"id": 888}]

        # Short-circuit _action_refresh past the cache-clear by stubbing
        # _build_sources to return [] (no sources → early return with
        # status=error).
        monkeypatch.setattr(plugin, "_build_sources", lambda _settings: [])

        result = plugin._action_refresh({"lookahead_days": 7})
        # Confirm we hit the early-return path so the only thing
        # _action_refresh did was clear caches + build empty sources.
        assert result.get("status") == "error"

        # Both caches must be wiped.
        assert soccer._TIER_FIXTURES_CACHE is None, (
            "_action_refresh did not call _clear_fd_caches(): tier "
            "fixtures cache survived the refresh boundary, which would "
            "cause stale FD.org data on every refresh after the first."
        )
        assert "SENTINEL" not in soccer._SEASON_MATCHES_CACHE, (
            "_action_refresh did not call _clear_fd_caches(): season "
            "matches cache survived the refresh boundary."
        )

    def test_clear_fd_caches_runs_before_build_sources(self, plugin, monkeypatch):
        # Pin the order: the cache wipe must precede the source loop,
        # not run after it. If it ran AFTER, the first source's fetch
        # would still hit a stale cache from the prior refresh.
        from dispatcharr_ranked_matchups.sources import soccer

        order: list = []

        def fake_clear():
            order.append("clear")
            soccer._TIER_FIXTURES_CACHE = None
            soccer._SEASON_MATCHES_CACHE.clear()

        def fake_build_sources(_settings):
            order.append("build_sources")
            return []

        monkeypatch.setattr(soccer, "_clear_fd_caches", fake_clear)
        monkeypatch.setattr(plugin, "_build_sources", fake_build_sources)

        plugin._action_refresh({"lookahead_days": 7})
        assert order == ["clear", "build_sources"], (
            f"unexpected order: {order}: cache clear must fire BEFORE "
            "source building so the first source's fetch sees fresh data"
        )


class TestNumericSettings:
    """A number setting never raises, whatever was saved: apply reads them
    after the group-rename cleanup has committed (#263), so a raise there
    failed the action half done. Literal defaults, not the plugin's."""

    @pytest.mark.parametrize("raw", [
        "", None, "five", pytest.param(10 ** 1000, id="int-past-1e308"), [], {},
        "nan", "inf", "-inf", "1e400",
    ])
    def test_float_setting_falls_back(self, plugin, raw):
        assert plugin._float_setting({"x": raw}, "x", 5.0) == 5.0

    @pytest.mark.parametrize("raw", ["", None, "five", "inf", pytest.param(10 ** 1000, id="int-past-1e308"), "1e400"])
    def test_int_setting_falls_back(self, plugin, raw):
        assert plugin._int_setting({"x": raw}, "x", 7) == 7

    def test_valid_values_parse(self, plugin):
        assert plugin._float_setting({"x": "6.5"}, "x", 5.0) == 6.5
        assert plugin._float_setting({}, "x", 5.0) == 5.0
        assert plugin._int_setting({"x": "3.9"}, "x", 7) == 3


class TestParseScheduledTimes:
    def test_simple_csv(self, plugin):
        out = plugin._parse_scheduled_times("0400,1000,1600,2200")
        assert out == [(4, 0), (10, 0), (16, 0), (22, 0)]

    def test_three_digit_padded(self, plugin):
        out = plugin._parse_scheduled_times("400,1000")
        assert (4, 0) in out

    def test_colon_form_accepted(self, plugin):
        out = plugin._parse_scheduled_times("04:00,10:30")
        assert (4, 0) in out
        assert (10, 30) in out

    def test_dedupes_and_sorts(self, plugin):
        out = plugin._parse_scheduled_times("1000,0400,1000")
        assert out == [(4, 0), (10, 0)]

    def test_skips_garbage(self, plugin):
        out = plugin._parse_scheduled_times("0400,foo,2500,99,99")
        # "0400" → (4,0). "foo" rejected. "2500" rejected (h out of range).
        # "99" → padded to "0099" → 4 digits but only valid if HH<24, MM<60.
        # 0099 = h=0, m=99 → rejected.
        assert (4, 0) in out
        assert all(0 <= h < 24 and 0 <= m < 60 for h, m in out)

    def test_empty(self, plugin):
        assert plugin._parse_scheduled_times("") == []
        assert plugin._parse_scheduled_times(None) == []


class TestParseFavorites:
    def test_simple(self, plugin):
        assert plugin._parse_favorites("Wrexham, Barcelona") == ["Wrexham", "Barcelona"]

    def test_strips_whitespace(self, plugin):
        assert plugin._parse_favorites("  A  ,   B  ") == ["A", "B"]

    def test_skips_empty_tokens(self, plugin):
        assert plugin._parse_favorites("A,,B,  ,C") == ["A", "B", "C"]

    def test_empty(self, plugin):
        assert plugin._parse_favorites("") == []


class TestBuildSourcesFriendliesGate:
    """_build_sources is where the friendlies favorites-gate is wired: it
    reads friendlies_favorites_only (defaulting ON) and the user's Favorites
    and hands both to every friendlies source. ONE setting drives all three
    (international men's, international women's, club), so each of the three
    is asserted here. Enable ONLY friendlies so no API keys are needed and the
    returned list is just the friendlies source(s)."""

    def _friendlies(self, plugin, settings):
        from dispatcharr_ranked_matchups.sources.friendlies import (
            InternationalFriendliesSource,
        )
        return [
            s for s in plugin._build_sources(settings)
            if isinstance(s, InternationalFriendliesSource)
        ]

    def _clubs(self, plugin, settings):
        from dispatcharr_ranked_matchups.sources.friendlies import (
            ClubFriendliesSource,
        )
        return [
            s for s in plugin._build_sources(settings)
            if isinstance(s, ClubFriendliesSource)
        ]

    def test_default_gates_on_and_passes_favorites(self, plugin):
        # friendlies_favorites_only OMITTED must default to True (the manifest
        # default), and the user's Favorites must reach the source.
        srcs = self._friendlies(plugin, {
            "favorites": "United States, Tottenham",
            "enable_intl_friendlies": True,
        })
        assert len(srcs) == 1
        assert srcs[0].gender == "m"
        assert srcs[0].favorites_only is True
        assert srcs[0].favorites == ["United States", "Tottenham"]

    def test_explicit_opt_out(self, plugin):
        srcs = self._friendlies(plugin, {
            "favorites": "United States",
            "enable_intl_friendlies": True,
            "friendlies_favorites_only": False,
        })
        assert len(srcs) == 1
        assert srcs[0].favorites_only is False

    def test_women_source_also_gated(self, plugin):
        # The gate applies to both genders from the single toggle.
        srcs = self._friendlies(plugin, {
            "favorites": "United States",
            "enable_intl_friendlies_women": True,
        })
        assert len(srcs) == 1
        assert srcs[0].gender == "w"
        assert srcs[0].favorites_only is True
        assert srcs[0].favorites == ["United States"]

    def test_club_source_off_by_default(self, plugin):
        # enable_club_friendlies OMITTED must not build the source: the
        # manifest defaults it off, and an unrequested pre-season slate would
        # be a surprise change for existing installs.
        assert self._clubs(plugin, {"favorites": "Wrexham"}) == []

    def test_club_source_wired_and_gated(self, plugin):
        # #153: the club toggle builds ClubFriendliesSource, and it shares the
        # SAME friendlies_favorites_only gate and Favorites list as the
        # international sources.
        srcs = self._clubs(plugin, {
            "favorites": "Wrexham, Tottenham Hotspur",
            "enable_club_friendlies": True,
        })
        assert len(srcs) == 1
        assert srcs[0].favorites_only is True
        assert srcs[0].favorites == ["Wrexham", "Tottenham Hotspur"]
        assert srcs[0].sport_prefix == "CLUBFRIENDLY"

    def test_club_source_honours_the_shared_opt_out(self, plugin):
        srcs = self._clubs(plugin, {
            "favorites": "Wrexham",
            "enable_club_friendlies": True,
            "friendlies_favorites_only": False,
        })
        assert len(srcs) == 1
        assert srcs[0].favorites_only is False

    def test_club_toggle_does_not_build_international(self, plugin):
        # The two toggles are independent: enabling clubs must not drag in a
        # national-team sweep (and _friendlies' isinstance check must not
        # match the club source, which is a SIBLING under _EspnFriendliesBase,
        # not a subclass of InternationalFriendliesSource).
        settings = {"favorites": "Wrexham", "enable_club_friendlies": True}
        assert self._friendlies(plugin, settings) == []
        assert len(self._clubs(plugin, settings)) == 1

    def test_all_three_friendlies_toggles_coexist(self, plugin):
        settings = {
            "favorites": "United States, Wrexham",
            "enable_intl_friendlies": True,
            "enable_intl_friendlies_women": True,
            "enable_club_friendlies": True,
        }
        intl = self._friendlies(plugin, settings)
        clubs = self._clubs(plugin, settings)
        assert sorted(s.gender for s in intl) == ["m", "w"]
        assert len(clubs) == 1
        # One favorites list and one gate, shared by all three.
        for s in intl + clubs:
            assert s.favorites == ["United States", "Wrexham"]
            assert s.favorites_only is True

    def test_manifest_club_friendlies_field_matches_code(self, plugin):
        # plugin.json must declare enable_club_friendlies with default False,
        # or the toggle _build_sources reads would never appear in the UI and
        # the source could not be switched on at all. Mirrors
        # test_manifest_stream_priority_matches_code.
        import json
        import os
        repo = os.path.dirname(os.path.abspath(plugin.__file__))
        manifest = json.load(open(os.path.join(repo, "plugin.json"), encoding="utf-8"))
        field = next(
            (f for f in manifest["fields"] if f["id"] == "enable_club_friendlies"),
            None,
        )
        assert field is not None, "enable_club_friendlies missing from plugin.json"
        assert field["type"] == "boolean"
        assert field["default"] is False
        # The shared gate must still be declared too, since all three
        # friendlies toggles read it.
        gate = next(
            (f for f in manifest["fields"] if f["id"] == "friendlies_favorites_only"),
            None,
        )
        assert gate is not None
        assert gate["default"] is True


class TestIsPostseasonGame:
    """`_is_postseason_game` classifies a game from its source-set
    `extra["stage"]`. The contract is an EXCLUSION set (non-postseason stages);
    any other non-empty stage is postseason, so future bracket stages default
    to postseason without code changes."""

    def _game(self, stage):
        extra = {} if stage is None else {"stage": stage}
        return types.SimpleNamespace(home="A", away="B", extra=extra)

    def test_regular_season_league_has_no_stage(self, plugin):
        # NFL/NBA/NHL/MLB stamp a stage ONLY on playoff games; regular season
        # has no stage key at all.
        assert plugin._is_postseason_game(self._game(None)) is False
        assert plugin._is_postseason_game(types.SimpleNamespace(extra=None)) is False

    def test_explicit_non_postseason_stages(self, plugin):
        for stage in ("REGULAR_SEASON", "GROUP_STAGE", "ALLSTAR", "EVENT"):
            assert plugin._is_postseason_game(self._game(stage)) is False, stage

    def test_world_cup_group_stage_is_not_postseason(self, plugin):
        # The original complaint: WC group phase must stay favorites-gated even
        # in postseason mode. The group LETTER lives in extra["group_stage"],
        # so extra["stage"] is "GROUP_STAGE".
        g = types.SimpleNamespace(
            home="Brazil", away="Serbia",
            extra={"stage": "GROUP_STAGE", "group_stage": "GROUP_A"},
        )
        assert plugin._is_postseason_game(g) is False

    def test_team_sport_playoff_stages_are_postseason(self, plugin):
        # A representative slice across every bracket source's vocabulary.
        for stage in (
            "WC", "DIV", "CONF", "SB",          # NFL playoffs
            "FINALS", "CONF_FINAL", "CUP_FINAL",  # NBA / NHL
            "LDS", "LCS",                        # MLB
            "R64", "R32", "S16", "E8", "F4", "NCG",  # NCAA basketball
            "LAST_32", "LAST_16", "QUARTER_FINALS", "SEMI_FINALS", "FINAL",  # soccer KO
        ):
            assert plugin._is_postseason_game(self._game(stage)) is True, stage

    def test_ncaa_regionals_are_postseason_despite_reg_suffix(self, plugin):
        # BSB_REG / SB_REG are NCAA Regionals (postseason), NOT regular season.
        # A naive "_REG" suffix exclusion would wrongly drop these.
        assert plugin._is_postseason_game(self._game("BSB_REG")) is True
        assert plugin._is_postseason_game(self._game("SB_REG")) is True

    def test_golf_major_is_postseason_event_is_not(self, plugin):
        assert plugin._is_postseason_game(self._game("MAJOR")) is True
        assert plugin._is_postseason_game(self._game("EVENT")) is False

    def test_case_insensitive(self, plugin):
        assert plugin._is_postseason_game(self._game("group_stage")) is False
        assert plugin._is_postseason_game(self._game("final")) is True

    def test_a_stageless_espn_playoff_slug_is_postseason(self, plugin):
        """NWSL and Liga MX rows carry only ESPN's `season_slug` (sources/
        mls.py), so their playoff games were invisible to the 'postseason'
        favorites gate and got league soccer's 2.5 h window (#257). Slugs as
        ESPN returned them on 2026-10-11."""
        def slug(s):
            return types.SimpleNamespace(home="A", away="B", extra={"season_slug": s})
        for s in ("playoffs---quarterfinals", "playoffs---championship",
                  "apertura---8th-seed-game", "apertura---finals"):
            assert plugin._is_postseason_game(slug(s)) is True, s
        for s in ("regular-season", "torneo-apertura", "torneo-clausura", "preseason", "", None):
            assert plugin._is_postseason_game(slug(s)) is False, s

    def test_an_all_star_slug_is_not_postseason(self, plugin):
        """Preventive guard. ESPN's soccer slug for an All-Star exhibition is
        "all-star-game" (measured on usa.1, 2025-07-23). The MLS sources drop
        it upstream (East/West keep only "regular-season", MLS Cup only its
        round map), but NWSL and Liga MX go through MlsSource, which passes
        every slug through, and on their stage-less rows the slug rule would
        call it a playoff round: rescued past the 'postseason' favorites gate
        and given the knockout window. Its stage-side twin, ALLSTAR, is
        already excluded."""
        g = types.SimpleNamespace(home="A", away="B", extra={"season_slug": "all-star-game"})
        assert plugin._is_postseason_game(g) is False
        assert plugin._epg_match_window("NWSL", {"season_slug": "all-star-game"}) == (5, 2.5)

    def test_a_stage_outranks_the_slug(self, plugin):
        """An MLS Cup row carries both; a WC group row with a playoff-looking
        slug would still be a group game."""
        g = types.SimpleNamespace(extra={"stage": "GROUP_STAGE", "season_slug": "playoffs"})
        assert plugin._is_postseason_game(g) is False


class TestFilterFavoritesOnly:
    """`_filter_favorites_only` is the curation gate. It filters games and
    their parallel source list in lockstep and returns a drop count."""

    def _g(self, home, away, stage=None):
        extra = {} if stage is None else {"stage": stage}
        return types.SimpleNamespace(home=home, away=away, extra=extra)

    def _run(self, plugin, games, favorites, mode):
        # Sources are opaque to the filter; tag them so we can assert the
        # parallel association survives.
        sources = [f"src{i}" for i in range(len(games))]
        kept_g, kept_s, dropped = plugin._filter_favorites_only(
            games, sources, favorites, mode,
        )
        # Parallel association must hold: each kept source is the one that
        # originally accompanied its kept game.
        for g, s in zip(kept_g, kept_s):
            assert s == f"src{games.index(g)}"
        return kept_g, dropped

    def test_off_is_noop(self, plugin):
        games = [self._g("USA", "Wales"), self._g("Brazil", "Serbia")]
        kept, dropped = self._run(plugin, games, ["United States"], "off")
        assert dropped == 0 and kept == games

    def test_unrecognized_mode_is_noop(self, plugin):
        games = [self._g("Brazil", "Serbia")]
        kept, dropped = self._run(plugin, games, ["United States"], "bogus")
        assert dropped == 0 and kept == games

    def test_empty_favorites_is_noop_even_when_mode_on(self, plugin):
        # Strict with no favorites would blank the guide; the gate no-ops.
        games = [self._g("Brazil", "Serbia")]
        for mode in ("strict", "postseason"):
            kept, dropped = self._run(plugin, games, [], mode)
            assert dropped == 0 and kept == games, mode

    def test_strict_keeps_only_favorite_games(self, plugin):
        usa = self._g("United States", "Wales", stage="GROUP_STAGE")
        bra = self._g("Brazil", "Serbia", stage="GROUP_STAGE")
        final = self._g("France", "Argentina", stage="FINAL")  # KO, but no fav
        kept, dropped = self._run(plugin, [usa, bra, final], ["United States"], "strict")
        assert kept == [usa]
        assert dropped == 2  # strict drops the non-favorite final too

    def test_postseason_rescues_playoff_non_favorites(self, plugin):
        usa_group = self._g("United States", "Wales", stage="GROUP_STAGE")
        bra_group = self._g("Brazil", "Serbia", stage="GROUP_STAGE")   # dropped
        wc_final = self._g("France", "Argentina", stage="FINAL")        # rescued
        nfl_playoff = self._g("Bills", "Ravens", stage="DIV")          # rescued
        nfl_regular = self._g("Jets", "Texans")                         # dropped
        kept, dropped = self._run(
            plugin,
            [usa_group, bra_group, wc_final, nfl_playoff, nfl_regular],
            ["United States"],
            "postseason",
        )
        assert kept == [usa_group, wc_final, nfl_playoff]
        assert dropped == 2  # bra_group (WC group) + nfl_regular

    def test_postseason_rescues_an_nwsl_playoff_game_by_its_slug(self, plugin):
        playoff = types.SimpleNamespace(home="Spirit", away="Gotham",
                                        extra={"season_slug": "playoffs---quarterfinals"})
        regular = types.SimpleNamespace(home="Pride", away="Courage",
                                        extra={"season_slug": "regular-season"})
        kept, dropped = self._run(plugin, [playoff, regular], ["United States"], "postseason")
        assert kept == [playoff] and dropped == 1


class TestManifestFavoritesOnlyMatchesCode:
    """plugin.json's favorites_only option values must equal the code
    constants, mirroring test_manifest_stream_priority_matches_code."""

    def test_options_match_constants(self, plugin):
        import json
        with open(os.path.join(REPO_ROOT, "plugin.json")) as f:
            manifest = json.load(f)
        field = next(x for x in manifest["fields"] if x["id"] == "favorites_only")
        values = [o["value"] for o in field["options"]]
        assert values == [
            plugin._FAVORITES_ONLY_OFF,
            plugin._FAVORITES_ONLY_STRICT,
            plugin._FAVORITES_ONLY_POSTSEASON,
        ]
        assert field["default"] == plugin._FAVORITES_ONLY_OFF
        assert field["id"] == plugin._FAVORITES_ONLY_SETTING


class TestRankPoolSizeWiring:
    """The percentile rank signal is only correct if the POOL reaches the
    scorer. Every scoring-level test can pass with plugin.py never forwarding
    it, in which case every league game silently scores as a 25-team pool,
    which is the exact bug #194 fixed. Pin the wiring, not just the maths."""

    def test_league_pool_comes_from_the_scoring_table(self, plugin):
        """A league source's pool is its table length, per competition:
        the Premier League's 20 and the Championship's 24 must stay distinct
        without a second list to keep in sync.

        It must come from the SCORING table (`extra["standings_table"]`), not
        the current-season one. Since #209 the two are different objects
        early in a season, and sourcing the pool from the current table would
        silently re-rank every early-season game — a scoring change wearing
        the clothes of a prose fix.
        """
        import inspect
        src = inspect.getsource(plugin._action_refresh)
        assert "len(scoring_table)" in src, (
            "refresh no longer derives the rank pool from the scoring table"
        )
        assert 'scoring_table = extra.get("standings_table")' in src, (
            "the rank pool must be derived from the seeded scoring table, not "
            "from standings_table_current"
        )
        assert "len(current_standings_table(" not in src, (
            "the rank pool must not be derived from the current-season table"
        )
        assert "rank_pool_size=rank_pool" in src, (
            "the derived pool is not being passed into GameSignals"
        )

    def test_pool_is_persisted_to_the_cache_row(self, plugin):
        """The cache-replay scorer re-scores from the row. Without the pool on
        it, a replayed league game defaults to a 25-team pool and disagrees
        with the refresh that produced it."""
        import inspect
        src = inspect.getsource(plugin._action_refresh)
        assert '"rank_pool_size": signals.rank_pool_size' in src

    def test_cache_replay_reads_the_pool_back(self, plugin):
        import inspect
        fn = getattr(plugin, "_rescore_cached_game", None)
        src = inspect.getsource(fn) if fn else inspect.getsource(plugin)
        assert 'rank_pool_size=g.get("rank_pool_size")' in src

    def test_base_source_does_not_hardcode_the_poll_depth(self):
        """scoring.RANK_POOL_DEFAULT is the single source of truth. A second
        copy on SportSource would be free to drift silently."""
        from dispatcharr_ranked_matchups.sources.base import SportSource
        assert SportSource.rank_pool_size is None

    def test_poll_sources_inherit_the_undeclared_default(self):
        from dispatcharr_ranked_matchups.sources import NcaafSource
        assert NcaafSource(api_key="x").rank_pool_size is None

    def test_undeclared_pool_scores_as_the_poll_depth(self):
        """End of the chain: an undeclared pool must land on the poll depth,
        not on 0 or a crash."""
        from dispatcharr_ranked_matchups.scoring import (
            GameSignals, Weights, score_game, RANK_POOL_DEFAULT,
        )
        undeclared = score_game(
            GameSignals(rank_a=7, rank_b=None, rank_pool_size=None), Weights(),
        ).breakdown["one_ranked"]
        explicit = score_game(
            GameSignals(rank_a=7, rank_b=None, rank_pool_size=RANK_POOL_DEFAULT),
            Weights(),
        ).breakdown["one_ranked"]
        assert undeclared == explicit
        # Literal, so collapsing RANK_POOL_DEFAULT cannot make this vacuous.
        # Selective 25-deep poll: ((25 + 1 - 7)/25 + 0)/2 * 10 = 3.8
        assert undeclared == 3.8


class TestRankFieldSizeWiring:
    """#198: a poll's field size only changes a score if plugin.py carries it
    from the source to the scorer, onto the cache row and back. Every
    scoring-level test passes with that wiring missing, in which case every
    poll rank silently scores against its 25-entry list again."""

    def test_refresh_forwards_the_sources_field_for_a_poll_only(self, plugin):
        import inspect
        src = inspect.getsource(plugin._action_refresh)
        assert '"rank_field_size", None' in src, (
            "refresh no longer reads the source's rank_field_size"
        )
        assert "rank_field = None if rank_pool_exhaustive else" in src, (
            "a league table must never be scored against a field"
        )
        assert "rank_field_size=rank_field" in src, (
            "the field is not being passed into GameSignals"
        )

    def test_field_is_persisted_to_the_cache_row(self, plugin):
        import inspect
        src = inspect.getsource(plugin._action_refresh)
        assert '"rank_field_size": signals.rank_field_size' in src

    def test_cache_replay_reads_the_field_back(self, plugin):
        """The row a refresh wrote comes back carrying its field, and a
        pre-#198 row (no key) comes back as None. Replay does NOT re-score
        (it returns the cached score and breakdown), so this pins only the
        reconstructed signals, which feed the tagline; a pre-#198 row keeps
        its old rank points until the next refresh rewrites it."""
        row = {"home": "SMU", "away": "Virginia", "rank_home": 24,
               "rank_away": None, "rank_pool_size": None,
               "rank_pool_exhaustive": False, "rank_field_size": 138}
        signals, _score = plugin._build_signals_score_from_payload(row)
        assert signals.rank_field_size == 138
        del row["rank_field_size"]
        signals, _score = plugin._build_signals_score_from_payload(row)
        assert signals.rank_field_size is None

    def test_a_real_refresh_scores_a_poll_against_its_field(self, refresh_env, monkeypatch):
        """End to end through _action_refresh (scoring, cache write) with
        REAL source instances, so the chain is proven by behaviour rather
        than by the source text the three pins above read. Only each
        source's fetch_upcoming is stubbed, to one row: this pins the field's
        path from source to cache row, not which sources a setting enables.
        NcaaSoccerSource matters on purpose: it sets its field in __init__ (it
        depends on gender), so a class-level read would miss it while every
        text pin stayed green (mutation-checked).

        The league row carries an exhaustive standings table AND a source
        that (wrongly) declares a field: the table must win.
          poll:   #25 vs unranked of 215 -> (190 / 214) / 2 * 10 = 4.44
                  (pre-#198: (25 + 1 - 25) / 25 / 2 * 10 = 0.20)
          league: 15th of 20 vs unranked -> (5 / 19) / 2 * 10 = 1.32
        """
        from datetime import datetime, timedelta
        from dispatcharr_ranked_matchups.sources.base import GameRow
        from dispatcharr_ranked_matchups.sources.ncaa_soccer import NcaaSoccerSource
        from dispatcharr_ranked_matchups.sources.soccer import SoccerSource
        start = datetime.now(timezone.utc) + timedelta(hours=3)
        poll_src = NcaaSoccerSource(gender="m")
        poll_game = GameRow(
            sport_prefix="NCAAMSOC", sport_label="NCAA Men's Soccer",
            home="Syracuse", away="Wake Forest", rank_home=25, rank_away=None,
            start_time=start, extra={"game_id": 9001},
        )
        league_src = SoccerSource("epl", fd_api_key="x")
        league_src.rank_field_size = 138  # wrong on purpose: must be ignored
        # The shape soccer._serialize_table puts on the row.
        table = [
            {"name": f"Club {i}", "position": i, "points": 40 - i, "played": 10,
             "goal_difference": 10 - i}
            for i in range(1, 21)
        ]
        league_game = GameRow(
            sport_prefix="EPL", sport_label="English Premier League",
            home="Club 15", away="Visitor", rank_home=15, rank_away=None,
            start_time=start, extra={"game_id": 9002, "standings_table": table},
        )
        monkeypatch.setattr(poll_src, "fetch_upcoming", lambda days_ahead=7: [poll_game])
        monkeypatch.setattr(league_src, "fetch_upcoming", lambda days_ahead=7: [league_game])

        _write_prior, run, read = refresh_env
        result = run([poll_src, league_src])
        assert result["status"] == "ok", result
        cache = read()
        rows = {r["sport_prefix"]: r for r in cache["games"] + cache.get("bench", [])}

        poll = rows["NCAAMSOC"]
        assert poll["rank_field_size"] == 215
        assert poll["rank_pool_exhaustive"] is False
        assert poll["score_breakdown"]["one_ranked"] == 4.44
        assert poll["score_notes"][0] == (
            "one ranked: #25 in a 25-deep poll of 215 (strength 0.89) vs unranked"
        )

        league = rows["EPL"]
        assert league["rank_field_size"] is None
        assert league["rank_pool_size"] == 20
        assert league["rank_pool_exhaustive"] is True
        assert league["score_breakdown"]["one_ranked"] == 1.32


class TestManifestNcaafDivisionsMatchesCode:
    """plugin.json's `ncaaf` select (#208: the enable toggle and the divisions
    select merged) must offer Off plus exactly the source's DIVISION_SETS
    keys, mirroring TestManifestFavoritesOnlyMatchesCode. A manifest value the
    source does not recognise silently degrades to the default, so the UI
    would offer a setting that does nothing."""

    def test_options_match_source_constants(self):
        import json
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod
        from dispatcharr_ranked_matchups import merged_settings

        with open(os.path.join(REPO_ROOT, "plugin.json")) as f:
            manifest = json.load(f)
        field = next(
            x for x in manifest["fields"] if x["id"] == merged_settings.NCAAF_SETTING
        )
        assert field["type"] == "select"
        values = [o["value"] for o in field["options"]]
        assert values[0] == "off"
        assert set(values) - {"off"} == set(ncaaf_mod.DIVISION_SETS)
        # Off by default, like every other league.
        assert field["default"] == "off"

    def test_the_recommended_division_is_the_source_default(self):
        import json
        from dispatcharr_ranked_matchups.sources import ncaaf as ncaaf_mod

        with open(os.path.join(REPO_ROOT, "plugin.json")) as f:
            manifest = json.load(f)
        field = next(x for x in manifest["fields"] if x["id"] == "ncaaf")
        recommended = [o["value"] for o in field["options"] if "recommended" in o["label"]]
        assert recommended == [ncaaf_mod.DEFAULT_DIVISIONS]


class TestEmptyRefreshResult:
    """Shared exit for the no-games-fetched and everything-filtered-out paths.
    Must persist an EMPTY cache (so a stale prior cache stops serving dropped
    games) and return the action's ok-with-message payload."""

    def test_returns_ok_and_persists_empty_cache(self, plugin, monkeypatch):
        captured = {}
        monkeypatch.setattr(plugin, "_write_cache", lambda c: captured.update(c))
        out = plugin._empty_refresh_result("nothing here", ["NFL: 0 games"], True)
        assert out == {"status": "ok", "message": "nothing here"}
        assert captured["games"] == []
        assert captured["summary"] == ["NFL: 0 games"]
        assert "refreshed_at" in captured
        assert captured["empty_slate_known"] is True
        assert plugin._cache_has_slate(captured) is True

    def test_an_unvouched_empty_cache_is_not_a_slate(self, plugin, monkeypatch):
        """#241: apply must not publish this one; see _cache_has_slate."""
        captured = {}
        monkeypatch.setattr(plugin, "_write_cache", lambda c: captured.update(c))
        plugin._empty_refresh_result("nothing here", [], False)
        assert captured["empty_slate_known"] is False
        assert plugin._cache_has_slate(captured) is False


class TestSlateKnown:
    """When a refresh may vouch for an empty result (#241)."""

    PRIOR = {"games": [{"sport_prefix": "CFB"}], "refreshed_at": "2026-10-11T12:00:00+00:00"}

    def test_read_the_previous_slate(self, plugin):
        assert plugin._slate_known(self.PRIOR, {"NCAA Football"}) is True

    def test_every_source_answered(self, plugin):
        assert plugin._slate_known({"games": [], "refreshed_at": None}, set()) is True

    def test_lost_cache_and_a_source_failed(self, plugin):
        assert plugin._slate_known({"games": [], "refreshed_at": None}, {"NCAA Football"}) is False

    def test_doubt_travels_with_a_non_empty_unvouched_slate(self, plugin):
        prior = {**self.PRIOR, "empty_slate_known": False}
        assert plugin._cache_has_slate(prior) is True
        assert plugin._slate_known(prior, {"NCAA Football"}) is False

    def test_pre_marker_caches(self, plugin):
        assert plugin._cache_vouched(self.PRIOR) is True
        assert plugin._cache_vouched({"games": [], "refreshed_at": "2026-10-11T12:00:00+00:00"}) is False


class TestBuildMarkerKey:
    """The fallback path MUST be process-stable (issue: Python's hash() is
    salted by PYTHONHASHSEED, causing every soccer game to look like a new
    game on each restart and trigger spurious delete+recreate cycles)."""

    def test_uses_cfbd_id_when_present(self, plugin):
        g = {"sport_prefix": "CFB", "extra": {"cfbd_id": 12345}}
        assert plugin._build_marker_key(g) == "ranked_matchups:CFB:12345"

    def test_uses_fd_id_when_present(self, plugin):
        g = {"sport_prefix": "EPL", "extra": {"fd_id": 99999}}
        assert plugin._build_marker_key(g) == "ranked_matchups:EPL:fd_99999"

    def test_cfbd_id_wins_over_fd_id(self, plugin):
        g = {"sport_prefix": "CFB", "extra": {"cfbd_id": 1, "fd_id": 2}}
        assert plugin._build_marker_key(g) == "ranked_matchups:CFB:1"

    def test_fallback_is_stable_across_calls(self, plugin):
        g = {
            "sport_prefix": "EPL",
            "home": "Manchester United FC",
            "away": "Brentford FC",
            "start_time_utc": "2026-04-27T19:30:00Z",
            "extra": {},
        }
        a = plugin._build_marker_key(g)
        b = plugin._build_marker_key(g)
        assert a == b
        assert a.startswith("ranked_matchups:EPL:")

    def test_fallback_differs_for_different_games(self, plugin):
        g1 = {"sport_prefix": "EPL", "home": "A", "away": "B",
              "start_time_utc": "2026-04-27T19:30:00Z", "extra": {}}
        g2 = {"sport_prefix": "EPL", "home": "A", "away": "B",
              "start_time_utc": "2026-04-28T19:30:00Z", "extra": {}}
        assert plugin._build_marker_key(g1) != plugin._build_marker_key(g2)


class TestBuildWeights:
    def test_defaults(self, plugin):
        w = plugin._build_weights({})
        assert w.rank == 1.0
        # B.3 reformulated the close-game signal from raw spread to a
        # [0, 1] coinflip-ness measure (devigged bookmaker probabilities
        # for soccer; spread normalized for NCAAF / NCAAM). Default
        # bumped 0.1 → 3.0 because the underlying range shrank from
        # [0, 7] to [0, 1]: same per-game magnitude (~3 raw for a
        # pick'em) preserved across the formula change.
        assert w.spread == 3.0
        # favorite is bumped to 6.0 to push favorite-involved games up
        # against title-race / playoff contenders.
        assert w.favorite == 6.0
        assert w.tournament == 1.5
        assert w.narrative == 0.0
        # Phase C.4: weight_importance bumped 1.0 -> 3.0 when legacy
        # stakes/impact/late_mult signals were retired. The structural
        # importance signal carries the same magnitude as the legacy
        # family at this weight.
        assert w.importance == 3.0

    def test_overrides(self, plugin):
        w = plugin._build_weights({"weight_rank": 3.0, "weight_narrative": 1.5})
        assert w.rank == 3.0
        assert w.narrative == 1.5

    def test_string_inputs_coerced(self, plugin):
        # Plugin settings UI sometimes hands us strings.
        w = plugin._build_weights({"weight_rank": "2.5"})
        assert w.rank == 2.5

    def test_empty_settings_equals_dataclass_defaults(self, plugin):
        # Regression guard against the DRY violation that bit during
        # Phase A tuning: _build_weights had hardcoded fallback values
        # that drifted from scoring.Weights's dataclass defaults. When
        # the dataclass was bumped, runtime kept the old values until a
        # test caught it. This test pins them together: any future
        # divergence here will fail loudly on every commit.
        from dispatcharr_ranked_matchups.scoring import Weights
        defaults = Weights()
        built = plugin._build_weights({})
        assert built.rank == defaults.rank
        assert built.spread == defaults.spread
        assert built.favorite == defaults.favorite
        assert built.rivalry == defaults.rivalry
        assert built.tournament == defaults.tournament
        assert built.narrative == defaults.narrative
        assert built.importance == defaults.importance

    def test_legacy_settings_ignored(self, plugin):
        # Phase C.4 removed Weights.stakes and Weights.impact_favorite. A
        # saved PluginConfig from before C.4 will still have weight_stakes
        # and weight_impact_favorite in its settings JSON; _build_weights
        # must ignore them without raising. Drop after the next plugin
        # bump cycle when no real installs have stale keys.
        w = plugin._build_weights({
            "weight_stakes": 7.0,
            "weight_impact_favorite": 5.0,
            "weight_rank": 1.0,
        })
        assert w.rank == 1.0
        # Stale keys silently dropped: no AttributeError, no surprise
        # contribution.
        assert not hasattr(w, "stakes")
        assert not hasattr(w, "impact_favorite")

    def test_manifest_help_text_states_the_dataclass_defaults(self, plugin):
        # The Dispatcharr loader reads plugin.json WITHOUT executing plugin
        # code. Since #208 the weights are one "Scoring weights" text field
        # whose default is blank (= every Weights default), so the only place
        # the UI tells a user what each default IS is that field's help text.
        # It must name every weight with the dataclass's value, or the form
        # documents one number while the runtime computes with another.
        import json
        import os
        import re
        from dispatcharr_ranked_matchups.scoring import Weights
        from dispatcharr_ranked_matchups import merged_settings
        defaults = Weights()
        manifest_path = os.path.join(
            os.path.dirname(os.path.abspath(plugin.__file__)), "plugin.json"
        )
        with open(manifest_path) as fh:
            manifest = json.load(fh)
        field = next(
            f for f in manifest["fields"]
            if f["id"] == merged_settings.SCORING_WEIGHTS_SETTING
        )
        assert field["type"] == "table"
        assert field["default"] == []
        stated = {
            name: float(value)
            for name, value in re.findall(r"\b([a-z]+)=([0-9.]+)", field["help_text"])
        }
        expected = {
            "rank": 1.0, "spread": 3.0, "favorite": 6.0, "rivalry": 2.0,
            "tournament": 1.5, "importance": 3.0, "narrative": 0.0,
        }
        assert stated == expected
        # The Signal column's option labels state the defaults a second time
        # (#358), and offer every weight, in Weights order.
        signal = next(c for c in field["columns"] if c["id"] == merged_settings.WEIGHT_ROW_NAME)
        assert [o["value"] for o in signal["options"]] == list(merged_settings.WEIGHT_NAMES)
        labelled = {
            o["value"]: float(re.search(r"default ([0-9.]+)\)$", o["label"]).group(1))
            for o in signal["options"]
        }
        assert labelled == expected
        assert {n: getattr(defaults, n) for n in merged_settings.WEIGHT_NAMES} == expected, (
            "Weights defaults changed: update the Scoring weights help text "
            "in plugin.json AND this test's literal together."
        )

    def test_no_weight_number_fields_remain(self, plugin):
        """#208 retired the seven weight_<name> fields. A field re-added under
        the old id would render a second, competing control for one weight."""
        import json
        import os
        manifest_path = os.path.join(
            os.path.dirname(os.path.abspath(plugin.__file__)), "plugin.json"
        )
        with open(manifest_path) as fh:
            ids = [f["id"] for f in json.load(fh)["fields"]]
        assert [i for i in ids if i.startswith("weight_")] == []


class TestResolveKey:
    def test_setting_value_wins(self, plugin, tmp_path):
        f = tmp_path / "key"
        f.write_text("from-disk")
        out = plugin._resolve_key({"my_key": "from-settings"}, "my_key", str(f))
        assert out == "from-settings"

    def test_falls_back_to_disk(self, plugin, tmp_path):
        f = tmp_path / "key"
        f.write_text("from-disk")
        out = plugin._resolve_key({}, "my_key", str(f))
        assert out == "from-disk"

    def test_chain_of_fallbacks(self, plugin, tmp_path):
        first = tmp_path / "missing"  # doesn't exist
        second = tmp_path / "fallback"
        second.write_text("from-second")
        out = plugin._resolve_key({}, "my_key", str(first), str(second))
        assert out == "from-second"

    def test_blank_setting_falls_through(self, plugin, tmp_path):
        f = tmp_path / "key"
        f.write_text("from-disk")
        out = plugin._resolve_key({"my_key": "   "}, "my_key", str(f))
        assert out == "from-disk"

    def test_all_missing_returns_empty(self, plugin):
        out = plugin._resolve_key({}, "my_key", "/nonexistent/path")
        assert out == ""


class TestBuildSignalsScoreFromPayload:
    def test_legacy_payload_without_score_raw(self, plugin):
        # Old caches don't have score_raw; we fall back to summing the
        # breakdown (same scale as raw): NOT to `score` (which is 0-10 scale).
        g = {
            "score": 7.6,
            "score_breakdown": {"rank_pair": 5.0, "favorite": 4.0},
        }
        signals, score = plugin._build_signals_score_from_payload(g)
        assert score.raw == 9.0  # 5 + 4, NOT 7.6
        assert score.final == 7.6

    def test_pre_c4_cache_with_legacy_impact_field_ignored(self, plugin):
        # Pre-C.4 cache.json carries `impact_on_favorites` which the new
        # GameSignals doesn't have. Reader must drop the field silently
        # so apply doesn't crash reading a cache written by older code.
        g = {
            "score": 5.0,
            "score_breakdown": {},
            "impact_on_favorites": [
                ["Tottenham Hotspur FC", 5.0, 1],
                ["Wrexham AFC", 3.75, 0],
            ],
        }
        signals, _ = plugin._build_signals_score_from_payload(g)
        # No crash; the field doesn't exist on the new GameSignals.
        assert not hasattr(signals, "impact_on_favorites")

    def test_pre_c4_stakes_thresholds_hit_fallback(self, plugin):
        # Pre-C.4 cache stored thresholds under stakes_thresholds_hit; the
        # post-C.4 key is importance_thresholds_hit. Reader prefers the new
        # key but falls back to the old one for one-cycle migration.
        g = {
            "score": 5.0,
            "score_breakdown": {},
            "stakes_thresholds_hit": ["title", "UCL"],
        }
        signals, _ = plugin._build_signals_score_from_payload(g)
        assert signals.importance_thresholds_hit == ["title", "UCL"]

    def test_post_c4_importance_thresholds_hit_preferred(self, plugin):
        # When both keys are present (a cache rewritten mid-migration),
        # the new key wins.
        g = {
            "score": 5.0,
            "score_breakdown": {},
            "stakes_thresholds_hit": ["LEGACY"],
            "importance_thresholds_hit": ["NEW"],
        }
        signals, _ = plugin._build_signals_score_from_payload(g)
        assert signals.importance_thresholds_hit == ["NEW"]

    def test_phase_c_importance_round_trip(self, plugin):
        # Phase C: importance_points + importance_notes survive the
        # cache write/read cycle. apply needs them on signals so the
        # narrative-description layer (built from signals) sees the
        # same numbers refresh produced.
        g = {
            "score": 7.0,
            "score_breakdown": {"importance": 4.5},
            "importance_points": 4.5,
            "importance_notes": [
                "Tottenham relegation: 0.50 leverage × 5.0 = 2.50",
                "Everton relegation: 0.30 leverage × 5.0 = 1.50",
            ],
        }
        signals, _ = plugin._build_signals_score_from_payload(g)
        assert signals.importance_points == 4.5
        assert len(signals.importance_notes) == 2
        assert "Tottenham" in signals.importance_notes[0]

    def test_pre_c_cache_lacks_importance_fields_no_crash(self, plugin):
        # Pre-C.3 caches don't have importance_points / importance_notes.
        # Reader must default cleanly to 0.0 / [] so apply doesn't choke
        # on the missing keys when reading a cache from before this
        # phase deployed.
        g = {
            "score": 5.0,
            "score_breakdown": {"rank_pair": 5.0},
        }
        signals, _ = plugin._build_signals_score_from_payload(g)
        assert signals.importance_points == 0.0
        assert signals.importance_notes == []


class TestResolveVirtualBase:
    def test_explicit_positive_value_wins(self, plugin):
        assert plugin._resolve_virtual_base({"virtual_channel_base": 9000}, 999) == 9000

    def test_string_input_coerced(self, plugin):
        assert plugin._resolve_virtual_base({"virtual_channel_base": "5000"}, 0) == 5000

    def test_zero_means_auto(self, plugin):
        # Auto = highest_other + 1
        assert plugin._resolve_virtual_base({"virtual_channel_base": 0}, 1234) == 1235

    def test_missing_key_means_auto(self, plugin):
        assert plugin._resolve_virtual_base({}, 50) == 51

    def test_garbage_means_auto(self, plugin):
        assert plugin._resolve_virtual_base({"virtual_channel_base": "abc"}, 50) == 51

    def test_fresh_install_uses_fallback(self, plugin):
        # No existing channels → highest_other=0 → +1=1, but we don't want to
        # return 1 (squats on prime real estate). Should bump to fallback.
        result = plugin._resolve_virtual_base({"virtual_channel_base": 0}, 0)
        assert result == plugin._AUTO_BASE_FALLBACK

    def test_negative_value_means_auto(self, plugin):
        # Negative is unparseable as a "fixed base" → auto.
        assert plugin._resolve_virtual_base({"virtual_channel_base": -5}, 100) == 101


class TestResolvParkBase:
    def test_park_above_max_target(self, plugin):
        # park must be past the highest target number we'll write this apply.
        max_target = 3767040
        park = plugin._resolve_park_base(max_target)
        assert park > max_target

    def test_empty_slate_uses_base(self, plugin):
        # Empty cache passes the bare virtual_base; result stays sane and above.
        assert plugin._resolve_park_base(9000) > 9000


class TestAssignChannelNumbers:
    """Stable kickoff-time channel numbering (#121). The map must be position-
    independent (the #117 fix) and collision-free."""

    @staticmethod
    def _game(marker_id, start_iso, sport="cfb"):
        # Minimal cache-shaped row: _assign_channel_numbers only reads
        # start_time_utc + whatever _build_marker_key needs (sport_prefix +
        # extra.cfbd_id here gives a deterministic marker).
        return {
            "sport_prefix": sport,
            "start_time_utc": start_iso,
            "extra": {"cfbd_id": marker_id},
        }

    def test_same_game_keeps_number_when_slate_reordered(self, plugin):
        # THE regression: under the old `virtual_base + cache_idx` scheme a
        # game's number changed when the slate re-ranked. Now reordering the
        # input list must not change any game's assigned number.
        games = [
            self._game(1, "2026-06-13T16:00:00Z"),
            self._game(2, "2026-06-13T20:00:00Z"),
            self._game(3, "2026-06-14T18:00:00Z"),
        ]
        a = plugin._assign_channel_numbers(games, 1000, timezone.utc)
        b = plugin._assign_channel_numbers(list(reversed(games)), 1000, timezone.utc)
        assert a == b
        assert len(a) == 3

    def test_all_numbers_unique(self, plugin):
        games = [
            self._game(i, f"2026-06-{13 + (i % 5)}T{12 + (i % 8):02d}:00:00Z")
            for i in range(60)
        ]
        assigned = plugin._assign_channel_numbers(games, 5000, timezone.utc)
        assert len(assigned) == 60
        assert len(set(assigned.values())) == 60

    def test_skips_bad_start_time(self, plugin):
        games = [
            self._game(1, "2026-06-13T16:00:00Z"),
            self._game(2, "not-a-date"),
            self._game(3, None),
        ]
        assigned = plugin._assign_channel_numbers(games, 1000, timezone.utc)
        markers = set(assigned.keys())
        assert plugin._build_marker_key(games[0]) in markers
        assert plugin._build_marker_key(games[1]) not in markers
        assert plugin._build_marker_key(games[2]) not in markers

    def test_collisions_resolved_to_unique_values(self, plugin, monkeypatch):
        # Force every game onto the SAME raw number (offset 0 from the floor,
        # as the real function's base + offset); the resolver must still
        # hand back all-distinct numbers (nudge path) and stay deterministic.
        monkeypatch.setattr(plugin, "stable_channel_number",
                            lambda base, start, marker, tz: base)
        games = [self._game(i, "2026-06-13T16:00:00Z") for i in range(5)]
        assigned = plugin._assign_channel_numbers(games, 1000, timezone.utc)
        assert len(assigned) == 5
        assert len(set(assigned.values())) == 5
        # Integer +1 nudge produces a contiguous block from the collided value.
        assert sorted(assigned.values()) == [1000, 1001, 1002, 1003, 1004]
        # Deterministic across calls.
        again = plugin._assign_channel_numbers(games, 1000, timezone.utc)
        assert assigned == again


class TestBuildSourcesToggles:
    """Make sure each enable_* toggle actually wires its source AND that
    keys-required sources are skipped when the key is absent."""

    def test_no_key_skips_ncaaf(self, plugin, tmp_path, monkeypatch):
        # Force the on-disk fallback to also miss
        monkeypatch.setattr(plugin, "CFBD_KEY_PATH", str(tmp_path / "missing"))
        sources = plugin._build_sources({"enable_ncaaf": True})
        assert sources == []

    def test_ncaam_wired_up(self, plugin, tmp_path, monkeypatch):
        # Same Bearer token as NCAAF.
        keyfile = tmp_path / "cfbd_api_key"
        keyfile.write_text("fake-key")
        monkeypatch.setattr(plugin, "CFBD_KEY_PATH", str(keyfile))
        sources = plugin._build_sources({"enable_ncaam": True})
        assert len(sources) == 1
        assert sources[0].sport_prefix == "CBB"

    def test_both_ncaa_share_one_key(self, plugin, tmp_path, monkeypatch):
        keyfile = tmp_path / "cfbd_api_key"
        keyfile.write_text("fake-key")
        monkeypatch.setattr(plugin, "CFBD_KEY_PATH", str(keyfile))
        sources = plugin._build_sources({"enable_ncaaf": True, "enable_ncaam": True})
        prefixes = sorted(s.sport_prefix for s in sources)
        # JAKE-2341: NCAAF builds TWO sources (regular + College Football
        # Playoff) sharing the one CFBD prefix; NCAAM stays one.
        assert prefixes == ["CBB", "CFB", "CFB"]

    def test_all_off_by_default(self, plugin):
        # Public-release defaults: nothing enabled until the user opts in.
        sources = plugin._build_sources({})
        assert sources == []

    def test_ncaaf_divisions_defaults_to_fbs(self, plugin, tmp_path, monkeypatch):
        # Contract test: the setting must reach the source. A source-level
        # test of the filter passes even if _build_sources never forwards
        # the value, which is exactly how a fix ships inert.
        keyfile = tmp_path / "cfbd_api_key"
        keyfile.write_text("fake-key")
        monkeypatch.setattr(plugin, "CFBD_KEY_PATH", str(keyfile))
        sources = plugin._build_sources({"enable_ncaaf": True})
        # JAKE-2341: regular season + College Football Playoff, both CFB;
        # only the regular one takes divisions.
        assert [s.sport_prefix for s in sources] == ["CFB", "CFB"]
        assert sources[0].divisions == "fbs"

    def test_ncaaf_divisions_setting_is_forwarded(self, plugin, tmp_path, monkeypatch):
        keyfile = tmp_path / "cfbd_api_key"
        keyfile.write_text("fake-key")
        monkeypatch.setattr(plugin, "CFBD_KEY_PATH", str(keyfile))
        sources = plugin._build_sources(
            {"enable_ncaaf": True, "ncaaf_divisions": "fbs_fcs"}
        )
        assert sources[0].divisions == "fbs_fcs"

    def test_ncaaf_divisions_bad_value_degrades(self, plugin, tmp_path, monkeypatch):
        keyfile = tmp_path / "cfbd_api_key"
        keyfile.write_text("fake-key")
        monkeypatch.setattr(plugin, "CFBD_KEY_PATH", str(keyfile))
        sources = plugin._build_sources(
            {"enable_ncaaf": True, "ncaaf_divisions": "nonsense"}
        )
        assert sources[0].divisions == "fbs"


class TestStreamQualityRank:
    """Stacked streams on a virtual channel render in rank order, so UHD/4K
    must sort before FHD which must sort before HD, etc. The helper uses
    whitespace-padded substring matching to avoid false matches like 'CHD'
    matching 'HD'."""

    def test_uhd_beats_fhd(self, plugin):
        assert plugin._stream_quality_rank("Sky UHD") < plugin._stream_quality_rank("Sky FHD")

    def test_4k_treated_as_uhd(self, plugin):
        assert plugin._stream_quality_rank("Astro Sports 4K") == plugin._stream_quality_rank("Astro Sports UHD")

    def test_fhd_beats_hd(self, plugin):
        assert plugin._stream_quality_rank("ESPN FHD") < plugin._stream_quality_rank("ESPN HD")

    def test_hd_beats_sd(self, plugin):
        assert plugin._stream_quality_rank("Channel HD") < plugin._stream_quality_rank("Channel SD")

    def test_substring_protection(self):
        # 'CHD' must NOT trigger HD bucket. Same for any word containing 'HD'
        # or 'SD' as a substring without word boundaries.
        from dispatcharr_ranked_matchups import plugin as plugin_mod
        rank_chd = plugin_mod._stream_quality_rank("CHANNELCHD")
        rank_explicit_hd = plugin_mod._stream_quality_rank("Sport HD")
        assert rank_chd != rank_explicit_hd
        assert rank_chd == plugin_mod._QUALITY_RANK_UNKNOWN

    def test_unknown_sorts_between_hd_and_sd(self, plugin):
        # No quality marker → unknown bucket. We don't want unknowns sorting
        # last (they may actually be high-quality), so they sit between HD
        # and SD.
        assert plugin._stream_quality_rank("Sport HD") < plugin._stream_quality_rank("Sport")
        assert plugin._stream_quality_rank("Sport") < plugin._stream_quality_rank("Sport SD")

    def test_empty_string(self, plugin):
        assert plugin._stream_quality_rank("") == plugin._QUALITY_RANK_UNKNOWN


class TestStreamSortKey:
    """Composite sort key trusts ffprobe data over name keywords. A stream
    that the prober has confirmed is 1080p must beat one that's only
    self-described as UHD in its name (since names lie). A stream with a
    failed probe (0x0 resolution) must sort last regardless of name."""

    def test_valid_probe_beats_name_keyword(self, plugin):
        # Probed 720p vs name-only "Sport UHD": probed wins.
        probed_720 = plugin._stream_sort_key(
            {"width": 1280, "height": 720, "resolution": "1280x720"},
            "ESPN",
        )
        name_uhd = plugin._stream_sort_key({}, "Sport UHD")
        assert probed_720 < name_uhd

    def test_higher_resolution_sorts_first(self, plugin):
        a = plugin._stream_sort_key({"width": 1920, "height": 1080}, "")
        b = plugin._stream_sort_key({"width": 1280, "height": 720}, "")
        assert a < b

    def test_higher_bitrate_breaks_ties(self, plugin):
        # Same height, different bitrate → higher bitrate wins.
        a = plugin._stream_sort_key(
            {"width": 1920, "height": 1080, "ffmpeg_output_bitrate": 8000.0}, "",
        )
        b = plugin._stream_sort_key(
            {"width": 1920, "height": 1080, "ffmpeg_output_bitrate": 3000.0}, "",
        )
        assert a < b

    def test_failed_probe_sorts_last(self, plugin):
        # 0x0 resolution → tier 2 (last).
        failed = plugin._stream_sort_key(
            {"width": 0, "height": 0, "resolution": "0x0"}, "Sport UHD",
        )
        valid = plugin._stream_sort_key({"width": 1920, "height": 1080}, "ESPN")
        no_probe = plugin._stream_sort_key({}, "ESPN")
        assert failed > valid
        assert failed > no_probe

    def test_no_probe_uses_name_keyword(self, plugin):
        # Without probe data, falls back to keyword bucket.
        a = plugin._stream_sort_key({}, "Sport FHD")
        b = plugin._stream_sort_key({}, "Sport HD")
        assert a < b

    def test_no_probe_unknown_keyword(self, plugin):
        no_probe_unknown = plugin._stream_sort_key({}, "Random Channel")
        valid = plugin._stream_sort_key({"width": 1280, "height": 720}, "")
        # Probed beats unknown-keyword no-probe.
        assert valid < no_probe_unknown

    def test_realistic_5_stream_ordering(self, plugin):
        # Reproduces the live ch 5906 inventory:
        #   EPL 07ⓧ probed 720p 4698kbps
        #   EPL01 probed 1080p 4891kbps
        #   USA Soccer01 never probed
        #   AU STAN 01 / 02 probed 0x0 (dead)
        epl07 = plugin._stream_sort_key(
            {"width": 1280, "height": 720, "ffmpeg_output_bitrate": 4698.3},
            "EPL 07ⓧ",
        )
        epl01 = plugin._stream_sort_key(
            {"width": 1920, "height": 1080, "ffmpeg_output_bitrate": 4891.1},
            "EPL01",
        )
        usa = plugin._stream_sort_key({}, "USA Soccer01")
        au_stan = plugin._stream_sort_key(
            {"width": 0, "height": 0, "resolution": "0x0"}, "AU (STAN 01)",
        )
        ordering = sorted([
            ("EPL 07ⓧ", epl07),
            ("EPL01", epl01),
            ("USA Soccer01", usa),
            ("AU STAN", au_stan),
        ], key=lambda x: x[1])
        # EPL01 (1080p) beats EPL 07ⓧ (720p) beats unprobed beats failed.
        assert [n for n, _ in ordering] == ["EPL01", "EPL 07ⓧ", "USA Soccer01", "AU STAN"]


class TestEpgSourceConfig:
    """Regression: source_type='dummy' triggers Dispatcharr's joke-filler EPG
    overlay (Rush Hour, What's For Dinner?, etc.) on top of our real
    ProgramData. The constants must NEVER drift back to dummy. See
    EPGGridAPIView in apps/epg/api_views.py: it filters on
    epg_data__epg_source__source_type='dummy' to decide which channels need
    on-the-fly placeholder text generation."""

    def test_source_type_is_not_dummy(self, plugin):
        assert plugin.EPG_SOURCE_TYPE != "dummy"

    def test_source_type_is_xmltv(self, plugin):
        # We're producing XMLTV-equivalent program data directly via ORM.
        assert plugin.EPG_SOURCE_TYPE == "xmltv"

    def test_source_is_inactive(self, plugin):
        # is_active=False so the EPG refresh task skips us: we have no URL
        # to fetch, and we write ProgramData ourselves on apply.
        assert plugin.EPG_SOURCE_IS_ACTIVE is False


class TestPluginKey:
    """PLUGIN_KEY must equal the folder name normalized exactly the way
    Dispatcharr's apps/plugins/loader.py derives keys (lowercase,
    spaces->underscores). Anything else and PluginConfig DB lookups,
    REST routes, and the Plugins-page card all miss. The scheduler
    thread runs but the settings dict is always empty.

    This caught a real regression: PLUGIN_KEY = __package__ resolved to
    the loader's wrapper namespace (_dispatcharr_plugin_<key>) instead
    of the folder name, leaving the auto-refresh idle for 18 days."""

    def test_plugin_key_matches_folder_name(self, plugin):
        # The folder name on disk IS the canonical key Dispatcharr uses.
        # Read it the same way the loader does, then assert equality.
        import os
        expected = os.path.basename(os.path.dirname(os.path.abspath(plugin.__file__))).replace(" ", "_").lower()
        assert plugin.PLUGIN_KEY == expected

    def test_plugin_key_is_canonical_string(self, plugin):
        # The package ships under this exact folder name. If anything
        # renames the folder, the test should fail loudly until both
        # this assertion and the folder name agree again.
        assert plugin.PLUGIN_KEY == "dispatcharr_ranked_matchups"

    def test_plugin_key_not_loader_wrapper(self, plugin):
        # The exact bug the comment in plugin.py warns about: don't
        # accidentally derive PLUGIN_KEY from __package__, which would
        # return the loader's internal wrapper namespace.
        assert not plugin.PLUGIN_KEY.startswith("_dispatcharr_plugin_")

    def test_source_does_not_reintroduce_package_derivation(self, plugin):
        # Source-introspection regression guard. The original bug shape
        # was `PLUGIN_KEY = __package__ or "..."`. The three assertions
        # above can't catch a re-introduction of that pattern because
        # pytest's conftest stubs the package name to the folder name,
        # so __package__ accidentally resolves to the right string in
        # tests. Under Dispatcharr's real loader, __package__ resolves
        # to the wrapper namespace and the bug bites.
        #
        # This test reads plugin.py source directly and refuses the
        # exact failing pattern. Format-fragile by design: if the line
        # is reflowed across lines, the assertion needs updating:
        # which is a feature, not a bug. Forces a re-think.
        src = open(plugin.__file__).read()
        assert "PLUGIN_KEY = __package__" not in src, (
            "PLUGIN_KEY must derive from the folder name, not __package__. "
            "See the load-bearing comment above the PLUGIN_KEY assignment "
            "in plugin.py for why."
        )
        # v3 supplies the canonical key; storage falls back to the install
        # folder on legacy hosts and forwards the key to subprocesses.
        assert "PLUGIN_KEY = storage.plugin_key()" in src

    def test_derivation_ignores_package_namespace(self, tmp_path):
        # The actual bug had nothing to do with the folder name being
        # right or wrong; it had to do with __package__ resolving to
        # Dispatcharr's wrapper namespace at runtime. In pytest's
        # importlib setup, __package__ is the conftest stub, which is
        # already correct by accident: so the other PLUGIN_KEY tests
        # would have passed even on the broken `PLUGIN_KEY = __package__`
        # code. This test reproduces the loader-wrap scenario directly:
        # write a tiny plugin.py-equivalent into tmp_path with the
        # CORRECT derivation, register it under the buggy wrapper-style
        # __package__ name, and assert the derivation ignores
        # __package__ and reads the folder instead.
        import importlib.util
        import sys

        plugin_dir = tmp_path / "dispatcharr_ranked_matchups"
        plugin_dir.mkdir()
        (plugin_dir / "__init__.py").write_text("")
        (plugin_dir / "tiny_plugin.py").write_text(
            "import os\n"
            "PLUGIN_DIR = os.path.dirname(os.path.abspath(__file__))\n"
            "PLUGIN_KEY = os.path.basename(PLUGIN_DIR).replace(' ', '_').lower()\n"
        )
        # Stub the package under the WRONG (loader-wrapped) name to
        # poison __package__. If the derivation used __package__, the
        # resulting PLUGIN_KEY would be the wrapper string and the
        # assertion below would fail.
        wrapper_name = "_dispatcharr_plugin_dispatcharr_ranked_matchups"
        spec = importlib.util.spec_from_file_location(
            f"{wrapper_name}.tiny_plugin",
            str(plugin_dir / "tiny_plugin.py"),
            submodule_search_locations=[str(plugin_dir)],
        )
        # Pre-register a fake parent package so the relative import
        # machinery is happy.
        import types
        fake_parent = types.ModuleType(wrapper_name)
        fake_parent.__path__ = [str(plugin_dir)]
        sys.modules[wrapper_name] = fake_parent
        try:
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            # The fix: PLUGIN_KEY comes from the folder, not __package__.
            assert mod.PLUGIN_KEY == "dispatcharr_ranked_matchups"
            # Decoupling check: __package__ is the wrapper-shaped string
            # the loader produces in prod, and PLUGIN_KEY ignores it.
            # If derivation slipped back to `__package__ or "..."`, this
            # assertion would fail because the two would equal.
            assert mod.PLUGIN_KEY != mod.__package__
            assert mod.__package__.startswith("_dispatcharr_plugin_")
        finally:
            sys.modules.pop(wrapper_name, None)


class TestOwnedTvgIdQ:
    """The ownership helper covers both the current TVG_ID_PREFIX scheme
    AND legacy tvg_id values from earlier plugin versions. A prefix-only
    check misses legacy-shaped rows on a target-group rename, leaving
    orphan EPGSources visible in the UI with status='error'.

    The function builds Django Q objects with lazy import (do NOT
    hoist `from django.db.models import Q` to module level: the test
    suite relies on plugin.py keeping Django imports inside function
    bodies; see tests/conftest.py)."""

    def _q_to_dict(self, q):
        """Walk a Q tree into a comparable dict. Q nodes have .connector
        ('AND'/'OR') and .children (list of (lookup, value) tuples or
        nested Q objects)."""
        from django.db.models import Q
        if isinstance(q, Q):
            return {
                "connector": q.connector,
                "children": [self._q_to_dict(c) for c in q.children],
            }
        return q  # leaf: (lookup, value) tuple

    def test_returns_a_q_object(self, plugin):
        from django.db.models import Q
        q = plugin._owned_tvg_id_q()
        assert isinstance(q, Q)

    def test_or_connector_at_top(self, plugin):
        # Top-level Q must OR the prefix-startswith branch with the
        # legacy-marker branch. AND would be a bug (no row could match
        # both at once).
        q = plugin._owned_tvg_id_q()
        assert q.connector == "OR"

    def test_includes_current_prefix_lookup(self, plugin):
        # The prefix branch must use tvg_id__startswith against
        # TVG_ID_PREFIX. If the lookup type ever changes (e.g. iexact),
        # cleanup will silently miss rows.
        shape = self._q_to_dict(plugin._owned_tvg_id_q())
        leaves = self._all_leaves(shape)
        assert ("tvg_id__startswith", plugin.TVG_ID_PREFIX) in leaves

    def test_includes_all_legacy_markers(self, plugin):
        # The legacy branch must use tvg_id__in against the full marker
        # tuple. Single-value lookups would only catch one historical
        # scheme; tuple-in catches every appended marker.
        shape = self._q_to_dict(plugin._owned_tvg_id_q())
        leaves = self._all_leaves(shape)
        assert ("tvg_id__in", plugin._OWNED_TVG_ID_LEGACY_MARKERS) in leaves

    def test_field_prefix_prepends_lookup_path(self, plugin):
        # For joined queries from EPGSource ('epgs__') or ChannelGroup
        # ('channels__'), the helper must rewrite both lookups to walk
        # the relation. If prefix application is incomplete, half the
        # check looks at the wrong table.
        shape = self._q_to_dict(plugin._owned_tvg_id_q("epgs__"))
        leaves = self._all_leaves(shape)
        assert ("epgs__tvg_id__startswith", plugin.TVG_ID_PREFIX) in leaves
        assert ("epgs__tvg_id__in", plugin._OWNED_TVG_ID_LEGACY_MARKERS) in leaves

    def test_empty_field_prefix_is_default(self, plugin):
        # The default empty prefix must not introduce a leading
        # underscore or other accidental prefix character.
        shape = self._q_to_dict(plugin._owned_tvg_id_q())
        leaves = self._all_leaves(shape)
        for lookup, _ in leaves:
            assert not lookup.startswith("_")
            assert lookup.startswith("tvg_id")

    def test_legacy_markers_tuple_is_immutable(self, plugin):
        # Tuple, not list. A mutable default would let any caller
        # silently extend the markers list across the whole process.
        assert isinstance(plugin._OWNED_TVG_ID_LEGACY_MARKERS, tuple)

    def test_legacy_markers_contains_known_history(self, plugin):
        # 'dummy_top_matchups' is the documented legacy marker from
        # earlier plugin versions. The comment in plugin.py says
        # never remove entries from this tuple; this test enforces that.
        assert "dummy_top_matchups" in plugin._OWNED_TVG_ID_LEGACY_MARKERS

    def _all_leaves(self, shape):
        """Flatten a nested Q-shape dict into a list of leaf
        (lookup, value) tuples regardless of OR/AND nesting depth."""
        if isinstance(shape, dict):
            out = []
            for child in shape["children"]:
                out.extend(self._all_leaves(child))
            return out
        return [shape]


class TestBuildDescription:
    """_build_description is the sole production EPG-description renderer
    after the build_why_text deletion (PR #42, issue #15). It's a pure
    function (Dict + str + bool → str), so we can pin every output block
    here without touching Django.

    Six blocks, joined by blank lines:
      1. Placeholder note (when placeholder=True).
      2. Headline: "A/An {tagline}: {spread_desc}." (each piece optional).
      3. Matchday + league boundary summary.
      4. Favorite-impact narratives.
      5. Favorite-is-playing line ("X is your favorite." / "Your favorites: ...").
      6. Source channel line ("Source: ...").
    """

    @staticmethod
    def _g(**overrides):
        """Build a minimal game dict. Pass keyword overrides to add
        specific cache fields per test."""
        g = {}
        g.update(overrides)
        return g

    # ---------- block 1: placeholder ----------

    def test_empty_input_returns_empty_string(self, plugin):
        # No tagline, no placeholder, no extra fields → no sections.
        assert plugin._build_description(self._g(), "", False) == ""

    def test_placeholder_note_appears_first(self, plugin):
        out = plugin._build_description(self._g(), "", placeholder=True)
        # Leading underscore = markdown italic: the renderer relies on
        # the placeholder note being italic, not plain text.
        assert out.startswith("_Channel match pending")
        assert "next refresh" in out

    def test_placeholder_false_omits_note(self, plugin):
        out = plugin._build_description(self._g(), "title race", placeholder=False)
        assert "Channel match pending" not in out

    # ---------- block 2: headline ----------

    def test_headline_with_consonant_tagline_uses_A(self, plugin):
        out = plugin._build_description(self._g(), "title race", False)
        assert out.startswith("A title race.")

    def test_headline_with_vowel_tagline_uses_An(self, plugin):
        # All five vowels.
        for vowel_tagline in ["a-game decider", "elite matchup",
                              "in-form clash", "opener", "underdog story"]:
            out = plugin._build_description(self._g(), vowel_tagline, False)
            assert out.startswith(f"An {vowel_tagline}.")

    def test_headline_vowel_check_is_case_insensitive(self, plugin):
        # "Elite" must read as vowel-starting just like "elite".
        out = plugin._build_description(self._g(), "Elite matchup", False)
        assert out.startswith("An Elite matchup.")

    def test_no_tagline_skips_headline(self, plugin):
        # Empty tagline + no spread = no headline section at all.
        out = plugin._build_description(self._g(), "", False)
        assert "A " not in out and "An " not in out

    def test_headline_with_closeness_toss_up(self, plugin):
        # closeness >= 0.7 → "toss-up". Em-dash separates the two parts.
        out = plugin._build_description(self._g(closeness=0.8), "title race", False)
        assert "A title race: toss-up." in out

    def test_headline_with_only_spread_no_tagline(self, plugin):
        # spread alone (no tagline) still produces a headline line
        # because the spread descriptor is part of the headline block.
        out = plugin._build_description(self._g(spread=2.0), "", False)
        assert "toss-up." in out
        assert not out.startswith("A ")  # no article without a tagline

    def test_headline_terminates_with_period(self, plugin):
        out = plugin._build_description(self._g(), "title race", False)
        # The period is intentional: without it, EPG clients sometimes
        # run the headline into the following block.
        assert out.split("\n\n", 1)[0].endswith(".")

    # ---------- block 2b: playoff series state ----------

    def test_series_phase_and_record_render(self, plugin):
        # Game 1 of a tied series: the canonical bug case. The description must
        # say "Game 1 of 7" and "Series tied", NEVER imply elimination.
        g = self._g(
            home="Carolina Hurricanes",
            away="Vegas Golden Knights",
            extra={"series": {
                "title": "Stanley Cup Final", "game_number": 1, "best_of": 7,
                "home_wins": 0, "away_wins": 0, "results": [],
            }},
        )
        out = plugin._build_description(g, "", False)
        assert "Stanley Cup Final, Game 1 of 7." in out
        assert "Series tied 0-0." in out
        assert "elimination" not in out.lower()

    def test_series_recap_line_renders(self, plugin):
        g = self._g(
            home="Carolina Hurricanes",
            away="Vegas Golden Knights",
            extra={"series": {
                "title": "Stanley Cup Final", "game_number": 3, "best_of": 7,
                "home_wins": 1, "away_wins": 1,
                "results": [
                    {"game_number": 1, "home": "Carolina Hurricanes",
                     "away": "Vegas Golden Knights", "home_goals": 3,
                     "away_goals": 2, "ot": False},
                    {"game_number": 2, "home": "Carolina Hurricanes",
                     "away": "Vegas Golden Knights", "home_goals": 1,
                     "away_goals": 2, "ot": True},
                ],
            }},
        )
        out = plugin._build_description(g, "", False)
        assert "Game 3 of 7." in out
        assert "Game 1: Carolina Hurricanes 3, Vegas Golden Knights 2" in out
        assert "(OT)" in out

    def test_no_series_key_renders_no_series_block(self, plugin):
        # League fixtures (no extra["series"]) must be unaffected.
        out = plugin._build_description(self._g(extra={"matchday": 7, "matchdays_total": 38}), "", False)
        assert "of 7." not in out
        assert "Series" not in out

    # ---------- block 2c: group-stage state ----------

    @staticmethod
    def _group_stage_extra():
        return {
            "fd_competition_code": "WC_GS",
            "matchday": 2,
            "group_stage": {
                "tournament": "FIFA World Cup",
                "group": "C",
                "matchday": 2,
                "matchdays_total": 3,
                "standings": [
                    {"position": 1, "name": "Argentina", "played": 1,
                     "points": 3, "goal_difference": 1},
                    {"position": 2, "name": "Mexico", "played": 1,
                     "points": 1, "goal_difference": 0},
                ],
                "results": [
                    {"home": "Argentina", "away": "Saudi Arabia",
                     "home_goals": 2, "away_goals": 1},
                ],
                "advance": "The top 2 teams in each group advance, plus the "
                           "8 best third-placed teams across all groups.",
            },
        }

    def test_group_stage_round_standings_results_advance_render(self, plugin):
        # The "shock opening loss" fix: a group game's description must carry
        # the real round, table, results, and advance rule, NEVER invent them.
        g = self._g(home="Argentina", away="Mexico",
                    extra=self._group_stage_extra())
        out = plugin._build_description(g, "", False)
        assert "FIFA World Cup Group C, Matchday 2 of 3." in out
        assert "#1 Argentina - 3 pts, 1 played, +1 GD" in out
        assert "Argentina 2-1 Saudi Arabia" in out
        assert "The top 2 teams in each group advance" in out

    def test_group_stage_does_not_double_render_matchday(self, plugin):
        # group_phase owns the matchday line; block 3's generic matchday
        # (WC_GS league ctx supplies matchdays_total=3) must not repeat it.
        g = self._g(home="Argentina", away="Mexico",
                    extra=self._group_stage_extra())
        out = plugin._build_description(g, "", False)
        assert out.count("Matchday 2 of 3") == 1

    def test_no_group_stage_key_renders_no_group_block(self, plugin):
        out = plugin._build_description(
            self._g(extra={"matchday": 7, "matchdays_total": 38}), "", False)
        assert "Group" not in out
        assert "advance" not in out.lower()

    # ---------- block 3: matchday + league boundary ----------

    def test_matchday_line_uses_explicit_totals(self, plugin):
        g = self._g(extra={"matchday": 7, "matchdays_total": 38})
        out = plugin._build_description(g, "", False)
        assert "31 matchdays left after this one." in out

    def test_matchday_line_falls_back_to_league_ctx_total(self, plugin):
        # When `matchdays_total` isn't in extra but fd_competition_code
        # resolves to a LEAGUE_CONTEXTS entry with a known total, that
        # total fills in. PL is 38.
        g = self._g(extra={"matchday": 5, "fd_competition_code": "PL"})
        out = plugin._build_description(g, "", False)
        assert "33 matchdays left after this one." in out

    def test_league_boundary_summary_appears(self, plugin):
        # PL's boundary_summary is the threshold mnemonic users see.
        g = self._g(extra={"fd_competition_code": "PL"})
        out = plugin._build_description(g, "", False)
        # Boundary summary content comes from LEAGUE_CONTEXTS["PL"]
        # ("Top 4 → UCL · 5-7 → Europa · bottom 3 → relegation").
        assert "Champions League places" in out and "goes down" in out

    @pytest.mark.parametrize("code", ["NHL", "NFL", "NCAA_MSOC", "CFB", "MLB"])
    def test_non_league_formats_never_show_the_arrow_legend(self, plugin, code):
        # #317: the raw "95+ pts → playoff bubble · ..." legend reached viewers
        # for every points- and win-count league. Fail on the instrument too:
        # each code must really be a shipped non-league context with a legend.
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        ctx = LEAGUE_CONTEXTS[code]
        assert ctx.format != "league" and "→" in ctx.boundary_summary
        out = plugin._build_description(self._g(extra={"fd_competition_code": code}), "", False)
        assert "→" not in out and ctx.boundary_summary not in out

    def test_matchday_without_total_omits_line(self, plugin):
        # If neither extra.matchdays_total nor league_ctx.matchdays_total
        # are available, no matchday line is emitted (we don't want
        # "Matchday 7" floating without context).
        g = self._g(extra={"matchday": 7})
        out = plugin._build_description(g, "", False)
        assert "Matchday 7" not in out

    # ---------- block 4: impact narratives ----------

    def test_impact_narratives_in_extra(self, plugin):
        g = self._g(extra={"impact_narratives": [
            "City fans: every dropped point closes the title race.",
            "Arsenal supporters: this is a four-point swing.",
        ]})
        out = plugin._build_description(g, "", False)
        assert "every dropped point" in out
        assert "four-point swing" in out

    def test_impact_narratives_top_level_fallback(self, plugin):
        # Older cache entries kept narratives at the top level; the
        # fallback path keeps them rendering.
        g = self._g(impact_narratives=["Top-level narrative."])
        out = plugin._build_description(g, "", False)
        assert "Top-level narrative." in out

    def test_extra_narratives_win_over_top_level(self, plugin):
        # When both are present, the canonical (extra) location wins.
        # Top-level fallback exists only for old-shape cache files.
        g = self._g(
            extra={"impact_narratives": ["From extra."]},
            impact_narratives=["From top level."],
        )
        out = plugin._build_description(g, "", False)
        assert "From extra." in out
        assert "From top level." not in out

    def test_empty_narratives_list_omits_section(self, plugin):
        g = self._g(extra={"impact_narratives": []})
        out = plugin._build_description(g, "title race", False)
        # Only the headline survives.
        assert out == "A title race."

    # ---------- block 5: favorite-is-playing ----------

    def test_single_favorite_singular_form(self, plugin):
        g = self._g(favorites_matched=["Wrexham"])
        out = plugin._build_description(g, "", False)
        assert "Wrexham is your favorite." in out

    def test_multiple_favorites_plural_form(self, plugin):
        g = self._g(favorites_matched=["Wrexham", "Barcelona"])
        out = plugin._build_description(g, "", False)
        assert "Your favorites: Wrexham, Barcelona." in out
        # Singular form must NOT appear when there are multiple.
        assert "is your favorite" not in out

    def test_no_favorites_omits_line(self, plugin):
        g = self._g(favorites_matched=[])
        out = plugin._build_description(g, "title race", False)
        assert "favorite" not in out

    # ---------- block 6: source channel ----------

    def test_source_channel_line(self, plugin):
        g = self._g(channel_name_current="ESPN")
        out = plugin._build_description(g, "", False)
        assert "Source: ESPN." in out

    def test_no_source_channel_omits_line(self, plugin):
        g = self._g()
        out = plugin._build_description(g, "", False)
        assert "Source:" not in out

    # ---------- structure: ordering + separator ----------

    def test_blocks_are_separated_by_blank_lines(self, plugin):
        # Every present block is joined by `\n\n` (a blank line between
        # them so EPG clients render paragraph breaks). With three
        # blocks present we expect exactly two blank-line separators.
        g = self._g(
            extra={"matchday": 7, "matchdays_total": 38},
            favorites_matched=["Wrexham"],
        )
        out = plugin._build_description(g, "title race", False)
        # 3 sections (headline, matchday, favorite) → 2 separators.
        assert out.count("\n\n") == 2

    def test_all_six_blocks_in_documented_order(self, plugin):
        # Build a game that exercises every block, then assert each
        # marker substring appears in the order the docstring says.
        g = self._g(
            extra={
                "matchday": 5,
                "matchdays_total": 38,
                "impact_narratives": ["Impact narrative here."],
                "fd_competition_code": "PL",
            },
            closeness=0.8,
            favorites_matched=["Wrexham"],
            channel_name_current="ESPN",
        )
        out = plugin._build_description(g, "title race", placeholder=True)
        # Use .find() to pin order: earlier marker must have lower index.
        pos_placeholder = out.find("Channel match pending")
        pos_headline = out.find("A title race")
        # The matchday block now reports what is LEFT, in prose.
        pos_matchday = out.find("matchdays left after this one")
        pos_narrative = out.find("Impact narrative here.")
        pos_favorite = out.find("is your favorite")
        pos_source = out.find("Source: ESPN")
        # All blocks present.
        positions = [pos_placeholder, pos_headline, pos_matchday,
                     pos_narrative, pos_favorite, pos_source]
        assert all(p >= 0 for p in positions), f"missing block: {positions}"
        # Strict order.
        assert positions == sorted(positions)


# ---------- #49: polished EPG program titles + past slot ----------


class TestFormatMatchup:
    def test_basic_pair(self, plugin):
        assert plugin._format_matchup("Auburn", "Vanderbilt") == "Auburn vs Vanderbilt"

    def test_no_star_prefix(self, plugin):
        # The matchup string explicitly omits the ★ score prefix that the
        # channel name carries: the EPG title should read like a real
        # program guide entry, not a debug breadcrumb.
        result = plugin._format_matchup("Auburn", "Vanderbilt")
        assert "★" not in result
        assert "vs" in result


class TestBuildProgramTitle:
    def test_upcoming_with_kickoff(self, plugin):
        title = plugin._build_program_title(
            "upcoming", "Auburn vs Vanderbilt", "Fri 7:30 PM EDT",
        )
        assert title == "Upcoming: Auburn vs Vanderbilt, Fri 7:30 PM EDT"

    def test_upcoming_without_kickoff_omits_separator(self, plugin):
        # Empty kickoff_local string falls back to just the matchup:
        # no trailing comma.
        title = plugin._build_program_title("upcoming", "Auburn vs Vanderbilt", "")
        assert title == "Upcoming: Auburn vs Vanderbilt"

    def test_live_marker(self, plugin):
        title = plugin._build_program_title("live", "Auburn vs Vanderbilt", "ignored")
        # Unicode "ᴸᶦᵛᵉ" superscript marker matches the broadcast EPG
        # convention. Modern EPG clients (TiviMate, Plex, Jellyfin) all
        # render this glyph correctly.
        assert title == "Auburn vs Vanderbilt ᴸᶦᵛᵉ"

    def test_past_prefix(self, plugin):
        title = plugin._build_program_title("past", "Auburn vs Vanderbilt", "ignored")
        assert title == "Past: Auburn vs Vanderbilt"

    def test_unknown_state_raises(self, plugin):
        import pytest
        with pytest.raises(ValueError):
            plugin._build_program_title("inplay", "Auburn vs Vanderbilt", "")

    def test_truncation_at_255_chars(self, plugin):
        # ProgramData.title is varchar(255): anything longer gets
        # truncated with ellipsis. The Upcoming prefix + matchup + a
        # very long team name combo must not blow the column.
        long_team = "A" * 300
        title = plugin._build_program_title("upcoming", f"{long_team} vs B", "")
        assert len(title) == 255
        assert title.endswith("...")


class TestComputePastSlotEnd:
    def test_uses_next_scheduled_fire_time(self, plugin):
        from datetime import datetime, timezone
        # Game ends Friday 22:00 UTC = Friday 18:00 ET.
        prog_end = datetime(2026, 6, 13, 22, 0, tzinfo=timezone.utc)
        settings = {
            "auto_refresh_enabled": True,
            "local_timezone": "America/New_York",
            # Refreshes at 04:00, 10:00, 16:00, 22:00 ET.
            "scheduled_times": "0400,1000,1600,2200",
        }
        past_end = plugin._compute_past_slot_end(prog_end, settings)
        # Next fire after 18:00 ET is 22:00 ET same day = 02:00 UTC next day.
        assert past_end == datetime(2026, 6, 14, 2, 0, tzinfo=timezone.utc)

    def test_falls_back_to_12h_when_auto_refresh_disabled(self, plugin):
        from datetime import datetime, timezone, timedelta
        prog_end = datetime(2026, 6, 13, 22, 0, tzinfo=timezone.utc)
        settings = {
            "auto_refresh_enabled": False,
            "scheduled_times": "0400,1000,1600,2200",
        }
        past_end = plugin._compute_past_slot_end(prog_end, settings)
        assert past_end == prog_end + timedelta(hours=12)

    def test_falls_back_to_12h_when_no_scheduled_times(self, plugin):
        from datetime import datetime, timezone, timedelta
        prog_end = datetime(2026, 6, 13, 22, 0, tzinfo=timezone.utc)
        settings = {
            "auto_refresh_enabled": True,
            "local_timezone": "America/New_York",
            "scheduled_times": "",
        }
        past_end = plugin._compute_past_slot_end(prog_end, settings)
        assert past_end == prog_end + timedelta(hours=12)

    def test_falls_back_to_12h_when_scheduled_times_malformed(self, plugin):
        # All-garbage scheduled_times → empty list → fallback.
        from datetime import datetime, timezone, timedelta
        prog_end = datetime(2026, 6, 13, 22, 0, tzinfo=timezone.utc)
        settings = {
            "auto_refresh_enabled": True,
            "local_timezone": "America/New_York",
            "scheduled_times": "abcd,9999,nope",
        }
        past_end = plugin._compute_past_slot_end(prog_end, settings)
        assert past_end == prog_end + timedelta(hours=12)

    def test_naive_prog_end_is_normalized_to_utc(self, plugin):
        # Defensive: caller passes a naive datetime → we attach UTC
        # rather than raise. Naive datetimes round-trip through some
        # pickling paths in older cache files.
        from datetime import datetime, timedelta
        prog_end_naive = datetime(2026, 6, 13, 22, 0)
        settings = {"auto_refresh_enabled": False}
        past_end = plugin._compute_past_slot_end(prog_end_naive, settings)
        # Should be 12h later, tz-aware.
        assert past_end.tzinfo is not None
        # Verify the result is exactly prog_end + 12h interpreted as UTC.
        from datetime import timezone
        expected = datetime(2026, 6, 13, 22, 0, tzinfo=timezone.utc) + timedelta(hours=12)
        assert past_end == expected

    def test_returns_utc_aware_datetime(self, plugin):
        # ProgramData.end_time stores UTC; the helper must return a
        # tz-aware datetime in UTC even when the next-fire calculation
        # ran in a non-UTC local tz.
        from datetime import datetime, timezone
        prog_end = datetime(2026, 6, 13, 22, 0, tzinfo=timezone.utc)
        settings = {
            "auto_refresh_enabled": True,
            "local_timezone": "America/New_York",
            "scheduled_times": "0400,1000,1600,2200",
        }
        past_end = plugin._compute_past_slot_end(prog_end, settings)
        assert past_end.tzinfo is not None
        assert past_end.utcoffset().total_seconds() == 0


class TestBuildSourcesBoxingGate:
    """_build_sources wires the boxing source: gated on enable_boxing AND a
    resolved Boxing Data API key (ESPN has no boxing feed, so unlike the ESPN
    field events boxing REQUIRES a key). Enabled-without-key must be a no-op,
    not a crash, mirroring the CFBD/FD-keyed sources."""

    def _boxing(self, plugin, settings):
        from dispatcharr_ranked_matchups.sources.boxing import BoxingSource
        return [s for s in plugin._build_sources(settings) if isinstance(s, BoxingSource)]

    def test_enabled_with_key_adds_source(self, plugin):
        srcs = self._boxing(plugin, {
            "enable_boxing": True,
            "boxing_data_api_key": "test-key",
        })
        assert len(srcs) == 1
        assert srcs[0].api_key == "test-key"

    def test_enabled_without_key_is_noop(self, plugin):
        # No key -> no source (and a warning), never a crash.
        assert self._boxing(plugin, {"enable_boxing": True}) == []

    def test_disabled_adds_nothing(self, plugin):
        assert self._boxing(plugin, {
            "enable_boxing": False,
            "boxing_data_api_key": "test-key",
        }) == []


class TestEpgMatchWindow:
    """#4: per-sport match-window override. Soccer uses (5, 2.5) to avoid
    false-positives on pre-game preview programs; NCAAF / NFL keep
    (30, 4) for long pre-game shows + OT."""

    def test_default_window_for_unknown_sport(self, plugin):
        pre, post = plugin._epg_match_window("UNKNOWN")
        assert pre == plugin.EPG_PRE_MIN
        assert post == plugin.EPG_POST_HOURS

    def test_default_window_for_none(self, plugin):
        pre, post = plugin._epg_match_window(None)
        assert pre == plugin.EPG_PRE_MIN
        assert post == plugin.EPG_POST_HOURS

    def test_soccer_leagues_tight_window(self, plugin):
        for prefix in ("EPL", "EFL", "UCL", "BL1", "LaLiga", "SerieA",
                       "Ligue1", "WC", "EURO", "MLS", "NWSL", "LigaMX"):
            pre, post = plugin._epg_match_window(prefix)
            assert pre == 5, f"{prefix} should use tight pre-window of 5 min"
            assert post == 2.5, f"{prefix} should use 2.5h post-window"

    def test_ncaaf_keeps_default(self, plugin):
        # NCAAF needs the long pre-show + OT window.
        pre, post = plugin._epg_match_window("CFB")
        assert pre == 30
        assert post == 4

    def test_boxing_wide_window(self, plugin):
        # Boxing (BOX) uses a WIDE window: the Boxing Data API's start times are
        # unreliable (date-only T00:00:00 placeholders + naive datetimes), so a
        # +/- ~1 day window absorbs the offset; the event-name keyword filter,
        # not the clock, is the discriminator for a rare, name-unique card.
        pre, post = plugin._epg_match_window("BOX")
        assert pre == 12 * 60
        assert post == 24.0


class TestCurationPresets:
    def test_manual_preset_uses_individual_weights(self, plugin):
        settings = {
            "curation_preset": "manual",
            "weight_rank": 99.0, "weight_favorite": 99.0,
        }
        w = plugin._build_weights(settings)
        assert w.rank == 99.0
        assert w.favorite == 99.0

    def test_manual_preset_default_when_setting_blank(self, plugin):
        # No curation_preset key at all → manual path.
        w = plugin._build_weights({"weight_rank": 99.0})
        assert w.rank == 99.0

    def test_high_curation_preset_overrides_individuals(self, plugin):
        # Even with manual weights set, preset values win.
        w = plugin._build_weights({
            "curation_preset": "high_curation",
            "weight_rank": 99.0, "weight_favorite": 99.0,
        })
        assert w.rank == 1.5
        assert w.favorite == 4.0

    def test_balanced_preset_matches_default_weights(self, plugin):
        # Balanced preset == scoring.Weights() defaults: DRY check that
        # prevents the preset drifting silently as defaults change.
        from dispatcharr_ranked_matchups.scoring import Weights
        d = Weights()
        w = plugin._build_weights({"curation_preset": "balanced"})
        assert w.rank == d.rank
        assert w.spread == d.spread
        assert w.favorite == d.favorite
        assert w.rivalry == d.rivalry
        assert w.tournament == d.tournament
        assert w.narrative == d.narrative
        assert w.importance == d.importance

    def test_high_coverage_preset_lower_rank_higher_favorite(self, plugin):
        w = plugin._build_weights({"curation_preset": "high_coverage"})
        assert w.rank == 0.7
        assert w.favorite == 8.0

    def test_unknown_preset_falls_back_to_manual(self, plugin):
        # Defensive: unrecognized preset name shouldn't crash, just use individuals.
        w = plugin._build_weights({
            "curation_preset": "best_in_show_only",
            "weight_rank": 42.0,
        })
        assert w.rank == 42.0

    def test_case_insensitive_preset_name(self, plugin):
        w = plugin._build_weights({"curation_preset": "HIGH_CURATION"})
        assert w.rank == 1.5

    # ---------- max_games resolution ----------

    def test_resolve_max_games_manual_reads_setting(self, plugin):
        assert plugin._resolve_max_games({
            "curation_preset": "manual", "max_games": 7,
        }) == 7

    def test_resolve_max_games_preset_wins(self, plugin):
        # User set max_games=999 but picked high_curation: preset wins.
        assert plugin._resolve_max_games({
            "curation_preset": "high_curation", "max_games": 999,
        }) == 10
        assert plugin._resolve_max_games({"curation_preset": "balanced"}) == 25
        assert plugin._resolve_max_games({"curation_preset": "high_coverage"}) == 50

    def test_resolve_max_games_default(self, plugin):
        # No setting at all → default 25.
        assert plugin._resolve_max_games({}) == 25


class TestScoringDocMatchesCode:
    """SCORING.md restates code constants (preset bundles, default signal
    weights) for the human reader. Those tables are a documentation source
    of truth that drifts the instant a number changes in code and nobody
    edits the doc, which is exactly the failure mode plugin.py's
    _CURATION_PRESETS comment ("DRY check pinned by tests") warns about.
    These tests parse the doc and pin it to the code, so a weight or preset
    change that forgets the doc fails CI instead of silently lying to users
    who are following the tuning recipes.
    """

    def _scoring_md_rows(self, plugin):
        import os
        path = os.path.join(
            os.path.dirname(os.path.abspath(plugin.__file__)), "SCORING.md"
        )
        with open(path) as fh:
            for line in fh:
                line = line.strip()
                if line.startswith("|"):
                    # Split markdown row into trimmed cells, dropping the
                    # empty leading/trailing cells the outer pipes produce.
                    yield [c.strip() for c in line.strip("|").split("|")]

    def _first_float(self, cell):
        import re
        m = re.search(r"-?\d+(?:\.\d+)?", cell)
        return float(m.group()) if m else None

    def test_preset_table_matches_curation_presets(self, plugin):
        # The "What the presets actually set" table. Columns:
        # name | rank | close | favorite | rivalry | tournament | importance | max_games
        # Doc column "close" maps to the preset key "spread".
        doc_cols = ["rank", "spread", "favorite", "rivalry",
                    "tournament", "importance", "max_games"]
        presets = plugin._CURATION_PRESETS
        seen = set()
        for cells in self._scoring_md_rows(plugin):
            if len(cells) < 8:
                continue
            name_cell = cells[0]
            for key in presets:
                if key in name_cell and key not in seen:
                    nums = [self._first_float(c) for c in cells[1:8]]
                    if any(n is None for n in nums):
                        continue
                    documented = dict(zip(doc_cols, nums))
                    expected = presets[key]
                    for col in doc_cols:
                        assert documented[col] == float(expected[col]), (
                            f"SCORING.md preset table '{key}' {col}="
                            f"{documented[col]} but _CURATION_PRESETS has "
                            f"{expected[col]}. Update SCORING.md."
                        )
                    seen.add(key)
        assert seen == set(presets), (
            f"SCORING.md preset table is missing rows for "
            f"{set(presets) - seen}. Every preset must be documented."
        )

    def test_signal_default_weight_table_matches_dataclass(self, plugin):
        # The Stage 2 "per-signal scoring" table lists a "Default weight"
        # per signal. Those must equal scoring.Weights() defaults.
        from dispatcharr_ranked_matchups.scoring import Weights
        d = Weights()
        # doc signal token (in backticks) → Weights attribute
        signal_to_attr = {
            "rank_pair": "rank",
            "close_game": "spread",
            "favorite": "favorite",
            "tournament_stage": "tournament",
            "rivalry": "rivalry",
            "importance": "importance",
            "narrative": "narrative",
        }
        seen = set()
        for cells in self._scoring_md_rows(plugin):
            # Stage 2 table rows are: signal | default | range  → 3 cells.
            if len(cells) != 3:
                continue
            token = cells[0].strip("`").split()[0].strip("`")
            attr = signal_to_attr.get(token)
            if attr is None or token in seen:
                continue
            documented = self._first_float(cells[1])
            assert documented is not None, (
                f"SCORING.md signal table '{token}' has no numeric default."
            )
            assert documented == float(getattr(d, attr)), (
                f"SCORING.md signal table '{token}' default={documented} but "
                f"Weights().{attr}={getattr(d, attr)}. Update SCORING.md."
            )
            seen.add(token)
        assert seen == set(signal_to_attr), (
            f"SCORING.md signal table is missing rows for "
            f"{set(signal_to_attr) - seen}."
        )


class TestIsCatchupMatchday:
    def _table(self, max_played):
        # Synthetic table where most teams played `max_played` and a couple
        # played slightly less (normal weekly drift).
        return [
            {"name": "A", "position": 1, "points": 70, "played": max_played},
            {"name": "B", "position": 2, "points": 69, "played": max_played},
            {"name": "C", "position": 3, "points": 65, "played": max_played - 1},
        ]

    def test_no_matchday_returns_false(self, plugin):
        g = {"extra": {"standings_table": self._table(46)}}
        assert plugin._is_catchup_matchday(g) is False

    def test_no_standings_returns_false(self, plugin):
        # Knockout fixtures (UCL etc) have matchday but no standings table.
        g = {"extra": {"matchday": 5}}
        assert plugin._is_catchup_matchday(g) is False

    def test_current_matchday_is_not_catchup(self, plugin):
        # League at MD46, fixture at MD46: normal final round.
        g = {"extra": {"matchday": 46, "standings_table": self._table(46)}}
        assert plugin._is_catchup_matchday(g) is False

    def test_one_behind_is_not_catchup(self, plugin):
        # League at MD46, fixture at MD45: normal weekly lag (midweek game).
        g = {"extra": {"matchday": 45, "standings_table": self._table(46)}}
        assert plugin._is_catchup_matchday(g) is False

    def test_two_behind_is_catchup(self, plugin):
        # League at MD46, fixture at MD44: postponed by 2 weeks.
        g = {"extra": {"matchday": 44, "standings_table": self._table(46)}}
        assert plugin._is_catchup_matchday(g) is True

    def test_southampton_ipswich_real_case(self, plugin):
        # The case from the issue: Southampton vs Ipswich MD40 while most
        # of the league is at MD46.
        g = {"extra": {"matchday": 40, "standings_table": self._table(46)}}
        assert plugin._is_catchup_matchday(g) is True

    def test_missing_played_field_returns_false(self, plugin):
        # Older caches predating #10 might not have 'played' on every row.
        table = [
            {"name": "A", "position": 1, "points": 70},
            {"name": "B", "position": 2, "points": 69},
        ]
        g = {"extra": {"matchday": 40, "standings_table": table}}
        assert plugin._is_catchup_matchday(g) is False

    def test_partial_played_uses_what_we_have(self, plugin):
        # Some entries have 'played', some don't: use the ones that do.
        table = [
            {"name": "A", "position": 1, "points": 70, "played": 46},
            {"name": "B", "position": 2, "points": 69},  # missing
            {"name": "C", "position": 3, "points": 65, "played": 46},
        ]
        g = {"extra": {"matchday": 40, "standings_table": table}}
        assert plugin._is_catchup_matchday(g) is True

    def test_integration_description_uses_catchup_label(self, plugin):
        g = {
            "home": "Southampton FC", "away": "Ipswich Town FC",
            "sport_prefix": "EPL",
            "closeness": None, "spread": None,
            "extra": {
                "matchday": 40, "matchdays_total": 46,
                "fd_competition_code": "PL",
                "standings_table": [
                    {"name": "X", "position": 1, "points": 90, "played": 46},
                    {"name": "Y", "position": 2, "points": 85, "played": 46},
                ],
                "impact_narratives": [],
            },
            "favorites_matched": [],
        }
        desc = plugin._build_description(g, tagline="", placeholder=False)
        assert "Catch-up matchday 40 of 46" in desc
        assert "Matchday 40 of 46" not in desc.replace("Catch-up matchday 40 of 46", "")

    def test_integration_subtitle_uses_catchup_prefix(self, plugin):
        g = {
            "home": "Southampton FC", "away": "Ipswich Town FC",
            "extra": {
                "matchday": 40, "matchdays_total": 46,
                "standings_table": [
                    {"name": "X", "position": 1, "points": 90, "played": 46},
                ],
            },
        }
        sub = plugin._build_subtitle(g, tagline="")
        assert "catch-up matchday 40/46" in sub


class TestOrdinal:
    def test_first(self, plugin):
        assert plugin.ordinal(1) == "1st"

    def test_second(self, plugin):
        assert plugin.ordinal(2) == "2nd"

    def test_third(self, plugin):
        assert plugin.ordinal(3) == "3rd"

    def test_fourth(self, plugin):
        assert plugin.ordinal(4) == "4th"

    def test_teens_always_th(self, plugin):
        # 11/12/13 break the simple last-digit rule.
        assert plugin.ordinal(11) == "11th"
        assert plugin.ordinal(12) == "12th"
        assert plugin.ordinal(13) == "13th"

    def test_twenties(self, plugin):
        assert plugin.ordinal(21) == "21st"
        assert plugin.ordinal(22) == "22nd"
        assert plugin.ordinal(23) == "23rd"
        assert plugin.ordinal(24) == "24th"

    def test_typical_league_positions(self, plugin):
        # Cover the full EPL range (20-team league).
        assert plugin.ordinal(20) == "20th"


class TestBuildStandingsPostureLine:
    def _table(self):
        # Minimal EPL-shaped table: 3 teams enough to exercise the path.
        return [
            {"name": "Manchester City FC", "position": 2, "points": 70, "played": 35},
            {"name": "Manchester United FC", "position": 3, "points": 69, "played": 35},
            {"name": "Bournemouth FC", "position": 14, "points": 41, "played": 35},
        ]

    def test_none_when_no_table(self, plugin):
        g = {"home": "X", "away": "Y", "extra": {}}
        assert plugin._build_standings_posture_line(g) is None

    def test_none_when_neither_team_in_table(self, plugin):
        g = {
            "home": "Promoted Club A",
            "away": "Promoted Club B",
            "extra": {"standings_table": self._table()},
        }
        assert plugin._build_standings_posture_line(g) is None

    def test_both_teams_close_in_table(self, plugin):
        g = {
            "home": "Manchester City FC",
            "away": "Manchester United FC",
            "extra": {"standings_table": self._table()},
        }
        line = plugin._build_standings_posture_line(g)
        assert line == "Manchester City FC are 2nd on 70 points, Manchester United FC are 3rd on 69 points, 1 pt behind."

    def test_both_teams_wide_gap(self, plugin):
        g = {
            "home": "Manchester City FC",
            "away": "Bournemouth FC",
            "extra": {"standings_table": self._table()},
        }
        line = plugin._build_standings_posture_line(g)
        assert line == "Manchester City FC are 2nd on 70 points, Bournemouth FC are 14th on 41 points, 29 pts behind."

    def test_away_team_ahead(self, plugin):
        # When home team is lower-ranked, away team's gap reads "ahead".
        g = {
            "home": "Bournemouth FC",
            "away": "Manchester City FC",
            "extra": {"standings_table": self._table()},
        }
        line = plugin._build_standings_posture_line(g)
        assert line == "Bournemouth FC are 14th on 41 points, Manchester City FC are 2nd on 70 points, 29 pts ahead."

    def test_tied_on_points_no_gd_cached(self, plugin):
        # Older caches (pre-#10) won't have goal_difference; fall back to
        # the bare framing.
        table = [
            {"name": "A FC", "position": 1, "points": 70, "played": 35},
            {"name": "B FC", "position": 2, "points": 70, "played": 35},
        ]
        g = {"home": "A FC", "away": "B FC", "extra": {"standings_table": table}}
        line = plugin._build_standings_posture_line(g)
        assert line == "A FC are 1st on 70 points, B FC are 2nd on 70 points, level on points."

    def test_tied_on_points_away_gd_better(self, plugin):
        # B has the better GD: reads "... GD ahead" for the away team.
        table = [
            {"name": "A FC", "position": 1, "points": 70, "played": 35, "goal_difference": 15},
            {"name": "B FC", "position": 2, "points": 70, "played": 35, "goal_difference": 22},
        ]
        g = {"home": "A FC", "away": "B FC", "extra": {"standings_table": table}}
        line = plugin._build_standings_posture_line(g)
        assert line == "A FC are 1st on 70 points, B FC are 2nd on 70 points, level on points, 7 GD ahead."

    def test_tied_on_points_home_gd_better(self, plugin):
        # A (home) has better GD: away reads "behind on GD".
        table = [
            {"name": "A FC", "position": 1, "points": 70, "played": 35, "goal_difference": 22},
            {"name": "B FC", "position": 2, "points": 70, "played": 35, "goal_difference": 15},
        ]
        g = {"home": "A FC", "away": "B FC", "extra": {"standings_table": table}}
        line = plugin._build_standings_posture_line(g)
        assert line == "A FC are 1st on 70 points, B FC are 2nd on 70 points, level on points, 7 GD behind."

    def test_tied_on_everything(self, plugin):
        table = [
            {"name": "A FC", "position": 1, "points": 70, "played": 35, "goal_difference": 22},
            {"name": "B FC", "position": 2, "points": 70, "played": 35, "goal_difference": 22},
        ]
        g = {"home": "A FC", "away": "B FC", "extra": {"standings_table": table}}
        line = plugin._build_standings_posture_line(g)
        assert line == "A FC are 1st on 70 points, B FC are 2nd on 70 points, level on points and goal difference."

    def test_one_pt_uses_singular(self, plugin):
        # 1 → "1 pt", not "1 pts".
        table = [
            {"name": "A FC", "position": 1, "points": 70, "played": 35},
            {"name": "B FC", "position": 2, "points": 69, "played": 35},
        ]
        g = {"home": "A FC", "away": "B FC", "extra": {"standings_table": table}}
        line = plugin._build_standings_posture_line(g)
        assert "1 pt behind" in line
        assert "1 pts" not in line

    def test_only_home_in_table(self, plugin):
        g = {
            "home": "Manchester City FC",
            "away": "Promoted Cold-Start Club",
            "extra": {"standings_table": self._table()},
        }
        line = plugin._build_standings_posture_line(g)
        assert line == "Manchester City FC are 2nd on 70 points."

    def test_only_away_in_table(self, plugin):
        g = {
            "home": "Promoted Cold-Start Club",
            "away": "Manchester City FC",
            "extra": {"standings_table": self._table()},
        }
        line = plugin._build_standings_posture_line(g)
        assert line == "Manchester City FC are 2nd on 70 points."

    def test_missing_position_skips_team(self, plugin):
        # Defensive: if FD.org returns an entry with no position, treat as
        # "team not in standings" rather than rendering "Nonepth".
        table = [
            {"name": "A FC", "position": None, "points": 70, "played": 35},
            {"name": "B FC", "position": 2, "points": 69, "played": 35},
        ]
        g = {"home": "A FC", "away": "B FC", "extra": {"standings_table": table}}
        line = plugin._build_standings_posture_line(g)
        assert line == "B FC are 2nd on 69 points."

    def test_missing_home_away_returns_none(self, plugin):
        g = {"home": "", "away": "", "extra": {"standings_table": self._table()}}
        assert plugin._build_standings_posture_line(g) is None

    def test_integration_with_build_description(self, plugin):
        # End-to-end: the new section appears between matchday and impact.
        g = {
            "home": "Manchester City FC",
            "away": "Manchester United FC",
            "sport_prefix": "EPL",
            "closeness": None,
            "spread": None,
            "extra": {
                "matchday": 35,
                "matchdays_total": 38,
                "standings_table": self._table(),
                "impact_narratives": ["Manchester City could clinch the title with a win."],
                "fd_competition_code": "PL",
            },
            "favorites_matched": [],
        }
        desc = plugin._build_description(g, tagline="title race", placeholder=False)
        sections = desc.split("\n\n")
        # Matchday should precede the standings posture line, which should
        # precede the impact narrative.
        md_idx = next(
            i for i, s in enumerate(sections)
            if s.startswith("3 matchdays left after this one")
        )
        st_idx = next(i for i, s in enumerate(sections) if "70 points" in s)
        nar_idx = next(i for i, s in enumerate(sections) if "clinch the title" in s)
        assert md_idx < st_idx < nar_idx


class _StubThread:
    """Controllable stand-in for a scheduler thread. join() simulates the loop
    exiting once its stop_event is set, exactly as the real loop does."""

    def __init__(self, stop_event):
        self._alive = True
        self.join_calls = 0
        self._stop_event = stop_event

    def is_alive(self):
        return self._alive

    def join(self, timeout=None):
        self.join_calls += 1
        if self._stop_event is not None and self._stop_event.is_set():
            self._alive = False


class TestPluginStopTeardown:
    """The Plugin class spawns a daemon scheduler thread in __init__. The thread
    reads settings from Postgres each tick, so a leaked or churned thread leaks a
    Postgres connection until max_connections is hit and the API 500s with "too
    many clients" (#82).

    The scheduler (thread + its stop Event) lives in a reload-stable registry
    (#110) so a later disable can reach it even after the module that started it
    is unloaded. __init__ is IDEMPOTENT (#82/#136): the loader re-instantiates
    Plugin on EVERY discovery, so if a healthy thread is already in the registry
    it is LEFT running (no restart, no churn, no per-discovery connection leak);
    only stop() (disable/delete) tears it down. These tests drive that lifecycle.
    """

    @pytest.fixture(autouse=True)
    def _isolate_registry(self, plugin):
        # Snapshot + restore BOTH reload-stable registries around each test so
        # the thread tests don't leak state into one another. The reaper (#196)
        # has to be isolated here too: it is a second daemon thread started by
        # the same __init__, so without this a spawned reaper survives the test
        # that created it.
        reg = plugin._scheduler_registry()
        rreg = plugin._reaper_registry()
        saved = (reg.thread, reg.stop_event, rreg.thread, rreg.stop_event)
        reg.thread, reg.stop_event = None, None
        rreg.thread, rreg.stop_event = None, None
        yield reg
        # Make sure no real thread we started lingers.
        for r in (reg, rreg):
            if r.stop_event is not None:
                r.stop_event.set()
        reg.thread, reg.stop_event, rreg.thread, rreg.stop_event = saved

    def test_stop_signals_and_clears_registry(self, plugin, _isolate_registry):
        import threading
        reg = _isolate_registry
        ev = threading.Event()
        stub = _StubThread(ev)
        reg.thread, reg.stop_event = stub, ev

        inst = plugin.Plugin.__new__(plugin.Plugin)  # skip __init__'s thread spawn
        inst.stop()

        assert ev.is_set()
        assert stub.join_calls == 1
        assert not stub.is_alive()
        assert reg.thread is None and reg.stop_event is None

    def test_stop_is_safe_when_no_thread(self, plugin, _isolate_registry):
        # Defensive: stop() called with an empty registry (or twice) must not
        # raise (loader unload can race a disable signal).
        inst = plugin.Plugin.__new__(plugin.Plugin)
        inst.stop()
        inst.stop()
        assert _isolate_registry.thread is None

    def test_stop_accepts_context_argument(self, plugin, _isolate_registry):
        # Loader contract is stop(self, context); it passes a dict on lifecycle
        # stops. The signature must accept it (and None, and nothing).
        inst = plugin.Plugin.__new__(plugin.Plugin)
        inst.stop()
        inst.stop({"settings": {}})
        inst.stop(None)

    def test_init_spawns_thread_into_registry(self, plugin, monkeypatch, _isolate_registry):
        import threading
        spawned = []

        class TrackingThread(threading.Thread):
            def __init__(self, *a, **kw):
                spawned.append(kw.get("name") or "<unnamed>")
                super().__init__(*a, **kw)
            def start(self):  # don't run a live thread in tests
                pass

        monkeypatch.setattr(plugin.threading, "Thread", TrackingThread)
        plugin.Plugin()
        # Two daemon threads now: the refresh scheduler and the finished-game
        # reaper (#196). Order matters only in that both must appear.
        # The reaper starts FIRST and unconditionally: it must not sit behind
        # the scheduler's live-thread early return, or an upgrade from a
        # version without a reaper never starts one (#196).
        assert spawned == [
            "ranked_matchups-reaper", "ranked_matchups-scheduler",
        ]
        assert _isolate_registry.thread is not None
        assert _isolate_registry.stop_event is not None
        rreg = plugin._reaper_registry()
        assert rreg.thread is not None
        assert rreg.stop_event is not None

    def test_reload_init_keeps_live_thread_idempotent(self, plugin, monkeypatch, _isolate_registry):
        # #82/#136: the loader re-instantiates Plugin on EVERY discovery
        # (plugins-list view, run, settings-save, reload). A healthy scheduler
        # from a prior incarnation is reachable via the reload-stable registry
        # and reads settings live from the DB, so __init__ must LEAVE it running:
        # no signal, no replacement, no new spawn. Restarting per discovery is
        # what churned a thread and leaked a DB connection each time (the #82
        # lock-up).
        import threading
        reg = _isolate_registry
        live_event = threading.Event()
        live = _StubThread(live_event)  # is_alive() -> True
        reg.thread, reg.stop_event = live, live_event

        spawned = []

        class TrackingThread(threading.Thread):
            def __init__(self, *a, **kw):
                spawned.append(kw.get("name"))
                super().__init__(*a, **kw)
            def start(self):  # don't run a live thread in tests
                pass

        monkeypatch.setattr(plugin.threading, "Thread", TrackingThread)
        plugin.Plugin()  # a later discovery's incarnation

        # The live SCHEDULER is untouched: not signaled, not joined, not
        # replaced, and not re-spawned.
        assert not live_event.is_set()
        assert live.join_calls == 0
        assert reg.thread is live
        assert reg.stop_event is live_event
        assert "ranked_matchups-scheduler" not in spawned
        # The reaper, however, MUST still start. It has its own registry, and
        # gating it on the scheduler's liveness is exactly what made it inert
        # on upgrade (#196): this discovery path is the common one.
        assert spawned == ["ranked_matchups-reaper"]

    def test_reload_init_replaces_dead_thread(self, plugin, monkeypatch, _isolate_registry):
        # If the registry's thread has died, __init__ starts a fresh one (the
        # idempotency check is is_alive(), not mere presence).
        import threading
        reg = _isolate_registry
        dead_event = threading.Event()
        dead = _StubThread(dead_event)
        dead._alive = False  # a thread that has exited
        reg.thread, reg.stop_event = dead, dead_event

        class TrackingThread(threading.Thread):
            def start(self):  # don't run a live thread in tests
                pass

        monkeypatch.setattr(plugin.threading, "Thread", TrackingThread)
        plugin.Plugin()

        assert reg.thread is not dead
        assert isinstance(reg.thread, TrackingThread)
        assert reg.stop_event is not dead_event

    def test_stop_still_joins_on_teardown(self, plugin, _isolate_registry):
        # The disable/delete path (stop()) is not latency-sensitive and SHOULD
        # block-join to confirm the thread exited.
        import threading
        reg = _isolate_registry
        ev = threading.Event()
        stub = _StubThread(ev)
        reg.thread, reg.stop_event = stub, ev
        plugin.Plugin.__new__(plugin.Plugin).stop()
        assert ev.is_set()
        assert stub.join_calls == 1
        assert not stub.is_alive()


class TestDedupSeriesGames:
    """Best-of-N playoff series sources (NHL / NBA / MLB / NCAA tournaments)
    return every scheduled series game from fetch_upcoming. Without
    dedup, a Carolina vs Montreal best-of-7 becomes 4-7 redundant
    virtual channels: same matchup, different dates. The user-facing
    fix Jake hit live on 2026-05-26: keep ONLY the chronologically
    earliest game per (sport_prefix, team-pair) key; let the next
    refresh after the game finishes promote the subsequent series
    game.

    The dedup MUST key on `frozenset({home, away})` not `(home, away)`
   : NHL playoff games 2 and 4 swap home-ice (the lower-seed gets
    "Carolina at Montreal" alternating with "Montreal at Carolina"),
    and a strict ordered key would treat them as distinct.
    """

    @staticmethod
    def _game(sport, home, away, start_dt):
        """Minimal GameRow-shaped stub: attribute access on sport_prefix,
        home, away, start_time is all the dedup helper touches."""
        import types
        return types.SimpleNamespace(
            sport_prefix=sport, home=home, away=away, start_time=start_dt,
        )

    def test_empty_input_returns_empty(self, plugin):
        g, s, n = plugin._dedup_series_games([], [])
        assert g == []
        assert s == []
        assert n == 0

    def test_single_game_per_pair_passes_through(self, plugin):
        from datetime import datetime, timezone
        games = [
            self._game("NHL", "Vegas", "Colorado", datetime(2026, 5, 27, 1, 0, tzinfo=timezone.utc)),
            self._game("NHL", "Carolina", "Montreal", datetime(2026, 5, 28, 0, 0, tzinfo=timezone.utc)),
        ]
        sources = ["src_nhl_1", "src_nhl_2"]
        out_g, out_s, n = plugin._dedup_series_games(games, sources)
        assert n == 0
        assert len(out_g) == 2
        assert out_s == sources

    def test_drops_later_games_in_same_series(self, plugin):
        # 4-game best-of-7 schedule: keep only the earliest (game 1).
        from datetime import datetime, timezone
        games = [
            self._game("NHL", "Vegas", "Colorado",  datetime(2026, 5, 27, 1, 0, tzinfo=timezone.utc)),   # G1
            self._game("NHL", "Colorado", "Vegas",  datetime(2026, 5, 29, 0, 0, tzinfo=timezone.utc)),   # G2 (swap home)
            self._game("NHL", "Vegas", "Colorado",  datetime(2026, 5, 31, 0, 0, tzinfo=timezone.utc)),   # G3
            self._game("NHL", "Colorado", "Vegas",  datetime(2026, 6, 2, 0, 0, tzinfo=timezone.utc)),    # G4
        ]
        sources = ["s1", "s2", "s3", "s4"]
        out_g, out_s, n = plugin._dedup_series_games(games, sources)
        assert n == 3
        assert len(out_g) == 1
        # The earliest survives.
        assert out_g[0].start_time.day == 27
        # The corresponding source survives too: parallel index preserved.
        assert out_s == ["s1"]

    def test_home_ice_swap_treated_as_same_series(self, plugin):
        # Carolina at Montreal AND Montreal at Carolina = same series.
        # Strict ordered key would treat them distinct; frozenset key
        # collapses them. This is THE key invariant Jake's bug ran into.
        from datetime import datetime, timezone
        games = [
            self._game("NHL", "Carolina", "Montreal", datetime(2026, 5, 30, 0, 0, tzinfo=timezone.utc)),
            self._game("NHL", "Montreal", "Carolina", datetime(2026, 5, 28, 0, 0, tzinfo=timezone.utc)),
        ]
        out_g, out_s, n = plugin._dedup_series_games(games, ["a", "b"])
        assert n == 1
        assert len(out_g) == 1
        # The May 28 game (with Montreal at Carolina) survives: earlier.
        assert out_g[0].home == "Montreal"
        assert out_g[0].away == "Carolina"

    def test_different_sport_prefixes_not_merged(self, plugin):
        # Hypothetical: same team-name string used by two leagues
        # (extremely unlikely but invariant should hold). NHL Edmonton
        # Oilers and a fictitious other-league "Edmonton Oilers" stay
        # separate because sport_prefix differs.
        from datetime import datetime, timezone
        games = [
            self._game("NHL", "Edmonton", "Vancouver",
                       datetime(2026, 5, 27, 1, 0, tzinfo=timezone.utc)),
            self._game("AHL", "Edmonton", "Vancouver",
                       datetime(2026, 5, 27, 2, 0, tzinfo=timezone.utc)),
        ]
        out_g, out_s, n = plugin._dedup_series_games(games, ["nhl", "ahl"])
        assert n == 0
        assert len(out_g) == 2

    def test_keeps_earliest_when_input_order_is_reversed(self, plugin):
        # Defensive: the dedup must not depend on input order. Even if
        # game 4 appears before game 1 in the list, game 1 must win.
        from datetime import datetime, timezone
        games = [
            self._game("NHL", "Vegas", "Colorado", datetime(2026, 6, 2,  0, 0, tzinfo=timezone.utc)),  # G4 first
            self._game("NHL", "Vegas", "Colorado", datetime(2026, 5, 27, 1, 0, tzinfo=timezone.utc)),  # G1 second
            self._game("NHL", "Vegas", "Colorado", datetime(2026, 5, 31, 0, 0, tzinfo=timezone.utc)),  # G3 third
        ]
        out_g, out_s, n = plugin._dedup_series_games(games, ["g4", "g1", "g3"])
        assert n == 2
        assert len(out_g) == 1
        assert out_g[0].start_time.day == 27
        assert out_s == ["g1"]

    def test_preserves_source_alignment_with_mixed_input(self, plugin):
        # When some games are deduped and others pass through, the
        # surviving games' indices into the sources list MUST stay
        # aligned. A broken alignment would mean compute_match_
        # importance ran against the wrong source for some games.
        from datetime import datetime, timezone
        games = [
            self._game("NHL", "Vegas", "Colorado",  datetime(2026, 5, 27, 1, 0, tzinfo=timezone.utc)),   # series A, G1
            self._game("CL",  "Real Madrid", "PSG", datetime(2026, 5, 28, 19, 0, tzinfo=timezone.utc)),   # CL pass-through
            self._game("NHL", "Colorado", "Vegas",  datetime(2026, 5, 29, 0, 0, tzinfo=timezone.utc)),   # series A, G2 (drop)
            self._game("NHL", "Carolina", "Montreal", datetime(2026, 5, 28, 0, 0, tzinfo=timezone.utc)), # series B, G1
        ]
        sources = ["src_nhl_a", "src_ucl", "src_nhl_b", "src_nhl_c"]
        out_g, out_s, n = plugin._dedup_series_games(games, sources)
        assert n == 1
        # Keep G1 of each series + the CL pass-through.
        assert len(out_g) == 3
        # Sources line up with their games (UCL with UCL game, etc.).
        for g, s in zip(out_g, out_s):
            if g.sport_prefix == "CL":
                assert s == "src_ucl"
            elif g.home == "Vegas" or g.away == "Vegas":
                assert s == "src_nhl_a"
            elif g.home == "Carolina" or g.away == "Carolina":
                assert s == "src_nhl_c"
            else:
                raise AssertionError(f"unexpected game in output: {g.home} vs {g.away}")

    def test_handles_missing_start_time_gracefully(self, plugin):
        # If a source omits start_time (None), the earlier-wins
        # comparison falls back to "keep the existing one" so we don't
        # crash on a None < datetime comparison.
        from datetime import datetime, timezone
        games = [
            self._game("NHL", "Vegas", "Colorado",
                       datetime(2026, 5, 27, 1, 0, tzinfo=timezone.utc)),
            self._game("NHL", "Vegas", "Colorado", None),
        ]
        out_g, out_s, n = plugin._dedup_series_games(games, ["a", "b"])
        assert n == 1
        assert len(out_g) == 1
        # The one with a real start_time wins.
        assert out_g[0].start_time is not None


class TestActionPreviewNames:
    """The 'Test naming convention' action (#100) renders sample games against
    the configured template so a user can eyeball the layout before applying.
    Django-free: it only touches settings, naming.py, and the tz resolver."""

    def test_default_template_previews_ok(self, plugin):
        r = plugin._action_preview_names({"local_timezone": "UTC"})
        assert r["status"] == "ok"
        assert "DEFAULT template" in r["message"]
        assert "Alabama (15) at St. John's" in r["message"]

    def test_custom_template_is_used(self, plugin):
        r = plugin._action_preview_names({"name_template": "{away_team} at {home_team}"})
        assert r["status"] == "ok"
        assert "your template" in r["message"]
        assert "Alabama at St. John's" in r["message"]

    def test_invalid_template_errors_and_falls_back_to_default(self, plugin):
        r = plugin._action_preview_names({"name_template": "{bogus} {away_team}"})
        assert r["status"] == "error"
        assert "bogus" in r["message"]
        # the DEFAULT is still previewed so the user sees working output
        assert "Alabama (15) at St. John's" in r["message"]


class TestPreviewDescriptionTemplate:
    """#317: the same action previews the description template, and keeps its
    verdict on the LAST line because the result is an upward-growing toast."""

    def test_blank_template_reports_the_built_in(self, plugin):
        r = plugin._action_preview_names({})
        assert "built-in" in r["message"]
        assert r["message"].splitlines()[-1] == "Templates OK."

    def test_custom_template_is_rendered(self, plugin):
        r = plugin._action_preview_names({"description_template": "{away_team} at {home_team}"})
        assert r["status"] == "ok"
        assert "  Alabama at St. John's" in r["message"].splitlines()

    def test_llm_without_the_toggle_is_flagged_last(self, plugin):
        r = plugin._action_preview_names({"description_template": "{home_team}{ - llm}"})
        assert "{llm} stays blank" in r["message"].splitlines()[-1]
        on = plugin._action_preview_names({"description_template": "{home_team}{ - llm}",
                                           "llm_descriptions_enabled": True,
                                           "anthropic_api_key": "sk-test"})
        assert on["message"].splitlines()[-1] == "Templates OK."
        assert "St. John's - Alabama brings" in on["message"]

    def test_llm_on_without_a_key_is_flagged(self, plugin, monkeypatch):
        # Apply drops the LLM when no key resolves; the preview must say so
        # rather than promise prose (same gate, _resolve_key).
        monkeypatch.setattr(plugin, "ANTHROPIC_KEY_PATH", "/nonexistent/anthropic_api_key")
        r = plugin._action_preview_names({"description_template": "{home_team}{ - llm}",
                                          "llm_descriptions_enabled": True})
        assert "no Anthropic API key" in r["message"].splitlines()[-1]
        r = plugin._action_preview_names({"llm_descriptions_enabled": True})
        assert "no Anthropic API key" in r["message"].splitlines()[-1]

    def test_broken_template_is_an_error_on_the_last_line(self, plugin):
        r = plugin._action_preview_names({"description_template": "{home_team} {bogus}"})
        assert r["status"] == "error"
        assert "bogus" in r["message"].splitlines()[-1]

    def test_an_error_outranks_a_note_for_the_last_line(self, plugin):
        r = plugin._action_preview_names({"description_template": "{llm}", "name_template": "{bogus}"})
        assert r["status"] == "error"
        assert r["message"].splitlines()[-1].startswith("Name template problems")

    def test_stays_toast_sized(self, plugin):
        r = plugin._action_preview_names({"description_template": "{home_team}{ - llm}",
                                           "name_template": "{bogus}"})
        assert len(r["message"].splitlines()) <= 12


class TestComposeDescription:
    """#317: the per-game description apply writes."""

    def test_no_template_keeps_the_pre_317_behaviour(self, plugin):
        assert plugin._compose_description(None, self.CTX, self.G, "BUILT-IN", "Prose.", False) == "Prose."
        assert plugin._compose_description(None, self.CTX, self.G, "BUILT-IN", "", False) == "BUILT-IN"

    CTX = {"home_team": "Chiefs", "away_team": "Bills", "tagline": "title race"}
    G = {"channel_name_current": "ESPN 2"}

    def test_variables_and_llm(self, plugin):
        out = plugin._compose_description(
            "{away_team} at {home_team}{ - llm}{\n\nsource_channel}",
            self.CTX, self.G, "BUILT-IN", "A big one.", False)
        assert out == "Bills at Chiefs - A big one.\n\nESPN 2"

    def test_failed_llm_collapses_its_group(self, plugin):
        out = plugin._compose_description(
            "{away_team} at {home_team}{ - llm}", self.CTX, self.G, "BUILT-IN", "", False)
        assert out == "Bills at Chiefs"

    def test_empty_render_falls_back_to_built_in(self, plugin):
        assert plugin._compose_description(
            "{llm}", self.CTX, self.G, "BUILT-IN", "", False) == "BUILT-IN"

    def test_placeholder_keeps_the_pending_note(self, plugin):
        out = plugin._compose_description(
            "{away_team} at {home_team}", self.CTX, self.G, "BUILT-IN", "", True)
        assert out.startswith(plugin._PLACEHOLDER_NOTE) and out.endswith("Bills at Chiefs")

    def test_placeholder_note_not_doubled_by_the_empty_render_fallback(self, plugin):
        details = plugin._build_description({}, "", placeholder=True)
        out = plugin._compose_description("{llm}", self.CTX, self.G, details, "", True)
        assert out == details and out.count(plugin._PLACEHOLDER_NOTE) == 1

    def test_placeholder_note_not_doubled_by_details(self, plugin):
        details = plugin._build_description({}, "", placeholder=True)
        out = plugin._compose_description(
            "{details}", self.CTX, self.G, details, "", True)
        assert out.count(plugin._PLACEHOLDER_NOTE) == 1


class TestDetectStreamLanguage:
    """#206: name -> language code. Cases are drawn from real stream names
    observed on a live box, not invented; the country-tag set below was
    validated against all 16,970 of them (480 hits, zero false positives)."""

    def test_both_english_team_names_is_english(self, plugin):
        n = "FIFA World Cup 2026 02: [4K] Mexico 20:00 South Africa"
        assert plugin._detect_stream_language(n, "Mexico", "South Africa") == "en"

    def test_accented_spelling_is_not_english(self, plugin):
        # "Turquía" carries an accent and the English "Turkey" is absent. An
        # accent says "not English" but cannot say WHICH language.
        n = "US (Peacock 038) |  Australia v. Turquía (2026-06-13 23:00:00)"
        assert plugin._detect_stream_language(n, "Australia", "Turkey") == plugin._LANG_NOT_EN

    def test_spanish_country_without_accent_is_spanish(self, plugin):
        # No accent, but "Estados Unidos" is a curated Spanish-country hint, so
        # this one resolves to a SPECIFIC code rather than just not-English.
        n = "US (Peacock 022) |  Estados Unidos v. Paraguay (2026-06-12 20:30:00)"
        assert plugin._detect_stream_language(n, "United States", "Paraguay") == "es"

    def test_accent_wins_over_partial_english_token(self, plugin):
        # Regression (caught in live verification): "Arabia Saudí v. Uruguay"
        # matches the single-word English tokens "Arabia" and "Uruguay", but the
        # "í" in "Saudí" is the reliable Spanish tell. The accent check must run
        # before the both-team-name check so this never reads as English.
        n = "US (Peacock 061) |  Arabia Saudí v. Uruguay (2026-06-15 17:00:00)"
        assert plugin._detect_stream_language(n, "Saudi Arabia", "Uruguay") == plugin._LANG_NOT_EN

    def test_foreign_audio_feed_label_resolves_to_that_language(self, plugin):
        # Regression (#113, caught live): the audio is Czech/Korean even though
        # the team names are spelled in English.
        czech = "TSN+ 11 : Czech Feed: FIFA World Cup 2026: Korea Republic vs. Czechia"
        korean = "TSN+ 12 : Korean Feed: FIFA World Cup 2026: Korea Republic vs. Czechia"
        assert plugin._detect_stream_language(czech, "South Korea", "Czechia") == "cs"
        assert plugin._detect_stream_language(korean, "South Korea", "Czechia") == "ko"

    def test_explicit_english_feed_label_is_english(self, plugin):
        # "ENGLISH" is in the feed-language map post-#206 (it was deliberately
        # absent before, when the map only answered foreign-or-not).
        n = "TSN+ 09 : English Feed: FIFA World Cup 2026: Korea Republic vs. Czechia"
        assert plugin._detect_stream_language(n, "South Korea", "Czechia") == "en"

    def test_team_name_alone_does_not_trip_feed_marker(self, plugin):
        # "Czechia" contains "CZECH" but no feed noun follows, so a plain feed
        # naming the team must NOT be mislabeled.
        n = "FIFA World Cup 2026 05: Korea Republic 03:00 Czechia"
        assert plugin._detect_stream_language(n, "South Korea", "Czechia") == "en"

    def test_english_provider_with_single_team_is_english(self, plugin):
        # Only one team named, but "BBC" is an English provider marker.
        assert plugin._detect_stream_language("WC2026: BBC Scotland", "Scotland", "Haiti") == "en"

    def test_no_signal_is_none(self, plugin):
        assert plugin._detect_stream_language("Generic Sports Channel 12", "Foo", "Bar") is None

    def test_empty_name_is_none(self, plugin):
        assert plugin._detect_stream_language("", "Mexico", "South Africa") is None

    def test_peacock_alone_is_not_english(self, plugin):
        # Guard the DO-NOT: "Peacock" must not be treated as an English marker
        # (it carries Telemundo Spanish too).
        assert plugin._detect_stream_language("US (Peacock 099) | Highlights", "Foo", "Bar") != "en"

    # --- country/language tags, all from the live corpus -------------------

    @pytest.mark.parametrize("name,code", [
        ("DE: Sportdigital Fussball FHD", "de"),
        ("De: Sky Sport Bundesliga 2 HD [ Match Time ]", "de"),   # lowercase tag, real row
        ("TR: TRT Spor FHD Lokal", "tr"),
        ("IT: ZONA DAZN 1", "it"),
        ("AR: YAS SPORT HD", "ar"),
        ("ES: M+ Liga de Campeones 13", "es"),
        ("NO: Viasat Sport Extra", "no"),
        ("NL: Ziggo Sport UHD", "nl"),
        ("MX | TyC Sports Internacional HD", "es"),               # country tag -> language
        ("GR | NOVA SPORTS PRIME", "el"),
        ("BR: SporTV 3", "pt"),
        ("PT DAZN 4 (HD)", "pt"),                                 # bare uppercase form
        ("FR Ligue1+ (FHD)", "fr"),
        # Enumerated from the corpus rather than guessed. CZ is the one that
        # PROVES the tag must be checked before the broadcaster token: without
        # it, "CZ: CANAL+ Sport" (21 real Czech rows) read as FRENCH.
        ("CZ: CANAL+ Sport", "cs"),
        ("CY | NOVA SPORTS 2", "el"),
        ("PA: Sertv Deportes", "es"),
        ("CO | Win Sports+", "es"),
        ("AU | Fox Sports 501", "en"),
        ("NZ | Sky Sport 1", "en"),
        ("IE | Premier Sports 1", "en"),
    ])
    def test_country_tag_resolves(self, plugin, name, code):
        assert plugin._detect_stream_language(name) == code

    @pytest.mark.parametrize("name", [
        # Each of these was a MEASURED false positive of a looser predicate.
        "TSN+ 08: NO EVENT",                                    # not Norwegian
        "EFL36ⓧ| No Scheduled Event",                            # not Norwegian (title case)
        "SEC+ / ACC extra 16: SE Louisiana vs. Ole Miss",        # not Swedish
        "NCAAF 027: MOREHOUSE VS UAPB (IN LITTLE ROCK, AR)",     # not Arabic
        "US: Canal 47",                                          # "US" is deliberately not a tag
    ])
    def test_corpus_false_positives_stay_undetected(self, plugin, name):
        assert plugin._detect_stream_language(name) is None

    @pytest.mark.parametrize("name", [
        "AU (STAN 97) | PL Saturday Wrap: Matchweek 3  Sep 6",
        "AU (STAN 99) | PL Live • 5 September",
    ])
    def test_pl_never_reads_as_polish(self, plugin, name):
        """These rows resolve to English via the leading AU tag, which is
        correct: they are Australian Stan feeds. The invariant is narrower than
        "undetectable" -- "PL" must never become Polish."""
        assert plugin._detect_stream_language(name) != "pl"

    @pytest.mark.parametrize("tag", ["PL", "US"])
    def test_deliberately_excluded_tags_stay_out_of_the_map(self, plugin, tag):
        """Guard both DO-NOTs on _LANG_TAG_TO_CODE.

        "PL" is Premier League in this domain (20 real rows). "US:" is US
        Spanish-language broadcasting in all 6 real rows, so mapping it to
        English would be wrong for every observed case, and bare "US" also
        collides with the team name in a USMNT fixture.
        """
        assert tag not in plugin._LANG_TAG_TO_CODE
        assert tag not in plugin._LANG_TAG_CODES

    def test_tag_codes_and_map_cannot_drift(self, plugin):
        # _LANG_TAG_CODES is derived from the map; a hand-maintained second
        # list would let a code be matched by the regex and then resolve to
        # None, which reads as "no signal" instead of the language it names.
        assert set(plugin._LANG_TAG_CODES) == set(plugin._LANG_TAG_TO_CODE)


class TestParseLanguagePrefs:
    """#206: the comma-separated ordered preference list."""

    @pytest.mark.parametrize("raw", ["", None, "   ", ",,,", ["en"], 7])
    def test_blank_and_non_string_yield_empty(self, plugin, raw):
        assert plugin._parse_language_prefs(raw) == []

    def test_order_is_preserved_and_codes_lowercased(self, plugin):
        assert plugin._parse_language_prefs(" EN , de,  Es ") == ["en", "de", "es"]

    def test_duplicates_dropped_keeping_first_position(self, plugin):
        assert plugin._parse_language_prefs("en, de, en") == ["en", "de"]

    def test_unknown_codes_are_kept_not_rejected(self, plugin):
        # Deliberate: no closed vocabulary. A code we cannot detect costs
        # ordering, never availability.
        assert plugin._parse_language_prefs("en, xx") == ["en", "xx"]

    def test_manifest_default_matches_code_default(self, plugin):
        import json, os
        root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
        fields = json.load(open(os.path.join(root, "plugin.json"), encoding="utf-8"))["fields"]
        field = next(f for f in fields if f["id"] == plugin._LANGUAGE_PREFS_SETTING)
        assert field["default"] == plugin._LANGUAGE_PREFS_DEFAULT


class TestRankForLanguage:
    """#206: position in the user's ordered preference list."""

    def test_no_prefs_is_flat(self, plugin):
        assert plugin._rank_for_language("anything", []) == 0

    def test_listed_languages_rank_in_order(self, plugin):
        prefs = ["en", "de"]
        eng = plugin._rank_for_language("TSN+ 09 : English Feed: x", prefs)
        ger = plugin._rank_for_language("DE: Sport 1 FHD", prefs)
        assert eng == 0 and ger == 1

    def test_no_signal_beats_an_unwanted_language(self, plugin):
        prefs = ["en"]
        unknown = plugin._rank_for_language("Generic Sports Channel 12", prefs)
        spanish = plugin._rank_for_language("ES: M+ Liga de Campeones 13", prefs)
        assert unknown < spanish

    def test_not_en_is_unwanted_when_only_english_is_asked_for(self, plugin):
        prefs = ["en"]
        accented = plugin._rank_for_language("Australia v. Turquía", prefs)
        unknown = plugin._rank_for_language("Generic Sports Channel 12", prefs)
        assert unknown < accented

    def test_not_en_is_only_unknown_when_a_foreign_language_is_asked_for(self, plugin):
        # The subtle case: "Bayern München" is accented, so it reads as
        # _LANG_NOT_EN. A user who asked for German must not have it demoted
        # BELOW the no-signal tier, because it might be the German they wanted.
        prefs = ["de", "en"]
        accented = plugin._rank_for_language("Bayern München vs Stuttgart", prefs)
        unknown = plugin._rank_for_language("Generic Sports Channel 12", prefs)
        assert accented == unknown

    def test_german_household_prefers_german_over_english(self, plugin):
        prefs = ["de", "en"]
        ger = plugin._rank_for_language("DE: Sky Sport Bundesliga 1", prefs)
        eng = plugin._rank_for_language("WC2026: BBC Scotland", prefs)
        assert ger < eng


class TestStreamSortKeyLanguagePrefs:
    """#206: a non-empty lang_prefs prepends the language rank, so every stream
    in a preferred language sorts ahead of one that is not, quality preserved
    within each language tier. Was `english_first` (#111) before #206 made the
    preference an ordered user-supplied list."""

    def test_quality_only_when_flag_off(self, plugin):
        # Default behavior unchanged: UHD non-English sorts before SD English.
        eng_sd = plugin._stream_sort_key(None, "Mexico vs South Africa SD", home="Mexico", away="South Africa")
        non_uhd = plugin._stream_sort_key(None, "Sudáfrica vs México UHD", home="Mexico", away="South Africa")
        assert non_uhd < eng_sd  # quality wins when lang_prefs defaults empty

    def test_english_low_quality_beats_non_english_high_quality(self, plugin):
        eng_sd = plugin._stream_sort_key(
            None, "Mexico vs South Africa SD", lang_prefs=["en"], home="Mexico", away="South Africa")
        non_uhd = plugin._stream_sort_key(
            None, "Sudáfrica vs México UHD", lang_prefs=["en"], home="Mexico", away="South Africa")
        assert eng_sd < non_uhd  # language is primary

    def test_quality_preserved_within_english_tier(self, plugin):
        eng_uhd = plugin._stream_sort_key(
            None, "Mexico vs South Africa UHD", lang_prefs=["en"], home="Mexico", away="South Africa")
        eng_sd = plugin._stream_sort_key(
            None, "Mexico vs South Africa SD", lang_prefs=["en"], home="Mexico", away="South Africa")
        assert eng_uhd < eng_sd  # within English, UHD before SD

    def test_unknown_sorts_between_english_and_non_english(self, plugin):
        eng = plugin._stream_sort_key(
            None, "Mexico vs South Africa HD", lang_prefs=["en"], home="Mexico", away="South Africa")
        unknown = plugin._stream_sort_key(
            None, "Generic Channel HD", lang_prefs=["en"], home="Mexico", away="South Africa")
        non_eng = plugin._stream_sort_key(
            None, "Sudáfrica vs México HD", lang_prefs=["en"], home="Mexico", away="South Africa")
        assert eng < unknown < non_eng


class TestUsBroadcastPreference:
    """stream_priority='us_preferred' breaks quality TIES toward US English
    feeds, but never overrides quality. Acceptance (Jake): the 4K Fox feed of
    USA vs Australia must be the top stream."""

    def test_us_rank_identifies_us_networks(self, plugin):
        assert plugin._us_broadcast_rank("FOX Sports 1") == plugin._US_RANK_US
        assert plugin._us_broadcast_rank("ESPN") == plugin._US_RANK_US
        assert plugin._us_broadcast_rank("FS1 4K") == plugin._US_RANK_US

    def test_us_rank_excludes_canada_and_uk(self, plugin):
        assert plugin._us_broadcast_rank("TSN 4") == plugin._US_RANK_NON_US
        assert plugin._us_broadcast_rank("Sportsnet") == plugin._US_RANK_NON_US
        assert plugin._us_broadcast_rank("BBC One") == plugin._US_RANK_NON_US

    def test_us_rank_foreign_language_us_feed_not_preferred(self, plugin):
        # ESPN Deportes is US-based but Spanish — not the preferred English feed.
        assert plugin._us_broadcast_rank("ESPN Deportes") == plugin._US_RANK_NON_US

    def test_us_rank_team_name_usa_not_false_positive(self, plugin):
        # A USMNT fixture on a Canadian feed must NOT read as US: 'USA'/'US' are
        # team names here, not broadcaster tokens (why they're excluded).
        assert plugin._us_broadcast_rank("TSN: USA vs Australia") == plugin._US_RANK_NON_US

    def test_us_breaks_tie_among_equal_quality(self, plugin):
        us = plugin._stream_sort_key({"width": 1920, "height": 1080}, "FOX Sports 1", prefer_us=True)
        non_us = plugin._stream_sort_key({"width": 1920, "height": 1080}, "TSN 4", prefer_us=True)
        assert us < non_us

    def test_quality_still_dominates_us(self, plugin):
        # A 1080p US feed must NOT beat a 2160p non-US feed: quality is primary.
        us_1080 = plugin._stream_sort_key({"width": 1920, "height": 1080}, "FOX Sports 1", prefer_us=True)
        non_us_2160 = plugin._stream_sort_key({"width": 3840, "height": 2160}, "TSN 4", prefer_us=True)
        assert non_us_2160 < us_1080

    def test_default_mode_has_no_us_tiebreak(self, plugin):
        # Without prefer_us the key carries no country term: equal-quality US and
        # non-US feeds tie (downstream src_order decides), preserving old behavior.
        us = plugin._stream_sort_key({"width": 1920, "height": 1080}, "FOX Sports 1")
        non_us = plugin._stream_sort_key({"width": 1920, "height": 1080}, "TSN 4")
        assert us == non_us

    def test_acceptance_4k_fox_usa_v_aus_is_top(self, plugin):
        # Real config: widen_stream_pool ON (lang_prefs=["en"]) AND us_preferred,
        # with realistic live feed names (no team names): "FOX 4K" is a US token
        # and now an English token; "TSN 1" is English too. Under us_preferred
        # quality leads, so the probed-4K Fox tops the 1080p TSN. The bug this
        # guards: language-first alone sank FOX below TSN (TSN-first symptom).
        kw = dict(lang_prefs=["en"], prefer_us=True, home="United States", away="Australia")
        fox_4k = plugin._stream_sort_key(
            {"width": 3840, "height": 2160, "ffmpeg_output_bitrate": 12876.0}, "FOX 4K", **kw)
        tsn_1080 = plugin._stream_sort_key(
            {"width": 1920, "height": 1080, "ffmpeg_output_bitrate": 5803.0}, "TSN 1", **kw)
        bein_es_1080 = plugin._stream_sort_key(
            {"width": 1920, "height": 1080, "ffmpeg_output_bitrate": 2748.0},
            "Bein Sports en Espanol", **kw)
        ranked = sorted(
            [("fox_4k", fox_4k), ("tsn_1080", tsn_1080), ("bein_es_1080", bein_es_1080)],
            key=lambda t: t[1])
        assert ranked[0][0] == "fox_4k", f"expected fox_4k first, got {[r[0] for r in ranked]}"

    def test_english_4k_keeps_quality_priority_in_both_modes(self, plugin):
        fox_4k = {"width": 3840, "height": 2160}
        tsn_1080 = {"width": 1920, "height": 1080}
        for prefer_us in (False, True):
            assert plugin._stream_sort_key(fox_4k, "FOX 4K", lang_prefs=["en"], prefer_us=prefer_us) < \
                   plugin._stream_sort_key(tsn_1080, "TSN 1", lang_prefs=["en"], prefer_us=prefer_us)

    def test_us_preferred_preserves_unlabelled_quality_priority(self, plugin):
        # Unknown audio is eligible, not a known unwanted language.
        assert plugin._stream_sort_key({"width": 3840, "height": 2160}, "Unlabelled 4K",
                                      lang_prefs=["en"], prefer_us=True) < \
               plugin._stream_sort_key({"width": 1920, "height": 1080}, "TSN 1",
                                      lang_prefs=["en"], prefer_us=True)


    def test_manifest_stream_priority_matches_code(self, plugin):
        # plugin.json's stream_priority option values + default MUST match the
        # code constants, or picking "Prefer US broadcasts" in the UI would
        # silently no-op (the runtime check compares against _STREAM_PRIORITY_US).
        import json
        import os
        repo = os.path.dirname(os.path.abspath(plugin.__file__))
        manifest = json.load(open(os.path.join(repo, "plugin.json"), encoding="utf-8"))
        field = next(f for f in manifest["fields"] if f["id"] == plugin._STREAM_PRIORITY_SETTING)
        values = {o["value"] for o in field["options"]}
        assert values == {plugin._STREAM_PRIORITY_QUALITY, plugin._STREAM_PRIORITY_US}
        assert field["default"] == plugin._STREAM_PRIORITY_QUALITY


class TestFinalSuppressesCloseness:
    """A final's stage is the headline; the closeness descriptor
    ("close spread" / "toss-up") is suppressed there. Jake, 2026-07-19:
    "idc that it's a close spread, it's a final." Semis/quarters keep it."""

    def _wc_final(self):
        # The real regression row: WC final, closeness 0.51 -> "close spread".
        return {
            "home": "Spain", "away": "Argentina",
            "sport_label": "FIFA World Cup",
            "closeness": 0.5095890410958905,
            "tournament_stage": "FINAL",
            "extra": {"fd_competition_code": "WC"},
        }

    def test_is_final_true_for_final(self, plugin):
        assert plugin._is_final(self._wc_final()) is True

    def test_is_final_false_for_semifinal(self, plugin):
        g = self._wc_final()
        g["tournament_stage"] = "SEMI_FINALS"
        assert plugin._is_final(g) is False

    def test_is_final_true_for_super_bowl(self, plugin):
        assert plugin._is_final({"tournament_stage": "SB"}) is True

    def test_subtitle_drops_close_spread_for_final(self, plugin):
        sub = plugin._build_subtitle(self._wc_final(), tagline="Final")
        assert sub == "Final"
        assert "spread" not in sub

    def test_subtitle_keeps_descriptor_for_semifinal(self, plugin):
        g = self._wc_final()
        g["tournament_stage"] = "SEMI_FINALS"
        sub = plugin._build_subtitle(g, tagline="Semifinal")
        assert "close spread" in sub

    def test_description_headline_drops_descriptor_for_final(self, plugin):
        desc = plugin._build_description(g=self._wc_final(), tagline="Final", placeholder=False)
        assert desc.split("\n", 1)[0] == "A Final."


class TestDescriptionHonoursSection:
    def test_deterministic_description_includes_honours_for_wc_final(self, plugin):
        g = {
            "home": "Spain", "away": "Argentina",
            "sport_label": "FIFA World Cup",
            "closeness": 0.51, "tournament_stage": "FINAL",
            "extra": {"fd_competition_code": "WC"},
        }
        desc = plugin._build_description(g=g, tagline="Final", placeholder=False)
        assert "Honours (World Cup):" in desc
        assert "Spain — 1 title (2010)" in desc
        assert "Argentina — 3 titles" in desc


class TestMaxGamesClamping:
    """#158: max_games was read with a bare int() and no bounds.

    The ceiling is not cosmetic. max_games multiplies apply's per-game network
    pre-pass, which #136 hoisted out of the DB transaction and therefore INTO
    the window where the scheduler lock is held; overshooting it expires the
    lock mid-apply and lets a second run start against the same rows (#155)."""

    def test_default_when_unset(self, plugin):
        assert plugin._resolve_max_games({}) == plugin.DEFAULT_MAX_GAMES

    def test_reads_an_ordinary_value(self, plugin):
        assert plugin._resolve_max_games({"max_games": 12}) == 12

    def test_accepts_a_numeric_string(self, plugin):
        # The UI sends a number, but a value round-tripped through settings JSON
        # can arrive as a string.
        assert plugin._resolve_max_games({"max_games": "12"}) == 12

    def test_non_numeric_falls_back_instead_of_raising(self, plugin):
        # The bare int() threw ValueError straight out of refresh, killing the
        # whole action over one bad settings value.
        for bad in ("", "abc", None, [], {}):
            assert plugin._resolve_max_games({"max_games": bad}) == plugin.DEFAULT_MAX_GAMES

    def test_clamps_above_the_ceiling(self, plugin):
        assert plugin._resolve_max_games({"max_games": 5000}) == plugin.MAX_GAMES_CEILING

    def test_clamps_below_one(self, plugin):
        for bad in (0, -1, -999):
            assert plugin._resolve_max_games({"max_games": bad}) == 1

    def test_preset_values_are_clamped_too(self, plugin):
        # Preset values are our own literals, but clamping them means a future
        # preset edit cannot quietly break the lock budget.
        for key in plugin._CURATION_PRESETS:
            if key == "manual":
                continue
            got = plugin._resolve_max_games({"curation_preset": key})
            assert 1 <= got <= plugin.MAX_GAMES_CEILING, f"preset {key} out of range"

    def test_manifest_declares_matching_bounds(self, plugin):
        # The clamp is the backstop; the manifest bounds are what stop the value
        # being entered in the first place. They must agree.
        import json
        import os
        repo = os.path.dirname(os.path.abspath(plugin.__file__))
        manifest = json.load(open(os.path.join(repo, "plugin.json"), encoding="utf-8"))
        field = next(f for f in manifest["fields"] if f["id"] == "max_games")
        assert field["min"] == 1
        assert field["max"] == plugin.MAX_GAMES_CEILING
        assert field["default"] == plugin.DEFAULT_MAX_GAMES


class TestDeletableGroupNames:
    """#157: the rename-cleanup sweep deleted a ChannelGroup whose name merely
    CONTAINED 'top' or 'matchup', which also matches Rooftop, Stop, Laptop,
    Topical and Utopia. It is the one delete in this file that did not gate on
    provenance, and the group being empty is a state the sweep itself creates
    two lines earlier by migrating our channels out."""

    @staticmethod
    def _deletable(plugin, group_name="Top Matchups", recordings="Matchups Recordings"):
        # Calls the PRODUCTION helper. An earlier version of these tests mirrored
        # the set comprehension instead, which meant reverting the real call site
        # failed none of them. Never re-implement the logic under test.
        return plugin._deletable_group_names_for(group_name, recordings)

    def test_defaults_are_deletable(self, plugin):
        d = self._deletable(plugin)
        assert plugin.DEFAULT_GROUP_NAME.lower() in d
        assert plugin.DEFAULT_RECORDINGS_GROUP.lower() in d

    def test_currently_configured_name_is_deletable(self, plugin):
        # Reclaiming a name WE create after a rename is legitimate.
        d = self._deletable(plugin, group_name="!Top Matchups")
        assert "!top matchups" in d

    def test_user_groups_that_merely_contain_top_are_not_deletable(self, plugin):
        d = self._deletable(plugin)
        for name in ("Rooftop Cams", "Stop Motion", "Laptop Streams",
                     "Topical News", "Utopia", "Top Gear", "Tops"):
            assert name.strip().lower() not in d, (
                f"{name!r} would be deleted: the substring heuristic is back"
            )

    def test_user_group_containing_matchup_is_not_deletable(self, plugin):
        d = self._deletable(plugin)
        assert "my matchup picks" not in d

    def test_match_is_case_and_whitespace_insensitive(self, plugin):
        d = self._deletable(plugin, group_name="  My Games  ")
        assert "my games" in d
        assert "  MY GAMES ".strip().lower() in d

    def test_source_no_longer_uses_a_substring_test(self, plugin):
        # The exact expression that caused the bug must not come back.
        import inspect
        src = inspect.getsource(plugin._action_apply)
        assert 'any(s in old_g.name.lower()' not in src, (
            "substring group-name heuristic reintroduced; see #157"
        )
        assert "_deletable_group_names" in src

    def test_default_group_name_matches_the_manifest_default(self, plugin):
        # DEFAULT_GROUP_NAME, the settings.get() fallback, and plugin.json's
        # default are three places the same string could drift. If they diverge,
        # a user on defaults gets a group the cleanup allowlist does not
        # recognize, and the sweep silently stops reclaiming it.
        import json
        import os
        repo = os.path.dirname(os.path.abspath(plugin.__file__))
        manifest = json.load(open(os.path.join(repo, "plugin.json"), encoding="utf-8"))
        field = next(f for f in manifest["fields"] if f["id"] == "channel_profile_name")
        assert field["default"] == plugin.DEFAULT_GROUP_NAME

    def test_action_apply_uses_the_constant_not_a_literal(self, plugin):
        import inspect
        src = inspect.getsource(plugin._action_apply)
        assert 'settings.get("channel_profile_name", DEFAULT_GROUP_NAME)' in src
        assert 'settings.get("channel_profile_name", "Top Matchups")' not in src


class TestBuildSourcesEnglishCups:
    """_build_sources wiring for the EFL Cup / FA Cup toggles (#190).

    Enable ONLY the cups so no API keys are needed and the returned list is
    just the cup source(s). These sources take no constructor arguments (no
    key, no favorites gate), so the wiring assertions are about WHICH sources
    get built, and about the toggles being independent.
    """

    def _cups(self, plugin, settings):
        from dispatcharr_ranked_matchups.sources.english_cup import (
            _EnglishDomesticCupBase,
        )
        return [
            s for s in plugin._build_sources(settings)
            if isinstance(s, _EnglishDomesticCupBase)
        ]

    def test_both_off_by_default(self, plugin):
        # Toggles OMITTED must build nothing: the manifest defaults them off,
        # and an unrequested 25-fixture cup Wednesday would be a surprise
        # change for existing installs.
        assert self._cups(plugin, {"favorites": "Tottenham"}) == []

    def test_efl_cup_toggle_builds_only_the_efl_cup(self, plugin):
        from dispatcharr_ranked_matchups.sources.english_cup import (
            EflCupSource, FaCupSource,
        )
        srcs = self._cups(plugin, {"enable_efl_cup": True})
        assert len(srcs) == 1
        assert isinstance(srcs[0], EflCupSource)
        assert not isinstance(srcs[0], FaCupSource)

    def test_fa_cup_toggle_builds_only_the_fa_cup(self, plugin):
        from dispatcharr_ranked_matchups.sources.english_cup import (
            EflCupSource, FaCupSource,
        )
        srcs = self._cups(plugin, {"enable_fa_cup": True})
        assert len(srcs) == 1
        assert isinstance(srcs[0], FaCupSource)
        assert not isinstance(srcs[0], EflCupSource)

    def test_both_toggles_coexist(self, plugin):
        srcs = self._cups(plugin, {
            "enable_efl_cup": True, "enable_fa_cup": True,
        })
        assert sorted(s.sport_prefix for s in srcs) == ["EFLCUP", "FACUP"]

    def test_cups_need_no_api_key(self, plugin):
        """ESPN's site API is keyless. A cup source must be built even with
        every key setting blank, unlike the Football-Data.org competitions,
        which _build_sources gates on `fd_key`. This is the whole reason the
        cups do not go through _make_soccer: FD.org would 403 them."""
        srcs = self._cups(plugin, {
            "enable_efl_cup": True,
            "football_data_api_key": "",
            "odds_api_key": "",
            "cfbd_api_key": "",
        })
        assert len(srcs) == 1

    def test_cups_are_not_gated_by_the_friendlies_favorites_setting(self, plugin):
        """Deliberate asymmetry with the friendlies sources. A friendly is an
        exhibition whose only claim to a slot is the favorite signal; a cup tie
        has real elimination stakes, so a quarterfinal between two clubs the
        user does not follow is a genuine top matchup. If a favorites gate is
        ever added here it must be its own setting, not this one."""
        srcs = self._cups(plugin, {
            "enable_efl_cup": True,
            "favorites": "",
            "friendlies_favorites_only": True,
        })
        assert len(srcs) == 1
        for s in srcs:
            assert not hasattr(s, "favorites_only")

    def test_manifest_cup_field_matches_code(self, plugin):
        # plugin.json must declare the English cups select (#208 merged the
        # two cup toggles into it) offering exactly Off, each cup, and both,
        # default Off, or the leagues _build_sources reads could never be
        # switched on from the UI. Mirrors
        # test_manifest_club_friendlies_field_matches_code.
        import json
        import os
        repo = os.path.dirname(os.path.abspath(plugin.__file__))
        manifest = json.load(
            open(os.path.join(repo, "plugin.json"), encoding="utf-8")
        )
        field = next(
            (f for f in manifest["fields"] if f["id"] == "english_cups"), None,
        )
        assert field is not None, "english_cups missing from plugin.json"
        assert field["type"] == "select"
        assert field["default"] == "off"
        assert [o["value"] for o in field["options"]] == ["off", "efl", "fa", "both"]
        assert field.get("help_text"), "english_cups has no help_text"

    def test_manifest_help_text_records_why_espn_not_football_data(self, plugin):
        """The 403 is the whole reason this source exists rather than a
        COMPETITIONS entry. A future maintainer reading only the settings UI
        should learn that, so the help text must keep saying it."""
        import json
        import os
        repo = os.path.dirname(os.path.abspath(plugin.__file__))
        manifest = json.load(
            open(os.path.join(repo, "plugin.json"), encoding="utf-8")
        )
        field = next(f for f in manifest["fields"] if f["id"] == "english_cups")
        help_text = field["help_text"]
        assert "ESPN" in help_text
        assert "Football-Data.org" in help_text
        assert "403" in help_text


def _stream_stub(sid, name, group_id=None, stats=None):
    """Minimal stand-in for a Stream row, matching what _pool_entry_key reads."""
    return types.SimpleNamespace(
        id=sid, name=name, channel_group_id=group_id, stream_stats=stats or {},
    )


class TestGroupPolicyParsing:
    """#206: the two per-group settings. Two lists, not one three-state field,
    because demoting a group and excluding it differ in availability."""

    def test_blank_settings_yield_empty_sets(self, plugin):
        fallback, excluded = plugin._group_policy({})
        assert fallback == frozenset() and excluded == frozenset()

    def test_names_are_casefolded_for_matching(self, plugin):
        fallback, excluded = plugin._group_policy({
            "fallback_only_groups": "Sports | DE Sports",
            "excluded_groups": "Latino | Sports , Adult | XXX",
        })
        assert fallback == frozenset({"sports | de sports"})
        assert excluded == frozenset({"latino | sports", "adult | xxx"})

    def test_group_names_may_contain_pipes(self, plugin):
        # Real group names look like "Sports | DE Sports"; only the COMMA
        # separates entries, so a pipe inside a name must survive parsing.
        fallback, _ = plugin._group_policy({"fallback_only_groups": "Germany | Sports"})
        assert fallback == frozenset({"germany | sports"})

    def test_the_two_lists_are_independent(self, plugin):
        fallback, excluded = plugin._group_policy({"excluded_groups": "A"})
        assert fallback == frozenset() and excluded == frozenset({"a"})

    @pytest.mark.parametrize("setting_attr", [
        "_FALLBACK_ONLY_GROUPS_SETTING", "_EXCLUDED_GROUPS_SETTING",
    ])
    def test_manifest_declares_each_setting_with_a_blank_default(self, plugin, setting_attr):
        import json
        fields = json.load(open(os.path.join(REPO_ROOT, "plugin.json"), encoding="utf-8"))["fields"]
        field = next(f for f in fields if f["id"] == getattr(plugin, setting_attr))
        assert field["type"] == "multiselect"
        # Blank by default: neither list may silently drop or demote a stream on
        # a fresh install. #138 wanted the global sweep and must keep working.
        assert field["default"] == []


class TestPoolEntryKeyPolicy:
    """#206: _pool_entry_key is the single enforcement point shared by the
    channel-donated and Path C pool branches."""

    # Stream ids 10/11 stand in for the two candidates; policy arrives as
    # resolved ID SETS (see _streams_in_groups), not group names.
    _KW = dict(
        lang_prefs=["en"], prefer_us=False, home="Bayern Munich", away="Dortmund",
        curated_ids=set(), fallback_only_ids=frozenset(), excluded_ids=frozenset(),
    )

    def _key(self, plugin, stream, **over):
        kw = dict(self._KW); kw.update(over)
        return plugin._pool_entry_key(stream, stream.name, **kw)

    def test_excluded_group_returns_none(self, plugin):
        s = _stream_stub(10, "Bundesliga 01: Bayern Munich vs Dortmund", group_id=1)
        assert self._key(plugin, s, excluded_ids=frozenset({10})) is None

    def test_group_not_in_any_list_is_unaffected(self, plugin):
        s = _stream_stub(10, "EPL01: Bayern Munich vs Dortmund", group_id=2)
        assert self._key(plugin, s, excluded_ids=frozenset({99})) is not None

    def test_an_empty_policy_set_excludes_nothing(self, plugin):
        s = _stream_stub(10, "Some Feed", group_id=None)
        assert self._key(plugin, s, excluded_ids=frozenset()) is not None

    def test_fallback_only_group_sorts_behind_everything(self, plugin):
        german = _stream_stub(10, "Bayern Munich vs Dortmund UHD", group_id=1)
        english = _stream_stub(11, "Bayern Munich vs Dortmund SD", group_id=2)
        fb = frozenset({10})   # the German feed's stream id
        assert self._key(plugin, english, fallback_only_ids=fb) < \
               self._key(plugin, german, fallback_only_ids=fb)

    def test_fallback_only_beats_curated(self, plugin):
        # Explicit user policy outranks the inferred provenance signal: a
        # demoted group stays demoted even for a stream the user curated.
        demoted_curated = _stream_stub(10, "Feed A", group_id=1)
        plain_uncurated = _stream_stub(11, "Feed B", group_id=2)
        kw = dict(fallback_only_ids=frozenset({10}), curated_ids={10})
        assert self._key(plugin, plain_uncurated, **kw) < self._key(plugin, demoted_curated, **kw)

    def test_curated_stream_outranks_uncurated_at_equal_quality(self, plugin):
        curated = _stream_stub(10, "Bayern Munich vs Dortmund", group_id=2)
        uncurated = _stream_stub(11, "Bayern Munich vs Dortmund", group_id=2)
        assert self._key(plugin, curated, curated_ids={10}) < \
               self._key(plugin, uncurated, curated_ids={10})

    def test_curated_outranks_higher_quality_uncurated(self, plugin):
        """The #206 report, reduced: an uncurated German backup must not lead.

        Provenance is the OUTERMOST key, so a curated SD feed beats an
        uncurated UHD one. Without that, the 4K German backup wins on quality.
        """
        curated_sd = _stream_stub(10, "Bayern Munich vs Dortmund SD", group_id=2)
        uncurated_uhd = _stream_stub(11, "Bayern Munich vs Dortmund UHD", group_id=1)
        assert self._key(plugin, curated_sd, curated_ids={10}) < \
               self._key(plugin, uncurated_uhd, curated_ids={10})

    def test_provenance_leads_even_under_us_preferred(self, plugin):
        # us_preferred puts quality ahead of LANGUAGE, but provenance is about
        # the user's own curation and stays outermost in both modes.
        curated = _stream_stub(10, "Bayern Munich vs Dortmund SD", group_id=2)
        uncurated = _stream_stub(11, "ESPN 4K", group_id=2,
                                 stats={"width": 3840, "height": 2160})
        assert self._key(plugin, curated, curated_ids={10}, prefer_us=True) < \
               self._key(plugin, uncurated, curated_ids={10}, prefer_us=True)

    def test_a_bare_stream_stub_is_tolerated(self, plugin):
        # The offline replay harness and fake-ORM build lightweight stubs; the
        # key must need nothing beyond id / name / stream_stats.
        s = types.SimpleNamespace(id=10, name="Feed", stream_stats={})
        assert self._key(plugin, s) is not None


class TestCuratedStreamIdsContract:
    """#206: source-level, because plugin.py needs Django to import and
    _curated_stream_ids is a pure ORM query. The two properties asserted here
    are the two ways the query is wrong in a way nothing else would catch."""

    def _src(self):
        with open(os.path.join(REPO_ROOT, "plugin.py"), encoding="utf-8") as fh:
            return fh.read()

    def _code(self):
        """_curated_stream_ids' body with its docstring stripped.

        The docstring deliberately NAMES the forbidden query shape
        ("channels__isnull") as a DO-NOT, so a naive substring check over the
        whole body would fail on the very comment that documents the trap.
        """
        src = self._src()
        i = src.index("def _curated_stream_ids(")
        body = src[i:src.index("\ndef ", i + 10)]
        head, _, rest = body.partition('"""')
        _doc, _, code = rest.partition('"""')
        return head + code

    def test_excludes_our_own_virtual_channels(self):
        """Without this, provenance is self-reinforcing: every apply promotes
        the streams the previous apply attached, so an uncurated feed reads as
        curated from its second run on. Measured on a live instance: 34 streams
        were attached ONLY to plugin-owned channels."""
        assert '_owned_tvg_id_q("channel__")' in self._code()

    def test_queries_the_through_table_not_the_m2m(self):
        """`Stream.objects.filter(channels__isnull=False).exclude(...)` looks
        equivalent and is not: `channels` is multi-valued, so the exclude also
        drops streams attached to BOTH a real channel and one of ours (95 on
        that same instance), which are exactly the curated ones."""
        code = self._code()
        assert "ChannelStream.objects" in code
        assert "channels__isnull" not in code
        # And the DO-NOT that explains why must survive in the docstring.
        assert "channels__isnull" in self._src()

    def test_apply_reads_it_once_not_per_game(self):
        # A per-game call would issue one query per matchup channel. Count
        # CALL sites only: the `def` line matches the same substring.
        src = self._src()
        calls = src.count("_curated_stream_ids()") - src.count("def _curated_stream_ids()")
        assert calls == 1


class _FakeStreamQS:
    """Minimal stand-in for `channel.streams` / `Stream.objects`."""

    def __init__(self, rows):
        self._rows = list(rows)

    def all(self):
        return self

    def only(self, *_a):
        return self

    def filter(self, id__in=None):
        return _FakeStreamQS([r for r in self._rows if r.id in set(id__in or [])])

    def values_list(self, *fields, flat=False):
        vals = [getattr(r, fields[0]) for r in self._rows]
        return vals if flat else [(v,) for v in vals]

    def __iter__(self):
        return iter(self._rows)


class _FakeChannel:
    def __init__(self, name, streams):
        self.name = name
        self.streams = _FakeStreamQS(streams)


class _FakeStreamModel:
    def __init__(self, rows):
        self.objects = _FakeStreamQS(rows)


class TestBuildStreamPool:
    """#206 review findings 1, 2 and 4, as BEHAVIOURAL tests.

    These were source-level assertions against the apply's structure until
    `_build_stream_pool` was extracted with `select_streams_for_game` and the
    Stream model injected. The extraction is what makes the real defects
    reachable from a test: each case below published a non-placeholder channel
    with zero streams, and for an existing channel deleted its old membership
    on the way out.
    """

    GAME = {"home": "Bayern Munich", "away": "Dortmund"}

    def _build(self, plugin, sources, explicit, all_streams=(), **over):
        from dispatcharr_ranked_matchups.matcher import select_streams_for_game
        kw = dict(
            field_event=False,
            home_kws=["bayern", "munich"],
            away_kws=["dortmund"],
            select_streams_for_game=select_streams_for_game,
            stream_model=_FakeStreamModel(all_streams),
            lang_prefs=["en"], prefer_us=False,
            curated_ids=set(), fallback_only_ids=frozenset(),
            excluded_ids=frozenset(),
        )
        kw.update(over)
        return plugin._build_stream_pool(sources, list(explicit), self.GAME, **kw)

    def test_a_source_donating_only_excluded_streams_yields_nothing(self, plugin):
        st = _stream_stub(10, "Bayern Munich vs Dortmund")
        ids, _foreign, dropped = self._build(
            plugin, [_FakeChannel("DE Feed", [st])], [],
            excluded_ids=frozenset({10}))
        assert ids == []
        assert dropped == {10}

    def test_a_source_whose_only_live_stream_names_another_game_yields_nothing(self, plugin):
        """Review finding 1, and the reason the cheap proxy was wrong.

        The channel owns an EXCLUDED stream for this game plus a NON-excluded
        stream for a different game. "Does it own a non-excluded stream?" says
        yes; what it actually donates is nothing, because the matchup-name gate
        drops the other game's feed.
        """
        mine = _stream_stub(10, "Bayern Munich vs Dortmund")
        theirs = _stream_stub(11, "Arsenal vs Chelsea")
        ids, foreign, dropped = self._build(
            plugin, [_FakeChannel("Mixed", [mine, theirs])], [],
            excluded_ids=frozenset({10}))
        assert ids == [], "a channel donating nothing must yield an empty pool"
        assert dropped == {10}
        assert foreign == 1

    def test_a_source_with_zero_streams_yields_nothing(self, plugin):
        """Review finding 2. `if sids and sids <= excluded_ids` let an empty
        channel through, because an empty set is not a subset worth dropping."""
        ids, _f, _d = self._build(plugin, [_FakeChannel("Empty", [])], [])
        assert ids == []

    def test_an_explicit_id_for_a_deleted_stream_yields_nothing(self, plugin):
        """Review finding 2, second half, and PRE-EXISTING: a cached stream id
        can name a feed the provider dropped between refresh and apply."""
        ids, _f, _d = self._build(plugin, [], [999], all_streams=[])
        assert ids == []

    def test_a_partially_excluded_source_still_donates_the_rest(self, plugin):
        # Dropping a whole channel because SOME of its streams are excluded
        # would over-apply the policy.
        bad = _stream_stub(10, "Bayern Munich vs Dortmund UHD")
        good = _stream_stub(11, "Bayern Munich vs Dortmund HD")
        ids, _f, dropped = self._build(
            plugin, [_FakeChannel("Mixed", [bad, good])], [],
            excluded_ids=frozenset({10}))
        assert ids == [11]
        assert dropped == {10}

    def test_the_same_excluded_stream_on_two_sources_counts_once(self, plugin):
        """Review finding 4. A counter incremented per source reported "2
        excluded-group streams skipped" for one distinct stream."""
        shared = _stream_stub(10, "Bayern Munich vs Dortmund")
        ids, _f, dropped = self._build(
            plugin,
            [_FakeChannel("A", [shared]), _FakeChannel("B", [shared])],
            [], excluded_ids=frozenset({10}))
        assert ids == []
        assert dropped == {10}, "distinct ids, not an increment per source"

    def test_explicit_exclusions_are_counted(self, plugin):
        """Also finding 4: filtering explicit_stream_ids incremented nothing."""
        st = _stream_stub(10, "Bayern Munich vs Dortmund")
        ids, _f, dropped = self._build(
            plugin, [], [10], all_streams=[st], excluded_ids=frozenset({10}))
        assert ids == []
        assert dropped == {10}

    def test_a_field_event_keeps_every_stream(self, plugin):
        # Field events are single-sided and their feed naming is delicate
        # (#135), so the matchup-name gate must not run.
        a = _stream_stub(10, "UFC 250 Prelims")
        b = _stream_stub(11, "UFC 250 Main Card")
        ids, foreign, _d = self._build(
            plugin, [_FakeChannel("UFC", [a, b])], [], field_event=True)
        assert sorted(ids) == [10, 11]
        assert foreign == 0

    def test_provenance_orders_the_pool(self, plugin):
        uncurated = _stream_stub(10, "Bayern Munich vs Dortmund UHD")
        curated = _stream_stub(11, "Bayern Munich vs Dortmund SD")
        ids, _f, _d = self._build(
            plugin, [_FakeChannel("A", [uncurated, curated])], [],
            curated_ids={11})
        assert ids == [11, 10], "curated must lead even at lower quality"


class TestPlaceholderDecisionUsesTheRealPool:
    """#206 review findings 1 and 2, at the call site.

    The behavioural tests above prove the pool is right; these prove the apply
    ASKS it. Source-level because the apply path needs Django to import, and
    because the ORDER of these statements is the correctness argument: the
    decision sits above `seen_markers.add(marker)`, and a `continue` below that
    line strands the game's existing channel at phase 0's parking number
    (measured live 2026-08-29, 22 channels at 1400-1421).
    """

    def _src(self):
        with open(os.path.join(REPO_ROOT, "plugin.py"), encoding="utf-8") as fh:
            return fh.read()

    def test_the_pool_is_built_before_the_placeholder_decision(self):
        src = self._src()
        assert src.index("source_streams, _foreign_n, _policy_ids = _build_stream_pool(")             < src.index("if not source_streams:")

    def test_the_placeholder_decision_is_above_the_seen_marker_line(self):
        src = self._src()
        # A game is seen exactly when it has a plan (#288).
        add = min(m.start() for m in re.finditer(
            r"^[ \t]*prep_by_marker\[marker\] = SimpleNamespace\($", src, re.M))
        assert src.index("if not source_streams:") < add

    def test_the_decision_keys_on_the_pool_not_on_named_candidates(self):
        """`source or explicit_stream_ids` says a candidate was NAMED, not that
        anything survived exclusion, the name gate, and still exists."""
        src = self._src()
        assert "if not source_streams:" in src
        assert "if not source and not explicit_stream_ids:" not in src

    def test_the_pool_is_built_exactly_once(self):
        # A second build would let the two disagree again, which is the whole
        # defect class this restructure closes.
        src = self._src()
        assert src.count("_build_stream_pool(") - src.count("def _build_stream_pool(") == 1

    def test_the_policy_counter_is_a_set_of_distinct_ids(self):
        src = self._src()
        assert "policy_dropped_stream_ids: set = set()" in src
        assert "len(policy_dropped_stream_ids)" in src


class TestDetectorPrecedenceRegressions:
    """#206 review findings. Each case here was a defect an external review
    found in the first cut; all are ordering or regex-shape bugs whose wrong
    answer looks exactly like a right one."""

    def test_explicit_audio_label_beats_a_market_tag(self, plugin):
        # "AU | Spanish Feed" resolved to English from the AU tag, and
        # "MX | English Feed" to Spanish from MX. An explicit audio label is
        # the strongest evidence in the name; a market tag is not.
        assert plugin._detect_stream_language("AU | Spanish Feed") == "es"
        assert plugin._detect_stream_language("MX | English Feed") == "en"

    def test_english_broadcaster_beats_an_accented_proper_noun(self, plugin):
        # An accent says nothing about commentary when a broadcaster is named:
        # São Paulo / München / Köln are just spellings.
        assert plugin._detect_stream_language("BBC | São Paulo vs Santos") == "en"
        assert plugin._detect_stream_language("ITV | Köln vs Hoffenheim") == "en"

    def test_accent_still_wins_over_the_team_name_inference(self, plugin):
        # The measured case this ordering must NOT break: the English tokens
        # "Arabia" and "Uruguay" both hit, and the í is the reliable tell.
        n = "US (Peacock 061) |  Arabia Saudí v. Uruguay (2026-06-15 17:00:00)"
        assert plugin._detect_stream_language(n, "Saudi Arabia", "Uruguay") == plugin._LANG_NOT_EN

    @pytest.mark.parametrize("name", [
        "DE 4K Bayern Munich vs Dortmund",
        "DE [FHD] Sport",
        "DE (HD) Sportdigital",
    ])
    def test_bare_tag_admits_digits_and_brackets(self, plugin, name):
        # The lookahead used to demand [A-Z], so these missed the tag entirely
        # and fell through to the team-name inference, reading GERMAN as English.
        assert plugin._detect_stream_language(name, "Bayern Munich", "Dortmund") == "de"

    def test_lowercase_word_after_a_code_is_still_not_a_tag(self, plugin):
        # Widening the lookahead must not reopen the "No Scheduled Event" hole.
        # The uppercase-only CODE is what closes it.
        assert plugin._detect_stream_language("EFL36ⓧ| No Scheduled Event") is None

    def test_earliest_tag_by_position_wins(self, plugin):
        # Resolving delimited-before-bare made this Spanish, so changing a later
        # tag's punctuation flipped the answer.
        assert plugin._detect_stream_language("DE Sky Sport | ES: Telemundo") == "de"

    def test_feed_marker_requires_a_word_boundary(self, plugin):
        # "GERMAN FEED" is a prefix of "GERMAN FEEDBACK", so a bare substring
        # test read this as German.
        assert plugin._detect_stream_language("German Feedback Channel") is None
        assert plugin._detect_stream_language("Italian Feedback") is None
        # And the real form still resolves.
        assert plugin._detect_stream_language("TSN+ 11 : German Feed: WC") == "de"
        # "English Feedback" is deliberately NOT here: it resolves to English
        # via the " ENGLISH " provider token, which is a separate and correct
        # signal, not the feed-marker bug.
        assert plugin._detect_stream_language("English Feedback") == "en"

    def test_region_subtags_are_normalised(self, plugin):
        # "en-US" parsed fine and then matched nothing, because the detector
        # only ever emits primary subtags.
        assert plugin._parse_language_prefs("en-US, de_DE") == ["en", "de"]
        assert plugin._parse_language_prefs("en-US, en-GB") == ["en"]

    def test_snapshot_provenance_matches_live_provenance(self):
        """`tools/export_snapshot.py` COPIES plugin.py's channel-ownership
        constants, and the copies must agree or an offline replay silently
        disagrees with production about which streams are curated.

        The duplication is deliberate and cannot be extracted: the exporter is
        `docker cp`-ed into the container ALONE and run from /tmp, so it cannot
        import the plugin package, and importing plugin.py would start the
        scheduler thread inside a script that must stay inert against the live
        DB. So the copies are policed here instead, which is this repo's
        standard move for a contract plugin.py cannot export.

        Pins BOTH constants. An earlier version pinned only the legacy markers,
        which left the far more likely edit -- renaming TVG_ID_PREFIX -- free to
        desync provenance with nothing reporting it.
        """
        with open(os.path.join(REPO_ROOT, "tools", "export_snapshot.py"),
                  encoding="utf-8") as fh:
            exp = fh.read()
        with open(os.path.join(REPO_ROOT, "plugin.py"), encoding="utf-8") as fh:
            src = fh.read()

        def _literal(text, name):
            i = text.index(name)
            line = text[i:text.index("\n", i)]
            return re.findall(r'"([^"]+)"', line)

        # Positive control FIRST: a parse that silently returns [] would make
        # every assertion below vacuous, and this test's whole job is to be the
        # thing that notices a desync.
        prefix = _literal(src, "TVG_ID_PREFIX = ")
        legacy = _literal(src, "_OWNED_TVG_ID_LEGACY_MARKERS: tuple = ")
        assert prefix, "failed to parse TVG_ID_PREFIX out of plugin.py"
        assert legacy, "failed to parse _OWNED_TVG_ID_LEGACY_MARKERS out of plugin.py"

        exp_prefix = _literal(exp, "TVG_ID_PREFIX = ")
        exp_legacy = _literal(exp, "OWNED_LEGACY_MARKERS = ")
        assert exp_prefix == prefix, (
            f"exporter TVG_ID_PREFIX {exp_prefix} != plugin.py {prefix}; "
            "offline replay provenance would disagree with production"
        )
        assert exp_legacy == legacy, (
            f"exporter legacy markers {exp_legacy} != plugin.py {legacy}"
        )


class TestManifestFieldsSurviveTheSerializer:
    """Dispatcharr's PluginFieldSerializer SILENTLY DROPS a malformed field
    entry (it logs `Invalid plugin field entry ignored:` and moves on), so a
    typo in plugin.json costs a setting that simply never appears in the UI
    with nothing in the plugin reporting it.

    Mirrors the serializer's real contract, read off PluginFieldSerializer in a
    live Dispatcharr 0.30.0 container on 2026-08-31 (every key below is a
    CharField or a ChoiceField there, and none of them accepts null), and
    re-read at v0.34.1 on 2026-11-19 (#358), which added `section`,
    `collapsed`, `columns`, `accept`, `max_size` and `rows`, and the types in
    `apps/plugins/field_versions.py`. The 0.34 types and attributes need
    `manifest_version` 1 or later; below that the loader DROPS the type and
    STRIPS the attribute (`_normalize_fields`), checked here too.

    HONEST LIMIT, and it matters: this is a COPY of the contract, not the
    serializer itself. Dispatcharr is not importable from the test container, so
    these checks cannot notice UPSTREAM DRIFT -- if a future release adds a
    required key or narrows a type, this file stays green and the field is
    dropped in the UI anyway. Treat a pass here as "no manifest typo", not as
    "validated against Dispatcharr". Re-read PluginFieldSerializer after any
    Dispatcharr upgrade; the three #206 fields were additionally validated
    against the real serializer in a live 0.30.0 container.
    """

    # Keys the serializer declares as CharField. A null in any of them is
    # REJECTED upstream and the whole field is then discarded, which the
    # allowed-keys check alone cannot see: `"placeholder": null` uses a
    # perfectly legal key and still loses the setting.
    NON_NULL_STRING_KEYS = frozenset({
        "id", "label", "type", "help_text", "description", "placeholder",
        "input_type",
    })

    # Declared keys, exactly as the serializer has them.
    ALLOWED_KEYS = frozenset({
        "id", "label", "type", "default", "help_text", "description",
        "placeholder", "input_type", "min", "max", "step", "value", "options",
        "section", "collapsed", "columns", "accept", "max_size", "rows",
    })
    REQUIRED_KEYS = frozenset({"id", "type"})
    VALID_TYPES = frozenset({
        "boolean", "info", "number", "select", "string", "text",
        "multiselect", "section", "table", "file",
    })
    # field_versions.py at v0.34.1: min_manifest_version 1 for each.
    V1_TYPES = frozenset({"multiselect", "section", "table", "file"})
    V1_KEYS = frozenset({"section", "collapsed", "columns", "accept", "max_size", "rows"})
    COLUMN_TYPES = frozenset({"string", "number", "boolean", "select"})

    @pytest.fixture(scope="class")
    @staticmethod
    def fields():
        # staticmethod: a class-scoped fixture declared as an instance method is
        # deprecated in pytest 8 and warns on every run. The fixture decorator
        # goes OUTSIDE it: pytest 9 warns on the reverse order.
        import json
        with open(os.path.join(REPO_ROOT, "plugin.json"), encoding="utf-8") as fh:
            return json.load(fh)["fields"]

    def test_the_fixture_actually_loaded_fields(self, fields):
        # Positive control: an empty list would make every check below vacuous.
        assert len(fields) > 50

    def test_no_field_carries_a_key_the_serializer_would_reject(self, fields):
        offenders = [
            (f.get("id"), sorted(set(f) - self.ALLOWED_KEYS))
            for f in fields if set(f) - self.ALLOWED_KEYS
        ]
        assert not offenders, f"unknown keys would drop these fields: {offenders}"

    def test_every_field_has_the_required_keys(self, fields):
        offenders = [f for f in fields if not self.REQUIRED_KEYS <= set(f)]
        assert not offenders, f"fields missing id/type: {offenders}"

    def test_every_type_is_one_the_serializer_accepts(self, fields):
        bad = [(f["id"], f["type"]) for f in fields
               if f["type"] not in self.VALID_TYPES]
        assert not bad, f"invalid field types: {bad}"

    def test_select_fields_carry_options_with_value_and_label(self, fields):
        # PluginFieldOptionSerializer requires `value`; a select with no options
        # renders as an empty dropdown the user cannot set.
        for f in fields:
            if f["type"] != "select":
                continue
            assert f.get("options"), f"{f['id']} is a select with no options"
            for o in f["options"]:
                assert "value" in o, f"{f['id']} option missing value: {o}"
                assert "label" in o, f"{f['id']} option missing label: {o}"

    def test_field_ids_are_unique(self, fields):
        ids = [f["id"] for f in fields]
        dupes = {i for i in ids if ids.count(i) > 1}
        assert not dupes, f"duplicate field ids shadow each other in the UI: {dupes}"

    def test_no_declared_string_key_is_null(self, fields):
        """Review finding 6. A null in a CharField makes the serializer reject
        the entry and the loader drop the field silently."""
        offenders = []
        for f in fields:
            for k in self.NON_NULL_STRING_KEYS & set(f):
                if f[k] is None:
                    offenders.append((f.get("id"), k))
        assert not offenders, f"null values in string keys: {offenders}"

    def test_no_select_option_carries_a_null(self, fields):
        # PluginFieldOptionSerializer requires `value` and it is a CharField, so
        # `"value": null` passes a key-presence check and fails upstream.
        offenders = []
        for f in fields:
            for o in f.get("options") or []:
                for k in ("value", "label"):
                    if o.get(k) is None:
                        offenders.append((f["id"], k, o))
        assert not offenders, f"null values in select options: {offenders}"

    def test_declared_string_keys_hold_strings(self, fields):
        # A number or bool where the serializer wants a CharField is the same
        # class of silent drop. `default` is deliberately excluded: it is
        # untyped upstream and legitimately holds bools and numbers.
        offenders = []
        for f in fields:
            for k in self.NON_NULL_STRING_KEYS & set(f):
                if not isinstance(f[k], str):
                    offenders.append((f.get("id"), k, type(f[k]).__name__))
        assert not offenders, f"non-string values in string keys: {offenders}"

    def test_the_034_features_have_the_manifest_version_they_need(self, fields):
        import json
        with open(os.path.join(REPO_ROOT, "plugin.json"), encoding="utf-8") as fh:
            version = json.load(fh).get("manifest_version", 0)
        uses = [f["id"] for f in fields
                if f["type"] in self.V1_TYPES or self.V1_KEYS & set(f)]
        assert uses, "positive control: the manifest uses 0.34 field features (#358)"
        assert version >= 1, f"manifest_version {version} drops or strips: {uses}"

    def test_table_columns_match_the_column_serializer(self, fields):
        tables = [f for f in fields if f["type"] == "table"]
        assert tables, "positive control: the manifest has table fields (#358)"
        for f in tables:
            assert f.get("columns"), f"{f['id']} is a table with no columns"
            for c in f["columns"]:
                assert isinstance(c.get("id"), str) and c["id"], (f["id"], c)
                assert c.get("type") in self.COLUMN_TYPES, (f["id"], c)
                if c["type"] == "select":
                    assert c.get("options"), (f["id"], c)
                    for o in c["options"]:
                        assert isinstance(o.get("value"), str), (f["id"], o)
                        assert isinstance(o.get("label"), str), (f["id"], o)

    def test_every_section_reference_names_a_declared_section(self, fields):
        sections = [f["id"] for f in fields if f["type"] == "section"]
        assert sections, "positive control: the manifest declares sections (#358)"
        dangling = [(f["id"], f["section"]) for f in fields
                    if "section" in f and f["section"] not in sections]
        # An undeclared section renders the field ungrouped (Plugins.md).
        assert not dangling, f"fields naming an undeclared section: {dangling}"

    def test_the_three_new_206_fields_are_present(self, fields):
        by_id = {f["id"]: f for f in fields}
        for fid in ("language_preferences", "fallback_only_groups", "excluded_groups"):
            assert fid in by_id, f"{fid} missing from the manifest"
            # language_preferences is ordered text; the two group lists are
            # pickers since #358, whose options get_fields reads from the DB.
            expected = "string" if fid == "language_preferences" else "multiselect"
            assert by_id[fid]["type"] == expected
            # help_text is what the user reads to understand a free-text field;
            # a string setting with no guidance is unusable.
            assert by_id[fid].get("help_text")


class TestKeptForRecordingChannelsHonourExclusion:
    """#206 review finding 3.

    A channel kept for an active recording (#146) never reaches the write loop,
    so its ChannelStream rows survive untouched. If the user excludes one of
    those streams' groups afterwards, it stays attached forever and quietly
    contradicts "excluded streams are never attached". Source-level: the apply
    path needs Django, and the surrounding code is a queryset delete.
    """

    def _src(self):
        with open(os.path.join(REPO_ROOT, "plugin.py"), encoding="utf-8") as fh:
            return fh.read()

    def test_membership_is_stripped_from_kept_channels(self):
        src = self._src()
        assert "if kept_stale and excluded_ids:" in src
        i = src.index("if kept_stale and excluded_ids:")
        block = src[i:i + 500]
        assert "ChannelStream.objects.filter(" in block
        assert "stream_id__in=excluded_ids" in block

    def test_only_membership_is_deleted_not_the_channel_or_recording(self):
        """The channel is kept ON PURPOSE. Deleting it, or the Recording, would
        destroy the thing #146 exists to protect."""
        src = self._src()
        i = src.index("if kept_stale and excluded_ids:")
        block = src[i:src.index("# Restore kept channels", i)]
        assert "Channel.objects" not in block
        assert "Recording.objects" not in block

    def test_the_strip_runs_only_when_a_policy_exists(self):
        # `excluded_ids` empty must not issue a query, let alone a delete.
        src = self._src()
        assert "if kept_stale and excluded_ids:" in src



class TestCurrentStandingsTableSelector:
    """#209: the shared rule for which table may be described as "this
    season". Lives in _util because both the LLM prompt builder and the
    deterministic description path need the identical answer."""

    _SEED = [{"name": "Arsenal FC", "position": 1, "points": 85, "played": 0}]
    _CURRENT = [{"name": "Arsenal FC", "position": 3, "points": 6, "played": 2}]

    def test_prefers_the_explicit_current_table(self):
        got = current_standings_table({
            "standings_table": self._SEED,
            "standings_table_current": self._CURRENT,
            "standings_seeded": True,
        })
        assert got == self._CURRENT

    def test_seeded_legacy_row_yields_nothing_rather_than_the_prior(self):
        assert current_standings_table({"standings_table": self._SEED, "standings_seeded": True}) == []

    def test_unseeded_legacy_row_falls_back_to_standings_table(self):
        assert current_standings_table({"standings_table": self._CURRENT}) == self._CURRENT

    def test_missing_everything_is_empty(self):
        assert current_standings_table({}) == []


class TestDeterministicPostureUsesCurrentTable:
    """The deterministic description is what ships whenever the LLM path is
    off or fails, so #209's seeded falsehood reached it too."""

    def test_posture_line_reports_current_position_not_the_seed(self, plugin):
        g = {
            "home": "Arsenal FC",
            "away": "Chelsea FC",
            "extra": {
                "standings_table": [
                    {"name": "Arsenal FC", "position": 1, "points": 85, "played": 0},
                    {"name": "Chelsea FC", "position": 10, "points": 52, "played": 0},
                ],
                "standings_table_current": [
                    {"name": "Arsenal FC", "position": 3, "points": 6, "played": 2},
                    {"name": "Chelsea FC", "position": 4, "points": 6, "played": 2},
                ],
                "standings_seeded": True,
            },
        }
        line = plugin._build_standings_posture_line(g)
        assert "are 3rd on 6 points" in line
        assert "85 points" not in line and "85 pts" not in line

    def test_seeded_row_without_current_table_renders_no_posture(self, plugin):
        g = {
            "home": "Arsenal FC",
            "away": "Chelsea FC",
            "extra": {
                "standings_table": [
                    {"name": "Arsenal FC", "position": 1, "points": 85, "played": 0},
                ],
                "standings_seeded": True,
            },
        }
        assert plugin._build_standings_posture_line(g) is None


class TestCatchupDetectionUsesCurrentTable:
    def test_seeded_row_still_detects_a_catchup_fixture(self, plugin):
        """With only the seeded table (every `played` forced to 0) max(played)
        is 0 and no fixture could ever look like a catch-up. The current table
        restores the signal."""
        g = {
            "extra": {
                "matchday": 3,
                "standings_table": [
                    {"name": "A", "position": 1, "points": 85, "played": 0},
                ],
                "standings_table_current": [
                    {"name": "A", "position": 1, "points": 9, "played": 5},
                ],
                "standings_seeded": True,
            }
        }
        assert plugin._is_catchup_matchday(g) is True


class TestImpactNarrativesUseCurrentTable:
    """#209, third location. The "rooting against X" prose fed both the EPG
    description and the LLM prompt, and inside the seed window it was built
    from last season's points."""

    _SEED = [
        {"name": "Arsenal FC", "position": 1, "points": 85, "played": 0},
        {"name": "Manchester City FC", "position": 2, "points": 78, "played": 0},
    ]
    _CURRENT = [
        {"name": "Manchester City FC", "position": 1, "points": 9, "played": 3},
        {"name": "Arsenal FC", "position": 3, "points": 6, "played": 2},
    ]

    @staticmethod
    def _spy():
        """Captures the args build_impact_narratives is called with."""
        seen = {}

        def fake(rank_home, rank_away, home, away, favs, table):
            seen.update(
                rank_home=rank_home, rank_away=rank_away,
                home=home, away=away, favs=favs, table=table,
            )
            return ["narrative"]

        return fake, seen

    def test_positions_and_table_come_from_the_current_season(self, plugin):
        fake, seen = self._spy()
        out = plugin._impact_narratives_for(
            {"standings_table": self._SEED,
             "standings_table_current": self._CURRENT,
             "standings_seeded": True},
            "Arsenal FC", "Chelsea FC", ["Manchester City"], fake,
        )
        assert out == ["narrative"]
        # Arsenal are 3rd now, not 1st as the seed claims.
        assert seen["rank_home"] == 3
        assert seen["table"] == self._CURRENT
        # City's points are this season's 9, not last season's 78.
        assert seen["favs"] == [
            {"name": "Manchester City FC", "position": 1, "points": 9}
        ]

    def test_team_absent_from_current_table_gets_no_position(self, plugin):
        fake, seen = self._spy()
        plugin._impact_narratives_for(
            {"standings_table_current": self._CURRENT},
            "Arsenal FC", "Promoted FC", ["Manchester City"], fake,
        )
        assert seen["rank_away"] is None

    def test_no_current_table_yields_no_narrative_rather_than_a_false_one(self, plugin):
        called = []

        def fake(*a, **k):
            called.append(a)
            return ["should not happen"]

        out = plugin._impact_narratives_for(
            {"standings_table": self._SEED, "standings_seeded": True},
            "Arsenal FC", "Chelsea FC", ["Manchester City"], fake,
        )
        assert out == []
        assert called == [], "must not build a narrative from the seeded table"


class TestLegacyCacheRowsAreCaughtByShape:
    """The `standings_seeded` flag only exists on rows written since #209. A
    pre-#209 cache row carries neither flag nor current table, so without a
    shape check the upgraded plugin keeps serving the exact falsehood from
    every apply until the next refresh rewrites the cache. Surfaced by an
    external review (codex) after the flag-based fix looked complete."""

    _LEGACY_SEEDED = [
        {"name": "Arsenal FC", "position": 1, "points": 85, "played": 0},
        {"name": "Chelsea FC", "position": 10, "points": 52, "played": 0},
    ]
    _REAL_MIDSEASON = [
        {"name": "Arsenal FC", "position": 3, "points": 6, "played": 2},
    ]
    _REAL_PRESEASON = [
        {"name": "Arsenal FC", "position": 1, "points": 0, "played": 0},
        {"name": "Chelsea FC", "position": 2, "points": 0, "played": 0},
    ]

    def test_points_without_games_is_physically_impossible_so_it_is_seeded(self):
        from dispatcharr_ranked_matchups._util import looks_seeded
        assert looks_seeded(self._LEGACY_SEEDED) is True

    def test_a_real_current_table_is_not_flagged(self):
        from dispatcharr_ranked_matchups._util import looks_seeded
        assert looks_seeded(self._REAL_MIDSEASON) is False

    def test_a_genuine_preseason_table_is_not_flagged(self):
        """Everyone on zero points AND zero games is an honest pre-season
        table, not a prior. Flagging it would suppress a truthful table."""
        from dispatcharr_ranked_matchups._util import looks_seeded
        assert looks_seeded(self._REAL_PRESEASON) is False

    def test_empty_table_is_not_flagged(self):
        from dispatcharr_ranked_matchups._util import looks_seeded
        assert looks_seeded([]) is False

    def test_legacy_row_with_no_flag_yields_no_current_table(self):
        assert current_standings_table({"standings_table": self._LEGACY_SEEDED}) == []

    def test_legacy_midseason_row_still_works(self):
        assert current_standings_table(
            {"standings_table": self._REAL_MIDSEASON}) == self._REAL_MIDSEASON


class TestCachedNarrativesFromALegacyRowAreDropped:
    """The narratives are PRE-RENDERED into the cache row, so fixing their
    producer does not fix rows already on disk. The prompt-hash change
    invalidates the LLM's cached OUTPUT but not its cached INPUT, so the false
    sentence would simply be rewritten. Also surfaced by codex."""

    _FALSE = ["Manchester City fans: rooting against Arsenal (1 spot and 7 pts ahead)."]
    _SEED = [{"name": "Arsenal FC", "position": 1, "points": 85, "played": 0}]
    _CURRENT = [{"name": "Arsenal FC", "position": 3, "points": 6, "played": 2}]

    @staticmethod
    def _sel(extra):
        from dispatcharr_ranked_matchups._util import trusted_impact_narratives
        return trusted_impact_narratives(extra)

    def test_dropped_when_the_row_is_flagged_seeded(self):
        assert self._sel({"impact_narratives": self._FALSE,
                          "standings_table": self._SEED,
                          "standings_seeded": True}) == []

    def test_dropped_when_the_row_only_looks_seeded(self):
        assert self._sel({"impact_narratives": self._FALSE,
                          "standings_table": self._SEED}) == []

    def test_kept_when_the_row_carries_a_current_table(self):
        assert self._sel({"impact_narratives": self._FALSE,
                          "standings_table": self._SEED,
                          "standings_table_current": self._CURRENT,
                          "standings_seeded": True}) == self._FALSE

    def test_kept_for_an_ordinary_midseason_legacy_row(self):
        assert self._sel({"impact_narratives": self._FALSE,
                          "standings_table": self._CURRENT}) == self._FALSE

    def test_deterministic_description_drops_them(self, plugin):
        g = {"home": "Arsenal FC", "away": "Chelsea FC", "sport_prefix": "EPL",
             "extra": {"standings_table": self._SEED,
                       "impact_narratives": self._FALSE}}
        out = plugin._build_description(g=g, tagline="", placeholder=False)
        assert "7 pts ahead" not in out


class TestStatusMarksSeededRanks:
    def test_seeded_row_is_marked(self, plugin):
        g = {"extra": {"standings_table": [
            {"name": "A", "position": 1, "points": 85, "played": 0}]}}
        assert plugin._row_ranks_are_seeded(g) is True

    def test_real_row_is_not_marked(self, plugin):
        g = {"extra": {"standings_table": [
            {"name": "A", "position": 1, "points": 9, "played": 3}]}}
        assert plugin._row_ranks_are_seeded(g) is False


class TestBoundaryProse:
    """`boundary_summary` reads "Top 6 -> Libertadores * 7-12 -> Sudamericana
    * bottom 4 -> relegation", which is a legend, not a sentence. Jake, on
    reading it off the live guide: "it DOES read like a spreadsheet"."""

    @staticmethod
    def _ctx(plugin, code):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        return LEAGUE_CONTEXTS[code]

    def test_premier_league_reads_as_a_sentence(self, plugin):
        out = plugin._boundary_prose(self._ctx(plugin, "PL"), 20)
        assert out == (
            "The winner takes the title, 2nd to 4th take Champions League "
            "places, 5th to 7th take Europa or Conference League places, and "
            "the bottom 3 go down."
        )

    def test_labels_keep_their_capitalisation(self, plugin):
        """str.capitalize() lowercases the REST of the string, which turned
        "2nd to 4th take UCL" into "... take ucl"."""
        out = plugin._boundary_prose(self._ctx(plugin, "PL"), 20)
        assert "Champions League" in out
        assert "ucl" not in out

    def test_unknown_table_size_states_the_line_instead_of_guessing(self, plugin):
        """Without the table we know the cutoff but not how many sit below
        it, so say where the line is rather than inventing a count."""
        out = plugin._boundary_prose(self._ctx(plugin, "PL"), None)
        assert "anything below 17th goes down" in out
        assert "bottom" not in out

    def test_promotion_league_uses_its_own_bands(self, plugin):
        out = plugin._boundary_prose(self._ctx(plugin, "ELC"), 24)
        assert out == (
            "The top 2 take automatic promotion, 3rd to 6th take the "
            "promotion playoff, and the bottom 3 go down."
        )

    def test_non_league_formats_get_nothing(self, plugin):
        """Win-count and knockout bands do not describe table positions, so
        the description has no boundary line for them (#317)."""
        assert plugin._boundary_prose(self._ctx(plugin, "CFB"), None) is None

    def test_an_unmapped_label_degrades_to_the_raw_label(self, plugin):
        """Adding a band to LEAGUE_CONTEXTS must not break the renderer."""
        class Ctx:
            format = "league"
            thresholds = [(4, "cup_spot", 1.0)]
        assert plugin._boundary_prose(Ctx(), 20) == "The top 4 take cup_spot."

    def test_every_shipped_league_renders(self, plugin):
        """Fail on the instrument: if the format check ever excluded
        everything, all the tests above would still pass individually."""
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS
        rendered = [
            code for code, ctx in LEAGUE_CONTEXTS.items()
            if plugin._boundary_prose(ctx, 20) is not None
        ]
        assert len(rendered) >= 8, f"only {len(rendered)} leagues rendered"


class TestMatchdayReadsAsTimeRemaining:
    def test_reports_what_is_left_not_the_index(self, plugin):
        g = {"home": "A FC", "away": "B FC", "sport_prefix": "EPL",
             "favorites_matched": [], "closeness": None, "spread": None,
             "extra": {"matchday": 35, "matchdays_total": 38,
                       "fd_competition_code": "PL"}}
        out = plugin._build_description(g, tagline="title race", placeholder=False)
        assert "3 matchdays left after this one." in out
        assert "Matchday 35 of 38" not in out

    def test_singular_for_one_left(self, plugin):
        g = {"home": "A FC", "away": "B FC", "sport_prefix": "EPL",
             "favorites_matched": [], "closeness": None, "spread": None,
             "extra": {"matchday": 37, "matchdays_total": 38,
                       "fd_competition_code": "PL"}}
        assert "1 matchday left after this one." in plugin._build_description(
            g, tagline="", placeholder=False)

    def test_final_matchday_is_named(self, plugin):
        g = {"home": "A FC", "away": "B FC", "sport_prefix": "EPL",
             "favorites_matched": [], "closeness": None, "spread": None,
             "extra": {"matchday": 38, "matchdays_total": 38,
                       "fd_competition_code": "PL"}}
        assert "The final matchday." in plugin._build_description(
            g, tagline="", placeholder=False)

    def test_catchup_keeps_the_explicit_label(self, plugin):
        """An end-of-season "Matchday 40 of 46" reads as six games left when
        it is a postponement being replayed late and they have one (#3)."""
        g = {"home": "A FC", "away": "B FC", "sport_prefix": "EPL",
             "favorites_matched": [], "closeness": None, "spread": None,
             "extra": {"matchday": 35, "matchdays_total": 38,
                       "fd_competition_code": "PL",
                       "standings_table_current": [
                           {"name": "A FC", "position": 1, "points": 80, "played": 37}]}}
        assert "Catch-up matchday 35 of 38." in plugin._build_description(
            g, tagline="", placeholder=False)


class TestLaLigaEnglishOrdering:
    """W255 / #333: actual AliceXC Atlético–Barcelona stream stack, 2026-11-08."""

    def _rank(self, plugin, prefer_us):
        with open(os.path.join(REPO_ROOT, "tests", "fixtures", "laliga_w255_streams.json")) as fh:
            rows = json.load(fh)
        assert len(rows) == 28 and {r["account"] for r in rows} == {"AliceXC"}
        streams = [_stream_stub(r["id"], r["name"], group_id=r["channel_group_id"],
                                stats=r["stream_stats"]) for r in rows]
        ids, foreign, dropped = plugin._build_stream_pool(
            [], [s.id for s in streams],
            {"home": "Club Atlético de Madrid", "away": "FC Barcelona"},
            field_event=False, home_kws=["atletico"], away_kws=["barcelona"],
            select_streams_for_game=None, stream_model=_FakeStreamModel(streams),
            lang_prefs=["en"], prefer_us=prefer_us,
            curated_ids={r["id"] for r in rows if r["curated"]},
            fallback_only_ids={r["id"] for r in rows if r["group"] == "Sports | ESPN Unlimited"},
            excluded_ids=set())
        assert len(ids) == 28 and set(ids) == {s.id for s in streams}
        assert foreign == 0 and not dropped
        return ids

    @pytest.mark.parametrize("prefer_us", [False, True])
    def test_actual_stack_plays_english_and_keeps_spanish_backups(self, plugin, prefer_us):
        ids = self._rank(plugin, prefer_us)
        assert ids[0] == 172839, "healthy English TSN 3 must lead, not M+ LaLiga"
        english = [172839, 172647, 174036, 413998, 372613]
        spanish = [180753, 173868, 413999, 413177, 413174, 303731]
        assert max(ids.index(s) for s in english) < min(ids.index(s) for s in spanish)
        # Quality still orders English feeds: TSN 1080p/5763.7, Premier
        # 1080p/5308.7, Premier 1080p/no bitrate, then unprobed ESPN+.
        assert [s for s in ids if s in [172839, 172647, 174036, 413998]] == [
            172839, 172647, 174036, 413998]

    @pytest.mark.parametrize("name,expected", [
        ("ESPN UNLTD 209: ESPN+: SE Missouri vs. North Alabama", "en"),
        ("M+ LaLiga TV FHD", "es"),
        ("ESPN+ 111: En Español-Atlético de Madrid vs. FC Barcelona (Fecha #12)", "es"),
        ("ESPN UNLTD 200: Soccer: Atlético Madrid vs. Barcelona (ESP)", "es"),
        ("ESPN+ 110: Atletico de Madrid vs. FC Barcelona (Matchday #12)", "en"),
        ("Premier Sports 1", "en"),
    ])
    def test_actual_audio_markers(self, plugin, name, expected):
        assert plugin._detect_stream_language(name) == expected

    @pytest.mark.parametrize("name,expected", [
        ("ESPN+ | Carlos Alcaraz (ESP) vs Taylor Fritz (USA) English Feed", "en"),
        ("German Commentary (EN)", "de"),
    ])
    def test_full_audio_label_beats_parenthesized_nationality(self, plugin, name, expected):
        assert plugin._detect_stream_language(name) == expected

    @pytest.mark.parametrize("prefer_us", [False, True])
    def test_english_4k_with_athlete_nationality_keeps_quality(self, plugin, prefer_us):
        uhd = plugin._stream_sort_key(
            {"width": 3840, "height": 2160},
            "ESPN+ | Carlos Alcaraz (ESP) vs Taylor Fritz (USA) English Feed",
            lang_prefs=["en"], prefer_us=prefer_us)
        hd = plugin._stream_sort_key({"width": 1920, "height": 1080}, "TSN 3",
                                      lang_prefs=["en"], prefer_us=prefer_us)
        assert uhd < hd

    @pytest.mark.parametrize("prefer_us", [False, True])
    def test_curated_spanish_cannot_override_english_preference(self, plugin, prefer_us):
        stats = {"width": 1920, "height": 1080}
        spanish = plugin._stream_sort_key(stats, "ESPN Deportes", lang_prefs=["en"],
                                          prefer_us=prefer_us, curated=True)
        english = plugin._stream_sort_key(stats, "TSN 3", lang_prefs=["en"],
                                          prefer_us=prefer_us, curated=False)
        assert english < spanish


class TestNativeBroadcastCadence:
    def test_real_raiders_pool_prefers_native_full_rate(self, plugin):
        """W258: the real 21-stream list selected 1080p/50 over 720p/59.94."""
        with open(os.path.join(REPO_ROOT, "tests/fixtures/raiders_49ers_streams.json")) as fh:
            fixture = json.load(fh)
        streams = [types.SimpleNamespace(channel_group_id=None, **{
            k: row[k] for k in ("id", "name", "stream_stats")
        }) for row in fixture["streams"]]
        ids, _, _ = plugin._build_stream_pool(
            [], [s.id for s in streams], fixture["game"],
            field_event=False, home_kws=[], away_kws=[],
            select_streams_for_game=lambda names, *_: [True] * len(names),
            stream_model=_FakeStreamModel(streams), lang_prefs=["en"], prefer_us=True,
            curated_ids={s["id"] for s in fixture["streams"] if s["curated"]},
            fallback_only_ids={s["id"] for s in fixture["streams"] if s["fallback_only"]},
            excluded_ids=set(),
        )
        assert ids[0] == 412319, f"Native 59.94 fps game feed lost to {ids[0]}"
        assert set(ids) == {s.id for s in streams}


    @pytest.mark.parametrize("sport", ["NFL", "CFB", "NBA", "CBB", "WNBA", "NCAAW", "MLB", "NCAABSB", "NCAASBL", "NHL", "NCAAMSOC", "NCAAWSOC", "MLS", "NWSL", "NASCAR"])
    @pytest.mark.parametrize("prefer_us", [False, True])
    def test_domestic_full_rate_beats_resolution(self, plugin, sport, prefer_us):
        native = {"resolution": "1280x720", "source_fps": "59.94"}
        converted = {"resolution": "1920x1080", "source_fps": 50}
        assert plugin._stream_sort_key(native, "Game", sport_prefix=sport, prefer_us=prefer_us) < plugin._stream_sort_key(converted, "AU: ESPN FHD", sport_prefix=sport, prefer_us=prefer_us)

    @pytest.mark.parametrize("fps", [None, "", "unknown", "nan", "inf", 0])
    def test_unknown_fps_keeps_resolution_order(self, plugin, fps):
        assert plugin._stream_sort_key({"resolution": "1920x1080", "source_fps": fps}, "Game", sport_prefix="NFL") < plugin._stream_sort_key({"resolution": "1280x720"}, "Game", sport_prefix="NFL")

    def test_international_50_fps_and_user_policy_are_preserved(self, plugin):
        native = {"resolution": "1280x720", "source_fps": 59.94}
        pal = {"resolution": "1920x1080", "source_fps": 50}
        assert plugin._stream_sort_key(pal, "Feed", sport_prefix="EPL") < plugin._stream_sort_key(native, "Feed", sport_prefix="EPL")
        assert plugin._stream_sort_key(pal, "Feed", curated=True, sport_prefix="NFL") < plugin._stream_sort_key(native, "Feed", sport_prefix="NFL")
        assert plugin._stream_sort_key(pal, "Feed", sport_prefix="NFL") < plugin._stream_sort_key(native, "Feed", sport_prefix="NFL", fallback_only=True)
        assert plugin._stream_sort_key(pal, "ESPN", sport_prefix="NFL", lang_prefs=["en"], prefer_us=True) < plugin._stream_sort_key(native, "ESPN Deportes", sport_prefix="NFL", lang_prefs=["en"], prefer_us=True)

    def test_failed_probe_cannot_win_on_fps(self, plugin):
        failed = {"resolution": "0x0", "source_fps": 60}
        valid = {"resolution": "1280x720", "source_fps": 50}
        assert plugin._stream_sort_key(valid, "Feed", sport_prefix="NFL") < plugin._stream_sort_key(failed, "Feed", sport_prefix="NFL")
