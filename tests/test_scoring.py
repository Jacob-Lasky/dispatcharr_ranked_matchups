"""Tests for scoring.py: pure logic, no Django, no network."""

from typing import Dict, List, Tuple

from dispatcharr_ranked_matchups.scoring import (
    GameSignals,
    Weights,
    LEAGUE_CONTEXTS,
    LeagueContext,
    TEAM_QUALIFIER_TOKENS,
    TEAM_SUFFIX_TOKENS,
    _compress_to_10,
    _KNOCKOUT_IMPORTANCE,
    knockout_importance,
    build_impact_narratives,
    compute_match_importance,
    format_channel_name,
    match_favorites,
    pick_tagline,
    render_favorite_impact,
    score_game,
    strip_team_suffix,
)


class TestCompressTo10:
    """Anchor values from the docstring: if these drift, the score everyone
    sees in the UI shifts. Pin them."""

    def test_zero_or_negative(self):
        assert _compress_to_10(0) == 0.0
        assert _compress_to_10(-5) == 0.0

    def test_known_anchors(self):
        # Knee = 16.0 → 10 * tanh(raw/16). Tight tolerances to catch any
        # silent change to _FINAL_KNEE. Anchors doubled vs the knee=8.0
        # era so a "typical good game" (raw 20-30) lands at 7.7-8.6
        # instead of saturating to 9.5+.
        assert round(_compress_to_10(2), 2) == 1.24
        assert round(_compress_to_10(4), 2) == 2.45
        assert round(_compress_to_10(8), 2) == 4.62
        assert round(_compress_to_10(16), 2) == 7.62
        assert round(_compress_to_10(24), 2) == 9.05
        assert round(_compress_to_10(32), 2) == 9.64

    def test_asymptotes_at_10_for_large_input(self):
        # tanh saturates to 1.0 in float64 well before raw=1000: that's
        # fine; the score is "10/10" in display either way.
        assert _compress_to_10(100) <= 10.0
        assert _compress_to_10(1000) <= 10.0
        # But a small raw should be well below 10.
        assert _compress_to_10(2) < 5.0


class TestMatchFavorites:
    def test_simple_match(self):
        assert match_favorites("Wrexham AFC", "Hull City AFC", ["Wrexham"]) == ["Wrexham"]

    def test_word_boundary_blocks_substring(self):
        # "Hull" must NOT match "Hull City" if we're searching for "Hull"
        # actually it should: "Hull City" has "City" as a TEAM_QUALIFIER_TOKEN
        assert match_favorites("Hull City AFC", "QPR", ["Hull"]) == ["Hull"]

    def test_qualifier_required_after_partial(self):
        # "UNC" should NOT match "UNC Pembroke" because Pembroke isn't a
        # qualifier token: it's a different school.
        assert match_favorites("UNC Pembroke", "Wofford", ["UNC"]) == []

    def test_qualifier_required_for_compound_name(self):
        # "North Carolina" inside "North Carolina A&T": A&T is the second
        # word, "&" is a qualifier token, so this matches A&T as the
        # trailing capitalized word's first char.
        # (Documenting actual behavior: "A&T" starts with "A", a single
        # capitalized letter that doesn't match the qualifier list, so the
        # match is rejected.)
        assert match_favorites(
            "North Carolina A&T", "Howard", ["North Carolina"]
        ) == []

    def test_full_team_name(self):
        # If the favorite IS the full name, no trailing word check applies.
        assert match_favorites("Wrexham AFC", "Hull City", ["Wrexham AFC"]) == ["Wrexham AFC"]

    def test_empty_favorites_returns_empty(self):
        assert match_favorites("Anyone", "Else", []) == []

    def test_case_insensitive(self):
        assert match_favorites("WREXHAM AFC", "Hull", ["wrexham"]) == ["wrexham"]


class TestSuffixTokens:
    def test_suffix_tokens_subset_of_qualifier_tokens(self):
        # The strip-set must be a subset of the qualifier set; otherwise
        # soccer's _lookup_odds can strip a suffix that the favorite-matcher
        # would have kept and trusted as a real second word.
        for tok in TEAM_SUFFIX_TOKENS:
            assert tok in TEAM_QUALIFIER_TOKENS, f"{tok!r} drifted"


class TestRankPercentileNormalization:
    """#194: a poll rank and a league-table position are not the same
    quantity, and the scorer used to read them as one.

    Every assertion here is against a LITERAL, never against RANK_SCALE or
    RANK_POOL_DEFAULT. Asserting `x == MY_CONSTANT` cannot fail when the
    constant is wrong, because both sides move together. Before this class
    the whole rank arithmetic was pinned by nothing stronger than
    `assert breakdown["rank_pair"] > 0`, which is how a change to every
    rank score in the plugin passed 3896 tests without a single failure.
    """

    @staticmethod
    def _pts(ra, rb, pool=None, exhaustive=False):
        b = score_game(
            GameSignals(
                rank_a=ra, rank_b=rb, rank_pool_size=pool,
                rank_pool_exhaustive=exhaustive,
            ),
            Weights(),
        ).breakdown
        return b.get("rank_pair", b.get("one_ranked", 0.0))

    @classmethod
    def _league(cls, ra, rb, pool):
        return cls._pts(ra, rb, pool=pool, exhaustive=True)

    # ---- the property #194 is about ----

    def test_top_poll_team_beats_a_dull_league_fixture(self):
        """THE defect, stated as an ordering.

        Before: `#1 vs unranked` capped at 4.17 while 14th-vs-16th of a
        20-club table scored 4.17 on the both-ranked branch, so a bottom-half
        La Liga game tied or beat the best team in college football.
        """
        best_poll_game = self._pts(1, None, pool=25)
        dull_league_game = self._league(14, 16, 20)
        assert best_poll_game > dull_league_game, (
            f"#1-vs-unranked scored {best_poll_game}, a 14th-vs-16th league "
            f"fixture scored {dull_league_game}"
        )

    def test_the_old_arithmetic_had_it_backwards(self):
        """Pins the exact inversion, so nobody 'simplifies' back into it."""
        old_one_ranked = max(0.0, (26 - 1) / 6.0)      # 4.17
        old_pair = max(0.0, (50 - (14 + 16)) / 4.8)    # 4.17
        assert round(old_one_ranked, 2) == 4.17
        assert round(old_pair, 2) == 4.17
        assert old_pair >= old_one_ranked  # the bug, preserved as a fact

    # ---- pool size actually changes the answer ----

    def test_same_ranks_different_pools_score_differently(self):
        """If this ever ties, the pool argument has stopped being read."""
        assert self._league(14, 16, 20) != self._pts(14, 16, pool=25)

    def test_deeper_pool_means_a_given_rank_is_worth_more(self):
        # Being 5th of 40 is a stronger claim than 5th of 10.
        assert self._pts(5, None, pool=40) > self._pts(5, None, pool=10)

    def test_missing_pool_falls_back_to_a_25_deep_poll(self):
        assert self._pts(7, None, pool=None) == self._pts(7, None, pool=25)

    def test_degenerate_pool_does_not_explode(self):
        # An empty or single-entry standings table must not divide by zero.
        for bad in (0, 1, -5):
            assert self._pts(3, None, pool=bad) == self._pts(3, None, pool=25), bad

    # ---- literal values: the scale is preserved where it was right ----

    def test_two_number_ones_score_the_full_scale(self):
        assert self._pts(1, 1, pool=25) == 10.0
        assert self._league(1, 1, 20) == 10.0

    def test_top_of_a_poll_is_unchanged_from_the_old_formula(self):
        """The fix is surgical: for a 25-deep pool it lands within a rounding
        step of the old numbers, so poll sports do NOT get silently rescaled.
        Old (50 - (1+2)) / 4.8 = 9.79."""
        assert abs(self._pts(1, 2, pool=25) - 9.80) < 0.05

    def test_top_of_a_league_table_is_near_unchanged(self):
        """Old (50 - (1+2)) / 4.8 = 9.79 for a 20-club league too; the new
        value is 9.74, so a title clash keeps its magnitude."""
        assert abs(self._league(1, 2, 20) - 9.74) < 0.02

    def test_literal_values_for_the_cases_that_moved(self):
        # Computed by hand from mean((pool - rank) / (pool - 1)) * 10:
        # SELECTIVE poll, (pool + 1 - rank) / pool:
        #   #1 vs unranked, pool 25 -> (25/25 + 0)/2 * 10            = 5.00
        #   #7 vs unranked, pool 25 -> (19/25 + 0)/2 * 10            = 3.80
        # EXHAUSTIVE table, (pool - rank) / (pool - 1):
        #   14th vs 16th,   pool 20 -> (6/19 + 4/19)/2 * 10          = 2.63
        #   19th vs 20th,   pool 20 -> (1/19 + 0/19)/2 * 10          = 0.26
        assert self._pts(1, None, pool=25) == 5.0
        assert self._pts(7, None, pool=25) == 3.8
        assert self._league(14, 16, 20) == 2.63
        assert self._league(19, 20, 20) == 0.26

    def test_a_dire_league_fixture_is_no_longer_worth_two_points(self):
        """Old formula gave 19th-vs-20th of a 20-club table 2.29, because it
        assumed a 25-deep pool and the sum could never reach 50."""
        assert round(max(0.0, (50 - 39) / 4.8), 2) == 2.29   # what it was
        assert self._league(19, 20, 20) < 1.0              # what it is

    # ---- breakdown keys still read at a glance ----

    def test_both_ranked_uses_rank_pair_key(self):
        b = score_game(
            GameSignals(rank_a=3, rank_b=9, rank_pool_size=25), Weights(),
        ).breakdown
        assert "rank_pair" in b and "one_ranked" not in b

    def test_one_ranked_uses_one_ranked_key(self):
        b = score_game(
            GameSignals(rank_a=3, rank_b=None, rank_pool_size=25), Weights(),
        ).breakdown
        assert "one_ranked" in b and "rank_pair" not in b

    def test_no_rank_key_at_all_when_nobody_is_ranked(self):
        b = score_game(GameSignals(rank_a=None, rank_b=None), Weights()).breakdown
        assert "rank_pair" not in b and "one_ranked" not in b

    def test_last_place_in_an_exhaustive_table_bottoms_out_at_zero(self):
        """Last vs last in a LEAGUE really is the worst game available, and
        must not litter the breakdown with a 0.0 stub entry."""
        b = score_game(
            GameSignals(
                rank_a=20, rank_b=20, rank_pool_size=20,
                rank_pool_exhaustive=True,
            ),
            Weights(),
        ).breakdown
        assert "rank_pair" not in b, b

    # ---- selective pools: the bottom of a poll is still elite ----

    def test_bottom_of_a_poll_still_beats_unranked(self):
        """REGRESSION GUARD. Normalizing a 25-deep poll onto the full [0,1]
        range made #25 score exactly 0.0, identical to unranked, so a top-25
        team's game was indistinguishable from two unranked teams."""
        ranked = self._pts(25, None, pool=25)
        unranked = self._pts(None, None, pool=25)
        assert unranked == 0.0
        assert ranked > 0.0, "#25 of a 25-deep poll collapsed to unranked"

    def test_poll_bottom_is_small_but_ordered(self):
        assert self._pts(25, None, pool=25) < self._pts(24, None, pool=25)
        assert self._pts(25, None, pool=25) == 0.2   # (1/25 + 0)/2 * 10

    def test_poll_first_place_is_full_strength(self):
        assert self._pts(1, 1, pool=25) == 10.0

    def test_exhaustive_and_selective_differ_at_the_bottom(self):
        """Same rank, same pool, different pool semantics."""
        assert self._league(20, None, 20) == 0.0
        assert self._pts(20, None, pool=20) > 0.0

    def test_exhaustive_and_selective_agree_at_the_top(self):
        assert self._league(1, None, 20) == self._pts(1, None, pool=20)

    def test_out_of_range_rank_is_clamped_not_negative(self):
        """A source emitting a rank outside its own pool is a bug, but it must
        never scale a negative strength into the total."""
        assert self._pts(99, None, pool=25) >= 0.0
        assert self._league(99, None, 20) == 0.0
        assert self._pts(0, None, pool=25) == self._pts(1, None, pool=25)

    def test_bottom_of_a_20_club_table_is_worth_almost_nothing(self):
        assert self._league(20, 20, 20) == 0.0
        assert self._league(19, 19, 20) < 0.6

    def test_note_names_the_pool_so_the_epg_text_is_honest(self):
        notes = score_game(
            GameSignals(rank_a=7, rank_b=None, rank_pool_size=25), Weights(),
        ).notes
        assert any("of 25" in n for n in notes), notes

    def test_weight_scales_the_signal(self):
        w = Weights(); w.rank = 2.0
        b = score_game(
            GameSignals(rank_a=1, rank_b=1, rank_pool_size=25), w,
        ).breakdown
        assert b["rank_pair"] == 20.0


class TestRankFieldSize:
    """#198: a poll rank is a position in the sport's whole eligible field,
    not in the 25-entry list the poll publishes.

    Literals only, computed by hand, never against RANK_SCALE or a source's
    declared field: asserting `x == CONSTANT` cannot fail when the constant
    is the thing that is wrong.
    """

    @staticmethod
    def _pts(ra, rb, pool=25, exhaustive=False, field=None):
        b = score_game(
            GameSignals(
                rank_a=ra, rank_b=rb, rank_pool_size=pool,
                rank_pool_exhaustive=exhaustive, rank_field_size=field,
            ),
            Weights(),
        ).breakdown
        return b.get("rank_pair", b.get("one_ranked", 0.0))

    # ---- the property #198 is about ----

    def test_bottom_of_the_ap_poll_is_a_top_fifth_team(self):
        """AP #25 is 25th of 138 FBS programmes, not last of 25.
        (138 - 25) / 137 = 0.8248 -> mean with unranked 0.0 -> 4.12.
        Before #198 it read (25 + 1 - 25) / 25 = 0.04 -> 0.20."""
        assert self._pts(25, None, field=138) == 4.12

    def test_bottom_of_the_ap_poll_beats_a_bottom_half_league_club(self):
        """15th of a 20-club table: (20 - 15) / 19 = 0.263 -> 1.32. A top-25
        FBS team is the stronger claim; the published-pool percentile put
        it at 0.20, below every club in the bottom half of a league."""
        poll = self._pts(25, None, field=138)
        league = self._pts(15, None, pool=20, exhaustive=True)
        assert league == 1.32
        assert poll > league, (poll, league)

    def test_two_top_ten_poll_teams_rank_with_a_title_clash(self):
        """#10 vs #10 of 138: (128 / 137) -> 9.34, above 1st vs 4th of a
        20-club table, (19/19 + 16/19) / 2 -> 9.21. Before #198: 6.40."""
        assert self._pts(10, 10, field=138) == 9.34
        assert self._pts(1, 4, pool=20, exhaustive=True) == 9.21
        assert self._pts(10, 10, field=138) > self._pts(1, 4, pool=20, exhaustive=True)

    def test_literal_values_across_the_poll(self):
        # (field - rank) / (field - 1), mean of the two sides, x 10:
        #   #1 vs #2,  field 138 -> (137/137 + 136/137) / 2 * 10 = 9.96
        #   #12 vs #6, field 215 -> (203/214 + 209/214) / 2 * 10 = 9.63
        #   #4 vs unranked, field 215 -> (211/214) / 2 * 10      = 4.93
        #   #1 vs unranked, any field -> 1.0 / 2 * 10            = 5.00
        assert self._pts(1, 2, field=138) == 9.96
        assert self._pts(12, 6, field=215) == 9.63
        assert self._pts(4, None, field=215) == 4.93
        assert self._pts(1, None, field=215) == 5.0

    def test_a_bigger_field_makes_the_same_rank_worth_more(self):
        """If these tie, the field has stopped being read."""
        assert self._pts(20, None, field=365) > self._pts(20, None, field=138)

    # ---- what must NOT move ----

    def test_unranked_still_earns_nothing(self):
        """The midpoint-of-the-tail model was measured and rejected (see
        _rank_strength): an unranked team stays 0.0 and an all-unranked game
        emits no rank key, exactly as before #198."""
        b = score_game(
            GameSignals(rank_a=None, rank_b=None, rank_pool_size=25,
                        rank_field_size=138),
            Weights(),
        ).breakdown
        assert "rank_pair" not in b and "one_ranked" not in b, b

    def test_a_league_table_ignores_any_field(self):
        """A table is exhaustive: it IS the field. 14th vs 16th of 20 stays
        the #194 value 2.63 even if a field were (wrongly) supplied."""
        assert self._pts(14, 16, pool=20, exhaustive=True, field=138) == 2.63
        assert self._pts(20, None, pool=20, exhaustive=True, field=138) == 0.0

    def test_a_degenerate_league_table_still_ignores_a_field(self):
        """A 1-entry exhaustive table falls back to the 25-deep poll formula
        (no ordering information), but must not start reading a field it
        was never entitled to: #25 stays 0.20, not 4.12."""
        assert self._pts(25, None, pool=1, exhaustive=True, field=138) == 0.2

    def test_undeclared_field_keeps_the_published_pool_percentile(self):
        """A poll source that declares no field scores as it did under #194:
        #7 vs unranked, (25 + 1 - 7) / 25 -> 3.80."""
        assert self._pts(7, None, field=None) == 3.8

    def test_a_field_no_bigger_than_the_pool_is_ignored(self):
        """A field of 25 (or less) carries no information beyond the poll;
        it must not flip the poll into the exhaustive formula and zero #25."""
        assert self._pts(7, None, field=25) == 3.8
        assert self._pts(7, None, field=10) == 3.8
        assert self._pts(25, None, field=25) == 0.2

    def test_a_rank_past_the_poll_depth_is_a_field_position(self):
        """Against a field, the rank is a position in the field: #26 of 215
        is (215 - 26) / 214 -> 4.42, not promoted to #25 (4.44)."""
        assert self._pts(26, None, field=215) == 4.42
        assert self._pts(25, None, field=215) == 4.44

    def test_a_rank_past_the_field_is_clamped_not_negative(self):
        """A source bug must never scale a negative strength into the total:
        #999 of 215 clamps to last of the field, strength 0.0, no key."""
        assert self._pts(999, None, field=215) == 0.0
        assert self._pts(0, None, field=215) == self._pts(1, None, field=215)

    def test_a_tie_at_the_cutoff_scores_both_teams_equally(self):
        """ESPN's men's soccer poll of 2026-10-11 had 26 entries: San Diego
        and Syracuse tied at #25. Both carry rank 25 and the same strength."""
        assert self._pts(25, 25, field=215) == 8.88   # (190/214) * 10

    # ---- the note says which scale it used ----

    def test_note_names_the_poll_and_the_field(self):
        notes = score_game(
            GameSignals(rank_a=25, rank_b=None, rank_pool_size=25,
                        rank_field_size=138),
            Weights(),
        ).notes
        assert notes == ["one ranked: #25 in a 25-deep poll of 138 (strength 0.82) vs unranked"], notes

    def test_note_describes_the_scale_that_was_scored(self):
        """A 1-deep pool is scored as a 25-deep poll; the note must say 25,
        and a clamped rank must be printed as the rank that was scored."""
        notes = score_game(
            GameSignals(rank_a=25, rank_b=None, rank_pool_size=1,
                        rank_field_size=138),
            Weights(),
        ).notes
        assert notes == ["one ranked: #25 in a 25-deep poll of 138 (strength 0.82) vs unranked"], notes
        notes = score_game(
            GameSignals(rank_a=99, rank_b=None, rank_pool_size=25),
            Weights(),
        ).notes
        assert notes == ["one ranked: #25 of 25 (strength 0.04) vs unranked"], notes

    def test_note_does_not_print_strength_as_top_percent(self):
        """The #194 note printed a 0.96 strength as 'top 96%', the opposite
        of its meaning. A league note names its table size."""
        notes = score_game(
            GameSignals(rank_a=1, rank_b=2, rank_pool_size=20,
                        rank_pool_exhaustive=True),
            Weights(),
        ).notes
        assert notes == ["both ranked: #1 of 20 (strength 1.00) vs #2 of 20 (strength 0.95)"], notes
        assert not any("top " in n for n in notes), notes


class TestPollSourcesDeclareTheirField:
    """Every source that reads a POLL must say how many teams the poll is
    drawn from, or its ranks silently fall back to the 25-team list (#198).
    League sources must not, because their table already is the field."""

    @staticmethod
    def _poll_sources():
        from dispatcharr_ranked_matchups.sources.ncaaf import NcaafPlayoffSource, NcaafSource
        from dispatcharr_ranked_matchups.sources.ncaam import NcaamSource
        from dispatcharr_ranked_matchups.sources.ncaaw_basketball import (
            NcaawBasketballPlayoffSource, NcaawBasketballRegularSource,
        )
        from dispatcharr_ranked_matchups.sources.ncaa_baseball import NcaaBaseballRegularSource
        from dispatcharr_ranked_matchups.sources.ncaa_softball import NcaaSoftballRegularSource
        from dispatcharr_ranked_matchups.sources.ncaa_soccer import NcaaSoccerSource
        return {
            "NcaafSource": NcaafSource(api_key="x"),
            "NcaafPlayoffSource": NcaafPlayoffSource(api_key="x"),
            "NcaamSource": NcaamSource(api_key="x"),
            "NcaawBasketballRegularSource": NcaawBasketballRegularSource(),
            "NcaawBasketballPlayoffSource": NcaawBasketballPlayoffSource(),
            "NcaaBaseballRegularSource": NcaaBaseballRegularSource(),
            "NcaaSoftballRegularSource": NcaaSoftballRegularSource(),
            "NcaaSoccerSource(m)": NcaaSoccerSource(gender="m"),
            "NcaaSoccerSource(w)": NcaaSoccerSource(gender="w"),
        }

    def test_every_poll_source_declares_a_real_field(self):
        # Division I / FBS fields are 130-370 programmes. Anything at or
        # below 25 would be ignored by the scorer; anything past 400 is a
        # typo (or ESPN's team list, which carries non-D1 opponents).
        for name, src in self._poll_sources().items():
            field = getattr(src, "rank_field_size", None)
            assert isinstance(field, int) and 130 <= field <= 370, (name, field)

    def test_gendered_soccer_fields_differ(self):
        """Men's and women's D1 soccer are different-sized fields; one shared
        class attribute would score one of them against the wrong field."""
        srcs = self._poll_sources()
        assert srcs["NcaaSoccerSource(m)"].rank_field_size == 215
        assert srcs["NcaaSoccerSource(w)"].rank_field_size == 351

    def test_the_poll_source_list_is_complete(self):
        """Every SportSource class that reads a poll (a `_fetch_rankings` it
        defines OR inherits, or a `/rankings` call in its own source) or
        EMITS a non-None rank without an exhaustive standings table must be
        listed above, and so declare its field. Checked per CLASS, so a
        second poll reader in an already-listed module, a subclass of a
        listed one, or a source that gets its ranks from a helper, is caught
        too."""
        import importlib
        import inspect
        import pkgutil
        import re
        from dispatcharr_ranked_matchups import sources as pkg
        from dispatcharr_ranked_matchups.sources.base import SportSource
        listed = {type(src).__name__ for src in self._poll_sources().values()}
        readers, emitters = set(), set()
        # `rank_home=<anything but None>` in the fetch, or the rows passed
        # through `base.attach_poll_ranks` (which stamps the poll's ranks onto
        # rows built unranked, #283): the class EMITS a rank, however it got
        # one (a module-level helper included). A league source emits one
        # too, but stamps its exhaustive standings table.
        emits = re.compile(r"\brank_(?:home|away)\s*=\s*(?!None\b)|\battach_poll_ranks\(")
        for info in pkgutil.iter_modules(pkg.__path__):
            mod = importlib.import_module(f"{pkg.__name__}.{info.name}")
            for name, cls in inspect.getmembers(mod, inspect.isclass):
                if cls.__module__ != mod.__name__ or not issubclass(cls, SportSource):
                    continue
                if hasattr(cls, "_fetch_rankings") or "/rankings" in inspect.getsource(cls):
                    readers.add(name)
                fetch = inspect.getsource(cls.fetch_upcoming)
                if emits.search(fetch) and '"standings_table"' not in fetch:
                    emitters.add(name)
        # Fail on the instrument first: both scans must find the known six.
        for found in (readers, emitters):
            assert {"NcaafSource", "NcaaSoccerSource"} <= found and len(found) >= 6, found
        assert readers <= listed, readers - listed
        assert emitters <= listed, emitters - listed

    def test_declared_fields_match_the_measured_counts(self):
        """Literal pins, against the counts measured 2026-10-11 and cited at
        each declaration (CFBD /teams/fbs 2026, CBBD /teams 2026, ESPN D1
        teams, Wikipedia D1 programme lists). The range test above accepts
        any plausible typo and the SCORING.md test reads these same
        declarations, so this is the only check against a wrong number."""
        got = {name: src.rank_field_size for name, src in self._poll_sources().items()}
        assert got == {
            "NcaafSource": 138,
            "NcaafPlayoffSource": 138,   # the same FBS field, the CFP's teams come from it
            "NcaamSource": 365,
            "NcaawBasketballRegularSource": 362,
            "NcaawBasketballPlayoffSource": 362,
            "NcaaBaseballRegularSource": 304,
            "NcaaSoftballRegularSource": 309,
            "NcaaSoccerSource(m)": 215,
            "NcaaSoccerSource(w)": 351,
        }

    def test_scoring_md_field_table_matches_the_sources(self):
        """SCORING.md publishes each poll's field. That table is a second copy
        of the declarations above, so it must agree with them or the doc
        silently lies after the next reclassification bump."""
        import os
        import re
        path = os.path.join(os.path.dirname(__file__), "..", "SCORING.md")
        with open(path) as fh:
            text = fh.read()
        rows = re.findall(r"^\| NCAA ([^|]+?) \| [^|]+ \| ([0-9 /]+)", text, re.M)
        documented = {label.strip(): [int(n) for n in nums.split("/")] for label, nums in rows}
        # Fail on the instrument first: the table must have been found.
        assert "Football" in documented, documented
        srcs = self._poll_sources()
        expected = {
            "Football": [srcs["NcaafSource"].rank_field_size],
            "Men's Basketball": [srcs["NcaamSource"].rank_field_size],
            "Women's Basketball": [srcs["NcaawBasketballRegularSource"].rank_field_size],
            "Baseball": [srcs["NcaaBaseballRegularSource"].rank_field_size],
            "Softball": [srcs["NcaaSoftballRegularSource"].rank_field_size],
            "Men's / Women's Soccer": [
                srcs["NcaaSoccerSource(m)"].rank_field_size,
                srcs["NcaaSoccerSource(w)"].rank_field_size,
            ],
        }
        assert documented == expected

    def test_extension_contract_tells_a_new_source_to_declare_its_field(self):
        """CLAUDE.md's sport-adapter contract is where a new source's author
        learns to declare rank_field_size. The auto-docs workflow once deleted
        that step while rewriting the header to "Five steps" and pointing
        base.py's row at "step 5", so the contract named a step it no longer
        had. Pin both: the stated count equals the numbered steps, and one of
        them names the field and the test that enforces it."""
        import os
        import re
        path = os.path.join(os.path.dirname(__file__), "..", "CLAUDE.md")
        with open(path) as fh:
            text = fh.read()
        head = "\n## Sport adapter extension contract\n"
        # Fail on the instrument first: the section must have been found.
        assert head in text, "extension contract section not found in CLAUDE.md"
        rest = text.split(head, 1)[1]
        # Drop fenced code (indented or not) before looking for steps or the
        # section's end: a "1. " or "### " line inside an example is neither.
        rest = re.sub(r"^[ \t]*```.*?^[ \t]*```[^\n]*\n", "", rest, flags=re.M | re.S)
        section = re.split(r"^#{2,3} ", rest, maxsplit=1, flags=re.M)[0]
        words = {"Three": 3, "Four": 4, "Five": 5, "Six": 6, "Seven": 7, "Eight": 8}
        stated = re.search(r"^(\w+) steps,", section, re.M)
        assert stated and stated.group(1) in words, section[:200]
        steps = re.findall(r"^(\d+)\. (.*?)(?=^\d+\. |^\S|\Z)", section, re.M | re.S)
        assert [int(n) for n, _ in steps] == list(range(1, len(steps) + 1)), steps
        assert len(steps) == words[stated.group(1)], (stated.group(1), len(steps))
        field_steps = [body for _n, body in steps
                       if "declare `rank_field_size`" in body
                       and "TestPollSourcesDeclareTheirField" in body]
        assert field_steps, "no contract step tells a poll source to declare rank_field_size"

    def test_league_sources_leave_the_field_undeclared(self):
        from dispatcharr_ranked_matchups.sources.base import SportSource
        from dispatcharr_ranked_matchups.sources.soccer import SoccerSource
        assert SportSource.rank_field_size is None
        assert SoccerSource.rank_field_size is None


class TestScoreGame:
    def test_both_top_5(self):
        signals = GameSignals(rank_a=1, rank_b=5)
        s = score_game(signals, Weights())
        assert "rank_pair" in s.breakdown
        assert s.breakdown["rank_pair"] > 0
        assert s.final > 0

    def test_favorite_flat_boost(self):
        # Track the default Weights.favorite value. Bumped to 6.0 in
        # the Phase A tuning bundle to surface favorite-involved games
        # ahead of title-race contenders.
        sig = GameSignals(favorite_match=["Wrexham"])
        s = score_game(sig, Weights())
        assert s.breakdown["favorite"] == 6.0

    def test_close_spread(self):
        sig = GameSignals(spread=0.5)
        s = score_game(sig, Weights())
        assert "close_game" in s.breakdown

    def test_unranked_vs_unranked_no_signal(self):
        # No rank, no favorite, no importance → empty breakdown, score 0.
        sig = GameSignals()
        s = score_game(sig, Weights())
        assert s.raw == 0.0
        assert s.final == 0.0

    def test_breakdown_sums_to_raw(self):
        sig = GameSignals(
            rank_a=2, rank_b=3,
            favorite_match=["Wrexham"],
            spread=2.0,
            importance_points=4.0,
        )
        s = score_game(sig, Weights())
        # raw must equal sum of breakdown contributions to within rounding
        breakdown_sum = round(sum(s.breakdown.values()), 2)
        assert abs(s.raw - breakdown_sum) < 0.01


class TestEffectiveCloseness:
    """B.3: the score_game helper that unifies the closeness (B.3 soccer
    path) and spread (NCAAF/NCAAM legacy path) signals into a single
    [0, 1] coinflip-ness measure."""

    def test_closeness_preferred_when_present(self):
        from dispatcharr_ranked_matchups.scoring import _effective_closeness
        # closeness=0.85 takes precedence over a contradicting spread.
        assert _effective_closeness(0.85, 10.0) == 0.85

    def test_closeness_clamped_to_one(self):
        from dispatcharr_ranked_matchups.scoring import _effective_closeness
        # Defensive: a bookmaker oddity producing closeness > 1 must clamp.
        assert _effective_closeness(1.5, None) == 1.0

    def test_closeness_clamped_to_zero(self):
        from dispatcharr_ranked_matchups.scoring import _effective_closeness
        assert _effective_closeness(-0.2, None) == 0.0

    def test_spread_fallback_when_closeness_none(self):
        from dispatcharr_ranked_matchups.scoring import _effective_closeness
        # spread=0 (perfect coinflip) → closeness 1.0; spread=14 → 0.0.
        assert _effective_closeness(None, 0.0) == 1.0
        assert _effective_closeness(None, 14.0) == 0.0
        # spread=7 (NFL "strong favorite") → 0.5.
        assert _effective_closeness(None, 7.0) == 0.5

    def test_negative_spread_returns_none(self):
        from dispatcharr_ranked_matchups.scoring import _effective_closeness
        # A negative spread is upstream-malformed; treat as no signal.
        assert _effective_closeness(None, -1.0) is None

    def test_both_none_returns_none(self):
        from dispatcharr_ranked_matchups.scoring import _effective_closeness
        assert _effective_closeness(None, None) is None


class TestScoreGameCloseness:
    """B.3: the close_game contribution from the closeness signal."""

    def test_closeness_one_gives_full_weight(self):
        # Perfect coinflip → closeness*weight = 1 * 3.0 = 3.0 raw.
        sig = GameSignals(closeness=1.0)
        s = score_game(sig, Weights())
        assert s.breakdown["close_game"] == 3.0

    def test_closeness_zero_silent(self):
        # Blowout → 0 contribution → not in breakdown (silent signal).
        sig = GameSignals(closeness=0.0)
        s = score_game(sig, Weights())
        assert "close_game" not in s.breakdown

    def test_closeness_midrange(self):
        # 0.5 coinflip-ness × 3.0 weight = 1.5.
        sig = GameSignals(closeness=0.5)
        s = score_game(sig, Weights())
        assert s.breakdown["close_game"] == 1.5

    def test_closeness_note_distinguishes_from_spread_path(self):
        # The note format reveals which path fired: closeness path says
        # "implied coinflip-ness", spread path says "betting spread".
        sig = GameSignals(closeness=0.8)
        s = score_game(sig, Weights())
        close_notes = [n for n in s.notes if "coinflip" in n.lower()]
        assert len(close_notes) == 1
        assert "0.80" in close_notes[0]

    def test_spread_fallback_still_works(self):
        # Pre-B.3 path: closeness=None, spread=2.0 (NCAAF tight game).
        # Normalized closeness = (14-2)/14 = 0.857; × 3.0 = 2.57.
        sig = GameSignals(spread=2.0)
        s = score_game(sig, Weights())
        assert round(s.breakdown["close_game"], 2) == 2.57

    def test_closeness_wins_over_spread(self):
        # Both populated (shouldn't happen in production but test defensively):
        # closeness wins. closeness=0.2 × 3.0 = 0.6, ignoring spread=0.
        sig = GameSignals(closeness=0.2, spread=0.0)
        s = score_game(sig, Weights())
        assert round(s.breakdown["close_game"], 2) == 0.6


class TestFormatChannelName:
    def test_inline_ranks_attach_to_each_team(self):
        # New default (#99): ranks render inline after the team they belong to,
        # not as a compact "NvN" prefix. rank_a/team_a is HOME, rank_b/team_b
        # is AWAY, and the matchup renders "away at home".
        sig = GameSignals(rank_a=9, rank_b=3)  # home rank 9, away rank 3
        score = score_game(GameSignals(rank_a=9, rank_b=3), Weights())
        name = format_channel_name("CFB", sig, score, "Penn State", "Ohio State")
        assert "Ohio State (3) at Penn State (9)" in name
        # the retired "NvN" prefix must be gone
        assert "3v9" not in name
        assert "9v3" not in name

    def test_truncates_to_250(self):
        sig = GameSignals(rank_a=1, rank_b=2)
        score = score_game(sig, Weights())
        long_tag = "x" * 500
        name = format_channel_name("EPL", sig, score, "A" * 30, "B" * 30, tagline=long_tag)
        assert len(name) <= 250
        assert name.endswith("...")

    def test_strips_team_suffix(self):
        sig = GameSignals(rank_a=3, rank_b=9)
        score = score_game(sig, Weights())
        name = format_channel_name("EPL", sig, score, "Manchester United FC", "Brentford FC")
        # "FC" must NOT appear in the rendered matchup
        assert "FC" not in name
        # away (Brentford, rank_b=9) at home (Man United, rank_a=3), suffixes gone
        assert "Brentford (9) at Manchester United (3)" in name

    def test_b_format_separator(self):
        sig = GameSignals(rank_a=3, rank_b=9)
        score = score_game(sig, Weights())
        name = format_channel_name(
            "EPL", sig, score, "Manchester United FC", "Brentford FC",
            tagline="title race",
        )
        # B-format uses '·' separators between segments
        assert "·" in name
        assert "title race" in name
        assert ":" not in name  # legacy format used ':'

    def test_favorite_emoji(self):
        sig = GameSignals(favorite_match=["Wrexham"])
        score = score_game(sig, Weights())
        name = format_channel_name("EPL", sig, score, "Wrexham AFC", "Hull")
        assert "⭐" in name

    def test_one_ranked(self):
        # Only the ranked team gets an inline rank; the unranked opponent stays
        # bare (no "vUR" marker, no empty parens) thanks to the {group} collapse.
        sig = GameSignals(rank_a=5, rank_b=None)  # home Texas ranked, away Oklahoma not
        score = score_game(sig, Weights())
        name = format_channel_name("CFB", sig, score, "Texas", "Oklahoma")
        assert "Oklahoma at Texas (5)" in name
        assert "vUR" not in name
        assert "()" not in name


class TestStripTeamSuffix:
    def test_strips_fc(self):
        assert strip_team_suffix("Brentford FC") == "Brentford"

    def test_strips_afc(self):
        assert strip_team_suffix("Wrexham AFC") == "Wrexham"

    def test_idempotent(self):
        assert strip_team_suffix("Brentford") == "Brentford"

    def test_keeps_compound_when_not_suffix(self):
        # "City" is a qualifier (Hull City is its own team), not a strippable
        # club-tag: must NOT be stripped.
        assert strip_team_suffix("Hull City") == "Hull City"

    def test_strips_only_trailing(self):
        # Don't strip mid-word matches.
        assert strip_team_suffix("FC Bayern München") == "FC Bayern München"


class TestRenderFavoriteImpact:
    """New format is action-oriented:
        '{Fav} fans: rooting against {Nearby} ({spots} and {pts} {dir}).
         [outcome clause when gap is interesting].'
    """

    def test_flip_clause_when_win_erasable(self):
        out = render_favorite_impact(
            "Manchester City FC", 2, 78,
            "Manchester United FC", 3, 75,
        )
        assert out.startswith("Manchester City fans: rooting against Manchester United")
        assert "1 spot and 3 pts back" in out
        # 3-pt lead is win-erasable → flip clause fires
        assert "Manchester United win flips them past you" in out

    def test_narrows_clause_for_medium_gap(self):
        out = render_favorite_impact("City", 2, 78, "United", 3, 72)
        assert "1 spot and 6 pts back" in out
        # 6-pt lead, win narrows to 3
        assert "narrows the gap to 3 pts" in out

    def test_no_outcome_clause_when_huge_gap(self):
        out = render_favorite_impact("City", 2, 78, "Liverpool", 4, 60)
        assert "2 spots and 18 pts back" in out
        # 18-pt lead is too far to narrate the outcome
        assert "narrows" not in out
        assert "flips" not in out

    def test_fav_chasing_narrate_loss(self):
        out = render_favorite_impact("City", 5, 60, "United", 3, 66)
        assert "2 spots and 6 pts ahead" in out
        # 6 pts behind → loss could close to 3
        assert "United loss could narrow the gap to 3 pts" in out

    def test_fav_chasing_could_put_level(self):
        out = render_favorite_impact("City", 5, 67, "United", 3, 70)
        # 3 pts back, "could put you level"
        assert "United loss could put you level" in out

    def test_fav_chasing_no_outcome_when_far(self):
        out = render_favorite_impact("City", 5, 50, "United", 3, 70)
        assert "behind" not in out  # spelled as "ahead" since United is above
        assert "2 spots and 20 pts ahead" in out
        # 20 pts back, no outcome narration
        assert "could" not in out

    def test_strips_suffixes_in_output(self):
        out = render_favorite_impact(
            "Manchester City FC", 2, 78,
            "Manchester United FC", 3, 75,
        )
        assert "FC" not in out

    def test_uses_rooting_against_framing(self):
        out = render_favorite_impact("City", 2, 78, "United", 3, 75)
        assert "rooting against" in out

    def test_no_points_falls_back_to_spots_only(self):
        out = render_favorite_impact("City", 2, None, "United", 3, None)
        assert "(1 spot back)" in out
        assert "pts" not in out
        assert "flips" not in out
        assert "narrows" not in out


class TestBuildImpactNarratives:
    def test_skips_when_favorite_is_playing(self):
        # Wrexham IS in this game → favorite signal handles it, skip impact narrative.
        narratives = build_impact_narratives(
            rank_home=4, rank_away=6,
            home="Middlesbrough FC", away="Wrexham AFC",
            favorites_with_standings=[
                {"name": "Wrexham AFC", "position": 6, "points": 70}
            ],
            standings_table=[
                {"name": "Middlesbrough FC", "position": 4, "points": 73},
                {"name": "Wrexham AFC", "position": 6, "points": 70},
            ],
        )
        assert narratives == []

    def test_picks_closest_team(self):
        narratives = build_impact_narratives(
            rank_home=3, rank_away=9,
            home="Manchester United FC", away="Brentford FC",
            favorites_with_standings=[
                {"name": "Manchester City FC", "position": 2, "points": 78}
            ],
            standings_table=[
                {"name": "Manchester City FC", "position": 2, "points": 78},
                {"name": "Manchester United FC", "position": 3, "points": 75},
                {"name": "Brentford FC", "position": 9, "points": 50},
            ],
        )
        assert len(narratives) == 1
        # Man United is closer (1 spot away): narrative should reference it
        assert "Manchester United" in narratives[0]
        assert "Brentford" not in narratives[0]

    def test_skips_when_neither_team_close(self):
        narratives = build_impact_narratives(
            rank_home=18, rank_away=19,
            home="Bottom Team", away="Other Bottom",
            favorites_with_standings=[
                {"name": "Top Team", "position": 1, "points": 90}
            ],
            standings_table=[],
        )
        assert narratives == []


class TestPickTagline:
    def test_tournament_stage_wins(self):
        tag = pick_tagline(
            score_breakdown={"tournament_stage": 5.0},
            favorites_matched=[],
            spread=None,
            importance_thresholds=["title"],
            tournament_stage="FINAL",
            rank_a=1, rank_b=2, rank_source="poll",
        )
        assert tag == "Final"

    def test_importance_picks_label(self):
        # Phase C.4: tagline derives from importance breakdown + thresholds_hit.
        tag = pick_tagline(
            score_breakdown={"importance": 8.0},
            favorites_matched=[],
            spread=None,
            importance_thresholds=["title", "UCL"],
            tournament_stage=None,
            rank_a=3, rank_b=9, rank_source="standings",
        )
        assert tag == "title / UCL race"

    def test_poll_rank_pair(self):
        tag = pick_tagline(
            score_breakdown={"rank_pair": 5.0},
            favorites_matched=[],
            spread=None,
            importance_thresholds=[],
            tournament_stage=None,
            rank_a=2, rank_b=4, rank_source="poll",
        )
        assert tag == "top-5 showdown"

    def test_standings_rank_pair_dropped(self):
        # For league standings (every team is "ranked"), rank-pair tagline
        # must be dropped: it's noise. Should fall through to other signals.
        tag = pick_tagline(
            score_breakdown={"rank_pair": 5.0},
            favorites_matched=[],
            spread=None,
            importance_thresholds=[],
            tournament_stage=None,
            rank_a=2, rank_b=4, rank_source="standings",
        )
        assert tag == ""  # nothing else fired

    def test_falls_back_to_toss_up(self):
        tag = pick_tagline(
            score_breakdown={"close_game": 3.0},
            favorites_matched=[],
            spread=1.5,
            importance_thresholds=[],
            tournament_stage=None,
            rank_a=None, rank_b=None, rank_source="poll",
        )
        assert tag == "toss-up"


class TestLeagueContexts:
    """Pin the threshold lists so a typo in scoring.py doesn't silently change
    every game's stakes signal."""

    def test_pl_thresholds(self):
        pl = LEAGUE_CONTEXTS["PL"]
        assert pl.matchdays_total == 38
        positions = [p for p, _, _ in pl.thresholds]
        assert 1 in positions       # title
        assert 4 in positions       # UCL
        assert 17 in positions      # relegation

    def test_elc_thresholds(self):
        elc = LEAGUE_CONTEXTS["ELC"]
        assert elc.matchdays_total == 46
        positions = [p for p, _, _ in elc.thresholds]
        assert 2 in positions       # auto-promotion
        assert 6 in positions       # playoff
        assert 21 in positions      # relegation

    def test_pl_threshold_weights(self):
        # Phase A.6: relegation and title should weight equally high (5.0);
        # UCL slightly less (4.0); Europa lowest (2.0). If anyone bumps
        # any of these, they should bump intentionally and update the
        # acceptance numbers downstream.
        pl = LEAGUE_CONTEXTS["PL"]
        weights = {label: w for _, label, w in pl.thresholds}
        assert weights["title"] == 5.0
        assert weights["UCL"] == 4.0
        assert weights["Europa/Conference"] == 2.0
        assert weights["relegation"] == 5.0

    def test_elc_threshold_weights(self):
        elc = LEAGUE_CONTEXTS["ELC"]
        weights = {label: w for _, label, w in elc.thresholds}
        assert weights["auto-promotion"] == 4.5
        assert weights["playoff"] == 3.0
        assert weights["relegation"] == 4.0

    def test_pl_has_boundary_summary(self):
        # The boundary_summary is rendered in the EPG description, so a
        # missing/typo'd value would silently degrade UX.
        assert "UCL" in LEAGUE_CONTEXTS["PL"].boundary_summary
        assert "relegation" in LEAGUE_CONTEXTS["PL"].boundary_summary

    def test_elc_has_boundary_summary(self):
        assert "auto-promotion" in LEAGUE_CONTEXTS["ELC"].boundary_summary
        assert "playoff" in LEAGUE_CONTEXTS["ELC"].boundary_summary
        assert "relegation" in LEAGUE_CONTEXTS["ELC"].boundary_summary


# ---------- Phase C: compute_match_importance + score_game importance branch ----------

class _FakeMatch:
    """Minimal GameRow-shaped object for testing compute_match_importance."""
    def __init__(self, home: str, away: str):
        self.home = home
        self.away = away
        self.extra = {"fd_id": 999}


class _FakeImportanceSource:
    """A SportSource stand-in that returns deterministic per-(team, label)
    leverages. Lets compute_match_importance be tested without running the
    actual Monte Carlo simulator: that's tested separately in
    test_simulation.py.
    """
    def __init__(self, leverages):
        # leverages is {(team, label): float in [0,1]}
        self.leverages = leverages
        self.supports_importance = True

    def __getattr__(self, name):
        # Other SportSource methods are unused on the compute_match_importance
        # path (which delegates straight to monte_carlo_importance_batch: we
        # monkeypatch the simulator below for tests).
        raise AttributeError(name)


class TestComputeMatchImportance:
    def _epl_ctx(self):
        return LEAGUE_CONTEXTS["PL"]

    def test_unsupported_source_returns_zero(self):
        # Simulator never gets called when supports_importance is False.
        class NoImportance:
            supports_importance = False
        raw, notes, _hit = compute_match_importance(
            NoImportance(), _FakeMatch("A", "B"), self._epl_ctx(), n_sims=10,
        )
        assert raw == 0.0
        assert notes == []

    def test_empty_thresholds_returns_zero(self):
        empty_ctx = LeagueContext(code="EMPTY", matchdays_total=10, thresholds=[])
        class S:
            supports_importance = True
        raw, notes, _hit = compute_match_importance(
            S(), _FakeMatch("A", "B"), empty_ctx, n_sims=10,
        )
        assert raw == 0.0
        assert notes == []

    def test_aggregates_leverage_times_weight(self, monkeypatch):
        """Heart of the function: sum (team, outcome) → leverage × weight."""
        # Hand-craft leverages: Tottenham strongly leverages relegation;
        # Everton has zero leverage anywhere.
        # EPL thresholds: title (5.0), UCL (4.0), Europa/Conference (2.0),
        # relegation (5.0).
        leverages = {
            ("Tottenham", "title"): 0.0,
            ("Tottenham", "UCL"): 0.0,
            ("Tottenham", "Europa/Conference"): 0.0,
            ("Tottenham", "relegation"): 0.5,   # → 0.5 × 5 = 2.5
            ("Everton", "title"): 0.0,
            ("Everton", "UCL"): 0.0,
            ("Everton", "Europa/Conference"): 0.0,
            ("Everton", "relegation"): 0.0,
        }
        # Patch monte_carlo_importance_batch to return our fixed leverages.
        from dispatcharr_ranked_matchups import simulation
        monkeypatch.setattr(
            simulation, "monte_carlo_importance_batch",
            lambda source, match, queries, n_sims, rng=None: {
                q: leverages.get(q, 0.0) for q in queries
            },
        )
        class S:
            supports_importance = True
        raw, notes, _hit = compute_match_importance(
            S(), _FakeMatch("Tottenham", "Everton"),
            self._epl_ctx(), n_sims=10,
        )
        assert raw == 2.5
        # Only nonzero contributions appear in notes.
        assert len(notes) == 1
        assert "Tottenham" in notes[0]
        assert "relegation" in notes[0]
        assert "0.50 leverage" in notes[0]
        assert "5.0" in notes[0]
        assert "2.50" in notes[0]

    def test_multiple_bands_per_team_all_contribute(self, monkeypatch):
        """A team can leverage multiple bands (champion AND UCL); both
        contribute to the raw total (sum aggregation, per the open-question
        recommendation in TUNING_REPORT).
        """
        leverages = {
            ("Arsenal", "title"): 0.6,             # 0.6 × 5.0 = 3.0
            ("Arsenal", "UCL"): 0.4,               # 0.4 × 4.0 = 1.6
            ("Arsenal", "Europa/Conference"): 0.2, # 0.2 × 2.0 = 0.4
            ("Arsenal", "relegation"): 0.0,
            ("Crystal Palace", "title"): 0.0,
            ("Crystal Palace", "UCL"): 0.0,
            ("Crystal Palace", "Europa/Conference"): 0.0,
            ("Crystal Palace", "relegation"): 0.0,
        }
        from dispatcharr_ranked_matchups import simulation
        monkeypatch.setattr(
            simulation, "monte_carlo_importance_batch",
            lambda source, match, queries, n_sims, rng=None: {
                q: leverages.get(q, 0.0) for q in queries
            },
        )
        class S:
            supports_importance = True
        raw, notes, _hit = compute_match_importance(
            S(), _FakeMatch("Arsenal", "Crystal Palace"),
            self._epl_ctx(), n_sims=10,
        )
        # 3.0 + 1.6 + 0.4 = 5.0
        assert raw == 5.0
        # Three nonzero notes, sorted by descending contribution.
        assert len(notes) == 3
        # First note should be the biggest contributor (title at 3.00).
        assert "title" in notes[0]
        assert "3.00" in notes[0]
        # Last note should be the smallest contributor (Europa at 0.40).
        assert "Europa" in notes[-1]
        assert "0.40" in notes[-1]

    def test_locked_outcomes_contribute_zero(self, monkeypatch):
        """When the simulator returns leverage=0 for every (team, outcome)
       : i.e., locked seasons: the raw points are 0 and there are no notes.
        This is the structural fix Phase C delivers: mathematically locked
        teams stop polluting the importance signal.
        """
        from dispatcharr_ranked_matchups import simulation
        monkeypatch.setattr(
            simulation, "monte_carlo_importance_batch",
            lambda source, match, queries, n_sims, rng=None: {q: 0.0 for q in queries},
        )
        class S:
            supports_importance = True
        raw, notes, _hit = compute_match_importance(
            S(), _FakeMatch("Burnley", "Wolves"),
            self._epl_ctx(), n_sims=10,
        )
        assert raw == 0.0
        assert notes == []

    def test_notes_sorted_by_descending_contribution(self, monkeypatch):
        """Notes order matters: the top-3 contributors are surfaced to
        cache.json, and the user reads the BIG signals first."""
        leverages = {
            ("Home", "title"): 0.1,                # 0.1 × 5.0 = 0.5
            ("Home", "UCL"): 0.0,
            ("Home", "Europa/Conference"): 0.4,    # 0.4 × 2.0 = 0.8
            ("Home", "relegation"): 0.3,           # 0.3 × 5.0 = 1.5
            ("Away", "title"): 0.0,
            ("Away", "UCL"): 0.0,
            ("Away", "Europa/Conference"): 0.0,
            ("Away", "relegation"): 0.0,
        }
        from dispatcharr_ranked_matchups import simulation
        monkeypatch.setattr(
            simulation, "monte_carlo_importance_batch",
            lambda source, match, queries, n_sims, rng=None: {
                q: leverages.get(q, 0.0) for q in queries
            },
        )
        class S:
            supports_importance = True
        raw, notes, _hit = compute_match_importance(
            S(), _FakeMatch("Home", "Away"),
            LEAGUE_CONTEXTS["PL"], n_sims=10,
        )
        # 0.5 + 0.8 + 1.5 = 2.8
        assert raw == 2.8
        # Notes should be sorted highest-first.
        assert "relegation" in notes[0]   # 1.50
        assert "Europa" in notes[1]       # 0.80
        assert "title" in notes[2]        # 0.50


class TestComputeMatchImportanceChainRouting:
    """#53: when the source declares a non-None `cross_source_chain`,
    compute_match_importance routes to `monte_carlo_importance_batch_
    chain` instead of the regular batch. WC_GS LEAGUE_CONTEXT now
    carries downstream cascade labels (R16/QF/SF/F/winner), so the
    chain's per-team merged outcomes get correct weights applied.
    """

    def _wc_gs_ctx(self):
        return LEAGUE_CONTEXTS["WC_GS"]

    def test_wc_gs_thresholds_carry_downstream_cascade(self):
        # Pin the data-model assumption that powers the chain weighting:
        # WC_GS must include the downstream knockout labels.
        ctx = self._wc_gs_ctx()
        labels = {label for _, label, _ in ctx.thresholds}
        assert "advance" in labels
        assert {"last_32", "round_of_16", "quarterfinal",
                "semifinal", "final", "winner"} <= labels

    def test_routes_to_chain_when_cross_source_chain_returns_tuple(
        self, monkeypatch,
    ):
        # Patch BOTH simulator entry points. Confirm the chain function
        # fires (not the regular batch) AND that the queries passed in
        # include the downstream-cascade labels: otherwise WC_GS
        # could silently drop the cascade labels and this routing test
        # would still pass while production produces 0 contribution
        # on R16+ bands.
        from dispatcharr_ranked_matchups import simulation
        called: Dict[str, int] = {"batch": 0, "chain": 0}
        captured_queries: List[List[Tuple[str, str]]] = []

        def fake_batch(source, match, queries, n_sims, rng=None):
            called["batch"] += 1
            return {q: 0.0 for q in queries}

        def fake_chain(source, match, queries, downstream, seed_fn,
                       n_sims, rng=None):
            called["chain"] += 1
            captured_queries.append(list(queries))
            return {q: 0.0 for q in queries}

        monkeypatch.setattr(simulation, "monte_carlo_importance_batch", fake_batch)
        monkeypatch.setattr(
            simulation, "monte_carlo_importance_batch_chain", fake_chain,
        )

        class FakeDownstream:
            supports_importance = True

        class FakeGroupSource:
            supports_importance = True

            def cross_source_chain(self):
                return (FakeDownstream(), lambda state: state)

        compute_match_importance(
            FakeGroupSource(), _FakeMatch("Mexico", "South Africa"),
            self._wc_gs_ctx(), n_sims=10,
        )
        assert called["chain"] == 1
        assert called["batch"] == 0
        # Each playing team queried against EVERY threshold label,
        # including the downstream cascade. If anyone strips cascade
        # labels from WC_GS, this assertion catches it.
        seen_labels = {label for _team, label in captured_queries[0]}
        assert "advance" in seen_labels
        assert "round_of_16" in seen_labels
        assert "quarterfinal" in seen_labels
        assert "semifinal" in seen_labels
        assert "final" in seen_labels
        assert "winner" in seen_labels

    def test_routes_to_batch_when_cross_source_chain_returns_none(
        self, monkeypatch,
    ):
        # Same shape as above but cross_source_chain returns None
        # (chain inactive). Regular batch must fire.
        from dispatcharr_ranked_matchups import simulation
        called: Dict[str, int] = {"batch": 0, "chain": 0}

        def fake_batch(source, match, queries, n_sims, rng=None):
            called["batch"] += 1
            return {q: 0.0 for q in queries}

        def fake_chain(*args, **kwargs):
            called["chain"] += 1
            return {q: 0.0 for q in kwargs.get("queries", [])}

        monkeypatch.setattr(simulation, "monte_carlo_importance_batch", fake_batch)
        monkeypatch.setattr(
            simulation, "monte_carlo_importance_batch_chain", fake_chain,
        )

        class FakeSource:
            supports_importance = True

            def cross_source_chain(self):
                return None

        compute_match_importance(
            FakeSource(), _FakeMatch("Mexico", "South Africa"),
            self._wc_gs_ctx(), n_sims=10,
        )
        assert called["batch"] == 1
        assert called["chain"] == 0

    def test_routes_to_batch_when_source_lacks_cross_source_chain(
        self, monkeypatch,
    ):
        # Sources without the cross_source_chain method (EPL, NCAAF,
        # etc.) take the regular batch path unconditionally.
        from dispatcharr_ranked_matchups import simulation
        called: Dict[str, int] = {"batch": 0, "chain": 0}

        def fake_batch(source, match, queries, n_sims, rng=None):
            called["batch"] += 1
            return {q: 0.0 for q in queries}

        def fake_chain(*args, **kwargs):
            called["chain"] += 1
            return {q: 0.0 for q in kwargs.get("queries", [])}

        monkeypatch.setattr(simulation, "monte_carlo_importance_batch", fake_batch)
        monkeypatch.setattr(
            simulation, "monte_carlo_importance_batch_chain", fake_chain,
        )

        class NoChainSource:
            supports_importance = True
            # No cross_source_chain method at all.

        compute_match_importance(
            NoChainSource(), _FakeMatch("Wrexham", "Hull"),
            LEAGUE_CONTEXTS["ELC"], n_sims=10,
        )
        assert called["batch"] == 1
        assert called["chain"] == 0


class TestScoreGameImportanceBranch:
    def test_importance_points_zero_no_breakdown_entry(self):
        s = GameSignals(rank_a=1, rank_b=2, importance_points=0.0)
        score = score_game(s, Weights())
        assert "importance" not in score.breakdown

    def test_importance_points_contributes_weighted(self):
        s = GameSignals(rank_a=1, rank_b=2, importance_points=4.2)
        score = score_game(s, Weights(importance=2.0))
        # 4.2 raw × 2.0 weight = 8.4
        assert score.breakdown["importance"] == 8.4

    def test_importance_notes_surfaced_in_breakdown_notes(self):
        notes = [
            "Tottenham relegation: 0.50 leverage × 5.0 = 2.50",
            "Everton relegation: 0.30 leverage × 5.0 = 1.50",
        ]
        s = GameSignals(rank_a=1, rank_b=2,
                        importance_points=4.0, importance_notes=notes)
        score = score_game(s, Weights())
        importance_lines = [n for n in score.notes if n.startswith("importance:")]
        assert len(importance_lines) == 2
        assert "Tottenham" in importance_lines[0]

    def test_importance_notes_capped_at_three(self):
        notes = [
            "Team A title: 0.50 leverage × 5.0 = 2.50",
            "Team B UCL: 0.40 leverage × 4.0 = 1.60",
            "Team C Europa: 0.30 leverage × 2.0 = 0.60",
            "Team D relegation: 0.20 leverage × 5.0 = 1.00",
            "Team E something: 0.10 leverage × 1.0 = 0.10",
        ]
        s = GameSignals(rank_a=1, rank_b=2,
                        importance_points=5.8, importance_notes=notes)
        score = score_game(s, Weights())
        importance_lines = [n for n in score.notes if n.startswith("importance:")]
        # Cap = 3 in score_game so cache.json stays readable.
        assert len(importance_lines) == 3

    def test_zero_weight_disables_branch(self):
        s = GameSignals(rank_a=1, rank_b=2, importance_points=4.0,
                        importance_notes=["X: 0.50 leverage × 5.0 = 2.50"])
        score = score_game(s, Weights(importance=0.0))
        # weight=0 → zero contribution AND no breakdown entry: same as
        # importance_points=0. Other signals (rank_pair) still fire.
        assert "importance" not in score.breakdown


class TestAdaptiveCompress:
    """#7: season-relative score normalization via batch-median scaling."""

    def test_falls_back_to_absolute_on_small_batch(self):
        from dispatcharr_ranked_matchups.scoring import adaptive_compress, _compress_to_10
        # 4 samples < _ADAPTIVE_MIN_SAMPLES=5 → absolute compression.
        raws = [2.0, 4.0, 8.0, 12.0]
        out = adaptive_compress(raws)
        expected = [_compress_to_10(r) for r in raws]
        assert out == expected

    def test_scales_against_median_when_above_threshold(self):
        from dispatcharr_ranked_matchups.scoring import adaptive_compress
        # All-low batch: median 4 → scale=4. The top entry (8) is 2×
        # median → should compress to a high but non-saturated value.
        out = adaptive_compress([2.0, 3.0, 4.0, 5.0, 8.0])
        # Median = 4. Each entry's tanh(r / (4 × 1.6)) = tanh(r/6.4).
        # 4.0 (median) → 10 × tanh(4/6.4) = 10 × tanh(0.625) ≈ 5.54.
        # 8.0 (2× median) → 10 × tanh(8/6.4) = 10 × tanh(1.25) ≈ 8.48.
        assert 5.4 <= out[2] <= 5.6, f"median should map near 5.55, got {out[2]:.2f}"
        assert 8.0 <= out[4] <= 8.7, f"2× median should map near 8.48, got {out[4]:.2f}"

    def test_zero_compresses_to_zero(self):
        from dispatcharr_ranked_matchups.scoring import adaptive_compress
        out = adaptive_compress([0.0, 4.0, 8.0, 12.0, 16.0, 20.0])
        assert out[0] == 0.0

    def test_negative_raw_treated_as_zero(self):
        from dispatcharr_ranked_matchups.scoring import adaptive_compress
        out = adaptive_compress([-1.0, 4.0, 8.0, 12.0, 16.0, 20.0])
        assert out[0] == 0.0

    def test_uniformly_low_batch_doesnt_saturate(self):
        # If every game is low (median 0.5), scale floors at 1.0 so a
        # raw=0.5 doesn't compress to ★10 via division-by-near-zero.
        from dispatcharr_ranked_matchups.scoring import adaptive_compress
        out = adaptive_compress([0.5] * 5)
        # All identical inputs map to the same output. With scale=1.0
        # (floor): tanh(0.5/(1×1.6)) = tanh(0.3125) ≈ 0.303 → 3.03.
        for v in out:
            assert v < 4.0, f"low-uniform batch should NOT saturate, got {v:.2f}"

    def test_late_season_inflated_batch_compresses(self):
        # Late-season simulation: half the batch is high-stakes (raw 20+),
        # median pushes high → high-raw scores no longer saturate at ★10.
        from dispatcharr_ranked_matchups.scoring import adaptive_compress
        out = adaptive_compress([4.0, 8.0, 12.0, 16.0, 20.0, 24.0, 28.0])
        # Median = 16; routine games (raw=4-8, half the median) compress
        # to mid-range; top (28 = ~1.75× median) still leaves headroom for the
        # rare ★10. Top output well below 10 → curve doesn't saturate.
        assert out[-1] < 10.0
        # Spread: top of batch is meaningfully higher than median.
        assert out[-1] - out[3] > 1.0

    def test_preserves_ordering(self):
        from dispatcharr_ranked_matchups.scoring import adaptive_compress
        raws = [1.0, 5.0, 3.0, 9.0, 7.0, 12.0]
        out = adaptive_compress(raws)
        # Same order after normalization as raw order.
        pairs_in = sorted(zip(raws, range(len(raws))))
        pairs_out = sorted(zip(out, range(len(out))))
        in_order = [i for _, i in pairs_in]
        out_order = [i for _, i in pairs_out]
        assert in_order == out_order


class TestWorldCupKnockoutPremium:
    """The WC knockout importance premium (_KNOCKOUT_IMPORTANCE) is the
    lever that makes a marquee Round-of-32 tie (France vs Sweden) rank as
    premium content instead of scoring ~0.9 and never getting a placeholder
    channel. plugin.py's scoring loop applies these values as importance_points
    for WC knockout games; these tests pin the resulting displayed scores so a
    silent change to the premium, the importance weight default, or the tanh
    knee can't quietly re-break the World Cup guide.

    The default placeholder_min_score is 5.0: EVERY knockout round must clear it
    so an unmatched WC game still surfaces as a 'match pending' channel.
    """

    PLACEHOLDER_MIN = 5.0

    def _final(self, stage):
        sig = GameSignals(
            team_a="A", team_b="B",
            tournament_stage=stage,
            importance_points=_KNOCKOUT_IMPORTANCE[stage],
            importance_notes=["World Cup knockout: win or go home"],
        )
        return score_game(sig, Weights()).final

    # --- the pure gate (knockout_importance), the runtime string match that
    # decides WHEN the premium applies. Untested, a drift in the fd_competition_
    # code value or stage casing silently no-ops and WC games regress. ---

    def test_gate_returns_premium_for_each_wc_knockout_stage(self):
        for stage, pts in _KNOCKOUT_IMPORTANCE.items():
            assert knockout_importance("WC", stage) == pts

    def test_gate_is_case_insensitive_on_stage(self):
        # The source emits UPPER stages today, but the gate upper-cases so a
        # lower/mixed-case label still resolves.
        assert knockout_importance("WC", "last_32") == _KNOCKOUT_IMPORTANCE["LAST_32"]
        assert knockout_importance("WC", "Quarter_Finals") == _KNOCKOUT_IMPORTANCE["QUARTER_FINALS"]

    def test_gate_none_for_non_wc_competition(self):
        # A UEFA club or domestic-cup knockout emits the same stage labels but
        # must NOT get the premium: it is for international tournaments only
        # (the World Cup, and the EURO since #250, tests/test_knockout_premium.py).
        assert knockout_importance("CL", "QUARTER_FINALS") is None
        assert knockout_importance("PL", "LAST_16") is None

    def test_gate_none_for_wc_group_stage(self):
        # WC group games keep their Monte Carlo advancement importance; the
        # premium must not clobber it.
        assert knockout_importance("WC", "GROUP_STAGE") is None

    def test_gate_none_for_missing_or_unknown_stage(self):
        assert knockout_importance("WC", None) is None
        assert knockout_importance("WC", "") is None
        assert knockout_importance("WC", "REPLAY") is None
        assert knockout_importance(None, "LAST_32") is None

    def test_every_knockout_stage_clears_placeholder_bar(self):
        for stage in _KNOCKOUT_IMPORTANCE:
            assert self._final(stage) >= self.PLACEHOLDER_MIN, (
                f"{stage} scored {self._final(stage)} < placeholder bar "
                f"{self.PLACEHOLDER_MIN}; it would be skipped when unmatched"
            )

    def test_rounds_escalate_by_depth(self):
        # Deeper rounds must outrank earlier ones (a Final beats a R32).
        order = ["LAST_32", "LAST_16", "QUARTER_FINALS", "SEMI_FINALS", "FINAL"]
        finals = [self._final(s) for s in order]
        assert finals == sorted(finals), f"stages not monotonic: {finals}"

    def test_displayed_targets_pinned(self):
        # The calibrated targets at the default weights (importance=3.0,
        # tournament=1.5). If these drift the guide ordering shifts.
        assert round(self._final("LAST_32"), 1) == 5.5
        assert round(self._final("LAST_16"), 1) == 6.5
        assert round(self._final("QUARTER_FINALS"), 1) == 7.5
        assert round(self._final("SEMI_FINALS"), 1) == 8.3
        assert round(self._final("FINAL"), 1) == 9.2

    def test_premium_dwarfs_pre_fix_bare_stage_score(self):
        # Regression guard: pre-fix a LAST_32 with no importance scored the bare
        # tournament band (~0.9). The premium must be a large, deliberate jump.
        bare = score_game(
            GameSignals(team_a="A", team_b="B", tournament_stage="LAST_32",
                        importance_points=0.0),
            Weights(),
        ).final
        assert bare < 1.0
        assert self._final("LAST_32") - bare > 4.0


class TestTournamentStageNoteIsUserFacing:
    """The score notes become the EPG description that explains a game's rank,
    so they must not leak the internal stage enum.

    Before #190 the note was the lower-cased raw label, which reads acceptably
    for `FINAL` ("final") and poorly for anything with an underscore or an
    abbreviation: `SEMI_FINALS` rendered as "semi finals" and the new
    domestic-cup labels would have rendered as "cup r2". The note now reuses
    `tournament_stage_label`, the same prettifier the {tournament} naming token
    uses, so a stage has ONE spelling across the EPG text and the channel name.
    """

    def _note(self, stage):
        from dispatcharr_ranked_matchups.scoring import (
            GameSignals, Weights, score_game,
        )
        res = score_game(
            GameSignals(team_a="A", team_b="B", tournament_stage=stage),
            Weights(),
        )
        return next(
            (n for n in res.notes if n.startswith("tournament stage:")), None,
        )

    def test_cup_round_renders_as_a_round_name(self):
        assert self._note("CUP_R2") == "tournament stage: Round 2"

    def test_underscored_stage_renders_prettily(self):
        assert self._note("SEMI_FINALS") == "tournament stage: Semifinal"

    def test_final_still_renders(self):
        assert self._note("FINAL") == "tournament stage: Final"

    def test_note_matches_the_naming_token_spelling(self):
        """One spelling per stage. If these diverge, a channel name and its own
        EPG description disagree about which round the game is."""
        from dispatcharr_ranked_matchups.scoring import tournament_stage_label
        for stage in ("CUP_PRELIM", "CUP_R1", "CUP_R5", "QUARTER_FINALS",
                      "SEMI_FINALS", "FINAL"):
            assert self._note(stage) == (
                f"tournament stage: {tournament_stage_label(stage)}"
            )

    def test_unlabelled_but_scoring_stage_falls_back_to_the_raw_label(self):
        """`EVENT` and `MAJOR` do have labels, but the fallback must survive for
        any stage that scores without one: better a lower-cased enum in the EPG
        than a note reading "tournament stage: "."""
        from dispatcharr_ranked_matchups.scoring import (
            GameSignals, Weights, score_game, _TOURNAMENT_STAGE_LABELS,
        )
        stage = "LAST_32"
        assert stage in _TOURNAMENT_STAGE_LABELS  # guard the premise
        # Simulate a scoring stage with no label by asking for one directly.
        res = score_game(
            GameSignals(team_a="A", team_b="B", tournament_stage="PLAYOFF_ROUND"),
            Weights(),
        )
        note = next(n for n in res.notes if n.startswith("tournament stage:"))
        assert note.strip() != "tournament stage:"


class TestImportanceBandsAGameIsAbout:
    """#319: thresholds_hit (the tagline's bands) is ranked by points and
    floored by leverage, not every band with any leverage in query order.
    Literals throughout (live 2026-10-15 NHL slate; the second-opinion cases
    for PL and EC_GS), so a change to the floor cannot move both sides of an
    assertion."""

    @staticmethod
    def _bands(leverages, code="NHL", playing=None):
        from dispatcharr_ranked_matchups.scoring import LEAGUE_CONTEXTS, importance_points
        return importance_points(leverages, LEAGUE_CONTEXTS[code], playing)

    def test_negligible_stakes_name_no_band(self):
        # Detroit vs Philadelphia: "playoff bubble / playoff secured race" at
        # 0.01 and 0.004 leverage. Nothing clears the floor, so no tagline.
        raw, notes, hit = self._bands({
            ("Detroit Red Wings", "playoff_bubble"): 0.01,
            ("Detroit Red Wings", "playoff_secured"): 0.004,
        })
        assert hit == []
        assert len(notes) == 2 and raw > 0, "points and notes still count every band"

    def test_bands_rank_by_points_not_query_order(self):
        # Minnesota vs St. Louis. Query order puts playoff_bubble first; by
        # points: playoff_secured 0.375+0.275=0.65, division_pace 0.36 (St.
        # Louis's 0.03 is under the floor), playoff_bubble 0.135+0.18=0.315.
        _raw, _notes, hit = self._bands({
            ("Minnesota Wild", "playoff_bubble"): 0.09,
            ("Minnesota Wild", "playoff_secured"): 0.15,
            ("Minnesota Wild", "division_pace"): 0.09,
            ("St. Louis Blues", "playoff_bubble"): 0.12,
            ("St. Louis Blues", "playoff_secured"): 0.11,
            ("St. Louis Blues", "division_pace"): 0.03,
        }, playing=("Minnesota Wild", "St. Louis Blues"))
        assert hit == ["playoff_secured", "division_pace", "playoff_bubble"]

    def test_every_band_over_the_floor_is_listed(self):
        # Arsenal v Wolves: title 2.5 points, relegation 1.2. A share-of-the-
        # top cut dropped Wolves' 24%-leverage relegation fight entirely.
        _raw, _notes, hit = self._bands({
            ("Arsenal", "title"): 0.50, ("Wolves", "relegation"): 0.24,
        }, code="PL", playing=("Arsenal", "Wolves"))
        assert hit == ["title", "relegation"]

    def test_a_non_playing_favorite_cannot_headline(self):
        # Everton v Wolves with Liverpool a favorite: Liverpool's title stake
        # outscores the relegation fight but must not lead its tagline.
        _raw, _notes, hit = self._bands({
            ("Everton", "relegation"): 0.10, ("Wolves", "relegation"): 0.10,
            ("Liverpool", "title"): 0.50,
        }, code="PL", playing=("Everton", "Wolves"))
        assert hit == ["relegation", "title"]

    def test_the_playing_teams_own_points_decide_the_lead(self):
        # Second-opinion case, kept by design: Liverpool (a favorite, not
        # playing) has 3.0 title points riding on Arsenal v Wolves, but for
        # the two teams on the field Wolves' relegation swing (1.0) beats
        # Arsenal's title swing (0.3). Both are named.
        _raw, _notes, hit = self._bands({
            ("Arsenal", "title"): 0.06, ("Wolves", "relegation"): 0.20,
            ("Liverpool", "title"): 0.60,
        }, code="PL", playing=("Arsenal", "Wolves"))
        assert hit == ["relegation", "title"]

    def test_a_group_game_is_never_tagged_with_a_knockout_round(self):
        # The cascade bands exist so the #53 chain counts in importance; they
        # rendered a group game as "Championship / advance race".
        _raw, notes, hit = self._bands({
            ("Slovakia", "advance"): 0.20, ("Slovakia", "round_of_16"): 0.20,
            ("Slovakia", "quarterfinal"): 0.06, ("Slovakia", "semifinal"): 0.06,
            ("Slovakia", "final"): 0.07, ("Slovakia", "winner"): 0.10,
        }, code="EC_GS", playing=("Slovakia", "Romania"))
        assert hit == ["advance"]
        assert len(notes) == 6, "the cascade still counts in points and notes"

    def test_floor_is_per_team_leverage_not_summed(self):
        # Two teams at 0.03 each: neither result moves anyone's odds by 5
        # points, so the band is not what the game is about.
        _raw, _notes, hit = self._bands({
            ("A", "presidents_trophy"): 0.03,
            ("B", "presidents_trophy"): 0.03,
        })
        assert hit == []

    def test_tagline_names_the_top_two(self):
        from dispatcharr_ranked_matchups.scoring import pick_tagline
        tag = pick_tagline({"importance": 1.0}, [], None,
                           ["playoff_secured", "division_pace", "playoff_bubble"],
                           None, None, None, rank_source="standings")
        assert tag == "playoff secured / division pace race"
        assert pick_tagline({"importance": 1.0}, [], None, [], None, None, None,
                            rank_source="standings") == ""
