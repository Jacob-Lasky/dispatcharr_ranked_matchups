"""Transparent interestingness scoring with per-signal breakdown + helpers.

Design principle: the score MUST show its work. Every game's raw score is the
sum of per-signal contributions, each visible in the cache, and the final 0-10
score is that raw sum compressed (_compress_to_10 / adaptive_compress). When the user says
"this game should be ranked higher", they can see exactly which signal needs
to be tuned.

Signals:
  - rank_pair / one_ranked: mean of the two teams' percentile strength within
    the field they are ranked in (a 20-club league table; a 25-deep poll read
    against its sport's eligible field, #198), scaled to RANK_SCALE. One
    formula; the key just records whether both sides ranked.
  - favorite: at least one favorite team involved → flat boost
  - close_game: tight betting spread → score inversely proportional to spread
  - rivalry: known rivalry game → flat boost
  - narrative: LLM-judged narrative score (playoff race, history, stakes)
  - importance: Lahvička Monte Carlo standings leverage (see compute_match_importance)
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, cast

from . import naming

# Trailing club-tag tokens (FC/AFC/etc) and generic second-words (United/City/
# etc) live in _util so matcher.py can use them without importing scoring.
from ._util import GENERIC_TEAM_SECOND_WORDS, TEAM_SUFFIX_TOKENS

# Sentinel rank for unranked teams. Picked so that "unranked vs unranked" sums
# to a clearly worst value but doesn't dominate finite scoring.
UNRANKED = 26

# Depth of a poll-style ranked pool (AP Top 25, United Soccer Coaches Top 25,
# D1Baseball Top 25). Used when a source does not tell us its pool size.
RANK_POOL_DEFAULT = 25

# Raw points a game of two #1-caliber teams earns on the rank signal, before
# weights.rank. Kept at 10.0 so the signal's magnitude is unchanged from the
# pre-percentile formulation for a 25-deep pool.
RANK_SCALE = 10.0

# Sentinel value used in the `cutoff` slot of LEAGUE_CONTEXTS thresholds
# for group-stage contexts (WC_GS, EC_GS). The cutoff is unused by
# compute_match_importance for group_advance format: advancement is
# decided by top-N-per-group sort in GroupStageSoccerSource.terminal_
# outcomes, not by a flat threshold comparator. The sentinel exists so
# accidental code that DOES try to compare against this value raises a
# loud TypeError instead of silently producing 0 importance.
_GROUP_ADVANCE_SENTINEL = "_group_advance"


@dataclass
class Weights:
    """Per-signal weights. Tweakable via plugin settings.

    Defaults reflect priority order: importance > rank > favorites > tournament/spread.
    Narrative defaults to 0 because the importance signal covers the structural
    "stakes" ground (champion / UCL / relegation leverage on each match). Enable
    LLM narrative by setting weight > 0 for game-flavor / storyline coverage that
    Monte Carlo can't capture.
    """
    rank: float = 1.0
    # spread/closeness signal: applied to a [0, 1] coinflip-ness measure.
    # 1.0 = pick'em → full contribution; 0.0 = blowout → no contribution.
    # B.3 reformulated the underlying signal from raw spread to devigged
    # bookmaker probabilities (for soccer; NCAAF / NCAAM still convert
    # spread to coinflip-ness via score_game's fallback). Default bumped
    # from 0.1 to 3.0 because the underlying range is now [0, 1] instead
    # of [0, 7]: same per-game magnitude (~3 raw for a pick'em).
    spread: float = 3.0
    favorite: float = 6.0
    rivalry: float = 2.0
    tournament: float = 1.5      # knockout-stage cup games
    narrative: float = 0.0       # LLM narrative score (disabled by default)
    # Lahvička Monte Carlo importance. Per-game raw points are
    # sum_over_(team,outcome) of leverage × consequence_weight (leverage in
    # [0,1] from Kendall tau-c, weight from LEAGUE_CONTEXTS thresholds:
    # relegation=5, UCL=4, title=5, etc.). 3.0 calibrates such that a
    # typical high-leverage relegation six-pointer reads ~15 raw points
    # (0.5 leverage × 5 weight × 2 teams = 5, × 3.0 = 15).
    importance: float = 3.0


@dataclass
class GameSignals:
    """Per-game signal inputs. Sport-agnostic."""
    rank_a: Optional[int] = None      # team A's rank (None if unranked)
    rank_b: Optional[int] = None      # team B's rank
    # Size of the pool rank_a / rank_b are drawn from: a league's table has
    # one entry per club (20 for the PL, 24 for the Championship), a poll is
    # 25 deep. REQUIRED for the two to be comparable; see _rank_strength.
    rank_pool_size: Optional[int] = None
    # True when the pool ranks EVERY eligible team (a league table), False
    # when it ranks only the top N of a larger field (a poll). Decides
    # whether last place bottoms out at 0.0 or stays above unranked.
    # Defaults False because an undeclared pool is the poll case.
    rank_pool_exhaustive: bool = False
    # How many teams the POLL is drawn from (#198): 138 FBS programmes for the
    # AP football poll, 365 Division I men's basketball programmes, and so on.
    # Read only for a SELECTIVE pool, where it turns "#25 of a 25-deep poll"
    # into "25th of 138". None means the published pool is treated as the
    # whole field, which is exactly right for a league table and is the
    # pre-#198 behaviour for an undeclared poll. See _rank_strength.
    rank_field_size: Optional[int] = None
    team_a: str = ""
    team_b: str = ""
    favorite_match: List[str] = field(default_factory=list)  # which favorites match
    spread: Optional[float] = None    # absolute betting spread (NCAAF / NCAAM path)
    # B.3 coinflip-ness signal in [0, 1]. Soccer populates this from
    # devigged moneyline probabilities; NCAAF / NCAAM still populate
    # `spread`. score_game prefers closeness when present, falls back
    # to a normalized spread otherwise. DO NOT populate BOTH on the
    # same signal: pick the right path per source. See sources/base.py.
    closeness: Optional[float] = None

    tournament_stage: Optional[str] = None  # 'FINAL', 'SEMI_FINALS', 'QUARTER_FINALS', etc.

    is_rivalry: bool = False
    narrative_score: Optional[float] = None  # 0-10 from LLM (last)

    # Lahvička Monte Carlo importance, pre-weight. Sources that don't
    # implement compute_match_importance leave these at 0 / empty; the
    # importance block in score_game then contributes nothing.
    # `importance_thresholds_hit` is the outcome bands this game is about,
    # biggest first (see importance_points: a leverage floor, then ranked by
    # points, over the playing teams plus in-league favorites). pick_tagline
    # uses it for editorial taglines ("relegation race" / "title race").
    importance_points: float = 0.0
    importance_notes: List[str] = field(default_factory=list)
    importance_thresholds_hit: List[str] = field(default_factory=list)


# ---------- League-specific thresholds ----------

@dataclass
class LeagueContext:
    """Per-league data the plugin uses to compute stakes signals.

    `boundary_summary` is a one-line human description of how
    standings translate to outcomes (UCL spots, relegation, playoff
    qualification). Rendered in the EPG description as a reminder of
    WHY a position-based race matters.

    `thresholds` is a list of (cutoff, label, weight) triples. The
    weight is the cross-sport consequence weight from the
    leverage-times-consequence calibration: relegation = 5, UCL = 4,
    Europa = 2, knockout final = 5, UCL winner = 10, etc. See
    TUNING_REPORT.md's cross-sport calibration section in
    /coding/dispatcharr_ranked_matchups_sim/ for the rationale.

    `cutoff` is polymorphic by `format`:
      - format="league": int league position (e.g., 4 = top-4 UCL spot)
      - format="knockout": str round identifier matching the bracket
        source's stage labels (e.g., "QUARTER_FINALS"). A team is
        considered "in" the band if their `round_reached` equals or
        exceeds this round. The bracket source ranks rounds by depth.
      - format="win_count": int MINIMUM win count (e.g., 11 = 11+ wins
        gets the "11_wins" label). Cumulative: 11 wins gets "11_wins"
        AND every lower-cutoff band that's still set. NCAAF / NCAAM /
        NBA / MLB regular seasons use this.
      - format="points_count": int MINIMUM standings-points count.
        NHL uses this because OT / SO losses bank a partial point,
        making raw win count a misleading playoff predictor. Bands at
        95 / 100 / 110 / 125 points.
    """
    code: str                    # 'PL', 'ELC', 'CL', etc.
    matchdays_total: int         # season length (38 for EPL, 46 for ELC). 0 = N/A (knockouts).
    thresholds: List[Tuple[Any, str, float]] = field(default_factory=list)
    boundary_summary: str = ""   # e.g. "Top 4 → UCL · 5-7 → Europa · bottom 3 → relegation"
    format: str = "league"       # "league" | "knockout" | "win_count" | "points_count"
    # Only meaningful for format="group_advance" (WC_GS / EC_GS). N > 0 means
    # the top N third-place teams across ALL groups also advance, ranked by
    # points → goal_diff → goals_for (→ wins for EURO, UEFA Article 19.04) →
    # alphabetical fallback; see GroupStageSoccerSource._compute_group_standings.
    # Default 0 = strict top-2-per-group, no third-place advancement. See #52.
    #   WC 2026: 12 groups, top 2 + 8 best 3rds = 32 advancing → best_third_place_count=8
    #   EURO 2024: 6 groups, top 2 + 4 best 3rds = 16 advancing → best_third_place_count=4
    best_third_place_count: int = 0


# Knockout-round depth ordering. Higher = deeper. The bracket source's
# `terminal_outcomes` uses this to assign every band a team has reached
# (a finalist reached the final AND the semis AND the quarters etc.).
# DO NOT use stage names not present here as knockout thresholds: the
# round-rank lookup would silently return -1 and no team would qualify.
KNOCKOUT_ROUND_DEPTH: Dict[str, int] = {
    # UEFA cup soccer (UCL / UEL / UECL):
    "PLAYOFFS":        0,  # UCL play-off round (pos 9-24 entrants)
    # International tournaments use LAST_32 as the entry-level knockout
    # round in the 48-team World Cup 2026 format. Same depth as
    # PLAYOFFS because both are "before LAST_16"; no competition uses
    # both stages, so they don't collide in the bracket cascade.
    "LAST_32":         0,
    "LAST_16":         1,
    "QUARTER_FINALS":  2,
    "SEMI_FINALS":     3,
    "FINAL":           4,
    "WINNER":          5,  # synthetic: only the cup winner reaches this
    # NHL Stanley Cup Playoffs (best-of-7 each round, 4 rounds):
    "R1":              0,  # First round (8 series, 16 teams)
    "R2":              1,  # Second round / Division finals (4 series)
    "CONF_FINAL":      2,  # Conference finals (2 series)
    "CUP_FINAL":       3,  # Stanley Cup Final (1 series)
    "CUP_WINNER":      4,  # Stanley Cup champion
    # MLB postseason: Wild Card best-of-3 (6 series across both leagues),
    # Division Series best-of-5 (4 series), LCS best-of-7 (2 series),
    # World Series best-of-7. WC and LDS depths differ: a team that
    # wins the WC reaches LDS, etc.
    "WC":              0,  # Wild Card Series (entry round)
    "LDS":             1,  # Division Series
    "LCS":             2,  # League Championship Series
    "WS":              3,  # World Series
    "WS_WINNER":       4,  # World Series champion
    # NBA playoffs: 4 rounds, best-of-7 each. R1 depth 0 is shared with
    # NHL above: terminal_outcomes reads per-league band cutoffs so
    # there's no cross-contamination.
    "CSF":             1,  # Conference Semifinals (4 series)
    "CF":              2,  # Conference Finals (2 series)
    "FINALS":          3,  # NBA Finals (1 series) / WNBA Finals (1 series)
    "FINALS_WINNER":   4,  # NBA Champion
    # WNBA playoffs: 3 rounds, mixed series lengths. R1 (depth 0) and
    # FINALS (depth 3) reuse labels already above: terminal_outcomes
    # reads per-league bands so no cross-contamination. SF needs its
    # own depth between R1 and FINALS.
    "SF":              1,  # WNBA Semifinals (between R1 and FINALS)
    "WNBA_WINNER":     4,  # WNBA Champion (same synthetic depth as FINALS_WINNER)
    # NCAA Women's March Madness: 6 rounds, all single-game elimination.
    # SERIES_LENGTH=1 per stage; first to 1 win clinches.
    "R64":             0,  # 1st Round (32 games)
    "R32":             1,  # 2nd Round (16 games)
    "S16":             2,  # Sweet 16 (8 games)
    "E8":              3,  # Elite 8 (4 games)
    "F4":              4,  # Final Four (2 games)
    "NCG":             5,  # National Championship Game
    "NCG_WINNER":      6,  # National Champion
    # NFL playoffs: 4 rounds, single-game elimination. The "WC" label
    # above (depth 0) is shared with MLB Wild Card Series: both happen
    # to be at depth 0 in their respective brackets, and
    # terminal_outcomes reads per-league bands.
    "DIV":             1,  # Divisional Playoffs
    "CONF":            2,  # Conference Championship
    "SB":              3,  # Super Bowl
    "SB_WINNER":       4,  # Super Bowl Champion
    # NCAA Baseball College World Series. Only the cleanly-labeled
    # best-of-3 stages (BSB_SR, MCWS_F) are currently emitted as ties;
    # BSB_REG and MCWS are forward-compat depth placeholders that #43
    # wires up via chronological inference of the double-elim brackets.
    "BSB_REG":         0,  # Regional (16 sites × 4 teams, double-elim; #43)
    "BSB_SR":          1,  # Super Regional (8 sites × 2 teams, best-of-3)
    "MCWS":            2,  # 8-team double-elim in Omaha (#43)
    "MCWS_F":          3,  # Championship Final (best-of-3)
    "MCWS_W":          4,  # MCWS Champion
    # NCAA Softball Women's College World Series. Parallel to baseball:
    # only SB_SR and WCWS_F are currently emitted; SB_REG and WCWS are
    # forward-compat placeholders for #43.
    "SB_REG":          0,  # Regional (#43)
    "SB_SR":           1,  # Super Regional (best-of-3)
    "WCWS":            2,  # 8-team double-elim in OKC (#43)
    "WCWS_F":          3,  # Championship Finals (best-of-3)
    "WCWS_W":          4,  # WCWS Champion
    # MLS Cup playoffs (issue #30 part B). Mixed format: Wild Card
    # single-leg entry, R1 best-of-3, then single-leg CSF / CF / MLS Cup
    # Final. MLS-prefixed labels so depths don't collide with NHL "R1"
    # at depth 0 or MLB "WC" at depth 0: each league reads its own
    # bands, but within MLS the WC→R1→CSF advance must move up in
    # depth, requiring unique labels.
    "MLS_WC":          0,  # Wild Card play-in (8 vs 9 seed each conference)
    "MLS_R1":          1,  # Round One (best-of-3)
    "MLS_CSF":         2,  # Conference Semifinals (single-leg)
    "MLS_CF":          3,  # Conference Finals (single-leg)
    "MLS_CUP":         4,  # MLS Cup Final (single-leg, cross-conference)
    "MLS_CUP_WINNER":  5,  # MLS Cup Champion (synthetic)
}


# FIFA World Cup knockout cascade thresholds. Shared by:
#   - WC: the knockout source's own context (post-group bracket).
#   - WC_GS: the group-stage context, which inherits these labels so
#     the #53 cross-source chain can attribute downstream-cascade
#     leverage to group games. If WC weights change, BOTH contexts
#     need the updated values; sharing via this constant prevents
#     drift between the knockout source and the group-stage chain.
_WC_KNOCKOUT_THRESHOLDS: List[Tuple[str, str, float]] = [
    ("LAST_32",        "last_32",       0.5),
    ("LAST_16",        "round_of_16",   1.5),
    ("QUARTER_FINALS", "quarterfinal",  3.0),
    ("SEMI_FINALS",    "semifinal",     5.0),
    ("FINAL",          "final",         8.0),
    ("WINNER",         "winner",       15.0),
]


# UEFA EURO knockout cascade thresholds, shared by EC (the knockout source's
# own context) and EC_GS (the group stage, which inherits them so the #78
# cross-source chain can attribute knockout leverage to group games). Same
# reason as _WC_KNOCKOUT_THRESHOLDS above: one constant, so the two contexts
# cannot drift apart. EURO's entry round is LAST_16, so `round_of_16` is held
# by exactly the teams that `advance` (as WC's `last_32` is); its 1.0 weight
# rides on top of the group stage's own `advance` band.
_EC_KNOCKOUT_THRESHOLDS: List[Tuple[str, str, float]] = [
    ("LAST_16",        "round_of_16",   1.0),
    ("QUARTER_FINALS", "quarterfinal",  2.5),
    ("SEMI_FINALS",    "semifinal",     4.0),
    ("FINAL",          "final",         6.0),
    ("WINNER",         "winner",       10.0),
]

# International-tournament knockout importance FLOOR (pre-weight
# importance_points), keyed by the UPPER-cased tournament stage. A knockout
# game is win-or-go-home: maximal stakes. compute_match_importance scores it
# from the simulated bracket once the row is placed in it (#243), and then it
# is usually far ABOVE these values: EURO 2024's knockouts replayed through the
# real KnockoutSoccerSource scored round of 16 6.5-13.1, quarter-finals
# 10.7-16.9 and the final 18.4 (measured 2026-10-12). But when the game cannot
# be placed (the bracket fetch gave up, the fixture's teams are not in the
# simulated bracket yet, no chain) it scores 0, and without a floor a marquee
# World Cup Round-of-32 tie (e.g. France vs Sweden) scored only its
# tournament-stage band (raw 1.5 -> ~0.95/10), BELOW a random regular-season
# game AND below placeholder_min_score, so it never even got a placeholder
# channel. EURO knockouts had no floor at all until #250.
#
# A FLOOR, never an override: plugin.py applies it only when it beats the
# simulated value. DO NOT turn it back into an override; that cut a placed
# EURO final from 18.4 to 6.0 (displayed 10.0 -> 9.2) and threw away its
# explanation (#250 review).
#
# ONE map for every competition granted the premium
# (`_KNOCKOUT_PREMIUM_COMPETITIONS`): a round is worth the same in any of them,
# and a competition simply never emits the rounds it does not have (the EURO has
# no LAST_32 and no THIRD_PLACE). DO NOT add a per-competition table; the next
# tournament is one line in `_KNOCKOUT_PREMIUM_COMPETITIONS`.
#
# DO NOT move this into the shared `stage_score` tournament ladder in score_game:
# that ladder caps at a FINAL (5.0 x tournament weight 1.5 = 7.5 raw -> 4.37/10,
# still under the 5.0 placeholder bar), inverting it (R32 > FINAL) would be
# nonsensical, and its QF/SF/FINAL keys are shared with NHL/NBA so a bump there
# would silently boost those sports too. The importance channel is the design's
# top-priority signal (see the ScoringWeights docstring: "importance > rank >
# favorites > tournament"), is uncapped, and is applied per-competition in
# plugin.py's scoring loop, so only the competitions named below are affected.
#
# Values chosen so that, at the default `importance` scoring weight (3.0) plus each stage's
# tournament band, the displayed 0-10 score escalates R32~5.5 -> R16~6.5 ->
# QF~7.6 -> SF~8.3 -> FINAL~9.2, all clearing placeholder_min_score's 5.0 default.
# THIRD_PLACE has no tournament band, so its premium is set to still clear 5.0.
# If the importance weight is retuned, these displayed targets shift proportionally,
# which is the intended, coherent behavior of an importance weight.
_KNOCKOUT_IMPORTANCE: Dict[str, float] = {
    "LAST_32":        2.8,
    "LAST_16":        3.4,
    "QUARTER_FINALS": 4.0,
    "SEMI_FINALS":    4.6,
    "FINAL":          6.0,
    "THIRD_PLACE":    3.4,
}

# The competitions whose knockout games get `_KNOCKOUT_IMPORTANCE`, by FD.org
# competition code (the `fd_competition_code` a row carries and the
# LEAGUE_CONTEXTS key), with the name the score note uses. International
# tournaments only: club and domestic cups (CL, the English cups) emit the same
# stage labels but keep their Monte Carlo importance, which is what the
# original World-Cup-only scoping protected. EURO reuses the World Cup's values
# (#250, a decided call: the alternative was scaling them to the lower EURO
# band weights). `tests/test_knockout_premium.py` fails a competition whose
# knockout bracket chain is wired (`soccer._CHAIN_BRACKETS`) and is missing here.
_KNOCKOUT_PREMIUM_COMPETITIONS: Dict[str, str] = {
    "WC": "World Cup",
    "EC": "EURO",
}


def knockout_importance(
    comp_code: Optional[str], stage: Optional[str]
) -> Optional[float]:
    """Importance-points premium for an international-tournament knockout
    game, or None.

    Pure gate for the knockout premium so plugin.py's `_action_refresh`
    scoring loop stays a thin caller and this runtime string match (competition
    code + stage label) is unit-testable in isolation: a silent drift in the
    `fd_competition_code` value or the stage casing would otherwise regress
    knockout games back to their bare ~0.9 tournament-band score with no test
    to catch it.

    Returns None for anything that is NOT such a game (a competition not in
    `_KNOCKOUT_PREMIUM_COMPETITIONS`, or a group-stage game, whose importance
    is left to the Monte Carlo simulation). See _KNOCKOUT_IMPORTANCE for the
    why and the calibrated displayed-score targets.
    """
    if comp_code not in _KNOCKOUT_PREMIUM_COMPETITIONS:
        return None
    return _KNOCKOUT_IMPORTANCE.get((stage or "").upper())


def knockout_premium_note(comp_code: str) -> str:
    """The score note for a game `knockout_importance` gave a premium."""
    return f"{_KNOCKOUT_PREMIUM_COMPETITIONS[comp_code]} knockout: win or go home"


LEAGUE_CONTEXTS: Dict[str, LeagueContext] = {
    "PL": LeagueContext(
        code="PL", matchdays_total=38,
        thresholds=[
            (1,  "title",             5.0),
            (4,  "UCL",               4.0),
            (7,  "Europa/Conference", 2.0),
            (17, "relegation",        5.0),
        ],
        boundary_summary="Top 4 → UCL · 5-7 → Europa · bottom 3 → relegation",
    ),
    "ELC": LeagueContext(
        code="ELC", matchdays_total=46,
        thresholds=[
            (2,  "auto-promotion", 4.5),
            (6,  "playoff",        3.0),
            (21, "relegation",     4.0),
        ],
        boundary_summary="Top 2 → auto-promotion · 3-6 → promotion playoff · bottom 3 → relegation",
    ),
    "CL": LeagueContext(
        code="CL", matchdays_total=0, format="knockout",
        thresholds=[
            ("LAST_16",        "round_of_16",   1.0),
            ("QUARTER_FINALS", "quarterfinal",  2.0),
            ("SEMI_FINALS",    "semifinal",     3.0),
            ("FINAL",          "final",         5.0),
            ("WINNER",         "winner",       10.0),
        ],
        boundary_summary="R16 → QF → SF → Final → Champion",
    ),
    # Top-flight European leagues. Slot semantics differ by league:
    #   - UCL slots: Bundesliga 4, La Liga 4, Serie A 4, Ligue 1 3 (one
    #     fewer; FL1's 4th place enters UEL/UECL playoff).
    #   - Bundesliga: 16th plays relegation playoff vs Bundesliga 2's 3rd;
    #     17-18 directly relegated. We use cutoff=15 (i.e. position > 15
    #     == positions 16/17/18) to fire the relegation band for all three.
    #   - La Liga / Serie A (20 teams): bottom 3 (18-20) relegated.
    #   - Ligue 1 (18 teams): 16-18 relegated (same shape as BL1).
    # Cross-sport weights mirror EPL's slot-by-slot importance because the
    # consequences (UCL prize money, relegation revenue hit) are roughly
    # comparable across the Big Five. Tuning each weight per-league
    # would be premature without season-replay data.
    "BL1": LeagueContext(
        code="BL1", matchdays_total=34,
        thresholds=[
            (1,  "title",             5.0),
            (4,  "UCL",               4.0),
            (6,  "Europa/Conference", 2.0),
            (15, "relegation",        5.0),
        ],
        boundary_summary="Top 4 → UCL · 5-6 → Europa · bottom 3 → relegation",
    ),
    "PD": LeagueContext(
        code="PD", matchdays_total=38,
        thresholds=[
            (1,  "title",             5.0),
            (4,  "UCL",               4.0),
            (7,  "Europa/Conference", 2.0),
            (17, "relegation",        5.0),
        ],
        boundary_summary="Top 4 → UCL · 5-7 → Europa · bottom 3 → relegation",
    ),
    "SA": LeagueContext(
        code="SA", matchdays_total=38,
        thresholds=[
            (1,  "title",             5.0),
            (4,  "UCL",               4.0),
            (7,  "Europa/Conference", 2.0),
            (17, "relegation",        5.0),
        ],
        boundary_summary="Top 4 → UCL · 5-7 → Europa · bottom 3 → relegation",
    ),
    "FL1": LeagueContext(
        code="FL1", matchdays_total=34,
        thresholds=[
            (1,  "title",             5.0),
            (3,  "UCL",               4.0),
            (5,  "Europa/Conference", 2.0),
            (15, "relegation",        5.0),
        ],
        boundary_summary="Top 3 → UCL · 4-5 → Europa · bottom 3 → relegation",
    ),
    # Eredivisie (Netherlands). 18 teams, 34 matchdays. Top 1
    # direct UCL group stage; 2-3 UCL qualifying; 4-5 Europa/Conference
    # qualifying; bottom 1 direct relegation, 16-17 relegation playoff
    # (we use cutoff=15 to fire the relegation band for 16/17/18 like
    # Bundesliga).
    "DED": LeagueContext(
        code="DED", matchdays_total=34,
        thresholds=[
            (1,  "title",             5.0),
            (3,  "UCL",               4.0),
            (5,  "Europa/Conference", 2.0),
            (15, "relegation",        5.0),
        ],
        boundary_summary="Top 3 → UCL · 4-5 → Europa · bottom 3 → relegation",
    ),
    # Primeira Liga (Portugal). 18 teams, 34 matchdays. Same
    # slot semantics as Eredivisie: 2 direct UCL spots, 3rd UCL
    # qualifying, 4-5 Europa, bottom 3 relegation.
    "PPL": LeagueContext(
        code="PPL", matchdays_total=34,
        thresholds=[
            (1,  "title",             5.0),
            (3,  "UCL",               4.0),
            (5,  "Europa/Conference", 2.0),
            (15, "relegation",        5.0),
        ],
        boundary_summary="Top 3 → UCL · 4-5 → Europa · bottom 3 → relegation",
    ),
    # Brazilian Série A. 20 teams, 38 matchdays. Different
    # slot semantics from Euro leagues: continental qualifications
    # are for Copa Libertadores (top 6 in modern era) and Copa
    # Sudamericana (7-12). No UCL line. Bottom 4 relegated to Série B.
    "BSA": LeagueContext(
        code="BSA", matchdays_total=38,
        thresholds=[
            (1,  "title",             5.0),
            (6,  "libertadores",      4.0),
            (12, "sudamericana",      2.0),
            (16, "relegation",        5.0),
        ],
        boundary_summary="Top 6 → Libertadores · 7-12 → Sudamericana · bottom 4 → relegation",
    ),
    # International tournaments.
    #
    # World Cup 2026 onward uses the 48-team format: 12 groups of 4, top
    # 2 + best 8 third-place advance to a LAST_32 round. Pre-2026 World
    # Cups used 32 teams entering at LAST_16. The LEAGUE_CONTEXTS entry
    # below describes the post-2026 bracket; if you point this at an
    # older WC season FD.org will publish no LAST_32 matches and the
    # bracket source will treat LAST_16 as the entry round automatically.
    #
    # Weights ramp aggressively for international finals because they're
    # the highest-viewership soccer matches by an order of magnitude.
    # WC Final / Winner outweigh UCL equivalents (5.0 / 10.0) because
    # the WC happens once every 4 years vs UCL every year, concentrating
    # consequence.
    "WC": LeagueContext(
        code="WC", matchdays_total=0, format="knockout",
        thresholds=list(_WC_KNOCKOUT_THRESHOLDS),
        boundary_summary="R32 → R16 → QF → SF → Final → Champion (FIFA World Cup)",
    ),
    "EC": LeagueContext(
        code="EC", matchdays_total=0, format="knockout",
        thresholds=list(_EC_KNOCKOUT_THRESHOLDS),
        boundary_summary="R16 → QF → SF → Final → Champion (UEFA EURO)",
    ),
    # Group-stage advancement contexts for the two international
    # tournaments above. GroupStageSoccerSource consumes these; the
    # cutoff field is unused (advancement is decided by top-N-per-group
    # sort in terminal_outcomes, not by a flat threshold). Each tuple's
    # label + consequence_weight are what compute_match_importance reads.
    # The `format="group_advance"` tag isn't pattern-matched anywhere
    # yet: it's documentation that distinguishes this from "league" /
    # "knockout" / "win_count" / "points_count" formats so a future
    # refactor doesn't accidentally route a group-stage context into
    # one of the threshold-cascade code paths.
    #
    # WC 2026 weights run higher than EURO because the WC carries more
    # global stake; the +1 weight differential mirrors the knockout-bands
    # gap above.
    "WC_GS": LeagueContext(
        code="WC_GS", matchdays_total=3, format="group_advance",
        # `advance` is the group-stage's own signal; the WC knockout
        # cascade is inherited from `_WC_KNOCKOUT_THRESHOLDS` so the
        # #53 cross-source chain can attribute downstream-cascade
        # leverage to group games. When the chain is inactive
        # (single-source path), GroupStageSoccerSource.terminal_outcomes
        # doesn't emit the cascade labels; the leverage on them
        # degenerates to 0 and the contribution sums to 0. The
        # addition is safe in both states.
        thresholds=(
            [(_GROUP_ADVANCE_SENTINEL, "advance", 4.0)]
            + list(_WC_KNOCKOUT_THRESHOLDS)
        ),
        # WC 2026 format: 12 groups × 4 teams, top 2 + 8 best 3rd-place
        # = 32 advancing teams → LAST_32. Best-3rd advancement is ~25%
        # of advancing teams and was the #52 follow-up to #20.
        boundary_summary="Top 2 per group + 8 best 3rd-place → LAST_32 (FIFA World Cup group stage)",
        best_third_place_count=8,
    ),
    "EC_GS": LeagueContext(
        code="EC_GS", matchdays_total=3, format="group_advance",
        # `advance` plus the EURO knockout cascade, mirroring WC_GS: the
        # #78 cross-source chain attributes R16+ leverage to group games
        # through these labels. DO NOT drop the cascade: importance sums
        # only over this list, so a working chain with `advance` alone
        # would change nothing user-visible.
        thresholds=(
            [(_GROUP_ADVANCE_SENTINEL, "advance", 3.0)]
            + list(_EC_KNOCKOUT_THRESHOLDS)
        ),
        # EURO 2016/2020/2024 format: 6 groups × 4 teams, top 2 + 4 best
        # 3rd-place = 16 advancing → LAST_16. EURO has used this format
        # since 2016; the older 16-team / 8-team formats had no 3rd-place
        # advancement (covered by best_third_place_count=0 default).
        boundary_summary="Top 2 per group + 4 best 3rd-place → LAST_16 (UEFA EURO group stage)",
        best_third_place_count=4,
    ),
    # NCAA Division I baseball regular season. Win-count
    # thresholds tuned against historical NCAA Tournament selection
    # criteria: ~35 wins is the rough at-large cutoff, 45+ wins puts
    # a team in national-seed (top 16) contention. Seasons run Feb-June
    # with ~55 regular-season games + conference tournament; matchdays_total
    # is approximate because non-conference scheduling varies by team.
    # CWS postseason bracket is not modeled in V1 (filed as follow-up).
    "BSB": LeagueContext(
        code="BSB", matchdays_total=55, format="win_count",
        thresholds=[
            (30, "tournament_bubble", 1.0),  # bid uncertainty
            (35, "at_large_lock",     2.0),  # likely tournament bid
            (40, "regional_top_seed", 3.0),  # top regional seed contender
            (45, "national_seed",     4.0),  # top-16 / national seed
            (50, "overall_one_seed",  5.0),  # #1 overall seed conversation
        ],
        boundary_summary="30+ wins → tournament bubble · 35+ → at-large lock · 45+ → national seed",
    ),
    # NCAA Baseball postseason. The cleanly-labeled best-of-3 stages
    # (Super Regional, MCWS Finals) are modeled. Regional double-elim
    # and the 8-team MCWS bracket lack game-level ESPN metadata and
    # require chronological inference: tracked in #43. Threshold
    # weights match the MLB_PO scale: each round-deeper reach roughly
    # doubles consequence. The "omaha_bound" band fires for Super
    # Regional winners (depth 2 reached via the _winner_advance_label
    # hop on BSB_SR → MCWS), capturing the structural reality that a
    # Super Regional winner IS Omaha-bound.
    "MCWS_PO": LeagueContext(
        code="MCWS_PO", matchdays_total=0, format="knockout",
        thresholds=[
            ("BSB_SR",  "super_regional",  1.5),
            ("MCWS",    "omaha_bound",     3.0),
            ("MCWS_F",  "cws_final",       5.0),
            ("MCWS_W",  "cws_champion",   10.0),
        ],
        boundary_summary="Super Regional → Omaha → CWS Final → Champion",
    ),
    # NCAA Division I soccer (Men's and Women's). Standings-points
    # format (3 W / 1 D / 0 L) because draws are common in college soccer
    # and a draw-heavy team's WIN count understates their tournament
    # position. A team going 13-3-8 has 13 wins but 47 standings points
    # and is well above the tournament bubble. Bands tuned against the
    # United Soccer Coaches Top 25 historical NCAA Tournament cutoffs:
    # ~25 points is the bubble; 45+ puts a team in top-regional / seed
    # contention. Postseason College Cup bracket lives at
    # `NCAA_MSOC_CUP` / `NCAA_WSOC_CUP` further down (issue #24).
    "NCAA_MSOC": LeagueContext(
        code="NCAA_MSOC", matchdays_total=20, format="points_count",
        thresholds=[
            (25, "tournament_bubble", 1.0),
            (35, "at_large_lock",     2.0),
            (45, "top_regional",      3.0),
            (50, "national_seed",     4.0),
        ],
        boundary_summary="25+ pts → bubble · 35+ → at-large lock · 45+ → top regional · 50+ → national seed (Men's)",
    ),
    "NCAA_WSOC": LeagueContext(
        code="NCAA_WSOC", matchdays_total=20, format="points_count",
        thresholds=[
            (25, "tournament_bubble", 1.0),
            (35, "at_large_lock",     2.0),
            (45, "top_regional",      3.0),
            (50, "national_seed",     4.0),
        ],
        boundary_summary="25+ pts → bubble · 35+ → at-large lock · 45+ → top regional · 50+ → national seed (Women's)",
    ),
    # Issue #24: NCAA Men's + Women's College Cup brackets. Six rounds
    # of single-game elimination (R64 → R32 → S16 → E8 → F4 → NCG)
    # reusing the same stage labels as NCAA Women's March Madness:
    # the depth ordering in KNOCKOUT_ROUND_DEPTH already supports them
    # and the bracket-cascade behaves identically for any single-game
    # elim shape. Field-size asymmetry handled at the source level
    # (M's 48-team with 16 byes, W's full 64-team).
    #
    # Weights ramp aggressively toward the National Championship Game
    # because postseason is when these channels get real broadcast
    # pickup. The NCG is the single highest-viewership D1 soccer game
    # by an order of magnitude; the cup_winner band concentrates that
    # consequence. Entry round (R64) is NOT in the threshold list:
    # making the tournament is the bar, advancing past R64 is what
    # counts. Same pattern as NCAA Women's Basketball March Madness
    # context which also omits R64 from its thresholds.
    "NCAA_MSOC_CUP": LeagueContext(
        code="NCAA_MSOC_CUP", matchdays_total=0, format="knockout",
        thresholds=[
            ("R32",        "round_of_32",          1.0),
            ("S16",        "sweet_16",             2.0),
            ("E8",         "elite_8",              3.5),
            ("F4",         "college_cup_semis",    5.0),
            ("NCG",        "college_cup_final",    7.0),
            ("NCG_WINNER", "cup_winner",          10.0),
        ],
        boundary_summary="R1 → R2 → Sweet 16 → Elite 8 → College Cup Semis → Final → Champion (Men's)",
    ),
    "NCAA_WSOC_CUP": LeagueContext(
        code="NCAA_WSOC_CUP", matchdays_total=0, format="knockout",
        thresholds=[
            ("R32",        "round_of_32",          1.0),
            ("S16",        "sweet_16",             2.0),
            ("E8",         "elite_8",              3.5),
            ("F4",         "college_cup_semis",    5.0),
            ("NCG",        "college_cup_final",    7.0),
            ("NCG_WINNER", "cup_winner",          10.0),
        ],
        boundary_summary="R1 → R2 → Sweet 16 → Elite 8 → College Cup Semis → Final → Champion (Women's)",
    ),
    # NCAA football and men's basketball. Format is
    # "win_count": threshold cutoffs are MINIMUM win counts rather than
    # position cutoffs (the SoccerSource interpretation). The points-
    # based source's `terminal_outcomes` assigns a label when a team's
    # win total >= cutoff. Bands chosen to differentiate marquee from
    # middling seasons.
    "CFB": LeagueContext(
        code="CFB", matchdays_total=12, format="win_count",
        thresholds=[
            (6,  "bowl_eligible", 2.0),  # 6 wins = bowl game lock
            (8,  "8_wins",        3.0),  # strong season, NY6 talk
            (10, "10_wins",       4.0),  # top-25 / CFP edge
            (11, "11_wins",       5.0),  # near-certain CFP, elite season
        ],
        boundary_summary="6+ wins → bowl eligible · 8+ → strong · 10+ → CFP contender",
    ),
    "CBB": LeagueContext(
        code="CBB", matchdays_total=30, format="win_count",
        thresholds=[
            (15, "15_wins", 1.5),  # bubble / NIT consideration
            (20, "20_wins", 3.0),  # near-lock NCAA tournament bid
            (25, "25_wins", 5.0),  # elite season, top seed candidate
        ],
        boundary_summary="15+ wins → NIT bubble · 20+ → NCAA bid · 25+ → elite",
    ),
    # NHL regular season uses STANDINGS POINTS (regulation win = 2,
    # OT/SO loss = 1, regulation loss = 0) rather than raw wins because the
    # OT-loss bonus point makes a team with many OTLs look bubble-bound by
    # win count when they are actually playoff-locked. Bands chosen against
    # the 82-game season's historical playoff cutoffs (~95 pts has been the
    # average Eastern Conference wild-card line over the salary-cap era).
    "NHL": LeagueContext(
        code="NHL", matchdays_total=82, format="points_count",
        thresholds=[
            (95,  "playoff_bubble",     1.5),  # roughly the wild-card line
            (100, "playoff_secured",    2.5),  # comfortable in
            (110, "division_pace",      4.0),  # division-winner pace
            (125, "presidents_trophy",  5.0),  # Presidents' Trophy contender
        ],
        boundary_summary="95+ pts → playoff bubble · 100+ → comfortable · 110+ → div lead · 125+ → Presidents'",
    ),
    # NHL Stanley Cup Playoffs (4 rounds, best-of-7 each).
    # Round structure is identical across both conferences: 16 teams in,
    # 1 champion out. Weights ramp aggressively into the Cup Final because
    # a Game 6 / Game 7 SCF is the single highest-leverage game any NHL
    # season produces.
    "NHL_PO": LeagueContext(
        code="NHL_PO", matchdays_total=0, format="knockout",
        thresholds=[
            ("R2",         "round_2",       1.0),
            ("CONF_FINAL", "conf_final",    2.5),
            ("CUP_FINAL",  "cup_final",     5.0),
            ("CUP_WINNER", "cup_winner",   10.0),
        ],
        boundary_summary="R1 → R2 → Conf Final → Cup Final → Champion",
    ),
    # MLB regular season. 162-game season; the playoff bubble has
    # historically settled around 85-86 wins (3rd Wild Card cutoff post-
    # 2022 expansion), with division winners typically in the 90-100 win
    # range. 105+ has been a "best record in baseball" outlier most years.
    # Threshold field is `wins` (LEAGUE_CONTEXTS["MLB"].format="win_count").
    "MLB": LeagueContext(
        code="MLB", matchdays_total=162, format="win_count",
        thresholds=[
            (85,  "playoff_bubble",   1.5),  # 3rd wild card cutoff
            (90,  "playoff_secured",  2.5),  # comfortable in
            (95,  "division_pace",    4.0),  # division-winner pace
            (105, "elite",            5.0),  # best-record-in-baseball pace
        ],
        boundary_summary="85+ wins → bubble · 90+ → comfortable · 95+ → div lead · 105+ → elite",
    ),
    # MLB postseason. Series lengths vary (WC=3, LDS=5, LCS=7,
    # WS=7), so the leverage ramp into the World Series is sharper than
    # NHL's Stanley Cup ramp: fewer total games means each single game
    # carries more series-decision weight. Weights tuned to put a Game 7
    # World Series at the top of the season's importance distribution
    # while keeping Wild Card games meaningful (otherwise a single-elim
    # WC game would read as low-stakes despite being a season-on-the-
    # line moment).
    "MLB_PO": LeagueContext(
        code="MLB_PO", matchdays_total=0, format="knockout",
        thresholds=[
            ("LDS",       "division_series",  1.0),
            ("LCS",       "championship",     2.5),
            ("WS",        "world_series",     5.0),
            ("WS_WINNER", "ws_winner",       10.0),
        ],
        boundary_summary="WC → LDS → LCS → WS → Champion",
    ),
    # NBA regular season. 82-game season; play-in tournament
    # (since 2020) opens 9th and 10th seeds onto the bracket via a
    # mini-playoff, but the play-in is structurally between the
    # regular season and the bracket: we treat it as separate from
    # the 16-team bracket the playoff source models. Threshold field
    # is `wins` (LEAGUE_CONTEXTS["NBA"].format="win_count").
    # Modern NBA (post-2010): the play-in cutoff has hovered around
    # 38-42 wins; 50 has been a comfortable playoff floor; 55+ tends
    # to clinch a top-3 seed; 65+ is historically great (Warriors
    # 73-9 era / OKC Thunder 68-14 in 2024-25).
    "NBA": LeagueContext(
        code="NBA", matchdays_total=82, format="win_count",
        thresholds=[
            (40, "play_in_bubble",   1.5),  # play-in tournament line
            (50, "playoff_secured",  2.5),  # comfortable in
            (55, "top_seed_pace",    4.0),  # top-3 seed pace
            (65, "elite",            5.0),  # historic-team pace
        ],
        boundary_summary="40+ wins → play-in · 50+ → comfortable · 55+ → top seed · 65+ → elite",
    ),
    # NBA playoffs. 4 rounds (R1 / CSF / CF / FINALS),
    # best-of-7 each. Same structural shape as NHL Stanley Cup
    # Playoffs: weights mirror NHL's ramp because the
    # consequence-weight calibration is consistent across pro
    # sports' bracket leverage.
    "NBA_PO": LeagueContext(
        code="NBA_PO", matchdays_total=0, format="knockout",
        thresholds=[
            ("CSF",            "conf_semis",        1.0),
            ("CF",             "conf_finals",       2.5),
            ("FINALS",         "nba_finals",        5.0),
            ("FINALS_WINNER",  "finals_winner",    10.0),
        ],
        boundary_summary="R1 → Conf Semis → Conf Finals → NBA Finals → Champion",
    ),
    # WNBA regular season. 40-game season; 8 of 12-13 teams
    # make playoffs (since 2022's expansion). The playoff bubble has
    # historically settled around 19-21 wins; top seed pace is ~28-32
    # in the current era. Thresholds are tighter than NBA's because
    # the season is shorter: equal "strength" of a 25-win WNBA team
    # ≈ 50-win NBA team relative to the league.
    "WNBA": LeagueContext(
        code="WNBA", matchdays_total=40, format="win_count",
        thresholds=[
            (20, "playoff_bubble",   1.5),  # 8th seed line
            (25, "playoff_secured",  2.5),  # comfortable in
            (30, "top_seed_pace",    4.0),  # top-2 seed pace
            (35, "elite",            5.0),  # historic
        ],
        boundary_summary="20+ wins → bubble · 25+ → comfortable · 30+ → top seed · 35+ → elite",
    ),
    # WNBA playoffs. Three rounds with variable series
    # lengths (R1=3, SF=5, FINALS=5 in 2024 or 7 in 2025+). Weights
    # mirror NBA's playoff ramp; bracket structure differs (no
    # conference reseeding, fewer total games).
    "WNBA_PO": LeagueContext(
        code="WNBA_PO", matchdays_total=0, format="knockout",
        thresholds=[
            ("SF",           "wnba_semis",     1.0),
            ("FINALS",       "wnba_finals",    5.0),
            ("WNBA_WINNER",  "wnba_winner",   10.0),
        ],
        boundary_summary="R1 → Semis → WNBA Finals → Champion",
    ),
    # NCAA Women's Basketball regular season. ~32-game D1 season;
    # 64 teams make the NCAA Tournament. Threshold bands cover the
    # selection / seeding lines: 20 wins is the rough at-large bubble
    # for power-conf teams, 25+ is a comfortable at-large lock, 28+
    # tends to anchor a top-4 seed line, 32+ contends for #1 overall.
    "NCAAW_BBALL": LeagueContext(
        code="NCAAW_BBALL", matchdays_total=32, format="win_count",
        thresholds=[
            (20, "tournament_bubble",   1.5),
            (25, "at_large_lock",       2.5),
            (28, "top_4_seed",          4.0),
            (32, "no_1_seed",           5.0),
        ],
        boundary_summary="20+ wins → bubble · 25+ → at-large lock · 28+ → top-4 seed · 32+ → #1 seed",
    ),
    # NCAA Women's March Madness. 6 rounds, single-game
    # elimination at each step. Weights ramp steeper than the pro
    # bracket leagues because single-game elim concentrates leverage
    #: every game IS the series for the round.
    "NCAAW_BBALL_PO": LeagueContext(
        code="NCAAW_BBALL_PO", matchdays_total=0, format="knockout",
        thresholds=[
            ("R32",        "round_of_32",    1.0),
            ("S16",        "sweet_16",       2.0),
            ("E8",         "elite_8",        3.5),
            ("F4",         "final_four",     5.0),
            ("NCG",        "national_final", 7.0),
            ("NCG_WINNER", "national_champ", 10.0),
        ],
        boundary_summary="R64 → R32 → Sweet 16 → Elite 8 → Final Four → NCG → Champion",
    ),
    # NCAA Division I Softball regular season. ~55-game season,
    # 64-team NCAA Tournament. Selection bands mirror BSB but tuned
    # slightly tighter: softball's RPI bar tends to clear at lower
    # win totals because the field is smaller / more concentrated.
    # WCWS bracket is double-elimination and not modeled in V1
    # (follow-up).
    "SBL": LeagueContext(
        code="SBL", matchdays_total=55, format="win_count",
        thresholds=[
            (30, "tournament_bubble",    1.5),
            (35, "at_large_lock",        2.5),
            (40, "top_regional_seed",    3.5),
            (45, "national_seed",        4.5),
            (50, "no_1_overall",         5.0),
        ],
        boundary_summary="30+ wins → bubble · 35+ → at-large lock · 40+ → top regional · 45+ → national seed · 50+ → #1 overall",
    ),
    # NCAA Softball WCWS. Parallel to MCWS_PO above. The cleanly-
    # labeled best-of-3 stages (Super Regional + WCWS Finals) are
    # modeled; Regional double-elim and 8-team WCWS bracket are
    # tracked in #43.
    "WCWS_PO": LeagueContext(
        code="WCWS_PO", matchdays_total=0, format="knockout",
        thresholds=[
            ("SB_SR",  "super_regional",  1.5),
            ("WCWS",   "okc_bound",       3.0),
            ("WCWS_F", "wcws_final",      5.0),
            ("WCWS_W", "wcws_champion",  10.0),
        ],
        boundary_summary="Super Regional → OKC → WCWS Final → Champion",
    ),
    # NFL regular season. 17-game season since 2021;
    # 14 teams make playoffs (7 per conference, including a 7th seed
    # added in 2020). 9 wins has been the modern playoff bubble line;
    # 11 wins typically locks a division; 13+ is #1-seed pace.
    "NFL": LeagueContext(
        code="NFL", matchdays_total=17, format="win_count",
        thresholds=[
            (7,  "playoff_bubble",  1.5),  # 7-seed line late season
            (9,  "playoff_secured", 2.5),  # comfortable in
            (11, "division_winner", 4.0),  # division-clinching pace
            (13, "no_1_seed",       5.0),  # #1 seed contention
        ],
        boundary_summary="7+ wins → bubble · 9+ → comfortable · 11+ → division · 13+ → #1 seed",
    ),
    # NFL playoffs. 4 rounds, single-game elimination.
    # Weights ramp aggressively because single-elim concentrates
    # leverage: a Wild Card upset eliminates a 12-win team in one
    # game. Same shape as March Madness above but 4 rounds
    # instead of 6 because the field is 14 teams (7 per conference)
    # not 64.
    "NFL_PO": LeagueContext(
        code="NFL_PO", matchdays_total=0, format="knockout",
        thresholds=[
            ("DIV",       "divisional",   1.5),
            ("CONF",      "conf_champ",   3.5),
            ("SB",        "super_bowl",   6.0),
            ("SB_WINNER", "sb_winner",   10.0),
        ],
        boundary_summary="WC → Divisional → Conf Championship → Super Bowl → Champion",
    ),
    # Issue #30 part A: MLS conference standings importance. Playoff
    # seeding is per-conference (top 9 from Eastern, top 9 from Western
    # in the 14-9 modern format), not aggregate league points: so the
    # threshold bands MUST be per-conference. Two separate sources
    # (MlsEastSource / MlsWestSource) route to MLS_EAST / MLS_WEST
    # respectively; cutoffs are the same on both because the historical
    # playoff lines have stayed within a couple of points of each other
    # across conferences in the 34-game era.
    #
    # MLS uses 3 W / 1 D / 0 L standings points, so format="points_count"
    # with the threshold field = standings_points. Bands keyed against
    # the modern 34-game regular season:
    #   - ~30 pts: playoff bubble (~9th seed line)
    #   - ~45 pts: playoff secured (top-7 lock, no Wild Card stress)
    #   - ~55 pts: top-4 home-field advantage for R1 best-of-3
    #   - ~70 pts: Supporters' Shield pace (best record in MLS)
    "MLS_EAST": LeagueContext(
        code="MLS_EAST", matchdays_total=34, format="points_count",
        thresholds=[
            (30, "playoff_bubble",       1.5),
            (45, "playoff_secured",      2.5),
            (55, "top_4_home_field",     4.0),
            (70, "shield_contender",     5.0),
        ],
        boundary_summary="30+ pts → bubble · 45+ → secured · 55+ → top-4 home field · 70+ → Shield contender (East)",
    ),
    "MLS_WEST": LeagueContext(
        code="MLS_WEST", matchdays_total=34, format="points_count",
        thresholds=[
            (30, "playoff_bubble",       1.5),
            (45, "playoff_secured",      2.5),
            (55, "top_4_home_field",     4.0),
            (70, "shield_contender",     5.0),
        ],
        boundary_summary="30+ pts → bubble · 45+ → secured · 55+ → top-4 home field · 70+ → Shield contender (West)",
    ),
    # Issue #30 part B: MLS Cup playoff bracket. Mixed format: Wild
    # Card single-leg entry, R1 best-of-3, then single-leg CSF / CF /
    # MLS Cup Final. Weights ramp aggressively into the MLS Cup Final
    # because postseason concentrates broadcast leverage; the Cup
    # Final is the single highest-viewership domestic-soccer game in
    # the US calendar. The Supporters' Shield band (regular-season
    # league-best record) is handled on the East/West regular-season
    # sources from issue #30 part A. MLS_WC is omitted from
    # thresholds here: "made the tournament" is the bar, advancing
    # past WC is what counts, mirroring the NCAAW Basketball March
    # Madness and NCAA College Cup pattern of omitting entry rounds.
    "MLS_PO": LeagueContext(
        code="MLS_PO", matchdays_total=0, format="knockout",
        thresholds=[
            ("MLS_R1",         "round_one",       1.0),
            ("MLS_CSF",        "conf_semis",      2.5),
            ("MLS_CF",         "conf_final",      4.5),
            ("MLS_CUP",        "mls_cup_final",   7.0),
            ("MLS_CUP_WINNER", "mls_cup_winner", 10.0),
        ],
        boundary_summary="WC → R1 → Conf Semis → Conf Final → MLS Cup → Champion",
    ),
}


@dataclass
class GameScore:
    """Score with both raw signal sum and a 0-10 normalized version.

    `raw` is the unbounded sum of all signal contributions; useful for sorting
    when ties matter. `final` is the smooth-compressed 0-10 score we display
    everywhere user-facing. `breakdown` shows the per-signal raw contributions
    so the user can see WHY a game scored what it did.
    """
    raw: float                        # unbounded sum
    final: float                      # 0-10 (smooth compression of raw)
    breakdown: Dict[str, float]
    notes: List[str]


# Compression knee. Lower N = scores saturate faster; higher N = more
# headroom. Set to 16.0 because sim runs across EPL+ELC 2025-26 showed
# 70% of games ending up at score >= 9.5 with knee=8.0: the 0-10 scale
# became indistinguishable noise above 9. With knee=16.0, a typical good
# game (raw=20-30) lands at 7.7-8.6 and the differentiation comes back.
# See TUNING_REPORT.md finding #1 (score saturation) in
# /coding/dispatcharr_ranked_matchups_sim/ for the full distribution.
_FINAL_KNEE = 16.0


def _compress_to_10(raw: float) -> float:
    """Smooth 0-10 normalization. Preserves ordering, asymptotes at 10.

    Anchor values (knee = 16.0):
      raw=2  → 1.24
      raw=4  → 2.45
      raw=8  → 4.62
      raw=16 → 7.62
      raw=24 → 9.05
      raw=32 → 9.64
      raw=48 → 9.96
    """
    if raw <= 0:
        return 0.0
    return 10.0 * math.tanh(raw / _FINAL_KNEE)


# Minimum batch size for adaptive normalization to engage. With fewer
# samples than this the in-batch median is too noisy to scale against:
# fall through to absolute compression in that case.
_ADAPTIVE_MIN_SAMPLES = 5

# Target: median raw in the batch maps to ~5 stars. tanh(1/1.6) ≈ 0.55,
# so 10 × tanh(median / (scale × 1.6)) where scale = median / 5 yields:
#   tanh(5/1.6) ≈ 0.998 × 10 = 9.98: too steep, the median outlier saturates.
# Instead use scale = median itself and target factor 1.6 to land median at:
#   10 × tanh(median / median / 1.6) = 10 × tanh(0.625) ≈ 10 × 0.555 = 5.55.
# Below the median compresses to under 5; well above saturates near 10.
_ADAPTIVE_TARGET_FACTOR = 1.6


def adaptive_compress(raw_scores: List[float]) -> List[float]:
    """Season-relative normalization (see #7).

    Each raw score gets compressed to 0-10 using a scale derived from the
    batch's median raw score. Effect: top games in any given refresh feel
    like top games regardless of where in the season they fall: early-
    season low-stakes weeks no longer compress to all-low; late-season
    saturation no longer flattens every game to ★10.

    Falls back to absolute compression when the batch has fewer than
    _ADAPTIVE_MIN_SAMPLES games (median is too noisy on small batches).

    Median scale anchors at minimum 1.0 so a uniformly-low batch doesn't
    collapse to all 10s via division-by-near-zero.
    """
    if len(raw_scores) < _ADAPTIVE_MIN_SAMPLES:
        return [_compress_to_10(r) for r in raw_scores]
    sorted_raws = sorted(raw_scores)
    n = len(sorted_raws)
    # Median that handles even-length batches without statistics import.
    median_raw = (
        sorted_raws[n // 2]
        if n % 2
        else (sorted_raws[n // 2 - 1] + sorted_raws[n // 2]) / 2.0
    )
    scale = max(float(median_raw), 1.0)
    out: List[float] = []
    for r in raw_scores:
        if r <= 0:
            out.append(0.0)
        else:
            out.append(10.0 * math.tanh(r / (scale * _ADAPTIVE_TARGET_FACTOR)))
    return out


# Spread (point-spread sports) fallback: scale where 0 = full
# closeness, _SPREAD_BLOWOUT = zero closeness. Anchored to 14 because
# the pre-B.3 formula maxed at spread=14 too: keeps NCAAF / NCAAM
# magnitudes continuous through the B.3 weight bump.
_SPREAD_BLOWOUT = 14.0


def _effective_closeness(closeness: Optional[float], spread: Optional[float]) -> Optional[float]:
    """Unify the two close-game signals into a single [0, 1] coinflip-ness
    measure that score_game multiplies by weights.spread.

    Precedence: closeness (probability-based, B.3 soccer path) wins
    when populated. Spread (point-based, NCAAF / NCAAM path) is the
    fallback for sources that haven't migrated to moneylines. Returns
    None when neither is available: score_game then skips the signal.
    """
    if closeness is not None:
        if closeness < 0:
            return 0.0
        if closeness > 1:
            return 1.0
        return closeness
    if spread is not None and spread >= 0:
        return max(0.0, (_SPREAD_BLOWOUT - spread) / _SPREAD_BLOWOUT)
    return None


# Trailing tokens that mean "same team" (typically the team-type / club suffix).
# When these follow a favorite name, we allow the match. Superset of the
# matcher's GENERIC_TEAM_SECOND_WORDS: adds the dotted club-tag variants and
# a few extras that show up in compound club names ("Brighton & Hove Albion").
TEAM_QUALIFIER_TOKENS = {
    *TEAM_SUFFIX_TOKENS, "f.c.", "a.f.c.",
    *GENERIC_TEAM_SECOND_WORDS,
    "hove", "end", "north", "olympic", "olympique",
    "&", "stadium",
}


def match_favorites(home: str, away: str, favorites: List[str]) -> List[str]:
    """Match a list of favorite-team names against home/away with word-boundary
    rules that avoid false positives.

    Rules:
      - Favorite must appear at word boundary (no letter on either side).
      - If a capitalized word follows the favorite, only allow the match when
        that word is in TEAM_QUALIFIER_TOKENS (e.g., "Hull" + "City" → match
        "Hull City"). Otherwise reject (e.g., "UNC Pembroke", "North Carolina A&T").
    """
    if not favorites:
        return []
    text = f"{home} | {away}"
    matched: List[str] = []
    for fav in favorites:
        pat = re.compile(r"(?<![A-Za-z])" + re.escape(fav) + r"(?![A-Za-z])", re.IGNORECASE)
        for m in pat.finditer(text):
            tail = text[m.end():m.end() + 32]
            tail_match = re.match(r"\s+([A-Z][A-Za-z&\.\-]+)", tail)
            if tail_match:
                trailing_token = tail_match.group(1).lower().rstrip(".")
                if trailing_token not in TEAM_QUALIFIER_TOKENS:
                    continue
            matched.append(fav)
            break
    return matched


def _rank_strength(
    rank: Optional[int], pool: int, exhaustive: bool,
    field: Optional[int] = None,
) -> float:
    """Team quality in [0, 1]: its percentile within the field it is ranked in.

    A rank only means something relative to how many teams it was drawn
    from. Before #194 the scorer read a poll rank and a league-table
    position as the same quantity, which they are not:

      * a LEAGUE table ranks every club, so every fixture had two ranks and
        took the both-ranked branch;
      * a POLL ranks the top 25 of a much larger field, so 111 of 136 FBS
        teams are unranked and nearly every game took the one-ranked branch,
        which was capped at 4.17 against the pair branch's 10.0.

    The measured consequence (2026-08-29): any league fixture whose ranks
    summed to 30 or less outscored `#1 vs unranked` on this signal. Ranks
    summing to 30 is a 14th-vs-16th place game.

    THREE CASES, and the distinction between them is load-bearing:

      * EXHAUSTIVE pool (a league table ranks every club): the pool IS the
        field. Last place really is the worst team and bottoms out at 0.0:
            (pool - rank) / (pool - 1)
      * SELECTIVE pool with a declared FIELD (#198: the AP football poll's
        25 drawn from 138 FBS programmes): the rank is a position in the
        field, so #25 is about the 82nd percentile, not the bottom:
            (field - rank) / (field - 1)
      * SELECTIVE pool with NO declared field (a poll whose source has not
        said how many teams it ranks among): the published pool stands in
        for the field, and its last entry stays strictly above unranked:
            (pool + 1 - rank) / pool

    Before #198 every poll took the third case, so AP #25 read as 0.04 when
    it is really a top-18% FBS team, and "#12 vs #6" of 215 NCAA men's
    soccer programmes scored 6.80, the same as 4th vs 10th of a 20-club
    league table (6.84).

    UNRANKED STAYS 0.0, DELIBERATELY. DO NOT "FIX" IT TO THE MIDPOINT OF THE
    UNRANKED TAIL WITHOUT FIRST GIVING THE UNRANKED SPORTS A RANK. The
    tail's expected position is mid-field (an unranked FBS team is on
    average about 82nd of 138, strength ~0.41), and #198 floated that as
    the honest default. Measured on the live slate of 2026-10-11 (the #198
    PR): it hands every one of the 195 unranked-vs-unranked college games
    4.1-4.4 raw points that no NFL, NHL, NBA or MLB game can earn, because
    those sources carry no ranks at all. That put Jacksonville State v FIU
    (no ranked team) above Cagliari v Juventus, and moved NCAA men's soccer
    from 6 to 11 of the 25 slots on a slate without college football. 0.0
    means "no evidence of quality", which is what a team in an unranked
    sport also gets, so the signal stays comparable across sports.

    A field no larger than the pool carries no extra information and falls
    back to the third case rather than inventing one.
    """
    if rank is None:
        return 0.0
    pool, exhaustive, field = _rank_scale(pool, exhaustive, field)
    rank = _scored_rank(rank, pool, field)
    if exhaustive:
        # first -> 1.0, last -> 0.0
        return (pool - rank) / (pool - 1)
    if field is not None:
        # first -> 1.0, last of the poll -> (field - pool) / (field - 1)
        return (field - rank) / (field - 1)
    # first -> 1.0, last -> 1/pool (still ahead of unranked)
    return (pool + 1 - rank) / pool


def _rank_scale(
    pool: Optional[int], exhaustive: bool, field: Optional[int],
) -> Tuple[int, bool, Optional[int]]:
    """The (pool, exhaustive, field) a rank is actually scored against.

    ONE place, because the score and the note that explains it must describe
    the same scale: an earlier cut normalized inside the scorer only, so a
    1-deep pool scored as a 25-deep poll while its note still said "1-deep".
    """
    if not pool or pool <= 1:
        # A one-team (or empty, or undeclared) pool carries no ordering
        # information, so the percentile is undefined rather than 0 or 1.
        # Fall back to the poll depth instead of dividing by zero.
        # A table that claimed to be exhaustive keeps refusing a field:
        # dropping to the poll formula must not also start reading one.
        if exhaustive:
            field = None
        pool = RANK_POOL_DEFAULT
        exhaustive = False
    if exhaustive or field is None or field <= pool:
        # A league table IS its field; a field no bigger than the poll adds
        # nothing. Either way the published pool is the scale.
        field = None
    return pool, exhaustive, field


def _scored_rank(rank: int, pool: int, field: Optional[int]) -> int:
    """The rank clamped into the scale it is scored on.

    Clamped defensively: a source emitting a rank outside its own scale is a
    bug, but it must not produce a negative or >1 strength. Against a FIELD
    the ceiling is the field, not the poll depth: the rank is a position in
    the field, so a 26 from a deeper-than-declared poll scores as 26th of
    215 rather than being silently promoted to 25th. (A tie at the cutoff is
    different and needs nothing: ESPN's men's soccer poll of 2026-10-11 had
    26 entries because two teams shared #25, and both carry rank 25.)"""
    return max(1, min(int(rank), field if field is not None else pool))


def _rank_note(rank: int, strength: float, pool: int, field: Optional[int],
               exhaustive: bool) -> str:
    """One team's rank, as the score note states it. Takes the scale and the
    rank AFTER _rank_scale / _scored_rank, so it names what was scored.

    Says WHICH scale the strength came from, because a "#7" means different
    things in a 20-club table and a 25-deep poll of 215 teams. The strength
    is written as a plain number in [0, 1]; an earlier note printed it as
    "top 96%", which reads as the opposite of what it meant (0.96 strength
    is the top 4%, not the top 96%)."""
    if field is not None and not exhaustive:
        scale = f"in a {pool}-deep poll of {field}"
    else:
        scale = f"of {pool}"
    return f"#{rank} {scale} (strength {strength:.2f})"


def score_game(signals: GameSignals, weights: Weights, *,
               league_weight: float = 1.0, league: str = "") -> GameScore:
    """Compute interestingness score with full breakdown.

    `league_weight` (#309, the user's League weights entry for this game's
    league, named by `league`) multiplies the raw sum of every signal, BEFORE
    the 0-10 compression, so the rank order, the displayed score and the
    max_games cut all move together. It is recorded as one more breakdown
    entry, `league_weight`, worth raw * (weight - 1), so the breakdown still
    sums to raw and shows the user exactly how much the weight moved."""
    breakdown: Dict[str, float] = {}
    notes: List[str] = []

    ra, rb = signals.rank_a, signals.rank_b
    if ra is not None or rb is not None:
        # ONE formula for both cases. The old code had two branches with
        # different maxima (10.0 paired vs 4.17 one-ranked) and both hard-coded
        # a 25-team pool, which made a poll rank and a league-table position
        # incomparable. See _rank_strength for the measured consequence.
        # A league table is its own field; only a poll reads the field size.
        pool, exhaustive, field = _rank_scale(
            signals.rank_pool_size, bool(signals.rank_pool_exhaustive),
            signals.rank_field_size,
        )
        sa = _rank_strength(ra, pool, exhaustive, field)
        sb = _rank_strength(rb, pool, exhaustive, field)
        # Mean, not sum: preserves the old formulation's semantics (it scored
        # on ra+rb, so #1-vs-#25 and #13-vs-#13 already tied) while making the
        # result a share of the pool rather than of a fixed 25.
        rank_pts = ((sa + sb) / 2.0) * RANK_SCALE * weights.rank
        if rank_pts > 0:
            # Key stays split so the breakdown still reads at a glance, and so
            # cache readers and the naming tokens keep working.
            both = ra is not None and rb is not None
            breakdown["rank_pair" if both else "one_ranked"] = round(rank_pts, 2)
            if both:
                notes.append(
                    f"both ranked: "
                    f"{_rank_note(_scored_rank(ra, pool, field), sa, pool, field, exhaustive)} "
                    f"vs {_rank_note(_scored_rank(rb, pool, field), sb, pool, field, exhaustive)}"
                )
            else:
                rank, strength = (ra, sa) if ra is not None else (rb, sb)
                notes.append(
                    f"one ranked: "
                    f"{_rank_note(_scored_rank(rank, pool, field), strength, pool, field, exhaustive)} "
                    f"vs unranked"
                )

    if signals.favorite_match:
        fav_pts = weights.favorite
        breakdown["favorite"] = round(fav_pts, 2)
        notes.append(f"favorite involved: {', '.join(signals.favorite_match)}")

    # Close-game signal: prefer B.3 closeness (devigged bookmaker
    # probabilities, [0,1]) when present; fall back to a spread-derived
    # normalization for sources that still emit raw point spreads.
    # Both paths produce a [0, 1] effective closeness so the weight
    # multiplies into the same magnitude range across sports.
    effective_closeness = _effective_closeness(signals.closeness, signals.spread)
    if effective_closeness is not None and effective_closeness > 0:
        close_pts = effective_closeness * weights.spread
        breakdown["close_game"] = round(close_pts, 2)
        if signals.closeness is not None:
            notes.append(f"implied coinflip-ness: {effective_closeness:.2f}")
        else:
            notes.append(f"betting spread: {signals.spread:+.1f} pts")

    if signals.tournament_stage:
        ts = signals.tournament_stage.upper()
        stage_score = {
            "FINAL": 5.0,
            "SEMI_FINALS": 3.5, "SEMI_FINAL": 3.5,
            "QUARTER_FINALS": 2.5, "QUARTER_FINAL": 2.5,
            "ROUND_OF_16": 1.5, "LAST_16": 1.5,
            "ROUND_OF_32": 1.0, "LAST_32": 1.0,
            # College Football Playoff first round (sources/ncaaf.py's
            # NcaafPlayoffSource): same band as a Round of 16, its own key
            # and label because "Round of 16" is factually wrong for the
            # 12-team bracket's four games between seeds 5-12. The CFP's
            # other three rounds reuse the knockout labels above.
            "CFP_FIRST_ROUND": 1.5,
            "PLAYOFF_ROUND": 1.0, "PLAYOFFS": 1.0,
            # Field events (F1 GP, NASCAR race, golf tour weekly
            # events). These have no two-team head-to-head
            # structure so the rank / favorite / closeness signals
            # don't apply: the tournament_stage band is what gets
            # them into the guide at all. "MAJOR" is for golf's four
            # majors (Masters / PGA / US Open / British Open) and
            # marquee racing events the source flags as MAJOR.
            # "TOUR_PLAYOFF" is golf's FedEx Cup playoffs (#188): it sits
            # halfway between a regular week and a major, so a playoff event
            # outranks the former and never the latter.
            "EVENT": 1.5,
            "TOUR_PLAYOFF": 3.0,
            "MAJOR": 4.5,
            # Domestic-cup early rounds; the QF/SF/Final rounds of those cups
            # reuse the knockout labels above. See _CUP_ROUND_STAGE_SCORES.
            **_CUP_ROUND_STAGE_SCORES,
        }.get(ts, 0.0)
        if stage_score > 0:
            tourn_pts = stage_score * weights.tournament
            breakdown["tournament_stage"] = round(tourn_pts, 2)
            # Prefer the display label over the raw enum. These notes are
            # user-facing (they become the EPG description that explains why a
            # game ranked where it did), and lower-casing the label leaks the
            # internal shape: "CUP_R2" renders as "cup r2", "SEMI_FINALS" as
            # "semi finals". _TOURNAMENT_STAGE_LABELS is the prettifier the
            # {tournament} naming token already uses, so reusing it here keeps
            # one spelling of each stage across the EPG text and the channel
            # name. The lower-cased raw label stays as the fallback for a stage
            # that scores but has no display label.
            notes.append(
                f"tournament stage: "
                f"{tournament_stage_label(ts) or ts.lower().replace('_', ' ')}"
            )

    if signals.is_rivalry:
        breakdown["rivalry"] = round(weights.rivalry, 2)
        notes.append("rivalry game")

    if signals.narrative_score is not None:
        narr_pts = signals.narrative_score / 10.0 * weights.narrative
        breakdown["narrative"] = round(narr_pts, 2)
        notes.append(f"LLM narrative score: {signals.narrative_score:.1f}/10")

    # Monte Carlo importance (Lahvička). Already pre-weighted by
    # consequence inside compute_match_importance; multiply only by the
    # user's `importance` scoring weight here. Gating BOTH the points AND
    # the weight keeps the breakdown clean when the user disables the
    # signal via importance=0: no 0.0 stub entries.
    if signals.importance_points > 0 and weights.importance > 0:
        imp_pts = signals.importance_points * weights.importance
        breakdown["importance"] = round(imp_pts, 2)
        # Add the top-contributor note lines, capped so the cache.json
        # notes block doesn't bloat. 3 leading lines = the 3 most-leveraging
        # (team, outcome) tuples; sufficient to explain why a game scored
        # high without dumping all 8 entries.
        for line in signals.importance_notes[:3]:
            notes.append(f"importance: {line}")

    raw = sum(breakdown.values())
    # `!= 0`, not `> 0`: a negative Scoring weight (favorite=-6) can make raw
    # negative, and the weight must scale that too, or League weights 0 would
    # leave such a game at -6 instead of zeroing it.
    if league_weight != 1.0 and raw != 0:
        breakdown["league_weight"] = round(raw * (league_weight - 1.0), 2)
        notes.append(f"league weight x{league_weight:g} ({league})")
        # Re-summed from the rounded entry rather than raw * weight, so the
        # breakdown sums to raw exactly, as it does for every other signal.
        raw = sum(breakdown.values())
    return GameScore(
        raw=round(raw, 2),
        final=round(_compress_to_10(raw), 2),
        breakdown=breakdown,
        notes=notes,
    )


def compute_match_importance(
    source: Any,                 # SportSource; Any-typed to avoid a circular import
    match: Any,                  # GameRow
    league_ctx: "LeagueContext",
    n_sims: int = 500,
    rng: Optional[Any] = None,   # random.Random; deferred for the same circular reason
    favorites_in_league: Optional[List[str]] = None,
) -> Tuple[float, List[str], List[str]]:
    """Lahvička Monte Carlo match importance, summed across the queried
    teams and the league's outcome bands, weighted by consequence.

    Queries cover:
      - The two teams playing the target match (home, away)
      - Every favorite in `favorites_in_league` who ISN'T already in the
        match (cross-team importance: this match's result affects the
        favorite's standings outcome, even though the favorite isn't
        playing).

    Returns `(raw_points, notes, thresholds_hit)` where:
      - `raw_points` is the sum of (leverage × weight) over all queries.
      - `notes` lists nonzero contributions sorted by descending magnitude,
        formatted "{team} {label}: 0.42 leverage × 5.0 = 2.10".
      - `thresholds_hit` is the bands this game is about, biggest first
        (see importance_points for the floor and ranking). Used by
        pick_tagline to surface "relegation race" / "title race" taglines.

    Returns (0.0, [], []) immediately when the source doesn't support
    importance simulation (caller should also gate, but defense in depth).
    Returns (0.0, [], []) when the league has no outcome bands (e.g., a
    knockout-only competition routed into this path by mistake).
    """
    from .simulation import monte_carlo_importance_batch, monte_carlo_importance_batch_chain
    if not getattr(source, "supports_importance", False):
        return 0.0, [], []
    if not league_ctx.thresholds:
        return 0.0, [], []

    queries = importance_queries(match, league_ctx, favorites_in_league)

    # Chain routing (#53): if the source declares a cross-source chain
    # AND that chain is currently active (a WC / EURO group stage still
    # in progress), route through the chain simulator so the
    # downstream knockout-cascade labels in league_ctx.thresholds get
    # real leverage values. When the chain is inactive (or absent),
    # the single-source path returns 0 on those labels, which is the
    # correct degenerate behavior (the primary source doesn't emit
    # downstream labels alone).
    chain_fn = getattr(source, "cross_source_chain", None)
    chain_raw = chain_fn() if callable(chain_fn) else None
    chain = cast(
        Optional[Tuple[Any, Callable[[Dict[str, Any]], Dict[str, Any]]]],
        chain_raw,
    )
    if chain is not None:
        downstream, seed_fn = chain
        leverages = monte_carlo_importance_batch_chain(
            source, match, queries,
            downstream=downstream, seed_fn=seed_fn,
            n_sims=n_sims, rng=rng,
        )
    else:
        leverages = monte_carlo_importance_batch(
            source, match, queries, n_sims=n_sims, rng=rng,
        )

    return importance_points(leverages, league_ctx, (match.home, match.away))


def compute_league_importance(
    source: Any,
    matches: Sequence[Any],
    league_ctx: "LeagueContext",
    n_sims: int = 2000,
    rng: Optional[Any] = None,
    favorites_by_match: Optional[Sequence[Optional[List[str]]]] = None,
) -> List[Optional[Tuple[float, List[str], List[str]]]]:
    """compute_match_importance for every scored match of ONE source at once,
    from one shared set of simulated seasons (#230). Same queries, same
    weights, same output shape per match.

    Returns None for a match the shared path cannot answer (the source has
    not opted into shared seasons, the league has no bands, or the match is
    not in the source's remaining pool). The caller falls back to
    compute_match_importance for those; None is never a zero."""
    from .simulation import monte_carlo_importance_shared
    n = len(matches)
    if (
        not n
        or not getattr(source, "supports_importance", False)
        or not getattr(source, "shared_season_importance", False)
        or not league_ctx.thresholds
    ):
        return [None] * n
    favs = list(favorites_by_match) if favorites_by_match is not None else [None] * n
    queries = [importance_queries(m, league_ctx, f) for m, f in zip(matches, favs)]
    leverages = monte_carlo_importance_shared(source, matches, queries, n_sims=n_sims, rng=rng)
    return [importance_points(lv, league_ctx, (m.home, m.away)) if lv is not None else None
            for m, lv in zip(matches, leverages)]


def importance_queries(
    match: Any,
    league_ctx: "LeagueContext",
    favorites_in_league: Optional[List[str]] = None,
) -> List[Tuple[str, str]]:
    """The (team, outcome_label) pairs importance is measured for: the two
    playing teams plus every favorite in this league who isn't already
    playing, each crossed with the league's outcome bands. Shared by the
    per-game and shared-season paths so both ask the same questions."""
    # Skipping the in-match favorites avoids double-counting (their leverage
    # is already in the home/away queries).
    teams_to_query: List[str] = [match.home, match.away]
    in_match_lc = {match.home.lower(), match.away.lower()}
    if favorites_in_league:
        for fav in favorites_in_league:
            if fav.lower() in in_match_lc:
                continue
            teams_to_query.append(fav)
    return [
        (team, label)
        for team in teams_to_query
        for _, label, _ in league_ctx.thresholds
    ]


# Which outcome bands a game is "about" (#319): the bands that name its stakes
# in the tagline ("title race") and in the LLM prompt ("Outcome bands in
# play"). Leverage is how far this result moves a team's chance of reaching the
# band, a probability swing, so the floor means the same in every league;
# contribution sizes do not (measured 2026-10-16: the top band of a curated
# La Liga game ~0.3 points, of a CFB game ~2.3). Before this, every band with
# ANY leverage counted, in query order rather than by size, so in October every
# NHL game read "playoff bubble / playoff secured race", Detroit's at 0.01 and
# 0.00 leverage included. Every band that clears the floor is listed: the floor
# alone is what makes a band a real stake, and a share-of-the-top cut dropped a
# 24%-leverage relegation fight from a title-race game's prompt.
IMPORTANCE_BAND_MIN_LEVERAGE = 0.05


def importance_points(
    leverages: Dict[Tuple[str, str], float],
    league_ctx: "LeagueContext",
    playing: Optional[Tuple[str, str]] = None,
) -> Tuple[float, List[str], List[str]]:
    """Turn `{(team, label): |tau_c|}` into compute_match_importance's
    `(raw_points, notes, thresholds_hit)`: leverage x consequence weight,
    summed, with one note per nonzero contribution. Shared by both paths.

    `thresholds_hit` is NOT every band with leverage: it is the bands this
    game is about, biggest first (pick_tagline names the first two). A band
    qualifies when one team's leverage on it reaches
    IMPORTANCE_BAND_MIN_LEVERAGE. Bands the two PLAYING teams carry come
    first, ranked by their points; bands only a non-playing favorite carries
    follow, so a favorite's title race cannot headline two other clubs'
    relegation fight (its stake reaches the prose as an impact narrative).
    `playing` is (home, away); None treats every queried team as playing.
    A group stage's knockout-cascade labels never qualify: they are there so
    importance counts the chain (#53), not to tag a group game "Championship".
    Empty when nothing clears the floor, so pick_tagline falls through to rank
    / toss-up / favorite. `raw_points` and `notes` still count everything."""
    # Map label → weight once so the contribution loop is single-pass.
    weight_by_label: Dict[str, float] = {
        label: weight for _, label, weight in league_ctx.thresholds
    }

    raw = 0.0
    notes: List[str] = []
    for (team, label), leverage in leverages.items():
        if leverage <= 0:
            continue
        weight = weight_by_label.get(label, 0.0)
        if weight <= 0:
            continue
        contrib = leverage * weight
        raw += contrib
        # Format: "Tottenham FC relegation: 0.42 leverage × 5.0 = 2.10".
        # Strip the team suffix for the note so the line stays readable:
        # the underlying signal still uses the canonical name.
        notes.append(
            f"{strip_team_suffix(team)} {label}: "
            f"{leverage:.2f} leverage × {weight:.1f} = {contrib:.2f}"
        )
    # Sort notes by descending contribution so the biggest signals lead.
    # Parse the trailing "= X.XX" since the contrib isn't in scope here;
    # cheap enough at 2-32 lines per game (depends on favorite count).
    notes.sort(key=lambda s: -float(s.rsplit("= ", 1)[1]))
    return raw, notes, _bands_the_game_is_about(leverages, league_ctx, weight_by_label, playing)


def _bands_the_game_is_about(
    leverages: Dict[Tuple[str, str], float],
    league_ctx: "LeagueContext",
    weight_by_label: Dict[str, float],
    playing: Optional[Tuple[str, str]],
) -> List[str]:
    """importance_points' `thresholds_hit`; the rules are in its docstring."""
    playing_lc = {t.lower() for t in playing} if playing else None
    own_labels = None
    if getattr(league_ctx, "format", None) == "group_advance":
        own_labels = {label for cutoff, label, _ in league_ctx.thresholds
                      if cutoff == _GROUP_ADVANCE_SENTINEL}
    # tier 0 = carried by a playing team, tier 1 = only by a favorite.
    points: Dict[Tuple[int, str], float] = {}
    for (team, label), leverage in leverages.items():
        weight = weight_by_label.get(label, 0.0)
        if leverage < IMPORTANCE_BAND_MIN_LEVERAGE or weight <= 0:
            continue
        if own_labels is not None and label not in own_labels:
            continue
        tier = 0 if playing_lc is None or team.lower() in playing_lc else 1
        points[(tier, label)] = points.get((tier, label), 0.0) + leverage * weight
    ranked = sorted(points, key=lambda key: (key[0], -points[key]))
    out: List[str] = []
    for _tier, label in ranked:
        if label not in out:
            out.append(label)
    return out


def strip_team_suffix(name: str) -> str:
    """Drop trailing club-tag suffixes ('FC', 'AFC', 'CF', 'SC') from a team
    name. 'Manchester United FC' → 'Manchester United'. Idempotent. Used in
    channel names + descriptions to keep the visible string scannable."""
    if not name:
        return name
    parts = name.rsplit(" ", 1)
    if len(parts) == 2 and parts[1].lower() in TEAM_SUFFIX_TOKENS:
        return parts[0]
    return name


# Domestic-cup early rounds (English EFL Cup / FA Cup; see
# sources/english_cup.py). These get their OWN band rather than being mapped
# onto LAST_16 / LAST_32 because a cup's team counts drift year to year with
# byes and re-entries, and because an FA Cup first-round tie between two League
# Two clubs is not worth what a Champions League round-of-16 leg is worth.
#
# The ramp is deliberately gentle and lands just under the existing
# QUARTER_FINALS band (2.5), which every knockout competition shares: a cup
# round's stakes rise as the field narrows, and the quarterfinal onward IS the
# same stage as a UEFA quarterfinal, so the two scales must meet there rather
# than overlap.
#
# Early-round ties scoring LOW is the INTENDED behaviour, not a bug to floor
# away: an EFL Cup second-round Wednesday produces ~25 ties, and they belong
# at the bottom of the list where `max_games` trims them, not filtered out. DO
# NOT add a minimum-score threshold for them.
_CUP_ROUND_STAGE_SCORES: Dict[str, float] = {
    "CUP_PRELIM": 0.2,
    "CUP_R1":     0.4,
    "CUP_R2":     0.6,
    "CUP_R3":     1.0,
    "CUP_R4":     1.4,
    "CUP_R5":     1.8,
}

# Tournament-stage display labels. Keyed by the UPPER-cased `tournament_stage`
# value a source attaches. Module-level (not a pick_tagline local) so the
# {tournament} naming token can render the same prettified stage independently.
_TOURNAMENT_STAGE_LABELS: Dict[str, str] = {
    "FINAL": "Final",
    "SEMI_FINALS": "Semifinal", "SEMI_FINAL": "Semifinal",
    "QUARTER_FINALS": "Quarterfinal", "QUARTER_FINAL": "Quarterfinal",
    "ROUND_OF_16": "Round of 16", "LAST_16": "Round of 16",
    "ROUND_OF_32": "Round of 32", "LAST_32": "Round of 32",
    "CFP_FIRST_ROUND": "CFP First Round",
    "PLAYOFF_ROUND": "Playoff", "PLAYOFFS": "Playoff",
    "EVENT": "Event",
    "TOUR_PLAYOFF": "Playoff",
    "MAJOR": "Major",
    # Domestic-cup early rounds (sources/english_cup.py). Rendered as the
    # round name a viewer would recognise from a broadcast caption.
    "CUP_PRELIM": "Preliminary Round",
    "CUP_R1": "Round 1",
    "CUP_R2": "Round 2",
    "CUP_R3": "Round 3",
    "CUP_R4": "Round 4",
    "CUP_R5": "Round 5",
}


def tournament_stage_label(tournament_stage: Optional[str]) -> str:
    """Prettify a `tournament_stage` value, or "" when there's no clean label."""
    if not tournament_stage:
        return ""
    return _TOURNAMENT_STAGE_LABELS.get(tournament_stage.upper(), "")


# Bracket / knockout / championship-event importance bands render as a clean
# human stage name with NO "race" suffix: you reach the Final Four, you do not
# "race" to it (issue #98). Standings / season-pace bands (title, relegation,
# playoff, the win-count milestones, seeding) are deliberately NOT listed here;
# they keep the "<label> race" framing, which reads correctly for a season-long
# pursuit. Unlisted labels fall back to underscore->space humanize + " race".
STAGE_BANDS: Dict[str, str] = {
    "round_one": "Round 1", "round_2": "Round 2",
    "last_32": "Round of 32", "round_of_32": "Round of 32",
    "round_of_16": "Round of 16",
    "sweet_16": "Sweet 16", "elite_8": "Elite Eight", "final_four": "Final Four",
    "quarterfinal": "Quarterfinal", "semifinal": "Semifinal", "final": "Final",
    "championship": "Championship", "winner": "Championship",
    "finals_winner": "Finals",
    "college_cup_semis": "College Cup Semis", "college_cup_final": "College Cup Final",
    "conf_semis": "Conf Semifinals", "conf_finals": "Conf Finals",
    "conf_final": "Conf Final", "conf_champ": "Conf Championship",
    "cup_final": "Cup Final", "cup_winner": "Cup Final",
    "mls_cup_final": "MLS Cup Final", "mls_cup_winner": "MLS Cup Final",
    "omaha_bound": "Road to Omaha", "okc_bound": "Road to OKC",
    "super_regional": "Super Regional",
    "cws_final": "CWS Final", "cws_champion": "CWS Final",
    "wcws_final": "WCWS Final", "wcws_champion": "WCWS Final",
    "national_final": "National Final", "national_champ": "National Championship",
    "super_bowl": "Super Bowl", "sb_winner": "Super Bowl",
    "world_series": "World Series", "ws_winner": "World Series",
    "division_series": "Division Series", "divisional": "Divisional Round",
    "nba_finals": "NBA Finals",
    "wnba_finals": "WNBA Finals", "wnba_semis": "WNBA Semifinals",
    "wnba_winner": "WNBA Finals",
}


def render_importance_tagline(importance_thresholds: List[str]) -> str:
    """Render the importance-band tagline from the (deduped) thresholds hit.

    Bracket/event bands (STAGE_BANDS) render as a clean stage name. Everything
    else humanizes its snake_case and takes the "race" suffix. The suffix is
    appended once, only when a non-stage band is present, so a pure-bracket
    game reads "Final Four" and a standings game reads "title race" (issue #98).
    """
    labels = list(dict.fromkeys(importance_thresholds))[:2]
    if not labels:
        return ""
    parts: List[str] = []
    has_race_band = False
    for label in labels:
        if label in STAGE_BANDS:
            parts.append(STAGE_BANDS[label])
        else:
            parts.append(label.replace("_", " "))
            has_race_band = True
    joined = " / ".join(parts)
    return f"{joined} race" if has_race_band else joined


def pick_tagline(
    score_breakdown: Dict[str, float],
    favorites_matched: List[str],
    spread: Optional[float],
    importance_thresholds: Optional[List[str]],
    tournament_stage: Optional[str],
    rank_a: Optional[int],
    rank_b: Optional[int],
    rank_source: str = "poll",
    closeness: Optional[float] = None,
) -> str:
    """Pick a single dominant tagline for the channel name. Priority:
       tournament-stage → importance bands → poll-rank-pair → toss-up → favorite.

    `rank_source` distinguishes poll-based ranks (NCAAF / NCAAM AP Top 25)
    where 'top-N' framing is meaningful, from standings-position ranks
    (EPL / EFL where every team in the league is automatically 'top-N').
    The importance signal's threshold list covers the league-position case
    with proper labels (title race, relegation, etc.) so we drop the
    rank-pair tagline for standings.
    """
    stage = tournament_stage_label(tournament_stage)
    if stage:
        return stage

    if "importance" in score_breakdown and importance_thresholds:
        imp = render_importance_tagline(importance_thresholds)
        if imp:
            return imp

    if rank_source == "poll" and rank_a is not None and rank_b is not None:
        lo, hi = sorted([rank_a, rank_b])
        if hi <= 5:
            return "top-5 showdown"
        if hi <= 10:
            return "top-10 matchup"
        if lo <= 5:
            return f"#{lo} ranked"

    if "close_game" in score_breakdown:
        # closeness >= 0.7 (each team ≥35% to win in a 3-way) is the
        # B.3 equivalent of the old spread <= 3 threshold for "toss-up".
        if closeness is not None and closeness >= 0.7:
            return "toss-up"
        if spread is not None and 0 <= spread <= 3:
            return "toss-up"

    if favorites_matched:
        return "favorite"

    return ""


def name_context(
    sport_prefix: str,
    signals: GameSignals,
    score: GameScore,
    home: str,
    away: str,
    tagline: str = "",
    *,
    rank_source: str = "poll",
    sport_label: str = "",
    venue: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    tz=None,
    recording: bool = False,
) -> Dict[str, str]:
    """The template token map for one game: format_channel_name renders it as
    the channel name, and apply extends it for the description template
    (#317), so both templates see the same values for the same variable."""
    return naming.build_context(
        sport_prefix=sport_prefix,
        sport_label=sport_label,
        home=strip_team_suffix(home),
        away=strip_team_suffix(away),
        rank_home=signals.rank_a,
        rank_away=signals.rank_b,
        rank_source=rank_source,
        score_final=score.final,
        favorite=bool(signals.favorite_match),
        recording=bool(recording),
        tagline=tagline,
        tournament=tournament_stage_label(getattr(signals, "tournament_stage", None)),
        venue=venue,
        is_rivalry=bool(getattr(signals, "is_rivalry", False)),
        start_dt=start_dt,
        tz=tz,
    )


def format_channel_name(
    sport_prefix: str,
    signals: GameSignals,
    score: GameScore,
    home: str,
    away: str,
    tagline: str = "",
    *,
    template: Optional[str] = None,
    rank_source: str = "poll",
    sport_label: str = "",
    venue: Optional[str] = None,
    start_dt: Optional[datetime] = None,
    tz=None,
    recording: bool = False,
) -> str:
    """Render the Dispatcharr channel name from a (user-customizable) template.

    The default template (naming.DEFAULT_NAME_TEMPLATE) renders, e.g.:

        CBB ⭐★8.5 · Alabama (15) at St. John's · top-25 matchup
        CFB ★9.2 · Ohio State (5) at Penn State (1) · top-5 showdown
        EPL ★10.0 · Brentford at Man United · title race

    Poll ranks render inline after each team (issue #99); the old "NvN" head
    prefix is gone. A custom `template` (issue #100) reshapes this freely; see
    naming.py for the token catalog and the {optional}-collapse rules.

    `signals.rank_a`/`team_a` are the HOME side and `rank_b`/`team_b` the AWAY
    side (see _build_signals_score_from_payload); ranks only render when
    `rank_source == "poll"`. Team-name corporate suffixes (FC / AFC / ...) are
    stripped here before the names enter the template context.
    """
    ctx = name_context(
        sport_prefix, signals, score, home, away, tagline,
        rank_source=rank_source, sport_label=sport_label, venue=venue,
        start_dt=start_dt, tz=tz, recording=recording,
    )
    return naming.finish_name(naming.render_name(template or naming.DEFAULT_NAME_TEMPLATE, ctx))


def render_favorite_impact(
    fav_name: str, fav_pos: int, fav_points: Optional[int],
    nearby_team: str, nearby_pos: int, nearby_points: Optional[int],
) -> str:
    """Action-oriented narrative: name the favorite's rooting interest in
    THIS game, with both spot-delta and point-delta in the gap.

    Pattern:
      <Favorite> fans: rooting against <Nearby> (<spots> and <pts> <dir>).
      [Optional outcome clause when the gap is interesting, ≤ 9 pts.]

    Examples (the favorite isn't playing: these games are between OTHER
    teams whose result moves the favorite's standings):

      Manchester City fans: rooting against Manchester United (1 spot and
        12 pts back).
        # No outcome clause: 12 pts is too large for a single result.

      Manchester City fans: rooting against Manchester United (1 spot and
        3 pts back). A Manchester United win flips them past you.
        # Win-erasable gap → flip clause.

      Wrexham fans: rooting against Southampton (1 spot and 6 pts ahead).
        A Southampton loss could narrow the gap to 3 pts.
        # Catchable gap → conditional outcome clause.
    """
    fav_short = strip_team_suffix(fav_name)
    nearby_short = strip_team_suffix(nearby_team)
    spot_diff = nearby_pos - fav_pos  # >0 = nearby is below fav (chasing)

    spots = abs(spot_diff)
    spots_word = f"{spots} spot{'' if spots == 1 else 's'}"
    direction = "back" if spot_diff > 0 else "ahead"

    if fav_points is not None and nearby_points is not None:
        pt_diff_abs = abs(fav_points - nearby_points)
        pts_word = f"{pt_diff_abs} pt{'' if pt_diff_abs == 1 else 's'}"
        gap_str = f"{spots_word} and {pts_word} {direction}"
    else:
        gap_str = f"{spots_word} {direction}"

    sentence = f"{fav_short} fans: rooting against {nearby_short} ({gap_str})."

    # Outcome clause: only fires when the gap is interesting enough to
    # narrate (≤ 9 pts in either direction). For huge gaps the rooting
    # framing alone carries the message; saying "narrows to 9 pts" of a
    # 12-pt gap is still huge and clutters the description.
    if fav_points is not None and nearby_points is not None:
        pt_diff = fav_points - nearby_points  # >0 = fav has more pts
        if spot_diff > 0:  # fav leading
            new_gap = pt_diff - 3
            if pt_diff <= 3:
                sentence += f" A {nearby_short} win flips them past you."
            elif pt_diff <= 9:
                sentence += f" A {nearby_short} win narrows the gap to {new_gap} pts."
        elif spot_diff < 0:  # fav chasing
            current_gap = abs(pt_diff)
            if 0 < current_gap <= 9:
                potential_gap = current_gap - 3
                if potential_gap <= 0:
                    sentence += f" A {nearby_short} loss could put you level."
                else:
                    sentence += f" A {nearby_short} loss could narrow the gap to {potential_gap} pts."

    return sentence


def build_impact_narratives(
    rank_home: Optional[int], rank_away: Optional[int],
    home: str, away: str,
    favorites_with_standings: List[Dict],
    standings_table: List[Dict],
    proximity: int = 3,
) -> List[str]:
    """For each favorite within proximity of either game team, build one
    natural-language sentence (via render_favorite_impact). Skips favorites
    that are themselves playing in this game (handled by the 'favorite'
    signal already).

    `favorites_with_standings`: [{"name": str, "position": int, "points": int|None}, ...]
    `standings_table`: same shape, the full league.
    """
    out: List[str] = []
    home_lc, away_lc = home.lower(), away.lower()
    pts_lookup = {e.get("name"): e.get("points") for e in standings_table}

    for fav in favorites_with_standings:
        fav_name = fav["name"]
        fav_lc = fav_name.lower()
        if fav_lc in home_lc or fav_lc in away_lc:
            continue  # favorite is playing: skip impact narrative
        fav_pos = fav.get("position")
        if fav_pos is None:
            continue
        # Find which game team is closest (by spots) to the favorite within proximity.
        candidates = []
        for game_name, game_rank in [(home, rank_home), (away, rank_away)]:
            if game_rank is None:
                continue
            d = abs(game_rank - fav_pos)
            if d <= proximity:
                candidates.append((game_name, game_rank, d))
        if not candidates:
            continue
        # Closest first; tie-break = home team (gives a stable order).
        candidates.sort(key=lambda c: (c[2], 0 if c[0] == home else 1))
        team_name, team_pos, _ = candidates[0]
        out.append(render_favorite_impact(
            fav_name, fav_pos, fav.get("points"),
            team_name, team_pos, pts_lookup.get(team_name),
        ))
    return out


