"""NCAA Football source via CollegeFootballData.com.

Free tier: 1,000 calls a MONTH, shared with CollegeBasketballData through the
one key; every request goes through `_college_data`, which keeps answers on
disk and owns that budget (#337). Four questions for the league per refresh,
whatever the lookahead:
  1) /rankings: current AP Top-25 (nested polls→ranks shape)
  2) /games  : the whole regular season (param: ?year=)
  3) /lines  : the whole regular season's betting lines (no ?week=)
  4) /games  : the whole postseason, i.e. the College Football Playoff
     (param: ?year=&seasonType=postseason; `NcaafPlayoffSource` below)

Offseason (Feb-Aug) /games returns no upcoming results; fetch_upcoming
returns []. CFBD identifies a season by its START year (?year=2024 means
the 2024-25 NCAAF season).

DIVISION FILTERING IS NOT COSMETIC, IT IS A RUNTIME BUDGET CONTROL.
CFBD's /games carries every NCAA division: measured 2026-08-29, the
opening week returned 157 games in a 7-day window of which only 27
involved an FBS team (45 were FCS-only and 85 were Division II/III).
Every emitted row costs ~7s of Monte Carlo importance simulation in
plugin._action_refresh, so passing all 157 through spends ~18 minutes
against the pipeline subprocess's 1500s budget, which is what made
auto_pipeline time out on every run once the season opened. A D-II
game cannot even score: the season replay population is FBS (or
FBS+FCS) only, so a Division II team is absent from it and its
importance is always 0.00. Emitting those rows buys nothing and costs
the entire refresh.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from ._college_data import CollegeQuotaUnavailable, POLL_STANDS_IN, get_answer, get_json, line_objects, require_rows
from .base import (GameRow, RankingsUnavailable, SeasonUnavailable, SportSource,
                   attach_poll_ranks, warn_quota)
from .points_based import PointsBasedSportSource
from .._util import parse_iso_utc

logger = logging.getLogger("plugins.dispatcharr_ranked_matchups.ncaaf")

CFBD_BASE = "https://api.collegefootballdata.com"


def _record_dict(rec: Optional[Tuple[int, int]]) -> Optional[Dict[str, int]]:
    """(wins, losses) -> the JSON-safe shape that rides in `GameRow.extra`.
    None for a team with no completed games yet, which the prompt renders as
    an explicit season opener rather than as 0-0 of nothing."""
    if not rec:
        return None
    return {"wins": rec[0], "losses": rec[1]}


# Classification values CFBD puts on homeClassification / awayClassification.
# "fbs" = Division I FBS (the 136-team top tier), "fcs" = Division I FCS,
# "ii" / "iii" = Division II / III. A game is kept when EITHER side is in
# the selected set, so an FBS-vs-FCS cupcake still counts for the FBS team.
DIVISION_SETS: Dict[str, frozenset] = {
    "fbs": frozenset({"fbs"}),
    "fbs_fcs": frozenset({"fbs", "fcs"}),
}
DEFAULT_DIVISIONS = "fbs"


def _cfbd_season_year() -> int:
    """CFBD identifies a season by its START year: NCAAF runs Aug-Jan, so
    before August the plugin is in the tail end of the prior year's season,
    and the January championship still belongs to the year the season
    started. ONE definition for both CFBD sources' `_current_season_year`,
    which stay per-class because they are each source's patch point."""
    now = datetime.now(timezone.utc)
    return now.year if now.month >= 8 else now.year - 1


def _ap_poll_ranks(data: Any, poll_name: str, year: Optional[int] = None) -> Optional[Dict[str, int]]:
    """{team: rank} from a /rankings answer, or None for no poll yet. RAISES
    `RankingsUnavailable` for an answer it cannot read. Logs the None cases
    only when `year` is given (the read, not the cache's check).

    Module-level because BOTH NCAAF sources read the same question through
    it — the regular season's and the College Football Playoff's — and one
    poll shape means one failure contract. `NcaafSource._poll_from` is its
    instance-method face (the `check=` its `get_json` passes)."""
    # /rankings is a list of weekly snapshots, each with a `polls` list,
    # `[]` before the first poll; anything else (an error object, null) is
    # a failure, not a preseason.
    if not isinstance(data, list) or (data and not (
            isinstance(data[-1], dict) and isinstance(data[-1].get("polls"), list))):
        raise RankingsUnavailable(f"/rankings answered {str(data)[:80]!r}, not a list of snapshots")
    if not data:
        if year is not None:
            logger.info(
                "[ncaaf] no %s snapshot published for %d yet (preseason); "
                "skipping", poll_name, year,
            )
        return None
    latest = data[-1]
    if not all(isinstance(p, dict) for p in latest["polls"]):
        raise RankingsUnavailable("/rankings: a listed poll is not an object")
    for p in latest["polls"]:
        if p.get("poll") == poll_name:
            ranks = p.get("ranks")
            if not isinstance(ranks, list):
                raise RankingsUnavailable(f"/rankings: {poll_name} has no ranks list")
            out: Dict[str, int] = {}
            for r in ranks:
                try:
                    if isinstance(r, dict) and r.get("school"):
                        out[r["school"]] = int(r["rank"])
                except (KeyError, TypeError, ValueError):
                    continue   # a row without a usable rank ("NR", null)
            if ranks and not out:
                # Rows listed, none readable: a changed row shape, not an
                # empty poll.
                raise RankingsUnavailable(f"/rankings: {poll_name} has no readable rank")
            return out
    if year is not None:
        logger.info(
            "[ncaaf] poll %r absent from the latest snapshot (polls present: "
            "%s); skipping", poll_name,
            ", ".join(str(p.get("poll")) for p in latest["polls"]) or "none",
        )
    return None


class NcaafSource(PointsBasedSportSource):
    league_context_code = "CFB"

    # The AP Top 25 is drawn from FBS (#198). 138 FBS programmes for 2026,
    # measured 2026-10-11 from CFBD `/teams/fbs?year=2026` (136 for 2025).
    # It stays the FBS count under the "fbs_fcs" divisions setting too: the
    # poll ranks FBS teams only, so FBS is the field its ranks come from.
    # See SportSource.rank_field_size.
    rank_field_size = 138

    # CFB per-team average scoring is ~28 points/game. Cold-start fallback
    # for teams with no FINISHED games in the current season (weeks 1-2,
    # newly-promoted FCS-to-FBS programs).
    _DEFAULT_POINTS_FOR = 28.0
    _DEFAULT_POINTS_AGAINST = 28.0

    @property
    def sport_prefix(self) -> str:
        return "CFB"

    @property
    def sport_label(self) -> str:
        return "NCAA Football"

    def __init__(
        self,
        api_key: str,
        poll_name: str = "AP Top 25",
        divisions: Optional[str] = DEFAULT_DIVISIONS,
    ):
        super().__init__()
        self.api_key = api_key
        self.poll_name = poll_name
        # Unset (None, the caller's "no saved setting") and unrecognised
        # values both fall back to the FBS-only default rather than
        # raising: a stale saved setting must not take the whole source
        # down, and FBS-only is the cheap, safe end of the range. This is
        # the ONLY place the default is spelled; callers pass through.
        if divisions is not None and divisions not in DIVISION_SETS:
            # Silently normalising a typo, a renamed manifest value, or a
            # failed settings migration would make a real misconfiguration
            # indistinguishable from the default. Say so, then degrade.
            logger.warning(
                "[ncaaf] unrecognised divisions value %r; falling back to %r "
                "(valid: %s)", divisions, DEFAULT_DIVISIONS,
                ", ".join(sorted(DIVISION_SETS)),
            )
        self.divisions = divisions if divisions in DIVISION_SETS else DEFAULT_DIVISIONS
        self._raw_season_cache: Dict[int, List[Dict[str, Any]]] = {}
        # When each cached season answer was fetched (`_season_read_at`).
        self._raw_season_at: Dict[int, datetime] = {}

    @property
    def _allowed_classifications(self) -> frozenset:
        return DIVISION_SETS[self.divisions]

    def _in_selected_divisions(self, game: Dict[str, Any]) -> bool:
        """True when EITHER side is in the selected division set.

        CFBD omits the classification key on a handful of rows (a
        non-NCAA exhibition opponent). Treat a missing value as not
        selected: guessing it in would reintroduce exactly the untiered
        noise this filter exists to remove.
        """
        allowed = self._allowed_classifications
        return (
            game.get("homeClassification") in allowed
            or game.get("awayClassification") in allowed
        )

    def fetch_upcoming(self, days_ahead: int = 7) -> List[GameRow]:
        if not self.api_key:
            logger.warning("[ncaaf] no CFBD API key configured; returning []")
            return []

        season_year = self._season()
        # RAISES RankingsUnavailable for a failed request (#283), so the
        # refresh reports NCAAF as errored and holds its previous games
        # (#240). None is a poll that is not published yet, logged at INFO by
        # _fetch_rankings. DO NOT re-log that as "offseason", and DO NOT catch
        # the raise back into []: a transient CFBD failure in September once
        # zeroed the whole slate, and calling it an offseason sent a real
        # 2026-08-28 outage to the wrong diagnosis for a full day.
        rank_by_team = self._fetch_rankings(season_year)
        if rank_by_team is None:
            return []

        games = self._fetch_games(season_year, days_ahead)
        if not games:
            logger.info("[ncaaf] no upcoming games in next %d days", days_ahead)
            return []

        spread_by_id = self._fetch_spreads(season_year, games)
        # Derived from the already-cached season payload: no extra request.
        records = self._team_records(season_year)

        # Ranks come from ONE poll (AP Top 25, an FBS poll), so under the
        # "fbs_fcs" setting FCS teams stay unranked and their games enter as
        # low-scored filler, which is the intended behaviour.
        # DO NOT merge CFBD's "FCS Coaches Poll" into the same rank_home /
        # rank_away space to "fix" that. scoring.score_game reads a rank as a
        # position in one global ordering: an FCS #1 vs #2 would land in the
        # both-ranked branch worth up to 10 points and outrank a genuine
        # top-5 FBS matchup. Two polls means two incomparable scales.
        rows: List[GameRow] = []
        for g in games:
            home = g.get("homeTeam") or g.get("home_team")
            away = g.get("awayTeam") or g.get("away_team")
            if not home or not away:
                continue
            start = parse_iso_utc(g.get("startDate"))
            if start is None:
                continue
            cfbd_id = g.get("id")
            spread = spread_by_id.get(cfbd_id) if cfbd_id is not None else None
            rows.append(GameRow(
                sport_prefix=self.sport_prefix,
                sport_label=self.sport_label,
                home=home,
                away=away,
                rank_home=rank_by_team.get(home),
                rank_away=rank_by_team.get(away),
                start_time=start,
                venue=g.get("venue"),
                spread=spread,
                extra={
                    "cfbd_id": g.get("id"),
                    "week": g.get("week"),
                    # Win-loss record so far. A win-count sport's whole story
                    # is where a team sits against its win thresholds, and
                    # without the record the preview could only say a team was
                    # "chasing bowl eligibility", which is equally true of
                    # every team in week 1 and therefore says nothing (#209).
                    "record_home": _record_dict(records.get(home)),
                    "record_away": _record_dict(records.get(away)),
                    # Conference comes FREE in the /games payload we already
                    # fetch. Supplying it is strictly better than forbidding
                    # the model to mention one: membership churns (Washington
                    # went Pac-12 to Big Ten in 2024 while Washington State
                    # stayed) and a model working from its own priors gets it
                    # wrong, but it is right here in the response. See #209.
                    "conference_home": g.get("homeConference"),
                    "conference_away": g.get("awayConference"),
                    "season": g.get("season"),
                    "neutral": g.get("neutralSite", False),
                    "conference_game": g.get("conferenceGame", False),
                    "excitement_index": g.get("excitementIndex"),
                    # Importance signal lookup key. The plugin's
                    # compute_match_importance reads this to find the
                    # LEAGUE_CONTEXTS entry that carries the win-count
                    # thresholds and consequence weights.
                    "fd_competition_code": self.league_context_code,
                },
            ))
        return rows

    @staticmethod
    def _current_season_year() -> int:
        # NCAAF season runs Aug-Jan; CFBD's ?year= is the START year.
        # Before Aug we're in the tail end of the prior year's season.
        return _cfbd_season_year()

    def _season(self) -> int:
        """`_current_season_year()`, read ONCE per source (one refresh). The
        upcoming fetch, the season read and the key its complete read is
        kept under (`points_based.season_store_key`) must name the same
        season; three clock reads could straddle the season boundary and
        file one season's games under the other's key."""
        if getattr(self, "_season_memo", None) is None:
            self._season_memo = self._current_season_year()
        return self._season_memo

    def _fetch_rankings(self, year: int) -> Optional[Dict[str, int]]:
        """Return {team_name → rank} for the latest snapshot, or None if no
        poll has been published yet (preseason). RAISES `RankingsUnavailable`
        when the request failed or did not answer with a list of weekly
        snapshots (#283)."""
        try:
            # The parser is the check: an answer it cannot read is a failure
            # and is never kept in place of a good poll (#337).
            data = get_json(
                CFBD_BASE, "/rankings", {"year": year}, self.api_key, timeout=15,
                log_tag="ncaaf", stale_for=POLL_STANDS_IN, check=self._poll_from,
            )
        except CollegeQuotaUnavailable:
            raise
        except Exception as e:
            logger.error(
                "[ncaaf] /rankings request failed (%s); NCAAF's previous games "
                "are held this refresh", e,
            )
            raise RankingsUnavailable(f"/rankings failed: {e}") from e
        return self._poll_from(data, year=year)

    def _poll_from(self, data: Any, year: Optional[int] = None) -> Optional[Dict[str, int]]:
        """{team: rank} from a /rankings answer, or None for no poll yet. The
        one parser both NCAAF sources read through: `_ap_poll_ranks`."""
        return _ap_poll_ranks(data, self.poll_name, year=year)

    def _season_store_id(self) -> Optional[str]:
        """The season AND the division selection: the stored population is
        cut to the selected divisions, so another selection is another
        season (`points_based.season_store_key`)."""
        return f"{self._season()}|{','.join(sorted(self._allowed_classifications))}"

    def _fetch_raw_season(self, year: int) -> List[Dict]:
        """One CFBD /games call per season year, cached for this instance.

        BOTH the upcoming-window path and the Monte Carlo season population
        read from here, and that is what makes "the simulated universe
        matches the emitted universe" a structural guarantee rather than a
        promise two call sites have to keep. Two separate requests could
        disagree (a classification edited between them, a year boundary
        crossed mid-refresh), and the disagreement would be invisible.
        It also halves the request cost against the monthly free tier.
        """
        cached = self._raw_season_cache.get(year)
        if cached is not None:
            return cached
        try:
            # /games answers with a list of games, `[]` included; an error
            # object or null is a failure, not an empty season.
            answer = get_answer(
                CFBD_BASE, "/games", {"year": year, "seasonType": "regular"}, self.api_key,
                timeout=60, log_tag="ncaaf", check=require_rows,
            )
        except CollegeQuotaUnavailable:
            raise
        except Exception as e:
            logger.error("[ncaaf] /games failed: %s", e)
            # DO NOT cache a failure: a transient error must not freeze an
            # empty season for the life of the source instance. And DO NOT
            # return [] for it either (#289): `fetch_upcoming` read that as
            # no games, and the season walk as an empty season, so NCAAF's
            # stakes went to zero with nothing in the summary. Raised, it is
            # an outage the refresh holds the label for (#240) and a season
            # failure the refresh reports.
            raise SeasonUnavailable(f"/games failed: {e}") from e
        self._raw_season_cache[year] = data = answer.body
        self._raw_season_at[year] = answer.fetched_at
        return data

    def _season_read_at(self) -> Optional[datetime]:
        """The season answer is kept up to a day (`_college_data.FRESH_FOR`, #337, #363): the season
        store dates this read by it, not by now (`points_based`)."""
        return self._raw_season_at.get(self._season())

    def _team_records(self, year: int) -> Dict[str, Tuple[int, int]]:
        """{team: (wins, losses)} from completed games in the season payload.

        FREE: `_fetch_raw_season` is already fetched and cached for both the
        upcoming-window path and the Monte Carlo population, so this adds no
        CFBD request. Deriving it here rather than calling /records also keeps
        the record consistent with the universe the simulator scored, which is
        the same "simulated universe matches emitted universe" guarantee
        `_fetch_raw_season` exists for.

        Ties are not possible in modern college football (overtime is played
        to a result), so a two-tuple is complete.
        """
        records: Dict[str, Tuple[int, int]] = {}

        def _bump(team: Optional[str], won: bool) -> None:
            if not team:
                return
            w, l = records.get(team, (0, 0))
            records[team] = (w + 1, l) if won else (w, l + 1)

        for g in self._fetch_raw_season(year):
            if not g.get("completed"):
                continue
            hp, ap = g.get("homePoints"), g.get("awayPoints")
            if not isinstance(hp, int) or not isinstance(ap, int) or hp == ap:
                continue
            home = g.get("homeTeam") or g.get("home_team")
            away = g.get("awayTeam") or g.get("away_team")
            _bump(home, hp > ap)
            _bump(away, ap > hp)
        return records

    def _fetch_games(self, year: int, days_ahead: int) -> List[Dict]:
        now = datetime.now(timezone.utc)
        cutoff = now + timedelta(days=days_ahead)
        data = self._fetch_raw_season(year)

        upcoming: List[Dict] = []
        skipped_division = 0
        unclassified = 0
        for g in data:
            start = parse_iso_utc(g.get("startDate"))
            if start is None:
                continue
            if not (now <= start <= cutoff):
                continue
            # DO NOT drop this filter to "show more football". Every row
            # returned here costs ~7s of Monte Carlo in the refresh loop,
            # and an out-of-division team is absent from the season
            # replay so it can only ever score 0.00. See module docstring.
            if not self._in_selected_divisions(g):
                skipped_division += 1
                if (g.get("homeClassification") is None
                        and g.get("awayClassification") is None):
                    unclassified += 1
                continue
            upcoming.append(g)
        if skipped_division:
            logger.info(
                "[ncaaf] division filter (%s): kept %d, dropped %d "
                "out-of-division games in the %d-day window",
                self.divisions, len(upcoming), skipped_division, days_ahead,
            )
        if unclassified:
            # Dropping an unclassified row is the safe default, but if CFBD
            # ever stops populating the field for real NCAA teams this is
            # silent data loss that looks exactly like a quiet week. Make it
            # visible rather than inferring intent from a missing key.
            logger.warning(
                "[ncaaf] %d game(s) in the window carried NO division on "
                "either side and were dropped; if this number is large, "
                "CFBD's classification field may have changed shape",
                unclassified,
            )
        return upcoming

    def _fetch_spreads(self, year: int, games: List[Dict]) -> Dict[int, float]:
        if not games:
            return {}
        # ONE question for the whole regular season (#337): without `week`,
        # /lines answers every game, so a long lookahead costs no extra calls
        # against the monthly pool. DO NOT go back to one request per week.
        try:
            lines = get_json(
                CFBD_BASE, "/lines", {"year": year, "seasonType": "regular"},
                self.api_key, timeout=30, log_tag="ncaaf", check=require_rows,
            )
        except CollegeQuotaUnavailable as e:
            warn_quota(logger, "[ncaaf] /lines failed: %s", e)
            return {}
        except Exception as e:
            logger.warning("[ncaaf] /lines failed: %s", e)
            return {}
        wanted = {g.get("id") for g in games}
        out: Dict[int, float] = {}
        for entry in lines:
            gid = entry.get("id")
            if gid not in wanted:
                continue
            line_list = line_objects(entry)
            consensus = next((l for l in line_list if l.get("provider") == "consensus"), None)
            line = consensus or (line_list[0] if line_list else None)
            if line is None:
                continue
            spread = line.get("spread")
            if spread is None:
                continue
            try:
                out[gid] = abs(float(spread))
            except (TypeError, ValueError):
                continue
        return out

    # ---------- Monte Carlo importance ----------

    def outcome_eligible_teams(self) -> Optional[frozenset]:
        """Only teams whose OWN classification is in the selected set may be
        assigned CFB win-count bands.

        The game filter is an either-side rule, because an FBS team's win
        over an FCS opponent counts toward its bowl eligibility and the game
        must stay in the population. That drags the FCS opponent into the
        simulated state as a side effect, on a schedule consisting of just
        that one game. Measured 2026-08-29 on the live 2026 season: 100 of
        the 238 teams in the FBS-only population had 4 or fewer games, most
        exactly 1. Bucketing those against "6+ wins = bowl eligible" is
        meaningless, and the degenerate contingency table it produces reads
        as zero leverage, which is the right number arrived at by accident.

        Restricting outcomes here (rather than tightening the game filter)
        keeps both facts true at once: the FBS team's record still includes
        the cupcake win, and nobody is measured against a league they are
        not in.

        Read off the simulated population itself (each record carries both
        sides' classification), not the raw CFBD season: the population is
        what the simulator replays, including a last complete read standing
        in for a failed one (`points_based._fetch_games_cached`), and asking
        CFBD again from here during an outage would cost a 60 s timeout per
        importance call. Equivalent to reading the raw season: a team whose
        own classification is selected has every one of its games in the
        population, by the either-side game filter above.
        """
        allowed = self._allowed_classifications
        eligible = set()
        for g in self._fetch_games_cached():
            classes = g.get("extra") or {}
            if g.get("home") and classes.get("home_classification") in allowed:
                eligible.add(g["home"])
            if g.get("away") and classes.get("away_classification") in allowed:
                eligible.add(g["away"])
        return frozenset(eligible)

    def _fetch_full_season_games(self) -> List[Dict[str, Any]]:
        """Return the current season's regular-season games for the selected
        divisions as match dicts for the points-based simulator. One CFBD
        /games call covers the whole season; cached per source instance
        in the base class.

        THE SIMULATED UNIVERSE MUST MATCH THE EMITTED UNIVERSE. This uses
        the SAME division filter as _fetch_games, and that is load-bearing
        rather than tidiness: a team absent from this population has no
        estimated strength and no win-count band, so every game it plays
        scores exactly 0.00 importance while still paying the full ~7s
        simulation cost. Emitting a division here that is filtered out of
        fetch_upcoming (or the reverse) silently reintroduces that waste.

        Measured 2026-08-29 against the live 2026 season: CFBD returns
        3676 rows, of which 888 involve an FBS team and 1608 involve FBS
        or FCS. FBS-vs-FCS games are kept under both settings because
        they count toward the FBS team's win total.
        """
        if not self.api_key:
            return []
        raw = self._fetch_raw_season(self._season())
        out: List[Dict[str, Any]] = []
        for g in raw:
            if not self._in_selected_divisions(g):
                continue
            home = g.get("homeTeam") or g.get("home_team")
            away = g.get("awayTeam") or g.get("away_team")
            if not home or not away:
                continue
            hp = g.get("homePoints")
            ap = g.get("awayPoints")
            completed = bool(g.get("completed"))
            out.append({
                "id": g.get("id"),
                "home": home,
                "away": away,
                "home_points": hp if completed else None,
                "away_points": ap if completed else None,
                "status": "FINISHED" if completed else "SCHEDULED",
                "start_time": parse_iso_utc(g.get("startDate")),
                # For `outcome_eligible_teams`, which reads the population.
                "extra": {"home_classification": g.get("homeClassification"),
                          "away_classification": g.get("awayClassification")},
            })
        return out


# ---------------------------------------------------------------------------
# College Football Playoff: the postseason half of the NCAAF league
# ---------------------------------------------------------------------------

# CFBD files CFP games under ?seasonType=postseason (verified live
# 2026-12-18: the CFP first round's Indiana @ BYU sits in the postseason
# feed with "College Football Playoff First Round Game" in `notes`), while
# NcaafSource's ?seasonType=regular never sees them — the Top Matchups slate
# carried zero CFB games through CFP week (JAKE-2341). This source is that
# missing half: the same CFBD key and the same enable_ncaaf toggle as
# NcaafSource, ONE extra seasonal question (#337: one cached postseason
# /games per day, never a per-week or per-round poll).
#
# STAGE-ONLY, following sources/english_cup.py's shape rather than a bracket
# simulator, for the reasons the issue names: scoring keys off the bracket
# ROUND and the SEEDS, not conference standings, and the win-count context
# LEAGUE_CONTEXTS["CFB"] carries would threshold playoff teams against
# regular-season win bands they have already banked. So
# `supports_importance` stays at the base default (False): the round's stage
# band in scoring.py is the importance signal, and the seeds ride in `extra`
# as context for naming and prose (naming.py has no seed token yet, so
# nothing reads them today — that is a naming follow-up, not a blocker).
#
# The rows must NOT enter NcaafSource._fetch_raw_season either: that payload
# is the win-count season population, and "the emitted universe and the
# simulated universe must be the same set" holds per source, not across the
# league. A playoff win is not a regular-season win, and this source
# simulates nothing, so its emitted set is its whole universe.

# The 12-team CFP's first round (four games, seeds 5-12 hosting 9-12) gets
# its own stage key: scoring.py's ROUND_OF_16 label ("Round of 16") is
# factually wrong for it. Its score (1.5, the ROUND_OF_16 band) lives in
# scoring.py's stage map; the display label in _TOURNAMENT_STAGE_LABELS.
STAGE_CFP_FIRST_ROUND = "CFP_FIRST_ROUND"

# CFBD's PlayoffRound wire values (cfbd.models.playoff_round.PlayoffRound)
# -> tournament_stage. The CFP's last three rounds reuse the shared knockout
# stages scoring.py already scores — the same move english_cup.py makes with
# QUARTER_FINALS / SEMI_FINALS / FINAL for the cups' shared rounds.
_CFP_ROUND_STAGES: Dict[str, str] = {
    "first_round": STAGE_CFP_FIRST_ROUND,
    "quarterfinal": "QUARTER_FINALS",
    "semifinal": "SEMI_FINALS",
    "championship": "FINAL",
}

# The notes-text fallback for rows whose `playoff.round` is not populated:
# CFBD's CFP notes read "College Football Playoff <round> Game" (the verified
# Indiana @ BYU row). Gated on the competition name so a bowl or other
# postseason row that merely mentions a round in its notes is never read as
# a CFP game; deepest round first so a note naming two rounds scores the
# later one. A row neither source recognises is dropped, never guessed at.
_CFP_NOTES_MARKER = re.compile(r"\bcollege football playoff\b|\bCFP\b", re.IGNORECASE)
_CFP_NOTES_STAGES: Tuple[Tuple[str, str], ...] = (
    ("championship", "FINAL"),
    ("title", "FINAL"),
    ("semifinal", "SEMI_FINALS"),
    ("quarterfinal", "QUARTER_FINALS"),
    ("first round", STAGE_CFP_FIRST_ROUND),
)


class NcaafPlayoffSource(SportSource):
    """The College Football Playoff via CFBD's postseason feed.

    Eleven games a season (12-team bracket: four first-round, four
    quarterfinal, two semifinal, one championship), December of the season's
    START year through the January after it — one ?year= covers the whole
    bracket. Everything CFP-shaped that is NOT a recognisable CFP round (a
    bowl CFBD files here, a reshaped note) is skipped with one log line, the
    english_cup unknown-slug shape.

    Ranks: the AP Top 25 is attached through the SAME /rankings question
    NcaafSource reads (the shared cache key makes it free), because this is
    the source that emits the season's biggest games and a ranked team's
    CFP tie without its rank would score no rank signal at all (the W171
    lesson, on the NCAAW tournament source). A failed poll RAISES
    (#283/#240: the label is held, never published unranked); a poll not
    published yet leaves the rows unranked rather than dropping the season's
    biggest games for a feed gap (the NCAAW `{}`-from-no-polls precedent).
    """

    # The AP Top 25 ranks the same FBS field the regular source's does
    # (#198); NcaafSource measures it at 138 programmes for 2026.
    rank_field_size = NcaafSource.rank_field_size

    @property
    def sport_prefix(self) -> str:
        # Reuses the regular season's prefix, as the NCAAW and NFL playoff
        # sources reuse theirs: logos, the matcher's prefix->sport map and
        # rivalries are keyed on it, and a CFP game IS a CFB game.
        return "CFB"

    @property
    def sport_label(self) -> str:
        # Follows the "NFL Playoffs" / "NCAA Women's Tournament" convention:
        # the competition's name, distinct from the regular season's label so
        # the guide can tell the two apart.
        return "College Football Playoff"

    def __init__(self, api_key: str, poll_name: str = "AP Top 25"):
        super().__init__()
        self.api_key = api_key
        self.poll_name = poll_name
        # One cached postseason answer per source instance (one refresh);
        # the on-disk cache in _college_data spans refreshes.
        self._postseason_cache: Optional[List[Dict[str, Any]]] = None
        self._season_memo: Optional[int] = None

    @staticmethod
    def _current_season_year() -> int:
        # The same CFBD START-year rule NcaafSource uses: the postseason
        # belongs to the season it follows, so the January championship is
        # still ?year=<the year the season started>.
        return _cfbd_season_year()

    def _season(self) -> int:
        """`_current_season_year()`, read ONCE per source, for the same
        reason NcaafSource._season does: the postseason read and the poll it
        ranks against must name the same season."""
        if getattr(self, "_season_memo", None) is None:
            self._season_memo = self._current_season_year()
        return self._season_memo

    def fetch_upcoming(self, days_ahead: int = 7) -> List[GameRow]:
        if not self.api_key:
            logger.warning("[ncaaf] no CFBD API key configured; returning []")
            return []

        season_year = self._season()
        games = self._fetch_postseason(season_year)

        now = datetime.now(timezone.utc)
        cutoff = now + timedelta(days=days_ahead)
        rows: List[GameRow] = []
        unknown: List[str] = []
        for g in games:
            start = parse_iso_utc(g.get("startDate"))
            if start is None:
                continue
            if not (now <= start <= cutoff):
                continue
            home = g.get("homeTeam") or g.get("home_team")
            away = g.get("awayTeam") or g.get("away_team")
            if not home or not away:
                continue
            stage = self._stage_for(g)
            if stage is None:
                # CFBD files anything postseason-shaped under this season
                # type. A game whose round cannot be identified has no stage
                # band to score and would land in the guide unlabelled;
                # english_cup drops the same shape. Collected for ONE log
                # line per fetch, not per game.
                unknown.append(str(g.get("notes") or g.get("id"))[:60])
                continue
            playoff = g.get("playoff") if isinstance(g.get("playoff"), dict) else {}
            rows.append(GameRow(
                sport_prefix=self.sport_prefix,
                sport_label=self.sport_label,
                home=home,
                away=away,
                # Attached below, and only when there is a game to rank
                # (base.attach_poll_ranks): asking the poll for nothing would
                # report an outage on a feed the offseason never reaches.
                rank_home=None,
                rank_away=None,
                start_time=start,
                venue=g.get("venue"),
                # No spread: the postseason /lines would be a SECOND seasonal
                # question against the same monthly budget (#337), and a CFP
                # row is scored on its round band and the rank gap anyway.
                spread=None,
                extra={
                    # FIRST in _MARKER_ID_KEYS, so the recording pipeline's
                    # cfbd_id target() resolves it like the regular season's;
                    # NOT a `<something>_game_id` key, so the match-identity
                    # contract does not bind (this source never reaches the
                    # simulator — the english_cup exemption's reasoning).
                    "cfbd_id": g.get("id"),
                    "week": g.get("week"),
                    # The importance signal: scoring.py's stage map bands it
                    # (FINAL 5.0 down to CFP_FIRST_ROUND 1.5).
                    "stage": stage,
                    "round_name": playoff.get("roundName"),
                    # The committee's bracket seeds — the CFP's own ordering,
                    # context for naming and prose. Scoring keys off the
                    # stage band, not these (naming.py has no seed token yet).
                    "seed_home": playoff.get("homeSeed"),
                    "seed_away": playoff.get("awaySeed"),
                    "season": g.get("season"),
                    "neutral": g.get("neutralSite", False),
                    "excitement_index": g.get("excitementIndex"),
                    # Playoff-only source (#243): the plugin counts whatever
                    # its stage, so a failed bracket fetch cannot demote the
                    # season's biggest games out of postseason rescues.
                    "postseason": True,
                    # NO fd_competition_code: the win-count context would
                    # threshold these teams against regular-season bands
                    # they have already banked. Stage-only is the point.
                },
            ))
        if unknown:
            logger.info(
                "[ncaaf] postseason: skipped %d game(s) whose round is not a "
                "recognised CFP round (ids/notes: %s)", len(unknown), unknown,
            )
        if not rows:
            return rows
        # A failed poll raises (RankingsUnavailable, #283): the refresh holds
        # the label rather than publish unranked. A poll not published yet
        # (None) leaves the rows unranked — a CFP tie is the season's biggest
        # game with or without the poll — the NCAAW no-polls-yet precedent.
        def _ranks() -> Dict[str, int]:
            ranks = self._fetch_rankings(season_year)
            if ranks is None:
                logger.info(
                    "[ncaaf] playoff: no %s published for %d; the CFP rows go "
                    "out unranked", self.poll_name, season_year,
                )
                return {}
            return ranks
        return attach_poll_ranks(rows, _ranks)

    def _stage_for(self, game: Dict[str, Any]) -> Optional[str]:
        """The tournament_stage for a postseason row, or None for a game that
        is not a recognisable CFP round.

        `playoff.round` (CFBD's PlayoffRound enum) is primary; the `notes`
        text is the fallback for rows where the enum is not populated — the
        verified CFP first-round row carried the round in its notes when this
        source was written, and whether CFBD populates the enum on every row
        is not something a test can pin. Both readers agree on the same four
        rounds, so a row either source recognises scores the same stage."""
        playoff = game.get("playoff")
        if isinstance(playoff, dict):
            stage = _CFP_ROUND_STAGES.get(str(playoff.get("round") or "").lower())
            if stage is not None:
                return stage
        notes = str(game.get("notes") or "")
        if _CFP_NOTES_MARKER.search(notes):
            lowered = notes.lower()
            for needle, stage in _CFP_NOTES_STAGES:
                if needle in lowered:
                    return stage
        return None

    def _fetch_postseason(self, year: int) -> List[Dict[str, Any]]:
        """CFBD's whole-postseason /games answer, cached per source instance.

        ONE question for the whole bracket (#337): ?seasonType=postseason
        answers every CFP game of the season in one call — the first round in
        December of the START year through the championship in January — so a
        long lookahead costs no extra calls against the monthly pool. DO NOT
        go back to one request per round or per week.

        The failure contract is NcaafSource._fetch_raw_season's: a failed
        read RAISES (an outage the refresh holds the label for, #240), never
        caches and never returns [] (#289: [] would read as "no games" and
        zero the season's stakes with nothing in the summary)."""
        if self._postseason_cache is not None:
            return self._postseason_cache
        try:
            answer = get_answer(
                CFBD_BASE, "/games", {"year": year, "seasonType": "postseason"},
                self.api_key, timeout=60, log_tag="ncaaf", check=require_rows,
            )
        except CollegeQuotaUnavailable:
            raise
        except Exception as e:
            logger.error("[ncaaf] postseason /games failed: %s", e)
            raise SeasonUnavailable(f"/games postseason failed: {e}") from e
        self._postseason_cache = answer.body
        return self._postseason_cache

    def _fetch_rankings(self, year: int) -> Optional[Dict[str, int]]:
        """{team: rank} for the latest snapshot, or None if no poll is
        published yet. The SAME question NcaafSource reads (same base, path
        and parameters), so the on-disk cache answers it for free when the
        regular source has already asked (#337). RAISES `RankingsUnavailable`
        when the request failed or answered unreadably (#283)."""
        try:
            data = get_json(
                CFBD_BASE, "/rankings", {"year": year}, self.api_key, timeout=15,
                log_tag="ncaaf", stale_for=POLL_STANDS_IN,
                check=lambda body: _ap_poll_ranks(body, self.poll_name),
            )
        except CollegeQuotaUnavailable:
            raise
        except Exception as e:
            logger.error(
                "[ncaaf] playoff /rankings request failed (%s); the CFP rows' "
                "previous games are held this refresh", e,
            )
            raise RankingsUnavailable(f"/rankings failed: {e}") from e
        return _ap_poll_ranks(data, self.poll_name, year=year)
