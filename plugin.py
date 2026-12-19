"""Dispatcharr Ranked Matchups plugin.

Pipeline:
  1) refresh        -> for each enabled sport source, fetch upcoming games + ranks,
                       compute interestingness score per game (transparent breakdown),
                       LLM-match each game to a Dispatcharr channel via EPG ProgramData,
                       write cache.json. No DB writes.
  2) apply          -> read cache, ensure target ChannelProfile exists, update its
                       membership to the cached channels, optionally rename channels
                       to "CFB 1v5: ...". Honors dry_run.
  3) auto_pipeline  -> refresh + apply.
  4) show_status    -> print cache contents with score breakdown.

Files:
  - cache.json:           last refresh result with per-game score breakdowns
  - llm_descriptions_cache.json: per-game LLM-rewritten prose, keyed by
                          marker + prompt hash. Only written when
                          llm_descriptions_enabled is on. Safe to delete to
                          force regen; structural state is unaffected.
  - cfbd_api_key:         CFBD/CBB-Data bearer token (chmod 600)
  - football_data_api_key: Football-Data.org token (chmod 600)
  - odds_api_key:         The Odds API token (chmod 600)
  - boxing_data_api_key:  Boxing Data API / RapidAPI key (chmod 600)
  - anthropic_api_key:    Claude key (chmod 600), needed for LLM EPG
                          matching, the optional narrative signal, OR the
                          optional LLM-rewritten EPG descriptions.
"""

from __future__ import annotations

import json
import logging
import math
import os
import re
import sys
import threading
import time
import types
import uuid
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:
    from zoneinfo import ZoneInfo
except ImportError:  # py < 3.9 fallback (won't hit on Dispatcharr's Python 3.13)
    ZoneInfo = None  # type: ignore

from ._util import (
    current_standings_table,
    group_advance_text,
    group_phase_text,
    group_results_lines,
    group_standings_lines,
    is_bottom_outcome,
    is_field_event,
    ordinal,
    parse_iso_utc,
    series_phase_text,
    series_record_text,
    series_result_lines,
    looks_seeded,
    stable_channel_number,
    write_json_atomic,
    CHANNEL_NUMBER_TIEBREAK_SLOTS,
    trusted_impact_narratives,
    allocate_compact_numbers,
    stable_hash_int,
)

# Eager-import tasks so the background-thread launchers and inflight Redis
# helpers are available before any action handler runs. tasks.py used to
# define Celery @shared_tasks but Dispatcharr's worker_ready -> discover_plugins
# wiring fires AFTER the worker's consumer freezes its task strategies dict,
# so plugin-defined Celery tasks are visible to inspect() but rejected by
# the consumer (see tasks.py docstring for the full diagnosis). The threads
# live in the uwsgi worker process and write progress to a Redis key the
# show_status action reads.
from . import tasks  # noqa: F401, E402
from . import storage  # noqa: E402
# Pure auto-record policy (#216); the ORM calls around it live in this file.
from . import recording as recording_policy  # noqa: E402
from . import merged_settings  # noqa: E402
from .merged_settings import league_enabled  # noqa: E402

PLUGIN_DIR = os.path.dirname(os.path.abspath(__file__))

# DO NOT derive PLUGIN_KEY from __package__. Dispatcharr's loader wraps every
# plugin in an internal namespace (_dispatcharr_plugin_<key>), so __package__
# resolves to that wrapper, not the folder name. The PluginConfig DB row, the
# REST URL slug, and the Plugins-page card are all keyed on the folder name
# (lowercased, spaces->underscores) per apps/plugins/loader.py. Use the same
# derivation here, or get_current_settings() silently returns {} and the
# scheduler thread idles forever with no error in the logs.
PLUGIN_KEY = storage.plugin_key()

logger = logging.getLogger(f"plugins.{PLUGIN_KEY}")

# Settings key read in two phases: refresh (matcher-side stacking, #108) and
# apply (English-first stream ordering, #111). A shared constant so the two
# reads and plugin.json can't drift apart. Other one-off settings stay inline.
_WIDEN_STREAM_POOL_SETTING = "widen_stream_pool"

# Ordered language preference for a matchup channel's stream stack (#206),
# e.g. "en, fr, es". REPLACED the #111 scheme where English-first ordering was
# reachable only by enabling `widen_stream_pool`, an unrelated setting: a German
# household could not ask for German, and an English one silently got
# quality-only ordering. widen_stream_pool now does only its pool-widening job.
#
# Blank means no language preference (quality-only within a provenance tier).
# The default is "en", so an install that never touches this gets English-first,
# which is the behaviour change #206 asked for.
_LANGUAGE_PREFS_SETTING = "language_preferences"
_LANGUAGE_PREFS_DEFAULT = "en"

# Provenance tiers (#206). A stream the user attached to a channel of their own
# outranks one reachable only through the global Path C stream-name sweep. See
# _stream_sort_key for why this leads within the eligible-language tier and
# _curated_stream_ids for the plugin-owned-channel trap it has to dodge.
_PROVENANCE_CURATED = 0
_PROVENANCE_UNCURATED = 1

# Per-ChannelGroup stream policy (#206), two comma-separated group-name lists.
# DELIBERATELY two settings and not one three-state list: demoting a group and
# removing it have materially different availability consequences, and folding
# them into one control makes "keep this as an emergency backup" unsayable.
#
# DO NOT infer these from group names. An earlier design classified all 346
# groups by language automatically; it was dropped because a group is a source
# taxonomy, not an audio-language guarantee (measured: "Sports | DE Sports"
# carries "Sky Sport Premier League", a German feed named entirely in English,
# and generic groups like "Sports | ESPN Unlimited" carry no signal at all).
# Group identity is a user-authored policy boundary; only the user knows it.
_FALLBACK_ONLY_GROUPS_SETTING = merged_settings.FALLBACK_ONLY_GROUPS_SETTING
_EXCLUDED_GROUPS_SETTING = merged_settings.EXCLUDED_GROUPS_SETTING

# Stream ordering preference. "quality" (default) keeps the historical
# quality-only ordering; "us_preferred" keeps quality primary but breaks ties
# toward US English broadcasts. The value strings are constants (not inline
# literals) so the runtime check and plugin.json can't drift apart silently;
# test_manifest_stream_priority_matches_code pins plugin.json to these.
_STREAM_PRIORITY_SETTING = "stream_priority"
_STREAM_PRIORITY_QUALITY = "quality"       # default: quality-only ordering
_STREAM_PRIORITY_US = "us_preferred"       # quality first, US breaks ties

# Favorites-only curation (Discord req: justinglock40 wanted USMNT-only World
# Cup, not all 48 countries, while keeping the full NFL/NCAA list incl.
# playoffs). A select, not two booleans, so the modes can't contradict each
# other ("both on" is meaningless). The value strings are constants (not inline
# literals) so the runtime read and plugin.json can't drift silently;
# test_manifest_favorites_only_matches_code pins plugin.json to these.
#   - off:        curate every enabled sport normally (historical behavior).
#   - strict:     keep ONLY games involving a Favorites team, across all sports.
#   - postseason: keep Favorites games AND any postseason/playoff game
#                 regardless of favorite (NFL playoffs, NCAA tournament, soccer
#                 knockout). Regular-season league play and WC/EURO GROUP_STAGE
#                 are still favorites-gated, so the all-countries WC group
#                 flood stays suppressed even in this mode.
_FAVORITES_ONLY_SETTING = "favorites_only"
_FAVORITES_ONLY_OFF = "off"                # default: no filtering
_FAVORITES_ONLY_STRICT = "strict"          # favorite-involved games only
_FAVORITES_ONLY_POSTSEASON = "postseason"  # favorites + any postseason game

# Which Dispatcharr Channel Profiles our virtual channels are visible in (#172).
#
# NOT to be confused with `channel_profile_name`, which despite its id is the
# ChannelGroup name (a legacy misnomer we cannot rename without dropping every
# existing install's saved value). THIS setting is the ChannelProfile one.
#
# Why the plugin has to do this at all: Dispatcharr creates
# ChannelProfileMembership rows in the API VIEW layer
# (apps/channels/api_views.py, ChannelViewSet.create), NOT in a model signal.
# A channel created straight through the ORM -- which is what a plugin does --
# gets no membership rows whatsoever, and the m3u/XC output filters a named
# profile on `channelprofilemembership__enabled=True`
# (apps/output/views.py:173), so our channels are invisible in EVERY named
# profile. They only show up under the unfiltered "All" view, which takes the
# `profile_name is None` branch and applies no membership filter at all.
# Verified against 0.27.1 and against a live instance: 24 plugin channels, 19
# profiles, 0 membership rows.
#
# Blank means ALL profiles, which mirrors what core itself does when a channel
# is created with `channel_profile_ids` omitted (bulk_create over every profile
# with enabled=True). So the out-of-the-box behavior matches a hand-created
# channel, and the setting exists to NARROW that.
_ENABLED_PROFILES_SETTING = merged_settings.ENABLED_PROFILES_SETTING


def _parse_name_list(raw: Any) -> List[str]:
    """A name-list setting as clean names: a multiselect list (0.34, #358) or
    the legacy comma-separated text.

    Shared by `enabled_channel_profiles` (ChannelProfile names), #206's
    `fallback_only_groups` / `excluded_groups` (ChannelGroup names) and
    `record_leagues`. One parser, `merged_settings.name_list`, rather than
    four: the settings differ in what the names MEAN, not in how they are
    stored, and a second copy would drift. Blank/None yields [], which every
    caller reads as "no restriction".
    """
    return merged_settings.name_list(raw)


def _curated_stream_ids() -> set:
    """Stream ids the USER has attached to a channel of their own (#206).

    This is the provenance signal behind _stream_sort_key's outermost key. It is
    read from the Channel<->Stream through-table rather than guessed from a
    stream's name, because it is a statement of intent the user already made:
    the #206 reporter said "I haven't added them as channels because they're
    just backups".

    THE TRAP, and it is self-reinforcing if you get it wrong: our OWN virtual
    matchup channels are ordinary Channel rows holding ordinary ChannelStream
    links, so a naive "attached to any channel" test counts them. Every apply
    would promote the streams the previous apply attached, so an uncurated feed
    would look curated from its second run onward and the error would compound
    forever. Measured on a live instance at the time of writing: 34 streams were
    attached ONLY to plugin-owned channels. Hence the _owned_tvg_id_q() exclude.

    DO NOT rewrite this as `Stream.objects.filter(channels__isnull=False)
    .exclude(...)`. `channels` is multi-valued, so the exclude would drop a
    stream that is attached to BOTH a real channel and one of ours (95 such
    streams on that same instance) -- exactly the streams that ARE curated. The
    through-table row is single-valued per (channel, stream) pair, which is what
    makes the exclude mean what it reads as.
    """
    from apps.channels.models import ChannelStream
    return set(
        ChannelStream.objects
        .exclude(_owned_tvg_id_q("channel__"))
        .values_list("stream_id", flat=True)
    )


def _streams_in_groups(group_names_cf: frozenset) -> set:
    """Stream ids whose ChannelGroup name is in `group_names_cf` (casefolded).

    Resolved to a flat ID SET, once per apply, rather than carrying group names
    down to the per-stream comparison. Two reasons, and the second is the one
    that matters:

    1. It is two queries instead of an N+1 over a pool that can hold thousands
       of streams (`.only(...)` on the stream queryset defers the group join).
    2. It lets the EXCLUSION run early enough. The apply must drop excluded
       streams BEFORE the pre-pass gives the game a plan (prep_by_marker), the
       plans being what seen_markers is built from (#288): a game given a plan
       and then skipped leaves an existing channel neither published nor reaped, and
       it then commits at the temporary parking number phase 0 gave it (measured
       live 2026-08-29: 22 channels stranded at 1400-1421). Working in ID sets
       makes the pre-pass able to ask "is every candidate stream excluded?"
       before it has built anything.

    Empty input returns an empty set without touching the DB, so an install
    with no policy pays nothing.
    """
    if not group_names_cf:
        return set()
    from apps.channels.models import ChannelGroup, Stream
    gids = [
        gid for gid, name in ChannelGroup.objects.values_list("id", "name")
        if (name or "").casefold() in group_names_cf
    ]
    if not gids:
        return set()
    return set(
        Stream.objects.filter(channel_group_id__in=gids).values_list("id", flat=True)
    )


def _group_policy(settings: Dict[str, Any]) -> Tuple[frozenset, frozenset]:
    """(fallback_only, excluded) ChannelGroup names, casefolded for matching.

    Casefolded because the user copies a group name out of the UI by eye and
    "de sports" vs "DE Sports" is not a decision worth failing on, matching how
    _select_profiles treats profile names.

    The two lists are enforced in different places and that is deliberate:
      - `excluded` must apply at CANDIDATE LOOKUP as well as at apply. If it
        only filtered at apply, the matcher could still choose an excluded
        stream as a game's primary, and the apply would then strip it and leave
        the matchup channel with no streams at all.
      - `fallback_only` is purely an ORDERING statement, so it applies at apply
        and nowhere else. A demoted stream must stay reachable; that is the
        whole difference between demoting a group and excluding it.
    """
    fallback = frozenset(
        n.casefold() for n in _parse_name_list(settings.get(_FALLBACK_ONLY_GROUPS_SETTING, ""))
    )
    excluded = frozenset(
        n.casefold() for n in _parse_name_list(settings.get(_EXCLUDED_GROUPS_SETTING, ""))
    )
    return fallback, excluded


def _select_profiles(available: List[str], requested: List[str]) -> Tuple[List[str], List[str]]:
    """Resolve requested profile names against the ones that exist.

    Returns (selected, unknown), both in the caller's order and spelled the way
    the DB spells them, so the caller can write memberships and report typos in
    the same pass. Matching is case-insensitive: the user is copying a name out
    of the UI by eye, and "sports" vs "Sports" is not a decision worth failing.

    An EMPTY `requested` means all profiles. That is the documented default and
    is deliberately different from "requested names that all turned out to be
    unknown", which selects nothing and reports every name -- silently falling
    back to all-profiles on a typo would push channels into profiles the user
    was actively trying to exclude.
    """
    if not requested:
        return list(available), []
    by_fold = {name.casefold(): name for name in available}
    selected: List[str] = []
    unknown: List[str] = []
    for name in requested:
        actual = by_fold.get(name.casefold())
        if actual is None:
            unknown.append(name)
        elif actual not in selected:
            selected.append(actual)
    return selected, unknown
# The modes that actually filter (everything except OFF / unrecognized).
_FAVORITES_ONLY_ACTIVE_MODES = frozenset({
    _FAVORITES_ONLY_STRICT, _FAVORITES_ONLY_POSTSEASON,
})

CACHE_PATH = storage.path("cache.json")
# Auto-record bookkeeping (#216): which recordings the plugin created, and
# tombstones for ones the user deleted so they are not re-created. A file, not
# the DB, because the tombstone must outlive the Recording row it describes.
RECORDING_STATE_PATH = storage.path("recordings_state.json")
# Planned stops of RUNNING recordings (#216 phase C). Written whole by apply
# under the scheduler lock, only ever READ by the live handoff timer, so the
# timer never races apply's writes. A separate file from the state on purpose.
RECORDING_STOPS_PATH = storage.path("recording_stops.json")
# The floor KICKOFF numbering last used (#219), and the kickoff offset and
# number each channel published from it was numbered for (#278). Auto mode reads
# the floor back instead of re-deriving it from the user's lineup on every
# apply, which moved every published number whenever the top of that lineup
# changed. The record is what lets a channel nudged past its minute's block keep
# its number when a game below it leaves (see _place_kickoff_numbers). A file,
# not a setting: writing it into PluginConfig.settings would replace the user's
# "0 = auto" with a literal number in the settings form.
NUMBERING_STATE_PATH = storage.path("numbering_state.json")
# Sidecar cache for LLM-rewritten descriptions. Separate from cache.json so the
# main cache file stays purely deterministic (score, breakdown, score_notes
# unchanged) and the LLM cache can be safely deleted to force regen without
# losing scoring state.
LLM_DESCRIPTIONS_CACHE_PATH = storage.path("llm_descriptions_cache.json")
# Sidecar cache for SportsDB matchup-thumbnail URLs (marker -> url). Persists
# across runs so apply only HTTP-probes each marker once per _POSITIVE_TTL /
# _NEGATIVE_TTL window. Safe to delete to force re-resolution.
SPORTSDB_THUMB_CACHE_PATH = storage.path("sportsdb_thumb_cache.json")
# Same shape for the game-thumbs tier (#174). A SEPARATE file, not a shared one
# with a key prefix: ThumbCache.prune() drops every key that isn't a live marker,
# so two providers sharing a file would each prune the other's entries away.
GAMETHUMBS_CACHE_PATH = storage.path("gamethumbs_cache.json")
CFBD_KEY_PATH = storage.path("cfbd_api_key")
FD_KEY_PATH = storage.path("football_data_api_key")
ODDS_KEY_PATH = storage.path("odds_api_key")
ANTHROPIC_KEY_PATH = storage.path("anthropic_api_key")
BOXING_KEY_PATH = storage.path("boxing_data_api_key")
SPORTSDB_KEY_PATH = storage.path("sportsdb_api_key")
# Free public test tier. Patreon keys unlock higher rate limits per
# https://www.thesportsdb.com/api.php.
SPORTSDB_DEFAULT_KEY = "3"

# Window relative to game start in which the EPG should show the game.
# DEFAULT is calibrated for NCAAF / NFL where broadcasters air long
# pre-game shows + 4h covers overtime. Soccer wants a TIGHTER match
# window so the matcher doesn't false-positive on pre-game wrap-up
# programs that share both team names. See #4.
EPG_PRE_MIN = 30      # 30 min before game starts (default; matches NCAAF / NFL pre-show + OT)
EPG_POST_HOURS = 4    # 4 hours after game starts (default; covers OT)

# Per-sport match-window override (used by _build_epg_lookup to constrain
# the regex pre-filter's time bucket). See #4. It is NOT only match recall:
# _game_end_utc dates a game's end with the post window, so it also sets when
# the reaper may remove the channel and, through _live_window's min() with
# EPG_POST_HOURS, where the Live EPG block and the auto-record window end.
#
# Soccer. A 90-minute match with stoppage and a 15-minute half time is over
# about 1 h 55 m after kickoff, so 5 min pre + 2.5 h post covers the broadcast
# without sweeping in the preview shows from earlier in the day (#4).
#
# A tie that can go to extra time and penalties cannot fit 2.5 h: 90 +
# stoppage + 15 half time + 5 break + 30 extra time + stoppage + a shootout
# ends about 2 h 45 m after kickoff (#257). Such a game gets
# _SOCCER_KNOCKOUT_POST_HOURS instead, keeping the tight 5-minute PRE window,
# which is the part that guards recall. DO NOT shorten it below 2 h 45 m: the
# post window dates the game's end, so a short one ends the Live block and the
# auto-record before the shootout, and with a small
# remove_finished_after_minutes the reaper deletes the channel during it.
#
# Which games: a soccer prefix whose games include knockouts gets the long
# window per GAME, from the row itself: _is_postseason_extra, the same rule the
# favorites-only gate uses, which reads a postseason `extra["stage"]` (WC /
# EURO / UCL rounds, MLS Cup rounds, the College Cup) or, for the ESPN sources
# that carry no stage (NWSL, Liga MX), a playoff `season_slug`. DO NOT key it
# on the prefix for those: WC, EURO, UCL, MLS, NWSL and Liga MX are mostly
# group or league games, which keep 2.5 h.
#
# The English cups (EFLCUP, FACUP) need no entry of their own: every row
# sources/english_cup.py emits carries a cup round (CUP_R1 .. FINAL), which
# _is_postseason_extra reads as a knockout, and a fixture whose round it cannot
# map is skipped, never emitted stage-less.
#
# A prefix in _SOCCER_EVERY_GAME_LONG_WINDOW gets the long window for EVERY
# game, because its rows cannot tell a game that may need extra time from one
# that cannot. NCAA soccer's regular-season source also carries the conference
# tournaments, which go to two overtimes and penalties, with nothing on the
# ESPN event to tell them apart: measured 2026-10-11, October 2025 games were
# all "FT" while November's carried "AET", "AGT" and "FT-Pens" under the same
# season slug, `altGameNote` and empty `notes`. (The College Cup rows carry a
# stage and would get the long window anyway.) Friendlies (FRIENDLY,
# FRIENDLYW, CLUBFRIENDLY) never play extra time, so they are plain
# league-window soccer.
#
# Every member must be a sport_prefix a source emits; tests/
# test_mapped_prefixes.py fails on a dead one (#183), and fails on a soccer
# prefix a source emits that is missing here (#257: NCAAMSOC/NCAAWSOC, the
# English cups and the friendlies all fell back to the 4 h gridiron window).
_SOCCER_KNOCKOUT_POST_HOURS = 3.0
_SOCCER_EVERY_GAME_LONG_WINDOW = frozenset({"NCAAMSOC", "NCAAWSOC"})
_SOCCER_PREFIXES = frozenset({
    "EPL", "EFL", "UCL",
    "BL1", "LaLiga", "SerieA", "Ligue1",
    "Eredivisie", "PrimeiraLiga", "BSA",
    "WC", "EURO",
    "MLS", "NWSL", "LigaMX",
    "EFLCUP", "FACUP",
    "FRIENDLY", "FRIENDLYW", "CLUBFRIENDLY",
}) | _SOCCER_EVERY_GAME_LONG_WINDOW
_MATCH_WINDOW_OVERRIDE_PRE_MIN: Dict[str, int] = {p: 5 for p in _SOCCER_PREFIXES}
_MATCH_WINDOW_OVERRIDE_POST_HOURS: Dict[str, float] = {
    p: (_SOCCER_KNOCKOUT_POST_HOURS if p in _SOCCER_EVERY_GAME_LONG_WINDOW else 2.5)
    for p in _SOCCER_PREFIXES
}

# Boxing (BOX) gets a WIDE window, the opposite of soccer's tight one. The
# Boxing Data API's start times are unreliable: some cards are date-only and
# come back as T00:00:00, and the feed's datetimes are naive (no offset, so
# parse_iso_utc assumes UTC), which can place a card up to a day off the actual
# broadcast slot. A boxing card is a rare, name-unique field event, so the
# event-name keyword filter (not the clock) is the real discriminator; a wide
# +/- ~1 day window absorbs the time error without inviting false positives.
_MATCH_WINDOW_OVERRIDE_PRE_MIN["BOX"] = 12 * 60   # 12h before
_MATCH_WINDOW_OVERRIDE_POST_HOURS["BOX"] = 24.0   # 24h after


def _epg_match_window(
    sport_prefix: Optional[str], extra: Optional[Dict[str, Any]] = None,
) -> Tuple[int, float]:
    """Returns (pre_min, post_hours) for one game's EPG match window.

    Defaults to the NCAAF/NFL-tuned (30, 4); soccer gets (5, 2.5), or
    (5, _SOCCER_KNOCKOUT_POST_HOURS) for a knockout (`extra` is the game's
    `extra` dict, read by _is_postseason_extra) or a prefix in
    _SOCCER_EVERY_GAME_LONG_WINDOW; unknown prefixes fall back to the
    default. See #4 and #257.
    """
    prefix = sport_prefix or ""
    pre = _MATCH_WINDOW_OVERRIDE_PRE_MIN.get(prefix, EPG_PRE_MIN)
    post = _MATCH_WINDOW_OVERRIDE_POST_HOURS.get(prefix, float(EPG_POST_HOURS))
    if prefix in _SOCCER_PREFIXES and _is_postseason_extra(extra):
        post = _SOCCER_KNOCKOUT_POST_HOURS
    return pre, post


# Marker we put in tvg_id of cloned channels so we can find/clean them up later
# without needing a custom_properties field on the Channel model.
TVG_ID_PREFIX = "ranked_matchups:"

# Legacy tvg_id values earlier versions of this plugin wrote. The rename
# cleanup pass needs these to recognize leftover EPGData rows on a renamed-from
# EPGSource: a TVG_ID_PREFIX-only check misses sources whose only remaining
# rows are legacy-shaped, leaving the orphan visible in the UI with
# status='error' forever after a target-group rename.
# Add to this tuple when the tvg_id scheme changes; never remove an entry.
_OWNED_TVG_ID_LEGACY_MARKERS: tuple = ("dummy_top_matchups",)


def _owned_tvg_id_q(field_prefix: str = ""):
    """Q matching every tvg_id this plugin has ever written. Used to identify
    rows we own across both the current TVG_ID_PREFIX scheme and any legacy
    markers from earlier plugin versions, so cleanup on group rename is
    complete instead of partial.

    field_prefix: Django ORM lookup path prefix for joined queries. Empty
    when filtering EPGData/Channel directly. Use 'epgs__' from EPGSource,
    'channels__' from ChannelGroup, etc.
    """
    from django.db.models import Q
    return (
        Q(**{f"{field_prefix}tvg_id__startswith": TVG_ID_PREFIX})
        | Q(**{f"{field_prefix}tvg_id__in": _OWNED_TVG_ID_LEGACY_MARKERS})
    )


def _never_fetches_q():
    """Q matching an EPGSource that fetches nothing: blank url AND file_path,
    and not Schedules Direct (which fetches with credentials and leaves both
    blank). Every source this plugin creates is one (step 2 of _action_apply
    sets neither, type EPG_SOURCE_TYPE, or "dummy" before that), so a source
    that does fetch is fed from somewhere else and is never ours to adopt,
    empty or delete, whatever markers its rows carry."""
    from django.db.models import Q
    return (
        (Q(url__isnull=True) | Q(url=""))
        & (Q(file_path__isnull=True) | Q(file_path=""))
        & ~Q(source_type="schedules_direct")
    )


def _reverse_foreign_keys(model) -> List[Any]:
    """Every foreign key elsewhere that points at `model`, HIDDEN ones
    included: ChannelOverride's (epg_data, channel_group) are related_name="+",
    and _meta.related_objects leaves hidden relations out. Whatever
    Dispatcharr adds later is found the same way."""
    from django.db import models as dj_models
    return [
        rel for rel in model._meta.get_fields(include_hidden=True)
        if rel.auto_created and not rel.concrete and rel.one_to_many
        and isinstance(rel.field, dj_models.ForeignKey)
    ]


def _group_is_referenced(group) -> bool:
    """True while anything still points at `group`: a channel, a stream, an
    M3U account's settings for it (ChannelGroupM3UAccount, CASCADE: deleting
    the group deletes them), a channel override (SET_NULL), or whatever
    Dispatcharr adds. A group is deleted only when this is False."""
    from apps.channels.models import ChannelGroup
    return any(
        rel.related_model._base_manager.filter(**{rel.field.name: group}).exists()
        for rel in _reverse_foreign_keys(ChannelGroup)
    )


def _move_owned_epg_rows(old_src, new_src) -> int:
    """Move the guide entries we own from `old_src` (a source named after a
    previous live-group name) onto `new_src`, so every channel pointing at one
    keeps its guide. Returns how many rows ended up on `new_src`.

    DO NOT replace this with `old_src.delete()` or a delete of our rows. That
    CASCADEs their ProgramData, and a channel the write loop does not visit
    this apply (kept for an active recording, #146) is never given a new
    entry, so its guide went blank for the rest of the recording (#263).
    Moving the row is also what lets the normal cleanup finish the job: the
    write loop reuses a moved row for a game still on the slate, the stale reap
    deletes it with its channel once the recording ends, and the orphan sweep
    takes any row nothing points at.

    `unique_together = (tvg_id, epg_source)`: the new source can already hold a
    row for a marker (renamed away and back, or a second stale source carrying
    the same marker). The new source's row keeps its id, so nothing pointing
    at it is cut off: every foreign key to the old row (Channel.epg_data,
    ChannelOverride.epg_data, whatever else Dispatcharr adds) is repointed to
    it and the emptied old row is deleted. Whose PROGRAMMES (and entry name)
    survive depends on which row one of OUR channels shows: the destination
    keeps its own only when an owned channel points at it and none points at
    the old row (a stale old source processed after the live one, which has
    already moved its row there). Otherwise the old row's replace them, since
    the old row is what the group that was live until this apply wrote.

    Every repoint here is a queryset .update(), which skips signals, Channel's
    destructive post_save among them (see the signal note at the step 4 attach).
    """
    from apps.channels.models import Channel
    from apps.epg.models import EPGData, ProgramData

    ours = EPGData.objects.filter(_owned_tvg_id_q(), epg_source=old_src)
    clashes = dict(
        EPGData.objects.filter(
            epg_source=new_src, tvg_id__in=list(ours.values_list("tvg_id", flat=True)),
        ).values_list("tvg_id", "id")
    )
    if clashes:
        pointers = _reverse_foreign_keys(EPGData)
        pairs = list(
            ours.filter(tvg_id__in=list(clashes)).values_list("id", "tvg_id", "name")
        )
        shown = set(
            Channel.objects.filter(
                _owned_tvg_id_q(),
                epg_data_id__in=[i for i, _t, _n in pairs] + list(clashes.values()),
            ).values_list("epg_data_id", flat=True)
        )
        for old_id, tvg_id, old_name in pairs:
            new_id = clashes[tvg_id]
            keep_destination = new_id in shown and old_id not in shown
            if not keep_destination:
                # The entry's name goes with its programmes: the write loop
                # never renames a row it does not visit (an off-slate channel).
                ProgramData.objects.filter(epg_id=new_id).delete()
                EPGData.objects.filter(id=new_id).update(name=old_name)
            for rel in pointers:
                if keep_destination and rel.related_model is ProgramData:
                    continue  # the old row's programmes go with it below
                rel.related_model._base_manager.filter(
                    **{rel.field.name: old_id}
                ).update(**{rel.field.name: new_id})
            EPGData.objects.filter(id=old_id).delete()
    return len(clashes) + EPGData.objects.filter(
        _owned_tvg_id_q(), epg_source=old_src,
    ).update(epg_source=new_src)


# ---------- DVR recording preservation (#146) ----------
#
# A completed DVR recording is FK'd to the matchups game channel it was made on
# (apps/channels/models.py: Recording.channel, on_delete=CASCADE). Every apply
# reaps stale (past-game) virtual channels, so without intervention deleting the
# game channel CASCADE-deletes the recording row, orphaning the .mkv on disk and
# making it vanish from the DVR tab. To preserve recordings we re-home them onto
# a persistent archive channel (in a separate, user-named group) BEFORE reaping
# the game channel, and never reap a channel whose recording is still active.

# Default name for the archive group; overridable via the recordings_group_name
# setting. The group is created lazily (only when a recording needs preserving)
# and removed again once it holds no recordings.
DEFAULT_RECORDINGS_GROUP = "Matchups Recordings"

# Group name this plugin creates when the user has not set channel_profile_name.
# A literal so the rename-cleanup allowlist and the settings default cannot drift.
DEFAULT_GROUP_NAME = "Top Matchups"

# What every surface says when dry_run swallowed an apply (#170).
#
# dry_run DEFAULTS TO TRUE, so this is the state every fresh install starts in,
# and the failure it produces is silent: apply's no-group branch returns before
# it logs anything, and "Refresh + apply now" is async, so the "[dry] Would
# create..." message is discarded by the daemon thread and never reaches a
# toast. A new user sees a clean log ending in `complete: status=ok` and no
# group. DO NOT drop this from any of its three call sites (apply's early
# return, apply's summary, show_status) without leaving the user another way to
# learn why nothing was written. Tense-neutral on purpose so one string works
# for "would have done" and "will do" alike.
DRY_RUN_NOTICE = (
    "'Dry run on Apply' is ON, so Apply writes nothing. Untick it in this "
    "plugin's settings to create the group and channels."
)


def _dry_run_enabled(settings: Optional[Dict[str, Any]]) -> bool:
    """Whether the next apply is a no-op rehearsal.

    ONE reader for this setting. apply decides whether to write from it and
    show_status tells the user what apply will do, so a private copy of the
    `.get("dry_run", True)` default in either place is a copy that can drift
    into show_status reporting the opposite of what apply is about to do. The
    default is True and MUST match the manifest field default; that pairing is
    pinned by tests/test_dry_run_visibility.py.
    """
    return bool((settings or {}).get("dry_run", True))


def _dry_run_report(message: str, dry_run: bool) -> str:
    """Apply's outgoing message, with the dry-run notice appended AND logged
    when dry_run is on.

    Both apply exits (the no-group early return and the end-of-run summary)
    need the same pair of side effects, so they share one helper rather than
    each open-coding "append the constant, then log the constant" and drifting.

    The log is not redundant with the return value: under auto_pipeline the
    return value is discarded by the background thread, so for the user who
    clicked "Refresh + apply now" the log line is the only place this appears.
    """
    if not dry_run:
        return message
    logger.info("[ranked_matchups] apply: %s", DRY_RUN_NOTICE)
    return f"{message} {DRY_RUN_NOTICE}"

# Group names the rename-cleanup sweep is allowed to DELETE once empty, beyond
# the currently-configured names (which the caller adds).
#
# This is an exact, case-insensitive allowlist and it replaced a substring test
# (`any(s in name.lower() for s in ("matchup", "top"))`). That heuristic also
# matched "Rooftop Cams", "Stop Motion", "Laptop", "Topical", and "Utopia": a
# user who dragged one matchup channel into their OWN group named like that had
# it deleted on the next apply, because the sweep migrates our channel out and
# then sees an empty group with a matching name. Deleting a row we did not
# create is the one thing the provenance rules here exist to prevent, and every
# other delete in this file gates on _owned_tvg_id_q().
#
# DO NOT widen this back to a substring match. The deliberate cost of exact
# matching is that a custom-to-custom rename ("Sports A" -> "Sports B") leaves
# the old empty group behind for the user to remove; that is the safe direction,
# and it is logged rather than silent. See #157.
_DELETABLE_LEGACY_GROUP_NAMES: tuple = (DEFAULT_GROUP_NAME, DEFAULT_RECORDINGS_GROUP)


def _deletable_group_names_for(group_name: str, recordings_group_name: str) -> set:
    """Names the rename-cleanup sweep may DELETE once empty, normalized for
    case-insensitive comparison.

    The plugin's own defaults plus whatever the user has currently configured (a
    configured name is one WE create, so reclaiming it after a rename is
    legitimate). A real function rather than an inline set comprehension so the
    tests exercise THIS logic instead of a copy of it: an earlier version lived
    inline in _action_apply and the behavioral tests mirrored it, which meant
    reverting the call site did not fail a single behavioral test.
    """
    return {
        n.strip().lower()
        for n in (*_DELETABLE_LEGACY_GROUP_NAMES, group_name, recordings_group_name)
        if n and str(n).strip()
    }

# Stable tvg_id for the single archive channel. Lives under TVG_ID_PREFIX so it
# reads as "ours" and is therefore excluded from the matcher (it must never be
# matched to a game) and from the highest-real-channel scan. It is NOT a game
# marker, so it is never in seen_markers, and _movable_owned_q keeps it out of
# existing_virtuals and out of "ours" in numbering wherever it sits.
ARCHIVE_TVG_ID = TVG_ID_PREFIX + "recordings_archive"

# Starting channel number for the single archive channel. It MUST be non-None:
# Dispatcharr's Xtream Codes EPG/stream-list generator (apps/output/epg.py) does
# an unconditional channel_num_map[channel.id] for XC clients, and that map only
# contains channels whose effective_channel_number is not None. A null-numbered
# channel therefore raises KeyError mid-stream and TRUNCATES the entire XC feed
# (every televizo/XC client sees "no playlist"/"update failed"), not just this one
# channel. DO NOT set the archive channel's number back to None.
#
# _PER_GROUP_NUMBER_NOTE. Dispatcharr has NO database constraint on
# (channel_group, channel_number). Measured against Postgres on 2026-10-11
# (Dispatcharr 0.32.0): the channel table's only unique constraints are id and
# uuid, and no migration adds one. Per-group uniqueness is enforced only by
# Channel.clean(), which queryset .update() and a plain save() never call, so a
# duplicate number is written silently rather than failing the apply. DO NOT
# relax the plugin's own distinctness rules on the strength of that: a
# duplicate still binds the guide arbitrarily (every output keys on the bare
# number) and the UI's clean() then refuses to save either channel.
# The exact value is arbitrary: _ensure_archive_channel takes the first free
# number at/above this within the recordings group (via _first_free_number), so it
# never duplicates a number in that group even if the user points
# recordings_group_name at an already-populated group (Dispatcharr checks
# per-group uniqueness only in Channel.clean(), which a plain save() skips, so
# nothing would refuse the duplicate; see _PER_GROUP_NUMBER_NOTE). Staying out of
# the highest-real-channel scan is handled by the ranked_matchups: tvg_id prefix
# via _owned_tvg_id_q (see _resolve_virtual_base), NOT by the number.
_ARCHIVE_CHANNEL_NUMBER = 9999

# The in-progress value Dispatcharr writes to Recording.custom_properties["status"]
# while a recording is capturing (apps/channels/tasks.py sets it to "recording"
# at start and "completed"/"stopped" at end). We only ever need to recognize the
# in-progress state, to avoid reaping a channel mid-recording. Named here so the
# external contract is documented in one place rather than as a bare literal.
_DVR_STATUS_RECORDING = "recording"


def _recording_is_active(rec, now) -> bool:
    """True when a recording must NOT be stranded by reaping its channel: it is
    in progress, or scheduled/running with an end_time still in the future.

    Pure: `rec` only needs `.custom_properties` (dict or None) and `.end_time`
    (aware datetime or None). Kept ORM-free so it is unit-testable without a
    Django DB (mirrors the offline-policy pattern used elsewhere in this plugin).
    """
    cp = getattr(rec, "custom_properties", None) or {}
    if cp.get("status") == _DVR_STATUS_RECORDING:
        return True
    end = getattr(rec, "end_time", None)
    return end is not None and end > now


def _partition_stale_for_recordings(stale, recs_by_channel, now, archive_enabled,
                                    keep_ids=frozenset()):
    """Decide, for stale (past-game) channels, which are safe to reap and which
    recordings to re-home first. Pure policy, no ORM.

    stale: iterable of channel-likes with `.id`.
    recs_by_channel: {channel_id: [recording-likes]} (see _recording_is_active).
    now: aware datetime.
    archive_enabled: whether re-homing is available (False when the archive
        group name clashes with the live group, so recordings cannot be moved).
    keep_ids: channel ids kept whatever their recordings: kept by their guide
        while the cache cannot vouch for the slate (#264, _kept_by_guide).
        Kept, not re-homed, so their recordings stay where they are.

    Returns (reapable, kept, rehome_rec_ids):
      reapable        channels safe to delete (no recordings, or all done and
                      re-homable).
      kept            channels to leave in place this cycle (active recording,
                      or recordings present but archive disabled so reaping
                      would destroy them, or in `keep_ids`). Reconciles next
                      cycle.
      rehome_rec_ids  recording ids on reapable channels to move to the archive.
    """
    reapable, kept, rehome_rec_ids = [], [], []
    for ch in stale:
        if ch.id in keep_ids:
            kept.append(ch)
            continue
        recs = recs_by_channel.get(ch.id, [])
        if not recs:
            reapable.append(ch)
            continue
        if any(_recording_is_active(r, now) for r in recs):
            kept.append(ch)
            continue
        if not archive_enabled:
            # No place to preserve them: keep the channel rather than CASCADE
            # the recordings away.
            kept.append(ch)
            continue
        rehome_rec_ids.extend(r.id for r in recs)
        reapable.append(ch)
    return reapable, kept, rehome_rec_ids


def _unwritten_channels(existing_virtuals: Dict[str, Any], seen_markers) -> List[Any]:
    """Our channels whose game the write loop will not write this apply: the
    stale set. The ONE definition, used by the reap and by the numbers held
    back for the channels it keeps (#286). DO NOT hold numbers back from any
    other set: they were once taken only from the games that had left the
    slate, while the reap also keeps in-slate games the write loop skips, and
    a kept recording channel lost its number to a new game."""
    return [ch for marker, ch in existing_virtuals.items() if marker not in seen_markers]


def _numbers_held_for_recordings(stale, archive_enabled, keep_ids=frozenset(),
                                 cancelling=frozenset()) -> set:
    """Channel numbers of stale channels this apply will KEEP, for a recording
    or because they are in `keep_ids` (kept by their guide, #264).

    Same policy as the reap step (_partition_stale_for_recordings), evaluated
    before numbering (which runs after apply's pre-pass, over every channel the
    write loop will not write, #286) so a new game is never handed a number a
    kept channel is about to be restored to. `cancelling` is the recordings
    this apply's auto-record cancelled (_AutoRecord.cancelled_ids): already
    deleted on a real run, and on a dry run the reap leaves them out too, so
    they keep nothing here either.
    Fractional numbers are floored like every other reservation (Xtream Codes
    floors them)."""
    candidates = [ch for ch in stale if ch.channel_number is not None]
    if not candidates:
        return set()
    from apps.channels.models import Recording

    recs_by_channel: Dict[int, list] = {}
    for r in Recording.objects.filter(channel_id__in=[c.id for c in candidates]):
        if r.id not in cancelling:
            recs_by_channel.setdefault(r.channel_id, []).append(r)
    _reapable, kept, _rehome = _partition_stale_for_recordings(
        candidates, recs_by_channel, datetime.now(timezone.utc), archive_enabled,
        keep_ids,
    )
    return {int(ch.channel_number) for ch in kept}



def _guide_shows_on_air(programmes, now: datetime) -> bool:
    """Whether a channel's published guide says its game is on air: a Live or
    Past entry (see _build_program_title) is current. The Upcoming entry does
    not count, because it runs from the apply that wrote it to the start of
    the live window. Pure: `programmes` is `(start, end, title)` tuples."""
    for start, end, title in programmes:
        if start is not None and end is not None and start <= now < end:
            if not _is_upcoming_title(title):
                return True
    return False


def _kept_by_guide(stamp: Optional[Dict[str, Any]], programmes, now: datetime) -> bool:
    """Apply's fallback for a stale channel on a slate the cache cannot vouch
    for (#264): keep it while its own guide says it may still be wanted.

    - On air (a current Live or Past entry): always. It may be a live game
      the refresh had no row for, and the reap would delete it mid-game.
    - Not yet ended, for a channel with NO stamp: the refresh could not judge
      it at all (published before apply stamped rows, so its game may belong
      to a source that is failing right now, which #240 holds). It goes once
      its guide runs out, which is no later than the reap deadline
      (_compute_past_slot_end).

    DO NOT keep a STAMPED channel that is not on air: the refresh had its row
    and dropped it on purpose (a healthy source no longer lists a game that
    has not started, or the cap). Keeping it would freeze those games until
    they end, and the unvouched state (which lasts while anything is kept)
    with them; unstamped channels are a finite set left from before the
    stamp, so their keep is bounded. Pure: `programmes` is `(start, end,
    title)` tuples of the entries that have not ended."""
    if _guide_shows_on_air(programmes, now):
        return True
    return stamp is None and any(end is not None and end > now for _s, end, _t in programmes)


def _published_guide(channels, now: datetime) -> Dict[int, Tuple[Optional[Dict[str, Any]], list]]:
    """What apply published for each channel, read back from the guide (#264):
    `{channel id: (stamped row or None, [(start, end, title) not yet ended])}`.

    Only entries apply wrote FOR THAT CHANNEL count (ProgramData.tvg_id equal
    to the channel's marker): a channel a user pointed at an ordinary EPG feed
    must not read that feed's programmes as its own game on air. A stamp
    counts only when its row builds the channel's own marker, which also
    rejects one left on an entry a re-keyed channel no longer owns. Read-only."""
    out: Dict[int, Tuple[Optional[Dict[str, Any]], list]] = {ch.id: (None, []) for ch in channels}
    by_epg = {ch.epg_data_id: ch for ch in channels if getattr(ch, "epg_data_id", None)}
    if not by_epg:
        return out
    from apps.epg.models import ProgramData
    for epg_id, tvg_id, start, end, title, props in (
        ProgramData.objects
        .filter(epg_id__in=list(by_epg), tvg_id__startswith=TVG_ID_PREFIX)
        .values_list("epg_id", "tvg_id", "start_time", "end_time", "title", "custom_properties")
    ):
        ch = by_epg[epg_id]
        if tvg_id != ch.tvg_id:
            continue
        stamp, progs = out[ch.id]
        row = (props or {}).get(_PUBLISHED_ROW_KEY) if isinstance(props, dict) else None
        if isinstance(row, dict) and _build_marker_key(row) == ch.tvg_id:
            stamp = row
        if end is not None and end > now:
            progs = progs + [(start, end, title)]
        out[ch.id] = (stamp, progs)
    return out


def _owned_published_channels():
    """Every channel we own, in all groups: a group rename migrates them on
    the next apply, so they are on air meanwhile. The recordings archive is
    among them and harmless: apply writes it no guide entries, so it carries
    no stamp and nothing _kept_by_guide could keep."""
    from apps.channels.models import Channel
    return list(Channel.objects.filter(_owned_tvg_id_q()))


def _guide_kept_ids(channels, now: datetime) -> set:
    """Ids of `channels` apply's fallback keeps (_kept_by_guide)."""
    return {
        cid for cid, (stamp, progs) in _published_guide(channels, now).items()
        if _kept_by_guide(stamp, progs, now)
    }


# ---------- Auto-record (#216) ----------
#
# The policy lives in recording.py (pure, unit-tested). These functions are the
# ORM around it: read the recordings, plan, write, and report. Recording rows
# are written with .create() / FULL .save() ON PURPOSE, the opposite of the
# Channel.epg_data rule: apps/channels/signals.py pre_save revokes the old
# capture task when start/end/channel change and post_save schedules a new one,
# which is exactly the behaviour wanted. DO NOT switch these writes to a
# queryset .update() (skips both signals, the old task keeps firing at the old
# time) or to save(update_fields=[...]) limited to custom_properties / task_id /
# end_time (post_save returns early, so the revoked task is never replaced and
# the recording silently never fires).

RECORDING_POST_ROLL_SETTING = "recording_post_roll_minutes"
RECORD_RANKED_SETTING = "record_ranked_games"
RECORD_LEAGUES_SETTING = merged_settings.RECORD_LEAGUES_SETTING
RECORDING_PREFERENCE_SETTING = "recording_preference"
RECORDING_SLOTS_SETTING = "recording_slots"
RECORDING_RESERVE_SETTING = "recording_stream_reserve"
DEFAULT_RECORDING_POST_ROLL_MINUTES = 120


def _int_setting(settings: Dict[str, Any], key: str, default: int) -> int:
    try:
        return int(float(settings.get(key, default)))
    except (TypeError, ValueError, OverflowError):  # Overflow: "inf", 10**400
        return default


def _float_setting(settings: Dict[str, Any], key: str, default: float) -> float:
    """A number setting that cannot raise. The UI field is numeric, but a
    value saved through the API (or a cleared field) can be a string, None or
    not finite, and apply reads it AFTER the group-rename cleanup has committed, so a raise
    there failed the action with the database half-changed."""
    try:
        value = float(settings.get(key, default))
    except (TypeError, ValueError, OverflowError):  # Overflow: an int past 1e308
        return default
    # "nan" / "inf" / "1e400" parse, but compare false (or true) against every
    # score, which silently turns the setting off or on rather than failing.
    return value if math.isfinite(value) else default


class _AutoRecord:
    """Per-apply auto-record context: the plan plus what the writes did."""

    def __init__(self):
        self.enabled = False
        self.plan = recording_policy.Plan(slots=None)
        self.ours: Dict[str, Any] = {}
        self.state: Dict[str, Dict[str, Any]] = {"created": {}, "tombstones": {}}
        self.new_tombstones: List[str] = []
        self.created = self.updated = self.cancelled = 0
        # Recordings _autorecord_cancel removes (or, on a dry run, would), so
        # the dry-run reap can leave them out of its keep check as the real
        # reap does by running after the delete.
        self.cancelled_ids: set = set()
        self.failed: List[str] = []
        self.names: Dict[str, str] = {}
        self.pregame_retries: set = set()
        self.slate: Optional[set] = None        # every marker in the cache (#224)
        self.reason_holds = None                # rec -> still wanted? (#224)
        self.meta: Dict[str, Tuple[Any, List[str], str, List[str]]] = {}  # marker -> (candidate, teams, league, [home, away])

    def will_record(self, marker: str) -> bool:
        return marker in self.plan.planned


def _rematch_recorded_teams(games: List[Dict[str, Any]], settings: Dict[str, Any]) -> None:
    """Re-derive each cached game's `recorded_matched` from the CURRENT setting.

    Refresh stores it in the cache, but apply must not trust that copy: a team
    added or removed since the last refresh would otherwise only take effect at
    the next refresh, hours later (#221). Same test refresh uses
    (scoring.match_favorites), so the two cannot disagree. A team whose games
    are not in the cache at all still needs a refresh to fetch them."""
    from .scoring import match_favorites
    teams = _parse_favorites(settings.get(RECORDED_TEAMS_SETTING, ""))
    for g in games:
        g["recorded_matched"] = (
            match_favorites(g.get("home", ""), g.get("away", ""), teams) if teams else []
        )


def _record_leagues(settings: Dict[str, Any]) -> List[str]:
    """`record_leagues`, casefolded, in the user's order (the order is the
    `league` preference's priority)."""
    return [x.casefold() for x in _parse_name_list(settings.get(RECORD_LEAGUES_SETTING, ""))]


def _ranked_eligible(g: Dict[str, Any], leagues: List[str],
                     streamed: Optional[set] = None) -> bool:
    """A ranked (non-recorded-team) game may take a slot only when it has a
    matched stream NOW and its league is listed (blank list = every league).
    A stream-less ranked game would hold a slot it cannot use and push a
    playable game out; it becomes a candidate on the first apply that matches
    a stream. Favorites make a game preferred, never eligible, by design.

    `streamed` is the markers apply's pre-pass actually attached streams to
    (#291 review). DO NOT judge by the cache's match alone when it is given:
    a cached channel id can name a channel that no longer exists or no longer
    carries the game, and a placeholder published for such a game took the
    only slot from a playable one."""
    if streamed is not None:
        has_stream = _build_marker_key(g) in streamed
    else:
        has_stream = bool(g.get("channel_id") or g.get("channel_ids") or g.get("stream_ids"))
    in_league = not leagues or str(g.get("sport_prefix", "")).casefold() in leagues
    return has_stream and in_league


def _autorecord_prepare(games: List[Dict[str, Any]], settings: Dict[str, Any],
                        bench: Optional[List[Dict[str, Any]]] = None,
                        slate_games: Optional[List[Dict[str, Any]]] = None,
                        streamed: Optional[set] = None,
                        excluded_stream_ids=frozenset()) -> "_AutoRecord":
    """Read-only: build the plan before apply writes anything.

    `games` are the CANDIDATES: apply passes only the games it will write a
    channel for (#291), since a game without one cannot be recorded and,
    planned anyway, took the only slot from a game that has one. `slate_games`
    (default `games`) is what the cache knows, for the #224 cancel rule; apply
    passes the whole cache, so a cached game it does not write is KNOWN and
    unplanned, and its not-yet-started recording is cancelled, as a ranked
    game with no stream is never eligible (_ranked_eligible). DO NOT pass the
    candidates as the slate there: "missing from the slate" keeps a recording
    while its STORED reason holds, which (#291 review) kept a recording the
    cache had since corrected to another game, and kept one outside the slot
    budget, the plan seeing neither.

    Runs even when the Recorded teams list is empty IF the plugin still has
    recordings of its own, so clearing the list cancels them (the design's
    "removing a team cancels its future recordings")."""
    from apps.channels.models import Recording

    ar = _AutoRecord()
    now = datetime.now(timezone.utc)
    leagues = _record_leagues(settings)
    record_ranked = bool(settings.get(RECORD_RANKED_SETTING, False))
    recorded_rows = [
        g for g in games
        if g.get("recorded_matched") or (record_ranked and _ranked_eligible(g, leagues, streamed))
    ]
    # Games the CACHE asks to record, bench included, whether or not they are
    # candidates now (a game apply gives no channel this time, or one on the
    # bench, is not one, #291): a recording
    # the user deleted for one of them still has to become a tombstone. Watched
    # only for that; left to the candidates, a deletion went unrecorded while
    # the game had no channel, its "created" entry aged out, and the game was
    # recorded again when it returned (#291 review).
    watched = [
        _build_marker_key(g)
        for g in list(games if slate_games is None else slate_games) + list(bench or [])
        if g.get("recorded_matched") or (record_ranked and _ranked_eligible(g, leagues))
    ]
    ours_rows = list(Recording.objects.filter(
        custom_properties__has_key=recording_policy.MARKER_KEY,
        end_time__gt=now - recording_policy.STATE_RETENTION,
    ))
    if not recorded_rows and not ours_rows and not watched:
        return ar
    ar.enabled = True
    ar.state = recording_policy.load_state(RECORDING_STATE_PATH)
    # The slate is EVERYTHING the cache knows about, bench included: a game that
    # dropped to the bench is known and unplanned (cancel), a game missing from
    # both is unknown and may just be a source outage (keep, #224).
    known = games if slate_games is None else slate_games
    ar.slate = {_build_marker_key(g) for g in list(known) + list(bench or [])}
    from .scoring import match_favorites
    reason_holds = recording_policy.reason_checker(
        _parse_favorites(settings.get(RECORDED_TEAMS_SETTING, "")), record_ranked,
        _record_leagues(settings), matcher=match_favorites)
    # A recording kept for a game missing from the slate (#224) is kept only
    # while its channel still has a stream it can record from: one the group
    # policy does not exclude (#206 strips excluded links from a kept channel,
    # and nothing starts from one). DO NOT keep it on its stored reason alone:
    # its channel left with no stream, it recorded nothing and still held a
    # slot, so a playable game got no recording (#297). Cancelled instead, it
    # is planned again when its game returns with a feed. ONE rule, through
    # reason_holds, so the cancel step and the slot budget (busy) agree.
    recordable: set = set()
    if ours_rows:
        from apps.channels.models import ChannelStream
        recordable = set(
            ChannelStream.objects.filter(channel_id__in={r.channel_id for r in ours_rows})
            .exclude(stream_id__in=excluded_stream_ids)
            .values_list("channel_id", flat=True)
        )
    ar.reason_holds = lambda r: r.channel_id in recordable and reason_holds(r)
    from apps.m3u.models import M3UAccount

    post_roll = timedelta(minutes=max(0, _int_setting(
        settings, RECORDING_POST_ROLL_SETTING, DEFAULT_RECORDING_POST_ROLL_MINUTES)))
    candidates = []
    for g in recorded_rows:
        start_dt = parse_iso_utc(g.get("start_time_utc"))
        if start_dt is None:
            continue
        live_start, live_end = _live_window(g, start_dt)
        m = _build_marker_key(g)
        ar.names[m] = _format_matchup(g.get("home", ""), g.get("away", ""))
        prefix = str(g.get("sport_prefix", "")).casefold()
        cand = recording_policy.Candidate(
            marker=m, kickoff=start_dt, start=live_start, end=live_end + post_roll,
            sched_end=live_end,
            recorded=bool(g.get("recorded_matched")),
            favorite=bool(g.get("favorites_matched")),
            league_pos=leagues.index(prefix) if prefix in leagues else len(leagues),
            rating=float(g.get("score") or 0.0),
        )
        candidates.append(cand)
        ar.meta[m] = (cand, list(g.get("recorded_matched") or []), str(g.get("sport_prefix", "")),
                      [str(g.get("home", "")), str(g.get("away", ""))])

    ar.ours, skip = recording_policy.classify_existing(
        ours_rows, ar.state, list(dict.fromkeys([c.marker for c in candidates] + watched)))
    for i, c in enumerate(candidates):
        existing = ar.ours.get(c.marker)
        if existing is None:
            continue
        cp = existing.custom_properties or {}
        if cp.get(recording_policy.PREGAME_RETRY_KEY):
            # A later apply must not move the scheduled kickoff retry back
            # into the same empty pregame window that already failed.
            candidates[i] = replace(c, start=max(c.kickoff, now))
        elif (skip.get(c.marker) == "interrupted"
              and recording_policy.retry_empty_pregame(
                  existing, c.kickoff, now, ar.state["created"].get(c.marker))):
            skip.pop(c.marker)
            ar.pregame_retries.add(c.marker)
            candidates[i] = replace(c, start=max(c.kickoff, now))
    ar.new_tombstones = [m for m, why in skip.items()
                         if why == "deleted by you" and m not in ar.state["tombstones"]]
    live_rows = list(Recording.objects.filter(end_time__gt=now))
    busy = [
        (r.start_time, r.end_time)
        for r in live_rows
        if not recording_policy.rec_marker(r) and recording_policy.occupies_stream(r, now)
    ]
    from apps.channels.models import Channel
    chan_by_marker = dict(Channel.objects.filter(
        tvg_id__in=[c.marker for c in candidates]).values_list("tvg_id", "id"))
    for c in candidates:
        ch_id = chan_by_marker.get(c.marker)
        if (c.marker not in skip and c.marker not in ar.ours and ch_id is not None
                and recording_policy.covered_by_user(live_rows, ch_id, c.start, c.end)):
            skip[c.marker] = "you are already recording it"
    held = {m: (r.start_time, r.end_time) for m, r in ar.ours.items()
            if recording_policy.is_in_progress(r)}
    # A scheduled recording of ours that this apply KEEPS whatever the plan
    # says occupies a slot like any other capture: one the user edited (it is
    # theirs from then on, never moved or cancelled), and one whose game is
    # missing from the slate while its stored reason holds (#224). Left out, a
    # one-slot plan scheduled an overlapping game beside it: two captures for
    # one stream (#291 review). Running ones are `held` already.
    cand_markers = {c.marker for c in candidates}
    busy += [
        (r.start_time, r.end_time) for m, r in ar.ours.items()
        if not recording_policy.is_in_progress(r) and recording_policy.occupies_stream(r, now)
        and (skip.get(m) == "you changed it"
             or (m not in cand_markers and m not in ar.slate and ar.reason_holds(r)))
    ]
    limits = list(M3UAccount.objects.filter(is_active=True).values_list("max_streams", flat=True))
    slots = recording_policy.resolve_slot_budget(
        settings.get(RECORDING_SLOTS_SETTING, 0), limits,
        settings.get(RECORDING_RESERVE_SETTING, 1),
    )
    ar.plan = recording_policy.plan_recordings(
        candidates, slots, busy, held, skip,
        live_stops=True,
        preference=str(settings.get(RECORDING_PREFERENCE_SETTING, recording_policy.PREF_EARLIEST)
                       or recording_policy.PREF_EARLIEST).lower(),
    )
    return ar


def _autorecord_cancel(ar: "_AutoRecord", dry_run: bool, markers=None) -> None:
    """Delete our not-yet-started recordings that the plan no longer wants.
    instance.delete() fires Dispatcharr's revoke_task_on_delete, which cancels
    the scheduled capture. Only rows carrying our marker are ever considered,
    and only those of `markers` when given (apply cancels in two steps, see
    _autorecord_cancel_committed). A recording already counted is skipped, so
    a dry run that plans twice does not count one twice."""
    if not ar.enabled:
        return
    from apps.channels.models import Recording
    for rec in recording_policy.cancellable(ar.ours, ar.plan, ar.slate, ar.reason_holds):
        m = recording_policy.rec_marker(rec)
        if (markers is not None and m not in markers) or rec.pk in ar.cancelled_ids:
            continue
        if not dry_run:
            # Re-check a LOCKED fresh copy: the row in ar.ours was loaded when
            # the plan was built, and a recording that has started since must
            # never be deleted here.
            rec = Recording.objects.select_for_update().filter(pk=rec.pk).first()
            if rec is None or recording_policy.is_in_progress(rec) or recording_policy.is_terminal(rec):
                continue
        ar.cancelled += 1
        ar.cancelled_ids.add(rec.pk)
        if dry_run:
            continue
        rec.delete()
        # We removed it, so its absence next time is not the user's doing.
        ar.state["created"].pop(m, None)
        ar.ours.pop(m, None)


def _autorecord_cancel_committed(ar: "_AutoRecord", dry_run: bool, markers=None) -> None:
    """_autorecord_cancel in a transaction of its own (its re-check locks the
    row), with the state change saved BEFORE that transaction commits.

    Saved here, not left to _autorecord_finish: an apply that returned or
    failed in between kept the deleted recordings in the "created" state, and
    the next plan read each missing row as one the user deleted and tombstoned
    it for good (#288 review). If the apply fails after this, the
    cancellations and their bookkeeping both stand.

    Write-ahead, inside the transaction, NOT after the commit: a kill between
    the commit and the file write left the same stale "created" entry, and the
    game was tombstoned the next time it was wanted. Saved first, a kill before
    the commit rolls the deletion back and leaves a row of ours with no
    "created" entry, which the plan reads as ours and unedited
    (recording.was_edited) and never as a user deletion.

    The residual of this order is smaller than the one it replaces: it needs a
    kill between the file write and the commit AND the user then deleting or
    editing that same row, one the plan had just decided it did not want,
    before the next apply (which otherwise cancels it again). The old order's
    needed only the kill, and cost the game for good."""
    from django.db import transaction
    with transaction.atomic():
        before = ar.cancelled
        _autorecord_cancel(ar, dry_run, markers)
        if ar.cancelled > before and not dry_run:
            recording_policy.save_state(RECORDING_STATE_PATH, ar.state)


def _reason_props(ar: "_AutoRecord", marker: str) -> Dict[str, Any]:
    """Why this recording exists, for the #224 cancel check on a later apply.
    Goes through recording_policy.reason_properties so the keys it writes are
    the keys reason_checker reads."""
    meta = ar.meta.get(marker)
    if meta is None:
        return {}
    cand, teams, league, game = meta
    props = recording_policy.reason_properties(cand, teams, league, game)
    from . import recording_finals
    fixture = recording_finals.target({
        "sport_prefix": league, "home": game[0], "away": game[1],
        "start_time_utc": cand.kickoff.isoformat(),
    }, marker)
    if fixture:
        props[recording_finals.TARGET_KEY] = fixture
    return props


def _backfill_reason(ar: "_AutoRecord", marker: str, existing) -> None:
    """Keep the #224 reason on one of our rows current: stamp it onto rows that
    predate it (made by 1.29.0 / 1.30.0) and refresh it when it has gone stale
    (a ranked recording whose team has since been added), so a later source
    outage judges the recording by why it exists NOW. Only for a row that has not started: DO NOT write custom_properties
    on a recording in progress, run_recording owns its status there.
    save(update_fields=["custom_properties"]) is correct HERE (no time change,
    so nothing needs rescheduling, and post_save's early return is wanted)."""
    if existing is None:
        return
    if recording_policy.is_terminal(existing) or recording_policy.is_in_progress(existing):
        return
    props = _reason_props(ar, marker)
    if not props or not recording_policy.reason_changed(existing, props):
        return
    existing.custom_properties = {**(existing.custom_properties or {}), **props}
    existing.save(update_fields=["custom_properties"])


def _autorecord_for_game(ar: "_AutoRecord", marker: str, channel, title: str,
                         description: str, dry_run: bool) -> None:
    """Create or move this game's recording to match the plan."""
    if not ar.enabled or channel is None:
        return
    from apps.channels.models import Recording
    planned = ar.plan.planned.get(marker)
    existing = ar.ours.get(marker)
    if existing is not None and not dry_run:
        # Re-read NOW. The row was loaded when the plan was built, and apply's
        # LLM / logo pre-pass can take minutes; a recording that started in
        # between would otherwise be decided as "scheduled" and saved back with
        # its live custom_properties["status"] overwritten by the stale copy.
        # select_for_update: apply runs inside transaction.atomic, so this
        # holds the row until commit and the DVR's own status write waits for
        # us instead of being overwritten by our save (a plain re-read only
        # narrows that race).
        existing = Recording.objects.select_for_update().filter(pk=existing.pk).first()
        if existing is None:
            ar.ours.pop(marker, None)
            # The user deleted it while apply was preparing. Keep the created
            # entry so the next plan records its tombstone; never recreate it.
            return
        else:
            ar.ours[marker] = existing
    action = recording_policy.decide(planned, existing, channel.id)
    retry = (planned is not None and existing is not None and marker in ar.pregame_retries
             and recording_policy.retry_empty_pregame(
                 existing, ar.meta[marker][0].kickoff, datetime.now(timezone.utc),
                 ar.state["created"].get(marker)))
    if retry:
        action = recording_policy.UPDATE
    if dry_run:
        if action == recording_policy.CREATE:
            ar.created += 1
        elif action in (recording_policy.UPDATE, recording_policy.EXTEND):
            ar.updated += 1
        return
    if action == recording_policy.KEEP:
        _backfill_reason(ar, marker, existing)
        return
    if action == recording_policy.SKIP:
        return
    start, end, _slot = planned
    try:
        if action == recording_policy.CREATE:
            # .create() on purpose: post_save schedules the capture task.
            rec = Recording.objects.create(
                channel=channel, start_time=start, end_time=end,
                custom_properties={
                    recording_policy.MARKER_KEY: marker,
                    **_reason_props(ar, marker),
                    "status": "scheduled",
                    "description": description,
                    "program": {
                        "title": title,
                        "description": description,
                        "start_time": start.isoformat(),
                        "end_time": end.isoformat(),
                    },
                },
            )
            ar.state["created"][marker] = recording_policy.written_record(
                rec.id, start, end, channel.id, datetime.now(timezone.utc))
            ar.ours[marker] = rec
            ar.created += 1
        elif action == recording_policy.UPDATE:
            existing.start_time, existing.end_time = start, end
            existing.channel = channel
            if retry:
                existing.custom_properties = recording_policy.pregame_retry_properties(
                    existing.custom_properties or {})
                logger.info("[ranked_matchups] retrying empty pregame recording %s at %s",
                            existing.id, start.isoformat())
            existing.custom_properties = {**(existing.custom_properties or {}), **_reason_props(ar, marker)}
            existing.save()  # FULL save: pre_save revokes, post_save reschedules
            ar.state["created"][marker] = recording_policy.written_record(
                existing.id, start, end, channel.id, datetime.now(timezone.utc))
            ar.updated += 1
        elif action == recording_policy.EXTEND:
            # In progress: run_recording re-reads end_time and honours a later
            # one; pre_save does not revoke a recording mid-capture.
            existing.end_time = end
            existing.save()
            ar.state["created"][marker] = recording_policy.written_record(
                existing.id, existing.start_time, end, channel.id, datetime.now(timezone.utc))
            ar.updated += 1
    except Exception:
        logger.exception("[ranked_matchups] auto-record %s failed for %s", action, marker)
        ar.failed.append(marker)


def _autorecord_dot(channel_id, start: datetime, end: datetime) -> bool:
    """Whether the guide should show the 🔴 for this window: read from the
    channel's actual Recording rows, after the writes, so a failed write never
    shows a dot and a recording the user made by hand does."""
    from apps.channels.models import Recording
    rows = Recording.objects.filter(channel_id=channel_id, end_time__gt=start, start_time__lt=end)
    return recording_policy.recording_over(rows, start, end)


def _read_stops() -> Dict[str, Dict[str, Any]]:
    """The planned live stops; a missing or corrupt file means none."""
    try:
        with open(RECORDING_STOPS_PATH, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    # Entry by entry too: one non-dict entry made recording.next_stop_delay
    # raise on every reaper tick, a 10-minute crash loop that stopped the
    # handoffs, the reaping and the scheduler-staleness check with it.
    return {k: v for k, v in data.items() if isinstance(v, dict)}


def _autorecord_finish(ar: "_AutoRecord", games: List[Dict[str, Any]], dry_run: bool) -> str:
    """Persist state and return the short toast fragment (empty when unused)."""
    if not dry_run:
        # Rewrite the stops file on EVERY real apply, empty when auto-record is
        # unused, so a stop planned earlier and no longer wanted never fires.
        recording_policy.save_state(
            RECORDING_STOPS_PATH,
            recording_policy.stop_entries(ar.plan, ar.ours, ar.names) if ar.enabled else {})
    if not ar.enabled:
        return ""
    now = datetime.now(timezone.utc)
    if not dry_run:
        for m in ar.new_tombstones:
            ar.state["tombstones"][m] = now.isoformat()
            ar.state["created"].pop(m, None)
        live = {_build_marker_key(g) for g in games}
        recording_policy.save_state(
            RECORDING_STATE_PATH, recording_policy.prune_state(ar.state, live, now))
    parts = [f"{len(ar.plan.planned)} set to record"]
    if ar.plan.handoffs:
        parts.append(f"{len(ar.plan.handoffs)} handing over to a higher-priority game")
    if ar.plan.stops:
        parts.append(f"{len(ar.plan.stops)} running recording(s) will stop for it")
    if ar.created or ar.updated or ar.cancelled:
        parts.append(f"{ar.created} new, {ar.updated} moved, {ar.cancelled} cancelled")
    if ar.plan.no_slot:
        names = [ar.names.get(m, m) for m in ar.plan.no_slot]
        more = f" +{len(names) - 2} more" if len(names) > 2 else ""
        parts.append("no free slot: " + ", ".join(names[:2]) + more)
    if ar.failed:
        parts.append(f"{len(ar.failed)} failed (see logs)")
    return " Recording: " + "; ".join(parts) + "."


def _first_free_number(used, start: int) -> int:
    """Smallest integer >= ``start`` that is not in ``used`` (any collection of
    numbers). Pure and ORM-free so it is unit-testable without a Django DB
    (mirrors the offline-policy pattern used elsewhere in this plugin). Shared by
    _place_kickoff_numbers (resolving same-minute game collisions) and
    _ensure_archive_channel (placing the archive channel collision-free)."""
    num = int(start)
    while num in used:
        num += 1
    return num


def _movable_owned_q() -> Any:
    """Q for our channels apply may move between groups: every one but the
    recordings archive channel, which stays in its archive group whatever the
    settings say (a case-only change of 'Recordings group name' must not move
    it into the live group, where it was reaped)."""
    from django.db.models import Q
    return ~Q(tvg_id=ARCHIVE_TVG_ID)


def _archive_group(recordings_group_name):
    """The recordings group for this setting, or None: the group named
    exactly as the setting, else a case variant that holds the archive
    channel (as archive_enabled compares names ignoring case). Without the
    variant, changing only the case of the setting created a second archive
    group and channel, splitting the recordings. The exact name wins over a
    variant holding the archive (_ensure_archive_channel moves the archive
    in): the variant first, recordings kept going where the setting no
    longer says, and cleanup could delete the exactly named group. DO NOT
    fall back to a case variant WITHOUT the archive: a user's own group that
    only differs in case, adopted as the archive, was later deleted by
    cleanup as ours."""
    named = _archive_groups(recordings_group_name)
    return (named.filter(name=recordings_group_name).first()
            or named.filter(channels__tvg_id=ARCHIVE_TVG_ID).distinct().order_by("pk").first())


def _archive_group_is_ours(group, archive, recordings_group_name, live_group_name="") -> bool:
    """Whether `group`, holding `archive`, is ours to delete once nothing
    references it: the one made for the archive (_made_for_archive), or a
    name this plugin creates (_deletable_group_names_for). Else an old live
    group that held a stray archive beside our game channel stayed for good:
    the rename left it for the archive, and the archive's move left it
    nameless to us. NEVER the live group (`live_group_name`), by either rule:
    an archive made when the recordings group bore today's live name
    carries that name, and the live group apply publishes to was deleted."""
    if group is None:
        return False
    name = group.name.strip().lower()
    if live_group_name and name == str(live_group_name).strip().lower():
        return False
    return _made_for_archive(group, archive) or name in _deletable_group_names_for(
        live_group_name, recordings_group_name)


def _made_for_archive(group, archive) -> bool:
    """True when `group` is the one `archive` was made for: _ensure_archive_channel
    names the archive channel as its group (and renames it with a move), so
    the pair agreeing is our mark on the group. DO NOT count a group as ours
    merely for HOLDING the archive: a user who filed the archive channel in
    their own group had that group deleted when the archive moved out or
    was cleaned up. Ignoring case, as the group lookup does."""
    return (group is not None and archive.name is not None
            and group.name.casefold() == archive.name.casefold())


def _archive_groups(recordings_group_name) -> Any:
    """Every group whose name matches the setting ignoring case."""
    from apps.channels.models import ChannelGroup
    return ChannelGroup.objects.filter(name__iexact=str(recordings_group_name).strip())


def _ensure_archive_channel(recordings_group_name, live_group_name=""):
    """Get-or-create the persistent recordings group and its single archive
    channel. The archive channel is stream-less (a recording container only),
    carries a non-null channel_number (a null number truncates the whole Xtream
    Codes feed, see _ARCHIVE_CHANNEL_NUMBER), and is keyed by ARCHIVE_TVG_ID so it
    is found again on the next apply. Scan-exclusion comes from the owned tvg_id,
    not the number."""
    from apps.channels.models import Channel, ChannelGroup
    grp = _archive_group(recordings_group_name)
    if grp is None:
        grp = ChannelGroup.objects.create(name=recordings_group_name)
    arch = Channel.objects.filter(
        channel_group=grp, tvg_id=ARCHIVE_TVG_ID,
    ).first()
    moved = False
    if arch is None:
        # The recordings group was renamed: the ONE archive moves (with its
        # recordings) rather than a second one being made beside it.
        arch = _move_archive_into(grp, live_group_name)
        moved = arch is not None
    if arch is not None and arch.channel_number is not None and not (
        moved and Channel.objects.filter(channel_group=grp, channel_number=arch.channel_number)
        .exclude(pk=arch.pk).exists()
    ):
        return arch

    # Either a fresh create, or a self-heal of an install whose archive channel
    # was created before _ARCHIVE_CHANNEL_NUMBER existed (null number, silently
    # breaking the XC feed). Take the first free number at/above the constant
    # within the group so no number is duplicated there even if
    # recordings_group_name points at a populated group (_PER_GROUP_NUMBER_NOTE), AND
    # that no channel ANYWHERE publishes under: the guide keys on the bare
    # number, so a compact game or a user channel already at 9999 in another
    # group would bind the guide arbitrarily for both (review finding, #219).
    # This runs inside apply's transaction after the game writes, so this
    # apply's own new numbers are already visible here.
    used = set(
        Channel.objects.filter(channel_group=grp)
        .exclude(tvg_id=ARCHIVE_TVG_ID)
        .exclude(channel_number__isnull=True)
        .values_list("channel_number", flat=True)
    ) | _published_numbers(
        Channel.objects.exclude(tvg_id=ARCHIVE_TVG_ID), _ARCHIVE_CHANNEL_NUMBER,
    )
    number = _first_free_number(used, _ARCHIVE_CHANNEL_NUMBER)

    if arch is None:
        arch = Channel.objects.create(
            name=recordings_group_name,
            channel_group=grp,
            tvg_id=ARCHIVE_TVG_ID,
            channel_number=number,
            auto_created=False,
        )
        logger.info(
            "[ranked_matchups] created recordings archive channel id=%s number=%s in group %r",
            arch.id, number, recordings_group_name,
        )
    else:
        # update() bypasses the post_save signal chain (the epg_data-wipe trap).
        was = arch.channel_number
        Channel.objects.filter(pk=arch.pk).update(channel_number=number)
        arch.channel_number = number
        logger.info(
            "[ranked_matchups] renumbered archive channel id=%s number=%s (was %s)",
            arch.id, number, was,
        )
    return arch


def _move_archive_into(grp, live_group_name=""):
    """Move the archive channel kept in another group (the recordings group
    was renamed) into `grp`, its recordings with it (they point at the
    channel). Its old group goes once nothing references it, if it is ours
    (_archive_group_is_ours). None when there is no archive yet."""
    from apps.channels.models import Channel, ChannelGroup
    arch = (
        Channel.objects.filter(tvg_id=ARCHIVE_TVG_ID).exclude(channel_group=grp)
        .order_by("pk").first()
    )
    if arch is None:
        return None
    # Locked, then judged as it is now (see _commit_group_setup).
    old = (ChannelGroup.objects.select_for_update().filter(pk=arch.channel_group_id).first()
           if arch.channel_group_id is not None else None)
    old_was_ours = _archive_group_is_ours(old, arch, grp.name, live_group_name)
    # update(), not save(): no Channel post_save (the epg_data-wipe trap).
    # Renamed with the move, so the new group carries our mark (_made_for_archive).
    Channel.objects.filter(pk=arch.pk).update(channel_group=grp, name=grp.name)
    arch.channel_group = grp
    arch.name = grp.name
    logger.info("[ranked_matchups] moved recordings archive channel id=%s into group %r",
                arch.id, grp.name)
    if old is not None and old_was_ours and not _group_is_referenced(old):
        old.delete()
    return arch


# How many bad profile names the toast echoes back before collapsing the rest
# into a count. The toast clips from the top, so a long list of typos costs the
# lines the user actually needs.
_MAX_NAMED_UNKNOWN = 3


def _profile_summary(stats: Optional[Dict[str, Any]]) -> str:
    """The Channel Profile line for apply's toast, or "" when there is nothing
    worth saying.

    Pure so the wording is testable without a DB. Silent on the default (blank
    setting, every profile selected, no typos) because a line on every apply
    saying "all profiles" is noise in a message that already clips. An unknown
    name is ALWAYS reported: it is the one case where the user asked for
    something and did not get it.
    """
    if not stats:
        return ""
    out = ""
    unknown = stats.get("unknown") or []
    selected = stats.get("selected") or []
    if unknown:
        shown = ", ".join(repr(u) for u in unknown[:_MAX_NAMED_UNKNOWN])
        more = (
            f" +{len(unknown) - _MAX_NAMED_UNKNOWN} more"
            if len(unknown) > _MAX_NAMED_UNKNOWN else ""
        )
        out += f" No Channel Profile named {shown}{more}."
    if stats.get("enabled") or stats.get("disabled"):
        out += (
            f" Channel Profiles: {stats.get('enabled', 0)} enabled, "
            f"{stats.get('disabled', 0)} disabled across "
            f"{stats.get('channels', 0)} channel(s)."
        )
    elif unknown and not selected:
        # Every name was a typo, so the sync bailed out without touching a
        # single row. Say that explicitly: the user needs to know their
        # channels are sitting in whatever profiles the LAST good run left
        # them in, not in the ones they just tried to name.
        out += " Nothing matched, so profile membership was left unchanged."
    return out


def _sync_profile_memberships(settings: Dict[str, Any], dry_run: bool = False) -> Dict[str, Any]:
    """Make our channels visible in the configured Dispatcharr Channel Profiles.

    Operates on every live channel we own (`_owned_tvg_id_q`), not just the ones this
    run created, so an install upgrading from a version without this feature
    heals on its first apply instead of only fixing channels that happen to
    churn. Ownership is the whole authorization story here: we created the
    channel, so its membership rows are ours to set.

    `dry_run` computes the same numbers and writes nothing, so a rehearsal
    reports what it WOULD change instead of staying quiet about profiles while
    every other line of the summary has something to say (#170's lesson: a
    silent dry run reads as a successful one).

    Convergent, which is what makes the setting mean anything: desired state is
    `enabled == (profile is selected)` for every profile, so narrowing the
    setting from "Sports, Soccer" to "Soccer" actually removes the channels from
    Sports on the next run rather than leaving them there forever. Rows are only
    CREATED for selected profiles -- core represents "not in this profile" as an
    absent row (it never bulk-creates disabled ones), and manufacturing a
    disabled row per channel per profile would write thousands of rows to say
    nothing.

    Leave the streamless recordings archive's memberships to the user. They
    also govern DVR access, so enabling it everywhere publishes an unplayable
    live channel, while disabling it everywhere hides recordings from viewers.

    DO NOT swap the queryset .update() for per-row .save(): `Channel` carries a
    destructive post_save (see the epg_data write in _action_apply), and while
    ChannelProfileMembership itself has no receiver today, the bulk paths in
    core use bulk_create/bulk_update for the same rows and this stays consistent
    with them.
    """
    from apps.channels.models import Channel, ChannelProfile, ChannelProfileMembership

    requested = _parse_name_list(settings.get(_ENABLED_PROFILES_SETTING, ""))
    profiles = list(ChannelProfile.objects.all())
    available = [p.name for p in profiles]
    selected_names, unknown = _select_profiles(available, requested)
    selected_ids = {p.id for p in profiles if p.name in set(selected_names)}

    # Warn BEFORE any early return below. A typo is exactly the case that exits
    # early, so emitting this at the bottom means the one run that needed the
    # warning is the one run that does not print it.
    if unknown:
        logger.warning(
            "[ranked_matchups] %s names %d profile(s) that do not exist: %s. "
            "Existing profiles: %s",
            _ENABLED_PROFILES_SETTING, len(unknown),
            ", ".join(repr(u) for u in unknown),
            ", ".join(repr(a) for a in available) or "(none)",
        )

    owned_ids = list(
        Channel.objects.filter(_owned_tvg_id_q()).exclude(tvg_id=ARCHIVE_TVG_ID)
        .values_list("id", flat=True)
    )
    stats = {
        "selected": selected_names,
        "unknown": unknown,
        "channels": len(owned_ids),
        "enabled": 0,
        "disabled": 0,
        "created": 0,
    }
    if not owned_ids or not profiles:
        return stats
    # EVERY name was a typo. Do nothing at all. Applying the empty selection
    # here would read as "the user asked for no profiles" and switch the
    # channels off everywhere, which is the most destructive reading of a
    # misspelling: caught on a live instance, where a single typo'd name
    # disabled all 24 channels across all 19 profiles. A partial match is
    # different and IS applied -- "Sports, Sprots" states a legible intent, so
    # Sports goes on, the rest go off, and the typo is still reported.
    if requested and not selected_names:
        return stats

    existing = {
        (m.channel_profile_id, m.channel_id): m
        for m in ChannelProfileMembership.objects.filter(channel_id__in=owned_ids)
    }
    to_create = []
    flip_on, flip_off = [], []
    for profile in profiles:
        want = profile.id in selected_ids
        for chan_id in owned_ids:
            row = existing.get((profile.id, chan_id))
            if row is None:
                # Absent row already means "not visible here"; only materialize
                # the ones that need to be visible.
                if want:
                    to_create.append(ChannelProfileMembership(
                        channel_profile_id=profile.id, channel_id=chan_id, enabled=True,
                    ))
                continue
            if row.enabled != want:
                (flip_on if want else flip_off).append(row.id)

    if to_create and not dry_run:
        # ignore_conflicts: a concurrent apply (or a user toggling the same
        # channel in the UI) can insert the same unique (profile, channel) pair
        # between our read and this write. Losing that race must not abort the
        # whole apply transaction.
        ChannelProfileMembership.objects.bulk_create(to_create, ignore_conflicts=True)
    if flip_on and not dry_run:
        ChannelProfileMembership.objects.filter(id__in=flip_on).update(enabled=True)
    if flip_off and not dry_run:
        ChannelProfileMembership.objects.filter(id__in=flip_off).update(enabled=False)
    # Counted from the PLAN, not from what was written, so the dry-run summary
    # states the real numbers rather than three zeroes.
    stats["created"] = len(to_create)
    stats["enabled"] = len(to_create) + len(flip_on)
    stats["disabled"] = len(flip_off)

    return stats


def _cleanup_empty_archive(recordings_group_name, live_group_name="") -> bool:
    """Remove the archive channel (and then its group) once no recordings remain
    under it, so the group exists only while it holds recordings. Returns True if
    anything was removed. Safe: the archive channel is deleted only when it has
    zero Recording rows, so the CASCADE takes nothing with it.

    The archive is found by WHAT IT IS (ARCHIVE_TVG_ID), wherever it sits, not
    by the setting's name: after the recordings group was renamed (or only
    its case changed) a lookup by the new name never saw the old archive, which
    stayed forever beside a second one. While any archive holds recordings,
    they all fold into the one in the setting's group (moved there if none
    is): left apart, split archives (an install the old exact-name lookup
    split) both stayed for good, and one left in the live group was reaped
    there with its recordings. A group goes only
    when nothing references it (_group_is_referenced) and it is ours: one an
    archive sits in that was made for it or carries a name this plugin
    creates (_archive_group_is_ours), or named exactly as the setting (as
    before). A group of the user's, empty or holding the archive
    they filed there, is never deleted."""
    from apps.channels.models import Channel, ChannelGroup, Recording
    from django.db import transaction
    removed = False
    with transaction.atomic():  # the row locks below need one; nests as a savepoint
        # Locked before their recordings are checked, so a recording made on
        # one meanwhile waits (its foreign-key check) rather than being
        # CASCADEd away with the channel. A list, not .exists(): that locks
        # one row (LIMIT 1).
        list(Channel.objects.select_for_update().filter(tvg_id=ARCHIVE_TVG_ID)
             .values_list("pk", flat=True))
        # Their groups locked too, before the names ownership is judged by
        # are read (see _commit_group_setup). By pk: DO NOT lock through the
        # channels join, Postgres refuses FOR UPDATE on the nullable side of
        # the outer join an OR across it makes.
        candidates = set(
            Channel.objects.filter(tvg_id=ARCHIVE_TVG_ID).exclude(channel_group=None)
            .values_list("channel_group_id", flat=True)
        ) | set(ChannelGroup.objects.filter(name=recordings_group_name).values_list("pk", flat=True))
        list(ChannelGroup.objects.select_for_update().filter(pk__in=candidates)
             .values_list("pk", flat=True))
        archives = list(Channel.objects.filter(tvg_id=ARCHIVE_TVG_ID).select_related("channel_group"))
        ours = {a.channel_group_id for a in archives
                if _archive_group_is_ours(a.channel_group, a, recordings_group_name, live_group_name)}
        ours |= set(ChannelGroup.objects.filter(name=recordings_group_name).values_list("pk", flat=True))
        if Recording.objects.filter(channel_id__in=[a.id for a in archives]).exists():
            # Idempotent when the one archive already sits in the setting's
            # group; otherwise it moves there (_move_archive_into).
            keep = _ensure_archive_channel(recordings_group_name, live_group_name)
            others = [a.id for a in archives if a.id != keep.id]
            if Recording.objects.filter(channel_id__in=others).update(channel_id=keep.id):
                removed = True
            archives = list(Channel.objects.filter(tvg_id=ARCHIVE_TVG_ID))
        for arch in archives:
            if not Recording.objects.filter(channel_id=arch.id).exists():
                arch.delete()
                removed = True
        for group_id in sorted(ours):
            # Row lock before the reference check: see _commit_group_setup.
            grp = ChannelGroup.objects.select_for_update().filter(pk=group_id).first()
            if grp is not None and not _group_is_referenced(grp):
                grp.delete()
                removed = True
    return removed


# Default starting channel number when the user hasn't configured one. Sentinel
# 0 means "auto": pick the first channel number after the highest existing
# non-virtual channel, so we slot in cleanly without colliding with real
# channels.
DEFAULT_VIRTUAL_CHANNEL_BASE = 0

# Default fallback when DEFAULT_VIRTUAL_CHANNEL_BASE is sentinel-0 AND there
# are zero existing channels (fresh install): picked high enough not to
# collide with auto-channel-sync ranges.
_AUTO_BASE_FALLBACK = 9000

# Channel-numbering schemes, selected by the `channel_numbering_mode` setting.
#
# KICKOFF is the default and encodes the game's start time into the number
# (see _util.stable_channel_number). Numbers run to ~7 digits, but a game's
# number is a pure function of its kickoff time, so it does not move while the
# kickoff holds, whatever else changes in the slate. That is what makes the #117
# guide mismatch structurally rare rather than routine, and it is why this stays
# the default. A reschedule DOES move the number, to the new kickoff's minute,
# on the same Channel row since #217; the vacated number can only be reused by
# another game kicking off in that same minute.
#
# COMPACT keeps every number inside a fixed band the user names, which is what
# people actually ask for ("put my games at 400-424"). It cannot make the
# mismatch impossible: a band holds a fixed number of slots and more games than
# that pass through in a day, so a slot eventually gets handed to a new game.
# See _util.allocate_compact_numbers for how reuse is delayed, and the
# channel_numbering_mode help_text in plugin.json for what the user is told.
NUMBERING_MODE_KICKOFF = "kickoff"
NUMBERING_MODE_COMPACT = "compact"
DEFAULT_NUMBERING_MODE = NUMBERING_MODE_KICKOFF
_NUMBERING_MODES = frozenset({NUMBERING_MODE_KICKOFF, NUMBERING_MODE_COMPACT})

# Sentinel 0 means "auto": size the band to the live channel count, which gives
# the user exactly the range they asked for and accepts constant slot reuse.
DEFAULT_COMPACT_BAND_SIZE = 0

# Favorites first (#310): the `favorites_first` setting numbers every favorite
# game below every other game. The ordering key has to be one that does NOT
# change while a game is on the list, because the guide binds by the bare
# channel number (#117, #121). Favorite status qualifies (it changes only when
# the user edits the favorites list); the score does not, which is why ordering
# by rating is not offered.
#
# KICKOFF mode adds FAVORITES_FIRST_SHIFT to the kickoff offset of every
# NON-favorite, so favorites keep the plain kickoff numbers and everything else
# sits one fixed block above them, both blocks still chronological. It MUST be a
# multiple of CHANNEL_NUMBER_TIEBREAK_SLOTS (the placement finds a game's minute
# block as `number - offset % SLOTS`) and wider than the kickoff spread of any
# one slate: 10,000,000 is 434 days of minutes, and MAX_LOOKAHEAD_DAYS keeps
# every slate inside that (a favorite kicking off more than 434 days after a
# non-favorite would number after it). The shift depends on the setting and the
# game, never on whether the slate happens to contain a favorite, so a favorite
# arriving does not move anyone else. A game DOES move once when its own teams
# change to or from a favorite (a knockout slot filled by the user's team), the
# same way a reschedule moves it: a fact about the game changed, and keeping
# it in the wrong block would break the ordering the user asked for.
FAVORITES_SETTING = "favorites"
FAVORITES_FIRST_SETTING = "favorites_first"
FAVORITES_FIRST_SHIFT = 10_000_000

# Upper bound on `lookahead_days`. Load-bearing for FAVORITES_FIRST_SHIFT
# above: DO NOT raise it past 434 days without raising the shift too.
DEFAULT_LOOKAHEAD_DAYS = 7
MAX_LOOKAHEAD_DAYS = 400


def _resolve_lookahead_days(settings: Dict[str, Any]) -> int:
    """`lookahead_days`, clamped to [0, MAX_LOOKAHEAD_DAYS]. A cleared or
    non-numeric field reads as the default instead of raising out of the
    refresh (the bare int() this replaces did)."""
    days = _int_setting(settings, "lookahead_days", DEFAULT_LOOKAHEAD_DAYS)
    return max(0, min(days, MAX_LOOKAHEAD_DAYS))

# EPGSource fields. DO NOT use source_type="dummy": Dispatcharr's
# EPGGridAPIView treats every channel attached to a dummy source as needing
# joke filler ("Rush Hour - X's alternative to traffic", "What's For Dinner?
# Debate", etc.) and overlays it in the web UI on top of our real ProgramData.
# We're producing real EPG content, so we mark the source as xmltv. is_active
# is False so the EPG refresh task doesn't try to fetch our (None) URL.
EPG_SOURCE_TYPE = "xmltv"
EPG_SOURCE_IS_ACTIVE = False


# Quality-ordering for stacked streams. Lower rank = better quality, listed
# first. We stack multiple provider streams onto a virtual channel as
# fallbacks, so the order matters: clients tend to try in listed order.
_QUALITY_RANK_UHD = 0
_QUALITY_RANK_FHD = 1
_QUALITY_RANK_HD = 2
_QUALITY_RANK_UNKNOWN = 3
_QUALITY_RANK_SD = 4

# Probe-data tiers for the composite sort key. Lower = better.
_PROBE_TIER_VALID = 0      # ffprobe ran and got a real resolution
_PROBE_TIER_NO_PROBE = 1   # ffprobe never ran for this stream
_PROBE_TIER_FAILED = 2     # ffprobe ran but resolution came back 0x0 (likely dead)


def _stream_quality_rank(name: str) -> int:
    """Heuristic quality bucket from a stream/channel name. Whitespace-padded
    so we don't mistake substrings (e.g. 'CHD' won't match 'HD'). Best (UHD/4K)
    sorts smallest so it comes first."""
    if not name:
        return _QUALITY_RANK_UNKNOWN
    n = f" {name.upper()} "
    if " UHD " in n or " 4K " in n or "/UHD" in n or "/4K" in n:
        return _QUALITY_RANK_UHD
    if " FHD " in n or " 1080P " in n or " 1080 " in n:
        return _QUALITY_RANK_FHD
    if " HD " in n or " 720P " in n or " 720 " in n:
        return _QUALITY_RANK_HD
    if " SD " in n or " 480P " in n or " 360P " in n:
        return _QUALITY_RANK_SD
    return _QUALITY_RANK_UNKNOWN


# Language handling (#206). The user states an ORDERED preference list of
# language codes (`language_preferences`, e.g. "en, fr, es"); a stream name is
# resolved to one code and ranked by its position in that list.
#
# This REPLACED a three-tier English/unknown/non-English scheme (#111) that was
# hardwired to English and, worse, was reachable only when `widen_stream_pool`
# was on. A German household could not ask for German, and an English one got
# quality-only ordering unless it happened to enable an unrelated setting. See
# #206 for the report that killed it.
#
# Detection returns one of three shapes, and the three exist because the
# evidence genuinely comes in three strengths:
#   - a specific code ("de", "es", ...): a marker named the language outright.
#   - _LANG_NOT_EN: positively NOT English (an accented letter), but WHICH
#     language is unknowable from the name. DO NOT collapse this into a guess;
#     see _rank_for_language for why it is ranked conditionally.
#   - None: no signal at all.
_LANG_NOT_EN = "_not_en"

# Rank offsets appended AFTER the user's preference list. A stream carrying no
# language signal outranks one whose language the user did not ask for, because
# "might be what you want" beats "known not to be".
_LANG_RANK_NO_SIGNAL = 0    # + len(prefs)
_LANG_RANK_UNWANTED = 1     # + len(prefs)

# Accented Latin letters that mark a NON-ENGLISH feed. ASCII punctuation is
# deliberately excluded so an em dash or "(TM)" doesn't read as foreign.
#
# These say "not English" and nothing more: 'ü' is German or Turkish, 'í' is
# Spanish or Portuguese. DO NOT map them to a specific language; that is what
# _LANG_NOT_EN exists to represent.
_FOREIGN_ACCENT_CHARS = frozenset("áéíóúñüàèìòùâêîôûäëïöãõçÁÉÍÓÚÑÜÀÈÌÒÙÂÊÎÔÛÄËÏÖÃÕÇ")

# Whitespace-padded tokens that reliably mark an ENGLISH feed. DO NOT add
# "Peacock": it carries both English and Telemundo Spanish. ESPN is checked
# only after explicit audio labels and Spanish broadcasters such as Deportes.
_ENGLISH_PROVIDER_TOKENS = (
    " BBC ", " ITV ", " TNT ", " TSN ", " SPORTSNET ", " SKY SPORTS ",
    "(UK)", " UK ", " USA ", " ENGLISH ", " ENG ", " EN ",
    " ESPN ", " ESPN+ ", " ESPN UNLTD ", " FOX ", " PREMIER SPORTS ",
)

# US-broadcast preference (stream_priority="us_preferred"): rank US English feeds
# ahead of equal-quality non-US ones. US networks ONLY -- deliberately excludes
# Canadian (TSN/Sportsnet) and UK (BBC/ITV/Sky) feeds. "TNT" is omitted because
# "TNT Sports" is now UK; "FOX"/"FOX SPORTS" are kept as US (Jake's call). DO NOT
# add bare " US " / " USA ": a USMNT fixture name ("USA vs Mexico") carries those
# as a TEAM and would mislabel a foreign feed as US. A foreign-language marker
# disqualifies a name even with a US token (see _us_broadcast_rank), so ESPN
# Deportes / Telemundo are never treated as the preferred US feed.
_US_PROVIDER_TOKENS = (
    " ESPN ", " ESPN2 ", " ESPNU ", " FS1 ", " FS2 ", " FOX SPORTS ", " FOX ",
    " NBC ", " NBCSN ", " PEACOCK ", " ABC ", " CBS ", " PARAMOUNT ", " TBS ",
    " TRUTV ", " USA NETWORK ", " NFL NETWORK ", " MLB NETWORK ", " NBA TV ",
    " NHL NETWORK ", " BTN ", " BIG TEN NETWORK ", " SEC NETWORK ",
    " ACC NETWORK ", " GOLF CHANNEL ", " TENNIS CHANNEL ", "(US)",
)
_US_RANK_US = 0
_US_RANK_NON_US = 1

# Broadcaster tokens that identify a SPECIFIC language, whitespace-padded.
# Distinct from the accent set above: these name the language, so they resolve
# to a code the user can ask for by name in `language_preferences`.
_LANG_PROVIDER_TOKENS = (
    (" TELEMUNDO ", "es"), (" UNIVERSO ", "es"), (" TUDN ", "es"),
    (" DEPORTES ", "es"), (" MOVISTAR ", "es"), ("ESPN DEPORTES", "es"),
    (" DAZN ES ", "es"), (" M+ ", "es"),
    (" ZDF ", "de"), (" ARD ", "de"), (" DAZN DE ", "de"),
    (" CANAL+ ", "fr"),
    (" SPORTTV ", "pt"), (" SPORT TV ", "pt"), (" GLOBO ", "pt"),
    (" RAI ", "it"), (" DAZN IT ", "it"),
    (" BEIN AR ", "ar"), (" BEIN MENA ", "ar"),
)

# Spanish country spellings common in the WC Telemundo/Peacock-Spanish feeds
# whose names carry no accent (e.g. "Estados Unidos", "Argelia"). Accented
# spellings are caught by _FOREIGN_ACCENT_CHARS.
_SPANISH_COUNTRY_HINTS = (
    " ESTADOS UNIDOS ", " ALEMANIA ", " INGLATERRA ", " CROACIA ", " SUIZA ",
    " COSTA DE MARFIL ", " ARGELIA ", " EGIPTO ", " MARRUECOS ", " JORDANIA ",
    " NORUEGA ", " SUECIA ", " DINAMARCA ", " POLONIA ", " GRECIA ", " RUSIA ",
    " UCRANIA ", " ESCOCIA ", " GALES ", " IRLANDA ", " CHEQUIA ",
)

# A foreign-language audio label ("Czech Feed", "Korean Commentary"): the team
# names are spelled in English but the COMMENTARY is not, so the English-team-
# name check would wrongly read it as English. #113: surfaced live on a WC
# channel where "TSN+ Czech Feed" / "Korean Feed" sorted ahead of the plain
# English FIFA feed. Matched as "<lang> <feed-noun>" so a team like "Czechia"
# (no feed noun) never trips it.
#
# "ENGLISH" IS in this map, unlike the pre-#206 version which deliberately
# omitted it: now that a code is returned rather than a foreign/not bit, an
# explicit "English Feed" is a positive English signal worth having.
_FEED_LANGUAGE_CODES = {
    "ENGLISH": "en", "SPANISH": "es", "FRENCH": "fr", "GERMAN": "de",
    "ITALIAN": "it", "PORTUGUESE": "pt", "CZECH": "cs", "KOREAN": "ko",
    "JAPANESE": "ja", "ARABIC": "ar", "DUTCH": "nl", "POLISH": "pl",
    "RUSSIAN": "ru", "TURKISH": "tr", "GREEK": "el", "DANISH": "da",
    "SWEDISH": "sv", "NORWEGIAN": "no", "CROATIAN": "hr", "SERBIAN": "sr",
    "CHINESE": "zh",
}
# Explicit commentary labels beat broadcaster and market hints. In particular,
# ESPN+ and ESPN Unlimited carry both English and Spanish broadcasts (#333).
_AUDIO_LANGUAGE_LABELS = (
    (re.compile(r"\bEN\s+ESPA[ÑN]OL\b|\((?:ESP|SPA)\)", re.I), "es"),
    (re.compile(r"\((?:ENG|EN)\)", re.I), "en"),
)
_FOREIGN_FEED_NOUNS = ("FEED", "COMMENTARY", "AUDIO", "COMMS")
# Compiled with a trailing word boundary: a bare substring test read "German
# Feedback Channel" as German, because "GERMAN FEED" is a prefix of "GERMAN
# FEEDBACK". The leading boundary matters less but costs nothing.
_FEED_LANGUAGE_MARKERS = tuple(
    (re.compile(r"\b" + lang + r"\s+" + noun + r"\b"), code)
    for lang, code in _FEED_LANGUAGE_CODES.items()
    for noun in _FOREIGN_FEED_NOUNS
)

# Country/language tag codes, validated against all 16,970 real stream names on
# a live instance (2026-08-31): 480 detections, ZERO false positives.
#
# TWO FORMS, and the split is load-bearing. Both were measured, not reasoned:
#   _LANG_TAG_DELIMITED  'DE: Magenta Sport 1', 'MX | TyC Sports', 'De: Sky
#                         Sport Bundesliga 2'. Case-INSENSITIVE, because the
#                         corpus really does carry 'De:'.
#   _LANG_TAG_BARE       'PT DAZN 4 (HD)', 'FR Ligue1+'. UPPERCASE ONLY. Lower
#                         it to case-insensitive and 'EFL36|No Scheduled Event'
#                         reads as NORWEGIAN, which is a real corpus row.
#
# DO NOT add "SE" either. It is Southeast in this domain ("SE Missouri", "SE
# Louisiana" -- 13 real rows) and has ZERO rows using it as a Swedish tag, so it
# is pure downside. It was in the first cut of this map and the corpus guard in
# tests/test_language_corpus.py is what caught it. Swedish still resolves via
# "Swedish Feed".
#
# The rule the guard enforces: a code may sit in this map only if it is NOT a
# measured domain term, OR the corpus shows it used as a genuine language tag.
# "NO" is the interesting case and it stays: it collides with "NO EVENT" (1588
# rows) AND has 38 real "NO:" rows in "Norway | Sports", and tag position is
# what separates them.
#
# DO NOT add "PL" to the map below. Premier League owns that token here: 20 real rows
# ('AU (STAN 97) | PL Saturday Wrap', 'PL Live') would all become Polish, and no
# positional tightening separates them. Polish still resolves via "Polish Feed".
#
# Codes must sit in TAG POSITION (start of name, or straight after a '|'). A
# looser predicate was measured first and was far worse: bare-delimited matching
# read 1588 'TSN+ 08: NO EVENT' rows as Norwegian, 'SE Missouri' and 'SE
# Louisiana' as Swedish, and 'Little Rock, AR' as Arabic.
# The vocabulary was ENUMERATED from the corpus, not guessed: every two-letter
# leading tag actually present was listed, then mapped. That is how CZ ("CZ:
# CANAL+ Sport", 21 rows in "Czech | Sports") was caught -- without it the
# CANAL+ broadcaster token won and the Czech CANAL+ read as FRENCH.
#
# DO NOT add "US". It looks like the obvious English tag and is not: all 6 real
# "US:" rows sit in "Latino | Sports" (US Spanish-language broadcasters), so
# mapping it to English would be wrong for every observed case. It also collides
# with the team name in a USMNT fixture, which is the same DO-NOT that keeps
# bare " US " out of _US_PROVIDER_TOKENS.
_LANG_TAG_TO_CODE = {
    # language tags
    "DE": "de", "TR": "tr", "IT": "it", "NL": "nl", "FR": "fr", "ES": "es",
    "NO": "no", "PT": "pt", "AR": "ar", "CZ": "cs",
    "RU": "ru", "JP": "ja", "KR": "ko", "CN": "zh", "DK": "da",
    # country tags whose language differs from the code
    "BR": "pt", "GR": "el", "CY": "el",
    "MX": "es", "PA": "es", "CO": "es", "PY": "es", "CR": "es", "CL": "es",
    "RD": "es", "PE": "es", "GT": "es",
    # English-speaking markets
    "AU": "en", "NZ": "en", "IE": "en", "UK": "en",
}
_LANG_TAG_CODES = tuple(_LANG_TAG_TO_CODE)
_LANG_TAG_ALTERNATION = "|".join(_LANG_TAG_CODES)
_LANG_TAG_DELIMITED = re.compile(
    r"(?:^|\|)\s*(" + _LANG_TAG_ALTERNATION + r")\s*(?::|\|)", re.I
)
# The lookahead admits a digit or an opening bracket as well as a letter:
# "DE 4K Sport" and "DE [FHD] Sport" are real name shapes, and rejecting them
# sent a German-tagged feed down the team-name inference, which reads it as
# ENGLISH. The uppercase-only CODE (no re.I on this pattern) is what keeps
# "| No Scheduled Event" from matching, NOT this lookahead.
_LANG_TAG_BARE = re.compile(
    r"(?:^|\|)\s*(" + _LANG_TAG_ALTERNATION + r")\s+(?=[A-Z0-9(\[])"
)


def _language_tag_code(name: str) -> Optional[str]:
    """Language code from an explicit country/language TAG, or None.

    See _LANG_TAG_CODES for the two accepted forms and why the bare form is
    case-sensitive while the delimited one is not.

    The EARLIEST tag by position wins, not whichever pattern is tried first.
    Trying delimited-then-bare made "DE Sky Sport | ES: Telemundo" resolve to
    Spanish, so changing a later tag from bare to colon-delimited could flip the
    answer, which is not a distinction the name is making.
    """
    matches = [
        m for m in (rx.search(name or "") for rx in (_LANG_TAG_DELIMITED, _LANG_TAG_BARE))
        if m
    ]
    if not matches:
        return None
    first = min(matches, key=lambda m: m.start())
    return _LANG_TAG_TO_CODE.get(first.group(1).upper())


def _detect_stream_language(
    name: str, home: str = "", away: str = ""
) -> Optional[str]:
    """Best-effort language of a stream from its NAME (#206).

    Returns a language code ("en", "de", "es", ...), the _LANG_NOT_EN sentinel
    (positively not English, specific language unknowable), or None (no signal).

    Checked strongest-evidence-first, and the ORDER MATTERS:

    1. An explicit audio label ("German Commentary", "En Español", "(ESP)").
    2. An explicit language/country tag ("DE:", "PT DAZN").
    3. A language-specific broadcaster (ZDF, Telemundo, RAI).
    4. A Spanish country spelling ("Estados Unidos").
    5. An accented letter -> _LANG_NOT_EN. Reliable that it is not English,
       useless for which language, so it must run AFTER 1-4 or it would mask
       a perfectly good specific answer.
    6. Both teams' ENGLISH name keywords present -> "en". WEAK, and last for a
       reason: it is inference, not evidence. Real Spanish feeds spell teams
       differently ("Turquía", "Estados Unidos"), which is what makes it work
       at all, and it is exactly why 'Arabia Saudí v. Uruguay' needs step 5 to
       run first.
    7. An explicit English broadcaster (BBC, ITV) -> "en", for feeds naming
       only one team ("WC2026: BBC Scotland").

    KNOWN BLIND SPOT, and it is the one #206 was filed about: a Bundesliga feed
    named 'Bayern Munich vs Dortmund' is textually identical in German and
    English, because the canonical English club names ARE the German ones. Step
    6 reads it as English and there is no name-based fix. That case is covered
    by per-group policy (_GROUP_POLICY_SETTING), not here. DO NOT "fix" it by
    dropping step 6; that would lose the WC Spanish-feed discrimination which
    is measured and real.
    """
    if not name:
        return None
    upper = name.upper()
    padded = f" {upper} "
    # 1. An explicit AUDIO label ("Spanish Feed") is the strongest evidence
    #    there is, and it beats a market tag: "AU | Spanish Feed" is Spanish
    #    audio on an Australian feed, and "MX | English Feed" is English audio
    #    on a Mexican one. Checking the tag first got both backwards.
    # Full audio phrases beat abbreviations that can also be athlete nationality.
    for marker, code in _FEED_LANGUAGE_MARKERS + _AUDIO_LANGUAGE_LABELS:
        if marker.search(upper):
            return code
    # 2. An explicit language/country tag ("DE:", "PT DAZN").
    tag = _language_tag_code(name)
    if tag:
        return tag
    # 3. A language-specific broadcaster (ZDF, Telemundo, RAI).
    for token, code in _LANG_PROVIDER_TOKENS:
        if token in padded:
            return code
    # 4. A Spanish country spelling ("Estados Unidos").
    if any(tok in padded for tok in _SPANISH_COUNTRY_HINTS):
        return "es"
    # 5. An explicit ENGLISH broadcaster, ABOVE the accent check. An accented
    #    proper noun is not evidence about commentary: "BBC | Sao Paulo vs
    #    Santos" with the a-tilde is a BBC feed, and treating the accent as
    #    decisive demoted it out of the English tier.
    if any(tok in padded for tok in _ENGLISH_PROVIDER_TOKENS):
        return "en"
    # 6. An accent -> positively not English, language unknowable. Must stay
    #    ABOVE the team-name inference: "Arabia Saudi v. Uruguay" with the
    #    i-acute matches the English tokens "Arabia" and "Uruguay", and the
    #    accent is the reliable tell. Measured live.
    if any(c in _FOREIGN_ACCENT_CHARS for c in name):
        return _LANG_NOT_EN
    # 7. Both teams' ENGLISH names present. WEAKEST, and last: it is inference,
    #    not evidence. See the KNOWN BLIND SPOT above.
    if home and away:
        from .matcher import _team_keywords
        home_hit = any(k.upper() in upper for k in _team_keywords(home))
        away_hit = any(k.upper() in upper for k in _team_keywords(away))
        if home_hit and away_hit:
            return "en"
    return None


def _parse_language_prefs(raw: Any) -> List[str]:
    """Split the comma-separated `language_preferences` setting into codes.

    Order-preserving and deduped, lowercased, since the value is an ordered
    preference list ("en, fr, es" prefers English, then French, then Spanish).
    Blank/None yields [], which callers read as "no language preference", i.e.
    the pre-#206 quality-only ordering.

    Deliberately does NOT validate against a known-code list. A user typing a
    code this plugin cannot detect gets no benefit, but also no error, and no
    stream is ever DROPPED for its language, so a typo costs ordering rather
    than availability. Rejecting unknown codes would mean shipping a closed
    vocabulary that every new detector has to be added to twice.
    """
    if not raw or not isinstance(raw, str):
        return []
    out: List[str] = []
    seen = set()
    for part in raw.split(","):
        code = part.strip().lower()
        # "en-US" / "en_GB" -> "en". A region subtag is a reasonable thing for a
        # user to type and the detector only ever produces primary subtags, so
        # without this the value parses fine and then never matches anything.
        code = code.replace("_", "-").split("-", 1)[0].strip()
        if not code or code in seen:
            continue
        seen.add(code)
        out.append(code)
    return out


def _rank_for_language(name: str, prefs: List[str], home: str = "", away: str = "") -> int:
    """Position of this stream's language in the user's preference list.

    Lower sorts earlier. With prefs ["en", "de"]: an English feed is 0, a German
    one 1, a signal-less one 2, and a Spanish one 3.

    _LANG_NOT_EN is ranked CONDITIONALLY, and this is the subtle part. It means
    "not English, language unknown". If the user asked only for English, that is
    positively unwanted. But if they asked for any non-English language, the
    stream might BE that language ('Bayern München' is an accented German name),
    so demoting it below the no-signal tier would be a guess against the user's
    stated interest. It lands in the no-signal tier instead.
    """
    if not prefs:
        return 0
    code = _detect_stream_language(name, home, away)
    if code is None:
        return len(prefs) + _LANG_RANK_NO_SIGNAL
    if code == _LANG_NOT_EN:
        wants_only_english = all(p == "en" for p in prefs)
        return len(prefs) + (
            _LANG_RANK_UNWANTED if wants_only_english else _LANG_RANK_NO_SIGNAL
        )
    if code in prefs:
        return prefs.index(code)
    return len(prefs) + _LANG_RANK_UNWANTED

def _us_broadcast_rank(name: str) -> int:
    """US-broadcast preference bucket: US English feed (0) vs everything else (1).
    Lower sorts earlier. Used ONLY as a tiebreak BELOW the quality key when
    stream_priority is "us_preferred", so it never promotes a lower-quality US
    feed over a higher-quality non-US one.

    A non-English language signal disqualifies a name even if it carries a US
    network token, so "ESPN Deportes" / Telemundo Spanish feeds are NOT ranked as
    the preferred US broadcast (the intent is the American ENGLISH feed). DO NOT
    add bare " US " / " USA " tokens to _US_PROVIDER_TOKENS: a USMNT fixture name
    ("USA vs Mexico") carries them as a TEAM and would mislabel a foreign feed.

    A name with NO language signal stays eligible; only a positive non-English
    detection disqualifies. That keeps the pre-#206 behaviour, where an
    unrecognised name was never treated as foreign, while newly catching a
    tagged feed like "DE: Sport 1" that the old accent/broadcaster check missed.
    """
    if not name:
        return _US_RANK_NON_US
    code = _detect_stream_language(name)
    if code is not None and code != "en":
        return _US_RANK_NON_US
    if any(tok in f" {name.upper()} " for tok in _US_PROVIDER_TOKENS):
        return _US_RANK_US
    return _US_RANK_NON_US


# Domestic North American broadcasts use the 59.94/60 Hz family. Do not apply
# this to international tours/competitions: native 50 fps is correct there.
_FULL_RATE_60_PREFIXES = frozenset({
    "NFL", "CFB", "NBA", "CBB", "WNBA", "NCAAW", "MLB", "NCAABSB",
    "NCAASBL", "NHL", "NCAAMSOC", "NCAAWSOC", "MLS", "NWSL", "NASCAR",
})


def _stream_quality_sort_key(stream_stats, name, sport_prefix=""):
    """Composite quality sort key for a stream. Lower tuple = sorted earlier.

    Tiers (most authoritative first):
      0. Valid ffprobe data: real height ≥ 240 and width ≥ 320.
         For domestic North American leagues, a measured 59.94/60 fps feed
         leads other measured/unknown cadences before resolution and bitrate.
         Otherwise sub-sort by -height (1080p before 720p), then -bitrate.
         Unknown fps keeps the old ordering; names/region never invent fps.
      1. No probe data at all (Dispatcharr never crawled this stream).
         Sub-sort by name-keyword bucket (UHD > FHD > HD > unknown > SD).
      2. Probe ran and got 0x0: typically a dead/broken stream. Sort last
         even if the name claims UHD, because the probe data overrides
         marketing.
    """
    stats = stream_stats or {}
    if stats:
        height = int(stats.get("height") or 0)
        width = int(stats.get("width") or 0)
        resolution = stats.get("resolution") or ""
        # Some prober runs only populate `resolution` (e.g. '1920x1080')
        # without separate width/height keys. Backfill from the string so
        # those streams don't get misclassified as probe-failed.
        if (not height or not width) and isinstance(resolution, str) and "x" in resolution:
            try:
                w_str, h_str = resolution.split("x", 1)
                if not width:
                    width = int(w_str)
                if not height:
                    height = int(h_str)
            except (TypeError, ValueError):
                pass
        if height >= 240 and width >= 320:
            bitrate = float(stats.get("ffmpeg_output_bitrate") or 0)
            cadence = 0
            if sport_prefix in _FULL_RATE_60_PREFIXES:
                try:
                    fps = float(stats.get("source_fps") or 0)
                except (TypeError, ValueError):
                    fps = 0
                cadence = 0 if 59 <= fps <= 61 else 1
            return (_PROBE_TIER_VALID, cadence, -height, -bitrate)
        if height == 0 or width == 0 or resolution == "0x0":
            return (_PROBE_TIER_FAILED, 0, 0, 0)
    return (_PROBE_TIER_NO_PROBE, 0, _stream_quality_rank(name), 0)


def _build_stream_pool(
    sources,
    explicit_stream_ids,
    game,
    *,
    field_event,
    home_kws,
    away_kws,
    select_streams_for_game,
    stream_model,
    lang_prefs,
    prefer_us,
    curated_ids,
    fallback_only_ids,
    excluded_ids,
):
    """Ordered stream ids to attach for one game, plus what was dropped and why.

    Returns (stream_ids, foreign_dropped, policy_dropped_ids). `foreign_dropped`
    is a count (a stream naming ANOTHER game, #162); `policy_dropped_ids` is a
    SET of distinct stream ids removed by `excluded_groups`, because two matched
    source channels can carry the same excluded stream and reporting it twice
    misstates how much the policy removed.

    Extracted from _action_apply and called BEFORE the placeholder decision,
    which is the whole point (#206 review). The pre-pass used to ask "does this
    source own any non-excluded stream?", but the pool ALSO applies the
    matchup-name gate, so a channel owning one excluded stream for THIS game
    plus one live stream for ANOTHER game passed the check and then donated
    nothing. That published a non-placeholder channel with zero streams and, for
    an existing channel, deleted its old membership on the way. Asking this
    function what would ACTUALLY be donated makes the two agree by construction.

    `select_streams_for_game` and `stream_model` are injected so this stays
    importable and unit-testable without Django.
    """
    pool = []                       # (sort_key, tiebreak, stream_id)
    seen: set = set()
    foreign_dropped = 0
    policy_dropped: set = set()

    for src_order, src in enumerate(sources):
        chan_streams = list(
            src.streams.all().only("id", "name", "stream_stats", "channel_group_id")
        )
        if field_event:
            keep_flags = [True] * len(chan_streams)
        else:
            keep_flags = select_streams_for_game(
                [s.name or "" for s in chan_streams], home_kws, away_kws,
            )
        for st, keep in zip(chan_streams, keep_flags):
            if not keep:
                foreign_dropped += 1
                continue
            if st.id in seen:
                continue
            seen.add(st.id)
            key = _pool_entry_key(
                st, st.name or src.name or "",
                lang_prefs=lang_prefs, prefer_us=prefer_us,
                home=game["home"], away=game["away"],
                sport_prefix=game.get("sport_prefix", ""),
                curated_ids=curated_ids,
                fallback_only_ids=fallback_only_ids,
                excluded_ids=excluded_ids,
            )
            if key is None:
                policy_dropped.add(st.id)
                continue
            pool.append((key, src_order, st.id))

    # Path C: attach the specific stream-name-matched streams, NOT their parent
    # channels' other (unrelated) streams. Ordered after the channel sources;
    # the sort below re-ranks the whole pool anyway, so the base offset is only
    # a stable tiebreak. De-duped against channel streams already pooled.
    if explicit_stream_ids:
        base = len(sources)
        # A cached id can name a stream that no longer exists (a provider drops
        # a feed between refresh and apply), and `by_id.get` then yields None.
        # That is why the caller must key the placeholder decision on THIS
        # function's result rather than on `explicit_stream_ids` being non-empty.
        by_id = {
            st.id: st for st in stream_model.objects
            .filter(id__in=explicit_stream_ids)
            .only("id", "name", "stream_stats", "channel_group_id")
        }
        for j, sid in enumerate(explicit_stream_ids):
            st = by_id.get(sid)
            if st is None or st.id in seen:
                continue
            seen.add(st.id)
            key = _pool_entry_key(
                st, st.name or "",
                lang_prefs=lang_prefs, prefer_us=prefer_us,
                home=game["home"], away=game["away"],
                sport_prefix=game.get("sport_prefix", ""),
                curated_ids=curated_ids,
                fallback_only_ids=fallback_only_ids,
                excluded_ids=excluded_ids,
            )
            if key is None:
                policy_dropped.add(st.id)
                continue
            pool.append((key, base + j, st.id))

    pool.sort()
    return [sid for _, _, sid in pool], foreign_dropped, policy_dropped


def _pool_entry_key(
    stream,
    display_name,
    *,
    lang_prefs,
    prefer_us,
    home,
    away,
    curated_ids,
    fallback_only_ids,
    excluded_ids,
    sport_prefix="",
):
    """Sort key for one candidate stream, or None when group policy EXCLUDES it.

    One helper for both pool-building branches (channel-donated streams and
    Path C stream-name matches) because the policy is identical for both: a
    user who excluded a group meant it regardless of how the stream was found.
    Two copies of this would be two places to forget a rule.

    Takes resolved ID SETS, not group names; see _streams_in_groups for why.
    Returning None here is a backstop, not the primary enforcement: the apply
    pre-pass already drops excluded streams before it decides whether a game is
    publishable at all.
    """
    if stream.id in excluded_ids:
        return None
    return _stream_sort_key(
        stream.stream_stats,
        display_name,
        lang_prefs=lang_prefs,
        prefer_us=prefer_us,
        home=home,
        away=away,
        curated=stream.id in curated_ids,
        fallback_only=stream.id in fallback_only_ids,
        sport_prefix=sport_prefix,
    )


def _stream_sort_key(
    stream_stats,
    name,
    lang_prefs=None,
    prefer_us=False,
    home="",
    away="",
    curated=False,
    fallback_only=False,
    sport_prefix="",
):
    """Ordering key for one stream in a matchup channel's fallback stack.

    Lower sorts earlier. Composed outside-in:

      1. GROUP POLICY (#206). A stream from a `fallback_only_groups` group is
         demoted below everything else. This is an explicit user instruction,
         so it outranks the inferred signal below it.
      2. LANGUAGE ELIGIBILITY (#333). A positively identified language that
         is absent from the preference list stays behind eligible or unknown
         feeds, even under us_preferred and even if curated. Unknown audio is
         still eligible: a high-quality unlabelled English feed must not sink
         below a lower-quality recognised English network.
      3. PROVENANCE (#206). User-curated inventory leads the global Path C
         sweep within a language-eligibility tier.
      4. LANGUAGE preference order, then QUALITY (native full-rate cadence
         for domestic North American leagues, resolution, bitrate).

    When prefer_us is True (stream_priority="us_preferred"), QUALITY leads
    within the eligibility/provenance tier and US English breaks quality ties.
    Language rank is a final sub-tiebreak. A 4K FOX or unlabelled feed still
    beats a 1080p TSN, but a known Spanish 4K feed cannot override "en".

    `lang_prefs` empty (the helper default) means no language preference and restores
    the pre-#206 quality-only ordering within a provenance tier. home/away are
    the game's English team names, needed by the detector's both-teams check.
    """
    prefs = lang_prefs or []
    language_rank = _rank_for_language(name, prefs, home, away) if prefs else 0
    unwanted_language = bool(prefs) and language_rank == len(prefs) + _LANG_RANK_UNWANTED
    provenance = (
        1 if fallback_only else 0,
        int(unwanted_language),
        _PROVENANCE_CURATED if curated else _PROVENANCE_UNCURATED,
    )
    quality = _stream_quality_sort_key(stream_stats, name, sport_prefix)
    if prefer_us:
        key = provenance + quality + (_us_broadcast_rank(name),)
        if prefs:
            key = key + (language_rank,)
        return key
    if prefs:
        return provenance + (language_rank,) + quality
    return provenance + quality


# ---------- timezone helpers ----------

# The zone provider feed names are stamped in ('@ Oct 16 8:27PM ET', '(10.16
# 7:00 PM ET)'). Part of the stale-name reference date in _build_epg_lookup.
_PROVIDER_STAMP_TZ = ZoneInfo("America/New_York") if ZoneInfo is not None else timezone.utc


def _resolve_tz(name: str):
    """Best-effort load a tz; falls back to UTC. Used for 'is_today' classification
    and for formatting kickoff times in the EPG description."""
    if not name:
        name = "UTC"
    if ZoneInfo is None:
        return timezone.utc
    try:
        return ZoneInfo(name)
    except Exception:
        return timezone.utc


def _is_today_local(start_utc: datetime, tz) -> bool:
    if start_utc.tzinfo is None:
        start_utc = start_utc.replace(tzinfo=timezone.utc)
    return start_utc.astimezone(tz).date() == datetime.now(tz).date()


def _format_kickoff(start_utc: datetime, tz) -> str:
    if start_utc.tzinfo is None:
        start_utc = start_utc.replace(tzinfo=timezone.utc)
    local = start_utc.astimezone(tz)
    today = datetime.now(tz).date()
    if local.date() == today:
        return f"Today {local.strftime('%-I:%M %p %Z')}"
    if local.date() == today + timedelta(days=1):
        return f"Tomorrow {local.strftime('%-I:%M %p %Z')}"
    return local.strftime("%a %b %-d, %-I:%M %p %Z")


def _format_matchup(home: str, away: str) -> str:
    """Team-pair string for EPG program titles. Plain `Home vs Away`:
    deliberately omits the ★ score prefix the channel name carries, so
    the EPG entry reads like a real broadcast EPG title rather than a
    debug breadcrumb."""
    return f"{home} vs {away}"


# Default duration for the past-event EPG slot when the scheduler is
# disabled OR has no valid scheduled_times. 12h is long enough to bridge
# overnight on any reasonable manual refresh cadence without making the
# past slot unbounded.
_PAST_SLOT_DEFAULT_DURATION = timedelta(hours=12)


def _live_window(g: Dict[str, Any], start_dt: datetime) -> Tuple[datetime, datetime]:
    """The game's "Live" EPG block: kickoff minus EPG_PRE_MIN through the game's
    estimated end. ONE definition shared by the EPG writer and the auto-record
    window (#216). A retry after an empty pregame outage starts at kickoff,
    inside this block; it must not return to the failed pregame span. Recording
    the Upcoming block instead is #145.
    """
    prog_start = start_dt - timedelta(minutes=EPG_PRE_MIN)
    # DO NOT compute this as start_dt + EPG_POST_HOURS. That is a flat
    # 4h for every sport, while the reaper dates a game's end with the
    # PER-GAME window (_game_end_utc -> _epg_match_window: 2.5h for
    # league soccer, 3h for a soccer knockout, 24h for boxing). The two disagreed, so a soccer channel
    # was reaped at start+2.5h+remove_after while its own live programme
    # still claimed the match ran to start+4h: exactly the failure
    # _game_end_utc's docstring warns about, and a second duration table
    # of the kind that docstring forbids. Deriving it from the same
    # function makes them incapable of drifting.
    # Bounded by BOTH: the per-sport end estimate the reaper uses, and
    # the display default. Taking the minimum satisfies the invariant
    # this whole thing rests on (prog_end <= reap_at, since
    # reap_at = _game_end_utc + a non-negative delay) WITHOUT importing
    # the match window's generosity into a user-facing duration.
    # _epg_match_window is a MATCH-RECALL prefilter: boxing's +24h
    # absorbs a feed whose start times can be a day off, and using it
    # raw here would label a card "live" for 24 hours. Soccer's windows
    # (2.5h league, 3h knockout, #257) are genuinely shorter than the
    # 4h default, so the min still fixes the soccer case that motivated
    # this (a channel reaped 30 minutes before its own live row ended).
    # _published_guide_end reads prog_end from here too; DO NOT recompute
    # it there.
    _display_end = start_dt + timedelta(hours=EPG_POST_HOURS)
    _sport_end = _game_end_utc(g)
    prog_end = min(_sport_end, _display_end) if _sport_end else _display_end
    return prog_start, prog_end


# The Upcoming entry's title prefix. One constant for the writer below and
# _is_upcoming_title, which apply's on-air fallback (#264) reads it back with.
_UPCOMING_TITLE_PREFIX = "Upcoming: "


def _is_upcoming_title(title: Optional[str]) -> bool:
    """Whether `title` is an Upcoming entry _build_program_title wrote, with or
    without its recording dot."""
    t = title or ""
    dot = f"{recording_policy.DOT} "
    if t.startswith(dot):
        t = t[len(dot):]
    return t.startswith(_UPCOMING_TITLE_PREFIX)


def _build_program_title(state: str, matchup: str, kickoff_local: str, recording: bool = False) -> str:
    """ProgramData.title for one of the three EPG windows on a virtual
    channel. `state` is `"upcoming"` / `"live"` / `"past"`. Truncates
    to 255 chars (the ProgramData column width) with ellipsis.

    `recording` prefixes the 🔴 on the Upcoming and Live blocks (#216). Never
    on Past: by then the recording is over, and a dot there reads as "will
    record". The caller derives it from the channel's actual Recording rows."""
    if state == "upcoming":
        title = (f"{_UPCOMING_TITLE_PREFIX}{matchup}, {kickoff_local}" if kickoff_local
                 else f"{_UPCOMING_TITLE_PREFIX}{matchup}")
    elif state == "live":
        title = f"{matchup} ᴸᶦᵛᵉ"
    elif state == "past":
        title = f"Past: {matchup}"
    else:
        raise ValueError(f"unknown EPG window state: {state!r}")
    if recording and state in ("upcoming", "live"):
        title = f"{recording_policy.DOT} {title}"
    if len(title) > 255:
        title = title[:252] + "..."
    return title


def _compute_past_slot_end(
    prog_end_utc: datetime,
    settings: Dict[str, Any],
    reap_at: Optional[datetime] = None,
) -> datetime:
    """End time for the post-event EPG slot: the moment this channel goes away.

    The slot bridges the final whistle to the apply that DROPS the channel, so
    the guide doesn't go blank in between. Its end must therefore track the
    channel's real lifetime.

    **NEVER LET THIS RUN PAST `reap_at`.** Whatever we publish here is a
    game-NAMED programme bound to this channel's number, and Dispatcharr's
    outputs key the guide on that number alone (Xtream Codes hardcodes
    `epg_channel_id = str(channel_num_int)`; M3U/XMLTV default to it). Once the
    reaper deletes the channel, that number is free and, under compact
    numbering, is handed straight to another game. A past row still running is
    then "Final: <old game>" sitting on a number that now belongs to a
    different match, and any client holding a guide fetched before the handover
    renders it over the new game. That is issue #117, and it is not caused by
    reusing the number: it is caused by publishing a programme that outlives
    the channel it describes.

    Bounding by the reap deadline makes the last programme we ever publish for
    a game end at exactly the moment its number becomes available, so the
    handover is safe BY CONSTRUCTION and needs no quarantine, no widened range
    and no extra bookkeeping. A stale client sees no programme, never the wrong
    one, which is the failure mode we can actually live with.

    `reap_at` is None when reaping is off (`remove_finished_after_minutes = 0`)
    or the game carries no usable start time. Then the channel really does
    survive to the next refresh and the original bound is the correct one. The
    CALLER is responsible for passing None in the reaping-off case: this
    function cannot distinguish it, because `_game_reap_at_utc(g, 0)` returns
    game-end rather than None.

    The deadline is ELIGIBILITY, not a guarantee of deletion, so "the row ends
    when the channel does" is the intent rather than a promise. A channel kept
    past it (an active recording, per #146) or a reap that backs off on the lock
    shows a blank guide until the next apply rewrites it. That is the safe
    direction: blank is a channel with nothing to say, while the alternative is
    a finished game's name presented as the live one on a number that now
    belongs to someone else.

    A caller that gets back a value equal to `prog_end_utc` should write NO past
    row: the window is empty, and a zero-width programme is not rejected by
    Dispatcharr, merely never current and serialised into the XMLTV as-is.

    Falls back to prog_end + 12h when:
      - auto_refresh is disabled (no scheduled refreshes coming), OR
      - scheduled_times is empty / malformed (defensive).

    Returns a UTC datetime to match the ProgramData column convention.
    """
    if prog_end_utc.tzinfo is None:
        prog_end_utc = prog_end_utc.replace(tzinfo=timezone.utc)

    def _bounded(end: datetime) -> datetime:
        # Clamp to the reap deadline, then FLOOR at prog_end. The floor is a
        # separate step on purpose: folding it into the clamp
        # (min(end, max(ra, prog_end))) bounds the reap side but leaves `end`
        # itself free to land before prog_end, which _next_fire_time really can
        # do on a DST fall-back day (it builds the wall time with fold=0, so an
        # 01:30 target compares as future against an 01:15 that is already in
        # the second pass). That produced a NEGATIVE-width row. Dispatcharr has
        # no constraint rejecting one and its XMLTV writer serialises it
        # verbatim, so nothing downstream would have complained.
        if reap_at is not None:
            ra = reap_at if reap_at.tzinfo else reap_at.replace(tzinfo=timezone.utc)
            end = min(end, ra)
        return max(end, prog_end_utc)

    if not settings.get("auto_refresh_enabled", False):
        return _bounded(prog_end_utc + _PAST_SLOT_DEFAULT_DURATION)
    tz = _resolve_tz(settings.get("local_timezone", "UTC"))
    times = _parse_scheduled_times(settings.get("scheduled_times", _DEFAULT_SCHEDULED_TIMES))
    if not times:
        return _bounded(prog_end_utc + _PAST_SLOT_DEFAULT_DURATION)
    prog_end_local = prog_end_utc.astimezone(tz)
    next_fire = _next_fire_time(times, tz, now=prog_end_local)
    if next_fire is None:
        return _bounded(prog_end_utc + _PAST_SLOT_DEFAULT_DURATION)
    return _bounded(next_fire.astimezone(timezone.utc))


# ---------- file helpers ----------

def _read_key(path: str) -> str:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read().strip()
    except FileNotFoundError:
        return ""


def _resolve_key(settings: Dict[str, Any], setting_id: str, *fallback_paths: str) -> str:
    """Look up an API key. Setting value (from plugin UI) wins; falls back to
    on-disk file(s) (chmod 600) in order. Returns "" if nothing is present.
    Variadic fallbacks so callers can chain multiple file paths in one call.
    """
    val = settings.get(setting_id) or ""
    if isinstance(val, str) and val.strip():
        return val.strip()
    for path in fallback_paths:
        v = _read_key(path)
        if v:
            return v
    return ""


def _read_cache() -> Dict[str, Any]:
    """The last refresh's cache, or the empty shape when there is none to read.

    Missing, unreadable (bad JSON, bad UTF-8) and non-object files all return
    `{"games": [], "refreshed_at": None}`, so every caller can `.get()` without
    guarding. DO NOT add `_EMPTY_SLATE_KNOWN_KEY` to this shape: its absence
    is what stops apply publishing it as an empty slate and deleting every
    channel the plugin owns (_cache_has_slate), and the `None` stamp is what
    apply's toast reads to say "run refresh first".
    """
    try:
        with open(CACHE_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (FileNotFoundError, ValueError):
        # ValueError covers json.JSONDecodeError and UnicodeDecodeError.
        data = None
    if isinstance(data, dict):
        return data
    return {"games": [], "refreshed_at": None}


# True on a cache whose writer KNEW what the slate it replaced held, which is
# what makes an EMPTY `games` list safe to publish (#241). See _cache_has_slate.
_EMPTY_SLATE_KNOWN_KEY = "empty_slate_known"
# How many games the last refresh left out for scoring below the Minimum score
# (#313), so Show current state can say why a list is short or empty.
_BELOW_MIN_SCORE_KEY = "below_min_score"


def _cache_has_slate(cache: Dict[str, Any]) -> bool:
    """True when `cache` is a slate apply may publish, EVEN AN EMPTY ONE (#241).

    A non-empty `games` list is a slate, as it always was. An EMPTY one is a
    slate only when its writer set `_EMPTY_SLATE_KNOWN_KEY`: a refresh that
    either built on a vouched cache or heard back from every source
    (`_slate_known`), and the reaper, which carries forward the answer of the
    slate it is emptying (`_cache_vouched`), which apply stamps once it has
    published that slate for real (`_vouch_published_slate`). Publishing an empty slate
    deletes every channel the plugin owns, and the only defence against doing
    that during a source outage is _rows_to_hold carrying the previous games
    forward, which needs the previous slate. Everything else is refused:
    `_read_cache`'s shape for a missing or unreadable file, `games` not a list,
    a pre-#241 empty cache (no key: nothing says how it was written), and an
    empty refresh after the cache was lost (cache.json gone when the plugin
    folder is replaced on upgrade) with a source failing.

    DO NOT relax this to "games is a list" or "refreshed_at is set": each of
    those accepts a cache an outage could have produced.
    """
    games = cache.get("games")
    if not isinstance(games, list):
        return False
    return bool(games) or cache.get(_EMPTY_SLATE_KNOWN_KEY) is True


def _cache_vouched(cache: Dict[str, Any]) -> bool:
    """Whether `cache` lists everything the plugin may have on air, so a later
    writer that starts from it can vouch for an empty result too.

    Stricter than _cache_has_slate: a NON-empty slate is published whatever
    its key says, but one written `empty_slate_known: false` (cache lost during
    an outage) may omit a live channel, and that doubt must travel with it to
    the reaper and to the next refresh, until an apply publishes it and
    stamps it (_vouch_published_slate). DO NOT use _cache_has_slate here: it
    launders the doubt away, and an empty slate built on such a cache would
    delete the channel it omitted. A cache from before the key existed is
    vouched when non-empty (its own refresh read the cache before it) and not
    when empty (nothing says how it was written)."""
    games = cache.get("games")
    if not isinstance(games, list):
        return False
    return cache.get(_EMPTY_SLATE_KNOWN_KEY, bool(games)) is True


def _vouch_published_slate(cache: Dict[str, Any]) -> bool:
    """Record that apply has just published `cache` for real, so it now lists
    everything the plugin has on air and `_cache_vouched` holds (#241).

    Why apply may vouch: its stale reap deletes every plugin channel the slate
    does not list, so once a non-dry-run apply has finished with no stale
    channel kept for an active recording (the caller checks), no channel on
    air can be missing from the slate. Without this, an unvouched slate (cache.json
    lost, which Dispatcharr's plugin import does on every upgrade by replacing
    the folder) stays unvouched for good: a real install always has a source
    answering with no games (a tournament out of season), so `_slate_known`
    never sees zero outages, and every later refresh and reap inherits the
    doubt, which re-opens #241 for as long as the install runs.

    Writes only when the cache on disk is still the one apply read (same
    `refreshed_at` and `reaped_at`; refresh and reap each change one of those
    whenever they change `games`). Apply runs under the scheduler lock, so a
    mismatch means the lock failed open and another writer got in; vouching
    for ITS slate would be a guess, so this leaves it alone. Returns whether
    the stamp was written."""
    on_disk = _read_cache()
    identity = ("refreshed_at", "reaped_at")
    if any(on_disk.get(k) != cache.get(k) for k in identity):
        logger.warning(
            "[ranked_matchups] apply: cache.json changed during apply; not "
            "marking the slate it published as vouched (#241)"
        )
        return False
    on_disk[_EMPTY_SLATE_KNOWN_KEY] = True
    _write_cache(on_disk)
    return True


def _slate_known(prior_cache: Dict[str, Any], outage_labels: set, unaccounted: int = 0) -> bool:
    """Whether a refresh can vouch for an empty result (`_EMPTY_SLATE_KNOWN_KEY`).

    Yes when the previous cache was vouched (so _rows_to_hold could carry
    anything a failed source dropped), or when no source failed, came back
    empty or lost a day (so there is nothing an outage could have dropped)
    AND no channel the hold could not see is still running its guide
    (`unaccounted == 0`, see _published_rows). The second half matters
    because a source that answered still omits games that have kicked off
    (ncaaf.py, mlb.py), and only the hold keeps those: a channel published
    before apply stamped its rows (#264) may be one, and a vouched slate
    turns off apply's fallback that would keep it. `outage_labels` is every
    label _rows_to_hold treats as an outage, the lost-day ones included."""
    if _cache_vouched(prior_cache):
        return True
    return not outage_labels and unaccounted == 0


# ProgramData.custom_properties key under which apply stamps the cache row a
# channel's LIVE guide entry was written from (#264). The DB is then a second
# record of the published slate that survives what cache.json does not: the
# plugin folder replaced on upgrade (Dispatcharr's plugin import does that),
# or a damaged file. Read back by _published_rows. Namespaced, because
# Dispatcharr's XMLTV writer reads its own keys from the same dict
# (categories, episode, ...); any other key is ignored there.
_PUBLISHED_ROW_KEY = "ranked_matchups_row"


def _finite_json(value: Any) -> Any:
    """`value` with every NaN or infinite float replaced by None. Python's json
    writes those as the bare tokens NaN / Infinity, which Postgres jsonb
    refuses ("invalid input syntax for type json")."""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {k: _finite_json(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_finite_json(v) for v in value]
    return value


def _published_row_stamp(row: Dict[str, Any]) -> Dict[str, Any]:
    """The custom_properties apply writes on a live guide entry. The row goes
    through JSON first: JSONField's encoder rejects a datetime that the cache
    writer (default=str) would have accepted, and a failed stamp would fail
    the whole apply transaction. For the same reason a non-finite float (a
    score or probability that came out NaN) is stamped as null: cache.json
    accepts NaN, jsonb does not."""
    return {_PUBLISHED_ROW_KEY: _finite_json(json.loads(json.dumps(row, default=str)))}


def _published_rows() -> Tuple[List[Dict[str, Any]], int]:
    """The cache rows apply stamped on the channels it has on air (#264), and
    how many channels the hold cannot see but apply's fallback still keeps:
    no usable stamp (published before the stamp existed, or by a dry run),
    and a guide that has not ended (_kept_by_guide). See _published_guide for
    which stamps count. Read-only.

    DO NOT catch a DB error here: a refresh that cannot read what is on air
    must fail (no cache written, so no apply follows), not carry on as if
    nothing were."""
    now = datetime.now(timezone.utc)
    guide = _published_guide(_owned_published_channels(), now)
    rows = [stamp for stamp, _progs in guide.values() if stamp is not None]
    unaccounted = sum(
        1 for stamp, progs in guide.values()
        if stamp is None and _kept_by_guide(stamp, progs, now)
    )
    return rows, unaccounted


def _prior_games(prior_cache: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], int]:
    """The previous slate the refresh's hold starts from (#240, #264), and how
    many channels on air it could not describe (for _slate_known).

    A vouched cache lists everything on air, so it is used alone, as before.
    Otherwise (cache.json missing, unreadable, or written while it could not
    vouch) the rows apply stamped into the DB are added to whatever the cache
    still lists, the cache's copy first: a channel the cache does not name can
    still be live, and without its row nothing holds it. DO NOT drop the DB
    half: Dispatcharr's plugin import replaces the plugin folder on every
    upgrade, cache.json with it, and the first refresh after that, with one
    source failing, deleted that source's live channels (#264)."""
    games = [g for g in (prior_cache.get("games") or []) if isinstance(g, dict)]
    if _cache_vouched(prior_cache):
        return games, 0
    published, unaccounted = _published_rows()
    seen = {_build_marker_key(g) for g in games}
    added = [r for r in published if _build_marker_key(r) not in seen]
    if added:
        logger.info(
            "[ranked_matchups] refresh: cache.json cannot vouch for the slate "
            "on air; %d published game(s) read back from the DB for the hold",
            len(added),
        )
    return games + added, unaccounted


def _write_cache(data: Dict[str, Any]) -> None:
    # Several processes write here at once (a uwsgi worker, the scheduler's
    # pipeline subprocess, the reaper's); write_json_atomic is what keeps one
    # from publishing another's half-written cache.
    write_json_atomic(
        CACHE_PATH, data, indent=2, sort_keys=False, ensure_ascii=False, default=str,
    )


# ---------- settings parsing ----------

def _series_key(sport_prefix: Optional[str], home: str, away: str) -> Tuple[str, frozenset]:
    """One matchup, whichever side is home. Shared by _dedup_series_games and
    the refresh's on-air hold (#240), which must agree on what a series is."""
    return (sport_prefix or "", frozenset({home, away}))


def _dedup_series_games(games: List[Any], sources: List[Any]) -> Tuple[List[Any], List[Any], int]:
    """Collapse a best-of-N playoff series to its next-scheduled game.

    NHL / NBA / MLB / NCAA-tournament source `fetch_upcoming` calls
    return every scheduled game in a series: including future entries
    whose date is a placeholder for "Game 5/6/7 IF NEEDED". The user
    sees that as 4-7 redundant virtual channels for the same matchup.
    Group rows by `(sport_prefix, frozenset({home, away}))` and keep
    the one with the earliest `start_time`; drop the rest. Returns
    `(deduped_games, deduped_sources, n_dropped)` preserving the
    parallel-index relationship between games and sources.

    DO NOT key on `(sport_prefix, home, away)` with order preserved:
    NHL playoff Games 2 and 4 swap home-ice (the lower-seed gets
    "Carolina at Montreal" alternating with "Montreal at Carolina")
    and a strict ordered key would treat them as distinct.

    League sources also flow through this: same team-pair appearing
    twice in a 7-day lookahead is genuinely rare (would have to be a
    midweek + weekend cup pairing, or a replay), and "show only the
    next one" is the same UX as for playoffs. If a future scenario
    needs both, the dedup needs to grow a `keep_all` opt-out signal
    on the source contract; for now the curation rule is "one channel
    per matchup, soonest first."
    """
    if not games:
        return [], [], 0
    by_key: Dict[Tuple[str, frozenset], int] = {}
    for idx, g in enumerate(games):
        key = _series_key(getattr(g, "sport_prefix", ""), getattr(g, "home", ""),
                          getattr(g, "away", ""))
        prior_idx = by_key.get(key)
        if prior_idx is None:
            by_key[key] = idx
            continue
        # Pick the chronologically earlier of (existing, current).
        # GameRow.start_time is timezone-aware UTC (parse_iso_utc
        # contract); direct comparison is safe.
        prior = games[prior_idx]
        cur_start = getattr(g, "start_time", None)
        prior_start = getattr(prior, "start_time", None)
        if cur_start is not None and (prior_start is None or cur_start < prior_start):
            by_key[key] = idx
    keep_indices = sorted(by_key.values())
    deduped_games = [games[i] for i in keep_indices]
    deduped_sources = [sources[i] for i in keep_indices]
    return deduped_games, deduped_sources, len(games) - len(deduped_games)


RECORDED_TEAMS_SETTING = "recorded_teams"


def _dedup_names(names: List[str]) -> List[str]:
    """Order-preserving, case-insensitive dedupe of a team-name list."""
    seen, out = set(), []
    for n in names:
        k = n.casefold()
        if k not in seen:
            seen.add(k)
            out.append(n)
    return out


def _is_forced_row(row: Dict[str, Any]) -> bool:
    """A cached game that must be applied whatever the cap: a favorite, or a
    recorded team (#216)."""
    return bool(row.get("favorites_matched")) or bool(row.get("recorded_matched"))


def _split_applied(payload: List[Dict[str, Any]], max_games: int) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Split the scored, sorted payload into (applied, bench).

    The first `max_games` rows are applied, PLUS every forced row beyond them.
    DO NOT go back to a plain `payload[:max_games]` slice. The refresh cap keeps
    favorites past `retain`, but the slice then benched any favorite that sorted
    below `max_games` (the sort is today-first, so a favorite playing tomorrow
    lands after a full slate of today's games) and it got no channel at all,
    despite the Favorites help text promising it is always shown. A recorded
    team benched the same way would never be recorded. Order is preserved.
    """
    applied, bench = [], []
    for i, row in enumerate(payload):
        (applied if i < max_games or _is_forced_row(row) else bench).append(row)
    return applied, bench


def _parse_favorites(raw: str) -> List[str]:
    if not raw:
        return []
    return [t.strip() for t in raw.split(",") if t.strip()]


# Curation presets (#9). Each preset bundles a Weights tuning + a max_games
# cap so users don't have to tune 9 individual knobs to get a "vibe":
#
# - "manual": read the Scoring weights + max_games settings (V0 behavior).
# - "high_curation": narrow to ~10 high-leverage games; weights emphasize
#   structural importance + rank, downweight favorites/spread so they don't
#   dominate the list when the user wants tight curation.
# - "balanced": ~25 games with default weights: mirrors the v0 default.
# - "high_coverage": ~50 games with permissive weights so smaller-stakes
#   matchups still show up even on quiet days.
#
# Manual mode and a non-manual preset are mutually exclusive in spirit but
# not enforced. Picking a preset overrides the Scoring weights + max_games
# settings during refresh; users who tune individual knobs should leave the
# preset on "manual".
_CURATION_PRESETS: Dict[str, Dict[str, float]] = {
    "high_curation": {
        "rank": 1.5, "spread": 2.0, "favorite": 4.0, "rivalry": 1.5,
        "tournament": 2.0, "narrative": 0.0, "importance": 4.0,
        "max_games": 10,
    },
    "balanced": {
        # Mirrors Weights() dataclass defaults: kept here for the SAME
        # reason _build_weights pulls from Weights(): if defaults change,
        # the "balanced" preset SHOULD track them. DRY check pinned by tests.
        "rank": 1.0, "spread": 3.0, "favorite": 6.0, "rivalry": 2.0,
        "tournament": 1.5, "narrative": 0.0, "importance": 3.0,
        "max_games": 25,
    },
    "high_coverage": {
        "rank": 0.7, "spread": 4.0, "favorite": 8.0, "rivalry": 2.5,
        "tournament": 1.0, "narrative": 0.0, "importance": 2.5,
        "max_games": 50,
    },
}


def _build_weights(settings: Dict[str, Any]):
    # Source of truth for default values is scoring.Weights's dataclass
    # declaration. Do NOT duplicate the numbers here: when a default
    # changes, the duplicate ALWAYS gets missed and the runtime silently
    # uses the old value until somebody runs the tests.
    from .scoring import Weights
    d = Weights()

    # Preset path: if a non-manual preset is selected, the Scoring weights
    # setting is IGNORED and the preset bundle wins. Manual (or any
    # unrecognized preset name) falls through to the user's weights so
    # power-users keep their tuning.
    preset_key = str(settings.get("curation_preset", "manual") or "manual").lower()
    if preset_key != "manual" and preset_key in _CURATION_PRESETS:
        p = _CURATION_PRESETS[preset_key]
        return Weights(
            rank=float(p["rank"]),
            spread=float(p["spread"]),
            favorite=float(p["favorite"]),
            rivalry=float(p["rivalry"]),
            tournament=float(p["tournament"]),
            narrative=float(p["narrative"]),
            importance=float(p["importance"]),
        )

    # Manual path: the "Scoring weights" text (#208, which replaced seven
    # weight_<name> number fields), with a stored legacy weight_<name> filling
    # any weight the text does not name on an install saved before #208. A
    # weight named nowhere keeps the dataclass default.
    overrides, problems = merged_settings.weight_overrides(settings)
    for problem in problems:
        logger.warning("[ranked_matchups] ignoring scoring weight %s", problem)
    return Weights(**{name: overrides.get(name, getattr(d, name))
                      for name in merged_settings.WEIGHT_NAMES})


def _league_weights(settings: Dict[str, Any], sources: Sequence[Any]) -> Dict[str, float]:
    """The League weights setting (#309) as {casefolded sport_prefix:
    multiplier}, keeping only codes one of THIS refresh's `sources` emits.

    Read whatever the Curation preset: a preset bundles signal weights and a
    list length, and how much the user cares about a league is neither.

    A code no built source emits is logged and dropped, not applied: it is a
    typo or a league switched off, and saying which is the only feedback the
    user gets (an unknown code otherwise does nothing, silently). Every
    problem is a warning, never a raise, so a bad entry costs that entry and
    not the refresh."""
    weights, problems = merged_settings.parse_league_weights(
        settings.get(merged_settings.LEAGUE_WEIGHTS_SETTING))
    for problem in problems:
        logger.warning("[ranked_matchups] ignoring league weight %s", problem)
    emitted = {str(getattr(src, "sport_prefix", "") or "").casefold() for src in sources}
    unknown = sorted(code for code in weights if code not in emitted)
    if unknown:
        logger.warning(
            "[ranked_matchups] ignoring league weight(s) for %s: no enabled league "
            "uses that code (the code is the one at the start of each channel name)",
            ", ".join(unknown),
        )
    return {code: w for code, w in weights.items() if code in emitted}


DEFAULT_MAX_GAMES = 25

# Seconds of network time apply's pre-pass may spend per game, ENFORCED as a
# total: the pre-pass gets this times the number of games as one wall-clock
# budget (_http.NetworkBudget, #271), and once it is spent every remaining
# cosmetic fetch (LLM description, SportsDB thumb, game-thumbs composite,
# league badge) is skipped and takes the fallback its own failure already
# takes. The figure is the SportsDB path's sum of timeouts: the LLM description
# (llm_descriptions ANTHROPIC_TIMEOUT_S = 30), the thumb search (logos
# _HTTP_TIMEOUT_S = 10) and its download (logos _DOWNLOAD_TIMEOUT_S = 15). It
# is NOT an estimate of one game's worst case any more: a game that also falls
# through to game-thumbs and the badge can spend more, and the budget is what
# stops a slate of those from outrunning the lock. The pre-pass can overrun the
# total by at most the one call in flight when it runs out (30s).
#
# Inside the pipeline child the allowance is also capped at the child's
# remaining life minus APPLY_WRITE_RESERVE_SECONDS: tasks.py kills the child at
# _SUBPROCESS_TIMEOUT_SECONDS (25 min) whatever this says, and auto_pipeline
# spends part of that on refresh first. Without the cap a large slate (28+
# games x 55s > 1500s) would run the child out before the budget ever
# skipped anything, and apply would die without publishing.
#
# A named constant because MAX_GAMES_CEILING is DERIVED from it and a test
# asserts the derivation still holds; leaving it as a literal in a comment let
# the two drift silently. Re-derive both if any of those three timeouts change.
APPLY_PREPASS_WORST_CASE_SECONDS_PER_GAME = 30 + 10 + 15

# What apply keeps for itself after the pre-pass, inside the pipeline child:
# the one fetch in flight when the budget runs out (up to 30s) plus the DB
# writes. Generous on purpose: the writes are a 0.55s transaction (#137) plus
# the sweeps, and a whole live auto_pipeline (refresh AND apply) took 382s on
# 2026-10-11.
#
# It is also the least time left in the child for apply to START, and to
# commit its first recording cancellation (_apply_time_short): a slow refresh
# in auto_pipeline can leave apply seconds to live, and a kill that lands
# after a committed cancellation but before the main transaction leaves the
# cancelled recording's replacement unwritten until the next run.
APPLY_WRITE_RESERVE_SECONDS = 120


def _apply_time_short(before: str, dry_run: bool) -> Optional[Dict[str, Any]]:
    """None when apply may go on; otherwise the error result to return.

    Inside the pipeline child, apply must not begin a step it cannot finish
    before tasks.py kills the child. Below APPLY_WRITE_RESERVE_SECONDS it
    stops and says so, and its result carries tasks.APPLY_STOPPED_FOR_TIME,
    so tasks.run_pipeline_subprocess re-runs it at once in a fresh child when
    it came from auto_pipeline (a standalone apply or reap is left to the next
    run; reap's pending path finishes it).
    A dry run is never stopped: it writes nothing, so a kill costs nothing.
    Outside a child (no deadline) nothing is ever stopped.

    120s is about three times the slowest whole live apply (5.8s to 39.4s
    over the 12 runs logged 2026-10-11, network fetches included). No time
    check can bound a query blocked on a lock; a kill that still lands after
    a cancellation is repaired by the next apply (see the cancellation step).
    """
    if dry_run:
        return None
    left = tasks.pipeline_child_seconds_left()
    if left is None or left >= APPLY_WRITE_RESERVE_SECONDS:
        return None
    message = (
        f"Apply stopped {before}: not enough time left in this pipeline run "
        f"({int(max(left, 0.0))}s; it keeps {APPLY_WRITE_RESERVE_SECONDS}s to finish). "
        "No recording was cancelled and the slate was not published; it is "
        "applied again in a fresh pipeline run, or by the next one."
    )
    logger.warning("[ranked_matchups] %s", message)
    return {"status": "error", "message": message, tasks.APPLY_STOPPED_FOR_TIME: True}

# Hard ceiling on max_games, derived from the scheduler-lock budget rather than
# picked for roundness.
#
# max_games multiplies the per-game pre-pass above, which #136 hoisted OUT of
# the DB transaction and therefore INTO the window where the lock is held. The
# budget is _SCHEDULER_LOCK_TTL_SECONDS (90 min) minus
# tasks._SUBPROCESS_TIMEOUT_SECONDS (25 min) = 65 min for the apply half; at
# 55s/game that is ~70 games. 60 leaves margin for the DB work itself.
#
# Exceeding the budget is not a slow run, it is a CORRECTNESS failure: the lock
# expires mid-apply and a second run starts against the same rows (#155). DO NOT
# raise this without raising _SCHEDULER_LOCK_TTL_SECONDS to match;
# TestSchedulerLockOwnership::test_ttl_exceeds_the_subprocess_timeout fails if
# the two stop being consistent.
MAX_GAMES_CEILING = 60


# Minimum score (#313): an OPT-IN floor on the displayed 0-10 score, default 0 =
# off. Low-scored filler games are intended by default (a thin slate should fill
# the list, not empty it), so DO NOT make this default-on, and DO NOT apply it to
# favorites, recorded teams or a game held on air: the cap's own forced set.
MIN_SCORE_SETTING = "min_score"
MAX_MIN_SCORE = 10.0


def _meets_min_score(final: Optional[float], min_score: float) -> bool:
    """Whether a game's score clears `min_score`, judged on the score as the
    channel name DISPLAYS it (naming.format_score), so 1.96, shown as 2.0,
    clears a floor of 2. Always true when the setting is off."""
    if min_score <= 0:
        return True
    from .naming import format_score
    return float(format_score(final or 0.0)) >= min_score


def _resolve_min_score(settings: Dict[str, Any]) -> float:
    """`min_score`, clamped to [0, 10]; blank, non-numeric or non-finite reads
    as 0 (off) instead of raising out of refresh. Independent of Curation
    preset: a preset bundles signal weights and a list length, not a floor."""
    return max(0.0, min(_float_setting(settings, MIN_SCORE_SETTING, 0.0), MAX_MIN_SCORE))


def _resolve_max_games(settings: Dict[str, Any]) -> int:
    """Returns max_games for the curated list, honoring an active preset.

    Non-manual preset → preset's max_games cap wins over individual setting.
    Manual / unrecognized → read the user's max_games setting (default 25,
    matching the balanced preset).

    Clamped to [1, MAX_GAMES_CEILING], and a non-numeric stored value falls back
    to the default instead of raising. The bare `int(settings.get(...))` this
    replaces did both wrong: an empty or non-numeric value (hand-edited settings
    JSON, a field cleared in the UI, a value persisted by an older version) threw
    ValueError straight out of refresh, and an unbounded large value ran apply
    past the scheduler-lock TTL. See #158 and #155.
    """
    preset_key = str(settings.get("curation_preset", "manual") or "manual").lower()
    if preset_key != "manual" and preset_key in _CURATION_PRESETS:
        # Preset values are our own literals, so they are trusted, but still
        # clamped so a future preset edit cannot quietly break the lock budget.
        return _clamp_max_games(_CURATION_PRESETS[preset_key]["max_games"], source=preset_key)
    return _clamp_max_games(settings.get("max_games", DEFAULT_MAX_GAMES), source="max_games")


def _clamp_max_games(raw: Any, source: str) -> int:
    """Coerce `raw` to an int in [1, MAX_GAMES_CEILING], falling back to the
    default on anything non-numeric. Logs when it has to intervene so a value
    that is being ignored is visible rather than silent."""
    try:
        value = int(raw)
    except (TypeError, ValueError):
        logger.warning(
            "[ranked_matchups] %s=%r is not a number; using default %d",
            source, raw, DEFAULT_MAX_GAMES,
        )
        return DEFAULT_MAX_GAMES
    if value < 1:
        logger.warning(
            "[ranked_matchups] %s=%d is below 1; using 1 (a zero-length guide is "
            "almost certainly not what was meant)", source, value,
        )
        return 1
    if value > MAX_GAMES_CEILING:
        logger.warning(
            "[ranked_matchups] %s=%d exceeds the ceiling of %d; clamping. Above "
            "this, apply's per-game network pre-pass can outlast the scheduler "
            "lock and let a second run start against the same channels.",
            source, value, MAX_GAMES_CEILING,
        )
        return MAX_GAMES_CEILING
    return value


# Stage strings that are NOT postseason. A game with any OTHER non-empty
# `extra["stage"]` is treated as a knockout/playoff round. DO NOT invert this
# into an allowlist of postseason stages: every bracket source defines its own
# stage vocabulary (NFL WC/DIV/CONF/SB, NHL/NBA/MLB rounds + FINALS, NCAA
# R64..NCG, BSB_REG/SB_REG regionals, soccer LAST_32..FINAL, golf MAJOR and
# TOUR_PLAYOFF) and new
# ones get added, so over-including an unknown stage as postseason is the safe
# failure direction (mirrors the source layer's "better to over-emit a new
# knockout stage than under-emit a known one" rule in sources/soccer.py).
# Note BSB_REG / SB_REG are postseason Regionals despite the "_REG" suffix, so
# this set is exact strings, never a substring/suffix match. GROUP_STAGE is
# excluded on purpose: it keeps the World Cup / EURO group phase favorites-gated
# even in 'postseason' mode (the original all-countries complaint). The group
# LETTER lives in extra["group_stage"]="GROUP_A", not in extra["stage"].
_NON_POSTSEASON_STAGES = frozenset({
    "REGULAR_SEASON",  # FD.org soccer league play
    "GROUP_STAGE",     # WC / EURO group phase
    "LEAGUE_STAGE",    # UCL / UEL / UECL league phase: their GROUP_STAGE since 2024
    "ALLSTAR",         # exhibition (most sources reject it upstream anyway)
    "EVENT",           # field-event regular tour stop (weekly golf/F1/NASCAR)
})

# ESPN `season.slug` values that are NOT postseason, for the rows that carry a
# slug and no stage (sources/mls.py: NWSL and Liga MX, whose playoffs are not
# bracket sources). Any OTHER non-empty slug on a stage-less row is a playoff
# round, for the same reason as _NON_POSTSEASON_STAGES: the vocabulary is
# open-ended (measured 2026-10-11: NWSL "playoffs---quarterfinals" ..
# "playoffs---championship", Liga MX "apertura---8th-seed-game" ..
# "apertura---finals"), and over-including an unknown slug costs a rescued
# game and a 30-minute-longer soccer window, where under-including drops a
# playoff game and cuts its recording off before the shootout (#257). Only
# soccer sources write `season_slug` today.
_NON_POSTSEASON_SEASON_SLUGS = frozenset({
    "regular-season",   # MLS, NWSL
    "preseason",        # exhibitions, where ESPN lists them
    "all-star-game",    # exhibition, measured on usa.1 2025-07-23 (MLS drops
                        # it upstream; NWSL / Liga MX would not). ALLSTAR twin
    "torneo-apertura",  # Liga MX fall table
    "torneo-clausura",  # Liga MX spring table
})


def _empty_refresh_result(msg: str, src_summary: List[str], slate_known: bool) -> Dict[str, Any]:
    """Log `msg`, persist an empty cache (so a stale prior cache doesn't keep
    serving games that no longer pass the curator), and return the action's
    ok-with-message payload. Shared by the no-games-fetched and
    everything-filtered-out exits so the two can't drift.

    `slate_known` (see _slate_known) decides whether apply may publish this
    empty slate and take the old channels down (#241). When it is False the
    cache is still written, for Show current state, but apply leaves the
    guide alone until a refresh that can vouch for its result.
    """
    # WARNING, not info: an empty slate is either a real off-day or upstream
    # breakage, and in the background-run log the two must not look routine.
    logger.warning("[ranked_matchups] %s", msg)
    _write_cache({
        "games": [],
        "refreshed_at": datetime.now(timezone.utc).isoformat(),
        "summary": src_summary,
        _EMPTY_SLATE_KNOWN_KEY: slate_known,
    })
    return {"status": "ok", "message": msg}


def _place_in_bracket(src: Any, games: List[Any], *, for_scoring: bool) -> None:
    """Stamp a bracket source's upcoming rows with their round (#243); see
    BracketSportSource.place_upcoming for why both importance and
    favorites_only need it. Runs at fetch (for the favorites filter) and again
    at scoring, after the season-fetch retry, against the bracket importance
    will use. Never fails the refresh: an unplaced row keeps its game, it
    just scores no bracket importance, which is what the warning is for. Both
    passes warn: the favorites filter can drop an unplaced game before
    scoring ever runs."""
    place = getattr(src, "place_upcoming", None)
    if not games or not callable(place):
        return
    when = "scoring" if for_scoring else "fetch"
    try:
        unplaced = place(games, for_scoring=for_scoring)
    except Exception:
        logger.exception("[ranked_matchups] %s: could not place games in the bracket (%s)",
                         src.sport_label, when)
        return
    if unplaced:
        logger.warning(
            "[ranked_matchups] %s: %d of %d upcoming game(s) not found in the "
            "bracket (%s); they score no bracket importance and, unless the "
            "source is playoffs-only, count as regular season",
            src.sport_label, unplaced, len(games), when,
        )


def _is_postseason_game(game: Any) -> bool:
    """True when this game is a postseason/playoff round (vs regular season,
    group stage, or a weekly field event). See _is_postseason_extra."""
    return _is_postseason_extra(getattr(game, "extra", None))


def _is_postseason_extra(extra: Optional[Dict[str, Any]]) -> bool:
    """_is_postseason_game on a game's `extra` dict, so a cache row (where it
    is a key, not an attribute) is judged by the same rule. Reads the
    source-set `extra["stage"]`; see `_NON_POSTSEASON_STAGES` for the
    taxonomy. A row flagged `postseason` by a playoff-only source counts
    whatever its stage, so a failed bracket fetch cannot demote it (#243)."""
    extra = extra or {}
    if extra.get("postseason") is True:
        return True
    stage = extra.get("stage")
    if not stage:
        # No stage = regular-season league play, unless an ESPN season slug
        # says otherwise (see _NON_POSTSEASON_SEASON_SLUGS). The NFL/NBA/NHL/
        # MLB/WNBA/NCAAW playoff sources do not stamp a stage themselves:
        # _place_in_bracket does, at fetch, from the source's own bracket (#243).
        slug = str(extra.get("season_slug") or "").strip().lower()
        return bool(slug) and slug not in _NON_POSTSEASON_SEASON_SLUGS
    return str(stage).strip().upper() not in _NON_POSTSEASON_STAGES


def _filter_favorites_only(games, sources, favorites, mode, always_keep=()):
    """Apply the favorites-only curation gate, returning (games, sources,
    dropped_count) filtered in lockstep so the parallel game/source association
    survives. No-op (returns inputs unchanged, dropped=0) when the mode is off,
    unrecognized, or no favorites are configured.

    Favorite matching reuses scoring.match_favorites so the gate and the
    favorite SCORING signal agree on what "involves a favorite" means (same
    word-boundary + soccer-qualifier rules); a divergence would drop a game the
    score still treats as a favorite. In 'postseason' mode a non-favorite game
    is rescued iff `_is_postseason_game` is true. A game involving a team in
    `always_keep` (the Recorded teams list, #216) always survives: being
    recorded implies being on the list."""
    if mode not in _FAVORITES_ONLY_ACTIVE_MODES:
        return games, sources, 0
    if not favorites:
        # Strict mode with no favorites would blank the entire guide; even
        # postseason mode would silently drop all regular-season output. Both
        # are surprising, so favorites-only is a no-op until the user lists at
        # least one favorite. The caller logs a user-facing warning.
        return games, sources, 0

    from .scoring import match_favorites

    kept_games, kept_sources, dropped = [], [], 0
    for g, src in zip(games, sources):
        keep = bool(match_favorites(g.home, g.away, favorites)) or bool(
            always_keep and match_favorites(g.home, g.away, list(always_keep))
        )
        if (
            not keep
            and mode == _FAVORITES_ONLY_POSTSEASON
            and _is_postseason_game(g)
        ):
            keep = True
        if keep:
            kept_games.append(g)
            kept_sources.append(src)
        else:
            dropped += 1
    return kept_games, kept_sources, dropped


def _build_sources(settings: Dict[str, Any]):
    from .sources import (
        GroupStageSoccerSource, KnockoutSoccerSource, MlbPlayoffSource, MlbRegularSource,
        MlsEastSource, MlsWestSource, MlsCupSource, NwslSource, LigaMxSource,
        NbaPlayoffSource, NbaRegularSource,
        WnbaPlayoffSource, WnbaRegularSource,
        NcaawBasketballPlayoffSource, NcaawBasketballRegularSource,
        NcaaBaseballRegularSource, NcaaBaseballPlayoffSource, NcaaBaseballPlayoffBracketSource,
        NcaaSoftballRegularSource, NcaaSoftballPlayoffSource, NcaaSoftballPlayoffBracketSource,
        NcaaSoccerSource, NcaaSoccerCupSource,
        NcaafSource, NcaafPlayoffSource, NcaamSource,
        NflPlayoffSource, NflRegularSource,
        NhlPlayoffSource, NhlRegularSource, SoccerSource,
        F1Source, NascarSource, GolfSource, UfcSource,
        AtpSource, WtaSource,
        BoxingSource,
        ClubFriendliesSource,
        InternationalFriendliesSource,
        EflCupSource,
        FaCupSource,
    )
    from .sources.soccer import COMPETITIONS
    from .scoring import LEAGUE_CONTEXTS
    sources = []
    cfbd_key = _resolve_key(settings, "cfbd_api_key", CFBD_KEY_PATH)
    fd_key = _resolve_key(settings, "football_data_api_key", FD_KEY_PATH)
    odds_key = _resolve_key(settings, "odds_api_key", ODDS_KEY_PATH)
    if league_enabled(settings, "enable_ncaaf") and cfbd_key:
        # Divisions gate BOTH the emitted games and the Monte Carlo season
        # population; see sources/ncaaf.py. They come from the same `ncaaf`
        # select as the on/off (#208). DO NOT normalise the value here:
        # NcaafSource maps an unrecognised one to its own DEFAULT_DIVISIONS
        # (and warns), so that stays a single source of truth.
        sources.append(NcaafSource(
            api_key=cfbd_key,
            divisions=merged_settings.ncaaf_divisions(settings),
        ))
        # The College Football Playoff rides the SAME key and toggle: one
        # extra seasonal question (?seasonType=postseason), stage-only, no
        # Monte Carlo. See sources/ncaaf.py's module tail.
        sources.append(NcaafPlayoffSource(api_key=cfbd_key))
    # NCAAM uses the same CFBD/CBB-Data Bearer token as NCAAF.
    if league_enabled(settings, "enable_ncaam") and cfbd_key:
        sources.append(NcaamSource(api_key=cfbd_key))

    def _make_soccer(comp_key: str):
        """Pick the right SoccerSource subclass for a given competition based
        on its LEAGUE_CONTEXTS format. League-format (PL, ELC, BL1, etc.)
        uses SoccerSource. Knockout-format (CL, EL, etc.) uses
        KnockoutSoccerSource: a different state machine for bracket shape.
        """
        cfg = COMPETITIONS.get(comp_key)
        ctx = LEAGUE_CONTEXTS.get(cfg.fd_code) if cfg else None
        cls = KnockoutSoccerSource if (ctx and ctx.format == "knockout") else SoccerSource
        return cls(comp_key, fd_api_key=fd_key, odds_api_key=odds_key)

    if league_enabled(settings, "enable_epl") and fd_key:
        sources.append(_make_soccer("epl"))
    if league_enabled(settings, "enable_championship") and fd_key:
        sources.append(_make_soccer("championship"))
    if league_enabled(settings, "enable_ucl") and fd_key:
        sources.append(_make_soccer("ucl"))
    # Top-flight European leagues. Same FD.org key as EPL etc.;
    # _make_soccer routes each to SoccerSource because their LEAGUE_CONTEXTS
    # entries default to format="league".
    if league_enabled(settings, "enable_bundesliga") and fd_key:
        sources.append(_make_soccer("bundesliga"))
    if league_enabled(settings, "enable_la_liga") and fd_key:
        sources.append(_make_soccer("la_liga"))
    if league_enabled(settings, "enable_serie_a") and fd_key:
        sources.append(_make_soccer("serie_a"))
    if league_enabled(settings, "enable_ligue_1") and fd_key:
        sources.append(_make_soccer("ligue_1"))
    # International tournaments. Each toggle fans out to TWO sources
    # sharing the same FD.org competition fetch:
    #   - KnockoutSoccerSource via _make_soccer (KO_STAGES bracket); its
    #     fetch_upcoming filters GROUP_STAGE out so it doesn't double
    #     up with the group-stage source.
    #   - GroupStageSoccerSource for the per-group "advance / eliminated"
    #     importance signal (top 2 per group + best third-placers).
    # The pair is wired into the cross-source chain (#53 WC, #78 EURO):
    # while the group stage is in progress, group-game importance runs
    # through monte_carlo_importance_batch_chain, which seeds the
    # published knockout bracket (sources/soccer.py _CHAIN_BRACKETS) from
    # each simulated group table so R16+ leverage reaches group games.
    for setting, comp_key in (
        ("enable_world_cup", "world_cup"),
        ("enable_euros", "euros"),
    ):
        if not (league_enabled(settings, setting) and fd_key):
            continue
        knockout = _make_soccer(comp_key)
        groups = GroupStageSoccerSource(
            comp_key, fd_api_key=fd_key, odds_api_key=odds_key,
        )
        if isinstance(knockout, KnockoutSoccerSource):
            groups.set_paired_knockout_source(knockout)
        sources.append(knockout)
        sources.append(groups)

    # International friendlies (ESPN, no API key). Exhibition games with no
    # standings, so these sources don't support importance simulation; a
    # friendly surfaces on favorite / rivalry / narrative signals alone. This
    # is the only path for a pre-tournament national-team warm-up (e.g. a
    # USMNT friendly the week before the World Cup) to reach the guide: the
    # world_cup source carries only FD.org tournament fixtures, not friendlies.
    # friendlies_favorites_only (default on) gates every friendlies source
    # below (both international genders AND clubs) to favorites only: an
    # unfiltered slate yields dozens of exhibitions between teams the user
    # doesn't follow, and a friendly has no standings/rank to earn a slot on
    # its own. ONE setting drives all three deliberately, because the rationale
    # doesn't differ by flavour. The source does the matching (reusing
    # scoring.match_favorites) so we just hand it the favorites and the toggle.
    # Recorded teams (#216) ride the same gate: a recorded team's friendly must
    # reach the list, or it cannot be recorded. The sources only use this list
    # to gate, never to score, so the union changes nothing else.
    friendlies_favorites = _dedup_names(
        _parse_favorites(settings.get(FAVORITES_SETTING, ""))
        + _parse_favorites(settings.get(RECORDED_TEAMS_SETTING, ""))
    )
    friendlies_favorites_only_setting = bool(settings.get("friendlies_favorites_only", True))
    if league_enabled(settings, "enable_intl_friendlies"):
        sources.append(InternationalFriendliesSource(
            gender="m",
            favorites=friendlies_favorites,
            favorites_only=friendlies_favorites_only_setting,
        ))
    if league_enabled(settings, "enable_intl_friendlies_women"):
        sources.append(InternationalFriendliesSource(
            gender="w",
            favorites=friendlies_favorites,
            favorites_only=friendlies_favorites_only_setting,
        ))

    # Club friendlies (ESPN, no API key): pre-season tours and mid-season
    # exhibitions. Same exhibition semantics as the international sources
    # above and the SAME favorites gate setting, because the rationale is
    # identical: a friendly has no standings or rank to earn a guide slot, so
    # its only claim is the favorite signal, and an unfiltered pre-season
    # Saturday is dozens of fixtures between clubs the user doesn't follow.
    # This is the only path for a club pre-season friendly to reach the guide:
    # Football-Data.org's competition codes carry no friendlies at all, and
    # fifa.friendly is national teams only. See #153.
    if league_enabled(settings, "enable_club_friendlies"):
        sources.append(ClubFriendliesSource(
            favorites=friendlies_favorites,
            favorites_only=friendlies_favorites_only_setting,
        ))

    # English domestic cups (ESPN, no API key). These CANNOT go through
    # _make_soccer: Football-Data.org gates every domestic cup behind a paid
    # plan (FLC is TIER_THREE, FAC is TIER_TWO) and returns HTTP 403 on the
    # free-tier key this plugin uses, so a COMPETITIONS entry would contribute
    # zero games on every refresh. sources/english_cup.py carries the verified
    # 403 and the full reasoning. See #190.
    #
    # NO favorites gate here, deliberately, unlike the friendlies sources
    # above. A friendly is an exhibition whose only claim to a slot is the
    # favorite signal; a cup tie has real elimination stakes, and a
    # quarterfinal between two clubs the user doesn't follow is a genuine top
    # matchup. Early rounds instead score LOW via the CUP_R* stage band in
    # scoring.py and sort to the bottom, where max_games trims them. That is
    # the plugin's standing philosophy: thin-slate filler is intended, and
    # absolute score floors are not a lever this plugin offers.
    if league_enabled(settings, "enable_efl_cup"):
        sources.append(EflCupSource())
    if league_enabled(settings, "enable_fa_cup"):
        sources.append(FaCupSource())

    # Additional FD.org free-tier leagues. Same _make_soccer
    # router; LEAGUE_CONTEXTS uses format="league" so dispatch goes
    # to SoccerSource (not KnockoutSoccerSource).
    if league_enabled(settings, "enable_eredivisie") and fd_key:
        sources.append(_make_soccer("eredivisie"))
    if league_enabled(settings, "enable_primeira_liga") and fd_key:
        sources.append(_make_soccer("primeira_liga"))
    if league_enabled(settings, "enable_brazilian_serie_a") and fd_key:
        sources.append(_make_soccer("brazilian_serie_a"))

    # NFL: no API key required (ESPN unofficial). Same pair-and-seed
    # pattern as NHL/MLB/NBA. Bracket is single-game elimination
    # (SERIES_LENGTH=1 per stage) across 4 rounds: WC -> DIV -> CONF
    # -> SB. Strength sharing matters most here because NFL teams
    # play only 17 regular-season games: even fewer baseline games
    # than WNBA.
    if league_enabled(settings, "enable_nfl"):
        nfl_reg = NflRegularSource()
        sources.append(nfl_reg)
        nfl_po = NflPlayoffSource()
        try:
            nfl_po.set_regular_season_strengths(nfl_reg.estimate_strengths())
        except Exception as exc:  # noqa: BLE001
            logger.warning("[nfl] could not seed playoff strengths: %s", exc)
        _seeded_from([nfl_reg], nfl_po)
        sources.append(nfl_po)

    # NHL: no API key required (api-web.nhle.com is free). Pair the
    # regular and playoff sources together: the playoff source borrows
    # regular-season strength estimates from the regular source so a
    # 70-game per-team baseline informs playoff-game sampling instead
    # of the league-average prior. If the user enables only one of the
    # two, the playoff source falls back to the 3.0/3.0 prior.
    if league_enabled(settings, "enable_nhl"):
        nhl_reg = NhlRegularSource()
        sources.append(nhl_reg)
        nhl_po = NhlPlayoffSource()
        try:
            # Seed playoff strengths from the regular-season fetch so
            # Cup-Final importance reflects per-team scoring skill
            # (not just the league-average prior).
            nhl_po.set_regular_season_strengths(nhl_reg.estimate_strengths())
        except Exception as exc:  # noqa: BLE001
            # Don't let a strengths-seeding hiccup gate the playoff
            # source: it can still run on the default prior.
            logger.warning("[nhl] could not seed playoff strengths: %s", exc)
        _seeded_from([nhl_reg], nhl_po)
        sources.append(nhl_po)

    # MLB: no API key required (statsapi.mlb.com is free). Same pair-and-
    # seed pattern as NHL: the playoff source borrows regular-season
    # strength estimates from the regular source so postseason game-
    # sampling reflects per-team scoring skill instead of the 4.5/4.5
    # league-average prior.
    if league_enabled(settings, "enable_mlb"):
        mlb_reg = MlbRegularSource()
        sources.append(mlb_reg)
        mlb_po = MlbPlayoffSource()
        try:
            mlb_po.set_regular_season_strengths(mlb_reg.estimate_strengths())
        except Exception as exc:  # noqa: BLE001
            logger.warning("[mlb] could not seed playoff strengths: %s", exc)
        _seeded_from([mlb_reg], mlb_po)
        sources.append(mlb_po)

    # NBA: no API key required. ESPN unofficial API is used (stats.nba.com
    # is WAF-blocked from most homelab egress); same pair-and-seed pattern
    # as NHL/MLB: the playoff source borrows regular-season strength
    # estimates from the regular source so a 60-game per-team baseline
    # informs playoff-game sampling instead of the 115/115 league-average
    # prior. If the user enables only one of the two, the playoff source
    # falls back to that default.
    if league_enabled(settings, "enable_nba"):
        nba_reg = NbaRegularSource()
        sources.append(nba_reg)
        nba_po = NbaPlayoffSource()
        try:
            nba_po.set_regular_season_strengths(nba_reg.estimate_strengths())
        except Exception as exc:  # noqa: BLE001
            logger.warning("[nba] could not seed playoff strengths: %s", exc)
        _seeded_from([nba_reg], nba_po)
        sources.append(nba_po)

    # MLS: issue #30 part A: register MlsEastSource + MlsWestSource
    # for per-conference standings importance (playoff seeding is per-
    # conference, not aggregate league). The closeness-only MlsSource
    # stays as the base class for NwslSource / LigaMxSource but is NOT
    # registered for MLS here; the East/West sources own the MLS
    # emission and carry the same closeness signal forward via the
    # shared Odds API helpers from mls.py.
    #
    # Issue #30 part B: MlsCupSource pairs with East+West for strength
    # sharing. Mixed-format bracket: Wild Card single-leg, R1 best-of-3,
    # then single-leg CSF / CF / MLS Cup Final. Per-stage series length
    # via `_series_length_for_stage` (same hook MLB uses for its
    # WC/LDS/LCS/WS mix). Strengths are merged across both conferences
    # before seeding the cup source: the MLS Cup Final is cross-
    # conference, so per-team scoring rates need to be in one dict.
    if league_enabled(settings, "enable_mls"):
        mls_east = MlsEastSource(odds_api_key=odds_key or "")
        mls_west = MlsWestSource(odds_api_key=odds_key or "")
        sources.append(mls_east)
        sources.append(mls_west)
        mls_cup = MlsCupSource()
        try:
            merged_strengths: Dict[str, Dict[str, float]] = {}
            merged_strengths.update(mls_east.estimate_strengths())
            merged_strengths.update(mls_west.estimate_strengths())
            mls_cup.set_regular_season_strengths(merged_strengths)
        except Exception as exc:  # noqa: BLE001
            logger.warning("[mls_cup] could not seed playoff strengths: %s", exc)
        _seeded_from([mls_east, mls_west], mls_cup)
        sources.append(mls_cup)

    # NWSL: same V1 minimal pattern as MLS (schedule + closeness).
    # Subclasses MlsSource with NWSL-specific endpoint and Odds API
    # key. No importance / playoff bracket in V1.
    if league_enabled(settings, "enable_nwsl"):
        sources.append(NwslSource(odds_api_key=odds_key or ""))

    # Liga MX: Mexican top-flight. Same V1 minimal pattern.
    if league_enabled(settings, "enable_liga_mx"):
        sources.append(LigaMxSource(odds_api_key=odds_key or ""))

    # Field events (racing + golf). No two-team head-to-head;
    # each row is one race or tournament. Low event volume (~1/week)
    # means "surface if toggled" is the right product: no importance
    # ranking needed.
    if league_enabled(settings, "enable_f1"):
        sources.append(F1Source())
    if league_enabled(settings, "enable_nascar"):
        sources.append(NascarSource())
    if league_enabled(settings, "enable_golf"):
        sources.append(GolfSource())

    # UFC. Same field-event shape: each fight card is one
    # row with home=card title ("UFC 309: Jones vs. Miocic"). PPVs
    # (numbered UFC events) get MAJOR tier, Fight Nights get EVENT.
    if league_enabled(settings, "enable_ufc"):
        sources.append(UfcSource())

    # Boxing. Same field-event shape as UFC (one row per fight card), but a
    # DIFFERENT upstream: ESPN has no boxing feed (verified 2026-07-10), so
    # boxing pulls from the Boxing Data API (RapidAPI) and REQUIRES a key.
    # Enabled-but-unkeyed is a no-op with a warning, matching the CFBD/FD gate.
    if league_enabled(settings, "enable_boxing"):
        boxing_key = _resolve_key(settings, "boxing_data_api_key", BOXING_KEY_PATH)
        if boxing_key:
            sources.append(BoxingSource(api_key=boxing_key))
        else:
            logger.warning("[boxing] enabled but no Boxing Data API key configured")

    # Tennis. ESPN's tennis scoreboard returns whole
    # tournaments (one entry per active event), not individual
    # matches: so tennis fits the FieldEventSource model. Grand
    # Slams + year-end Finals get MAJOR; regular tour stops get
    # EVENT.
    if league_enabled(settings, "enable_atp"):
        sources.append(AtpSource())
    if league_enabled(settings, "enable_wta"):
        sources.append(WtaSource())

    # WNBA: ESPN unofficial API; same pair-and-seed pattern as NHL/MLB/
    # NBA. Per-stage series lengths via BestOfNSeriesSource hooks: R1
    # best-of-3, SF best-of-5, FINALS best-of-5 in 2024 / best-of-7
    # in 2025+.
    if league_enabled(settings, "enable_wnba"):
        wnba_reg = WnbaRegularSource()
        sources.append(wnba_reg)
        wnba_po = WnbaPlayoffSource()
        try:
            wnba_po.set_regular_season_strengths(wnba_reg.estimate_strengths())
        except Exception as exc:  # noqa: BLE001
            logger.warning("[wnba] could not seed playoff strengths: %s", exc)
        _seeded_from([wnba_reg], wnba_po)
        sources.append(wnba_po)

    # NCAA Women's Basketball + March Madness: no API key required.
    # Single-game-elim bracket (SERIES_LENGTH=1 per stage). Pair-and-
    # seed strength sharing identical to NHL/MLB/NBA/WNBA.
    if league_enabled(settings, "enable_ncaaw_basketball"):
        ncaaw_reg = NcaawBasketballRegularSource()
        sources.append(ncaaw_reg)
        ncaaw_po = NcaawBasketballPlayoffSource()
        try:
            ncaaw_po.set_regular_season_strengths(ncaaw_reg.estimate_strengths())
        except Exception as exc:  # noqa: BLE001
            logger.warning("[ncaaw_basketball] could not seed playoff strengths: %s", exc)
        _seeded_from([ncaaw_reg], ncaaw_po)
        sources.append(ncaaw_po)

    # NCAA Division I baseball. Free ESPN unofficial API + D1Baseball
    # poll. Regular-season win-count thresholds (30 / 35 / 40 / 45 / 50)
    # drive the in-season importance signal. Two playoff sources fan
    # out under this single toggle:
    #   - NcaaBaseballPlayoffSource: best-of-3 Super Regional + MCWS Final
    #     (BSB_SR + MCWS_F). ESPN headlines carry game numbers, so the
    #     BestOfNSeriesSource state machine fits.
    #   - NcaaBaseballPlayoffBracketSource: 4-team Regional double-elim
    #     + 8-team MCWS bracket (BSB_REG + MCWS). Uses chronological
    #     inference + headline site labels for grouping.
    # All three (regular + 2 playoff sources) share strength data so
    # postseason Poisson sampling reflects per-team scoring skill.
    if league_enabled(settings, "enable_ncaa_baseball"):
        ncbsb_reg = NcaaBaseballRegularSource()
        sources.append(ncbsb_reg)
        try:
            ncbsb_strengths = ncbsb_reg.estimate_strengths()
        except Exception as exc:  # noqa: BLE001
            logger.warning("[ncaa_baseball] could not estimate regular-season strengths: %s", exc)
            ncbsb_strengths = {}
        ncbsb_po = NcaaBaseballPlayoffSource()
        ncbsb_po.set_regular_season_strengths(ncbsb_strengths)
        sources.append(ncbsb_po)
        ncbsb_br = NcaaBaseballPlayoffBracketSource()
        ncbsb_br.set_regular_season_strengths(ncbsb_strengths)
        _seeded_from([ncbsb_reg], ncbsb_po, ncbsb_br)
        sources.append(ncbsb_br)

    # NCAA Division I softball. Same two-playoff-source fan-out as
    # baseball above: NcaaSoftballPlayoffSource owns the best-of-3
    # stages (SB_SR + WCWS_F), NcaaSoftballPlayoffBracketSource owns
    # the Regional + 8-team WCWS bracket (SB_REG + WCWS).
    if league_enabled(settings, "enable_ncaa_softball"):
        ncsbl_reg = NcaaSoftballRegularSource()
        sources.append(ncsbl_reg)
        try:
            ncsbl_strengths = ncsbl_reg.estimate_strengths()
        except Exception as exc:  # noqa: BLE001
            logger.warning("[ncaa_softball] could not estimate regular-season strengths: %s", exc)
            ncsbl_strengths = {}
        ncsbl_po = NcaaSoftballPlayoffSource()
        ncsbl_po.set_regular_season_strengths(ncsbl_strengths)
        sources.append(ncsbl_po)
        ncsbl_br = NcaaSoftballPlayoffBracketSource()
        ncsbl_br.set_regular_season_strengths(ncsbl_strengths)
        _seeded_from([ncsbl_reg], ncsbl_po, ncsbl_br)
        sources.append(ncsbl_br)

    # NCAA D1 men's + women's soccer. One source class
    # parametrized on gender: same structure / endpoints / threshold
    # semantics for both, only the ESPN URL slug differs. Standings
    # points (3 W / 1 D / 0 L) drive the importance signal because
    # draws are common in college soccer.
    #
    # Issue #24: NcaaSoccerCupSource (College Cup bracket) pairs with
    # the regular-season source like NHL/MLB/NBA/WNBA: playoff
    # source borrows regular-season strength estimates via
    # `set_regular_season_strengths`. Without the seed, College Cup
    # samples fall back to the 1.5/1.5 league-average prior; with it,
    # the 20-game regular season informs scoring rates for each team.
    if league_enabled(settings, "enable_ncaa_mens_soccer"):
        ncaa_msoc_reg = NcaaSoccerSource(gender="m")
        sources.append(ncaa_msoc_reg)
        ncaa_msoc_cup = NcaaSoccerCupSource(gender="m")
        try:
            ncaa_msoc_cup.set_regular_season_strengths(
                ncaa_msoc_reg.estimate_strengths(),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("[ncaa_mens_soccer] could not seed cup strengths: %s", exc)
        _seeded_from([ncaa_msoc_reg], ncaa_msoc_cup)
        sources.append(ncaa_msoc_cup)
    if league_enabled(settings, "enable_ncaa_womens_soccer"):
        ncaa_wsoc_reg = NcaaSoccerSource(gender="w")
        sources.append(ncaa_wsoc_reg)
        ncaa_wsoc_cup = NcaaSoccerCupSource(gender="w")
        try:
            ncaa_wsoc_cup.set_regular_season_strengths(
                ncaa_wsoc_reg.estimate_strengths(),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("[ncaa_womens_soccer] could not seed cup strengths: %s", exc)
        _seeded_from([ncaa_wsoc_reg], ncaa_wsoc_cup)
        sources.append(ncaa_wsoc_cup)
    return sources


# ---------- refresh ----------

# Scoring progress cadence: often enough that a stall is located to within a
# few games, rare enough that a 500-game slate logs a dozen lines, not 500.
_SCORING_PROGRESS_EVERY = 40


# Simulated seasons per league for the importance signal (#230). A NEW setting
# id, deliberately not a reuse of the old `n_importance_sims`: that one counted
# seasons PER GAME, and installs that saved the form hold its old value (500).
# Reading it under the new per-league meaning would silently pin those installs
# to a quarter of the intended precision. The old key is ignored.
IMPORTANCE_SEASONS_SETTING = "importance_seasons"
IMPORTANCE_SEASONS_DEFAULT = 2000


# Sims PER GAME for the games the shared path cannot answer (knockouts, an
# active group->knockout chain, a game missing from its source's pool). Held at
# the historical per-game default deliberately: that path still costs
# games x sims x season, so applying the per-league importance_seasons (2000)
# to it would quadruple exactly the cost #230 removed.
PER_GAME_IMPORTANCE_SIMS = 500


def _importance_seasons(settings: Dict[str, Any]) -> int:
    try:
        n = int(settings.get(IMPORTANCE_SEASONS_SETTING, IMPORTANCE_SEASONS_DEFAULT))
    except (TypeError, ValueError):
        return IMPORTANCE_SEASONS_DEFAULT
    return n if n > 0 else IMPORTANCE_SEASONS_DEFAULT


def _favorites_with_standings(extra: Dict[str, Any], favorites: List[str]) -> List[Dict[str, Any]]:
    """Favorites found in this game's league table, with their position.

    Reads the SEEDED scoring table, `standings_table`, and must keep doing so
    (#209): it feeds the score (the favorites-in-league importance queries),
    and switching it to the current table would silently re-rank every
    early-season game. Prose reads the current table elsewhere."""
    out: List[Dict[str, Any]] = []
    for fav in favorites:
        fav_lc = fav.lower()
        for entry in extra.get("standings_table") or []:
            name = entry.get("name", "")
            if fav_lc in name.lower():
                out.append({
                    "name": name,
                    "position": entry["position"],
                    "points": entry.get("points"),
                })
                break
    return out


def _importance_modelled(src: Any, league_ctx: Any) -> bool:
    """Whether this source and league have an importance model at all: the
    source simulates and the league has outcome bands to score against."""
    return bool(
        getattr(src, "supports_importance", False)
        and league_ctx is not None
        and league_ctx.thresholds
    )


def _importance_applies(src: Any, league_ctx: Any, game: Any) -> bool:
    """Whether `game` from `src` in this league gets an importance score at
    all. One predicate for the shared and per-game paths.

    False for a game the source proves cannot score above zero
    (`SportSource.importance_covers`): it scores zero without simulating.
    DO NOT drop that clause: the per-game fallback costs seconds per game,
    and ~300 such college basketball games a refresh pushed every pipeline
    past its 25-minute ceiling (W171)."""
    if not _importance_modelled(src, league_ctx):
        return False
    covers = getattr(src, "importance_covers", None)
    if not callable(covers):
        return True
    try:
        return bool(covers(game))
    except Exception as e:
        # Unsure means simulate, as before this predicate existed: the
        # importance call's own catch then logs whatever is wrong. A raise
        # here would be outside that catch and fail the whole refresh.
        logger.warning(
            "[ranked_matchups] importance_covers failed for %s; simulating: %s",
            getattr(src, "sport_label", "?"), e,
        )
        return True


def _shared_league_importance(
    games: List[Any], sources: List[Any], favorites: List[str], n_seasons: int,
) -> Dict[int, Tuple[float, List[str], List[str]]]:
    """Importance for every game a shared-season simulation can answer,
    keyed by index into `games` (#230).

    Games are grouped by (source object, competition) and each group's
    season is simulated ONCE. A group is skipped (its games fall back to the
    per-game simulator) when the source has not opted in, or when its
    cross-source group->knockout chain is active, since the chain simulator
    has no shared form. A failing group is logged and skipped, never fatal,
    matching the per-game path's catch."""
    from .scoring import LEAGUE_CONTEXTS, compute_league_importance

    groups: Dict[Tuple[int, str], List[int]] = {}
    skipped: Dict[str, int] = {}
    for i, (g, src) in enumerate(zip(games, sources)):
        code = (g.extra or {}).get("fd_competition_code")
        ctx = LEAGUE_CONTEXTS.get(code) if code else None
        if not _importance_applies(src, ctx, g):
            if _importance_modelled(src, ctx):
                label = getattr(src, "sport_label", code)
                skipped[label] = skipped.get(label, 0) + 1
            continue
        if not getattr(src, "shared_season_importance", False):
            continue
        groups.setdefault((id(src), code), []).append(i)
    for label, n in skipped.items():
        logger.info(
            "[ranked_matchups] importance: %s, %d games that cannot move a "
            "band scored 0 without simulating", label, n,
        )

    out: Dict[int, Tuple[float, List[str], List[str]]] = {}
    for (_src_id, code), idxs in groups.items():
        src = sources[idxs[0]]
        chain_fn = getattr(src, "cross_source_chain", None)
        label = getattr(src, "sport_label", code)
        started = time.monotonic()
        try:
            if callable(chain_fn) and chain_fn() is not None:
                continue
            results = compute_league_importance(
                src, [games[i] for i in idxs], LEAGUE_CONTEXTS[code], n_sims=n_seasons,
                favorites_by_match=[
                    [f["name"] for f in _favorites_with_standings(games[i].extra or {}, favorites)]
                    for i in idxs
                ],
            )
        except Exception as e:
            logger.warning(
                "[ranked_matchups] shared importance failed for %s (%d games); "
                "falling back to per-game: %s", label, len(idxs), e,
            )
            continue
        answered = 0
        for i, res in zip(idxs, results):
            if res is not None:
                out[i] = res
                answered += 1
        logger.info(
            "[ranked_matchups] importance: %s, %d of %d games from %d shared seasons in %.1fs",
            label, answered, len(idxs), n_seasons, time.monotonic() - started,
        )
    return out


def _action_refresh(settings: Dict[str, Any]) -> Dict[str, Any]:
    from .scoring import GameSignals, score_game
    from .matcher import match_games_to_channels
    from .sources.soccer import _clear_fd_caches

    # Reset the refresh-scoped FD.org caches at the top of every
    # refresh. Soccer sources share two module-level caches (tier-wide
    # fixtures + per-competition season matches) for the lifetime of a
    # refresh; without this reset, a long-running plugin instance would
    # serve stale data on the second and subsequent refreshes.
    _clear_fd_caches()

    favorites = _parse_favorites(settings.get(FAVORITES_SETTING, ""))
    recorded_teams = _parse_favorites(settings.get(RECORDED_TEAMS_SETTING, ""))
    weights = _build_weights(settings)
    lookahead = _resolve_lookahead_days(settings)
    max_games = _resolve_max_games(settings)

    sources = _build_sources(settings)
    if not sources:
        return {"status": "error", "message": "No sport sources enabled."}
    league_weights = _league_weights(settings, sources)

    # 1. Fetch. Keep the (source, game) association: compute_match_importance
    # needs the source object per game to run the season-replay simulator. Plain
    # game rows lose the link to which adapter produced them, and reconstructing
    # it from extra["fd_competition_code"] only works for soccer.
    all_games: List[Any] = []
    game_sources: List[Any] = []  # parallel to all_games; source index matches game index
    src_summary = []
    # Labels, not sources: a cache row records only its sport_label. Two
    # sources can share one (the NCAA Baseball Postseason pair), so a label is
    # an outage when any of its sources RAISED, or when all of them together
    # returned nothing. A source that degrades a failure to [] beside a healthy
    # sibling is indistinguishable from an empty schedule and is not caught.
    pulled_by_label: Dict[str, int] = {}
    raised_labels: set = set()
    quota_holds: List[str] = []
    # {label: (index in src_summary, entry without its hold count)}: the count of
    # previous games actually held is only known once `held` is (#363).
    quota_hold_at: Dict[str, Tuple[int, str]] = {}
    quota_notes: List[str] = []
    # Days a per-day sweep asked for and got no answer for (#261), by label.
    # The sweep still returns its other days, so without this a lost day reads
    # as a quiet one and the games published for it are dropped.
    lost_days_by_label: Dict[str, set] = {}
    from .sources.base import recording_lost_days, recording_quota_warnings
    from .sources._college_data import CollegeQuotaUnavailable
    # Read here, not at the favorites-only gate below, because the season
    # check in the fetch loop asks the same gate whether a source's games
    # will be scored at all.
    fav_only_mode = str(settings.get(_FAVORITES_ONLY_SETTING, _FAVORITES_ONLY_OFF)
                        or _FAVORITES_ONLY_OFF).lower()
    for src in sources:
        pulled_by_label.setdefault(src.sport_label, 0)
        try:
            with recording_quota_warnings() as quota_warnings:
                with recording_lost_days() as lost_days:
                    games = src.fetch_upcoming(days_ahead=lookahead)
                # Placed BEFORE the season check: the favorites-only gate it asks
                # keeps a non-favorite game in postseason mode only once the
                # bracket has stamped its round (#243), so a playoff game checked
                # unplaced would be dropped here, skip its seeding season, and
                # then be kept and scored by the real gate below (#289 review).
                _place_in_bracket(src, games, for_scoring=False)
                # A season the simulator would replay with holes in it is an
                # outage, like a failed rank feed (#283), so the label's previous
                # games are held, scored as they were, instead of republished with
                # no standings stakes (#289). Asked only when a game of this
                # source will be scored for importance: none fetched, all dropped
                # by the favorites-only gate, or importance turned off, and this
                # check asks for no season. (A playoff source's seeding season
                # was read when the sources were built, whatever the slate.)
                if weights.importance > 0 and _filter_favorites_only(
                        games, [src] * len(games), favorites, fav_only_mode,
                        always_keep=recorded_teams)[0]:
                    _require_seasons(src)
        except Exception as e:
            if isinstance(e, CollegeQuotaUnavailable):
                entry = _source_quota_entry(src.sport_label, e)
                quota_hold_at[src.sport_label] = (len(src_summary), entry)
                src_summary.append(entry)
            else:
                logger.exception("[ranked_matchups] source %s fetch failed", src.sport_label)
                src_summary.append(_source_error_entry(src.sport_label, e))
            raised_labels.add(src.sport_label)
            continue
        pulled_by_label[src.sport_label] += len(games)
        quota_notes.extend(quota_warnings)
        all_games.extend(games)
        game_sources.extend([src] * len(games))
        if lost_days:
            lost_days_by_label.setdefault(src.sport_label, set()).update(lost_days)
            src_summary.append(_source_partial_entry(src.sport_label, len(games), lost_days))
            logger.warning(
                "[ranked_matchups] %s: pulled %d games, but no answer for %d "
                "day(s): %s", src.sport_label, len(games), len(lost_days),
                ", ".join(d.isoformat() for d in sorted(lost_days)),
            )
        else:
            src_summary.append(f"{src.sport_label}: {len(games)} games")
            logger.info("[ranked_matchups] %s: pulled %d games", src.sport_label, len(games))

    src_summary.extend(quota_notes)
    # 1-. Games already on air, games whose source came back empty, and games
    # dated on a day their source's sweep lost, stay on air (#240, #261). See
    # _rows_to_hold. `held` is keyed by marker; the ones this fetch still
    # lists are protected from the cap below, the rest are carried over from
    # the previous slate and re-matched after the main match. The previous
    # slate is the cache, or, when the cache cannot vouch for it (lost on
    # upgrade, unreadable, written during an outage), what apply published
    # into the DB as well (#264, _prior_games).
    prior_cache = _read_cache()
    empty_labels = raised_labels | {label for label, n in pulled_by_label.items() if n == 0}
    # A label that lost days could have dropped games too, so it is an
    # outage for vouching an empty result (_slate_known), while the hold
    # keeps only its games dated on the days it lost.
    outage_labels = empty_labels | set(lost_days_by_label)
    prior_games, unaccounted = _prior_games(prior_cache)
    slate_known = _slate_known(prior_cache, outage_labels, unaccounted)
    held = _rows_to_hold(
        prior_games,
        datetime.now(timezone.utc),
        _reap_settings(settings),
        settings,
        empty_labels,
        lost_days_by_label,
    )
    # Say what the quota hold actually kept (#363): "previous games held" was
    # printed whether or not there was a previous game, and with games
    # that had already finished.
    for label, (index, entry) in quota_hold_at.items():
        entry += _quota_hold_tail(label, held, datetime.now(timezone.utc))
        src_summary[index] = entry
        quota_holds.append(entry)
    held_ids = {id(g) for g in all_games if _gamerow_marker(g) in held}
    fetched_markers = {_gamerow_marker(g) for g in all_games}
    carried_rows = [row for marker, row in held.items() if marker not in fetched_markers]
    # One channel per matchup (see _dedup_series_games): while Game 1 is held on
    # air, a fetched Game 2 of the same series waits for the refresh after the
    # reaper removes Game 1, as it did before the hold existed.
    if carried_rows:
        on_air_series = {
            _series_key(r.get("sport_prefix"), r.get("home") or "", r.get("away") or "")
            for r in carried_rows
        }
        keep = [i for i, g in enumerate(all_games)
                if _series_key(g.sport_prefix, g.home, g.away) not in on_air_series]
        if len(keep) < len(all_games):
            logger.info(
                "[ranked_matchups] refresh: deferred %d game(s) whose series "
                "already has a game on air", len(all_games) - len(keep),
            )
            all_games = [all_games[i] for i in keep]
            game_sources = [game_sources[i] for i in keep]

    if not all_games and not carried_rows:
        return _empty_refresh_result(
            "No games found in lookahead window. " + " | ".join(src_summary),
            src_summary,
            slate_known,
        )

    # 1a. Series dedup. Best-of-N playoff sources (NHL, NBA, MLB, NCAA
    # basketball/baseball) return EVERY scheduled game in a series, so a
    # Carolina vs Montreal best-of-7 can produce 4-7 separate GameRows
    # with the same team-pair and different dates. The user wants ONE
    # channel per series showing the next game; subsequent series games
    # appear after the prior one is removed by a later refresh. Group
    # by (sport_prefix, frozenset of teams) and keep the chronologically
    # earliest start_time in each group; the rest are dropped from this
    # refresh. League sources are unaffected: same team-pair appearing
    # twice in a 7-day window is rare and means a real fixture/replay.
    all_games, game_sources, deduped_count = _dedup_series_games(
        all_games, game_sources,
    )
    if deduped_count:
        logger.info(
            "[ranked_matchups] series dedup: dropped %d redundant "
            "series-game rows (kept earliest per team-pair)",
            deduped_count,
        )

    # 1b. Favorites-only gate (Discord req). Applied BEFORE scoring so the
    # Monte Carlo importance simulation never runs on a game we're about to
    # drop. Independent of and composable with the per-source
    # friendlies_favorites_only gate (a friendly already gated to favorites
    # simply survives this too). See `_filter_favorites_only`.
    if fav_only_mode in _FAVORITES_ONLY_ACTIVE_MODES and not favorites:
        logger.warning(
            "[ranked_matchups] favorites_only=%s but no Favorites are "
            "configured; gate is a no-op (would otherwise blank the guide)",
            fav_only_mode,
        )
        src_summary.append("favorites-only: ignored (no favorites set)")
    else:
        all_games, game_sources, fav_dropped = _filter_favorites_only(
            all_games, game_sources, favorites, fav_only_mode,
            always_keep=recorded_teams,
        )
        if fav_dropped:
            postseason_note = (
                " (postseason games kept)"
                if fav_only_mode == _FAVORITES_ONLY_POSTSEASON else ""
            )
            logger.info(
                "[ranked_matchups] favorites_only=%s: dropped %d non-favorite "
                "game(s)%s", fav_only_mode, fav_dropped, postseason_note,
            )
            src_summary.append(f"favorites-only ({fav_only_mode}): dropped {fav_dropped}")
        if not all_games and not carried_rows:
            return _empty_refresh_result(
                "Favorites-only filter dropped every game in the lookahead "
                "window. " + " | ".join(src_summary),
                src_summary,
                slate_known,
            )

    # 2. Score. The Lahvička Monte Carlo importance signal covers three
    # related concerns structurally:
    #   - stakes for the playing teams → home + away queries in the batch
    #   - impact_on_favorites for non-playing favorites → favorite queries
    #     in the same batch (one season replay per match shared across all
    #     queries via monte_carlo_importance_batch)
    #   - late-season amplification → emerges naturally from the
    #     contingency table getting sharper as elimination drops more
    #     outcomes out of contention.
    from .scoring import (
        match_favorites, LEAGUE_CONTEXTS, build_impact_narratives,
        compute_match_importance, knockout_importance, knockout_premium_note,
    )
    importance_seasons = _importance_seasons(settings)
    scored: List[Tuple[Any, GameSignals, Any]] = []
    # Scoring is the long, otherwise silent phase. Log its start and steady
    # progress (#227): a run that hits the subprocess ceiling reports its last
    # log line as "last step reached", and without these that line is the end
    # of the fetch, which sends whoever reads it to the wrong phase.
    score_started = time.monotonic()
    logger.info("[ranked_matchups] scoring %d games", len(all_games))
    # Scoring is when the season lists matter; a fetch that failed during the
    # early reads gets its one retry here (#228), BEFORE the shared importance
    # run below, which is the first thing to read them.
    _soccer_allow_scoring_retry()
    # Again, now: a bracket whose season fetch failed at fetch time gets its
    # retry here, and a row placed against an empty bracket would otherwise
    # never reach its tie (#243). Idempotent on rows already placed. The
    # bracket's own fetch (an ESPN day sweep, a series schedule) is
    # guaranteed that retry the same way as the soccer season lists (#245).
    for src in {id(s): s for s in game_sources}.values():
        retry = getattr(src, "allow_bracket_scoring_retry", None)
        if callable(retry):
            retry()
        _place_in_bracket(src, [g for g, s in zip(all_games, game_sources) if s is src],
                          for_scoring=True)
    # Importance for every game whose source can share simulated seasons,
    # computed per league up front (#230); the loop below falls back to the
    # per-game simulator only for the rest (knockouts, active group->knockout
    # chains, a game missing from its source's pool).
    shared_importance = (
        _shared_league_importance(all_games, game_sources, favorites, importance_seasons)
        if weights.importance > 0 else {}
    )
    for done_n, (g, src) in enumerate(zip(all_games, game_sources)):
        # done_n games are finished when this one starts, so a timeout here
        # reports what was actually completed, not this game as if done.
        if done_n and done_n % _SCORING_PROGRESS_EVERY == 0:
            logger.info(
                "[ranked_matchups] scoring: %d/%d games done (%.0fs), now %s",
                done_n, len(all_games), time.monotonic() - score_started,
                getattr(src, "sport_label", "?"),
            )
        extra = g.extra or {}
        comp_code = extra.get("fd_competition_code")
        league_ctx = LEAGUE_CONTEXTS.get(comp_code) if comp_code else None

        # TWO TABLES, DELIBERATELY, and they must not be merged (#209).
        #
        # SCORING reads the seeded table: `standings_table` is the ranking
        # prior, and the rank pool, the exhaustiveness flag and the
        # favorites-in-league set below all feed the score. Switching them to
        # the current table would silently re-rank every early-season game,
        # which is a different change from fixing the prose.
        #
        # PROSE reads the current table, inside `_impact_narratives_for`,
        # because a sentence a human reads must be true today.
        scoring_table = extra.get("standings_table") or []
        favs_with_standings = _favorites_with_standings(extra, favorites)

        # Pre-render the natural-language impact narrative now and stash
        # on the row so it survives the post-score cap/resort. Apply
        # reads it straight from the cache without redoing the standings
        # lookup. Narrative is editorial output (separate from scoring);
        # the importance signal handles scoring directly.
        g.extra["impact_narratives"] = _impact_narratives_for(
            extra, g.home, g.away, favorites, build_impact_narratives,
        )

        # Monte Carlo importance. Queries cover the two playing teams'
        # outcome bands AND any in-league favorites' outcome bands
        # (so a non-favorite game that swings a favorite's relegation
        # chance gets credit structurally). An `importance=0` scoring weight
        # disables the per-game cost entirely. Catches any exception
        # so a flaky source can't take down the entire refresh.
        importance_pts: float = 0.0
        importance_notes: List[str] = []
        importance_thresholds_hit: List[str] = []
        if done_n in shared_importance:
            importance_pts, importance_notes, importance_thresholds_hit = shared_importance[done_n]
        elif weights.importance > 0 and _importance_applies(src, league_ctx, g):
            try:
                importance_pts, importance_notes, importance_thresholds_hit = (
                    compute_match_importance(
                        src, g, league_ctx, n_sims=PER_GAME_IMPORTANCE_SIMS,
                        favorites_in_league=[f["name"] for f in favs_with_standings],
                    )
                )
            except Exception as e:
                logger.warning(
                    "[ranked_matchups] importance failed for %s vs %s: %s",
                    g.home, g.away, e,
                )

        # International-tournament knockout FLOOR (World Cup, EURO). A
        # knockout tie placed in its simulated bracket (#243) scores its real
        # stakes above, usually well over this; one that could not be placed
        # scores 0 and would rank at the bottom, under placeholder_min_score.
        # So the round-scaled premium applies only when it beats the simulated
        # value: DO NOT make it an override, which cut a placed EURO final
        # from 18.4 to 6.0 (see scoring._KNOCKOUT_IMPORTANCE). The gate
        # (competition + knockout stage) lives in the pure, unit-tested
        # scoring.knockout_importance, so group games and club and domestic
        # cups are not affected.
        _ko_premium = knockout_importance(comp_code, extra.get("stage"))
        if _ko_premium is not None and _ko_premium > importance_pts:
            importance_pts = _ko_premium
            importance_notes = [knockout_premium_note(comp_code)]
            importance_thresholds_hit = []

        # Season records for the description writer (#318), tallied from the
        # season list require_season already read (record_extra never fetches
        # one). A source that stamps its own records (ncaaf.py, from CFBD)
        # keeps them.
        _record_extra = getattr(src, "record_extra", None)
        if callable(_record_extra) and not (
            "record_home" in g.extra or "record_away" in g.extra
        ):
            try:
                g.extra.update(_record_extra(g.home, g.away))
            except Exception as e:
                logger.warning(
                    "[ranked_matchups] season records failed for %s vs %s: %s",
                    g.home, g.away, e,
                )

        # Rivalry detection: source-set is_rivalry takes precedence (no adapter
        # currently does this, but the door is open); otherwise we consult the
        # static rivalries.json list. See #8.
        from .rivalries import rivalry_name as _rivalry_name
        _known_trophy = _rivalry_name(g.home, g.away, g.sport_prefix)
        rivalry_flag = bool(g.is_rivalry) or _known_trophy is not None
        # "" means a known rivalry with no trophy recorded, so only a real
        # name is stamped. The description writer may state it; without it a
        # preview can only call a fixture a rivalry in the abstract, which is
        # what let "the Apple Cup" go unnamed on a game that IS the Apple Cup.
        if _known_trophy:
            g.extra["rivalry_trophy"] = _known_trophy

        # A rank is only comparable across sports once you know how many
        # teams carry one. The standings table IS the pool for a league
        # source; poll sources fall back to the source's declared depth.
        # See scoring._rank_strength.
        rank_pool = len(scoring_table) or getattr(
            src, "rank_pool_size", None,
        )
        # A standings table lists every club, so it is EXHAUSTIVE and last
        # place is genuinely worst. A poll lists only the top N of a much
        # larger field, so its last entry is still elite. See
        # scoring._rank_strength.
        rank_pool_exhaustive = bool(scoring_table)
        # A poll's ranks are positions in the sport's whole eligible field
        # (#198: AP #25 is 25th of 138 FBS teams, not last of 25). A league
        # table is its own field, so it never forwards one.
        rank_field = None if rank_pool_exhaustive else getattr(
            src, "rank_field_size", None,
        )

        signals = GameSignals(
            rank_a=g.rank_home,
            rank_b=g.rank_away,
            rank_pool_size=rank_pool,
            rank_pool_exhaustive=rank_pool_exhaustive,
            rank_field_size=rank_field,
            team_a=g.home,
            team_b=g.away,
            favorite_match=match_favorites(g.home, g.away, favorites),
            spread=g.spread,
            closeness=g.closeness,
            is_rivalry=rivalry_flag,
            tournament_stage=extra.get("stage"),
            importance_points=importance_pts,
            importance_notes=importance_notes,
            importance_thresholds_hit=importance_thresholds_hit,
        )
        score = score_game(
            signals, weights,
            league_weight=league_weights.get(str(g.sport_prefix or "").casefold(), 1.0),
            league=str(g.sport_prefix or ""),
        )
        scored.append((g, signals, score))

    # Adaptive normalization (#7): re-derive each game's final score from
    # the batch's median raw, so top games feel "top" regardless of
    # where in the season we are. Opt-in via `adaptive_scoring`; the
    # default keeps the absolute-tanh compression in score_game.
    if bool(settings.get("adaptive_scoring", False)) and scored:
        from .scoring import adaptive_compress
        raws = [score.raw for _, _, score in scored]
        finals = adaptive_compress(raws)
        for (game, sigs, score), new_final in zip(scored, finals):
            del game, sigs  # unpacking only; the GameScore is what we update
            score.final = round(new_final, 2)

    # Sort: today's games first (0 before 1), then 0-10 score desc, then raw as
    # tiebreak, then start_time ascending. So a game today with ★7 outranks a
    # game next week with ★9.5.
    tz_local = _resolve_tz(settings.get("local_timezone", "UTC"))

    def _sort_key(item):
        # Favorites-first within today's bucket: even a lukewarm Tottenham
        # game should beat a 9.5-rated title-race contender for THIS user.
        # The favorite-weight bump alone wasn't enough: Man City still
        # dominated the top-5 because their stakes+rank pile was bigger
        # than the default favorite weight (6) could overcome. Adding favorite-match as
        # a hard sort key guarantees slots 1..N_favorites belong to the
        # favorite-involved games whenever they exist in the bucket.
        game, signals, score = item
        return (
            0 if _is_today_local(game.start_time, tz_local) else 1,
            0 if signals.favorite_match else 1,
            -score.final,
            -score.raw,
            game.start_time,
        )

    scored.sort(key=_sort_key)

    # 3. Cap to max_games but always include favorites. Re-sort using the same
    # key so today-first + final + raw tiebreak survive the cap (otherwise the
    # whole "today's games occupy lowest channel numbers" guarantee breaks
    # whenever the cap kicks in).
    # Retain max_games PLUS a bench (#197). The bench is promotion stock for
    # the reaper: without it the guide just shrinks as games finish, because
    # everything below the cap is discarded here even though it has already
    # been fetched, scored and Monte-Carlo simulated at full cost.
    bench_size = _bench_size(settings)
    retain = max_games + bench_size
    from .scoring import match_favorites as _match_names
    recorded_by_game = {
        id(g): (_match_names(g.home, g.away, recorded_teams) if recorded_teams else [])
        for g, _sig, _sc in scored
    }

    def _forced(item) -> bool:
        # Favorites and recorded teams (#216) are never capped away. A recorded
        # team is NOT a favorite: it gets no score weight and no favorites-first
        # sort slot, only the guarantee of being on the list.
        # A game held on air (#240) is never capped away either: removing it
        # mid-game is the defect the hold exists to stop.
        return (bool(item[1].favorite_match) or bool(recorded_by_game.get(id(item[0])))
                or id(item[0]) in held_ids)

    # The minimum score (#313) runs BEFORE the cap, so it trims the list and the
    # bench alike (a bench game is promoted straight onto the list later), and
    # after adaptive scoring, so it compares the score the user sees.
    min_score = _resolve_min_score(settings)
    below_min_score = 0
    if min_score > 0:
        kept = [s for s in scored if _forced(s) or _meets_min_score(s[2].final, min_score)]
        below_min_score = len(scored) - len(kept)
        scored = kept
        if below_min_score:
            logger.info(
                "[ranked_matchups] refresh: dropped %d game(s) scoring below the "
                "minimum score %g", below_min_score, min_score,
            )

    if len(scored) > retain:
        forced = [s for s in scored if _forced(s)]
        rest = [s for s in scored if not _forced(s)]
        keep_rest = rest[: max(0, retain - len(forced))]
        scored = sorted(forced + keep_rest, key=_sort_key)

    # 4. EPG match each game to a Dispatcharr channel.
    # _build_epg_lookup excludes ALL our virtual channels by tvg_id prefix:
    # covers both the current target group and any orphans from a renamed group.
    # Only the exclusion half is used at LOOKUP time; demotion is ordering-only
    # and therefore an apply-time concern. See _group_policy.
    _excluded_stream_ids = _streams_in_groups(_group_policy(settings)[1])
    # When matching started reading streams and channels. refreshed_at is
    # stamped at the cache write, AFTER matching, so an M3U refresh that lands
    # during matching would look older than the cache and its feeds would never
    # be rematched. _match_snapshot_time reads this; see _maybe_rematch_after_m3u.
    matched_at = datetime.now(timezone.utc)
    epg_lookup = _build_epg_lookup(
        local_tz=_resolve_tz(settings.get("local_timezone", "UTC")),
        excluded_stream_ids=_excluded_stream_ids,
    )
    api_key = _resolve_key(settings, "anthropic_api_key", ANTHROPIC_KEY_PATH)
    model = settings.get("model", "claude-haiku-4-5")
    # #108: off-by-default. When on, the matcher stacks same-fixture provider
    # variants as fallback streams so a single upstream 503 doesn't dark out
    # the matchup channel.
    widen = bool(settings.get(_WIDEN_STREAM_POOL_SETTING, False))
    matches = match_games_to_channels(scored, epg_lookup, api_key, model, widen=widen)
    policy_excluded = epg_lookup.stats.get("policy_streams_excluded", 0)
    if policy_excluded:
        logger.info(
            "[ranked_matchups] refresh: skipped %d candidate stream(s) in "
            "excluded channel groups (see 'Exclude stream groups')",
            policy_excluded,
        )
    stale_dropped = epg_lookup.stats.get("stale_dated_streams_dropped", 0)
    stale_chans = epg_lookup.stats.get("stale_dated_channels_dropped", 0)
    if stale_dropped or stale_chans:
        logger.info(
            "[ranked_matchups] refresh: skipped %d stream(s) and %d channel(s) "
            "whose name dated them before their game (an earlier event with "
            "the same teams)",
            stale_dropped, stale_chans,
        )

    # 5. Build cache payload (transparent: every signal + breakdown stored)
    games_payload = []
    for (game, signals, score), match in zip(scored, matches):
        games_payload.append({
            "sport_prefix": game.sport_prefix,
            "sport_label": game.sport_label,
            "home": game.home,
            "away": game.away,
            "rank_home": game.rank_home,
            "rank_away": game.rank_away,
            # Persisted so the cache-replay scorer in _rescore_cached_game
            # reproduces the refresh's rank points instead of silently
            # defaulting a league game to a 25-team pool.
            "rank_pool_size": signals.rank_pool_size,
            "rank_pool_exhaustive": signals.rank_pool_exhaustive,
            "rank_field_size": signals.rank_field_size,
            "start_time_utc": game.start_time.isoformat(),
            "kickoff_local": _format_kickoff(game.start_time, tz_local),
            "is_today": _is_today_local(game.start_time, tz_local),
            "venue": game.venue,
            "spread": game.spread,
            "closeness": game.closeness,
            "score": score.final,           # 0-10 (display-facing)
            "score_raw": score.raw,         # unbounded sum (sort tiebreak)
            "score_breakdown": score.breakdown,
            "score_notes": score.notes,
            "favorites_matched": signals.favorite_match,
            "recorded_matched": recorded_by_game.get(id(game), []),
            "is_rivalry": signals.is_rivalry,
            "tournament_stage": signals.tournament_stage,
            "importance_points": signals.importance_points,
            "importance_notes": signals.importance_notes,
            "importance_thresholds_hit": signals.importance_thresholds_hit,
            **_match_fields(match),
            "extra": dict(game.extra) if game.extra else {},
        })

    # `games` is what apply puts on air; `bench` is everything else that was
    # scored, kept in sort order for the reaper to promote from. Splitting
    # here rather than tagging rows means _action_apply needs no change at
    # all: it still applies exactly the list it is given.
    applied_payload, bench_payload = _split_applied(games_payload, max_games)
    # A held game the fetch still lists may have sorted onto the bench; it is
    # on air, so it stays applied (#240).
    if held:
        rescued = [r for r in bench_payload if _build_marker_key(r) in held]
        if rescued:
            bench_payload = [r for r in bench_payload if _build_marker_key(r) not in held]
            applied_payload.extend({**r, _HELD_ON_AIR: True} for r in rescued)
    # A carried game that has not started is held only because its source
    # failed (#240, #261); the minimum score still applies to it, with the
    # same exemptions as above (second-opinion finding). One that is on air
    # stays whatever it scored.
    if carried_rows and min_score > 0:
        from .scoring import match_favorites as _match_carried
        now_utc = datetime.now(timezone.utc)

        def _carried_keeps(row) -> bool:
            start = parse_iso_utc(row.get("start_time_utc"))
            teams = (row.get("home") or "", row.get("away") or "")
            return (
                (start is not None and start <= now_utc)
                or bool(favorites and _match_carried(*teams, favorites))
                or bool(recorded_teams and _match_carried(*teams, recorded_teams))
                or _meets_min_score(row.get("score"), min_score)
            )

        kept_rows = [r for r in carried_rows if _carried_keeps(r)]
        below_min_score += len(carried_rows) - len(kept_rows)
        carried_rows = kept_rows
    if carried_rows:
        carried = _carry_forward(carried_rows, epg_lookup, api_key, model, widen)
        applied_payload.extend(carried)
        logger.info(
            "[ranked_matchups] refresh: kept %d game(s) on air that this fetch "
            "did not list (already started, or their source returned nothing "
            "or lost their day)",
            len(carried),
        )
        src_summary.append(f"kept on air: {len(carried)}")

    # A competition whose season list could not be fetched had no standings
    # stakes simulated for its games; report it like a failed source (#228).
    # "Not simulated", not "scored 0": a World Cup or EURO knockout tie still gets its
    # round premium. Before the cache write, so Show current state sees it.
    for code, err in _soccer_season_fetch_failures().items():
        src_summary.append(_source_error_entry(f"{code} season fixtures (stakes not simulated)", err))
    # Likewise a playoff bracket whose fetch gave up (#245): its games were
    # not placed in their series, so they carry no bracket stakes. One entry
    # per label: two sources can share one (the NCAA Baseball Postseason
    # pair), and one outage must not read as two failed sources.
    bracket_failures: Dict[str, List[str]] = {}
    for src in sources:
        failure = getattr(src, "bracket_fetch_failure", None)
        err = failure() if callable(failure) else None
        if isinstance(err, str) and err:
            errs = bracket_failures.setdefault(src.sport_label, [])
            if err not in errs:
                errs.append(err)
    for label, errs in bracket_failures.items():
        src_summary.append(_source_error_entry(f"{label} bracket (stakes not simulated)", "; ".join(errs)))
    # A points-based season scored from its last complete read (#289
    # follow-up); one with no kept read was held as an outage at fetch. Only
    # when importance ran: a seed read at build time used nothing otherwise.
    if weights.importance > 0:
        src_summary.extend(_season_fallback_entries(sources, game_sources))

    cache = {
        "refreshed_at": datetime.now(timezone.utc).isoformat(),
        "matched_at": matched_at.isoformat(),
        "summary": src_summary,
        "max_games": max_games,
        "bench_size": bench_size,
        "weights": asdict(weights),
        "games": applied_payload,
        "bench": bench_payload,
        _BELOW_MIN_SCORE_KEY: below_min_score,
        _EMPTY_SLATE_KNOWN_KEY: slate_known,
    }
    _write_cache(cache)

    if bench_payload:
        logger.info(
            "[ranked_matchups] refresh: %d games applied, %d held on the bench "
            "for backfill", len(applied_payload), len(bench_payload),
        )

    games_payload = applied_payload
    matched = sum(1 for g in games_payload if _is_playable(g))
    # Upstream breakage gets its own WARNING line and leads the message (#227):
    # buried in the per-source summary below, a failed source or "0
    # matched" reads as a normal run, and the scheduled log is the only record
    # a background run leaves.
    problems = _slate_problems(src_summary, games_payload)
    for problem in problems:
        # The existing source-failure summary is the quota warning too. Do
        # not emit a second warning for the same expected hold above it.
        detail = ("; " + " | ".join(quota_holds + quota_notes)
                  if quota_holds and problem.startswith(_QUOTA_PROBLEM_LEAD) else "")
        logger.warning("[ranked_matchups] refresh: %s%s", problem, detail)
    if quota_notes and not quota_holds:
        logger.warning("[ranked_matchups] %s", " | ".join(quota_notes))
    lead = "".join(f"WARNING: {p}. " for p in problems)
    return {
        "status": "ok",
        # Structured copy of the WARNING lead, so a v3 run reports `partial`
        # (lifecycle.host_outcome) without parsing the message.
        "warnings": problems,
        "message": (
            lead
            + f"Refreshed: {len(games_payload)} games scored, {matched} matched to a broadcast. "
            + (f"{below_min_score} below the minimum score left out. " if below_min_score else "")
            + " | ".join(src_summary)
        ),
    }


# ---------- EPG lookup (closure over Django ORM) ----------

def _build_epg_lookup(local_tz=timezone.utc, excluded_stream_ids=frozenset()):
    """Return a callable: GameRow -> List[ChannelCandidate]. Closure over ORM.

    `local_tz` is the user's configured timezone. It is used ONLY to widen the
    date window Path C rejects stale streams against (#164); nothing else in
    here is timezone-sensitive, so the UTC default is safe for callers (the
    diagnose action) that have no reason to thread a setting through.

    Excludes any channel that is one of OUR virtual channels (see
    _owned_tvg_id_q): covers the configured target group AND any old groups
    left over from a prior target_group_name. Without this, the matcher
    self-matches against our prior-run channels because their EPG titles
    literally contain the team names.

    Pre-filters at the DB level: only fetches programs that are TEAM-relevant
    (program title contains a team keyword OR program's channel has a team
    keyword in its name). Prime-time windows can carry 4000+ programs across
    a Dispatcharr instance: fetching all of them and filtering in Python had
    a 2000-row hard cap that silently dropped real matches (regression
    against the old uncapped path was ch_id=111919 'EPL 07ⓧ: ... vs Brentford
    FC' getting omitted from the candidate list for the live game window).
    """
    from .matcher import (
        ChannelCandidate,
        _strong_team_keywords,
        _team_keywords,
        both_teams_in_one_segment,
        name_is_stale_for_game,
    )
    from apps.channels.models import Channel, Stream
    from apps.epg.models import ProgramData
    from django.db.models import Q

    # Counters the caller reports after the whole slate is matched. A dict
    # rather than a nonlocal int so the accessor below is a plain attribute.
    stats = {"stale_dated_streams_dropped": 0, "stale_dated_channels_dropped": 0,
             "policy_streams_excluded": 0}

    def lookup(game) -> List[ChannelCandidate]:
        # Per-game match window: soccer needs a tighter window to avoid
        # false-matching pre-game preview shows earlier in the day; NCAAF
        # / NFL keep the wide default for long pre-game shows + OT. See #4.
        # A soccer knockout's longer post window comes from its own `extra`
        # (#257), so pass it, not just the prefix.
        pre_min, post_hours = _epg_match_window(
            game.sport_prefix, getattr(game, "extra", None))
        window_start = game.start_time - timedelta(minutes=pre_min)
        window_end = game.start_time + timedelta(hours=post_hours)

        # EARLIEST plausible calendar date for this game, used to reject stream
        # names advertising a previous night (#164). Provider names are stamped
        # in the broadcaster's local zone (almost always ET), which can sit a day
        # either side of both UTC and the user's zone, so take the earlier of the
        # two rather than picking one and being wrong for half the slate. Erring
        # early costs at most one extra stale feed; erring late drops the LIVE
        # feed for any night game whose UTC date has already rolled over.
        # Eastern is in the min() itself, not only via the user's zone (#324):
        # for a user east of UTC both their date and UTC's can be a day AFTER
        # the ET date the provider stamped, which dropped the CORRECT feed of
        # every late-evening ET game for them.
        earliest_game_date = min(
            game.start_time.astimezone(timezone.utc).date(),
            game.start_time.astimezone(local_tz).date(),
            game.start_time.astimezone(_PROVIDER_STAMP_TZ).date(),
        )

        # Field events (#127) have no opponent: the away side is the "Field"
        # sentinel. Match on the event name (home) alone, both for the Path A
        # title pre-filter and the Path B channel-name query below, mirroring
        # the matcher's single-sided tiers. Two-team games keep both sides.
        field = is_field_event(game.away, getattr(game, "extra", None))
        # Two keyword tiers (#162). The both-teams gates below (Path B channel
        # name, Path C stream name) may use WEAK place-name keywords, because
        # requiring both sides in one segment is specific enough that a
        # city-only feed name like 'Cincinnati vs. San Jose' is a correct match.
        # Path A's title query admits on a SINGLE keyword, so it must use strong
        # keywords only, or the bare metro pulls every same-city franchise into
        # the pool. Field events are single-sided, so everything they do is a
        # single-keyword admission and they use strong keywords throughout.
        home_kws = _team_keywords(game.home)
        away_kws = [] if field else _team_keywords(game.away)
        strong_home = _strong_team_keywords(game.home)
        strong_away = [] if field else _strong_team_keywords(game.away)
        if field:
            home_kws = strong_home
            all_kws = strong_home
            if not home_kws:
                return []
        else:
            all_kws = strong_home + strong_away
            if not (home_kws and away_kws):
                return []

        def _or_icontains(dbfield, kws):
            """OR of `<dbfield>__icontains=kw` over kws. One source of truth for
            the three keyword-substring queries below (programme title, channel
            name, stream name).

            Empty kws returns a match-NOTHING Q, NOT a bare `Q()`: an empty
            Django Q matches EVERY row, so a future caller passing no keywords
            would silently select the whole table. All current call sites guard
            against empty kws, but the safe contract is enforced here too.
            """
            if not kws:
                return Q(pk__in=[])
            q = Q()
            for kw in kws:
                q |= Q(**{f"{dbfield}__icontains": kw})
            return q

        # Path A: programs in window whose TITLE mentions any team keyword,
        # OR whose SUB-TITLE does, OR whose DESCRIPTION names BOTH sides (#143).
        #
        # European public broadcasters (ORF, ARD, ZDF, SRF) put the competition
        # in the title and the fixture underneath it: title 'FIFA Fussball WM
        # 2026', sub-title 'Gruppe F: Schweden - Tunesien', description naming
        # both squads in prose. Reading only the title produced ZERO candidates
        # for those broadcasts, so the games never matched at all.
        #
        # The three fields get DIFFERENT gates on purpose. Title and sub-title
        # are short, curated, and about this programme, so a single keyword is
        # enough. A description is long free prose that routinely name-drops
        # other teams ('... beat Brazil last week'), so admitting on one keyword
        # there would drag half the guide into the Tier-3 candidate pool. It
        # requires BOTH sides, which is the same reasoning that makes the Path B
        # channel-name gate two-sided.
        title_q = _or_icontains("title", all_kws) | _or_icontains("sub_title", all_kws)
        if field:
            # Single-sided: there is no opponent to require.
            title_q |= _or_icontains("description", strong_home)
        elif strong_home and strong_away:
            title_q |= (
                _or_icontains("description", strong_home)
                & _or_icontains("description", strong_away)
            )
        title_progs = list(
            ProgramData.objects
            .filter(start_time__lt=window_end, end_time__gt=window_start)
            .filter(title_q)
            .only("id", "title", "sub_title", "description",
                  "start_time", "end_time", "epg_id")
        )

        # Path B: channels whose NAME mentions BOTH teams. Include them even
        # without EPG entries in window: provider channels often advertise the
        # match in the channel NAME but carry no program data (e.g.
        # 'AU (STAN 01) | Manchester United v Brentford ...', or the World Cup
        # per-game feeds 'FIFA World Cup 2026 06: USA 02:00 Paraguay'). Requiring
        # BOTH teams here (not just any keyword) is deliberate (#123): it is
        # exactly what Tier-1 strict needs, it stops single-team team-branded
        # home channels from leaking into the Tier-3 LLM candidate set, and it
        # keeps short broadcast aliases (e.g. 'USA') from dragging in every
        # unrelated channel that merely contains the substring.
        if field:
            # Single-sided: a channel naming the event is the broadcast. ANDing
            # the "Field" sentinel here (as the two-team path does) would match
            # nothing, which is the #127 bug.
            name_q = _or_icontains("name", home_kws)
        else:
            name_q = _or_icontains("name", home_kws) & _or_icontains("name", away_kws)
        name_match_chans = list(
            Channel.objects
            .filter(name_q)
            .exclude(_owned_tvg_id_q())
            .only("id", "name", "epg_data_id")
        )

        # Merge: programs (Path A) → resolved channels, plus name-matched
        # channels (Path B) which contribute one synthetic candidate each
        # using the game's broadcast slot when they have no real EPG entry.
        out: List[ChannelCandidate] = []
        seen_channel_ids = set()

        if title_progs:
            epg_ids = {p.epg_id for p in title_progs if p.epg_id}
            chan_qs = (
                Channel.objects
                .filter(epg_data_id__in=epg_ids)
                .exclude(_owned_tvg_id_q())
                .only("id", "name", "epg_data_id")
            )
            chan_by_epg = {}
            for c in chan_qs:
                chan_by_epg.setdefault(c.epg_data_id, []).append(c)
            for p in title_progs:
                for c in chan_by_epg.get(p.epg_id, []):
                    if c.id in seen_channel_ids:
                        continue
                    seen_channel_ids.add(c.id)
                    out.append(ChannelCandidate(
                        channel_id=c.id,
                        channel_name=c.name,
                        program_title=p.title or "",
                        program_start=p.start_time,
                        program_end=p.end_time,
                        # Carried so Tier 2 can win on a fixture that lives
                        # BELOW the title (#143). Without it an ORF programme
                        # titled 'FIFA Fussball WM 2026' becomes a candidate and
                        # then loses every regex tier, falling through to the
                        # LLM for a match the sub-title states outright.
                        # getattr, not attribute access: the offline replay
                        # harness and the test fake-ORM build lightweight row
                        # stubs, and a snapshot taken before these columns were
                        # exported has neither. Missing == no extra text, which
                        # is exactly the pre-#143 behaviour.
                        program_extra=" ".join(
                            x for x in (getattr(p, "sub_title", "") or "",
                                        getattr(p, "description", "") or "") if x
                        ),
                        program_sub_title=getattr(p, "sub_title", "") or "",
                        # The EPG is current, but the NAME may be a slot that
                        # still carries last week's event, and Tier 1 reads
                        # the name. Path B below would have dropped this
                        # channel; here it keeps its programme evidence (#324).
                        channel_name_stale=name_is_stale_for_game(
                            c.name or "", earliest_game_date),
                    ))

        for c in name_match_chans:
            if c.id in seen_channel_ids:
                continue
            seen_channel_ids.add(c.id)
            # Path B has no time window either (#324): a provider event slot
            # keeps last week's name until an M3U refresh renames it, and that
            # name still names both schools. Same predicate and reference date
            # as Path C below. A channel Path A already found keeps its EPG
            # evidence, which is why this sits after the seen-check.
            if name_is_stale_for_game(c.name or "", earliest_game_date):
                stats["stale_dated_channels_dropped"] += 1
                continue
            out.append(ChannelCandidate(
                channel_id=c.id,
                channel_name=c.name,
                program_title="",  # no real program; tier-1 matches via channel name
                program_start=game.start_time,
                program_end=window_end,
            ))

        # Path C: STREAMS whose NAME names both teams (or, for field events, the
        # event name). Providers spin up dedicated per-match feeds whose matchup
        # lives in the STREAM name ('USA Soccer10: ... Iran vs New Zealand')
        # while the parent channel is generically named and carries no EPG, so
        # Path A (EPG title) and Path B (channel name) both miss them. We match
        # the stream by name and attach ONLY that stream (stream-granular):
        # channel_id is a negative sentinel (never a real PK), and channel_name
        # is the stream name so the matcher's Tier-1 treats a stream naming both
        # teams with the same confidence as a channel naming both teams. Streams
        # carry no schedule, so there is no time-window filter; the specific
        # team-pair gate is what keeps it tight. Re-selecting a stream already
        # attached to our own virtual channel is harmless: the apply de-dupes
        # and the end state converges. The DB predicate is identical to Path B's
        # `name_q` (both query a `name` field with the same both-teams gate), so
        # it is reused rather than rebuilt; the per-segment refinement below is
        # what makes the stream-name case safe against feed-prefix collisions.
        # #206 exclusion is applied HERE as well as in the apply. If it were
        # apply-only, the matcher could still pick an excluded stream as a
        # game's PRIMARY and cache it as the match, which then has to be undone
        # downstream. Taking it out of the candidate set means the match never
        # references it. Empty set = no filtering, so the default is unchanged.
        for s in Stream.objects.filter(name_q).exclude(tvg_id__startswith="ranked_matchups_slate:").only("id", "name"):
            if s.id in excluded_stream_ids:
                stats["policy_streams_excluded"] += 1
                continue
            # Guard the feed-prefix false positive (e.g. 'USA Soccer09: Australia
            # vs Turkey' matching United States vs Australia: 'USA' is the feed
            # label, not the team). Two-team games require both sides to co-occur
            # in ONE ':'/'|'-delimited segment of the name. Field events are
            # single-sided (just the event name), so the segment gate does not
            # apply.
            # KEEP THIS even though Tier 1 now applies the same gate to every
            # candidate's channel_name (#129). Tiers 2 and 3 read program_title,
            # which for a stream candidate is also the stream name, and they are
            # NOT segment-gated. Dropping this would let a label-collision stream
            # bypass Tier 1 and be picked by the LLM instead.
            if not field and not both_teams_in_one_segment(
                s.name or "", home_kws, away_kws
            ):
                continue
            # Drop a feed whose NAME advertises an earlier date (#164). The
            # team-pair gate above is tight on teams and blind to dates, and
            # baseball plays the same opponent three nights running, so every
            # night's dedicated feed names the same two teams and all of them
            # pass. Roughly half the 22 streams attached to one Yankees game
            # were the two previous nights' finished broadcasts.
            if name_is_stale_for_game(s.name or "", earliest_game_date):
                stats["stale_dated_streams_dropped"] += 1
                continue
            out.append(ChannelCandidate(
                channel_id=-s.id,            # sentinel: not a real channel PK
                channel_name=s.name or "",   # stream name → Tier-1 sees both teams
                program_title=s.name or "",
                program_start=game.start_time,
                program_end=window_end,
                stream_id=s.id,
            ))
        return out

    lookup.stats = stats
    return lookup


# ---------- matchup feed outages ----------

def _action_check_recording_finals(settings):
    from . import recording_finals
    count = recording_finals.check(sys.modules[__name__], settings)
    return {"status": "ok", "stopped": count,
            "message": f"ESPN final check: stopped {count} recording(s); partial files kept."}


def _action_check_feeds(settings):
    from . import slate
    return slate.check(sys.modules[__name__], settings)


# ---------- apply ----------

def _game_end_utc(game: Dict[str, Any]) -> Optional[datetime]:
    """Best estimate of when a cached game FINISHES, in UTC.

    There is no real end time in any feed we consume, so this reuses the SAME
    per-game post-game window the EPG matcher already trusts
    (_epg_match_window): 4 hours for gridiron sports, 2.5 for league soccer, 3
    for a soccer knockout that can go to penalties (#257), and so on. DO NOT
    introduce a second duration table for reaping. The window is
    deliberately generous because it also has to cover overtime, and a reaper
    that fired earlier than the EPG window would delete a channel while its
    own programme entry still claimed the game was on air.
    """
    start_raw = game.get("start_time_utc")
    if not start_raw:
        return None
    start = parse_iso_utc(start_raw)
    if start is None:
        return None
    _pre_min, post_hours = _epg_match_window(
        game.get("sport_prefix") or "", game.get("extra"))
    return start + timedelta(hours=float(post_hours))


def _game_reap_at_utc(
    game: Dict[str, Any], remove_after_minutes: int,
) -> Optional[datetime]:
    """When this game's channel becomes eligible for reaping, or None if the
    game carries no usable start time (in which case it is never reaped: a
    row we cannot date is a row we must not delete on a guess)."""
    end = _game_end_utc(game)
    if end is None:
        return None
    return end + timedelta(minutes=max(0, int(remove_after_minutes)))


# Source event ids that identify ONE game for its whole life, in precedence
# order, each with the tag it carries in the marker. The first present, non-blank
# one becomes the game's identity (#217).
#
# DO NOT fall through to the kickoff-time hash when a source publishes an id.
# The marker is the channel's tvg_id and the key apply uses to find the game's
# existing Channel row, so a marker that includes the kickoff time changes when
# the game is rescheduled (flexed NFL games, weather, TV-slot moves, a feed
# correcting its time). Apply then creates a SECOND channel for the same game,
# and any Recording on the first row fires at the old time on a channel nobody
# maintains. The same holds for team names: a bracket slot published as TBD and
# filled in later is the same event.
#
# DO NOT add bare "game_id": it is the simulator's identity key (#181) and is
# synthetic on some pool rows (nhl.py / mlb.py stamp -(100000 + matchday)).
# tests/test_marker_identity.py fails if a source stamps an *_id key that is
# neither listed here nor exempted there.
#
# DO NOT reorder these, and DO NOT insert a key above one a source already
# stamps. Precedence is part of every existing channel's identity: a row that
# carries two keys would get a new marker, and _rekey_legacy_virtuals only
# migrates from the pre-#217 hash, not between id keys, so the channel would be
# recreated (recordings lost). New keys go at the END. The order is pinned by
# tests/test_marker_identity.py.
#
# cfbd_id (untagged) and fd_id ("fd_") keep the formats they had before #217 so
# those channels' tvg_ids did not move on upgrade. Tags keep id spaces apart:
# espn 42 and cbb 42 are different games.
#
# Not to be merged with simulation._MATCH_ID_KEYS: that list is the simulator's
# row-vs-fixture-pool identity and needs bare game_id; see its comment.
_MARKER_ID_KEYS: Tuple[Tuple[str, str], ...] = (
    ("cfbd_id", ""),
    ("fd_id", "fd_"),
    ("espn_event_id", "espn_"),
    ("nfl_game_id", "nfl_"),
    ("nba_game_id", "nba_"),
    ("nhl_game_id", "nhl_"),
    ("mlb_game_id", "mlb_"),
    ("wnba_game_id", "wnba_"),
    ("ncaaw_game_id", "ncaaw_"),
    ("ncaasbl_game_id", "ncaasbl_"),
    ("cbb_id", "cbb_"),
    ("boxing_event_id", "boxing_"),
)


def _legacy_marker_key(game: Dict[str, Any]) -> str:
    """The pre-#217 marker: cfbd_id, fd_id, else a hash of teams + kickoff.

    Kept for two jobs only: it is still the fallback for a row with no source
    id, and `_rekey_legacy_virtuals` uses it to find a channel created before
    the upgrade. Do not use it anywhere else.

    The hash MUST be process-stable: Python's builtin hash() is salted by
    PYTHONHASHSEED so it changes between restarts, which would make every game
    look new on each refresh and delete-and-recreate its channel every run. Use
    stable_hash_int instead.
    """
    sport = game.get("sport_prefix", "?")
    extra = game.get("extra") or {}
    cfbd_id = extra.get("cfbd_id")
    if cfbd_id:
        return f"{TVG_ID_PREFIX}{sport}:{cfbd_id}"
    fd_id = extra.get("fd_id")
    if fd_id:
        return f"{TVG_ID_PREFIX}{sport}:fd_{fd_id}"
    fallback = f"{game.get('away','')}|{game.get('home','')}|{game.get('start_time_utc','')}"
    return f"{TVG_ID_PREFIX}{sport}:{stable_hash_int(fallback)}"


def _build_marker_key(game: Dict[str, Any]) -> str:
    """Stable identifier per game so reruns find existing virtual channels.

    Format: ranked_matchups:<sport>:<tag><source-id>, from the first key in
    _MARKER_ID_KEYS the row carries. A row with no source id falls back to the
    legacy teams + kickoff hash, which does NOT survive a reschedule; see
    _MARKER_ID_KEYS for why every id-bearing source must be listed there.
    """
    sport = game.get("sport_prefix", "?")
    extra = game.get("extra") or {}
    for key, tag in _MARKER_ID_KEYS:
        val = extra.get(key)
        if val is not None and str(val).strip() != "":
            return f"{TVG_ID_PREFIX}{sport}:{tag}{str(val).strip()}"
    return _legacy_marker_key(game)


def _unique_by_marker(games) -> Tuple[List[Any], int]:
    """Keep the first game per marker, in order; return (games, n_dropped).

    DO NOT let apply see two games with one marker. The write loop would create
    two channels with the same tvg_id and the same channel number. Nothing in
    the database refuses that (_PER_GROUP_NUMBER_NOTE), so both are published
    and the guide binds arbitrarily between them. Since #217 a marker is a source event id, so the same
    event listed by two sources (or twice by one) collapses here even when the
    team names differ. The cache is in rank order, so the first is the best.
    """
    seen: set = set()
    out: List[Any] = []
    for g in games:
        m = _build_marker_key(g)
        if m in seen:
            continue
        seen.add(m)
        out.append(g)
    return out, len(games) - len(out)


def _rekey_legacy_virtuals(existing_virtuals: Dict[str, Any], games) -> List[Tuple[Any, str, str]]:
    """Re-key channels created under a pre-#217 marker to the game's new one.

    Mutates `existing_virtuals` (marker -> Channel) in place so the rest of
    apply finds the old row under the new marker and updates it, instead of
    creating a new channel and reaping the old one. DO NOT let that recreate
    happen: Recording.channel is on_delete=CASCADE, so replacing the row would
    drop the user's scheduled recordings.

    Returns [(channel, old_marker, new_marker)] for the caller to persist. Pure
    (no ORM) so it is unit-testable. Two cases are deliberately left to the
    normal stale path, which preserves recordings, instead of guessed at here:
      - the new marker already has a channel;
      - the legacy marker is AMBIGUOUS: two games in this slate hash to it (two
        TBD-vs-TBD bracket slots at one kickoff), so the old channel cannot be
        attributed to either, and handing it to the wrong one would move its
        recording onto the wrong game.
    A game rescheduled between the last pre-#217 apply and the first one after
    it is not found either (the hash uses the CURRENT kickoff); that game gets a
    new channel once, exactly as every reschedule did before #217.
    """
    legacy_counts: Dict[str, int] = {}
    for g in games:
        lm = _legacy_marker_key(g)
        legacy_counts[lm] = legacy_counts.get(lm, 0) + 1
    renames: List[Tuple[Any, str, str]] = []
    for g in games:
        new = _build_marker_key(g)
        legacy = _legacy_marker_key(g)
        if new == legacy or new in existing_virtuals or legacy not in existing_virtuals:
            continue
        if legacy_counts[legacy] > 1:
            continue
        ch = existing_virtuals.pop(legacy)
        existing_virtuals[new] = ch
        renames.append((ch, legacy, new))
    return renames


def _resolve_virtual_base(settings: Dict[str, Any], highest_non_virtual: float) -> int:
    """Resolve the base channel number for our virtual channels.

    WHAT THE BASE ACTUALLY DOES DEPENDS ON THE NUMBERING MODE, and conflating the
    two is what made this setting look broken (#202). In COMPACT mode the base is
    literally the first number in the band: 400 means channels start at 400. In
    KICKOFF mode (the default) it is only a FLOOR that the kickoff-time term is
    added to, and that term is ~5.5 million by late 2026, so a base of 400 yields
    ~5,548,720 and is invisible in practice. Any help text, log line or doc that
    calls this "the first channel number" without naming the mode is wrong.

    This is the resolver for COMPACT mode, and KICKOFF mode's last resort on a
    fresh install. DO NOT call it for kickoff mode directly: re-deriving the
    floor from the lineup on every apply renumbers every published game whenever
    the top of the lineup changes (#219). Kickoff goes through
    _resolve_kickoff_base, which remembers the floor.

    `virtual_channel_base` setting:
      - Positive int → use that as the base.
      - 0 (sentinel) → auto: pick (highest existing non-virtual channel) + 1,
        so virtuals slot in just after the user's real channels.
      - Anything unparseable → treat as auto.

    `highest_non_virtual` is the max channel_number across all channels that
    are NOT ours (see _owned_tvg_id_q for the ownership predicate). Caller
    passes 0 if there are no other channels.

    The auto path falls back to _AUTO_BASE_FALLBACK on a fresh install (no
    other channels exist) so we don't return 1 and squat on prime real estate.
    """
    explicit = _explicit_virtual_base(settings)
    if explicit is not None:
        return explicit
    candidate = int(highest_non_virtual) + 1
    return candidate if candidate > 1 else _AUTO_BASE_FALLBACK


def _explicit_virtual_base(settings: Dict[str, Any]) -> Optional[int]:
    """The user's `virtual_channel_base` when it is a positive number, else None
    (0, blank, negative or unparseable all mean auto). The one parse of the
    setting, shared by _resolve_virtual_base and _resolve_kickoff_base."""
    raw = settings.get("virtual_channel_base", DEFAULT_VIRTUAL_CHANNEL_BASE)
    try:
        base = int(float(raw))
    except (TypeError, ValueError):
        return None
    return base if base > 0 else None


# How many reserved numbers, in total, _infer_kickoff_base walks over when it
# works out how far a nudge can have pushed a published channel (see
# longest_nudge there). Measured with it: a 60-game slate (the max_games cap)
# infers in about 10 ms.
_INFER_RESERVED_RUN = 64


def _infer_kickoff_base(
    published: List[Tuple[Any, datetime, str]],
    tz,
    hint: Optional[int] = None,
    unpublished: Sequence[Tuple[datetime, str]] = (),
    reserved: Optional[set] = None,
    leaders: Optional[frozenset] = None,
) -> Optional[int]:
    """Recover the floor the published KICKOFF channels were numbered from.

    `published` is (live channel number, the game's kickoff, its marker) for
    every game that already has a channel; `unpublished` is (kickoff, marker)
    for the slate's games that do not have one yet, and `reserved` the numbers
    apply will hold back (other channels' numbers, and those of channels kept
    for a recording; apply collects both before the floor for this reason), and
    `leaders` the Favorites first leaders apply numbers with (#310). A kickoff
    number is ``base + minutes * SLOTS + slot`` (plus FAVORITES_FIRST_SHIFT for
    a game behind the leaders, a multiple of SLOTS), so each channel admits
    SLOTS candidate floors that put it inside its own kickoff minute's block.

    Each candidate is scored by RUNNING the placement apply will run
    (_place_kickoff_numbers, the same function _assign_channel_numbers uses) and
    counting the published channels that come out on the number they already
    carry. DO NOT go back to counting channels inside their block as a proxy for
    "does not move": a same-minute collision nudges a channel past the end of its
    block, and under the true floor the same nudge reproduces it every apply, so
    it does not move, yet the proxy counts it as lost. On a ten-game Saturday
    slate two such nudges made the floor one higher win, and that floor moved the
    channel sitting on the first slot of its block (review finding, #219).

    Ties go to the candidate most channels name exactly (a channel on the number
    a fresh placement from that floor would give it: its marker's hash slot, or
    the nudge above it), then to the one nearest `hint` (the floor auto mode
    would otherwise pick), then the lowest. Why every block candidate and not just the
    exact ones: a channel can sit off its hash slot (the #217 hold after its
    marker was re-keyed from the legacy hash), and when no channel names the true
    floor exactly, an exact-only search cannot find it. Why the `hint`: two
    channels, one of them rescheduled since it was numbered, name two floors that
    each keep one channel; the rescheduled one is off by whole hours (1920 per
    two hours), while the hint is off by at most the lineup's drift since the
    last apply.

    Only consulted when NUMBERING_STATE_PATH has no floor (the first apply after
    upgrading, or a lost file), so that apply keeps every published number
    instead of re-deriving the floor from the lineup (#219). The placement is
    run with NO record of what each channel was numbered for (#278), and that is
    exactly what apply then runs: the record is only valid under the floor it
    was written with, and with no floor remembered there is none to trust.
    """
    slots = CHANNEL_NUMBER_TIEBREAK_SLOTS
    rows: List[Tuple[str, int, int, int]] = []  # (marker, number, offset, block start)
    for number, start_dt, marker in published:
        if number is None or start_dt is None:
            continue
        offset = _kickoff_offset(start_dt, marker, tz, leaders)
        rows.append((marker, int(number), offset, offset - offset % slots))
    entries = [(m, off) for m, _n, off, _blk in rows] + [
        (marker, _kickoff_offset(start_dt, marker, tz, leaders))
        for start_dt, marker in unpublished if start_dt is not None
    ]
    held = {m: n for m, n, _off, _blk in rows}
    blocked = {int(n) for n in (reserved or ())}

    def longest_nudge(n: int) -> int:
        # The longest upward nudge that can end on `n`. Every number a nudge
        # walks over is taken, by another game of this slate or by a reserved
        # number, so walk down from n - 1 spending one number per other game.
        # At most _INFER_RESERVED_RUN reserved numbers IN TOTAL are walked over
        # per channel (not per run: a per-run cap lets a chain of short runs
        # restore the blow-up): each number walked adds a candidate, and every
        # candidate scored runs two placements that each scan the run (second
        # opinion, round 2: 12.7 s for 10,000 consecutive reserved numbers,
        # 208 s for 20,000). More than that means scores of the user's
        # channels inside the 7-digit kickoff range; a channel nudged across
        # them names no floor this way, the inference falls back to the
        # candidates other channels name or the hint, as before #267.
        others, run, k = len(entries) - 1, 0, 0
        while True:
            if n - 1 - k in blocked and run < _INFER_RESERVED_RUN:
                run, k = run + 1, k + 1
            elif n - 1 - k not in blocked and others > 0:
                others, k = others - 1, k + 1
            else:
                return k

    # Each channel names the SLOTS floors that put it inside its own block, and
    # the floors from which an upward nudge reaches it (at least 1..SLOTS-1, and
    # as far as the slate and the reserved numbers could have pushed it): a
    # channel nudged past its block's end names its true floor only that way,
    # and without it the hint cannot pick the true floor among floors that keep
    # every channel. The placement holds a nudge of any length (#267), so a
    # crowded minute that pushed a channel 16 or more past its computed number
    # must still name the floor that keeps it. Candidates below 1 are COMPACT
    # numbers, not a floor.
    candidates = {
        c
        for _m, n, off, blk in rows
        for c in [n - blk - s for s in range(slots)] + [
            n - off - k for k in range(1, max(slots - 1, longest_nudge(n)) + 1)
        ]
        if c >= 1
    }
    if not candidates:
        return None

    def bound(c: int) -> int:
        # Most channels candidate `c` could keep: one is kept only by the
        # in-block hold, or by an upward nudge from below its own number (a
        # fresh one, or the hold on a channel nudged past its block, #267).
        return sum(
            1 for _m, n, off, blk in rows
            if (c + blk <= n < c + blk + slots and n not in blocked) or n > c + off
        )

    def score(c: int) -> Tuple[int, int, int, int]:
        placed, _collisions, _blocked = _place_kickoff_numbers(entries, c, held, blocked)
        stays = sum(1 for m, n, _off, _blk in rows if placed.get(m) == n)
        # "Exact": the number the channel would get from `c` with no hold at all,
        # nudges included, so a channel nudged off a neighbour or a stranger
        # still names its own floor rather than the one a nudge above it.
        fresh, _collisions, _blocked = _place_kickoff_numbers(entries, c, {}, blocked)
        exact = sum(1 for m, n, _off, _blk in rows if fresh.get(m) == n)
        near = -abs(c - hint) if hint is not None else 0
        return (stays, exact, near, -c)

    # Branch and bound: a full placement per candidate is O(slate log slate), so
    # skip any candidate that cannot reach the best count already found.
    best: Optional[int] = None
    best_score: Optional[Tuple[int, int, int, int]] = None
    for c in sorted(candidates, key=bound, reverse=True):
        if best_score is not None and bound(c) < best_score[0]:
            break
        sc = score(c)
        if best_score is None or sc > best_score:
            best, best_score = c, sc
    return best


def _resolve_kickoff_base(
    settings: Dict[str, Any],
    highest_non_virtual: float,
    remembered: Optional[int],
    published: List[Tuple[Any, datetime, str]],
    tz,
    unpublished: Sequence[Tuple[datetime, str]] = (),
    reserved: Optional[set] = None,
    leaders: Optional[frozenset] = None,
) -> int:
    """The floor for KICKOFF numbering, which must not follow the user's lineup.

    In kickoff mode the floor sits under a time term in the millions, so it buys
    no separation from the user's channels. Re-deriving it as "highest other
    channel + 1" on every apply (what _resolve_virtual_base does, and what this
    mode did before #219) therefore bought nothing and cost a uniform renumber of
    every published game whenever the top of the lineup changed: measured live
    2026-09-26, the highest non-matchups channel went 6891 -> 6838 and all seven
    unchanged games moved by -53. Dispatcharr's M3U, XMLTV and Xtream Codes
    outputs bind the guide by the bare channel number (#117), so a moved number
    is exactly what kickoff mode exists to prevent.

    Precedence:
      1. A positive `virtual_channel_base`: used as given, as before.
      2. `remembered`, the floor the last kickoff apply used (numbering_state.json).
      3. The floor the published channels were numbered from (_infer_kickoff_base,
         given the slate's `unpublished` games and the `reserved` numbers apply
         already holds back, so it can run the real placement), so upgrading, or
         losing the state file, keeps as many published numbers as any floor
         can, normally all (with no record, a channel nudged past its block
         over a gap can still move, see _place_kickoff_numbers).
      4. Highest other channel + 1 (_resolve_virtual_base's auto rule), for a
         fresh install with nothing published, where no number can move.

    Not re-deriving the floor drops the old side effect that kept every kickoff
    number above the lineup. Collision-freedom with the user's channels comes
    from apply reserving their effective numbers instead (_reserved_channel_numbers,
    passed to _assign_channel_numbers in both modes).
    """
    explicit = _explicit_virtual_base(settings)
    if explicit is not None:
        return explicit
    if remembered is not None and int(remembered) >= 1:
        return int(remembered)
    lineup_floor = _resolve_virtual_base(settings, highest_non_virtual)
    inferred = _infer_kickoff_base(
        published, tz, hint=lineup_floor, unpublished=unpublished, reserved=reserved,
        leaders=leaders,
    )
    return inferred if inferred is not None else lineup_floor


def _plain_int(value: Any, lowest: int) -> Optional[int]:
    """`value` when it is a real int (not a bool, float or string) >= `lowest`,
    else None: what a hand-edited or damaged numbering_state.json reads as."""
    if isinstance(value, bool) or not isinstance(value, int) or value < lowest:
        return None
    return value


def _load_numbering_state(
    path: Optional[str] = None,
) -> Tuple[Optional[int], Dict[str, Tuple[int, int, int]]]:
    """(the floor the last kickoff apply used, the record of what was numbered).

    The record maps each published channel's marker to the (kickoff offset,
    channel number, floor) it was numbered for, offset meaning
    _kickoff_offset's value as in _place_kickoff_numbers. Each entry
    names its own floor because a channel kept for a recording keeps the number
    an earlier floor gave it (see _numbered_for_floor). The floor is None when
    the file is missing, unreadable or holds anything but a positive integer,
    and the record is then empty too, so the floor inference and the apply after
    it both run the record-free placement. A malformed entry is dropped on its
    own, so one bad row costs only that channel the record (it falls back to the
    chain rule). A file from before #278 has no record and reads as an empty
    one."""
    path = path or NUMBERING_STATE_PATH
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return None, {}
    if not isinstance(data, dict):
        return None, {}
    base = _plain_int(data.get("kickoff_base"), 1)
    raw = data.get("numbered_for")
    if base is None or not isinstance(raw, dict):
        return base, {}
    record: Dict[str, Tuple[int, int, int]] = {}
    for marker, entry in raw.items():
        if not isinstance(entry, list) or len(entry) != 3:
            continue
        values = (_plain_int(entry[0], 0), _plain_int(entry[1], 1), _plain_int(entry[2], 1))
        if None not in values:
            record[marker] = values
    return base, record


def _save_numbering_state(
    base: int,
    numbered_for: Dict[str, Tuple[int, int, int]],
    path: Optional[str] = None,
) -> None:
    """Remember the kickoff floor and the record of what was numbered (see
    _load_numbering_state). Only apply writes it, under the scheduler lock,
    after its transaction commits, never on a dry run.

    A failed write is logged and swallowed. When the file on disk names a
    DIFFERENT floor it is removed: left in place, that floor would be read back
    as current, and after an apply under another floor (an explicit base the
    user has since cleared) the next auto apply would renumber every game onto
    the old one. With no file, the next apply infers the floor from the
    published channels (#219), and with no record a channel nudged past its
    block falls back to the chain rule. A file naming THIS floor is kept: its
    record can only be older than this apply's, and an entry is only trusted
    while its channel still carries the recorded number in the recorded minute
    (_place_kickoff_numbers), so keeping it holds what deleting it would let
    move. Its worst case is an entry still under the legacy marker of a
    channel the failed apply re-keyed (#217): that channel gets the chain
    rule, as every channel did before #278.

    Two keys, and `kickoff_base` keeps its pre-#278 shape: older code reads that
    key alone, so a downgrade keeps the floor. The older code rewrites the file
    with that key only when the floor changes, so a record it leaves behind can
    be stale; _place_kickoff_numbers only trusts an entry whose number the
    channel still carries."""
    path = path or NUMBERING_STATE_PATH
    try:
        write_json_atomic(path, {
            "kickoff_base": int(base),
            "numbered_for": {
                m: [int(off), int(n), int(fl)]
                for m, (off, n, fl) in sorted(numbered_for.items())
            },
        })
    except OSError as e:
        logger.warning("[ranked_matchups] could not save kickoff numbering state to %s: %s", path, e)
        if _load_numbering_state(path)[0] == int(base):
            return
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        except OSError as e2:
            logger.warning(
                "[ranked_matchups] could not remove the stale kickoff numbering state %s: %s",
                path, e2,
            )


def _resolve_park_base(max_target_number: int, highest_in_group: float = 0) -> int:
    """Pick a parking range that's guaranteed past every target number we'll
    write AND every number a channel in the group already holds. Parking +
    writing happens in one transaction within our own group, so only the group
    matters to keeping in-group numbers distinct at every step
    (_PER_GROUP_NUMBER_NOTE); +1000 slack
    keeps the parking range comfortably clear of both.

    `max_target_number` is the largest channel number this apply will write
    (channel numbers are kickoff-time based, so the ceiling is driven by how far
    ahead the slate reaches, NOT by the game count). Callers pass the target
    base itself when the slate is empty so the result stays sane.

    `highest_in_group` is the highest number any channel in the target group
    holds now. Without it, a channel the user added to our group by hand above
    our targets could sit exactly on a parking number, sharing it for the rest
    of the transaction (no database constraint refuses it,
    _PER_GROUP_NUMBER_NOTE). Parking numbers are never committed: every parked
    channel is either written with its target or restored to a free number
    (the kept-channel restore in _action_apply)."""
    return int(max(max_target_number, int(highest_in_group or 0))) + 1000


def _resolve_numbering_mode(settings: Dict[str, Any]) -> str:
    """Resolve `channel_numbering_mode`, falling back to the default on anything
    unrecognised so a typo in a hand-edited settings blob cannot silently select
    a scheme the user did not intend."""
    raw = str(settings.get("channel_numbering_mode", DEFAULT_NUMBERING_MODE) or "").strip().lower()
    if raw in _NUMBERING_MODES:
        return raw
    if raw:
        logger.warning(
            "[ranked_matchups] unknown channel_numbering_mode=%r, using %r",
            raw, DEFAULT_NUMBERING_MODE,
        )
    return DEFAULT_NUMBERING_MODE


def _resolve_compact_band_size(settings: Dict[str, Any], game_count: int) -> int:
    """Width of the compact band, in channel numbers.

    Sentinel 0 (the default) means "auto": exactly as many slots as there are
    games, so `virtual_channel_base = 400` with 25 games yields 400-424 and
    nothing else. That is the literal request users make, and it is also the
    worst case for slot reuse, which is why the setting exists at all: a band
    wider than the live channel count is what buys the reuse delay described in
    _util.allocate_compact_numbers.

    Never returns less than 1, so an empty slate or a nonsense setting still
    produces a usable band rather than a division-by-nothing downstream.
    """
    raw = settings.get("compact_band_size", DEFAULT_COMPACT_BAND_SIZE)
    try:
        size = int(float(raw))
    except (TypeError, ValueError):
        size = DEFAULT_COMPACT_BAND_SIZE
    if size > 0:
        return size
    return max(1, int(game_count))


def _place_kickoff_numbers(
    entries: Sequence[Tuple[str, int]],
    virtual_base: int,
    held: Dict[str, int],
    reserved_numbers: Optional[set] = None,
    numbered_for: Optional[Dict[str, Tuple[int, int]]] = None,
) -> Tuple[Dict[str, int], int, int]:
    """KICKOFF placement: the ONE implementation, shared by
    _assign_channel_numbers and _infer_kickoff_base (which runs it once per
    candidate floor, so the floor it recovers is judged by what apply will really
    do; DO NOT give the inference its own copy of these rules).

    `entries` is (marker, offset) per game, offset being _kickoff_offset's
    value: the number is ``virtual_base + offset``.
    `held` maps a marker to the number its live channel carries. `numbered_for`
    is the record apply kept of the (offset, number) each channel was numbered
    for FROM THIS SAME FLOOR (numbering_state.json, #278, filtered by
    _numbered_for_floor). Returns
    (marker -> number, +1 nudges taken, games whose number was reserved).
    """
    # A game whose channel already holds a number inside its OWN kickoff
    # minute's block keeps it, even when the tiebreak hash would now pick a
    # different slot. The hash is of the marker, so without this the #217
    # marker migration would shuffle same-minute games between slots, and a
    # number vacated by one game could be handed to another: the #117
    # wrong-programme binding. A reschedule changes the minute, so the old
    # number falls outside the new block and is released, as it should be
    # (unless it is exactly where the new minute's nudge would land, below).
    #
    # `reserved_numbers` (numbers other channels publish under) are never handed
    # out, held or fresh: the guide keys on the bare number, so sharing one with
    # the user's channel binds the wrong programme to both (#202). The floor no
    # longer tracks the lineup (#219), so this is what keeps the two apart.
    slots = CHANNEL_NUMBER_TIEBREAK_SLOTS
    reserved = {int(n) for n in (reserved_numbers or ())}
    pairs: List[Tuple[str, int, int]] = []  # (marker, number, 0 if kept else 1)
    beyond: List[Tuple[int, str, int]] = []  # (prior, marker, number) above the block
    for marker, offset in entries:
        number = virtual_base + offset
        block = number - offset % slots
        prior = held.get(marker)
        if prior is None or int(prior) in reserved:
            pairs.append((marker, number, 1))
        elif block <= int(prior) < block + slots:
            pairs.append((marker, int(prior), 0))
        elif int(prior) >= block + slots:
            beyond.append((int(prior), marker, number))
        else:
            pairs.append((marker, number, 1))

    # A channel ABOVE its own block is held in two cases. A same-minute
    # collision near the block's last slot nudges a game past the block's end,
    # and without a hold a NEW game in that minute, placed first, took the
    # nudged channel's number, or a game below it leaving released it to its
    # computed number: a live channel moved (the guide binds by the bare
    # number, #117).
    #  - RECORDED (#278): the record says this channel was numbered from this
    #    floor for its game's CURRENT kickoff minute and still carries the
    #    number it was given then, so it is a nudge, not a reschedule. It keeps
    #    the number while it is free (not reserved, not taken by a channel
    #    decided before it), gap in the chain or not. The minute, not the whole
    #    offset: they agree for one marker, and a #217 re-key changes the
    #    marker's hash slot but not the kickoff.
    #  - CHAIN (#267, the fallback when the record does not name the channel:
    #    the first apply after upgrading, a lost or damaged file, a floor other
    #    than the one it was written under): its number is exactly where an
    #    upward nudge from its computed number lands today, every number from
    #    the computed one up to (not including) its own being taken by a channel
    #    kept this apply or by a reserved number.
    # Ascending order, because a chain can run through another channel held
    # this way (the lower one is decided first).
    #
    # DO NOT hold a channel the record does not vouch for on anything looser
    # than the chain, such as "any number within SLOTS above the computed
    # one". Without the record that cannot tell a nudged channel from a game
    # rescheduled one minute EARLIER that sat below its hash slot in its old
    # minute (both sit a few numbers above the new computed number), and it
    # would hold the rescheduled game in the next minute's block, which the
    # release above exists to prevent. With the record a reschedule shows as a
    # changed offset and gets no recorded hold; without it, the chain tells
    # the two apart, because a rescheduled game passes it only when a fresh
    # nudge from its new number would land on that same number anyway. A gap
    # in the chain then still releases the channel, as before #278.
    record = numbered_for or {}
    taken = set(reserved)
    taken.update(n for _m, n, kept in pairs if kept == 0)
    for prior, marker, number in sorted(beyond):
        rec_offset, rec_number = record.get(marker, (None, None))
        recorded = (
            rec_number == prior
            and rec_offset // slots == (number - virtual_base) // slots
        )
        if (recorded and prior not in taken) or _first_free_number(taken, number) == prior:
            pairs.append((marker, prior, 0))
            taken.add(prior)
        else:
            pairs.append((marker, number, 1))

    # Kept numbers are placed BEFORE any fresh one, not merely sorted ahead of
    # it at equal value: a fresh game nudged +1 off a neighbour could otherwise
    # land on a slot a later kept game holds, and push that kept game out of
    # its minute's block. Kept numbers are distinct (they are live channel
    # numbers in one group), so placing them first never collides.
    pairs.sort(key=lambda p: (p[2], p[1], p[0]))
    assigned: Dict[str, int] = {}
    used: set = set(reserved)
    collisions = 0
    blocked = 0
    for marker, number, _kept in pairs:
        if number in reserved:
            blocked += 1
        free = _first_free_number(used, number)
        collisions += free - number  # == number of +1 nudges taken
        used.add(free)
        assigned[marker] = free
    return assigned, collisions, blocked


def _numbering_leaders(
    games: List[Dict[str, Any]], settings: Dict[str, Any],
) -> Optional[frozenset]:
    """The markers numbered ahead of every other game, or None when Favorites
    first (#310) is off. An empty set is NOT the same as None: with the setting
    on and no favorite in the slate, every game still takes the shifted numbers,
    so a favorite arriving later does not move them.

    Matched against the CURRENT favorites setting rather than the cache's
    `favorites_matched`, for the reason _rematch_recorded_teams gives (#221): an
    edit should take effect on the next apply, not the next refresh."""
    if not bool(settings.get(FAVORITES_FIRST_SETTING, False)):
        return None
    from .scoring import match_favorites
    teams = _parse_favorites(settings.get(FAVORITES_SETTING, ""))
    if not teams:
        return frozenset()
    return frozenset(
        _build_marker_key(g) for g in games
        if match_favorites(g.get("home", ""), g.get("away", ""), teams)
    )


def _kickoff_offset(start_dt: datetime, marker: str, tz,
                    leaders: Optional[frozenset] = None) -> int:
    """A game's kickoff offset: ``stable_channel_number(0, ...)``, plus
    FAVORITES_FIRST_SHIFT for a game Favorites first puts behind the favorites.
    The ONE place an offset is computed, used by the placement, the floor
    inference and apply's record (#278), so the three cannot disagree."""
    offset = stable_channel_number(0, start_dt, marker, tz)
    if leaders is not None and marker not in leaders:
        offset += FAVORITES_FIRST_SHIFT
    return offset


def _kickoff_offsets(games: List[Dict[str, Any]], tz,
                     leaders: Optional[frozenset] = None) -> List[Tuple[str, int]]:
    """(marker, offset) per game with a parseable kickoff, offset as
    _kickoff_offset computes it: what _place_kickoff_numbers places, and
    what apply records each published channel was numbered for (#278). One
    helper for both, so the record compares like with like."""
    entries: List[Tuple[str, int]] = []
    for g in games:
        start_dt = parse_iso_utc(g.get("start_time_utc"))
        if start_dt is None:
            continue
        marker = _build_marker_key(g)
        entries.append((marker, _kickoff_offset(start_dt, marker, tz, leaders)))
    return entries


def _numbered_for_floor(
    record: Dict[str, Tuple[int, int, int]],
    virtual_base: int,
    renames: Sequence[Tuple[Any, str, str]] = (),
) -> Dict[str, Tuple[int, int]]:
    """The entries of apply's record (marker -> (offset, number, floor)) that
    were numbered from `virtual_base`, as the (offset, number) map
    _place_kickoff_numbers takes, with each entry of a channel re-keyed this
    apply (`renames`, (channel, legacy marker, new marker) from
    _rekey_legacy_virtuals, #217) moved to its new marker.

    DO NOT trust an entry from another floor: there the same offset means a
    different number, and holding the old one would keep a channel above its
    block on a number only the old floor explains (under a new floor, the
    in-block hold and the chain rule decide). Per entry, not per file, because
    a channel kept for a recording keeps the number an earlier floor gave it
    across floor changes, and its entry must survive them for when its game
    returns."""
    moved = {legacy: new for _ch, legacy, new in renames}
    return {
        moved.get(m, m): (offset, number)
        for m, (offset, number, floor) in record.items() if floor == virtual_base
    }


def _assign_channel_numbers(
    games: List[Dict[str, Any]],
    virtual_base: int,
    tz,
    mode: str = DEFAULT_NUMBERING_MODE,
    band_size: Optional[int] = None,
    existing_numbers: Optional[Dict[str, int]] = None,
    reserved_numbers: Optional[set] = None,
    numbered_for: Optional[Dict[str, Tuple[int, int]]] = None,
    leaders: Optional[frozenset] = None,
) -> Dict[str, int]:
    """Map each game's marker to its channel number for this apply.

    Two schemes, selected by `mode` (see the NUMBERING_MODE_* constants):

    KICKOFF (default) takes numbers from `stable_channel_number`, a pure function
    of kickoff time + marker, so a given game keeps the same integer while its
    kickoff holds, regardless of how the slate is ranked or which other games are
    present. `existing_numbers` is honoured within the kickoff minute: a game
    whose channel already holds a slot in its own minute's block keeps that slot
    even if the marker hash now points elsewhere (#217), and a channel nudged
    past its block keeps its number while `numbered_for` (apply's record from
    the same floor, #278) says it was numbered for the game's current kickoff,
    or, with no record for it, while that nudge is still what reaches it (#267;
    see _place_kickoff_numbers for both).
    That stability is what lets both the default M3U/XMLTV output and the Xtream
    Codes API bind the EPG correctly with no client setting (#121), while the
    numbers still increase with kickoff time so the list sorts soonest-first.

    Two DIFFERENT games can only land on the same number if they share a kickoff
    minute AND a hash slot (uncommon; see CHANNEL_NUMBER_TIEBREAK_SLOTS). Nothing
    in the database would refuse the duplicate (_PER_GROUP_NUMBER_NOTE), and the
    guide would bind it arbitrarily, so we resolve it deterministically: kept
    numbers first, then the fresh games in (number, marker) order, each bumped
    to the next free integer. This moves ONLY a colliding game (a crowded
    minute's last one can land in the next minute's block, which is why a nudge
    past the block is held), and is reproducible across applies.
    `reserved_numbers` (every number some other channel already publishes under)
    is skipped the same way and never kept by either hold,
    since a shared number binds the guide arbitrarily for both channels (#219:
    the floor no longer tracks the lineup, so nothing else keeps them apart).

    COMPACT hands the ordering job to `allocate_compact_numbers`, which keeps
    every number inside a band the user names. Games are passed in kickoff order
    (behind any `leaders`, see below) so an empty band fills chronologically,
    and `existing_numbers` (marker -> the
    number that game's live channel already carries) is honoured so a published
    game never moves. A marker may be MISSING from the returned map when the band
    is narrower than the slate; the caller must skip those games.

    `leaders` (from _numbering_leaders; None = Favorites first is off, #310)
    are numbered ahead of every other game. KICKOFF does it exactly and for
    good: every other game's offset is shifted a fixed block up
    (_kickoff_offset). COMPACT can only do it for games not yet published,
    because a published game never changes slot: leaders are handed out
    before the rest, so a band filled in one apply puts them first, but a
    favorite that arrives later takes the next free slot like any newcomer.
    """
    if mode == NUMBERING_MODE_COMPACT:
        by_start: List[Tuple[int, datetime, str]] = []
        for g in games:
            start_dt = parse_iso_utc(g.get("start_time_utc"))
            if start_dt is None:
                continue
            marker = _build_marker_key(g)
            behind = 0 if leaders is None or marker in leaders else 1
            by_start.append((behind, start_dt, marker))
        by_start.sort()
        ordered = [marker for _, _, marker in by_start]
        size = band_size if band_size is not None else len(ordered)
        reserved = reserved_numbers or set()
        assigned = allocate_compact_numbers(
            ordered, virtual_base, size, existing_numbers or {}, reserved,
        )
        blocked = sum(
            1 for n in reserved if virtual_base <= int(n) <= virtual_base + size - 1
        )
        if blocked:
            logger.info(
                "[ranked_matchups] compact band %d-%d: %d number(s) skipped, already "
                "used by another channel (the guide keys on the channel "
                "number alone, so a shared number breaks EPG binding)",
                virtual_base, virtual_base + size - 1, blocked,
            )
        dropped = len(ordered) - len(assigned)
        if dropped:
            logger.warning(
                "[ranked_matchups] compact band %d-%d has room for %d of %d games "
                "(%d slot(s) taken by your other channels); dropping the %d latest. "
                "Raise 'Compact range size', move 'Starting channel number' to an "
                "empty stretch of your lineup, or lower 'Maximum channels'.",
                virtual_base, virtual_base + size - 1, len(assigned), len(ordered),
                blocked, dropped,
            )
        return assigned

    # The hold, the reservation and the nudge live in _place_kickoff_numbers.
    assigned, collisions, blocked = _place_kickoff_numbers(
        _kickoff_offsets(games, tz, leaders), virtual_base, existing_numbers or {},
        reserved_numbers, numbered_for,
    )
    if blocked:
        logger.warning(
            "[ranked_matchups] %d game(s) moved off a channel number another of your "
            "channels already uses (the guide keys on the number alone)",
            blocked,
        )
    elif collisions:
        logger.warning(
            "[ranked_matchups] resolved %d channel-number collision(s) by +1 nudge; "
            "raise CHANNEL_NUMBER_TIEBREAK_SLOTS in _util.py if this recurs",
            collisions,
        )
    return assigned


def _build_signals_score_from_payload(g: Dict[str, Any]):
    """Reconstruct GameSignals + GameScore from cache.json payload.

    Cache files written by older versions of this plugin used a different
    key for the tagline thresholds (`stakes_thresholds_hit` instead of
    `importance_thresholds_hit`) and may carry retired fields that the
    current GameSignals doesn't accept (stakes_a/_b, season_progress,
    impact_on_favorites). Reading both keys gives a one-cycle migration
    window so the first apply against a stale cache still produces a
    tagline; the retired fields are simply ignored.
    """
    from .scoring import GameSignals, GameScore
    thresholds_hit = (
        g.get("importance_thresholds_hit")
        or g.get("stakes_thresholds_hit")
        or []
    )
    # is_rivalry: cache shape may or may not carry it explicitly (older caches
    # won't), but the score_breakdown will have a "rivalry" key when the
    # signal fired during the original refresh. Reading the breakdown is the
    # cheapest single-source-of-truth; no need to re-walk rivalries.json here.
    breakdown_peek = g.get("score_breakdown") or {}
    rivalry_from_cache = bool(g.get("is_rivalry")) or ("rivalry" in breakdown_peek)

    signals = GameSignals(
        rank_a=g.get("rank_home"),
        rank_b=g.get("rank_away"),
        # Cache files predating this key yield None, which scoring treats as
        # RANK_POOL_DEFAULT: the right fallback for the poll sources that
        # dominate a pre-upgrade cache, and self-corrects on the next refresh.
        rank_pool_size=g.get("rank_pool_size"),
        rank_pool_exhaustive=bool(g.get("rank_pool_exhaustive")),
        # A cache row predating #198 yields None, which scores a poll rank
        # against its published pool exactly as that refresh did.
        rank_field_size=g.get("rank_field_size"),
        team_a=g.get("home", ""),
        team_b=g.get("away", ""),
        favorite_match=g.get("favorites_matched", []),
        spread=g.get("spread"),
        closeness=g.get("closeness"),
        is_rivalry=rivalry_from_cache,
        tournament_stage=g.get("tournament_stage"),
        # Cache files predating this signal default to 0.0 / []: graceful
        # degradation: the importance block in score_game just contributes
        # nothing for that entry.
        importance_points=float(g.get("importance_points") or 0.0),
        importance_notes=list(g.get("importance_notes") or []),
        importance_thresholds_hit=list(thresholds_hit),
    )
    # `score_raw` is the unbounded sum, `score` is the 0-10 compressed value.
    # If the cache predates `score_raw`, fall back to the breakdown sum (still
    # raw-scale) rather than to `score` (which would mix the two scales).
    breakdown = g.get("score_breakdown") or {}
    raw = g.get("score_raw")
    if raw is None:
        raw = sum(v for v in breakdown.values() if isinstance(v, (int, float)))
    score = GameScore(
        raw=float(raw),
        final=float(g.get("score", 0.0)),
        breakdown=breakdown,
        notes=g.get("score_notes", []),
    )
    return signals, score


def _close_game_descriptor(
    closeness: Optional[float], spread: Optional[float]
) -> Optional[str]:
    """Map the close-game signal to a human-readable label. Prefers the
    closeness measure (devigged probabilities, [0,1]) when present; falls
    back to point-spread thresholds otherwise.

    Soccer's `closeness >= 0.7` (each side ≥35% of a 3-way market) is the
    coinflip-magnitude analog of NCAAF's `spread <= 3`. The two bands
    are calibrated so an EPL toss-up and an NCAAF toss-up produce the
    same label.
    """
    if closeness is not None:
        if closeness >= 0.7:
            return "toss-up"
        if closeness >= 0.45:
            return "close spread"
        return None
    if spread is None:
        return None
    if spread <= 3:
        return "toss-up"
    if spread <= 6:
        return "close spread"
    return None


# Stage codes that name a competition's ULTIMATE title game. For these the
# stage IS the headline, so the closeness descriptor ("toss-up" / "close
# spread") is redundant and, for soccer, an outright category error (soccer
# has no point spread). It is therefore suppressed in the subtitle and the
# deterministic description headline for finals only (Jake's call, 2026-07-19:
# "idc that it's a close spread, it's a final"). Semis/quarters keep it.
_FINAL_STAGES = frozenset(
    {"FINAL", "CUP_FINAL", "SB", "NCG", "MCWS_F", "WCWS_F"}
)


def _is_final(g: Dict[str, Any]) -> bool:
    """True when the game is a competition's ultimate final (any sport)."""
    return (g.get("tournament_stage") or "").upper() in _FINAL_STAGES


def _build_subtitle(g: Dict[str, Any], tagline: str) -> str:
    """Compressed one-line summary for the EPG sub-title field. Three pieces
    joined by ' · ': tagline, matchday/week, spread descriptor. Falls back
    to the sport label when nothing else fires."""
    parts: List[str] = []
    if tagline:
        parts.append(tagline)
    extra = g.get("extra") or {}
    matchday = extra.get("matchday")
    matchdays_total = extra.get("matchdays_total")
    if matchday and matchdays_total:
        # Lowercase "catch-up" prefix for sub-title (consistent with the
        # rest of the subtitle's lowercase fragments). See #3.
        prefix = "catch-up matchday" if _is_catchup_matchday(g) else "matchday"
        parts.append(f"{prefix} {matchday}/{matchdays_total}")
    elif extra.get("week"):  # NCAAF / NCAAM week-based sports
        parts.append(f"week {extra['week']}")
    # Suppress the closeness tail for a final: the stage (already in `tagline`)
    # is the headline there. See _FINAL_STAGES.
    spread_desc = None if _is_final(g) else _close_game_descriptor(
        g.get("closeness"), g.get("spread")
    )
    if spread_desc:
        parts.append(spread_desc)
    if not parts:
        return g.get("sport_label", "")
    return " · ".join(parts)


def _impact_narratives_for(
    extra: Dict[str, Any],
    home: str,
    away: str,
    favorites: List[str],
    build_narratives: Any,
) -> List[str]:
    """The "Man City fans: rooting against Arsenal" prose for one fixture.

    Reads the CURRENT-season table, never `extra["standings_table"]`. Inside
    the seed window that key holds LAST season's points, which rendered as
    "Manchester City fans: rooting against Arsenal (1 spot and 7 pts ahead)"
    on a matchday where City actually led Arsenal by 3. Same #209 bug as the
    prompt builder and the deterministic description, third location.

    Positions come from the current table too, NOT from `rank_home` /
    `rank_away`: those are the seeded SCORING ranks and disagree with it by
    design. Returns [] when there is no current table, because a narrative
    with no true numbers behind it is worse than no narrative.

    `build_narratives` is injected (rather than imported at module scope)
    because scoring is imported lazily inside the refresh path; passing it
    keeps that arrangement and makes the function trivially stubbable.
    """
    table = current_standings_table(extra)
    if not table:
        return []
    by_name = {e.get("name"): e for e in table if e.get("name")}

    def _position(team: str) -> Optional[int]:
        entry = by_name.get(team)
        pos = entry.get("position") if entry else None
        return pos if isinstance(pos, int) else None

    favs_with_standings: List[Dict[str, Any]] = []
    for fav in favorites:
        fav_lc = fav.lower()
        for entry in table:
            name = entry.get("name", "")
            if fav_lc in name.lower():
                favs_with_standings.append({
                    "name": name,
                    "position": entry["position"],
                    "points": entry.get("points"),
                })
                break
    return build_narratives(
        _position(home), _position(away), home, away,
        favs_with_standings, table,
    )


def _row_ranks_are_seeded(g: Dict[str, Any]) -> bool:
    """True when a row's `rank_home` / `rank_away` came from the previous
    season's table rather than this season's.

    The status action displays those ranks directly, and inside the seed
    window they are a scoring prior: showing "EPL 1v10" for a matchday-3
    fixture invites reading it as the live table, which is the #209 mistake in
    miniature. Detected by flag where present and by shape otherwise, so
    pre-#209 cache rows are covered too.
    """
    extra = g.get("extra") or {}
    if extra.get("standings_seeded"):
        return True
    return looks_seeded(extra.get("standings_table") or [])


def _league_context_for(g: Dict[str, Any]):
    """Resolve the LEAGUE_CONTEXTS entry for a cache row. Returns the
    LeagueContext or None. Single source of truth for both the deterministic
    description builder and the LLM context builder.
    """
    from .scoring import LEAGUE_CONTEXTS
    fd_code = (g.get("extra") or {}).get("fd_competition_code")
    return LEAGUE_CONTEXTS.get(fd_code) if fd_code else None


# A fixture's matchday is "catch-up" when it's at least this many rounds
# behind the league's current matchday (= max playedGames across the table).
# 1 isn't enough: normal weekly scheduling routinely puts midweek games at
# matchday N-1 vs weekend games at matchday N. 2 catches genuine
# rescheduled-postponed fixtures (FA Cup, weather) without false-firing.
_CATCHUP_MATCHDAY_GAP = 2


def _is_catchup_matchday(g: Dict[str, Any]) -> bool:
    """True when this fixture's matchday is ≥ _CATCHUP_MATCHDAY_GAP rounds
    behind the rest of the league.

    The league's "current matchday" is derived from `max(played)` across the
    CURRENT-season standings table. Returns False for non-league fixtures (no
    standings table → no current-matchday signal) and for caches that
    predate the 'played' field. See #3.

    DO NOT read `extra["standings_table"]` here. Inside the seed window that
    key holds last season's table with every `played` forced to 0, so
    `max(played)` is 0 and no fixture can ever look like a catch-up. #209 made
    the real current table available; use it.
    """
    extra = g.get("extra") or {}
    matchday = extra.get("matchday")
    if not isinstance(matchday, int):
        return False
    table = current_standings_table(extra)
    played_counts = [e.get("played") for e in table if isinstance(e.get("played"), int)]
    if not played_counts:
        return False
    league_current = max(played_counts)
    return matchday <= league_current - _CATCHUP_MATCHDAY_GAP


# Display forms for the eight league-format band labels. The labels
# themselves are terse identifiers shared with the scoring path and the
# "Outcome bands in play" line, so they are NOT renamed at the source; this
# map exists only to render them in a sentence ("2nd to 6th take libertadores"
# is not something anyone says).
#
# A label with no entry falls through unchanged, so adding a band to
# LEAGUE_CONTEXTS degrades to the raw label rather than breaking.
_BAND_DISPLAY = {
    "title": "the title",
    "UCL": "Champions League places",
    "Europa/Conference": "Europa or Conference League places",
    "libertadores": "Libertadores places",
    "sudamericana": "Sudamericana places",
    "auto-promotion": "automatic promotion",
    "playoff": "the promotion playoff",
}


def _band_display(label: str) -> str:
    return _BAND_DISPLAY.get(label, label)


def _boundary_prose(league_ctx: Any, table_size: Optional[int]) -> Optional[str]:
    """The league's outcome bands as a sentence rather than an arrow legend.

    `boundary_summary` reads "Top 6 -> Libertadores * 7-12 -> Sudamericana *
    bottom 4 -> relegation", which is a legend: dense, precise, and nothing
    like a sentence a person would say. Rendered from the same `thresholds`
    the legend is written from, so the two cannot disagree.

    Returns None for any non-league format (win-count and knockout bands do
    not describe table positions) and when there are no usable thresholds, in
    which case the description has no boundary line at all (#317).
    """
    if getattr(league_ctx, "format", "league") != "league":
        return None
    thresholds = getattr(league_ctx, "thresholds", None) or []
    tops: List[Tuple[int, str]] = []
    bottom: Optional[Tuple[int, str]] = None
    for entry in thresholds:
        try:
            cutoff, label, _w = entry
        except (TypeError, ValueError):
            continue
        if not isinstance(cutoff, int):
            continue
        if is_bottom_outcome(label):
            bottom = (cutoff, label)
        else:
            tops.append((cutoff, label))
    tops.sort()
    clauses: List[str] = []
    previous = 0
    for cutoff, label in tops:
        if cutoff <= previous:
            continue
        if previous == 0:
            clauses.append(f"the top {cutoff} take {_band_display(label)}" if cutoff > 1
                           else f"the winner takes {_band_display(label)}")
        elif cutoff == previous + 1:
            clauses.append(f"{ordinal(cutoff)} takes {_band_display(label)}")
        else:
            clauses.append(
                f"{ordinal(previous + 1)} to {ordinal(cutoff)} take {_band_display(label)}"
            )
        previous = cutoff
    if bottom is not None:
        if isinstance(table_size, int) and table_size > bottom[0]:
            clauses.append(f"the bottom {table_size - bottom[0]} go down")
        else:
            # Without the table we know the cutoff but not how many sit below
            # it, so say where the line is rather than guessing how many cross
            # it. Reached whenever the row has no current standings (a knockout
            # cache row, or a pre-#209 seeded row the selector suppressed).
            clauses.append(f"anything below {ordinal(bottom[0])} goes down")
    if not clauses:
        return None
    joined = clauses[0] if len(clauses) == 1 else (
        ", ".join(clauses[:-1]) + f", and {clauses[-1]}"
    )
    # DO NOT use str.capitalize(): it lowercases the REST of the string, which
    # turns "2nd to 4th take UCL" into "... take ucl". Only the first
    # character may change.
    return joined[0].upper() + joined[1:] + "."


def _build_standings_posture_line(g: Dict[str, Any]) -> Optional[str]:
    """One-line standings summary for league fixtures.

    Format: "<home> <pos>, <pts> pts. <away> <pos>, <pts> pts: <gap>."
    where <gap> is computed for the away team relative to the home team.

    Returns None if there's no standings table (knockout / non-soccer), if
    neither playing team appears in the table (e.g. cold-start with
    promoted teams), or if essential fields are missing.

    Surfaces the position+points data the soccer source already cached: see
    #10.

    Reads the CURRENT-season table, never `extra["standings_table"]`. This is
    the deterministic fallback the EPG shows whenever the LLM path is off or
    fails, so the seeded-prior falsehood in #209 reached it too: it would
    render "Arsenal 1st, 85 pts" on matchday 3.
    """
    extra = g.get("extra") or {}
    table = current_standings_table(extra)
    if not table:
        return None

    home_name = g.get("home", "")
    away_name = g.get("away", "")
    if not home_name or not away_name:
        return None

    # Exact-name lookup against the FD.org table. The home/away names in
    # the GameRow come from the SAME FD.org fixture payload as the table,
    # so they match byte-for-byte: no fuzzy matching needed.
    by_name = {entry.get("name"): entry for entry in table if entry.get("name")}
    home_entry = by_name.get(home_name)
    away_entry = by_name.get(away_name)
    if not home_entry and not away_entry:
        return None

    def _format(name: str, entry: Optional[Dict[str, Any]]) -> Optional[str]:
        if not entry:
            return None
        pos = entry.get("position")
        pts = entry.get("points")
        if pos is None or pts is None:
            return None
        # "are 6th on 40 points", not "6th, 40 pts": the line is read by a
        # person on a TV guide, not scanned in a table.
        return f"{name} are {ordinal(int(pos))} on {int(pts)} points"

    home_str = _format(home_name, home_entry)
    away_str = _format(away_name, away_entry)
    if not home_str and not away_str:
        return None
    if not home_str:
        return away_str + "."
    if not away_str:
        return home_str + "."

    # Both teams in the table: add a gap descriptor for the away team
    # relative to the home team. Reads naturally: "...69 pts: 1 pt behind."
    home_pts = int(home_entry["points"])
    away_pts = int(away_entry["points"])
    diff = away_pts - home_pts
    if diff > 0:
        unit = "pt" if diff == 1 else "pts"
        gap = f"{diff} {unit} ahead"
    elif diff < 0:
        n = -diff
        unit = "pt" if n == 1 else "pts"
        gap = f"{n} {unit} behind"
    else:
        # Tied on points: goal difference is the actual league
        # tiebreaker, so surface it when both entries have GD cached
        # (older caches predating #10 won't have it; fall through to the
        # bare "level on points" framing in that case).
        home_gd = home_entry.get("goal_difference")
        away_gd = away_entry.get("goal_difference")
        if home_gd is not None and away_gd is not None:
            gd_diff = away_gd - home_gd
            if gd_diff > 0:
                gap = f"level on points, {gd_diff} GD ahead"
            elif gd_diff < 0:
                gap = f"level on points, {-gd_diff} GD behind"
            else:
                gap = "level on points and goal difference"
        else:
            gap = "level on points"

    # One sentence, not three fragments. Was "X 6th, 40 pts. Y 3rd, 46 pts:
    # 6 pts ahead." which is a table row wearing punctuation.
    return f"{home_str}, {away_str}, {gap}."


# Leads a placeholder's description, built-in or templated: it is the only
# thing telling the viewer why the channel has no stream yet.
_PLACEHOLDER_NOTE = (
    "_Channel match pending: broadcaster's EPG hasn't published "
    "this fixture yet. Will activate on the next refresh once it "
    "appears._"
)


def _build_description(
    g: Dict[str, Any],
    tagline: str,
    placeholder: bool,
) -> str:
    """Build the EPG ProgramData description in natural-language form.

    Layout (each block separated by a blank line):
      1. Placeholder note (only if EPG hasn't matched a source yet)
      2. Headline: tagline + spread descriptor ("A title race: toss-up.")
      2b. Series state (playoff best-of-N games only): phase + record, then
          a completed-game recap line. Renders nothing for league fixtures.
      2c. Group-stage state (WC / EURO group games only): round + group
          standings + finished results + advancement rule. Renders nothing
          for non-group fixtures.
      3. Matchday + league boundary sentence (league tables only)
      4. Standings posture line (league fixtures only: see #10)
      5. Favorite-impact narratives (rooting framing, both deltas)
      6. "Favorite is your team" line if the favorite is playing this game
      7. Source channel line (only if matched)

    Deliberately dropped: kickoff time (already shown by EPG client time
    blocks), score breakdown (already in channel name as ★X.X), spread's
    raw line value (just say "toss-up"), late-season multiplier
    annotation (uniform across all current league games: adds no signal).
    """
    extra = g.get("extra") or {}
    favorites_matched = g.get("favorites_matched") or []
    # Gated: a pre-#209 cache row's narratives were built from the seeded
    # table and state a false gap. The legacy top-level shape is checked the
    # same way, so an old row cannot slip the falsehood in through either key.
    impact_narratives = (
        trusted_impact_narratives(extra)
        or trusted_impact_narratives({**extra, "impact_narratives": g.get("impact_narratives")})
    )

    sections: List[str] = []

    # 1. Placeholder note.
    if placeholder:
        sections.append(_PLACEHOLDER_NOTE)

    # 2. Headline: tagline + spread descriptor. Drop the closeness tail for a
    # final so the headline reads "A Final." not "A Final: close spread." See
    # _FINAL_STAGES.
    headline_parts = []
    if tagline:
        article = "An" if tagline[:1].lower() in "aeiou" else "A"
        headline_parts.append(f"{article} {tagline}")
    spread_desc = None if _is_final(g) else _close_game_descriptor(
        g.get("closeness"), g.get("spread")
    )
    if spread_desc:
        headline_parts.append(spread_desc)
    if headline_parts:
        sections.append(": ".join(headline_parts) + ".")

    # 2b. Series state for playoff best-of-N games. `extra["series"]` is the
    # sport-agnostic schema populated by series sources (NHL today). The phase
    # + record sentence is what tells the reader this is Game 1 of 7 with the
    # series tied, instead of leaving the framing to guesswork: it's the same
    # grounding the LLM context uses to avoid hallucinating "elimination".
    series = extra.get("series")
    series_phase = series_phase_text(series)
    series_record = series_record_text(series, g.get("home", ""), g.get("away", ""))
    if series_phase or series_record:
        parts = []
        if series_phase:
            parts.append(series_phase + ".")
        if series_record:
            parts.append(series_record + ".")
        sections.append(" ".join(parts))
        recap = series_result_lines(series)
        if recap:
            sections.append(" · ".join(recap))

    # 2c. Group-stage state for WC / EURO group games. `extra["group_stage"]`
    # is the schema GroupStageSoccerSource populates (group letter, current
    # table, finished results, advance rule). Same grounding the LLM context
    # uses: it's what stops a group game's prose inventing a "shock opening
    # loss" when the standings actually show the team top of the group.
    group_stage = extra.get("group_stage")
    group_phase = group_phase_text(group_stage)
    if group_phase:
        sections.append(group_phase + ".")
        standings_lines = group_standings_lines(group_stage)
        if standings_lines:
            sections.append(" · ".join(standings_lines))
        result_lines = group_results_lines(group_stage)
        if result_lines:
            sections.append(" · ".join(result_lines))
        advance = group_advance_text(group_stage)
        if advance:
            sections.append(advance)

    # 2d. Honours for knockout games in tracked international/continental
    # competitions (World Cup / Euros / Champions League). Same grounding the
    # LLM context uses; here it keeps the deterministic fallback prose honest
    # about title history instead of silent. See honours.py.
    from .honours import honours_lines
    for honours_line in honours_lines(
        g.get("home", ""), g.get("away", ""),
        extra.get("fd_competition_code"), g.get("tournament_stage"),
    ):
        sections.append(honours_line)

    # 3. Matchday line + league boundary reminder. Both are league-based
    # ("why is this a race"). Matchday tells you where in the season we
    # are; boundary_summary explains what positions get what.
    league_ctx = _league_context_for(g)
    matchday = extra.get("matchday")
    matchdays_total = extra.get("matchdays_total") or (
        league_ctx.matchdays_total if league_ctx else None
    )
    matchday_line_parts: List[str] = []
    # Group-stage games already carry "Group C, Matchday 2 of 3" in section 2c;
    # don't repeat the matchday here.
    if matchday and matchdays_total and not group_phase:
        # "Catch-up matchday X of Y" when fixture is meaningfully behind
        # the league's current pacing: see _is_catchup_matchday and #3.
        # Without the label, an end-of-season "Matchday 40 of 46" reads as
        # if the team has 6 games left when really it's a postponement
        # being replayed late and they have 1.
        if _is_catchup_matchday(g):
            # Keep the explicit label: an end-of-season "Matchday 40 of 46"
            # reads as six games left when it is a postponement being
            # replayed late and they have one. See #3.
            matchday_line_parts.append(
                f"Catch-up matchday {matchday} of {matchdays_total}."
            )
        else:
            left = matchdays_total - matchday
            if left > 0:
                matchday_line_parts.append(
                    f"{left} matchday{'s' if left != 1 else ''} left after this one."
                )
            else:
                matchday_line_parts.append("The final matchday.")
    # Only a league table's bands become a sentence. DO NOT fall back to
    # `boundary_summary` for the other formats: it is an arrow legend
    # ("95+ pts → playoff bubble · 100+ → comfortable ...") written for the
    # settings help and the LLM context, identical on every game of a league,
    # and viewers read it as unexplained math (#317).
    if league_ctx:
        table_size = len(current_standings_table(extra)) or None
        prose = _boundary_prose(league_ctx, table_size)
        if prose:
            matchday_line_parts.append(prose)
    if matchday_line_parts:
        sections.append(" ".join(matchday_line_parts))

    # 4. Standings posture (league fixtures only: knockout cups have no
    # standings table, so this renders None and is skipped). Comes BEFORE
    # the favorite-impact narratives so the reader gets the raw "where are
    # they in the table?" before the editorial "why should you care?"
    # framing.
    standings_line = _build_standings_posture_line(g)
    if standings_line:
        sections.append(standings_line)

    # 5. Favorite-impact narratives.
    for narrative in impact_narratives:
        sections.append(narrative)

    # 6. Favorite is playing in this game.
    if favorites_matched:
        labels = ", ".join(favorites_matched)
        if len(favorites_matched) == 1:
            sections.append(f"{labels} is your favorite.")
        else:
            sections.append(f"Your favorites: {labels}.")

    # 7. Source channel.
    src_name = g.get("channel_name_current")
    if src_name:
        sections.append(f"Source: {src_name}.")

    return "\n\n".join(sections)


def _compose_description(
    template: Optional[str],
    name_ctx: Dict[str, str],
    g: Dict[str, Any],
    details: str,
    llm_prose: str,
    placeholder: bool,
) -> str:
    """The guide description apply writes for one game.

    No template (None): Claude's prose when there is any, else the built-in
    text, exactly as before #317. With the user's template: `name_ctx` is the channel name's token map (scoring.name_context), so a
    variable means the same thing in both templates. A placeholder always
    carries the match-pending note, which the template cannot drop: it is
    prepended unless the output already holds it (via {details}, or the
    built-in fallback naming.render_description applies to an empty render).
    """
    if template is None:
        return llm_prose or details
    from . import naming
    rendered = naming.render_description(template, {
        **name_ctx,
        "llm": llm_prose,
        "details": details,
        "source_channel": g.get("channel_name_current") or "",
    })
    if placeholder and _PLACEHOLDER_NOTE not in rendered:
        return f"{_PLACEHOLDER_NOTE}\n\n{rendered}"
    return rendered


# ---------- reap finished games + backfill from the bench (#196 / #197) ----------

def _reap_settings(settings: Dict[str, Any]) -> int:
    """Minutes past a game's end before its channel is reaped. 0 disables."""
    try:
        return max(0, int(settings.get("remove_finished_after_minutes", 0) or 0))
    except (TypeError, ValueError):
        return 0


def _bench_size(settings: Dict[str, Any]) -> int:
    """How many EXTRA scored games to keep beyond max_games as promotion
    stock. 0 disables backfill (the list simply shrinks as games finish)."""
    try:
        return max(0, int(settings.get("bench_size", 0) or 0))
    except (TypeError, ValueError):
        return 0


def _published_guide_end(game: Dict[str, Any], settings: Dict[str, Any]) -> Optional[datetime]:
    """Latest end time apply would have written into this game's guide entry.

    Recomputed rather than read back from the DB so the reaper stays a pure
    function of the cache plus settings, and so it works for a game whose
    channel has not been created yet.
    """
    start = parse_iso_utc(game.get("start_time_utc"))
    if start is None:
        return None
    _prog_start, prog_end = _live_window(game, start)
    remove_after = _reap_settings(settings)
    return _compute_past_slot_end(
        prog_end, settings,
        reap_at=(_game_reap_at_utc(game, remove_after) if remove_after > 0 else None),
    )


def _partition_expired(games, now, remove_after_minutes, settings=None):
    """Split applied games into (still_live, expired).

    A game with no parseable start time lands in still_live: see
    _game_reap_at_utc, we do not delete rows we cannot date.

    A game is ALSO held while its own published guide entry is still running.
    The deadline apply baked into that entry is a snapshot of
    `remove_finished_after_minutes` at the time of the write, and the reaper
    re-reads the setting every tick, so LOWERING the setting would otherwise
    delete a channel while a client's cached guide still shows that game on its
    number, which is exactly the #204 failure this pair of changes exists to
    close. Holding costs at most one extra reap cycle and only when the setting
    actually changed; in the steady state the two deadlines are equal and this
    is a no-op. `settings` is optional so existing callers and tests that only
    care about the time arithmetic keep working.
    """
    live, expired = [], []
    for g in games:
        reap_at = _game_reap_at_utc(g, remove_after_minutes)
        if reap_at is None or now < reap_at:
            live.append(g)
            continue
        if settings is not None:
            guide_end = _published_guide_end(g, settings)
            if guide_end is not None and now < guide_end:
                live.append(g)
                continue
        expired.append(g)
    return live, expired


def _promotable(bench, now, remove_after_minutes):
    """Bench entries still worth putting on air, best first.

    Two filters, and both matter: a benched game can have expired while it sat
    there (promoting it would create a channel the reaper deletes on its very
    next tick), and a benched game can have no broadcast match, which apply
    would turn into a placeholder rather than a watchable channel.
    """
    out = []
    for g in bench:
        reap_at = _game_reap_at_utc(g, remove_after_minutes)
        # Note the asymmetry with _partition_expired, and it is deliberate:
        # an undatable game is never REAPED (we do not delete on a guess) but
        # is also never PROMOTED, because an entry we cannot date could be
        # arbitrarily stale and would occupy a slot until the next refresh.
        # Refusing to act is conservative in both directions.
        if reap_at is None or now >= reap_at:
            continue
        if not (g.get("channel_id") or g.get("channel_ids")):
            continue
        out.append(g)
    return out


# Cache-row flag: this applied game is on the list only because a refresh held
# it on air (#240), outside the max_games cap. The reaper does not backfill the
# slot when it expires, since it never took one.
_HELD_ON_AIR = "held_on_air"


def _match_fields(match: Any) -> Dict[str, Any]:
    """The cache-row fields a refresh writes from one MatchResult. Shared by the
    main payload and _carry_forward so a carried game is matched exactly like a
    fetched one."""
    return {
        "channel_id": match.channel_id,           # primary, kept for backward-compat
        "channel_ids": list(match.channel_ids),   # whole-channel matches, primary first
        "stream_ids": list(match.stream_ids),     # stream-granular (Path C stream-name matches)
        "channel_name_current": match.channel_name,
        "program_title": match.program_title,
        "match_method": match.method,
        "match_note": match.note,
    }


def _gamerow_marker(game: Any) -> str:
    """_build_marker_key for a GameRow that has no cache row yet. Mirrors the
    payload fields the marker reads, including start_time_utc's isoformat."""
    return _build_marker_key({
        "sport_prefix": game.sport_prefix,
        "home": game.home,
        "away": game.away,
        "start_time_utc": game.start_time.isoformat(),
        "extra": game.extra or {},
    })


def _rows_to_hold(
    prior_games: List[Dict[str, Any]],
    now: datetime,
    remove_after_minutes: int,
    settings: Dict[str, Any],
    empty_labels: set,
    lost_days: Optional[Dict[str, set]] = None,
) -> Dict[str, Dict[str, Any]]:
    """Previously applied games a refresh must keep on air, by marker (#240).

    A refresh rebuilds the slate from what the sources return, and apply
    deletes every channel the new slate does not list. Two kinds of game drop
    out of a fetch while their channel is still wanted:

    - Games that have KICKED OFF. Several sources list only games that have
      not started (ncaaf.py and mlb.py filter `start >= now`), so the first
      refresh after kickoff deleted the live game's channel. On 2026-10-10 the
      M3U rematch (which runs precisely while games are live) did this to
      every evening CFB game.
    - Games from a source that returned NOTHING this refresh. Sources degrade a
      failed request to an empty list; on 2026-10-10 the CFBD /rankings call
      returned 525 at 19:00 and every CFB channel, Georgia at Alabama included,
      was deleted half an hour before kickoff. A source does not lose a listed
      game for real without listing others, so zero is read as an outage.
    - Games dated on a DAY their source's sweep lost (#261): `lost_days` maps
      a label to the calendar days a per-day sweep got no answer for
      (sources.base.report_lost_days). The sweep returned its other days, so
      the label is not empty, but the lost day's games are just as missing.
      Only that day's games are held: a game on a day that answered and no
      longer lists it really is gone. See _on_lost_day for the date rule.

    Held until the reaper would remove the game anyway (_partition_expired):
    the reaper owns taking finished games off air, and a refresh does not.
    DO NOT hold a row the reaper cannot date: _partition_expired keeps those
    forever, so holding one here would keep it forever too.
    """
    live, _expired = _partition_expired(prior_games, now, remove_after_minutes, settings)
    held: Dict[str, Dict[str, Any]] = {}
    for row in live:
        if _game_reap_at_utc(row, remove_after_minutes) is None:
            continue
        start = parse_iso_utc(row.get("start_time_utc"))
        if start is None:
            continue
        label = row.get("sport_label")
        if (start <= now or label in empty_labels
                or _on_lost_day(start, (lost_days or {}).get(label))):
            held[_build_marker_key(row)] = row
    return held


def _on_lost_day(start: datetime, lost: Optional[set]) -> bool:
    """Whether a game kicking off at `start` (UTC) may sit in one of the
    `lost` sweep days (#261).

    A sweep day is the source's own calendar bucket, and ESPN buckets by US
    EASTERN date (see _espn.SCOREBOARD_LOOKBACK_DAYS), so a 01:00Z kickoff
    belongs to the previous day's bucket. Both candidates are checked, the
    UTC date and the date five hours earlier: Eastern is UTC-4 or UTC-5, so
    its date is always one of the two. Over-matching only ever holds a game
    one more refresh; under-matching deletes a channel, so DO NOT narrow
    this to one zone."""
    if not lost:
        return False
    return start.date() in lost or (start - timedelta(hours=5)).date() in lost


def _gamerow_from_row(row: Dict[str, Any]) -> Any:
    """Rebuild the GameRow a cache row was written from, for re-matching."""
    from .sources.base import GameRow
    return GameRow(
        sport_prefix=row.get("sport_prefix") or "",
        sport_label=row.get("sport_label") or "",
        home=row.get("home") or "",
        away=row.get("away") or "",
        rank_home=row.get("rank_home"),
        rank_away=row.get("rank_away"),
        start_time=parse_iso_utc(row.get("start_time_utc")),
        venue=row.get("venue"),
        spread=row.get("spread"),
        closeness=row.get("closeness"),
        is_rivalry=bool(row.get("is_rivalry")),
        extra=dict(row.get("extra") or {}),
    )


def _carry_forward(
    rows: List[Dict[str, Any]], epg_lookup, api_key: str, model: str, widen: bool,
) -> List[Dict[str, Any]]:
    """Held games this fetch did not list, re-matched against the current feeds.

    Re-matched rather than copied: providers rename event slots between M3U
    refreshes, so the previous match can point at a slot that now carries a
    different game, and picking up a late or renamed feed for a live game is
    the reason the M3U rematch exists. Score, signals and description inputs
    are kept from the refresh that scored the game."""
    from .matcher import match_games_to_channels
    games = [_gamerow_from_row(r) for r in rows]
    matches = match_games_to_channels(
        [(g, None, None) for g in games], epg_lookup, api_key, model, widen=widen,
    )
    out = []
    for row, m in zip(rows, matches):
        fields = _match_fields(m)
        # DO NOT let an empty re-match replace a working one. A held row with
        # no match can fall under placeholder_min_score, apply then skips it,
        # and its channel is deleted as stale: the exact removal the hold
        # exists to prevent. A renamed slot is caught when a match comes back.
        if not (fields["channel_id"] or fields["channel_ids"] or fields["stream_ids"]):
            fields = {}
        out.append({**row, **fields, _HELD_ON_AIR: True})
    return out


def _carry_apply_vouch(cache: Dict[str, Any], apply_result: Dict[str, Any]) -> None:
    """Keep the stamp apply just wrote (`slate_vouched`, see
    _vouch_published_slate) in the reaper's copy of the cache, which it
    writes back after apply returns. DO NOT drop this: the reaper's write
    would erase the stamp and leave the slate unvouched (#241)."""
    if apply_result.get("slate_vouched") is True:
        cache[_EMPTY_SLATE_KNOWN_KEY] = True


def _action_reap(settings: Dict[str, Any]) -> Dict[str, Any]:
    """Drop finished games from the guide, and backfill from the bench.

    Deliberately does NOT re-run refresh. The whole point is to react to the
    clock at a cadence a multi-minute Monte Carlo refresh cannot afford, so
    this only rewrites the cache and re-applies. Every scored game already
    carries its score and its channel match from the refresh that produced it.

    DELETION IS DELEGATED TO _action_apply, on purpose. Apply already reaps
    every owned channel that is no longer in the cache, and it does so with
    the DVR-recording protection, the archive re-home, the ChannelStream and
    EPGData cleanup, and the signal-safe queryset deletes. A second deletion
    path here would be a copy that has to stay in agreement with that one,
    and the two would drift silently: see the plugin's own history of
    exactly that failure mode. So: edit the cache, then call apply. That holds
    for the LAST game too: a reap can leave `games` empty, and apply must run
    on that empty slate rather than treat it as "no cache" (#241).
    """
    remove_after = _reap_settings(settings)
    if remove_after <= 0:
        return {
            "status": "ok",
            "message": "Reaping is off (remove_finished_after_minutes = 0).",
        }

    cache = _read_cache()
    games = list(cache.get("games") or [])
    bench = list(cache.get("bench") or [])
    pending = bool(cache.get("reap_apply_pending"))

    if pending:
        # A previous reap rewrote the cache and its apply did not finish, so
        # the DB still holds channels the cache says are gone. Re-apply before
        # anything else: without this the games are no longer listed, so no
        # later tick would ever notice they need removing.
        logger.info("[ranked_matchups] reap: retrying an apply left pending")
        retry = _action_apply(settings)
        if str(retry.get("status", "ok")).lower() != "error":
            _carry_apply_vouch(cache, retry)
            cache["reap_apply_pending"] = False
            _write_cache(cache)
        else:
            return {
                "status": "error",
                "reaped": 0, "promoted": 0, "apply_pending": True,
                "message": "Retry of the pending apply failed: "
                           + str(retry.get("message", "")),
            }

    if not games:
        return {"status": "ok", "message": "Cache empty; nothing to reap."}

    now = datetime.now(timezone.utc)
    live, expired = _partition_expired(games, now, remove_after, settings)
    if not expired:
        return {
            "status": "ok",
            "message": f"Nothing finished yet ({len(games)} live).",
        }

    promoted = []
    if bench:
        candidates = _promotable(bench, now, remove_after)
        # One promotion per freed cap slot. A row held on air (#240) sat
        # outside the cap, so its expiry frees nothing.
        freed = sum(1 for g in expired if not g.get(_HELD_ON_AIR))
        promoted = candidates[:freed]
        promoted_ids = {id(g) for g in promoted}
        bench = [g for g in bench if id(g) not in promoted_ids]

    # Whether apply may publish the slate if this leaves it EMPTY (#241). The
    # reaper only removes finished games, so the answer is whatever the slate
    # it started from could vouch for (_cache_vouched), read BEFORE the games
    # are replaced. DO NOT set True outright: a refresh that lost the previous
    # cache during an outage writes False on a non-empty slate, the DB can
    # still hold a live channel that slate omits, and emptying it would have
    # apply delete that channel.
    vouched = _cache_vouched(cache)
    cache["games"] = live + promoted
    cache["bench"] = bench
    cache["reaped_at"] = now.isoformat()
    cache[_EMPTY_SLATE_KNOWN_KEY] = vouched
    _write_cache(cache)

    logger.info(
        "[ranked_matchups] reap: %d finished, %d promoted from bench, %d live",
        len(expired), len(promoted), len(cache["games"]),
    )

    # The cache is now the DESIRED state and the DB has not caught up yet.
    # Publish that fact before applying, so a crash between here and a
    # successful apply is recoverable: the next tick sees the flag and
    # re-applies instead of concluding there is nothing to do (the cache no
    # longer lists the expired games, so it has no other way to know).
    cache["reap_apply_pending"] = True
    _write_cache(cache)

    apply_result = _action_apply(settings)
    failed = str(apply_result.get("status", "ok")).lower() == "error"
    if not failed:
        _carry_apply_vouch(cache, apply_result)
        cache["reap_apply_pending"] = False
        _write_cache(cache)
    else:
        logger.error(
            "[ranked_matchups] reap: apply FAILED after the cache was "
            "rewritten (%s); channels for finished games may still be on air "
            "until the retry", apply_result.get("message", ""),
        )

    return {
        # DO NOT hard-code ok here. Reporting success for a reap whose apply
        # failed hides a half-done state: the cache says the games are gone
        # and the guide still shows them.
        "status": "error" if failed else "ok",
        "reaped": len(expired),
        "promoted": len(promoted),
        "remaining": len(cache["games"]),
        "apply_pending": failed,
        "message": (
            f"Reaped {len(expired)} finished, promoted {len(promoted)}. "
            + str(apply_result.get("message", ""))
        ),
    }


def _reserved_channel_numbers(
    target_group, band_start: int, band_end: Optional[int] = None,
    pending_groups=(),
) -> set:
    """Every channel number in [band_start, band_end] that some OTHER channel
    already publishes under, so numbering can route around it. `band_end=None`
    means no upper bound: KICKOFF mode passes the lowest number its slate can
    take under any floor, alone, because a game nudged off a reserved number can
    walk past any fixed top (#219).

    Two things this must get right, both found by review after the live test:

    EFFECTIVE, NOT RAW. A `ChannelOverride` can renumber a channel without
    touching `Channel.channel_number`, and every Dispatcharr output path
    resolves the override first (`with_effective_values`, then
    `effective_channel_number` in views.py / epg.py). Reading the raw column
    misses a channel overridden INTO our band, and falsely reserves one
    overridden OUT of it.

    THE ARCHIVE COUNTS AS SOMEBODY ELSE. `_owned_tvg_id_q()` matches the
    recordings archive channel too, since ARCHIVE_TVG_ID carries TVG_ID_PREFIX.
    But the archive lives in a DIFFERENT group and publishes globally, so a band
    covering its number would collide with it. Only our game channels in
    `target_group` are ours to renumber; everything else is reserved.

    Fractional numbers are reserved at their floor. The M3U/XMLTV path keeps the
    fraction so it cannot collide, and the Xtream Codes path assigns fractional
    channels the nearest FREE integer after all integers are placed, so no
    single integer is predictable. Reserving the floor covers the common case
    without over-reserving the whole band.

    RAW NUMBERS OF A STRANGER IN OUR GROUP (third review round, #219).
    Dispatcharr's per-group uniqueness (Channel.clean(), see
    _PER_GROUP_NUMBER_NOTE) compares the RAW ``channel_number``. A channel
    someone added to our group by hand at raw 400, overridden to publish as 500,
    reserves only 500 above; a game handed 400 would then sit on the same raw
    number in the same group, which the UI refuses to save for either channel
    from then on. So those are reserved at their raw number too,
    integral ones only: a raw 400.5 does not conflict with our 400.

    NOT COVERED, on purpose: a ChannelOverride on one of OUR game channels. The
    plugin manages those numbers; reserving the override would refuse a channel
    its own slot (an override of 400 to 400.5 floors back to 400, and two
    channels with swapped overrides would block each other), so a user who
    overrides a matchups channel's number owns any collision that causes.
    """
    from apps.channels.models import Channel
    from django.db.models import Q

    # Ours: our game channels in the target group, and in `pending_groups`,
    # the previous groups apply's _commit_group_setup is about to move them
    # out of (in place). Numbering runs BEFORE that move commits, so a full
    # band refused there leaves nothing moved, and it must reserve exactly
    # what it would read after the move. NOT the recordings archive channel
    # (_movable_owned_q), wherever it sits: no game owns its number, so an
    # archive in the live group, unreserved, had a game numbered onto it.
    in_groups = Q(channel_group__in=list(pending_groups))
    if target_group is not None:
        in_groups |= Q(channel_group=target_group)
    ours = _owned_tvg_id_q() & _movable_owned_q() & in_groups
    reserved = _published_numbers(Channel.objects.exclude(ours), band_start, band_end)
    if target_group is not None:
        reserved |= _published_numbers(
            Channel.objects.filter(channel_group=target_group).exclude(ours),
            band_start, band_end, effective=False,
        )
    return reserved


def _published_numbers(
    qs, band_start: int, band_end: Optional[int] = None, effective: bool = True,
) -> set:
    """The integer channel numbers the channels in `qs` publish under, within
    [band_start, band_end] (no upper bound when band_end is None). EFFECTIVE
    numbers (a ChannelOverride wins, as in every output path) and floored, the
    reasoning for both is in _reserved_channel_numbers. `effective=False` reads
    the raw column instead, which is what the per-group uniqueness check
    (Channel.clean()) sees, and keeps only INTEGRAL values: that check compares
    exact numbers, so a raw 400.5 does not stop us writing 400.

    The upper bound is ``< band_end + 1``, not ``<= band_end``: a channel at
    400.5 publishes as 400 over Xtream Codes, so it must reserve 400 even when
    400 is the top of the band (review finding, #219)."""
    field = "channel_number"
    if effective:
        try:
            from apps.channels.managers import with_effective_values
            qs = with_effective_values(qs)
            field = "effective_channel_number"
        except Exception:
            logger.warning(
                "[ranked_matchups] with_effective_values unavailable; channel numbering "
                "is reading raw channel numbers and may miss a ChannelOverride",
                exc_info=True,
            )
    bounds = {f"{field}__gte": band_start}
    if band_end is not None:
        bounds[f"{field}__lt"] = band_end + 1
    rows = (
        qs.exclude(**{f"{field}__isnull": True})
        .filter(**bounds)
        .values_list(field, flat=True)
    )
    if not effective:
        return {int(n) for n in rows if float(n).is_integer()}
    return {int(n) for n in rows}


def _invalidate_epg_output_cache() -> None:
    """Drop Dispatcharr's cached XMLTV so /output/epg rebuilds from what we just wrote.

    DO NOT delete this call, and do not assume the ORM writes take care of it.
    Core drops that cache from exactly ONE place: the post_save receiver on
    Channel (apps/channels/signals.py refresh_epg_programs). We never reach that
    receiver, deliberately. Our channels are created without epg_data and the EPG
    is attached with a queryset .update(), both to dodge the SAME receiver's other
    half, which unconditionally deletes our ProgramData (the
    parse_programs_for_tvg_id trap documented at the top of this file). Dodging
    the destructive half also drops the beneficial one.

    Without this call /output/epg keeps serving the previous slate's guide for up
    to DEFAULT_CACHE_TTL (300s on 0.29.0) while the M3U (2s TTL) and the Xtream
    Codes endpoints are already correct. A client that fetches both together in
    that window gets a fresh channel list bound to a stale guide, which is a
    server-side instance of the #117 mismatch: present even for a client that
    caches nothing of its own. See #201.

    Best-effort by design: this is not part of a documented plugin API, so a
    Dispatcharr version that moves or renames it must degrade to a stale-guide
    window rather than breaking the apply.
    """
    try:
        from apps.output.streaming_chunk_cache import invalidate_epg_chunk_cache
    except Exception:
        logger.debug(
            "[ranked_matchups] EPG chunk-cache invalidation unavailable on this "
            "Dispatcharr build; /output/epg may serve a stale guide briefly",
            exc_info=True,
        )
        return
    try:
        invalidate_epg_chunk_cache()
        logger.info("[ranked_matchups] invalidated the /output/epg chunk cache")
    except Exception:
        logger.warning(
            "[ranked_matchups] failed to invalidate the EPG chunk cache", exc_info=True,
        )


def _name_problem(setting: str, value: str, models) -> Optional[str]:
    """Why the database would reject `value` as the name of a row of any of
    `models`, or None: past the field's max_length (read off the model, so it
    follows Dispatcharr's schema), or holding a NUL, which Postgres refuses
    in any text. Apply checks the names it writes in its main transaction
    BEFORE its first committed write: that transaction runs after the
    recording cancellations commit (_autorecord_cancel_committed), so a name
    rejected there failed every apply after its cancellations, and a
    displaced recording's replacement, planned in the rolled-back
    transaction, was never scheduled."""
    if "\x00" in value:
        return f"'{setting}' contains a NUL character, which the database refuses."
    for model in models:
        limit = model._meta.get_field("name").max_length
        if limit is not None and len(value) > limit:
            return (f"'{setting}' is {len(value)} characters long; Dispatcharr "
                    f"allows at most {limit} for a {model.__name__} name.")
    return None


def _setup_name_problem(group_name: str) -> Optional[str]:
    """Apply's refusal for a live-group name the database would reject: the
    live group and our EPGSource carry it, and every apply writes them."""
    from apps.channels.models import ChannelGroup
    from apps.epg.models import EPGSource
    problem = _name_problem("Target group name", group_name, (ChannelGroup, EPGSource))
    return None if problem is None else f"{problem} Nothing was changed. Shorten it."


def _recordings_name_problem(recordings_group_name: str) -> Optional[str]:
    """Why the recordings group and its archive channel cannot carry this
    name, or None. Not a refusal: only an apply that archives writes them, so
    archiving is switched off instead (as for a name equal to the live
    group's), and channels with recordings are kept rather than reaped."""
    from apps.channels.models import Channel, ChannelGroup
    return _name_problem("Recordings group name", recordings_group_name, (ChannelGroup, Channel))


def _fetching_source_message(group_name: str, before_any_write: bool = True) -> str:
    """Apply's refusal when the live group shares its name with an EPG source
    that fetches its own guide (see _never_fetches_q). Found again in the main
    transaction (`before_any_write` False), the recording cancellations
    committed before it stand, so it says what did not change instead."""
    unchanged = ("Nothing was changed." if before_any_write
                 else "No channel or guide was changed.")
    return (
        f"The group name {group_name!r} is also the name of an EPG source that "
        f"fetches its own guide, so the plugin cannot use it for its guide. "
        f"{unchanged} Rename 'Target group name' (or that EPG source)."
    )


def _commit_group_setup(
    group_name: str, target_group, foreign_owned_groups, foreign_epg_sources,
    deletable_group_names,
) -> Optional[Dict[str, Any]]:
    """Apply's steps 1 and 2, the COMMITTED half: create the live group if it
    is missing, move our channels out of groups named after a previous live
    group, and make our EPGSource exist (and sit out of the joke-filler path),
    moving our guide rows off sources named after a previous group (#263).

    Call it ONLY as the first step of apply's main transaction. Committed
    before apply's last _apply_time_short check, a stopped rename left our
    channel in the new group on its old number beside a channel the user had
    filed there on that number (the guide binds by the bare number; the UI
    refuses to save either). Committed before the full-band refusal, a refused
    one did the same, and committed on its own, an error later in apply (an
    EPGSource name the database rejects) left the rename half done. Inside the
    transaction it commits, or rolls back, with the slate it makes room for
    (tests/test_apply_no_write_before_gate.py).

    Not for a dry run (nothing here is a preview). Returns the target group,
    the EPGSource, and the counts the summary reports; None, having written
    nothing, when the source named after the live group fetches its own
    guide (_fetching_source_message).
    """
    from apps.channels.models import Channel, ChannelGroup
    from apps.epg.models import EPGData, EPGSource
    from django.db import transaction

    # Read FIRST, row-locked, and re-checked: apply refused a fetching source
    # before its pre-pass, which can spend minutes on the network; a source
    # the user pointed at a guide meanwhile was adopted here (switched
    # inactive, filled with our rows).
    epg_source = EPGSource.objects.select_for_update().filter(name=group_name).first()
    if epg_source is not None and not EPGSource.objects.filter(
            pk=epg_source.pk).filter(_never_fetches_q()).exists():
        return None
    # The previous sources, chosen before the pre-pass, re-read the same way:
    # one the user pointed at a guide meanwhile is theirs (_never_fetches_q),
    # and was emptied and deleted below. Never the live source: one the user
    # renamed to the live name meanwhile is both, and its rows, "moved" onto
    # themselves, each clashed with itself and were deleted.
    foreign_epg_sources = list(
        EPGSource.objects.select_for_update()
        .filter(pk__in=[s.pk for s in foreign_epg_sources]).filter(_never_fetches_q())
        .exclude(pk__in=[epg_source.pk] if epg_source is not None else [])
        .order_by("pk")
    )

    if target_group is None:
        # Missing before the pre-pass, re-read row-locked: one a user created
        # meanwhile is adopted (as base's lookup-then-create did). Created
        # blind, it hit the unique name and failed the transaction after the
        # recording cancellations had committed.
        target_group = ChannelGroup.objects.select_for_update().filter(name=group_name).first()
    if target_group is None:
        target_group = ChannelGroup.objects.create(name=group_name)
        logger.info("[ranked_matchups] created ChannelGroup id=%s name=%r",
                    target_group.id, group_name)

    # Migrate any virtual channels in old groups INTO the target group, in
    # place. DO NOT delete + recreate: Channel.id is the stable handle that
    # ChannelProfileMembership, IPTV-client playlist caches, and the user's
    # pinned-channel state all key off. A delete-then-create cycle silently
    # orphans every one of those: profile memberships are gone (Dispatcharr
    # auto-adds new channels to existing profiles ONLY at profile-creation
    # time, never on channel-creation), and IPTV clients that cached the old
    # tvg-id render an empty slot for the renamed channel until the user
    # manually refreshes: exactly what bit us during the #1 live-verify.
    #
    # The .update() bypasses Django's post_save signal (mirroring the same
    # signal-bypass pattern at apps/channels/signals.py:60 / our epg_data
    # write at the bottom of the loop). The downstream main loop will hit
    # the "existing" branch keyed by tvg_id and update name / channel_number
    # / logo / streams in place. ChannelStream rows are FK'd to Channel, so
    # they survive the channel_group change untouched.
    migrated_from_old_group = 0
    deleted_old_groups = 0
    if foreign_owned_groups:
        for old_g in foreign_owned_groups:
            # Row lock and re-read FIRST, so a concurrent assignment (an M3U
            # refresh) cannot land between the reference check and the delete
            # below (on Postgres its foreign-key check takes a key-share lock
            # on this row, which waits on ours), and the group is judged as it
            # is NOW: chosen before the pre-pass, a group the user renamed
            # meanwhile was deleted under its old name.
            old_g = ChannelGroup.objects.select_for_update().filter(pk=old_g.pk).first()
            if old_g is None:
                continue
            old_chans = Channel.objects.filter(_owned_tvg_id_q() & _movable_owned_q(), channel_group=old_g)
            n = old_chans.count()
            old_chans.update(channel_group=target_group)
            migrated_from_old_group += n
            # Delete the old group only if it is now empty AND its name is one
            # this plugin itself would have created. Exact, case-insensitive:
            # see _DELETABLE_LEGACY_GROUP_NAMES for why this is not a substring
            # test and must not become one again (#157).
            # Kept while ANYTHING still points at it (_group_is_referenced):
            # a stream, an M3U account's settings for it, an override.
            if not _group_is_referenced(old_g):
                if old_g.name.strip().lower() in deletable_group_names:
                    old_g.delete()
                    deleted_old_groups += 1
                    logger.info("[ranked_matchups] deleted empty old group %r", old_g.name)
                else:
                    # A group WE did not name, that happened to hold our channels
                    # (typically the user filed one there by hand). Our channels
                    # are migrated out; the empty shell is the user's to remove.
                    logger.info(
                        "[ranked_matchups] left empty group %r in place: not a name "
                        "this plugin creates, so it is not ours to delete",
                        old_g.name,
                    )

    if not epg_source:
        epg_source = EPGSource.objects.create(
            name=group_name,
            source_type=EPG_SOURCE_TYPE,
            is_active=EPG_SOURCE_IS_ACTIVE,
            refresh_interval=0,
        )
        logger.info("[ranked_matchups] created EPGSource id=%s name=%r",
                    epg_source.id, group_name)
    else:
        # Existing source: upgrade away from any prior source_type="dummy" /
        # is_active=True we may have written. Idempotent for already-correct rows.
        upgrade_fields = []
        if epg_source.source_type != EPG_SOURCE_TYPE:
            upgrade_fields.append("source_type")
            epg_source.source_type = EPG_SOURCE_TYPE
        if epg_source.is_active != EPG_SOURCE_IS_ACTIVE:
            upgrade_fields.append("is_active")
            epg_source.is_active = EPG_SOURCE_IS_ACTIVE
        if upgrade_fields:
            epg_source.save(update_fields=upgrade_fields)
            logger.info("[ranked_matchups] upgraded EPGSource id=%s fields=%s",
                        epg_source.id, upgrade_fields)

    # Old EPGSources we own, named after a previous live-group name. AFTER
    # step 2 on purpose: our rows on them MOVE to the current source rather
    # than being deleted with it, and that needs the current source to exist
    # (#263, see _move_owned_epg_rows for why a delete blanks a recording
    # channel's guide). The old source itself goes only when every row on it
    # was ours; one that also holds another owner's rows stays theirs.
    deleted_old_sources = 0
    if foreign_epg_sources and epg_source is not None:
        for old_src in foreign_epg_sources:
            with transaction.atomic():
                moved = _move_owned_epg_rows(old_src, epg_source)
                if moved:
                    logger.info(
                        "[ranked_matchups] moved %d guide row(s) from old EPGSource %r to %r",
                        moved, old_src.name, epg_source.name,
                    )
                if not EPGData.objects.filter(epg_source=old_src).exists():
                    old_src.delete()  # empty now, so the cascade takes nothing
                    deleted_old_sources += 1
                    logger.info("[ranked_matchups] deleted old EPGSource %r", old_src.name)

    return {
        "target_group": target_group,
        "epg_source": epg_source,
        "migrated": migrated_from_old_group,
        "deleted_groups": deleted_old_groups,
        "deleted_sources": deleted_old_sources,
    }


def _action_apply(settings: Dict[str, Any]) -> Dict[str, Any]:
    """Clone-into-group + EPG-overlay strategy:

    For each scored+matched game we:
      1. Get-or-create a virtual Channel in 'Top Matchups' ChannelGroup,
         linked to the same streams as the source channel (so playback works).
      2. Get-or-create an EPGData entry on our 'Top Matchups' EPGSource
         (source_type=xmltv, is_active=False: we write programs directly,
         and we mustn't be source_type=dummy or Dispatcharr's UI overlays
         joke-filler descriptions on top of ours).
         Then replace its ProgramData for the game's airtime with title=matchup
         and description=WHY breakdown.

    The description shows up natively in TiviMate/Plex/Jellyfin guides.
    Source channels are never touched. Stale virtual channels (game no longer
    in cache) are deleted along with their EPG entries.
    """
    from apps.channels.models import Channel, ChannelGroup, ChannelStream, Recording, Stream
    from apps.epg.models import EPGSource, EPGData, ProgramData
    from django.db import transaction
    from django.db.models import Q

    from .scoring import format_channel_name, name_context

    cache = _read_cache()
    # Return early ONLY when there is no slate at all (see _cache_has_slate).
    # DO NOT narrow this back to `if not games`. A real cache with no games
    # (the reaper took the last one off, #241; or a refresh found nothing to
    # air) is a slate like any other, and the stale reap, the orphan-EPG sweep
    # and the auto-record bookkeeping below all have to run for it. Returning
    # on it left the last finished game's channel on air until the next
    # refresh that produced games.
    if not _cache_has_slate(cache):
        if cache.get("refreshed_at") and isinstance(cache.get("games"), list):
            # An empty slate nobody could vouch for: say so, rather than
            # "run refresh", which is what produced it.
            return {"status": "ok", "message": (
                "The cache lists no games but cannot rule out a source "
                "outage, so no channels were removed. They are rechecked on "
                "the next refresh that finds games."
            )}
        return {"status": "ok", "message": "Cache empty; run refresh first."}
    # Before ANY write: a slow refresh in the same pipeline child can leave
    # apply too little life to finish (see APPLY_WRITE_RESERVE_SECONDS).
    short = _apply_time_short("before starting", _dry_run_enabled(settings))
    if short is not None:
        return short
    games, dup_dropped = _unique_by_marker(cache.get("games", []))
    if dup_dropped:
        logger.warning(
            "[ranked_matchups] apply: dropped %d cached game(s) sharing a marker "
            "with a higher-ranked one (same source event listed twice)", dup_dropped,
        )
    # Recorded teams are re-matched against the CURRENT setting first, so an
    # edit takes effect on this apply rather than the next refresh (#221). The
    # auto-record plan that reads them is built after the pre-pass (#291). The
    # bench too: the plan watches benched games for deleted recordings, and a
    # stale match there missed one (#291 review).
    _rematch_recorded_teams(games, settings)
    bench = list(cache.get("bench") or [])
    _rematch_recorded_teams(bench, settings)

    group_name = settings.get("channel_profile_name", DEFAULT_GROUP_NAME)
    # Archive group for preserved DVR recordings (#146). Blank falls back to the
    # default. It MUST differ from the live group: if they collide the archive
    # channel would land in the reaped group and defeat the feature, so we
    # disable preservation (and keep recordings safe by not reaping channels
    # that have them) until the user sets a distinct name.
    recordings_group_name = (
        str(settings.get("recordings_group_name", "") or "").strip()
        or DEFAULT_RECORDINGS_GROUP
    )
    archive_enabled = recordings_group_name.lower() != str(group_name).strip().lower()
    if not archive_enabled:
        logger.warning(
            "[ranked_matchups] recordings_group_name (%r) matches the live group; "
            "recording preservation disabled until a distinct name is set. "
            "Channels with recordings will be kept rather than reaped.",
            recordings_group_name,
        )
    recordings_name_problem = _recordings_name_problem(recordings_group_name)
    if archive_enabled and recordings_name_problem is not None:
        archive_enabled = False
        logger.warning(
            "[ranked_matchups] %s Recording preservation disabled until it is fixed. "
            "Channels with recordings will be kept rather than reaped.",
            recordings_name_problem,
        )
    dry_run = _dry_run_enabled(settings)
    # Our EPGSource is the one named after the live group, and ours never
    # fetches (blank url and file_path, not Schedules Direct: _never_fetches_q).
    # If the group is named after a source
    # that DOES fetch, step 2 would adopt the user's source (switch it inactive)
    # and the rename cleanup would write our guide rows into it, replacing
    # programmes on any row that shares a marker. Refuse before any write.
    name_problem = _setup_name_problem(group_name)
    if name_problem is not None:
        logger.error("[ranked_matchups] %s", name_problem)
        return {"status": "error", "message": name_problem}
    clashing_src = (
        EPGSource.objects.filter(name=group_name).exclude(_never_fetches_q()).first()
    )
    if clashing_src is not None:
        msg = _fetching_source_message(group_name)
        logger.error("[ranked_matchups] %s", msg)
        return {"status": "error", "message": msg}
    # #206: ordered language preference for each channel's pooled streams. This
    # used to be `bool(settings.get(_WIDEN_STREAM_POOL_SETTING))`, i.e. English
    # ordering was reachable only by turning on an unrelated pool-widening
    # setting. Now it is its own setting, it is ordered rather than a boolean,
    # and it defaults to English-first instead of off.
    lang_prefs = _parse_language_prefs(
        settings.get(_LANGUAGE_PREFS_SETTING, _LANGUAGE_PREFS_DEFAULT)
    )
    # #206: which streams the user curated, and their per-group policy. Read
    # ONCE for the whole apply; _curated_stream_ids is a single indexed query
    # and calling it per game would issue one per matchup channel.
    curated_ids = _curated_stream_ids()
    _fallback_groups, _excluded_groups_cf = _group_policy(settings)
    fallback_only_ids = _streams_in_groups(_fallback_groups)
    excluded_ids = _streams_in_groups(_excluded_groups_cf)
    # Stream ordering: quality decides first always; "us_preferred" additionally
    # breaks quality ties toward US English broadcasts (see _stream_sort_key).
    prefer_us = settings.get(_STREAM_PRIORITY_SETTING, _STREAM_PRIORITY_QUALITY) == _STREAM_PRIORITY_US

    # Channel-name template (issue #100). Empty/unset -> the built-in default.
    # A malformed custom template must never crash an apply or poison live
    # channel names: fall back to the default.
    #
    # The fallback is REPORTED, not just logged (#126). It used to emit only a
    # logger.warning, so a user whose template had a stray brace saw every
    # channel keep the default name (score included) with nothing in the UI
    # saying why, while the preview action -- which most users never run --
    # returned a loud `status: error` for the same template. tmpl_problem is
    # appended to this action's result message below so the divergence is gone.
    from . import naming
    resolved_template, tmpl_errors, _tmpl_is_default = naming.resolve_template(
        settings.get("name_template")
    )
    tmpl_problem = naming.template_problem_summary(tmpl_errors)
    if tmpl_errors:
        logger.warning(
            "[ranked_matchups] invalid name_template (%s); using default",
            "; ".join(tmpl_errors),
        )
    # Downstream still signals "use the default" with None, so preserve that
    # rather than threading the resolved string through every call site.
    name_template = None if _tmpl_is_default else resolved_template
    # Same contract for the description (#317): None is the built-in layout,
    # and a broken template is reported in this action's message, not just
    # logged.
    description_template, desc_tmpl_errors = naming.resolve_description_template(
        settings.get("description_template")
    )
    desc_tmpl_problem = naming.description_template_problem_summary(desc_tmpl_errors)
    if desc_tmpl_errors:
        logger.warning(
            "[ranked_matchups] invalid description_template (%s); using the built-in description",
            "; ".join(desc_tmpl_errors),
        )
    apply_tz = _resolve_tz(settings.get("local_timezone", "UTC"))

    # 1. Ensure target ChannelGroup. Also detect any old groups/sources we own
    # (from a previous target_group_name) and clean them up: fixes the case
    # where the user renames "Top Matchups" → "!Top Matchups" between runs.
    target_group = ChannelGroup.objects.filter(name=group_name).first()

    # Find any other groups containing channels we own. Helper covers both the
    # current TVG_ID_PREFIX scheme and any legacy markers from earlier plugin
    # versions (a prefix-only check would miss leftovers on rename).
    # Exclude the recordings archive group/source (#146) from the rename-cleanup
    # sweep: the archive channel is intentionally "ours" (so the matcher skips
    # it), which would otherwise make this sweep migrate it into the live group
    # and delete the archive group out from under preserved recordings.
    # For GROUPS only the LIVE name is protected by name. DO NOT add the
    # recordings name back there: the archive is protected per CHANNEL
    # (_movable_owned_q), and a recordings name equal to the OLD live group's
    # name, protected by name, stranded that group's game channels beside
    # copies in the new group.
    _protected_group_names = [group_name]
    # For SOURCES the recordings name stays protected, as on base: nothing
    # per row replaces it, and a swept source named as the recordings group
    # had its rows merged onto the live source, replacing the programmes of a
    # row with the same marker there.
    _protected_source_names = [group_name, recordings_group_name]
    # Names the cleanup sweep may delete once empty. See #157.
    _deletable_group_names = _deletable_group_names_for(
        group_name, recordings_group_name,
    )
    # A slate the cache cannot vouch for may omit a channel that must stay
    # (#264: cache.json lost, and the channel published before apply stamped
    # its row, so the refresh could not hold it). Those are kept by their own
    # guide (_kept_by_guide) instead of reaped. Read HERE, before the rename
    # cleanup below touches an old EPG source: it moves our rows to the current
    # source (#263) rather than deleting them, but the keep must not depend on
    # that ordering.
    # Over every channel we own; only the stale ones are ever looked up.
    guide_kept_ids = (
        set() if _cache_vouched(cache)
        else _guide_kept_ids(_owned_published_channels(), datetime.now(timezone.utc))
    )
    # The archive CHANNEL never moves (_movable_owned_q), wherever it sits:
    # changing just the case of 'Recordings group name' made the existing
    # archive group look like a previous live group, and the setup moved its
    # archive channel into the live group, where it was reaped. Excluded per
    # CHANNEL, not per group: a previous live group that also holds a stray
    # archive channel must still give up its game channels. DO NOT protect
    # names ignoring case instead: an archive name equal (in any case) to the
    # OLD live group's name then protected the old live group, stranding our
    # channels in it beside new copies. Names stay exact, so a case-only
    # rename of the live group still moves our channels.
    foreign_owned_groups = list(
        ChannelGroup.objects.exclude(name__in=_protected_group_names)
        .filter(pk__in=Channel.objects.filter(_owned_tvg_id_q() & _movable_owned_q())
                .values("channel_group"))
    )
    # Our sources never fetch anything (blank url and file_path, not Schedules
    # Direct, see _never_fetches_q). A source that does is fed from somewhere else, even when its rows carry
    # our marker (a user who added this server's own XMLTV output as a
    # source), so it is never ours to empty or delete.
    foreign_epg_sources = list(
        EPGSource.objects.exclude(name__in=_protected_source_names)
        .filter(_owned_tvg_id_q("epgs__"))
        .filter(_never_fetches_q())
        .distinct()
    )

    if not target_group:
        if dry_run:
            # This branch IS the reported failure (#170): a fresh install has no
            # group and dry_run defaults on, so apply returns here having
            # written nothing and logged nothing, and the caller discards the
            # message. _dry_run_report puts it in the log too.
            moving = Channel.objects.filter(
                _owned_tvg_id_q() & _movable_owned_q(), channel_group__in=foreign_owned_groups,
            ).count()
            return {
                "status": "ok",
                "message": _dry_run_report(
                    f"[dry] Would create ChannelGroup {group_name!r} + EPGSource, move "
                    f"{moving} existing channel(s) into it in place (same Channel.id) from "
                    f"{len(foreign_owned_groups)} previous group(s), and publish "
                    f"{sum(1 for g in games if g.get('channel_id'))} matched games there. "
                    f"Would also move our guide rows off {len(foreign_epg_sources)} previous "
                    f"EPGSource(s), and remove a previous group or source once nothing is left in it.",
                    dry_run,
                ),
            }

    # Steps 1 and 2 only READ here. Their writes (creating the group, moving
    # our channels and guide rows out of a previous group and source, creating
    # or upgrading our EPGSource) are _commit_group_setup, the first step of
    # the main transaction: committed here, a stopped apply left our channel
    # in the new group on its old number beside a channel the user filed there
    # (two channels on one number in one group). See _commit_group_setup.
    migrated_from_old_group = 0
    deleted_old_groups = 0
    deleted_old_sources = 0

    # 2. Our EPGSource, configured to sit out of Dispatcharr's joke-filler path
    # (see EPG_SOURCE_TYPE comment above). Read here; created or upgraded by
    # _commit_group_setup. A dry run only reports what it would do.
    epg_source = EPGSource.objects.filter(name=group_name).first()
    if dry_run:
        if not epg_source:
            logger.info("[ranked_matchups] [dry] would create EPGSource name=%r type=%s",
                        group_name, EPG_SOURCE_TYPE)
        else:
            dry_upgrade = [f for f, ok in (
                ("source_type", epg_source.source_type == EPG_SOURCE_TYPE),
                ("is_active", epg_source.is_active == EPG_SOURCE_IS_ACTIVE),
            ) if not ok]
            if dry_upgrade:
                logger.info("[ranked_matchups] [dry] would upgrade EPGSource id=%s fields=%s",
                            epg_source.id, dry_upgrade)

    # 3. Existing virtual channels we'll update or delete: ours in the target
    # group AND in the previous groups _commit_group_setup will move into it
    # (in place, same Channel.id), so everything decided before the move sees
    # the channels it will act on. A dry run counts them too: it previews
    # what the real apply does (updates, not creates).
    # NEVER the recordings archive channel, wherever it sits: no game marks
    # it seen, so it was reaped as stale, its recordings first "re-homed"
    # onto itself, and the CASCADE took them (an archive left in the live
    # group by the old case-only rename bug).
    moving_groups = foreign_owned_groups
    in_target = Q(channel_group=target_group) if target_group is not None else Q(pk__in=[])
    existing_virtuals = {
        ch.tvg_id: ch for ch in Channel.objects.filter(
            _owned_tvg_id_q() & _movable_owned_q()
            & (in_target | Q(channel_group__in=moving_groups)),
        )
    }
    # Channels made before #217 carry a marker that hashed the kickoff time.
    # Re-key them to the game's source-id marker HERE, before numbering, so
    # every later step (numbers, updates, the stale reap) sees the old row as
    # this game's channel. The DB write happens inside the transaction below.
    marker_renames = _rekey_legacy_virtuals(existing_virtuals, games)

    created = 0
    updated = 0
    deleted_stale = 0
    skipped_unmatched = 0
    rehomed_recordings = 0      # #146: recordings moved to the archive this run
    kept_stale_n = 0            # #146/#264: stale channels kept (recording, or guide)
    kept_by_guide_n = 0         # #264: of those, kept by their guide (_kept_by_guide)
    # marker -> the number this run actually WROTE on its channel (not the plan
    # in chnum_by_marker, which also names games the write loop skipped): what
    # the kickoff record (#278) remembers each channel was numbered for.
    written_numbers: Dict[str, int] = {}
    kept_numbered: Dict[str, Tuple[int, int, int]] = {}  # record entries of kept channels

    placeholder_threshold = _float_setting(settings, "placeholder_min_score", 5.0)

    # Optional Claude-rewritten EPG descriptions. Default off; when on, prose
    # replaces the deterministic `_build_description` output for non-placeholder
    # games. Failures fall back silently. cache.json (scores, breakdown,
    # score_notes) is untouched: only ProgramData.description changes.
    from . import llm_descriptions
    llm_enabled = bool(settings.get("llm_descriptions_enabled", False))
    llm_api_key = ""
    llm_model = ""
    llm_cache: Dict[str, str] = {}
    llm_used = 0
    llm_failed = 0
    if llm_enabled:
        llm_api_key = _resolve_key(settings, "anthropic_api_key", ANTHROPIC_KEY_PATH)
        llm_model = str(settings.get("model", "claude-haiku-4-5") or "claude-haiku-4-5")
        if not llm_api_key:
            logger.warning(
                "[ranked_matchups] llm_descriptions_enabled=on but no anthropic_api_key resolved; "
                "falling back to deterministic descriptions."
            )
            llm_enabled = False
        else:
            llm_cache = llm_descriptions.read_cache(LLM_DESCRIPTIONS_CACHE_PATH)

    # Per-matchup logo, resolved in four tiers (see _resolve_matchup_logo_id):
    # TheSportsDB's pre-rendered 960x540 event graphic, then a game-thumbs
    # composite of the two crests, then the league/tournament badge, then the
    # matched source channel's logo. Whichever tier answers, the image is
    # downloaded to the watched directory as ranked_matchups_<hash>.<ext> and Channel.logo
    # points at the local file, so no tier depends on a remote host staying up
    # after apply. Dry_run and feature-disabled short-circuit to the channel
    # logo before any HTTP. Per-marker results are cached on disk so a fixture
    # costs at most one probe per provider per TTL window.
    from . import gamethumbs as matchup_gamethumbs
    from . import logos as matchup_logos
    logo_dir = storage.logos_dir
    matchup_logos_enabled = logo_dir is not None and bool(settings.get("enable_matchup_logos", True))
    sportsdb_api_key = SPORTSDB_DEFAULT_KEY
    thumb_cache: Optional[matchup_logos.ThumbCache] = None
    # Second logo tier (#174): game-thumbs composites two ESPN crests on demand,
    # so it covers the leagues SportsDB never indexed a thumb for. Blank base URL
    # disables the tier entirely and costs no HTTP.
    gamethumbs_base_url = str(
        settings.get("gamethumbs_base_url", matchup_gamethumbs.DEFAULT_BASE_URL) or ""
    ).strip()
    gamethumbs_cache: Optional[matchup_logos.ThumbCache] = None
    matchup_logos_used = 0
    matchup_logos_gamethumbs = 0
    matchup_logos_badge = 0
    matchup_logos_fallback = 0
    # Streams dropped by the different-matchup gate (#162). Counted so the drop
    # is never silent: a wrong gate that starts eating real feeds shows up here
    # in the apply summary rather than as quietly missing streams.
    foreign_streams_dropped = 0
    # #206: DISTINCT stream ids removed by excluded_groups. A set, not a
    # counter: two matched source channels can carry the same excluded
    # stream, and reporting it twice misstates how much was removed.
    policy_dropped_stream_ids: set = set()
    if matchup_logos_enabled and not dry_run:
        sportsdb_api_key = (
            _resolve_key(settings, "sportsdb_api_key", SPORTSDB_KEY_PATH)
            or SPORTSDB_DEFAULT_KEY
        )
        thumb_cache = matchup_logos.ThumbCache(SPORTSDB_THUMB_CACHE_PATH)
        if gamethumbs_base_url:
            # Separate cache FILE, same class. Keyed by the same marker, so it
            # must not share the SportsDB file: prune() drops any key not in
            # live_markers, and one shared file would make each provider's
            # entries look stale to the other's prune.
            gamethumbs_cache = matchup_logos.ThumbCache(GAMETHUMBS_CACHE_PATH)

    def _logo_id_for_file(local_path: str, name: str) -> int:
        """Get-or-create the Logo row pointing at a local logo file.

        ONE home for this because all three image tiers (SportsDB thumb,
        game-thumbs composite, league badge) end the same way, and they drifted
        apart the moment there were two: the row is keyed on `url`, so a
        divergent `name` per tier is invisible until someone reads the Logo list
        in the UI and finds three naming conventions.
        """
        from apps.channels.models import Logo
        logo_obj, _ = Logo.objects.get_or_create(
            url=local_path, defaults={"name": name},
        )
        return logo_obj.id

    def _matchup_logo_name(game: Dict[str, Any]) -> str:
        """Display name for a per-game logo row. Away-at-home, matching the
        channel-name convention rather than SportsDB's home-vs-away."""
        return (
            f"Top Matchup: {game.get('away', '?')} at {game.get('home', '?')}"
        )

    def _resolve_league_badge_id(game: Dict[str, Any]) -> Optional[int]:
        """Resolve a cached league/tournament badge Logo id for this game, or
        None when the sport_prefix is unmapped or the badge can't be fetched.

        Badges are shared per league: one file per league id, reused across all
        that league's games, and skipped by the per-game sweep. The local file
        IS the cache (no badge re-fetch once downloaded). Only reached on the
        matchup-thumb miss path, which already requires logos-enabled + not
        dry_run, so the HTTP here is appropriately gated.
        """
        league_id = matchup_logos.league_id_for(
            game.get("sport_prefix"), game.get("tournament_stage"),
        )
        if league_id is None:
            return None
        badge_path = os.path.join(
            logo_dir, matchup_logos.badge_filename(league_id),
        )
        if not os.path.exists(badge_path):
            if not prepass_budget.allow():
                return None
            badge_url = matchup_logos.resolve_league_badge_url(league_id, sportsdb_api_key)
            if not badge_url:
                return None
            if not prepass_budget.allow() or not matchup_logos.download_thumb(badge_url, badge_path):
                return None
        return _logo_id_for_file(
            badge_path, f"League badge: {game.get('sport_prefix', '?')}",
        )

    def _resolve_gamethumbs_logo_id(
        game: Dict[str, Any], marker: str,
    ) -> Optional[int]:
        """Resolve a game-thumbs composite Logo id for this game, or None.

        Only reached on a SportsDB matchup-thumb miss, which already requires
        logos-enabled + not dry_run, so the HTTP here is appropriately gated.
        """
        if gamethumbs_cache is None or not gamethumbs_base_url:
            return None
        local_path = os.path.join(
            logo_dir,
            matchup_logos.marker_to_filename(marker, matchup_gamethumbs.FILE_EXT),
        )
        if not os.path.exists(local_path):
            fresh, cached_url = gamethumbs_cache.get(marker)
            if fresh and cached_url is None:
                # Cached definitive miss: this league/team pair does not resolve.
                return None
            url, definitive_miss = matchup_gamethumbs.fetch_matchup_composite(
                base_url=gamethumbs_base_url,
                sport_prefix=game.get("sport_prefix"),
                away=game.get("away", ""),
                home=game.get("home", ""),
                dest_path=local_path,
                allow=prepass_budget.allow,
            )
            if url is None:
                # Only a DEFINITIVE miss is cached. A transient failure (429,
                # timeout) writes nothing, so the next apply retries it rather
                # than showing a league badge for the whole negative TTL.
                if definitive_miss:
                    gamethumbs_cache.put(marker, None)
                return None
            gamethumbs_cache.put(marker, url)
        return _logo_id_for_file(local_path, _matchup_logo_name(game))

    def _resolve_matchup_logo_id(
        game: Dict[str, Any], marker: str, source,
    ) -> Tuple[Optional[int], str]:
        """Returns (logo_id, outcome) where outcome is one of "matchup",
        "gamethumbs", "badge", or "channel" so the caller can tally each.

        Resolution order (#102, extended by #174): SportsDB team-vs-team event
        thumbnail → game-thumbs crest composite → league / tournament badge →
        source-channel logo. The two matchup tiers come first because they are
        the only ones specific to THIS game; the badge is identical for every
        game in a league, and the provider channel logo ("ESPN") says nothing at
        all. Dry_run and feature-disabled paths short-circuit to the channel
        logo before any HTTP.
        """
        channel_logo = source.logo_id if source else None
        if not matchup_logos_enabled or dry_run or thumb_cache is None:
            return channel_logo, "channel"

        def _badge_or_channel() -> Tuple[Optional[int], str]:
            badge_id = _resolve_league_badge_id(game)
            if badge_id is not None:
                return badge_id, "badge"
            return channel_logo, "channel"

        def _gamethumbs_or_badge() -> Tuple[Optional[int], str]:
            gt_id = _resolve_gamethumbs_logo_id(game, marker)
            if gt_id is not None:
                return gt_id, "gamethumbs"
            return _badge_or_channel()

        fresh, cached_url = thumb_cache.get(marker)
        thumb_url = cached_url
        if not fresh:
            start_dt = parse_iso_utc(game.get("start_time_utc"))
            if start_dt is None:
                # SportsDB needs a kickoff to disambiguate its event search;
                # game-thumbs resolves purely from the team pair, so an
                # unparseable start time still gets a real matchup image.
                return _gamethumbs_or_badge()
            if not prepass_budget.allow():
                # Out of budget: NOT a miss, so nothing is cached and the next
                # apply asks SportsDB again.
                return _gamethumbs_or_badge()
            thumb_url = matchup_logos.resolve_thumb_url(
                home=game.get("home", ""),
                away=game.get("away", ""),
                expected_dt=start_dt,
                sport_prefix=game.get("sport_prefix"),
                api_key=sportsdb_api_key,
            )
            thumb_cache.put(marker, thumb_url)
        if not thumb_url:
            return _gamethumbs_or_badge()
        local_path = os.path.join(
            logo_dir, matchup_logos.marker_to_filename(marker),
        )
        if not os.path.exists(local_path):
            if not prepass_budget.allow() or not matchup_logos.download_thumb(thumb_url, local_path):
                return _gamethumbs_or_badge()
        return _logo_id_for_file(local_path, _matchup_logo_name(game)), "matchup"

    # Resolve ALL network-backed values BEFORE opening the transaction (#136).
    # The apply transaction below must hold only fast DB writes. LLM-description
    # and SportsDB-logo calls are network I/O; making them INSIDE
    # transaction.atomic() holds the transaction (and its DB connection) open
    # across every slow call, which starves the login/token worker on large
    # instances and on the scheduled refresh (observed: a 14s login timeout +
    # a 13.9s Postgres checkpoint right after an apply on a ~6.3k-channel box).
    # Both calls are cache-backed, so this pass moves them earlier, it does not
    # add work. Each surviving game's precomputed plan is stored by marker; the
    # transaction then does nothing but writes. The pass runs in two halves:
    # this loop DECIDES (stream pool, placeholder, start time: DB reads only),
    # then numbering, then the network half (names, descriptions, logos) for
    # the games numbering placed (#288). This pre-pass mirrors the skip /
    # placeholder / bad-start-time semantics of the write loop exactly (same
    # marker key, same counters; its plans are what numbering and seen_markers
    # are built from, after it) so the two stay in lockstep.
    from types import SimpleNamespace
    from ._http import NetworkBudget
    from .matcher import _strong_team_keywords, select_streams_for_game
    from .scoring import pick_tagline
    prep_by_marker: Dict[str, Any] = {}
    prepass_now = datetime.now(timezone.utc)
    recording_channel_ids = {
        r.channel_id for r in Recording.objects.filter(
            channel_id__in=[c.id for c in existing_virtuals.values()],
        )
        if _recording_is_active(r, prepass_now)
    }
    for g in games:
        source_ids = list(g.get("channel_ids") or [])
        # Path C stream-granular matches: specific streams to attach without
        # pulling in their parent channel's other streams. Older caches lack
        # this key (→ []), so behaviour is unchanged for them.
        explicit_stream_ids = list(g.get("stream_ids") or [])
        if not source_ids and not explicit_stream_ids:
            primary_id = g.get("channel_id")
            # A positive primary is a real channel; a negative one is a Path C
            # stream sentinel with no whole-channel to expand, so ignore it here
            # (its stream rides in explicit_stream_ids).
            if primary_id and primary_id > 0:
                source_ids = [primary_id]
        sources = list(Channel.objects.filter(id__in=source_ids))
        sources_by_id = {c.id: c for c in sources}
        sources = [sources_by_id[sid] for sid in source_ids if sid in sources_by_id]
        # Primary whole-channel source, used by the logo resolver below. Bound
        # HERE and not inside the #206 block: an earlier revision defined it at
        # the end of that block, and rewriting the block dropped the binding,
        # so every apply died with `name 'source' is not defined`. Nothing
        # caught it because plugin.py cannot be imported without Django, so no
        # test executes this function. `pyflakes` in the test run does now.
        source = sources[0] if sources else None

        # #206: build the REAL stream pool here, above the placeholder
        # decision, and let that decision key on whether anything is actually
        # attachable. Two reasons it has to be here and not lower down:
        #
        #  - The decision below sits above the game's prep_by_marker entry,
        #    and every `continue` must stay above that: a game given a plan and
        #    then skipped is marked seen, so its existing channel is neither
        #    published nor reaped and commits at phase 0's temporary parking
        #    number (measured live 2026-08-29, 22 channels stranded at
        #    1400-1421).
        #  - Asking "would this source donate anything?" is the only question
        #    that cannot disagree with what the pool later does. A cheaper
        #    proxy ("does it own a non-excluded stream?") was tried and was
        #    wrong: a channel owning one excluded stream for THIS game plus a
        #    live stream for ANOTHER game passed the proxy, then donated
        #    nothing once the matchup-name gate ran, and published a
        #    non-placeholder channel with zero streams.
        #
        # A game with nothing attachable therefore falls into the EXISTING
        # "no source, no streams" path, which already does the right thing:
        # placeholder if the score earns one (or the game is already on air),
        # otherwise skip, and then its old channel goes down the normal stale
        # route, which preserves DVR recordings (#146).
        field_event = is_field_event(g.get("away"), g.get("extra"))
        home_kws = [] if field_event else _strong_team_keywords(g.get("home") or "")
        away_kws = [] if field_event else _strong_team_keywords(g.get("away") or "")
        source_streams, _foreign_n, _policy_ids = _build_stream_pool(
            sources, explicit_stream_ids, g,
            field_event=field_event, home_kws=home_kws, away_kws=away_kws,
            select_streams_for_game=select_streams_for_game,
            stream_model=Stream,
            lang_prefs=lang_prefs, prefer_us=prefer_us,
            curated_ids=curated_ids,
            fallback_only_ids=fallback_only_ids,
            excluded_ids=excluded_ids,
        )
        foreign_streams_dropped += _foreign_n
        policy_dropped_stream_ids |= _policy_ids

        # A stale empty verdict is not evidence that a manually repaired feed
        # disappeared (#327). Do this BEFORE placeholder/skip and recording
        # eligibility: retaining links only in the write loop lets a low-score
        # future game get skipped and reaped instead. Exclusion still applies.
        existing_ch = existing_virtuals.get(_build_marker_key(g))
        if not source_streams and existing_ch is not None:
            snapshot = parse_iso_utc(g.get("matched_at")) or _match_snapshot_time(cache)
            latest = _latest_m3u_refresh()
            if latest is not None and (snapshot is None or snapshot < latest):
                source_streams = list(
                    ChannelStream.objects.filter(channel=existing_ch)
                    .exclude(stream_id__in=excluded_ids).order_by("order")
                    .values_list("stream_id", flat=True)
                )
                if source_streams:
                    logger.warning(
                        "[ranked_matchups] keeping %d stream(s) on channel %s: empty match predates M3U refresh",
                        len(source_streams), existing_ch.id,
                    )

        placeholder = False
        # A stream-only match (no whole-channel source, but attachable streams)
        # is a real match, NOT a placeholder. Keyed on `source_streams`, the
        # pool actually built above, rather than on `source or
        # explicit_stream_ids`: those say a candidate was NAMED, not that
        # anything survived exclusion, the matchup-name gate, and still exists
        # in the DB. See the comment on the pool build.
        if not source_streams:
            score_val = float(g.get("score", 0.0))
            # A recorded team always gets its channel (#216): providers often
            # publish an event feed only hours before kickoff, and the recording
            # has to exist on the channel before then. The next apply that
            # matches a stream attaches it to this same row (same marker).
            # A game already ON AIR keeps its channel the same way (#240: a
            # refresh never takes a game off air, only the reaper does). Its
            # feed can vanish mid-game (a provider renames the slot, an M3U
            # refresh drops the stream), and skipping it here would send the
            # live channel down the stale reap below whatever the hold did.
            # It stays as a placeholder until a later match re-attaches a
            # stream or the reaper removes it. "On air" is the hold's own
            # window: kicked off and not yet at its reap deadline (game end
            # when reaping is off). A channel with an active recording is
            # left to the stale path instead, which keeps it for the
            # recording WITH its stream links (#146); as a placeholder it
            # would have them stripped mid-recording.
            kickoff = parse_iso_utc(g.get("start_time_utc"))
            on_air_ch = existing_virtuals.get(_build_marker_key(g))
            reap_at = _game_reap_at_utc(g, _reap_settings(settings))
            on_air = (
                on_air_ch is not None and on_air_ch.id not in recording_channel_ids
                and kickoff is not None and reap_at is not None
                and kickoff <= prepass_now < reap_at
            )
            if score_val >= placeholder_threshold or g.get("recorded_matched") or on_air:
                placeholder = True
            else:
                skipped_unmatched += 1
                continue

        marker = _build_marker_key(g)

        signals, score = _build_signals_score_from_payload(g)
        extra = g.get("extra") or {}
        rank_source = extra.get("rank_source", "poll")
        tagline = pick_tagline(
            score_breakdown=g.get("score_breakdown", {}),
            favorites_matched=g.get("favorites_matched", []),
            spread=g.get("spread"),
            closeness=g.get("closeness"),
            importance_thresholds=(
                g.get("importance_thresholds_hit")
                or g.get("stakes_thresholds_hit")  # pre-C.4 cache fallback
                or []
            ),
            tournament_stage=g.get("tournament_stage"),
            rank_a=g.get("rank_home"),
            rank_b=g.get("rank_away"),
            rank_source=rank_source,
        )
        start_dt = parse_iso_utc(g.get("start_time_utc"))
        if start_dt is None:
            logger.warning("[ranked_matchups] bad start_time_utc on %s", marker)
            continue

        # Past this point the game is DECIDED: it gets a plan in prep_by_marker
        # below, and only a decided game is numbered, marked seen and given its
        # name, description and logo (all after this pass). A game left out of
        # prep_by_marker goes down the stale path. This used to mark the game
        # seen right here, below the start-time parse, which once sat above it
        # and stranded any channel whose cached start_time_utc had gone
        # malformed, in BOTH numbering modes. Every `continue` must stay above
        # the prep_by_marker entry.

        prep_by_marker[marker] = SimpleNamespace(
            g=g,
            source=source,
            signals=signals,
            score=score,
            rank_source=rank_source,
            tagline=tagline,
            source_streams=source_streams,
            start_dt=start_dt,
            placeholder=placeholder,
        )

    # Resolve the virtual channel base. COMPACT auto slots in just after the
    # user's highest real channel (excluding our own virtuals) so it doesn't
    # squat on prime numbers like 1-100. KICKOFF must NOT re-derive it that way
    # on every apply: its floor sits under a time term in the millions, so
    # following the lineup bought nothing and renumbered every published game
    # whenever the top of the lineup changed (#219). It reuses the floor it
    # used last time, or the one its published channels were numbered from.
    from django.db.models import Max as _Max
    highest_other = (
        Channel.objects.exclude(_owned_tvg_id_q())
        .aggregate(m=_Max("channel_number"))["m"] or 0
    )
    numbering_mode = _resolve_numbering_mode(settings)
    # Over the whole slate, not only the decided games: apply's record below
    # is built from `games`, and must use the offsets placement used (#278).
    numbering_leaders = _numbering_leaders(games, settings)
    remembered_base = None
    remembered_record: Dict[str, Tuple[int, int, int]] = {}
    numbered_for: Dict[str, Tuple[int, int]] = {}
    # Number ONLY the games the pre-pass decided to write (prep_by_marker),
    # which is why numbering runs after it. DO NOT number the whole slate: a
    # game the write loop skips (no feed, too low for a placeholder) is known
    # only once the pre-pass has run, and numbered anyway it held its channel's
    # slot, so a full compact band dropped a new game for a slot the skipped
    # game's channel then gave up (#288), and in kickoff mode a game whose
    # kickoff moved was placed while its kept channel's old number went to a
    # new game (#286).
    decided_games = [g for g in games if _build_marker_key(g) in prep_by_marker]
    decided_by_marker = {_build_marker_key(g): g for g in decided_games}
    # The auto-record plan (#216; read-only, the writes happen per game below)
    # plans the same games, and only them. A game with no channel cannot be
    # recorded: planned anyway, it could take the only recording slot from a
    # game that has one, whose recording was then cut short or cancelled
    # while nothing recorded the channel-less game (#291). Its slate is still
    # the whole cache (see _autorecord_prepare): such a game's own scheduled
    # recording is cancelled, and planned again once it has a channel.
    # The markers the pre-pass attached a stream to: what "has a stream now"
    # means for a ranked game's eligibility (_ranked_eligible).
    streamed = {m for m, p in prep_by_marker.items() if p.source_streams}
    autorec = _autorecord_prepare(
        decided_games, settings, bench=bench,
        slate_games=games, streamed=streamed, excluded_stream_ids=excluded_ids,
    )
    # Auto-record (#216), first step: drop our not-yet-started recordings the
    # plan no longer wants on channels apply will NOT write (games the
    # pre-pass did not decide on), BEFORE the numbers held for kept channels
    # are read (below) and before the stale reap, so such a game whose team
    # was removed neither holds its channel's number nor keeps its channel.
    # Read first and cancelled later, a recording counted as keeping its
    # channel held a slot a full compact band then refused a new game, and the
    # apply aborted with the unwanted recording still scheduled (#288 review).
    # A recording that starts before this runs is not cancelled (the locked
    # re-check there), and is then counted as keeping its channel. Only these
    # markers: the decided games' recordings wait for the plan over the games
    # numbering places (second step, below, #291).
    #
    # This is apply's first IRREVERSIBLE commit, so the time check runs again
    # here: the deciding half above (stream pools over every game) can spend
    # the margin the check at the start saw. Past this point apply does not
    # stop on time: stopping between the two cancellation steps would itself
    # split a cancellation from its replacement, and the network half below is
    # capped at the child's remaining life less the reserve.
    #
    # DO NOT move the cancellations into the main transaction to make them
    # atomic with their replacements. They commit first on purpose (#288,
    # #291: a recording counted as keeping its channel held a full compact
    # band's slot, and the second plan must name the channels numbering
    # placed), and the network half between them cannot sit inside a
    # transaction (#136). A kill that still lands after this commit is
    # repaired by the next apply: the cancelled recording left the "created"
    # state when it committed, so the next plan schedules the replacement and
    # does not read the missing row as a user deletion
    # (tests/test_apply_time_reserve.py pins both).
    short = _apply_time_short("before cancelling recordings", dry_run)
    if short is not None:
        return short
    _autorecord_cancel_committed(
        autorec, dry_run,
        markers={m for m in autorec.ours if m not in prep_by_marker},
    )

    # A live group missing at the lookup above may exist by now (a user, or an
    # M3U refresh, made it meanwhile), and the setup adopts it: read it again
    # so numbering reserves the RAW numbers its channels hold. Missed, our
    # channel was numbered onto a raw number a channel there held under an
    # override (_reserved_channel_numbers). One made after numbering is the
    # race any group has with a channel filed during the pre-pass; the next
    # apply's numbering moves ours off it.
    if target_group is None:
        target_group = ChannelGroup.objects.filter(name=group_name).first()
        if target_group is not None:
            in_target = Q(channel_group=target_group)

    # A channel this apply KEEPS without writing it (an active recording, #146,
    # or kept by its guide, #264) goes back to its number after parking, unless
    # a new game was handed that number, in which case it stays at a parking
    # number and its published number changes mid-recording. So those numbers
    # are held back from every game: the reap's own policy over the channels
    # whose game is not decided (_unwritten_channels; the reap below uses the
    # same helper over seen_markers, which differs only by a compact game
    # left without a slot, and such a game's channel has no free slot in the
    # band for anyone to take). Collected BEFORE the floor, because the kickoff
    # floor inference must run the placement apply will run (#219).
    held_for_recordings = _numbers_held_for_recordings(
        _unwritten_channels(existing_virtuals, prep_by_marker),
        archive_enabled, guide_kept_ids, autorec.cancelled_ids,
    )
    # The WHOLE slate's size, not the decided games': with the auto band (one
    # slot per game) a band sized to the decided games would shrink whenever a
    # game is skipped and push published channels out of it.
    band_size = _resolve_compact_band_size(settings, len(games))
    # Per-game channel numbers (marker -> number). Computed once, for every game
    # apply will write, so collision resolution sees all of them and park_base can be set above
    # the true ceiling. In KICKOFF mode that ceiling is driven by how far ahead
    # the slate reaches rather than by the game count; in COMPACT mode it is the
    # top of the band. Existing numbers are passed so COMPACT can hold a
    # published game on the slot it already has (see allocate_compact_numbers).
    # Every number in use by a channel we do NOT own is reserved, in BOTH modes.
    # Uniqueness is per-group at most (and only in Channel.clean(), see
    # _PER_GROUP_NUMBER_NOTE), so nothing stops a collision, but the M3U,
    # XMLTV and Xtream Codes outputs all key the guide on the bare channel number,
    # so a shared number silently binds the wrong programme. Measured live on
    # 2026-08-29 against a Peacock lineup occupying 400-499. Kickoff mode used to
    # skip this because its floor followed the lineup; since #219 the floor is
    # fixed, so a channel the user later adds in the millions is routed around
    # here instead. No upper bound in kickoff mode: a nudge can walk past any.
    if numbering_mode == NUMBERING_MODE_KICKOFF:
        published = []
        unpublished = []
        for marker, g in decided_by_marker.items():
            ch = existing_virtuals.get(marker)
            start_dt = parse_iso_utc(g.get("start_time_utc"))
            if ch is None or ch.channel_number is None:
                unpublished.append((start_dt, marker))
            else:
                published.append((ch.channel_number, start_dt, marker))
        # Kickoff reserves from the lowest number this slate can take under ANY
        # floor (a floor is at least 1), not from the floor itself: the floor is
        # not known yet, and _infer_kickoff_base must judge each candidate with
        # the same reservations the real placement will honour (review finding,
        # #219: a stranger on a published slot made the inference pick a floor
        # that then nudged a published game). Nothing below this can be assigned.
        starts = [(start_dt, marker) for _n, start_dt, marker in published] + unpublished
        lowest_kickoff = 1 + min(
            (
                _kickoff_offset(start_dt, marker, apply_tz, numbering_leaders)
                for start_dt, marker in starts if start_dt is not None
            ),
            default=0,
        )
        reserved_numbers = (
            _reserved_channel_numbers(target_group, lowest_kickoff, pending_groups=moving_groups)
            | held_for_recordings
        )
        remembered_base, remembered_record = _load_numbering_state()
        virtual_base = _resolve_kickoff_base(
            settings, highest_other, remembered_base, published, apply_tz,
            unpublished=unpublished, reserved=reserved_numbers,
            leaders=numbering_leaders,
        )
        # What each channel was numbered for (#278), from this floor only.
        numbered_for = _numbered_for_floor(remembered_record, virtual_base, marker_renames)
    else:
        virtual_base = _resolve_virtual_base(settings, highest_other)
        reserved_numbers = _reserved_channel_numbers(
            target_group, virtual_base, virtual_base + band_size - 1,
            pending_groups=moving_groups,
        ) | held_for_recordings
    existing_numbers = {
        marker: int(ch.channel_number)
        for marker, ch in existing_virtuals.items()
        if ch.channel_number is not None
    }
    chnum_by_marker = _assign_channel_numbers(
        decided_games, virtual_base, apply_tz,
        mode=numbering_mode,
        band_size=band_size,
        existing_numbers=existing_numbers,
        reserved_numbers=reserved_numbers,
        numbered_for=numbered_for,
        leaders=numbering_leaders,
    )
    if numbering_mode == NUMBERING_MODE_COMPACT and decided_games:
        # A game with no slot cannot be published: a null channel_number
        # truncates the whole Xtream Codes feed. Drop it HERE, before
        # seen_markers is filled below, rather than skipping it in the write
        # loop: a game marked seen and skipped afterwards is neither renumbered
        # nor reaped, keeps the temporary parking number phase 0 gave it, and
        # is stranded there. Measured live on 2026-08-29, which left 22
        # channels sitting at 1400-1421. Dropping the game here hands its
        # existing channel to the normal stale path, which preserves DVR
        # recordings on the way out (#146).
        placeable = [g for g in decided_games if _build_marker_key(g) in chnum_by_marker]
        if not placeable:
            # Every slot in the band is taken. Publishing nothing would reap the
            # entire group over what is almost certainly a mis-set range, so fail
            # safe: add, renumber and remove no channel, and tell the user which
            # setting to move.
            band_top = virtual_base + band_size - 1
            # NOT "nothing was changed": by this point apply may already have
            # committed the first step's recording cancellations (they run
            # before numbering on purpose, #288). The group and guide setup
            # has NOT run: it is the first step of the main transaction, so a
            # refused rename leaves our channels where they were. (No description or logo
            # has been fetched yet: the pre-pass's network half runs after
            # numbering, #288.) What is true is that no channel was added,
            # renumbered, moved or removed.
            msg = (
                f"Compact numbering found no free channel numbers in {virtual_base}-"
                f"{band_top}: every number in that range is already used by another "
                f"channel. No channels were added, renumbered or removed. Move "
                f"'Starting channel number' to an empty stretch of your lineup, or "
                f"raise 'Compact range size'."
            )
            logger.error("[ranked_matchups] %s", msg)
            return {"status": "error", "message": msg}
        if len(placeable) != len(decided_games):
            logger.warning(
                "[ranked_matchups] compact: publishing %d of %d games; the rest have "
                "no free number in %d-%d",
                len(placeable), len(decided_games), virtual_base, virtual_base + band_size - 1,
            )
    # ONLY NOW is a game genuinely seen: decided by the pre-pass AND given a
    # number. seen_markers drives stale detection, so a marker in it whose game
    # the write loop then skips leaves its channel neither published nor
    # reaped, stranded at its parking number. A game left without a number
    # loses its plan here, so the write loop and seen_markers agree.
    # The games the pre-pass decided on, kept for the description and logo
    # caches (live_markers, at the end of apply).
    decided_markers = set(prep_by_marker)
    for marker in [m for m in prep_by_marker if m not in chnum_by_marker]:
        del prep_by_marker[marker]
    seen_markers = set(prep_by_marker)
    placeholder_channels_created = sum(1 for p in prep_by_marker.values() if p.placeholder)
    # Auto-record, second step (#291). A game numbering left without a slot
    # (compact, full band) has no channel either, so the plan is built again
    # over the games that kept theirs, for the reason above (same slate). Then the decided
    # games' cancellations, by the plan that names their channels. Both before
    # the network half, which writes the 🔴 into channel names from the plan.
    unplaced = decided_markers - set(prep_by_marker)
    if unplaced and autorec.enabled:
        first = autorec
        autorec = _autorecord_prepare(
            [g for g in decided_games if _build_marker_key(g) not in unplaced],
            settings, bench=bench, slate_games=games,
            streamed=streamed, excluded_stream_ids=excluded_ids,
        )
        # Carried over: what the first plan already did (its cancellations)
        # and saw (a recording the user deleted, a tombstone the second plan
        # cannot see once the game left it, #291 review).
        autorec.cancelled += first.cancelled
        autorec.cancelled_ids |= first.cancelled_ids
        autorec.new_tombstones = list(dict.fromkeys(first.new_tombstones + autorec.new_tombstones))
    _autorecord_cancel_committed(autorec, dry_run)

    # The pre-pass's network half (#136: still before the transaction), run
    # only for the games apply will write. DO NOT move it back above numbering:
    # there it fetched descriptions and logos for compact games then left
    # without a slot, spending the network budget the published games needed,
    # and fetched them before a full-band abort that publishes nothing (#288).
    # ONE wall-clock allowance for every cosmetic fetch below (#271), see
    # APPLY_PREPASS_WORST_CASE_SECONDS_PER_GAME, sized by and started for the
    # games fetched for, so the deciding half and numbering spend none of it.
    # DO NOT gate anything on it that decides WHICH channels publish or what
    # streams they carry: the stream pool and the placeholder decision make no
    # network call, and must never start to depend on one that can be skipped.
    prepass_allowance = APPLY_PREPASS_WORST_CASE_SECONDS_PER_GAME * len(prep_by_marker)
    child_seconds_left = tasks.pipeline_child_seconds_left()
    if child_seconds_left is not None:
        prepass_allowance = max(
            0.0, min(prepass_allowance, child_seconds_left - APPLY_WRITE_RESERVE_SECONDS),
        )
    prepass_budget = NetworkBudget(prepass_allowance)
    # An LLM call is paid for only when its prose will be written.
    llm_wanted = llm_enabled and naming.description_needs_llm(description_template)
    for marker, prep in prep_by_marker.items():
        g, source, placeholder, tagline = prep.g, prep.source, prep.placeholder, prep.tagline
        name_args = (g["sport_prefix"], prep.signals, prep.score, g["home"], g["away"], tagline)
        name_kwargs = dict(
            rank_source=prep.rank_source,
            sport_label=g.get("sport_label", ""),
            venue=g.get("venue"),
            start_dt=prep.start_dt,
            tz=apply_tz,
            recording=autorec.will_record(marker),
        )
        new_name = format_channel_name(*name_args, template=name_template, **name_kwargs)

        details = _build_description(g=g, tagline=tagline, placeholder=placeholder)
        # Optional Claude-rewritten prose (network, cached). Placeholders keep the
        # deterministic "match pending" note. A failure leaves `llm_prose` empty.
        llm_prose = ""
        if llm_wanted and not placeholder:
            _ctx = _league_context_for(g)
            _boundary = _ctx.boundary_summary if _ctx else ""
            llm_prose = llm_descriptions.llm_describe_or_fallback(
                g=g,
                tagline=tagline,
                fallback_description="",
                api_key=llm_api_key,
                model=llm_model,
                cache=llm_cache,
                boundary_summary=_boundary,
                marker=marker,
                # A dry run serves cached prose only: an uncached call costs
                # money for a description nothing will write or cache.
                allow_network=(lambda: False) if dry_run else prepass_budget.allow,
                # Supplies the outcome-band cutoffs the prompt needs to state
                # each team's exact distance from relegation / Europe rather
                # than leaving the model to infer it from a table slice (#209).
                league_context=_ctx,
            )
            if llm_prose:
                llm_used += 1
            else:
                llm_failed += 1
        description = _compose_description(
            description_template,
            name_context(*name_args, **name_kwargs),
            g, details, llm_prose, placeholder,
        )

        resolved_logo_id, logo_outcome = _resolve_matchup_logo_id(g, marker, source)
        if matchup_logos_enabled and not dry_run:
            if logo_outcome == "matchup":
                matchup_logos_used += 1
            elif logo_outcome == "gamethumbs":
                matchup_logos_gamethumbs += 1
            elif logo_outcome == "badge":
                matchup_logos_badge += 1
            else:
                matchup_logos_fallback += 1

        prep.new_name = new_name
        prep.description = description
        prep.logo_id = resolved_logo_id
    if prepass_budget.skipped:
        logger.warning(
            "[ranked_matchups] apply's network budget (%gs for %d games) ran out; "
            "skipped %d cosmetic fetch(es) (descriptions, logos), which keep their "
            "fallback until the next apply",
            prepass_budget.seconds, len(prep_by_marker), prepass_budget.skipped,
        )

    max_target = max(chnum_by_marker.values(), default=virtual_base)
    # Park above every number ANY channel in the group holds (see
    # _resolve_park_base): a hand-added channel in our group is reserved from
    # assignment, but not from the parking range.
    # The group as the setup (first thing in the transaction below) will
    # leave it: what it holds now, plus our channels it moves in.
    highest_in_group = (
        Channel.objects.filter(
            in_target | (_owned_tvg_id_q() & _movable_owned_q() & Q(channel_group__in=moving_groups)))
        .aggregate(m=_Max("channel_number"))["m"] or 0
    )
    park_base = _resolve_park_base(max_target, highest_in_group)
    logger.info(
        "[ranked_matchups] virtual_base=%d (highest_other=%s, setting=%r, "
        "remembered=%s), mode=%s, band_size=%d, max_target=%d, park_base=%d",
        virtual_base, highest_other,
        settings.get("virtual_channel_base", DEFAULT_VIRTUAL_CHANNEL_BASE),
        remembered_base,
        numbering_mode, band_size, max_target, park_base,
    )

    # Set by step 8 inside the transaction; stays None on a dry run so the
    # summary can tell "no profiles touched" apart from "nothing to say".
    profile_stats: Optional[Dict[str, Any]] = None

    with transaction.atomic():
        # Group and guide setup FIRST, inside this transaction: after apply's
        # last time check and after the full-band refusal above, and atomic
        # with everything below, so a stopped, refused or FAILED apply never
        # leaves a rename half done (our channel moved into the new group
        # beside a channel already on its number, or moved while its guide
        # stayed on the old source). Numbering above already read the
        # channels as this leaves them (_reserved_channel_numbers'
        # pending_groups, and highest_in_group).
        if not dry_run:
            setup = _commit_group_setup(
                group_name, target_group, foreign_owned_groups, foreign_epg_sources,
                _deletable_group_names,
            )
            if setup is None:
                # Nothing written in this transaction yet, so leaving it
                # commits nothing.
                msg = _fetching_source_message(group_name, before_any_write=False)
                logger.error("[ranked_matchups] %s", msg)
                return {"status": "error", "message": msg}
            target_group, epg_source = setup["target_group"], setup["epg_source"]
            migrated_from_old_group = setup["migrated"]
            deleted_old_groups = setup["deleted_groups"]
            deleted_old_sources = setup["deleted_sources"]

        # Persist the #217 re-key. Queryset .update(), not ch.save(): only the
        # tvg_id moves, and staying off save() keeps every Channel post_save
        # receiver out of it (see the epg_data signal trap further down). The
        # EPG follows on its own: step 4 get_or_creates EPGData under the new
        # marker and repoints the channel, and step 6 drops the old EPGData as
        # an orphan.
        for ch, old_marker, new_marker in marker_renames:
            if dry_run:
                logger.info("[ranked_matchups] [dry] would re-key channel id=%s %s -> %s",
                            ch.id, old_marker, new_marker)
                continue
            if Channel.objects.filter(pk=ch.pk, tvg_id=old_marker).update(tvg_id=new_marker):
                ch.tvg_id = new_marker
            else:
                # The row changed under us. Harmless: the next apply finds it
                # under whatever tvg_id it now has and re-keys it then.
                logger.warning("[ranked_matchups] re-key skipped for channel id=%s: "
                               "tvg_id is no longer %s", ch.id, old_marker)
        if marker_renames and not dry_run:
            logger.info("[ranked_matchups] re-keyed %d channel(s) to source-id markers (#217)",
                        len(marker_renames))

        # Phase 0: park existing virtual channels in a high temporary number
        # range so we can renumber based on cache order without two channels
        # ever sharing a number in the group (_PER_GROUP_NUMBER_NOTE). park_base is
        # guaranteed to be past every target number we're about to write.
        # Capture pre-park numbers so a channel we end up KEEPING (active
        # recording, #146) can be restored to its real number instead of being
        # stranded at a ~park_base value: only "seen" games get renumbered in
        # the loop below, so without this a kept stale channel would sit at the
        # parking number until the next cycle reaps it.
        prepark_numbers = {ch.id: ch.channel_number for ch in existing_virtuals.values()}
        if not dry_run and existing_virtuals:
            parked = list(existing_virtuals.values())
            for i, ch in enumerate(parked):
                ch.channel_number = float(park_base + i)
            # One UPDATE rather than N per-row saves (#136): on a large slate of
            # existing virtuals the park step shouldn't issue a query per channel.
            Channel.objects.bulk_update(parked, ["channel_number"])

        for g in games:
            # Per-game writes consume the plan resolved in the pre-pass above
            # (#136); the transaction holds no network I/O. `prep` is None for
            # games the pre-pass skipped (unmatched below the placeholder
            # threshold, or a bad start_time): keying off the same marker and
            # skipping here keeps the two passes in lockstep without re-running
            # resolution or double-counting. _build_marker_key is pure, so the
            # marker computed here equals the one the pre-pass stored under.
            marker = _build_marker_key(g)
            prep = prep_by_marker.get(marker)
            if prep is None:
                continue
            new_name = prep.new_name
            description = prep.description
            tagline = prep.tagline
            resolved_logo_id = prep.logo_id
            source_streams = prep.source_streams
            start_dt = prep.start_dt
            # Channel number for this game (keyed by marker, see
            # _assign_channel_numbers / #121). In KICKOFF mode this is always
            # present: that map and the pre-pass skip exactly the same
            # bad-start_time rows, so any marker with a plan also has a number.
            # In COMPACT mode a game left without a slot loses its plan before
            # seen_markers is filled (see the placeable filter above), so this
            # guard should never fire. It stays as a belt: publishing a channel with a
            # null channel_number truncates the whole Xtream Codes feed (see
            # _ARCHIVE_CHANNEL_NUMBER), which is far worse than dropping a game.
            target_chnum = chnum_by_marker.get(marker)
            if target_chnum is None:
                continue
            prog_start, prog_end = _live_window(g, start_dt)
            existing = existing_virtuals.get(marker)

            if existing:
                changed = False
                if existing.name != new_name:
                    existing.name = new_name
                    changed = True
                if existing.logo_id != resolved_logo_id:
                    existing.logo_id = resolved_logo_id
                    changed = True
                if existing.channel_number != target_chnum:
                    existing.channel_number = target_chnum
                    changed = True
                if changed and not dry_run:
                    existing.save(update_fields=["name", "logo", "channel_number"])
                if not dry_run:
                    # Compare by ORDERED list, not set: when our sort key
                    # changes (e.g. probe-aware quality re-ranks an existing
                    # set of streams) we need to rewrite the ChannelStream
                    # rows to flip their order, even if the membership is
                    # unchanged.
                    current_ordered = list(
                        ChannelStream.objects
                        .filter(channel=existing)
                        .order_by("order")
                        .values_list("stream_id", flat=True)
                    )
                    # DO NOT remove a stream link from a channel that is
                    # recording right now (except an excluded-group one, the
                    # rule #206 applies to a channel kept for its recording).
                    # A placeholder (no feed matched this time: the provider
                    # renamed the slot, an M3U refresh dropped the source's
                    # link) still clears the score threshold or plays a
                    # Recorded team, so it is written, and replacing its links
                    # with the empty pool cut the running capture (batch
                    # interaction review); a different non-empty pool can pull
                    # the stream it is capturing from just the same. While it
                    # records, the new pool's streams are ADDED after its
                    # current ones, and the next apply after the recording
                    # ends trims them.
                    if current_ordered and any(
                        recording_policy.is_in_progress(r)
                        for r in Recording.objects.filter(channel=existing)
                    ):
                        kept_links = [sid for sid in current_ordered if sid not in excluded_ids]
                        source_streams = kept_links + [
                            sid for sid in source_streams if sid not in kept_links
                        ]
                    if current_ordered != source_streams:
                        ChannelStream.objects.filter(channel=existing).delete()
                        for order, sid in enumerate(source_streams):
                            ChannelStream.objects.create(
                                channel=existing, stream_id=sid, order=order,
                            )
                vc = existing
                updated += 1
            else:
                if dry_run:
                    created += 1
                    vc = None
                else:
                    vc = Channel.objects.create(
                        name=new_name,
                        channel_number=target_chnum,
                        channel_group=target_group,
                        tvg_id=marker,
                        logo_id=resolved_logo_id,
                        auto_created=False,
                    )
                    for order, sid in enumerate(source_streams):
                        ChannelStream.objects.create(
                            channel=vc, stream_id=sid, order=order,
                        )
                    created += 1
            if vc is not None and not dry_run:
                written_numbers[marker] = target_chnum

            # Auto-record this game (#216). Outside the EPG block on purpose: a
            # recording is scheduled whether or not an EPG source exists.
            _autorecord_for_game(
                autorec, marker, vc, _format_matchup(g["home"], g["away"]),
                description, dry_run,
            )

            # 4. EPG: get-or-create EPGData + replace ProgramData. Two
            # programs per channel:
            #   (a) pre-game filler: now → kickoff-30min, "Up next: ..."
            #       so the EPG always shows the description even when
            #       looking days ahead of kickoff.
            #   (b) game window: kickoff-30min → kickoff+4h, full title.
            # Skip (a) if kickoff is imminent (<5 min lead time) or past.
            if not dry_run and epg_source is not None and vc is not None:
                epg_data, _ = EPGData.objects.get_or_create(
                    epg_source=epg_source,
                    tvg_id=marker,
                    defaults={"name": new_name},
                )
                if epg_data.name != new_name:
                    epg_data.name = new_name
                    epg_data.save(update_fields=["name"])
                if vc.epg_data_id != epg_data.id:
                    # DO NOT use vc.save(update_fields=["epg_data"]):
                    # apps/channels/signals.py post_save fires
                    # parse_programs_for_tvg_id which unconditionally deletes
                    # ProgramData for the tvg_id (apps/epg/tasks.py:1308) before
                    # attempting an EPG-source refetch. Our EPGSource has no
                    # URL/file (we write programs directly), so the refetch
                    # fails and the rows stay deleted until the next plugin
                    # tick: wiping the EPG grid for 0–3 minutes per new
                    # channel attach. .update() bypasses the post_save signal,
                    # mirroring the pattern at apps/channels/signals.py:60.
                    Channel.objects.filter(pk=vc.pk).update(epg_data_id=epg_data.id)
                    vc.epg_data_id = epg_data.id  # keep in-memory mirror in sync
                ProgramData.objects.filter(epg=epg_data).delete()

                # Read the 🔴 back from the channel's real Recording rows, after
                # the auto-record write above (#216).
                rec_dot = _autorecord_dot(vc.id, prog_start, prog_end)
                live_description = description
                if rec_dot:
                    _planned = autorec.plan.planned.get(marker)
                    _handoff = autorec.plan.handoffs.get(marker)
                    live_description = (
                        recording_policy.description_line(
                            _planned[2] if _planned else None, autorec.plan.slots,
                            until=(_handoff[1].astimezone(apply_tz).strftime("%-I:%M %p")
                                   if _handoff else None),
                            taker=(autorec.names.get(_handoff[0]) if _handoff else None),
                        )
                        + " " + description
                    )

                now = datetime.now(timezone.utc)
                pregame_lead = (prog_start - now).total_seconds()
                # ProgramData title shape mirrors how real broadcast EPGs
                # render: "Upcoming: Home vs Away, Fri 7:30 PM EDT" pregame,
                # "Home vs Away ᴸᶦᵛᵉ" during the window, "Past: Home vs Away"
                # after the game ends until the next refresh. The matchup
                # string deliberately drops the ★ score prefix the channel
                # name carries: the EPG entry should read like a program,
                # not a debug breadcrumb.
                matchup = _format_matchup(g["home"], g["away"])
                kickoff_local = g.get("kickoff_local", "")
                upnext_title = _build_program_title("upcoming", matchup, kickoff_local, recording=rec_dot)
                live_title = _build_program_title("live", matchup, kickoff_local, recording=rec_dot)
                past_title = _build_program_title("past", matchup, kickoff_local)
                # Reaping OFF means nothing deletes this channel, so there is
                # no deadline to clamp to and the row must run to the next
                # refresh as it always did. _reap_settings returns 0 there, and
                # _game_reap_at_utc(g, 0) is game-END, not None: passing it
                # through would collapse the past row to zero width and leave
                # the DEFAULT configuration with no guide after the whistle.
                _remove_after = _reap_settings(settings)
                past_end = _compute_past_slot_end(
                    prog_end, settings,
                    reap_at=(_game_reap_at_utc(g, _remove_after) if _remove_after > 0 else None),
                )
                # Sub-title is the condensed informative one-liner: tagline,
                # matchday, toss-up.
                subtitle = _build_subtitle(g, tagline)
                if pregame_lead > 5 * 60:  # ≥ 5 min until kickoff window
                    ProgramData.objects.create(
                        epg=epg_data,
                        start_time=now,
                        end_time=prog_start,
                        title=upnext_title,
                        sub_title=subtitle,
                        description=live_description,
                        tvg_id=marker,
                    )
                ProgramData.objects.create(
                    epg=epg_data,
                    start_time=prog_start,
                    end_time=prog_end,
                    title=live_title,
                    sub_title=subtitle,
                    description=live_description,
                    tvg_id=marker,
                    # The row this channel was published from, so a refresh
                    # that lost cache.json can still hold it (#264). On the
                    # LIVE entry because it is the one every channel gets.
                    custom_properties=_published_row_stamp(g),
                )
                # Past slot: bridges the final whistle to the apply that drops
                # the channel, so the guide doesn't go blank in between. Its end
                # is the earlier of the next scheduled refresh (12h fallback
                # when auto-refresh is off) and the reap deadline, because a
                # game-NAMED row outliving its channel is read as belonging to
                # whatever game takes that number next (#204).
                #
                # Write NOTHING when that window is empty. _compute_past_slot_end
                # floors at prog_end, so equality means "the channel is gone by
                # the time the whistle blows" and the row would be zero-width.
                # Dispatcharr does not reject one: it is simply never current,
                # and the XMLTV writer serialises it verbatim for clients to
                # trip over.
                if past_end > prog_end:
                    ProgramData.objects.create(
                        epg=epg_data,
                        start_time=prog_end,
                        end_time=past_end,
                        title=past_title,
                        sub_title=subtitle,
                        description=description,
                        tvg_id=marker,
                    )

        # 5. Reap stale virtual channels (not seen this refresh), preserving any
        # DVR recordings first (#146). Recording.channel is on_delete=CASCADE, so
        # a bare Channel.delete() would take the user's recordings with it. We
        # re-home completed recordings onto a persistent archive channel and skip
        # reaping any channel whose recording is still active (it reconciles next
        # cycle once the recording finishes).
        stale = _unwritten_channels(existing_virtuals, seen_markers)
        if stale and not dry_run:
            now_reap = datetime.now(timezone.utc)
            stale_ids_all = [c.id for c in stale]
            # Row locks first: a recording made on a stale channel between
            # this read and the delete below would go with it (CASCADE). On
            # Postgres its foreign-key check waits on these locks.
            list(Channel.objects.select_for_update().filter(id__in=stale_ids_all)
                 .values_list("pk", flat=True))
            recs_by_channel: Dict[int, list] = {}
            for r in Recording.objects.filter(channel_id__in=stale_ids_all):
                recs_by_channel.setdefault(r.channel_id, []).append(r)
            # `kept_stale` is every stale channel left in place this run: for
            # an active recording (#146), or by its guide while the cache cannot
            # vouch for the slate (#264, guide_kept_ids).
            reapable, kept_stale, rehome_rec_ids = _partition_stale_for_recordings(
                stale, recs_by_channel, now_reap, archive_enabled, guide_kept_ids,
            )
            if rehome_rec_ids:
                archive_ch = _ensure_archive_channel(recordings_group_name, group_name)
                # .update() on the Recording queryset: re-point the FK without
                # invoking per-row save hooks. Recording carries no destructive
                # post_save signal (unlike Channel.epg_data), so this is a plain
                # bulk re-home.
                rehomed_recordings = Recording.objects.filter(
                    id__in=rehome_rec_ids,
                ).update(channel_id=archive_ch.id)
                logger.info(
                    "[ranked_matchups] re-homed %d recording(s) to archive %r before reaping",
                    rehomed_recordings, recordings_group_name,
                )
            reap_ids = [c.id for c in reapable]
            reap_markers = [c.tvg_id for c in reapable]
            if reap_ids:
                ChannelStream.objects.filter(channel_id__in=reap_ids).delete()
                Channel.objects.filter(id__in=reap_ids).delete()
                if epg_source is not None:
                    EPGData.objects.filter(
                        epg_source=epg_source, tvg_id__in=reap_markers,
                    ).delete()
            # #206: a channel KEPT (for an active recording, or by its guide, #264)
            # never goes through the write loop, so its ChannelStream rows are
            # whatever the last apply left. If the user has since excluded one
            # of those streams' groups, it would stay attached indefinitely and
            # quietly contradict "excluded streams are never attached". Strip
            # it here.
            #
            # Membership only, never the Channel and never the Recording: the
            # channel is being kept ON PURPOSE so an in-flight recording keeps
            # its target (#146). A recording already writing from an excluded
            # stream is left to finish; the point is that nothing STARTS from
            # one after the user excluded it.
            if kept_stale and excluded_ids:
                stripped = ChannelStream.objects.filter(
                    channel_id__in=[c.id for c in kept_stale],
                    stream_id__in=excluded_ids,
                ).delete()[0]
                if stripped:
                    policy_dropped_stream_ids |= set(excluded_ids)
                    logger.info(
                        "[ranked_matchups] stripped %d excluded-group stream "
                        "link(s) from %d kept channel(s)",
                        stripped, len(kept_stale),
                    )

            # Restore kept channels (recording, or guide) to their pre-park number,
            # or, when another channel has it now, to the first number above it
            # that is free. DO NOT leave a kept channel on its parking number:
            # parking is only clear of our own group, so a channel in ANOTHER
            # group could publish the same number, and the guide keys on the
            # bare number everywhere (#117, #202): the kept channel's guide then
            # bound to the wrong programme (batch interaction review). One rule:
            # free means no channel in the group carries it raw and no channel
            # anywhere else publishes it (_reserved_channel_numbers, effective).
            if kept_stale:
                # Raw numbers channels in the group REALLY carry now, read back
                # rather than planned. DO NOT use only the numbers this run
                # wrote: after a rename the group can already
                # hold a channel that is not ours (one the user filed there by
                # hand) on a kept channel's old number, and the rename's
                # queryset .update() moved the kept channel in beside it with
                # nothing refusing the clash (1.34.0 batch review). And DO NOT
                # use chnum_by_marker: it is the plan, not what the group's
                # channels carry, and only what they carry can collide.
                kept_ids = [ch.id for ch in kept_stale]
                taken_now = set(
                    Channel.objects.filter(channel_group=target_group)
                    .exclude(id__in=kept_ids)
                    .values_list("channel_number", flat=True)
                )
                # Two passes: every kept channel whose old number is free gets it
                # back FIRST, so one that has to move never takes another kept
                # channel's old number and pushes that one along too.
                origs = {ch.id: prepark_numbers.get(ch.id) for ch in kept_stale}

                def _free(number, blocked) -> bool:
                    # Reservations are floored (_reserved_channel_numbers), so a
                    # fractional number is free only if its floor is too.
                    return number not in blocked and int(number) not in blocked

                restore, moving = [], []
                for ch in kept_stale:
                    orig = origs[ch.id]
                    if orig is not None and _free(
                            orig, taken_now | _reserved_channel_numbers(target_group, int(orig))):
                        ch.channel_number = orig
                        restore.append(ch)
                        taken_now.add(orig)  # two kept channels, one old number
                    else:
                        moving.append(ch)
                held_origs = {n for n in origs.values() if n is not None}
                for ch in moving:
                    orig = origs[ch.id]
                    # No old number (cleared by hand): from the floor, as a
                    # fresh game would be.
                    start = int(orig) if orig is not None else int(virtual_base)
                    blocked = (taken_now | held_origs
                               | _reserved_channel_numbers(target_group, start))
                    ch.channel_number = float(_first_free_number(blocked, start))
                    restore.append(ch)
                    taken_now.add(ch.channel_number)
                if restore:
                    Channel.objects.bulk_update(restore, ["channel_number"])
                # A kept channel back on the number it was numbered for is
                # still published under it, so its entry in the kickoff record
                # (#278) is carried over, whatever floor it names: if its game
                # returns to the slate under that floor, it keeps the number.
                # One left parked has no entry to carry.
                # One that had to move is recorded at its NEW number (same
                # offset and floor): it was not numbered there, but holding it
                # spares the recording channel a second move when its game
                # returns (batch interaction review).
                kept_id_set = {ch.id for ch in kept_stale}
                moved_ids = {ch.id for ch in moving}
                renamed = {new: legacy for _ch, legacy, new in marker_renames}
                for kept_marker, kept_ch in existing_virtuals.items():
                    entry = remembered_record.get(renamed.get(kept_marker, kept_marker))
                    if kept_ch.id not in kept_id_set or not entry:
                        continue
                    if kept_ch.id in moved_ids:
                        kept_numbered[kept_marker] = (entry[0], int(kept_ch.channel_number), entry[2])
                    elif entry[1] == kept_ch.channel_number:
                        kept_numbered[kept_marker] = entry
            deleted_stale = len(reap_ids)
            kept_stale_n = len(kept_stale)
            kept_by_guide_n = sum(1 for c in kept_stale if c.id in guide_kept_ids)
            if kept_by_guide_n:
                logger.warning(
                    "[ranked_matchups] apply: kept %d channel(s) the slate omits "
                    "because their guide has not run out and the cache cannot "
                    "vouch for the slate (#264)", kept_by_guide_n,
                )
        elif stale and dry_run:
            # The same keep policy as the real reap above, read-only, so a
            # rehearsal reports what a real run would delete (#170: a dry run
            # that overstates its deletions is as misleading as a silent one).
            # DO NOT count every stale channel: after an upgrade lost
            # cache.json, that reported deleting the live channels a real run
            # keeps by their guide (#264), and channels kept for a recording
            # (#146) were overcounted the same way. A recording auto-record
            # would cancel above is left out, as the real reap never sees it.
            dry_recs: Dict[int, list] = {}
            for r in Recording.objects.filter(channel_id__in=[c.id for c in stale]).exclude(
                    id__in=autorec.cancelled_ids):
                dry_recs.setdefault(r.channel_id, []).append(r)
            dry_reapable, dry_kept, dry_rehome = _partition_stale_for_recordings(
                stale, dry_recs, datetime.now(timezone.utc), archive_enabled, guide_kept_ids,
            )
            deleted_stale = len(dry_reapable)
            rehomed_recordings = len(dry_rehome)
            kept_stale_n = len(dry_kept)
            kept_by_guide_n = sum(1 for c in dry_kept if c.id in guide_kept_ids)

        # 6. Defensive: clean up orphan EPGData entries on our source whose
        # tvg_id has no corresponding virtual channel (left over from earlier
        # runs / migrations).
        orphan_epg_deleted = 0
        if not dry_run and epg_source is not None:
            live_owned = Channel.objects.filter(
                _owned_tvg_id_q(), channel_group=target_group,
            )
            kept_markers = seen_markers | {ch.tvg_id for ch in live_owned}
            # Also keep any EPGData a surviving channel still POINTS at. The
            # tvg_id test alone is not enough since #217: a channel re-keyed
            # this run but skipped by the write loop (kept for an active
            # recording, unmatched, no compact slot) still carries its EPGData
            # under the OLD marker, and deleting it would blank the guide
            # mid-recording. The next apply that writes the game repoints the
            # channel and this rule then lets the old row go.
            attached_ids = {
                i for i in live_owned.values_list("epg_data_id", flat=True) if i is not None
            }
            orphans = EPGData.objects.filter(
                _owned_tvg_id_q(), epg_source=epg_source,
            ).exclude(tvg_id__in=kept_markers).exclude(id__in=attached_ids)
            orphan_epg_deleted, _ = orphans.delete()

        # 7. Archive hygiene (#146): the recordings group/channel exists only
        # while it holds recordings. Drop the archive channel and its group once
        # empty (e.g. after the user deletes the last preserved recording).
        if not dry_run and archive_enabled:
            _cleanup_empty_archive(recordings_group_name, group_name)

        # 8. Channel Profile membership (#172). LAST inside the transaction, and
        # deliberately so: it reads the set of channels we own, which is only
        # final after the creates in step 5 and the reaps in step 5b. Pure DB
        # work, so it does not violate the no-network-in-transaction rule (#136).
        # Runs on a dry run TOO (reads only, writes nothing) so the rehearsal
        # reports the profile change it would make.
        profile_stats = _sync_profile_memberships(settings, dry_run=dry_run)

    # The channel and ProgramData writes above have now COMMITTED, which is the
    # only point at which dropping the cached XMLTV is correct: invalidating
    # inside the transaction would let a concurrent /output/epg rebuild from
    # pre-commit state and re-populate the cache with exactly what we are trying
    # to evict. Covers reap too, since reap delegates all deletion to this
    # function (see _action_reap). #201.
    if not dry_run:
        _invalidate_epg_output_cache()

    # Remember the kickoff floor (#219), and what each channel was numbered for
    # (#278), only now that the channels carrying them have COMMITTED. Saving
    # before the transaction would let a failed apply leave a floor on disk that
    # no published channel uses, and the next auto apply would renumber every
    # game onto it. The record is rebuilt from what this run WROTE (plus kept
    # channels still on their number), so a game no longer published drops out.
    offsets = dict(_kickoff_offsets(games, apply_tz, numbering_leaders))
    kickoff_record = {
        m: (offsets[m], n, virtual_base) for m, n in written_numbers.items() if m in offsets
    }
    kickoff_record.update(kept_numbered)
    if (
        not dry_run
        and numbering_mode == NUMBERING_MODE_KICKOFF
        and (virtual_base, kickoff_record) != (remembered_base, remembered_record)
    ):
        _save_numbering_state(virtual_base, kickoff_record)

    # The markers whose cached descriptions, logo URLs and logo files stay:
    # every game the pre-pass decided on (a game left without a compact slot
    # is published by a later apply, and its fetches should not be paid twice)
    # and every channel of ours still in the group. DO NOT use seen_markers
    # alone: a channel kept for its recording or by its guide is not seen, and
    # sweeping its logo file left the live channel pointing at a deleted image
    # for the rest of the recording (#288 review).
    live_markers = set(decided_markers)
    # Logo files ANY channel still points at are kept by NAME too: a channel
    # of ours re-keyed (#217) and kept rather than rewritten shows the file
    # named after its old marker, and a user may have given one of their own
    # channels a matchup logo.
    referenced_logo_files: frozenset = frozenset()
    if not dry_run and target_group is not None and (llm_enabled or matchup_logos_enabled):
        live_markers |= set(
            Channel.objects.filter(_owned_tvg_id_q(), channel_group=target_group)
            .values_list("tvg_id", flat=True)
        )
    if matchup_logos_enabled and not dry_run and target_group is not None:
        # Every Logo row Dispatcharr still shows (a channel's, a user's
        # override, a DVR recording's poster) keeps its file:
        # referenced_logo_ids is the one authority, shared with
        # delete_orphan_logo_rows below.
        referenced_logo_files = matchup_logos.referenced_logo_filenames(logo_dir)

    # Persist the LLM-description cache, pruned to live_markers so the file
    # stays bounded. Saved outside the atomic block: the sidecar JSON file is
    # independent of the DB.
    if llm_enabled and not dry_run:
        pruned = llm_descriptions.prune_cache(llm_cache, live_markers)
        llm_descriptions.write_cache(LLM_DESCRIPTIONS_CACHE_PATH, pruned)

    # Persist the SportsDB thumb-URL cache and sweep stale matchup logo files
    # from the watched logo directory. Both prune to live_markers so disk usage doesn't grow
    # unbounded across many refresh cycles. Then delete our Logo rows whose
    # file is gone and that nothing points at: a row left behind makes every
    # request for it (Jellyfin re-asks hourly for a channel it has not dropped
    # yet) log an ERROR in Dispatcharr instead of a plain 404 (JAKE-1673).
    # DO NOT replace this with Dispatcharr's cleanup_unused_logos endpoint: it
    # deletes EVERY logo no channel uses, the user's and the M3U's included.
    stale_logo_files_swept = 0
    stale_logo_rows_deleted = 0
    if matchup_logos_enabled and not dry_run and thumb_cache is not None:
        thumb_cache.prune(live_markers)
        thumb_cache.save()
        if gamethumbs_cache is not None:
            gamethumbs_cache.prune(live_markers)
            gamethumbs_cache.save()
        # Sweeps BOTH providers' files: sweep_stale_logo_files derives its live
        # set from every extension marker_to_filename can write.
        stale_logo_files_swept = matchup_logos.sweep_stale_logo_files(
            live_markers, logo_dir, keep_filenames=referenced_logo_files,
        )
        stale_logo_rows_deleted = matchup_logos.delete_orphan_logo_rows(logo_dir)

    prefix = "[dry] " if dry_run else ""
    rename_msg = ""
    if migrated_from_old_group or deleted_old_groups or deleted_old_sources:
        rename_msg = (
            f" Migrated from old target: {migrated_from_old_group} channel(s) "
            f"moved (same Channel.id) from {deleted_old_groups} old group(s), "
            f"{deleted_old_sources} old EPGSource(s) deleted."
        )
    # `placeholders` is a *subset* of (created + updated): placeholder games
    # go through the same upsert path as matched ones, so they're already
    # counted there. Report as "(placeholders=N included)" to avoid the
    # "10 created + 3 placeholders == 13?" misread.
    llm_msg = ""
    if llm_wanted:
        llm_msg = (
            f" LLM descriptions: {llm_used} written, {llm_failed} "
            + ("fell back to the built-in text." if description_template is None
               else "left {llm} blank.")
        )
    # Only worth a line when the user narrowed the setting or fat-fingered a
    # name; the default (all profiles, nothing to choose) says nothing. The
    # toast clips, so an unknown name reports the count and the first few names
    # rather than echoing a long list back.
    profile_msg = _profile_summary(profile_stats)
    logo_msg = ""
    if matchup_logos_enabled and not dry_run:
        # Kept to one line and shortened when the game-thumbs tier added a
        # fourth number: this lands in a toast that clips, so the per-tier
        # counts are abbreviated rather than spelled out.
        logo_msg = (
            f" Matchup logos: {matchup_logos_used} SportsDB"
            f" + {matchup_logos_gamethumbs} game-thumbs, "
            f"{matchup_logos_badge} league badge, "
            f"{matchup_logos_fallback} source-channel, "
            f"{stale_logo_files_swept} stale swept"
            f" ({stale_logo_rows_deleted} rows)."
        )
    # Never let the different-matchup gate (#162) drop streams silently: a gate
    # that starts eating real feeds has to be visible somewhere. Logged always,
    # and added to the toast only when it fired, since the toast clips.
    foreign_msg = ""
    if foreign_streams_dropped:
        logger.info(
            "[ranked_matchups] apply: dropped %d stream(s) naming a different "
            "matchup from whole-channel matches",
            foreign_streams_dropped,
        )
        foreign_msg = f" Other-matchup streams skipped: {foreign_streams_dropped}."
    if policy_dropped_stream_ids:
        foreign_msg += (
            f" Excluded-group streams skipped: {len(policy_dropped_stream_ids)}."
        )
    # The bench is still known: its recording state is kept like the games'
    # (#291 review), or a benched game's deletion record aged out.
    autorec_msg = _autorecord_finish(autorec, games + bench, dry_run)
    rec_msg = ""
    if rehomed_recordings or kept_stale_n > kept_by_guide_n:
        rec_msg = (
            f" Recordings: {rehomed_recordings} re-homed to {recordings_group_name!r}, "
            f"{kept_stale_n - kept_by_guide_n} channel(s) kept (active recording)."
        )
    if kept_by_guide_n:
        rec_msg += f" Kept until their guide ends (not in the cache): {kept_by_guide_n}."
    msg = (
        f"{prefix}Group {group_name!r}: created={created}, updated={updated} "
        f"(placeholders={placeholder_channels_created} included), "
        f"stale_deleted={deleted_stale}, "
        f"orphan_epg_deleted={orphan_epg_deleted if 'orphan_epg_deleted' in locals() else 0}, "
        f"unmatched_skipped={skipped_unmatched}.{rename_msg}{rec_msg}{autorec_msg}{llm_msg}{logo_msg}{foreign_msg}"
        f"{profile_msg} "
        f"WHY descriptions written to EPG source."
    )
    if not games:
        # Otherwise the toast reads like a normal run that happened to delete
        # everything, with no hint of why the group just emptied (#241).
        msg = f"No games to air (the cache is empty). {msg}"
    # The "[dry] " prefix alone reads as a label, not as "and therefore your
    # channels do not exist"; state the consequence and the fix (#170).
    msg = _dry_run_report(msg, dry_run)
    if desc_tmpl_problem:
        msg = f"WARNING: {desc_tmpl_problem}\n\n{msg}"
    if tmpl_problem:
        # Lead with it: the channel names the user is about to look at are NOT
        # the ones they configured, and that is the most important thing in
        # this message (#126).
        msg = f"WARNING: {tmpl_problem}\n\n{msg}"
    result = {"status": "ok", "message": msg}
    # The DB now matches this slate, so it can vouch for an empty one built on
    # it (#241, see _vouch_published_slate). Only for a real run that left
    # nothing behind: a dry run deleted nothing, and a stale channel kept for
    # its active recording, or kept by its guide (#264), is on air
    # without being in the slate (it may be a live game whose source was
    # failing when the cache was lost).
    # `slate_vouched` tells the reaper, which rewrites the cache after this
    # returns and would otherwise drop the stamp.
    if (not dry_run and not kept_stale_n and not _cache_vouched(cache)
            and _vouch_published_slate(cache)):
        result["slate_vouched"] = True
    return result


# ---------- auto pipeline ----------

def _action_rematch(settings: Dict[str, Any]) -> Dict[str, Any]:
    """Re-match the scored slate without fetching or scoring, then apply (#327).

    The parent holds the run lock. An optional rematch_channel_id restricts
    matching to one owned channel; apply still sees the complete slate so it
    cannot reap other channels. Partial matching never advances the global
    snapshot timestamp, which would hide other games' stale matches.
    """
    from .matcher import match_games_to_channels
    cache = _read_cache()
    if not _cache_has_slate(cache):
        return {"status": "error", "message": "No scored slate available for matching recovery."}
    rows = list(cache.get("games") or []) + list(cache.get("bench") or [])
    channel_id = settings.get("rematch_channel_id")
    if channel_id is not None:
        from apps.channels.models import Channel
        marker = Channel.objects.filter(pk=channel_id, tvg_id__startswith=TVG_ID_PREFIX).values_list("tvg_id", flat=True).first()
        rows = [r for r in rows if marker and _build_marker_key(r) == marker]
        if not rows:
            return {"status": "error", "message": "That channel has no cached matchup."}
    matched_at = datetime.now(timezone.utc).isoformat()
    lookup = _build_epg_lookup(
        local_tz=_resolve_tz(settings.get("local_timezone", "UTC")),
        excluded_stream_ids=_streams_in_groups(_group_policy(settings)[1]),
    )
    matches = match_games_to_channels(
        [(_gamerow_from_row(r), None, None) for r in rows], lookup,
        _resolve_key(settings, "anthropic_api_key", ANTHROPIC_KEY_PATH),
        settings.get("model", "claude-haiku-4-5"),
        widen=bool(settings.get(_WIDEN_STREAM_POOL_SETTING, False)),
    )
    for row, match in zip(rows, matches):
        row.update(_match_fields(match))
        row["matched_at"] = matched_at
    if channel_id is None:
        cache["matched_at"] = matched_at
    # Keep refreshed_at and all score/hold/bench fields: only matching changed.
    _write_cache(cache)
    tasks._update_inflight_phase("apply (matching recovery)")
    result = _action_apply(settings)
    logger.info("[ranked_matchups] rematch: %d cached games, apply status=%s", len(rows), result.get("status"))
    return {**result, "message": f"Re-matched {len(rows)} cached games. {result.get('message', '')}"}


def _action_rematch_async(settings: Dict[str, Any]) -> Dict[str, Any]:
    task_id = tasks.run_rematch_background(settings)
    return {"status": "queued", "task_id": task_id, "message": f"Match cached games + apply queued (task {task_id})."}


def _action_auto_pipeline_sync(settings: Dict[str, Any]) -> Dict[str, Any]:
    """Synchronous auto_pipeline body (refresh then apply).

    DO NOT call this inline in a uwsgi worker (neither from the HTTP
    `Plugin.run` dispatch NOR from the scheduler loop). The refresh step
    runs a pure-Python Monte Carlo that holds the GIL, and uwsgi runs
    under gevent on 0.26.0, so running it in-worker freezes the hub and
    hangs login + live streams (prod outage 2026-06-10). It is meant to
    execute inside `_pipeline_runner.py` (a subprocess with no gevent
    patch). Both entry points reach it the same way -- via
    `tasks.run_pipeline_subprocess("auto_pipeline", settings)`:
      - HTTP `Plugin.run("auto_pipeline")` -> `_action_auto_pipeline_async`
        -> daemon thread -> run_pipeline_subprocess (returns a queued
        envelope immediately so the browser doesn't time out, #84).
      - `_scheduler_loop` -> run_pipeline_subprocess.

    The CALLER (the daemon thread / scheduler, in the worker process) owns
    the inflight Redis key and the scheduler lock around the subprocess.
    This body only transitions the inflight phase between refresh and
    apply so both entry points get the same fine-grained show_status
    progress -- the child writes that phase update to the same Redis key."""
    r1 = _action_refresh(settings)
    if r1.get("status") != "ok":
        return r1
    tasks._update_inflight_phase("apply")
    # Marks the phase boundary in the log, so a run that stalls in apply is
    # not reported as stalled at refresh's last line (#227).
    logger.info("[ranked_matchups] apply: starting")
    r2 = _action_apply(settings)
    out = {
        "status": r2.get("status", "ok"),
        "message": f"refresh: {r1.get('message')} | apply: {r2.get('message')}",
    }
    if r1.get("warnings"):
        out["warnings"] = r1["warnings"]
    if r2.get(tasks.APPLY_STOPPED_FOR_TIME):
        out[tasks.APPLY_STOPPED_FOR_TIME] = True  # the parent re-applies in a fresh child
    return out


def _action_auto_pipeline_async(settings: Dict[str, Any]) -> Dict[str, Any]:
    """HTTP-facing auto_pipeline. Spawns a daemon thread to run
    refresh + apply in the background and returns immediately with
    `{status: queued, task_id}`. The UI polls show_status to learn
    when cache.json mtime advances and apply completes."""
    task_id = tasks.run_auto_pipeline_background(settings)
    return {
        "status": "queued",
        "task_id": task_id,
        "message": (
            f"Auto pipeline queued (task {task_id}). "
            f"Run 'Show current state' to watch progress; "
            f"refresh + apply runs in the background."
        ),
    }


def _action_refresh_async(settings: Dict[str, Any]) -> Dict[str, Any]:
    """HTTP-facing refresh. Spawns a daemon thread and returns
    immediately. A refresh takes minutes on a full slate, far past the
    ~30s browser fetch timeout, so it must not run inside the request."""
    task_id = tasks.run_refresh_background(settings)
    return {
        "status": "queued",
        "task_id": task_id,
        "message": (
            f"Refresh queued (task {task_id}). "
            f"Run 'Show current state' to watch progress; "
            f"cache.json mtime advances when complete."
        ),
    }


def _action_apply_locked(settings: Dict[str, Any]) -> Dict[str, Any]:
    """HTTP-facing apply: takes the cross-worker lock, then applies OUT OF PROCESS.

    Apply is the DESTRUCTIVE half of the plugin (it deletes Channels and
    ProgramData and renumbers the guide), and unlike refresh/auto_pipeline it
    used to run with no mutex at all. A user clicking Apply while the scheduler
    was mid-auto_pipeline therefore raced it directly, with no TTL overrun
    needed: two runs deleting and recreating the same channels can drop rows the
    other just wrote. See #155.

    The body runs in the pipeline subprocess (#142). Standalone apply was the
    last plugin action doing heavy DB work inside the gevent uwsgi worker, and
    a warm-container refresh-then-apply still wedged a worker after the
    transaction-shape fix (#137) and the scheduler connection leak (#140) were
    both in: a 0.55s apply produced a 20s login timeout. Rather than keep
    hunting the exact non-yielding call with tools that cannot see greenlets,
    the surface is gone.

    This stays SYNCHRONOUS on purpose, unlike refresh / auto_pipeline, which
    return a queued envelope. `run_pipeline_subprocess` blocks the calling
    greenlet on `subprocess.run`, and under the gevent monkey-patch that wait is
    cooperative, so the hub keeps serving requests while the child works. Apply
    is seconds, not minutes, so it stays inside the browser fetch timeout that
    forced refresh async (#84) and the user keeps getting the real apply summary
    in the toast instead of "queued".

    DO NOT point the manifest "apply" action back at _action_apply. The bare
    function stays lock-free ON PURPOSE so both _action_auto_pipeline_sync and
    the ACTION_APPLY child can call it while the PARENT holds the lock; the
    token is a parent-process global, so acquiring again in the child would fail
    and silently skip the work.
    """
    token = _try_acquire_scheduler_lock("apply", "apply")
    if not token:
        return {
            "status": "busy",
            "message": (
                f"Nothing was changed: {_run_lock_unavailable_reason()}. "
                "Try again shortly."
            ),
        }
    try:
        return tasks.run_pipeline_subprocess(tasks.ACTION_APPLY, settings)
    finally:
        _release_scheduler_lock(token)


# ---------- preview / test naming convention ----------

def _action_preview_names(settings: Dict[str, Any]) -> Dict[str, Any]:
    """Render the name and description templates against canned sample games
    so a user can eyeball the layout before applying (issues #100, #317).

    On an empty or invalid template it previews the DEFAULT (clearly labeled)
    and lists the validation problems, so a broken template is caught here and
    never reaches the channel list or the guide.

    The result is a toast that grows upward with no scrollback, so the message
    stays short and the verdict is the LAST line. The variable catalogue lives
    in each template field's help text, not here.
    """
    from . import naming

    tz = _resolve_tz(settings.get("local_timezone", "UTC"))
    # Shared resolvers (#126), so this action and apply can never disagree
    # about whether a template is usable.
    template, errors, using_default = naming.resolve_template(
        settings.get("name_template")
    )
    desc_template, desc_errors = naming.resolve_description_template(
        settings.get("description_template")
    )
    # The same two gates apply uses: the toggle, and a key it can resolve.
    llm_toggle = bool(settings.get("llm_descriptions_enabled", False))
    llm_on = llm_toggle and bool(_resolve_key(settings, "anthropic_api_key", ANTHROPIC_KEY_PATH))

    _, rendered = naming.preview_lines(template, tz=tz)

    lines: List[str] = [f"Channel names ({'DEFAULT template' if using_default else 'your template'}):"]
    lines += [f"  {name}" for _label, name in rendered]
    if desc_template is None:
        lines.append(
            "Description: Claude's preview (built-in text if a call fails)." if llm_on
            else "Description: the built-in one (why it ranked, standings, source)."
        )
    else:
        lines.append("Description (your template), first game:")
        lines.append(f"  {naming.preview_description(desc_template, llm_on, tz=tz)}")

    # Notes first, errors last: the last line is the one the toast always shows.
    verdict: List[str] = []
    if desc_template is not None and not llm_on and naming.description_needs_llm(desc_template):
        verdict.append(
            "{llm} stays blank until 'LLM-rewritten EPG descriptions' is on." if not llm_toggle
            else "{llm} stays blank: LLM descriptions are on but no Anthropic API key is set."
        )
    elif desc_template is None and llm_toggle and not llm_on:
        verdict.append("LLM descriptions are on but no Anthropic API key is set; built-in text is used.")
    if errors:
        verdict.append(f"Name template problems, DEFAULT shown: {'; '.join(errors)}")
    if desc_errors:
        verdict.append(f"Description template problems, built-in used: {'; '.join(desc_errors)}")
    lines.append("")
    lines += verdict or ["Templates OK."]
    return {"status": "error" if (errors or desc_errors) else "ok", "message": "\n".join(lines)}


# ---------- show status ----------

# How a failed source is recorded in a refresh's per-source summary. One
# constant for the writer (_source_error_entry) and the reader
# (_slate_problems), so the warning cannot silently stop matching if the
# summary wording changes. The summary is persisted in cache.json.
_SOURCE_ERROR_MARK = ": error ("


def _require_seasons(src: Any) -> None:
    """RAISE `SeasonUnavailable` when `src`'s own points-based season, or a
    regular season its playoff strengths were seeded from
    (`strength_sources`, `_seeded_from`), could not be fetched whole (#289).

    `_action_refresh` calls this right after a source's `fetch_upcoming`, in
    the same `try`, so a failed season takes the path a failed rank feed
    takes (#283): the label is an outage, the games it published last time
    are held with the scores they had, and the summary says `<label>: error`.
    The season is read once per source and cached for scoring, so this costs
    no extra request; a seeding season was read when the sources were built.
    """
    for s in (src, *getattr(src, "strength_sources", ())):
        require = getattr(s, "require_season", None)
        if callable(require):
            require()


def _season_fallback_entries(sources: List[Any], game_sources: List[Any]) -> List[str]:
    """Summary entries for the points-based seasons this refresh simulated
    from their last COMPLETE read (#289 follow-up, `sources/_season_store`):
    "<label> season (using the last complete read from <time>)", one per
    label (MLS East and West share "MLS"). Informational, not an error: the
    games were scored, on stakes a little old. A failed season with no kept
    read never reaches here; `_require_seasons` made its label an outage.

    Reported for a source whose games were scored, or whose read seeded a
    scored playoff or bracket source (`strength_sources`); a league with
    nothing on the slate used nothing.
    """
    affected = {id(s) for s in game_sources}
    for s in game_sources:
        affected.update(id(r) for r in getattr(s, "strength_sources", ()))
    by_label: Dict[str, List[str]] = {}
    for src in sources:
        fallback = getattr(src, "season_fallback", None)
        read_at = fallback() if callable(fallback) and id(src) in affected else None
        if read_at is None:
            continue
        when = read_at.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%MZ")
        reads = by_label.setdefault(src.sport_label, [])
        if when not in reads:
            reads.append(when)
    return [f"{label} season (using the last complete read from {', '.join(reads)})"
            for label, reads in by_label.items()]


def _seeded_from(regulars: List[Any], *seeded: Any) -> None:
    """Record on each playoff / bracket source in `seeded` the regular-season
    sources its team strengths came from, so a regular season that failed
    holds the playoff label too (`_require_seasons`, #289): its playoff model
    would otherwise run on the league prior with nothing said. Call it
    wherever `set_regular_season_strengths` is fed from a regular source."""
    for s in seeded:
        s.strength_sources = tuple(regulars)


def _source_error_entry(label: str, err: Any) -> str:
    return f"{label}{_SOURCE_ERROR_MARK}{err})"


# A source waiting out its API's free-tier quota (#363): an EXPECTED hold with a
# known end, not a failure, so _slate_problems reports it as DEGRADED, apart from
# the sources that errored. The source is still an outage for the hold
# (`raised_labels`), exactly as before; only how it is reported changed.
_SOURCE_QUOTA_MARK = ": held on its API quota ("
_QUOTA_PROBLEM_LEAD = "DEGRADED: "


def _source_quota_entry(label: str, err: Any) -> str:
    return f"{label}{_SOURCE_QUOTA_MARK}{err})"


def _quota_hold_tail(label: str, held: Dict[str, Dict[str, Any]], now: datetime) -> str:
    """'; N previous game(s) held this refresh', counting only held rows of `label`
    that have not ended, or '; no previous games to hold'."""
    kept = 0
    for row in held.values():
        if row.get("sport_label") != label:
            continue
        end = _game_end_utc(row)
        if end is None or end > now:
            kept += 1
    if kept:
        return f"; {kept} previous game(s) held this refresh"
    return "; no previous games to hold"


# A source whose per-day sweep lost days (#261): it answered, so it is not
# "error", but its list is short by those days. Same contract as the error
# mark: _slate_problems keys on this exact string.
_SOURCE_PARTIAL_MARK = ": partial ("


def _source_partial_entry(label: str, n_games: int, lost_days: set) -> str:
    days = [d.isoformat() for d in sorted(lost_days)]
    return f"{label}{_SOURCE_PARTIAL_MARK}{n_games} games, no answer for {_first_few(days)})"


def _first_few(items: List[str], n: int = 3) -> str:
    """'a, b, c +2 more': a list short enough for a toast line."""
    more = f" +{len(items) - n} more" if len(items) > n else ""
    return ", ".join(items[:n]) + more


def _soccer_season_fetch_failures() -> Dict[str, str]:
    from .sources.soccer import season_fetch_failures
    return season_fetch_failures()


def _soccer_allow_scoring_retry() -> None:
    from .sources.soccer import allow_scoring_retry
    allow_scoring_retry()


def _is_playable(game: Dict[str, Any]) -> bool:
    """A cached game a viewer can actually watch: matched to a whole channel,
    or to individual streams (Path C stream-name matches set stream_ids with
    no channel_id, and still play)."""
    return bool(game.get("channel_id") or game.get("stream_ids"))


def _slate_problems(summary: List[Any], games: List[Dict[str, Any]]) -> List[str]:
    """Upstream breakage a refresh can complete 'ok' through (#227): sources
    that errored, sources whose sweep lost days (#261), and a list with
    nothing playable on it. One phrase each, shared by the refresh result
    (log + toast) and Show current state so the two surfaces can never
    disagree about what went wrong."""
    problems: List[str] = []
    errored = [
        entry.split(_SOURCE_ERROR_MARK, 1)[0]
        for entry in summary
        if isinstance(entry, str) and _SOURCE_ERROR_MARK in entry
    ]
    if errored:
        problems.append(
            f"{len(errored)} source(s) failed to fetch ({_first_few(errored)}); "
            "the log has each error"
        )
    quota = [
        entry.split(_SOURCE_QUOTA_MARK, 1)[0]
        for entry in summary
        if isinstance(entry, str) and _SOURCE_QUOTA_MARK in entry
    ]
    if quota:
        resets = sorted({m.group(1)[:10] for entry in summary if isinstance(entry, str)
                         and _SOURCE_QUOTA_MARK in entry
                         for m in [re.search(r"until (\d{4}-\d{2}-\d{2})", entry)] if m})
        when = f" ({', '.join(resets)})" if resets else ""
        problems.append(
            f"{_QUOTA_PROBLEM_LEAD}{len(quota)} source(s) held on their API's free-tier "
            f"quota ({_first_few(quota)}); no new games from them until it resets{when}"
        )
    partial = [
        entry.split(_SOURCE_PARTIAL_MARK, 1)[0]
        for entry in summary
        if isinstance(entry, str) and _SOURCE_PARTIAL_MARK in entry
    ]
    if partial:
        problems.append(
            f"{len(partial)} source(s) lost days of their schedule "
            f"({_first_few(partial)}); games published for those days stay on air"
        )
    if games and not any(_is_playable(g) for g in games):
        problems.append(
            f"none of the {len(games)} listed games matched a stream in your channels, "
            "so nothing in the group is playable; run 'Diagnose matching'"
        )
    return problems


def _fmt_run_time(iso: Optional[str], tz) -> str:
    """'2026-10-10 09:25 EDT' from an ISO timestamp, in the user's zone."""
    if not iso:
        return "never"
    try:
        dt = datetime.fromisoformat(iso)
    except (TypeError, ValueError):
        return str(iso)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(tz).strftime("%Y-%m-%d %H:%M %Z")


def _run_health_lines(
    cache: Dict[str, Any], last_run: Optional[Dict[str, Any]], tz,
    inflight: Optional[Dict[str, Any]] = None,
    run_lock: Optional[Tuple[str, Optional[str]]] = None,
    scheduler_stale: Optional[str] = None,
) -> Tuple[List[str], List[str]]:
    """The verdict block that ends Show current state (#227): did the last
    background run work, is one running now, and did the result contain
    anything playable.

    Exists because a failing pipeline used to be invisible here. A failed run
    never rewrites cache.json, so this action showed the last GOOD cache (or
    "Cache empty. Run refresh.") as if all were well, and "run refresh" is the
    wrong advice when refresh is exactly what keeps failing. Upstream data
    breaking (a source erroring, no stream carrying any listed game) was
    likewise buried in a long summary string. Each condition gets ONE short,
    specific line, returned as (data_warnings, run_verdict).

    The caller orders them data warnings, then the config notices (template,
    dry run), then the run verdict LAST, where the toast is always visible.
    The verdict outranks a config notice: when refresh itself keeps failing,
    unticking dry run fixes nothing. Because the warnings sit ABOVE it and
    can scroll off, an OK verdict says how many there are, and a run in
    progress is stated in the verdict too, so the last line never presents
    the PREVIOUS run's result as the answer to the click just made.

    `run_lock` is _read_run_lock()'s answer. A HELD lock names its holder
    (#239), which is the only surface that can: an apply, a reap, or a thread
    in a process whose INFO log never reaches the container log (a Celery
    worker) holds it without writing the inflight key. An UNREACHABLE Redis is
    said outright, because every run now refuses to start without the lock
    (#199) and the guide stops updating until Redis is back.

    `scheduler_stale` is _scheduler_staleness's line (#252). It goes LAST,
    after the run verdict: "Last run OK" is true and still the wrong answer
    when no scheduler has run since, so the line that says nothing will run
    again on its own must be the one the toast always shows."""
    out = [
        f"WARNING: {problem}."
        for problem in _slate_problems(cache.get("summary") or [], cache.get("games") or [])
    ]
    verdict: List[str] = []
    labels = tasks.RUN_KIND_LABELS
    lock_state, lock_detail = run_lock or (_LOCK_UNKNOWN, None)
    if lock_state == _LOCK_UNREACHABLE:
        # The detail is what failed (a connection error, or the client helper
        # itself), so a reader can tell an outage from a broken client.
        verdict.append(
            f"WARNING: Redis is unreachable ({str(lock_detail or '?')[:80]}), so no "
            "refresh, apply or reap can run (each needs the run lock); the guide "
            "stays as it is until that is fixed."
        )
    elif lock_state == _LOCK_HELD:
        verdict.append(f"Run lock: held by {lock_detail}.")
    if inflight:
        running = labels.get(inflight.get("kind"), inflight.get("kind") or "A run")
        verdict.append(
            f"RUNNING NOW: {running} ({inflight.get('phase', '?')}) since "
            f"{_fmt_run_time(inflight.get('started_at'), tz)}; the results above are from before it."
        )
    # A record can hold only a skip note (a request skipped before any run
    # finished): no status means no verdict, never a failure.
    if last_run and last_run.get("status"):
        when = _fmt_run_time(last_run.get("finished_at"), tz)
        kind = labels.get(last_run.get("kind"), last_run.get("kind") or "Run")
        prefix = "Previous run" if inflight else "Last run"
        if last_run.get("status") == "ok":
            mins = round(tasks._as_int(last_run.get("duration_s")) / 60)
            tail = f" with {len(out)} warning(s) above" if out else ""
            verdict.append(f"{prefix} OK{tail}: {kind} finished {when} (took {mins} min).")
        else:
            streak = max(1, tasks._as_int(last_run.get("consecutive_failures")))
            streak_txt = f", {streak} failures in a row" if streak > 1 else ""
            msg = (last_run.get("message") or "no message")[:240]
            verdict.append(
                f"{prefix.upper()} FAILED: {kind} at {when}{streak_txt}: {msg}. "
                f"Last successful refresh: {_fmt_run_time(cache.get('refreshed_at'), tz)}."
            )
    if last_run:
        skipped_at = last_run.get("skipped_at")
        if skipped_at and str(skipped_at) > str(last_run.get("finished_at") or "") and not inflight:
            skipped = labels.get(last_run.get("skipped_kind"), last_run.get("skipped_kind") or "A run")
            # Only a reason stamped with THIS skip: an older-code skip leaves
            # the previous skip's reason behind (see tasks.record_skipped_run).
            why = (last_run.get("skipped_reason")
                   if last_run.get("skipped_reason_at") == skipped_at else None)
            why = why or _LOCK_REASON_UNRECORDED
            verdict.append(
                f"NOTE: {skipped} requested {_fmt_run_time(skipped_at, tz)} did not run: {why}."
            )
    if scheduler_stale:
        verdict.append(scheduler_stale)
    return out, verdict


def _action_show_status(settings: Dict[str, Any]) -> Dict[str, Any]:
    # Reads settings to report the two configuration states that make the
    # plugin look broken when it is working: a rejected name_template (#126,
    # "why are my channels named that?") and dry_run still on (#170, "why is
    # there no group at all?"). This action is where a confused user is sent,
    # so it has to be able to answer both; apply's toast scrolls away, this one
    # is on demand. Same template resolver as apply and preview.
    from . import naming
    _tmpl, tmpl_errors, _is_default = naming.resolve_template(
        (settings or {}).get("name_template")
    )
    tmpl_problem = naming.template_problem_summary(tmpl_errors)
    _desc_tmpl, desc_tmpl_errors = naming.resolve_description_template(
        (settings or {}).get("description_template")
    )
    desc_tmpl_problem = naming.description_template_problem_summary(desc_tmpl_errors)
    dry_run = _dry_run_enabled(settings)
    cache = _read_cache()
    inflight = tasks.read_inflight()
    inflight_line: Optional[str] = None
    if inflight:
        kind = inflight.get("kind", "?")
        phase = inflight.get("phase", "?")
        started_at = inflight.get("started_at", "?")
        tid = inflight.get("task_id", "")
        tid_short = tid[:8] if isinstance(tid, str) and len(tid) > 8 else tid
        inflight_line = (
            f"[in flight] {kind} ({phase}) since {started_at}"
            f"{f' task={tid_short}' if tid_short else ''}. "
            f"cache.json below reflects the LAST completed run; mtime "
            f"advances when refresh completes."
        )
    # Both notices go at the BOTTOM of this message, and that placement is
    # load-bearing. An action result renders as a Mantine toast anchored
    # bottom-right that grows UPWARD, with no way to scroll back up: a 30-line
    # status dump pushes its own opening lines off the top of the screen. A
    # banner at the TOP of this message is therefore a banner the user never
    # sees, which is how a broken template stayed invisible in the first place.
    # DO NOT move these back up to "lead with it": here the last line is the
    # most visible line, not the least.
    notices: List[str] = []
    if tmpl_problem:
        notices.append(f"WARNING: {tmpl_problem}")
    if desc_tmpl_problem:
        notices.append(f"WARNING: {desc_tmpl_problem}")
    if dry_run:
        notices.append(f"NOTE: {DRY_RUN_NOTICE}")

    # Run health (#227): data warnings ahead of the config notices, the run
    # verdict after them as the very last line, because whether the pipeline
    # works at all is what a confused user needs most. See _run_health_lines.
    status_tz = _resolve_tz((settings or {}).get("local_timezone", "UTC"))
    data_warnings, run_verdict = _run_health_lines(
        cache, tasks.read_last_run(), status_tz, inflight, _read_run_lock(),
        scheduler_stale=_scheduler_staleness(settings or {}))
    # Outside API calls today and yesterday, by host (#363): the measurement the
    # call budgets are checked against. Informational, so above the warnings.
    from . import _api_ledger
    notices = _api_ledger.summary_lines() + data_warnings + notices + run_verdict

    games = cache.get("games", [])
    if not games:
        if cache.get("refreshed_at"):
            # Not the summary string: it names every enabled source and would
            # overflow the toast, and it also carries filter lines
            # ("favorites-only: dropped N"), so its length is not a source
            # count either. Errored sources are named in the warning below.
            below = cache.get(_BELOW_MIN_SCORE_KEY) or 0
            found = (
                f"found no games at or above your Minimum score ({below} left out)."
                if below else "found no games to list in the lookahead window."
            )
            msg = f"Last refresh ({_fmt_run_time(cache['refreshed_at'], status_tz)}) {found}"
        else:
            msg = "No completed refresh yet. Click 'Refresh + apply now'."
        if inflight_line:
            msg = inflight_line + "\n" + msg
        if notices:
            msg = msg + "\n\n" + "\n".join(notices)
        return {"status": "ok", "message": msg}
    lines = []
    if inflight_line:
        lines.append(inflight_line)
        lines.append("")
    lines += [
        f"Refreshed: {cache.get('refreshed_at')}",
        f"Sources: {' | '.join(cache.get('summary', []))}",
        f"Total games: {len(games)}",
        "",
        "Top games:",
    ]
    for i, g in enumerate(games[:25], 1):
        rh = g.get("rank_home")
        ra = g.get("rank_away")
        # Marked when these ranks are the previous-season prior rather than
        # this season's positions, so "EPL 1v10" for a matchday-3 fixture is
        # not read as the current table. They are still worth showing: they
        # are what the SCORE was computed from, which is what this action is
        # for. See #209.
        seeded_suffix = "~" if _row_ranks_are_seeded(g) else ""
        if rh is not None and ra is not None:
            lo, hi = sorted([rh, ra])
            rank_str = f"{lo}v{hi}{seeded_suffix}"
        elif rh is not None or ra is not None:
            rank_str = f"{rh or ra}vUR{seeded_suffix}"
        else:
            rank_str = "UR"
        chan_str = f"→ {g.get('channel_name_current') or '(unmatched)'}"
        bd = g.get("score_breakdown", {})
        bd_str = ", ".join(f"{k}={v}" for k, v in bd.items())
        score_disp = g.get("score", 0.0)
        kickoff = g.get("kickoff_local", "")
        today_marker = " 🔴" if g.get("is_today") else ""
        lines.append(
            f"  {i:2d}. {g['sport_prefix']} {rank_str} ★{score_disp:.1f}{today_marker}  "
            f"{g['away']} at {g['home']}  ({kickoff})  [{bd_str}]  {chan_str}"
        )
    if notices:
        lines.append("")
        lines += notices
    return {"status": "ok", "message": "\n".join(lines)}


# ---------- diagnose matching ----------

# How many ProgramData rows to scan when looking for the game in its window.
# Bounds the query; the deep dive then surfaces at most one naming listing.
_DIAGNOSE_WINDOW_FETCH = 300

# A program is a "matchup listing" if its title contains a head-to-head
# separator. That is the shape of a game in ANY language ("Japan vs Netherlands",
# "Copa Mundial: Japon vs P. Bajos", "Hurricanes @ Golden Knights"), so it
# surfaces the game even when our team keywords miss its spelling. We filter the
# window dump to ONLY these, NOT to a sports vocabulary: matching sport words
# ("liga", "golf", "league") just floods the list with every sports channel and
# buries the one game we are hunting. Separators are spaced to stay specific.
# Deliberately NO " at ": it matches "at <time>" ("...Stage 1 at 10:00PM") in
# every schedule blurb. US "Team at Team" listings are caught by " @ " / "vs".
_MATCHUP_MARKERS = (" vs ", " vs. ", " v. ", " v ", " @ ")

# Title fragments that mark a PREVIEW / upcoming / non-broadcast card rather than
# the live game. Such a card is never the channel actually carrying the match, so
# the window dump drops it (otherwise a provider's "Next Event/Next Game" promos
# flood the list). Superset of the matcher's own preview patterns.
_DIAGNOSE_SKIP = (
    "next ", "coming up", "upcoming", "preview", "pregame", "pre-game",
    "pre game", "post-game", "postgame", "highlight", "press conference", "weigh",
)


def _named_sides(text: str, home_kws: List[str], away_kws: List[str]) -> Tuple[bool, bool]:
    """Whether `text` (a channel name or program title) names the home / away
    side. Delegates to matcher._kw_hit, the SAME test the matcher tiers use, so
    the diagnostic reports exactly what the matcher saw, not a parallel
    heuristic that could drift."""
    from .matcher import _kw_hit
    return _kw_hit(text, home_kws), _kw_hit(text, away_kws)


#: Row annotation for a channel name that names both sides in DIFFERENT label
#: segments. Distinct from [BOTH TEAMS] on purpose (#129): Tier 1 requires one
#: segment, so this row is a CORRECT non-match, and the ranking below must not
#: let it reach the "names BOTH teams but wasn't auto-picked ... we'll fix it"
#: verdict, which would invite a bug report for working-as-designed behaviour.
_ANN_SPLIT_SEGMENTS = " [both teams, split across label segments - not a match]"


def _diagnose_annotation(channel_name, title, home, away, home_kws, away_kws,
                         field=False):
    """(annotation, rank) for one diagnose row. Pure: no ORM, no I/O.

    Extracted from the row loop so the ranking rules are testable without a
    database. Rank 0 sorts first and is the "this is your game" signal the
    verdict keys on; 1 is a partial name hit; 2 is neither side named.

    Mirrors the matcher tiers, and drifting from them is the failure mode this
    whole action exists to avoid: Tier 1 segment-gates the CHANNEL NAME, Tier 2
    reads the programme TITLE and does not, so only the name side is gated here.
    """
    from .matcher import both_teams_in_one_segment
    nh, na = _named_sides(channel_name, home_kws, away_kws)
    th, ta = _named_sides(title, home_kws, away_kws)
    h, a = (nh or th), (na or ta)
    if field:
        # Single-sided: there is only the event name to find.
        return (" [event]", 1) if h else ("", 2)
    name_both = nh and na and both_teams_in_one_segment(
        channel_name or "", home_kws, away_kws)
    if name_both or (th and ta):
        return " [BOTH TEAMS]", 0
    if nh and na:
        return _ANN_SPLIT_SEGMENTS, 1
    if h:
        return f" [{home}]", 1
    if a:
        return f" [{away}]", 1
    return "", 2


def _diagnose_window_sample(start_dt, sport_prefix, home, away, home_kws, away_kws,
                            field=False, extra=None):
    """Return rows of candidate programming airing in the chosen game's window,
    so a human can spot the game sitting under a spelling our keywords miss.

    Two-team games: only programs whose title looks like a head-to-head
    ("A vs B", "A @ B") are returned (see _MATCHUP_MARKERS): that is what a game
    listing is in any language, and it keeps the list to actual fixtures instead
    of every sports channel in the window. annotation flags whether the row
    names BOTH teams, one team, or neither.

    Field events (#127): there is no opponent, so the head-to-head separators
    don't apply (golf/F1/NASCAR titles have none). Instead we surface programs
    whose title names the event itself (home keywords), and annotate " [event]"
    when the channel/title names it. `away_kws` is empty in this mode.

    rows: list of (channel_name, program_title, annotation), one per channel,
    ordered with naming channels first.

    `extra` is the game's cache-row `extra`, so the window searched is the one
    the matcher used for it (a soccer knockout's is longer, #257).
    """
    from apps.epg.models import ProgramData
    from apps.channels.models import Channel
    from django.db.models import Q

    pre_min, post_hours = _epg_match_window(sport_prefix, extra)
    win_start = start_dt - timedelta(minutes=pre_min)
    win_end = start_dt + timedelta(hours=post_hours)

    title_q = Q()
    if field:
        # Find programs that name the event; there is no h2h separator to key on.
        for kw in home_kws:
            title_q |= Q(title__icontains=kw)
    else:
        for t in _MATCHUP_MARKERS:
            title_q |= Q(title__icontains=t)

    progs = list(
        ProgramData.objects
        .filter(start_time__lt=win_end, end_time__gt=win_start)
        .filter(title_q)
        .only("id", "title", "epg_id", "start_time")
        .order_by("start_time")[:_DIAGNOSE_WINDOW_FETCH]
    )

    epg_ids = {p.epg_id for p in progs if p.epg_id}
    chan_by_epg: Dict[Any, list] = {}
    for c in (Channel.objects.filter(epg_data_id__in=epg_ids)
              .exclude(_owned_tvg_id_q()).only("id", "name", "epg_data_id")):
        chan_by_epg.setdefault(c.epg_data_id, []).append(c)

    rows = []
    seen_chan = set()
    for p in progs:
        title = p.title or ""
        low = title.lower()
        if any(s in low for s in _DIAGNOSE_SKIP):   # preview/upcoming card, not live
            continue
        for c in chan_by_epg.get(p.epg_id, []):
            if c.id in seen_chan:
                continue
            seen_chan.add(c.id)
            ann, rank = _diagnose_annotation(
                c.name, title, home, away, home_kws, away_kws, field)
            rows.append((rank, c.name, title, ann))
    # Team-naming channels first (the actionable ones), then the rest in the
    # order found (already chronological from the query).
    rows.sort(key=lambda r: r[0])
    return [(name, title, ann) for _, name, title, ann in rows]


def _candidate_changed_at(cands: List[Any]) -> Optional[datetime]:
    """When the OLDEST of these naming candidates appeared, or None.

    The oldest, not the newest: if any one of them already named the game
    when we matched, the matcher saw it and missed it, and that is the real
    bug to report however many feeds turned up afterwards. Per candidate, not
    the newest M3U refresh, for the same reason: an unrelated account
    refreshing after our match must not excuse a miss.

    A stream candidate (Path C) counts Stream.updated_at, which an M3U refresh
    bumps only for streams whose content changed (m3u/tasks.py), so a slot
    renamed to this game carries the rename time. A whole-channel candidate
    (Path A/B) counts its created_at; DO NOT use Channel.updated_at, which any
    save bumps (an EPG assignment, a profile change)."""
    from apps.channels.models import Channel, Stream
    stream_ids = [c.stream_id for c in cands if c.stream_id is not None]
    chan_ids = [c.channel_id for c in cands if c.stream_id is None and c.channel_id > 0]
    times = []
    if stream_ids:
        times += list(Stream.objects.filter(id__in=stream_ids)
                      .values_list("updated_at", flat=True))
    if chan_ids:
        times += list(Channel.objects.filter(id__in=chan_ids)
                      .values_list("created_at", flat=True))
    times = [t for t in times if t is not None]
    # Any candidate with no known time could have been there all along.
    if not times or len(times) < len(stream_ids) + len(chan_ids):
        return None
    return min(times)


def _late_feed_note(cache: Dict[str, Any], settings: Dict[str, Any], cands: List[Any]) -> str:
    """Diagnose's verdict when the feeds that name the game appeared or were
    renamed after the cached matches were taken. Empty string otherwise."""
    matched = _match_snapshot_time(cache)
    if matched is None:
        return ""
    changed = _candidate_changed_at(cands)
    if changed is None or changed <= matched:
        return ""
    tz = _resolve_tz(settings.get("local_timezone", "UTC"))
    note = (f"Its feed appeared at {_fmt_run_time(changed.isoformat(), tz)} (an M3U update), "
            f"after the last match at {_fmt_run_time(matched.isoformat(), tz)}. "
            "Click 'Refresh + apply now' to attach it")
    if settings.get("auto_refresh_enabled", False):
        note += " (auto-refresh also does this within a few minutes when the game is near)"
    return note + "."


def _action_diagnose(settings: Dict[str, Any]) -> Dict[str, Any]:
    """Diagnose why games aren't matching, in two views (#128).

    Picks the SOONEST unmatched game (the one with EPG to examine and the one a
    user is likely asking about) and checks the matchup listings airing in its
    window for the teams.

    Returns a SHORT toast (<=3 lines: the game, one naming listing if any, a
    verdict) because the UI shows the result as a single bottom-anchored toast
    that clips long messages. ALSO logs a VERBOSE block (full window listings +
    every unmatched game + the matched set) to docker logs, so a user can paste
    the toast and hand over the logs for deeper help.

    Read-only: no DB writes, no apply; reflects the EPG as it stands now.
    """
    # `settings` IS read now (#206): the deep dive builds a real candidate
    # lookup, and it must apply the same `excluded_groups` policy the apply
    # does, or diagnose reports streams that would never actually be attached.
    # This line used to be `del settings  # ... not read here`; if you make
    # diagnose settings-free again, restore the del rather than leaving an
    # unused parameter.
    from types import SimpleNamespace
    from .matcher import (
        ChannelCandidate,
        _regex_filter_channel_name,
        _strong_team_keywords,
        _team_keywords,
        candidate_conflict,
        drop_conflicting_candidates,
    )

    cache = _read_cache()
    games = cache.get("games", [])
    if not games:
        return {"status": "ok", "message": "Cache empty. Run refresh first, then re-run this."}

    matched = [g for g in games if g.get("channel_name_current")]
    unmatched = [g for g in games if not g.get("channel_name_current")]

    def _label(g: Dict[str, Any]) -> str:
        # Field events have no opponent, so render the event name alone instead
        # of the misleading "Field at <event>".
        if is_field_event(g.get("away"), g.get("extra")):
            return f"{g.get('sport_prefix', '?')} {g.get('home', '')} ({g.get('kickoff_local', '')})"
        return (f"{g.get('sport_prefix', '?')} {g.get('away', '')} at "
                f"{g.get('home', '')} ({g.get('kickoff_local', '')})")

    # The result renders as a Mantine toast (Plugins.md), NOT a scrollable modal:
    # it anchors bottom-right and grows UPWARD, so a tall message overflows off
    # the top of the screen with no way to scroll up. Keep the message SHORT and
    # put the verdict LAST, where the bottom-anchored toast stays visible.
    if not unmatched:
        return {"status": "ok",
                "message": f"Ranked Matchups: {len(games)} games, all matched. Nothing to diagnose."}

    # Deep-dive the SOONEST-starting unmatched game. Soonest, not
    # highest-scored: a game is only diagnosable once its guide exists, so a
    # far-future game would trivially show an empty window. Soonest is also the
    # game a user is most likely asking about, regardless of its
    # interestingness score. Field events (#127) are matched single-sided and
    # are ordinary diagnosable targets, not skipped.
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    diggable = []
    for g in unmatched:
        dt = parse_iso_utc(g.get("start_time_utc"))
        if dt is not None:
            diggable.append((dt, g))
    upcoming = sorted((x for x in diggable if x[0] >= now - timedelta(hours=3)),
                      key=lambda x: x[0])
    if upcoming:                       # soonest game still upcoming / just-started
        target = upcoming[0][1]
    elif diggable:                     # everything already passed: most recent
        target = max(diggable, key=lambda x: x[0])[1]
    else:
        target = None

    # Gather the facts once, then emit TWO views: a SHORT toast (the return
    # value, shown as one bottom-anchored notification) and a VERBOSE block to
    # the logs (docker logs Dispatcharr), so a user can paste the toast AND hand
    # over the full detail. See #128 and the toast-length note in the skill.
    def _trunc(s, n):
        s = s or ""
        return s if len(s) <= n else s[:n - 1] + "…"

    home = away = ""
    home_kws = away_kws = []
    rows: List[Any] = []
    stream_hits: List[str] = []  # Path C: stream NAMES that name the team(s)
    conflicts: List[Any] = []    # (candidate, reason) the conflict gate skipped
    verdict = ""
    toast: List[str] = []
    field = False

    if target is None:
        verdict = "Could not pick a game to diagnose (no kickoff time in cache); send us this."
        toast = [verdict]
    else:
        home, away = target.get("home", ""), target.get("away", "")
        # Field events (#127) match single-sided on the event name; there is no
        # away side to search for, so away_kws is empty and the both-teams
        # bookkeeping below collapses to a single "names the event" signal.
        field = is_field_event(away, target.get("extra"))
        # Mirror the matcher's keyword tier exactly (#162), or the explanation
        # drifts from the behaviour it is explaining: a field event is gated
        # single-sided on STRONG keywords only, while a two-team game may use the
        # weak place-name keywords because both sides have to hit.
        home_kws = _strong_team_keywords(home) if field else _team_keywords(home)
        away_kws = [] if field else _team_keywords(away)
        start_dt = parse_iso_utc(target.get("start_time_utc"))
        head = f"Closest of {len(unmatched)} unmatched: {_label(target)}"
        if start_dt is None:
            verdict = "Can't diagnose this one: bad start time in cache."
            toast = [head, f"=> {verdict}"]
        else:
            shim = SimpleNamespace(sport_prefix=target.get("sport_prefix"),
                                   start_time=start_dt, home=home, away=away,
                                   extra=target.get("extra") or {})
            try:
                rows = _diagnose_window_sample(
                    start_dt, target.get("sport_prefix"), home, away,
                    home_kws, away_kws, field=field, extra=target.get("extra"))
            except Exception:  # diagnostic must never raise
                rows = []
            # The window listings go through the matcher's conflict gate too,
            # or a skipped 'WSL: Chelsea vs Tottenham Hotspur' listing reads as
            # "names BOTH teams but wasn't auto-picked" (#324).
            kept_rows = []
            for name, title, ann in rows:
                why = candidate_conflict(
                    ChannelCandidate(channel_id=0, channel_name=name or "",
                                     program_title=title or "",
                                     program_start=start_dt, program_end=start_dt),
                    shim, field)
                if why:
                    conflicts.append((SimpleNamespace(
                        channel_name=name, program_title=title), why))
                else:
                    kept_rows.append((name, title, ann))
            rows = kept_rows
            # Single most relevant listing that names a team (both > one); an
            # unrelated head-to-head airing at the same time is not evidence.
            both = next((r for r in rows if r[2] == " [BOTH TEAMS]"), None)
            one = next((r for r in rows if r[2] and r[2] != " [BOTH TEAMS]"), None)
            # Same lookup AND the same pre-tier gate the refresh used, or the
            # verdicts below explain candidates the matcher never saw: the
            # user's zone decides which dated names are stale, and a feed the
            # conflict gate skipped is not "unexpected" (#324).
            try:
                cands = _build_epg_lookup(
                    local_tz=_resolve_tz(settings.get("local_timezone", "UTC")),
                    excluded_stream_ids=_streams_in_groups(_group_policy(settings)[1]),
                )(shim)
                cands, cand_conflicts = drop_conflicting_candidates(cands, shim, field=field)
                conflicts.extend(cand_conflicts)
            except Exception:
                cands = []
            # Path C: stream NAMES (not channel names) that name the team(s).
            # These carry stream_id; surface them so a user can see the dedicated
            # per-match feeds the matcher now keys on.
            stream_hits = [c.program_title for c in cands if c.stream_id is not None]
            # Single-sided channel-name check for field events (team_b=None).
            name_match = _regex_filter_channel_name(
                cands, home, None if field else away) if cands else []
            chan_name_match = [c for c in name_match if c.stream_id is None]
            stream_name_match = [c for c in name_match if c.stream_id is not None]
            # A name that matches now but did not at refresh time is usually
            # not a matcher bug: the feed arrived (or a reused slot was renamed)
            # in an M3U refresh AFTER our last refresh. Say that, and what to
            # do, instead of "unexpected; please send us this" (2026-10-10).
            late_feed = ""
            if chan_name_match or stream_name_match:
                try:
                    late_feed = _late_feed_note(cache, settings, name_match)
                except Exception:  # diagnostic must never raise
                    late_feed = ""
            if late_feed:
                verdict = late_feed
            elif chan_name_match:
                verdict = (("A channel name has the event but it didn't match - "
                            if field else
                            "A channel name has both teams but it didn't match - ")
                           + "unexpected; please send us this.")
            elif stream_name_match:
                verdict = (("A stream name has the event but it didn't match - "
                            if field else
                            "A stream name has both teams but it didn't match - ")
                           + "unexpected; please send us this.")
            elif both:
                verdict = ("A listing names BOTH teams but wasn't auto-picked - reply "
                           "and we'll fix it.")
            elif conflicts:
                # After `both`: a matchable listing is the actionable finding,
                # and a skipped one only explains why it was not this feed.
                skipped, why = conflicts[0]
                verdict = (f"A feed names it but {why}, so it was skipped on purpose: "
                           f"\"{_trunc(skipped.program_title or skipped.channel_name, 60)}\".")
            elif one:
                verdict = ("Likely a name/spelling gap: if 'Saw' above is this game, "
                           "reply with that exact title.")
            elif field:
                verdict = ("Nothing in your guide names this event - likely not carried "
                           "(often a future event), or named differently; reply if you spot it.")
            else:
                verdict = ("Nothing in your guide names either team - likely not carried "
                           "(often a future game), or named differently; reply if you spot it.")
            toast = [head]
            if both or one:
                name, title, ann = both or one
                toast.append(f"Saw {_trunc(name, 22)}: \"{_trunc(title, 48)}\"{ann}")
            toast.append(f"=> {verdict}")

    # Verbose companion -> logs: full window listings, every unmatched game, and
    # the matched set, none of which fits the toast. Grep "diagnose (verbose)".
    vlog = [
        "===== Ranked Matchups diagnose (verbose) =====",
        f"{len(games)} games | {len(matched)} matched | {len(unmatched)} unmatched",
    ]
    if target is not None:
        vlog.append(f"deep dive (soonest unmatched): {_label(target)}")
        if field:
            vlog.append(f"  searched - event {home}: {', '.join(home_kws)} "
                        "(field event, no opponent)")
        else:
            vlog.append(f"  searched - {away}: {', '.join(away_kws)} | "
                        f"{home}: {', '.join(home_kws)}")
        if rows:
            vlog.append(f"  head-to-head listings in its window ({len(rows)}):")
            for name, title, ann in rows[:40]:
                vlog.append(f"    {name}: \"{title}\"{ann}")
            if len(rows) > 40:
                vlog.append(f"    +{len(rows) - 40} more")
        else:
            vlog.append("  head-to-head listings in its window: none")
        # Path C: streams whose NAME names the team(s). A non-empty list here on
        # an UNMATCHED game indicates a bug (these should match via Path C), so
        # it is the actionable signal to send us.
        if stream_hits:
            vlog.append(f"  streams naming the team(s) ({len(stream_hits)}):")
            for nm in stream_hits[:40]:
                vlog.append(f"    \"{nm}\"")
            if len(stream_hits) > 40:
                vlog.append(f"    +{len(stream_hits) - 40} more")
        else:
            vlog.append("  streams naming the team(s): none")
        for skipped, why in conflicts[:20]:
            vlog.append(f"  skipped ({why}): {skipped.channel_name}: "
                        f"\"{skipped.program_title}\"")
    vlog.append(f"  verdict: {verdict}")
    vlog.append(f"all unmatched ({len(unmatched)}):")
    for g in unmatched:
        tag = " (field event)" if is_field_event(g.get("away"), g.get("extra")) else ""
        vlog.append(f"  {_label(g)}{tag}")
    if matched:
        vlog.append(f"matched ({len(matched)}):")
        for g in matched:
            vlog.append(f"  {_label(g)} -> {g.get('channel_name_current')}")
    vlog.append("===== end diagnose =====")
    logger.info("[ranked_matchups] diagnose (verbose)\n%s", "\n".join(vlog))

    return {"status": "ok", "message": "\n".join(toast)}


# ---------- scheduler ----------

# Scheduler state (the running thread + its stop Event) lives in a registry
# stashed in sys.modules under a synthetic key, NOT in module globals, so it
# SURVIVES a plugin reload. #110: the loader's force_reload paths (install,
# repo update, and every OTHER worker reacting to .reload_token) unload this
# module by file path and re-import it WITHOUT calling stop(). Only disable /
# delete and the reload endpoint itself (stop_all_plugins(reason="reload"),
# then discover_plugins(force_reload=True), read in the live loader 2026-10-11)
# call stop() first.
# Module globals reset on reload, so the new incarnation could never see the
# thread the old one started, orphaning it (and its DB connection) every reload.
# That re-leaks the exact thread #82's stop() was meant to reclaim. Keeping the
# state in a reload-stable registry lets the new incarnation's __init__ find the
# prior thread: it KEEPS a healthy one (no churn, #82/#136; it runs the old code
# until the process exits) and replaces one that stop() signaled
# (_thread_running, bounded by _MAX_RETIRING_THREADS). The synthetic module has
# no __file__/__path__ under the plugin dir, so the loader's _unload_path_modules
# leaves it in place across reloads.
_SCHEDULER_REGISTRY_KEY = "_dispatcharr_ranked_matchups_scheduler_state"


def _scheduler_registry():
    reg = sys.modules.get(_SCHEDULER_REGISTRY_KEY)
    if reg is None:
        reg = types.ModuleType(_SCHEDULER_REGISTRY_KEY)
        reg.thread = None
        reg.stop_event = None
        sys.modules[_SCHEDULER_REGISTRY_KEY] = reg
    return reg


def _stop_scheduler(thread, stop_event, reason: str) -> None:
    """Signal a scheduler thread to exit and briefly block to confirm it did.

    The loop polls its own stop_event between work units (and on every park via
    _scheduler_sleep), so setting it drops the loop out at its next wake-up
    (immediate: set() wakes a thread waiting on the Event); the loop's finally
    then closes its DB connection. Only stop() (disable/delete/reload) calls this:
    __init__ is idempotent and leaves a healthy thread running rather than
    restarting it (#82/#136), so there is no longer a reload path that needed the
    old non-blocking (join=False) variant.
    """
    if stop_event is not None:
        stop_event.set()
    if thread is not None and thread.is_alive():
        thread.join(timeout=5.0)
        if thread.is_alive():
            logger.warning(
                "[ranked_matchups] scheduler thread did not exit within 5s of "
                "%s; it will linger until process exit", reason,
            )


def _clear_if_exited(reg, reason: str) -> None:
    """Signal a registry's thread and clear the slot ONLY if it actually died.

    A thread that is mid-work (a scheduled pipeline or a reap runs for
    minutes) outlives the 5s join. Its reference stays, so a second stop()
    still finds and joins it; it is already signaled, finishes the work in
    hand and exits at its next check. It does NOT count as running for the
    next __init__ (see _thread_running): the reload endpoint calls stop() and
    then rebuilds the Plugin in the same worker, and a signaled thread left
    standing as "the" scheduler meant that worker had none once it exited
    (#252; with the threads confined to uwsgi workers, a single-worker install
    then had no scheduler at all).
    """
    _stop_scheduler(reg.thread, reg.stop_event, reason)
    if reg.thread is None or not reg.thread.is_alive():
        reg.thread = None
        reg.stop_event = None


def _thread_running(reg) -> bool:
    """Whether a registry holds a thread that will keep running: alive AND
    not told to stop. A signaled thread is on its way out (its loop checks the
    event after the work in hand) and will never fire another slot or reap, so
    __init__ must start a replacement rather than keep it."""
    if reg.thread is None or not reg.thread.is_alive():
        return False
    return reg.stop_event is None or not reg.stop_event.is_set()


# How many signaled-but-still-alive threads one registry may leave behind
# before __init__ stops replacing them. Each can hold a Django DB connection
# until its work in hand returns (a reaper blocked on a row lock, say), so
# replacing on every reload without a bound is the #82 connection leak with
# a different trigger. Past the bound the worker runs without that thread
# until one exits, and says so; the staleness check covers the scheduler.
_MAX_RETIRING_THREADS = 2


def _may_start(reg, what: str) -> bool:
    """Whether __init__ may start a new thread for `reg`: none is running
    (_thread_running), and the signaled ones still finishing their work are
    within _MAX_RETIRING_THREADS. Records a signaled live thread as retiring
    before it is replaced, since the registry slot is about to drop it."""
    if _thread_running(reg):
        return False
    retiring = [t for t in (getattr(reg, "retiring", None) or []) if t.is_alive()]
    if reg.thread is not None and reg.thread.is_alive() and reg.thread not in retiring:
        retiring.append(reg.thread)
    reg.retiring = retiring
    if len(retiring) > _MAX_RETIRING_THREADS:
        logger.warning(
            "[ranked_matchups] not starting a new %s thread (pid=%s): %d stopped ones "
            "are still finishing their work; it starts on a discovery after one exits",
            what, os.getpid(), len(retiring))
        return False
    return True


# plugin.json's default for scheduled_times. Every reader that falls back
# when the stored settings lack the key uses THIS, because the modal shows the
# manifest default for a missing value: the scheduler used to fall back to
# "0400" and the expiry maths to "", so a key that was never stored ran once a
# day while the UI said four times. tests/test_thread_host.py pins it to the
# manifest.
_DEFAULT_SCHEDULED_TIMES = "0400,1000,1600,2200"


def _parse_scheduled_times(raw: str, quiet: bool = False) -> List[Tuple[int, int]]:
    """Parse 'HHMM,HHMM,...' into [(hour, minute), ...], sorted, deduped.
    Tolerates whitespace / colons / 'HH:MM'. Bad entries are skipped, with a
    warning unless `quiet` (the staleness check reads the setting on every
    discovery and must not repeat the scheduler's warning each time)."""
    out: List[Tuple[int, int]] = []
    if not raw:
        return out
    for tok in raw.replace(";", ",").split(","):
        s = tok.strip().replace(":", "")
        if not s:
            continue
        if len(s) == 3:
            s = "0" + s
        if len(s) != 4 or not s.isdigit():
            if not quiet:
                logger.warning("[ranked_matchups] bad scheduled_times token: %r", tok)
            continue
        h, m = int(s[:2]), int(s[2:])
        if 0 <= h < 24 and 0 <= m < 60:
            out.append((h, m))
        elif not quiet:
            logger.warning("[ranked_matchups] out-of-range scheduled_times token: %r", tok)
    return sorted(set(out))


def _slots_on(day, times: List[Tuple[int, int]], tz) -> List[datetime]:
    """The scheduled slots of one local calendar day, built exactly as the
    scheduler builds the slot it claims. The claim key is the slot's
    isoformat(), so anything that looks a claim up (_scheduler_staleness)
    must build its slot through here too, or the strings differ."""
    return [datetime.combine(day, datetime.min.time(), tz).replace(hour=h, minute=m)
            for h, m in times]


def _next_fire_time(times: List[Tuple[int, int]], tz, now: Optional[datetime] = None) -> Optional[datetime]:
    """Return the next occurrence of any time in `times` in the given tz."""
    if not times:
        return None
    if now is None:
        now = datetime.now(tz)
    today = now.date()
    candidates = _slots_on(today, times, tz) + _slots_on(today + timedelta(days=1), times, tz)
    # Compare and pick in UTC, NOT in `tz`: two datetimes sharing one ZoneInfo
    # compare by WALL time, so on the night clocks fall back a slot that already
    # passed (01:30 EDT) reads as later than 01:00 EST and is picked again.
    now_utc = now.astimezone(timezone.utc)
    future = [c for c in candidates if c.astimezone(timezone.utc) > now_utc]
    return min(future, key=lambda c: c.astimezone(timezone.utc)) if future else None


def _previous_fire_time(times: List[Tuple[int, int]], tz, now: datetime) -> Optional[datetime]:
    """The most recent slot at or before `now`, compared in UTC for the same
    fall-back reason as _next_fire_time. `now` may be in any zone; its date is
    taken in `tz`, and yesterday's slots are included so a time before the
    day's first slot finds the previous evening's."""
    if not times:
        return None
    today = now.astimezone(tz).date()
    candidates = _slots_on(today - timedelta(days=1), times, tz) + _slots_on(today, times, tz)
    now_utc = now.astimezone(timezone.utc)
    past = [c for c in candidates if c.astimezone(timezone.utc) <= now_utc]
    return max(past, key=lambda c: c.astimezone(timezone.utc)) if past else None


def _scheduler_close_db():
    """Release this scheduler greenlet's Django DB connection.

    Django opens a connection lazily on first query and, in a NON-request thread,
    NEVER closes it automatically (the request/response cycle is what normally
    closes connections). The scheduler reads settings from the DB each tick, so
    without this it pins one Postgres backend open the entire time it sleeps; and
    because the loader spawns a fresh scheduler per discovery, orphaned ones
    accumulate one leaked connection apiece until `max_connections` is hit and
    every request blocks on connection acquisition. That is the #82 lock-up,
    rediscovered in #136. Closing before every park keeps a sleeping scheduler at
    ZERO held connections; the next tick reopens transparently. DO NOT swap the
    _scheduler_sleep calls below for a bare `stop_event.wait`: that reintroduces
    the leak.
    """
    try:
        from django.db import connection
        connection.close()
    except Exception:
        pass


def _scheduler_sleep(stop_event, timeout):
    """Close the DB connection (see _scheduler_close_db), THEN park on the stop
    event. Every scheduler sleep MUST go through here so a parked scheduler holds
    no connection. Returns True if the stop event fired (caller should exit)."""
    registry = _scheduler_registry()
    callback = getattr(registry, 'feed_check', None) if registry.stop_event is stop_event else None
    if callback is None:
        _scheduler_close_db()
        return stop_event.wait(timeout=timeout)
    deadline = time.monotonic() + max(0, timeout)
    while True:
        try:
            callback = getattr(registry, 'feed_check', callback)
            callback()
        except Exception as exc:
            logger.warning('[ranked_matchups] feed check failed (%s)', type(exc).__name__)
        _scheduler_close_db()
        remaining = deadline - time.monotonic()
        if stop_event.wait(timeout=min(10, max(0, remaining))):
            return True
        if remaining <= 10:
            return False


def _scheduler_loop(plugin_ref, stop_event):
    """Auto-refresh + apply at every time listed in scheduled_times.

    stop_event is THIS thread's own Event, held in the reload-stable registry
    (#110), not a module global: a later reload can stop this exact thread even
    after the module that started it has been unloaded and its globals reset.

    Holds NO DB connection while parked: every sleep goes through
    _scheduler_sleep (which closes first), and the finally closes on exit so a
    reclaimed (reload-orphaned or stopped) greenlet releases its backend instead
    of leaking it (#82/#136).
    """
    try:
        while not stop_event.is_set():
            try:
                settings = plugin_ref.get_current_settings()
                if not settings.get("auto_refresh_enabled", False):
                    _scheduler_sleep(stop_event, 300)
                    continue
                tz = _resolve_tz(settings.get("local_timezone", "UTC"))
                times = _parse_scheduled_times(
                    settings.get("scheduled_times", _DEFAULT_SCHEDULED_TIMES))
                if not times:
                    logger.warning("[ranked_matchups] no valid scheduled_times; idling 5m")
                    _scheduler_sleep(stop_event, 300)
                    continue
                target = _next_fire_time(times, tz)
                if target is None:
                    _scheduler_sleep(stop_event, 300)
                    continue
                # Elapsed seconds, so in UTC: same-zone subtraction is wall-clock
                # and is off by an hour across a DST change.
                sleep_s = (target.astimezone(timezone.utc)
                           - datetime.now(timezone.utc)).total_seconds()
                logger.info(
                    "[ranked_matchups] scheduler sleeping %.0fs until %s (next of %s)",
                    sleep_s, target.isoformat(), times,
                )
                if _scheduler_sleep(stop_event, sleep_s):
                    return
                # Re-read AFTER waking. DO NOT reuse the snapshot from before the
                # sleep: it can be hours old, and a setting saved in between
                # (measured 2026-09-26: Recorded teams added mid-sleep) was then
                # ignored by the run, which cancelled a scheduled recording (#223).
                settings = plugin_ref.get_current_settings()
                if not settings.get("auto_refresh_enabled", False):
                    continue
                logger.info("[ranked_matchups] scheduler firing auto_pipeline")
                # Delegates to the shared lock/inflight/subprocess path so the
                # scheduler runs the work OUT OF PROCESS (the Monte Carlo scoring
                # holds the GIL and would freeze this gevent worker's hub if run
                # inline) and can't drift out of sync with the HTTP launchers.
                # _run_scheduled_slot claims the slot for ONE worker, then
                # retries the cross-worker lock until it frees. See its docstring.
                if _run_scheduled_slot(plugin_ref, stop_event, settings, target, times, tz):
                    return
            except Exception:
                logger.exception("[ranked_matchups] scheduler loop crashed; sleeping 10m")
                _scheduler_sleep(stop_event, 600)
    finally:
        _scheduler_close_db()


# ---------- scheduled-slot ownership and retry ----------
#
# Every uwsgi worker runs its own scheduler thread, and they all wake at the
# same scheduled time. Before this, each fired, the cross-worker lock let one
# through, and the rest logged "skipping". That is fine while nothing else
# holds the lock, but when ANYTHING else does at that second (the reaper's
# re-apply, a manual run), every copy skipped and the slot was lost until the
# next one, hours later. Measured 2026-10-10: the reaper took the lock at
# 13:00:00 for 8 seconds, all eight schedulers skipped, and feeds the provider
# posted at 12:22 for a live noon game stayed unattached until 16:00.
#
# So a slot is now CLAIMED by exactly one worker (a Redis SET NX keyed by the
# slot time), and that worker retries the lock until the holder is done. The
# claim, not the lock, is what keeps the other seven from each running the
# pipeline once the lock frees. DO NOT drop the claim and simply retry in
# every worker: that runs the pipeline up to eight times back to back, which
# is exactly the apply hammering that wedges Dispatcharr's login worker.
_SCHEDULER_SLOT_KEY_PREFIX = f"plugins:{PLUGIN_KEY}:scheduler:slot:"
# Long enough that no worker can re-claim a slot it already ran, short
# enough that the keys clean themselves up, AND longer than a day plus
# _SCHEDULER_STALE_GRACE_SECONDS: _scheduler_staleness reads the claim of the
# most recent slot, which with a single daily time can be that long ago, and
# an expired claim would read as "no scheduler ran it". DO NOT cut back to 24h.
_SCHEDULER_SLOT_CLAIM_TTL_SECONDS = 48 * 3600
_SCHEDULED_RETRY_SECONDS = 60
# How long the slot's owner keeps retrying before giving up and recording
# the skip. Also capped at the next slot (see _scheduled_retry_deadline), so a
# retry can never run into the slot after it.
_SCHEDULED_RETRY_WINDOW_SECONDS = 30 * 60


_SLOT_CLAIMED = "claimed"
_SLOT_ELSEWHERE = "elsewhere"
_SLOT_UNKNOWN = "unknown"


def _claim_scheduled_slot(slot: datetime) -> str:
    """Try to make THIS worker the owner of `slot`.

    Returns _SLOT_CLAIMED (run it, retrying the lock), _SLOT_ELSEWHERE
    (another worker owns it), or _SLOT_UNKNOWN (Redis unreachable). UNKNOWN
    makes every worker an owner, so the caller must NOT retry on it: if Redis
    came back mid-window, eight retrying owners would each take the lock in
    turn and run the pipeline eight times. On UNKNOWN the caller makes one
    attempt and records the skip, which is the behaviour before slots existed.

    If the owning worker dies mid-retry the slot is lost, same as before this
    existed; the next slot recovers it.
    """
    try:
        from core.utils import RedisClient
        r = RedisClient.get_client()
        won = r.set(
            _SCHEDULER_SLOT_KEY_PREFIX + slot.isoformat(), str(os.getpid()),
            nx=True, ex=_SCHEDULER_SLOT_CLAIM_TTL_SECONDS,
        )
        return _SLOT_CLAIMED if won else _SLOT_ELSEWHERE
    except Exception as e:
        logger.warning("[ranked_matchups] could not claim scheduled slot %s (%s); "
                       "one attempt under the run lock, no retries", slot.isoformat(), e)
        return _SLOT_UNKNOWN


def _scheduled_retry_deadline(slot: datetime, times: List[Tuple[int, int]], tz) -> datetime:
    """When the slot's owner stops retrying, in UTC: the retry window, or one
    retry interval before the NEXT slot, whichever is sooner. UTC because
    adding minutes to a zoned datetime is wall-clock arithmetic, which turns a
    30-minute window into 90 across a fall-back."""
    deadline = slot.astimezone(timezone.utc) + timedelta(seconds=_SCHEDULED_RETRY_WINDOW_SECONDS)
    nxt = _next_fire_time(times, tz, now=slot)
    if nxt is not None:
        deadline = min(deadline, nxt.astimezone(timezone.utc)
                       - timedelta(seconds=_SCHEDULED_RETRY_SECONDS))
    return deadline


# Run kinds that do a scheduled slot's whole job (refresh + apply).
_PIPELINE_RUN_KINDS = tasks.PIPELINE_RUN_KINDS


def _slot_already_covered(slot: datetime) -> bool:
    """True if a refresh + apply that STARTED at or after `slot` has already
    finished OK, so this slot's work is done and running it again would only
    repeat it.

    This is what stops a waiting owner from running a second pipeline right
    after the lock holder's: a manual Refresh + apply clicked just after the
    slot, an M3U rematch, or, during a deploy, a scheduler thread still running
    the previous version's code in another worker (the reload endpoint
    restarts threads only in the worker that serves it; the rest keep theirs
    until the container restarts). A FAILED run does not cover the slot."""
    last = tasks.read_last_run() or {}
    if last.get("kind") not in _PIPELINE_RUN_KINDS or last.get("status") != "ok":
        return False
    started = parse_iso_utc(last.get("started_at"))
    return started is not None and started >= slot.astimezone(timezone.utc)


def _run_scheduled_slot(plugin_ref, stop_event, settings: Dict[str, Any],
                        slot: datetime, times: List[Tuple[int, int]], tz, *, run_pipeline=None) -> bool:
    """Run the scheduled auto_pipeline for `slot` once, across all workers.

    Returns True only if the stop event fired while waiting (the caller
    exits). Every wait goes through _scheduler_sleep so a retrying scheduler
    holds no DB connection (#82/#136), and settings are re-read after each
    wait for the same reason the loop re-reads them after its long sleep
    (#223): a user can turn auto-refresh off while the run is waiting.
    """
    run_pipeline = run_pipeline or tasks.run_scheduled_pipeline
    woke = datetime.now(timezone.utc)  # before the claim, which can stall on Redis
    claim = _claim_scheduled_slot(slot)
    if claim == _SLOT_ELSEWHERE:
        logger.info("[ranked_matchups] scheduled slot %s is owned by another worker",
                    slot.isoformat())
        return False
    deadline = _scheduled_retry_deadline(slot, times, tz)
    # Said when the run is given up WITHOUT an attempt because it is already
    # past the deadline. DO NOT use _run_lock_unavailable_reason for that case:
    # nothing tried the lock, and with it free that read "the run lock could
    # not be taken, and is free now". Blame the wake only if the wake WAS late:
    # the slot claim can itself stall past a short deadline (Dispatcharr's
    # RedisClient retries its connect before giving up).
    late = (f"the scheduler woke after {deadline.isoformat()}, too late to start it"
            if woke > deadline else
            f"it was already past {deadline.isoformat()} when it could have started")
    if claim == _SLOT_UNKNOWN:
        if datetime.now(timezone.utc) <= deadline:
            run_pipeline(settings)
        else:
            tasks.record_skipped_run(tasks.SCHEDULED_RUN_KIND, late)
        return False
    attempted = False
    while True:
        # Checked BEFORE each attempt too, so a late wake never starts this
        # slot's run past its deadline (into the next slot's time).
        if datetime.now(timezone.utc) <= deadline:
            attempted = True
            if run_pipeline(settings, record_skip=False):
                return False
        if datetime.now(timezone.utc) + timedelta(seconds=_SCHEDULED_RETRY_SECONDS) > deadline:
            reason = _run_lock_unavailable_reason() if attempted else late
            logger.warning(
                "[ranked_matchups] scheduled run for %s did NOT run (deadline %s): %s. "
                "The next scheduled time picks it up.",
                slot.isoformat(), deadline.isoformat(), reason)
            tasks.record_skipped_run(tasks.SCHEDULED_RUN_KIND, reason)
            return False
        logger.info("[ranked_matchups] scheduled run for %s waiting %ds for the run lock",
                    slot.isoformat(), _SCHEDULED_RETRY_SECONDS)
        if _scheduler_sleep(stop_event, _SCHEDULED_RETRY_SECONDS):
            return True
        settings = plugin_ref.get_current_settings()
        if not settings.get("auto_refresh_enabled", False):
            return False
        if _slot_already_covered(slot):
            logger.info("[ranked_matchups] scheduled run for %s not needed: a refresh + "
                        "apply that started after it has finished", slot.isoformat())
            return False


_SCHEDULER_LOCK_KEY = f"plugins:{PLUGIN_KEY}:scheduler:lock"

# Lock TTL. Must comfortably exceed the LONGEST a single run can legitimately
# hold the lock, because on expiry another worker starts a second, concurrent
# run against the same channels and EPG rows.
#
# The budget: auto_pipeline is refresh (out of process, capped at
# tasks._SUBPROCESS_TIMEOUT_SECONDS = 25 min) FOLLOWED BY an inline apply. Apply
# resolves every per-game LLM description and SportsDB logo in a pre-pass before
# opening its transaction (#136), and those are per-game network calls:
# ANTHROPIC_TIMEOUT_S=30 plus SportsDB 10s search + 15s download, times
# max_games. At the default max_games of 25 the LLM pre-pass alone is up to
# 12.5 min, so the old 30-minute TTL left only 5 minutes of headroom over the
# subprocess cap and could be exceeded at DEFAULT settings. 90 minutes covers
# 25 min refresh + a fully-timing-out apply pre-pass with real margin.
#
# DO NOT lower this below _SUBPROCESS_TIMEOUT_SECONDS plus the worst-case apply
# pre-pass; see _resolve_max_games, which clamps max_games against this budget.
_SCHEDULER_LOCK_TTL_SECONDS = 90 * 60

# Atomic compare-and-delete. Plain get-then-delete is racy: the lock can expire
# and be re-acquired between the two calls, which is the exact bug this replaces.
_RELEASE_LOCK_LUA = """
if redis.call('get', KEYS[1]) == ARGV[1] then
    return redis.call('del', KEYS[1])
end
return 0
"""


def _action_reap_locked(settings: Dict[str, Any], task_id: str = "reap_now") -> Dict[str, Any]:
    """HTTP/scheduler-facing reap: takes the cross-worker lock, runs the body
    OUT OF PROCESS. `task_id` names the trigger in the lock's holder record
    (#239): the reaper loop passes its own, the Reap now button keeps the
    default.

    Reaping deletes Channels, ChannelStreams and EPGData and then re-applies,
    so it is exactly as destructive as apply and races it just as badly. It
    therefore takes the SAME lock rather than a reaper-specific one: two
    different mutexes would let a reap and an apply run concurrently against
    the same channels, which is the race #155 was filed for.

    Out of process for the reason documented on _action_apply_locked: apply's
    bulk DB writes wedged a gevent worker even after the transaction was
    shrunk to sub-second, and reap ends by calling apply.
    """
    token = _try_acquire_scheduler_lock("reap", task_id)
    if not token:
        return {
            "status": "ok",
            "lock_busy": True,
            "message": f"Skipping this reap: {_run_lock_unavailable_reason()}.",
        }
    try:
        return tasks.run_pipeline_subprocess(tasks.ACTION_REAP, settings)
    finally:
        _release_scheduler_lock(token)


_REAPER_REGISTRY_KEY = "_dispatcharr_ranked_matchups_reaper_state"

# Longest a parked reaper will sleep. The loop normally wakes at the earliest
# pending expiry, which is precise; this cap is the heartbeat that recovers
# from an empty or unreadable cache, and it bounds how stale the computed
# deadlines can get after a refresh rewrites them.
_REAPER_MAX_SLEEP_SECONDS = 30 * 60

# Backoff after a tick that could not do its work. Without it an overdue game
# clamps _next_reap_delay to its 1s floor, so a reaper blocked behind a long
# refresh would ask Redis for the lock once a second, from every worker, for
# the whole run.
_REAPER_BACKOFF_SECONDS = 60


def _reaper_registry():
    reg = sys.modules.get(_REAPER_REGISTRY_KEY)
    if reg is None:
        reg = types.ModuleType(_REAPER_REGISTRY_KEY)
        reg.thread = None
        reg.stop_event = None
        sys.modules[_REAPER_REGISTRY_KEY] = reg
    return reg


def _next_reap_delay(settings: Dict[str, Any]) -> float:
    """Seconds until the earliest pending expiry, clamped to the heartbeat.

    Returns the cap when nothing is pending, so a quiet cache costs one cheap
    wake-up every half hour rather than a busy loop.
    """
    remove_after = _reap_settings(settings)
    if remove_after <= 0:
        return float(_REAPER_MAX_SLEEP_SECONDS)
    try:
        games = _read_cache().get("games") or []
    except Exception:
        return float(_REAPER_MAX_SLEEP_SECONDS)
    now = datetime.now(timezone.utc)
    soonest = None
    for g in games:
        reap_at = _game_reap_at_utc(g, remove_after)
        if reap_at is None:
            continue
        if soonest is None or reap_at < soonest:
            soonest = reap_at
    if soonest is None:
        return float(_REAPER_MAX_SLEEP_SECONDS)
    # Never return <= 0: a past-due game must still round-trip through one
    # sleep so a failing reap cannot spin the thread against the lock.
    return max(1.0, min((soonest - now).total_seconds(), _REAPER_MAX_SLEEP_SECONDS))


# How often the reaper loop wakes at the latest, so a stop planned by an apply
# in another worker is noticed well before its time (the loop otherwise sleeps
# until the next reap, which can be hours away).
_HANDOFF_RECHECK_SECONDS = 60


def _cached_live_starts() -> Tuple[Dict[str, Optional[datetime]], set]:
    """What the cache says NOW about each game, for _run_due_stops: (marker ->
    the start of its live block, from the games; the markers only the bench
    lists). The FIRST row of a marker wins, as apply keeps it
    (_unique_by_marker). A cache that cannot be read this way (not a list, a
    row that is not a mapping) yields nothing rather than raising: an
    exception here ended the reaper's pass, and a stop that came due
    meanwhile was lost to its grace window. Nothing known means the stops run
    as planned, as before this check existed."""
    starts: Dict[str, Optional[datetime]] = {}
    benched: set = set()
    try:
        cache = _read_cache()
        for key in ("games", "bench"):
            rows = cache.get(key)
            for g in (rows if isinstance(rows, list) else []):
                if not isinstance(g, dict):
                    continue
                marker = _build_marker_key(g)
                if marker in starts or marker in benched:
                    continue
                if key == "bench":
                    benched.add(marker)
                    continue
                start_dt = parse_iso_utc(g.get("start_time_utc"))
                starts[marker] = _live_window(g, start_dt)[0] if start_dt is not None else None
    except Exception:
        logger.exception("[ranked_matchups] handoff check could not read the cache")
        return {}, set()
    return starts, benched


def _run_due_stops(settings: Dict[str, Any], now: Optional[datetime] = None) -> int:
    """Stop our running recordings whose planned handoff time has come (#216
    phase C). Every worker's reaper loop runs this; each stop is a locked,
    idempotent write, so the first worker stops it and the rest find a
    recording that is no longer "recording" and skip it.

    The taker's channel must have a stream: if it still has none, the holder
    keeps recording rather than handing its slot to a game that cannot be
    recorded. Only I/O, so it is safe on the gevent hub (no subprocess)."""
    now = now or datetime.now(timezone.utc)
    from . import recording_finals
    try:
        final_stops = recording_finals.check(sys.modules[__name__], settings, now=now, scheduled=True)
    except Exception as exc:
        logger.warning('[ranked_matchups] ESPN final checks unavailable (%s)', type(exc).__name__)
        final_stops = 0
    due = recording_policy.due_stops(_read_stops(), now)
    if not due:
        return final_stops
    from django.db import transaction
    from apps.channels.models import Channel, ChannelStream, Recording
    from apps.epg.models import ProgramData
    tz = _resolve_tz(settings.get("local_timezone", "UTC"))
    done = 0
    for rid, entry in due:
        try:
            with transaction.atomic():
                rec = Recording.objects.select_for_update().filter(pk=int(rid)).first()
                if rec is None or recording_policy.rec_marker(rec) != entry.get("marker"):
                    continue
                # Re-read the entry now that the row is locked: an apply may have
                # replaced the stops file since this pass read it.
                if _read_stops().get(rid) != entry:
                    continue
                if not recording_policy.is_in_progress(rec):
                    continue
                taker = entry.get("taker") or ""
                taker_ch = Channel.objects.filter(tvg_id=taker).first() if taker else None
                if taker_ch is None or not ChannelStream.objects.filter(channel=taker_ch).exists():
                    logger.warning(
                        "[ranked_matchups] handoff for recording %s skipped: %s has no "
                        "stream yet, so the current recording keeps its slot", rid,
                        entry.get("taker_name") or taker or "?")
                    continue
                # The taker must still be set to record: a stops entry can
                # outlive its plan (an apply that failed before rewriting the
                # file), and stopping for a game that will not record just
                # loses the rest of this one.
                taker_recs = Recording.objects.filter(
                    **{f"custom_properties__{recording_policy.MARKER_KEY}": taker})
                if not any(not recording_policy.is_terminal(r) for r in taker_recs):
                    logger.warning(
                        "[ranked_matchups] handoff for recording %s skipped: %s is no "
                        "longer set to record", rid, entry.get("taker_name") or taker)
                    continue
                # The taker must still start when the plan said. DO NOT trust
                # the taker's scheduled recording for that: a refresh that
                # moved the game later leaves the row at its old time until
                # the next apply moves it, and the reaper runs in between (the
                # apply's network pre-pass alone can take minutes). It stopped
                # the holder for a game now hours away (batch interaction
                # review). A taker the cache does not list (a source outage,
                # #224) gives no sign the handoff moved, so it still runs.
                # Read here, per stop, with the holder locked, so a refresh
                # that lands mid-pass is seen. A benched taker is no longer
                # planned (apply cancels its recording), so it gets no slot.
                cached_starts, benched = _cached_live_starts()
                if taker in benched:
                    logger.warning(
                        "[ranked_matchups] handoff for recording %s skipped: %s is on the "
                        "bench now; the next apply replans it", rid,
                        entry.get("taker_name") or taker)
                    continue
                taker_start = cached_starts.get(taker)
                planned_at = recording_policy.entry_at(entry)
                if taker_start is not None and planned_at is not None and taker_start > planned_at:
                    logger.warning(
                        "[ranked_matchups] handoff for recording %s skipped: %s now starts "
                        "at %s, after the planned handoff; the next apply replans it", rid,
                        entry.get("taker_name") or taker,
                        taker_start.astimezone(tz).strftime("%-I:%M %p"))
                    continue
                cp = recording_policy.stopped_properties(rec.custom_properties, now, taker)
                if cp is None:
                    continue
                rec.custom_properties = cp
                # The same write Dispatcharr's own Stop makes; update_fields is
                # right here (no time change, nothing to reschedule).
                rec.save(update_fields=["custom_properties"])
                ch = rec.channel
                if ch is not None and ch.epg_data_id:
                    until = now.astimezone(tz).strftime("%-I:%M %p")
                    for p in ProgramData.objects.filter(epg_id=ch.epg_data_id, end_time__gt=now,
                                                        title__startswith=recording_policy.DOT):
                        ProgramData.objects.filter(pk=p.pk).update(
                            title=recording_policy.strip_dot(p.title),
                            description=recording_policy.stopped_description(
                                p.description or "", until, entry.get("taker_name") or taker),
                        )
                done += 1
                logger.info("[ranked_matchups] handoff: stopped recording %s for %s",
                            rid, entry.get("taker_name") or taker)
        except Exception:
            logger.exception("[ranked_matchups] handoff for recording %s failed", rid)
    if done:
        _invalidate_epg_output_cache()
    return done + final_stops


# ---------- rematch after an M3U update ----------
#
# Matching is a snapshot taken at refresh time, but providers post and RENAME
# their event feeds on their own clock. Many reuse a fixed set of slots
# ("ESPN UNLTD 052", "NCAAF 009") and rename each one per game, so a slot that
# named another event at the last refresh can name tonight's game after the
# next M3U refresh (or stop naming the game it was matched to). Between
# scheduled refreshes nothing noticed. Measured 2026-10-10: an M3U on a
# 12-hour refresh renamed its slots to a noon game at 12:22, the curated
# channel stayed a zero-stream placeholder (a 503 when tuned), and it took a
# manual Refresh + apply to attach the feeds.
#
# So the reaper loop (already awake every few minutes in every worker) checks
# whether any active M3U account has refreshed since our last refresh while a
# curated game is live or about to start, and if so runs the auto_pipeline
# once. A full refresh rather than a rematch-only pass, because matching needs
# the scored slate and the same apply path; it costs a few minutes of one
# subprocess.
#
# ONE cooldown key for every worker and every M3U refresh, set when a rematch
# starts. A successful run moves the cache's match time past the M3U refresh,
# which is what stops a repeat; the cooldown bounds the rest. After a success
# it is SHORT, so a second M3U update minutes later (another feed for a live
# game) is picked up promptly; after a failure it is an hour, so a broken
# pipeline is not re-run on every M3U refresh. DO NOT key it per M3U refresh
# time instead: an M3U refreshing every few minutes while the pipeline fails
# would then start a full failing pipeline for every refresh.
_REMATCH_COOLDOWN_KEY = f"plugins:{PLUGIN_KEY}:m3u_rematch:cooldown"
_REMATCH_COOLDOWN_SECONDS = 60 * 60
_REMATCH_COOLDOWN_AFTER_OK_SECONDS = 15 * 60
# A game that kicked off this long ago may still be on (overtime, a long
# baseball game); one further away than LOOKAHEAD gets a scheduled refresh first.
_REMATCH_LOOKBACK_SECONDS = 4 * 3600
_REMATCH_LOOKAHEAD_SECONDS = 6 * 3600


def _match_snapshot_time(cache: Dict[str, Any]) -> Optional[datetime]:
    """When the cached matches were taken: matched_at (stamped as matching
    began), else refreshed_at for a cache written before matched_at existed."""
    return parse_iso_utc(cache.get("matched_at")) or parse_iso_utc(cache.get("refreshed_at"))


def _latest_m3u_refresh() -> Optional[datetime]:
    """When an active M3U account last refreshed successfully, or None.

    M3UAccount.updated_at is "Time when this account was last successfully
    refreshed" in Dispatcharr: the model's save() keeps auto_now off it, and
    m3u/tasks.py sets it only on the success path. DO NOT use status (it
    flips to fetching mid-refresh) or Stream.updated_at (bumped per changed
    stream, and there are thousands)."""
    from django.db.models import Max
    from apps.m3u.models import M3UAccount
    return (M3UAccount.objects.filter(is_active=True, updated_at__isnull=False)
            .aggregate(m=Max("updated_at"))["m"])


def _games_in_rematch_window(games: List[Dict[str, Any]], now: datetime) -> List[Dict[str, Any]]:
    """Curated games that are live or start soon enough that a new feed
    matters before the next scheduled refresh. Matched games count too: a
    renamed slot can take a matched game's feed away."""
    lo = now - timedelta(seconds=_REMATCH_LOOKBACK_SECONDS)
    hi = now + timedelta(seconds=_REMATCH_LOOKAHEAD_SECONDS)
    out = []
    for g in games:
        dt = parse_iso_utc(g.get("start_time_utc"))
        if dt is not None and lo <= dt <= hi:
            out.append(g)
    return out


def _maybe_rematch_after_m3u(settings: Dict[str, Any], now: Optional[datetime] = None, *, run_pipeline=None) -> bool:
    """Run the auto_pipeline when an M3U refresh landed after our matches were
    taken, while a curated game is in the window. Returns True if it ran.

    Gated on auto_refresh_enabled: a user who turned scheduled runs off has
    asked for no background refreshes. One run across all workers per
    cooldown (see _REMATCH_COOLDOWN_KEY): 15 minutes after a success, an hour
    after a failure, so a broken refresh is retried at most hourly.
    Redis unreachable means no run: this is destructive work and the schedule
    still covers it.
    """
    if not settings.get("auto_refresh_enabled", False):
        return False
    now = now or datetime.now(timezone.utc)
    cache = _read_cache()
    matched = _match_snapshot_time(cache)
    if matched is None:
        return False
    stamp = _latest_m3u_refresh()
    if stamp is None or stamp <= matched:
        return False
    soon = _games_in_rematch_window(cache.get("games") or [], now)
    if not soon:
        return False
    key = _REMATCH_COOLDOWN_KEY
    try:
        from core.utils import RedisClient
        r = RedisClient.get_client()
        if not r.set(key, str(os.getpid()), nx=True, ex=_REMATCH_COOLDOWN_SECONDS):
            return False
    except Exception as e:
        logger.warning("[ranked_matchups] M3U rematch not started, Redis unavailable: %s", e)
        return False
    tz = _resolve_tz(settings.get("local_timezone", "UTC"))
    logger.info(
        "[ranked_matchups] M3U refreshed at %s, after the last match at %s, with %d "
        "curated game(s) live or starting soon; running Refresh + apply to pick up "
        "new or renamed feeds",
        _fmt_run_time(stamp.isoformat(), tz), _fmt_run_time(matched.isoformat(), tz),
        len(soon))
    ran = (run_pipeline or tasks.run_m3u_rematch_pipeline)(settings)
    if ran is None:  # queued on v3; the action adjusts its cooldown on completion
        return True
    last = tasks.read_last_run() or {}
    _finish_m3u_rematch(ran, last if last.get("kind") == "m3u_rematch" else {}, r)
    return bool(ran)


def _finish_m3u_rematch(ran, result, redis_client=None):
    """Apply the cooldown to this run's outcome, never a previously queued run."""
    try:
        if redis_client is None:
            from core.utils import RedisClient
            redis_client = RedisClient.get_client()
        if ran:
            if result.get('status') == 'ok':
                redis_client.expire(_REMATCH_COOLDOWN_KEY, _REMATCH_COOLDOWN_AFTER_OK_SECONDS)
        else:
            redis_client.delete(_REMATCH_COOLDOWN_KEY)
    except Exception:
        pass  # the hour-long cooldown stands; the schedule still runs


def _reaper_loop(plugin_ref, stop_event):
    """Remove finished games from the guide between refreshes (#196).

    SLEEPS UNTIL THE NEXT KNOWN EXPIRY rather than polling on a fixed
    interval. There is no "game ended" event to subscribe to (Dispatcharr's
    hooks fire on stream and feed activity, not on a game clock), and a
    per-channel threading.Timer would die with its uWSGI worker AND duplicate
    across workers, since the plugin is instantiated once per worker. Deriving
    the deadline from the persisted cache on every tick gives a timer's
    precision with a poll's robustness, and it self-heals after a restart.

    Mirrors _scheduler_loop's lifecycle exactly: its own stop_event in the
    reload-stable registry, and every park through _scheduler_sleep so a
    parked thread holds no DB connection (#82/#136).
    """
    try:
        while not stop_event.is_set():
            try:
                settings = plugin_ref.get_current_settings()
                reap_on = _reap_settings(settings) > 0
                now = datetime.now(timezone.utc)
                # Wake for whichever comes first: the next reap, the next
                # planned live stop (#216 phase C), or the recheck that picks up
                # stops planned since this loop last looked.
                delays = [float(_HANDOFF_RECHECK_SECONDS)]
                reap_delay = _next_reap_delay(settings) if reap_on else None
                if reap_delay is not None:
                    delays.append(reap_delay)
                stop_delay = recording_policy.next_stop_delay(_read_stops(), now)
                if stop_delay is not None:
                    delays.append(stop_delay)
                delay = max(1.0, min(delays))
                logger.debug("[ranked_matchups] reaper sleeping %.0fs", delay)
                if _scheduler_sleep(stop_event, delay):
                    return
                settings = plugin_ref.get_current_settings()
                _run_due_stops(settings)
                # Never raises. Catches a scheduler thread that died while
                # this one lives; one log line per missed slot (#252).
                _warn_if_scheduler_stale(settings)
                try:
                    tasks.health.report_refresh(settings)
                except Exception as exc:
                    logger.warning("[ranked_matchups.health] refresh check failed (%s)", type(exc).__name__)
                # Its own try: a failure here must not cost this tick's reap.
                try:
                    _maybe_rematch_after_m3u(settings)
                except Exception:
                    logger.exception("[ranked_matchups] M3U rematch check failed")
                if reap_delay is None or delay + 1 < reap_delay:
                    continue
                result = _action_reap_locked(settings, task_id=f"reaper-{os.getpid()}")
                if result.get("reaped") or result.get("promoted"):
                    logger.info(
                        "[ranked_matchups] reaper: %s", result.get("message", ""),
                    )
                # A tick that could not finish its work must NOT come straight
                # back: an overdue game pins the next delay to its 1s floor, so
                # retrying immediately turns a blocked reaper into a per-second
                # lock poll from every worker.
                if (result.get("lock_busy")
                        or result.get("apply_pending")
                        or str(result.get("status", "")).lower() == "error"):
                    if _scheduler_sleep(stop_event, _REAPER_BACKOFF_SECONDS):
                        return
            except Exception:
                logger.exception("[ranked_matchups] reaper loop crashed; sleeping 10m")
                if _scheduler_sleep(stop_event, 600):
                    return
    finally:
        _scheduler_close_db()


def _process_label() -> str:
    """Which process this is, for the lock's holder record (#239).

    The plugin runs in more processes than the uwsgi workers: every process
    whose Django start discovers plugins builds a Plugin and starts its
    threads, Celery workers and daphne included, and those keep whatever code
    they loaded until the container restarts. A pid alone does not say which
    of them holds the lock.

    The label is copied into Redis, the log, toasts and last_run.json, so it
    is built from an ALLOWLIST, never from arbitrary argv: the program name,
    any script name (`manage.py`), the Celery and Django subcommands that say
    which process this is, and a Celery `-Q` queue list. DO NOT loosen this to
    "short arguments" or "arguments that look like flags": `-p hunter2` and
    `--token=abc` are both short, and a `manage.py shell -c "<script>"` exec
    can carry anything."""
    wid = _uwsgi_worker_id()
    if wid is not None:
        return f"uwsgi worker {wid}" if wid > 0 else "uwsgi (not a worker)"
    argv = [str(a) for a in (sys.argv or [])]
    if not argv:
        return "?"
    parts = [os.path.basename(argv[0])]
    for prev, arg in zip(argv[1:], argv[2:] + [""]):
        if _SCRIPT_NAME_RE.fullmatch(os.path.basename(prev)):
            parts.append(os.path.basename(prev))
        elif prev in _PROCESS_LABEL_WORDS:
            parts.append(prev)
            if prev == "-Q" and _QUEUE_LIST_RE.fullmatch(arg):
                parts.append(arg)
    return " ".join(parts)[:120] or "?"


def _uwsgi_worker_id() -> Optional[int]:
    """uwsgi.worker_id() when this process runs inside uwsgi, else None.

    The `uwsgi` module is built into the uwsgi binary's embedded interpreter
    and exists nowhere else: measured on Tower 2026-10-11, the venv python
    that runs Celery, daphne and manage.py finds no `uwsgi` module (pip's
    uWSGI ships only `uwsgidecorators.py`, which imports it). So this, NOT an
    environment variable, is the test. DO NOT switch to UWSGI_* variables:
    uwsgi exports UWSGI_ORIGINAL_PROC_NAME and UWSGI_RELOADS to its
    attach-daemons, so Celery and daphne carry them and the workers do not.

    0 is the master (or a mule), 1..N a worker. A uwsgi process whose id
    cannot be read returns 0 too, so callers treat it as "not certainly a
    worker"."""
    try:
        import uwsgi  # type: ignore[import-not-found]  # only importable under uwsgi
    except ImportError:
        return None
    try:
        return int(uwsgi.worker_id())
    except Exception:  # noqa: BLE001 - any failure means "cannot tell"
        return 0


# Programs whose processes run plugin discovery but serve no plugin requests:
# Celery's worker_process_init discovers in every prefork child and in the
# thread-pool worker, daphne at Django start. None of them may run the
# scheduler or the reaper (#252).
_THREADLESS_PROGRAMS = frozenset({"celery", "daphne"})
# Programs that serve Dispatcharr's web app outside uwsgi (the legacy
# entrypoint.aio.sh runs gunicorn). They run the threads, as uwsgi workers do.
_WEB_SERVER_PROGRAMS = frozenset({"gunicorn"})


def _program_name(argv: Sequence[str]) -> str:
    """The program a process was started as: argv[0]'s basename, or the
    package for `python -m <pkg>` (argv[0] is then <pkg>/__main__.py)."""
    if not argv:
        return ""
    first = str(argv[0])
    name = os.path.basename(first)
    if name == "__main__.py":
        name = os.path.basename(os.path.dirname(first))
    return name


def _thread_host() -> Tuple[bool, bool]:
    """Should THIS process run the scheduler and reaper? (start, certain).

    Only the processes that serve plugin requests run them: uwsgi workers (or
    gunicorn / runserver, where Dispatcharr is served that way). Before #252
    every process that ran plugin discovery started both threads: every
    Celery prefork child, the Celery thread worker, daphne and any
    `manage.py` exec. Those copies took part in every scheduled slot on code
    the plugin reload never reaches, and a Celery copy that won a slot logged
    nothing, because Celery drops this plugin's INFO lines.

    A WRONG "no" here means no scheduler anywhere, which is worse than an
    extra copy (the slot claim makes an extra copy harmless). So only
    processes positively identified as non-serving decline; anything the
    function cannot place (uwsgi with worker id 0, an unknown program)
    STARTS the threads and returns certain=False so the caller logs a
    WARNING. DO NOT invert that default to "decline unless sure". The
    pipeline child is handled before this is called (PIPELINE_CHILD_ENV)."""
    wid = _uwsgi_worker_id()
    if wid is not None:
        return True, wid > 0
    argv = [str(a) for a in (sys.argv or [])]
    prog = _program_name(argv)
    if prog in _THREADLESS_PROGRAMS:
        return False, True
    if prog in _WEB_SERVER_PROGRAMS:
        return True, True
    if prog == "manage.py":
        return (len(argv) > 1 and argv[1] == "runserver"), True
    return True, False


# ---------- is any scheduler running at all? (#252) ----------
#
# With the threads confined to uwsgi workers, a detection that is wrong
# everywhere would leave NO scheduler running, and nothing else would say so:
# the guide just stops changing. So the claim every firing scheduler makes
# (_claim_scheduled_slot) doubles as a heartbeat. If the most recent slot that
# should have fired (allowing the grace below) has no claim, no process ran
# its scheduler then, and Show current state and the log say so.
#
# The watch key records WHEN this check started expecting claims for the
# current schedule, so a fresh install, a Redis restart, or a schedule just
# turned on or changed does not count slots from before it as missed.
_SCHEDULER_WATCH_KEY = f"plugins:{PLUGIN_KEY}:scheduler:watch"
# A scheduler claims its slot the moment it wakes; this covers a late wake
# and Dispatcharr's RedisClient retrying its connect.
_SCHEDULER_STALE_GRACE_SECONDS = 15 * 60


def _scheduler_staleness(settings: Dict[str, Any],
                         now: Optional[datetime] = None) -> Optional[str]:
    """A WARNING line when no scheduler claimed the most recent slot it should
    have, else None. None also when the answer is unknown (Redis unreachable:
    Show current state already reports that through the run lock line).

    `settings` must resolve auto_refresh_enabled, scheduled_times and
    local_timezone as the scheduler does, which the context settings
    (manifest defaults merged in) and the raw stored dict both do, because
    the scheduler falls back to the manifest defaults. Never raises."""
    try:
        enabled = bool(settings.get("auto_refresh_enabled", False))
        tz = _resolve_tz(settings.get("local_timezone", "UTC"))
        times = _parse_scheduled_times(
            settings.get("scheduled_times", _DEFAULT_SCHEDULED_TIMES), quiet=True)
        now_utc = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        from core.utils import RedisClient
        # ONE connect attempt. DO NOT use get_client()'s default retries:
        # Dispatcharr's RedisClient sleeps 1+2+4+8 s between them when Redis
        # is down, and this status line runs inside Show current state (after
        # _read_run_lock has already waited that out once) and inside Celery's
        # worker_process_init. A failed attempt is not cached, so the next
        # caller retries normally; a live client is cached whatever the args.
        r = RedisClient.get_client(max_retries=1)
        if r is None:
            return None
        # Built from RESOLVED values: the reaper reads the raw stored dict and
        # Show current state the merged one, and two spellings of the same
        # schedule would otherwise keep resetting each other's watch.
        sig = json.dumps([enabled, times, str(tz)])
        watch: Dict[str, Any] = {}
        try:
            raw = r.get(_SCHEDULER_WATCH_KEY)
            watch = json.loads(raw) if raw else {}
        except ValueError:
            watch = {}
        if not isinstance(watch, dict) or watch.get("sig") != sig:
            r.set(_SCHEDULER_WATCH_KEY, json.dumps({"sig": sig, "since": now_utc.isoformat()}))
            return None
        if not enabled or not times:
            return None
        expected = _previous_fire_time(
            times, tz, now_utc - timedelta(seconds=_SCHEDULER_STALE_GRACE_SECONDS))
        since = parse_iso_utc(watch.get("since"))
        if expected is None or since is None or since > expected.astimezone(timezone.utc):
            return None
        if r.exists(_SCHEDULER_SLOT_KEY_PREFIX + expected.isoformat()):
            return None
        # A SCHEDULED run in progress can be the scheduler itself, still
        # inside an earlier slot's pipeline when this one came due (a single
        # worker with close-together times): busy, not missing. Only that
        # kind: a manual run or a reap holding the lock says nothing about
        # whether any scheduler is alive, and would otherwise hide a dead one
        # for as long as people keep clicking.
        holder = r.get(_SCHEDULER_LOCK_KEY)
        try:
            holder_kind = json.loads(holder).get("kind") if holder else None
        except (ValueError, AttributeError):
            holder_kind = None
        if holder_kind == tasks.SCHEDULED_RUN_KIND:
            return None
        # The same case once that run has ended: the busy scheduler picks its
        # next slot from the run's END (_next_fire_time from now), so it never
        # claims the slot it was busy through. A scheduled run that started
        # before `expected` and finished after it (less a minute for the lock
        # release and cleanup after finished_at is stamped) accounts for the
        # missing claim; the next slot is judged on its own. A finish in the
        # FUTURE is a bad clock or file, never a finished run: it must not
        # hide every later slot.
        last = tasks.read_last_run() or {}
        if last.get("kind") == tasks.SCHEDULED_RUN_KIND:
            began = parse_iso_utc(last.get("started_at"))
            ended = parse_iso_utc(last.get("finished_at"))
            due = expected.astimezone(timezone.utc)
            if (began is not None and ended is not None and ended <= now_utc
                    and began <= due <= ended + timedelta(seconds=60)):
                return None
    except Exception:  # noqa: BLE001 - a status line must never break its caller
        return None
    when = _fmt_run_time(expected.astimezone(timezone.utc).isoformat(), tz)
    return (
        f"WARNING: no scheduler started the {when} run: no process claimed that "
        "slot, so automatic Refresh + apply may not be running anywhere. If "
        "Dispatcharr was not running then, the next scheduled run clears this; "
        "otherwise check the log for 'scheduler thread started' (one per uwsgi "
        "worker) and restart Dispatcharr."
    )


def _warn_if_scheduler_stale(settings: Dict[str, Any]) -> None:
    """Log _scheduler_staleness at WARNING, once per missed slot per process.

    Called on every reaper tick, and from Plugin.__init__ in the processes
    that start no threads (Celery's WARNING lines reach the log, its INFO
    lines do not), so a scheduler that is missing everywhere is still
    reported by the processes that are not supposed to run one."""
    line = _scheduler_staleness(settings)
    reg = _scheduler_registry()
    if line is None or getattr(reg, "stale_warned", None) == line:
        return
    reg.stale_warned = line
    logger.warning("[ranked_matchups] %s (pid=%s, %s)", line[len("WARNING: "):],
                   os.getpid(), _process_label())


# What _process_label may copy out of argv. See its docstring.
_PROCESS_LABEL_WORDS = frozenset({"worker", "beat", "shell", "-Q"})
_QUEUE_LIST_RE = re.compile(r"[A-Za-z0-9_,]{1,40}")
_SCRIPT_NAME_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,40}\.py")


def _new_lock_value(kind: str, task_id: str, version: Optional[str] = None) -> str:
    """The VALUE stored under the run lock: who holds it, as JSON (#239).

    It used to be a bare uuid, so a run that found the lock held could only
    say "another refresh / auto_pipeline is in flight, or Redis is
    unreachable", and a 16:00 slot waited seven minutes on a holder nothing
    could name. The value is still unique per acquire (the `token` field), and
    the WHOLE string is what release compares, so the compare-and-delete
    ownership guarantee is unchanged."""
    return json.dumps({
        "token": uuid.uuid4().hex,
        "kind": kind,
        "task_id": task_id or "",
        "pid": os.getpid(),
        "process": _process_label(),
        "thread": threading.current_thread().name,
        "version": version or Plugin.version,
        "acquired_at": datetime.now(timezone.utc).isoformat(),
    }, sort_keys=True)


def _parse_lock_value(raw: Any) -> Optional[Dict[str, Any]]:
    """The holder record from a lock value, or None for a value that is not
    one: a bare token written by a plugin version from before #239 (still
    possible in any process the reload did not reach), or garbage."""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    try:
        rec = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return rec if isinstance(rec, dict) else None


def _fmt_duration(seconds: float) -> str:
    seconds = max(0, int(seconds))
    if seconds < 60:
        return f"{seconds}s"
    minutes, secs = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m {secs:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02d}m"


def _describe_lock_holder(raw: Any, now: Optional[datetime] = None) -> str:
    """One line naming whoever holds the run lock, for logs and toasts.

    NEVER raises: it runs on the contended path of a daemon thread (and inside
    Show current state and the busy apply toast), and the value it reads was
    written by whichever plugin version, in whichever process, took the lock."""
    try:
        return _describe_lock_record(raw, now)
    except Exception:  # noqa: BLE001 - see docstring
        return "a holder whose lock value could not be read"


def _describe_lock_record(raw: Any, now: Optional[datetime]) -> str:
    rec = _parse_lock_value(raw)
    if rec is None:
        return ("a plugin version from before holder records (#239), so no "
                "details: likely a thread still running old code in a process "
                "the plugin reload did not reach, such as a Celery worker")
    kind = str(rec.get("kind") or "?")
    label = tasks.RUN_KIND_LABELS.get(kind, kind)
    bits = [label]
    if rec.get("task_id"):
        bits.append(f"task {rec['task_id']}")
    bits.append(f"pid {rec.get('pid', '?')} ({rec.get('process') or '?'})")
    if rec.get("version"):
        bits.append(f"plugin {rec['version']}")
    acquired = parse_iso_utc(rec.get("acquired_at"))
    if acquired is not None:
        age = ((now or datetime.now(timezone.utc)) - acquired).total_seconds()
        bits.append(f"held {_fmt_duration(age)}")
    return ", ".join(bits)


# The skip reason when nothing better is known: the Redis helper could not be
# imported, or the skip was recorded by code from before #239. One copy, shared
# by _run_lock_unavailable_reason and the Show current state skip note.
_LOCK_REASON_UNRECORDED = "another run held the lock, or Redis was unreachable"

# What _read_run_lock reports.
_LOCK_FREE = "free"
_LOCK_HELD = "held"
_LOCK_UNREACHABLE = "unreachable"
_LOCK_UNKNOWN = "unknown"


def _read_run_lock() -> Tuple[str, Optional[str]]:
    """(state, holder description) for the run lock right now. Never raises.

    UNKNOWN only when Dispatcharr's Redis helper cannot even be imported (the
    tests), which says nothing. Everything else that fails is UNREACHABLE,
    including get_client() returning None: Dispatcharr's RedisClient gives up
    after its connect retries and returns None rather than raising, so DO NOT
    read this through tasks._redis(), which folds that case into "no client"
    and would hide exactly the outage this exists to report."""
    try:
        from core.utils import RedisClient
    except ImportError:
        return _LOCK_UNKNOWN, None
    except Exception as e:  # noqa: BLE001 - the helper exists but cannot load
        return _LOCK_UNREACHABLE, str(e)
    try:
        r = RedisClient.get_client()
        if r is None:
            return _LOCK_UNREACHABLE, "no Redis connection"
        raw = r.get(_SCHEDULER_LOCK_KEY)
    except Exception as e:
        return _LOCK_UNREACHABLE, str(e)
    # `is None`, not falsiness: an EMPTY value is still a held key (SET NX
    # refuses against it), and reporting it as free would contradict the
    # refusal the caller just got.
    if raw is None:
        return _LOCK_FREE, None
    return _LOCK_HELD, _describe_lock_holder(raw)


def _run_lock_unavailable_reason() -> str:
    """Why a caller just failed to take the lock, worded to finish a sentence.
    Re-reads the lock, so the holder can have changed (or left) since the
    attempt; that is said rather than guessed."""
    state, detail = _read_run_lock()
    if state == _LOCK_HELD:
        return f"the run lock is held by {detail}"
    if state == _LOCK_UNREACHABLE:
        return "Redis is unreachable, so the run lock cannot be taken"
    if state == _LOCK_FREE:
        # Not "someone released it": a Redis blip during the attempt reads
        # the same way, and nothing here saw a holder.
        return "the run lock could not be taken, and is free now"
    return _LOCK_REASON_UNRECORDED


def _try_acquire_scheduler_lock(kind: str = "", task_id: str = "", *,
                                destructive: Optional[bool] = None) -> Optional[str]:
    """Cross-worker mutex via Redis. Returns the caller's TOKEN on success (a
    truthy string), or None if the lock is held elsewhere / we refuse to run.

    `kind` and `task_id` name the caller in the holder record stored as the
    lock's value (#239), which is what a contended attempt logs and Show
    current state prints. Use the RUN_KIND_LABELS ids (plus "apply" and
    "reap").

    Pass the returned token to _release_scheduler_lock. DO NOT stash it in a
    module global: the scheduler daemon thread and an HTTP request greenlet can
    both be in this function in the SAME worker process, so a shared global lets
    one clobber the other's token and turn its release into a silent no-op,
    leaking the lock until the TTL expires.

    The VALUE stored in Redis is unique per acquire so release can prove
    ownership. DO NOT go back to a constant: with one, a run that overruns the
    TTL deletes the lock belonging to the run that replaced it, and a third run
    then starts while the second is still writing.

    FAILS CLOSED FOR EVERY CALLER when Redis is unreachable, refresh included
    (#199). DO NOT reintroduce a fail-open path for "non-destructive" refresh:
    refresh PUBLISHES cache.json, and cache.json is what apply and reap delete
    by. A reap reads the cache, rewrites it, runs apply (which reads it AGAIN)
    and then writes its own copy back, so a refresh landing in between makes
    apply delete against a generation the reap never saw and is then erased by
    the reap's write. Redis going away mid-run is exactly when the destructive
    holder is still running, so "no lock" is not "no one is writing". The cost
    is that no refresh runs while Redis is down, which costs little: apply,
    reap and the scheduled pipeline already refuse to run then, so a refreshed
    cache could not reach the guide anyway, and Dispatcharr itself (streams,
    Celery) does not work without Redis. The refusal is logged at ERROR and
    Show current state says Redis is unreachable, so it is never silent.

    `destructive` is accepted ONLY for callers running OLDER code, and it
    changes nothing (they fail closed too). DO NOT remove it while a release
    from before #199 can be upgraded in place: a plugin reload replaces this
    module in sys.modules, but a thread that was already running is kept and
    runs the tasks.py it loaded, whose _run_under_lock imports this function
    lazily and calls it as `_try_acquire_scheduler_lock(destructive=...)`. A
    TypeError there lands after that thread has claimed the scheduled slot, so
    the slot then runs nowhere. Such a caller passes no kind: destructive=False
    was a bare refresh, True one of the refresh + apply kinds.
    """
    version = None
    if destructive is not None:
        kind = kind or ("refresh" if destructive is False else "auto_pipeline")
        task_id = task_id or "older plugin code"
        version = f"older than {Plugin.version}"
    value = _new_lock_value(kind, task_id, version)
    try:
        from core.utils import RedisClient
        r = RedisClient.get_client()
        acquired = bool(r.set(
            _SCHEDULER_LOCK_KEY, value, nx=True, ex=_SCHEDULER_LOCK_TTL_SECONDS,
        ))
    except Exception as e:
        logger.error(
            "[ranked_matchups] redis lock unavailable (%s); REFUSING to run %s "
            "unserialized (an unlocked run can publish or delete against a cache "
            "another run is using). Retry once Redis is reachable.", e, kind,
        )
        return None
    if acquired:
        logger.info("[ranked_matchups] run lock taken by %s (task %s, pid %s)",
                    kind, task_id or "-", os.getpid())
        return value
    try:
        holder = r.get(_SCHEDULER_LOCK_KEY)
        who = (_describe_lock_holder(holder) if holder is not None
               else "a run that released it before it could be read")
    except Exception as e:
        who = f"a holder that could not be read ({e})"
    logger.info(
        "[ranked_matchups] run lock wanted by %s (task %s, pid %s) is held by %s",
        kind, task_id or "-", os.getpid(), who,
    )
    return None


def _release_scheduler_lock(token: Optional[str]) -> None:
    """Release ONLY if `token` still owns the lock, via atomic compare-and-delete.

    A run that overran the TTL no longer owns the lock: the key it sees belongs
    to whoever acquired next. Deleting unconditionally there is what let a third
    run start while the second was still applying. The token check makes an
    overrun release a no-op instead.

    `token` is whatever _try_acquire_scheduler_lock returned. None means
    nothing was acquired, so there is nothing to release.
    """
    if not token:
        return
    rec = _parse_lock_value(token) or {}
    try:
        from core.utils import RedisClient
        r = RedisClient.get_client()
        released = r.eval(_RELEASE_LOCK_LUA, 1, _SCHEDULER_LOCK_KEY, token)
        if not released:
            logger.warning(
                "[ranked_matchups] scheduler lock was NOT ours at release: the run "
                "outlived the %ds TTL and another run may have started alongside it. "
                "If this recurs, the TTL or max_games needs revisiting.",
                _SCHEDULER_LOCK_TTL_SECONDS,
            )
            return
        acquired = parse_iso_utc(rec.get("acquired_at"))
        held = (_fmt_duration((datetime.now(timezone.utc) - acquired).total_seconds())
                if acquired is not None else "?")
        logger.info("[ranked_matchups] run lock released by %s (task %s) after %s",
                    rec.get("kind", "?"), rec.get("task_id") or "-", held)
    except Exception as e:
        logger.warning("[ranked_matchups] scheduler lock release failed: %s", e)


# ---------- Plugin entry ----------

# Single source of truth mapping every action id to its handler. run() dispatches
# through this, and plugin.json's "actions" must declare exactly these ids: the
# contract test (tests/test_diagnose.py) asserts the two sets match, so a manifest
# button with no handler (or a handler with no button) fails CI instead of
# silently returning "Unknown action" at runtime. Every handler has the uniform
# (settings) -> dict shape. refresh/auto_pipeline map to their ASYNC entrypoints
# (the HTTP-facing wrappers); see #84 and the run() docstring.
_ACTION_HANDLERS = {
    "refresh": _action_refresh_async,
    # Locked wrapper, NOT the bare _action_apply: see _action_apply_locked.
    "apply": _action_apply_locked,
    "auto_pipeline": _action_auto_pipeline_async,
    "rematch": _action_rematch_async,
    "show_status": _action_show_status,
    "preview_names": _action_preview_names,
    "diagnose": _action_diagnose,
    # Locked wrapper, NOT the bare _action_reap: reap deletes channels and
    # then re-applies, so it races apply exactly as apply races itself.
    "reap_now": _action_reap_locked,
    "check_feeds": _action_check_feeds,
    "check_recording_finals": _action_check_recording_finals,
}


def _read_settings_migrating() -> Optional[Dict[str, Any]]:
    """The stored settings, with the merge #208 made written into them once.

    Returns the (migrated) stored dict, or None when there is no config row or
    Dispatcharr is not importable. Raises on a DB error; callers decide.

    The runtime does not NEED the write: every reader resolves a merged
    setting through merged_settings, which falls back to the legacy keys. The
    MODAL does: it shows `value ?? field.default`, so without a stored value
    for the new field it would show "Off" for a league a legacy toggle still
    runs, and blank weights while the old tuned ones are in force. Doing it on
    every raw read too means the scheduler and reaper always see the migrated
    dict, which matters once a save has stored a new field at its default
    (only the raw dict can tell that was saved; see merged_settings).

    The write is a compare-and-swap on the whole settings JSON
    (`.filter(settings=<what we read>).update(...)`): a user saving the form
    between our read and our write makes the filter match nothing, so their
    save is never overwritten; we then re-read and return their dict, and it
    is migrated on the next read. Anything but a successful write returns
    what is STORED, never an in-memory migration, so this path and run()
    always resolve the same row. `.update()` skips signals, which is fine:
    nothing listens to PluginConfig saves for settings.
    """
    try:
        from apps.plugins.models import PluginConfig
        from django.db import transaction
    except ImportError:
        return None  # not inside Dispatcharr (tests, offline tools)
    pc = PluginConfig.objects.filter(key=PLUGIN_KEY).first()
    if pc is None:
        return None
    stored = pc.settings if isinstance(pc.settings, dict) else {}
    migrated = merged_settings.migrate_stored_settings(stored, _known_names)
    if migrated is None:
        return dict(stored)
    try:
        # A savepoint, so a failed write cannot poison a transaction the
        # loader might be running discovery inside.
        with transaction.atomic():
            written = PluginConfig.objects.filter(
                pk=pc.pk, settings=stored,
            ).update(settings=migrated)
    except Exception as e:  # noqa: BLE001
        # Return what is STORED, not the in-memory migration: run() reads the
        # stored dict too, and the two paths must resolve the same settings
        # (a saved new key at its default reads differently before and after
        # migration). The next read retries the write.
        logger.warning("[ranked_matchups] could not save migrated settings: %s", e)
        return dict(stored)
    if written:
        logger.info(
            "[ranked_matchups] migrated saved settings to the current layout "
            "(#208 merges, #358 lists and tables): %s",
            ", ".join(sorted(k for k in migrated if migrated.get(k) != stored.get(k))),
        )
        return migrated
    # Lost the race: somebody saved in between. Their dict is the truth, so
    # re-read it rather than hand back the snapshot they just replaced; it is
    # migrated on the next read.
    fresh = PluginConfig.objects.filter(pk=pc.pk).first()
    if fresh is None or not isinstance(fresh.settings, dict):
        return {}
    return dict(fresh.settings)


_MANIFEST_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "plugin.json")
_manifest_fields_cache: Optional[List[Dict[str, Any]]] = None


def _manifest_fields() -> List[Dict[str, Any]]:
    """plugin.json's `fields`, read once per module load. plugin.json is the
    ONLY home of the field list (CLAUDE.md, file map); get_fields only fills
    in options, it never declares a field of its own."""
    global _manifest_fields_cache
    if _manifest_fields_cache is None:
        with open(_MANIFEST_PATH, encoding="utf-8") as f:
            _manifest_fields_cache = json.load(f).get("fields") or []
    return _manifest_fields_cache


def _league_codes() -> Tuple[str, ...]:
    """The Leagues to record options (league codes), from the manifest, so
    the migration canonicalises a typed "epl" onto the "EPL" option. Empty
    when the manifest cannot be read: the migration then keeps names as
    typed, which every reader matches case-insensitively anyway."""
    try:
        for field in _manifest_fields():
            if field.get("id") == RECORD_LEAGUES_SETTING:
                return tuple(str(o["value"]) for o in field.get("options") or [])
    except Exception as e:  # noqa: BLE001
        logger.warning("[ranked_matchups] could not read plugin.json league codes: %s", e)
    return ()


def _known_names() -> Dict[str, Sequence[str]]:
    """The names each name-list picker offers, for the migration's case
    canonicalisation: the league codes, plus the install's profiles and
    groups when the DB answers. A failed read leaves those names as typed,
    which every reader matches case-insensitively anyway."""
    known: Dict[str, Sequence[str]] = {RECORD_LEAGUES_SETTING: _league_codes()}
    try:
        known.update(_dynamic_field_options())
    except Exception as e:  # noqa: BLE001
        logger.warning("[ranked_matchups] could not read profile and group names: %s", e)
    return known


def _dynamic_field_options() -> Dict[str, List[str]]:
    """Names that exist right now, for the multiselects whose options are the
    install's own: Channel Profiles (in Dispatcharr's order) and channel
    groups (by name, case-insensitively). Read at discovery, as Dispatcharr
    builds get_fields then; a profile or group added later shows on the next
    discovery or reload. All groups, not only ones holding streams: a user
    may demote or exclude a group before its provider fills it."""
    from apps.channels.models import ChannelGroup, ChannelProfile
    profiles = list(ChannelProfile.objects.order_by("id").values_list("name", flat=True))
    groups = sorted(ChannelGroup.objects.values_list("name", flat=True), key=str.casefold)
    return {
        _ENABLED_PROFILES_SETTING: profiles,
        _FALLBACK_ONLY_GROUPS_SETTING: groups,
        _EXCLUDED_GROUPS_SETTING: groups,
    }


def _migrate_stored_settings() -> None:
    """Discovery hook (Plugin.__init__): migrate before the plugins list is
    served, so the modal opens on migrated settings. Never raises: a failed
    migration leaves the legacy fallback in charge, which behaves identically,
    so it is logged and retried on the next discovery."""
    try:
        _read_settings_migrating()
    except Exception as e:  # noqa: BLE001
        logger.warning("[ranked_matchups] could not migrate saved settings: %s", e)


class Plugin:
    name = "Ranked Matchups (Top Games)"
    # The version the loader DISPLAYS: it prefers this class attr over
    # plugin.json's "version" (manifest only fills gaps). The version lives in
    # three places that must stay in sync (this attr, plugin.json,
    # __init__.py __version__) because plugin.json must be a static literal the
    # loader can read WITHOUT executing code, and __init__ imports plugin before
    # it defines __version__ (so this attr can't source it without a circular
    # import). tests/test_version_consistency.py enforces the three-way match;
    # if you bump one, bump all three or that test fails.
    version = "2.1.7"

    def __init__(self):
        # v3 owns the one persistent service. Every web worker still installs
        # the slate route; it uses Dispatcharr's existing HTTP server.
        if storage.managed_services():
            if os.environ.get(tasks.PIPELINE_CHILD_ENV) != "1":
                _migrate_stored_settings()
                from . import slate
                slate.install_route()
            return
        # The scheduler reads settings live from the DB on each tick rather than
        # relying on stale init-time settings.
        reg = _scheduler_registry()
        # IDEMPOTENT across the loader's per-discovery re-instantiation (#82/#136).
        # The loader re-execs plugin.py and rebuilds this Plugin on EVERY discovery
        # (discover_plugins defaults to use_cache=False). Two paths, both verified
        # live (2026-06-15):
        #   - Routine discovery (plugins-list view / run): does NOT call stop(),
        #     so the prior incarnation's scheduler is still in the reload-stable
        #     registry (#110) with is_alive()==True. We MUST leave it running:
        #     stopping+starting on every UI poll churned a thread and (pre-fix)
        #     leaked a DB connection per poll until max_connections was hit (the
        #     #82 lock-up). This early return is what prevents that churn.
        #   - The reload endpoint: the loader calls stop() FIRST (loader.py), which
        #     signals the thread (and clears reg.thread once it has exited); a
        #     signaled thread is not running (_thread_running), so we fall
        #     through and start a fresh one. The old thread releases its DB
        #     connection in _scheduler_loop's finally, and the new one parks
        #     holding none; _MAX_RETIRING_THREADS bounds the stuck ones.
        # Either way no connection leaks. A kept thread DOES run stale code after
        # a deploy: only a container restart gives every process fresh threads.
        # The reload endpoint restarts them in the one worker serving it, and
        # the copies in the other workers keep their code until the process
        # exits. See CLAUDE.md, "The run lock".
        # START THE REAPER FIRST, and unconditionally. It is a SEPARATE thread
        # with its own registry, so it must not sit behind the scheduler's
        # early return: on the common path (a discovery where the scheduler is
        # still alive) that return fires, and on an upgrade from a version
        # with no reaper the thread would then never start at all until the
        # worker restarted. _start_reaper is itself idempotent.
        # NO THREADS IN THE PIPELINE CHILD. Its django.setup() discovers plugins
        # and builds this Plugin; before this guard every pipeline subprocess
        # started its own scheduler and reaper (seen in the forwarded child log
        # as "scheduler thread started (pid=<child>)"), extra actors that could
        # fire a schedule or a handoff from inside a run.
        if os.environ.get(tasks.PIPELINE_CHILD_ENV) == "1":
            return
        # Before the scheduler's early return for the same reason as the
        # reaper: that return is the COMMON path, so anything after it would
        # only run on a cold worker. Discovery runs before the plugins list is
        # served, so the modal loads already-migrated settings.
        _migrate_stored_settings()
        # ONLY PROCESSES THAT SERVE PLUGIN REQUESTS RUN THE THREADS (#252):
        # uwsgi workers, not Celery or daphne or a manage.py exec. See
        # _thread_host for why an unplaceable process starts them anyway.
        start, certain = _thread_host()
        where = _process_label()
        if not start:
            # A long-lived process that runs no scheduler checks that SOME
            # process does: Celery children start throughout the day and their
            # WARNING lines reach the log, so they report a scheduler missing
            # everywhere. Not in the thread-running processes: their reaper
            # tick checks instead. And NOT in a one-shot `manage.py` command:
            # the AIO entrypoint runs `manage.py migrate` (its post_migrate
            # discovery builds this Plugin) BEFORE uwsgi starts Redis, so the
            # check there could only fail, on every container boot.
            if _program_name(sys.argv or []) in _THREADLESS_PROGRAMS:
                _warn_if_scheduler_stale(self.get_current_settings())
            logger.info("[ranked_matchups] no scheduler or reaper in this process "
                        "(pid=%s, %s): only the web workers run them", os.getpid(), where)
            return
        if not certain and not getattr(reg, "host_warned", False):
            reg.host_warned = True
            logger.warning(
                "[ranked_matchups] cannot tell whether this process (pid=%s, %s) serves "
                "Dispatcharr's web requests; starting the scheduler and reaper here "
                "anyway, since a scheduler that runs nowhere is the worse failure",
                os.getpid(), where)
        self._start_reaper()
        from . import slate
        slate.install_route()
        def check_background():
            from . import recording_finals
            settings = self.get_current_settings()
            recording_finals.check(sys.modules[__name__], settings, scheduled=True)
            slate.check(sys.modules[__name__], settings, scheduled=True)
        # The scheduler and reaper cannot both own the pipeline lock. Check
        # finals from both so a long reap OR scoring run cannot delay DVR stops.
        reg.feed_check = check_background
        # Upgrade a scheduler sleeping in pre-slate code, once per worker.
        target = getattr(reg.thread, '_target', None)
        prior_sleep = getattr(target, '__globals__', {}).get('_scheduler_sleep')
        if (prior_sleep is not None and '_scheduler_registry' not in prior_sleep.__code__.co_names):
            _stop_scheduler(reg.thread, reg.stop_event, 'enable feed checks')
        if not _may_start(reg, "scheduler"):
            return
        stop_event = threading.Event()
        t = threading.Thread(target=_scheduler_loop, args=(self, stop_event), daemon=True,
                             name="ranked_matchups-scheduler")
        reg.thread = t
        reg.stop_event = stop_event
        t.start()
        logger.info("[ranked_matchups] scheduler thread started (pid=%s, %s)", os.getpid(), where)

    def get_fields(self, context):
        """Dispatcharr 0.34 discovery hook: the manifest's fields with the
        Channel Profile and channel group pickers' options read from the DB,
        and every saved value kept as an option (`merged_settings.build_fields`
        says why a missing one would break saving).

        The fields are built from the STORED settings re-read here, not from
        `context["settings"]`: the loader captures that before __init__'s
        migration runs, so it still holds the legacy strings on the first
        discovery after an upgrade. A setting still stored as a string (its
        migration write failed) is served as text rather than crash the page.
        A failed profile/group read keeps every saved name as an option, so
        saving still validates.

        NEVER raises: an exception here fails the plugin's load. Any other
        error returns [], which the loader reads as "use the manifest fields".
        """
        try:
            saved = None
            if os.environ.get(tasks.PIPELINE_CHILD_ENV) != "1":
                # The pipeline child never migrates (see __init__).
                try:
                    saved = _read_settings_migrating()
                except Exception as e:  # noqa: BLE001
                    logger.warning("[ranked_matchups] could not re-read settings for the "
                                   "settings fields: %s", e)
            if saved is None:
                saved = (context or {}).get("settings") or {}
            try:
                dynamic = _dynamic_field_options()
            except Exception as e:  # noqa: BLE001
                logger.warning("[ranked_matchups] could not read profile and group names "
                               "for the settings pickers: %s", e)
                dynamic = {k: None for k in (_ENABLED_PROFILES_SETTING,
                                             _FALLBACK_ONLY_GROUPS_SETTING,
                                             _EXCLUDED_GROUPS_SETTING)}
            return merged_settings.build_fields(_manifest_fields(), saved, dynamic)
        except Exception as e:  # noqa: BLE001
            logger.warning("[ranked_matchups] could not build settings fields; "
                           "using plugin.json's: %s", e)
            return []

    def on_leader_acquired(self, context):
        from . import lifecycle
        storage.configure(context)
        context["start_service"](
            lambda stop_event: lifecycle.serve(self, context, stop_event),
            name="matchups-scheduler",
        )

    def on_leader_lost(self, context):
        # Dispatcharr has already signalled/joined the service. No unmanaged
        # threads or sockets need teardown here.
        pass

    def _start_reaper(self):
        """Start the finished-game reaper (#196), idempotently.

        Same contract as the scheduler above: a live thread in the
        reload-stable registry is LEFT ALONE, because the loader rebuilds this
        Plugin on every discovery and stopping+starting per UI poll is what
        churned a thread and leaked a DB connection per poll in #82.
        """
        reg = _reaper_registry()
        if reg.thread is not None and not getattr(reg, 'final_checks', False):
            _stop_scheduler(reg.thread, reg.stop_event, 'enable ESPN recording final checks')
        if not _may_start(reg, "reaper"):
            return
        stop_event = threading.Event()
        t = threading.Thread(
            target=_reaper_loop, args=(self, stop_event), daemon=True,
            name="ranked_matchups-reaper",
        )
        reg.thread = t
        reg.stop_event = stop_event
        reg.final_checks = True
        t.start()
        logger.info("[ranked_matchups] reaper thread started (pid=%s, %s)",
                    os.getpid(), _process_label())

    def get_current_settings(self) -> Dict[str, Any]:
        """The raw stored settings (no manifest defaults merged in), migrated
        to the #208 layout on the way through; see _read_settings_migrating."""
        try:
            return _read_settings_migrating() or {}
        except Exception as e:
            logger.warning("[ranked_matchups] could not read settings from DB: %s", e)
        return {}

    def stop(self, context: Optional[Dict[str, Any]] = None) -> None:
        """Tear down the scheduler thread when the loader disables / deletes the
        plugin, and the reload endpoint calls it before rediscovering. The
        other force_reload paths (install, repo update, other workers reacting
        to the reload token) do NOT call it (#110), so the reload-stable
        registry is what lets __init__ find a prior incarnation's thread. Without it the thread keeps polling Postgres
        on a 5-min loop, leaking a DB connection per worker until max_connections
        is hit and every API request 500s with "too many clients" (#82).

        State is read from the reload-stable registry (#110), not module globals,
        so stop() reclaims the live thread even if it was started by a different
        module incarnation than the one this instance belongs to.
        """
        if storage.managed_services():
            # The host signals/joins the service before on_leader_lost. stop()
            # may run in a locked DB transaction: never close connections here.
            return
        reg = _scheduler_registry()
        _clear_if_exited(reg, "stop signal")

        # The reaper is a second daemon thread with the same leak profile, so
        # it MUST be torn down here too. A thread left running after disable
        # keeps waking, reading settings from Postgres and taking a connection
        # per worker, which is the #82 lock-up with a different name on it.
        _clear_if_exited(_reaper_registry(), "stop signal (reaper)")

    def run(self, action: Optional[str] = None,
            params: Optional[Dict[str, Any]] = None,
            context: Optional[Dict[str, Any]] = None):
        ctx = context or {}
        storage.configure(ctx)
        settings = dict(ctx.get("settings") or {})
        if params:
            settings.update(params)
        try:
            if callable(ctx.get("dispatch_task")):
                from . import lifecycle
                return lifecycle.run(self, action, settings, ctx)
            # _ACTION_HANDLERS is the single dispatch table. refresh + auto_pipeline
            # map to ASYNC entrypoints because they run too long for browser / axios
            # default fetch timeouts (~30s): they queue and return a task id, and the
            # UI polls show_status for progress. See #84 and tasks.py. apply stays
            # synchronous.
            handler = _ACTION_HANDLERS.get(action)
            if handler is None:
                return {"status": "error", "message": f"Unknown action: {action!r}"}
            return handler(settings)
        except Exception as e:
            logger.exception("[ranked_matchups] action %r failed", action)
            return {"status": "error", "message": f"{type(e).__name__}: {e}"}
