# Dispatcharr Ranked Matchups

**Never miss a good game.**

A [Dispatcharr](https://github.com/dispatcharr/dispatcharr) plugin that watches
39 leagues, tours and competitions (22 of them soccer, plus NFL, NBA, MLB, NHL,
NCAA, UFC, boxing, tennis, golf and motorsport), scores every upcoming game on
**interestingness**, and curates the best of them into a single "Top Matchups"
group, with the WHY shown directly in each channel's EPG description.

What "interesting" means is computed transparently from a handful of signals
you can tune:

| Signal | Fires when | Default weight |
|---|---|---|
| `rank_pair` | Both teams ranked / one ranked | 1.0 |
| `favorite` | One of YOUR favorite teams is playing | 6.0 (flat) |
| `close_game` | Coinflip-ness in [0, 1] — soccer uses devigged h2h moneylines, NCAAF/NCAAM normalize point spread | 3.0 |
| `importance` | Lahvička Monte Carlo: \|Kendall tau-c\| × consequence weight, summed over playing teams AND in-league favorites' outcome bands. Soccer leagues: title / UCL / Europa / relegation / promotion. UCL knockouts: round_of_16 → quarterfinal → semifinal → final → winner. NCAAF / NCAAM: win-count bands (bowl_eligible / 10+ / 11+; 15+ / 20+ / 25+). NHL: standings-point bands (95+ bubble / 100+ secured / 110+ division / 125+ Presidents'); Stanley Cup Playoffs: R2 → Conf Final → Cup Final → Champion. Locked outcomes contribute 0; uncertainty drives leverage. | 3.0 |
| `tournament_stage` | Knockout cup game (R16, QF, SF, F). Domestic-cup early rounds (EFL Cup, FA Cup) have their own lower band ramping to just under the quarterfinal, so a second-round tie sorts below a marquee league game | 1.5 |
| `rivalry` | Known rivalry game, from the bundled `rivalries.json` | 2.0 (flat) |
| `narrative` | LLM-judged narrative bonus (off by default) | 0.0 |

Raw signal contributions are summed and compressed to a 0-10 ★ score using a
tanh curve so top games asymptote without losing differentiation among the
rest.

## Feed outages

When every provider feed on a matchup channel fails, the plugin attaches a
TV-sized card with the teams and cached SportsDB team crests (initials when absent),
and either “Live at … ET” or “Feed unavailable, retrying”. A working feed keeps
normal Dispatcharr failover. Recovery checks run from the existing scheduler;
active sessions switch back through Dispatcharr's change-stream API. **Check
matchup feeds** runs the same check manually. Provider limits also apply to
probes: only one background probe runs across workers, and limited profiles
keep one slot free for foreground tuning. A one-connection profile is never
probed. On Xtream Codes accounts a probe also asks the provider itself
(`player_api.php`) how many connections it counts, and runs only when the
provider has room for the probe plus one foreground tune. The provider can
still be counting sessions that Dispatcharr has already released, and its
count lags, so probes from the last minute are added to it. A login the
provider reports full is skipped for 30 seconds, and the next profile with its
own login is tried. When only the plugin's own recent probes keep a login over
its limit, the provider is not asked again until enough of them are a minute
old, or until a Dispatcharr session on that profile ends. A missing or unreadable count defers the probe. Insufficient
capacity is unknown, never proof that a feed failed.
The line has room for only a few background probes a minute, so they go to
the channel that has waited longest for one; an idle channel whose feed
played is left alone for 15 minutes before it waits for its next turn.
Checks of channels nobody is watching share a budget: one channel check per
provider login every 70 seconds may ask the provider, once per feed it tries.
A channel someone is watching is not limited by it.
A channel someone starts watching is due for a check on the next pass, even
while the 60-second hold from a check made while nobody was watching is still
running.
Probes also defer while their M3U account is fetching/parsing, and re-check
channel and stream existence immediately before asking Dispatcharr for a URL.
When the Dispatcharr M3U Reservation Guard is installed, probes also supply an
owner and client ID tied to the global probe lease, including while the plugin
loader rebuilds its module aliases. This lets the guard log and reclaim a
reservation left behind after its probe exits. Standard Dispatcharr
installations continue to use their normal connection pool.

Artwork is rendered at 1920×1080 and cached under `slates/` in plugin storage.
The low-frame-rate loop has silent audio, repeated video headers and continuous
media clocks. Encoding follows known provider probe stats, falling back to
H.264 1080p and AC-3 stereo at 48 kHz. Dispatcharr 0.33 has upstream limitations
when a recovering provider changes its audio codec/layout; matching known stats
reduces that risk. Individual crests come from the same SportsDB provider and
download/cache helpers as matchup posters, retain available transparency, and
fit inside the circle with padding. Initials fallbacks log the missing-logo reason.
The loopback-only Django route uses the existing web server.

Jellyfin may need a re-tune when the game goes live, the same as any Dispatcharr failover.

CollegeFootballData and CollegeBasketballData share a free-tier pool of 1,000
calls per month through one key. The plugin caches game/line answers and weekly
polls for 24 hours. A 31-day replay with refreshes every two hours
uses about 312 calls; a persistent ceiling also limits both APIs together to 750
attempts per UTC month, including timeouts and failed answers. The remaining
250 calls provide margin for other use of the key. On quota exhaustion, requests
wait until the first of next month: a recent cached poll or previous games stand
in, with a warning and no quota traceback. No paid plan is needed.

## Why I built this

My background is in data science and I love sports, and I'm pretty agnostic to
what sports I watch. But I'm busy enough that it's hard to keep track of every
league and every championship and... well, you get it. So I figured it would
be cool to get a curated list of the best games that are on right now, and
thus this plugin was born.

It's **deterministic** (it uses math to get the same answer each time) and
**tunable** so you can increase or decrease the weight of specific signals.

The most interesting part, for my fellow nerds, is from a fascinating paper
(Lahvička, J. (2012). *Football match importance via a contingency-table
coefficient*) that strives to answer how important game X is to team Y's
season. Or, in plain language: "in 2,000 simulated alternate universes, how
much does the way this match goes shift the probability of this team hitting
this outcome?" Each refresh plays out every league's remaining season those
2,000 times once, and reads each of that league's games off the same
simulated seasons. Full math walk-through in [SCORING.md](SCORING.md).

I wanted to release this before the World Cup and I am completely open to
feedback. I hope you use this plugin and that it helps raise your favorite
teams and interesting games to the very top of your focus. Happy watching!

### Community

Released on the Dispatcharr Discord: [tools-and-addons announcement post](https://discord.com/channels/1340492560220684331/1508938899865604167/1508938899865604167).
Feedback, sport-coverage requests, signal-tuning experiences, and bug reports
all welcome there, or as a GitHub issue here.

### AI disclaimer

This was written with help from AI. The math and ideas are mine;
implementation and testing are done by AI.

## Example output

```
#5548720  EPL ★9.4 · Brentford at Manchester United · title / UCL race
          — both top-10 (#3 vs #9), title / UCL race, toss-up (line +0.5)

          Description (what TiviMate/Plex/Jellyfin show):
            Kickoff: Today 2:00 PM CDT 🔴 TODAY
            Matchup: Brentford FC @ Manchester United FC
            Sport: English Premier League
            Score: 9.4/10  (raw 28.23)
            Score breakdown:
              rank_pair: +7.37
              close_game: +2.89
              importance: +17.97
            Source: Manchester United

#5550642  EFL ⭐★10.0 · Middlesbrough at Wrexham · playoff / auto-promotion race
          — both top-10 (#4 vs #6), favorite (Wrexham),
            playoff / auto-promotion race, toss-up (line +0.2)

#5553521  CFB ★9.2 · Ohio State (5) at Penn State (1) · top-5 showdown
          — poll-ranked leagues show the rank inline after each team
```

Today's games are sorted to the front (lowest channel numbers) so they appear
first in any IPTV client. The numbers above are the default kickoff-time
scheme; see [Channel numbering](#channel-numbering) for the compact alternative
(`400-424` instead of seven digits) and what it costs.

The channel name is fully customizable (see "Channel Name & Description" in
settings). The default renders as above: poll ranks appear inline after each
team, and any empty field (an unranked team, a game with no tagline) collapses
cleanly. The guide description takes a template the same way, with three extra
variables: `{llm}` (a Claude-written preview, when LLM descriptions are on),
`{details}` (the built-in description) and `{source_channel}`. For example
`{away_team} at {home_team}{ · kickoff}{ - llm}`. Leave it blank for the
built-in description. Use the **Test naming convention** action to preview both
templates before applying them.

## Sports supported

| Sport | Source | Free tier? |
|---|---|---|
| NCAA Football (D1 FBS; FCS optional; plus the College Football Playoff) | [CollegeFootballData.com](https://collegefootballdata.com/) | Yes (free tier: 1,000 calls a month, shared with NCAAM) |
| NCAA Men's Basketball | [CollegeBasketballData.com](https://collegebasketballdata.com/) (same key as CFBD) | Yes |
| EPL / EFL Championship / UCL / Bundesliga / La Liga / Serie A / Ligue 1 / Eredivisie / Primeira Liga / Brazilian Série A / FIFA World Cup / UEFA EURO | [Football-Data.org](https://www.football-data.org/) | Yes (10 req/min, and those 12 competitions ARE the free tier — every domestic cup is paid-only) |
| NHL (regular + Stanley Cup Playoffs) | [api-web.nhle.com](https://api-web.nhle.com/) (official, undocumented) | Yes (no key required) |
| MLB (regular + postseason) | [statsapi.mlb.com](https://statsapi.mlb.com/) (official, undocumented) | Yes (no key required) |
| NBA (regular + playoffs) | [site.api.espn.com](https://site.api.espn.com/) (unofficial — stats.nba.com WAF-blocks most homelab egress) | Yes (no key required) |
| MLS (regular + Cup playoffs) | [site.api.espn.com](https://site.api.espn.com/) for schedule + [The Odds API](https://the-odds-api.com/) (`soccer_usa_mls`) for closeness | Yes (Odds API free tier; ESPN no key) |
| NCAA Baseball (D1 regular season) | [site.api.espn.com](https://site.api.espn.com/) (unofficial) + D1Baseball.com poll | Yes (no key required) |
| NCAA Soccer — Men's + Women's (D1 regular season) | [site.api.espn.com](https://site.api.espn.com/) (unofficial) + United Soccer Coaches Top 25 | Yes (no key required) |
| EFL Cup (Carabao Cup) / FA Cup | [site.api.espn.com](https://site.api.espn.com/) (unofficial) — Football-Data.org gates every domestic cup behind a paid plan | Yes (no key required) |
| Soccer friendlies — international (men's + women's) and club pre-season | [site.api.espn.com](https://site.api.espn.com/) (unofficial) | Yes (no key required) |
| Field events — Formula 1 / NASCAR / PGA Golf / ATP + WTA Tennis / UFC | [site.api.espn.com](https://site.api.espn.com/) (unofficial) | Yes (no key required) |
| Boxing | [Boxing Data API](https://rapidapi.com/bengroves1993/api/boxing-data-api) (RapidAPI — ESPN has no boxing feed) | Yes (free RapidAPI tier: 100 calls a month; the plugin keeps the schedule for 12 hours and sends at most 80 a month; ~7-day lookahead) |
| Spreads (any sport above) | [The Odds API](https://the-odds-api.com/) | Yes (free plan: 500 credits/mo; the plugin asks one region per league at most once every two days, at most about 230 a month, and sends at most 400 a month per key) |

### NCAA Football divisions

CFBD's feed carries every NCAA division, not just Division I. The
**NCAA Football (CFBD)** setting both switches the league on and selects what
actually reaches the guide (before #208 these were two settings, an on/off
toggle and a divisions dropdown):

| Setting | What is pulled |
|---|---|
| `Off` (default) | Nothing; NCAA Football is not fetched |
| `D1 FBS only (recommended)` | Games where either side is FBS, including FBS-vs-FCS (and the rare FBS-vs-Division II) |
| `D1 FBS + FCS` | Games where either side is FBS or FCS: the above, plus FCS-vs-FCS and FCS against a Division II or III opponent |

A game is kept when EITHER side is in the selected divisions, so a game
between two Division II or III teams is never pulled under either setting.
Those games are not merely uninteresting: the Monte Carlo importance simulation replays only the
selected divisions' season, so a team outside it scores 0.00 every time while
still being played out in every simulated season. Opening week 2026 returned
157 games in a seven-day window of which 27 involved an FBS team, so the
unfiltered feed spent most of a refresh to add nothing.

FCS teams stay unranked because the AP Top 25 is an FBS poll, and an
FBS-vs-FCS game is ranked on its FBS team. Note that unranked does not mean
unscored: the Monte Carlo importance signal is independent of the poll, so
an FCS game can still score on stakes alone. Under `D1 FBS + FCS` those
stakes are measured with FBS win-count bands (6 wins = bowl eligible,
10+ = playoff contender), which FCS's own postseason does not work that
way — treat FCS importance as an approximation rather than a like-for-like
comparison with FBS. This is why FBS-only is the recommended choice.


Adding a sport is a new file in `sources/` implementing the `SportSource`
interface; everything else (scoring, matching, channel cloning, EPG
descriptions) is sport-agnostic.

## Roadmap

Open work is tracked in
[GitHub issues](../../issues?q=is%3Aissue+is%3Aopen), which is the single
source of truth. DO NOT restate the current roadmap here: an inline list
of issue numbers goes stale silently and every item in the previous one
(#4, #8, #20, #43) had shipped and closed while the README still
advertised it as pending.

PRs welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) for a step-by-step
guide. For requests, [open an issue](../../issues/new/choose) and the
form will collect everything needed to scope it.

## Dispatcharr compatibility

Ranked Matchups requires Dispatcharr 0.34.0 or newer.
On v3, an administrator approves the declared capabilities when enabling it.
The v3 system uses **manifest schema 2**. It runs one leader-managed scheduler,
queues heavy actions through Dispatcharr, and reports start/completion progress.
The Redis run lock and scheduled-slot claims still protect writes during a
leadership change. CPU and bulk database work remain in bounded subprocesses.

V3 keeps runtime files in the host-provided `data_dir`, including recording
bookkeeping, numbering, caches, legacy key files and slate clips. The first run
copies existing files without overwriting durable state. Bundled resources stay
in the code directory.

Capabilities: background tasks, a persistent service, subprocesses, outbound
network access, writes outside plugin storage (channel logos), proxy internals
(slate/recovery checks), and external Python
dependencies already supplied by Dispatcharr. It binds no listener, reads no
user-account data, and dispatches no first-party Celery tasks (it never queues
an M3U or EPG refresh, so it does not declare `celery_dispatch`).

Dispatcharr 0.34.0 (2026-11) is the first release with v3. From 1.39.0 the
settings use its collapsible sections (Sport Sources and Curation open, the
rest collapsed), pickers for profiles, channel groups and recorded leagues,
and tables for the two weight settings. Run history marks a run that finished
with warnings (a source that failed, or a scoring failure that matching
recovered) as `partial`, and a clean one as `ok`.

### Upgrading to 1.39.0: saved list settings

Four settings that were comma-separated text are now pickers (**Channel
Profiles to enable**, **Demote stream groups**, **Exclude stream groups**,
**Leagues to record**), and **Scoring weights** and **League weights** are now
tables of rows instead of `name=number` text. Nothing needs re-entering: the
first time Dispatcharr loads 1.39.0 it rewrites the saved text as the new
shape, keeping the order, and the plugin reads both shapes, so behaviour does
not change. A saved name that no longer exists (a renamed profile or group)
stays selected and shows as `(not found)` so you can remove it. In the weight
tables, an entry the old text form already skipped as unreadable (an unknown
signal, a value that is not a number) is not carried over. Dispatcharr only
shows these controls on 0.34 or newer, so stay on 1.38.x for older releases.

## Install

1. Clone the repo into your Dispatcharr plugins directory:

   ```bash
   docker exec dispatcharr git clone https://github.com/Jacob-Lasky/dispatcharr_ranked_matchups.git \
       /data/plugins/dispatcharr_ranked_matchups
   ```

2. Stage your API keys (each as a file with `chmod 600`):

   ```bash
   docker exec dispatcharr sh -c '
     echo "<CFBD key>"          > /data/plugins/dispatcharr_ranked_matchups/cfbd_api_key
     echo "<Football-Data key>" > /data/plugins/dispatcharr_ranked_matchups/football_data_api_key
     echo "<Odds API key>"      > /data/plugins/dispatcharr_ranked_matchups/odds_api_key
     echo "<Boxing Data key>"   > /data/plugins/dispatcharr_ranked_matchups/boxing_data_api_key
     echo "<Anthropic key>"     > /data/plugins/dispatcharr_ranked_matchups/anthropic_api_key
     chmod 600 /data/plugins/dispatcharr_ranked_matchups/*_api_key
   '
   ```

   Anthropic key is only needed if you set `narrative` above 0 in **Scoring
   weights** OR want
   LLM-resolved EPG matching when the regex pre-filter is ambiguous. For
   regex-only matching it's optional.

3. Open Dispatcharr → Plugins → enable **Ranked Matchups (Top Games)**, then
   in the plugin's settings:
   - Toggle which sports you want under **Sport Sources** (related leagues,
     such as men's and women's NCAA soccer or the ATP and WTA tours, share
     one dropdown: Off, either one, or both)
   - Set your **Favorite teams** (comma-separated) under **Curation**
   - Optionally list **Recorded teams** to have their games recorded
     automatically (see [Recording your teams](#recording-your-teams))
   - Pick your **Local timezone** so "today" classification + EPG dates are
     right
   - Tune **Scoring weights** if a signal feels under/over-weighted (one row
     per signal you change, e.g. `favorite` at 8 and `spread` at 1; no rows
     keeps the defaults, see [SCORING.md](SCORING.md#tuning))
   - Set **League weights** to favour some leagues over others (rows such as
     `NFL` at 1.5 and `EPL` at 0.7; the code is the one at the start of each
     channel name, see [SCORING.md](SCORING.md#league-weights))

4. Turn off **Dry run on Apply** (on by default; it prevents channel creation),
   then run **Refresh + apply now** to populate.

5. **Load the M3U/EPG URLs (or connect via Xtream Codes) in your client.** On
   the Channels page, use the **M3U** and **EPG** buttons (or point your client
   at the Xtream Codes API). No special TVG-ID setting is required, in either
   the default M3U/EPG output or the Xtream Codes API.

   > **Why it sorts soonest-first and the guide stays correct.** (This describes
   > the default **Kickoff time** numbering; if you switch to **Compact range**,
   > read [Channel numbering](#channel-numbering) first — the guarantee below is
   > exactly what that mode trades away.) Each channel's
   > *number* is derived from its kickoff time: `virtual_base + minutes-since-a-
   > fixed-origin × slots + a small per-game tiebreak`. So the list sorts
   > by day then start time (live/upcoming games first; a crowded minute can push
   > its last game a number or two past the next minute's first), and — crucially
   > — a game keeps the **same number for as long as its kickoff time holds**.
   > Finished games drop off and new games slot into their time-position on their
   > own, which looks like "renumbering every refresh" but no existing game's
   > number moves. The one exception is a rescheduled game: it moves to its new
   > time slot, on the same channel. A DVR recording on it stays on that channel
   > rather than being stranded on a stale one. A recording the plugin made for
   > one of your [recorded teams](#recording-your-teams) follows the game to its
   > new window; one you scheduled (or edited) by hand is left exactly as you set
   > it, window included, because the plugin never touches it. Because the
   > number is stable, the guide binds to the right game even though clients
   > cache the EPG separately from the channel list, in both the default output
   > and the Xtream Codes API (both bind by the integer channel number). The
   > numbers are large (time-encoded) by design; that is what keeps them stable
   > and integer-clean (Xtream Codes requires integer channel numbers and floors
   > fractional ones, which would scramble the order).

## FAQ

### Do I have to add streams as channels first?

No. Streams must already be in Dispatcharr, usually through a refreshed M3U
account, but they do not need to be added as channels first!

### How does it find and map streams?

The plugin matches EPG listings, channel names, and stream names, then links
eligible streams to its virtual channels! If a stream is not on a channel, its
own name must identify the matchup or event for the plugin to find it.

### A matchup channel gives a 503 or won't play during the game

That channel has no stream attached yet: it is a [placeholder](#placeholder-channels),
and Dispatcharr answers 503 when a channel with no stream is tuned. Usually the
feed for that game had not reached Dispatcharr when the plugin last matched.

1. Run **Diagnose matching**. If it says the feed appeared after the last match,
   click **Refresh + apply now** (with auto-refresh on, the plugin also does this
   itself within a few minutes; see [When a feed arrives after a
   refresh](#when-a-feed-arrives-after-a-refresh)).
2. If no stream names the game at all, your provider has not posted it yet, or
   your M3U account has not refreshed since it did. Check the account's refresh
   interval: 4 hours or less is the setting that makes live events work.
3. If the channel plays the wrong game, the provider renamed the slot it was
   matched to; the next refresh after the M3U update corrects it. To keep a
   group out entirely, use **Exclude stream groups**.

If the matchup channel is missing altogether mid-game, you are on a version
before 1.33.1, where a refresh after kickoff (or one during a sports-data
outage) deleted it. Watch the provider's own channel for that game and update.

## Pipeline

| Action | What it does | Writes |
|---|---|---|
| `refresh` | Pull upcoming games from each enabled sport, score each, match them to EPG listings, channels and streams, save curated list. | `cache.json` |
| `apply` | Create / update virtual channels in the target group, link matched streams, write `ProgramData` descriptions, schedule or cancel recordings for your [recorded teams](#recording-your-teams), delete stale ones. | DB (honors `dry_run`) |
| | *Waits for the result and shows the real summary. Runs in a separate process so it cannot stall the web worker, which costs a second or two of startup.* | |
| `auto_pipeline` | `refresh` + `apply`. The scheduler runs this; the button triggers it on demand; and it also runs by itself when an M3U update lands near a curated game's kickoff (see [When a feed arrives after a refresh](#when-a-feed-arrives-after-a-refresh)). | Both |
| `rematch` | Re-match the last scored list (games and bench) against your current channels and streams, then `apply`. Fetches no schedules and runs no scoring; runs in the background. Also runs once on its own after a failed or timed-out `auto_pipeline` (see [Matching recovery](#matching-recovery)). | `cache.json` (match fields only) + DB |
| `show_status` | Print the current curated list with per-game score breakdown, and end with a verdict on the last background run (see [Did the last run work?](#did-the-last-run-work)). No writes. | — |
| `preview_names` | Render the channel-name and description templates against sample games so you can check the layout before applying. Reports template problems on the last line; the variable list is in each template's help text. No writes, no API calls. | — |
| `reap_now` | Drop games that finished more than `remove_finished_after_minutes` ago and backfill from the bench. Re-fetches nothing. | `cache.json` + DB |
| `check_recording_finals` | Stop running plugin DVR captures whose exact ESPN fixture is final; keep partial files. Optional `recording_id` limits the check. | DB + ESPN (honors `dry_run`) |
| `check_feeds` | Probe each matchup channel's feeds; attach an outage card only when every feed fails, and switch active viewers and recordings back once one recovers (see [Feed outages](#feed-outages)). Optional `channel_id` limits it to one channel. The scheduler runs the same check between slots. | DB + `slates/` (honors `dry_run`) |

### Did the last run work?

`refresh` and `auto_pipeline` run in the background — on a full slate they take
minutes, far longer than a browser is willing to wait — so their button returns
right away and the real outcome shows up in **Show current state**.

Its last line is always the verdict:

- `Last run OK: Scheduled refresh + apply finished 2026-10-10 04:21 EDT (took
  21 min).` — plus `with N warning(s) above` if there are any, since those sit
  higher up and can scroll out of view.
- `LAST RUN FAILED: ... at <time>, N failures in a row: <why>. Last successful
  refresh: <time>.` A failed run never rewrites the curated list, so everything
  above that line is the older, still-good data — which is exactly why this used
  to look like a healthy install.
- `RUNNING NOW: ... since <time>; the results above are from before it.` printed
  above the previous run's verdict, so the last line is never mistaken for an
  answer to the click you just made.
- `Run lock: held by <what>, task <id>, pid <n> (<process>), plugin <version>,
  held <how long>.` printed whenever a refresh, apply or reap is holding the
  run lock, so you can see what a waiting run is waiting for. A holder described
  as "a plugin version from before holder records" is a thread still running
  old plugin code, which a container restart clears.
- `WARNING: Redis is unreachable (<error>), so no refresh, apply or reap can run ...`
  Every run needs the run lock, a plain Refresh included, so nothing changes in
  the guide (or the curated list) until Redis is back.
- `NOTE: ... requested <time> did not run: <why>.` The why names the run that
  held the lock, says Redis was unreachable, or, for a scheduled run, says it
  was already too late to start when the scheduler got to it. A *scheduled* run no longer gives up at the first busy
  moment: one worker takes ownership of that scheduled time and keeps waiting
  for the lock for up to half an hour (never into the next scheduled time), so
  this line means the lock stayed held the whole while, not that something else
  happened to hold it for the few seconds the clock struck. If what held the
  lock was itself a refresh + apply that started after the scheduled time — you
  clicked the button, or an M3U update triggered one — the scheduled run counts
  as done and quietly stands down rather than repeating it, so no note appears
  at all.

The run is named by why it happened — `Refresh + apply` (the button),
`Scheduled refresh + apply` (a time from **Scheduled times**), `Refresh + apply
after an M3U update` (see [When a feed arrives after a
refresh](#when-a-feed-arrives-after-a-refresh)), `Match cached games + apply`
(see [Matching recovery](#matching-recovery)), or `Refresh`.

Above the verdict come warnings about the data itself, the failures a run
can otherwise complete "ok" through: **sources that failed to fetch** (named,
with the errors in the container log), **sources that lost days of their
schedule** (a day's request kept failing; games already published for that day
stay on air), and **a list where nothing is playable**, meaning no game
matched a stream in your channels — run **Diagnose matching** for that one.

The verdict is kept in `last_run.json` beside `cache.json` in the plugin storage
directory, so it survives a container restart. For more detail, the container
log carries each source's error; a run that hits the internal time limit now
logs the tail of its own progress and names the step it reached.

### Clearing out finished games

By default a game's channel stays in the group until the first scheduled
refresh after its estimated end, which on a five-a-day schedule can be hours
after the final whistle. A refresh never removes a game that is still on air,
even when its sport's feed has already dropped it, that feed is down, or the
feed lost only the day the game is on. That holds after an upgrade too, when
Dispatcharr 0.33 replaces the plugin folder and `cache.json` with it; v3 keeps
the cache in its durable data directory. The plugin also records each published
game in its own guide entry and reads it back from there. Two settings change
when a finished game goes, both off by
default:

| Setting | Effect |
|---|---|
| `remove_finished_after_minutes` | Minutes past a game's estimated end before its channel is removed. `0` disables reaping. |
| `bench_size` | How many extra scored games to keep in reserve, ready to replace ones that finish. `0` means the group just shrinks through the day. |

The end of a game is **estimated**, because no feed publishes one: the plugin
reuses the same per-sport window the EPG matcher uses, roughly 4 hours for
gridiron and 2.5 for soccer, or 3 for a soccer knockout or cup tie that can go
to extra time and penalties (NCAA soccer gets 3 for every game, since its
listings do not mark the conference tournaments, which can). So `remove_finished_after_minutes = 30` means
about four and a half hours after a college football kickoff, not thirty
minutes. A game whose start time cannot be parsed is never reaped.

That same estimate bounds the game's guide entry — or four hours, whichever is
shorter, since a few of those windows are a generous matching tolerance rather
than an event length (boxing's is 24 hours) — and the post-game "Final: ..."
listing ends exactly when the channel is removed rather than lingering until the
next refresh. It matters more than it sounds: the guide identifies a channel by
its number, so a listing that outlived its channel would be read as belonging to
whichever game took that number next. For the same reason, lowering
`remove_finished_after_minutes` does not strand anything: a game is held until
the entry already published for it has ended.

With a bench, finishing games are replaced by the next-best scored games that
have not started yet and do have a broadcast to point at, so the group holds
its size instead of draining. Those games were already fetched and scored
during the last refresh, so promotion costs no API calls and no simulation.

A background thread handles this: it sleeps until the next game's deadline
rather than polling, and falls back to a half-hourly heartbeat when there is
nothing pending. Use the `reap_now` action to trigger it by hand.

## How games are matched to your lineup

A scored game is matched against three independent sources, all of which can
contribute (results are merged and stacked as fallback streams):

| Path | Keys on | Typical shape |
|---|---|---|
| A | EPG **programme title, sub-title or description**, inside the game's broadcast window | `FOX Sports 1` airing "MLB: Yankees at White Sox"; or ORF's `FIFA Fußball WM 2026` whose sub-title reads `Gruppe F: Schweden - Tunesien` |
| B | **Channel name** | `EPL01: Manchester United 20:00 Brentford` |
| C | **Stream name**, whether or not the stream is on a channel | `USA Soccer10: Iran vs New Zealand` on a generic parent channel |

Path C is why you do not have to curate a stream into a channel first: streams
are queried directly, and only the matched stream is attached, not its parent
channel's unrelated feeds.

### Controlling which streams get used, and in what order

Because Path C sweeps your whole M3U, a matchup channel can pick up feeds you
never promoted to channels: foreign-language backups are the common case. Three
settings decide what happens to them, and none of them removes a stream unless
you say so:

| Setting | Effect |
|---|---|
| **Preferred languages** | Ordered list of language codes (`en`, or `de, en`). Streams in an earlier-listed language play first. Nothing is removed. |
| **Demote stream groups** | Streams from these channel groups sort behind everything else. They stay playable as a last resort. |
| **Exclude stream groups** | Streams from these groups are never attached at all, not even as a fallback. |

Within the same language-eligibility tier, streams you have attached to a
channel of your own sort ahead of ones found only by the Path C sweep, so the
lineup you curated leads by default and raw M3U inventory backs it up.
Your own matchup channels do not count as
curation.

Within the quality tier, domestic North American leagues prefer a measured
59.94/60 fps feed before resolution and bitrate. For example, a 720p/59.94 NFL
feed leads a 1080p/50 rebroadcast. Unknown frame rates retain the previous
quality order, and international competitions keep their existing ordering.
Group policy, language eligibility and curated provenance still take precedence.

**Language is read from the stream name, so it is best-effort.** A `DE:` or
`MX |` tag, a broadcaster like ZDF or Telemundo, an `English Feed` label, or
accented spelling all resolve. Explicit `En Español` / `(ESP)` labels and
M+/Movistar identify Spanish, while TSN, Premier Sports, ESPN+ and FOX identify
English unless an explicit audio label overrides the broadcaster.
Known languages absent from **Preferred languages** stay behind eligible or
unknown feeds in both stream-ordering modes, even when curated. **Prefer US
broadcasts** still orders eligible feeds by quality, then uses US English to
break ties: a 4K FOX feed stays ahead of a 1080p TSN. Demoted groups remain last
regardless of language. No language preference removes a feed. A name without
a reliable marker remains unknown. The honest limit: a German Bundesliga feed
named `Bayern Munich vs Dortmund` is
character-for-character what an English one would be called, because the
canonical English club names *are* the German ones. Measured against one real
provider's German sports group, 8 of 10 per-match Bundesliga feeds carried no
detectable language signal at all. **For those, use Demote stream groups**,
which keys on the group rather than the name and is exact.

Path A reads the sub-title and description as well as the title because
European public broadcasters (ORF, ARD, ZDF, SRF) title the programme with the
competition and put the fixture underneath it. Team names are matched in German
and Spanish as well as English, so `Frankreich` and `Francia` both find
`France`. A **description** must name *both* sides to count, since match reports
name other teams in passing; a title or sub-title only needs one.

Four rules keep this from over-matching, all worth knowing if a channel you
expected does not appear:

- **Both teams must appear in one segment of the name.** Names are split on `:`
  and `|` (a `:` inside a clock time does not split), and a channel or stream
  only matches when a single segment names both sides. Providers put a network
  label in front of the matchup, and without this rule the label supplies a
  bogus hit: `USA Soccer07: Australia vs Turkey` is the Australia-vs-*Turkey*
  feed, but the `USA` in its label made it match Australia vs United States.
- **Short abbreviations match as whole words.** `team_aliases.json` carries
  broadcast abbreviations, and up to four characters they must stand alone as a
  token. As loose substrings they behave like wildcards: `NE` is inside
  Sportsnet and Tennessee, `PIT` is inside Jupiter, `CLE` is inside Clearwater.
  Longer names still match as substrings.
- **A channel or stream whose name is dated before the game is skipped.**
  Providers spin up a dedicated feed per night, and a three-game series has
  every night's feed naming the same two teams, so without this the channel
  stacks finished games behind the live one. Event-slot channels keep their
  last event's name until the next playlist refresh renames them, so the same
  applies to channel names. Feeds with no date in the name are unaffected, and
  a feed dated later than the game is kept.
- **A feed that names a different sport or the other gender's competition is
  skipped.** Schools meet in many sports in one week, and women's fixtures
  mirror men's: `ESPN+ 138: College Swimming League (Indiana, Cal, Stanford, NC
  State)` names both teams of a Stanford football game, and `Chelsea v
  Tottenham Hotspur WSL` both clubs of a Premier League one. A name that names
  no sport is never skipped, and one naming this game's own sport as well is
  kept. **Diagnose matching** shows the reason when every candidate was
  skipped this way.

When several feeds carry the same event, a plain feed is preferred over one that
labels itself as the pre-show, the prelims, a press conference or a multiview.
Those still attach as fallbacks; they just do not become the primary stream.

Games with no match above the placeholder threshold still get a channel; see
[Placeholder channels](#placeholder-channels).

### When a feed arrives after a refresh

Matching is a snapshot: it reads your channels and streams at the moment a
refresh runs. Providers do not work to that clock. Many reuse a fixed set of
event slots — `ESPN UNLTD 052`, `NCAAF 009` — and rename each one per game, so
the slot carrying tonight's kickoff may have named something else when the
plugin last looked. With an M3U account on a long refresh interval, that rename
can land after your last scheduled refresh and the matchup channel sits there
with no stream until the next one, hours later.

So the plugin watches for it. When an M3U account refreshes **after** the
plugin's last match, and a curated game is on now or starts within six hours,
it runs `refresh` + `apply` once on its own to pick up the new or renamed
feeds. It shows up in **Show current state** as `Refresh + apply after an M3U
update`. Three things to know:

- It needs **Auto-refresh + apply on schedule** turned on. If you have switched
  background runs off, the plugin does not start one behind your back.
- It runs at most once per M3U update, and then holds off for 15 minutes (an
  hour if the run failed), so a provider refreshing every few minutes cannot
  make the plugin refresh every few minutes.
- A refresh takes minutes, so a feed posted at kickoff is attached shortly
  after kickoff, not before it.
- **The plugin can only attach a feed Dispatcharr has already pulled.** If your
  M3U account refreshes every 12 or 24 hours, a slot renamed for a noon game at
  10 AM is invisible until that account's next refresh, which can be after the
  final whistle. Set the account's refresh interval (M3U & EPG Manager → edit
  the account → Refresh Interval) to **4 hours or less** if you watch live
  events. That is the one lever only you control; the plugin reacts within
  minutes of each refresh.

**Diagnose matching** knows about this too: if the channel or stream naming a
game only appeared after the last match, it tells you when the feed showed up
and to click **Refresh + apply now**, rather than reporting a matching bug.

### Matching recovery

A failed or timed-out Refresh + apply run retries matching and apply once in a
fresh process using the last scored slate. It does not fetch schedules or rerun
scoring. The original scoring failure remains visible in Show current state.
An empty match older than the latest successful M3U refresh cannot erase streams
already attached to a channel.

Use **Match cached games + apply** to pick up feeds without waiting for scoring.
For a single owned channel, invoke the plugin action `rematch` with
`params: {"rematch_channel_id": <channel id>}` through Dispatcharr's authenticated
plugin Run API. Other cached games remain on the slate; only that channel is
re-matched.

### Health monitoring (optional)

Create a Push monitor in your own Uptime Kuma and paste its push URL into
**Health push URL** in plugin Settings. Leave it blank to disable monitoring.
The URL is masked because it contains a secret token; keep it out of logs and
support screenshots. The plugin uses a Kuma-compatible HTTP(S) GET with `status`
and `msg` query parameters, so another compatible heartbeat service works too.

After every **Refresh + apply** run (manual, scheduled or triggered by an M3U
update), the plugin sends UP only when the run succeeded, matching covers that
run and the latest M3U refresh, and no live owned channel has zero actual stream
links. Errors and timeouts send DOWN with the cause, even when matching recovery
rescued the channels. Source fetch failures and incomplete schedules also send
DOWN. So does a source waiting out its API's free-tier quota: Kuma has only up
and down, so that DOWN's message marks it as degraded and names the reset date.
Future placeholders do not count as broken live channels; the published
guide is checked too, so a channel missing from the cache is still covered.

At 70% of the 1500-second child ceiling (17m30s), an early DOWN warns that the run
is still going. The final healthy run sends UP. Use **zero retries** on the Push
monitor for immediate DOWN alerts, and attach your usual notification.

Set its interval longer than your largest scheduled gap plus 50 minutes (one
25-minute child and one possible recovery child). For example, a schedule of
0400/1000/1300/1600/1900 has a nine-hour overnight gap; a ten-hour interval covers
it. Only completed pipeline runs send the heartbeat: a dead scheduler or a run
that never gets the lock goes DOWN when Kuma's own interval expires. Change the
monitor interval if you change the schedule. With scheduled runs disabled,
manual runs must provide the heartbeat or the monitor will expire.

For Dispatcharr's own feed refreshes, create a **second** Push monitor and paste
its URL into **M3U/EPG refresh health push URL**. The existing reaper checks active
M3U/EPG providers every five minutes and reports failed refresh statuses or a
scheduled source overdue by its refresh interval plus 25 minutes. It ignores the
locked built-in custom M3U, inactive sources and dummy EPG. Manual feeds have no
age deadline. Use a one-hour interval and zero retries; this allows the reaper
time to finish a pipeline and its recovery. Its heartbeat stays separate from
the pipeline monitor so it cannot conceal a dead scoring scheduler.

A failed push is logged by exception type without its URL and cannot stop the
pipeline or strand its lock. Kuma detects a silent sender by its own expiry.

## How channels are created

The plugin keeps your source channels untouched. Instead it creates **virtual
channels** in a target ChannelGroup (default `Top Matchups`; tip: prefix with
`!` to sort to the top of your group list):

- Channel name: rendered from a customizable template (default:
  `{league_short} {favorite_star}★{score} · {away_team}{ (rank_away)} at {home_team}{ (rank_home)}{ · tagline}`).
  Plain text is literal; a `{group}` collapses entirely when its variable is
  blank. Set your own under "Channel Name & Description"; preview with
  `preview_names`.
- Streams: existing Dispatcharr streams are linked through `ChannelStream`.
  An EPG or channel-name match contributes eligible streams from that channel.
  For team games, if one of its streams names either team, named streams that
  mention neither team are dropped. A feed naming one team and a different
  opponent can still remain. A direct stream-name match contributes just that
  stream, even if it has no source channel. A broadcaster channel with generic
  stream names (`MLB Network HD`, `MLB Network FHD`) may contribute all of them,
  subject to stream-group exclusions. Field events skip the team-name filter.
- EPG: an inactive `xmltv` `EPGSource` (auto-created with the same name as the
  group) holds one `EPGData` row per virtual channel, with a `ProgramData` entry
  whose `description` shows the full WHY breakdown — TiviMate, Plex, and
  Jellyfin all surface this natively. A **Description template** replaces that
  text with your own layout (`{details}` keeps the built-in text inside it).
  It is deliberately not a `dummy` source:
  Dispatcharr overlays generated filler programming on every channel attached to
  one of those, which would bury the real descriptions
- Logo: a real per-game matchup image rather than the provider's channel logo,
  downloaded once to `/data/logos/`. TheSportsDB's pre-rendered event thumbnail
  first, then the league or tournament badge, then, last, the matched source
  channel's logo. Field-event sports (F1, golf, UFC, tennis, boxing) have no
  opponent pair, so they start at the badge tier.

  **Optionally** a fourth tier slots in between the thumbnail and the badge:
  [game-thumbs](https://github.com/sethwv/game-thumbs) composites the two teams'
  crests on demand, covering the leagues SportsDB never indexed a graphic for
  (MLS, Brazilian Serie A, NCAA soccer). On one live 23-game slate it took the
  list from 6 real matchup images to 23. It is **off by default** and enabling it
  points your instance at a third-party service, so the recommended way in is to
  self-host `ghcr.io/sethwv/game-thumbs` and set "game-thumbs base URL" to your
  own instance. Leave the field blank and no request is made to anyone
- Channel number: two schemes, picked by the "Channel numbering" setting.
  **Kickoff time** (default) derives the number from the game's start time, so
  the list sorts soonest-first and a game's number only changes if the game is
  rescheduled. The numbers are large, around 7 digits. **Compact range** keeps
  every channel inside a band you name, e.g. 400-424, provided that stretch of
  your lineup is free — see "Channel numbering" below
- Channel Profiles: the channels are enabled in every Channel Profile by
  default. Narrow that with "Channel Profiles to enable" (see below)

If you rename the target group, the next apply detects the old group + its
virtual channels (by tvg_id marker `ranked_matchups:`) and migrates them, guide
entries included, so a channel that is recording when you rename keeps showing
its programme.

### Channel numbering

Two schemes, set by **Channel numbering**. Both keep the guide honest; what
differs is what the numbers look like and how much of your lineup they need.

**Kickoff time** (default) builds the number out of the game's start time:
`starting number + minutes-since-a-fixed-origin × slots + a small per-game
tiebreak`. Two consequences. The list sorts by day then start time (a crowded
minute can push its last game a number or two past the next minute's first), and
a game's number is fixed while its kickoff time holds, so a number is only ever
handed on between games kicking off in the same minute (or, once a game has
been pushed past its minute's last number, to a game in a later minute).
Two games in one minute that land on the same tiebreak get neighbouring
numbers, and each keeps its number on later refreshes, even when another game
joins that minute or one of them finishes and leaves first. That includes a
game pushed past its minute's last number: the plugin remembers the start time
each channel was numbered for (in `numbering_state.json`, beside the floor
below), and a game whose start time has not changed keeps its number while no
other channel holds that number. Without that file (the first refresh after upgrading,
or if it is deleted), such a game keeps its number only while every number
between its own tiebreak and it stays taken; if one of those games leaves first,
it is placed again from its tiebreak and usually moves. A rescheduled game moves
to its new time slot on the same channel (unless its old number already falls
among its new minute's numbers, where it stays): channels are identified by the source's
own event id (for every source that publishes one), not by kickoff time, so a
reschedule does not create a second channel. The cost is that the numbers are
large, around 7 digits, and the **Starting channel number** setting is only a
floor: the time-based term is in the millions, so setting it to 400 lands you
near 5,548,000 rather than at 400. Left at 0 (auto), the floor is picked once,
just above your highest existing channel, and then remembered, so adding or
removing your own channels never renumbers the games. Upgrading (or losing that
file) picks the floor that keeps the most of your channels on their numbers,
normally all of them. If one of your other channels ever sits on a number a
game would get, the game takes the next free number instead, because the guide
identifies a channel by its number alone.

**Compact range** keeps every channel inside a band you name. Set **Starting
channel number** to 400 and the group runs 400, 401, 402 and up. **Compact range
size** left at its default of 0 reserves exactly as many numbers as you have
channels, so 400 with 25 channels is 400-424 and nothing else; raise it only if
you want headroom. A published game holds its slot until it finishes, so numbers
do not shuffle underneath you on a refresh.

**Favorites first** (off by default) puts games involving your **Favorite
teams** at the top of the list while still showing every other game. In Kickoff
time it is exact: favorites keep the plain kickoff numbers and every other game
moves up by 10,000,000, so both blocks stay in start-time order. In Compact
range a published game never changes slot, so favorites get the first numbers
when the range fills, but a favorite added later takes the next free number
like any other new game. A game's favorite status only changes when you edit
the list, so a game's number still never moves while it is on air; turning the
setting on or off, editing your favorites, or a game's teams changing to or
from a favorite (a knockout slot filled by your team) renumbers the affected
games once (Kickoff time only), just as a rescheduled game moves. There is deliberately no "order by score": a score changes
on every refresh, and the guide finds each game by its channel number, so
numbers that follow the score show one game's name over another game's
programme ([#117](https://github.com/Jacob-Lasky/dispatcharr_ranked_matchups/issues/117)).

**Pick a stretch of your lineup that is empty.** Channel numbers identify a
channel to the guide *on their own*, with no group attached, so if one of your
existing channels already sits at 401 and we put a game there too, the guide
cannot tell them apart and both break. We skip any number in the range that is
already taken and log how many, but if the range you chose is crowded there will
not be room for every game.

When a game finishes, its channel is removed and the next game takes that
number. That is safe: every programme we publish for a game ends no later than
the moment its channel goes away, so a player holding a guide it downloaded
earlier will show *nothing* on that number until it refreshes, never the wrong
match. Getting that wrong is what made channel numbers seven digits long in the
first place (see #117, #204).

If you use the M3U and XMLTV URLs rather than the Xtream Codes API, you can take
the channel number out of the guide entirely: set **TVG-ID Source = TVG-ID** on
both URLs (the M3U and EPG buttons on the Channels page). The guide then binds by
a stable per-game id, so even a number shared with one of your existing channels
stops mattering. Xtream Codes has no equivalent setting; it binds the guide to
the integer channel number and that is not configurable.

### Channel Profiles

Dispatcharr creates profile memberships in its API layer, for channels made
through its own UI. A plugin creates channels through the ORM, so it gets none,
and a channel with no membership row is filtered out of every **named** profile
— it shows up only under `All`, which applies no membership filter at all. That
is why the curated channels used to appear switched off in each of your
profiles.

Apply now sets that membership itself:

- **Blank (the default): every profile**, which is what a hand-created channel
  gets in Dispatcharr.
- **Picked profiles** (`Sports`, `Soccer`) restrict them to those profiles.
  The picker lists the profiles that exist when Dispatcharr loads the plugin;
  one created later appears after the next plugin reload.

The setting is the source of truth and it converges: profiles you list are
turned on and profiles you leave out are turned off, so removing a name here
removes the channels from that profile on the next apply. If you toggle one of
these channels by hand in the profile editor, the next apply will set it back.
A name matching no profile is reported in the Apply result rather than guessed
at, and nothing else is changed.

Only channels the plugin owns (tvg_id marker `ranked_matchups:`) are touched,
including ones created by earlier versions, so an existing install fixes itself
on the first apply after upgrading.

The recordings archive channel (the streamless channel in the **Recordings
group name** group that holds recordings of games whose channel has gone) is
left out of this sync. Its profile
memberships also decide who can see its recordings, so the plugin neither
enables it everywhere (which would list an unplayable channel as Live TV) nor
disables it everywhere (which would hide the recordings). Set its profiles by
hand in the profile editor; apply leaves them as you set them.

## Recording your teams

List teams under **Recorded teams** and every game involving one of them is
put in Top Matchups and set to record in Dispatcharr's DVR. A recorded team
does not have to be a Favorite, and listing it does not change its score.

- **What gets recorded.** The game itself: from 30 minutes before kickoff to
  the game's expected end, plus **Keep recording after the scheduled end**
  (default 120 minutes, for overtime and delays). Never the "Upcoming" block
  that sits in the guide before the game.
- **When the game finishes.** The background timer checks running plugin
  recordings against ESPN every minute, independently of Refresh and Apply.
  An exact fixture marked final uses Dispatcharr's graceful recorder shutdown,
  retaining the recording and partial file. It matches both teams and kickoff;
  ESPN-backed game markers must also match the event ID. Cancelled, postponed,
  missing or ambiguous fixtures never trigger a stop. Recordings you edited
  are left alone; missing ownership history also retains the scheduled window. College basketball,
  college football, NFL, NBA, WNBA, NHL, MLB and NCAA soccer are covered;
  other sources and ESPN outages retain the scheduled window above. Existing
  scheduled recordings are covered too. **Check recording finals** runs the
  same guarded check on demand (optional `recording_id` via the API).
- **How many at once.** **Recordings at once** defaults to automatic: your
  tightest M3U account limit (Max Streams) minus **Streams kept free for live
  TV** (default 1). When more games overlap than there are slots, the earliest
  kickoff wins (unless **Recording preference** says otherwise, below) and the
  apply result names the games that got no slot. Watching
  a game that is also recording shares one stream.
- **What you see.** Games set to record carry a red dot (🔴) on their
  Upcoming and Live guide entries, and the description says which slot, e.g.
  `Recording (slot 1 of 3).` The dot is read from Dispatcharr's actual
  recordings, so a recording you schedule by hand on a matchups channel shows
  it too. Add `{recording_dot}` to the channel name template to show it in
  channel names as well. TV apps download the guide on their own schedule, so a
  change can take a few hours to show there.
- **Ranked games in spare slots.** Turn on **Also record top-ranked games in
  spare slots** and slots your recorded teams do not need go to the best games
  on the list, from **Leagues to record** (pick league codes as they appear at
  the start of channel names, e.g. `CFB`, `EPL`, `NFL`, in priority order;
  none picked means every league). A
  ranked game is only recorded once a stream has been matched for it and
  attached to its channel.
- **Who wins a slot.** Slots always fill in kickoff order. **Recording
  preference** decides what happens when a game kicks off and every slot is
  full:
  - *Earliest kickoff*: first come, first recorded.
  - *Prefer favorites*, *Prefer league order* (earlier in **Leagues to record**
    wins), *Prefer higher rating*: the new game takes the slot of the
    lowest-priority ranked game recording at that moment, if it wins on that
    preference. The interrupted recording keeps what it captured, and the guide
    says `Recording until 3:00 PM, then <game> takes the slot.` Ties never
    interrupt, so two similar games do not keep swapping.
  - In every mode, a recorded team can take a ranked game's slot (never the
    other way round), and a recording that is only in its post-roll padding
    gives its slot to a game kicking off.
  - Handoffs are planned at Apply time. A recording that has not started yet
    simply gets an earlier end. One that is already recording is stopped at
    the handoff moment by the plugin's background timer, the same way the DVR
    tab's Stop button does it, so it keeps what it captured and its guide entry
    changes to `Recorded until 3:00 PM; the slot went to <game>.` If the game
    taking over still has no stream at that moment, the current recording keeps
    its slot instead.
- **Outages do not cost recordings.** If a source briefly returns nothing and
  a game drops off the list, its recording is kept as long as the reason for
  it (the team, or ranked recording for that league) still holds and its
  channel still has a stream to record from (one not in an **Excluded
  groups** group). Such a recording, for a game no longer on the list, that
  has not started and that you have not edited, could capture nothing, so it
  is cancelled rather than hold a slot another game needs; it is planned
  again, if a slot is free, when the game comes back with a feed.
- **Changing your mind.** Adding or removing a team takes effect on the next
  Apply (a team whose games are not on the list yet needs a Refresh to fetch
  them). Removing a team cancels its recordings that have not
  started. A recording you delete from the DVR tab stays deleted, and one you
  stop is not restarted. A game with no stream yet still gets its channel and
  its recording, so a feed the provider adds shortly before kickoff is
  recorded once the next refresh attaches it.
- An automatic recording that failed with no stream data entirely before
  kickoff gets one retry at kickoff on the next Apply. It must still win a
  recording slot. User stops, edits and deletions are respected; recordings
  with captured data and failures after kickoff are never restarted this way.
- **Motorsport, golf, tennis, UFC.** The plugin sees the event, not the
  people in it, so enter an event name (`Monaco`, `Masters`) rather than a
  driver or player.

## Placeholder channels

Games scoring above `placeholder_min_score` (default 5.0), and every game
involving a recorded team whatever its score, get a virtual channel **even if
no Dispatcharr channel currently has an EPG entry for the game**. The
description marks it `[NOTE] No EPG match found yet — this is a
placeholder channel`. When the provider EPG eventually publishes the
broadcast info, the next refresh adds streams to the virtual channel and it
becomes playable — and if the feed turns up close to kickoff, the plugin
re-matches on its own rather than waiting for that refresh; see [When a feed
arrives after a refresh](#when-a-feed-arrives-after-a-refresh).

This is what surfaces big upcoming games (e.g., Wrexham vs Middlesbrough on
Saturday) before the EPG catches up — typically UK soccer EPG is published
24-48 hours before kickoff.

## Sport-agnostic adapter interface

Adding a new sport is a new file in `sources/` that implements `SportSource`:

```python
from .base import GameRow, SportSource

class MyNewSource(SportSource):
    sport_prefix = "MLB"          # used in channel name
    sport_label = "MLB Baseball"  # used in EPG description

    def fetch_upcoming(self, days_ahead: int = 7) -> List[GameRow]:
        # ... return GameRow with ranks, start_time, spread, extra context
```

For league-based sports, populate `extra["fd_competition_code"]` to a code
in `LEAGUE_CONTEXTS` (e.g., `"PL"`, `"ELC"`) so the importance signal knows
your league's outcome thresholds and consequence weights. The simulator
needs `supports_importance=True` on the `SportSource` plus the 7-method
Monte Carlo interface (`estimate_strengths`, `initial_state`,
`remaining_matches`, `sample_result`, `apply_result`, `terminal_outcomes`,
`outcome_labels`) — see `sources/soccer.py` for the canonical impl.
A playoff source built on `BestOfNSeriesSource` or `DoubleEliminationSource`
gets its `sample_result` by listing `ForcedWinnerPoissonSampler` (in
`sources/bracket.py`) FIRST among its bases.

Also set `shared_season_importance=True` if — and only if — your
`sample_result` ignores the `state` argument. That lets every game of your
source be scored off one set of simulated seasons instead of re-simulating
the season per game, which is the difference between a league costing
seconds and costing minutes. A source that reads the state while sampling
(a two-leg knockout tie reading leg 1 to sample leg 2) must leave it off.

## Scoring transparency

Every game's per-signal breakdown is in `cache.json`:

```json
{
  "home": "Manchester United FC",
  "away": "Brentford FC",
  "score": 9.43,
  "score_raw": 28.23,
  "score_breakdown": {
    "rank_pair": 7.37,
    "close_game": 2.89,
    "importance": 17.97
  },
  "score_notes": [
    "both ranked: #3 of 20 (strength 0.89) vs #9 of 20 (strength 0.58)",
    "implied coinflip-ness: 0.96",
    "importance: Manchester United UCL: 0.65 leverage × 4.0 = 2.60",
    "importance: Brentford Europa/Conference: 0.42 leverage × 2.0 = 0.84",
    "importance: Manchester City title: 0.51 leverage × 5.0 = 2.55"
  ]
}
```

If a game ranks higher / lower than your gut says, the breakdown shows you
exactly which signal to nudge.

## License

MIT — see LICENSE.
