# Changelog

## 2.1.7

- College Football Playoff games now reach the Top Matchups slate
  (JAKE-2341). CFBD files every postseason game under `seasonType=postseason`,
  which `NcaafSource` never asks for, so the whole CFP — first round through
  the national championship — was invisible: the slate carried zero college
  football games in CFP week (verified live 2026-12-18, Indiana @ BYU in
  CFBD's postseason feed). A new `NcaafPlayoffSource` rides the same CFBD key
  and the same `ncaaf` toggle and asks ONE seasonal question per year
  (`/games?seasonType=postseason`), stage-scored like the English cups:
  championship, semifinal, quarterfinal and first-round games each carry their
  round's tournament-stage score, AP poll ranks attach from the same cached
  `/rankings` read the regular source uses, and seeds ride along in the row.
  No Monte Carlo: a CFP game's stakes are its bracket round, not the
  win-count season the regular source simulates, so CFP rows stay out of that
  population. Budget: one more seasonal question a refresh (the college
  data's month measures ~312 calls, was ~281); a failed postseason read holds
  the label's previous games like every other whole-source outage.

## 2.1.6

- With matchup logos enabled, a non-dry-run apply now deletes the matchup logo
  rows the plugin created once their image file is gone and nothing uses them
  (JAKE-1673). The sweep
  already deleted a finished game's logo file but left its row, so a client
  that still listed the channel (Jellyfin re-fetches channel images hourly
  until its next guide refresh) made Dispatcharr log an ERROR, "logo file not
  found or unsafe path", on every request. The same request is now a plain
  404. On Tower 869 of the plugin's 894 logo rows were such orphans; the first
  apply that reaches the logo sweep removes the rows that still qualify. A row
  is left alone when its url is not one of the plugin's files, or when a
  channel, a channel override or a DVR recording's poster uses it. The apply
  summary reports the count as `N stale swept (M rows)`.
- The file sweep now also keeps a logo a user set through a channel override,
  and a recording's poster image, as it already kept a channel's logo. Before,
  a recording of a game that had left the slate lost its poster image.

## 2.1.5

- The outage-card feed check asks the IPTV provider (`player_api.php`) far
  less often (JAKE-1574). Checks of matchup channels nobody is watching now
  share a budget: one channel check per provider login every 70 seconds may
  ask, once per feed it tries (about 1,234 requests a day when channels have
  one feed each), where before every connection the line freed was used at
  once (3,494 requests on 2026-11-29). A channel someone is watching keeps its
  10-second check. An idle channel's card can take longer to appear on a busy
  evening: on a 13-channel slate each idle channel is revisited roughly every
  15 minutes. A probe is also turned away before the provider is asked while
  its M3U account is refreshing.

## 2.1.4

- A matchup channel a viewer tunes in to is due for its outage-card feed check
  on the next scheduled pass, even while an idle cooldown
  is still running: the 60 seconds a conclusive check made while nobody was
  watching holds the channel back (JAKE-1313). It used to wait that cooldown
  out. Whether the card then appears still depends on the IPTV line having
  room for the probe.

## 2.1.3

- A matchup channel whose feed has died gets its outage card sooner on a busy
  evening (JAKE-1312). A 4-connection IPTV line has room for about two
  background probes a minute, and the feed check spent them re-confirming
  channels already playing fine, so a dead feed waited its turn behind them.
  An idle channel whose feed decoded is now left alone for 15 minutes instead
  of one, while its provider streams stay the same, and then waits its turn
  for a probe like any other channel. The check
  serves the channel that has waited longest for a probe first, and a check
  that found the line full no longer sends a channel to the back or makes it
  wait a minute to try again.

## 2.1.2

- The outage-card feed check asks the IPTV provider for its connection count
  far less often (JAKE-1309). While only the plugin's own probes from the last
  minute keep the provider's last reported count over the limit, it waits until
  enough of them age out instead of asking again every 30 seconds, unless one
  of Dispatcharr's own sessions on that profile ends first. A probe that would
  fit still asks for a fresh count, and a login the provider itself reports
  full is still asked again after 30 seconds (a second profile on that login
  now waits only for what is left of it). On one install the deferrals alone
  were 1,213 provider requests a day.

## 2.1.1

- Show current state's outside-API counts name only the public data APIs; the
  IPTV provider, Uptime Kuma and a game-thumbs server count as `own-host`, so a
  shared screenshot never names the provider (#363).

## 2.1.0

- Far fewer calls to the outside data APIs (#363). Measured on one install
  before this release: 1,331 requests per refresh and about twelve refreshes a
  day, so about 16,000 a day, nearly all re-reading finished days and far-off
  fixtures. Schedule answers from ESPN, the NHL, MLB and football-data.org are
  now kept on disk by how often the data can change: a finished day for good,
  yesterday to tomorrow for 4 hours, the next two weeks for a day, further out
  for a week; standings and whole-season lists for 12 hours, polls for a day,
  calendars for a week. A refresh, a post-M3U rematch or a reap no longer asks
  again for anything still current. Measured on the same install: a cold
  refresh sent 866 requests, the next one 2.
- The Claude matcher's answer is kept per game and candidate list for a day,
  and a description is no longer re-requested when only the Monte Carlo's
  borderline outcome bands flip between refreshes.
- CollegeFootballData / CollegeBasketballData answers are kept 24 hours
  (281 calls in a replayed month, was 498). The Odds API is asked at most once
  every two days per league and never more than 400 times a month.
- Show current state lists today's and yesterday's outside API calls by host.
- A source waiting out its API's free-tier quota is reported as DEGRADED, with
  the reset date, apart from sources that failed; the summary says how many
  previous games were actually held ("no previous games to hold" when none).
  Health pushes name their monitor in the log, and a DOWN verdict logs at
  WARNING, so the pipeline monitor's state is visible beside the refresh
  monitor's UP lines.

## 2.0.2

- Boxing no longer uses up the Boxing Data free tier (100 calls a month) in
  about two days (#361). The schedule is kept for 12 hours instead of being
  fetched again on every refresh and post-M3U rematch, at most 80 requests a
  month are sent, and a used-up quota stops requests until it resets. A
  refresh that cannot fetch uses the kept schedule.

## 2.0.1

- Resolve the watched logo directory through Dispatcharr before running logo-producing pipelines.

## 2.0.0

- Store slate subprocess output under the plugin's private data directory.
- This release takes the major version that 1.39.0 skipped when it adopted
  the Dispatcharr 0.34 manifest features for settings. The official catalog
  raised its minimum Dispatcharr version to 0.34.0 with 1.39.0.

## 1.39.0

Adopts the rest of Dispatcharr 0.34's plugin features (#358). **Requires
0.34 for the new settings controls**; see the README's "Upgrading to 1.39.0".

- Settings are grouped into collapsible sections. Sport Sources and Curation
  open by default; API Keys, Health monitoring, Interestingness Weights,
  Channel Name & Description, Apply Behavior, Recording and Auto-Refresh start
  collapsed. Section wording is unchanged.
- **Channel Profiles to enable**, **Demote stream groups** and **Exclude
  stream groups** are pickers listing the install's own profiles and channel
  groups; **Leagues to record** picks from the league codes (the order picked
  is the priority). **Scoring weights** and **League weights** are row tables.
  Saved comma-separated and `name=number` text is rewritten as the new shape
  on first load and still read wherever it remains; a saved name that no
  longer exists stays selected, marked `(not found)`, so a save never fails on
  it.
- The description template box opens six lines tall.
- **Remove finished games now** asks for confirmation.
- Run history records `partial` for a run that finished with data warnings
  (a source that errored, nothing playable) or whose scoring failed and
  matching recovered; `last_run.json` and Show current state are unchanged.
- No new capability, so no re-approval: the plugin queues no M3U or EPG
  refresh, so `celery_dispatch` does not apply. No change to scoring,
  matching or numbering.

## 1.38.9

- Retry a failed request for ESPN's NCAA soccer season calendar once before
  treating the calendar as missing (#355). One request that timed out at 15s
  made the College Cup source raise `CalendarUnavailable`, log an ERROR and
  sit out the whole refresh while ESPN was otherwise healthy; the regular
  NCAA soccer source fell back to its fixed cutoff date the same way. A
  sustained outage still raises and still holds the published rows (#240),
  at the cost of one extra request per season year per refresh.
- Pin the regular-season cutoff in an upcoming-sweep test that used the real
  clock and failed every year after the women's mid-November cutoff.

## 1.38.8

- Add this plugin's own feed probes from the last 60 seconds to the provider's
  `active_cons` before probing an Xtream Codes line. The provider's figure lags:
  live on 1.38.7, a check 5 seconds after a probe still showed the old count, a
  second probe opened, and the live recording's feed dropped 3 seconds later.
- Skip a line already known full before reserving a pool slot, ending a
  reserve/release per stream (about 100 pool log lines a minute) while full.

## 1.38.7

- Defer outage feed probes on an Xtream Codes account unless the provider
  itself (`player_api.php` `active_cons` / `max_connections`) has room for the
  probe plus one foreground tune. Dispatcharr's pool counts only its own
  reservations, while the provider still counts sessions recent probes hung
  up. On a full line, each probe made the provider drop the oldest session,
  which was a live DVR recording. A full line is skipped for 30 seconds per
  provider login, and a profile with its own login is tried next. A missing
  or unreadable connection count defers the probe.

## 1.38.3

- Stop final-game DVR captures without disconnecting their proxy clients first.
  Commit the stopped flag, revoke the task without terminating its worker, and
  let Dispatcharr's recorder interrupt ffmpeg and finalize the MKV as at scheduled
  end. Avoid the proxy 503 ERROR and unexpected-exit retry on early stops.

## 1.38.2

- Skip outage probes during M3U fetch/parse and re-check channel/stream rows
  immediately before Dispatcharr's switch lookup, avoiding missing-row errors.
- Log expected college quota holds once as a warning without a traceback,
  while keeping cached rankings or previous games.
- Fetch weekly college polls at most daily and persist a shared 750-attempt
  monthly ceiling, counting failures too. A month of two-hourly refreshes
  measures 498 calls against the shared 1,000-call free tier.

## 1.38.1

- Stop plugin DVR recordings when ESPN confirms their exact fixture is final,
  checking every minute independently of the scoring pipeline. Reuse Dispatcharr's
  Stop action to keep partial files. Cover existing scheduled recordings, retain
  padded windows on unknown/cancelled/postponed events, and add an on-demand check.

## 1.38.0

- Support Dispatcharr plugins v3 with manifest schema 2 and explicit capabilities,
  one leader-managed scheduler, queued actions and progress, while retaining 0.33
  compatibility from the same distribution.
- Keep caches, recording tombstones, numbering, legacy keys and slates in v3's
  durable data directory, importing the old files once without replacing state.
  Keep the subprocess boundary and Redis locks across both runtime paths.

## 1.37.0

- Show a cached 1080p matchup card when every real feed fails, with cached team
  crests or initials, kickoff time before start and an outage message afterward.
  The existing scheduler checks recovery and switches active proxy sessions back
  to a responding feed. Slates use known provider media formats where available.
  No extra container or persistent background loop is required.
- Individual team crests use the existing SportsDB poster provider and cache
  helpers, preserving transparency and fitting inside padded badge circles.
  Missing or ambiguous crests use initials and log the reason.
- Jellyfin may need a re-tune when the game goes live, the same as any Dispatcharr failover.

## 1.36.5

- Retry an empty automatic recording once at kickoff when an event-only feed
  failed during pre-roll. The normal stream budget still applies; user stops,
  edits, deletions, captures with data and failures at or after kickoff remain
  untouched. A later Apply keeps the retry out of the failed pregame window.

## 1.36.4

- Channel Profiles sync no longer automatically publishes the recordings
  archive as Live TV. It used to enable the archive in every selected profile
  like a game channel, listing a streamless, unplayable channel in clients such
  as Jellyfin. Remove the archive from the relevant output profile once; apply
  now preserves that choice and the other memberships that control DVR access.

## 1.36.3

- NCAA Football and Men's Basketball rankings no longer fail every refresh once the
  month's CollegeFootballData calls run out (#337). The free tier is 1,000 calls a
  month shared by both APIs, not 1,000 a day: each refresh asked about ten questions
  (NCAAF's betting lines once per week of the lookahead) 9 to 28 times a day, so the
  month was gone within days. Now nine questions whatever the lookahead, each kept on
  disk for 12 hours (about 560 calls in a 31-day month); the exact `Monthly call quota
  exceeded.` 429 stops that key's college requests until the 1st of the next month;
  last week's poll ranks new games while the pool is empty; and a malformed answer is
  never kept. The log reports the calls left.

## 1.36.2

- Prefer measured 59.94/60 fps streams for domestic North American matchups before resolution/bitrate, keeping group, language and curation policy intact. Fixes 1080p/50 AU rebroadcasts outranking 720p/59.94 game feeds (#335).

## 1.36.1

- Keep known unwanted commentary languages behind eligible feeds in both stream
  ordering modes, preserving quality priority among English broadcasts. Recognise
  M+/Movistar, En Español and (ESP), plus English ESPN+, Premier Sports and FOX.
  Foreign feeds remain available as backups (#333).

All notable changes to this plugin are documented here. Format roughly
follows [Keep a Changelog](https://keepachangelog.com/) with semver.

## [Unreleased]

### Fixed

- **A betting analysis show attached as a game's feed.** SportsGrid's
  "In-Game Live" show lists both teams in its title (`BYU vs. Utah College
  Football In-Game Live Gameday`) but shows betting commentary, not the game.
  A feed whose programme, sub-title or channel/stream name says "In-Game Live"
  is now skipped, as a primary or a backup; ordinary "Live" broadcasts are
  unaffected.
- **Botafogo games finding no feed.** Football-Data.org names the club
  `Botafogo FR`, while providers list it as `Botafogo` (`Botafogo vs Atlético
  Mineiro`). `team_aliases.json` now maps the two.
- **Every refresh timing out once college basketball started, freezing
  channel matching.** NCAA men's basketball simulates only games involving an
  AP Top 25 team, but the whole Division I slate was sent to importance
  scoring. About 300 games a refresh fell to the per-game simulator, at ~4.4s
  each and always scoring 0, so every refresh and re-match passed the
  25-minute ceiling from Oct 31. Matching only runs inside that pipeline, so
  game channels kept a four-day-old "no feed yet" verdict: NC State at
  Virginia Tech went out with no stream although three provider channels
  carried it. A game that provably cannot move any team into a win band now
  scores 0 without simulating, and the log says how many.
- **NCAA women's tournament games scored as regular-season games.** The
  regular-season source also emitted tournament games, and its row won over
  the tournament source's, so a tournament game was scored against
  regular-season win bands instead of the bracket. It now emits regular-season
  games only, as the NBA, WNBA and NFL sources do, and the tournament source
  attaches the AP poll ranks those rows used to carry.
- **Wrong-sport and last-week feeds on game channels.** NC State at Stanford
  football carried only `College Swimming League (... Stanford, NC State) @ Oct
  16`, a week-old swimming meet: channel names had no date check, and nothing
  checked the sport. A sweep found 5 of 17 game channels with a feed of this
  kind (swimming, the women's WSL, Real *Betis* for Real Madrid). Channel names
  now get the same date check as stream names, and a feed naming another sport
  or the other gender's competition is skipped. (#324)
- **Clubs matching a league rival's feeds.** Several match keywords named a
  rival in the same league: `Madrid` (Real, Atlético, Rayo), `Barcelona` for
  Espanyol, `Calcio` for four Serie A clubs, `Paris` for Paris FC and PSG,
  `Rotterdam`, `1. FC`, `Borussia`. They are gone, and clubs Football-Data.org
  names formally (`Club Atlético de Madrid`, `FC Internazionale Milano`,
  `Athletic Club`, `Cagliari Calcio`) now get their broadcast names, so Inter,
  Atlético, Espanyol, Feyenoord, Sporting CP and the `Calcio` clubs find feeds
  they used to miss. (#324)

## [1.36.0] - 2026-10-16

Guide text you can shape and trust. A new Description template lets you write
your own guide description, Claude's preview included or not. The built-in
description drops a line of threshold numbers viewers read as math, taglines
name the stakes a game actually moves instead of the same "playoff" pair on
every game, and Claude's previews now know each team's record and how far the
season has gone.

### Added

- **Description template.** A new **Description template** setting lets you
  choose what the guide shows as each game's description, with the same
  `{variable}` rules as the channel name template plus `{llm}` (the
  Claude-written preview), `{details}` (the built-in description) and
  `{source_channel}`. Blank keeps the built-in description. When LLM
  descriptions are on and the template has no `{llm}`, no Claude call is made.
  **Test naming convention** previews the description too. (#317)

### Fixed

- **"Math" in the guide description.** For NHL, NFL, MLB, NBA, college sports
  and NCAA soccer, the built-in description ended with a raw threshold legend
  such as `95+ pts → playoff bubble · 100+ → comfortable · ...`, the same on
  every game. It is gone; league tables (soccer) keep their plain-English
  "the top 4 take the Champions League ..." sentence. (#317)
- **Test naming convention showed blank dates and times.** Its sample games
  had no kickoff or venue, so `{game_date}`, `{start_time}`, `{kickoff}` and
  `{venue}` previewed empty, and it skipped the double-space cleanup apply
  does, so a custom name could look broken in the preview but fine on the
  channel. The samples now kick off tomorrow at 7 PM with a venue, the cleanup
  is shared, and the result is short enough to read in full, with any problem
  on the last line. The variable list moved to the template settings' help
  text, which now also names `{recording_dot}`. (#317)
- **Template checks catch two more mistakes.** A `{group}` holding two
  variables (only the first was ever filled in, the second printed as a plain
  word) and braces in the wrong order such as `{home_team}}{` used to pass and
  show up in the channel name. Both are now reported, and the default is used
  until they are fixed, the same as any other broken template. (#317)
- **Taglines say what a game is actually about.** The "race" tagline on a
  channel name and in the guide listed the first outcome bands a game touched
  at all, so early in a season nearly every NHL game read "playoff bubble /
  playoff secured race", including games where the result barely moved
  anything. It now names the stakes this result moves most for the two teams
  playing, biggest first; a favorite's own race no longer headlines two other
  clubs' game; a group-stage game is tagged with its group stake, never a
  later round such as "Championship"; and when the game hardly changes anyone's
  odds the stake is left out (the tagline then falls back to a ranked matchup,
  toss-up or favorite). The Claude descriptions get the same list, so cached
  ones are rewritten once on the next apply. (#319)
- **Claude previews know where the season is.** For the NFL, NHL, MLB, NBA,
  WNBA, MLS, college basketball, college baseball and softball, and NCAA
  soccer, the Claude-written description was given no team records and no
  sense of how far the season had gone, and it guessed: a week-7 NFL game was
  previewed as both teams kicking off their seasons. Each game now carries
  both teams' records (with draws and standings points where the league
  counts them), taken from the season the plugin already reads to score
  importance, and the preview is told how many games have been played. Two
  new checks throw out a preview that calls a game a season opener when it is
  not, or that claims something about last season the plugin never gave it;
  the built-in description is used instead. (#318)

## [1.35.0] - 2026-10-15

Three settings a user asked for: weigh some leagues above others, leave out
games below a score, and give your favorite teams' games the first channel
numbers. All three are off by default, so apart from the lookahead cap below,
nothing changes until you turn one on.

### Added

- **Favorites first.** A new setting puts games involving your Favorite teams
  at the top of the channel list while every other game is still shown below
  them. In Kickoff-time numbering favorites always come first and every other
  game's number moves up by 10,000,000; in Compact range favorites take the
  first numbers when the range fills. Numbers still never move while a game is
  on air, so the guide stays bound to the right game, Xtream Codes included.
  (#310)
- **League weights.** A new **League weights** setting lets you make some
  leagues count more than others, e.g. `NFL=1.5, EPL=0.7`. Each league's
  scores are multiplied before the 0-10 rating is worked out, so the weighted
  leagues move up (or down) the list. It applies whatever the Curation preset
  is, and the score breakdown shows what it changed. (#309)
- **Minimum score.** A new setting, off by default, leaves out games scoring
  below a number you choose, so a quiet day shows fewer channels rather than
  low-stakes filler. It works together with Max curated games (games at or
  above the score, up to that maximum) and never leaves out your Favorite
  teams, Recorded teams or a game already on air. (#313)

### Changed

- **Lookahead window is capped at 400 days**, and a cleared or non-numeric
  value now reads as the default 7 instead of failing the refresh. (#310)

## [1.34.0] - 2026-10-12

A large reliability release: every issue open when it started, plus the
cross-PR defects a whole-batch review found. In short: games no longer drop off
the guide when a sports feed has a bad moment, playoff games in six leagues and
soccer knockouts rank on their stakes again, and one game's recording can no
longer be cut short or cancelled to make room for a game with no channel.

### Added

- **Golf's FedEx Cup playoffs get their own tier.** The FedEx St. Jude
  Championship, BMW Championship and TOUR Championship used to score as an
  ordinary tour stop. They now rank between a regular week and a major, and
  are labelled "Playoff". (#188)
- **UEFA EURO group games now carry knockout leverage.** EURO 2028 is wired
  to the same group -> knockout chain as the World Cup, using the round-of-16
  pairings and third-placer table from UEFA's 2026-28 regulations, so a group
  game that decides who faces whom in the knockouts scores for it. (#78)
- **You can see what holds the run lock.** Show current state prints `Run
  lock: held by ...` (kind of run, process, plugin version, how long), a
  refused Apply names the holder, a skipped run says what it waited for, and
  the log records every take, release and contended attempt. A scheduled run
  given up because it was already too late to start says so. (#239)
- **Show current state warns when no process started the latest scheduled
  refresh**, and the log says so, so a scheduler that is not running anywhere
  is no longer silent. (#252)
- **Derbies:** the Black Country (Wolves v West Brom), South Wales (Cardiff v
  Swansea) and Dockers (Millwall v West Ham) derbies.

### Changed

- **College poll ranks score against the size of the sport's field, not the
  25-team list.** AP #25 used to read as the bottom of the scale (0.04); it is
  25th of 138 FBS programmes and now reads 0.82. The same applies to NCAA
  basketball, baseball, softball and soccer. League tables and unranked teams
  score as before. The score breakdown names the scale (`#25 in a 25-deep
  poll of 138 (strength 0.82)`). (#198)
- **Shorter settings page: 101 fields down to 88.** Related leagues share one
  dropdown (Off / either / both): NCAA Basketball, International Friendlies,
  English cups, Tennis, NCAA Baseball & Softball, NCAA Soccer; NCAA Football's
  on/off and divisions are one dropdown. The seven weight fields are one
  **Scoring weights** line (`favorite=8, spread=1`; blank for the defaults).
  Your saved settings carry over automatically. (#208)
- **English cup ties earn the rivalry bonus**, including derbies between clubs
  in different divisions that only a cup can produce. Club friendlies still
  never do. (#192)
- **Soccer knockouts stay on air 3 hours after kickoff** (World Cup, EURO and
  Champions League knockouts, MLS Cup, NWSL and Liga MX playoffs, College Cup,
  FA Cup and EFL Cup ties), so a tie decided on penalties is no longer cut off
  before the shootout; league and group games keep 2.5 hours. NCAA soccer,
  the English cups and friendlies use the soccer match window instead of the
  football one, and NCAA soccer gets 3 hours. (#257)
- **"Favorites only, but show all postseason/playoff games" also keeps NWSL
  playoff and Liga MX Liguilla games.** (#257)
- **EURO knockouts get the World Cup's round-by-round importance floor**, and
  for both tournaments it is now a floor rather than a cap: a knockout whose
  stakes are simulated keeps its higher score. (#250)
- **Auto-record plans only the games that get a channel**, so a game without
  a feed, or left out of a full compact range, no longer takes another game's
  recording slot. (#291)
- **The scheduler and the finished-game reaper run only in Dispatcharr's web
  workers**, not in Celery or daphne, where stale copies ran old code after an
  update and could run a scheduled refresh with no log line. With no saved
  scheduled times, auto-refresh runs at the four default times the settings
  show. (#252)
- **A refresh does not run while Redis is unreachable.** It used to run
  without the run lock and could replace the list while a reap or apply was
  using it; nothing in the guide changes until Redis is back, and Show current
  state says so. (#199)

### Fixed

- **NFL, NBA, NHL, MLB, WNBA and NCAA women's basketball playoff games rank
  on their stakes again.** These sources never tagged their upcoming games
  with the playoff round, and the bracket simulation needs the round to apply
  a game's result. Without it the result was thrown away, so a League
  Championship Series game scored almost no importance (about 0.15 instead of
  about 3 on live MLB data). The plugin now looks each game up in the source's
  own bracket. (#243)
- **World Cup, EURO and Champions League final importance.** Football-Data
  numbers these games by tournament day (or not at all), and the simulation
  read that number as the leg of the tie, so a final or a World Cup knockout
  game was filed as a second leg that never completed and scored no
  importance. Knockout finals and second legs could also be simulated as
  draws, with no extra time or penalties. Both now come from the bracket.
  (#243)
- **Favorites-only "show all postseason/playoff games" keeps those playoff
  games**, which the missing round had made look like regular season, and no
  longer keeps every Champions League league-phase game, which it had treated
  as a knockout round. (#243)
- **"BMW PGA Championship" and "Senior PGA Championship" are no longer
  mistaken for the PGA Championship major.**
- **The simulated World Cup / EURO bracket plays every round to the final.**
  It used to stop one round after the entry round, so World Cup group games
  never showed leverage beyond the round of 16. (#78)
- **Group tables break ties on head-to-head first**, then overall goal
  difference and goals scored, as the UEFA and FIFA regulations do; EURO's
  best-third ranking also counts wins. (#78)
- **The group -> knockout chain no longer switches off on a group stage's
  final matchday** because football-data.org had already filled some knockout
  fixtures. It runs while any group game is unplayed, and stays off for a
  season whose groups do not match the published bracket. (#78)
- **NCAA Women's Basketball tournament games get their stakes again.** From
  the 2026 tournament ESPN titles the games "NCAA Women's Basketball
  Championship - ..." instead of "NCAA Women's Championship - ...", and the
  plugin no longer recognised the round, so every tournament game aired with
  no bracket importance. Both wordings are now read; First Four play-in games
  and other women's events (WNIT, conference tournaments) are still left out
  of the bracket. (#268)

**Sources and schedules**

- **Games no longer drop off the guide when a sports feed fails for a
  moment.** A day a schedule request lost, a failed rankings poll or league
  table, or a season that could not be loaded whole now keeps the games
  already on your guide as they were, and the refresh summary names the
  league (a lost day is also shown in Show current state). This covers ESPN,
  MLB, NHL, Football-Data, NCAA men's basketball, boxing and MLS. A day ESPN
  fails to answer is asked for once more. A failed season read is scored from
  the last complete read of the previous 36 hours instead, when there is one,
  so new games still appear. (#261, #264, #282, #283, #289)
- **Live games stay on air after an upgrade.** Dispatcharr's plugin import
  replaces the plugin folder, `cache.json` with it, and the first refresh
  after an upgrade used to delete a live or about-to-start game whose source
  was failing or no longer listed it. Each published game is now recorded in
  its own guide entry; channels published before this release are kept for as
  long as their guide runs. A live game whose stream disappears keeps its
  channel as a placeholder. (#264)
- **Late games no longer disappear after 8pm Eastern.** US feeds file
  tonight's games under the Eastern date; every league now reaches back a day,
  as the soccer sources already did. Games that already finished today no
  longer come back as upcoming. (#256)
- **MLS East/West games and standings are back.** ESPN started rejecting the
  date-range request; schedules are now fetched a day at a time, in parallel,
  with `limit=1000` (busy days had silently lost games past the first 100:
  225 women's college soccer games in 2026). If ESPN hangs, a schedule walk
  gives up after about 30 seconds instead of stalling the refresh. (#182)
- **Football-Data leagues pick up the last day of the lookahead window**
  (its end date is exclusive: one Sunday was missing 28 of 29 matches), no
  longer skip a day on a lookahead over 10 days, no longer list matches
  cancelled today as upcoming, and keep late matches still being played after
  midnight UTC. (#285)
- **Racing, golf, tennis and UFC keep the last day of the lookahead window**
  and tournaments already in progress; busy boxing weeks are no longer cut off
  at 25 cards. (#182, #284)
- **NCAA College Cup games show up again**, with their round, now that ESPN
  no longer labels rounds on its game data; they are no longer listed as
  regular-season games. (#235)
- **NHL no longer lists games 13 days ahead on a 7-day lookahead; a postponed
  MLB game no longer appears twice; College World Series games are no longer
  dropped or filed in the wrong sub-bracket.** (#256)
- **A sports feed that sends data very slowly can no longer stall a refresh**
  until the 25-minute kill: every response has a hard time limit. Apply also
  caps the time spent on previews and logos; past it, games keep the standard
  description and logo until the next apply. (#271)
- **Playoff brackets no longer keep a half-fetched bracket** for a whole
  refresh; the refresh summary and Show current state say "<league> bracket
  (stakes not simulated)". NBA,
  NFL, WNBA and NCAA women's basketball playoff games get a real importance
  score (they all scored 0), and WNBA semifinals count the stakes of reaching
  the Finals. (#245, #249)

**Channels and numbering**

- **Kickoff channel numbers stay put** when your own lineup changes, when the
  top of the slate changes, or when a same-minute game near a channel finishes
  or collides. A game never takes a number one of your channels already uses
  (including override, fractional and hand-added ones), and the recordings
  archive channel never shares a number. (#219, #267, #278)
- **The last game's channel is removed when it finishes**, and a refresh that
  finds nothing to air clears the previous channels, but only when an outage
  can be ruled out; otherwise the guide is left alone and Apply says why.
  Apply no longer crashes on a damaged `cache.json`. (#241)
- **Compact numbering with a full range** no longer holds a slot for a game
  that lost its feed; a cancelled recording no longer holds its number.
  (#288)
- **Renaming the target group keeps a recording channel's guide entry.**
  (#263)
- **Renaming the target group or the recordings group can no longer leave
  two channels on one number, a second recordings archive, deleted recordings
  or deleted M3U group settings** when apply stops for time, is refused or
  fails. The archive follows a renamed recordings group with its recordings.
  A target group named like one of your own EPG sources that fetches a guide
  is refused with a message (#263), and so is one the database cannot store,
  with the length it may be.
- **An invalid "Placeholder threshold" no longer makes apply fail partway.**
  (#263)

**Recording**

- **A recording channel keeps its stream when its feed disappears from the
  provider, keeps its number when its game moves and is left off the list
  (#286), and keeps its logo (#288).** After a group rename, one whose old
  number is taken moves to the next free number rather than a temporary one.
  A planned handoff no longer stops a recording early when the game it handed
  over to has moved or been benched.
- **A recording kept through a source outage is cancelled if its channel has
  nothing left to record from** (every stream in an excluded group), and
  planned again when the game returns. A deleted recording stays deleted even
  if its game drops off the list for a while. (#291, #297)
- **A pipeline run that is short of time no longer starts Apply** and risks
  being cut off midway; it applies again straight away with a fresh time
  allowance, and recordings it cancelled can no longer be mistaken for ones
  you deleted. (#271)

**Other**

- **Clearing a weight field no longer makes every refresh fail.** (#208)
- **Reloading the plugin during a scheduled run keeps that worker's
  scheduler**, and a damaged planned-stops file no longer stalls the reaper.
  (#252)
- **Logs never show an API key**, including a RapidAPI boxing key with a
  stray space or newline (now trimmed). (#193)

## [1.33.2] - 2026-10-11

### Fixed

- **The Odds API closeness signal works again, and stays within the free
  plan.** Every odds request had been failing with 401 since the month's 500
  credits ran out: each refresh asked every league for three regions (three
  credits a call), so the allowance lasted days, and the log called it
  "Unauthorized", which pointed at the key (it was fine). Odds are now asked
  for one region per league and cached for 24 hours, about 300 credits a
  month. If the credits do run out, the plugin stops asking for a day, says so
  plainly in the log, and keeps using the last odds it had. (#200)
- **MLB Postseason no longer fails with "can't compare offset-naive and
  offset-aware datetimes".** The source's 7-day window was built without a
  timezone, so it errored on every refresh and the postseason never reached
  the guide. (#213)

## [1.33.1] - 2026-10-10

### Fixed

- **A refresh no longer deletes the channel of a game that is on air.** The
  refresh rebuilds the list from what the sources return, and apply deletes
  every channel the new list leaves out. NCAA Football and MLB list only games
  that have not kicked off, so the first refresh after kickoff deleted the live
  game's channel, and the 1.33.0 M3U rematch runs exactly while games are
  live. A source whose request failed did the same to all of its games: on
  2026-10-10 the college football API returned an error at 7:00 PM and Georgia
  at Alabama lost its channel half an hour before kickoff. A refresh now keeps
  every game it put on air that has kicked off, or whose source came back with
  nothing, and re-matches it against the current feeds; finished games are
  still removed by the reaper on its usual schedule. A live game is also never
  pushed off the list by the max-games cap. (#240)

## [1.33.0] - 2026-10-10

### Fixed

- **A game whose feeds the provider posts after the last refresh now gets
  them without a manual run.** Matching is a snapshot taken at refresh time,
  and many providers reuse fixed event slots ("ESPN UNLTD 052") that they
  rename per game on their own clock. On 2026-10-10 an M3U on a 12-hour
  refresh renamed its slots to a noon game at 12:22 PM, after the 11:42
  refresh, and the curated channel stayed an empty placeholder that answered
  503 when tuned. The reaper loop now notices when an active M3U account has
  refreshed after the plugin's last refresh while a curated game is live or
  starts within 6 hours, and runs Refresh + apply (requires auto-refresh to be
  on; one run across all workers, then a 15-minute cooldown, or an hour after
  a failed run so a broken refresh is not re-run on every M3U refresh). Show current state labels it "Refresh + apply
  after an M3U update".
- **A scheduled run no longer vanishes when something else holds the run lock
  at that moment.** Every web worker runs a scheduler and they all fire
  together; when the reaper's re-apply held the lock at 13:00:00 for eight
  seconds, every copy logged "skipping" and the next run was 16:00. One
  worker now claims each scheduled time and waits for the lock (up to 30
  minutes, never into the next scheduled time), and only that one runs it.
  If a Refresh + apply that started after the scheduled time finishes while
  it waits (a manual click, an M3U rematch), the slot counts as done.
- **Diagnose explains a late feed instead of calling it a bug.** When the
  channel or stream that names the game appeared or was renamed after the
  plugin last matched, the verdict says when it appeared and to click
  Refresh + apply now, rather than "unexpected; please send us this".
- The scheduler's clock maths is now DST-safe: on the night clocks fall back
  it could pick a slot that had already run and fire it again, and its sleep
  and retry windows were wall-clock rather than elapsed time.
- The pipeline subprocess no longer starts its own scheduler and reaper
  threads (its Django setup discovers plugins, which used to start a second
  copy of both inside every run).

## [1.32.0] - 2026-10-10

### Changed

- **Importance now simulates each league's season once and shares it across
  that league's games** (#230). Every scored game used to buy its own replay
  of the whole remaining season, so the cost was `games × seasons × season`:
  on a full autumn slate (94 NHL, 227 NCAA soccer, 61 NCAAF games) that ran
  past the 25-minute pipeline ceiling on every refresh. Each league's
  remaining season is now played out once per refresh and every game of that
  league reads its own contingency table off those same seasons — cost is per
  league, not per game. Measured on that slate against a 2000-sims-per-game
  reference: 2212 CPU-s at the old 500 sims per game (rank correlation 0.97,
  mean error 0.32 score points) versus 125 CPU-s at 2000 shared seasons
  (0.99 / 0.21), so the new path is both faster and closer.
  - **Setting renamed**: "Importance Monte Carlo iterations"
    (`n_importance_sims`, 500 per match) is replaced by "Importance:
    simulated seasons per league" (`importance_seasons`, default 2000). The
    old key is deliberately NOT read: it counted seasons per game, so an
    install that saved 500 under it would be pinned to a quarter of the
    intended precision under the new per-league meaning. If you had tuned the
    old setting, set the new one.
  - Sharing is only valid for sources whose result model ignores the season
    state, which is every league and points-based source
    (`shared_season_importance = True`). Knockout sources that read leg 1 to
    sample leg 2, an active group→knockout chain, and any game missing from
    its source's remaining pool keep the per-game simulator at its historical
    500 sims; they are a small share of a slate.
  - No change to what the signal means or how it is weighted: same queries,
    same consequence weights, same EPG breakdown lines.

### Fixed

- **A failed or upstream-starved run is now visible** (#227). A background run
  that failed left no trace outside the container log: it never rewrites
  `cache.json`, so **Show current state** kept serving the last good list — or
  "Cache empty. Run refresh." — as though nothing were wrong, and "run refresh"
  is the wrong advice when refresh is exactly what keeps failing.
  - Every background run records its outcome to `last_run.json` beside
    `cache.json` (kind, status, message, duration, consecutive failures, last
    success). **Show current state** ends with that verdict: `Last run OK`,
    `LAST RUN FAILED` (with the failure streak, the reason, and when the last
    successful refresh was), `RUNNING NOW` above the previous verdict, or a
    note that a requested run never started because another held the lock or
    Redis was unreachable.
  - Two failures a run can complete "ok" through are now called out, in the
    toast and in the log: **sources that failed to fetch** (named) and **a list
    where no game matched any stream in your channels**. Matched counts
    stream-only (Path C) matches as playable, as they are.
  - A run killed at the subprocess time limit forwards the tail of its child's
    log and names the step it reached, instead of a bare "timed out" line.
    Scoring — the long, previously silent phase — logs steady progress, and the
    apply phase announces itself, so that step is meaningful. Child WARNING
    lines stay WARNINGs when forwarded, and an empty slate logs at WARNING.
  - Action descriptions no longer advertise stale timings ("~25s", "~40s"); a
    full slate takes minutes.

- **One football-data.org hiccup no longer costs the whole refresh** (#228).
  The full-season fixture list that the importance simulator replays is read
  inside its per-season loop, and a failed read is deliberately not cached as
  an empty season (that would silently score every game in the competition
  zero importance). So a single transient error was re-fetched, with backoff
  sleeps, once per simulated season — measured offline at 28 s per season,
  enough to push the refresh past its 1500 s ceiling. The fetch is now tried
  at most twice per refresh, then gives up without further network calls or
  sleeps.
- **A competition whose season list could not be fetched is reported.** Its
  games had no standings stakes simulated, so refresh now lists it like a
  failed source — `<code> season fixtures (stakes not simulated)` — and
  **Show current state** warns about it, instead of letting the missing
  signal pass as a genuine zero. The other signals still counted, so a
  knockout tie keeps its round premium. One of the two attempts is reserved
  for scoring time, because the earlier head-to-head reads could otherwise
  use both up before the simulator ever asked.

## [1.31.0] - 2026-09-27

### Added

- **Live handoffs: a running recording can give up its slot** (#216, phase
  C, the last piece). Until now a higher-priority game (a Recorded team, or
  the chosen Recording preference) could only take a slot from a recording
  that had not started, because Dispatcharr ignores a shorter end on a
  capture in progress. The plan may now also cut a running recording, by
  post-roll yield or interruption, as a STOP at the taker's Live-block start.
  - Apply writes the planned stops to `recording_stops.json` (whole replace,
    under the scheduler lock). The reaper loop wakes for the next stop (and at
    least every 5 minutes to pick up new plans) and makes the same write as
    the DVR tab's Stop: status `stopped`, so the partial file is kept.
  - Every worker's loop may run it; each stop is a locked, idempotent write
    (`select_for_update`, only a row still `recording`), so exactly one stop
    happens. A stop more than 10 minutes late is not executed.
  - If the taker's channel still has no stream at the handoff moment, the
    current recording keeps its slot rather than handing it to a game that
    cannot be recorded.
  - The stopped game's guide entries lose the 🔴 and read `Recorded until
    <time>; the slot went to <game>.`
  - A running recording is never dropped whole (it already has a file), only
    gives way to a game that starts after it did, and a ranked game still
    never stops a Recorded team's recording.
  - The taker must still be set to record at the handoff moment, and the stop
    entry is re-read after the row is locked, so a stale plan (an apply that
    failed before rewriting the file) cannot stop a recording for nothing. A
    stop skipped for "no stream yet" is retried every minute within its grace
    window.

## [1.30.1] - 2026-09-26

### Fixed

- **A source outage no longer cancels scheduled recordings** (#224). Measured
  on the live instance: one refresh got `NCAA Football: 0 games` from a
  one-off CFBD failure, every CFB game left the cache, and the next apply
  cancelled a scheduled recording of a Recorded team's game. A recording whose
  game is missing from the whole cache (applied games and bench) is now
  cancelled only when its stored reason no longer holds: each recording
  carries why it exists (`ranked_matchups_reason` = `team` with the matched
  teams, or `ranked` with its league), checked against the current settings.
  A game still in the cache but no longer planned is cancelled as before.
  Rows made by 1.29.0 / 1.30.0 get the reason backfilled on the next apply
  (not-yet-started rows only); until then, no evidence means keep.
- **The scheduled pipeline uses current settings** (#223). The scheduler read
  settings at the top of its loop, slept until the next `scheduled_times`
  slot (hours), then ran with that snapshot, so any setting saved during the
  sleep was ignored by the next run. Measured: Recorded teams added at 5:48 PM
  was ignored by the 7 PM run, which cancelled a scheduled recording. It now
  re-reads settings after waking.
- **Recording writes re-read the row first.** The row was loaded when the
  plan was built, and apply's pre-pass can take minutes; a recording that
  started in between could have had its live status overwritten.

1.30.0 (#222, ranked-game slots) was deployed to the maintainer's instance
but not published; this release carries it.

## [1.30.0] - 2026-09-26

### Added

- **Ranked games fill spare recording slots** (#216, phase B). **Also record
  top-ranked games in spare slots** (off by default) plus **Leagues to record**
  (league codes, in priority order; blank = every league). A ranked game is a
  candidate only once a stream is matched and only if its league is listed;
  favorites make a game preferred, never eligible.
- **Recording preference**: `earliest` (default, never interrupts),
  `favorites`, `league`, `rating`. Slots fill in kickoff order; when a game
  kicks off with every slot full it takes the worst-keyed ranked holder's slot
  only if it wins on tier 1 (recorded team, every mode) or tier 2 (the chosen
  preference). Tie-breaks (favorite, league position, rating, kickoff) never
  interrupt. A holder that would keep under 15 minutes is dropped whole.
- **Post-roll yield**, every mode: a recording past its game's scheduled end
  gives its slot to a game kicking off, cutting only as many post-rolls as the
  new game needs.
- Handoffs are planned: the earlier recording's end is written before it
  starts, and the guide says `Recording until <time>, then <game> takes the
  slot.` A running recording is never cut or yielded (Dispatcharr ignores a
  shorter end on a recording in progress; the live handoff timer is phase C).
  A failed attempt to make room changes nothing.

### Fixed

- **Recorded teams changes take effect on the next Apply** (#221). Apply
  re-matches every cached game against the current setting instead of trusting
  the value the last refresh stored, so adding or removing a team no longer
  waits for the next scheduled refresh.

## [1.29.0] - 2026-09-26

### Added

- **Recorded teams: automatic DVR recording** (#216, phase A). A new
  **Recorded teams** list, under Favorites. Every game involving one of them is
  force-included in Top Matchups (past `max_games` and the favorites-only
  gates, including the friendlies gate) and scheduled in Dispatcharr's DVR for
  the Live block plus a post-roll (**Keep recording after the scheduled end**,
  default 120 minutes). Never the Upcoming block (#145). A recorded team is not
  a favorite: no score weight, no favorites-first sort slot.
  - **Stream budget.** **Recordings at once** (0 = automatic: the tightest
    active M3U account's Max Streams minus **Streams kept free for live TV**,
    default 1). A configured value can lower the budget, never raise it. The
    user's own scheduled recordings take capacity first, a recording already
    running is never displaced, and when games overflow the slots the earliest
    kickoff wins; the apply result names the ones that got no slot.
  - **Provenance and idempotency.** Every recording carries
    `custom_properties["ranked_matchups_marker"]`, the game's channel marker
    (stable across reschedules since #217). Each apply updates its own rows in
    place with a full `.save()`, so Dispatcharr's signals revoke and reschedule
    the capture task; a running recording is only ever extended. Rows without
    the marker are never touched.
  - **Changing your mind.** Removing a team cancels its not-yet-started
    recordings. A recording deleted from the DVR tab is tombstoned in
    `recordings_state.json` and not re-created; one the user stopped is not
    restarted.
  - **The 🔴.** Upcoming and Live guide titles carry a red dot when the channel
    has a live recording over the window, read from the actual Recording rows
    after the writes, and the description gains `Recording (slot N of M).`. A
    new `{recording_dot}` channel-name token (not in the default template).
  - **No stream yet.** A recorded team's game always gets its channel, as a
    placeholder if needed, and its recording, so a feed that appears before
    kickoff is picked up when the next refresh attaches it.
  - Ranked-game slots, preferences and mid-game handoffs are phases B and C.

### Fixed

- **A favorite that is not playing today could be left off the list.** The
  refresh kept favorites past the cap, but the list apply publishes was then
  cut at exactly `max_games` (the #197 bench split). The sort is today-first,
  so a favorite playing tomorrow landed after a full slate of today's games and
  went to the bench with no channel, despite the Favorites help text promising
  it is always shown. `_split_applied` now applies every favorite (and recorded
  team) beyond the cap.

## [1.28.1] - 2026-09-26

### Fixed

- **A rescheduled game no longer gets a second channel** (#217). A game's
  channel identity (its `tvg_id`, and the key apply uses to find the game's
  existing channel) hashed `away|home|kickoff` for every game without a
  `cfbd_id` or `fd_id`: NFL, NBA, NHL, MLB, WNBA, ESPN-sourced soccer, the cups,
  friendlies, field events, boxing and most NCAA sports. When the kickoff moved
  (a flexed NFL game, weather, a feed correcting its time) the next apply made a
  new channel and left the old one to be reaped, so the game sat in the guide
  twice. A bracket slot that went from TBD to real teams churned the same way.
  It also blocks auto-recording (#216): a DVR recording on the old channel
  would fire at the old time on a channel nobody maintained.

  Identity now comes from the source's own event id (`_MARKER_ID_KEYS`:
  ESPN event id, `<sport>_game_id`, `cbb_id`, `boxing_event_id`), tagged per id
  space. `cfbd_id` and `fd_id` markers keep their exact old format. The
  teams + kickoff hash remains only for a row with no id. A contract test fails
  if a source stamps an `*_id` key that is neither an identity key nor exempt.

- **Upgrading renames existing channels in place.** The first apply after
  upgrading re-keys each channel made under the old marker to its new one
  (queryset `.update(tvg_id=...)` inside the apply transaction), so no channel
  is recreated and no recording is CASCADE-deleted. The guide follows on its
  own: the next EPG write lands under the new marker and the old EPG row is
  cleaned up as an orphan. Replayed against the live instance's channels: 2 of
  8 renamed, 0 recreated. The LLM description cache and the logo files are also
  keyed by marker, so each renamed game costs one fresh description and one
  logo fetch on that apply; the old entries are pruned by the existing sweeps.

- **Kickoff numbering keeps a slot a channel already holds in its minute.**
  The per-minute tiebreak hashes the marker, so the re-key alone would have
  moved both renamed channels to a different number (replayed: 6337135 to
  6337146 and 6267065 to 6267059) and could hand a vacated number to another
  same-minute game, the #117 wrong-programme binding. A game whose existing
  number is inside its kickoff minute's block now keeps it; a reschedule
  changes the minute, so the old number is released as before. Held numbers
  are placed before any fresh one, so a fresh game nudged off a neighbour can
  never push a held channel out of its block.

- **Apply drops a cached game whose marker repeats a higher-ranked one.** Two
  rows for one event (two sources listing it, or one source listing it twice)
  used to reach the write loop, which would create two channels with one
  `tvg_id` and one number and fail the whole apply on the unique
  `(channel_group, channel_number)` constraint. Id-based markers make that
  collapse more likely (names can differ, the event id does not), so apply now
  keeps the first per marker and logs the rest.

- **The upgrade re-key refuses to guess.** A legacy hash shared by two games
  in the slate (two TBD-vs-TBD bracket slots at one kickoff) is not re-keyed,
  since handing the old channel to the wrong game would move its recording
  onto the wrong match; that channel takes the normal stale path, which keeps
  recordings safe. A game rescheduled between the last old apply and the first
  new one is not found by the hash either and gets a new channel once, as
  every reschedule did before this release.

- **Orphan EPG cleanup keeps a row a live channel still points at.** It used
  to decide by `tvg_id` alone, so a channel re-keyed on the upgrade apply but
  skipped by the write loop (kept for an active recording, say) would have
  lost its guide mid-recording: its EPG row still carries the old marker.

## [1.28.0] - 2026-09-06

### Fixed

- **LLM descriptions were largely false: 16 of 21 live previews contained at
  least one false, checkable claim** (#209). Audited by reproducing the exact
  production prompt for every described game (21/21 byte-exact `prompt_hash`
  matches) and checking each claim against live football-data.org standings.

  The dominant cause was not a thin prompt. Early in a season
  `_fetch_standings_with_seed` deliberately swaps the SCORING table for last
  season's final table as a ranking prior, and the prompt builder rendered
  that as the current standings with nothing marking the swap. 14 of 25 games
  were affected. The model faithfully described what it was told:

  - "Arsenal's seven-point cushion at the top" — Arsenal were 3rd, 3 points
    behind the leader.
  - "Manchester United sit third but Everton are scrapping just outside the
    top four" — United 12th, Everton 10th. Fully inverted.
  - "Osasuna sits just two points above the relegation zone ... a dogfight to
    avoid the bottom three" — they were 6th and 5th.

  The seeded table now travels alongside the real one rather than replacing
  it. `extra["standings_table"]` keeps its scoring meaning and behaviour;
  `extra["standings_table_current"]` is the real table and is what every
  human-facing sentence reads, via `_util.current_standings_table`. Fixed in
  all three places the falsehood reached: the LLM prompt, the deterministic
  description (`_build_standings_posture_line`), and the impact-on-favorites
  narrative.

- **Promoted teams had no row anywhere in the prompt** and the model invented
  a league position for them (Monza, Malaga, Troyes on the audited slate).
  Absence is now stated: "did not play in this league last season (newly
  promoted)".

- **Boundary rules without boundary rows.** The prompt gave "bottom 4 →
  relegation" and a window around each team but never the rows at the line, so
  every "N points clear of the drop" was a guess. This broke descriptions even
  where the standings were correct (Remo called "three points above the
  relegation zone" while 19th, inside it). Each team's exact gaps are now
  precomputed. Tie-tolerant: FD.org shares a position between tied teams and
  skips the next, so a real PL table had no row at 18 at all and an exact
  cutoff lookup silently dropped every relegation line.

- **Nested top bands read as the wrong one.** 3rd place satisfies both the
  top-4 and top-7 cutoffs, so a UCL-place side was reported as "in the Europa
  places". Only the tightest satisfied top band is now reported.

- **The table slice was centred on the seeded ranks**, so the Osasuna/Alaves
  fixture (5th and 6th now, 16th and 14th last season) rendered a window
  containing neither team.

### Added

- **Last season's final table and previous meetings** in the prompt, both
  explicitly labelled. Early in a season this is the only real form guide
  there is. Head-to-head spans the current season always (free: the match list
  is already fetched for the importance simulator) and last season only inside
  the seed window (one extra FD.org call per competition, taken exactly when
  the current season is too young to hold a prior meeting).

- **Season phase, for every sport.** A game is described as at the opener, in
  the early season, midseason, or the run-in, with guidance attached. The
  model was framing a week-1 opener as a run-in because nothing told it
  otherwise.

- **Records and win-threshold distances for win-count sports.** College
  football previews carried a week number and nothing else, so the only thing
  the model could say was that both teams were "chasing bowl eligibility",
  which is equally true of all 130 teams in week 1. Now: "5-4. 3 games left.
  1 more win for bowl eligible." Unreachable thresholds are omitted rather
  than dangled. Derived from the season payload `_fetch_raw_season` already
  caches, so it costs no extra CFBD request.

- **Poll ranks and neutral-site / conference-game facts** in the prompt. The
  AP ranks were already in every cache row and simply never rendered, so a
  #9-vs-#24 meeting was previewed as "two programs chasing bowl eligibility".

- **System-prompt guardrails** against stating any position, record, gap or
  zone proximity not present in the supplied lines, against reading the
  reachable-outcome band list as urgency, and against describing last season
  as the current standing. `prompt_hash` folds `SYSTEM_PROMPT`, so every
  cached description written under the old rules is invalidated automatically.

### Fixed (second review round, external check)

An external review (codex, gpt-5.6-sol) of the fix above found four further
paths by which the same falsehood survived, plus a scoring regression the fix
itself introduced. All are addressed here.

- **Cache rows written before this release carried neither the new flag nor
  the new table**, so the selector fell through and returned the seeded table
  anyway. Every `apply` between upgrading and the next refresh would have kept
  serving the original false prose. Now caught by SHAPE: `looks_seeded()`
  keys on every team being on zero games played while somebody has points,
  which is physically impossible for a real table and is exactly what the
  seeding step produces. A genuine pre-season table (zero points AND zero
  games) is not flagged.

- **The "rooting against X" narratives are pre-rendered INTO the cache row**,
  so fixing their producer did not fix rows already on disk. The prompt-hash
  change invalidates the LLM's cached OUTPUT but not its cached INPUT, so the
  false sentence would simply have been rewritten. Both consumers now read
  them through `trusted_impact_narratives`, which drops them when the row they
  came from cannot be trusted.

- **A transient Football-Data.org failure could zero the importance score for
  a whole competition.** Since this release the current-season match list is
  fetched early, for head-to-head; it was also cached as `[]` on failure, and
  the Monte Carlo simulator reads that same cache later in the refresh. A 429
  during the fetch phase would therefore hand the scorer an empty season even
  if the provider recovered. Neither match-list fetch caches a failure now,
  matching the rule the sibling CFBD fetcher already states outright.

- **An unplayed table was rendered as a standing.** FD.org assigns positions
  before a ball is kicked, so the model could read "Currently in: title" off a
  team with no games while the opener guidance in the same prompt said nothing
  had been decided. The table and the posture lines are now suppressed until
  at least one game has been played.

- **Tied rows made a gap disappear depending on payload order.** Tied teams
  share a position, and the position-to-row map kept whichever row came last;
  if that one lacked points, an otherwise computable relegation gap silently
  vanished. A row with usable points is now preferred.

- **Three system-prompt rules could still license a false claim.** The
  knockout rule treated the ABSENCE of series lines as permission for "win or
  go home" framing, which is equally absent on a regular-season league fixture;
  it now requires positive evidence of a knockout. The run-in rule told the
  model to be concrete about what a result settles even for two safe mid-table
  sides; it now requires a posture line putting a band within reach. The
  promoted-team rule said such a team has "NO record in this league" while the
  prompt supplied its current-season record; it now says no LAST-SEASON record.

- **The status action displayed seeded ranks unmarked**, so "EPL 1v10" on
  matchday 3 read as the live table. Seeded rows are now suffixed `~`.

- Guards for inputs that cannot arise from the current producers but would
  render as fact if they ever did: a 0-0 or negative win-loss record now reads
  as "has not played yet", `season_phase` rejects a negative count itself
  rather than relying on its caller, and a season length smaller than the
  games played is treated as unknown instead of printing "20 of 12".

### Fixed (third round, read back off the live guide)

Deployed, ran the pipeline, and read the descriptions off the actual channels.
Three defects that no unit test could see, because in each case the LINE was
correct and the model misused it.

- **The model inverted a head-to-head result.** Given
  "Santos FC 1-2 SC Internacional" it wrote "a Santos side that beat them
  earlier this season". One of the three head-to-head claims on the slate, so
  a 1-in-3 error rate on a brand-new feature. A bare scoreline asks the model
  to work out who won from which number sits on which side of a hyphen; the
  winner is now named in brackets, and the prompt says to use that verdict
  rather than derive one.

- **A points gap alone misled while the league was bunched.** Marseille sat
  11th of 18 and two points clear of the drop zone on matchday 3, and the
  preview called them "just outside the drop zone". Two points is small; five
  places is not. Gap lines now carry both.

- **A college-football preview asserted "Both programs finished last season
  ranked"** with no last-season data anywhere in its prompt. The grounding
  rules covered records, positions and gaps but never said last season was
  off-limits when no last-season line is supplied. Now they do.

Everything else on the slate checked out against the live table: Botafogo
"five points clear of the drop zone" (13th on 30, first relegation place on
25), Remo "four points from safety", Internacional "three points from safety",
and Flamengo "level on points with Palmeiras but have played a game more"
(52 from 26 against 52 from 25).

### Fixed (fourth round, and the reason guards exist)

Tightening the grounding rules moved the failure rather than removing it. Read
back off the live guide again after each deploy:

- **Seven NCAA soccer previews were the model REFUSING**, written verbatim into
  the EPG: "I don't have the standings, results, group information, or season
  progress data needed to write this preview. To ground the preview in facts
  rather than invention, I'd need:". Two more emitted markdown headings. The
  right instinct pointed at the wrong output: there is nobody to answer, the
  reply goes straight to a viewer.

- Told to always write something and given almost nothing, it **invented
  conference affiliations instead**: "Patriot League" for a MEAC vs MAAC
  fixture, "Pac-12" for UCLA (Big Ten since 2024) and for California (ACC),
  "Ivy League" for a Brown vs Saint Peter's tie. Every one read as
  authoritative and every one was wrong. It also placed a 6 September fixture
  "late-season".

**A rule the model can decline to follow is not a guarantee for text a viewer
reads.** The prompt now asks for all of this, and `reject_reason()` is what
makes it true: a response that is not a preview, that names a conference the
context never supplied, or that places the season with no "Season progress"
line to justify it, is treated as a failed call and the deterministic
description ships instead. On the verification run the guard caught four
inventions the prompt alone had not prevented.

- **The guards ran only on a fresh call**, so a cached response that predated a
  guard was served without ever meeting it: "late-season matches like this"
  survived a deploy that had already added the check meant to catch it,
  because the prompt hash had not moved and the cache short-circuited the
  check. All checks now live in one gate applied to the cached path too, which
  evicts and re-asks.

Final live sweep: 24 descriptions, 0 flagged.

### Fixed (fifth round: supply the fact instead of forbidding it)

Jake, on the guard rejecting "Pac-12": *"wdym it invented pac-12?"* He was
right and the correction matters. The Pac-12 exists with eight members in
2026 and **Washington State is one of them**; Washington moved to the Big Ten
in 2024. So that fixture really was Pac-12 vs Big Ten and the guard rejected a
TRUE statement. (UCLA and California were genuinely wrong, both having left.)

- **Conference is now SUPPLIED, at zero cost.** The `/games` payload the CFB
  source already fetches carries `homeConference` and `awayConference` per
  game. Forbidding a fact that was sitting in the response was the wrong shape
  of fix; with it in the prompt the guard passes on its own, and the model
  used it correctly on the next run ("against an ACC opponent").

- **Withholding the venue made the model invent one.** Neutral-site games said
  only "neither team is at home", so a game at Nissan Stadium in Nashville was
  previewed as played "in Oxford", Ole Miss's home town. The venue is now
  always stated, neutral or not, and the next run said "a neutral site in
  Green Bay" off Lambeau Field.

- **"Top-ranked Notre Dame ... carrying a #4 national ranking"**, which
  contradicts itself inside one sentence. Rank adjectives now have to match
  the number, enforced by a guard as well as a rule.

### Fixed (rivalries, and two bugs that had been live for a while)

Jake: *"if it's a rivalry game then that should be codified? is there a list
of cups / rivalries we can see / index / pull from? they don't change very
often."* Correct on all counts. CFBD has no rivalry endpoint (`/rivalries`
and `/teams/rivals` both 404), so this is `rivalries.json`, which already
existed with 20 CFB pairs and no trophy names.

- **20 -> 85 CFB pairs, 78 carrying a trophy name**, seeded from cfblabs.com's
  trophy index and cross-checked against Wikipedia's rivalry-games list. Every
  school name is validated against the live CFBD roster by a test, because a
  name spelled the way a human would is a silently dead entry.

- **The Egg Bowl had never once been detected.** The entry said "Mississippi";
  CFBD calls that school "Ole Miss", and neither string contains the other.

- **`Texas Tech vs Texas A&M` was scored as the Lone Star Showdown.** The
  matcher was a substring test, so the ["Texas", "Texas A&M"] entry matched
  Texas Tech. That is a SCORING bug, not a cosmetic one: `is_rivalry` feeds
  the score, so an ordinary fixture drew a rivalry bonus. Names are now
  matched whole, with a short list of tokens that mark a DIFFERENT
  institution ("State", "Tech", "A&M", directionals) so mascots and club
  prefixes still match ("Tottenham" / "Tottenham Hotspur FC", "Marseille" /
  "Olympique de Marseille") while "Texas" no longer matches "Texas Tech".

- The Apple Cup, the fixture that started this, is indexed and named.

### Fixed (the deterministic description read like a spreadsheet)

Jake, on the fallback text: *"yeah, it DOES read like a spreadsheet."*

Before:

    Matchday 26 of 38. Top 6 -> Libertadores * 7-12 -> Sudamericana * bottom 4 -> relegation.
    Cruzeiro EC 6th, 40 pts. CA Paranaense 3rd, 46 pts: 6 pts ahead.

After:

    12 matchdays left after this one. The winner takes the title, 2nd to 6th
    take Libertadores places, 7th to 12th take Sudamericana places, and the
    bottom 4 go down.
    Cruzeiro EC are 6th on 42 points, CA Paranaense are 3rd on 45 points, 3 pts ahead.

The band sentence is rendered from the same `thresholds` the arrow legend was
written from, so the two cannot drift; where the table size is unknown it
states the line ("anything below 17th goes down") rather than guessing how
many cross it. Matchdays REMAINING replaces the index, keeping the explicit
"Catch-up matchday" label for a postponement being replayed late (#3).

### Fixed (post-refresh read-back)

- **Naming the winner per row was not enough; the model mis-aggregated
  across rows.** The Manchester derby h2h holds two meetings, one won by each
  side, and the preview said "last season's derby victories" and attributed
  them to the club that had won ONE. Reading a row and aggregating several
  rows are different tasks, and the second is arithmetic, so
  `h2h_tally_line` now states the record outright ("Across those meetings:
  one win each for X and Y"). The regenerated description is accurate:
  "United stunned them on this same ground last January", which is the 2-0
  exactly.

- **A guard for title counts asserted without an honours line.** Added while
  investigating a Champions League preview that said Porto "has won the
  competition twice before". That particular claim turned out to be GROUNDED
  (the prompt carries "Honours (Champions League): FC Porto - 2 titles"; the
  probe that suggested otherwise passed `stage=None` when the real value is
  `LEAGUE_STAGE`). The guard is kept for the case where honours genuinely are
  absent, and it correctly stays quiet when the line is present.

### Known and accepted

- **Soccer previews can name a stadium that is not in the prompt.** A
  Manchester derby preview said "Old Trafford"; Football-Data.org publishes no
  `venue` field at all, so the source cannot ground it. Left as-is: the
  dangerous variant is a NEUTRAL site, where the home-ground inference is
  actively wrong, and that is already covered because CFB does supply both the
  venue and the neutral flag. For an ordinary home fixture the inference
  follows from the fixture itself.

### Fixed (rivalry sweep across the remaining seven sports)

The soccer and CFB lists had been validated against real rosters; NFL, NBA,
NHL, MLB, MLS, CBB and LigaMX never had been. Pulling their rosters found
**16 dead entries out of 61 names**, none of which had ever reported
anything, because a rivalry that never fires looks exactly like a fixture
that is not a rivalry:

- "Montreal Impact" (MLS) had been dead since the club was renamed CF
  Montréal in **2021**.
- "Los Angeles FC" is "LAFC" to ESPN, "New York Red Bulls" is "Red Bull New
  York", "DC United" is "D.C. United".
- "Los Angeles Clippers" is "LA Clippers"; "Washington" (NFL) is "Washington
  Commanders".
- Every LigaMX short form was wrong: "Club America" -> "América", "Chivas" ->
  "Guadalajara", "Pumas" -> "Pumas UNAM", "Tigres" -> "Tigres UANL".

Also **+29 pairs and +21 derby names**, each confirmed against a source
(Wikipedia's MLS rivalry cups and NHL rivalries lists, ESPN's rivalries
piece): El Tráfico, the Hudson River Derby, the Atlantic Cup, the Texas
Derby, the California Clásico, the Trillium Cup, the Brimstone Cup, the Rocky
Mountain Cup, the Heritage Cup, the Hell Is Real Derby, the Canadian
Classique, the Subway Series, the Freeway Series, the Crosstown Classic, the
Bay Bridge Series, the Battle of Alberta, the Battle of Ontario, El Súper
Clásico, the Clásico Regiomontano, the Clásico Capitalino.

Two things the sweep caught that are worth more than the entries:

- **The NHL entries were RIGHT and my instrument was wrong.** I built the NHL
  roster from `/v1/standings`, which spells the New York clubs "NY Rangers",
  and the check condemned three correct entries. `sources/nhl.py` reads
  `/v1/schedule`, which says "New York Rangers". The fixture is built from
  the schedule now, and its comment says why. Validating against the wrong
  endpoint would have broken working code to satisfy a broken test.

- **A global rename map broke the Apple Cup.** Applying
  "Washington" -> "Washington Commanders" across every sport also rewrote the
  CFB entry, where "Washington" is the correct CFBD school. The roster check
  did not catch it because it pooled every roster and accepted a name that
  resolved SOMEWHERE. It now validates per sport family: soccer prefixes pool
  (promotion and relegation move clubs between competitions), everything else
  stands alone, and a test asserts an NFL club does not resolve against the
  CFB roster.

Coverage is now **224 pairs, 150 named, across 17 competitions**, every name
validated against the roster its source actually publishes.

### Fixed (the matcher, tightened a second time, to fail closed)

Jake, on the diacritic folding: *"diacritics is interesting for matching.
Barcelona for example?"* That question landed on a live bug.

**Real Madrid vs Espanyol returned "El Clásico".** The token-subset matcher
treated "FC Barcelona" as a subset of "RCD Espanyol de Barcelona", so the
Clásico entry matched a fixture that is not the Clásico. Same class as the
Texas Tech bug and the same consequence: `is_rivalry` feeds the score, so an
ordinary league game drew a rivalry bonus.

The lesson is about the SHAPE of the previous fix, not the token list. It
carried a blocklist of tokens that mark a different institution ("State",
"Tech", "A&M"), which is **fail-open by construction**: it rejects only what
someone thought to list, and nobody thinks of a city name shared by two clubs
until it fires. Matching is now WHOLE-NAME equality after normalizing and
stripping a club-type suffix. Fail-closed, and the cost, spelling entries out
in full, is paid once and checked by a test.

Consequences, all applied:

- Fifteen entries expanded to their source spelling ("Tottenham" ->
  "Tottenham Hotspur", "Real Betis" -> "Real Betis Balompié", "Bologna" ->
  "Bologna FC 1909", "Feyenoord" -> "Feyenoord Rotterdam").
- Entries must now be internally consistent: BOTH names from the SAME source.
  Ligue 1 carried "Paris Saint-Germain" (Football-Data.org) paired with
  "Marseille" (SportsDB), which half-matched under the loose rule and matches
  nothing under this one. It is two entries now, one per source.
- The mascot-form case is gone: CFBD, the only college-football source,
  reports the bare school name, so "Texas Longhorns" never reaches the
  matcher and the entries are spelled CFBD's way.

Diacritic folding stays and is doing its own job, which is why the question
was a good one: it makes "Gremio FBPA" match "Grêmio FBPA" across sources
that disagree about accents, WITHOUT the fail-open looseness that let a
shared city name through.

### Added (soccer rivalries, same treatment as CFB)

Named derbies for every soccer competition with a source, verified against
Wikipedia, ESPN and per-country derby indexes rather than recalled:

| Competition | Pairs | Named |
| --- | --- | --- |
| EPL | 14 | 9 |
| EFL | 9 | 7 |
| La Liga | 7 | 6 |
| Serie A | 8 | 6 |
| Bundesliga | 5 | 4 |
| Ligue 1 | 7 | 6 |
| Eredivisie | 4 | 3 |
| Primeira Liga | 4 | 2 |
| Campeonato Brasileiro | 10 | 10 |

Brazil, the Eredivisie and the Primeira Liga had sources but NO rivalry
entries at all, so the Fla-Flu, the Grenal, De Klassieker and O Clássico were
all scoring as ordinary league fixtures.

- **Diacritics are folded in `_normalize`.** Football-Data.org writes "FC
  Bayern München", "Grêmio FBPA" and "São Paulo FC"; a human editing this file
  reaches for the ASCII form. Six freshly-written entries matched nothing for
  exactly that reason, which is the Egg Bowl failure wearing an umlaut. The
  entries are ALSO spelled the source's way, because the folding is a safety
  net for other sources and not a licence to write them wrong here.

- **`tests/fixtures/source_team_names.json`** snapshots every roster as its
  source spells it (football-data.org and CFBD, 2026-09-06), and a test
  asserts every rivalries.json name resolves against one. That is the guard
  the Egg Bowl needed and did not have: a rivalry that never fires looks
  exactly like a fixture that is not a rivalry, so nothing reported it. The
  failure message distinguishes the two causes, a spelling that differs from
  the source versus a club that left every tracked competition, and the
  second has a two-name allowlist (Sheffield Wednesday, Saint-Étienne) with
  reasons attached.

### Changed

- `SoccerSource._fetch_standings_with_seed` returns a `StandingsBundle`
  (position map, scoring table, current table, previous-season final table,
  seeded flag) instead of a 2-tuple.
- `SEED_PLAYED_THRESHOLD` and the outcome-band direction predicate
  (`is_bottom_outcome`) moved to `_util` as single definitions. Both were
  facts the scoring path and the prose path had to agree on, and #209 shipped
  precisely because the two paths disagreed about what the standings meant.
  `sources.soccer.SEED_PLAYED_THRESHOLD` still resolves for the sim harness.
- `_ordinal` consolidated into `_util.ordinal`; `plugin.py` and `honours.py`
  each carried a copy.
- `_is_catchup_matchday` reads the current table. On the seeded table every
  `played` is forced to 0, so `max(played)` was 0 and no fixture could ever be
  detected as a catch-up.
- `test_util`'s redaction guard checks the parsed import rather than matching
  a single-line regex, which failed on a correct multi-line import.

## [1.27.1] - 2026-08-31

### Fixed

- **Every `apply` crashed with `name 'source' is not defined`.** The 1.27.0
  refactor that moved the stream-pool build above the placeholder decision
  deleted the line binding `source`, which the logo resolver still uses. 1.27.0
  is withdrawn; use this release.

  It shipped through 4281 passing tests, a byte-compile gate, two external
  review rounds, a full-corpus sweep and a deploy, and was caught only when the
  action was finally driven end-to-end against a live container. Nothing in the
  suite could see it: `plugin.py` imports Django, so no test imports it or
  executes `_action_apply`, and `compileall` only checks syntax — an undefined
  name is valid syntax.

- **New gate: `tests/test_no_undefined_names.py`.** Runs `pyflakes` over every
  `.py` in the tree and fails on undefined names, which is precisely the class
  above. It carries a positive control (the file list must be non-empty) and an
  instrument check that plants an undefined name and asserts pyflakes flags it,
  because a detector that silently stopped working would report clean forever.
  **`pyflakes` must be in the test-run dependency list or the gate SKIPS.**

- **23 pre-existing undefined names in `tests/`** (`Dict`, `List`, `Tuple`,
  `Any` used in PEP 526 local annotations with no `typing` import). Harmless at
  runtime because local annotations are never evaluated, which is why they
  survived, but they were the noise that would have made the gate unreadable
  and got it scoped down or skipped.


## [1.27.0] - 2026-08-31

### Added

- **Preferred languages (`language_preferences`), an ordered list.** Replaces
  the English-only ordering that was reachable only by enabling the unrelated
  `widen_stream_pool` setting. `en` (the new default) prefers English
  commentary; `de, en` prefers German and falls back to English. Earlier in the
  list wins, a stream whose language cannot be read from its name sorts after
  your listed languages but ahead of ones you did not list, and nothing is ever
  removed for its language. Language tags were enumerated from 16,970 real
  stream names: 480 detections, zero false positives. `PL` and `US:` are
  deliberately NOT language tags (Premier League, and US Spanish-language
  broadcasting, own those in this domain).
- **Demote stream groups (`fallback_only_groups`).** Named channel groups whose
  streams sort behind everything else while staying playable. This is the fix
  for foreign-language backup feeds whose names carry no language marker.
- **Exclude stream groups (`excluded_groups`).** Named channel groups whose
  streams are never attached, not even as a fallback. Applied at candidate
  lookup as well as at apply, so the matcher cannot pick an excluded stream as
  a game's primary and leave the channel with no streams.
- **Provenance ordering.** A stream you attached to a channel of your own sorts
  ahead of one found only by the Path C M3U sweep. Zero configuration. Our own
  virtual matchup channels deliberately do not count as curation; counting them
  would make the signal self-reinforcing, promoting whatever the previous apply
  attached.

### Changed

- `widen_stream_pool` no longer affects stream ORDERING; it only widens the
  candidate pool as its name says. Use `language_preferences` for ordering.
- `tools/export_snapshot.py` now exports `channel_group_id` per stream plus
  `channel_groups` and `curated_stream_ids`, so an offline replay exercises the
  group policy and provenance instead of silently replaying the old path.

### Fixed

- Reported case: German-language backup feeds present in the M3U but never
  added as channels were attaching to Bundesliga matchups and, because
  ordering was quality-only, could lead the stack. (#206)

### Review fixes folded into this release

Two external review rounds. Each wrong answer looked exactly like a right one,
which is why they are listed rather than quietly squashed.

**Second round** (after the first cut of the exclusion pre-pass):

- **The placeholder decision now keys on the REAL stream pool.** The pre-pass
  asked the cheap question "does this source own a non-excluded stream?", but
  the pool also applies the matchup-name gate, so a channel owning one excluded
  stream for THIS game plus a live stream for ANOTHER game passed the check and
  then donated nothing. That published a non-placeholder channel with zero
  streams and, for an existing channel, deleted its old membership on the way.
  The pool build moved above the decision (`_build_stream_pool`, extracted with
  its dependencies injected so it is testable without Django), so the two
  cannot disagree by construction. Same fix covers a source channel with zero
  streams, and a cached `stream_ids` entry naming a feed the provider has since
  deleted (that one was pre-existing).
- **A channel kept for an active recording now has excluded streams stripped.**
  It never reaches the write loop, so its membership survived untouched and an
  excluded stream stayed attached indefinitely. Membership only: the channel and
  the Recording are what #146 exists to protect.
- **The excluded-stream count is a set of distinct ids.** It undercounted
  explicit-stream exclusions (no increment at all) and double-counted a stream
  shared by two matched source channels.
- **The corpus class guard was itself broken.** Its group-consistency loop had
  an unconditional `break`, so it only ever tested one language; it looked for
  tags only at the start of a name, missing `MK Dons`, `CF Monterrey`,
  `St Helens` and `TV TBA` sitting in its own committed fixture; the
  `Little Rock, AR` decoy silently tested nothing because its first word is not
  two letters; and its group fallback searched a bare two-letter code as a
  substring, so a generic group name could "prove" a language. All fixed, and
  the group-consistency assertion was REMOVED rather than weakened once its own
  positive control showed it had no rows to judge.
- **The manifest test now rejects nulls and non-strings** in keys the serializer
  declares as CharFields. It previously copied the allowed-key list only, so
  `"placeholder": null` passed locally and would be dropped upstream. The test
  now also states plainly that it cannot detect upstream contract drift.

**First round** (on the initial diff):

- **Exclusion now runs in the apply pre-pass, above `seen_markers.add(marker)`.**
  The first cut skipped the game below that line, which leaves an existing
  channel neither published nor reaped so it commits at the temporary parking
  number (the failure measured live on 2026-08-29 that stranded 22 channels at
  1400-1421). A game whose every candidate is excluded now falls into the
  existing "no source, no streams" path, which preserves DVR recordings.
- **A partially-excluded source channel keeps contributing its other streams**
  instead of being dropped whole.
- **The bare tag form admits digits and brackets** (`DE 4K Sport`,
  `DE [FHD] Sport`). Requiring a letter made those miss the tag and fall through
  to the team-name inference, reading a German feed as English.
- **An explicit audio label now beats a market tag.** `AU | Spanish Feed` was
  English and `MX | English Feed` was Spanish.
- **An explicit English broadcaster now beats an accented proper noun.**
  `BBC | São Paulo vs Santos` was demoted out of the English tier by the `ã`.
- **Feed-language markers are word-bounded**, so `German Feedback Channel` no
  longer reads as German.
- **The earliest tag by position wins**, so changing a later tag's punctuation
  cannot flip the answer.
- **`en-US` / `en_GB` normalise to their primary subtag**, instead of parsing
  cleanly and then matching nothing.
- **`tools/export_snapshot.py` excludes legacy owned tvg_id markers too**, so
  offline replay agrees with production about which streams are curated.
- **`SE` removed from the language-tag map.** It is Southeast in this domain
  ("SE Missouri", "SE Louisiana", 13 real rows) with zero rows using it as a
  Swedish tag. It survived the first cut because it was on a speculative
  starting list; the new corpus class guard in `tests/test_language_corpus.py`
  is what caught it. Swedish still resolves via "Swedish Feed".
- **A committed corpus class guard** (`tests/fixtures/stream_names_corpus.json`,
  475 real names sampled from a live 16,970-name corpus). The per-case tests are
  instance-shaped; this one asks a question about the MAP, so it fails on a
  colliding two-letter code nobody has thought of yet. Verified by adding `PL`
  and `SE` back and watching it go red.
- **A manifest/serializer contract test.** Dispatcharr silently drops a
  malformed field entry, so a plugin.json typo costs a setting that never
  appears in the UI with nothing reporting it. All three new fields were also
  validated against the real `PluginFieldSerializer` in a live 0.30.0 container.

## [1.26.0] - 2026-08-29

### Fixed

- **A finished game's guide entry no longer outlives its channel.** The
  post-game "Final: ..." programme ran until the next scheduled refresh, but
  the reaper deletes the channel minutes after the game ends. So for hours
  afterwards we were publishing a game-named programme bound to a channel
  number we no longer owned, and under compact numbering that number had
  already been handed to a different match. A player holding a guide it
  downloaded earlier showed the finished game over the new one. The post-game
  entry now ends when the channel does. (#204)

  This is what makes an exact compact range safe. Every programme published for
  a game now ends no later than the moment its number becomes available, so the
  handover cannot be misread, with no widened range, no reserved gap and no
  delay to backfill. Set the starting number to 400 with 25 channels and you get
  400-424.

- **A boxing card is no longer listed as live for a whole day.** The per-sport
  window is a match-recall tolerance (boxing's is 24 hours, to absorb a feed
  whose start times can be a day out), not an event duration. The guide entry
  now takes the shorter of that estimate and the 4-hour display default.

- **Changing "Remove finished games after" no longer strands a guide entry.**
  The end time baked into a game's guide entry is a snapshot from when it was
  written, while the reaper re-reads the setting on every tick, so lowering it
  used to delete a channel while a player's cached guide still showed that game
  on its number. The reaper now holds a game until its own published entry has
  ended.

- **Soccer channels were reaped before their own programme said the match had
  ended.** The apply path dated a game's end with a flat 4 hours for every
  sport while the reaper used the per-sport window (2.5 hours for soccer, 24 for
  boxing), so a soccer channel was removed 30 minutes before its own guide entry
  ran out. Both now come from the same function and cannot drift. (#204)

### Changed

- The compact-numbering settings no longer suggest reserving a wider range than
  you need. An exact range is safe, so "Compact range size" is now only about
  headroom.


## [1.25.0] - 2026-08-29

### Added

- **Compact channel numbering.** A new "Channel numbering" setting picks between
  the existing kickoff-time scheme (default, ~7-digit numbers that never move)
  and a compact range that keeps every channel inside a band you name, so
  "Starting channel number" 400 with "Compact range size" 25 gives you 400-424.
  A published game holds its slot until it finishes; new games are allocated
  above the highest slot in use, so reserving more numbers than you have
  channels delays slot reuse. Both settings explain the guide-accuracy tradeoff
  in the settings modal, and the README has a "Channel numbering" section
  covering the M3U/XMLTV escape hatch (TVG-ID Source = TVG-ID) that removes the
  tradeoff entirely for non-Xtream-Codes users. Numbers already used by your
  other channels are skipped: the guide identifies a channel by its number
  alone, with no group attached, so a band laid over an existing lineup would
  otherwise break the guide for every channel it touched. (#202)

### Fixed

- **The XMLTV output no longer serves a stale guide after an apply or a reap.**
  Dispatcharr caches `/output/epg` for 300s and drops that cache from a single
  `post_save` receiver on `Channel`, which this plugin deliberately bypasses to
  avoid the same receiver's `ProgramData`-wiping half. So nothing invalidated
  it, and for up to 5 minutes after every slate change the M3U (2s cache) and
  the Xtream Codes endpoints were correct while the XMLTV was not: a
  server-side instance of the #117 guide mismatch, present even for clients
  that cache nothing. Apply now invalidates the cache after its transaction
  commits, which covers reap too since reap delegates deletion to apply. (#201)
- **"Starting channel number" no longer promises something it does not do.** Its
  help text said you could pin a fixed number "if you want them at a known
  location", which was false under the kickoff-time scheme where the time-based
  term dwarfs the base. It now states what the setting does in each mode. (#202)


## [1.24.0] - 2026-08-29

### Added

- **Finished games are removed from the group without waiting for a refresh
  (#196).** New setting `remove_finished_after_minutes` (0 = off, the default).
  A game that ended more than N minutes ago has its channel reaped on its own
  schedule, instead of lingering until the next of the five daily runs.

  The end time is estimated with the SAME per-sport window the EPG matcher
  already uses (about 4 hours for gridiron, 2.5 for soccer), so the setting is
  measured from that, not from kickoff. A second duration table would be free
  to drift from the one the guide entry is written against, and the reaper
  would then delete a channel whose own programme still said the game was on.

  **Mechanism: a thread that sleeps until the next known expiry, not a fixed
  poll and not a per-channel timer.** There is no "game ended" event to
  subscribe to (Dispatcharr's hooks fire on stream and feed activity, not on a
  game clock), and a `threading.Timer` per channel would die with its uWSGI
  worker AND duplicate across workers, since the plugin is instantiated once
  per worker. Deriving the deadline from the persisted cache each tick gives a
  timer's precision with a poll's robustness and self-heals after a restart. A
  30-minute cap acts as a heartbeat when the cache is empty or unreadable.

  A game whose start time will not parse is never reaped: a row we cannot date
  is a row we must not delete on a guess.

  Deletion is delegated to the existing apply path rather than reimplemented,
  so reaping inherits the DVR-recording protection, the archive re-home, the
  ChannelStream and EPGData cleanup, and the signal-safe queryset deletes. The
  reaper edits the cache and calls apply; a second deletion path would be a
  copy that has to stay in agreement with the first.

  Runs out of process and under the SAME lock as apply: reaping deletes
  channels and then re-applies, so it races apply exactly as apply races
  itself (#155), and apply's bulk DB writes wedge a gevent worker (#142).

  Also available on demand as the **Remove finished games now** action.

- **Backfill from a bench as games finish (#197).** New setting `bench_size`
  (0 = off, the default): how many EXTRA scored games to retain beyond
  `max_games` as promotion stock. When the reaper drops N finished games it
  promotes up to N benched games in score order, so the group holds its size
  through the day instead of draining.

  Previously everything below `max_games` was discarded at the cap even though
  it had already been fetched, scored and Monte-Carlo simulated at full cost,
  so there was nothing to promote from. The cache now carries `games` (on air)
  and `bench` (stock) as separate lists, which means the apply path needed no
  change at all: it still applies exactly the list it is handed.

  A benched game is skipped if it expired while sitting there (promoting it
  would create a channel the next tick deletes) or if it has no broadcast
  match (apply would make it a placeholder, not a watchable channel).

### Fixed

- **`_write_cache` used one fixed temp path for every writer.** A uwsgi
  worker, the scheduler's pipeline subprocess and the reaper's can all
  legitimately write the cache at once, and a shared `cache.json.tmp` lets one
  truncate the file another is still writing, so the atomic `os.replace` could
  publish a half-written cache. The temp name is now per-process and
  per-thread, and is cleaned up if the write fails.

### Changed

- Test suite: the plugin- and tasks-module loaders lived in eight
  byte-identical copies across six test files. They now live once in
  `tests/conftest.py` as shared fixtures. A drifting copy would have made one
  file's tests load a differently-constructed module with nothing to report it.


## [1.23.0] - 2026-08-29

### Changed

- **The rank signal now scores a team's percentile within its own ranked
  pool, replacing two formulas that hard-coded a 25-team pool (#194).**

  A rank only means something relative to how many teams carry one. A league
  table ranks every club, so every fixture took the both-ranked branch worth
  up to 10.0; a poll ranks the top 25 of a much larger field, so 111 of 136
  FBS teams are unranked and nearly every game took the one-ranked branch,
  capped at 4.17.

  ```
  both ranked: max(0, (50 - (ra + rb)) / 4.8)   # up to 10.0
  one ranked:  max(0, (26 - rank)      / 6.0)   # up to  4.17
  ```

  The consequence, measured on live data 2026-08-29: **any league fixture
  whose ranks summed to 30 or less outscored `#1 vs unranked`**, and ranks
  summing to 30 is a 14th-vs-16th place game. Ordinary mid-table soccer
  produced `rank_pair` values of 4.38 to 9.58 while the entire NCAAF slate
  was capped at 4.17. It was backwards on the merits too: being ranked #1 of
  136 is a stronger claim than 1st of 20.

  The same hard-coded 25 was wrong in the other direction for small leagues:
  with a 20-club table the rank sum can never exceed 40, so a
  last-vs-second-last fixture collected `(50 - 40) / 4.8` = 2.08 points for
  nothing but being in a short league.

  Now one formula for both cases:

  ```
  exhaustive (league table):  (pool - rank) / (pool - 1)   # last -> 0.0
  selective  (25-deep poll):  (pool + 1 - rank) / pool     # last -> 1/pool
  rank_pts = mean(strength_home, strength_away) * 10 * weights.rank
  ```

  The exhaustive/selective split is load-bearing: last place in a league is
  genuinely the worst team, but the last entry in a poll is still a top-20%
  team. Collapsing both to 0.0 made `#25 vs unranked` score identically to
  `unranked vs unranked`.

  `pool` comes from the standings table for a league source and from
  `SportSource.rank_pool_size` (default 25) for a poll source.

  **This is surgical, not a rescale.** For a 25-deep pool it lands within a
  rounding step of the old numbers, so poll sports keep their magnitude:

  ```
  case                            OLD    NEW
  #1 vs #2      (pool 25)        9.79   9.79
  #1 vs unranked(pool 25)        4.17   5.00
  #7 vs unranked(pool 25)        3.17   3.75
  1st vs 2nd    (pool 20)        9.79   9.74
  14th vs 16th  (pool 20)        4.17   2.63
  19th vs 20th  (pool 20)        2.29   0.26
  ```

  Existing caches lack `rank_pool_size` and fall back to a 25-deep pool,
  which is right for the poll sources that dominate a pre-upgrade cache and
  self-corrects on the next refresh.

  The breakdown keys `rank_pair` and `one_ranked` are unchanged, so naming
  tokens and cache readers keep working.


## [1.22.0] - 2026-08-29

### Fixed

- **NCAA Football pulled every NCAA division, which timed out the whole
  refresh once the season opened.** `auto_pipeline` had been failing on most
  runs since 2026-08-21 with `pipeline subprocess timed out after 1500s`, so
  the guide stopped updating entirely and the cache went stale. NCAAF itself
  looked fine in the summaries (134-136 games), which is why it was not the
  obvious suspect.

  **Root cause:** `NcaafSource.fetch_upcoming` filtered CFBD's `/games` by
  time window only, never by division, so every Division II and III fixture
  entered the pipeline. Each emitted row costs a Monte Carlo importance
  simulation, and those rows cannot even score: the season replay population
  was already FBS-only, so a team outside it has no estimated strength and
  returns 0.00 every time. Measured against the live 2026 season on
  2026-08-29:

  ```
  next 7 days: 157 games   FBS-involved 27 | FCS-only 45 | D-II/D-III 85
  compute_match_importance: ~7.0s per game
    -> 157 x 7s = ~1100s of the 1500s budget, ~600s of it on games
       structurally incapable of scoring above zero
  ```

  All summer this was inert: the offseason returned no upcoming games, so the
  cost was zero. Week 1 filled the lookahead window and the pipeline went over
  budget on the first day of the season.

  The filter now gates BOTH the emitted games and the simulated season
  population from one predicate, so the two cannot drift apart.

- **A failed `/rankings` request was logged as "offseason".** Any transient
  CFBD failure zeroes the entire NCAAF slate for that run, and the log line
  claimed the season was over. Request failure, unpublished poll, and
  missing-poll-in-snapshot are now three distinct messages at the right
  levels.

- **FCS opponents were bucketed into CFB win-count bands off a one-game
  schedule.** The division filter for GAMES is an either-side rule, because
  an FBS team's win over an FCS opponent counts toward its bowl eligibility
  and the game has to stay in the population. That pulled the FCS opponents
  into the simulated state as a side effect: measured 2026-08-29, 100 of the
  238 teams in the FBS-only population had 4 or fewer games and most had
  exactly 1, so they were scored against "6+ wins = bowl eligible" on a
  schedule that cannot reach it. Their contingency tables degenerated and
  their leverage read 0, the right number for the wrong reason.

  `PointsBasedSportSource.outcome_eligible_teams()` now separates "games
  needed to count a selected team's record" from "teams eligible for this
  league's outcome bands". Defaults to None (no filtering), so MLB, NBA,
  NHL, WNBA and the NCAA baseball/softball/basketball sources are
  unchanged.

- **The season schedule was fetched twice per refresh.** The upcoming-window
  path and the Monte Carlo population made separate identical `/games`
  calls, so they could disagree (a classification edited between them, a
  season-year boundary crossed mid-refresh) with no way to see it. One
  cached fetch now feeds both, which makes "the simulated universe matches
  the emitted universe" structural instead of a convention, and halves the
  request cost against the 1k/day free tier. A failed fetch is deliberately
  not cached.

### Added

- **`NCAA Football divisions` setting** (`ncaaf_divisions`): `D1 FBS only`
  (default) or `D1 FBS + FCS`. Division II and III are never pulled. FCS
  teams stay unranked because the AP Top 25 is an FBS poll, so under
  `D1 FBS + FCS` those games enter as low-scored filler and an FBS-vs-FCS
  game is ranked on its FBS team.


## [1.21.0] - 2026-08-26

### Added

- **English domestic cups: EFL Cup (Carabao Cup) and FA Cup (#190).** Two new
  toggles, both off by default, backed by ESPN's keyless site API.

  Reported as "Tottenham v Charlton is on tonight and it isn't in my Top
  Matchups". The game was carried on six-plus channels in the guide (beIN Sports
  AU/FR/Arabic, ESPN Brasil, Nova Sport CZ) and the matcher never went looking
  for it, because no cup fixture had ever entered the pipeline.

  **Root cause:** the soccer competition catalog is bounded by what
  Football-Data.org's free tier serves, so every competition FD.org gates behind
  a paid plan is structurally absent regardless of channel availability. That is
  all four English domestic cups. Verified against the live API with the
  plugin's own key on 2026-08-26:

  ```
  code=FLC  Football League Cup  plan=TIER_THREE   -> HTTP 403
  code=FAC  FA Cup               plan=TIER_TWO
  code=PL   Premier League       plan=TIER_ONE     -> 200, 4 matches
  ```

  Same key for both, so it is plan scope and not a bad key or a rate-limit.
  FD.org's free tier is exactly 12 competitions and no cup of any country is
  among them. Hence ESPN, and hence a new source rather than a
  `soccer.py::COMPETITIONS` entry, which would 403 on every refresh and
  contribute zero games silently, i.e. reproduce the reported symptom.

  **Rounds** come from ESPN's per-event `season.slug`, the same mechanism
  `ncaa_soccer_cup` uses. Both cups publish 8 ordered rounds and the maps are
  deliberately per-competition: the EFL Cup has a preliminary round the FA Cup
  does not, the FA Cup has a fifth round the EFL Cup does not, and the shared
  names sit at different depths (the FA Cup's fourth round is its round of 32,
  the EFL Cup's is its round of 16).

  **No importance simulation and no ranks**, both deliberate. A cup has no
  league table; simulating the bracket instead would need the whole bracket,
  which ESPN publishes one day at a time, and the EFL Cup semifinal is two legs
  while every other round is single-leg. Ranks stay `None` because that is what
  makes the giant-killing shape score correctly: `score_game` awards rank points
  only when a rank is present, so a Premier League side drawn against a League
  One side gets no rank-gap penalty for being lopsided. A tier-derived
  pseudo-rank would actively hurt.

  Early-round ties score LOW on purpose (a new `CUP_R*` stage band ramping to
  just under the shared `QUARTER_FINALS` score) and sort to the bottom, where
  `max_games` trims them. An EFL Cup second-round Wednesday is ~25 fixtures;
  they are thin-slate filler, which this plugin intends, not noise to floor
  away.

  **No favorites gate**, unlike the friendlies sources: a friendly is an
  exhibition whose only claim to a slot is the favorite signal, whereas a cup
  tie has real elimination stakes and a quarterfinal between two clubs you do
  not follow is a genuine top matchup.

### Changed

- **The per-day ESPN scoreboard sweep is now shared** between `friendlies.py`
  and the new `english_cup.py`, as `_espn.sweep_upcoming_scoreboard`. It owns
  the US-Eastern-bucket lookback, the FINISHED drop, the stale-SCHEDULED age
  floor, and the event-id dedupe. Both date constants encode the reasoning for a
  live bug each, and duplicating that reasoning is how it drifts. The
  bracket-flavoured sources are deliberately NOT routed through it: they sweep a
  fixed calendar window and KEEP finished games, because a bracket's state is
  derived from results already played.

### Fixed

- **The tournament-stage note in the EPG description no longer leaks the
  internal stage enum.** These notes are user-facing (they are the "why did this
  game rank here" text), and the note was the lower-cased raw label, so
  `SEMI_FINALS` read as "semi finals" and the new cup labels would have read as
  "cup r2". It now reuses `tournament_stage_label`, the same prettifier the
  `{tournament}` naming token uses, so each stage has one spelling across the
  EPG text and the channel name: "Semifinal", "Round 2".

## [1.20.1] - 2026-08-17

### Fixed

- **Match identity for eleven sources no longer depends on kickoff time (#181).**
  `simulation._same_match` consults an id only when BOTH rows carry the same key,
  and the fixture pool from `remaining_matches` stamps `game_id`. Eleven sources'
  `fetch_upcoming` stamped only their own `<sport>_game_id` / `espn_event_id`, so
  the target row shared no key with the pool and identity silently degraded to the
  `(home, away, start_time)` fallback.

  That fallback is not equivalent. `points_based.remaining_matches` substitutes a
  2099-01-01 sentinel for a fixture with no published start time, and a
  **rescheduled** game (routine in MLB and NFL) simply has a different kickoff in
  the two separate fetches. Either way the target fails to match itself, is
  sampled a second time as a "remaining" match, and the contingency table
  describes a season the recorded W/D/L row does not. Nothing raises; the
  importance number is just wrong. MLS shipped this live and it was fixed in #65;
  this is the same defect everywhere else.

  Fixed by stamping `game_id` alongside the existing sport-specific id in:
  `mlb`, `mls_cup`, `nba`, `ncaa_baseball`, `ncaa_soccer`, `ncaa_soccer_cup`,
  `ncaa_softball`, `ncaaw_basketball`, `nfl`, `nhl`, `wnba`.

  **Scope correction:** the issue named four sources; the real population is
  eleven, found by generalising the check across `sources/` instead of
  enumerating. `mls.py` and `friendlies.py` also stamp a sport-specific id and are
  deliberately NOT changed: both inherit `SportSource` directly, whose
  `remaining_matches` raises `NotImplementedError`, so they never reach the
  simulator and the key would be inert. That exemption is itself pinned by a test.

  Deliberately not auto-mirrored in `GameRow.__post_init__`: the mirror is only
  correct where the sport-specific id really is per-GAME identity, and an event id
  covering several games would map wrongly and silently. The justification now
  lives once on `GameRow.extra`, with a one-line pointer at each site.

  Guarded by `tests/test_match_identity_contract.py`, an AST rule over the whole
  `sources/` tree, so a source written later cannot reintroduce it. Verified by
  reverting `sources/` to pre-fix with the tests kept: exactly 11 assertion
  failures, one per affected file, and nothing else moved.


## [1.20.0] - 2026-08-17

### Changed

- **The game-thumbs logo tier is now OPT-IN and off by default.** 1.19.0 shipped
  `game-thumbs base URL` defaulting to the vendor's public instance, which opted
  every installation into a third-party service that then sees which fixtures the
  user curates and whose uptime their guide's logos depend on. Nobody chose that;
  it was a default. A capability worth having is not a dependency worth imposing.

  The default is now blank, which disables the tier outright: no HTTP is issued
  to anyone, and a game with no SportsDB thumbnail falls straight through to the
  league/tournament badge exactly as it did before 1.19.0.

  Nothing is removed. The 30 verified league slugs, the 27 alias mappings, the
  rate-limit pacing and the ~80 tests all remain, and the tier works the moment a
  base URL is set. **Self-hosting is the recommended way in**
  (`ghcr.io/sethwv/game-thumbs`), since it also escapes the public instance's
  30 requests/minute cap. The public URL is still recorded in the help text and
  as `gamethumbs.PUBLIC_INSTANCE_URL` for anyone who deliberately opts into it.

  What it costs when off, measured on a live 23-game slate: 6 channels keep a
  real SportsDB matchup thumbnail and the other 17 show a league badge, instead
  of all 23 showing a real per-game image. That trade is the user's to make, not
  the plugin's.

  Four new tests assert the default cannot drift back on, including one that
  fails if the default base URL ever reaches the network.


## [1.19.1] - 2026-08-17

### Fixed

- **The SportsDB API key no longer reaches a log call at all.** `_http_get_json`
  logged `redact_secrets(url)`, and SportsDB carries the key as a PATH SEGMENT,
  so the URL is key-bearing by construction. The redaction was working, so this
  was not a live leak — but the safety depended on the redactor staying correct,
  and neither a reader nor a static analyser can confirm that from the call site.
  CodeQL's `py/clear-text-logging-sensitive-data` flagged exactly this shape and
  blocked the 1.19.0 listing in `Dispatcharr/Plugins`.

  `_http_get_json` now takes a STATIC endpoint label (`"searchevents"` /
  `"lookupleague"`) and logs that instead, so the key has no path to the log.
  An exception object still goes through the redactor, because urllib's
  `HTTPError` stringifies the request URL and that cannot be restructured away.

  This is a preventive/structural change: 0 tests witness a defect (there was
  none), 3 guard the property, and the one that fails under the structural
  mutation is `test_call_sites_pass_a_static_label`, which asserts both call
  sites pass a literal.


## [1.19.0] - 2026-08-15

### Added

- **game-thumbs bridges team-name vocabulary gaps (#175).** The tier added in
  #174 resolves a matchup from the team pair, so a league whose team names
  differ from ESPN's vocabulary degraded to the league badge even though
  game-thumbs carries the fixture. `CA Paranaense` and `Athletico-PR` share no
  substring, so upstream's own partial matching cannot bridge them.
  - New `gamethumbs_aliases.json` maps our source's name to the league's ESPN
    name, per league. A definitive miss is now retried **once** with the aliased
    name before being negative-cached.
  - The alias goes **second**, after the raw name has already missed. That
    ordering means an entry can only ever add a logo: an alias that goes stale
    cannot break a pair that currently resolves, and an unaliased miss still
    costs exactly one request.
  - A 429 is still never a miss and never spends the alias retry. Rate limiting
    says nothing about vocabulary, and treating it as a miss would blank a whole
    slate of logos for the negative-cache TTL.
  - 27 aliases across 6 leagues, none of them guessed. game-thumbs answers an
    unknown team with a 400 whose body enumerates the entire league, which makes
    it an oracle: all 30 league lists were pulled that way and diffed against
    every one of the 346 team names our sources actually emit, then both halves
    of each pair were confirmed with real requests (left side `400 Team not
    found`, right side `200 image/png`). Brazilian Serie A, La Liga, Ligue 1,
    Bundesliga, Primeira Liga, Serie A and the Champions League needed entries;
    the Premier League, Championship, Eredivisie, World Cup, Euros, MLB and NHL
    swept clean and deliberately have none.
  - Kept out of `team_aliases.json` on purpose. That file belongs to the
    matcher, its values become **strong** EPG-matching keywords, and it is flat
    where this has to be per-league — a bare club name is not unique worldwide,
    and the same club needs its own entry in each competition it plays in.

## [1.18.0] - 2026-08-15

### Added

- **game-thumbs as a second matchup-logo tier (#174).** TheSportsDB only has a
  thumbnail if it pre-rendered one for that specific indexed event, so its
  coverage tracks how well it indexes a league. Measured on a live instance:
  9 hits and 9 misses across 18 fixtures, with every MLS, Brazilian Serie A and
  NCAA soccer game missing and falling through to a league badge that looks
  identical for every game in that league.
  [game-thumbs](https://github.com/sethwv/game-thumbs) composites two ESPN
  crests on request, so it resolves from the team pair alone whether or not the
  fixture is indexed anywhere. It slots in between the SportsDB thumb and the
  badge, leaving the rest of the #102 order intact, and the composite is
  downloaded to `/data/logos/` exactly like a SportsDB thumb so an outage cannot
  break already-applied channels.
  - New setting **game-thumbs base URL**, defaulting to the public instance.
    Blank disables the tier. Self-host `ghcr.io/sethwv/game-thumbs` to escape
    the public instance's 30 requests/minute cap.
  - 30 leagues mapped, every slug confirmed live by rendering a real fixture and
    getting back a `200 image/png`. The slugs are ESPN-style and not guessable
    (men's college basketball is `mens-college-basketball`; `ncaa/basketball/mens`
    404s).
  - Rate limiting is paced under rather than discovered: requests are spaced to
    stay below 30/min and a 429 is retried once honouring `Retry-After`. A 429 is
    never negative-cached, because doing so would turn a one-minute throttle into
    a day of league badges for every game caught in it.
  - The apply summary now reports both tiers, e.g.
    `Matchup logos: 9 SportsDB + 8 game-thumbs, 3 league badge, 1 source-channel`.

### Fixed

- **Sweep no longer depends on the logo file being a JPG.** `marker_to_filename`
  gained an extension parameter for the PNGs game-thumbs returns, and
  `sweep_stale_logo_files` now builds its live set across every extension the
  module can write. Without that pairing the first apply after a composite was
  written would have treated the live game's own PNG as stale and deleted it.
- Documentation rot: the README described the plugin's `EPGSource` as `dummy`,
  which contradicts the `DO NOT use source_type="dummy"` constraint in
  `plugin.py` (a dummy source makes Dispatcharr overlay generated filler on top
  of the real programming). Two settings help texts still named the
  source-channel logo as the only fallback, predating the #102 badge tier.
## [1.17.3] - 2026-08-15

### Fixed

- **MLS importance read ~0 for the whole season (#65).** The conference
  standings sources swept the season fixture list only as far as `now + 7
  days`, then handed that to the Monte Carlo simulator, which projects each
  simulated season to its END. With a week of fixtures left to play no
  simulated season separates a bubble team's final standing from any other,
  so Kendall tau-c collapsed to 0 on every threshold band and MLS games
  scored no importance points.

  The sweep now covers the whole Feb-Nov season window. Measured live
  mid-season (2026-08-15), Eastern Conference: remaining fixtures went from
  13 to 95, games scoring nonzero importance from 9/18 to 18/18, and mean
  importance points from 0.37 to 0.87. 16 of 18 emitted Eastern games and 15
  of 16 Western games now register `playoff_bubble` leverage.

  This was diagnosed in #65 as ESPN publishing only 1-2 weeks of future MLS
  fixtures. That was wrong: the thin endpoint is `/teams/{id}/schedule`,
  while the scoreboard endpoint the plugin actually uses had all 241
  remaining fixtures published. No fixture synthesis was needed; the code was
  simply asking for one week of a season it needed all of.

- **The MLS season fetch is one HTTP call instead of ~300.** ESPN's
  scoreboard accepts a `dates=YYYYMMDD-YYYYMMDD` range but paginates it,
  silently returning only the first 100 events unless an explicit `limit` is
  passed. With the limit, the whole season arrives at once: verified live
  that the range response and the 303-call per-day sweep it replaces produce
  identical event-ID sets with identical kickoff times. A response that comes
  back at the limit is now logged as possibly truncated. Whole-season fetch
  time measured at ~1.0s per conference.

- **The target match could be simulated twice, silently corrupting its
  importance score (#65).** `PointsBasedSportSource.apply_result` records
  `extra["game_id"]` into the applied set that `remaining_matches` filters on,
  but the MLS conference sources stamped their emitted rows with
  `espn_event_id` only. A target row carrying neither `game_id` nor `fd_id` is
  invisible to that dedup, leaving `simulation._same_match`'s
  `(home, away, start_time)` fallback as the only guard. That fallback holds
  only while the fixture pool and the emitted row agree on a kickoff time; a
  pool fixture with no published date gets the 2099-01-01 sentinel
  `points_based.remaining_matches` substitutes, the two dates disagree, and the
  simulator plays the target a second time as a "remaining" match. The
  contingency table is then built from a season that the recorded W/D/L row
  does not describe. Nothing raised: the importance number was just wrong.

  `_same_match` now resolves identity from `game_id` as well as `fd_id`
  (consulting a key only when both rows carry it, so ids from different
  namespaces cannot collide), and the MLS sources emit `game_id` alongside the
  `espn_event_id` that cache.json consumers already read.
## [1.17.2] - 2026-08-15

### Added

- **Field-event sports now get a league badge instead of the channel logo
  (#104).** Formula 1, NASCAR, PGA, UFC, ATP, WTA and boxing have no head-to-head
  opponent pair, so the matchup-thumbnail path can never produce anything for
  them: their `away` is the "Field" sentinel and the `"<home> vs Field"` search
  matches no SportsDB event. That left every one of these games falling all the
  way through to the provider's channel logo ("ESPN"), which is the least
  useful image a curated matchup can carry. The league badge is the best logo
  these sports will ever get, so they are now mapped:

  | Prefix | SportsDB id | `strLeague` |
  | --- | --- | --- |
  | `F1` | 4370 | Formula 1 |
  | `NASCAR` | 4393 | NASCAR Cup Series |
  | `PGA` | 4425 | PGA Tour |
  | `UFC` | 4443 | UFC |
  | `ATP` | 4464 | ATP World Tour |
  | `WTA` | 4517 | WTA Tour |
  | `BOX` | 4445 | Boxing |

  Every id was resolved live through `lookupleague.php` and confirmed to return
  both the expected `strLeague` and a non-empty `strBadge`, with a known-good
  control (4328) re-run in the same batch — the free API key answers a burst
  with HTTP 429 or an empty body, and both are indistinguishable from "no such
  league" unless you check.

  `BOX` (4445) survived a challenge worth recording: an independent bulk sweep
  of ids 4380-4900 reported that no generic boxing league existed in that range,
  which would have meant 4445 was wrong. Re-checking found the opposite — that
  sweep reported only 3 Fighting leagues where paced per-id lookups with a
  passing control found at least 16, so it was missing ~80% of the range and
  reporting the gaps as absences. 4445 was confirmed three separate times, and
  its badge downloads as a real 474KB PNG. The `DO NOT trust a bulk sweep's
  absences` note now sits above the map.

  `BOX` maps to SportsDB's **generic** `Boxing` league, not to a promotion.
  The source is cross-promoter, so a Top Rank or Matchroom badge would be wrong
  on every card the other promoters put on — the id carries a `DO NOT` comment
  saying so.

  Still unmapped, deliberately: the NCAA sub-sport prefixes (`NCAAW`,
  `NCAAMSOC`, `NCAAWSOC`, `NCAABSB`, `NCAASBL`) and the friendlies prefixes
  (`FRIENDLY`, `FRIENDLYW`, `CLUBFRIENDLY`). The free tier caps every league
  listing at five rows with no way to page past them, so their leagues could
  not be confirmed, and an unverified id is worse than a missing one: a missing
  prefix falls through to the channel logo, a wrong one silently paints a
  wrong-sport badge on every game of that sport.

### Fixed

- **Dropped five dead `_SPORT_HINT` entries.** `CWBB`, `NCAAB`, `NCAAS`,
  `NCAAMS` and `NCAAWS` are prefixes no source has emitted for some time; they
  matched nothing and only made the hint map look like a registry of live
  prefixes when it is not.
## [1.17.1] - 2026-08-15

### Fixed

- **Tennis and golf events no longer match unrelated sports' channels (#169).**
  Reported by a user on v1.16.0: `WTA Warsaw T-Mobile Polish Open` and
  `ATP Cincinnati Open` were both matching a PDC darts channel
  (`European Tour 12 _ Czech Darts Open`) as `regex_strict`.

  Field-event sources put the EVENT name in `home`, and it runs through the
  same splitter as a team name. The last-word relaxation therefore emitted a
  tournament title's final token as a STRONG keyword, one that admits a
  candidate on its own, but that token is a generic competition noun shared
  across every sport. Measured over the 22137 real channel and stream names in
  a live snapshot: `Championship` matched 383 of them, `Open` 157, `Prix` 93,
  `Masters` 87. Same family as the numeric case `_is_weak_last_word` already
  blocks (`UFC 329: ... Holloway 2` -> `2`), which only covers short and
  numeric last words.

  Replayed through the real lookup against a 6708-channel snapshot, the two
  reported events had been attaching **14 channels and ~140 streams** of darts
  coverage each. After the fix `Cincinnati Open` matches its genuine broadcast
  (`DAZN CA 26: Cincinnati Open - Day 2 - Session 2`) and
  `New Zealand Darts Masters` matches the real PDC feed, so removing the
  wildcard recovered correct matches rather than only deleting wrong ones.

  Suppressing the last word also must not promote the two-word prefix, which
  would trade one wildcard for another: `New Zealand Darts Masters` would have
  promoted the bare country `New Zealand`, going from 87 corpus hits to 121.

  Corpus diff over both populations: 26 event names narrowed, 0 widened, and
  **0 of 184 real team names changed**, so the two-team leagues are untouched.


## [1.17.0] - 2026-08-12

### Added

- **Curated channels now land in your Channel Profiles (#172).** Reported by a
  user: "the visibility for the created channels is disabled for all my profiles
  except for All". Dispatcharr creates `ChannelProfileMembership` rows in its API
  view layer, for channels made through its own UI, so channels a plugin creates
  through the ORM get none, and the m3u/XC output filters a named profile on
  `channelprofilemembership__enabled=True`. The result is a channel that is
  present under `All` (which applies no membership filter at all, and is not a
  profile) and switched off in every named profile. Measured on a live instance
  before the fix: 24 plugin channels, 19 profiles, 0 membership rows.

  Apply now sets that membership. **Blank, the default, means every profile**,
  matching what Dispatcharr itself does for a hand-created channel. The new
  "Channel Profiles to enable" setting takes a comma-separated list of profile
  names to narrow it, matched case-insensitively against the names shown in the
  UI. The setting converges: profiles listed are turned on and profiles left out
  are turned off, so removing a name removes the channels from that profile on
  the next apply. A name matching no profile is reported in the Apply result and
  logged next to the list of names that do exist, rather than being guessed at
  or silently ignored.

  Every channel the plugin owns is covered, not just the ones a given run
  creates, so an existing install heals on its first apply after upgrading.

### Changed

- **`channel_profile_name`'s help text now says it is a channel GROUP**, not a
  Channel Profile. The id is a long-standing misnomer that cannot be renamed
  without dropping every existing install's saved value, and it became actively
  confusing the moment a real Channel Profile setting landed beside it.
## [1.16.1] - 2026-08-12

### Fixed

- **A dry-run apply no longer looks like a silent success (#170).** Reported by
  a user whose group and channels never appeared: his log ended with
  `auto_pipeline task <id> complete: status=ok` and nothing else, because
  `dry_run` defaults to true and three things conspired to hide that. On an
  install with no group yet, apply returns from its dry-run branch before
  logging anything; "Refresh + apply now" runs in the background, so the
  "[dry] Would create..." message it returns is discarded and never reaches a
  toast; and the thread body logged only `status=`, not the message. All three
  are closed. The background runner now logs the result message alongside the
  status, both of apply's dry-run exits state the consequence and the remedy
  ("Apply writes nothing. Untick it in this plugin's settings...") in the
  message AND in the log, and **Show current state** reports when dry run is on.

### Changed

- **Show current state prints its warnings at the BOTTOM.** An action result
  renders as a toast anchored bottom-right that grows upward and cannot be
  scrolled, so a 30-line status dump pushed its own opening lines off the top of
  the screen: a banner at the top was a banner nobody could read. The broken
  name-template warning (#126) moves down there with the new dry-run notice.

## [1.16.0] - 2026-07-30

### Added

- **European public broadcasters now match (#143).** ORF, ARD, ZDF and SRF put
  the competition in the programme title and the actual fixture in the
  sub-title, in the local language: title `FIFA Fußball WM 2026`, sub-title
  `Gruppe F: Schweden - Tunesien`. The matcher read only the title, so those
  broadcasts produced no candidates and the games never matched at all. The
  candidate pre-filter now also reads the sub-title and the description, and the
  both-teams regex tier reads them too, so an ORF programme matches on the regex
  tier instead of falling through to the LLM for a fixture its sub-title states
  outright. The three fields are gated differently on purpose: a title or
  sub-title admits on one team name, but a description is free prose that
  name-drops other teams in passing, so it requires both sides.
- **German team names** in `team_aliases.json` (`Frankreich`, `Schweden`,
  `Tunesien`, `Kroatien`, `Elfenbeinküste`, …), without which the above changes
  nothing, since `Frankreich` never matched `France`. Both umlaut and ASCII
  spellings are listed because matching does no unicode folding.

### Fixed

- **Stale feeds from previous nights no longer stack behind a game (#164).**
  Streams carry no schedule, so stream-name matching had no time filter at all,
  and the team-pair gate that was supposed to keep it tight is blind to dates.
  Baseball plays the same opponent three nights running, so every night's
  dedicated feed names the same two teams: roughly half the 22 streams attached
  to one Yankees game were the previous two nights' finished broadcasts. The
  date, where a provider puts one in the name, is now read and a feed dated
  before its game is dropped. Undated feeds are unaffected, and a future-dated
  feed is kept.
- **The main card, not the pre-show, is now the primary feed for an event
  (#135).** Matching stacked every channel naming a UFC card, which mixes the
  main card with the pre-show, the prelims, the post-fight press conference and
  the multiview, and picked whichever it saw first. Ancillary feeds now sort
  behind a plain feed. They are still stacked as fallbacks, never dropped.
- **An invalid channel-name template now says so (#126).** A stray brace made
  apply silently fall back to the default template, so channels kept showing the
  score even though the saved template had no score token, with nothing in the
  UI explaining why. Apply and **Show current state** now both report it and
  point at where to fix it. Note the plugin cannot reject a bad template at the
  moment you save it: Dispatcharr writes plugin settings with no validation hook
  available to the plugin.

## [1.15.0] - 2026-07-30

### Changed

- **Apply now runs in the pipeline subprocess, not in the web worker (#142).**
  Standalone `apply` was the last plugin action doing heavy DB work inside the
  gevent uwsgi worker, and it kept intermittently freezing one worker: nginx
  round-robins into it, so login (a multi-request flow) failed for roughly a
  quarter of attempts, and the `3/minute` throttle then locked out the retries.
  It survived both earlier fixes aimed at it — after 1.7.1 shrank the apply
  transaction to sub-second and 1.8.x closed the scheduler DB-connection leak, a
  0.55s apply on a warm container still produced a 20s login timeout.

  Rather than keep hunting the exact non-yielding call with tools that cannot
  see individual greenlets, the surface is gone: `apply` forks the same
  `_pipeline_runner.py` child that `refresh` and `auto_pipeline` already use, so
  no plugin action does bulk DB work in the worker any more.

  **This is not a UX change.** Apply stays synchronous and still returns the
  real summary in the toast, unlike refresh which returns a queued envelope: the
  subprocess wait is gevent-cooperative, so the hub keeps serving requests while
  the child works. The only visible difference is roughly one to two extra
  seconds for the child's Django startup. `auto_pipeline` is unaffected — it
  still chains refresh and apply inside ONE child, not two. The destructive
  cross-worker lock is still taken in the parent for the whole run.

## [1.14.2] - 2026-07-30

Matching precision, part two. Two long-standing loose-match defects that
attached channels and streams carrying a different fixture (#129).

### Fixed

- **A team abbreviation in a provider's feed label no longer pairs with an
  opponent named in the matchup body.** Tier-1's channel-name both-teams check
  accepted the two sides anywhere in the name, so `USA Soccer07: Australia vs
  Turkey` — the Australia-vs-**Turkey** feed — matched the Australia vs United
  States game, with `USA` supplied by the network label. Channel names are now
  gated on `both_teams_in_one_segment`, the same rule stream names have had
  since 1.8.0; the two paths were built for the same class of text and now
  agree. Programme titles (Tier 2) are deliberately NOT gated: feed labels are
  a channel/stream naming convention and XMLTV titles do not carry them.
- **Short team aliases must now match as whole tokens.** `team_aliases.json`
  carries broadcast abbreviations, and up to four characters they were matched
  as bare substrings, which made them near-wildcards: `NE` (New England) hit
  `Sportsnet` and `Tennessee`, `OM` hit `Roma`, `BOS` hit `Bosnia`, `GB` hit
  `GBN`, `PIT` hit `Jupiter`, `CLE` hit `Clearwater`, and `Real` hit
  `Montreal`. On Path A's single-keyword title pre-filter this handed the LLM
  tier an arbitrary candidate pool for every game involving such a team.
  Longer keywords keep substring semantics, so `Yankees' bullpen` still hits.

  Measured cost: a differential over a live 6588-channel / 16415-stream corpus
  across 33 fixtures dropped exactly two Tier-1 matches, both false positives
  (a WTA tennis card matched to Cowboys-Eagles via `Dalibor`, a MiLB game
  matched to Steelers-Browns via `Jupiter` and `Clearwater`), and gained none.

## [1.14.1] - 2026-07-29

Matching precision. Two defects that composed to attach a different sport's
dead feeds to a game channel (#162).

### Fixed
- **A bare city can no longer admit a candidate on its own.** `New York Yankees`
  expanded to the keywords `New York Yankees`, `Yankees`, **`New York`**, `NYY`,
  and the EPG title pre-filter admits a candidate on any ONE keyword, so every
  same-city franchise entered the pool: an MLB Yankees game came back carrying
  the NFL Giants and Jets, the NBA Knicks, the WNBA Liberty and the Mets. The
  sport prefix never guarded against this (it only sizes the match time window).

  Keywords are now split into **strong** (identify the team alone) and **weak**
  (bare place-name relaxations). Single-keyword admissions use strong keywords
  only; the both-teams gates keep using everything, because requiring both sides
  in one segment is specific enough that a city-only feed name is a correct
  match. That distinction matters in both directions: dropping the city
  everywhere also broke a real Tier-1 match, since providers do name feeds
  `(Apple) (MLS) 006 | Cincinnati vs. San Jose`. Two related keyword leaks went
  with it: `New York City FC` re-emitted the bare `New York` via its
  suffix-stripped form, and `Red Bull New York` reduced to `York`, which
  substring-matches every New York franchise (it now yields the actually
  discriminating `Red Bull`). `North Carolina State` still keeps `North Carolina`
  and `UFC 329: McGregor vs. Holloway 2` still keeps `UFC 329:`, because for
  those the prefix is the only relaxed form left.

  Verified by replaying the real slate of a 6594-channel instance against the
  pre-fix baseline: candidate pool 28 to 17 for the affected game with zero
  cross-sport entries left, the correctly matched game keeping the identical 14
  channels and 22 streams, and exactly one behaviour change across the whole
  slate, a UFC event that had matched a *different* event's preview show
  (`UFC Fight Night Preview Show: Gamrot vs. Salkilld`) via the `UFC Fight`
  prefix and is now correctly unmatched.
- **A whole-channel match no longer donates streams for other games.** Apply
  attached every stream on a matched channel with no name check, so one bad
  match delivered every feed bundled onto that channel rather than one wrong
  feed. Streams are now gated per channel: only when some stream on the channel
  names one of this game's sides are the streams naming neither side dropped, so
  a generic broadcaster channel (`MLB Network HD` / `FHD`) still contributes all
  of them. Dropped counts are logged and reported in the apply summary rather
  than being silent. Field events keep every stream, since they are single-sided
  and their feed naming is tracked separately (#135).

## [1.14.0] - 2026-07-26

Security and correctness pass over the whole plugin. No new features.

### Security
- **API keys no longer reach the logs.** Two shapes, both arriving inside strings
  the plugin never builds, so there was no parameter to sanitize:
  the Odds API takes `apiKey` as a **query param** and `requests` embeds the full
  URL in its exception text (`HTTPError` renders "... for url: ...?apiKey=...",
  `ConnectionError` renders "Max retries exceeded with url: ...?apiKey=..."), and
  TheSportsDB carries its key as a **path segment** (`/api/v1/json/<KEY>/...`)
  which was logged whole on every failed lookup. The Odds leak was at WARNING,
  visible at the default INFO log level; the SportsDB one was at DEBUG. Both key
  fields are `input_type: password`, which masks the form input and does nothing
  for logs, and Dispatcharr logs go to container stdout. Added
  `_util.redact_secrets`, applied at every affected site in `logos.py`,
  `sources/soccer.py`, `sources/mls.py`, and `sources/mls_standings.py`, with a
  source-level contract test so a new log line cannot reintroduce it. (#156)

### Fixed
- **The scheduler lock could be released by a different holder, allowing two
  concurrent destructive applies.** The lock value was the constant `"1"` and
  release was an unconditional `DELETE`, so a run that outlived the TTL deleted
  whichever holder had replaced it and a third run could start alongside the
  second. Two applies interleaving `Channel.delete()`, `ProgramData.delete()` and
  guide renumbering can drop rows the other just wrote. Now a unique per-run
  token with an atomic compare-and-delete release. The TTL also moved from 30 to
  90 minutes: the refresh subprocess alone may legitimately take 25, and apply's
  per-game network pre-pass could exhaust the remaining 5 at *default* settings.
  Redis being unreachable now fails **closed** for apply/auto_pipeline (declining
  to run beats running unserialized) and still fails **open** for refresh, which
  only reads upstream and rewrites `cache.json`. (#155)
- **`apply` took no lock at all.** It was dispatched straight to the bare
  `_action_apply`, so clicking Apply during a scheduled `auto_pipeline` raced it
  directly, with no TTL overrun needed. The manifest action now points at
  `_action_apply_locked`; the bare function stays lock-free on purpose so
  `_action_auto_pipeline_sync` can call it from inside the already-locked
  subprocess. (#155)
- **Rename cleanup could delete a group the user created.** An empty group was
  deleted when its name merely *contained* `"top"` or `"matchup"`, which also
  matches Rooftop, Stop, Laptop, Topical and Utopia; and emptiness is a state the
  sweep itself creates by migrating our channels out. This was the one delete in
  the plugin not gated on provenance. Now an exact, case-insensitive allowlist of
  names the plugin itself creates. A custom-to-custom rename now leaves the old
  empty group behind, which is the safe direction, and says so in the log. (#157)
- **Football-Data.org calls now pace and retry.** Three call sites fired back to
  back against a 10 req/min free tier with no throttle, backoff, or retry, so a
  single 429 or connection drop zeroed whatever had not been fetched and the
  soccer slate silently read "0 games" until the next refresh six hours later,
  indistinguishable from an off-season. All three now route through one paced
  `_fd_get` (7.0s spacing, at most nine requests in any rolling 60s window) that
  retries 429s and transport drops with backoff, honoring FD.org's
  `X-Requestcounter-Reset` header. A contract test rejects any new bare
  `requests.get` against `FD_BASE`. (#159)
- **`max_games` is validated.** It was read with a bare `int()`, so a non-numeric
  stored value raised `ValueError` out of refresh and killed the action, and an
  unbounded large value stretched apply's pre-pass past the lock TTL. Now clamped
  to `[1, 60]` with a fallback and a warning, and the manifest declares matching
  bounds. The ceiling is derived from the lock budget, not chosen for roundness.
  (#158)

### Changed
- Test suite gained an autouse fixture neutralizing FD.org pacing. Leaving the
  real sleeps in took the suite from 7 seconds to 105; the fixture is autouse so
  a new test touching an FD path cannot silently reintroduce that cost.

## [1.13.0] - 2026-07-25

### Added
- **Club friendlies source (`ClubFriendliesSource`, setting `enable_club_friendlies`).**
  Pre-season tours and mid-season club exhibitions from ESPN's `club.friendly`
  competition. Closes a coverage hole that made an entire class of game
  unreachable: a live Wrexham v Leeds United pre-season friendly never appeared
  in Top Matchups despite Wrexham being the top entry in Favorites, because
  `InternationalFriendliesSource` sweeps `fifa.friendly` (national teams only)
  and Football-Data.org's competition codes (PL, ELC, CL, ...) carry no
  friendlies at all. The blind spot spanned the whole European pre-season
  window, roughly July to mid-August, which is exactly when every league source
  in the plugin returns zero games. Off by default; shares the existing
  `friendlies_favorites_only` gate with the international sources. (#153)

### Fixed
- **Friendlies sweep went blind to fixtures in the 00:00Z-05:00Z window.**
  ESPN buckets its scoreboard by US **Eastern** calendar date, not UTC, so the
  `dates=YYYYMMDD` bucket for day D holds events running through `D+1 04:59Z`.
  The sweep anchored on `now(utc).date()` and walked forward, so for those five
  hours it never queried the bucket holding the games in progress or about to
  start. Verified live at 2026-07-26T01:25Z: `dates=20260725` still held
  Tottenham Hotspur at Auckland FC (2026-07-26T03:00Z, a favorite, 95 minutes
  from kickoff) while `dates=20260726` held nothing before 12:00Z. The sweep now
  starts one day earlier. Worst for the Americas and the Pacific, where prime
  time falls inside the blind window. Roughly a dozen other sources share this
  anchor and are tracked separately in #154.
- **Stale fixtures could enter the guide as upcoming games.** Reaching one
  bucket backwards exposed matches that ESPN leaves tagged SCHEDULED long after
  full time (its status lag is why the Wrexham kickoff still read SCHEDULED two
  hours in). Those sailed past the FINISHED filter and would have sorted to the
  top of the guide, since channels are numbered by kickoff time. Fixtures that
  kicked off more than six hours ago are now dropped, which keeps in-progress
  games while discarding yesterday's leftovers.

### Changed
- **`sources/friendlies.py` refactored onto a shared `_EspnFriendliesBase`.**
  The per-day ESPN sweep, the FINISHED drop, the favorites gate, and the
  `GameRow` shape now live in one place, with `InternationalFriendliesSource`
  and `ClubFriendliesSource` supplying only the competition slug, prefix, and
  label. Aside from the two sweep fixes above (which the international sources
  also receive), no behavior change to the international sources.
- **`friendlies_favorites_only` relabelled** from "favorite national teams only"
  to "favorites only", since it now governs the club toggle too.
- **Friendlies test fixtures now use relative timestamps.** They carried
  hardcoded 2026-05-31 / 2026-06-09 dates that had silently aged into "eight
  weeks in the past", which the new staleness floor would have filtered out.
  Absolute dates in a fixture are a time bomb; these are now offsets from now.

## [1.12.0] - 2026-07-19

### Added
- **Trophy grounding for knockout previews (`honours.py` + `honours.json`).**
  For knockout games in the three tracked competitions (World Cup, Euros,
  Champions League) the preview context now carries each finalist's real title
  count, e.g. `Honours (World Cup): Spain — 1 title (2010); Argentina — 3 titles
  (1978, 1986, 2022)`. This is the fix for an LLM preview of the Spain v
  Argentina World Cup final that claimed a side was "going for their third
  crown" — false for both (Argentina already had three, Spain one). The model
  now has the true numbers to ground on; the existing "ground every fact"
  system-prompt rule does the rest. For a final the line also spells out the
  conclusion ("a win would be their 4th") because, given only raw counts, Haiku
  4.5 still miscounted (it wrote "three titles apiece" for Spain 1 / Argentina
  3); stating the outcome removes the arithmetic the model got wrong.
  National-team competitions list every
  winner, so a trophyless finalist is stated as "no World Cup titles yet"
  rather than left silent; the Champions League list is partial, so unlisted
  clubs are omitted rather than falsely called titleless.

### Changed
- **A final's subtitle/headline no longer appends the closeness descriptor.**
  The Spain v Argentina final rendered as `Final · close spread`; for a final
  the stage is the headline and "close spread" is redundant (and a category
  error for soccer, which has no point spread). The descriptor is now
  suppressed for finals only (any sport); semifinals and earlier keep it.

## [1.11.1] - 2026-07-11

### Fixed
- **Field-event titles ending in a number no longer match every stream.** The
  EPG keyword pre-filter relaxes a name down to its last word so abbreviated
  titles still hit, but a bare number is a substring of a huge fraction of
  channel names and numbers. A UFC rematch card, `UFC 329: McGregor vs.
  Holloway 2`, reduced to the keyword `2` and matched 8214 unrelated streams
  (NASCAR, BMX, MLB feeds, `TVA Sports 2`, `Dota 2`, ...). The last-word
  fallback now skips weak tokens (a bare number, or a 1-2 char token such as a
  Roman-numeral rematch marker), so the card matches only genuine `UFC 329`
  feeds and the broadcasters actually airing it. This is a shared-matcher
  backstop, so every field-event source is protected, not just the boxing
  source that sanitised its own titles. Not gated on `enable_boxing`; the bug
  affected UFC (and any field event) independently.

## [1.11.0] - 2026-07-10

### Added
- **Boxing source** (`enable_boxing`). Professional boxing cards surface as
  one field-event entry per card (same shape as UFC), sourced from the Boxing
  Data API (RapidAPI) via a new `boxing_data_api_key` setting. ESPN has no
  boxing feed, so boxing requires this key; enabled-but-unkeyed is a logged
  no-op. Cards default to "Event" tier; explicit world-title cards get "Major".
  Cancelled cards are dropped. The free tier looks ahead about 7 days, so the
  boxing lookahead is clamped to 7. Boxing gets a widened EPG match window
  because the feed's start times are unreliable (date-only placeholders + naive
  datetimes); name specificity, not the clock, drives matching. Covers boxing
  only: UFC/MMA remains the separate `enable_ufc` toggle, and kickboxing /
  bare-knuckle have no free feed.

## [1.10.0] - 2026-06-28

### Added

- **DVR recording preservation (#146).** Apply no longer lets the stale-channel
  reap take your recordings with it. `Recording.channel` is `on_delete=CASCADE`,
  so deleting a past game's virtual channel used to CASCADE-delete any DVR
  recording made on it (the file was orphaned on disk and vanished from the DVR
  tab). Apply now: skips reaping a channel whose recording is still active
  (in progress or ending in the future); re-homes completed recordings onto a
  persistent archive channel before reaping; and keeps the channel rather than
  destroying recordings if it can't preserve them.
- New **Recordings group name** setting (`recordings_group_name`, default
  `Matchups Recordings`). The archive group is created lazily only when a
  recording needs preserving and removed again once empty, so it exists only
  while it holds recordings. Must differ from the live target group; if they
  match, preservation is disabled and channels with recordings are kept.

## [1.9.0] - 2026-06-22

### Added

- **Favorites-only curation (#144).** New "Favorites only" setting with three
  modes: **Off** (default, curate every enabled sport); **Favorites only** (keep
  only games involving a Favorites-list team across all sports, e.g. USMNT-only
  World Cup); and **Favorites only, postseason shown** (favorites everywhere,
  plus any playoff/knockout game regardless of favorite, while regular-season and
  World Cup / EURO group-stage games stay favorites-gated). No-ops with a warning
  when no Favorites are configured.

### Fixed

- Corrected the World Cup / EURO source help text, which claimed "pure knockout"
  while group-stage matches are produced.

## [1.8.0] - 2026-06-16

### Added

- **Stream-name matching (Path C).** The matcher now also keys on the names of
  individual STREAMS, not just channel names and EPG programme titles. Providers
  spin up dedicated per-match feeds whose matchup lives in the stream name
  ("USA Soccer10: ... Iran vs New Zealand") on a generically-named channel with
  no EPG; Path A (EPG title) and Path B (channel name) both miss those. A stream
  whose name names both teams (or, for field events, the event) is now attached
  **stream-granular**: only that one stream lands on the matchup channel, not its
  parent channel's unrelated streams. Match results carry a new `stream_ids`
  alongside `channel_ids`, threaded through the cache and apply.
- A **feed-prefix guard** for stream-name matching: both teams must co-occur in a
  single `:`/`|`-delimited segment of the name. Without it the network label
  "USA Soccer09" supplied a bogus "USA" hit for United States while the real
  opponent appeared in a different matchup ("Australia vs Turkey"),
  cross-matching games. Kickoff times ("Iran 02:00 New Zealand") are not treated
  as segment boundaries.

### Fixed

- **Tier-1 no longer drops EPG-confirmed broadcasters when a dedicated feed
  exists.** When a channel name named both teams (Tier-1), the matcher used to
  return only those channels and discard every broadcaster whose EPG programme
  title named the game (FOX/TSN/BBC). It now MERGES the program-title both-team
  matches behind the channel-name matches as fallback streams. Both sets are
  gated on both teams, so the merge is high-precision and needs no LLM call.

## [1.7.2] - 2026-06-14

### Fixed

- **Scheduler no longer leaks a Postgres connection, which could lock up the
  whole container (#82 / #136).** The background scheduler thread reads settings
  from the DB each tick but never closed its connection, so a parked scheduler
  pinned one Postgres backend open; and because Dispatcharr re-instantiates the
  plugin on every discovery (opening the Plugins page, running an action, saving
  settings, reloading), each re-instantiation churned a new scheduler thread and
  orphaned the previous one's connection. Connections accumulated until Postgres
  `max_connections` was hit and every request (including login) blocked, which
  presented as the server locking up. This was independent of channel count, so
  it hit small installs too. The scheduler now closes its DB connection before
  every sleep and on exit, and `Plugin.__init__` is idempotent: a healthy
  scheduler thread is left running instead of being restarted on every
  discovery.

## [1.7.1] - 2026-06-14

### Fixed

- **Apply no longer holds a DB transaction open across network I/O (#136).** The
  apply step wrapped its per-game writes in a single `transaction.atomic()` block
  and, inside it, made a Claude LLM-description call and a SportsDB logo lookup
  per game. On a large channel lineup (or whenever new, uncached games appear,
  e.g. right after enabling a sport) that held one Postgres transaction open
  across dozens of sequential network calls, then committed all at once, which
  starved the login/token worker and could make the server's login time out. All
  network-backed values are now resolved in a pre-pass BEFORE the transaction;
  the transaction does only fast in-memory to DB writes. The park step also uses
  a single `bulk_update` instead of one save per existing virtual channel. No
  change to apply output (channel names, EPG, logos are identical).

## [1.7.0] - 2026-06-13

### Fixed

- **Field-event sports (UFC, F1, golf, NASCAR, ATP/WTA) now match channels
  (#127).** These single-event sports have no opponent, so their source emits an
  away-side `"Field"` sentinel. The matcher's both-teams gate fed that sentinel
  into its keyword logic, and since no channel or EPG title ever contains the
  word "Field" the gate could never be satisfied: every field-event game fell
  through to a placeholder with no streams. The matcher and the EPG candidate
  lookup now detect the single-event shape and match on the event name alone,
  dropping the away-side requirement. Two-team sports are unchanged.

### Changed

- **"Diagnose matching" now diagnoses field events too.** Previously it skipped
  them as unmatchable (#127); now that they match, an unmatched field event is an
  ordinary diagnosable target, with the window scan keyed on the event name
  instead of a head-to-head separator.

### Internal

- The `"Field"` away sentinel and field-event detection are consolidated into a
  single `_util.is_field_event()` / `FIELD_AWAY_SENTINEL`, replacing three
  independent copies (`sources/field_event.py`, `logos.py`, an inline literal in
  `plugin.py`).

## [1.6.0] - 2026-06-13

### Added

- **"Diagnose matching" now logs a verbose report.** Alongside the short toast,
  the action writes the full detail (every matchup listing in the game's window,
  all unmatched games, and the matched set) to the container logs, so a user can
  paste the toast AND hand over the logs (`docker logs Dispatcharr`, grep
  "diagnose (verbose)") for deeper troubleshooting.

### Changed

- **"Diagnose matching" output trimmed to fit the result toast.** The UI shows
  an action result as a single bottom-anchored notification that clips long
  messages, so the toast is now at most 3 short lines (game, one naming listing
  if any, a one-line verdict). The full detail moved to the verbose log above.

## [1.5.0] - 2026-06-13

### Added

- **"Diagnose matching" action (#128).** A copy-pasteable troubleshooting
  report explaining, per curated game, why it did or did not match a channel:
  the exact team keywords searched, which of your channels named one team /
  both / neither in the time window, and why a near-miss was skipped (preview
  card, only one team, or an ambiguous match the LLM tie-break did not
  resolve). Field-event sports get a plain known-limitation note (#127). Built
  for users who cannot read container logs; read-only, no DB writes.

### Changed

- Internal: extracted `matcher._kw_hit` as the single substring-hit test
  shared by every matcher tier and the diagnostic (removes 4x duplication).
- Internal: `run()` dispatches through a single `_ACTION_HANDLERS` table; a
  contract test asserts the manifest's action ids match the table exactly, so
  a button with no handler (or a handler with no button) fails CI.

## [1.4.0] - 2026-06-13

### Changed

- **Stable, kickoff-time channel numbers (#121, supersedes #119).** Virtual
  channel numbers are a pure function of each game's start time:
  `virtual_base + minutes-since-a-fixed-origin × slots + a small per-game hash
  tiebreak`, as an **integer**. The list therefore sorts strictly by day then
  start time (live/upcoming first, no ★-score ordering), and every game keeps
  the same number for its whole life — finished games drop off and new games
  slot into their time-position without any existing number moving. Because the
  number is stable, the guide binds to the right game with no client setup in
  **both** the default M3U/EPG output and the **Xtream Codes API** (both bind by
  the integer channel number), fixing the #117 name↔guide mismatch at the source.
  Replaces #119's day-offset-plus-hash-fraction scheme, whose *fractional*
  numbers were floored and collision-bumped by the Xtream Codes layer (XC
  requires integer channel numbers), scrambling the order. The "set TVG-ID
  Source = TVG-ID" requirement remains removed. Numbers are large (time-encoded)
  by design; that is the cost of stable, integer, chronological numbering.

### Added

- **Tuning recipes in SCORING.md** plus an in-settings link to them. The
  scoring doc now leads with a goal-first cookbook ("I want X, so I change
  Y") covering favorites-only, nail-biters, marquee-names, fewer cup games,
  importance balance, adaptive scoring, and coverage, alongside the exact
  preset bundles and a knob reference. The "Interestingness Weights" settings
  section now links straight to the recipes so users tuning weights can find
  worked examples without leaving the plugin. A new `TestScoringDocMatchesCode`
  pins the documented preset and default-weight tables to `_CURATION_PRESETS`
  and `scoring.Weights`, so the doc fails its test suite instead of silently
  drifting when a number changes in code.
- **Customizable channel-name template** (#100). A new "Channel Naming"
  setting (`name_template`) lets you reshape the channel name with
  Sonarr/Radarr-style variables: plain text is literal, a `{group}` holds one
  variable plus any glued literal characters, and the whole group collapses
  when the variable is blank. Variables include `{league_short}`,
  `{away_team}`, `{home_team}`, `{rank_away}`, `{rank_home}`, `{rank_pair}`,
  `{score}`, `{favorite_star}`, `{tagline}`, `{tournament}`, `{venue}`,
  `{game_date}`, `{start_time}`, `{kickoff}`, and `{rivalry}`. Leave blank for
  the default. Implemented in the new `naming.py`.
- **"Test naming convention" action** (`preview_names`, #100). Renders the
  current template against sample games with no DB writes, reports template
  errors, and lists every variable, so a template can be checked before it
  reaches live channels.

### Changed

- **Channel names now show poll ranks inline** after each team, e.g.
  `Ohio State (5) at Penn State (1)`, replacing the compact `NvN` head prefix
  that could not say which team held which rank (#99). Ranks only render for
  poll-ranked leagues (AP / Coaches Top 25); standings-position leagues are
  unaffected.
- **Tournament / bracket taglines are humanized** (#98): `omaha_bound` now
  reads "Road to Omaha", `round_of_32` reads "Round of 32", `elite_8` reads
  "Elite Eight", and so on, with the incorrect "race" suffix dropped for
  bracket and championship-event bands. Season-long standings bands keep their
  "race" framing (title race, relegation race).
- **Logo fallback now prefers a league/tournament badge** over the provider
  channel logo (#102). When no team-vs-team matchup thumbnail exists, the
  channel gets the league's badge from TheSportsDB (tournament badge first when
  a competition id is mapped, then the sport/league badge), keyed by
  `sport_prefix` and cached once per league. The source-channel logo is now the
  last resort. Unmapped sports still fall back to the channel logo.

## [1.0.0] — 2026-05-26

First stable release. The plugin has been running daily in production
for several months; this release marks the point where the public
contract (settings, action surface, channel naming, EPG description
shape) is stable enough to commit to semver promises.

### What this plugin does

Curates the most interesting upcoming sports games from across
20+ sports / leagues into a single "Top Matchups" channel group in
your Dispatcharr guide. Every channel description shows the *why* —
ranks, closeness, rivalry, favorite team, tournament stakes, race
implications — so you can pick what to watch without scrolling
through your full guide.

### Sports supported

**Americas** — NFL, NHL, MLB, NBA, MLS, NWSL, Liga MX, NCAA Football,
NCAA Men's Basketball, NCAA Women's Basketball (with March Madness),
NCAA Baseball (regular + postseason), NCAA Men's & Women's Soccer
(regular + College Cup), NCAA Softball.

**European soccer** — English Premier League, EFL Championship, UEFA
Champions League, Bundesliga, La Liga, Serie A, Ligue 1, Eredivisie,
Primeira Liga, Brazilian Série A.

**International tournaments** — FIFA World Cup 2026 (with full Annex
C 495-row 3rd-placer slot table for accurate bracket leverage), UEFA
European Championship.

### Scoring signals (each tunable on the settings page)

- **Rank pair** — both teams in their sport's top-25 poll, or one ranked
- **Close game** — bookmaker-implied coin-flip-ness (devigged moneylines
  in soccer, normalized point spread in NCAAF / NCAAM)
- **Favorite team alert** — flag your teams; their games auto-rank
  higher and the EPG description calls them out
- **Importance** — Monte Carlo simulation of how much each game moves
  each team's chance of advancing / winning the title / making
  playoffs / getting relegated. Locked games score lower; do-or-die
  games rank to the top
- **Tournament stage** — knockout cup games (R16, QF, SF, F) rank
  higher than regular season
- **Rivalry** — known rivalry games (initial DB ships with CFB / EPL
  / NHL / NBA pairings)

Raw signals sum and compress to a 0-10 ★ score using a tanh curve so
top games asymptote without losing differentiation among the rest.

### Curated channels

Virtual channels live in a configurable target group (default
"Top Matchups") with names like:

```
CFB 1v5 ★10.0: Texas at Oklahoma — both top-5, rivalry, toss-up
EPL 3v9 ⭐ ★8.4: Brentford at Manchester United (favorite: Brentford)
NHL Stanley Cup F ★9.7: Game 5 Avalanche at Golden Knights
```

Each channel's EPG description shows kickoff time, the matchup,
the sport, the raw score, the score breakdown, and (when enabled) an
LLM-rewritten narrative with rivalry / stakes / form context.

Today's games are auto-sorted to the front (lowest channel numbers)
so they appear first in any IPTV client (TiviMate, Plex, Jellyfin,
the Dispatcharr UI itself, etc).

### Behavior

- **Daily auto-refresh** runs at the time(s) you choose (default
  `0400` local). On-demand "Refresh + apply now" button returns
  within ~100ms; progress shows under "Show current state" while
  the pipeline works in the background.
- **Dry-run mode** previews channel-profile changes before applying.
- **EPG channel matching** finds the actual broadcast channel airing
  each game (across however many IPTV providers you have) and pulls
  its stream into the virtual matchup channel.
- **AI-written descriptions** (optional, Claude-powered) — rivalry
  framing, recent form, what's at stake. Off by default.
- **SportsDB matchup logos** when available.
- Saved state caches across refreshes so iterations are fast and
  survive Dispatcharr restarts.

### API keys

Most data sources offer free tiers and the plugin's fetch volume stays
inside them comfortably. EPG matching uses Claude and is the only
paid requirement.

| Source | Tier | Required for |
|---|---|---|
| Anthropic (Claude) | Paid | EPG channel matching (required), narrative descriptions (optional) |
| CollegeFootballData | Free 1k req/day | NCAA football + men's basketball |
| Football-Data.org | Free 10 req/min, 12 free comps | EPL / EFL / UCL / Bundesliga / La Liga / Serie A / Ligue 1 / WC / EURO |
| The Odds API | Free 500 req/mo | Spread / closeness on any sport |
| SportsDB | Free key `3` works | Matchup logos (optional) |
| ESPN / NHL / MLB | No key required | NHL, MLB, NBA, MLS, NWSL, Liga MX, NCAA Baseball, NCAA Soccer, NCAA Softball, NCAA Women's Basketball |

### Compatibility

- **Dispatcharr** v0.25.1+ (tested; older versions may work but aren't tested)
- **Platforms** linux / docker
- **Python** 3.13+ (matches Dispatcharr's bundled interpreter)

### Known limitations

Two upstream-blocked gaps tracked as GitHub issues:

- **MLS mid-season importance** — ESPN publishes only ~1-2 weeks of
  future MLS fixtures (other leagues publish months ahead), so the
  Monte Carlo importance signal reads close to 0 for marginal
  mid-season MLS games. Signal sharpens as the season-end window
  narrows.
- **UEFA EURO 2028 bracket leverage** — the cross-source bracket
  wiring that makes WC 2026 group games show R16+ leverage is WC-
  specific; EURO 2028 needs analogous wiring once UEFA publishes the
  bracket structure (~12-18 months pre-tournament).

## [0.1.0] — 2026-04-27

Initial release. Phases 1-4 of the design shipped together:

- **Sport-agnostic scaffold**: per-sport adapters in `sources/`, transparent
  scoring with per-signal breakdown, EPG-to-channel matcher.
- **NCAAF adapter** (`sources/ncaaf.py`) — CFBD API: AP Top-25, weekly games,
  betting lines.
- **EPL / EFL Championship / UCL adapter** (`sources/soccer.py`) — Football-Data.org
  fixtures + standings, The Odds API for spreads.
- **Scoring signals**: rank pair, favorites (with team-qualifier whitelist for
  soccer suffixes), close-game spread, **stakes** (proximity to league
  thresholds — title / playoff / relegation — with late-season multiplier),
  **tournament stage** (knockout cup games), **impact-on-favorite** (non-favorite
  game that shifts a favorite's table position), narrative (LLM, off by default).
- **0-10 score** with smooth tanh compression so top games asymptote without
  losing differentiation in the typical 4-12 raw range.
- **Today-first sort + channel renumbering**: today's games occupy the lowest
  channel numbers (9000+) so they appear first in TiviMate / Plex / Jellyfin's
  default sort. Local timezone configurable.
- **Channel cloning**: virtual channels created in a target ChannelGroup
  (default `Top Matchups`) pointing at the source channel's streams. Source
  channels are never touched.
- **Dummy EPGSource** (created by the plugin) carries `ProgramData` entries
  whose `description` field explains WHY each game made the cut. Format:
  `Kickoff: Today 2:00 PM CDT 🔴 TODAY` + signal breakdown.
- **Placeholder channels** for unmatched but high-scored games — surfaces big
  upcoming matchups in the guide before the provider EPG publishes broadcast
  info. Threshold tunable.
- **Group-rename auto-cleanup**: changing the target group name detects old
  virtual channels by tvg_id marker and migrates them.
- **Multi-time scheduler**: `scheduled_times` in `HHMM` comma-separated format
  (e.g., `0000,0600,1200,1800`). Cross-worker Redis lock.
