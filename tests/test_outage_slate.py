"""W323: real ORM membership and switch decisions, with feed I/O injected."""
import importlib.util
import os
from datetime import timedelta
from unittest.mock import patch

import pytest

spec = importlib.util.spec_from_file_location('_slate_kit', os.path.join(os.path.dirname(__file__), 'test_apply_empty_slate.py'))
kit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(kit)


def _setup(env):
    source, stream = kit._seed_source_channel(env)
    game = kit._row(401, kit._now() + timedelta(minutes=20), source.id)
    ch = kit._publish(env, [game], kit._settings())['ranked_matchups:CFB:401']
    return ch, stream, game


def _check(env, ch, game, responses, active=None, switch_ok=True, flags=None):
    # On old main the real action returns Unknown action and changes no rows.
    if 'check_feeds' not in env.plugin._ACTION_HANDLERS:
        return env.plugin.Plugin.run(None, 'check_feeds', {}, {'settings': {}})
    from dispatcharr_ranked_matchups import slate
    def probe(c, s, watched=False, check=None):
        if flags is not None:
            flags.append((watched, check))
        return responses[s.id]
    with patch.object(slate, 'probe', side_effect=probe), \
         patch.object(slate, 'render', return_value='http://127.0.0.1:17985/' + 'a' * 64 + '.ts'), \
         patch.object(slate, 'active_stream', return_value=active), \
         patch.object(slate, 'switch', return_value=switch_ok) as switched:
        result = slate.reconcile(env.plugin, ch, game, kit._now())
        return result, switched.call_args_list


def scenario_all_streams_failing_attaches_placeholder(env):
    ch, stream, game = _setup(env)
    _check(env, ch, game, {stream.id: False})
    assert ch.streams.filter(custom_properties__ranked_matchups_slate=str(ch.uuid) if hasattr(ch,'uuid') else str(ch.pk)).exists(), 'all feeds failed but no slate was attached'
    assert ch.streams.filter(pk=stream.pk).exists(), 'provider membership was lost'


def scenario_one_recovers_switches_active_channel(env):
    ch, stream, game = _setup(env)
    _check(env, ch, game, {stream.id: False})
    sl = ch.streams.exclude(pk=stream.pk).first()
    result = _check(env, ch, game, {stream.id: True}, active={'stream_id': str(sl.pk) if sl else 'placeholder'})
    assert isinstance(result, tuple) and result[1], 'recovered feed never switched the active channel'
    assert result[1][0].args[1] == stream.pk
    assert list(ch.streams.values_list('pk', flat=True)) == [stream.pk]


def scenario_working_stream_never_gets_placeholder(env):
    ch, stream, game = _setup(env)
    _check(env, ch, game, {stream.id: True})
    assert list(ch.streams.values_list('pk', flat=True)) == [stream.pk]


def scenario_failed_switch_keeps_placeholder_for_retry(env):
    ch, stream, game = _setup(env)
    _check(env, ch, game, {stream.id: False})
    sl = ch.streams.exclude(pk=stream.pk).first()
    assert sl is not None
    _check(env, ch, game, {stream.id: True}, active={'stream_id': str(sl.pk)}, switch_ok=False)
    assert ch.streams.filter(pk=sl.pk).exists()


def scenario_unknown_capacity_is_not_a_failed_feed(env):
    ch, stream, game = _setup(env)
    _check(env, ch, game, {stream.id: None})
    assert list(ch.streams.values_list('pk', flat=True)) == [stream.pk]


def scenario_mixed_real_streams_keep_normal_failover(env):
    ch, stream, game = _setup(env)
    other = env.m.Stream.objects.create(name='Other feed',m3u_account=stream.m3u_account)
    env.m.ChannelStream.objects.create(channel=ch,stream=other,order=1)
    result = _check(env,ch,game,{stream.pk:False,other.pk:True},active={'stream_id':str(stream.pk)})
    assert set(ch.streams.values_list('pk',flat=True)) == {stream.pk,other.pk}
    assert result[1] == [], 'normal real-to-real failover must remain owned by Dispatcharr'


def scenario_only_a_watched_channels_probe_skips_the_background_budget(env):
    # JAKE-1574: a probe is budgeted unless someone is on the channel now.
    ch, stream, game = _setup(env)
    flags = []
    _check(env, ch, game, {stream.id: False}, flags=flags)
    sl = ch.streams.exclude(pk=stream.pk).first()
    _check(env, ch, game, {stream.id: False}, active={'stream_id': str(sl.pk)}, flags=flags)
    assert [watched for watched, _ in flags] == [False, True], flags


def scenario_one_channel_check_shares_its_budget_window_across_feeds(env):
    # Codex round 1 (JAKE-1574): every feed of one check carries the same id,
    # and the next check a new one.
    ch, stream, game = _setup(env)
    other = env.m.Stream.objects.create(name='Other feed', m3u_account=stream.m3u_account)
    env.m.ChannelStream.objects.create(channel=ch, stream=other, order=1)
    flags = []
    _check(env, ch, game, {stream.pk: False, other.pk: None}, flags=flags)
    _check(env, ch, game, {stream.pk: False, other.pk: None}, flags=flags)
    checks = [check for _, check in flags]
    assert len(checks) == 4 and checks[0] == checks[1] and checks[2] == checks[3], checks
    assert checks[0] != checks[2] and all(checks), checks


def scenario_finished_game_detaches_without_probing(env):
    ch, stream, game = _setup(env)
    _check(env,ch,game,{stream.pk:False})
    game['start_time_utc'] = (kit._now() - timedelta(days=2)).isoformat()
    _check(env,ch,game,{}) # probing would fail this oracle
    assert list(ch.streams.values_list('pk',flat=True)) == [stream.pk]


def scenario_apply_keeps_a_slate_out_of_provider_membership(env):
    ch, stream, game = _setup(env)
    _check(env,ch,game,{stream.pk:False})
    kit._publish(env,[game],kit._settings())
    # A later failed check must still identify the real provider and recover.
    _check(env,ch,game,{stream.pk:True})
    assert list(ch.streams.values_list('pk',flat=True)) == [stream.pk]


def scenario_apply_detached_active_slate_still_switches(env):
    ch, stream, game = _setup(env)
    _check(env,ch,game,{stream.pk:False})
    slate_stream = ch.streams.exclude(pk=stream.pk).get()
    kit._publish(env,[game],kit._settings())
    assert not ch.streams.filter(pk=slate_stream.pk).exists(), 'control: apply should replace links'
    result = _check(env,ch,game,{stream.pk:True},active={'stream_id':str(slate_stream.pk)})
    assert result[1][0].args[1] == stream.pk, 'active detached slate must switch on recovery'


def scenario_fair_scheduler_visits_later_channels(env):
    from dispatcharr_ranked_matchups import slate
    from types import SimpleNamespace,ModuleType
    from unittest.mock import Mock
    import sys
    source,stream=kit._seed_source_channel(env)
    games=[kit._row(i,kit._now()+timedelta(minutes=20),source.pk) for i in (401,402,403)]
    kit._publish(env,games,kit._settings())
    from apps.channels.models import Channel
    first_id = Channel.objects.filter(tvg_id__startswith='ranked_matchups:').order_by('pk').first().pk
    clock=[1000.0];scores={};seen=[]
    redis=Mock()
    redis.lock.return_value.acquire.return_value=True
    redis.get.return_value=None  # no cooldown key: every channel due
    redis.mget.side_effect=lambda keys:[None]*len(keys)
    redis.zscore.side_effect=lambda key,pk:scores.get(pk)
    redis.zadd.side_effect=lambda key,values:scores.update(values)
    def reconcile(plugin,ch,game,now,settings=None):
        seen.append(ch.pk);clock[0]+=24;return 'live'
    utils=ModuleType('core.utils');utils.RedisClient=SimpleNamespace(get_client=lambda:redis)
    with patch.dict(sys.modules,{'core.utils':utils}),patch.object(slate,'reconcile',side_effect=reconcile),patch.object(slate,'active_stream',side_effect=lambda ch: {'stream_id':'active'} if ch.pk == first_id else None),patch.object(slate.time,'monotonic',side_effect=lambda:clock[0]),patch.object(slate.time,'time',side_effect=lambda:clock[0]),patch.object(slate,'cache_dir',return_value=__import__('pathlib').Path('/does-not-exist-w323')):
        for _ in range(3):slate.check(env.plugin,{},scheduled=True);clock[0]+=10
    assert len(set(seen))==3, 'a slow first channel starved the remaining lineup'

class _ClockRedis:
    """Dict-backed Redis with expiry on an injected clock (JAKE-1312)."""
    def __init__(self, clock, decode=False):
        self.clock, self.kv, self.z, self.decode = clock, {}, {}, decode
    def lock(self, *a, **kw):
        from types import SimpleNamespace
        return SimpleNamespace(acquire=lambda: True, release=lambda: None)
    def get(self, key):
        value, until = self.kv.get(key, (None, None))
        if until is not None and until <= self.clock[0]:
            return None
        # get_client(decode_responses=True), as Dispatcharr 0.34.1 builds it.
        return value.decode() if self.decode and value is not None else value
    def mget(self, keys):
        return [self.get(k) for k in keys]
    def exists(self, key):
        return int(self.get(key) is not None)
    def setex(self, key, seconds, value):
        # redis-py stores bytes as given and anything else as its str().
        self.kv[key] = (value if isinstance(value, bytes) else str(value).encode(), self.clock[0] + seconds)
    def delete(self, key):
        self.kv.pop(key, None)
    def zscore(self, key, member):
        return self.z.get(key, {}).get(member)
    def zadd(self, key, mapping):
        self.z.setdefault(key, {}).update(mapping)
    def zremrangebyscore(self, key, low, high):
        self.z[key] = {m: v for m, v in self.z.get(key, {}).items() if v > high}
    def expire(self, *a):
        pass


def _walk(env, n=3, decode=False):
    """`n` published matchup channels and a scheduler driven on a fake clock.
    `run(verdicts, active=())` runs one scheduled check; reconcile answers from
    `verdicts` (channel pk -> result) and records the visit order."""
    from dispatcharr_ranked_matchups import slate
    from types import SimpleNamespace, ModuleType
    import sys
    source, _ = kit._seed_source_channel(env)
    games = [kit._row(401 + i, kit._now() + timedelta(minutes=20), source.pk) for i in range(n)]
    chans = kit._publish(env, games, kit._settings())
    chans = [chans[f'ranked_matchups:CFB:{401 + i}'] for i in range(n)]
    clock = [1000.0]
    redis = _ClockRedis(clock, decode)
    utils = ModuleType('core.utils'); utils.RedisClient = SimpleNamespace(get_client=lambda: redis)
    def run(verdicts, active=(), seconds=1):
        seen = []
        def reconcile(plugin, ch, game, now, settings=None):
            seen.append(ch.pk); clock[0] += seconds
            return verdicts.get(ch.pk, 'unknown')
        with patch.dict(sys.modules, {'core.utils': utils}), \
             patch.object(slate, 'reconcile', side_effect=reconcile), \
             patch.object(slate, 'active_stream', side_effect=lambda ch: {'stream_id': '1'} if ch.pk in active else None), \
             patch.object(slate.time, 'monotonic', side_effect=lambda: clock[0]), \
             patch.object(slate.time, 'time', side_effect=lambda: clock[0]), \
             patch.object(slate, 'cache_dir', return_value=__import__('pathlib').Path('/does-not-exist-w323')):
            slate.check(env.plugin, {}, scheduled=True)
        return seen
    return slate, chans, clock, redis, run


def scenario_a_check_without_a_slot_keeps_the_longest_wait_first(env):
    # JAKE-1312: on a full line every check comes back unknown. The channel
    # that has waited longest for a probe must stay at the head of the walk
    # and be retried on the next tick, not sent behind every healthy channel.
    slate, (a, b, dead), clock, redis, run = _walk(env)
    redis.zadd(slate.PROBED_AT, {str(a.pk): 900.0, str(b.pk): 950.0})
    redis.zadd('ranked_matchups:slate:checked_at', {str(dead.pk): 999.0})
    assert run({}, seconds=21)[0] == dead.pk, 'a never-probed channel waited behind probed ones'
    clock[0] += 10
    assert run({}, seconds=21) == [dead.pk], 'an unknown check pushed the waiting channel back'


def scenario_a_channel_confirmed_live_is_not_reprobed_while_idle(env):
    slate, (a, b, c), clock, redis, run = _walk(env)
    assert sorted(run({a.pk: 'live', b.pk: 'live', c.pk: 'live'})) == sorted([a.pk, b.pk, c.pk])
    clock[0] += 70  # past the 60 s idle cooldown
    assert run({}, active={b.pk}) == [b.pk], 'a confirmed-live idle channel took a probe turn'
    clock[0] = 1910
    assert sorted(run({})) == sorted([a.pk, b.pk, c.pk]), 'a stale live verdict was never re-confirmed'


def scenario_a_live_verdict_holds_for_exactly_900_seconds(env):
    slate, (a,), clock, redis, run = _walk(env, n=1)
    assert run({a.pk: 'live'}) == [a.pk]
    written = clock[0]  # the mark is written after reconcile returns
    clock[0] = written + 899
    assert run({}) == [], 'a live verdict expired early'
    clock[0] = written + 900
    assert run({}) == [a.pk], 'a live verdict outlived 900 s'


def scenario_a_card_whose_cooldown_read_fails_still_ends_the_live_verdict(env):
    import sys
    from types import SimpleNamespace, ModuleType
    slate, (a,), clock, redis, run = _walk(env, n=1)
    run({a.pk: 'live'})
    clock[0] += 70
    calls = []
    def flaky(ch):  # present for the skip test, then the cooldown read fails
        calls.append(ch.pk)
        if len(calls) > 1:
            raise TimeoutError('redis')
        return {'stream_id': '1'}
    utils = ModuleType('core.utils'); utils.RedisClient = SimpleNamespace(get_client=lambda: redis)
    with patch.dict(sys.modules, {'core.utils': utils}), \
         patch.object(slate, 'reconcile', return_value='switch_pending'), \
         patch.object(slate, 'active_stream', side_effect=flaky), \
         patch.object(slate.time, 'monotonic', side_effect=lambda: clock[0]), \
         patch.object(slate.time, 'time', side_effect=lambda: clock[0]), \
         patch.object(slate, 'cache_dir', return_value=__import__('pathlib').Path('/does-not-exist-w323')):
        assert slate.check(env.plugin, {}, scheduled=True)['feeds'] == {'switch_pending': 1, 'error': 1}
    assert len(calls) == 2, calls
    assert redis.get(slate._live_key(a.pk)) is None, 'the card left the old live verdict in place'


def scenario_a_changed_feed_set_or_outage_ends_the_live_verdict(env):
    slate, (a, b, c), clock, redis, run = _walk(env)
    run({a.pk: 'live', b.pk: 'live', c.pk: 'live'})
    other = env.m.Stream.objects.create(name='New feed', m3u_account=a.streams.first().m3u_account)
    env.m.ChannelStream.objects.create(channel=a, stream=other, order=5)
    clock[0] += 70
    assert sorted(run({b.pk: 'switch_pending'}, active={b.pk})) == sorted([a.pk, b.pk])
    clock[0] += 70
    assert sorted(run({})) == sorted([a.pk, b.pk]), 'an unverified feed set or a failed feed was skipped'


def _tuned_in_during_idle_cooldown(env, decode):
    # JAKE-1313: an idle check leaves a 60 s cooldown. A viewer who tunes in
    # right after it gets the feed check on the very next tick, even one that
    # comes less than INTERVAL after the idle check, not 60 s later.
    slate, (a, b), clock, redis, run = _walk(env, n=2, decode=decode)
    written, setex = {}, redis.setex
    def stamped(key, seconds, value):
        written[key] = clock[0]; setex(key, seconds, value)
    redis.setex = stamped
    assert sorted(run({a.pk: 'switch_pending', b.pk: 'switch_pending'})) == sorted([a.pk, b.pk])
    # b stays idle as the control. Its mark is written after its reconcile.
    mark = written[f'ranked_matchups:slate:checked:{b.pk}']
    clock[0] += 5
    # A conclusive verdict, so the key it leaves is the active one, not the
    # INTERVAL retry every `unknown` gets.
    assert run({a.pk: 'switch_pending'}, active={a.pk}) == [a.pk], \
        'a newly watched channel waited out its idle cooldown'
    assert run({a.pk: 'switch_pending'}, active={a.pk}) == [], 'an active channel was checked twice inside INTERVAL'
    clock[0] += slate.INTERVAL
    assert run({a.pk: 'switch_pending'}, active={a.pk}) == [a.pk], 'an active channel left the INTERVAL cadence'
    # A conclusive non-live verdict: `live` would add the 900 s live mark.
    clock[0] = mark + 59
    assert b.pk not in run({b.pk: 'switch_pending'}, seconds=0), 'an idle channel lost its 60 s cooldown'
    clock[0] = mark + 60
    assert b.pk in run({b.pk: 'switch_pending'}, seconds=0), 'an idle cooldown outlived 60 s'


def scenario_a_channel_tuned_in_during_its_idle_cooldown_is_checked_on_the_next_tick(env):
    _tuned_in_during_idle_cooldown(env, decode=True)


def scenario_a_tuned_in_channel_is_checked_with_a_bytes_redis_client(env):
    _tuned_in_during_idle_cooldown(env, decode=False)


def scenario_old_walk_entries_are_pruned(env):
    slate, (a,), clock, redis, run = _walk(env, n=1)
    for key in (slate.PROBED_AT, 'ranked_matchups:slate:checked_at'):
        redis.zadd(key, {'gone-old': clock[0] - 2 * 86400 - 1, 'gone-recent': clock[0] - 60})
    run({a.pk: 'live'})
    assert set(redis.z['ranked_matchups:slate:checked_at']) == {'gone-recent', str(a.pk)}
    with patch.object(slate.time, 'time', side_effect=lambda: clock[0]):
        slate._note_probe_slot(redis, a)
    assert set(redis.z[slate.PROBED_AT]) == {'gone-recent', str(a.pk)}


SCENARIOS = kit.collect_scenarios(globals())
@pytest.fixture(scope='module')
def harness_results(tmp_path_factory):
    return kit.run_harness(tmp_path_factory, __file__, SCENARIOS)
@pytest.mark.parametrize('name', SCENARIOS)
def test_outage_slate(harness_results, name):
    assert harness_results.get(name, 'scenario did not run') is None, harness_results.get(name)


def test_caption_changes_at_kickoff():
    from dispatcharr_ranked_matchups import slate
    now = kit._now()
    game = {'home': 'NC State', 'away': 'Wake Forest', 'start_time_utc': now.isoformat()}
    assert slate.caption(game, now)[1] == 'Feed unavailable, retrying'
    assert slate.caption(game, now - timedelta(seconds=1))[1].startswith('Live at ')


def test_media_format_uses_provider_stats_and_bounded_fallbacks():
    from dispatcharr_ranked_matchups import slate
    from types import SimpleNamespace
    assert slate.media_format([]) == {'video': 'libx264', 'audio': 'ac3', 'layout': 'stereo',
        'rate': 48000, 'width': 1920, 'height': 1080}
    value = slate.media_format([SimpleNamespace(stream_stats={'video_codec':'hevc', 'audio_codec':'ac3',
        'audio_channels':'5.1', 'sample_rate':48000, 'resolution':'1280x720'})])
    assert (value['video'], value['audio'], value['layout'], value['width']) == ('libx265','ac3','5.1',1280)
    broken = slate.media_format([SimpleNamespace(stream_stats={'resolution':'999999x999999', 'audio_channels':'evil', 'audio_codec':'url'})])
    assert broken['width'] == 1920 and broken['layout'] == 'stereo' and broken['audio'] == 'ac3'


def test_no_extra_daemon_or_fetching_path():
    from dispatcharr_ranked_matchups import slate
    import ast
    tree = ast.parse(open(slate.__file__).read())
    assert not any(isinstance(n, ast.Attribute) and n.attr in {'Thread','spawn','urlopen','get','fetch_matchup_composite'}
                   and isinstance(n.value, ast.Name) and n.value.id in {'threading','gevent','requests','urllib','gamethumbs'}
                   for n in ast.walk(tree))
    assert slate.cache_dir('/data/plugins/w323') == __import__('pathlib').Path('/data/plugins/w323/slates')


def test_probe_owns_pool_slot_without_creating_a_preview(monkeypatch):
    from dispatcharr_ranked_matchups import slate
    from types import SimpleNamespace,ModuleType
    from unittest.mock import Mock
    import sys
    pool=ModuleType('apps.m3u.connection_pool')
    profile=SimpleNamespace(pk=21, max_streams=4)
    pool.reserve_profile_slot=Mock(return_value=(True,1,None))
    pool.release_profile_slot=Mock(return_value=True)
    redis=Mock()
    utils=ModuleType('core.utils');utils.RedisClient=SimpleNamespace(get_client=lambda:redis)
    urls=ModuleType('apps.proxy.live_proxy.url_utils')
    urls.get_stream_info_for_switch=Mock(return_value={'url':'http://127.0.0.1/test','user_agent':'test'})
    models=ModuleType('apps.channels.models')
    models.Channel=Mock();models.Channel.objects.filter.return_value.exists.return_value=True
    models.Stream=Mock();models.Stream.objects.filter.return_value.exists.return_value=True
    accounts=ModuleType('apps.m3u.models');accounts.M3UAccount=Mock()
    accounts.M3UAccount.objects.filter.return_value.exists.return_value=False
    monkeypatch.setitem(sys.modules,'apps.channels.models',models)
    monkeypatch.setitem(sys.modules,'apps.m3u.models',accounts)
    for name,module in [('apps.m3u.connection_pool',pool),('core.utils',utils),('apps.proxy.live_proxy.url_utils',urls)]:monkeypatch.setitem(sys.modules,name,module)
    profiles=Mock();profiles.filter.return_value.order_by.return_value=[profile]
    stream=SimpleNamespace(pk=3,m3u_account_id=4,m3u_account=SimpleNamespace(profiles=profiles))
    # No get_stream/release_stream methods: touching a preview is a hard failure.
    monkeypatch.setattr(slate,'_run',lambda *a,**k:(0,b'x'*256))
    assert slate.probe(SimpleNamespace(pk=7, uuid='test-channel'),stream) is True
    pool.release_profile_slot.assert_called_once_with(21,redis)
    pool.reserve_profile_slot.return_value=(False,1,'profile_full')
    pool.release_profile_slot.reset_mock()
    assert slate.probe(SimpleNamespace(pk=7, uuid='test-channel'),stream) is None
    pool.release_profile_slot.assert_not_called()
    pool.reserve_profile_slot.return_value=(True,1,None)
    monkeypatch.setattr(slate,'_run',lambda *a,**k:(_ for _ in ()).throw(TimeoutError()))
    assert slate.probe(SimpleNamespace(pk=7, uuid='test-channel'),stream) is False
    pool.release_profile_slot.assert_called_once_with(21,redis)


@pytest.mark.parametrize('missing', ['Stream', 'Channel', 'refresh'])
def test_probe_rechecks_rows_after_reserving_a_slot(monkeypatch, caplog, missing):
    """A refresh deletes a row AFTER the scheduler captured it / reserved a slot.

    Dispatcharr's lookup logs an ERROR before returning an error dict; merely
    catching its result cannot keep the sentinel quiet.
    """
    import logging
    import sys
    from types import ModuleType, SimpleNamespace
    from unittest.mock import Mock
    from dispatcharr_ranked_matchups import slate

    models = ModuleType('apps.channels.models')
    for name in ('Channel', 'Stream'):
        setattr(models, name, Mock())
        getattr(models, name).objects.filter.return_value.exists.return_value = True
    accounts = ModuleType('apps.m3u.models')
    accounts.M3UAccount = Mock()
    accounts.M3UAccount.objects.filter.return_value.exists.return_value = False
    pool = ModuleType('apps.m3u.connection_pool')
    def reserve(*args):
        if missing == 'refresh':
            accounts.M3UAccount.objects.filter.return_value.exists.return_value = True
        else:
            getattr(models, missing).objects.filter.return_value.exists.return_value = False
        return True, 1, None
    pool.reserve_profile_slot = reserve
    pool.release_profile_slot = Mock()
    urls = ModuleType('apps.proxy.live_proxy.url_utils')
    def lookup(*args):
        logging.getLogger('live_proxy.url_utils').error('No row matches the given query.')
        return {'error': 'No row matches the given query.'}
    urls.get_stream_info_for_switch = Mock(side_effect=lookup)
    utils = ModuleType('core.utils')
    redis = Mock()
    utils.RedisClient = SimpleNamespace(get_client=lambda: redis)
    for name, module in [('apps.channels.models', models), ('apps.m3u.models', accounts),
                         ('apps.m3u.connection_pool', pool), ('core.utils', utils),
                         ('apps.proxy.live_proxy.url_utils', urls)]:
        monkeypatch.setitem(sys.modules, name, module)
    profiles = Mock()
    profiles.filter.return_value.order_by.return_value = [SimpleNamespace(pk=21, max_streams=4)]
    stream = SimpleNamespace(pk=3, m3u_account_id=4, m3u_account=SimpleNamespace(profiles=profiles))
    with caplog.at_level(logging.DEBUG):
        assert slate.probe(SimpleNamespace(pk=8, uuid='gone-channel'), stream) is None
    urls.get_stream_info_for_switch.assert_not_called()
    pool.release_profile_slot.assert_called_once_with(21, redis)
    assert not any(r.levelno >= logging.WARNING for r in caplog.records)
    assert 'skipping probe' in caplog.text


@pytest.mark.parametrize('mark, active, expected', [
    (None, False, False),      # cooldown expired: due
    (b'1', True, True),        # an active (or unknown-retry) key: its own INTERVAL
    ('idle', True, False),     # tuned in during an idle wait: due now
    ('idle', False, True),     # still idle: waits out the 60 s key
    (b'idle', True, False),    # the same, from a client that does not decode
    (b'idle', False, True),
    ('1', True, True),
])
def test_cooling_down_follows_current_activity(mark, active, expected):
    from types import SimpleNamespace
    from dispatcharr_ranked_matchups import slate
    reads = []
    def active_stream(ch):
        reads.append(ch)
        return {'stream_id': '1'} if active else None
    with patch.object(slate, 'active_stream', side_effect=active_stream):
        assert slate._cooling_down(mark, SimpleNamespace(pk=1)) is expected
    # Only an idle key costs an active-stream read.
    assert len(reads) == (1 if mark in ('idle', b'idle') else 0)
