'use strict';

process.env.REQUEST_ATTEMPTS = '3';
process.env.REQUEST_RETRY_CAP_MS = '1';
process.env.REQUEST_TIMEOUT_MS = '1000';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  GitHubApiError,
  byOldestSuccessfulSync,
  createApiBudget,
  createStartPacer,
  mapWithConcurrency,
  parseBoolean,
  parseCappedPositiveInteger,
  parseNonNegativeNumber,
  parsePositiveInteger,
  prepareRepos,
  recentlySyncedReason,
  requestGitHub,
  responseErrorMessage,
  selectRepos,
  syncRepo,
  syncRepositories,
  upstreamAwareSkipReason
} = require('./sync-forks.js');
const { mergeSyncState } = require('./post-fork-sync-status.js');

function fakeClock() {
  let time = 0;
  return {
    now: () => time,
    wait: async ms => { time += ms; }
  };
}

function repo(name, upstreamName = '') {
  return {
    name,
    nameWithOwner: `forks/${name}`,
    defaultBranch: 'main',
    sourceUrl: `https://github.com/forks/${name}`,
    upstreamName
  };
}

function apiResponse(data) {
  return new Response(JSON.stringify(data), { status: 200, headers: { 'content-type': 'application/json' } });
}

test('parses workflow configuration with safe fallbacks', () => {
  assert.equal(parsePositiveInteger('12', 5), 12);
  assert.equal(parsePositiveInteger('0', 5), 5);
  assert.equal(parseNonNegativeNumber('0', 5), 0);
  assert.equal(parseNonNegativeNumber('-1', 5), 5);
  assert.equal(parseCappedPositiveInteger('1000', 120, 900), 900);
  assert.equal(parseCappedPositiveInteger('0', 60, 80), 60);
  assert.equal(parseBoolean('true', false), true);
  assert.equal(parseBoolean('false', true), false);
});

test('summarizes HTML API errors without including the response body', () => {
  const response = new Response('<html>Unicorn!</html>', {
    status: 503,
    statusText: 'Service Unavailable',
    headers: { 'content-type': 'text/html' }
  });

  assert.equal(
    responseErrorMessage(response, '<html>Unicorn!</html>', null),
    'Service Unavailable'
  );
});

test('retries transient GitHub outages and recovers', async () => {
  const originalFetch = global.fetch;
  const originalLog = console.log;
  const messages = [];
  let calls = 0;

  global.fetch = async () => {
    calls++;
    if (calls < 3) {
      return new Response('<html>Unicorn!</html>', {
        status: 503,
        statusText: 'Service Unavailable',
        headers: { 'content-type': 'text/html' }
      });
    }

    return new Response('{"ok":true}', {
      status: 200,
      headers: { 'content-type': 'application/json' }
    });
  };
  console.log = message => messages.push(String(message));

  try {
    assert.deepEqual(await requestGitHub('/test', { authToken: 'test' }), { ok: true });
  } finally {
    global.fetch = originalFetch;
    console.log = originalLog;
  }

  assert.equal(calls, 3);
  assert.equal(messages.some(message => message.includes('<html>')), false);
  assert.equal(messages.filter(message => message.includes('retrying')).length, 2);
});

test('does not retry invalid credentials', async () => {
  const originalFetch = global.fetch;
  let calls = 0;

  global.fetch = async () => {
    calls++;
    return new Response('{"message":"Bad credentials"}', {
      status: 401,
      headers: { 'content-type': 'application/json' }
    });
  };

  try {
    await assert.rejects(
      requestGitHub('/test', { authToken: 'invalid' }),
      error => error instanceof GitHubApiError && error.status === 401
    );
  } finally {
    global.fetch = originalFetch;
  }

  assert.equal(calls, 1);
});

test('limits concurrent work, preserves input order and stops scheduling after failure', async () => {
  let active = 0;
  let maximum = 0;
  let started = 0;
  const release = [];
  const items = [1, 2, 3, 4, 5];
  const pending = mapWithConcurrency(items, 2, async item => {
    started++;
    active++;
    maximum = Math.max(maximum, active);
    await new Promise(resolve => release.push(resolve));
    active--;
    return item * 2;
  });

  assert.equal(started, 2);
  release[0]();
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(started, 3);
  release[1]();
  release[2]();
  await new Promise(resolve => setImmediate(resolve));
  release[3]();
  release[4]();
  assert.deepEqual(await pending, [2, 4, 6, 8, 10]);
  assert.equal(maximum, 2);

  let attempts = 0;
  await assert.rejects(mapWithConcurrency(items, 2, async () => {
    attempts++;
    throw new Error('failed');
  }), /failed/);
  assert.equal(attempts, 2);
});

test('paces sync starts globally without delaying the first start or subsequent idle starts', async () => {
  const clock = fakeClock();
  const wait = createStartPacer(1000, clock);
  await Promise.all([wait(), wait(), wait()]);
  assert.equal(clock.now(), 2000);
  await clock.wait(2000);
  await wait();
  assert.equal(clock.now(), 4000);

  const unpaced = createStartPacer(0, clock);
  await Promise.all([unpaced(), unpaced()]);
  assert.equal(clock.now(), 4000);
});

test('shares API rate limits and primary quota without mixing read and write windows', async () => {
  const clock = fakeClock();
  const budget = createApiBudget({ readPerMinute: 2, writePerMinute: 1, writePerHour: 2, minRemaining: 1, ...clock });
  await Promise.all([budget.waitForRequest('GET'), budget.waitForRequest('GET'), budget.waitForRequest('GET')]);
  assert.equal(clock.now(), 60000);

  await Promise.all([budget.waitForRequest('POST'), budget.waitForRequest('PATCH'), budget.waitForRequest('POST')]);
  assert.equal(clock.now(), 3660000);

  const originalLog = console.log;
  const messages = [];
  console.log = message => messages.push(String(message));
  try {
    budget.observe(new Headers({ 'x-ratelimit-remaining': '1', 'x-ratelimit-reset': '3720' }));
    budget.observe(new Headers({ 'x-ratelimit-remaining': '2', 'x-ratelimit-reset': '3720' }));
    await budget.waitForRequest('GET');
    assert.equal(clock.now(), 3720000);
    assert.equal(messages.filter(message => message.includes('pausing API requests')).length, 1);
    budget.observe(new Headers({ 'x-ratelimit-remaining': '100', 'x-ratelimit-reset': '7320' }));
    await budget.waitForRequest('GET');
    assert.equal(clock.now(), 3720000);
  } finally {
    console.log = originalLog;
  }
});

test('pauses a token with exhausted primary quota and no reset header, without affecting another token', async () => {
  const clock = fakeClock();
  const options = { readPerMinute: 2, minRemaining: 1, ...clock };
  const limited = createApiBudget(options);
  const independent = createApiBudget(options);
  limited.observe(new Headers({ 'x-ratelimit-remaining': '0' }));
  await independent.waitForRequest('GET');
  assert.equal(clock.now(), 0);
  await limited.waitForRequest('GET');
  assert.equal(clock.now(), 60000);
});

test('enforces a combined API cap across reads and writes', async () => {
  const clock = fakeClock();
  const budget = createApiBudget({ readPerMinute: 10, writePerMinute: 10, writePerHour: 10, totalPerMinute: 2, ...clock });
  await Promise.all([budget.waitForRequest('GET'), budget.waitForRequest('POST'), budget.waitForRequest('GET')]);
  assert.equal(clock.now(), 60000);
});

test('retries secondary 403s and honors Retry-After without retrying ordinary forbidden responses', async () => {
  const originalFetch = global.fetch;
  let calls = 0;
  global.fetch = async () => {
    calls++;
    if (calls === 1) {
      return new Response('{"message":"Secondary limit"}', {
        status: 403,
        headers: { 'retry-after': '0', 'content-type': 'application/json' }
      });
    }
    return apiResponse({ ok: true });
  };
  try {
    assert.deepEqual(await requestGitHub('/retry-secondary', { authToken: 'secondary' }), { ok: true });
    assert.equal(calls, 2);
  } finally {
    global.fetch = originalFetch;
  }

  const forbidden = new GitHubApiError('Forbidden', { status: 403, headers: new Headers() });
  const secondary = new GitHubApiError('Forbidden', { status: 403, headers: new Headers({ 'retry-after': '60' }) });
  assert.equal(require('./sync-forks.js').shouldRetry(forbidden), false);
  assert.equal(require('./sync-forks.js').shouldRetry(secondary), true);
});

test('force-resets confirmed conflicts but leaves generic validation errors and opt-outs alone', async () => {
  const originalFetch = global.fetch;
  let response = { status: 409, message: 'Merge conflict' };
  const calls = [];
  global.fetch = async (url, options) => {
    const pathname = new URL(url).pathname;
    calls.push({ pathname, method: options.method, body: options.body && JSON.parse(options.body) });
    if (pathname.endsWith('/merge-upstream')) {
      return new Response(JSON.stringify(response), { status: response.status, headers: { 'content-type': 'application/json' } });
    }
    if (pathname.endsWith('/branches/trunk')) {
      return apiResponse({ commit: { sha: 'upstream-sha' } });
    }
    return apiResponse({});
  };

  try {
    const reset = await syncRepo('forks/mirror', 'main', 'upstream/source', 'trunk', true);
    assert.equal(reset.status, 'success');
    assert.deepEqual(calls.map(call => call.pathname), [
      '/repos/forks/mirror/merge-upstream',
      '/repos/upstream/source/branches/trunk',
      '/repos/forks/mirror/git/refs/heads/main'
    ]);
    assert.deepEqual(calls[2], {
      pathname: '/repos/forks/mirror/git/refs/heads/main',
      method: 'PATCH',
      body: { sha: 'upstream-sha', force: true }
    });

    calls.length = 0;
    const optOut = await syncRepo('forks/mirror', 'main', 'upstream/source', 'trunk', false);
    assert.equal(optOut.status, 'blocked');
    assert.equal(calls.length, 1);

    calls.length = 0;
    response = { status: 422, message: 'Validation Failed' };
    const invalid = await syncRepo('forks/mirror', 'main', 'upstream/source', 'trunk', true);
    assert.equal(invalid.status, 'blocked');
    assert.equal(calls.length, 1);

    calls.length = 0;
    response = { status: 422, message: 'Validation Failed', errors: [{ message: 'Branches have no common ancestor' }] };
    const divergent = await syncRepo('forks/mirror', 'main', 'upstream/source', 'trunk', true);
    assert.equal(divergent.status, 'success');
    assert.equal(calls.length, 3);
  } finally {
    global.fetch = originalFetch;
  }
});

test('reuses fresh shared upstream metadata and skips API calls for recent or archived forks', async () => {
  const originalFetch = global.fetch;
  const calls = [];
  const now = Date.now();
  const checked = new Date(now).toISOString();
  const pushed = new Date(now - 2 * 86400000).toISOString();
  global.fetch = async url => {
    calls.push(new URL(url).pathname);
    return apiResponse({ parent: { full_name: 'upstream/shared', default_branch: 'trunk', html_url: 'https://github.com/upstream/shared', pushed_at: pushed } });
  };

  try {
    const state = { repos: {
      'forks/cached': { upstream: 'upstream/shared', parent: 'https://github.com/upstream/shared', upstreamDefaultBranch: 'trunk', upstreamPushedAt: pushed, upstreamCheckedAt: checked },
      'forks/recent': { upstream: 'upstream/shared', parent: 'https://github.com/upstream/shared', upstreamPushedAt: pushed, upstreamCheckedAt: checked, lastSuccessfulSync: checked }
    } };
    const prepared = await prepareRepos([
      { ...repo('archived'), archived: true },
      repo('recent'),
      repo('cached', 'upstream/shared'),
      repo('fresh', 'upstream/shared'),
      repo('another', 'upstream/shared')
    ], state, now, 2);

    assert.match(prepared[0].skipped, /archived/);
    assert.match(prepared[1].skipped, /upstream has not changed/);
    assert.equal(prepared[2].repo.upstreamMetadataSource, 'cached');
    assert.equal(prepared[3].repo.upstreamMetadataSource, 'cached');
    assert.equal(prepared[4].repo.upstreamMetadataSource, 'cached');
    assert.equal(calls.length, 0);
  } finally {
    global.fetch = originalFetch;
  }
});

test('does not let a recent-sync window hide a known upstream change', () => {
  const now = Date.now();
  const state = { repos: { 'forks/mirror': {
    lastSuccessfulSync: new Date(now - 3600000).toISOString(),
    upstreamPushedAt: new Date(now - 1800000).toISOString()
  } } };
  assert.equal(recentlySyncedReason(repo('mirror'), state, now, 86400000), null);
  assert.match(recentlySyncedReason(repo('mirror'), { repos: { 'forks/mirror': {
    lastSuccessfulSync: new Date(now - 3600000).toISOString(),
    upstreamPushedAt: new Date(now - 7200000).toISOString()
  } } }, now, 86400000), /successfully synced/);
});

test('refreshes old upstream metadata and syncs a newly changed upstream despite its activity cooldown', async () => {
  const originalFetch = global.fetch;
  const calls = [];
  const now = Date.now();
  const state = { repos: { 'forks/mirror': {
    upstream: 'upstream/source',
    upstreamPushedAt: new Date(now - 3 * 3600000).toISOString(),
    upstreamCheckedAt: new Date(now - 2 * 3600000).toISOString(),
    lastSuccessfulSync: new Date(now - 4 * 3600000).toISOString()
  } } };
  global.fetch = async url => {
    calls.push(new URL(url).pathname);
    return apiResponse({ parent: { full_name: 'upstream/source', pushed_at: new Date(now - 3600000).toISOString() } });
  };

  try {
    const selected = await selectRepos([repo('mirror')], state, now, 1, 1);
    assert.deepEqual(calls, ['/repos/forks/mirror']);
    assert.deepEqual(selected.eligible.map(item => item.name), ['mirror']);
    assert.equal(upstreamAwareSkipReason({ ...repo('mirror'), upstreamPushedAt: new Date(now - 3600000).toISOString() }, state, now), null);
  } finally {
    global.fetch = originalFetch;
  }
});

test('coalesces concurrent upstream requests for known forks and retries a failed lookup independently', async () => {
  const originalFetch = global.fetch;
  const calls = [];
  let first;
  global.fetch = async url => {
    const pathname = new URL(url).pathname;
    calls.push(pathname);
    if (pathname === '/repos/forks/first') {
      await new Promise(resolve => { first = resolve; });
    }
    if (pathname === '/repos/forks/first' || pathname === '/repos/forks/second') {
      return apiResponse({ parent: { full_name: 'upstream/shared', default_branch: 'trunk', pushed_at: new Date().toISOString() } });
    }
    if (pathname === '/repos/forks/bad') {
      return new Response('{"message":"Not Found"}', { status: 404 });
    }
    return apiResponse({ parent: { full_name: 'upstream/retry', pushed_at: new Date().toISOString() } });
  };

  try {
    const pending = prepareRepos([repo('first', 'upstream/shared'), repo('second', 'upstream/shared')], { repos: {} }, Date.now(), 2);
    while (!first) {
      await new Promise(resolve => setImmediate(resolve));
    }
    first();
    const prepared = await pending;
    assert.deepEqual(calls, ['/repos/forks/first']);
    assert.equal(prepared[0].repo.upstreamMetadataSource, 'fresh');
    assert.equal(prepared[1].repo.upstreamMetadataSource, 'cached');

    const failed = await prepareRepos([repo('bad', 'upstream/retry'), repo('retry', 'upstream/retry')], { repos: {} }, Date.now(), 1);
    assert.equal(failed[0].repo.upstreamMetadataSource, 'error');
    assert.equal(failed[1].repo.upstreamMetadataSource, 'fresh');
    assert.deepEqual(calls.slice(1), ['/repos/forks/bad', '/repos/forks/retry']);
  } finally {
    global.fetch = originalFetch;
  }
});

test('fetches only bounded lookahead and retains state for deferred forks', async () => {
  const originalFetch = global.fetch;
  const calls = [];
  const now = Date.now();
  const checked = new Date(now - 2 * 86400000).toISOString();
  const pushed = new Date(now - 3 * 86400000).toISOString();
  const repositories = [repo('first'), repo('second'), repo('third'), repo('fourth'), repo('fifth')];
  const state = { repos: {
    'forks/first': { upstream: 'upstream/first', upstreamPushedAt: pushed, upstreamCheckedAt: checked, lastAttemptedSync: new Date(now - 5 * 86400000).toISOString(), lastSuccessfulSync: new Date(now - 25 * 3600000).toISOString() },
    'forks/second': { lastAttemptedSync: new Date(now - 4 * 86400000).toISOString() },
    'forks/third': { upstream: 'upstream/third', upstreamPushedAt: pushed, upstreamCheckedAt: checked, lastAttemptedSync: new Date(now - 3 * 86400000).toISOString() },
    'forks/fourth': { lastAttemptedSync: new Date(now - 2 * 86400000).toISOString() },
    'forks/fifth': { lastAttemptedSync: new Date(now - 86400000).toISOString() }
  } };
  global.fetch = async url => {
    const pathname = new URL(url).pathname;
    calls.push(pathname);
    return apiResponse({ parent: { full_name: `upstream/${pathname.split('/').at(-1)}`, default_branch: 'trunk', pushed_at: new Date(now).toISOString() } });
  };

  try {
    const selected = await selectRepos(repositories, state, now, 1, 2);
    assert.deepEqual(selected.eligible.map(item => item.name), ['first']);
    assert.deepEqual(selected.deferred.map(item => item.name), ['second', 'third', 'fourth', 'fifth']);
    assert.deepEqual(calls, ['/repos/forks/first', '/repos/forks/second']);
    assert.equal(selected.deferred[1].upstreamName, 'upstream/third');
    assert.equal(selected.deferred[1].upstreamPushedAt, pushed);
  } finally {
    global.fetch = originalFetch;
  }
});

test('skips known unchanged forks without fetching and continues until the batch is filled', async () => {
  const originalFetch = global.fetch;
  const calls = [];
  const now = Date.now();
  const checked = new Date(now).toISOString();
  const pushed = new Date(now - 2 * 86400000).toISOString();
  const repositories = [repo('unchanged'), repo('needed'), repo('z-deferred')];
  const state = { repos: {
    'forks/unchanged': {
      upstream: 'upstream/unchanged', upstreamPushedAt: pushed, upstreamCheckedAt: checked,
      lastSuccessfulSync: new Date(now - 86400000).toISOString()
    }
  } };
  global.fetch = async url => {
    calls.push(new URL(url).pathname);
    return apiResponse({ parent: { full_name: 'upstream/new', pushed_at: new Date(now).toISOString() } });
  };

  try {
    const selected = await selectRepos(repositories, state, now, 1, 1);
    assert.deepEqual(selected.skipped.map(item => item.repo.name), ['unchanged']);
    assert.deepEqual(selected.eligible.map(item => item.name), ['needed']);
    assert.deepEqual(selected.deferred.map(item => item.name), ['z-deferred']);
    assert.deepEqual(calls, ['/repos/forks/needed']);
  } finally {
    global.fetch = originalFetch;
  }
});

test('prioritizes untried and longest-waiting repositories over repeated failures', () => {
  const now = Date.now();
  const state = { repos: {
    'forks/failed': { lastAttemptedSync: new Date(now - 1000).toISOString(), lastStatus: 'failed' },
    'forks/successful': { lastSuccessfulSync: new Date(now - 3000).toISOString() },
    'forks/older': { lastAttemptedSync: new Date(now - 5000).toISOString(), lastStatus: 'blocked' }
  } };
  const repositories = [repo('failed'), repo('successful'), repo('older'), repo('new')];
  repositories.sort(byOldestSuccessfulSync(state, now));
  assert.deepEqual(repositories.map(item => item.name), ['new', 'older', 'successful', 'failed']);
});

test('syncs concurrently with global start pacing and preserves result order', async () => {
  const now = Date.now();
  const repos = [repo('first'), repo('second'), repo('third')];
  const starts = [];
  const args = [];
  const results = await syncRepositories(repos, {
    concurrency: 2,
    delayMs: 25,
    sync: async (...parameters) => {
      args.push(parameters);
      starts.push(Date.now());
      if (parameters[0] === 'forks/first') {
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      return { status: parameters[0] === 'forks/second' ? 'failed' : 'success', message: 'Success' };
    }
  });
  assert.ok(starts[0] >= now);
  assert.ok(starts[1] - starts[0] >= 20);
  assert.ok(starts[2] - starts[1] >= 20);
  assert.deepEqual(results.map(result => result.status), ['success', 'failed', 'success']);
  assert.deepEqual(args[0], ['forks/first', 'main', '', 'main']);
});

test('persists attempts without erasing prior attempts or upstreams on skips', () => {
  const previous = { repos: { 'forks/a': { lastAttemptedSync: '2025-01-01T00:00:00Z', lastSuccessfulSync: '2025-01-01T00:00:00Z', parent: 'https://github.com/upstream/a' } } };
  const skipped = mergeSyncState(previous, [{ repo: 'forks/a', status: 'skipped', parent: 'https://github.com/forks/a' }]);
  assert.equal(skipped.repos['forks/a'].lastAttemptedSync, '2025-01-01T00:00:00Z');
  assert.equal(skipped.repos['forks/a'].lastSuccessfulSync, '2025-01-01T00:00:00Z');
  assert.equal(skipped.repos['forks/a'].parent, 'https://github.com/upstream/a');
  const failed = mergeSyncState(skipped, [{ repo: 'forks/a', status: 'failed' }]);
  assert.notEqual(failed.repos['forks/a'].lastAttemptedSync, '2025-01-01T00:00:00Z');
  assert.equal(failed.repos['forks/a'].lastSuccessfulSync, '2025-01-01T00:00:00Z');
});
