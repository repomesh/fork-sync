'use strict';

const fs = require('fs');
const path = require('path');
const zlib = require('zlib');

const REPORT_LABEL = 'fork-sync-status';
const STATE_PATTERN = /<!-- fork-sync-state:v1\s+([A-Za-z0-9+/=]+)\s+-->/;
const org = process.env.ORG_NAME;
const token = process.env.GITHUB_TOKEN;
const statusToken = process.env.STATUS_TOKEN;
const statusRepository = process.env.STATUS_REPOSITORY;
const requestTimeoutMs = Number(process.env.REQUEST_TIMEOUT_MS || 30000);
const requestAttempts = Number(process.env.REQUEST_ATTEMPTS || 7);
const requestRetryCapMs = Number(process.env.REQUEST_RETRY_CAP_MS || 60000);
const syncDelayMs = parseNonNegativeNumber(process.env.SYNC_DELAY_MS, 1000);
const syncConcurrency = parseCappedPositiveInteger(process.env.SYNC_CONCURRENCY, 3, 100);
const metadataConcurrency = parseCappedPositiveInteger(process.env.METADATA_CONCURRENCY, 5, 100);
const apiReadRequestsPerMinute = parseCappedPositiveInteger(process.env.API_READ_REQUESTS_PER_MINUTE, 300, 900);
const apiWriteRequestsPerMinute = parseCappedPositiveInteger(process.env.API_WRITE_REQUESTS_PER_MINUTE, 60, 80);
const apiWriteRequestsPerHour = parseCappedPositiveInteger(process.env.API_WRITE_REQUESTS_PER_HOUR, 400, 500);
const apiMinRemaining = parseNonNegativeNumber(process.env.API_MIN_REMAINING, 100);
const resultsFile = process.env.SYNC_RESULTS_FILE || path.join(process.env.RUNNER_TEMP || process.cwd(), 'fork-sync-results.json');
const maxReposPerRun = parsePositiveInteger(process.env.MAX_REPOS_PER_RUN, 50);
const minSyncAgeHours = parseNonNegativeNumber(process.env.MIN_SYNC_AGE_HOURS, 0);
const minSyncAgeMs = minSyncAgeHours * 60 * 60 * 1000;
const upstreamMetadataMaxAgeHours = parseNonNegativeNumber(process.env.UPSTREAM_METADATA_MAX_AGE_HOURS, 1);
const blockedRetryHours = parseNonNegativeNumber(process.env.BLOCKED_RETRY_HOURS, 168);
const blockedRetryMs = blockedRetryHours * 60 * 60 * 1000;
const forceBlockedSync = parseBoolean(process.env.FORCE_BLOCKED_SYNC, true);
const apiBudgets = new Map();

class GitHubApiError extends Error {
  constructor(message, { status, headers, response } = {}) {
    super(message);
    this.name = 'GitHubApiError';
    this.status = status;
    this.headers = headers || new Headers();
    this.response = response;
  }
}

function delay(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function mapWithConcurrency(items, concurrency, callback) {
  const results = new Array(items.length);
  const workers = Math.min(items.length, parsePositiveInteger(concurrency, 1));
  let next = 0;
  let failed = false;
  let failure;

  await Promise.all(Array.from({ length: workers }, async () => {
    while (!failed && next < items.length) {
      const index = next++;
      try {
        results[index] = await callback(items[index], index);
      } catch (error) {
        if (!failed) {
          failed = true;
          failure = error;
        }
      }
    }
  }));

  if (failed) {
    throw failure;
  }

  return results;
}

function createStartPacer(delayMs, { now = Date.now, wait = delay } = {}) {
  let nextStart = 0;

  return async function waitForStart() {
    if (delayMs <= 0) {
      return;
    }

    const current = now();
    const start = Math.max(current, nextStart);
    nextStart = start + delayMs;
    if (start > current) {
      await wait(start - current);
    }
  };
}

function parsePositiveInteger(value, fallback) {
  const number = Number(value);
  return Number.isInteger(number) && number > 0 ? number : fallback;
}

function parseCappedPositiveInteger(value, fallback, maximum) {
  return Math.min(parsePositiveInteger(value, fallback), maximum);
}

function parseNonNegativeNumber(value, fallback) {
  const number = Number(value);
  return Number.isFinite(number) && number >= 0 ? number : fallback;
}

function parseBoolean(value, fallback) {
  if (value === undefined || value === null || value === '') {
    return fallback;
  }

  return ['1', 'true', 'yes', 'on'].includes(String(value).toLowerCase());
}

function createApiBudget({
  readPerMinute = apiReadRequestsPerMinute,
  writePerMinute = apiWriteRequestsPerMinute,
  writePerHour = apiWriteRequestsPerHour,
  totalPerMinute = 900,
  minRemaining = apiMinRemaining,
  now = Date.now,
  wait = delay
} = {}) {
  const readStarts = [];
  const writeMinuteStarts = [];
  const writeHourStarts = [];
  const totalStarts = [];
  let resetAt = null;
  let remaining = null;
  let pausedUntil = 0;
  let reportedReset = null;

  function nextAvailable(starts, interval, limit, time) {
    while (starts.length > 0 && starts[0] <= time - interval) {
      starts.shift();
    }

    return starts.length >= limit ? starts[starts.length - limit] + interval : time;
  }

  function observe(headers) {
    const current = now();
    const reset = Number(headers.get('x-ratelimit-reset')) * 1000;
    const value = Number(headers.get('x-ratelimit-remaining'));
    if (headers.get('x-ratelimit-remaining') !== null && Number.isFinite(value)) {
      if (Number.isFinite(reset) && reset > 0) {
        if (resetAt === null || reset > resetAt) {
          resetAt = reset;
          remaining = value;
        } else if (reset === resetAt) {
          remaining = Math.min(remaining ?? value, value);
        }
      } else if (resetAt === null || resetAt <= current) {
        remaining = value;
      }
    }

    if (remaining !== null && remaining <= minRemaining && resetAt !== null && resetAt > current && reportedReset !== resetAt) {
      reportedReset = resetAt;
      console.log(`Rate limit: ${remaining} remaining; pausing API requests until ${new Date(resetAt).toISOString()}`);
    }
    if (headers.get('x-ratelimit-remaining') !== null && value === 0 && (resetAt === null || resetAt <= current)) {
      pauseUntil(current + 60000);
    }
  }

  function pauseUntil(time) {
    pausedUntil = Math.max(pausedUntil, time);
  }

  async function waitForRequest(method) {
    const limits = [[totalStarts, 60000, totalPerMinute]];
    if (['GET', 'HEAD'].includes(method)) {
      limits.push([readStarts, 60000, readPerMinute]);
    } else {
      limits.push([writeMinuteStarts, 60000, writePerMinute], [writeHourStarts, 3600000, writePerHour]);
    }

    while (true) {
      const current = now();
      let start = Math.max(current, pausedUntil);
      if (resetAt !== null && resetAt > current && remaining !== null && remaining <= minRemaining) {
        start = Math.max(start, resetAt);
      }

      for (const [starts, interval, limit] of limits) {
        start = Math.max(start, nextAvailable(starts, interval, limit, start));
      }

      if (start > current) {
        await wait(start - current);
        continue;
      }

      for (const [starts] of limits) {
        starts.push(current);
      }
      return;
    }
  }

  return { observe, pauseUntil, waitForRequest };
}

function apiBudget(authToken) {
  if (!apiBudgets.has(authToken)) {
    apiBudgets.set(authToken, createApiBudget());
  }
  return apiBudgets.get(authToken);
}

function retryAfterMs(headers) {
  const retryAfter = headers.get('retry-after');
  if (retryAfter) {
    const seconds = Number(retryAfter);
    if (Number.isFinite(seconds)) {
      return seconds * 1000;
    }

    const retryDate = Date.parse(retryAfter);
    if (Number.isFinite(retryDate)) {
      return Math.max(0, retryDate - Date.now());
    }
  }

  const remaining = headers.get('x-ratelimit-remaining');
  const reset = headers.get('x-ratelimit-reset');
  if (remaining === '0' && reset) {
    const resetTime = Number(reset) * 1000;
    if (Number.isFinite(resetTime)) {
      return Math.max(0, resetTime - Date.now());
    }
  }

  return null;
}

function shouldRetry(error) {
  if (error.name === 'AbortError') {
    return true;
  }

  if (!(error instanceof GitHubApiError)) {
    return true;
  }

  if ([408, 429, 500, 502, 503, 504].includes(error.status)) {
    return true;
  }

  const message = String(error.message || '').toLowerCase();
  return error.status === 403 && (message.includes('rate limit') || message.includes('abuse detection') || error.headers.has('retry-after') || error.headers.get('x-ratelimit-remaining') === '0');
}

function isRateLimitError(error) {
  if (!(error instanceof GitHubApiError)) {
    return false;
  }

  const message = String(error.response?.message || error.message || '').toLowerCase();
  return message.includes('rate limit') || message.includes('abuse detection') || error.status === 429
    || (error.status === 403 && (error.headers.has('retry-after') || error.headers.get('x-ratelimit-remaining') === '0'));
}

async function readResponse(response) {
  const text = await response.text();
  if (!text) {
    return { text, data: {} };
  }

  try {
    return { text, data: JSON.parse(text) };
  } catch {
    return { text, data: null };
  }
}

function responseErrorMessage(response, text, data) {
  if (data && typeof data === 'object' && data.message) {
    return data.message;
  }

  const contentType = response.headers.get('content-type') || '';
  if (contentType.includes('text/html')) {
    return response.statusText || 'GitHub service unavailable';
  }

  const normalized = String(text || response.statusText || 'GitHub API request failed')
    .replace(/\s+/g, ' ')
    .trim();
  return normalized.length > 500 ? `${normalized.slice(0, 497)}...` : normalized;
}

async function requestGitHub(path, { method = 'GET', body, authToken = token } = {}) {
  const url = `https://api.github.com${path}`;
  const budget = apiBudget(authToken);
  const headers = {
    Authorization: `Bearer ${authToken}`,
    Accept: 'application/vnd.github+json',
    'User-Agent': 'GitHub-Actions-Fork-Sync',
    'X-GitHub-Api-Version': '2022-11-28'
  };

  let lastError;

  for (let attempt = 1; attempt <= requestAttempts; attempt++) {
    await budget.waitForRequest(method);
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), requestTimeoutMs);

    try {
      const response = await fetch(url, {
        method,
        headers: body ? { ...headers, 'Content-Type': 'application/json' } : headers,
        body: body ? JSON.stringify(body) : undefined,
        signal: controller.signal
      });

      const { text, data } = await readResponse(response);
      budget.observe(response.headers);

      if (response.ok) {
        return data;
      }

      const message = responseErrorMessage(response, text, data);
      throw new GitHubApiError(`HTTP ${response.status}: ${message}`, {
        status: response.status,
        headers: response.headers,
        response: data || text
      });
    } catch (error) {
      lastError = error;

      if (attempt >= requestAttempts || !shouldRetry(error)) {
        throw error;
      }

      const headerDelay = error instanceof GitHubApiError ? retryAfterMs(error.headers) : null;
      const backoff = headerDelay ?? Math.min(requestRetryCapMs, 1000 * 2 ** (attempt - 1));
      if (error instanceof GitHubApiError && [403, 429].includes(error.status)) {
        budget.pauseUntil(Date.now() + backoff);
      }
      console.log(`Request failed (${error.message}); retrying in ${Math.ceil(backoff / 1000)}s (${attempt}/${requestAttempts})`);
      await delay(backoff);
    } finally {
      clearTimeout(timeout);
    }
  }

  throw lastError;
}

function encode(value) {
  return encodeURIComponent(value);
}

function emptySyncState() {
  return { version: 1, repos: {} };
}

function decodeSyncState(body) {
  const match = String(body || '').match(STATE_PATTERN);
  if (!match) {
    return emptySyncState();
  }

  try {
    const json = zlib.gunzipSync(Buffer.from(match[1], 'base64')).toString('utf8');
    const parsed = JSON.parse(json);
    return parsed && typeof parsed.repos === 'object' ? parsed : emptySyncState();
  } catch (error) {
    console.log(`Could not decode previous sync state: ${error.message}`);
    return emptySyncState();
  }
}

async function getPreviousSyncState() {
  if (!statusToken || !statusRepository) {
    return emptySyncState();
  }

  const [owner, repo] = statusRepository.split('/');
  if (!owner || !repo) {
    return emptySyncState();
  }

  try {
    const issues = await requestGitHub(`/repos/${encode(owner)}/${encode(repo)}/issues?state=open&labels=${encode(REPORT_LABEL)}&per_page=100`, {
      authToken: statusToken
    });
    const existingIssue = Array.isArray(issues) ? issues.find(issue => issue.title?.includes('Fork Sync Status')) : null;
    return decodeSyncState(existingIssue?.body);
  } catch (error) {
    console.log(`Could not load previous sync state: ${error.message}`);
    return emptySyncState();
  }
}

function lastSuccessfulSyncTime(syncState, repoFullName) {
  const value = syncState.repos?.[repoFullName]?.lastSuccessfulSync;
  const time = Date.parse(value);
  return Number.isFinite(time) ? time : null;
}

function repoState(syncState, repoFullName) {
  return syncState.repos?.[repoFullName] || {};
}

function lastAttemptedSyncTime(syncState, repoFullName) {
  const entry = repoState(syncState, repoFullName);
  return parseTime(entry.lastAttemptedSync)
    ?? lastSuccessfulSyncTime(syncState, repoFullName)
    ?? (['failed', 'blocked'].includes(entry.lastStatus) ? parseTime(entry.lastSeen) : null);
}

function parseTime(value) {
  const time = Date.parse(value || '');
  return Number.isFinite(time) ? time : null;
}

function formatAge(ms) {
  const minutes = Math.max(1, Math.floor(ms / 60000));
  if (minutes < 60) {
    return `${minutes} minute${minutes === 1 ? '' : 's'}`;
  }

  const hours = Math.floor(minutes / 60);
  return `${hours} hour${hours === 1 ? '' : 's'}`;
}

function recentlySyncedReason(repo, syncState, now, windowMs = minSyncAgeMs) {
  const lastSync = lastSuccessfulSyncTime(syncState, repo.nameWithOwner);
  if (lastSync === null || windowMs === 0) {
    return null;
  }

  const entry = repoState(syncState, repo.nameWithOwner);
  const upstreamTime = parseTime(repo.upstreamPushedAt || entry.upstreamPushedAt);
  if (upstreamTime !== null && upstreamTime > lastSync) {
    return null;
  }

  const age = now - lastSync;
  if (age >= 0 && age < windowMs) {
    return `Skipped - successfully synced ${formatAge(age)} ago`;
  }

  return null;
}

function upstreamCacheKey(upstreamName) {
  return String(upstreamName || '').toLowerCase();
}

function knownUpstreamName(repo, syncState) {
  const entry = repoState(syncState, repo.nameWithOwner);
  const name = repo.upstreamName || entry.upstream;
  if (name) {
    return name;
  }

  const url = entry.parent || repo.sourceUrl;
  if (url) {
    const upstream = upstreamNameFromUrl(url);
    if (upstream && upstream.toLowerCase() !== repo.nameWithOwner.toLowerCase()) {
      return upstream;
    }
  }

  return '';
}

function cachedUpstreamMetadata(entry, now) {
  const upstreamPushedAt = entry.upstreamPushedAt || entry.lastSuccessfulUpstreamPushedAt;
  const upstreamCheckedAt = entry.upstreamCheckedAt;
  const pushedTime = parseTime(upstreamPushedAt);
  const checkedTime = parseTime(upstreamCheckedAt);

  if (pushedTime === null || checkedTime === null) {
    return null;
  }

  const refreshMs = Math.min(upstreamMetadataMaxAgeHours, upstreamActivityCooldownHours({ upstreamPushedAt }, now)) * 60 * 60 * 1000;
  if (now - checkedTime >= refreshMs) {
    return null;
  }

  const upstreamName = entry.upstream || '';
  const upstreamUrl = entry.parent || '';
  return {
    upstreamName,
    upstreamDefaultBranch: entry.upstreamDefaultBranch || '',
    upstreamUrl: upstreamName && (!upstreamUrl || (upstreamNameFromUrl(upstreamUrl) && upstreamNameFromUrl(upstreamUrl).toLowerCase() !== upstreamName.toLowerCase()))
      ? `https://github.com/${upstreamName}`
      : upstreamUrl,
    upstreamPushedAt,
    upstreamCheckedAt,
    upstreamMetadataSource: 'cached'
  };
}

function upstreamNameFromUrl(url) {
  try {
    const parsed = new URL(url);
    const parts = parsed.pathname.split('/').filter(Boolean);
    return parsed.hostname === 'github.com' && parts.length === 2 ? parts.join('/') : '';
  } catch {
    return '';
  }
}

function upstreamMetadataCache(syncState, now) {
  const cache = new Map();
  for (const entry of Object.values(syncState.repos || {})) {
    const metadata = cachedUpstreamMetadata(entry, now);
    const key = upstreamCacheKey(metadata?.upstreamName);
    if (key && (!cache.has(key) || parseTime(cache.get(key).upstreamCheckedAt) < parseTime(metadata.upstreamCheckedAt))) {
      cache.set(key, metadata);
    }
  }
  return cache;
}

function upstreamMetadataFromState(repo, syncState, now, cache) {
  const metadata = cachedUpstreamMetadata(repoState(syncState, repo.nameWithOwner), now);
  const key = upstreamCacheKey(knownUpstreamName(repo, syncState));
  const shared = key && cache.get(key);
  const own = metadata && (!key || !metadata.upstreamName || upstreamCacheKey(metadata.upstreamName) === key) ? metadata : null;
  const latest = !own || (shared && parseTime(shared.upstreamCheckedAt) > parseTime(own.upstreamCheckedAt))
    ? shared
    : own;
  if (!latest) {
    return null;
  }

  return {
    ...repo,
    ...latest,
    upstreamName: latest.upstreamName || repo.upstreamName || '',
    upstreamDefaultBranch: latest.upstreamDefaultBranch || repo.upstreamDefaultBranch || repo.defaultBranch,
    upstreamUrl: latest.upstreamUrl || repo.sourceUrl
  };
}

function cacheFreshMetadata(cache, metadata) {
  const key = upstreamCacheKey(metadata.upstreamName);
  if (key && metadata.upstreamMetadataSource === 'fresh' && metadata.upstreamPushedAt) {
    cache.set(key, { ...metadata, upstreamMetadataSource: 'cached' });
  }
}

function repoFromState(repo, syncState) {
  const entry = repoState(syncState, repo.nameWithOwner);
  const upstreamName = knownUpstreamName(repo, syncState);
  const parent = entry.parent || '';
  return {
    ...repo,
    upstreamName,
    upstreamDefaultBranch: repo.upstreamDefaultBranch || entry.upstreamDefaultBranch || '',
    upstreamUrl: upstreamName && (!parent || (upstreamNameFromUrl(parent) && upstreamNameFromUrl(parent).toLowerCase() !== upstreamName.toLowerCase()))
      ? `https://github.com/${upstreamName}`
      : parent || repo.sourceUrl,
    upstreamPushedAt: entry.upstreamPushedAt || entry.lastSuccessfulUpstreamPushedAt || null,
    upstreamCheckedAt: entry.upstreamCheckedAt || null
  };
}

async function withUpstreamMetadata(repo, cache = new Map(), pending = new Map()) {
  const key = upstreamCacheKey(repo.upstreamName);
  if (key && cache.has(key)) {
    return { ...repo, ...cache.get(key) };
  }

  const seen = new Set();
  while (key && pending.has(key) && !seen.has(pending.get(key))) {
    const existing = pending.get(key);
    seen.add(existing);
    const metadata = await existing;
    if (metadata.upstreamMetadataSource === 'fresh') {
      return { ...repo, ...metadata, upstreamMetadataSource: 'cached' };
    }
  }

  const [owner, repoName] = repo.nameWithOwner.split('/');
  const request = fetchUpstreamMetadata(owner, repoName, repo);
  if (key) {
    pending.set(key, request);
  }
  const metadata = await request;
  if (key && pending.get(key) === request) {
    pending.delete(key);
  }
  cacheFreshMetadata(cache, metadata);
  return { ...repo, ...metadata };
}

async function fetchUpstreamMetadata(owner, repoName, repo) {
  try {
    const details = await requestGitHub(`/repos/${encode(owner)}/${encode(repoName)}`);
    const upstream = details.parent || details.source;
    return {
      upstreamName: upstream?.full_name || repo.upstreamName || '',
      upstreamDefaultBranch: upstream?.default_branch || repo.upstreamDefaultBranch || repo.defaultBranch,
      upstreamUrl: upstream?.html_url || repo.upstreamUrl || repo.sourceUrl,
      upstreamPushedAt: upstream?.pushed_at || upstream?.updated_at || null,
      upstreamCheckedAt: new Date().toISOString(),
      upstreamMetadataSource: 'fresh'
    };
  } catch (error) {
    console.log(`Could not load upstream metadata for ${repo.nameWithOwner}: ${error.message}`);
    return {
      upstreamName: repo.upstreamName || '',
      upstreamDefaultBranch: repo.upstreamDefaultBranch || repo.defaultBranch,
      upstreamUrl: repo.upstreamUrl || repo.sourceUrl,
      upstreamPushedAt: null,
      upstreamCheckedAt: new Date().toISOString(),
      upstreamMetadataSource: 'error',
      upstreamMetadataError: error.message
    };
  }
}

function upstreamActivityCooldownHours(repo, now) {
  const upstreamTime = parseTime(repo.upstreamPushedAt);
  if (upstreamTime === null) {
    return minSyncAgeHours;
  }

  const upstreamAgeDays = Math.max(0, (now - upstreamTime) / 86400000);
  if (upstreamAgeDays <= 7) {
    return 24;
  }
  if (upstreamAgeDays <= 30) {
    return 72;
  }
  if (upstreamAgeDays <= 180) {
    return 168;
  }
  if (upstreamAgeDays <= 365) {
    return 720;
  }

  return 2160;
}

function upstreamAwareSkipReason(repo, syncState, now) {
  const lastSync = lastSuccessfulSyncTime(syncState, repo.nameWithOwner);
  if (lastSync === null) {
    return null;
  }

  const upstreamTime = parseTime(repo.upstreamPushedAt);
  if (upstreamTime !== null && upstreamTime <= lastSync) {
    return 'Skipped - upstream has not changed since last successful sync';
  }
  if (upstreamTime !== null) {
    return null;
  }

  const cooldownHours = Math.max(minSyncAgeHours, upstreamActivityCooldownHours(repo, now));
  const cooldownMs = cooldownHours * 60 * 60 * 1000;
  const age = now - lastSync;
  if (age >= 0 && age < cooldownMs) {
    return `Skipped - upstream activity cooldown (${cooldownHours}h) has not elapsed`;
  }

  return null;
}

function blockedSyncRetryReason(repo, syncState, now) {
  const entry = repoState(syncState, repo.nameWithOwner);
  if (forceBlockedSync && !shouldUseBlockedRetryWindow(entry.lastMessage)) {
    return null;
  }

  const lastBlocked = parseTime(entry.lastBlockedSync);
  if (lastBlocked === null || blockedRetryMs === 0) {
    return null;
  }

  const upstreamTime = parseTime(repo.upstreamPushedAt);
  const blockedUpstreamTime = parseTime(entry.lastBlockedUpstreamPushedAt);
  if (upstreamTime !== null && blockedUpstreamTime !== null && upstreamTime > blockedUpstreamTime) {
    return null;
  }

  const age = now - lastBlocked;
  if (age >= 0 && age < blockedRetryMs) {
    return `Skipped - previous automatic sync was blocked ${formatAge(age)} ago; retry after ${blockedRetryHours}h or upstream change`;
  }

  return null;
}

function addSkippedResult(results, repo, message) {
  results.push({
    repo: repo.nameWithOwner,
    status: 'skipped',
    message,
    parent: repo.upstreamUrl || repo.sourceUrl,
    branch: repo.defaultBranch,
    upstream: repo.upstreamName || '',
    upstreamDefaultBranch: repo.upstreamDefaultBranch || repo.defaultBranch,
    upstreamPushedAt: repo.upstreamPushedAt || null,
    upstreamCheckedAt: repo.upstreamCheckedAt || null,
    upstreamMetadataSource: repo.upstreamMetadataSource || ''
  });
}

function byOldestSuccessfulSync(syncState, now) {
  return (left, right) => {
    const leftTime = lastAttemptedSyncTime(syncState, left.nameWithOwner) ?? 0;
    const rightTime = lastAttemptedSyncTime(syncState, right.nameWithOwner) ?? 0;
    const leftCooldown = upstreamActivityCooldownHours(left, now);
    const rightCooldown = upstreamActivityCooldownHours(right, now);
    const leftUpstreamTime = parseTime(left.upstreamPushedAt) ?? 0;
    const rightUpstreamTime = parseTime(right.upstreamPushedAt) ?? 0;

    return leftTime - rightTime || leftCooldown - rightCooldown || rightUpstreamTime - leftUpstreamTime || left.nameWithOwner.localeCompare(right.nameWithOwner);
  };
}

async function listReposPage(owner, page) {
  const query = `per_page=100&page=${page}&type=forks`;

  try {
    return await requestGitHub(`/orgs/${encode(owner)}/repos?${query}`);
  } catch (error) {
    if (!(error instanceof GitHubApiError) || error.status !== 404) {
      throw error;
    }

    return requestGitHub(`/users/${encode(owner)}/repos?${query}`);
  }
}

function repoSourceUrl(repo) {
  return repo.parent?.html_url || repo.source?.html_url || repo.html_url || `https://github.com/${repo.full_name}`;
}

function apiErrorMessage(error, fallback) {
  if (error instanceof GitHubApiError && error.response && typeof error.response === 'object') {
    return error.response.message || fallback;
  }

  return fallback;
}

function forbiddenSyncMessage(error) {
  const detail = apiErrorMessage(error, 'insufficient permissions');
  return String(detail).toLowerCase().includes('forbidden') ? detail : `Forbidden - ${detail}`;
}

function syncConflict(error) {
  if (!(error instanceof GitHubApiError)) {
    return false;
  }
  if (error.status === 409) {
    return true;
  }

  const details = [apiErrorMessage(error, '')];
  if (Array.isArray(error.response?.errors)) {
    details.push(...error.response.errors.map(item => typeof item === 'string' ? item : item?.message || item?.code || ''));
  }
  return error.status === 422 && /merge conflict|not fast[- ]forward|non[- ]fast[- ]forward|unrelated histor|no common ancestor|divergen/i.test(details.join(' '));
}

function shouldUseBlockedRetryWindow(message) {
  const normalized = String(message || '').toLowerCase();
  return [
    'forced upstream reset failed',
    'forbidden',
    'insufficient permission',
    'resource not accessible',
    'enterprise forbids access',
    'personal access token',
    'saml sso'
  ].some(fragment => normalized.includes(fragment));
}

function splitRepoFullName(fullName) {
  const [owner, repo] = String(fullName || '').split('/');
  return owner && repo ? { owner, repo } : null;
}

async function resetForkBranchToUpstream(repoFullName, branch, upstreamName, upstreamBranch) {
  const fork = splitRepoFullName(repoFullName);
  const upstream = splitRepoFullName(upstreamName);
  if (!fork || !upstream || !upstreamBranch) {
    return null;
  }

  const upstreamBranchDetails = await requestGitHub(`/repos/${encode(upstream.owner)}/${encode(upstream.repo)}/branches/${encode(upstreamBranch)}`);
  const targetSha = upstreamBranchDetails?.commit?.sha;
  if (!targetSha) {
    return null;
  }

  await requestGitHub(`/repos/${encode(fork.owner)}/${encode(fork.repo)}/git/refs/heads/${encode(branch)}`, {
    method: 'PATCH',
    body: { sha: targetSha, force: true }
  });

  return {
    status: 'success',
    message: `Reset ${branch} to upstream ${upstreamName}:${upstreamBranch} after merge-upstream could not auto-sync`,
    sourceUrl: null
  };
}

async function getAllForks(owner) {
  const allRepos = [];

  for (let page = 1; ; page++) {
    const repos = await listReposPage(owner, page);

    if (!Array.isArray(repos) || repos.length === 0) {
      break;
    }

    allRepos.push(
      ...repos
        .filter(repo => repo.fork)
        .map(repo => ({
          name: repo.name,
          nameWithOwner: repo.full_name,
          defaultBranch: repo.default_branch || 'main',
          archived: Boolean(repo.archived),
          disabled: Boolean(repo.disabled),
          sourceUrl: repoSourceUrl(repo),
          upstreamName: repo.parent?.full_name || repo.source?.full_name || '',
          upstreamDefaultBranch: repo.parent?.default_branch || repo.source?.default_branch || '',
          description: repo.description || ''
        }))
    );

    if (repos.length < 100) {
      break;
    }
  }

  return allRepos;
}

async function prepareRepos(repos, syncState, now, concurrency = metadataConcurrency, cache = upstreamMetadataCache(syncState, now), pending = new Map()) {
  return mapWithConcurrency(repos, concurrency, async repo => {
    const upstreamName = knownUpstreamName(repo, syncState);
    const knownRepo = { ...repo, upstreamName };
    const cached = upstreamMetadataFromState(knownRepo, syncState, now, cache);
    const skipped = skipReason(repo) || recentlySyncedReason(repo, syncState, now);
    if (skipped) {
      return { repo: cached || knownRepo, skipped };
    }

    const enriched = cached || await withUpstreamMetadata(knownRepo, cache, pending);
    const upstreamSkipped = upstreamAwareSkipReason(enriched, syncState, now);
    const blockedSkipped = !upstreamSkipped && blockedSyncRetryReason(enriched, syncState, now);
    return { repo: enriched, skipped: upstreamSkipped || blockedSkipped || null };
  });
}

async function selectRepos(repos, syncState, now, limit = maxReposPerRun, concurrency = metadataConcurrency) {
  const cache = upstreamMetadataCache(syncState, now);
  const pending = new Map();
  const skipped = [];
  const eligible = [];
  const deferred = [];
  const candidates = [];

  for (const repo of repos) {
    const known = repoFromState(repo, syncState);
    const cached = upstreamMetadataFromState(known, syncState, now, cache);
    const candidate = cached || known;
    const reason = skipReason(repo) || recentlySyncedReason(repo, syncState, now)
      || (cached && upstreamAwareSkipReason(cached, syncState, now))
      || (cached && blockedSyncRetryReason(cached, syncState, now));
    if (reason) {
      skipped.push({ repo: candidate, skipped: reason });
    } else {
      candidates.push(candidate);
    }
  }

  candidates.sort(byOldestSuccessfulSync(syncState, now));
  const chunkSize = Math.max(1, Math.min(concurrency, Math.max(2, limit), candidates.length));
  for (let offset = 0; offset < candidates.length && eligible.length < limit; offset += chunkSize) {
    const chunk = candidates.slice(offset, offset + chunkSize);
    const prepared = await prepareRepos(chunk, syncState, now, concurrency, cache, pending);
    for (const result of prepared) {
      if (result.skipped) {
        skipped.push(result);
      } else if (eligible.length < limit) {
        eligible.push(result.repo);
      } else {
        deferred.push(result.repo);
      }
    }
  }

  const examined = new Set([...eligible, ...deferred, ...skipped.map(result => result.repo)].map(repo => repo.nameWithOwner));
  for (const repo of candidates) {
    if (!examined.has(repo.nameWithOwner)) {
      deferred.push(repo);
    }
  }

  return { skipped, eligible, deferred };
}

async function syncRepositories(repos, { concurrency = syncConcurrency, delayMs = syncDelayMs, sync = syncRepo, now = Date.now, wait = delay } = {}) {
  const waitForStart = createStartPacer(delayMs, { now, wait });
  return mapWithConcurrency(repos, concurrency, async (repo, index) => {
    await waitForStart();
    console.log(`[${index + 1}/${repos.length}] Syncing ${repo.nameWithOwner} (${repo.defaultBranch})...`);

    const result = await sync(repo.nameWithOwner, repo.defaultBranch, repo.upstreamName, repo.upstreamDefaultBranch || repo.defaultBranch);
    console.log(`${result.status.toUpperCase()} ${repo.nameWithOwner}${result.message !== 'Success' ? ` (${result.message})` : ''}`);
    return {
      repo: repo.nameWithOwner,
      status: result.status,
      message: result.message,
      parent: result.sourceUrl || repo.upstreamUrl || repo.sourceUrl,
      branch: repo.defaultBranch,
      upstream: repo.upstreamName || '',
      upstreamDefaultBranch: repo.upstreamDefaultBranch || repo.defaultBranch,
      upstreamPushedAt: repo.upstreamPushedAt || null,
      upstreamCheckedAt: repo.upstreamCheckedAt || null,
      upstreamMetadataSource: repo.upstreamMetadataSource || ''
    };
  });
}

async function syncRepo(repoFullName, branch = 'main', upstreamName = '', upstreamBranch = branch, force = forceBlockedSync) {
  const [owner, repo] = repoFullName.split('/');

  try {
    const response = await requestGitHub(`/repos/${encode(owner)}/${encode(repo)}/merge-upstream`, {
      method: 'POST',
      body: { branch }
    });

    return {
      status: 'success',
      message: response?.message || 'Success',
      sourceUrl: null
    };
  } catch (error) {
    let message = error.message;
    let status = 'failed';

    if (error instanceof GitHubApiError) {
      if (error.status === 409) {
        if (force) {
          try {
            const reset = await resetForkBranchToUpstream(repoFullName, branch, upstreamName, upstreamBranch);
            if (reset) {
              return reset;
            }
          } catch (fallbackError) {
            status = 'blocked';
            message = `Blocked - ${apiErrorMessage(error, 'merge conflict with upstream')}; forced upstream reset failed: ${fallbackError.message}`;
            return { status, message, sourceUrl: null };
          }
        }

        status = 'blocked';
        message = `Blocked - ${apiErrorMessage(error, 'merge conflict with upstream')}`;
      } else if (error.status === 422) {
        if (force && syncConflict(error)) {
          try {
            const reset = await resetForkBranchToUpstream(repoFullName, branch, upstreamName, upstreamBranch);
            if (reset) {
              return reset;
            }
          } catch (fallbackError) {
            status = 'blocked';
            message = `Blocked - ${apiErrorMessage(error, 'GitHub could not sync this branch for another reason')}; forced upstream reset failed: ${fallbackError.message}`;
            return { status, message, sourceUrl: null };
          }
        }

        status = 'blocked';
        message = `Blocked - ${apiErrorMessage(error, 'GitHub could not sync this branch for another reason')}`;
      } else if (error.status === 403) {
        const detail = forbiddenSyncMessage(error);
        if (!isRateLimitError(error)) {
          status = 'blocked';
          message = `Blocked - ${detail}`;
        } else {
          message = detail;
        }
      } else if (error.status === 404) {
        message = 'Repository not found or not a fork';
      }
    }

    return { status, message, sourceUrl: null };
  }
}

function skipReason(repo) {
  const reasons = [];
  if (repo.archived) {
    reasons.push('archived');
  }
  if (repo.disabled) {
    reasons.push('disabled');
  }

  return reasons.length > 0 ? `Skipped - repository is ${reasons.join(' and ')}` : null;
}

function setOutput(name, value) {
  const outputFile = process.env.GITHUB_OUTPUT;
  if (!outputFile) {
    return;
  }

  const text = String(value);
  const delimiter = `fork_sync_${name}_${Date.now()}_${Math.random().toString(16).slice(2)}`;
  fs.appendFileSync(outputFile, `${name}<<${delimiter}\n${text}\n${delimiter}\n`);
}

function writeResultsFile(results) {
  fs.mkdirSync(path.dirname(resultsFile), { recursive: true });
  fs.writeFileSync(resultsFile, `${JSON.stringify(results, null, 2)}\n`);
}

function writeOutputs({ results, total, successCount, failedCount, blockedCount, skippedCount }) {
  writeResultsFile(results);
  setOutput('summary-file', resultsFile);
  setOutput('total', total);
  setOutput('success', successCount);
  setOutput('failed', failedCount);
  setOutput('blocked', blockedCount);
  setOutput('skipped', skippedCount);
}

async function main() {
  if (!org) {
    throw new Error('ORG_NAME is required');
  }

  if (!token) {
    throw new Error('FORK_SYNC_PAT secret is required to sync forked repositories across the owner account');
  }

  console.log(`Fetching forked repositories for ${org}...`);
  console.log(`Batch size: ${maxReposPerRun}; skip successful syncs newer than ${minSyncAgeHours}h; metadata concurrency: ${metadataConcurrency}; sync concurrency: ${syncConcurrency}; sync start interval: ${syncDelayMs}ms`);
  console.log(`API limits: ${apiReadRequestsPerMinute} reads/min; ${apiWriteRequestsPerMinute} writes/min and ${apiWriteRequestsPerHour} writes/h; reserve ${apiMinRemaining} remaining requests`);
  const syncState = await getPreviousSyncState();
  const forkedRepos = await getAllForks(org);
  console.log(`Found ${forkedRepos.length} forked repositories`);

  const results = [];
  let successCount = 0;
  let failedCount = 0;
  let blockedCount = 0;
  let skippedCount = 0;
  const now = Date.now();
  const { skipped, eligible: eligibleRepos, deferred: deferredRepos } = await selectRepos(forkedRepos, syncState, now);

  for (const { repo, skipped: reason } of skipped) {
    skippedCount++;
    console.log(`SKIPPED ${repo.nameWithOwner} (${reason})`);
    addSkippedResult(results, repo, reason);
  }

  for (const repo of deferredRepos) {
    const skipped = `Skipped - batch limit reached (max ${maxReposPerRun} per run)`;
    skippedCount++;
    console.log(`SKIPPED ${repo.nameWithOwner} (${skipped})`);
    addSkippedResult(results, repo, skipped);
  }

  console.log(`Selected ${eligibleRepos.length} repositories for this run; deferred ${deferredRepos.length} after the batch limit`);

  const synced = await syncRepositories(eligibleRepos);
  for (const result of synced) {
    if (result.status === 'success') {
      successCount++;
    } else if (result.status === 'blocked') {
      blockedCount++;
    } else {
      failedCount++;
    }

    results.push(result);
  }

  writeOutputs({ results, total: forkedRepos.length, successCount, failedCount, blockedCount, skippedCount });
  console.log(`Successfully synced ${successCount}/${eligibleRepos.length} attempted repositories; blocked ${blockedCount}; failed ${failedCount}; skipped ${skippedCount}`);
}

function handleFatalError(error) {
  const message = error.message || String(error);
  const detail = error.stack || message;
  console.error('Fatal error:', detail);

  writeOutputs({
    results: [{
      repo: org || 'unknown',
      status: 'failed',
      message,
      parent: '',
      branch: ''
    }],
    total: 0,
    successCount: 0,
    failedCount: 1,
    blockedCount: 0,
    skippedCount: 0
  });
}

if (require.main === module) {
  main().catch(handleFatalError);
}

module.exports = {
  GitHubApiError,
  byOldestSuccessfulSync,
  createApiBudget,
  createStartPacer,
  handleFatalError,
  main,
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
  shouldRetry,
  syncRepo,
  syncRepositories,
  upstreamAwareSkipReason
};
