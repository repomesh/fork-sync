'use strict';

process.env.REQUEST_ATTEMPTS = '3';
process.env.REQUEST_RETRY_CAP_MS = '1';
process.env.REQUEST_TIMEOUT_MS = '1000';

const assert = require('node:assert/strict');
const test = require('node:test');
const {
  GitHubApiError,
  parseBoolean,
  parseNonNegativeNumber,
  parsePositiveInteger,
  requestGitHub,
  responseErrorMessage
} = require('./sync-forks.js');

test('parses workflow configuration with safe fallbacks', () => {
  assert.equal(parsePositiveInteger('12', 5), 12);
  assert.equal(parsePositiveInteger('0', 5), 5);
  assert.equal(parseNonNegativeNumber('0', 5), 0);
  assert.equal(parseNonNegativeNumber('-1', 5), 5);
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
