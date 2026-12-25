# Fork Sync

This repository periodically synchronizes forked repositories owned by `repomesh`.

## Authentication

The workflow prefers a GitHub App installation token and falls back to the
`FORK_SYNC_PAT` repository secret while the app is being configured.

Create and install a GitHub App on the repository owner with:

- **Repository permissions:** Contents — Read and write; Metadata — Read-only
- **Repository access:** All repositories that should be synchronized

Add these repository secrets:

- `FORK_SYNC_APP_ID`: the GitHub App ID
- `FORK_SYNC_APP_PRIVATE_KEY`: a private key generated for the app

After a successful app-authenticated run, the legacy `FORK_SYNC_PAT` secret can
be removed.

## Triggers

The workflow runs every two hours and can also be started manually. These forks
are backup mirrors, so scheduled runs force-reset branches to upstream when
GitHub reports merge conflicts; fork-only commits are discarded from the synced
branch. A manual run can opt out with `force_blocked_sync=false`. Other GitHub
422 validation errors are reported as blocked without resetting.

## Sync algorithm

The workflow fetches upstream metadata concurrently (five requests by default) and
reuses it when several forks share the same upstream. Syncs run with up to three
repositories in flight, with starts spaced at least one second apart by
default. Manual runs can set `metadata_concurrency`, `sync_concurrency` and
`sync_delay_ms`; use a zero delay to disable start pacing. The default batch
still processes at most 50 repositories. Concurrency overrides are capped at
100 to stay below GitHub's concurrent-request limit. Metadata is fetched only
for the next candidates and a bounded lookahead; deferred forks retain their
previous state without requiring another API call. Upstream metadata is reused
for up to one hour by default (`UPSTREAM_METADATA_MAX_AGE_HOURS` can override
this when running the script directly), so inactive upstreams are also checked
regularly rather than cached for days.

API limits are enforced per token, separately for reads and writes: 300 reads
per minute, 60 writes per minute and 400 writes per hour by default. Manual
runs can lower these with `api_read_requests_per_minute`,
`api_write_requests_per_minute` and `api_write_requests_per_hour`. The
workflow caps overrides at GitHub's 900 reads/minute, 80 writes/minute and
500 writes/hour secondary limits, with a combined cap of 900 requests per
minute; these budgets are shared by metadata lookups, syncs and forced resets.
The script also reserves 100 primary quota requests by default
(`API_MIN_REMAINING` can override this when running it directly) and pauses at
the reported reset time when the remaining quota reaches that threshold.
GitHub `Retry-After` responses pause subsequent requests for the same token as
well.

Repositories are selected by their oldest recorded sync attempt, so new or
untried repositories take priority and repeated failures do not starve other
forks. By default there is no fixed recent-sync skip window: an unchanged
upstream is skipped, but a known upstream change is synced even immediately
after a successful run. Manual runs can set `min_sync_age_hours` to add a
fixed skip window; a known upstream change still takes priority. Repositories
blocked by permissions or by a failed forced reset use the blocked-retry
window (168 hours by default).

Public repositories can have scheduled workflows disabled after 60 days
without repository activity. An external scheduler can avoid relying on the
schedule by sending a repository dispatch:

```sh
gh api --method POST repos/repomesh/fork-sync/dispatches \
  -f event_type=sync-forks
```

The caller needs permission to dispatch events to this repository.
