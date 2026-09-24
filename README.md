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

The workflow runs every two hours and can also be started manually. Scheduled
runs do not force-reset blocked branches. A manual run can explicitly enable
`force_blocked_sync`, which discards fork-only commits on branches that GitHub
cannot merge automatically.

Public repositories can have scheduled workflows disabled after 60 days
without repository activity. An external scheduler can avoid relying on the
schedule by sending a repository dispatch:

```sh
gh api --method POST repos/repomesh/fork-sync/dispatches \
  -f event_type=sync-forks
```

The caller needs permission to dispatch events to this repository.
