# Outbound webhook management

The bus can install / audit / repair the GitHub webhooks that point *back* at
its own `/v1/webhooks/github` receiver. This replaces the abandoned bash
installer (`scripts/install-github-webhook.sh`, removed) with Python primitives
(`bus/webhook_install.py`), bus REST routes (`/v1/webhooks/manage/*`), and
`bus_webhook_*` MCP tools — closing `fr_khonliang-bus_e3b15e88`.

This is the **outbound** side (configuring repos). The **inbound** receiver
(`bus/webhooks.py`, `POST /v1/webhooks/github`) is documented inline there.

## Configuration

All resolved from bus config (`config/bus.yaml`), with env fallbacks:

| Config key                  | Env fallback                   | Purpose |
|-----------------------------|--------------------------------|---------|
| `github_webhook_admin`      | `KHONLIANG_BUS_WEBHOOK_ADMIN`  | **Opt-in gate.** Must be truthy to enable the token-backed management routes. Default off. |
| `github_token`              | `GITHUB_TOKEN`, `GH_TOKEN`     | GitHub API token; needs `admin:repo_hook` scope. |
| `github_webhook_public_url` | `GITHUB_WEBHOOK_PUBLIC_URL`    | The canonical HTTPS URL GitHub delivers to — must end in `/v1/webhooks/github` (e.g. a Tailscale Funnel host). Validated at use; non-HTTPS / wrong-path is rejected. |
| `github_webhook_secret`     | `GITHUB_WEBHOOK_SECRET`        | HMAC secret written into the hook config (same secret the receiver verifies). |
| `github_webhook_envelope_secret` | `KHONLIANG_BUS_WEBHOOK_ENVELOPE_SECRET` | Separate HMAC key shared only with the trusted webhook intake relay. |
| `github_owner`              | —                              | Default owner for fleet operations (e.g. the GitHub account/org). Per-call `owner` overrides. |

### Security posture

In enforce mode, management routes (including `check_funnel`) require an
operator origin or the full lifecycle/admin bearer. Mutating and audit
operations also require the existing `github_webhook_admin` opt-in. Leave it
off unless managing hooks.

GitHub signs the raw body, not a delivery timestamp. In `warn`, native
GitHub HMAC deliveries remain compatible, including duplicates. The bus
logs repeated body digests in warn and rejects them in enforce. Receipts
are committed with the corresponding event and pruned after seven days
as new signed deliveries arrive. In `enforce`, direct native
GitHub requests are rejected. If enabling GitHub deliveries, deploy a
dedicated, path-only intake relay first. It must verify the GitHub HMAC,
allowlist the intended repositories and event kinds, and forward only the
GitHub webhook, never expose the bus or other services publicly.

The trusted relay forwards the original bytes and `X-GitHub-Event` /
`X-GitHub-Delivery`. It adds `X-Khonliang-Webhook-Timestamp` (Unix seconds)
and `X-Khonliang-Webhook-Signature` (`sha256=<lowercase hex>`), computed as
HMAC-SHA256 over `timestamp + "." + event + "." + delivery + "." + raw_body`
with the separate envelope key. The bus checks a ±300-second window,
binds the timestamp and delivery metadata to the body, and rejects a
body already accepted within the receipt retention window even after
restart or re-signing.

## REST routes

| Route | Method | Body | Mutates |
|-------|--------|------|---------|
| `/v1/webhooks/manage/install`       | POST | `{repo, dry_run?}`        | yes (unless `dry_run`) |
| `/v1/webhooks/manage/install_fleet` | POST | `{owner?, prefix?, dry_run?}` | yes |
| `/v1/webhooks/manage/audit`         | POST | `{repo}`                  | no |
| `/v1/webhooks/manage/audit_fleet`   | POST | `{owner?, prefix?}`       | no |
| `/v1/webhooks/manage/repair`        | POST | `{repo}`                  | yes (force-PATCH, incl. secret rotation) |
| `/v1/webhooks/manage/check_funnel`  | GET  | —                        | no |

Failure → `HTTPException` (`{"detail": ...}`): `403` admin disabled, `400`
missing token / public URL / bad URL shape / empty fleet, `502` GitHub
rejected the call.

## MCP tools

`bus_webhook_install(repo, dry_run=False)`, `bus_webhook_audit(repo)`,
`bus_webhook_repair(repo)`, `bus_webhook_install_fleet(prefix, owner, dry_run)`,
`bus_webhook_audit_fleet(prefix, owner)`, `bus_webhook_check_funnel()` —
thin formatters over the routes above.

## Behaviour notes

- **Drift** covers `events`, `active`, `content_type`, `insecure_ssl`, and the
  URL string. The secret is **not** a drift signal (GitHub redacts it on GET);
  use `repair` to force a secret rotation.
- **Active-only duplicate semantics**: one inactive historical hook + one active
  canonical hook is *not* flagged. Two-or-more *active* hooks on the URL →
  `duplicate` (manual collapse).
- **Orphans** (active hook on the canonical `/v1/webhooks/github` path but a
  stale host — e.g. after a Funnel hostname change) are surfaced on every
  result, even a clean repo, since they still double-deliver.
- **Empty fleet** is an explicit error (likely a token-scope or prefix mismatch).
- **Dead-on-arrival guard**: a *mutating* call (install/repair, non-dry-run)
  refuses with `400` when the bus receiver has no `github_webhook_secret` and
  `github_webhook_allow_unsigned` is false — otherwise it would install a hook
  the receiver `503`s on every delivery. Read-only audits and dry-runs are
  exempt so they still work for diagnosis.
- **Malformed / non-object** request bodies, wrong-typed fields (non-boolean
  `dry_run`, non-string `owner`/`prefix`/`repo`), and an **empty fleet
  `prefix`** (which would match every repo under the owner) all get a `400`,
  not a `500` or a silent account-wide rollout.
- **`check_funnel`** returns `400` for an unset/invalid-shape
  `github_webhook_public_url` (a config error), reserving its `200` body for a
  genuine reachability result.

## Operator CLI

`python -m bus.cli.webhook` forwards `repo`/`prefix`/`owner`/`dry_run`. Use
`--origin-token-file` or `KHONLIANG_BUS_ORIGIN_TOKEN_FILE` for the operator
origin bearer. The GitHub admin token and signing keys stay server-side:

```sh
python -m bus.cli.webhook install owner/repo [--dry-run]
python -m bus.cli.webhook audit  owner/repo
python -m bus.cli.webhook repair owner/repo
python -m bus.cli.webhook install-fleet [--prefix khonliang-] [--owner X] [--dry-run]
python -m bus.cli.webhook audit-fleet  [--prefix khonliang-] [--owner X]
python -m bus.cli.webhook check-funnel
```

Bus URL defaults to `$KHONLIANG_BUS_URL` or `http://localhost:8787`; override
with `--bus`. `--json` prints the raw response body. `--timeout SECONDS`
(default 120; `0` = no limit) — fleet ops walk every repo serially bus-side,
so raise it for large owners. Global flags work before or after the
subcommand. Exit codes: `0` success, `1` on a bus-side error (4xx/5xx, or an
unreachable funnel), `2` if the bus is unreachable or the request times out.
