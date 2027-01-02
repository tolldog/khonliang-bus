# Multi-tenant security design

This design describes how Khonliang moves from a single trusted operator to named tenants and delegated agents without broadening access to existing data. It covers identity and authorization, data isolation and sharing, credentialed service boundaries, and the migration and promotion gates that must hold before onboarding.

## Reading order

1. [Architecture](design.md) — trust boundaries and security invariants.
2. [PR plan](plan.md) — implementation order, acceptance criteria, and review responses.
3. [Migration](migration.md) — inventory, verification, cutover, and recovery.
4. [Process](process.md) — review, deployment, and promotion requirements.
5. Research background: [identity](research/identity.md), [authorization](research/authz.md), [isolation](research/isolation.md), [labels](research/labels.md), [platforms](research/platforms.md), and [rollout](research/rollout.md).

## Phases

| Phase | Scope | PRs |
| --- | --- | ---: |
| P0 | Secure today's surfaces | 5 |
| P1 | Person identity and delegation | 4 |
| P2 | Finish policy, client/engine boundaries and backups | 13 |
| P3 | Store labels and cutover | 3 |
| P4 | Researcher, Librarian, bus payloads and genealogy | 5 |
| P5 | Store shares, contract, then onboard | 4 |
| **Total** | | **34** |

**Status:** P0 in progress; WS agent auth enforced at bus 6f167a6.

**Milestone:** [`ms_khonliang-bus_bc9a5551`](plan.md#tenancy-reviewed-pr-train) (developer-bus milestone referenced in the PR plan).
