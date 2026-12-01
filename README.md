# ci-lookout

Deterministic CI monitoring that hands work to AI agents only when there is
something for them to act on.

## Status

**Bootstrap only.** This repository holds no implementation yet: no code,
tests, tooling, services, webhooks or automations. It records the project's
purpose and proposed constraints while the design is worked out.

## Purpose

AI coding agents often wait on CI by polling: they sleep, check a pipeline,
and check again. That wastes model time and attention, and it is easy to get
wrong (watching the wrong run, missing a rerun, or acting on a stale result).

ci-lookout aims to do the waiting deterministically, outside any model, and to
wake an agent with an event-driven handoff only when a CI result needs action.

## Proposed constraints

These are proposals, not an approved architecture.

- **Deterministic waiting.** Watching CI and deciding whether anything happened
  should not require a model.
- **Exact identity.** Every watch and every handoff names the exact repository,
  commit and CI run it concerns, never "the latest run" or a guess.
- **Deduplication.** The same CI result must not produce repeated handoffs.
- **No automatic merging.** ci-lookout reports results; it never merges, approves
  or closes anything on its own.
- **Handoffs only for actionable failures.** An agent is woken when a result
  needs work from it, not for every status change.

## Direction under consideration

- GitHub CI events delivered natively to an agent host could remove the need for
  agents to poll GitHub.
- Self-hosted GitLab would likely need an adapter to produce equivalent events.
- Routing a successful run should ideally involve no model at all.

## Unresolved design choices

None of the following has been decided:

- Implementation language and framework
- Where it runs (service host) and how it is scheduled
- How incoming webhooks are authenticated
- How it is configured against CI providers and agent hosts
- The format and destination of agent handoffs
- License (none has been chosen yet; until one is, no license is granted)
