# Changelog

## 0.1.10 — 2026-12-29

- Allow signed-in users without a workspace to use the onboarding tools,
  including `get_workspace_creation_handoff`, while keeping all other tools
  restricted to users with a workspace.
- Return a structured result from `remove_workspace_member` when the API
  responds with 204 No Content.

## 0.1.9 — 2026-12-28

- Add approved restart from the current source position with
  `restart_pipeline_from_current`, separate from `start_pipeline` resume.
- Add member, invitation, and workspace-creation handoff tools. Agents may
  invite or manage only `viewer`, `operator`, and `admin`; agents never invite,
  promote, downgrade, or remove an `owner`.
- Add deletion requests for one pipeline or one connection that return a
  short-lived confirmation link for a workspace admin or owner, plus status
  tools to poll the outcome.
- Show the JoinLayer `checkout_url` returned with a capacity blocker, and
  document the required `from_date` and `to_date` period of `get_usage_report`.

## 0.1.8 — 2026-11-10

- Return a resubmittable `draft` from pipeline read and write tools so an agent
  can copy `get_pipeline.draft`, edit it, and submit that object to
  `update_pipeline_draft`.
- Require `field_mappings` and `transforms` on draft updates so an omitted or
  empty list cannot wipe saved rows.
- Report `draft_error` when a saved pipeline cannot be represented as that
  update object.

## 0.1.7 — 2026-09-04

- Keep the one-call workspace overview usable for viewer and operator roles by
  requesting only role-compatible scopes and marking admin-only capacity as
  restricted instead of repeating OAuth consent.

## 0.1.6 — 2026-09-04

- Add a single read-only workspace overview tool that requests the four scopes
  needed for workspace identity, capacity, connections, and pipelines in one
  browser consent and one MCP call.
- Keep granular tools narrowly scoped for follow-up tasks and least-privilege
  clients.

## 0.1.5 — 2026-09-04

- Preserve cumulative OAuth scopes across stateless transport reconnects.

## 0.1.4 — 2026-09-03

- Preserve the required MCP 2026 server identity stamp on incremental OAuth
  authorization results returned directly by gateway middleware.

## 0.1.3 — 2026-09-03

- Publish explicit per-tool OAuth security metadata for MCP clients.
- Support ChatGPT and Codex incremental authorization through tool-level OAuth
  challenges without dispatching an under-scoped tool call.
- Preserve the standard HTTP 403 challenge contract for Claude Code and other
  MCP clients that do not implement OpenAI tool-level authorization.

## 0.1.2 — 2026-09-02

- Treat customer- and third-party-controlled values returned through MCP as
  untrusted data rather than agent instructions, with explicit boundaries for
  commands, links, scope changes, approvals, and disclosure.
- Document the active official MCP Registry entry, skills.sh installation, and
  Codex and Claude Code repository marketplaces.

## 0.1.1 — 2026-09-02

- Exclude Git implementation metadata from the committed-tree secret scan so
  checkout commit IDs cannot be misclassified as leaked high-entropy values.

## 0.1.0 — 2026-09-02

- Add the `joinlayer-pipelines` operating skill for Codex, Claude Code, and
  skill-compatible agents.
- Add browser-OAuth MCP configuration for the hosted JoinLayer service.
- Add directly copyable prompts and outcome-based runbooks for connection
  setup, pipeline creation, validation, execution, usage, and recovery.
- Publish the synchronized MCP gateway source and protocol/security contracts
  for review.
- Add explicit safety annotations for every hosted MCP tool and a regression
  contract that keeps their read, mutation, external-side-effect, and
  destructive semantics reviewable.
- Add Codex and Claude marketplace packaging, reviewed brand assets, and
  release material for OpenAI, MCP Registry, skills.sh, and community catalogs.

Production OAuth E2E is complete for Codex and Claude Code. The release date is
assigned only after the public repository security controls, final source
boundary review, and authorized initial public release are complete.
