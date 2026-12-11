---
name: drafting-pulp-tool-pr
description: >-
  Use when the user confirms paste-ready PR materials, or asks for a PR title/body,
  commit message, or CHANGELOG entry after substantive pulp-tool repo changes.
disable-model-invocation: true
---

# Drafting pulp-tool PR materials

## Overview

Provide paste-ready GitHub PR text **only after the user confirms**. Do not dump PR boilerplate on every turn while debugging.

## When to ask first

After substantive code or repo changes that could ship as a PR, end with a short question (e.g. *"Ready for a paste-ready GitHub PR description?"*).

**Skip** when: no repo edits (Q&A only), user wants a small fix with no PR, or user already asked for PR materials.

## One commit on the branch

While a PR is open, agents must **not** create additional commits. Load **one-commit-per-pr** and use **`git commit --amend`** + **`git push --force-with-lease`** for follow-ups. Suggested commit message in chat is always for that **single** squashed commit.

## Workflow (on confirmation — same turn)

1. Draft PR body using [templates.md](templates.md) — skeleton from `.github/PULL_REQUEST_TEMPLATE.md`.
2. **Write** the PR body to `pr-description.md` at the repo root (gitignored local draft; see templates.md). Overwrite the file each time.
3. Provide suggested commit message in chat (`Assisted-By:` + `Signed-off-by:` per `.github/commit-message-template.txt`).
4. Edit `CHANGELOG.md` under `[Unreleased]` when the change is user-facing or notable (see templates.md).

In chat, prefix with `### PR description (GitHub)` and point to `pr-description.md` for the full paste block (starts with `## Summary`). Do not duplicate the full body in chat when the file was written.

## Red flags — do not proceed

- Pasting full PR body in chat without user confirmation (or without writing `pr-description.md` on confirmation)
- Renaming template sections or omitting checklist items
- Editing `CHANGELOG.md` on every debug iteration
- Inventing a real `Signed-off-by` email

## Common rationalizations

| Excuse | Reality |
|--------|---------|
| "They'll want a PR soon" | Ask once; unsolicited PR text adds noise |
| "Custom outline is clearer" | Use `.github/PULL_REQUEST_TEMPLATE.md` unless user overrides |
| "Changelog can wait" | Notable changes get `[Unreleased]` entries in the PR-drafting turn |

## Templates

Verbatim PR skeleton, commit shape, and CHANGELOG rules: [templates.md](templates.md).
