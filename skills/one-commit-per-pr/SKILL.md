---
name: one-commit-per-pr
description: >-
  Use when iterating on an open PR branch, fixing CI after push, or when the user
  asks to commit: prefer git commit --amend and a single squashed commit on the
  branch—do not stack additional commits on the same PR.
disable-model-invocation: true
---

# One commit per PR branch

Canonical policy: [CONTRIBUTING.md § One commit per pull request](../../CONTRIBUTING.md#one-commit-per-pull-request). Always-on reminder in [`.cursor/rules/llm-development-guidelines.mdc`](../../.cursor/rules/llm-development-guidelines.mdc).

## Rule (agents)

**Do not** add a second (or third) commit on a PR branch for follow-up fixes, review feedback, hook auto-fixes, or CHANGELOG tweaks.

**Do** fold all branch work into **one** commit on that branch:

1. **`git commit --amend`** — default for every new change while the PR is open (same topic, same PR).
2. If the branch already has multiple commits — **`git reset --soft origin/<base>`** (usually `origin/main`), then one new commit with the full message.
3. After amend or reset — **`git push --force-with-lease`** to update the open PR (request permissions; never force-push `main`).

Update the commit message when the amend materially changes scope (not for typo-only fixes — `--no-edit` is fine).

## When `git commit` (new) is allowed

- **First** commit on a **new** branch with no open PR yet.
- User **explicitly** asks for a separate commit or a **split into multiple PRs**.
- User **explicitly** asks **not** to amend (e.g. shared branch others have pulled — rare).

Otherwise treat “create a commit” on an existing PR branch as **amend**.

## Hook and pre-commit failures

If a commit **succeeds** but hooks **rewrote files** → **`git add`** those files → **`git commit --amend`** (do not create a follow-up `fix lint` commit).

If the commit **failed** or was **rejected** by a hook → fix and **amend** if HEAD is still the commit you own; never amend a failed attempt — fix and amend the previous good commit or make one commit after reset.

## Squash before merge

The branch should be **one commit ahead** of the base before merge (GitHub squash merge is OK on `main`, but the PR branch should still read as one logical commit).

```bash
git fetch origin
git log --oneline origin/main..HEAD   # expect one line
```

If multiple commits appear:

```bash
git reset --soft origin/main
git commit -m "$(cat <<'EOF'
<type>(scope): single description for the whole PR

Body covering all changes in this branch.

Assisted-By: Cursor
Signed-off-by: <author>
EOF
)"
git push --force-with-lease
```

## Red flags

| Do not | Do instead |
|--------|------------|
| `git commit` after each CI fix on the same PR | `git commit --amend` + `push --force-with-lease` |
| Stack `fix e2e`, `fix openssl`, `changelog` commits | One message; amend body as scope grows |
| Push new commits to “avoid” amend on a pushed branch | Amend is required for one-commit-per-PR; use `--force-with-lease` |
| Squash only on GitHub while the branch has many commits | Collapse on the branch so reviewers see one diff commit |

## Related

- PR text / CHANGELOG: **drafting-pulp-tool-pr**
- CI loop after amend: **troubleshooting-pulp-tool-ci** + `make pre-commit-ci`
