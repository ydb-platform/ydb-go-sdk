# Changelog

**Every pull request with user-facing changes must include a new Markdown fragment in `changelog.d/`.**

## When to add an entry

- API changes: additions, renames, deletions, deprecations.
- Observable behavior changes.

Internal refactoring, agent docs, or non-observable changes: add PR label **`no changelog`** to skip `changelog.yml`.

## Format

1. **Past tense verbs**: Added, Fixed, Changed, Removed, Deprecated.
2. Use the issue or PR number, e.g. `123.feature.md` or `123.bugfix.md`. For another entry of the same type use `123.bugfix.1.md`. Without a number, run `towncrier create +.feature.md` or `towncrier create +.bugfix.md`.
3. **No heading, bullet or version number** — these are added at release (`.github/workflows/publish.yml`).

**Do not** edit `CHANGELOG.md` directly — it contains released versions only.

Example (`changelog.d/123.feature.md`):

```markdown
Added `query.WithLazyTx(bool)` option for `query.Client.DoTx` calls to enable/disable lazy transactions per operation
```

## Release process (maintainer)

`publish.yml` renders the fragments with Towncrier for the GitHub release notes. Release candidates keep the fragments. Stable releases bump `internal/version/version.go`, prepend the new section to `CHANGELOG.md` and remove the published fragments in the release commit.
