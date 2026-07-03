# Cloud agent instructions

Guidance for Cursor Cloud Agents working in this repository.

## Validate before you finish

Every task must include proof that the change works. Do not mark a task complete or open/update a PR without validation output.

| Change type | Required proof |
|-------------|----------------|
| Visual (UI, layout, styling) | Screenshot |
| Flow (multi-step behavior, toggles, navigation) | Screen recording or step-by-step screenshots |
| Backend-only (no UI/flow impact) | Tests, logs, or API output |

### Visual and flow changes

1. Run the app (or a focused fixture) and exercise the change.
2. Capture evidence to `/opt/cursor/artifacts/` (screenshots in `screenshots/`, recordings at the artifacts root). **Do not commit screenshots or recordings to the repo.**
3. Attach evidence to the PR:
   - **Primary:** embed in the PR description (use `<img>` tags pointing at artifact paths — the PR tool uploads them automatically)
   - **Fallback:** add a PR comment with the same images/recording if the description cannot hold them
4. Prefer an automated capture script when the UI can be exercised headlessly (see `scripts/screenshot-event-log-toggle.mjs`).

### When full stack is unavailable

Use a minimal fixture or Playwright script that renders the changed UI with representative data. A screenshot from a faithful fixture is acceptable; skipping validation is not.

## Git and PR workflow

- Branch names: `cursor/<descriptive-name>-997f`
- Commits: [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `chore:`, etc.)
- Push before creating/updating the PR
- Use `git mv` when moving files
- **Never commit validation screenshots, recordings, or other generated artifacts** — they belong in the PR description or comments only

## Context

- Architecture and contracts: [docs/BUILD_HANDOFF.md](docs/BUILD_HANDOFF.md)
- Local run: [README.md](README.md)
