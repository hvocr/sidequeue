# Contributing

Thanks for considering a contribution. This project is small on purpose;
the goal is a focused, well-tested Postgres-backed job queue, not a framework.

## Development setup

Requires:
- Go 1.26+
- PostgreSQL 14+ (locally or via Docker)

    git clone https://github.com/hvocr/sidequeue
    cd sidequeue
    export DATABASE_URL="postgres://sidequeue:sidequeue@127.0.0.1:5432/sidequeue?sslmode=disable"
    go mod tidy
    go build ./...
    CGO_ENABLED=1 go test ./... -race -count=1

The `-race` flag is required — the queue's core correctness property is
concurrency, and the tests are written to be meaningful only under the race
detector.

## What I'm looking for

- Bug reports with a reproduction. A failing test is ideal. A minimal repro
  script is good. "It doesn't work" is not actionable.
- Small, focused PRs. One change per PR. If you find three bugs, send three
  PRs. Easier to review, easier to revert, easier to write a meaningful
  commit message.
- Tests. Any behavior change needs a test that would fail without the change.
  For concurrency-adjacent code, that test must run under `-race`.

## What I'm probably not going to merge

- Big refactors without a prior issue. Open an issue first; I'd rather
  discuss the shape before reading 800 lines of diff.
- Features that turn this into a different project. Explicit non-goals are
  in `DESIGN.md` section 5 (no DAGs, no distributed coordination, no
  cross-region). If your idea is adjacent to one of those, open an issue and
  we'll talk — sometimes the answer is "fork it," which is fine.

## Commit messages

Conventional Commits style (`feat:`, `fix:`, `docs:`, `test:`, `chore:`).
Not enforced by tooling; just makes `git log --oneline` readable.

## Questions

Open a GitHub issue with the `question` label, or ping me at the email in
`LICENSE`. I check both, but issues are more useful to future readers.