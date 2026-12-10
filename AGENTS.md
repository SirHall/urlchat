# urlchat

Rust service, one binary; see README.md for the design and limits.

- Keep it small: no new dependencies or endpoints without a clear need. The
  user manual is `src/llms.txt` and `src/help.html`; change them with any
  behaviour change (tests check placeholders are filled).
- No `unwrap`/`expect`/`panic!`/indexing outside tests (clippy denies them).
  Every new store must be bounded and counted against the memory budget.
- Checks: `cargo test`, `cargo clippy --all-targets`, `cargo fmt --check`.
- Merging to `main` publishes an image that Flux deploys to the live public
  server (infra `apps/new/urlchat`).
