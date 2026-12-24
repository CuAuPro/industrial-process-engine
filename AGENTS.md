# Shared project work

Preserve the existing IPE and Blooming implementations and local changes.
Before changing shared metadata/context/freshness behavior, read the blooming
project's `TODO.md` and `README.md`.

## Testing policy

- Keep tests that protect supported framework behavior, data integrity, public
  contracts, or reproducible regressions. Use the smallest test that demonstrates
  the behavior and merge tests that cover the same scenario and assertions.
- Keep temporary implementation probes, agent workflows, and assistant tooling
  outside the framework suite and distributed artifacts. Promote a repro to a
  permanent test only when it protects a project contract or regression.
- Keep real-service and simulator-generator checks opt-in. The default framework
  suite uses temporary data and fake connectors or offline replays. Application
  configuration and commissioning tests belong in the application's repository.
- Run framework tests once per release, build the packages, then smoke-test the
  installed wheel. See [TESTING.md](TESTING.md) for the suite and release workflow.
