# Changelog

Notable changes to `watchdog` and its `watchdogprom` module. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html). The two modules are tagged separately
(`vX.Y.Z` and `watchdogprom/vX.Y.Z`).

## watchdog 0.1.1 and watchdogprom 0.1.1 — 2026-12-12

No change to the API or to behaviour of either module.

### Changed

- The README's "Choosing the window" derives the window from the loop's own bounds (the wait before the next run, the worst-case execution of one unit, every deliberate wait including retries, and a jitter margin) and uses `Status.PeakSilence` and `Status.PeakUnit` to check that derivation instead of to size the window. The doc comments of `MaxSilence` and `Status.PeakSilence` say the same.
- The README's probe-wiring example shows `probez` with `WithAutoLive` and `WithLivenessCheck`, and explains why `WithAutoLive` keeps the chain to one window.
- `watchdogprom` is built against `client_golang` v1.25.0, and both modules against `testify` v1.12.1. The `watchdog` requirement of `watchdogprom` stays at v0.1.0, which has everything it uses.

## 0.1.0 — 2026-08-15

Initial release: `Watchdog` and `Track` with the `MaxSilence`, `NoStuckUnit` and `Concurrency` options, `Live` and `Snapshot` with `Status`, and the `watchdogprom` Prometheus collector.
