# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

### v3.16.0 - 2026-12-25

- :rocket: Make requests through the `@tak-ps/etl` `fetch`, which checks every redirect and applies a request timeout
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v3.15.1 - 2026-12-10

- :bug: Fix pagination against the COTrip API, which now returns the `next-offset` cursor wrapped as a Python bytes literal (`b'...'`) and responds with a 500 when it is passed back verbatim
- :rocket: Request pages of 1000 features & surface non-2xx COTrip responses as errors instead of a JSON parse failure
- :bug: Fix the Dockerfile `RUN` step, which was missing the `&&` between `npm install` and `npm run build` and failed every container build

### v3.15.0

- :arrow_up: Update Core Dependencies

### v3.14.0 - 2027-11-17

- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v3.13.0

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14

### v3.12.0

- :arrow_up: Update Core Dependencies

### v3.11.0

- :arrow_up: Update Core Dependencies

### v3.10.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions

### v3.9.0

- :arrow_up: Update Core Dependencies

### v3.8.0

- :arrow_up: Update Core Dependencies

### v3.7.0

- :arrow_up: Update Core Dependencies

### v3.6.0

- :arrow_up: Update Core Dependencies

### v3.5.0

- :arrow_up: Update Core Dependencies

### v3.4.0

- :arrow_up: Update Core Dependencies

### v3.3.1

- :rocket Remove unused layer val

### v3.3.0

- :arrow_up Update Core Deps

### v3.2.0

- :arrow_up Update Core Deps

### v3.1.1

- :rocket: Update to latest init fn

### v3.1.0

- :arrow_up: Update Core Deps

### v3.0.0

- :tada: Update to `CloudTAK@v6`

### v2.4.1

- :bug: Fix Lints

### v2.4.0

- :tada: Add Capabilities API

### v2.3.0

- :arrow_up: Update Core Deps

### v2.2.1

- :rocket: Update Schema Response

### v2.2.0

- :rocket: Update Schema Response

### v2.1.0

- :rocket: Update to latest ETL Strategy

### v2.0.0

- :rocket: Update to latest token strategy

### v1.0.0

- :tada: Initial Commit
