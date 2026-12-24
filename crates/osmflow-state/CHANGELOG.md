# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.4](https://github.com/nyurik/osmflow/compare/osmflow-state-v0.3.3...osmflow-state-v0.3.4) - 2026-12-24

### Other

- *(state)* parallel scans share out the work of unevenly spread IDs ([#105](https://github.com/nyurik/osmflow/pull/105))

## [0.3.3](https://github.com/nyurik/osmflow/compare/osmflow-state-v0.3.2...osmflow-state-v0.3.3) - 2026-12-23

### Other

- *(state)* read by ID without copying whole blocks ([#97](https://github.com/nyurik/osmflow/pull/97))

## [0.3.2](https://github.com/nyurik/osmflow/compare/osmflow-state-v0.3.1...osmflow-state-v0.3.2) - 2026-12-18

### Added

- *(state)* tag-filtered way reads and way lines ([#93](https://github.com/nyurik/osmflow/pull/93))

## [0.3.1](https://github.com/nyurik/osmflow/compare/osmflow-state-v0.3.0...osmflow-state-v0.3.1) - 2026-12-18

### Added

- *(state)* parallel range scans of ways, relations and tagged nodes ([#91](https://github.com/nyurik/osmflow/pull/91))

## [0.3.0](https://github.com/nyurik/osmflow/compare/osmflow-state-v0.2.1...osmflow-state-v0.3.0) - 2026-12-15

### Added

- *(state)* [**breaking**] give a sink the state before each batch and its changes as before/after ([#89](https://github.com/nyurik/osmflow/pull/89))

## [0.2.1](https://github.com/nyurik/osmflow/compare/osmflow-state-v0.2.0...osmflow-state-v0.2.1) - 2026-12-12

### Other

- *(state)* partition pairs by key range and write records from their own thread ([#86](https://github.com/nyurik/osmflow/pull/86))

## [0.2.0](https://github.com/nyurik/osmflow/compare/osmflow-state-v0.1.0...osmflow-state-v0.2.0) - 2026-12-11

### Added

- *(state)* [**breaking**] re-batch a pending batch the sink lacks with the current max_diffs ([#84](https://github.com/nyurik/osmflow/pull/84))

## [0.1.0](https://github.com/nyurik/osmflow/releases/tag/osmflow-state-v0.1.0) - 2026-12-10

### Added

- *(state)* [**breaking**] a local OSM state in files, with osmflow-sync as its PostgreSQL sink ([#82](https://github.com/nyurik/osmflow/pull/82))
