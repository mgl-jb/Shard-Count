# ADR-0017: Single `net10.0` target with central package management

**Status:** Accepted

## Context

The solution spans a reusable library, two hosts, a sample, and two test projects. Left alone, each
acquires its own package versions and drifts.

## Decision

Every project targets `net10.0` — current LTS, and supported by Azure Functions v4 isolated worker
and Flex Consumption. Versions live in `Directory.Packages.props`; shared build settings live in
`Directory.Build.props`, including `TreatWarningsAsErrors`, nullable reference types, and XML
documentation generation.

## Consequences

Warnings-as-errors caught real defects during development, including incomplete XML documentation on
public APIs and a package version pinned to a version that does not exist — the latter as a build
failure rather than a silent upgrade.

Central package management also surfaced that the Cosmos SDK requires an explicit `Newtonsoft.Json`
reference even when configured to use `System.Text.Json`, which transitive pinning otherwise hides.

A single target framework means no multi-targeting for consumers still on .NET 8. That is a real
limitation for a library, and the right answer if it matters is to multi-target
`ShardedCounters.Abstractions` and `.Core` rather than to lower the whole solution.

The library is dependency-light by design: `Abstractions` has no package references at all, and
`Core` takes only the `Microsoft.Extensions.*` primitives it needs for options, logging and hosting.
