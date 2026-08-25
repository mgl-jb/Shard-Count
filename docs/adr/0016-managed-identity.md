# ADR-0016: Managed identity everywhere; keys only for emulators

**Status:** Accepted

## Context

A counter service is high-volume and horizontally scaled, so its credentials are widely distributed
and long-lived by default. Connection strings in configuration are the usual outcome, and they leak
into logs, diagnostics dumps, and deployment pipelines.

## Decision

Every provider authenticates with `DefaultAzureCredential`. Connection strings remain in the options
but exist for Azurite and the Cosmos emulator, and the option descriptions say so.

The Bicep template makes this structural rather than advisory:

- Cosmos DB sets `disableLocalAuth: true` — account keys do not work.
- Storage sets `allowSharedKeyAccess: false` — the account key does not work.
- Redis is reached over TLS with an Entra token via an access-policy assignment.
- One user-assigned identity is shared by both hosts, so each data-plane role is granted once.

Options are bound with `ValidateDataAnnotations().ValidateOnStart()`.

## Consequences

There is no key to leak, because there is no key that works. That is a stronger guarantee than a
policy of not putting keys in configuration.

`AZURE_CLIENT_ID` is set explicitly in both hosts. With more than one user-assigned identity
available, `DefaultAzureCredential` cannot otherwise tell which to use, and the resulting failure is
an unhelpful authentication error at first request.

`ValidateOnStart` means a misconfigured deployment fails at startup rather than at first write. For
a counter that is the difference between a failed rollout and a silent gap in the data.

Local development uses emulators and their well-known credentials. Those strings appear in
`appsettings.Development.json` and the test fixtures, and they are public constants for services
that only ever listen on localhost.
