# Compatibility

This document records where the behaviour of Route127.Azure could not be confirmed from the Azure SDK source, the SDK tests or Microsoft's documentation.

## Unconfirmed behaviour

| Behaviour | What Route127.Azure does | Evidence | Issue |
|---|---|---|---|
| `Content-Type` of `GET /health` | Sends `application/json; charset=utf-8` | [Microsoft's schema](https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/ServiceBus-Emulator/Schema/HealthCheckApiSchema.md) gives the bodies and status codes but no headers. The body is JSON | [#4](https://github.com/thomhurst/Route127/issues/4) |
