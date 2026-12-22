# Compatibility

This document records where the behaviour of Route127.Azure could not be confirmed from the Azure SDK source, the SDK tests or Microsoft's documentation.

## Unconfirmed behaviour

| Behaviour | What Route127.Azure does | Evidence | Issue |
|---|---|---|---|
| `Content-Type` of `GET /health` | Sends `application/json; charset=utf-8` | [Microsoft's schema](https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/ServiceBus-Emulator/Schema/HealthCheckApiSchema.md) gives the bodies and status codes but no headers. The body is JSON | [#4](https://github.com/thomhurst/Route127/issues/4) |
| A message with an unknown or repeated section, or with a body that is mixed or interrupted by another section | The message gives a decode error | No source shows what Azure does | [#7](https://github.com/thomhurst/Route127/issues/7) |
| An array of small integers from the Python SDK that contains zero | Arrays are read strictly, so it gives a decode error if the elements do not match the constructor | The Python encoder may write such an array in a form that does not match the specification. Seen in its source, but not on the wire | [#7](https://github.com/thomhurst/Route127/issues/7) |
| The number of elements in one list, map or array | At most 65,536, counting the keys and values of a map separately. More gives a decode error | Azure does not document a limit. The [Python](https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/_decode.py#L55) and [Go](https://github.com/Azure/go-amqp/blob/99c560aeb8f6de0796d00a32490ee551bee22dfd/internal/encoding/decode.go#L343) decoders use this one | [#7](https://github.com/thomhurst/Route127/issues/7) |
