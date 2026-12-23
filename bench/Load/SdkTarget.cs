using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;

namespace Route127.Bench.Load;

/// <summary>Uses the official .NET SDK, with its default settings. This is what users see.</summary>
/// <param name="connectionString">The server.</param>
/// <param name="tls">
/// Whether to accept every certificate. The SDK uses TLS when the connection string has no <c>UseDevelopmentEmulator=true</c>.
/// </param>
internal sealed class SdkTarget(string connectionString, bool tls = false) : ILoadTarget
{
    public string ClientType => ClientTypes.Sdk;

    public Task<ILoadConnection> ConnectAsync(CancellationToken cancellationToken) =>
        Task.FromResult<ILoadConnection>(new Connection(new ServiceBusClient(connectionString, CreateOptions())));

    /// <summary>The SDK throws <see cref="NotSupportedException"/> for the AMQP error <c>amqp:not-implemented</c>.</summary>
    public bool IsUnsupported(Exception exception) =>
        exception is NotSupportedException or ServiceBusException { Reason: ServiceBusFailureReason.MessagingEntityNotFound };

    private ServiceBusClientOptions CreateOptions() => tls
        ? new ServiceBusClientOptions
        {
            // With TLS, the SDK ignores the port of the connection string.
            CustomEndpointAddress = ServiceBusConnectionStringProperties.Parse(connectionString).Endpoint,
            CertificateValidationCallback = (_, _, _, _) => true,
        }
        : new ServiceBusClientOptions();

    private sealed class Connection(ServiceBusClient client) : ILoadConnection
    {
        /// <summary>
        /// A run has a session for every session that its processors can hold, so a processor never has to give one up
        /// to reach another.
        /// </summary>
        private static readonly TimeSpan SessionIdle = TimeSpan.FromSeconds(5);

        private readonly ConcurrentDictionary<string, ServiceBusSender> _senders = new();

        public async Task SendAsync(string entity, IReadOnlyList<LoadMessage> messages, CancellationToken cancellationToken)
        {
            var sender = _senders.GetOrAdd(entity, client.CreateSender);
            if (messages is [var single])
            {
                await sender.SendMessageAsync(ToSdk(single), cancellationToken);
            }
            else
            {
                await sender.SendMessagesAsync(messages.Select(ToSdk), cancellationToken);
            }
        }

        public Task ReceiveAsync(ReceiveRequest request, Action<ReadOnlyMemory<byte>> onReceived, CancellationToken cancellationToken) => request.Style switch
        {
            ReceiveStyle.ReceiveAndDelete => ReceiveInLoopsAsync(request, ServiceBusReceiveMode.ReceiveAndDelete, onReceived, cancellationToken),
            ReceiveStyle.PeekLock => ReceiveInLoopsAsync(request, ServiceBusReceiveMode.PeekLock, onReceived, cancellationToken),
            ReceiveStyle.Processor => ProcessAsync(request, onReceived, cancellationToken),
            ReceiveStyle.SessionProcessor => ProcessSessionsAsync(request, onReceived, cancellationToken),
            _ => throw new ArgumentOutOfRangeException(nameof(request)),
        };

        public ValueTask DisposeAsync() => client.DisposeAsync();

        private static ServiceBusMessage ToSdk(LoadMessage message)
        {
            var result = new ServiceBusMessage(message.Body);
            if (message.SessionId is not null)
            {
                result.SessionId = message.SessionId;
            }

            return result;
        }

        private async Task ReceiveInLoopsAsync(
            ReceiveRequest request,
            ServiceBusReceiveMode mode,
            Action<ReadOnlyMemory<byte>> onReceived,
            CancellationToken cancellationToken)
        {
            var options = new ServiceBusReceiverOptions { ReceiveMode = mode };
            await using var receiver = request.Subscription is null
                ? client.CreateReceiver(request.Entity, options)
                : client.CreateReceiver(request.Entity, request.Subscription, options);

            // The first loop to fail stops the others, so that the error is reported at once.
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            await Task.WhenAll(Enumerable.Range(0, request.Concurrency).Select(_ => LoopAsync()));

            async Task LoopAsync()
            {
                try
                {
                    while (!stop.IsCancellationRequested)
                    {
                        var message = await receiver.ReceiveMessageAsync(cancellationToken: stop.Token);
                        if (message is null)
                        {
                            continue;
                        }

                        if (mode == ServiceBusReceiveMode.PeekLock)
                        {
                            await receiver.CompleteMessageAsync(message, stop.Token);
                        }

                        onReceived(message.Body.ToMemory());
                    }
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested)
                {
                }
                catch
                {
                    await stop.CancelAsync();
                    throw;
                }
            }
        }

        private async Task ProcessAsync(ReceiveRequest request, Action<ReadOnlyMemory<byte>> onReceived, CancellationToken cancellationToken)
        {
            var options = new ServiceBusProcessorOptions { MaxConcurrentCalls = request.Concurrency, AutoCompleteMessages = false };
            await using var processor = client.CreateProcessor(request.Entity, options);
            var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            // Completes in the handler, because automatic completion would settle a message after it was counted.
            processor.ProcessMessageAsync += async arguments =>
            {
                await arguments.CompleteMessageAsync(arguments.Message, CancellationToken.None);
                onReceived(arguments.Message.Body.ToMemory());
            };
            processor.ProcessErrorAsync += arguments =>
            {
                failed.TrySetException(arguments.Exception);
                return Task.CompletedTask;
            };

            await processor.StartProcessingAsync(cancellationToken);
            await WaitForEndAsync(failed.Task, cancellationToken);
            await processor.StopProcessingAsync(CancellationToken.None);
        }

        private async Task ProcessSessionsAsync(ReceiveRequest request, Action<ReadOnlyMemory<byte>> onReceived, CancellationToken cancellationToken)
        {
            var options = new ServiceBusSessionProcessorOptions
            {
                MaxConcurrentSessions = request.Concurrency,
                AutoCompleteMessages = false,
                SessionIdleTimeout = SessionIdle,
            };
            await using var processor = client.CreateSessionProcessor(request.Entity, options);
            var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            processor.ProcessMessageAsync += async arguments =>
            {
                await arguments.CompleteMessageAsync(arguments.Message, CancellationToken.None);
                onReceived(arguments.Message.Body.ToMemory());
            };
            processor.ProcessErrorAsync += arguments =>
            {
                failed.TrySetException(arguments.Exception);
                return Task.CompletedTask;
            };

            await processor.StartProcessingAsync(cancellationToken);
            await WaitForEndAsync(failed.Task, cancellationToken);
            await processor.StopProcessingAsync(CancellationToken.None);
        }

        private static async Task WaitForEndAsync(Task failed, CancellationToken cancellationToken)
        {
            try
            {
                await failed.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }
    }
}
