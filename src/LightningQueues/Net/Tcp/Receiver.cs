using System;
using System.Collections.Concurrent;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace LightningQueues.Net.Tcp;

public class Receiver : IDisposable
{
    private readonly TcpListener _listener;
    private readonly IReceivingProtocol _protocol;
    private readonly ILogger _logger;
    private readonly int _maxConcurrentConnections;
    private bool _disposed;

    public Receiver(IPEndPoint endpoint, IReceivingProtocol protocol, ILogger logger, int maxConcurrentConnections = 128)
    {
        Endpoint = endpoint;
        _protocol = protocol;
        _logger = logger;
        _maxConcurrentConnections = maxConcurrentConnections;
        _listener = new TcpListener(Endpoint);
        _listener.Server.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
    }

    public IPEndPoint Endpoint { get; }

    public ValueTask StartReceivingAsync(ChannelWriter<Message> receivedChannel, CancellationToken cancellationToken = default)
    {
        return StartReceivingCoreAsync(receivedChannel, onQueueReceived: null, cancellationToken);
    }

    public ValueTask StartReceivingAsync(Action<string> onQueueReceived, CancellationToken cancellationToken = default)
    {
        return StartReceivingCoreAsync(receivedChannel: null, onQueueReceived, cancellationToken);
    }

    private async ValueTask StartReceivingCoreAsync(
        ChannelWriter<Message>? receivedChannel,
        Action<string>? onQueueReceived,
        CancellationToken cancellationToken)
    {
        _listener.Start();
        var activeConnections = new ConcurrentDictionary<Task, byte>();
        using var connectionSlots = new SemaphoreSlim(_maxConcurrentConnections, _maxConcurrentConnections);

        try
        {
            while (!cancellationToken.IsCancellationRequested && !_disposed)
            {
                Socket socket;
                try
                {
                    await connectionSlots.WaitAsync(cancellationToken).ConfigureAwait(false);
                    try
                    {
                        socket = await _listener.AcceptSocketAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch
                    {
                        connectionSlots.Release();
                        throw;
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (ObjectDisposedException) when (_disposed || cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (SocketException) when (_disposed || cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex)
                {
                    _logger.ReceiverAcceptError(ex);
                    continue;
                }

                // Disable Nagle's algorithm for low-latency acks and batch framing
                try
                {
                    socket.NoDelay = true;
                }
                catch
                {
                    // Ignore if socket already closed
                }

                var connectionTask = HandleConnectionAsync(socket, receivedChannel, onQueueReceived, connectionSlots, cancellationToken);
                activeConnections.TryAdd(connectionTask, 0);
                _ = connectionTask.ContinueWith(
                    static (t, state) => ((ConcurrentDictionary<Task, byte>)state!).TryRemove(t, out _),
                    activeConnections,
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }
        }
        finally
        {
            try
            {
                _listener.Stop();
            }
            catch
            {
                // Ignore stop errors during teardown
            }

            if (!activeConnections.IsEmpty)
            {
                try
                {
                    await Task.WhenAll(activeConnections.Keys)
                        .WaitAsync(TimeSpan.FromSeconds(2))
                        .ConfigureAwait(false);
                }
                catch
                {
                    // Expected during shutdown cancellation or timeout
                }
            }
        }
    }

    private async Task HandleConnectionAsync(
        Socket socket,
        ChannelWriter<Message>? receivedChannel,
        Action<string>? onQueueReceived,
        SemaphoreSlim connectionSlots,
        CancellationToken cancellationToken)
    {
        EndPoint? remoteEndPoint = null;
        try
        {
            remoteEndPoint = socket.RemoteEndPoint;
            using (socket)
            await using (var stream = new NetworkStream(socket, ownsSocket: false))
            {
                await _protocol.ReceiveConnectionAsync(stream, receivedChannel, onQueueReceived, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Expected during shutdown - don't log
        }
        catch (IOException) when (cancellationToken.IsCancellationRequested || _disposed)
        {
            // Expected during shutdown
        }
        catch (SocketException) when (cancellationToken.IsCancellationRequested || _disposed)
        {
            // Expected during shutdown
        }
        catch (Exception ex)
        {
            _logger.ReceiverErrorReadingMessages(remoteEndPoint!, ex);
        }
        finally
        {
            connectionSlots.Release();
        }
    }

    public void Dispose()
    {
        if (_disposed)
            return;

        _disposed = true;
        _logger.ReceiverDisposing();

        try
        {
            if (_listener.Server.IsBound)
                _listener.Stop();
        }
        catch (Exception ex)
        {
            _logger.ReceiverDisposalError(ex);
        }

        GC.SuppressFinalize(this);
    }
}
