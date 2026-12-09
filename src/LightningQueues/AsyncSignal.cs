using System;
using System.Threading;
using System.Threading.Tasks;

namespace LightningQueues;

/// <summary>
/// Lightweight, lock-free async auto-reset signal with zero allocations on the hot signaling path.
/// </summary>
internal sealed class AsyncSignal
{
    private static readonly TaskCompletionSource SignaledSentinel = CreateSignaled();
    private TaskCompletionSource? _state;

    private static TaskCompletionSource CreateSignaled()
    {
        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        tcs.SetResult();
        return tcs;
    }

    /// <summary>
    /// Signals waiting consumers. Zero allocations when already signaled.
    /// </summary>
    public void Signal()
    {
        var current = Volatile.Read(ref _state);
        if (ReferenceEquals(current, SignaledSentinel))
            return;

        var prev = Interlocked.Exchange(ref _state, SignaledSentinel);
        if (prev is not null && !ReferenceEquals(prev, SignaledSentinel))
        {
            prev.TrySetResult();
        }
    }

    /// <summary>
    /// Clears a pending signal prior to scanning the underlying data source.
    /// Must be called before checking for work so concurrent signals are never lost.
    /// </summary>
    public void Reset()
    {
        Interlocked.CompareExchange(ref _state, null, SignaledSentinel);
    }

    /// <summary>
    /// Atomically consumes a pending signal if present, returning true if signaled.
    /// </summary>
    public bool TryConsumeSignal()
        => ReferenceEquals(Interlocked.CompareExchange(ref _state, null, SignaledSentinel), SignaledSentinel);

    /// <summary>
    /// Waits until signaled, the timeout elapses, or cancellation is requested.
    /// Returns true if woken by a signal, false if timed out.
    /// </summary>
    public async ValueTask<bool> WaitAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (ReferenceEquals(Interlocked.CompareExchange(ref _state, null, SignaledSentinel), SignaledSentinel))
            return true;

        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var prev = Interlocked.CompareExchange(ref _state, tcs, null);
        if (ReferenceEquals(prev, SignaledSentinel))
        {
            Interlocked.CompareExchange(ref _state, null, SignaledSentinel);
            return true;
        }

        var waitTask = prev is not null ? prev.Task : tcs.Task;
        try
        {
            await waitTask.WaitAsync(timeout, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (TimeoutException)
        {
            Interlocked.CompareExchange(ref _state, null, tcs);
            return false;
        }
    }
}
