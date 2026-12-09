using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace LightningQueues.Tests;

/// <summary>
/// Deterministic virtual clock for testing <see cref="TimeProvider"/>-based scheduling and retry backoff
/// without wall-clock sleeps or OS timer jitter.
/// </summary>
public sealed class ManualTimeProvider : TimeProvider
{
    private readonly Lock _lock = new();
    private readonly List<ManualTimer> _timers = [];
    private DateTimeOffset _utcNow;
    private TaskCompletionSource? _timerRegisteredSignal;

    public ManualTimeProvider(DateTimeOffset? startTime = null)
    {
        _utcNow = startTime ?? new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    }

    public override TimeZoneInfo LocalTimeZone => TimeZoneInfo.Utc;

    public override DateTimeOffset GetUtcNow()
    {
        lock (_lock)
            return _utcNow;
    }

    public override long GetTimestamp()
    {
        lock (_lock)
            return _utcNow.UtcTicks;
    }

    public override long TimestampFrequency => TimeSpan.TicksPerSecond;

    public int ActiveTimerCount
    {
        get
        {
            lock (_lock)
            {
                var count = 0;
                for (var i = 0; i < _timers.Count; i++)
                {
                    if (_timers[i].IsArmed)
                        count++;
                }
                return count;
            }
        }
    }

    /// <summary>
    /// Waits until at least <paramref name="expectedCount"/> armed timers are registered.
    /// Eliminates race conditions between async loops registering a <see cref="Task.Delay"/> and <see cref="Advance"/>.
    /// </summary>
    public async Task WaitForTimersAsync(int expectedCount = 1, TimeSpan? timeout = null, CancellationToken cancellationToken = default)
    {
        var effectiveTimeout = timeout ?? TimeSpan.FromSeconds(5);
        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(effectiveTimeout);

        while (true)
        {
            Task waitTask;
            lock (_lock)
            {
                var armed = 0;
                for (var i = 0; i < _timers.Count; i++)
                {
                    if (_timers[i].IsArmed)
                        armed++;
                }
                if (armed >= expectedCount)
                    return;

                _timerRegisteredSignal ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                waitTask = _timerRegisteredSignal.Task;
            }

            await waitTask.WaitAsync(timeoutCts.Token).ConfigureAwait(false);
        }
    }

    public void Advance(TimeSpan delta)
    {
        if (delta < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(delta), "Cannot advance time backwards.");

        List<(TimerCallback Callback, object? State)>? dueCallbacks = null;
        lock (_lock)
        {
            _utcNow += delta;
            for (var i = _timers.Count - 1; i >= 0; i--)
            {
                var timer = _timers[i];
                if (timer.IsDisposed)
                {
                    _timers.RemoveAt(i);
                    continue;
                }

                if (timer.IsArmed && timer.DueAt <= _utcNow)
                {
                    dueCallbacks ??= [];
                    dueCallbacks.Add((timer.Callback, timer.State));

                    if (timer.Period == Timeout.InfiniteTimeSpan || timer.Period <= TimeSpan.Zero)
                    {
                        timer.Disarm();
                    }
                    else
                    {
                        timer.DueAt = _utcNow + timer.Period;
                    }
                }
            }
        }

        if (dueCallbacks is not null)
        {
            for (var i = 0; i < dueCallbacks.Count; i++)
                dueCallbacks[i].Callback(dueCallbacks[i].State);
        }
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new ManualTimer(this, callback, state);
        lock (_lock)
        {
            _timers.Add(timer);
        }
        timer.Change(dueTime, period);
        return timer;
    }

    private void SignalTimerRegisteredLocked()
    {
        var signal = _timerRegisteredSignal;
        _timerRegisteredSignal = null;
        signal?.TrySetResult();
    }

    private sealed class ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state) : ITimer
    {
        public TimerCallback Callback { get; } = callback;
        public object? State { get; } = state;
        public DateTimeOffset DueAt { get; set; }
        public TimeSpan Period { get; private set; } = Timeout.InfiniteTimeSpan;
        public bool IsArmed { get; private set; }
        public bool IsDisposed { get; private set; }

        public void Disarm() => IsArmed = false;

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            var fireImmediately = false;
            lock (owner._lock)
            {
                if (IsDisposed)
                    return false;

                Period = period;
                if (dueTime == Timeout.InfiniteTimeSpan)
                {
                    IsArmed = false;
                }
                else if (dueTime <= TimeSpan.Zero)
                {
                    fireImmediately = true;
                    if (period != Timeout.InfiniteTimeSpan && period > TimeSpan.Zero)
                    {
                        DueAt = owner._utcNow + period;
                        IsArmed = true;
                    }
                    else
                    {
                        IsArmed = false;
                    }
                }
                else
                {
                    DueAt = owner._utcNow + dueTime;
                    IsArmed = true;
                    owner.SignalTimerRegisteredLocked();
                }
            }

            if (fireImmediately)
                ThreadPool.UnsafeQueueUserWorkItem(static t => t.Callback(t.State), this, preferLocal: false);

            return true;
        }

        public void Dispose()
        {
            lock (owner._lock)
            {
                IsDisposed = true;
                IsArmed = false;
                owner._timers.Remove(this);
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
