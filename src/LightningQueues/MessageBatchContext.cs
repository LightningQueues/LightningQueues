using System;
using System.Threading;
using System.Threading.Tasks;
using LightningQueues.Storage.LMDB;

namespace LightningQueues;

/// <summary>
/// Represents a batch of received messages that can be processed and acknowledged
/// together in a single LMDB write transaction for maximum consumer throughput.
/// </summary>
public sealed class MessageBatchContext
{
    private readonly Queue _queue;
    private readonly string _queueName;
    private Message[] _messages;
    private int _count;
    private byte[]? _storageKeys;
    private int _storageKeyCount;
    private long _readWriteGeneration = -1;
    private bool _committedAll;

    internal bool WasAllCommitted => _committedAll;
    private bool _ackAll;
    private bool[]? _individualAck;

    internal MessageBatchContext(Queue queue, string queueName, Message[] messages, int count)
    {
        _queue = queue;
        _queueName = queueName;
        _messages = messages;
        _count = count;
    }

    internal void Reset(Message[] messages, int count, long readWriteGeneration = -1, byte[]? storageKeys = null, int storageKeyCount = 0)
    {
        _messages = messages;
        _count = count;
        _readWriteGeneration = readWriteGeneration;
        _storageKeys = storageKeys;
        _storageKeyCount = storageKeyCount;
        _ackAll = false;
        _committedAll = false;
        if (_individualAck is not null)
            Array.Clear(_individualAck);
    }

    /// <summary>
    /// Gets the messages in this batch.
    /// </summary>
    public ReadOnlyMemory<Message> Messages => _messages.AsMemory(0, _count);

    /// <summary>
    /// Gets the number of messages in this batch.
    /// </summary>
    public int Count => _count;

    /// <summary>
    /// Marks every message in this batch as successfully received.
    /// </summary>
    public void SuccessfullyReceivedAll()
    {
        _ackAll = true;
    }

    /// <summary>
    /// Marks a specific message in this batch by index as successfully received.
    /// </summary>
    public void SuccessfullyReceived(int index)
    {
        if ((uint)index >= (uint)_count)
            throw new ArgumentOutOfRangeException(nameof(index));
        if (_individualAck is null || _individualAck.Length < _count)
            _individualAck = new bool[_count];
        _individualAck[index] = true;
    }

    /// <summary>
    /// Commits all acknowledgments for this batch in a single storage write transaction.
    /// </summary>
    public void CommitChanges()
    {
        if (_ackAll)
        {
            if (_queue.Store is LmdbMessageStore lmdbStore)
            {
                if (_storageKeys is not null && _storageKeyCount > 0)
                    lmdbStore.DeleteIncomingByStorageKeysFast(_queueName, _storageKeys.AsSpan(0, _storageKeyCount * 16), _storageKeyCount, _readWriteGeneration);
                else if (_readWriteGeneration >= 0)
                    lmdbStore.DeleteIncomingByQueueFast(_queueName, _messages.AsSpan(0, _count), _readWriteGeneration);
                else
                    lmdbStore.DeleteIncomingByQueue(_queueName, _messages.AsSpan(0, _count));
            }
            else
            {
                _queue.Store.DeleteIncomingByQueue(_queueName, _messages.AsSpan(0, _count));
            }
            _committedAll = true;
            return;
        }

        if (_individualAck is null)
            return;

        var allIndividual = _count > 0;
        using var tx = _queue.Store.BeginTransaction();
        for (var i = 0; i < _count; i++)
        {
            if (_individualAck[i])
                _queue.Store.SuccessfullyReceived(tx, _messages[i]);
            else
                allIndividual = false;
        }
        tx.Commit();
        if (allIndividual)
            _committedAll = true;
    }

    /// <summary>
    /// Marks every message in this batch as successfully received and durably commits the removal
    /// asynchronously without blocking a ThreadPool thread during real-disk <c>fsync</c>.
    /// </summary>
    public ValueTask SuccessfullyReceivedAllAsync(CancellationToken cancellationToken = default)
    {
        SuccessfullyReceivedAll();
        return CommitChangesAsync(cancellationToken);
    }

    /// <summary>
    /// Durably commits all pending changes for this batch asynchronously without blocking a ThreadPool
    /// thread during real-disk <c>fsync</c>, coalescing with concurrent LMDB writes on one writer thread.
    /// </summary>
    public ValueTask CommitChangesAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled(cancellationToken);

        if (_ackAll && _storageKeys is not null && _storageKeyCount > 0 && _queue.Store is LmdbMessageStore lmdbStore)
        {
            _committedAll = true;
            return lmdbStore.DeleteIncomingByStorageKeysAsync(
                _queueName,
                _storageKeys.AsSpan(0, _storageKeyCount * 16),
                _storageKeyCount,
                _readWriteGeneration,
                cancellationToken);
        }

        CommitChanges();
        return ValueTask.CompletedTask;
    }
}
