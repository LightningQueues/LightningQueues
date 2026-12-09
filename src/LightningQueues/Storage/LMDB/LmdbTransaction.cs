using System;
using System.Threading;
using LightningDB;

namespace LightningQueues.Storage.LMDB;

public class LmdbTransaction : IDisposable
{
    private readonly ReaderWriterLockSlim? _rwLock;
    private readonly Lock? _writeLock;

    public LmdbTransaction(LightningTransaction tx, ReaderWriterLockSlim transactionLock)
    {
        Transaction = tx;
        _rwLock = transactionLock;
    }

    internal LmdbTransaction(LightningTransaction tx, Lock writeLock)
    {
        Transaction = tx;
        _writeLock = writeLock;
    }

    public LightningTransaction Transaction { get; }

    public void Commit()
    {
        if (!Transaction.Environment.IsOpened)
            return;
        Transaction.Commit().ThrowOnError();
    }

    public void Dispose()
    {
        GC.SuppressFinalize(this);
        try
        {
            Transaction.Dispose();
        }
        finally
        {
            if (_writeLock is not null)
                _writeLock.Exit();
            else
                _rwLock?.ExitWriteLock();
        }
    }
}
