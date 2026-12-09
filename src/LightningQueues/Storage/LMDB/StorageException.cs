using System;
using LightningDB;

namespace LightningQueues.Storage.LMDB;

public class StorageException(string message, MDBResultCode resultCode) : Exception(message)
{
    public MDBResultCode ResultCode { get; } = resultCode;
}
