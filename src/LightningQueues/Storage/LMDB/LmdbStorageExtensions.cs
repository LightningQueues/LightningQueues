using System;
using LightningDB;

namespace LightningQueues.Storage.LMDB;

public static class LmdbStorageExtensions
{
    extension(QueueConfiguration configuration)
    {
        public QueueConfiguration StoreWithLmdb(string path, EnvironmentConfiguration config)
            => configuration.StoreWithLmdb(() => new LightningEnvironment(path, config), null);

        public QueueConfiguration StoreWithLmdb(string path, EnvironmentConfiguration config,
            LmdbStorageOptions? storageOptions)
            => configuration.StoreWithLmdb(() => new LightningEnvironment(path, config), storageOptions);

        public QueueConfiguration StoreWithLmdb(Func<LightningEnvironment> environment)
            => configuration.StoreWithLmdb(environment, null);

        public QueueConfiguration StoreWithLmdb(Func<LightningEnvironment> environment,
            LmdbStorageOptions? storageOptions)
            => configuration.StoreMessagesWith(() => new LmdbMessageStore(
                environment(),
                configuration.Serializer ?? throw new InvalidOperationException(
                    "Serializer must be configured before storage. Call SerializeWith() first."),
                storageOptions));
    }
}
