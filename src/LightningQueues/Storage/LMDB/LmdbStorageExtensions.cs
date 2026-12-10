using System;
using LightningDB;

namespace LightningQueues.Storage.LMDB;

public static class LmdbStorageExtensions
{
    extension(QueueConfiguration configuration)
    {
        /// <summary>
        /// Configures LMDB storage at <paramref name="path"/> without requiring callers to reference
        /// <see cref="LightningDB.EnvironmentConfiguration"/> directly.
        /// Defaults to 256 MB map size, 16 max databases, and <see cref="DurabilityMode.StrictAcid"/>.
        /// </summary>
        public QueueConfiguration StoreWithLmdb(
            string path,
            long mapSizeBytes = 1024L * 1024 * 256,
            int maxDatabases = 16,
            DurabilityMode durability = DurabilityMode.StrictAcid)
            => configuration.StoreWithLmdb(
                () => new LightningEnvironment(path, new EnvironmentConfiguration
                {
                    MapSize = mapSizeBytes,
                    MaxDatabases = maxDatabases
                }),
                LmdbStorageOptions.FromDurability(durability));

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
