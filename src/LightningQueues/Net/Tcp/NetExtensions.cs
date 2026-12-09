using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace LightningQueues.Net.Tcp;

public static class NetExtensions
{
    extension<T>(ChannelReader<T> channelReader)
    {
        public async ValueTask<List<T>> ReadBatchAsync(
            int batchSize, TimeSpan timeout, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(channelReader);
            ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
            ArgumentOutOfRangeException.ThrowIfLessThan(timeout, TimeSpan.Zero);

            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            linked.CancelAfter(timeout);
            List<T> buffer = [with(batchSize)];
            while (true)
            {
                var token = buffer.Count == 0 ? cancellationToken : linked.Token;
                T item;
                try
                {
                    item = await channelReader.ReadAsync(token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    break; // The cancellation was induced by timeout (ignore it)
                }
                catch (ChannelClosedException)
                {
                    break; // We are already persistent, will recover on the next start
                }
                buffer.Add(item);
                if (buffer.Count >= batchSize) break;
            }
            return buffer;
        }
    }
}
