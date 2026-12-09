using System;
using System.Buffers;
using System.IO;
using System.IO.Pipelines;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace LightningQueues.Net.Protocol;

public abstract class ProtocolBase(ILogger logger)
{
    protected readonly ILogger Logger = logger;
    protected async ValueTask ReceiveIntoBuffer(PipeWriter writer, Stream stream, CancellationToken cancellationToken)
    {
        const int minimumBufferSize = 512;

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var memory = writer.GetMemory(minimumBufferSize);
                var bytesRead = await stream.ReadAsync(memory, cancellationToken).ConfigureAwait(false);
                if (bytesRead == 0)
                {
                    break;
                }

                writer.Advance(bytesRead);

                var result = await writer.FlushAsync(cancellationToken);

                if (result.IsCompleted)
                {
                    break;
                }
            }

            await writer.CompleteAsync().ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Expected during shutdown - don't log or rethrow
        }
        catch (Exception ex)
        {
            Logger.ProtocolStreamError(ex);
            throw;
        }
    }

    protected static bool SequenceEqual(ref ReadOnlySequence<byte> sequence, ReadOnlySpan<byte> target)
    {
        if (sequence.Length < target.Length)
            return false;

        if (sequence.FirstSpan.Length >= target.Length)
            return sequence.FirstSpan[..target.Length].SequenceEqual(target);

        Span<byte> sequenceSpan = stackalloc byte[target.Length];
        sequence.Slice(0, target.Length).CopyTo(sequenceSpan);
        return target.SequenceEqual(sequenceSpan);
    }
}