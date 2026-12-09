using System;
using System.IO;
using System.Threading.Tasks;

namespace LightningQueues.Net.Security;

public class NoSecurity : IStreamSecurity
{
    public static NoSecurity Instance { get; } = new();

    public ValueTask<Stream> Apply(Uri endpoint, Stream stream) => new(stream);
}