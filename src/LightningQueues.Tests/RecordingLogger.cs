using System;
using System.Collections.Generic;
using System.IO;
using Microsoft.Extensions.Logging;

namespace LightningQueues.Logging;

public class RecordingLogger(TextWriter? console = null, LogLevel logLevel = LogLevel.Debug) : ILogger
{
    private readonly List<string> _debug = [];
    private readonly List<string> _error = [];
    private readonly List<string> _info = [];

    public IEnumerable<string> DebugMessages => _debug;
    public IEnumerable<string> InfoMessages => _info;
    public IEnumerable<string> ErrorMessages => _error;

    public void Log<TState>(LogLevel level, EventId eventId, TState state, Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        var list = level switch
        {
            LogLevel.Trace or LogLevel.Debug => _debug,
            LogLevel.Information => _info,
            LogLevel.Warning or LogLevel.Error or LogLevel.Critical => _error,
            _ => null // LogLevel.None - ignore
        };
        if (list is null)
            return;
        var message = formatter(state, exception);
        list.Add(message);
        console?.WriteLine(message + exception);
    }

    public bool IsEnabled(LogLevel level) => level switch
    {
        LogLevel.Debug when logLevel == LogLevel.Debug => true,
        LogLevel.Information when logLevel is LogLevel.Debug or LogLevel.Information => true,
        LogLevel.Error when logLevel is LogLevel.Debug or LogLevel.Information or LogLevel.Error => true,
        _ => false
    };

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
}
