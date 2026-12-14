using System.Runtime.InteropServices;

namespace Pipeline.Core;

/// <summary>Turns SIGTERM and SIGINT into a cancellation token, so processes stop gracefully.</summary>
public static class Shutdown
{
    // Registrations must stay referenced, or the handlers are removed when they are collected.
    static readonly List<PosixSignalRegistration> Registrations = new();

    public static CancellationTokenSource OnSignals()
    {
        var cts = new CancellationTokenSource();
        foreach (var signal in new[] { PosixSignal.SIGTERM, PosixSignal.SIGINT })
        {
            Registrations.Add(PosixSignalRegistration.Create(signal, ctx =>
            {
                ctx.Cancel = true;
                Console.WriteLine($"{DateTime.Now:HH:mm:ss} received {signal}, shutting down gracefully");
                cts.Cancel();
            }));
        }
        return cts;
    }
}
