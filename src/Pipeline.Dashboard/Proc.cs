using System.Diagnostics;

namespace Pipeline.Dashboard;

/// <summary>Runs scripts/proc.sh to stop and start the demo's processes (SIGTERM, then a clean start).</summary>
public static class Proc
{
    public static string Root => Environment.GetEnvironmentVariable("TFDP_ROOT")
        ?? Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "../../../../.."));

    public static async Task<string> RunAsync(string action, string name)
    {
        var psi = new ProcessStartInfo("bash", $"\"{Path.Combine(Root, "scripts/proc.sh")}\" {action} {name}")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            WorkingDirectory = Root,
        };
        using var p = Process.Start(psi)!;
        var output = await p.StandardOutput.ReadToEndAsync() + await p.StandardError.ReadToEndAsync();
        await p.WaitForExitAsync();
        return output.Trim();
    }
}
