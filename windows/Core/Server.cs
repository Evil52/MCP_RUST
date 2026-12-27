using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace MarketplaceSetup;

internal static class Server
{
    public const string Binary = "mcp-ozon.exe";
    public const string Settings = "profile.dpapi";
    public const string Launcher = "MarketplaceMCP.exe";

    public static ProcessStartInfo Piped(string exe) => new(exe)
    {
        UseShellExecute = false, CreateNoWindow = true,
        StandardInputEncoding = new UTF8Encoding(false), StandardOutputEncoding = Encoding.UTF8,
        RedirectStandardInput = true, RedirectStandardOutput = true, RedirectStandardError = true,
        WorkingDirectory = Path.GetDirectoryName(exe)!
    };

    public static ProcessStartInfo StartInfo(string dir, Profile p)
    {
        p.Validate();
        var exe = Path.Combine(dir, Binary);
        using var binary = File.OpenRead(exe);
        if (Convert.ToHexString(SHA256.HashData(binary)) != p.ServerHash)
            throw new SetupError("Файл MCP изменился. Повторите установку из проверенного установщика.");
        var registry = Path.Combine(dir, "access.json");
        if (!File.ReadAllBytes(registry).AsSpan().SequenceEqual(p.Registry()) ||
            new FileInfo(Path.Combine(dir, ".env")).Length != 0)
            throw new SetupError("Настройки сервера изменились. Повторите настройку.");
        var start = Piped(exe);
        var env = start.Environment;
        env.Clear();
        foreach (var name in new[] { "SystemRoot", "SystemDrive", "WINDIR", "TEMP", "TMP", "USERPROFILE",
                                     "APPDATA", "LOCALAPPDATA", "ProgramData" })
            if (Environment.GetEnvironmentVariable(name) is string value) env[name] = value;
        if (OperatingSystem.IsWindows()) env["PATH"] = Environment.SystemDirectory;
        env["MCP_DATA_MODE"] = "live_analytics";
        env["MCP_AUTH_MODE"] = "dev";
        env["MCP_ACTOR_ID"] = "seller";
        env["MCP_ACCESS_CONFIG"] = registry;
        env["MCP_TRANSPORT"] = "stdio";
        env["MCP_TOOL_GROUPS"] = p.Groups();
        if (p.OzonKey.Length > 0)
        {
            env["SHOP_OZON_ID"] = p.OzonId;
            env["SHOP_OZON_KEY"] = p.OzonKey;
        }
        if (p.PerformanceId.Length > 0)
        {
            env["SHOP_ADS_ID"] = p.PerformanceId;
            env["SHOP_ADS_SECRET"] = p.PerformanceSecret;
        }
        if (p.WbToken.Length > 0) env["SHOP_WB_TOKEN"] = p.WbToken;
        return start;
    }

    // Forward binary streams; never transcode UTF-8 via the Windows console code page.
    private static async Task Forward(Stream source, Stream destination)
    {
        byte[] buffer = new byte[16384];
        while (await source.ReadAsync(buffer) is int count && count != 0)
        {
            await destination.WriteAsync(buffer.AsMemory(0, count));
            await destination.FlushAsync();
        }
    }

    public static async Task<int> Serve(string dir)
    {
        var profile = Profile.Load(Path.Combine(dir, Settings));
        using var child = Process.Start(StartInfo(dir, profile)) ?? throw new IOException();
        try
        {
            var input = Task.Run(async () => {
                try { await Forward(Console.OpenStandardInput(), child.StandardInput.BaseStream); }
                finally { child.StandardInput.Close(); }
            });
            var output = Forward(child.StandardOutput.BaseStream, Console.OpenStandardOutput());
            var errors = Forward(child.StandardError.BaseStream, Console.OpenStandardError());
            var exit = child.WaitForExitAsync();
            var first = await Task.WhenAny(input, output, errors, exit);
            await first;
            if (first == input) await exit.WaitAsync(TimeSpan.FromSeconds(5));
            await Task.WhenAll(output, errors, exit);
            return child.ExitCode;
        }
        finally { if (!child.HasExited) child.Kill(true); }
    }

    // Local, offline protocol test. No tool that contacts a marketplace is called.
    public static async Task<IReadOnlySet<string>> Probe(ProcessStartInfo start)
    {
        using var child = Process.Start(start) ?? throw new IOException();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var cancel = deadline.Token;
        try
        {
            var drain = child.StandardError.BaseStream.CopyToAsync(Stream.Null, cancel);
            async Task<JsonElement> Request(string method, int id, object args)
            {
                string message = JsonSerializer.Serialize(new { jsonrpc = "2.0", method, id, @params = args });
                await child.StandardInput.WriteLineAsync(message.AsMemory(), cancel);
                while (true)
                {
                    var line = await child.StandardOutput.ReadLineAsync(cancel) ?? throw new EndOfStreamException();
                    using var response = JsonDocument.Parse(line);
                    if (response.RootElement.TryGetProperty("id", out var reply) && reply.GetInt32() == id)
                        return response.RootElement.GetProperty("result").Clone();
                }
            }
            await Request("initialize", 1, new {
                protocolVersion = "2025-03-26", capabilities = new { },
                clientInfo = new { name = "marketplace-setup", version = "1.0" }
            });
            await child.StandardInput.WriteLineAsync("""{"jsonrpc":"2.0","method":"notifications/initialized"}""");
            var list = await Request("tools/list", 2, new { });
            var tools = new HashSet<string>(StringComparer.Ordinal);
            foreach (var tool in list.GetProperty("tools").EnumerateArray())
            {
                var name = tool.GetProperty("name").GetString();
                if (string.IsNullOrWhiteSpace(name) || !tools.Add(name)) throw new InvalidDataException();
            }
            if (tools.Count == 0) throw new InvalidDataException();
            child.StandardInput.Close();
            await child.WaitForExitAsync(cancel);
            await drain;
            if (child.ExitCode != 0) throw new InvalidDataException();
            return tools;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new SetupError("Сервер не прошёл локальную проверку MCP. Закройте клиенты, проверьте тип ключей и повторите установку.");
        }
        finally { if (!child.HasExited) child.Kill(true); }
    }
}
