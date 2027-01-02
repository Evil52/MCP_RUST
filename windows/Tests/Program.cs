using MarketplaceSetup;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

internal static class Program
{
    private const string Key = "offline-ozon-test-value";
    private const string Ads = "offline-performance-value";

    private static void Check(bool ok, string description)
    {
        if (!ok) throw new InvalidDataException(description);
    }

    private static void Reject(Action action)
    {
        try { action(); }
        catch (SetupError) { return; }
        throw new InvalidDataException("Expected rejection");
    }

    private const string Seller = "123e4567-e89b-42d3-a456-426614174000";
    private const ulong ReadOnly = 1UL << 30;

    private static string Token(int acc = 3, long exp = 4102444800, string sid = Seller,
        string audience = "self", bool sandbox = false, ulong rights = ReadOnly | 4) =>
        TokenWithPayload(new { acc, exp, sid, @for = audience, t = sandbox, s = rights });

    private static string TokenWithPayload(object payload)
    {
        static string Encode(object obj) => Convert.ToBase64String(JsonSerializer.SerializeToUtf8Bytes(obj))
            .TrimEnd('=').Replace('+', '-').Replace('/', '_');
        return Encode(new { alg = "HS256", typ = "JWT" }) + "." + Encode(payload) + ".YWJjZA";
    }

    private static Profile Both(string[] clients) => new()
    {
        OzonId = "123456", OzonKey = Key, PerformanceId = "example", PerformanceSecret = Ads,
        WbToken = Token(), Finance = true, Clients = clients
    };

    private static void NoSecrets(byte[] bytes)
    {
        foreach (var secret in new[] { Key, Ads, Token(), "123456" })
            Check(bytes.AsSpan().IndexOf(Encoding.UTF8.GetBytes(secret)) < 0, "Plaintext credential");
    }

    private static void CheckClients(Client[] clients, string path)
    {
        foreach (var client in clients)
        {
            bool toml = client.Id == "codex";
            byte[] empty = client.Configure([], path, true);
            Check(client.Configure(empty, path, true).SequenceEqual(empty), "Fresh install " + client.Id);
            byte[] original = Encoding.UTF8.GetBytes(toml
                ? "# keep this\r\n[mcp_servers.other]\r\ncommand = 'existing'\r\n"
                : "\uFEFF{\n\"keep\": 1e4, \"" + client.Container + "\": { // keep this, too\n \"other\": {\"command\":\"existing\"}, }, }");
            byte[] installed = client.Configure(original, path, true);
            var text = Encoding.UTF8.GetString(installed);
            Check(text.Contains("marketplace") && text.Contains("--stdio") && text.Contains("keep this"), client.Id);
            Check(client.Configure(installed, path, true).SequenceEqual(installed), "Idempotent " + client.Id);
            Reject(() => client.Configure(installed, path + ".different", true));
            Reject(() => client.Configure(installed, path + ".different", false));
            Reject(() => client.Configure("{"u8.ToArray(), path, true));
            var removed = Encoding.UTF8.GetString(client.Configure(installed, path, false));
            Check(removed.Contains("existing") && removed.Contains("keep this") && !removed.Contains("marketplace"), "Removal " + client.Id);
            if (!toml)
            {
                Check(removed.StartsWith('\uFEFF') && removed.Contains("1e4"), "BOM and numeric literal");
                using var doc = JsonDocument.Parse(text[1..], new JsonDocumentOptions
                    { AllowTrailingCommas = true, CommentHandling = JsonCommentHandling.Skip });
                var entry = doc.RootElement.GetProperty(client.Container).GetProperty("marketplace");
                Check(entry.GetProperty("command").GetString() == path &&
                      entry.GetProperty("args")[0].GetString() == "--stdio", "Command " + client.Id);
            }
            else Check(removed == Encoding.UTF8.GetString(original), "TOML restoration");
        }
        Reject(() => clients[0].Configure("""{"servers":{},"servers":{}}"""u8.ToArray(), path, true));
        Reject(() => clients[0].Configure("""{"servers":{"marketplace":{"command":"other"}}}"""u8.ToArray(), path, true));
        Reject(() => clients[1].Configure("[mcp_servers.marketplace]\ncommand='other'"u8.ToArray(), path, true));
    }

    private static void CheckRollback(string root)
    {
        string old = Path.Combine(root, "old"), added = Path.Combine(root, "added");
        File.WriteAllText(old, "one");
        using (var files = new FileChanges())
        {
            files.Put(old, "two"u8.ToArray());
            files.Put(added, "three"u8.ToArray());
        }
        Check(File.ReadAllText(old) == "one" && !File.Exists(added), "Restore files");
        using (var files = new FileChanges())
        {
            files.Remove(old);
            files.Commit();
        }
        Check(!File.Exists(old) && !Directory.EnumerateFiles(root, "*.tmp").Any(), "Cleanup");
    }

    private static async Task CheckServer(string dir, string binary)
    {
        Directory.CreateDirectory(dir);
        File.Copy(binary, Path.Combine(dir, Server.Binary));
        File.WriteAllBytes(Path.Combine(dir, ".env"), []);
        using var stream = File.OpenRead(binary);
        string hash = Convert.ToHexString(SHA256.HashData(stream));
        Environment.SetEnvironmentVariable("MCP_HTTP_BIND", "must-not-be-inherited");
        foreach (var profile in new[] {
            new Profile { OzonId = "123456", OzonKey = Key },
            new Profile { WbToken = Token() }, Both([])
        })
        {
            profile.ServerHash = hash;
            NoSecrets(profile.Registry());
            File.WriteAllBytes(Path.Combine(dir, "access.json"), profile.Registry());
            var start = Server.StartInfo(dir, profile);
            Check(start.ArgumentList.Count == 0 && start.Environment["MCP_TRANSPORT"] == "stdio" &&
                  !start.Environment.ContainsKey("MCP_HTTP_BIND"), "Isolated child process");
            Check(start.Environment.ContainsKey("SHOP_WB_TOKEN") == (profile.WbToken.Length > 0) &&
                  start.Environment.ContainsKey("SHOP_OZON_KEY") == (profile.OzonKey.Length > 0), "Per-store selection");
            var tools = await Server.Probe(start);
            foreach (var retired in new[] { "wb_orders", "wb_sales", "ozon_finance_transactions",
                                             "ozon_finance_totals", "ozon_finance_cash_flow" })
                Check(!tools.Contains(retired), $"Retired tool {retired} exposed");
            foreach (var wb in new[] { "wb_order_feed", "wb_promotion_campaign_details", "wb_promotion_stats" })
                Check(tools.Contains(wb) == (profile.WbToken.Length > 0), $"Wrong WB selection for {wb}");
            foreach (var finance in new[] { "ozon_finance_balance", "ozon_finance_accrual_by_day",
                                            "ozon_finance_accrual_postings", "ozon_finance_accrual_types" })
                Check(tools.Contains(finance) == profile.Finance, $"Wrong finance selection for {finance}");
            Console.WriteLine($"{profile.Groups()} => {tools.Count} MCP tools");
            profile.ServerHash = "changed";
            Reject(() => Server.StartInfo(dir, profile));
        }
    }

    private static async Task CheckInstaller(string root, Client[] clients, string binary, string installer)
    {
        var dir = Path.Combine(root, "Программа MCP");
        var app = new Installation(dir, clients);
        using var server = File.OpenRead(binary);
        var profile = Both(clients.Select(c => c.Id).ToArray());
        await app.Install(profile, installer, server);
        Check(app.Existing()?.WbToken == Token(), "DPAPI roundtrip");
        foreach (var client in clients) NoSecrets(File.ReadAllBytes(client.FileName));
        NoSecrets(File.ReadAllBytes(Path.Combine(dir, Server.Settings)));
        server.Position = 0;
        await app.Install(new Profile { WbToken = Token(), Clients = ["vscode"] }, installer, server);
        Check(app.Existing()?.OzonKey == "", "Store deselection");
        Check(!File.ReadAllText(clients[1].FileName).Contains("marketplace"), "Client deselection");
        app.Remove();
        Check(!Directory.EnumerateFiles(dir).Any(), "Remove payload and keys");
        Check(!File.ReadAllText(clients[0].FileName).Contains("marketplace"), "Remove MCP entry");
        Console.WriteLine("DPAPI, installed launcher, upgrade and removal passed");
    }

    public static async Task Main(string[] args)
    {
        var root = Directory.CreateTempSubdirectory("Магазин MCP ").FullName;
        try
        {
            var clients = Client.ForUser(root, Path.Combine(root, "AppData"), Path.Combine(root, "Custom Codex"));
            Reject(() => new Profile().Validate());
            Reject(() => new Profile { OzonId = "x", OzonKey = Key }.Validate());
            Reject(() => new Profile { WbToken = Token(1) }.Validate());
            Reject(() => new Profile { WbToken = Token(exp: 1) }.Validate());
            Reject(() => new Profile { WbToken = Token(rights: 4) }.Validate());
            Reject(() => new Profile { WbToken = Token(sandbox: true) }.Validate());
            Reject(() => new Profile { WbToken = Token(audience: "service") }.Validate());
            Reject(() => new Profile { WbToken = Token(sid: Guid.Empty.ToString()) }.Validate());
            Reject(() => new Profile { WbToken = Token(sid: Seller.ToUpperInvariant()) }.Validate());
            Reject(() => new Profile { WbToken = TokenWithPayload(new {
                acc = 3, exp = 4102444800, sid = Seller
            }) }.Validate());
            Reject(() => new Profile { WbToken = TokenWithPayload(new {
                acc = 3, sid = Seller, @for = "self", t = false, s = ReadOnly
            }) }.Validate());
            Reject(() => new Profile { WbToken = Token(), PerformanceId = "x" }.Validate());
            CheckClients(clients, Path.Combine(root, "Клиент MCP", Server.Launcher));
            CheckRollback(root);
            Console.WriteLine("Profile validation, client configs and rollback passed");
            await CheckServer(Path.Combine(root, "Server"), Path.GetFullPath(args[0]));
            if (OperatingSystem.IsWindows())
                await CheckInstaller(root, clients, Path.GetFullPath(args[0]), Path.GetFullPath(args[1]));
        }
        finally { Directory.Delete(root, true); }
    }
}
