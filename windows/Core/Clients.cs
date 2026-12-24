using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Tomlyn;
using Tomlyn.Model;

namespace MarketplaceSetup;

internal sealed record Client(string Id, string Name, string FileName, string Container = "mcpServers",
                              bool Typed = false)
{
    internal const string Server = "marketplace";

    public static Client[] ForUser(string home, string roaming, string? codexHome = null)
    {
        if (string.IsNullOrWhiteSpace(codexHome)) codexHome = Path.Combine(home, ".codex");
        return [
            new("vscode", "VS Code", Path.Combine(roaming, "Code", "User", "mcp.json"), "servers", true),
            new("codex", "Codex", Path.Combine(codexHome, "config.toml"), "mcp_servers"),
            new("claude", "Claude Code", Path.Combine(home, ".claude.json"), Typed: true),
            new("desktop", "Claude Desktop", Path.Combine(roaming, "Claude", "claude_desktop_config.json")),
            new("kimi", "Kimi Code CLI", Path.Combine(home, ".kimi", "mcp.json")),
            new("agy", "Antigravity", Path.Combine(home, ".gemini", "config", "mcp_config.json")),
            new("insiders", "VS Code Insiders", Path.Combine(roaming, "Code - Insiders", "User", "mcp.json"), "servers", true)
        ];
    }

    private static readonly UTF8Encoding Utf8 = new(false, true);

    // Keep unrelated settings, comments, number literals and the original BOM byte-for-byte.
    public byte[] Configure(byte[] original, string command, bool add)
    {
        try
        {
            if (!Path.IsPathFullyQualified(FileName)) throw new InvalidDataException();
            bool bom = original.AsSpan().StartsWith(Encoding.UTF8.Preamble);
            string text = Utf8.GetString(original.AsSpan(bom ? 3 : 0));
            string result = Id == "codex" ? TomlConfig(text, command, add) : JsonConfig(text, command, add);
            return result == text ? original : Utf8.GetBytes((bom ? "\uFEFF" : "") + result);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Parser errors may contain other clients' secrets. Never echo their text.
            throw new SetupError($"Проверьте конфигурацию {Name}. Файл повреждён или имя «{Server}» уже занято.\n{FileName}");
        }
    }

    private static string TomlConfig(string text, string command, bool add)
    {
        var table = TomlSerializer.Deserialize<TomlTable>(text);
        bool exists = table != null && table.TryGetValue("mcp_servers", out var obj)
            && obj is TomlTable servers && servers.ContainsKey(Server);
        string nl = text.Contains("\r\n", StringComparison.Ordinal) ? "\r\n" : "\n";
        string block = string.Join(nl, "", "# Marketplace MCP (managed)", "[mcp_servers.marketplace]",
            $"command = {JsonSerializer.Serialize(command)}", "args = [\"--stdio\"]", "# End Marketplace MCP", "");
        int pos = text.IndexOf(block, StringComparison.Ordinal);
        if (exists && pos == -1) throw new InvalidDataException();
        if (exists == add) return text;
        string result = add ? text + block : text.Remove(pos, block.Length);
        var check = TomlSerializer.Deserialize<TomlTable>(result);
        bool present = check != null && check.TryGetValue("mcp_servers", out var target)
            && target is TomlTable edited && edited.ContainsKey(Server);
        if (present != add) throw new InvalidDataException();
        return result;
    }

    private static JsonDocument Read(string text) => JsonDocument.Parse(text, new JsonDocumentOptions
    {
        AllowTrailingCommas = true, CommentHandling = JsonCommentHandling.Skip, AllowDuplicateProperties = false
    });

    private static int Separator(byte[] source, int from, int to)
    {
        // The document has already been validated. Ignore commas inside JSONC comments.
        for (int i = from; i < to; i++)
        {
            if (source[i] == ',') return i;
            if (source[i] != '/') continue;
            if (source[++i] == '/')
                while (i < to && source[i] != '\n' && source[i] != '\r') i++;
            else
            {
                while (i + 1 < to && !(source[i] == '*' && source[i + 1] == '/')) i++;
                i++;
            }
        }
        return -1;
    }

    private string JsonConfig(string text, string command, bool add)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            if (!add) return text;
            text = "{}";
        }
        using var doc = Read(text);
        var root = doc.RootElement;
        var entry = new JsonObject { ["command"] = command, ["args"] = new JsonArray("--stdio") };
        if (Typed) entry["type"] = "stdio";
        bool hasContainer = root.TryGetProperty(Container, out var servers);
        if (hasContainer && servers.TryGetProperty(Server, out var current))
        {
            if (!JsonNode.DeepEquals(JsonNode.Parse(current.GetRawText(), documentOptions: new JsonDocumentOptions
                { AllowTrailingCommas = true, CommentHandling = JsonCommentHandling.Skip }), entry))
                throw new InvalidDataException();
            if (add) return text;
        }
        else if (!add) return text;

        byte[] source = Utf8.GetBytes(text);
        var reader = new Utf8JsonReader(source, new JsonReaderOptions
            { AllowTrailingCommas = true, CommentHandling = JsonCommentHandling.Skip });
        reader.Read();
        if (hasContainer)
        {
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                bool found = reader.ValueTextEquals(Container);
                reader.Read();
                if (found) break;
                reader.Skip();
            }
        }
        int start = (int)reader.BytesConsumed;
        string result;
        if (add)
        {
            bool nonempty = (hasContainer ? servers : root).EnumerateObject().Any();
            string pair = $"\"{Server}\": {entry.ToJsonString()}";
            if (!hasContainer) pair = $"\"{Container}\": {{ {pair} }}";
            string nl = text.Contains("\r\n", StringComparison.Ordinal) ? "\r\n" : "\n";
            result = text.Insert(Utf8.GetCharCount(source.AsSpan(0, start)),
                nl + "  " + pair + (nonempty ? "," : "") + nl);
        }
        else
        {
            int previous = start;
            int first = -1, last = -1;
            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                int name = (int)reader.TokenStartIndex;
                bool found = reader.ValueTextEquals(Server);
                reader.Read();
                reader.Skip();
                int end = (int)reader.BytesConsumed;
                if (found)
                {
                    first = name;
                    last = end;
                    reader.Read();
                    int comma = Separator(source, end, (int)reader.TokenStartIndex);
                    if (comma < 0 && previous != start) comma = Separator(source, previous, first);
                    if (comma >= 0)
                    {
                        // Only remove the delimiter. Retain adjacent comments and whitespace.
                        source[comma] = (byte)' ';
                    }
                    break;
                }
                previous = end;
            }
            if (first < 0) throw new InvalidDataException();
            result = Utf8.GetString(source.AsSpan(0, first)) + Utf8.GetString(source.AsSpan(last));
        }
        using var verified = Read(result);
        if (verified.RootElement.GetProperty(Container).TryGetProperty(Server, out _) != add)
            throw new InvalidDataException();
        return result;
    }
}

internal sealed class SetupError(string message) : Exception(message);
