using System.Security.Cryptography;
using System.Text.Json;

namespace MarketplaceSetup;

// Do not use records for credentials. Their generated ToString prints every field.
internal sealed class Profile
{
    public string OzonId { get; init; } = "";
    public string OzonKey { get; init; } = "";
    public string PerformanceId { get; init; } = "";
    public string PerformanceSecret { get; init; } = "";
    public string WbToken { get; init; } = "";
    public bool Finance { get; init; }
    public string[] Clients { get; init; } = [];
    public string ServerHash { get; set; } = "";

    public void Validate()
    {
        if (OzonId.Length == 0 && OzonKey.Length == 0 && WbToken.Length == 0)
            throw new SetupError("Укажите хотя бы один магазин Ozon или Wildberries.");
        if (OzonKey.Length > 0 || OzonId.Length > 0)
        {
            if (OzonId.Length is 0 or > 32 || !OzonId.All(char.IsAsciiDigit))
                throw new SetupError("Client-Id Ozon должен содержать только цифры.");
            if (OzonKey.Length == 0) throw new SetupError("Введите Api-Key Ozon.");
        }
        if (PerformanceId.Length > 0 || PerformanceSecret.Length > 0)
        {
            if (OzonKey.Length == 0 || PerformanceId.Length == 0 || PerformanceSecret.Length == 0 || !Finance)
                throw new SetupError("Для рекламы Ozon укажите оба ключа Performance, подключите Seller и разрешите финансовые данные.");
        }
        foreach (var value in new[] { OzonKey, PerformanceId, PerformanceSecret, WbToken })
            if (value.Length > 16384 || value.Any(c => c < 33 || c > 126))
                throw new SetupError("Ключ слишком длинный или содержит пробелы, переносы строк или не-ASCII символы.");
        if (WbToken.Length > 0) CheckWb(WbToken);
    }

    private static void CheckWb(string token)
    {
        // Match the server's local Personal policy before writing settings.
        // Only WB can authenticate the token and its actual permissions.
        const ulong readOnly = 1UL << 30;
        try
        {
            var parts = token.Split('.');
            if (parts.Length != 3 || parts.Any(x => x.Length == 0 || x.Length % 4 == 1 ||
                x.Any(c => !char.IsAsciiLetterOrDigit(c) && c != '-' && c != '_')))
                throw new FormatException();
            string payload = parts[1].Replace('-', '+').Replace('_', '/');
            using var claims = JsonDocument.Parse(Convert.FromBase64String(payload.PadRight((payload.Length + 3) / 4 * 4, '=')));
            var data = claims.RootElement;
            if (!data.TryGetProperty("acc", out var acc) || acc.GetInt32() != 3 ||
                !data.TryGetProperty("for", out var audience) || !audience.ValueEquals("self") ||
                !data.TryGetProperty("t", out var sandbox) || sandbox.ValueKind != JsonValueKind.False ||
                !data.TryGetProperty("s", out var scope) || (scope.GetUInt64() & readOnly) == 0 ||
                !data.TryGetProperty("sid", out var sid) || !Guid.TryParseExact(sid.GetString(), "D", out var seller) ||
                seller == Guid.Empty || !sid.ValueEquals(seller.ToString("D")) ||
                !data.TryGetProperty("exp", out var expiry))
                throw new FormatException();
            if (expiry.GetInt64() <= DateTimeOffset.UtcNow.ToUnixTimeSeconds())
                throw new SetupError("Срок действия токена WB истёк. Создайте новый персональный токен.");
        }
        catch (Exception ex) when (ex is FormatException or JsonException or InvalidOperationException)
        {
            throw new SetupError("Нужен действующий персональный токен WB (Personal) только для чтения. Проверьте тип, права и скопируйте токен целиком.");
        }
    }

    // Only public aliases and environment variable names belong in the registry.
    public byte[] Registry()
    {
        var accounts = new List<object>();
        if (OzonKey.Length > 0)
            accounts.Add(new {
                id = "ozon", organization = "Ozon", marketplace = "ozon",
                seller_client_id = "local-ozon", manager_id = "seller",
                ozon = new {
                    store_id = "ozon", client_id_env = "SHOP_OZON_ID", api_key_env = "SHOP_OZON_KEY",
                    performance = PerformanceId.Length == 0 ? null : new {
                        client_id_env = "SHOP_ADS_ID", client_secret_env = "SHOP_ADS_SECRET"
                    }
                }
            });
        if (WbToken.Length > 0)
            accounts.Add(new {
                id = "wb", organization = "Wildberries", marketplace = "wildberries",
                seller_client_id = "local-wb", manager_id = "seller",
                wildberries = new { api_token_env = "SHOP_WB_TOKEN" }
            });
        return JsonSerializer.SerializeToUtf8Bytes(new {
            version = 1,
            actors = new[] { new { id = "seller", name = "Продавец", role = Finance ? "finance" : "manager" } },
            accounts
        });
    }

    public string Groups()
    {
        var groups = new List<string> { "directory" };
        if (OzonKey.Length > 0)
        {
            groups.AddRange(["ozon_orders", "ozon_catalog", "ozon_actions", "ozon_replenishment", "ozon_search"]);
            if (Finance) groups.Add("ozon_finance");
            if (PerformanceId.Length > 0) groups.Add("ozon_ads");
        }
        if (WbToken.Length > 0) groups.Add("wb");
        return string.Join(',', groups);
    }

    public byte[] Encrypt()
    {
        if (!OperatingSystem.IsWindows()) throw new PlatformNotSupportedException();
        var raw = JsonSerializer.SerializeToUtf8Bytes(this);
        try { return ProtectedData.Protect(raw, null, DataProtectionScope.CurrentUser); }
        finally { CryptographicOperations.ZeroMemory(raw); }
    }

    public static Profile Load(string path)
    {
        if (!OperatingSystem.IsWindows()) throw new PlatformNotSupportedException();
        var raw = ProtectedData.Unprotect(File.ReadAllBytes(path), null, DataProtectionScope.CurrentUser);
        try
        {
            var profile = JsonSerializer.Deserialize<Profile>(raw) ?? throw new InvalidDataException();
            return profile;
        }
        finally { CryptographicOperations.ZeroMemory(raw); }
    }
}
