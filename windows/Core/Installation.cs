using System.Security.Cryptography;

namespace MarketplaceSetup;

// Stage beside each destination. File.Replace preserves permissions on an existing
// settings file. Keep rollback copies only until the entire operation succeeds.
internal sealed class FileChanges : IDisposable
{
    private readonly Stack<(string Path, string? Backup)> changes = [];
    private bool committed;
    private static string Temporary(string path) => path + "." + Guid.NewGuid().ToString("N") + ".tmp";

    public void Put(string path, byte[] bytes) => Put(path, new MemoryStream(bytes, false));

    public void Put(string path, Stream source)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);
        string staging = Temporary(path);
        try
        {
            using (var output = new FileStream(staging, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                source.CopyTo(output);
                output.Flush(true);
            }
            string? backup = null;
            if (File.Exists(path))
            {
                backup = Temporary(path);
                File.Replace(staging, path, backup);
            }
            else File.Move(staging, path);
            changes.Push((path, backup));
        }
        finally { File.Delete(staging); }
    }

    public void Remove(string path)
    {
        if (!File.Exists(path)) return;
        string backup = Temporary(path);
        File.Move(path, backup);
        changes.Push((path, backup));
    }

    public void Commit() => committed = true;
    public void Dispose()
    {
        bool rollbackFailed = false;
        while (changes.TryPop(out var entry))
        {
            try
            {
                if (committed)
                {
                    if (entry.Backup != null) File.Delete(entry.Backup);
                }
                else if (entry.Backup != null) File.Move(entry.Backup, entry.Path, true);
                else File.Delete(entry.Path);
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException)
            {
                rollbackFailed = true;
            }
        }
        if (rollbackFailed) throw new SetupError(committed
            ? "Настройки сохранены. Закройте клиенты и проверьте оставшиеся файлы .tmp."
            : "Не удалось восстановить все файлы. Сохраните файлы .tmp и обратитесь к администратору.");
    }
}

internal sealed class Installation(string dir, Client[] clients)
{
    public string Launcher => Path.Combine(dir, Server.Launcher);
    public bool IsCurrentLauncher => string.Equals(Environment.ProcessPath, Launcher, StringComparison.OrdinalIgnoreCase);
    private string Settings => Path.Combine(dir, Server.Settings);
    private string Binary => Path.Combine(dir, Server.Binary);
    private string RegistryPath => Path.Combine(dir, "access.json");
    private string Dotenv => Path.Combine(dir, ".env");

    public Profile? Existing() => File.Exists(Settings) ? Profile.Load(Settings) : null;

    private sealed record Edit(string Path, byte[] Before, byte[] After, bool Existed);

    private List<Edit> Plan(Profile? old, Profile? next)
    {
        var edits = new List<Edit>();
        foreach (var client in clients)
        {
            bool add = next?.Clients.Contains(client.Id) == true;
            if (!add && old?.Clients.Contains(client.Id) != true) continue;
            bool exists = File.Exists(client.FileName);
            if (!exists && !add) continue;
            if (exists && (new FileInfo(client.FileName).Length > 16 * 1024 * 1024 ||
                           File.GetAttributes(client.FileName).HasFlag(FileAttributes.ReparsePoint)))
                throw new SetupError($"Проверьте размер и тип файла настроек {client.Name}.");
            var before = exists ? File.ReadAllBytes(client.FileName) : [];
            var after = client.Configure(before, Launcher, add);
            if (!before.AsSpan().SequenceEqual(after))
                edits.Add(new Edit(client.FileName, before, after, exists));
        }
        return edits;
    }

    private static void Register(FileChanges files, List<Edit> edits)
    {
        foreach (var edit in edits)
        {
            if (File.Exists(edit.Path) != edit.Existed ||
                edit.Existed && !File.ReadAllBytes(edit.Path).AsSpan().SequenceEqual(edit.Before))
                throw new SetupError("Файл настроек изменился во время установки. Закройте редакторы и повторите.");
            files.Put(edit.Path, edit.After);
        }
    }

    private void CheckFolder(Profile? old)
    {
        if (Directory.Exists(dir) && File.GetAttributes(dir).HasFlag(FileAttributes.ReparsePoint))
            throw new SetupError("Папка установки не должна быть ссылкой.");
        foreach (var path in new[] { Binary, Launcher, RegistryPath, Dotenv, Settings })
            if (File.Exists(path) && ((old == null && !(path == Launcher && IsCurrentLauncher)) ||
                                      File.GetAttributes(path).HasFlag(FileAttributes.ReparsePoint)))
                throw new SetupError("Папка установки уже занята. Проверьте её содержимое.\n" + dir);
        if (File.Exists(Dotenv) && new FileInfo(Dotenv).Length != 0)
            throw new SetupError("В папке установки обнаружен непустой .env. Он не будет изменён.");
    }

    public async Task<int> Install(Profile profile, string installer, Stream payload)
    {
        profile.Validate();
        var old = Existing();
        CheckFolder(old);
        var edits = Plan(old, profile);
        using var files = new FileChanges();
        if (!string.Equals(Launcher, installer, StringComparison.OrdinalIgnoreCase))
        {
            using var source = File.OpenRead(installer);
            files.Put(Launcher, source);
        }
        files.Put(Binary, payload);
        using (var server = File.OpenRead(Binary))
            profile.ServerHash = Convert.ToHexString(SHA256.HashData(server));
        // Stop dotenvy at our own directory instead of importing an ancestor's .env.
        if (!File.Exists(Dotenv)) files.Put(Dotenv, Array.Empty<byte>());
        files.Put(RegistryPath, profile.Registry());
        files.Put(Settings, profile.Encrypt());
        var start = Server.Piped(Launcher);
        start.ArgumentList.Add("--stdio");
        var tools = await Server.Probe(start);
        Register(files, edits);
        files.Commit();
        return tools.Count;
    }

    public void Remove()
    {
        var old = Existing() ?? throw new SetupError("Установка не найдена.");
        CheckFolder(old);
        var edits = Plan(old, null);
        using var files = new FileChanges();
        Register(files, edits);
        files.Remove(Binary);
        files.Remove(RegistryPath);
        files.Remove(Dotenv);
        files.Remove(Settings);
        if (!IsCurrentLauncher) files.Remove(Launcher);
        files.Commit();
    }
}
