using System.Reflection;
using System.Security.Cryptography;

namespace MarketplaceSetup;

internal static class Program
{
    internal static Stream Payload() => Assembly.GetExecutingAssembly().GetManifestResourceStream(Server.Binary)
        ?? throw new InvalidDataException();

    [STAThread]
    private static int Main(string[] args)
    {
        if (args is ["--stdio"])
        {
            // A client should never see a dialog or diagnostic text on stdout.
            try { return Server.Serve(Path.GetDirectoryName(Environment.ProcessPath!)!).GetAwaiter().GetResult(); }
            catch (Exception)
            {
                Console.Error.WriteLine("Marketplace MCP: проверьте установку и ключи в мастере настройки.");
                return 1;
            }
        }

        ApplicationConfiguration.Initialize();
        if (args is ["--check-package", var expectedHash])
        {
            // Windows CI checks the actual embedded resource and constructs the form
            // without touching the runner's real profile or showing a modal dialog.
            using var payload = Payload();
            var temp = Path.GetTempPath();
            using var smoke = new Wizard(new Installation(temp, []), Client.ForUser(temp, temp), null);
            smoke.CreateControl();
            return Convert.ToHexString(SHA256.HashData(payload)) == expectedHash ? 0 : 1;
        }
        if (args.Length != 0) return 2;

        const string title = "Marketplace MCP";
        using var guard = new Mutex(true, @"Local\MarketplaceMCP.Setup", out bool acquired);
        if (!acquired)
        {
            MessageBox.Show("Мастер уже запущен.", title);
            return 1;
        }
        try
        {
            static string Folder(Environment.SpecialFolder folder)
            {
                var path = Environment.GetFolderPath(folder);
                return Path.IsPathFullyQualified(path) ? path : throw new DirectoryNotFoundException();
            }
            var directory = Path.Combine(Folder(Environment.SpecialFolder.LocalApplicationData), "Programs", "MarketplaceMCP");
            var clients = Client.ForUser(Folder(Environment.SpecialFolder.UserProfile),
                Folder(Environment.SpecialFolder.ApplicationData), Environment.GetEnvironmentVariable("CODEX_HOME"));
            var app = new Installation(directory, clients);
            Application.Run(new Wizard(app, clients, app.Existing()));
            return 0;
        }
        catch (Exception)
        {
            MessageBox.Show("Не удалось открыть мастер или расшифровать настройки. Проверьте профиль Windows и доступ к папке установки.",
                title, MessageBoxButtons.OK, MessageBoxIcon.Error);
            return 1;
        }
        finally { guard.ReleaseMutex(); }
    }
}
