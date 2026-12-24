namespace MarketplaceSetup;

internal sealed class Wizard : Form
{
    private static readonly Color Ink = Color.FromArgb(21, 43, 69);
    private static readonly Color Teal = Color.FromArgb(0, 105, 99);
    private readonly Installation app;
    private readonly Profile? previous;
    private readonly Dictionary<string, CheckBox> targets = [];
    private readonly Label heading = new() { AutoSize = true, ForeColor = Color.White };
    private readonly Panel content = new() { Dock = DockStyle.Fill, AutoScroll = true };
    private readonly Button next = ActionButton("Далее", true);
    private readonly Button back = ActionButton("Назад");
    private readonly Button remove = ActionButton("Удалить");
    private readonly CheckBox ozon = Option("Ozon Seller");
    private readonly CheckBox wb = Option("Wildberries");
    private readonly CheckBox finance = Option("Разрешить доступ к финансовым данным");
    private readonly CheckBox ads = Option("Подключить Ozon Performance для анализа рекламы");
    private readonly TextBox ozonId = Input();
    private readonly TextBox ozonKey = Input(true);
    private readonly TextBox wbToken = Input(true);
    private readonly TextBox performanceId = Input();
    private readonly TextBox performanceKey = Input(true);
    private readonly TableLayoutPanel accounts = Page();
    private readonly TableLayoutPanel assistants = Page();
    private bool busy;
    private int step;

    public Wizard(Installation app, Client[] clients, Profile? previous)
    {
        this.app = app;
        this.previous = previous;
        Text = "Marketplace MCP  ·  Ozon и Wildberries";
        Font = new Font("Segoe UI", 10);
        ForeColor = Ink;
        BackColor = Color.White;
        AutoScaleMode = AutoScaleMode.Dpi;
        AutoScaleDimensions = new SizeF(96, 96);
        StartPosition = FormStartPosition.CenterScreen;
        MinimumSize = new Size(540, 490);
        ClientSize = new Size(700, Math.Min(705, Math.Max(490, Screen.PrimaryScreen!.WorkingArea.Height - 100)));

        var header = new Panel { Dock = DockStyle.Top, Height = 88, BackColor = Ink };
        header.Controls.Add(new Label {
            Location = new Point(28, 12), Text = "MARKETPLACE MCP     /     WINDOWS", AutoSize = true,
            ForeColor = Color.FromArgb(112, 224, 207), Font = new Font(Font, FontStyle.Bold)
        });
        heading.Font = new Font(Font.FontFamily, 17, FontStyle.Bold);
        heading.Location = new Point(25, 36);
        header.Controls.Add(heading);
        var footer = new FlowLayoutPanel {
            Dock = DockStyle.Bottom, FlowDirection = FlowDirection.RightToLeft, Height = 74,
            BackColor = Color.FromArgb(241, 245, 249), Padding = new Padding(12, 12, 18, 12)
        };
        footer.Controls.AddRange([next, back, remove]);
        Controls.AddRange([content, footer, header]);
        next.Click += async (_, _) => await Advance();
        back.Click += (_, _) => ShowPage(0);
        remove.Click += (_, _) => Uninstall();
        FormClosing += (_, e) => e.Cancel = busy;
        AcceptButton = next;
        BuildAccounts();
        BuildClients(clients);
        ShowPage(0);
    }

    private static Button ActionButton(string text, bool primary = false)
    {
        var button = new Button {
            Text = text, Size = new Size(134, 42), FlatStyle = FlatStyle.Flat, Cursor = Cursors.Hand,
            BackColor = primary ? Teal : Color.White, ForeColor = primary ? Color.White : Ink
        };
        button.FlatAppearance.BorderColor = primary ? Teal : Color.LightSteelBlue;
        return button;
    }

    private static CheckBox Option(string text) => new()
    {
        Text = text, AutoSize = true, Padding = new Padding(0, 6, 0, 3)
    };

    private static TextBox Input(bool secret = false) => new()
    {
        UseSystemPasswordChar = secret, Dock = DockStyle.Top, MaxLength = 16384
    };

    private static TableLayoutPanel Page()
    {
        var panel = new TableLayoutPanel {
            Dock = DockStyle.Top, AutoSize = true, ColumnCount = 2,
            Padding = new Padding(24, 14, 24, 20), Margin = Padding.Empty
        };
        panel.ColumnStyles.Add(new ColumnStyle(SizeType.Absolute, 150));
        panel.ColumnStyles.Add(new ColumnStyle(SizeType.Percent, 100));
        return panel;
    }

    private static void Row(TableLayoutPanel page, Control control, string? caption = null)
    {
        int row = page.RowCount++;
        page.RowStyles.Add(new RowStyle(SizeType.AutoSize));
        if (caption != null)
            page.Controls.Add(new Label { Text = caption, AutoSize = true, Margin = new Padding(4, 6, 0, 5) }, 0, row);
        page.Controls.Add(control, caption == null ? 0 : 1, row);
        if (caption == null) page.SetColumnSpan(control, 2);
    }

    private static void Note(TableLayoutPanel page, string text) => Row(page, new Label {
        Text = text, UseMnemonic = false, Dock = DockStyle.Top, AutoSize = true,
        Margin = new Padding(4, 4, 4, 9), ForeColor = Color.FromArgb(62, 82, 105)
    });

    private void BuildAccounts()
    {
        Note(accounts, "Выберите один или оба магазина. Используйте ключи с правами только на чтение. Ключи шифруются для вашей учётной записи Windows.");
        if (previous != null)
            Note(accounts, "Оставьте поле сохранённого ключа пустым, чтобы сохранить его. Снимите отметку с магазина, чтобы удалить его ключи.");
        Row(accounts, ozon);
        Row(accounts, ozonId, "Client-Id");
        Row(accounts, ozonKey, "Api-Key");
        Row(accounts, wb);
        Row(accounts, wbToken, "Токен Personal");
        Row(accounts, finance);
        Row(accounts, ads);
        Row(accounts, performanceId, "Client ID");
        Row(accounts, performanceKey, "Client Secret");
        Note(accounts, "Мастер проверит формат данных и запуск MCP. Проверить права на магазин можно первым запросом из ассистента.");

        ozon.Checked = previous == null || previous.OzonKey.Length > 0;
        wb.Checked = previous?.WbToken.Length > 0;
        finance.Checked = previous?.Finance ?? false;
        ads.Checked = previous?.PerformanceId.Length > 0;
        ozonId.Text = previous?.OzonId ?? "";
        performanceId.Text = previous?.PerformanceId ?? "";
        if (previous?.OzonKey.Length > 0) ozonKey.PlaceholderText = "Ключ сохранён";
        if (previous?.WbToken.Length > 0) wbToken.PlaceholderText = "Токен сохранён";
        if (previous?.PerformanceSecret.Length > 0) performanceKey.PlaceholderText = "Секрет сохранён";
        void UpdateInputs()
        {
            ozonId.Enabled = ozonKey.Enabled = ozon.Checked;
            wbToken.Enabled = wb.Checked;
            ads.Enabled = ozon.Checked && finance.Checked;
            performanceId.Enabled = performanceKey.Enabled = ads.Enabled && ads.Checked;
        }
        foreach (var option in new[] { ozon, wb, finance, ads })
            option.CheckedChanged += (_, _) => UpdateInputs();
        UpdateInputs();
    }

    private void BuildClients(Client[] clients)
    {
        Note(assistants, "Закройте выбранные приложения. Мастер добавит сервер marketplace в настройки текущего пользователя. Выбирайте только доверенные клиенты.");
        foreach (var client in clients)
        {
            var box = Option(client.Name);
            box.Checked = previous?.Clients.Contains(client.Id) ?? client.Id == "vscode";
            targets.Add(client.Id, box);
            Row(assistants, box);
            Note(assistants, client.FileName);
        }
        Note(assistants, "Если снять отметку, мастер отключит ранее настроенный клиент. Можно оставить список пустым и указать команду запуска вручную.");
    }

    private Profile ReadProfile()
    {
        static string Value(TextBox field, string? fallback = null) =>
            !field.Enabled ? "" : field.Text.Length == 0 ? fallback ?? "" : field.Text.Trim();
        if (ozon.Checked && string.IsNullOrWhiteSpace(ozonId.Text)) throw new SetupError("Введите Client-Id Ozon.");
        if (wb.Checked && Value(wbToken, previous?.WbToken).Length == 0) throw new SetupError("Введите токен WB.");
        if (performanceId.Enabled && string.IsNullOrWhiteSpace(performanceId.Text)) throw new SetupError("Введите Client ID Performance.");
        var profile = new Profile {
            OzonId = Value(ozonId), OzonKey = Value(ozonKey, previous?.OzonId == Value(ozonId) ? previous.OzonKey : null),
            WbToken = Value(wbToken, previous?.WbToken), Finance = finance.Checked,
            PerformanceId = Value(performanceId),
            PerformanceSecret = Value(performanceKey, previous?.PerformanceId == Value(performanceId) ? previous.PerformanceSecret : null),
            Clients = targets.Where(x => x.Value.Checked).Select(x => x.Key).ToArray()
        };
        profile.Validate();
        return profile;
    }

    private void ShowPage(int index, TableLayoutPanel? result = null)
    {
        step = index;
        heading.Text = index switch { 0 => "1 из 2    Ключи магазинов", 1 => "2 из 2    Подключение ассистентов", _ => "Настройка завершена" };
        next.Text = index switch { 0 => "Далее", 1 => previous == null ? "Установить" : "Сохранить", _ => "Закрыть" };
        remove.Visible = previous != null && index == 0;
        back.Visible = index == 1;
        content.Controls.Clear();
        content.Controls.Add(result ?? (index == 0 ? accounts : assistants));
        content.AutoScrollPosition = Point.Empty;
    }

    private async Task Advance()
    {
        if (busy) return;
        if (step == 2) { Close(); return; }
        try
        {
            var profile = ReadProfile();
            if (step == 0) { ShowPage(1); return; }
            busy = true;
            content.Enabled = back.Enabled = next.Enabled = false;
            UseWaitCursor = true;
            next.Text = "Проверка…";
            int count = await Task.Run(async () => {
                using var payload = Program.Payload();
                return await app.Install(profile, Environment.ProcessPath!, payload);
            });
            var result = Page();
            Note(result, $"Локальный сервер запущен и проверен. Доступно инструментов MCP — {count}. Настроено клиентов — {profile.Clients.Length}.");
            Note(result, "Перезапустите выбранные приложения и подтвердите запуск marketplace, если появится запрос. Для проверки доступа запросите остатки в своём магазине.");
            Note(result, "Для других клиентов MCP используйте транспорт stdio и команду");
            Row(result, new TextBox { ReadOnly = true, Dock = DockStyle.Top, Text = $"\"{app.Launcher}\" --stdio" });
            Note(result, "Чтобы изменить ключи или удалить подключение, откройте MarketplaceMCP.exe без аргументов или повторно запустите установщик.");
            ShowPage(2, result);
        }
        catch (Exception e) { Error(e); }
        finally
        {
            busy = UseWaitCursor = false;
            content.Enabled = back.Enabled = next.Enabled = true;
            if (step == 1) next.Text = previous == null ? "Установить" : "Сохранить";
        }
    }

    private void Uninstall()
    {
        if (MessageBox.Show(this, "Удалить ключи, сервер и его подключения? Сначала закройте клиенты.",
            Text, MessageBoxButtons.YesNo, MessageBoxIcon.Warning, MessageBoxDefaultButton.Button2) != DialogResult.Yes) return;
        try
        {
            app.Remove();
            MessageBox.Show(this, app.IsCurrentLauncher
                ? "Ключи и подключения удалены. После закрытия окна можно удалить оставшийся файл\n" + app.Launcher
                : "Сервер, ключи и подключения удалены.", Text);
            Close();
        }
        catch (Exception e) { Error(e); }
    }

    private void Error(Exception e) => MessageBox.Show(this, e is SetupError known ? known.Message :
        "Не удалось изменить файлы. Закройте клиенты и проверьте права на папки настроек.",
        Text, MessageBoxButtons.OK, MessageBoxIcon.Warning);

    protected override void Dispose(bool disposing)
    {
        if (disposing) { accounts.Dispose(); assistants.Dispose(); }
        base.Dispose(disposing);
    }
}
