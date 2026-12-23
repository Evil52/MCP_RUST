# MCP для магазинов Ozon и Wildberries

Комплект рассчитан на отдельный экземпляр для одной организации. Подключайте локальный MCP-клиент на том же компьютере по `http://127.0.0.1:8787/mcp`. Для подключения извне используйте [отдельный профиль HTTPS с OIDC](https://github.com/Evil52/MCP_RUST/blob/master/docs/deployment.md).

## Установка

1. Понадобятся локальный Docker с Linux amd64 Engine 28+, Docker Compose v2, Python 3.10+ и GitHub CLI с командой `gh attestation verify`. Используйте одноимённый комплект из стабильного GitHub Release, выданный вашим поставщиком. [Ограничения локальной публикации портов Docker](https://docs.docker.com/engine/network/port-publishing/).
2. Распакуйте `mcp-customer.zip` в отдельную постоянную папку, например `~/mcp-customer`. Перед распаковкой при самостоятельной загрузке проверьте подпись `SHA256SUMS` с файлом `SHA256SUMS.sigstore.json` и контрольную сумму архива. [Проверка артефактов GitHub](https://cli.github.com/manual/gh_attestation_verify).
3. Создайте `private/` и скопируйте `runtime.env.example` в `private/runtime.env`. Для Ozon скопируйте `access.ozon.example.json` в `private/access.json`. Укажите свой `seller_client_id` в JSON и заполните соответствующие `EXAMPLE_OZON_CLIENT_ID` и `EXAMPLE_OZON_API_KEY` в env. Для Wildberries используйте `access.wb.example.json` и собственный Personal read-only токен `EXAMPLE_WB_API_TOKEN`. Для двух площадок добавьте оба объекта `accounts` к одному `private/access.json` и заполните обе группы ключей.
4. Ограничьте доступ к каталогу `private/` аккаунтом оператора. На Linux с обычным rootful Docker контейнер читает файлы через GID 10001. При необходимости выполните `chmod 700 private`, `sudo chgrp 10001 private/runtime.env private/access.json` и `chmod 640 private/runtime.env private/access.json`. Для Docker Desktop оставьте файлы в папке, доступной вашему пользователю и Docker Desktop.
5. Запустите `python3 update.py install` на Linux или `py -3 update.py install` на Windows. Обновлятор проверит происхождение релиза, скачает закреплённый образ, проверит готовность контейнера и выполнит MCP handshake и `tools/list`. После подключения впервые прочитайте один отчёт или остатки своего магазина и сверяйте результат в кабинете. Автоматическая проверка установки использует только MCP-схему.

Ключи маркетплейсов хранятся на клиентском хосте и монтируются только на чтение. Обновлятор обращается к GitHub и GHCR за публичными метаданными, подписью и образом. При использовании GitHub CLI с аутентификацией достаточно доступа на чтение.

### Проверка архива

```bash
gh attestation verify SHA256SUMS --bundle SHA256SUMS.sigstore.json \
  --repo Evil52/MCP_RUST --signer-workflow Evil52/MCP_RUST/.github/workflows/release.yml \
  --source-ref refs/heads/master --deny-self-hosted-runners
```

Сверьте SHA-256 `mcp-customer.zip` с одноимённой строкой в проверенном `SHA256SUMS`. На Linux используйте `sha256sum mcp-customer.zip`, на Windows — `Get-FileHash mcp-customer.zip -Algorithm SHA256`.

## Автообновление

Запланируйте `update.py update` после рабочей смены или с интервалом примерно шесть часов. В Linux с каталогом `~/mcp-customer` можно включить приложенный таймер.

```bash
mkdir -p ~/.config/systemd/user
cp mcp-customer-update.service mcp-customer-update.timer ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now mcp-customer-update.timer
systemctl --user list-timers mcp-customer-update.timer
```

При работе без входа пользователя включите для его аккаунта постоянный пользовательский systemd сеанс. В Windows создайте повторяющуюся задачу в Планировщике под тем же пользователем, который запускает Docker Desktop. Укажите полный путь к Python и аргументы `"<путь к комплекту>\update.py" update`. Docker Desktop должен работать во время запуска задачи.

После выпуска более новой стабильной версии в пределах текущей major-версии обновлятор сверяет подпись и SHA, скачивает образ и пересоздаёт контейнер. Уже начатые MCP-сессии могут прерваться при замене. После смены версии обновите подключение в клиенте, если он кеширует список инструментов. Для перехода на новую major-версию оператор запускает `update.py install --tag vX.Y.Z`.

Если образ не проходит health check или MCP handshake, восстанавливается предыдущий образ. Следующий плановый запуск пропустит уже испробованный тег. После исправления проблемы его можно повторно установить явно. Для отката вручную запустите `update.py rollback`. Храните предыдущий образ в локальном кэше Docker до выпуска следующей принятой версии.

Команда `update.py status` показывает локальное состояние версий. После замены ключей или `access.json` выполните `update.py restart`, чтобы Docker заново смонтировал файлы. Сохраняйте каталог `private/` и `.update-state.json` при ручном обновлении самого установочного комплекта.
