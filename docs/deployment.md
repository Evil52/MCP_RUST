# Развёртывание MCP

## Установка для клиента и обновление методов

Для отдельной организации используйте [клиентский комплект](../deploy/customer/README.md). Он устанавливает готовый образ по digest и обращается к стабильному каналу GitHub Releases. Ключи и привязки магазинов остаются в приватном каталоге на хосте клиента. Плановая задача проверяет версию, а обновлятор откатывает образ при отказе готовности или протокольной проверки. Клиентский профиль предназначен для локального MCP. Развёртывание за HTTPS с OIDC описано ниже.

Для выпуска обновления методов проведите PR с проверками контракта, обновите версию пакета и Changelog, затем выпустите подписанный тег. Задание `Prepare signed customer release draft` создаёт черновик с `mcp-customer.zip`, `customer-release.json`, подписанными контрольными суммами и Sigstore bundle. Скачайте вложения черновика для пилотной установки и выполните `python3 update.py install --release-dir <каталог-вложений>`. Подтвердите чтение на реальных кабинетах после установки. Когда пилот принят, публикуйте тот же черновик как стабильный релиз через `gh release edit <tag> --draft=false --latest`. Сохраняйте совместимость вызываемых имён инструментов и входных схем внутри текущей major-версии.

## Локальный запуск

Из Linux или WSL2 подготовьте реестр по `config/access.example.json` и отдельный env-файл с read-only ключами. Запустите `docker compose -f compose.yaml -f compose.dev.yaml up -d --build`. MCP доступен на `http://127.0.0.1:8787/mcp`. Подробности настройки кабинетов и MCP есть в [README](../README.md).

## Стадии выпуска

1. После прохождения обязательных PR checks изменения входят в `master`. Release CD подтверждает дерево, собирает amd64-образы, проверяет их Trivy, создаёт SPDX и подписывает digest. Сохраните `release.json` и `release-images.json` в архиве оператора. [Контракт поставки](immutable-container-delivery.md).
2. Для GitHub Release bump версии пакета и Changelog выполняется через PR. После merge владелец создаёт тег через `git tag -s vX.Y.Z <sha>` и публикует тег. Ручной Release CD принимает `release_tag`, сверяет целевой SHA и Cargo и требует подтверждённую GitHub подпись тега. Проверяйте артефакты через `gh attestation verify SHA256SUMS --repo Evil52/MCP_RUST` и `sha256sum -c SHA256SUMS` перед продвижением черновика. Независимая проверка подписи тега выполняется через `git verify-tag` с доверенным ключом владельца.
3. Создайте GitHub Environments `staging` и `production` и разрешите deployment только с `master`. Для production задайте required reviewers и запрет самостоятельного одобрения. Сохраните разные ключи `DEPLOY_SSH_KEY` в каждой среде. Задайте `DEPLOY_HOST`, `DEPLOY_USER` и `DEPLOY_KNOWN_HOSTS` с независимо проверенным публичным SSH-ключом хоста.
4. Установите `scripts/deploy-mcp-host.sh` на каждый хост под контролем оператора. Привяжите ключ GitHub Actions к принудительной команде в `authorized_keys` с опцией `restrict,command="/usr/local/sbin/deploy-mcp-host"`. Установите Docker Compose, Git, gh, jq, curl и flock. Хосту нужен GitHub CLI доступ для проверки workflow и attestation. Для выгрузки GHCR по digest достаточно публичного чтения.
5. Запустите Release CD вручную с `master`, выберите `staging` и передайте ID успешного сборочного запуска того же SHA. Для продвижения выберите `production`. Тот же SHA сначала проходит staging, затем ожидает одобрения production. PR workflow не имеет доступа к этим средам.

## Настройки хоста

В защищённом `/etc/mcp-deploy/host.env` задайте `MCP_DEPLOY_ROOT`, `MCP_DEPLOY_PROJECT`, `MCP_PUBLIC_HOST`, `MCP_RUNTIME_ENV_HOST`, `MCP_ACCESS_CONFIG_HOST` и `MCP_EDGE_DATA_HOST` абсолютными путями или значениями. Настройки staging и production должны ссылаться на разные каталоги, домены и доступы.

- DNS имени `MCP_PUBLIC_HOST` должен указывать на хост. Откройте TCP 80 и 443 для Caddy и ACME. Caddy хранит ключи в каталоге `MCP_EDGE_DATA_HOST`, доступном на запись только UID 10002.
- В `MCP_RUNTIME_ENV_HOST` задайте `MCP_JWT_ISSUER`, `MCP_JWT_JWKS_URL`, `MCP_JWT_REQUIRED_SCOPES` и необходимые read-only ключи. Реестр доступа задаёт привязки клиентов. Дайте UID 10001 доступ к этим файлам только на чтение. Docker читает значения с read-only bind mounts вне контекста сборки. Управляющие ключи хранятся отдельно.
- Compose задаёт `MCP_PUBLIC_URL` и `MCP_JWT_AUDIENCE` одинаково. Клиенту нужен HTTPS endpoint `https://<MCP_PUBLIC_HOST>/mcp`, подходящий токен и соответствующие scopes. Проверяйте доступ к одному разрешённому кабинету и отказ для второго после каждого изменения IdP.
- Расширенные reporting/control deployments имеют отдельные инструкции. [Операции](operations-monitoring.md) и [доставка по digest](immutable-container-delivery.md).

## Redis

`compose.redis.yaml` запускается отдельной командой или как дополнительный Compose-файл. У Redis нет published port. Он находится на internal bridge. Пользователь по умолчанию отключён, пользователь кеша получает только необходимые команды и префикс ключей. Создайте ACL-файл за пределами репозитория и укажите `MCP_REDIS_ACL_HOST`.

```text
user default off resetpass -@all
user cache on #<sha256-секрета> ~mcp:cache:* -@all +ping +get +set +ttl
```

Сам секрет отдаётся только клиенту через его secret file. Для каждой записи задавайте TTL через `SET ... EX`. Предел кеша составляет 64 MiB, предел контейнера 128 MiB. Redis здесь эфемерен. Текущий MCP его не использует. Проверка ACL, TTL и сети выполняется командой `bash scripts/test-private-redis.sh`.

## Откат

Оператор выбирает прежние успешные SHA и ID запуска из защищённого архива, проверяет совместимость данных и повторяет вызов хостового скрипта сначала на staging, затем в production.

```bash
/usr/local/sbin/deploy-mcp-host "$known_good_sha" "$known_good_run_id"
```

Скрипт проверяет provenance, сохраняет пару релизных файлов в `MCP_DEPLOY_ROOT/archive/<run_id>/`, запускает Compose и сверяет HTTPS metadata. Файл `current` обновляется после успешной проверки. Архивируйте каталог вне хоста для отката после окончания срока хранения Actions-артефакта. Для версий, выпущенных до введения нового Compose, используйте их [процедуру доставки](immutable-container-delivery.md).
