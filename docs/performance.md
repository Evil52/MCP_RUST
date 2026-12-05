# Нагрузочная проверка MCP

## Условия и воспроизведение

Измерение от 2026-12-05 на Docker Desktop, Linux amd64. Приложение собрано локально из Rust-кода ревизии `73aff5b` с обновлённым Dockerfile. Лимиты контейнера 2 CPU, 768 MiB и 256 PID. В приложении установлено 64 сессии и idle timeout 90 с. k6 2.4.0 подключался к loopback из сетевой области контейнера, созданного с `--network none`. Использовался встроенный фиктивный реестр.

Сценарий выполняет `initialize`, `notifications/initialized`, `tools/list` и `DELETE`. По три итерации на каждого виртуального клиента. Запросы к маркетплейсам в сценарии отсутствуют. Успешная сессия требует ответа на каждую операцию. Отказ HTTP 503 на `initialize` учитывается отдельно. HTTP error rate включает эти отказы.

```bash
docker run -d --name mcp-load-fixture --network none --read-only \
  --tmpfs /tmp:size=16m,mode=1777 --cap-drop ALL \
  --security-opt no-new-privileges=true --cpus 2 --memory 768m \
  --pids-limit 256 --stop-timeout 70 \
  -e MCP_ACTOR_ID=admin -e MCP_DEV_ALLOW_NON_LOOPBACK=true \
  -e MCP_MAX_SESSIONS=64 -e MCP_SESSION_IDLE_TIMEOUT_SECONDS=90 mcp-ozon:local
for clients in 10 100 1000; do
  docker run --rm --network container:mcp-load-fixture \
    -v "$PWD/tests/load/mcp-sessions.js:/test.js:ro" \
    -e MCP_LOAD_PORT=8787 -e MCP_LOAD_CLIENTS="$clients" \
    grafana/k6:2.4.0 run /test.js
done
docker stop --timeout 70 mcp-load-fixture
docker rm mcp-load-fixture
```

Для воспроизведения используйте предварительно собранный локальный образ с примером реестра. Дождитесь health status `healthy`. Каждая серия оценивается отдельно, потому что k6 возвращает ненулевой код при превышении порога ошибок.

## Измерения

| Виртуальные клиенты | Запросы | HTTP req/s | p50, мс | p95, мс | p99, мс | HTTP ошибки | Ошибки сценария | 503 при открытии |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 121 | 2547,43 | 1,90 | 6,67 | 8,98 | 0% | 0% | 0 |
| 100 | 676 | 5628,10 | 4,28 | 20,11 | 22,72 | 42,46% | 21,00% | 175 |
| 1000 | 3682 | 122,30 | 5,40 | 8995,60 | 9959,16 | 76,26% | 75,20% | 541 |

После прогона SIGTERM завершил контейнер с кодом 0 без OOM. На 100 и 1000 клиентах порог ошибок сценария нарушен. На 1000 клиентах также зарегистрированы тайм-ауты запросов. HTTP req/s учитывает и отказавшие операции. Это короткий burst по loopback. Устойчивый throughput, TLS, настоящий IdP и задержки API из этих результатов не следуют. Для приёмки нужны повторные замеры на staging, целевой профиль и согласованные SLO. [Нагрузочный сценарий](../tests/load/mcp-sessions.js).
