# Проверка и обновление методов Ozon API на 3 декабря 2026

Изменения подготовлены в исходном коде `mcp-ozon`. Документ фиксирует аудит
текущих маршрутов Ozon Seller API и Ozon Performance API и добавленные read-only
методы.

> Обновление от 24 декабря. Старые инструменты транзакций и движения средств удалены. См. [миграцию API](api-method-update-20261224.md).

## Реализовано

| Инструмент | Официальный запрос | Контракт |
|---|---|---|
| `ozon_actions` | `GET /v1/actions` | Список доступных акций Ozon. Реализован через отдельный `READ_ONLY_GET_ENDPOINT_ALLOWLIST` и `OzonClient::get` (без тела запроса, строгая изоляция от POST-маршрутов). |
| `ozon_action_candidates` | `POST /v2/actions/candidates` | Товары-кандидаты в акцию по актуальному cursor-контракту v2 (`action_id`, `limit` 1–100, `last_id`). |
| `ozon_action_products` | `POST /v2/actions/products` | Товары, участвующие в акции, по актуальному cursor-контракту v2 (`action_id`, `limit` 1–100, `last_id`). |
| `ozon_supply_order_act_summary` | `POST /v1/supply-order/act/summary/get` | Сводка актов приёмки, брака и излишков по заявке FBO (`order_id`). Только чтение, без согласования. |
| `ozon_supply_order_act_products` | `POST /v1/supply-order/act/product/get` | Товарная детализация акта приёмки FBO (`supply_id`, `act_id`, `limit` 1–1000, `last_id`). Только чтение. |
| `ozon_shipment_plan_compliance` | `POST /v1/supply-order/shipment-plan-compliance/get` | Показатели выполнения плана отгрузок FBO (`{}`). |
| `ozon_finance_realization_report_list` | `POST /v1/report/finance/realization/list` | Список доступных номеров отчётов о реализации (новая схема Ozon с 1 ноября 2026). Включён в `FINANCE_ENDPOINTS` (только роли `finance` и `admin`). |

## Обновлённые описания и аудит существующих методов

- `ozon_cluster_stock_analytics` (`/v1/analytics/stocks`): описание обновлено с
  учётом полей реального времени (сентябрь 2026: `outbound_pending_delivery`,
  `inbound_replenishment`, `outbound_returns_*`, `stock_not_being_sold`). Ответ
  передаётся без обрезки новых полей.
- `ozon_finance_realization_by_day` (`/v1/finance/realization/by-day`): в
  описании добавлено предупреждение о переходе Ozon с 1 ноября 2026 на новую
  схему отчётов по номерам (`/v1/report/finance/realization/list`).
- `ozon_finance_transactions` (`/v3/finance/transaction/list`) и
  `ozon_finance_totals` (`/v3/finance/transaction/totals`): отключены Ozon
  8 сентября 2026; сохранены как legacy-инструменты с явным предупреждением ради
  обратной совместимости существующих клиентов и тестов (основные финансовые
  источники — `/v1/finance/accrual/*`).
- Ozon Performance API (`src/ozon_performance.rs`): уже использует актуальные
  маршруты `GET /api/client/campaign`, `GET /api/client/campaign/{id}/v2/products`,
  `POST /api/client/statistics/products/sku`, `GET /api/client/statistics/daily/json`,
  `GET /api/client/statistics/expense/json` и `GET /api/client/limits/list`.

## Что сознательно не добавлено без официального Swagger/OpenAPI

- `POST /v1/report/finance/realization/number/create`,
  `POST /v1/report/finance/realization/number/posting/create` и
  `POST /v1/report/info`: требуют подтверждения точного имени поля номера отчёта
  (`number` vs `report_number`) и отдельной политики безопасного скачивания
  файлов отчётов (ограничение размера/домена).
- Мутирующие маршруты акций (`/v1/actions/products/update`,
  `/v2/actions/products/deactivate`) и согласования актов
  (`/v1/supply-order/act/accept`) намеренно исключены из read-only allowlist.
