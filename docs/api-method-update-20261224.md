# Обновление API маркетплейсов за декабрь 2026

## Ozon

[Ozon отключил два метода транзакций](https://dev.ozon.ru/news/783-Izmeneniia-v-metodakh-dlia-raboty-s-finansovymi-otchetami-v-Seller-API).
Их вызовы удалены из каталога, разрешённых маршрутов и примеров Postman.
Клиентам надо обновить список инструментов MCP и сохранённые сценарии.

| Удалённый инструмент | Как теперь получить данные |
| --- | --- |
| `ozon_finance_transactions` | `ozon_finance_accrual_by_day` с постраничным чтением по `last_id` или `ozon_finance_accrual_postings` по отправлениям. Справочник доступен через `ozon_finance_accrual_types`. |
| `ozon_finance_totals` | Для итогов по начислениям последовательно получите все страницы за нужные дни и сгруппируйте их по типу. Для ежемесячной сверки используйте `ozon_finance_mutual_settlement`. |
| `ozon_finance_cash_flow` | [Ozon рекомендует баланс](https://t.me/OzonSellerAPI/745). Вызывайте `ozon_finance_balance` с `date_from` и `date_to` за период до 30 дней. |

Баланс перенесён из группы `ozon_actions` в `ozon_finance`. Нужны роль `finance`
или `admin` и доступ к магазину. Состав и группировка показателей отличаются
от старых отчётов. Автоматической подмены запросов нет.

При [изменении полей количества товаров](https://t.me/OzonSellerAPI/737)
нормализация цен перешла на `total_items`. Поле `total` в результате
`ozon_live_buyer_prices` сохраняется для клиентов MCP. Методы, передающие
исходный JSON, возвращают имена полей поставщика.
