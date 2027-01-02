# Нагрузочная проверка MCP

## Оптимизация производительности и контроль регрессий (2 января 2027 года)

### Окружение и методика измерений

- **Базовая ревизия ветки (merge-base)**: `6c566547c9bb09e0ec31274500b31952ef751e61` (`origin/master`, squash-merge PR #222 поверх #223). Замеры «До» сняты на предслитой ревизии PR #222 `d9afc3c2aa4783c594159410bd56d6fe13d93d39`, чей hot-path код Rust (billing/vault, registry, auth, http, server, marketplace clients, collectors) идентичен `6c56654`.
- **Оптимизированная ветка**: `feat/performance-engineering`.
- **Платформа и лимиты ресурсов**: macOS Darwin 27.3.0 `arm64` (Apple M4, 10 ядер, 16 GiB RAM, локальная ФС APFS с реальным `fsync`). Ограничения процессов HTTP в тестах: `MCP_HTTP_MAX_SESSIONS=8` (`steady_8x100`, `overload_32x3_cap8`) и `MCP_HTTP_MAX_SESSIONS=64` (`concurrent_32x30`), `response_cap_bytes=2 097 152` (2 MiB), `ulimit -n` системный, loopback `127.0.0.1` без TLS/внешних API.
- **Компилятор и профиль**: `rustc 1.100.1 (20ddd0171 2026-11-25)`, `--release` (`overflow-checks = true`, `lto = "thin"`, `codegen-units = 1`, `strip = "symbols"`).
- **Аллокаторы**: `mimalloc 0.1` (`MIMALLOC_PURGE_DELAY=0`) для end-to-end HTTP релизного бинарника `mcp-ozon`; `allocation-counter 0.8.1` (`--features allocation-profiling`) для детерминированного подсчёта heap-аллокаций и выделенных байтов на операцию.
- **Методика**: прогрев отделён от измерения; HTTP-сценарии выполнены по 3 серии на каждый профиль на незагруженном хосте с фиксацией CPU time (`ps cputime`), Peak RSS, числа файловых дескрипторов, p50/p95/p99, req/s, перегрузки (`503 Retry-After: 1`), восстановления и штатного выхода по `SIGTERM` (код `0`). Все микробенчмарки выполнены в `--release` с `std::hint::black_box` и синтетическими данными без обращений к боевым API. Эталон сохранён в [`config/perf-baseline.json`](../config/perf-baseline.json).

### Найденные узкие места (по профилированию baseline)

1. **SaaS Billing & Vault (`src/commercial/billing.rs`, `src/commercial/vault.rs`)**: на каждый `Meter::reserve_at` выполнялись 3× O(N) скана `Ledger.entries`, полная пере-сериализация всех исторических бакетов в JSON и выделение отдельного 8 MiB `Zeroizing<Vec<u8>>` в `Vault::seal` (на 10 000 бакетах — 37 аллокаций, 5,53 MiB выделений и 3,43 MiB peak на каждую запись), а также `File::open(&self.dir)` и повторный SHA-256/Base64/AAD на каждом вызове.
2. **AccessRegistry (`src/config.rs` → `src/config/registry_source.rs`)**: на каждый вызов `RegistrySource::load` выделялся новый `Vec<u8>` (11 аллокаций / 65,5 KiB на 100 акторах) даже при неизменном файле, 7 отдельных `Arc` клонировались при передаче источника, а конкурирующие `load_async()` ставили множество параллельных задач `spawn_blocking`. В `src/control/server/tools.rs` вызывался синхронный `self.registry.load()` прямо на worker-потоке Tokio.
3. **OAuth / JWT / HTTP / MCP (`seller_oauth`, `src/auth.rs`, `src/http.rs`, `src/server/tool_output.rs`)**: `SellerGrant::access_token()` на каждый вызов шёл через `spawn_blocking` → чтение диска → AES-256-GCM → парсинг JWT; `Json<T>::into_call_tool_result` делал лишний полный обход `Value`-дерева для проверки верхнего лимита `CallToolResult` и 12+ реаллокаций буфера роста `Vec`; `x-request-id` аллоцировал `String`, `OAuth discovery` сериализовался на каждый запрос, а `OzonMcp::call_tool` вычислял telemetry dimensions даже при выключенной телеметрии.
4. **Marketplace API & Collectors (`marketplace_quota.rs`, `analytics_cache.rs`, `seller_stock_report.rs`, `collector_service`, `finance-collector`)**: `QuotaKey` аллоцировал `String`/base64 `Vec`/`Claims` на каждый запрос; `wb::validate_items` строил `BTreeSet` (167 аллокаций) и выполнял квадратичный `slice::contains`; сборщики пересоздавали `reqwest::Client` (теряя HTTP/2 connection pool) на каждом кванте/тике; горячие типы ошибок (`OzonError`, `AttemptFailure`, `AttemptOutcome`) и `Option<ToolCallReceipt>` имели завышенный размер на стеке.

### Сводная таблица измерений (До / После)

| Компонент | Метрика | До (`d9afc3c`) | После (`feat/performance-engineering`) | Изменение | Метод измерения | Ограничения |
|---|---|---:|---:|---:|---|---|
| SaaS Billing (`10` бакетов, `1.47 KiB`) | Heap allocs / bytes (peak) | 27 / 7 080 B (4 053 B) | 2 / 249 B (249 B) | **−92,6% allocs / −96,5% B** | `allocation-counter` (`--release`) | Реальный `file.sync_all()` + `dir.sync_all()` сохранён; p50 ~8,2 мс (APFS `fsync`) |
| SaaS Billing (`100` бакетов, `13.4 KiB`) | Heap allocs / bytes (peak) | 30 / 47 722 B (30 359 B) | 2 / 249 B (249 B) | **−93,3% allocs / −99,5% B** | `allocation-counter` (`--release`) | То же; устойчивый steady-state после прогрева scratch |
| SaaS Billing (`1 000` бакетов, `133 KiB`) | Heap allocs / bytes (peak) | 34 / 658 942 B (395 819 B) | 2 / 249 B (249 B) | **−94,1% allocs / −99,96% B** | `allocation-counter` (`--release`) | p50 ограничен APFS `fsync` (~8,2–8,4 мс) |
| SaaS Billing (`10 000` бакетов, `1.33 MiB`) | Heap allocs / bytes (peak) | 37 / 5 525 958 B (3 427 827 B) | 2 / 249 B (249 B) | **−94,6% allocs / −99,995% B** | `allocation-counter` (`--release`) | O(1) по памяти и аллокациям независимо от числа бакетов |
| SaaS Billing (`10 000` бакетов, `1.33 MiB`) | p95 latency / ops/s (с `fsync`) | 12,82 мс / 95,3 ops/s | 10,07 мс / 106,3 ops/s | **−21,4% p95 / +11,5% ops/s** | 20 итераций (`--release`, APFS) | Неустранимая стоимость 2× `fsync` + AES-256-GCM 1.33 MiB |
| `RegistrySource::load` (100 акторов, неизм.) | Heap allocs / bytes (peak) | 11 / 65 504 B (49 152 B) | **0 / 0 B (0 B)** | **−100%** | `allocation-counter` (`--release`) | При изменении файла выделяется новый снимок |
| `RegistrySource::load` (100 акторов, неизм.) | p50 / p95 / p99 | 31,58 / 36,92 / 58,33 мкс | 26,67 / 30,12 / 45,54 мкс | **−15,5% / −18,4% / −21,9%** | 200 итераций (`--release`) | Полное чтение байтов сохранено ради мгновенного отзыва прав |
| `Json<OzonResult>` (`tool_output`, 2 000 SKU) | p50 / p95 | 1 255,4 / 1 774,1 мкс | 852,4 / 1 076,2 мкс | **−32,1% / −39,3%** | 20 итераций (`--release`) | Режим `ToolTextContent::Json`; p99 и throughput не выделялись отдельно (20 итераций) |
| `Json<OzonResult>` (`tool_output`, 2 000 SKU) | Heap allocs / bytes (peak) | 25 / 521 131 B (390 878 B) | 13 / 247 212 B (247 176 B) | **−48,0% / −52,6% (−36,8% peak)** | `allocation-counter` (`--release`) | Точное совпадение лимитов с `rmcp::Json` и ранний обрыв для typed struct подтверждены тестами |
| `QuotaKey::wb` (JWT + SHA-256) | p50 / p95 | 1,08 / 1,17 мкс | 0,46 / 0,46 мкс | **−57,4% / −60,7% (2,3×)** | 500 итераций (`--release`) | Zero-alloc для неэкранированного JWT payload ≤ 2 KiB; `Cow<'a, str>` + fallback на `Vec` для > 2 KiB |
| `QuotaKey::wb` | Heap allocs / bytes | 3 / 163 B | **0 / 0 B** | **−100%** | `allocation-counter` (`--release`) | `[u8; 64]` на стеке (64 B stack, 0 heap) |
| `QuotaKey::ozon_seller` | p50 / p95 | 0,71 / 0,75 мкс | 0,12 / 0,17 мкс | **−83,1% / −77,3% (5,9×)** | 500 итераций (`--release`) | Zero-alloc, `Copy` |
| `QuotaKey::ozon_seller` | Heap allocs / bytes | 1 / 64 B | **0 / 0 B** | **−100%** | `allocation-counter` (`--release`) | То же для `ozon_performance` и `wb_service` |
| `wb::validate_items` (1 000 строк × 1 000 фильтров) | p50 / p95 | 231,9 / 278,2 мкс | 52,8 / 55,2 мкс | **−77,2% / −80,2% (4,4×)** | 50 итераций (`--release`) | `HashSet::with_capacity` вместо `BTreeSet` и O(N×M) `contains` |
| `wb::validate_items` (1 000 строк × 1 000 фильтров) | Heap allocs | 167 | **3** | **−98,2%** | `allocation-counter` (`--release`) | Выше peak на 37 KiB из-за предвыделения 3 плоских таблиц |
| `AnalyticsCache` (256 записей) | Hit p50 | 0,12 мкс | 0,08 мкс | **−33,3%** | 200 итераций (`--release`) | Конкурентные читатели через `std::sync::RwLock`, детерминированное вытеснение по `(expires_at, seq)` |
| HTTP `steady_8x100` (`max_sessions=8`, 2 561 req) | Peak RSS (рост) / CPU Δ | 28 448 KiB (+5 744) / 0,22 с | 19 264 KiB (+720) / 0,21 с | **−32,3% RSS (−87,5% рост) / −4,5% CPU** | `mcp-session-load-smoke.py`, 3 серии | p50 0,55→0,56 мс, p95 1,31→1,30 мс, p99 1,67→1,80 мс, ~11,0k req/s (упор в Python-клиент); FDs 13→13 |
| HTTP `concurrent_32x30` (`max_sessions=64`, 3 449 req) | Peak RSS (рост) / CPU Δ | 31 920 KiB (+7 104) / 0,28 с | 22 608 KiB (+1 104) / 0,27 с | **−29,2% RSS (−84,5% рост) / −3,6% CPU** | `mcp-session-load-smoke.py`, 3 серии | p50 2,08→2,09 мс, p95 5,61→5,54 мс, p99 7,98→7,68 мс, 10,9k→11,1k req/s; FDs 13→13 |
| HTTP `overload_32x3_cap8` (`max_sessions=8`, 305 req, 72×503) | Peak RSS / CPU Δ / p50 / p95 / p99 / req/s | 53 392 KiB / 0,07 с / 3,29 / 15,52 / 20,98 мс / 1 396 | 26 240 KiB / 0,04 с / 3,37 / 14,41 / 17,17 мс / 1 465 | **−50,9% RSS / −42,9% CPU / −7,2% p95 / −18,2% p99 / +4,9% rps** | `mcp-session-load-smoke.py --expect-overload`, 3 серии | 8/32 успех, 24/32 контролируемый `503 Retry-After: 1`, 0 ошибок, recovery OK, FDs 13→13, SIGTERM 0 |

### Устранённые аллокации и глубокие копирования

- **SaaS Billing & Vault (`src/commercial/billing.rs`, `src/commercial/vault.rs`)**:
  - Устранены 3× O(N) линейных обхода (`totals`, `retain`, `find`) за счёт `BucketIndex`, инкрементального `totals_cache`, `max_day` и `last_pruned_month`.
  - Устранена повторная `serde_json`-сериализация исторических бакетов (кэш `stable_prefix: Zeroizing<Vec<u8>>` с побайтовой эквивалентностью `reservations/v1`), повторное выделение 2-го 8 MiB `Zeroizing<Vec<u8>>` в `Vault::seal` (заменено на `put_spec_in_place` + `seal_in_place_append_tag` в повторно используемый `scratch`), 2× SHA-256/Base64/AAD-аллокации (`SlotSpec`), `format!("{market}:{endpoint}")` (предварительно разбитая таблица `route_charges`) и `File::open(&self.dir)` (кэшированный `dir_fd` внутри `WriterLease`, без лишнего FD у read-only `Vault<()>`).
- **AccessRegistry, JWT, OAuth и HTTP (`src/config/registry_source.rs`, `src/auth.rs`, `src/auth/jwks.rs`, `src/http.rs`, `src/http/metrics.rs`, `src/http/discovery.rs`, `src/server.rs`, `src/server/tool_output.rs`, `crates/mcp-ozon-client/src/seller_oauth/`)**:
  - `RegistrySource` свёрнут в `Arc<RegistrySourceInner>` (1 `Arc::clone` вместо 7), переиспользует `read_buf` (0 аллокаций на неизменившемся файле), кэширует флаг `jwt_oidc_validated` и коалесцирует конкурирующих ожидающих в `load_async()` в одну *следующую* блокирующую загрузку (строгая линеаризуемость, отмена лидера и распространение ошибок покрыты тестами).
  - `JwtAuthenticator` свёрнут в `Arc<JwtAuthenticatorInner>` с предвычисленным `challenge_base`, а `JwksCacheState` переведён с `tokio::sync::RwLock` на `std::sync::RwLock` (блокировка не пересекает `.await`) с устранением двойного чтения при промахе (структурная оптимизация без отдельного изолированного микробенчмарка).
  - `SellerGrant` получил версионированный in-memory кэш `Arc<SecretToken>` через `TokenStore::version()` (`AtomicU64`-генерация в `Vault`): валидный токен отдаётся без `rotation`-мьютекса, `spawn_blocking`, чтения диска, AES-256-GCM и разбора JWT; запись кэшируется только при строгом совпадении инкремента `version_before + 1` под удержанием `rotation`, а любой промах/отзыв немедленно очищает и зануляет `SecretToken`.
  - `SessionOwners` переведён с `Mutex` на `tokio::sync::RwLock` с `Box<str>` ключами/значениями; `x-request-id` кодируется в стековый `[u8; 32]` без `String`; `/.well-known/oauth-protected-resource` отдаёт предсериализованные `Bytes`.
  - `Json<T>::into_call_tool_result` для уже материализованных `Value`-обёрток (`OzonResult`, `WbResult`, …) устраняет повторную сериализацию `Value`-дерева при проверке лимита `CallToolResult` (алгебра `Value::Null` 4 байта) и 12+ реаллокаций `Vec` за счёт предвыделенного `BoundedVecWriter` (с ограниченной оценкой размера `estimate_json_bytes_bounded`); для произвольных типизированных структур сохранён предварительный `serialized_len` до `serde_json::to_value` (ранний отказ без материализации `Value`); `take_owned_trees` переведён с `Vec` на стековый `[Option<...>; 2]`.
  - В `OzonMcp::call_tool` вычисление `tool_telemetry_dimensions` (4 линейных скана и копии `String`) пропускается, когда телеметрия отключена; в `ControlMcp` (`src/control/server/tools.rs`) убран блокирующий `self.registry.load()` на worker-потоке Tokio (заменён на `load_async().await`).
- **Marketplace API, кэш и коллекторы**:
  - `QuotaKey` переведён на стековый `[u8; 64]` + декодирование JWT payload ≤ 2 KiB на стеке с `sid: Cow<'a, str>` (0 heap-аллокаций на неэкранированных JWT и полная совместимость с экранированным JSON и payload > 2 KiB).
  - `ReportCollectorConfig` (`source_seller`, `resolve_wb_scheduled`, `resolve_wb_history`) и `finance-collector` (`access::verify_identity`) переиспользуют `OzonClient`/`WbClient` и их HTTP/2 connection pools вместо создания нового `reqwest::Client` на каждую страницу/квант (с сохранением проверок lease, политики и SHA-256 отпечатка ключа с диска на каждый вызов; структурная оптимизация без отдельного микробенчмарка TLS/HTTP).
  - `wb::seller_stock_report::validate_items` переведён на `HashSet::with_capacity` (вместо `BTreeSet` и квадратичного `slice::contains`); `postgres_collector::collect_i64`/`collect_optional_i64` предвыделяют `Vec::with_capacity`, а `insert_finance_facts` заимствует `&str` категории вместо `.to_owned()`.

### Обоснованные оставшиеся `clone`

- `AnalyticsCache::insert` и `OzonClient` cache hit: `Arc::new(value.clone())` / `value.as_ref().clone()` сохранены, поскольку вызывающий слой MCP мутирует `serde_json::Value` на месте для редактирования PII (`redact_marketplace_pii`) и не может разделять мутабельное дерево между разными вызовами.
- `RegistrySource::load` при *изменившемся* `access.json`: `buf.clone()` выполняется только при фактическом изменении файла на диске, чтобы сохранить эталонные байты в `CachedRegistry` отдельно от переиспользуемого `read_buf`.
- `Meter::reserve_at` при создании *нового* бакета (редкий путь): владение строками `account`, `route`, `version` необходимо для сериализуемого `Bucket` в `Ledger.entries`.
- `JwtAuthenticator::challenge`: возврат `Option<String>` закреплён публичной сигнатурой метода.
- `Arc::clone(&handle)` для явного разделяемого владения (проверяется `-D clippy::clone_on_ref_ptr`).

### Изменение размеров типов (`std::mem::size_of`, 64-bit `arm64`)

| Тип | До | После | Изменение | Причина |
|---|---:|---:|---:|---|
| `OzonError` | 72 B | **56 B** | **−22,2%** | `Box<str>` / `Option<Box<str>>` в `Server` и `RateLimited` |
| `Result<Value, OzonError>` | 72 B | **56 B** | **−22,2%** | Уменьшение `OzonError` |
| `OzonReportSourceError` | 24 B | **16 B** | **−33,3%** | `Box<String>` в редком варианте `InvalidSalesResponse` |
| `Option<ToolCallReceipt>` | 16 B | **8 B** | **−50,0%** | Niche optimization (`NonZeroI64` вместо `i64`) |
| `AttemptFailure` (внутр. `OzonClient`) | 88 B | **24 B** | **−72,7%** | `Box<OzonError>` в state machine циклов повтора |
| `AttemptOutcome` (внутр. `WbClient`) | 80 B | **32 B** | **−60,0%** | `Box<WbError>` в ветке `Retry` |
| `RequestRegistry` (внутр. `OzonMcp`) | 32 B | **24 B** | **−25,0%** | `Failed(Box<str>)` вместо `Failed(String)` |
| `QuotaKey` | 24 B stack + 64 B heap | **64 B stack + 0 B heap** | **−24 B всего, 0 allocs** | Стековый `[u8; 64]`, `Copy` |

### Отвергнутые оптимизации и причины

- **Зашифрованный append-only WAL для `reservations/v1`**: отвергнут как несовместимый с ADR 0006 (`reservations/v1` — единый зашифрованный JSON-снимок, читаемый `Vault<()>`/`tenant usage`, `rewrap` и проверками `record_size == persisted_bytes`); кэш `stable_prefix` + in-place `scratch` устранил 99,995% аллокаций без смены формата.
- **Раннее освобождение `lane.writer` в `Meter::Reservation` до `DatabaseQuota::settle()`**: отвергнуто после независимого ревью, поскольку удерживаемый в PostgreSQL 6-секундный `hold_until` требует сериализации однопроцессных вызовов до завершения `settle()`, иначе конкурирующий вызов того же `QuotaKey` получает ложный `QuotaError::Limited` (~6 с), а `cancel_before_send()` теряет гарантию немедленной отправки компенсации без окна отмены.
- **Перевод `AnalyticsCache` с `HashMap` на `BTreeMap<Box<str>, Entry>`**: отвергнут, т.к. `--release`-бенчмарк показал регрессию `insert_evict` p50 `15,92 → 19,21 мкс` / p95 `19,33 → 30,46 мкс`; оставлен `HashMap<String, Entry>` под `std::sync::RwLock` с детерминированным `seq: u64`.
- **Кэширование `access.json` по `(ino, size, mtime)`**: отвергнуто из-за грубой гранулярности `mtime` (1–4 мс) и возможных in-place правок той же длины, что нарушает требование мгновенного отзыва прав.
- **Отключение `fsync` в биллинге**: категорически запрещено гарантиями durable reservation до отправки.
- **Замена `SessionOwners` на `std::sync::RwLock`**: отвергнута, т.к. белый-ящик тест `pruning_cannot_race_a_new_session_into_the_owner_map` удерживает блокировку на том же потоке при ручном `poll` — использован `tokio::sync::RwLock`, дающий конкурентные чтения без регрессии тестов.
- **Добавление сторонних крейтов (`criterion`, `arc-swap`, `smallvec`, `compact_str`)**: отвергнуто; стандартные `RwLock`/`Box<str>`/`[u8; N]` и уже зафиксированный в `Cargo.lock` `allocation-counter 0.8.1` дали измеримый выигрыш без роста графа зависимостей.

### Оставшиеся технические ограничения

- Задержка `Meter::reserve_at` (~8–10 мс на APFS) определяется неустранимой длительностью двух синхронных `fsync` (временный файл + каталог) и шифрованием 1.33 MiB при 10 000 бакетах.
- `DatabaseQuota` использует один `SupervisedClient` на процесс и удерживает `lane.writer` через `hold -> persist -> settle` для сериализации 6-секундных `hold_until` в PostgreSQL; переход на per-key блокировки или пул соединений требует отдельной верификации на уровне строк БД.
- Локальные loopback-замеры `mcp-session-load-smoke.py` на macOS arm64 упираются в накладные расходы Python-клиента (~11k req/s) и не заменяют Linux amd64 staging SLO с TLS, IdP и внешними API; для структурных оптимизаций (`JwtAuthenticator`, `SellerGrant` cache, переиспользование HTTP-клиентов сборщиков) отдельные wall-clock ускорения на боевом трафике не заявляются.

### Постоянный контроль регрессий в CI

- **Обязательно на каждый PR (детерминированно, без flakiness и debug-таймингов)**: `./scripts/perf-regression-gate.sh --deterministic` (в job `Rust 1.100.1`, включённом в `Production Readiness Gate`) проверяет жёсткие бюджеты heap-аллокаций (`allocation-counter`), бюджеты `size_of` (`tests/perf_type_sizes.rs`) и инварианты coalescing/отмены/кэширования/отзыва, публикуя сводку в `$GITHUB_STEP_SUMMARY` и артефакт `target/perf-deterministic-report.txt`. Дополнительно `Hardened container` проверяет `--ci-budget` (p95/p99, 503 перегрузки, восстановление) и 90-секундный `soak.sh` (RSS ≤ +64 MiB, FDs ≤ +32).
- **Планово / вручную (`schedule` и `workflow_dispatch`)**: `./scripts/perf-regression-gate.sh --release-bench` запускает `--release`-серии по всем критическим путям (включая 10..10 000 бакетов биллинга), сравнивает результаты с [`config/perf-baseline.json`](../config/perf-baseline.json) и сохраняет отдельный отчёт `target/perf-release-report.txt` (не перезаписывая детерминированный отчёт), а `test-session-bursts.sh` прогоняет k6 на 10/100/1000 VU.

## Пороги регрессии в CI

Два прогона [контейнера](../scripts/test-hardened-container.sh) с восемью
слотами используют `--ci-budget`. Время измеряется для HTTP-запросов завершённых
сессий, включая DELETE. Пробы здоровья, отказы и проверка восстановления учитываются
отдельно. Тест удерживает сессии до завершения всех рабочих потоков.

| Профиль | Успех | Допустимые 503 на initialize | p95, мс | p99, мс |
|---|---:|---:|---:|---:|
| 8 клиентов × 5 list_members | 8/8 | 0 | ≤ 50 | ≤ 150 |
| 32 клиента × 3 tools/list | 8/32 | 24 | ≤ 150 | ≤ 400 |

Обязательны Retry-After 1 при перегрузке, отсутствие выданной сессии при отказе,
закрытие всех открытых сессий без повторных ID и успешное восстановление.
Пороги заданы с запасом по измерениям из PR #205. Они ограничивают регрессию
на стенде CI. Целевой SLO для клиентского трафика требует отдельного измерения.

В PR [soak.sh](../tests/load/soak.sh) после прогрева выполняет серии по 800 локальных
вызовов в течение 90 секунд. В ручном и еженедельном запуске проверка длится 10 минут.
В отчёте фиксируются начальные и пиковые значения. Допускаются рост RSS до 64 МиБ, рост числа дескрипторов до 32
и p95 до 100 мс без ошибок. На отдельном стенде с тем же контейнером `mcp-ozon-ci`
и портом 8787 можно задать `MCP_SOAK_SECONDS=86400 bash tests/load/soak.sh`
(до 259200 секунд). GitHub PR этого прогона не ждёт.

[Стресс-тест k6](../tests/load/mcp-sessions.js) использует 64 слота. Для 10, 100 и
1000 VU минимальная доля завершённых циклов составляет 100%, 45% и 10%, а пределы
p95 успешного цикла составляют 250, 1000 и 4000 мс соответственно. Для каждого
уровня обязательны все итерации, отсутствие неожиданных ошибок и восстановление.
Это нижние границы для короткой синтетической перегрузки, без внешнего API.

## Измерения 24 декабря 2026 года

Обе версии запускались по одному обновлённому сценарию. На каждый уровень нагрузки создавался новый изолированный контейнер с 2 CPU, 768 МиБ памяти, лимитом 256 PID и 64 сессиями. Клиент k6 2.4.0 работал в отдельном контейнере той же сетевой области. На каждого виртуального клиента приходится три попытки без повторов. Исходная версия `b836d9d` измерена один раз, итоговая версия на обновлённом Alpine — трижды. В таблице приведены суммы по сериям.

| Версия | Клиенты | Попытки | Завершено | 503 при открытии | Ошибки | Ошибки DELETE¹ | Восстановление | p95 цикла², мс |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Исходная | 10 | 30 | 30 | 0 | 0 | 0 | 1/1 | 87,65 |
| Итоговая | 10 | 90 | 90 | 0 | 0 | 0 | 3/3 | 59,0 |
| Исходная | 100 | 300 | 77 | 168 | 55 | 17 | 1/1 | 409,2 |
| Итоговая | 100 | 900 | 544 | 356 | 0 | 0 | 3/3 | 494,0 |
| Исходная | 1000 | 3000 | 214 | 517 | 2269 | 6 | 0/1 | 1360,0 |
| Итоговая | 1000 | 9000 | 1428 | 7572 | 0 | 0 | 3/3 | 2190,0 |

¹ Ошибки DELETE включены в неожиданные ошибки. Восстановление требует готовности сервера, нового полного цикла и 404 при последующем обращении к закрытой сессии.

² Для успешных циклов показана медиана значений p95 отдельных серий. В длительность входит разбор ответа в k6. Отклонённые запросы исключены. Это не p95 всей смеси HTTP-запросов.

При 1 000 клиентах доля непредвиденных ошибок снизилась с 75,6% до нуля, а p95 завершённого цикла вырос с 1,36 до 2,19 с. Общий p95 HTTP с учётом отказов снизился с 8 980 до 221,2 мс. Это отражает в том числе быстрые ответы 503. В итоговой версии успешно завершились 15,9% попыток. Ещё 84,1% получили контролируемый отказ при открытии. Все три проверки восстановления после перегрузки прошли. При 100 клиентах доля завершённых циклов составила 60,4%. На оценку задержек влияет общий хост Docker Desktop. Это короткие всплески, без внешнего TLS, IdP и запросов к маркетплейсам.

В сценарии на момент замера недостаточно получить HTTP 200. Ответы должны содержать ожидаемые JSON-RPC ID и версию протокола, каталог должен включать `list_members`, а сессию необходимо закрыть. HTTP 503 считается контролируемым только на initialize при `Retry-After: 1` без выдачи сессии. При 10 клиентах требуются все 30 завершений. На стрессовых уровнях порог проверяет наличие завершённых циклов, отсутствие неожиданных ошибок и восстановление. Целевой процент успешных сессий для production не установлен.

### Вызовы инструмента в открытой сессии

[Штатный тест](../scripts/mcp-session-load-smoke.py) запускался с аргументами `--mode local --clients N --calls 100` в сетевой области того же изолированного сервера. Для 100 клиентов использован `--expect-overload`. Три серии на каждое сочетание нагрузки и версии, отдельный контейнер для каждой серии. Каждый клиент запрашивал список сотрудников фиктивного реестра через `tools/call`. Столбец p95 показывает медиану по трём сериям и включает служебные запросы. При сравнении нужно учитывать разное число принятых сессий и нагрузку от параллельного запуска тестов с покрытием.

| Версия | Клиенты | Завершено | Открыто | Отказы в обычном режиме | Ожидаемые отказы в стресс-режиме | p95 HTTP, мс |
|---|---:|---:|---:|---:|---:|---:|
| Исходная | 10 | 30/30 | 30 | 0 | 0 | 5,11 |
| Итоговая | 10 | 30/30 | 30 | 0 | 0 | 4,83 |
| Исходная | 32 | 96/96 | 96 | 0 | 0 | 17,36 |
| Итоговая | 32 | 96/96 | 96 | 0 | 0 | 17,67 |
| Исходная | 64 | 143/192 | 185 | 49 | 0 | 27,72 |
| Итоговая | 64 | 189/192 | 189 | 3 | 0 | 36,54 |
| Исходная | 100 | 143/300 | 192 | 0 | 157 | 29,53 |
| Итоговая | 100 | 192/300 | 192 | 0 | 108 | 37,54 |

В итоговой версии все открытые сессии выполнили по 100 вызовов `list_members` и закрылись. Повторных идентификаторов и незакрытых сессий нет. Строгий тест с 64 клиентами вернул ненулевой код в каждой серии из-за одного HTTP 503 на открытии в каждой из них. Дополнительные три диагностические серии на 64 клиентах завершились без отказов. Установить, какой именно лимит сработал в исходных сериях, не удалось. Максимум хранимых сессий не гарантирует такую же пропускную способность одновременного открытия. Результаты не измеряют чтение базы, обязательную запись аудита или время внешних API.

[Архитектурное ревью и результаты анализаторов](code-review-2026-12-24.md)

## Условия и воспроизведение

Команды ниже предназначены для Bash из корня проекта на Linux amd64. Локальный образ итоговой серии имеет тег `mcp-ozon:review-server-1224`. Для новой сборки задайте `MCP_LOAD_IMAGE` с её тегом. Лимиты контейнера 2 CPU, 768 MiB и 256 PID. В приложении установлено 64 сессии и idle timeout 90 с. k6 2.4.0 подключался к loopback из сетевой области контейнера, созданного с `--network none`. Использовался встроенный фиктивный реестр.

Сценарий выполняет `initialize`, `notifications/initialized`, `tools/list` и `DELETE`. По три итерации на каждого виртуального клиента. Запросы к маркетплейсам в сценарии отсутствуют. Успешная сессия требует ответа на каждую операцию. Отказ HTTP 503 на `initialize` учитывается отдельно. HTTP error rate включает эти отказы.

```bash
(
set -eu
status=0
for clients in 10 100 1000; do
  name="mcp-load-$clients-$$"
  docker run -d --rm --name "$name" --network none --read-only \
    --tmpfs /tmp:size=16m,mode=1777 --cap-drop ALL \
    --security-opt no-new-privileges=true --cpus 2 --memory 768m \
    --pids-limit 256 --stop-timeout 70 \
    -e RUST_LOG=error -e MCP_ACTOR_ID=admin -e MCP_DEV_ALLOW_NON_LOOPBACK=true \
    -e MCP_MAX_SESSIONS=64 -e MCP_SESSION_IDLE_TIMEOUT_SECONDS=90 "${MCP_LOAD_IMAGE:-mcp-ozon:review-server-1224}"
  trap 'docker stop --timeout 70 "$name" >/dev/null 2>&1 || true' EXIT
  ready=false
  for _ in {1..30}; do
    if docker exec "$name" wget -q -O /dev/null http://127.0.0.1:8787/readyz; then ready=true; break; fi
    sleep 1
  done
  if [[ "$ready" != true ]]; then echo "MCP readiness timeout" >&2; exit 1; fi
  docker run --rm --cap-drop ALL --security-opt no-new-privileges=true --network "container:$name" \
    -v "$PWD/tests/load/mcp-sessions.js:/test.js:ro" \
    -e K6_NO_USAGE_REPORT=true -e MCP_LOAD_PORT=8787 -e MCP_LOAD_CLIENTS="$clients" \
    grafana/k6:2.4.0 run /test.js || status=1
  docker stop --timeout 70 "$name"
  trap - EXIT
done
exit "$status"
)
```

Блок выполняет одну серию на каждом уровне. Для трёх серий его нужно повторить трижды. В локальных замерах бинарник k6 2.4.0 запускался внутри контейнера Rust. Пример выше использует готовый образ k6 той же версии.

## Архивный замер 5 декабря 2026 года

Ревизия `73aff5b`, Docker Desktop, Linux amd64. Ранний сценарий отличался от текущего.

| Виртуальные клиенты | Запросы | HTTP req/s | p50, мс | p95, мс | p99, мс | HTTP ошибки | Ошибки сценария | 503 при открытии |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 121 | 2547,43 | 1,90 | 6,67 | 8,98 | 0% | 0% | 0 |
| 100 | 676 | 5628,10 | 4,28 | 20,11 | 22,72 | 42,46% | 21,00% | 175 |
| 1000 | 3682 | 122,30 | 5,40 | 8995,60 | 9959,16 | 76,26% | 75,20% | 541 |

После прогона SIGTERM завершил контейнер с кодом 0 без OOM. На 100 и 1000 клиентах порог ошибок сценария нарушен. На 1000 клиентах также зарегистрированы тайм-ауты запросов. HTTP req/s учитывает и отказавшие операции. Это короткий burst по loopback. Устойчивый throughput, TLS, настоящий IdP и задержки API из этих результатов не следуют. Для приёмки нужны повторные замеры на staging, целевой профиль и согласованные SLO. [Нагрузочный сценарий](../tests/load/mcp-sessions.js).
