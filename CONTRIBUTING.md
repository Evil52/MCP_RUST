# Вклад в MCP Ozon

Подготовьте PR к `master`. Опишите сценарий, границы доступа и проверку результата. Для изменения контракта Ozon или Wildberries приложите ссылку на официальное описание, а в тестах используйте синтетические данные.

Используйте Linux или WSL2. `rust-toolchain.toml` задаёт версию Rust. Для PostgreSQL-тестов нужен Docker.

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
./scripts/with-position-test-db.sh cargo test --locked --workspace --all-targets --all-features -- --include-ignored --test-threads=1
cargo doc --locked --workspace --all-features --no-deps
```

Для инфраструктурных изменений запустите `actionlint` и ShellCheck. Для Redis запустите `bash scripts/test-private-redis.sh`, для MCP используйте [изолированный стенд нагрузки](docs/performance.md).

Вносите пользовательские изменения в раздел Unreleased [журнала изменений](CHANGELOG.md). Сохраняйте имена обязательных jobs. Описывайте изменения доверенных границ и долговременного состояния в [ADR](docs/adr/0005-protected-compose-delivery.md). Уязвимости сообщайте приватно по процедуре из [SECURITY.md](SECURITY.md).
