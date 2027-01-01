# Вклад в MCP Ozon

Подготовьте PR к `master`. Опишите сценарий, границы доступа и проверку результата. Для изменения контракта Ozon или Wildberries приложите ссылку на официальное описание, а в тестах используйте синтетические данные.

Используйте Linux или WSL2. `rust-toolchain.toml` задаёт версию Rust. Для PostgreSQL-тестов нужен Docker.

## Разработка через тесты

1. Начните изменение поведения с минимального теста. Запустите его на исходной реализации и проверьте причину падения. Для исправления дефекта воспроизведите именно ошибочный результат.
2. Реализуйте изменение, повторите тест и проведите рефакторинг. Для отказов доступа проверьте, что заглушка площадки не получила запрос.
3. Предпочитайте заимствование и перемещение. Обоснуйте глубокое копирование данных независимым временем жизни или требованиями API. Для общих владельцев используйте явный `Arc::clone`. При изменении кэша, фоновых задач или блокировок проверьте освобождение последнего владельца и поведение при отмене.
4. В PR приведите проверку до исправления и результат после него. Перечислите незапущенные проверки и оставшиеся замечания отдельно.

## Локальные проверки

```bash
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo clippy --locked --workspace --lib --bins --all-features -- -D clippy::clone_on_ref_ptr
./scripts/with-position-test-db.sh cargo test --locked --workspace --all-targets --all-features -- --include-ignored --test-threads=1
RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --all-features --no-deps
bash scripts/check-tracked-secrets.sh
cargo audit --deny warnings
cargo deny check
trivy fs --scanners vuln,secret,misconfig --severity HIGH,CRITICAL --exit-code 1 --skip-dirs target .
```

Для проверки перед выпуском используйте [полный набор CI](.github/workflows/ci.yml). Задание `Dependency security` проверяет секреты и зависимости. Задание `Hardened container` проверяет [собранные образы](scripts/ci-images.sh) и [работу контейнера](scripts/test-hardened-container.sh). Сохраняйте отчёты Semgrep, CodeQL и SonarQube для ревью.

Для инфраструктурных изменений запустите `actionlint` и ShellCheck. Для Redis запустите `bash scripts/test-private-redis.sh`, для MCP используйте [изолированный стенд нагрузки](docs/performance.md).

Вносите пользовательские изменения в раздел Unreleased [журнала изменений](CHANGELOG.md). Сохраняйте имена обязательных jobs. Описывайте изменения доверенных границ и долговременного состояния в [ADR](docs/adr/0005-protected-compose-delivery.md). Уязвимости сообщайте приватно по процедуре из [SECURITY.md](SECURITY.md).
