# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Maintained fork of `mikemadisonweb/yii2-rabbitmq` — a Yii2 extension providing RabbitMQ producers/consumers, adding multi-connection registration fixes, Redis-based semaphore concurrency limits, and worker-process robustness (signal handling, reconnect retry). The package is named `albertwill/yii2-rabbitmq`, but **all code keeps the original `mikemadisonweb\rabbitmq` namespace** — search by that namespace, not the package name.

The repo is developed in-place inside the `yii2-dev` app's `vendor/` directory. It has its own gitignored `vendor/`; `tests/bootstrap.php` prefers the local vendor and falls back to the outer project's vendor, so tests run standalone or nested.

## Commands

```bash
composer install --no-interaction    # deps (local vendor/ already present on this machine)

# Run all tests (from repo root)
php vendor/bin/phpunit

# Run without coverage (faster; phpunit.xml.dist otherwise always writes clover logs)
php vendor/bin/phpunit --no-coverage

# Single file / single test method
php vendor/bin/phpunit tests/components/ConsumerTest.php
php vendor/bin/phpunit --filter testConsume tests/components/ConsumerTest.php
```

No lint script, no Makefile. PHPUnit 9.5, PHP >= 7.1 (the dev machine has MAMP PHP 8.5.12 as the default `php` in interactive shells and 7.4.33 alongside — check `php -v` before reporting a version, non-interactive shells may resolve to 7.4.33; pass the full binary path to pick one).

### Live-service tests & env vars

Unit tests are fully mocked and need nothing. Integration/benchmark tests connect to real RabbitMQ/Redis and **auto-skip** when unavailable — a green run may mean skipped integration tests; use `PHPUNIT_VERBOSE=1` to see skip reasons.

- Connection config priority: `tests/config.local.php` (gitignored; template `tests/config.local.php.example`) → env vars → defaults.
- Env vars: `RABBITMQ_HOST/PORT/USER/PASSWORD/VHOST`, `REDIS_HOST/PORT/DATABASE/PASSWORD`.
- `SKIP_CLEANUP_QUEUES_EXCHANGES=1` keeps integration test queues/exchanges for inspection.
- `tests/config.local.php` contains real credentials — never commit, quote, or log them.

## Architecture

Two root classes wire everything into Yii2:

- **`Configuration.php`** — registered as app component `rabbitmq`. Holds the user config sections (`connections`, `exchanges`, `queues`, `bindings`, `producers`, `consumers`, `logger`, `semaphore`), validates them, merges with the `DEFAULTS` const lazily, and exposes DIC factory getters. Service names: `rabbit_mq.connection.%s` / `rabbit_mq.consumer.%s` / `rabbit_mq.producer.%s` / `rabbit_mq.routing.%s` and `rabbit_mq.logger`.
- **`DependencyInjection.php`** — auto-bootstrapped via composer `extra.bootstrap`. Registers the Logger, one lazy connection + Routing singleton per connection, and Producer/Consumer singletons. Fork-specific: `getRoutingConfigByConnName()` isolates queues/exchanges/bindings per connection (the multi-connection fix); `createSemaphore()` merges global `semaphore` config with per-consumer overrides and builds the Redis key `rabbitmq:semaphore:{Yii::$app->id}:{consumer_name}` (null when limit <= 0); static `renewConnection()` re-registers the connection singleton (used by Producer reconnect).

### Consumer lifecycle (`components/Consumer.php` — the core file)

`consume()` flow: `acquireSemaphore()` (blocking wait loop; a signal interrupt exits cleanly) → `setup()` (auto-declare, QoS, basic_consume) → `waitForMessage()` loop with `pcntl_signal_dispatch()` → `finally { releaseSemaphore() }`. `Consumer::__destruct()` acts as a fallback cleanup when business callbacks call `exit()` / `die()` / `Yii::$app->end()` (which skip `finally` and `SIGTERM`): it first calls `ConsumerHeartbeat::disarm()` on any active callback heartbeat (canceling `SIGALRM` without re-queuing/unblocking deferred `SIGTERM`/`SIGINT`/`SIGHUP`), then releases any still-held semaphore (clearing `semaphoreAcquired` before Redis I/O, guarding against `pcntl_fork()` children via owner PID, and catching `\Throwable` around both `release()` and debug logging), then calls `parent::__destruct()`. Hard kills (`kill -9`, OOM, segfault) bypass destructors and still rely on `ZsetSemaphore`'s `ttl` auto-reclaim.

- Callbacks implement `ConsumerInterface::execute(AMQPMessage $msg)` returning `MSG_ACK` / `MSG_REJECT` (drop) / `MSG_REQUEUE`; exceptions are rethrown unless `proceed_on_exception`.
- Signals (registered by the console controller): SIGTERM/SIGINT → stop; SIGHUP → restart with connection renewal but **semaphore preserved**. `heartbeatSemaphore()` refreshes the TTL after each wait. Fool-proofing: a slot holder's single `wait()` never exceeds the semaphore's renew interval (`Semaphore::getHeartbeatInterval()`, `ttl/3`); a longer or zero `idle_timeout` is waited in slices, renewing after each, while the idle timeout itself is still judged against `idle_timeout` via `lastActivityAt` — so `ttl` shorter than `idle_timeout` cannot lose the slot while idle.
- Callback AMQP heartbeat (`components/ConsumerHeartbeat.php`): when the connection's negotiated `heartbeat > 0` in CLI with `pcntl` (and not `AMQP_WITHOUT_SIGNALS`), `onReceive()` arms a `SIGALRM` timer at `floor(heartbeat / 2) + 1` (`1s` when `heartbeat <= 2`, strictly above `AbstractIO`'s `> heartbeat / 2` check to prevent skipping every second tick on even heartbeats like 30s/60s) via `pcntl_async_signals(true)` to call `$conn->checkHeartBeat()` during long callbacks. Preserves any caller `SIGALRM` handler/alarm/mask, temporarily masks and defers `SIGTERM`/`SIGINT`/`SIGHUP` (including signals already queued in PHP's pcntl queue prior to `start()`) when enabling async signals so `stopDaemon()`/`restartDaemon()` never re-enter mid-callback, guards `check()` against re-entrancy, wraps heartbeat `AMQPTimeoutException` and `AMQPRuntimeException`/`AMQPSocketException` into `AMQPIOException` in `check()` (so `waitForMessage()` reconnects rather than misclassifying as `idle_timeout` or crashing), and rethrows transport failures before `sendResult()` (never suppressed by `proceed_on_exception`) and after `stop()`. Does **not** touch Redis semaphore inside `SIGALRM`.
- Reconnect: `waitForMessage()` classifies closed-connection vs closed-channel exceptions into `mqClosedException()` (retry loop bounded by `max_reconnect_attempts`, `reconnect_delay`) and `channelClosedException()` (fresh channel + re-setup).

### Semaphores (`components/semaphore/`)

Redis-backed consumer concurrency limits. Abstract `Semaphore` provides Lua execution (`yii\redis\Connection::eval`), retry-on-SocketException, and `acquire_wait()` (jittered retries on `acquire_sleep`, minimum 1s, signal-interruptible). Two implementations: `ZsetSemaphore` (**default**; ZSET member=token, score=expiry timestamp, Redis `TIME` as unified clock — crashed slots auto-recycled after `ttl` by `ZREMRANGEBYSCORE` on acquire, heartbeat throttled to once per `ttl/3`, red warning on lost slot, key fallback `EXPIRE ttl*2`, auto-migrates legacy SET keys left by the removed `HashSemaphore`) and `IncrSemaphore` (INCR counter — lower overhead, no per-instance tracking). `HashSemaphore` was **removed** (whole-key TTL renewed by any live heartbeat meant crashed tokens never recycled); configuring it now fails validation. `ttl` must be at least 1.5× max single-message processing time under Zset (no heartbeat while a callback runs, and the last one may be up to `ttl/3` old — with the default 300s a single message must stay under about 200s). Switching implementations is a breaking key-type change — see README's Migration Guide. Sizing guidance lives in README.md's semaphore chapter.

### Supporting pieces

- `controllers/RabbitMQController.php` — console commands: `consume`, `restart-consume`, `publish` (STDIN), `declare-all/-exchange/-queue`, `delete-*`, `purge-queue`; registers the pcntl signal handlers.
- `components/Producer.php` — publish with one reconnect-and-retry on recoverable failures; non-string payloads auto-serialized under the `rabbitmq.serialized` header.
- `events/` — `before/after_consume` and `before/after_publish` events triggered on `Yii::$app->rabbitmq`, configured via `'on before_consume' => ...`.
- `helpers/CreateUnitHelper.php`, `models/RabbitPublishError.php`, `migrations/` — systemd unit generation for daemons, and failed-publish persistence with cron re-publish (documented in `README_advanced.md`, Chinese).

### Documentation triad

`README.md` = current API reference (config format, full options dump mirroring `Configuration::DEFAULTS`, breaking changes vs 1.x). `README_v1.md` = legacy 1.x API, historical only. `README_advanced.md` (Chinese) = advanced ops. Comments, commit messages, and test docs are largely Chinese.

## Testing conventions

- `tests/TestCase.php` is the base class: mock console app, reflection helpers, `loadExtension()` (required whenever a test touches `Yii::$container` singletons), `createSilentLogger()`.
- **Integration tests must recycle data**: record created queues/exchanges/Redis keys in static arrays and delete them in `tearDownAfterClass` (see `IntegrationRabbitMQTest`); new integration tests follow that pattern.
- `tests/components/semaphore/PerformanceSemaphoreTest.php` is a timing benchmark (~5s, acquire/release loops) — inherently load-sensitive; treat threshold flakiness as machine load before suspecting a code bug.
- `tests/TEST_COVERAGE_REPORT.md` (Chinese) documents suite scope.
