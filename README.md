RabbitMQ Extension for Yii2
==================
Wrapper based on php-amqplib library to incorporate messaging in your Yii2 application via RabbitMQ. Inspired by RabbitMqBundle for Symfony framework.

**Note**: This is a fork of [mikemadisonweb/yii2-rabbitmq](https://github.com/mikemadisonweb/yii2-rabbitmq) with the following enhancements:
- **Multi-connection isolation**: Each connection only declares the routing entries of its own producers and consumers — a queue belongs to a connection when a producer or consumer on it has the same `name`
- **Automatic reconnection**: Consumer and Producer automatically handle connection failures and reconnect
- **Semaphore support**: Control concurrent consumer instances in Kubernetes auto-scaling scenarios

This documentation is relevant for the version 2.\*, which require PHP version >=7.0. For legacy PHP applications >=5.4 please use [previous version of this extension](https://github.com/mikemadisonweb/yii2-rabbitmq/blob/master/README_v1.md).

[![Latest Stable Version](https://poser.pugx.org/albertwill/yii2-rabbitmq/v/stable)](https://packagist.org/packages/albertwill/yii2-rabbitmq)
[![License](https://poser.pugx.org/albertwill/yii2-rabbitmq/license)](https://packagist.org/packages/albertwill/yii2-rabbitmq)
[![Build Status](https://travis-ci.org/albertwill/yii2-rabbitmq.svg?branch=master)](https://travis-ci.org/albertwill/yii2-rabbitmq)
[![Coverage Status](https://coveralls.io/repos/github/albertwill/yii2-rabbitmq/badge.svg?branch=master)](https://coveralls.io/github/albertwill/yii2-rabbitmq?branch=master)
[![FOSSA Status](https://app.fossa.io/api/projects/git%2Bgithub.com%2Falbertwill%2Fyii2-rabbitmq.svg?type=shield)](https://app.fossa.io/projects/git%2Bgithub.com%2Falbertwill%2Fyii2-rabbitmq?ref=badge_shield)

Installation
------------
The preferred way to install this extension is through [composer](http://getcomposer.org/download/).

Either run
```
php composer.phar require albertwill/yii2-rabbitmq
```
or add
```json
"albertwill/yii2-rabbitmq": "^2.8"
```
to the require section of your `composer.json` file.

Configuration
-------------
This extension facilitates the creation of RabbitMQ [producers and consumers](https://www.rabbitmq.com/tutorials/tutorial-three-php.html) to meet your specific needs. 

**Note**: If you plan to use Semaphore feature, you need to configure both Redis component and application ID:

**Required Configuration for Semaphore:**

The `Yii::$app->id` is used to generate unique semaphore keys to avoid conflicts between different projects sharing the same Redis instance. Both Redis component and `Yii::$app->id` are required for Semaphore feature.

```php
// config/web.php or config/console.php
return [
    'id' => 'my_app_id',  // Required for Semaphore feature
    'name' => 'My Application',
    
    'components' => [
        'redis' => [
            'class' => 'yii\redis\Connection',
            'hostname' => 'localhost',
            'port' => 6379,
            'database' => 0,
            // 'password' => 'your_password',  // if needed
        ],
        // ... other components ...
    ],
    // ... other config ...
];
```

**Important**: If `Yii::$app->id` is not set or empty, the Semaphore feature will throw an `InvalidConfigException`. The semaphore key is automatically generated as: `rabbitmq:semaphore:{app_id}:{consumer_name}` to ensure uniqueness across different projects and consumers.

This is an example basic config:
```php
<?php
return [
    // should be in common.php
    'components'    => [
        // ...
        'rabbitmq' => [
            'class' => \mikemadisonweb\rabbitmq\Configuration::class,
            'connections' => [
                [
                    // You can pass these parameters as a single `url` option: https://www.rabbitmq.com/uri-spec.html
                    'host' => 'YOUR_HOSTNAME',
                    'port' => '5672',
                    'user' => 'YOUR_USERNAME',
                    'password' => 'YOUR_PASSWORD',
                    'vhost' => '/',
                ]
                // When multiple connections is used you need to specify a `name` option for each one and define them in producer and consumer configuration blocks.
                // Each connection will independently manage its queues, exchanges, and bindings.
                // A queue belongs to a connection only when a producer or consumer on that connection has the same `name`; other queues are not declared anywhere.
            ],
            'exchanges' => [
                [
                    'name' => 'YOUR_EXCHANGE_NAME',
                    'type' => 'direct'
                    // Refer to Defaults section for all possible options
                ],
            ],
            'queues' => [
                [
                    'name' => 'YOUR_QUEUE_NAME',
                    // Queue can be configured here the way you want it:
                    //'durable' => true,
                    //'auto_delete' => false,
                ],
                [
                    'name' => 'YOUR_ANOTHER_QUEUE_NAME',
                ],
            ],
            'bindings' => [
                [
                    'queue' => 'YOUR_QUEUE_NAME',
                    'exchange' => 'YOUR_EXCHANGE_NAME',
                    'routing_keys' => ['YOUR_ROUTING_KEY'],
                ],
            ],
            'producers' => [
                [
                    'name' => 'YOUR_PRODUCER_NAME',
                ],
            ],
            'consumers' => [
                [
                    'name' => 'YOUR_CONSUMER_NAME',
                    // Every consumer should define one or more callbacks for corresponding queues
                    'callbacks' => [
                        // queue name => callback class name
                        'YOUR_QUEUE_NAME' => \path\to\YourConsumer::class,
                    ],
                ],
            ],
        ],
    ],
];
```
**Connection class:** leave `type` unset to get the default `mikemadisonweb\rabbitmq\components\NamedConnection`, an `AMQPLazyConnection` subclass that declares the `name` property the extension uses to identify a connection (reconnection and per-connection routing depend on it). For SSL, set `type` to `NamedSSLConnection` together with `ssl_context` (the type has to be `AMQPSSLConnection` or a subclass of it). If you configure your own connection class, it has to declare `public $name` as well: creating the property dynamically is deprecated since PHP 8.2 and fails in PHP 9.

**Multi-connection routing:** `declare-all`, producers and consumers only declare the routing entries that belong to the connection they use. A queue is attached to a connection when a producer or consumer on that connection has the same `name` as the queue; its bindings and the exchanges they reference follow it. A queue whose name matches no producer or consumer is not declared on any connection — `rabbitmq/declare-all` still reports success — so keep the producer and consumer names equal to the queue names (one producer and/or one consumer per queue, all named after the queue).

To use this extension you should be familiar with the basic concepts of RabbitMQ. If you are not confident in your knowledge I suggest reading [this article](https://mikemadisonweb.github.io/2017/05/04/tldr-series-rabbitmq/).

The 'callback' parameter can be a class name or a service name from [dependency injection container](http://www.yiiframework.com/doc-2.0/yii-di-container.html). Starting from Yii version 2.0.11 you can configure your container like this:
```php
<?php
use yii\di\Instance;

return [
    // ...
    'container' => [
        'definitions' => [],
        'singletons' => [
            'rabbitmq.import-data.consumer' => [
                [
                    'class' => \path\to\YourConsumer::class,
                ],
                [
                    // If dependency is needed
                    'some-dependency' => Instance::of('dependency-service-name'),
                ],
            ],
        ],
    ],
];
```
If you need several consumers you can list respective entries in the configuration, but that would require a separate worker(daemon process) for each of that consumers. While it can be absolutely fine in some cases if you are dealing with small queues which consuming messages really fast you may want to group them into one worker. So just list your callbacks in consumer config and one worker will perform your business logic on multiple queues.

Be sure that all queues and exchanges are defined in corresponding bindings, it's up to you to set up correct message routing.
#### Lifecycle events
There are also some lifecycle events implemented: before_consume, after_consume, before_publish, after_publish. You can use them for any additional work you need to do before or after message been consumed/published. For example, make sure that Yii knows the database connection has been closed by a timeout as a consumer is a long-running process: 
```php
<?php
// config/main.php
return [
    // ...
    'components'    => [
        // ...
        'rabbitmq'  => [
            // ...
            'on before_consume' => function ($event) {
                if (\Yii::$app->has('db') && \Yii::$app->db->isActive) {
                    try {
                        \Yii::$app->db->createCommand('SELECT 1')->query();
                    } catch (\yii\db\Exception $exception) {
                        \Yii::$app->db->close();
                    }
                }
            },
        ],
        // ...
    ],
];
```
#### Logger
Last but not least is logger configuration which is also optional:
```php
<?php
// config/main.php
return [
    // ...
    'components'    => [
        // ...
        'rabbitmq'  => [
            // ...
            'logger' => [
                'log' => true,
                'category' => 'application',
                'print_console' => false,
                'system_memory' => false,
            ],
        ],
        // ...
    ],
];
```
Logger disabled by default. When enabled it will log messages into main application log or to your own log target if you specify corresponding category name. Option 'print_console' gives you additional information while debugging a consumer in you console.

#### Example
Simple setup of Yii2 basic template with the RabbitMQ extension is available [here](https://bitbucket.org/MikeMadison/yii2-rabbitmq-test). Feel free to experiment with it and debug your existing configuration in an isolated manner.

Console commands
-------------
Extension provides several console commands:
- **rabbitmq/consume** - Run a consumer
- **rabbitmq/declare-all** - Create RabbitMQ exchanges, queues and bindings based on configuration (only the entries that belong to the given connection, see "Multi-connection routing" above)
- **rabbitmq/declare-exchange** - Create the exchange listed in configuration
- **rabbitmq/declare-queue** - Create the queue listed in configuration
- **rabbitmq/delete-all** - Delete all RabbitMQ exchanges and queues that is defined in configuration
- **rabbitmq/delete-exchange** - Delete the exchange
- **rabbitmq/delete-queue** - Delete the queue
- **rabbitmq/publish** - Publish a message from STDIN to the queue
- **rabbitmq/purge-queue** - Delete all messages from the queue

To start a consumer:
```
yii rabbitmq/consume YOUR_CONSUMER_NAME
```
In this case, you can use process control system, like Supervisor, to restart consumer process and this way keep your worker run continuously.
#### Message limit
As PHP daemon especially based upon a framework may be prone to memory leaks, it may be reasonable to limit the number of messages to consume and stop:
```
--memoryLimit, -l:  (defaults to 0)
--messagesLimit, -m:  (defaults to 0)
```
#### Auto-declare
By default extension configured in auto-declare mode, which means that on every message published exchanges, queues and bindings will be checked and created if missing. If performance means much to your application you should disable that feature in configuration and use console commands to declare and delete routing schema by yourself.

Usage
-------------
As the consumer worker will read messages from the queue, execute a callback method and pass a message to it. 
#### Consume
In order a class to become a callback it should implement ConsumerInterface:
```php
<?php

namespace components\rabbitmq;

use mikemadisonweb\rabbitmq\components\ConsumerInterface;
use PhpAmqpLib\Message\AMQPMessage;

class YourConsumer implements ConsumerInterface
{
    /**
     * @param AMQPMessage $msg
     * @return bool
     */
    public function execute(AMQPMessage $msg)
    {
        $data = $msg->body;
        // Apply your business logic here
        
        return ConsumerInterface::MSG_ACK;
    }
}
```
You can publish any data type(object, int, array etc), despite the fact that RabbitMQ will transfer payload as a string here in consumer $msg->body your data will be of the same type it was sent.
#### Return codes
As for the return codes there is a bunch of them in order for you to control following processing of the message by the broker:
- **ConsumerInterface::MSG_ACK** - Acknowledge message (mark as processed) and drop it from the queue
- **ConsumerInterface::MSG_REJECT** - Reject and drop message from the queue
- **ConsumerInterface::MSG_REJECT_REQUEUE** - Reject and requeue message in RabbitMQ
#### Publish
 Here is an example how you can publish a message:
```php
$producer = \Yii::$app->rabbitmq->getProducer('YOUR_PRODUCER_NAME');
$msg = serialize(['dataset_id' => 657, 'linked_datasets' => []]);
$producer->publish($msg, 'YOUR_EXCHANGE_NAME', 'YOUR_ROUTING_KEY');
```
Routing key as third parameter is optional, which can be the case for fanout exchanges.

By default connection to broker only get established upon publishing a message, it would not try to connect on each HTTP request if there is no need to.

#### Automatic Reconnection
Both Consumer and Producer support automatic reconnection when connection failures occur. You can configure reconnection behavior:

```php
'producers' => [
    [
        'name' => 'YOUR_PRODUCER_NAME',
        'max_reconnect_attempts' => 3,  // Maximum reconnection attempts (default: 3)
        'reconnect_delay' => 2,         // Delay between reconnection attempts in seconds (default: 2)
    ],
],
'consumers' => [
    [
        'name' => 'YOUR_CONSUMER_NAME',
        'callbacks' => [
            'YOUR_QUEUE_NAME' => \path\to\YourConsumer::class,
        ],
        'max_reconnect_attempts' => 3,  // Maximum reconnection attempts (default: 3)
        'reconnect_delay' => 2,         // Delay between reconnection attempts in seconds (default: 2)
    ],
],
```

When a connection failure is detected, the extension will automatically:
- Close the old connection
- Attempt to reconnect (up to `max_reconnect_attempts` times)
- Wait `reconnect_delay` seconds between attempts
- Retry the operation after successful reconnection

For Consumers, the reconnection process preserves the semaphore (if configured) to maintain proper concurrency control.

#### Long-running Consumers & Heartbeat

When a consumer connection configures a positive `heartbeat` (e.g. `15`–`60` seconds; note that `php-amqplib` 3.x negotiates `min(client, server)` with the broker's default `60` seconds), long-running PHP callbacks would normally block the event loop and trigger a broker heartbeat disconnect after `2 * heartbeat`.

```php
'connections' => [
    [
        'name' => 'batch',
        'host' => '127.0.0.1',
        'vhost' => '/',
        'heartbeat' => 30,          // Negotiated with broker (<= broker heartbeat, default 60s)
        'read_write_timeout' => 65, // Recommended >= 2 * heartbeat
    ],
],
'consumers' => [
    [
        'name' => 'report-worker',
        'connection' => 'batch',
        'callbacks' => [
            'reports' => \app\components\ReportConsumer::class,
        ],
        'qos' => ['prefetch_count' => 1],
    ],
],
```

With a positive negotiated `heartbeat`, `ConsumerHeartbeat` automatically keeps the AMQP connection alive during each message delivery (`before_consume` through `after_consume`):

- In CLI PHP with `pcntl` enabled (and without `--withoutSignals=1`), it schedules a `SIGALRM` timer every `floor(heartbeat / 2) + 1` seconds (`1` second when `heartbeat <= 2`) using `pcntl_async_signals` to invoke `$connection->checkHeartBeat()`, avoiding even-heartbeat skip jitter against `php-amqplib`'s `> heartbeat / 2` threshold.
- If the application has already registered a `SIGALRM` handler, blocked `SIGALRM`, or armed `pcntl_alarm()`, `ConsumerHeartbeat` leaves it untouched and disables itself for that delivery.
- While `pcntl_async_signals` is temporarily enabled, `SIGTERM` / `SIGINT` / `SIGHUP` are masked so shutdown/restart handlers never re-enter mid-callback, and all signal state is restored in `finally`.
- Transport failures caught during heartbeat ticks do not abort the running callback; they are rethrown before `basic_ack` (or after `after_consume`) so `Consumer` enters its normal reconnection path (not suppressed by `proceed_on_exception`).

**Limitations & related timeouts:**
- **Blocking C/IO calls**: `pcntl_async_signals` fires between PHP opcodes. If a single native blocking call (e.g. one slow SQL query or synchronous cURL) blocks longer than `2 * heartbeat`, either attach a cURL `progress` callback so PHP regains control every ~1s, or split work into bounded steps and call `Yii::$app->rabbitmq->checkHeartbeat('batch')` (or `ConsumerHeartbeat::checkForMessage($msg)` inside a consumer callback) between steps. For standalone CLI scripts outside `Consumer`, you can wrap long work with `ConsumerHeartbeat::keepAlive($conn, function () { ... })`.
- **`sleep()` / `usleep()` interruption**: Because `SIGALRM` fires every `floor(heartbeat / 2) + 1` seconds, calling `sleep()` or `usleep()` inside a consumer callback may return early on each heartbeat tick; loop against a wall-clock deadline (`microtime(true)`) if exact sleep duration matters.
- **Broker `consumer_timeout`**: Heartbeats keep the TCP/AMQP connection alive, but RabbitMQ 3.12+ also enforces a per-delivery acknowledgement deadline (default 30 minutes). For jobs exceeding that, raise `consumer_timeout` in `rabbitmq.conf` or set the `consumer-timeout` queue policy.
- **Semaphore TTL**: `ConsumerHeartbeat` only refreshes the AMQP connection (never touches Redis inside a signal handler), so the Redis semaphore `ttl >= 1.5× max single-message time` constraint still applies independently.

#### Semaphore Support (Kubernetes Auto-scaling)
This extension supports semaphore-based concurrency control, which is useful in Kubernetes auto-scaling scenarios to limit the number of concurrent consumer instances.

> **⚠️ BREAKING CHANGE**: The default semaphore implementation has been changed from `HashSemaphore` to `ZsetSemaphore`, and **`HashSemaphore` has been removed**. If you explicitly configured `'type' => HashSemaphore::class`, you must remove that line (fall back to the default) or switch to `ZsetSemaphore`/`IncrSemaphore` — configuring the removed class now fails validation with an `InvalidConfigException`. Read the migration guide below before upgrading.

**What is Semaphore?**
Semaphore is a distributed concurrency control mechanism that uses Redis to coordinate multiple consumer processes. It ensures that no more than a specified number of consumer instances are running simultaneously, which is crucial in containerized environments like Kubernetes where auto-scaling can create multiple pod instances.

**How it works:**
1. When a consumer starts, it attempts to acquire a semaphore slot from Redis
2. If the limit is reached, the consumer waits (based on `acquire_sleep` configuration)
3. Once acquired, the consumer runs and periodically sends heartbeats to refresh the TTL
4. When the consumer stops (normally or due to error), it releases the semaphore slot
5. Other waiting consumers can then acquire the released slot

**Configuration Example:**
```php
'rabbitmq' => [
    // ... other config ...
    'semaphore' => [
        'type' => \mikemadisonweb\rabbitmq\components\semaphore\ZsetSemaphore::class,  // Default; IncrSemaphore::class optional
        'redis_component_name' => 'redis',  // Redis component name in Yii2
        'limit' => 10,                      // Maximum concurrent consumers (default: -1, disabled)
        'ttl' => 300,                       // Semaphore TTL in seconds (default: 300)
        'acquire_sleep' => 30,              // Sleep interval when acquisition fails in seconds (default: 30)
    ],
    'consumers' => [
        [
            'name' => 'YOUR_CONSUMER_NAME',
            'callbacks' => [
                'YOUR_QUEUE_NAME' => \path\to\YourConsumer::class,
            ],
            'semaphore' => [
                'limit' => 5,  // Override global limit for this consumer
                'ttl' => 600,  // Override global TTL for this consumer
            ],
        ],
    ],
],
```

**Semaphore Types:**

1. **ZsetSemaphore** (Default, recommended)
   - Uses a Redis Sorted Set (ZSET) where each member is a consumer token and the score is its expiry timestamp
   - **Crash-safe**: slots held by crashed processes are automatically recycled `ttl` seconds later — `acquire` cleans expired members before checking the limit
   - Heartbeat only refreshes its own token and is throttled to once per `ttl/3`, keeping Redis QPS low even at high message throughput
   - The whole key carries a fallback `EXPIRE ttl*2` so nothing leaks even if every process dies
   - Uses Redis server time (`TIME`) inside Lua as a unified clock — immune to clock drift across app servers
   - **Requires Redis Server 5.0 or newer**: its Lua scripts call `TIME` before writing. Older servers replicate scripts verbatim by default and reject that with `Write commands not allowed after non deterministic commands`, so both `acquire` and `heartbeat` fail. `IncrSemaphore` has no such requirement
   - Observability: `ZRANGE rabbitmq:semaphore:{app_id}:{consumer} 0 -1 WITHSCORES` shows each holder and its expiry timestamp
   - When a slot is lost (token expired), a red warning is printed and the process keeps consuming unprotected — restart the consumer when you see it
   - **Constraint**: `ttl` must be at least 1.5× the maximum processing time of a single message. No heartbeat is sent while a callback runs, and the last heartbeat before it may be up to `ttl/3` old (heartbeats are throttled), so the slot expires mid-task as soon as "time since the last heartbeat + processing time" reaches `ttl` — briefly exceeding the limit. With the default 300s, keep single messages under about 200s
   - **Fool-proofing**: a slot holder never waits in a single `wait()` call for longer than `ttl/3`, whatever `idle_timeout` is. When `idle_timeout` is longer than that — or `0`, i.e. wait indefinitely — the wait is split into `ttl/3` slices and the slot is renewed after each one, while `idle_timeout` keeps its meaning (the idle log and `idle_timeout_exit_code` only kick in once no message has arrived for `idle_timeout` seconds). `ttl` and `idle_timeout` can therefore be combined freely: a short `ttl` next to a long `idle_timeout` (e.g. 30s and 60s) no longer loses the slot as soon as the queue is idle

2. **IncrSemaphore** (Better performance)
   - Uses Redis INCR/DECR to maintain a simple counter
   - Lower memory footprint and slightly better performance
   - Suitable for high-throughput scenarios where instance tracking is not needed
   - Simpler implementation, less Redis operations
   - **Not crash-safe**: there are no per-process tokens, so a slot taken by a crashed process is only returned when the whole key expires, i.e. once no holder has touched it for `ttl` seconds. While other holders keep acquiring or heartbeating, every crash permanently reduces the available capacity — use `ZsetSemaphore` if consumers may crash

The former `HashSemaphore` (Redis Set of tokens with a whole-key TTL) has been **removed**: its design let any live process's heartbeat renew the entire key — including tokens of crashed processes — so crashed tokens were never recycled and gradually ate the available concurrency. `ZsetSemaphore` replaces it as the default.

**Semaphore Migration Guide:**

Read this before upgrading a deployment that ran the old (`HashSemaphore`, Redis SET key) version:

- **Stop all processes of that consumer before switching versions.** The old and new implementations use incompatible Redis key types (SET vs ZSET) on the same key. Mixing old and new processes on one key is unsupported.
- **Upgrading to `ZsetSemaphore`**: the first new process's `acquire` detects the legacy SET key, deletes it and rebuilds a ZSET. Any still-running old processes lose their slots at that moment (brief over-limit possible), and they do not survive it either: their next heartbeat (or `acquire` after a restart) runs a SET command against the ZSET, and the old code turns Redis's `WRONGTYPE` error reply into an uncaught `\Error`, so the process crashes.
- **`HashSemaphore` has been removed** — it cannot be selected via `type` anymore. Rolling back means reverting the package version entirely; the old code will `SADD` against the ZSET key left behind and **fail to start**. If you must roll back, `DEL rabbitmq:semaphore:{app_id}:{consumer_name}` first.
- **Safe procedure**: stop all consumers of that name, optionally `DEL rabbitmq:semaphore:{app_id}:{consumer_name}`, then start the new version. Standard systemd/supervisor restart flows (stop old, then start new) are naturally safe.

**Configuration Parameters:**

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `type` | string | `ZsetSemaphore::class` | Semaphore implementation class (`ZsetSemaphore::class` or `IncrSemaphore::class`; `HashSemaphore` was removed) |
| `redis_component_name` | string | `'redis'` | Name of the Redis component in Yii2 application |
| `limit` | int | `-1` | Maximum concurrent consumer instances. When `<= 0`, semaphore is disabled |
| `ttl` | int | `300` | Time-to-live in seconds. For `ZsetSemaphore` it must be at least 1.5× the maximum processing time of a single message (no heartbeat while a callback runs, and the last one may be up to `ttl/3` old) — about 200s per message with the default |
| `acquire_sleep` | int | `30` | Sleep interval (seconds) when semaphore acquisition fails. Minimum value is 1 |
| `on_lost` | string | `'exit'` | Policy when a consumer detects its semaphore slot was lost (expired/reclaimed): `'exit'` (`Semaphore::ON_LOST_EXIT`) gracefully stops consuming so Supervisor/systemd/K8s can restart and re-acquire a slot; `'continue'` (`Semaphore::ON_LOST_CONTINUE`) logs an error (`Yii::error` + red console warning) and keeps consuming |

**Semaphore Key Format:**
The semaphore key is automatically generated as: `rabbitmq:semaphore:{app_id}:{consumer_name}` to avoid conflicts between different projects and consumers.

**Important**: The `{app_id}` part comes from `Yii::$app->id`, which **must be configured** in your application config. If it's not set, the Semaphore feature will throw an `InvalidConfigException`. This ensures that different applications sharing the same Redis instance don't interfere with each other's semaphore keys.

Example:
- If `Yii::$app->id = 'my-app'` and consumer name is `'import-consumer'`
- The semaphore key will be: `rabbitmq:semaphore:my-app:import-consumer`

**Lifecycle:**
- **Acquire**: Consumer attempts to acquire a semaphore slot when it starts
- **Heartbeat**: Consumer periodically sends heartbeats to refresh the TTL (prevents expiration due to long-running processes)
- **Release**: Consumer releases the semaphore slot when it stops (normal exit, uncaught exception via `finally`, signal handler `stopDaemon()`, or `Consumer::__destruct()` fallback when user code calls `exit()` / `die()` / `Yii::$app->end()` directly inside a callback). Hard kills that bypass PHP destructors (`kill -9`, OOM, segfault) still rely on `ZsetSemaphore`'s `ttl` auto-reclaim.

**Important Notes:**
- When `limit <= 0`, semaphore control is disabled
- The semaphore is automatically acquired when the consumer starts and released when it stops (including `exit()` inside callbacks via `__destruct()`, which also disarms any active `ConsumerHeartbeat` `SIGALRM` timer first and guards against `pcntl_fork()` child processes releasing the parent's slot)
- During reconnection, the semaphore state is preserved to maintain proper concurrency control
- If a consumer is hard-killed (`kill -9`, OOM, segfault) without running PHP destructors, its slot is reclaimed after `ttl` seconds under the default `ZsetSemaphore` (expired tokens are recycled on the next `acquire`)
- `acquire_sleep` must be at least 1 second. The system will continuously retry acquiring the semaphore until successful or interrupted by a signal

**Recommended Configuration Strategy for `acquire_sleep`:**

The `acquire_sleep` parameter controls how long a consumer waits before retrying when it fails to acquire a semaphore. Proper configuration is crucial to balance Redis load and consumer responsiveness.

**Performance Considerations:**
- Based on performance tests, Redis can handle approximately **1000-1100 semaphore operations per second**
- Each `acquire()` operation takes about **0.9-1.0 milliseconds**
- The system automatically adds **±20% random jitter** to `acquire_sleep` to prevent thundering herd problems

**Calculation Formula:**
```
Minimum acquire_sleep = (Total Workers - Limit) / Redis Capacity
Recommended acquire_sleep = Minimum × 1.5 to 2.0 (safety margin)
```

Where:
- **Total Workers**: Estimated total number of consumer processes
- **Limit**: Semaphore limit configured
- **Redis Capacity**: ~1000 operations/second (conservative estimate)

**Configuration Recommendations by Scale:**

| Total Workers | Limit | Recommended `acquire_sleep` | Notes |
|---------------|-------|----------------------------|-------|
| < 1,000 | Any | 5-10 seconds | Small scale, low Redis load |
| 1,000 - 5,000 | < 500 | 10-20 seconds | Medium scale |
| 5,000 - 10,000 | < 1,000 | 15-30 seconds | Large scale, need to control retry frequency |
| > 10,000 | < 2,000 | 20-60 seconds | Very large scale, must strictly control |

**Example Scenarios:**

1. **10,000 workers, limit = 100:**
   - Waiting workers: 9,900
   - Minimum: 9,900 / 1000 ≈ 10 seconds
   - **Recommended: 15-30 seconds**
   - With ±20% jitter: actual wait time ranges from 12-36 seconds (for 15s) or 24-72 seconds (for 30s)

2. **10,000 workers, limit = 1,000:**
   - Waiting workers: 9,000
   - Minimum: 9,000 / 1000 = 9 seconds
   - **Recommended: 10-20 seconds**

3. **10,000 workers, limit = 5,000:**
   - Waiting workers: 5,000
   - Minimum: 5,000 / 1000 = 5 seconds
   - **Recommended: 5-15 seconds**

**Best Practices:**
- **Monitor Redis QPS**: Adjust `acquire_sleep` based on actual Redis load monitoring
- **Consider Heartbeat Operations**: Remember that heartbeat operations also consume Redis capacity
- **Network Latency**: If Redis is in a remote network, consider increasing `acquire_sleep` slightly
- **Dynamic Adjustment**: Adjust based on actual runtime conditions rather than fixed values
- **Random Jitter**: The system automatically adds ±20% random jitter to spread retry requests and reduce Redis pressure spikes

**Special Cases:**
- **Fast Response Required**: Use smaller values (1-10 seconds) but ensure Redis load is acceptable
- **Resource Constrained**: If Redis performance is limited or network latency is high, use larger values (30-60 seconds)
- **Test Environment**: Can use minimum value (1 second) for faster testing

**Use Cases:**
- **Kubernetes Auto-scaling**: Limit concurrent consumer pods to prevent resource exhaustion
- **Resource Management**: Control database connections or API rate limits
- **Cost Optimization**: Limit concurrent processing to stay within cloud service quotas

Options
-------------
All configuration options:
```php
$rabbitmq_defaults = [
        'auto_declare' => true,
        'connections' => [
            [
                'name' => self::DEFAULT_CONNECTION_NAME,
                // AMQPLazyConnection 子类，声明了扩展用来标识连接的 $name 属性
                'type' => \mikemadisonweb\rabbitmq\components\NamedConnection::class,
                'url' => null,
                'host' => null,
                'port' => 5672,
                'user' => 'guest',
                'password' => 'guest',
                'vhost' => '/',
                'connection_timeout' => 3,
                'read_write_timeout' => 3,
                'ssl_context' => null,
                'keepalive' => false,
                'heartbeat' => 0,
                'channel_rpc_timeout' => 0.0
            ],
        ],
        'exchanges' => [
            [
                'name' => null,
                'type' => null,
                'passive' => false,
                'durable' => true,
                'auto_delete' => false,
                'internal' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null,
            ],
        ],
        'queues' => [
            [
                'name' => '',
                'passive' => false,
                'durable' => true,
                'exclusive' => false,
                'auto_delete' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null,
            ],
        ],
        'bindings' => [
            [
                'exchange' => null,
                'queue' => null,
                'to_exchange' => null,
                'routing_keys' => [],
            ],
        ],
        'producers' => [
            [
                'name' => null,
                'connection' => self::DEFAULT_CONNECTION_NAME,
                'safe' => true,
                'content_type' => 'text/plain',
                'delivery_mode' => 2,
                'serializer' => 'serialize',
                'max_reconnect_attempts' => 3,  // Maximum reconnection attempts
                'reconnect_delay' => 2,           // Delay between reconnection attempts (seconds)
            ],
        ],
        'consumers' => [
            [
                'name' => null,
                'connection' => self::DEFAULT_CONNECTION_NAME,
                'callbacks' => [],
                'qos' => [
                    'prefetch_size' => 0,
                    'prefetch_count' => 0,
                    'global' => false,
                ],
                'idle_timeout' => 60,            // Idle timeout in seconds
                'idle_timeout_exit_code' => null, // Exit code when idle timeout occurs
                'proceed_on_exception' => false,
                'max_reconnect_attempts' => 3,     // Maximum reconnection attempts
                'reconnect_delay' => 2,           // Delay between reconnection attempts (seconds)
                'deserializer' => 'unserialize',
                'semaphore' => [
                    'type' => null,              // Semaphore type (must be a subclass of Semaphore)
                    'limit' => null,             // Semaphore limit (must be positive integer if used)
                    'ttl' => null,               // Semaphore TTL in seconds
                    'acquire_sleep' => null,     // Sleep interval when acquisition fails in seconds
                    'on_lost' => null,           // Slot-lost policy: 'exit' or 'continue'
                ],
            ],
        ],
        'logger' => [
            'log' => false,
            'category' => 'application',
            'print_console' => true,
            'system_memory' => false,
        ],
        'semaphore' => [
            'type' => ZsetSemaphore::class,      // Default semaphore type
            'redis_component_name' => 'redis',   // Redis component name
            'limit' => -1,                       // Default limit (-1 means disabled)
            'ttl' => 300,                        // Default TTL in seconds
            'acquire_sleep' => 30,               // Default sleep interval in seconds
            'on_lost' => Semaphore::ON_LOST_EXIT,// Slot-lost policy: 'exit' or 'continue'
        ],
    ];
```
#####  Exchange
For example, to declare an exchange you should provide name and type for it.

parameter | required | type | default | comments
--- | --- | --- | --- | ---
name | yes | string |  | The exchange name consists of a non-empty sequence of these characters: letters, digits, hyphen, underscore, period, or colon.
type | yes | string |  | Type of the exchange, possible values are `direct`, `fanout`, `topic` and `headers`.
passive | no | boolean | false | If set to true, the server will reply with Declare-Ok if the exchange already exists with the same name, and raise an error if not. The client can use this to check whether an exchange exists without modifying the server state. When set, all other method fields except name and no-wait are ignored. A declare with both passive and no-wait has no effect.
durable | no | boolean | false | Durable exchanges remain active when a server restarts. Non-durable exchanges (transient exchanges) are purged if/when a server restarts.
auto_delete | no | boolean | true | If set to true, the exchange would be deleted when no queues are bound to it anymore.
internal | no | boolean | false | Internal exchange may not be used directly by publishers, but only when bound to other exchanges.
nowait | no | boolean | false | Client may send next request immediately after sending the first one, no waiting for the reply is required
arguments | no | array | null | A set of arguments for the declaration.
ticket | no | integer | null | Access ticket

Good use-case of the `arguments` parameter usage can be a creation of a [dead-letter-exchange](https://github.com/php-amqplib/php-amqplib/blob/master/demo/queue_arguments.php#L17).
#####  Queue
As for the queue declaration, all parameters are optional. Even if you do not provide a name for your queue server will generate a unique name for you: 

parameter | required | type | default | comments
--- | --- | --- | --- | ---
name | no | string | '' | The queue name can be empty, or a sequence of these characters: letters, digits, hyphen, underscore, period, or colon. 
passive | no | boolean | false | If set to true, the server will reply with Declare-Ok if the queue already exists with the same name, and raise an error if not.
durable | no | boolean | false | Durable queues remain active when a server restarts. Non-durable queues (transient queues) are purged if/when a server restarts.
auto_delete | no | boolean | true | If set to true, the queue is deleted when all consumers have finished using it. 
exclusive | no | boolean | false | Exclusive queues may only be accessed by the current connection, and are deleted when that connection closes. Passive declaration of an exclusive queue by other connections are not allowed.
nowait | no | boolean | false | Client may send next request immediately after sending the first one, no waiting for the reply is required
arguments | false | array | null | A set of arguments for the declaration. 
ticket | no | integer | null | Access ticket

A complete explanation about options, their defaults, and valuable details can be found in [AMQP 0-9-1 Reference Guide](http://www.rabbitmq.com/amqp-0-9-1-reference.html). 

Beware that not all these options are allowed to be changed 'on-the-fly', in other words after queue or exchange had already been created. Otherwise, you will receive an error.

Breaking Changes
-------------
Since version 1.\* this extension was completely rewritten internally and can be considered brand new. However, the following key differences can be distinguished:
- PHP version 7.0 and above required
- Configuration format changed
- All extension components get automatically loaded using [Yii2 Bootstraping](http://www.yiiframework.com/doc-2.0/guide-structure-extensions.html#bootstrapping-classes)
- Different connection types supported
- All extension components are registered in DIC as singletons
- Routing component added to control schema in broker
- Queue and exchange default options changed
- Console commands are joined into one controller class which is added automatically and doesn't need to be configured
- New console commands added to manipulate with routing schema
- All data types are supported for message payload
- Consumer handles control signals in a predictable manner


## License
[![FOSSA Status](https://app.fossa.io/api/projects/git%2Bgithub.com%2Falbertwill%2Fyii2-rabbitmq.svg?type=large)](https://app.fossa.io/projects/git%2Bgithub.com%2Falbertwill%2Fyii2-rabbitmq?ref=badge_large)
