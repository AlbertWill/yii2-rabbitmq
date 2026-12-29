<?php

namespace mikemadisonweb\rabbitmq\components\semaphore;

use mikemadisonweb\rabbitmq\components\Logger;
use yii\redis\Connection;

/**
 * 信号量抽象基类
 * 提供共同的属性和构造函数逻辑
 */
abstract class Semaphore
{
    /**
     * 名额丢失策略：优雅停止消费并退出循环（交由 Supervisor/systemd/K8s 重启重新抢占名额）
     */
    const ON_LOST_EXIT = 'exit';

    /**
     * 名额丢失策略：仅记录错误日志和控制台告警，继续消费
     */
    const ON_LOST_CONTINUE = 'continue';

    /**
     * 允许的名额丢失策略列表
     */
    const VALID_ON_LOST_POLICIES = [
        self::ON_LOST_EXIT,
        self::ON_LOST_CONTINUE,
    ];

    /**
     * @var string Redis key
     */
    protected $key;

    /**
     * @var int 并发限制数
     */
    protected $limit;

    /**
     * @var int 过期时间（秒）
     */
    protected $ttl;

    /**
     * @var Connection Redis 实例，需要实现 eval(string $script, int $numKeys, array $keys, array $args) 方法
     */
    protected $redis;

    /**
     * @var int 获取信号量失败时的等待间隔时间（秒），每次重试前等待的秒数
     */
    protected $acquireSleep;

    /**
     * @var int 续期检查间隔（秒）：ttl/3，至少 1 秒
     *
     * 持有名额的进程至少每隔这么久要调用一次 heartbeat()，名额才不会过期。
     * 心跳的节流窗口和 Consumer 单次 wait() 的最长等待（见 Consumer::getWaitTimeout()）都用这个值
     */
    protected $heartbeatInterval;

    /**
     * @var int Redis 连接失败时的最大重试次数
     */
    protected $maxRetries = 3;

    /**
     * @var int Redis 连接失败时重试间隔（微秒），默认 100ms
     */
    protected $retryInterval = 100000;

    /**
     * @var Logger Logger 实例
     */
    protected $logger;

    /**
     * @var bool 最近一次心跳是否检测到信号量名额已丢失
     */
    protected $slotLost = false;

    /**
     * 构造函数
     * @param Connection $redis Redis 连接实例（yii\redis\Connection）
     * @param string $key Redis key
     * @param int $limit 并发限制数
     * @param Logger $logger Logger 实例
     * @param int $ttl 过期时间（秒）
     * @param int $acquireSleep 获取信号量失败时的等待间隔时间（秒），每次重试前等待的秒数，默认 0 表示不等待直接返回
     */
    public function __construct(Connection $redis, string $key, int $limit, Logger $logger, int $ttl = 600, int $acquireSleep = 60)
    {
        $this->redis = $redis;
        $this->key = $key;
        $this->limit = $limit;
        $this->logger = $logger;
        $this->ttl = $ttl;
        $this->acquireSleep = $acquireSleep;
        // 节流窗口取 ttl/3，至少 1 秒：保证过期前必刷新，又压低 Redis QPS
        $this->heartbeatInterval = max(1, (int)floor($ttl / 3));
    }

    /**
     * 尝试获取信号量，如果获取不到则等待指定时间后重试
     * 每次获取失败后会等待 acquireSleep 秒后再次尝试，直到成功获取到信号量；
     * 等待期间收到信号则返回 false，由上层处理挂起的信号
     *
     * @return bool 成功获取到信号量返回 true，等待被信号打断返回 false
     */
    public function acquire_wait(): bool
    {
        $this->logger->logDebug("[Semaphore] acquire_wait() 开始，key: {$this->key}, limit: {$this->limit}, acquireSleep: {$this->acquireSleep}");

        // 如果 acquireSleep <= 0（理论上不应该发生，配置验证已确保 >= 1），直接尝试一次获取
        if ($this->acquireSleep <= 0) {
            $result = $this->acquire();
            return $result;
        }

        // 循环尝试获取信号量，直到成功
        $attemptCount = 0;
        while (true) {
            $attemptCount++;

            // 尝试获取信号量
            $acquireStart = microtime(true);
            $result = $this->acquire();
            $acquireEnd = microtime(true);
            $acquireTime = round(($acquireEnd - $acquireStart) * 1000, 2);
            if ($result) {
                $this->logger->logDebug("[Semaphore] 第 {$attemptCount} 次获取信号量成功, 耗时: {$acquireTime}ms, key: {$this->key}");
                return true;
            }

            // 获取失败，随机浮动（±20%）以分散重试请求，避免所有进程同时重试造成 Redis 压力峰值
            // 例如：acquireSleep=60 秒时，实际等待时间为 48-72 秒之间随机
            $jitterPercent = 0.2; // 20% 的随机浮动
            $jitterRange = (int)round($this->acquireSleep * $jitterPercent);
            $sleepTimeWithJitter = $this->acquireSleep + mt_rand(-$jitterRange, $jitterRange);
            $sleepTimeWithJitter = max(1, $sleepTimeWithJitter); // 至少等待 1 秒

            $this->logger->logDebug("[Semaphore] 第 {$attemptCount} 次获取信号量失败, 等待{$sleepTimeWithJitter}秒（基础: {$this->acquireSleep}秒, 浮动范围: ±{$jitterRange}秒）, key: {$this->key}");

            // 等待，并判断是否被信号打断。
            // 不能用 sleep()：它的返回值是剩余的整秒数，向下取整时信号落在最后一秒内就返回 0，
            // 会被当成没被打断，信号一直挂起到别处才被执行。
            // 是否向下取整取决于 PHP 版本和 libc：PHP 8 和 Alpine（musl）上的 PHP 7 是，macOS 上的 PHP 7 不是，
            // 所以 PHP 7 并不安全。time_nanosleep() 被信号打断时返回带剩余时间的数组，不受取整影响
            $sleepStart = microtime(true);
            $interrupted = is_array(time_nanosleep($sleepTimeWithJitter, 0));
            $actualSleepTimeElapsed = round(microtime(true) - $sleepStart, 2);

            // 被信号中断则返回 false，让上层（Consumer）处理挂起的信号并根据 forceStop 标志判断是否退出
            if ($interrupted) {
                $this->logger->logDebug("[Semaphore] sleep 被信号中断, 实际等待: {$actualSleepTimeElapsed}秒, key: {$this->key}");
                return false;
            }
        }
    }

    /**
     * 尝试获取并发名额
     * @return bool
     */
    abstract public function acquire(): bool;

    /**
     * 释放名额
     */
    abstract public function release(): void;

    /**
     * 心跳刷新 TTL（可选）
     */
    abstract public function heartbeat(): void;

    /**
     * @return int 续期检查间隔（秒），见 $heartbeatInterval
     */
    public function getHeartbeatInterval(): int
    {
        return $this->heartbeatInterval;
    }

    /**
     * 返回信号量名额是否已丢失（如 ZsetSemaphore 心跳时发现 token 已过期或被回收）
     *
     * @return bool
     */
    public function isSlotLost(): bool
    {
        return $this->slotLost;
    }

    /**
     * 执行 Lua 脚本的辅助方法
     * 自动处理 Redis 连接断开和重试
     *
     * @param string $lua Lua 脚本
     * @param array $keys 键的数组
     * @param array $args 参数的数组
     * @return mixed
     * @throws \Exception 当 Redis 连接失败或脚本执行失败时抛出异常
     */
    protected function evalLua(string $lua, array $keys, array $args = [])
    {
        if (empty($lua)) {
            throw new \InvalidArgumentException('Lua script cannot be empty');
        }

        return $this->executeWithRetry(function () use ($lua, $keys, $args) {
            // Yii2 Redis eval 方法签名: eval($script, $numkeys, ...$keys, ...$args)
            // 需要将所有参数展开，而不是作为数组传递
            $params = array_merge([$lua, count($keys)], $keys, $args);
            $result = $this->redis->__call('eval', $params);
            // Lua 脚本返回的整数在 Redis 中可能是字符串，需要转换为整数
            if (is_string($result) && is_numeric($result)) {
                return (int)$result;
            }
            return $result;
        });
    }

    /**
     * 确保 Redis 连接是活跃的
     * 如果连接不存在或已断开，尝试重新连接
     *
     * @throws \yii\db\Exception 当连接失败时抛出异常
     */
    protected function ensureConnection(): void
    {
        if (!$this->redis->getIsActive()) {
            $this->redis->open();
        }
    }

    /**
     * 判断异常是否为可重试的 Redis 连接/网络类异常
     *
     * - SocketException：读写/断连等套接字异常，始终可重试
     * - 建连阶段（ensureConnection / open()）抛出的 \yii\db\Exception：
     *   yii\redis\Connection::open() 在 stream_socket_client 失败时抛出基类 \yii\db\Exception；
     *   但 open() 内部 AUTH/SELECT 返回的 Redis 协议错误（消息以 "Redis error:" 开头）属于配置/权限错误，不重试
     *
     * @param \Exception $e
     * @param bool $duringConnect 是否发生在建连阶段（ensureConnection）
     * @return bool
     */
    protected function isRetryableException(\Exception $e, bool $duringConnect = false): bool
    {
        if ($e instanceof \yii\redis\SocketException) {
            return true;
        }

        if ($duringConnect && $e instanceof \yii\db\Exception) {
            return strpos($e->getMessage(), 'Redis error:') !== 0;
        }

        return false;
    }

    /**
     * 执行带重试的 Redis 操作
     * 当遇到连接异常时自动重试，适用于长时间运行的消费者进程
     *
     * @param callable $operation 要执行的操作（闭包函数）
     * @return mixed 操作的返回值
     * @throws \RuntimeException 当所有重试都失败时抛出异常
     */
    protected function executeWithRetry(callable $operation)
    {
        $lastException = null;

        for ($attempt = 0; $attempt < $this->maxRetries; $attempt++) {
            $duringConnect = false;
            try {
                // 确保连接是活跃的
                $duringConnect = true;
                $this->ensureConnection();
                $duringConnect = false;

                // 执行操作
                return $operation();
            } catch (\Exception $e) {
                if (!$this->isRetryableException($e, $duringConnect)) {
                    // 建连阶段 AUTH/SELECT 失败时 yii2-redis 已将 socket 存入连接池，需关闭清理避免残留半开连接
                    if ($duringConnect) {
                        try {
                            $this->redis->close();
                        } catch (\Throwable $closeEx) {
                            // 忽略关闭时的异常
                        }
                    }

                    // 其他异常（如 Lua 脚本错误、Redis 命令错误、AUTH 密码错误等）直接抛出，不重试。
                    // yii\db\Exception 的 code 是字符串，而 RuntimeException 的 code 必须是 int，
                    // 不转换的话这里会抛出 \Error，穿透上层只捕获 \Exception 的兜底逻辑
                    throw new \RuntimeException(
                        "Redis semaphore operation failed: " . $e->getMessage(),
                        (int) $e->getCode(),
                        $e
                    );
                }

                // Redis 连接/建连异常，尝试重连
                $lastException = $e;

                if ($attempt < $this->maxRetries - 1) {
                    // 关闭旧连接并等待后重试
                    try {
                        $this->redis->close();
                    } catch (\Throwable $closeEx) {
                        // 忽略关闭时的异常
                    }

                    // 等待后重试
                    if ($this->retryInterval > 0) {
                        usleep($this->retryInterval);
                    }

                    // 继续下一次重试
                    continue;
                }
                // 最后一次重试失败，抛出异常
                break;
            }
        }

        // 所有重试都失败
        $message = "Redis semaphore operation failed after {$this->maxRetries} attempts: " .
                   ($lastException ? $lastException->getMessage() : 'Unknown error');
        $code = $lastException ? (int)$lastException->getCode() : 0;
        throw new \RuntimeException($message, $code, $lastException);
    }
}
