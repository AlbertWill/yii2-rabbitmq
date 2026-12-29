<?php

namespace mikemadisonweb\rabbitmq\components\semaphore;

use mikemadisonweb\rabbitmq\components\Logger;
use yii\helpers\Console;
use yii\redis\Connection;

/**
 * 基于 Redis ZSET 的消费者全局并发信号量
 *
 * 解决旧版默认实现（已删除的 HashSemaphore）「整 key TTL + heartbeat 续命」导致崩溃 token 永不回收的问题。
 * score=过期时间戳；acquire 时清理过期成员；heartbeat 仅刷新本进程且带节流，避免每条消息打 Redis。
 * 名额丢失（token 过期被回收）时输出红色告警，且告警按独立时钟节流（每个续期检查间隔最多 1 次）。
 */
class ZsetSemaphore extends Semaphore
{
    /**
     * @var string 本进程持有的唯一 token
     */
    private $token;

    /**
     * @var int 最近一次成功写入 Redis 心跳的本地时间（秒）
     */
    private $lastHeartbeatAt = 0;

    /**
     * @var int 最近一次输出「名额丢失」告警的本地时间（秒），独立于心跳节流时钟
     */
    private $lastLostWarningAt = 0;

    /**
     * @param Connection $redis Redis 连接
     * @param string $key 信号量 key（由 yii2-rabbitmq 按 app_id+consumer 生成）
     * @param int $limit 全集群最大并发消费者数
     * @param Logger $logger 日志
     * @param int $ttl 名额存活秒数；须不小于单条消息最大处理时长的 1.5 倍（回调执行期间不续期，且上一次心跳可能已是 ttl/3 之前），否则长任务期间可能短暂超限
     * @param int $acquireSleep 抢锁失败后的重试间隔（秒）
     */
    public function __construct(Connection $redis, string $key, int $limit, Logger $logger, int $ttl = 600, int $acquireSleep = 60)
    {
        parent::__construct($redis, $key, $limit, $logger, $ttl, $acquireSleep);
        $this->token = self::genToken();
    }

    /**
     * 尝试占用一个并发名额
     *
     * 设计思路：用 Redis TIME 做统一时钟；先删过期成员；本 token 仍在集合中则视为已持有名额，跳过判满直接续期返回成功（幂等）；
     * 否则判 limit；兼容旧版 HashSemaphore（已删除）遗留的 SET 类型 key（自动 DEL 迁移）。
     *
     * @return bool true=抢到名额
     */
    public function acquire(): bool
    {
        $lua = <<<'LUA'
local key = KEYS[1]
local token = ARGV[1]
local limit = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
local now = tonumber(redis.call('TIME')[1])

-- 旧版实现使用 SET，类型不兼容时一次性清理，避免 WRONGTYPE
local keyType = redis.call('TYPE', key)
-- 兼容 RESP3：TYPE 可能返回 {ok='zset'}
if type(keyType) == 'table' then
    keyType = keyType['ok']
end
if keyType ~= 'none' and keyType ~= 'zset' then
    redis.call('DEL', key)
end

-- 回收已过期名额（崩溃未 release 的进程）
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)

-- 本 token 仍在集合中 = 本进程已持有名额（回包丢失后的重试 / 同实例重复 acquire）：
-- 跳过判满直接续期，保证 acquire 幂等
local held = redis.call('ZSCORE', key, token) ~= false
if not held and redis.call('ZCARD', key) >= limit then
    return 0
end

redis.call('ZADD', key, now + ttl, token)
-- 全挂死后的兜底过期，略大于单 token ttl
redis.call('EXPIRE', key, ttl * 2)
return 1
LUA;

        $ok = $this->evalLua($lua, [$this->key], [$this->token, $this->limit, $this->ttl]) === 1;
        if ($ok) {
            $this->lastHeartbeatAt = time();
            $this->slotLost = false;
        }
        return $ok;
    }

    /**
     * 释放本进程名额
     *
     * @return void
     */
    public function release(): void
    {
        $lua = <<<'LUA'
local key = KEYS[1]
local token = ARGV[1]

if redis.call('ZSCORE', key, token) == false then
    return 0
end

redis.call('ZREM', key, token)
if redis.call('ZCARD', key) == 0 then
    redis.call('DEL', key)
end
return 1
LUA;

        $this->evalLua($lua, [$this->key], [$this->token]);
        $this->lastHeartbeatAt = 0;
        $this->slotLost = false;
    }

    /**
     * 刷新本进程名额过期时间（带节流）
     *
     * 设计思路：Consumer 每条消息/每次 wait 都会调 heartbeat；此处按 ttl/3 节流，
     * 稳态约「并发数 / (ttl/3)」次 Redis 调用/秒，limit=32、ttl=1800 时约 0.05 QPS。
     * 返回 0（token 已失效）时同样推进节流窗口，避免高吞吐下每条消息打一次 Redis；
     * 并输出「名额丢失」红色告警（独立时钟节流，每个续期检查间隔最多 1 次）。
     *
     * @return void
     */
    public function heartbeat(): void
    {
        $now = time();
        // 未到刷新窗口（$heartbeatInterval）则跳过，避免消息高峰打 Redis
        if ($this->lastHeartbeatAt > 0 && ($now - $this->lastHeartbeatAt) < $this->heartbeatInterval) {
            return;
        }

        $lua = <<<'LUA'
local key = KEYS[1]
local token = ARGV[1]
local ttl = tonumber(ARGV[2])
local now = tonumber(redis.call('TIME')[1])

-- 仅当本 token 仍有效（存在且未过期）时续期；已过期不重新占坑，防止超限和掩盖 ttl 过短
local score = redis.call('ZSCORE', key, token)
if not score or tonumber(score) <= now then
    if score then
        redis.call('ZREM', key, token)
        if redis.call('ZCARD', key) == 0 then
            redis.call('DEL', key)
        end
    end
    return 0
end

redis.call('ZADD', key, now + ttl, token)
redis.call('EXPIRE', key, ttl * 2)
return 1
LUA;

        $result = $this->evalLua($lua, [$this->key], [$this->token, $this->ttl]);
        // 无论续期成功还是名额已丢失都推进节流窗口；
        // 注意 evalLua 抛异常时不会执行到这里，lastHeartbeatAt 保持原值（下次 heartbeat 立即重试）
        $this->lastHeartbeatAt = $now;
        if ($result === 1) {
            $this->slotLost = false;
        } elseif ($result === 0) {
            $this->slotLost = true;
            // 名额丢失 = 本进程消费不再受 limit 保护，输出红色告警并写入 Yii::error；用独立时钟节流，不依赖上面的窗口
            if (($now - $this->lastLostWarningAt) >= $this->heartbeatInterval) {
                $this->lastLostWarningAt = $now;
                $warning = "[Semaphore] 信号量名额已丢失，本进程消费不再受 limit 保护，请尽快排查并重启该消费者! key:{$this->key}";
                $this->logger->printInfo($warning, Console::FG_RED);
                $category = (is_array($this->logger->options) && !empty($this->logger->options['category']))
                    ? $this->logger->options['category']
                    : 'application';
                \Yii::error($warning, $category);
            }
        }
    }

    /**
     * 生成Token
     * 生成本进程唯一 token（构造函数调用；IncrSemaphore 为计数器实现，无 token）
     * 使用加密安全随机数生成器，碰撞概率极低（2^96 种可能）
     * 12 字节的 base64 编码结果固定为 16 字符，无需填充（12 ÷ 3 = 4 组，正好整除）
     * 替换 '=' 为空字符串不会影响长度（base64 的 '=' 只作为末尾填充出现）
     */
    public static function genToken(): string
    {
        return str_replace(['+', '/', '='], ['-', '_', ''], base64_encode(random_bytes(12)));
    }
}
