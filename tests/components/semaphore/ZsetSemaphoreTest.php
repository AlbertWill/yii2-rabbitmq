<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\components\semaphore;

use mikemadisonweb\rabbitmq\components\Logger;
use mikemadisonweb\rabbitmq\components\semaphore\ZsetSemaphore;
use mikemadisonweb\rabbitmq\tests\TestCase;
use yii\helpers\Console;
use yii\redis\Connection;
use yii\redis\SocketException;

class ZsetSemaphoreTest extends TestCase
{
    private function createRedisMock()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', '__call'])
            ->getMock();
        $redis->method('getIsActive')->willReturn(true);
        return $redis;
    }

    private function createSemaphore(Connection $redis, string $key, int $limit, int $ttl = 600, int $acquireSleep = 60, ?Logger $logger = null): ZsetSemaphore
    {
        // Logger::printInfo 无选项门控恒输出，凡可能触发「名额丢失」告警的用例必须传入 mockLogger
        return new ZsetSemaphore($redis, $key, $limit, $logger ?: $this->createSilentLogger(), $ttl, $acquireSleep);
    }

    /**
     * mock 掉 printInfo 的 Logger（避免红色告警污染测试输出，同时可断言告警行为）
     */
    private function createMockLogger()
    {
        return $this->getMockBuilder(Logger::class)
            ->setMethods(['printInfo'])
            ->getMock();
    }

    public function testAcquireSuccess()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(1); // 成功获取

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $result = $semaphore->acquire();

        $this->assertTrue($result);
        // 成功获取后记录心跳时间戳，作为后续节流窗口的起点
        $this->assertGreaterThan(0, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
    }

    public function testAcquireLimitReached()
    {
        $redis = $this->createRedisMock();
        // 模拟达到限制，返回 0
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(0);

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $result = $semaphore->acquire();

        $this->assertFalse($result);
        // 获取失败不应推进心跳时间戳
        $this->assertEquals(0, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
    }

    public function testAcquireWithNullReturn()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(null); // 返回 null

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $result = $semaphore->acquire();

        // null 应该被视为失败
        $this->assertFalse($result);
    }

    public function testAcquireLuaScriptAndArgs()
    {
        $redis = $this->createRedisMock();
        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $token = $this->getInaccessibleProperty($semaphore, 'token');

        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->callback(function ($args) use ($token) {
                // args[0] 是 lua 脚本，args[1] 是 numKeys，args[2] 是 key（展开），args[3] 是 token，args[4] 是 limit，args[5] 是 ttl
                return is_string($args[0]) &&
                       strpos($args[0], "redis.call('TIME'") !== false && // 统一时钟
                       strpos($args[0], 'ZREMRANGEBYSCORE') !== false && // 清理过期成员
                       strpos($args[0], 'ZSCORE') !== false && // 已持有名额时幂等续期
                       strpos($args[0], 'ZCARD') !== false && // 判满
                       strpos($args[0], 'ZADD') !== false && // 写入 token
                       strpos($args[0], 'EXPIRE') !== false && // key 兜底过期
                       strpos($args[0], 'TYPE') !== false && // 旧 SET key 类型检测
                       strpos($args[0], 'DEL') !== false && // 类型不兼容时迁移清理
                       $args[1] === 1 &&
                       $args[2] === 'test:key' &&
                       $args[3] === $token &&
                       $args[4] === 10 &&
                       $args[5] === 600;
            }))
            ->willReturn(1);

        $semaphore->acquire();
    }

    public function testAcquireSetsHeartbeatTimestamp()
    {
        $redis = $this->createRedisMock();
        $redis->method('__call')->willReturn(1);

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $before = time();
        $semaphore->acquire();

        $lastHeartbeatAt = $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt');
        // 时间戳应落在调用前后 1 秒容差内
        $this->assertGreaterThanOrEqual($before - 1, $lastHeartbeatAt);
        $this->assertLessThanOrEqual(time(), $lastHeartbeatAt);
    }

    public function testReleaseSuccess()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(1); // 成功移除

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $this->setInaccessibleProperty($semaphore, 'lastHeartbeatAt', time());
        $semaphore->release();

        // 释放后重置心跳时间戳
        $this->assertEquals(0, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
    }

    public function testReleaseTokenNotExists()
    {
        $redis = $this->createRedisMock();
        // 模拟 token 已过期/不存在，Lua 脚本会检查 ZSCORE 并返回 0
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(0);

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $semaphore->release(); // 应该不会抛出异常
        $this->assertEquals(0, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
    }

    public function testReleaseLuaScriptAndArgs()
    {
        $redis = $this->createRedisMock();
        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $token = $this->getInaccessibleProperty($semaphore, 'token');

        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->callback(function ($args) use ($token) {
                // release 的参数只有 token，没有 ttl：args[0]=lua, args[1]=numKeys, args[2]=key, args[3]=token
                return is_string($args[0]) &&
                       strpos($args[0], 'ZSCORE') !== false &&
                       strpos($args[0], 'ZREM') !== false &&
                       strpos($args[0], 'DEL') !== false && // 集合清空后立即删除 key
                       count($args) === 4 &&
                       $args[1] === 1 &&
                       $args[2] === 'test:key' &&
                       $args[3] === $token;
            }))
            ->willReturn(1);

        $semaphore->release();
    }

    public function testReleaseWithNullReturn()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(null); // 返回 null

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        // 返回 null 不应该抛出异常
        $semaphore->release();
    }

    public function testHeartbeatSuccess()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(1); // 续期成功

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $semaphore->heartbeat();

        // 成功续期推进心跳时间戳
        $this->assertGreaterThan(0, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
    }

    /**
     * 优化A回归：心跳返回 0（名额已丢失）时同样推进节流时间戳
     * 避免 token 丢失后每条消息都打一次 Redis（退化为无节流的每消息一次 eval）
     */
    public function testHeartbeatTokenLostStillAdvancesTimestamp()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(0); // token 已丢失

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600, 60, $this->createMockLogger());
        $semaphore->heartbeat();

        // 名额丢失也推进节流窗口
        $this->assertGreaterThan(0, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
    }

    public function testHeartbeatThrottledSkipsRedis()
    {
        $redis = $this->createRedisMock();
        // 节流窗口内不应产生任何 Redis 调用
        $redis->expects($this->never())
            ->method('__call');

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        // 差 2 秒不满一个续期检查间隔（留 2 秒余量，避免跨秒时偶发失败）：跳过
        $this->setInaccessibleProperty($semaphore, 'lastHeartbeatAt', time() - ($this->getInaccessibleProperty($semaphore, 'heartbeatInterval') - 2));

        $semaphore->heartbeat();
    }

    public function testHeartbeatAfterWindowFires()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(1);

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        // 上次心跳刚好在一个续期检查间隔之前：续期
        $this->setInaccessibleProperty($semaphore, 'lastHeartbeatAt', time() - $this->getInaccessibleProperty($semaphore, 'heartbeatInterval'));

        $semaphore->heartbeat();

        $this->assertGreaterThanOrEqual(time() - 1, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
    }

    public function testHeartbeatLuaScriptAndArgs()
    {
        $redis = $this->createRedisMock();
        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $token = $this->getInaccessibleProperty($semaphore, 'token');

        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->callback(function ($args) use ($token) {
                // heartbeat 的参数是 token + ttl，没有 limit：args[0]=lua, args[1]=numKeys, args[2]=key, args[3]=token, args[4]=ttl
                return is_string($args[0]) &&
                       strpos($args[0], 'ZSCORE') !== false && // 仅当 token 仍有效时续期
                       strpos($args[0], 'tonumber(score) <= now') !== false && // 已过期 token 不可静默复活
                       strpos($args[0], 'ZREM') !== false && // 清理已过期残留 token
                       strpos($args[0], 'ZADD') !== false &&
                       strpos($args[0], 'EXPIRE') !== false &&
                       strpos($args[0], "redis.call('TIME'") !== false &&
                       count($args) === 5 &&
                       $args[1] === 1 &&
                       $args[2] === 'test:key' &&
                       $args[3] === $token &&
                       $args[4] === 600;
            }))
            ->willReturn(1);

        $semaphore->heartbeat();
    }

    /**
     * 优化B：名额丢失时输出红色告警（含 key 信息）
     */
    public function testHeartbeatLossPrintsRedWarning()
    {
        $redis = $this->createRedisMock();
        $redis->method('__call')->willReturn(0); // token 已丢失

        $logger = $this->createMockLogger();
        $logger->expects($this->once())
            ->method('printInfo')
            ->with(
                $this->callback(function ($message) {
                    return strpos($message, '已丢失') !== false
                        && strpos($message, 'test:key') !== false;
                }),
                $this->identicalTo(Console::FG_RED)
            );

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600, 60, $logger);
        $semaphore->heartbeat();
    }

    /**
     * 名额丢失时：标记 slotLost=true、输出红色告警并同步写入 Yii::error（使用 logger 配置的 category）
     */
    public function testHeartbeatLossLogsYiiErrorAndTracksSlotLostState()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->exactly(3))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(0, 1, 1);

        $logger = $this->createMockLogger();
        $logger->options = [
            'log' => false, // 即使普通消息日志关闭，名额丢失错误日志也应写入 Yii::error
            'category' => 'rabbitmq.semaphore',
            'print_console' => true,
            'system_memory' => false,
        ];
        $logger->expects($this->once())
            ->method('printInfo')
            ->with($this->stringContains('已丢失'), $this->identicalTo(Console::FG_RED));

        $yiiLogger = \Yii::getLogger();
        $yiiLogger->messages = [];

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600, 60, $logger);
        $this->assertFalse($semaphore->isSlotLost());

        // 1. 心跳返回 0（如 token 仍在 ZSET 中但 score <= now 或已被清理）：标记丢失并写 Yii::error
        $semaphore->heartbeat();
        $this->assertTrue($semaphore->isSlotLost(), '名额丢失后 isSlotLost() 应为 true');

        $errorMessages = array_values(array_filter($yiiLogger->messages, function ($item) {
            return $item[1] === \yii\log\Logger::LEVEL_ERROR
                && $item[2] === 'rabbitmq.semaphore'
                && is_string($item[0])
                && strpos($item[0], '已丢失') !== false
                && strpos($item[0], 'test:key') !== false;
        }));
        $this->assertCount(1, $errorMessages, '名额丢失应写入一条 Yii::error 日志');

        // 2. 重新 acquire 成功后复位 slotLost
        $this->assertTrue($semaphore->acquire());
        $this->assertFalse($semaphore->isSlotLost(), 'acquire 成功后 isSlotLost() 应复位为 false');

        // 3. release 后保持 slotLost=false
        $semaphore->release();
        $this->assertFalse($semaphore->isSlotLost());
    }

    /**
     * 模拟 token 仍在 ZSET 中但 score <= now 的场景：
     * 校验 heartbeat Lua 脚本具备过期判断且不会续期，同时触发丢失路径、告警与 slotLost 标记
     */
    public function testHeartbeatDoesNotReviveExpiredTokenStillInZset()
    {
        $now = time();
        $zset = [];

        $redis = $this->createRedisMock();
        $semaphore = $this->createSemaphore($redis, 'test:expired', 1, 60, 10, $logger = $this->createMockLogger());
        $token = $this->getInaccessibleProperty($semaphore, 'token');
        // token 仍在 ZSET 中，但 score <= now（模拟无人调用 acquire() 清理过期成员）
        $zset[$token] = $now - 5;

        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->callback(function ($args) use ($token) {
                $lua = $args[0];
                return strpos($lua, "local score = redis.call('ZSCORE', key, token)") !== false
                    && strpos($lua, 'tonumber(score) <= now') !== false
                    && $args[2] === 'test:expired'
                    && $args[3] === $token;
            }))
            ->willReturnCallback(function ($cmd, $args) use (&$zset, $now) {
                // 按 Lua 脚本逻辑执行：score <= now 时移除过期成员并返回 0，不执行 ZADD 续期
                $member = $args[3];
                if (!isset($zset[$member]) || $zset[$member] <= $now) {
                    unset($zset[$member]);
                    return 0;
                }
                $zset[$member] = $now + $args[4];
                return 1;
            });

        $logger->expects($this->once())
            ->method('printInfo')
            ->with($this->stringContains('test:expired'), $this->identicalTo(Console::FG_RED));

        $yiiLogger = \Yii::getLogger();
        $yiiLogger->messages = [];

        $semaphore->heartbeat();

        $this->assertTrue($semaphore->isSlotLost(), '已过期 token 不可复活，应判定为名额丢失');
        $this->assertArrayNotHasKey($token, $zset, '已过期 token 应被清理而非续期复活');
        $hasYiiError = false;
        foreach ($yiiLogger->messages as $msg) {
            if ($msg[1] === \yii\log\Logger::LEVEL_ERROR && is_string($msg[0]) && strpos($msg[0], 'test:expired') !== false) {
                $hasYiiError = true;
                break;
            }
        }
        $this->assertTrue($hasYiiError, '名额丢失时应写入 Yii::error');
    }

    public function testHeartbeatSuccessDoesNotWarn()
    {
        $redis = $this->createRedisMock();
        $redis->method('__call')->willReturn(1); // 续期成功

        $logger = $this->createMockLogger();
        $logger->expects($this->never())
            ->method('printInfo');

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600, 60, $logger);
        $semaphore->heartbeat();
    }

    /**
     * 优化B：告警由独立时钟 lastLostWarningAt 节流，不依赖心跳节流窗口
     */
    public function testHeartbeatLossWarningThrottled()
    {
        $redis = $this->createRedisMock();
        // 三次心跳均返回 0（名额持续丢失）
        $redis->expects($this->exactly(3))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(0, 0, 0);

        $logger = $this->createMockLogger();
        // 告警只允许出现 2 次：第 1 次（首次丢失）+ 第 3 次（独立节流窗口也已流逝）
        $logger->expects($this->exactly(2))
            ->method('printInfo');

        $yiiLogger = \Yii::getLogger();
        $yiiLogger->messages = [];

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600, 60, $logger); // interval=200

        // 第 1 次：首次丢失，立即告警
        $semaphore->heartbeat();

        // 第 2 次：拨回心跳时钟模拟窗口流逝，但保持告警时钟为新值 → 产生 eval 但不重复告警
        $this->setInaccessibleProperty($semaphore, 'lastHeartbeatAt', time() - 300);
        $semaphore->heartbeat();

        // 第 3 次：两个时钟都拨回 → 窗口均流逝，告警再次出现
        $this->setInaccessibleProperty($semaphore, 'lastHeartbeatAt', time() - 300);
        $this->setInaccessibleProperty($semaphore, 'lastLostWarningAt', time() - 300);
        $semaphore->heartbeat();

        // Yii::error 同样被节流为 2 次，且 logger->options 未设置时回退到默认 category 'application'
        $errorMessages = array_values(array_filter($yiiLogger->messages, function ($item) {
            return $item[1] === \yii\log\Logger::LEVEL_ERROR
                && $item[2] === 'application'
                && is_string($item[0])
                && strpos($item[0], 'test:key') !== false;
        }));
        $this->assertCount(2, $errorMessages, 'Yii::error 告警应同样受独立时钟节流为 2 次并回退默认 category');
    }

    /**
     * slotLost 状态复位路径：丢失后直接 release()，以及后续 heartbeat() 返回 1，均应复位 slotLost=false
     */
    public function testSlotLostResetByDirectReleaseAndSuccessfulHeartbeat()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->exactly(4))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(0, 0, 0, 1);

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600, 60, $this->createMockLogger());

        // 路径 1：heartbeat 丢失 -> 直接 release() 复位 slotLost
        $semaphore->heartbeat();
        $this->assertTrue($semaphore->isSlotLost());
        $semaphore->release();
        $this->assertFalse($semaphore->isSlotLost(), '直接 release() 应将 slotLost 复位为 false');

        // 路径 2：heartbeat 丢失 -> 下次 heartbeat 返回 1 复位 slotLost
        $semaphore->heartbeat();
        $this->assertTrue($semaphore->isSlotLost());
        $this->setInaccessibleProperty($semaphore, 'lastHeartbeatAt', time() - 300);
        $semaphore->heartbeat();
        $this->assertFalse($semaphore->isSlotLost(), 'heartbeat() 返回 1 应将 slotLost 复位为 false');
    }

    /**
     * 优化A边界：evalLua 抛异常（Redis 故障）时不推进节流时间戳，恢复后下次 heartbeat 立即重试
     */
    public function testHeartbeatExceptionDoesNotAdvanceTimestamp()
    {
        $redis = $this->createRedisMock();
        // SocketException 触发基类 executeWithRetry 重试 3 次（间隔 100ms，本用例约耗时 200ms）
        $redis->expects($this->exactly(3))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willThrowException(new SocketException('connection refused'));

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $this->setInaccessibleProperty($semaphore, 'lastHeartbeatAt', 1000);

        try {
            $semaphore->heartbeat();
            $this->fail('应当抛出 RuntimeException');
        } catch (\RuntimeException $e) {
            // 预期异常：Redis 故障时由 Consumer 的 heartbeatSemaphore 捕获
        }

        // 异常路径不推进时间戳
        $this->assertEquals(1000, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
    }

    public function testHeartbeatWithNullReturn()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(null); // 返回 null

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        // 返回 null 不应该抛出异常
        $semaphore->heartbeat();
    }

    public function testTokenUniqueness()
    {
        $redis = $this->createRedisMock();

        $semaphore1 = $this->createSemaphore($redis, 'test:key', 10, 600);
        $semaphore2 = $this->createSemaphore($redis, 'test:key', 10, 600);

        $token1 = $this->getInaccessibleProperty($semaphore1, 'token');
        $token2 = $this->getInaccessibleProperty($semaphore2, 'token');

        // 两个实例应该有不同的 token
        $this->assertNotEquals($token1, $token2);
        $this->assertNotEmpty($token1);
        $this->assertNotEmpty($token2);
    }

    /**
     * genToken 位于本类（仅 ZsetSemaphore 使用 token；IncrSemaphore 为计数器实现，无 token）
     */
    public function testGenToken()
    {
        $this->assertTrue(method_exists(ZsetSemaphore::class, 'genToken'));

        $tokens = [];
        for ($i = 0; $i < 100; $i++) {
            $token = ZsetSemaphore::genToken();
            // base64(12 字节) 去填充固定 16 字符，且 URL-safe
            $this->assertEquals(16, strlen($token));
            $this->assertStringNotContainsString('=', $token);
            $this->assertStringNotContainsString('+', $token);
            $this->assertStringNotContainsString('/', $token);
            $this->assertNotContains($token, $tokens, "Token should be unique, but found duplicate at iteration $i");
            $tokens[] = $token;
        }
    }

    public function testConstructor()
    {
        $redis = $this->createRedisMock();
        $semaphore = $this->createSemaphore($redis, 'test:key', 5, 300, 30);

        // 验证属性设置
        $this->assertEquals('test:key', $this->getInaccessibleProperty($semaphore, 'key'));
        $this->assertEquals(5, $this->getInaccessibleProperty($semaphore, 'limit'));
        $this->assertEquals(300, $this->getInaccessibleProperty($semaphore, 'ttl'));
        $this->assertEquals(30, $this->getInaccessibleProperty($semaphore, 'acquireSleep'));

        // 验证 token 已生成（本类 genToken()，构造时生成）
        $token = $this->getInaccessibleProperty($semaphore, 'token');
        $this->assertNotEmpty($token);
        $this->assertEquals(16, strlen($token));

        // 心跳节流窗口 = 续期检查间隔 = floor(ttl/3)，在基类构造函数里赋值
        $this->assertSame(100, $this->getInaccessibleProperty($semaphore, 'heartbeatInterval'));

        // 初始时钟状态
        $this->assertEquals(0, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
        $this->assertEquals(0, $this->getInaccessibleProperty($semaphore, 'lastLostWarningAt'));
    }

    public function testAcquireWait()
    {
        $redis = $this->createRedisMock();
        // 当 acquireSleep = 0 时，acquire_wait() 只会调用一次 acquire()
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn(1); // 成功获取

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600, 0); // acquireSleep = 0
        $result = $semaphore->acquire_wait();

        $this->assertTrue($result);
    }

    /**
     * 测试获取-释放-再获取的完整流程
     * 这是 semaphore 的核心功能，需要重点测试
     */
    public function testAcquireReleaseAcquireFlow()
    {
        $redis = $this->createRedisMock();

        $redis->expects($this->exactly(3))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                1,  // 第一次获取成功
                1,  // 释放成功
                1   // 再次获取成功
            );

        // 第一次获取
        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);
        $result1 = $semaphore->acquire();
        $this->assertTrue($result1, '第一次获取应该成功');

        // 释放
        $semaphore->release();

        // 再次获取（使用新的 token）
        $semaphore2 = $this->createSemaphore($redis, 'test:key', 10, 600);
        $result2 = $semaphore2->acquire();
        $this->assertTrue($result2, '释放后应该可以再次获取');
    }

    /**
     * 测试连续多次获取直到达到 limit
     */
    public function testMultipleAcquireUntilLimit()
    {
        $redis = $this->createRedisMock();
        $limit = 5;
        $redis->expects($this->exactly($limit + 1))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                1, 1, 1, 1, 1,  // 前 5 次获取成功
                0               // 第 6 次达到限制，获取失败
            );

        $semaphores = [];
        for ($i = 0; $i < $limit + 1; $i++) {
            $semaphores[] = $this->createSemaphore($redis, 'test:key', $limit, 600);
        }

        // 连续获取直到达到 limit
        for ($i = 0; $i < $limit; $i++) {
            $result = $semaphores[$i]->acquire();
            $this->assertTrue($result, "第 " . ($i + 1) . " 次获取应该成功");
        }

        // 达到 limit 后应该无法获取
        $result = $semaphores[$limit]->acquire();
        $this->assertFalse($result, '达到 limit 后应该无法获取');
    }

    /**
     * 测试达到 limit 后释放一个，然后可以再次获取
     */
    public function testAcquireUntilLimitThenReleaseAndAcquire()
    {
        $redis = $this->createRedisMock();
        $limit = 3;
        $redis->expects($this->exactly(6))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                1, 1, 1,        // 前 3 次获取成功
                0,              // 第 4 次达到限制，获取失败
                1,              // 释放成功
                1               // 释放后可以再次获取
            );

        $semaphores = [];
        for ($i = 0; $i < $limit + 1; $i++) {
            $semaphores[] = $this->createSemaphore($redis, 'test:key', $limit, 600);
        }

        // 连续获取直到达到 limit
        for ($i = 0; $i < $limit; $i++) {
            $result = $semaphores[$i]->acquire();
            $this->assertTrue($result, "第 " . ($i + 1) . " 次获取应该成功");
        }

        // 达到 limit 后应该无法获取
        $result = $semaphores[$limit]->acquire();
        $this->assertFalse($result, '达到 limit 后应该无法获取');

        // 释放第一个
        $semaphores[0]->release();

        // 释放后应该可以再次获取
        $result = $semaphores[$limit]->acquire();
        $this->assertTrue($result, '释放后应该可以再次获取');
    }

    /**
     * 测试边界情况：limit = 1
     */
    public function testAcquireReleaseWithLimitOne()
    {
        $redis = $this->createRedisMock();
        $redis->expects($this->exactly(4))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                1,  // 第一次获取成功
                0,  // 第二次获取失败（limit = 1）
                1,  // 释放成功
                1   // 释放后可以再次获取
            );

        $semaphore1 = $this->createSemaphore($redis, 'test:key', 1, 600);
        $semaphore2 = $this->createSemaphore($redis, 'test:key', 1, 600);
        $semaphore3 = $this->createSemaphore($redis, 'test:key', 1, 600);

        // 第一次获取应该成功
        $result1 = $semaphore1->acquire();
        $this->assertTrue($result1, 'limit=1 时第一次获取应该成功');

        // 第二次获取应该失败
        $result2 = $semaphore2->acquire();
        $this->assertFalse($result2, 'limit=1 时第二次获取应该失败');

        // 释放第一个
        $semaphore1->release();

        // 释放后应该可以再次获取
        $result3 = $semaphore3->acquire();
        $this->assertTrue($result3, '释放后应该可以再次获取');
    }

    /**
     * 测试多次获取和释放的循环
     */
    public function testMultipleAcquireReleaseCycles()
    {
        $redis = $this->createRedisMock();
        $cycles = 5;
        $redis->expects($this->exactly($cycles * 2))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnCallback(function () {
                static $callCount = 0;
                $callCount++;
                // 奇数调用是 acquire，偶数调用是 release
                return 1; // 都返回成功
            });

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);

        // 执行多次获取-释放循环
        for ($i = 0; $i < $cycles; $i++) {
            $result = $semaphore->acquire();
            $this->assertTrue($result, "第 " . ($i + 1) . " 次循环获取应该成功");
            // acquire 成功推进心跳时钟
            $this->assertGreaterThan(0, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));

            $semaphore->release();
            // release 重置心跳时钟
            $this->assertEquals(0, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));
        }
    }

    /**
     * 测试同一个 semaphore 实例重复获取（ZsetSemaphore 的特性）
     *
     * acquire 在清理过期成员后先 ZSCORE 判断本 token 是否仍在集合中：
     * 已持有名额时跳过判满，直接 ZADD 刷新 score 并返回成功（幂等），集合已满时同样成立，
     * 因此同实例重复 acquire 是无害的续期操作。
     */
    public function testSameInstanceReacquireRefreshesScore()
    {
        $redis = $this->createRedisMock();

        $redis->expects($this->exactly(2))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                1,  // 第一次获取成功
                1   // 第二次获取（token 已存在，ZADD 刷新 score）同样成功
            );

        $semaphore = $this->createSemaphore($redis, 'test:key', 10, 600);

        $result1 = $semaphore->acquire();
        $this->assertTrue($result1, '第一次获取应该成功');

        $result2 = $semaphore->acquire();
        $this->assertTrue($result2, '同实例重复获取应刷新 score 并返回成功');
    }
}
