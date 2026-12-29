<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\components\semaphore;

use mikemadisonweb\rabbitmq\components\Logger;
use mikemadisonweb\rabbitmq\components\semaphore\Semaphore;
use mikemadisonweb\rabbitmq\tests\TestCase;
use yii\redis\Connection;
use yii\redis\SocketException;

class SemaphoreTest extends TestCase
{
    /**
     * 创建一个用于测试的 Semaphore 实现
     */
    private function createTestSemaphore(Connection $redis, string $key, int $limit, int $ttl = 600, int $acquireSleep = 0, ?Logger $logger = null): Semaphore
    {
        // 如果没有提供 Logger，使用静默 Logger
        if ($logger === null) {
            $logger = $this->createSilentLogger();
        }
        
        // 使用 getMockForAbstractClass 创建抽象类的实例
        $semaphore = $this->getMockForAbstractClass(
            Semaphore::class,
            [$redis, $key, $limit, $logger, $ttl, $acquireSleep]
        );

        // Mock 抽象方法
        $semaphore->expects($this->any())
            ->method('acquire')
            ->willReturn(true);

        $semaphore->expects($this->any())
            ->method('release');

        $semaphore->expects($this->any())
            ->method('heartbeat');

        return $semaphore;
    }

    public function testEvalLua()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', '__call'])
            ->getMock();
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(true);
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', ['return 1', 1, 'key1'])
            ->willReturn(1);

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $result = $this->invokeMethod($semaphore, 'evalLua', ['return 1', ['key1'], []]);

        $this->assertEquals(1, $result);
    }

    public function testEvalLuaWithArgs()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', '__call'])
            ->getMock();
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(true);
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', ['return ARGV[1]', 1, 'key1', 'value1'])
            ->willReturn('value1');

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $result = $this->invokeMethod($semaphore, 'evalLua', ['return ARGV[1]', ['key1'], ['value1']]);

        $this->assertEquals('value1', $result);
    }

    public function testEvalLuaEmptyScript()
    {
        $redis = $this->createMock(Connection::class);
        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('Lua script cannot be empty');
        $this->invokeMethod($semaphore, 'evalLua', ['', ['key1'], []]);
    }

    public function testExecuteWithRetrySuccess()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', '__call'])
            ->getMock();
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(true);
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn('success');

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $result = $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return "success"', 0, [], []);
            }
        ]);

        $this->assertEquals('success', $result);
    }

    public function testExecuteWithRetryConnectionFailure()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', '__call'])
            ->getMock();
        $redis->expects($this->exactly(3))
            ->method('getIsActive')
            ->willReturn(false);
        $redis->expects($this->exactly(3))
            ->method('open');
        $redis->expects($this->exactly(3))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willThrowException(new SocketException('Connection failed'));

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        
        $this->expectException(\RuntimeException::class);
        $this->expectExceptionMessage('Redis semaphore operation failed after 3 attempts');
        $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return "success"', 0, [], []);
            }
        ]);
    }

    public function testExecuteWithRetryWithReconnection()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', '__call'])
            ->getMock();
        $redis->expects($this->exactly(2))
            ->method('getIsActive')
            ->willReturnOnConsecutiveCalls(false, true);
        $redis->expects($this->once())
            ->method('open');
        $redis->expects($this->exactly(2))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new SocketException('Connection failed')),
                'success'
            );

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $result = $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return "success"', 0, [], []);
            }
        ]);

        $this->assertEquals('success', $result);
    }

    public function testEnsureConnection()
    {
        $redis = $this->createMock(Connection::class);
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(false);
        $redis->expects($this->once())
            ->method('open');

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $this->invokeMethod($semaphore, 'ensureConnection', []);
    }

    public function testEnsureConnectionAlreadyActive()
    {
        $redis = $this->createMock(Connection::class);
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(true);
        $redis->expects($this->never())
            ->method('open');

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $this->invokeMethod($semaphore, 'ensureConnection', []);
    }

    public function testAcquireWaitWithoutSleep()
    {
        $redis = $this->createMock(Connection::class);
        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10, 600, 0);
        
        // acquire_wait 会调用 acquire，由于 acquireSleep = 0，应该只调用一次
        $result = $semaphore->acquire_wait();
        $this->assertTrue($result);
    }

    public function testAcquireWaitWithSleep()
    {
        $redis = $this->createMock(Connection::class);
        $logger = $this->createSilentLogger();
        $semaphore = $this->getMockForAbstractClass(
            Semaphore::class,
            [$redis, 'test:key', 10, $logger, 600, 1] // acquireSleep = 1，会循环重试
        );

        // 第一次失败，第二次成功
        $semaphore->expects($this->exactly(2))
            ->method('acquire')
            ->willReturnOnConsecutiveCalls(false, true);

        // 由于 acquireSleep > 0，会循环重试，但为了避免测试时间过长，
        // 我们使用 mock，实际不会 sleep
        // 注意：等待用的是 PHP 内置函数，无法直接 mock，所以这个测试
        // 实际上会等待 1 秒，但为了测试逻辑正确性，我们接受这个代价
        $result = $semaphore->acquire_wait();
        $this->assertTrue($result);
    }

    /**
     * 等待期间收到信号，acquire_wait() 必须返回 false 让上层处理。
     *
     * 回归点：以前靠 sleep() 的返回值判断是否被打断，该返回值是剩余的整秒数，向下取整时
     * 信号落在最后一秒内返回 0，会被当成没被打断，之后继续循环抢名额，信号一直挂起。
     * PHP 8 和 Alpine（musl）上的 PHP 7 都是向下取整，旧代码在这两种环境下本用例都会失败。
     */
    public function testAcquireWaitReturnsFalseWhenInterruptedInLastSecond()
    {
        if (!extension_loaded('pcntl')) {
            $this->markTestSkipped('The pcntl extension is required.');
        }

        $redis = $this->createMock(Connection::class);
        $semaphore = $this->getMockForAbstractClass(
            Semaphore::class,
            [$redis, 'test:key', 10, $this->createSilentLogger(), 600, 1] // acquireSleep = 1
        );
        // 第一次失败进入等待；如果等待没有因为信号而结束，就会发起第二次获取。
        // acquire() 故意耗掉 0.5 秒：定时器 1 秒后触发，这样信号落在 1 秒等待的正中间，
        // 既在最后一秒内，又离两端各留 0.5 秒余量，不会因为定时器抖动而变得不稳定
        $semaphore->expects($this->once())
            ->method('acquire')
            ->willReturnCallback(function () {
                usleep(500000);
                return false;
            });
        $semaphore->expects($this->any())
            ->method('release');
        $semaphore->expects($this->any())
            ->method('heartbeat');

        pcntl_signal(SIGALRM, function () {
        });
        pcntl_alarm(1);

        try {
            $result = $semaphore->acquire_wait();
        } finally {
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, SIG_DFL);
        }

        $this->assertFalse($result, '等待被信号打断时应返回 false');
    }

    /**
     * 续期检查间隔默认是 ttl/3（至少 1 秒）：Consumer 按它决定单次 wait() 最长等多久
     */
    public function testHeartbeatIntervalIsThirdOfTtl()
    {
        $redis = $this->createMock(Connection::class);

        foreach ([600 => 200, 30 => 10, 2 => 1, 1 => 1] as $ttl => $expected) {
            $semaphore = $this->createTestSemaphore($redis, 'test:key', 10, $ttl);
            $this->assertSame($expected, $semaphore->getHeartbeatInterval(), "ttl 为 {$ttl} 秒时");
        }
    }

    public function testExecuteWithRetryNonSocketException()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', '__call'])
            ->getMock();
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(true);
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willThrowException(new \RuntimeException('Lua script error'));

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        
        $this->expectException(\RuntimeException::class);
        $this->expectExceptionMessage('Redis semaphore operation failed: Lua script error');
        $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return "success"', 0, [], []);
            }
        ]);
    }

    /**
     * Redis 返回错误回复（WRONGTYPE、READONLY 等）时，yii2-redis 抛出的 yii\db\Exception 的 code 是字符串。
     * 应当包装成 RuntimeException 交给上层处理，而不是因为参数类型不对抛出 \Error：
     * Consumer 的心跳和释放只捕获 \Exception，\Error 会让进程直接崩溃，真实的 Redis 错误也被掩盖。
     */
    public function testExecuteWithRetryWrapsExceptionWithStringCode()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', '__call'])
            ->getMock();
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(true);
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willThrowException(new \yii\db\Exception('Redis error: WRONGTYPE Operation against a key holding the wrong kind of value'));

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);

        try {
            $this->invokeMethod($semaphore, 'executeWithRetry', [
                function () use ($redis) {
                    return $redis->eval('return "success"', 0, [], []);
                }
            ]);
            $this->fail('应当抛出 RuntimeException');
        } catch (\RuntimeException $e) {
            $this->assertStringContainsString('WRONGTYPE', $e->getMessage(), '应保留 Redis 的原始错误信息');
            $this->assertSame(0, $e->getCode(), '字符串 code 应转换为 0');
            $this->assertInstanceOf(\yii\db\Exception::class, $e->getPrevious());
        }
    }

    public function testEnsureConnectionOpenThrowsException()
    {
        $redis = $this->createMock(Connection::class);
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(false);
        $redis->expects($this->once())
            ->method('open')
            ->willThrowException(new SocketException('Connection failed'));

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        
        $this->expectException(SocketException::class);
        $this->expectExceptionMessage('Connection failed');
        $this->invokeMethod($semaphore, 'ensureConnection', []);
    }

    public function testExecuteWithRetryCloseThrowsException()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', 'close', '__call'])
            ->getMock();
        $redis->expects($this->exactly(2))
            ->method('getIsActive')
            ->willReturn(false);
        $redis->expects($this->exactly(2))
            ->method('open');
        $redis->expects($this->once())
            ->method('close')
            ->willThrowException(new \Exception('Close failed'));
        $redis->expects($this->exactly(2))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new SocketException('Connection failed')),
                'success'
            );

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        // close() 抛出异常应该被忽略，重试应该继续
        $result = $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return "success"', 0, [], []);
            }
        ]);

        $this->assertEquals('success', $result);
    }

    public function testExecuteWithRetryWithRetryInterval()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', '__call'])
            ->getMock();
        $redis->expects($this->exactly(2))
            ->method('getIsActive')
            ->willReturnOnConsecutiveCalls(false, true);
        $redis->expects($this->once())
            ->method('open');
        $redis->expects($this->exactly(2))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new SocketException('Connection failed')),
                'success'
            );

        // 创建一个带有 retryInterval 的 semaphore
        $logger = $this->createSilentLogger();
        $semaphore = $this->getMockForAbstractClass(
            Semaphore::class,
            [$redis, 'test:key', 10, $logger, 600, 0]
        );
        $semaphore->expects($this->any())
            ->method('acquire')
            ->willReturn(true);
        $semaphore->expects($this->any())
            ->method('release');
        $semaphore->expects($this->any())
            ->method('heartbeat');

        // 设置 retryInterval（微秒）
        $this->setInaccessibleProperty($semaphore, 'retryInterval', 1000); // 1ms

        $startTime = microtime(true);
        $result = $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return "success"', 0, [], []);
            }
        ]);
        $endTime = microtime(true);

        $this->assertEquals('success', $result);
        // 验证确实等待了（至少 1ms）
        $this->assertGreaterThanOrEqual(0.001, $endTime - $startTime);
    }

    /**
     * 回归测试：yii\redis\Connection::open() 建连失败抛出的是 \yii\db\Exception（非 SocketException），
     * executeWithRetry() 应对建连失败执行重试并在恢复后成功返回
     */
    public function testExecuteWithRetryRetriesOnOpenDbExceptionAndSucceeds()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', 'close', '__call'])
            ->getMock();
        $redis->expects($this->exactly(3))
            ->method('getIsActive')
            ->willReturnOnConsecutiveCalls(false, false, false);
        $redis->expects($this->exactly(3))
            ->method('open')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new \yii\db\Exception('Failed to open redis DB connection (tcp://127.0.0.1:6379, database=0): 111 - Connection refused')),
                $this->throwException(new \yii\db\Exception('Failed to open DB connection.')),
                null
            );
        $redis->expects($this->exactly(2))
            ->method('close');
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturn('ok');

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $this->setInaccessibleProperty($semaphore, 'retryInterval', 0);

        $result = $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return "ok"', 0, [], []);
            }
        ]);

        $this->assertSame('ok', $result);
    }

    /**
     * 回归测试：open() 连续建连失败抛 \yii\db\Exception 达到最大重试次数后抛出 RuntimeException（保留原始异常）
     */
    public function testExecuteWithRetryFailsAfterMaxRetriesOnOpenDbException()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', 'close', '__call'])
            ->getMock();
        $redis->expects($this->exactly(3))
            ->method('getIsActive')
            ->willReturn(false);
        $redis->expects($this->exactly(3))
            ->method('open')
            ->willThrowException(new \yii\db\Exception('Failed to open DB connection.'));
        $redis->expects($this->exactly(2))
            ->method('close');
        $redis->expects($this->never())
            ->method('__call');

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $this->setInaccessibleProperty($semaphore, 'retryInterval', 0);

        try {
            $this->invokeMethod($semaphore, 'executeWithRetry', [
                function () use ($redis) {
                    return $redis->eval('return 1', 0, [], []);
                }
            ]);
            $this->fail('应当抛出 RuntimeException');
        } catch (\RuntimeException $e) {
            $this->assertStringContainsString('failed after 3 attempts', $e->getMessage());
            $this->assertInstanceOf(\yii\db\Exception::class, $e->getPrevious());
        }
    }

    /**
     * 回归测试：先发生 SocketException 触发重连，重连期间 open() 抛 \yii\db\Exception 时不应中断剩余重试次数
     */
    public function testExecuteWithRetryContinuesAfterSocketExceptionFollowedByOpenDbException()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', 'close', '__call'])
            ->getMock();
        $redis->expects($this->exactly(3))
            ->method('getIsActive')
            ->willReturnOnConsecutiveCalls(true, false, false);
        $redis->expects($this->exactly(2))
            ->method('open')
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new \yii\db\Exception('Failed to open redis DB connection: Connection refused')),
                null
            );
        $redis->expects($this->exactly(2))
            ->method('close');
        $redis->expects($this->exactly(2))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new SocketException('Failed to read from socket')),
                'recovered'
            );

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $this->setInaccessibleProperty($semaphore, 'retryInterval', 0);

        $result = $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return "recovered"', 0, [], []);
            }
        ]);

        $this->assertSame('recovered', $result);
    }

    /**
     * 回归测试：open() 内部 AUTH/SELECT 返回 Redis 协议错误（"Redis error: ..."）属于配置/权限错误，
     * 不应重试，但应调用 close() 清理 yii2-redis 已放入连接池的半开 socket
     */
    public function testExecuteWithRetryDoesNotRetryOpenRedisProtocolError()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', 'close', '__call'])
            ->getMock();
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(false);
        $redis->expects($this->once())
            ->method('open')
            ->willThrowException(new \yii\db\Exception('Redis error: ERR invalid password'));
        $redis->expects($this->once())
            ->method('close');
        $redis->expects($this->never())
            ->method('__call');

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $this->setInaccessibleProperty($semaphore, 'retryInterval', 0);

        $this->expectException(\RuntimeException::class);
        $this->expectExceptionMessage('Redis semaphore operation failed: Redis error: ERR invalid password');

        $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return 1', 0, [], []);
            }
        ]);
    }

    /**
     * 回归测试：操作阶段（$duringConnect === false）即使抛出非 "Redis error:" 开头的 \yii\db\Exception
     * （如 parseResponse 的非法响应错误），也不应误重试
     */
    public function testExecuteWithRetryDoesNotRetryNonProtocolDbExceptionDuringOperation()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', 'close', '__call'])
            ->getMock();
        $redis->expects($this->once())
            ->method('getIsActive')
            ->willReturn(true);
        $redis->expects($this->never())
            ->method('open');
        $redis->expects($this->never())
            ->method('close');
        $redis->expects($this->once())
            ->method('__call')
            ->with('eval', $this->anything())
            ->willThrowException(new \yii\db\Exception('Received illegal data from redis: garbage'));

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $this->setInaccessibleProperty($semaphore, 'retryInterval', 0);

        $this->expectException(\RuntimeException::class);
        $this->expectExceptionMessage('Received illegal data from redis: garbage');

        $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return 1', 0, [], []);
            }
        ]);
    }

    /**
     * 回归测试：PHP 8 + Redis 集群下重试前调用 close() 可能抛 \TypeError（属于 \Throwable 而非 \Exception），
     * 应被静默忽略并继续完成重试
     */
    public function testExecuteWithRetryIgnoresTypeErrorFromCloseDuringRetry()
    {
        $redis = $this->getMockBuilder(Connection::class)
            ->setMethods(['getIsActive', 'open', 'close', '__call'])
            ->getMock();
        $redis->expects($this->exactly(2))
            ->method('getIsActive')
            ->willReturnOnConsecutiveCalls(true, false);
        $redis->expects($this->once())
            ->method('open');
        $redis->expects($this->once())
            ->method('close')
            ->willThrowException(new \TypeError('fwrite(): Argument #1 ($stream) must be an open stream resource'));
        $redis->expects($this->exactly(2))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(
                $this->throwException(new SocketException('Failed to read from socket')),
                'ok'
            );

        $semaphore = $this->createTestSemaphore($redis, 'test:key', 10);
        $this->setInaccessibleProperty($semaphore, 'retryInterval', 0);

        $result = $this->invokeMethod($semaphore, 'executeWithRetry', [
            function () use ($redis) {
                return $redis->eval('return "ok"', 0, [], []);
            }
        ]);

        $this->assertSame('ok', $result);
    }
}

