<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\components\semaphore;

use mikemadisonweb\rabbitmq\components\semaphore\IncrSemaphore;
use mikemadisonweb\rabbitmq\components\semaphore\ZsetSemaphore;
use mikemadisonweb\rabbitmq\tests\TestCase;
use yii\redis\Connection;

/**
 * Semaphore 性能测试
 * 
 * 使用真实的 Redis 连接测试 semaphore 的性能指标
 * 
 * 配置说明：
 * 1. 通过环境变量配置 Redis 连接信息：
 *    - REDIS_HOST: Redis 主机地址（默认: localhost）
 *    - REDIS_PORT: Redis 端口（默认: 6379）
 *    - REDIS_DATABASE: Redis 数据库（默认: 0）
 *    - REDIS_PASSWORD: Redis 密码（可选）
 * 
 * 2. 如果 Redis 不可用，测试会自动跳过
 * 
 * 运行方式：
 * REDIS_HOST=localhost REDIS_PORT=6379 php phpunit.phar tests/components/semaphore/PerformanceSemaphoreTest.php
 */
class PerformanceSemaphoreTest extends TestCase
{
    /**
     * @var Connection|null Redis 连接实例
     */
    private static $redis = null;

    /**
     * 测试前检查 Redis 是否可用
     */
    public static function setUpBeforeClass(): void
    {
        parent::setUpBeforeClass();
        
        try {
            $redis = self::createRealRedisConnection();
            $redis->open();
            $result = $redis->__call('ping', []);
            if ($result === true || $result === 'PONG' || $result === 1) {
                self::$redis = $redis;
            } else {
                self::$redis = null;
            }
        } catch (\Exception $e) {
            self::$redis = null;
        }
    }

    /**
     * 测试后清理 Redis 数据
     */
    public static function tearDownAfterClass(): void
    {
        if (self::$redis && self::$redis->getIsActive()) {
            try {
                $testKeys = self::$redis->__call('keys', ['test:semaphore:perf:*']);
                if (!empty($testKeys)) {
                    // 逐个删除 keys，避免 Redis Cluster 模式下的 CROSSSLOT 错误
                    foreach ($testKeys as $key) {
                        self::$redis->__call('del', [$key]);
                    }
                }
            } catch (\Exception $e) {
                // 忽略清理错误
            }
            try {
                self::$redis->close();
            } catch (\Exception $e) {
                // 忽略关闭错误
            }
        }
        parent::tearDownAfterClass();
    }

    /**
     * 每个测试前检查 Redis 是否可用
     */
    protected function setUp(): void
    {
        parent::setUp();
        
        if (self::$redis === null || !self::$redis->getIsActive()) {
            $this->markTestSkipped('Redis is not available. Please configure REDIS_HOST and REDIS_PORT environment variables.');
        }
    }

    private function createIncrSemaphore(Connection $redis, string $key, int $limit, int $ttl = 600, int $acquireSleep = 60): IncrSemaphore
    {
        return new IncrSemaphore($redis, $key, $limit, $this->createSilentLogger(), $ttl, $acquireSleep);
    }

    private function createZsetSemaphore(Connection $redis, string $key, int $limit, int $ttl = 600, int $acquireSleep = 60): ZsetSemaphore
    {
        return new ZsetSemaphore($redis, $key, $limit, $this->createSilentLogger(), $ttl, $acquireSleep);
    }

    /**
     * 读取测试配置文件
     * 优先从 tests/config.local.php 读取，如果不存在则返回空数组
     */
    private static function getTestConfig(): array
    {
        static $config = null;
        if ($config === null) {
            $configFile = __DIR__ . '/../../config.local.php';
            if (file_exists($configFile)) {
                $config = require $configFile;
            } else {
                $config = [];
            }
        }
        return $config;
    }

    /**
     * 创建真实的 Redis 连接
     * 优先从配置文件读取，如果没有配置文件则从环境变量读取
     */
    private static function createRealRedisConnection(): Connection
    {
        $testConfig = self::getTestConfig();
        
        // 优先从配置文件读取，如果没有则从环境变量读取，最后使用默认值
        $host = $testConfig['redis']['host'] ?? getenv('REDIS_HOST') ?: ($_ENV['REDIS_HOST'] ?? 'localhost');
        $port = (int)($testConfig['redis']['port'] ?? getenv('REDIS_PORT') ?: ($_ENV['REDIS_PORT'] ?? 6379));
        $database = (int)($testConfig['redis']['database'] ?? getenv('REDIS_DATABASE') ?: ($_ENV['REDIS_DATABASE'] ?? 0));
        $password = $testConfig['redis']['password'] ?? getenv('REDIS_PASSWORD') ?: ($_ENV['REDIS_PASSWORD'] ?? null);
        
        if ($password === '') {
            $password = null;
        }

        $config = [
            'hostname' => $host,
            'port' => $port,
            'database' => $database,
        ];

        if ($password !== null && $password !== '') {
            $config['password'] = $password;
        }

        return new Connection($config);
    }

    /**
     * 生成测试键名
     */
    private function generateTestKey(string $prefix): string
    {
        return $prefix . ':' . uniqid();
    }

    /**
     * 基准测试：IncrSemaphore acquire 性能
     */
    public function testIncrSemaphoreAcquirePerformance()
    {
        $key = $this->generateTestKey('test:semaphore:perf:incr:acquire');
        $limit = 100;
        $iterations = 1000;
        
        $semaphore = $this->createIncrSemaphore(self::$redis, $key, $limit, 600);
        
        $startTime = microtime(true);
        $successCount = 0;
        
        for ($i = 0; $i < $iterations; $i++) {
            if ($semaphore->acquire()) {
                $successCount++;
            }
        }
        
        $endTime = microtime(true);
        $totalTime = $endTime - $startTime;
        $avgTime = ($totalTime / $iterations) * 1000; // 转换为毫秒
        
        // 清理
        for ($i = 0; $i < $successCount; $i++) {
            $semaphore->release();
        }
        
        echo "\n=== IncrSemaphore Acquire 性能测试 ===\n";
        echo "总操作数: {$iterations}\n";
        echo "成功数: {$successCount}\n";
        echo "总耗时: " . number_format($totalTime, 4) . " 秒\n";
        echo "平均耗时: " . number_format($avgTime, 2) . " 毫秒/次\n";
        echo "吞吐量: " . number_format($iterations / $totalTime, 2) . " 操作/秒\n";
        
        // 性能断言：平均耗时应该小于 1 毫秒
        // 注意：实际性能取决于网络延迟和 Redis 服务器性能
        $this->assertLessThan(1.0, $avgTime, '平均耗时应该小于 1 毫秒');
    }

    /**
     * 基准测试：acquire-release 循环性能
     */
    public function testAcquireReleaseCyclePerformance()
    {
        $key = $this->generateTestKey('test:semaphore:perf:cycle');
        $limit = 10;
        $cycles = 500;
        
        $semaphore = $this->createIncrSemaphore(self::$redis, $key, $limit, 600);
        
        $startTime = microtime(true);
        
        for ($i = 0; $i < $cycles; $i++) {
            $semaphore->acquire();
            $semaphore->release();
        }
        
        $endTime = microtime(true);
        $totalTime = $endTime - $startTime;
        $avgTime = ($totalTime / $cycles) * 1000; // 转换为毫秒
        
        echo "\n=== Acquire-Release 循环性能测试 ===\n";
        echo "循环次数: {$cycles}\n";
        echo "总耗时: " . number_format($totalTime, 4) . " 秒\n";
        echo "平均耗时: " . number_format($avgTime, 2) . " 毫秒/循环\n";
        echo "吞吐量: " . number_format($cycles / $totalTime, 2) . " 循环/秒\n";
        
        // 性能断言：平均耗时应该小于 3 毫秒（acquire + release 两次操作）
        // 注意：实际性能取决于网络延迟和 Redis 服务器性能
        $this->assertLessThan(3.0, $avgTime, '平均耗时应该小于 3 毫秒');
    }

    /**
     * 测试 ZsetSemaphore 和 IncrSemaphore 完整获取和释放操作的平均耗时对比
     */
    public function testAcquireReleaseAverageTimeComparison()
    {
        $incrKey = $this->generateTestKey('test:semaphore:perf:incr:acquire:release');
        $zsetKey = $this->generateTestKey('test:semaphore:perf:zset:acquire:release');
        $limit = 10;
        $iterations = 1000;

        // 测试 IncrSemaphore 完整获取和释放操作
        $incrSemaphore = $this->createIncrSemaphore(self::$redis, $incrKey, $limit, 600);
        $incrTimes = [];
        $incrStart = microtime(true);

        for ($i = 0; $i < $iterations; $i++) {
            $opStart = microtime(true);
            if ($incrSemaphore->acquire()) {
                $incrSemaphore->release();
            }
            $opEnd = microtime(true);
            $incrTimes[] = ($opEnd - $opStart) * 1000; // 转换为毫秒
        }

        $incrEnd = microtime(true);
        $incrTotalTime = $incrEnd - $incrStart;
        $incrAvgTime = array_sum($incrTimes) / count($incrTimes);
        $incrMinTime = min($incrTimes);
        $incrMaxTime = max($incrTimes);

        // 测试 ZsetSemaphore 完整获取和释放操作（每次新实例，与线上单进程生命周期形态一致）
        $zsetTimes = [];
        $zsetStart = microtime(true);

        for ($i = 0; $i < $iterations; $i++) {
            $opStart = microtime(true);
            $zsetSemaphore = $this->createZsetSemaphore(self::$redis, $zsetKey, $limit, 600);
            if ($zsetSemaphore->acquire()) {
                $zsetSemaphore->release();
            }
            $opEnd = microtime(true);
            $zsetTimes[] = ($opEnd - $opStart) * 1000; // 转换为毫秒
        }

        $zsetEnd = microtime(true);
        $zsetTotalTime = $zsetEnd - $zsetStart;
        $zsetAvgTime = array_sum($zsetTimes) / count($zsetTimes);
        $zsetMinTime = min($zsetTimes);
        $zsetMaxTime = max($zsetTimes);

        // 计算性能差异百分比
        $performanceDiff = (($zsetAvgTime - $incrAvgTime) / $incrAvgTime) * 100;

        echo "\n=== ZsetSemaphore vs IncrSemaphore 完整获取和释放操作平均耗时对比 ===\n";
        echo "测试次数: {$iterations}\n";
        echo "Limit: {$limit}\n";
        echo "\nIncrSemaphore:\n";
        echo "  - 总耗时: " . number_format($incrTotalTime, 4) . " 秒\n";
        echo "  - 平均耗时: " . number_format($incrAvgTime, 4) . " 毫秒/次（完整获取+释放）\n";
        echo "  - 最小耗时: " . number_format($incrMinTime, 4) . " 毫秒\n";
        echo "  - 最大耗时: " . number_format($incrMaxTime, 4) . " 毫秒\n";
        echo "  - 吞吐量: " . number_format($iterations / $incrTotalTime, 2) . " 操作/秒\n";
        echo "\nZsetSemaphore:\n";
        echo "  - 总耗时: " . number_format($zsetTotalTime, 4) . " 秒\n";
        echo "  - 平均耗时: " . number_format($zsetAvgTime, 4) . " 毫秒/次（完整获取+释放）\n";
        echo "  - 最小耗时: " . number_format($zsetMinTime, 4) . " 毫秒\n";
        echo "  - 最大耗时: " . number_format($zsetMaxTime, 4) . " 毫秒\n";
        echo "  - 吞吐量: " . number_format($iterations / $zsetTotalTime, 2) . " 操作/秒\n";
        echo "\n性能对比:\n";
        echo "  - 性能差异: " . number_format($performanceDiff, 2) . "%\n";
        if ($performanceDiff > 0) {
            echo "  - IncrSemaphore 比 ZsetSemaphore 快 " . number_format($performanceDiff, 2) . "%\n";
        } else {
            echo "  - ZsetSemaphore 比 IncrSemaphore 快 " . number_format(abs($performanceDiff), 2) . "%\n";
        }

        // 验证两种实现都能正常工作
        $this->assertGreaterThan(0, $incrAvgTime, 'IncrSemaphore 平均耗时应该大于 0');
        $this->assertGreaterThan(0, $zsetAvgTime, 'ZsetSemaphore 平均耗时应该大于 0');
    }

    /**
     * 基准测试：ZsetSemaphore acquire 性能（每次新实例，模拟独立消费者进程形态）
     */
    public function testZsetSemaphoreAcquirePerformance()
    {
        $key = $this->generateTestKey('test:semaphore:perf:zset:acquire');
        $limit = 100;
        $iterations = 1000;

        $semaphores = [];
        $startTime = microtime(true);
        $successCount = 0;

        for ($i = 0; $i < $iterations; $i++) {
            $semaphore = $this->createZsetSemaphore(self::$redis, $key, $limit, 600);
            if ($semaphore->acquire()) {
                $successCount++;
                $semaphores[] = $semaphore;
            }
        }

        $endTime = microtime(true);
        $totalTime = $endTime - $startTime;
        $avgTime = ($totalTime / $iterations) * 1000; // 转换为毫秒

        // 清理
        foreach ($semaphores as $semaphore) {
            $semaphore->release();
        }

        echo "\n=== ZsetSemaphore Acquire 性能测试 ===\n";
        echo "总操作数: {$iterations}\n";
        echo "成功数: {$successCount}\n";
        echo "总耗时: " . number_format($totalTime, 4) . " 秒\n";
        echo "平均耗时: " . number_format($avgTime, 2) . " 毫秒/次\n";
        echo "吞吐量: " . number_format($iterations / $totalTime, 2) . " 操作/秒\n";

        // 性能断言：平均耗时应该小于 2 毫秒（Lua 含 TYPE/清理/ZADD 等多条命令，含 token 生成）
        // 注意：实际性能取决于网络延迟和 Redis 服务器性能
        $this->assertLessThan(2.0, $avgTime, '平均耗时应该小于 2 毫秒');
    }

    /**
     * 基准测试：ZsetSemaphore acquire-release 循环性能
     */
    public function testZsetAcquireReleaseCyclePerformance()
    {
        $key = $this->generateTestKey('test:semaphore:perf:zset:cycle');
        $limit = 10;
        $cycles = 500;

        $semaphore = $this->createZsetSemaphore(self::$redis, $key, $limit, 600);

        $startTime = microtime(true);

        for ($i = 0; $i < $cycles; $i++) {
            $semaphore->acquire();
            $semaphore->release();
        }

        $endTime = microtime(true);
        $totalTime = $endTime - $startTime;
        $avgTime = ($totalTime / $cycles) * 1000; // 转换为毫秒

        echo "\n=== ZsetSemaphore Acquire-Release 循环性能测试 ===\n";
        echo "循环次数: {$cycles}\n";
        echo "总耗时: " . number_format($totalTime, 4) . " 秒\n";
        echo "平均耗时: " . number_format($avgTime, 2) . " 毫秒/循环\n";
        echo "吞吐量: " . number_format($cycles / $totalTime, 2) . " 循环/秒\n";

        // 性能断言：平均耗时应该小于 3 毫秒（acquire + release 两次操作，阈值对齐现有循环用例）
        // 注意：实际性能取决于网络延迟和 Redis 服务器性能
        $this->assertLessThan(3.0, $avgTime, '平均耗时应该小于 3 毫秒');
    }

    /**
     * 基准测试：ZsetSemaphore 心跳节流收益
     *
     * Consumer 每条消息/每次 wait 都会调 heartbeat；节流窗口内（ttl/3）直接本地返回不打 Redis。
     * 若未节流，1000 次真实 eval 本地连接至少数百毫秒；节流后应接近 0。
     */
    public function testZsetHeartbeatThrottlePerformance()
    {
        $key = $this->generateTestKey('test:semaphore:perf:zset:throttle');
        $iterations = 1000;

        $semaphore = $this->createZsetSemaphore(self::$redis, $key, 10, 600); // ttl=600 → interval=200 秒
        $this->assertTrue($semaphore->acquire(), '获取应该成功');
        $lastHeartbeatAt = $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt');

        $startTime = microtime(true);
        for ($i = 0; $i < $iterations; $i++) {
            $semaphore->heartbeat();
        }
        $endTime = microtime(true);
        $totalTime = ($endTime - $startTime) * 1000; // 转换为毫秒

        echo "\n=== ZsetSemaphore 心跳节流性能测试 ===\n";
        echo "心跳调用次数: {$iterations}（节流窗口内）\n";
        echo "总耗时: " . number_format($totalTime, 2) . " 毫秒\n";
        echo "平均耗时: " . number_format($totalTime / $iterations, 4) . " 毫秒/次（纯本地时间比较，0 次 Redis 调用）\n";

        // 1000 次心跳全部被本地节流拦截，总耗时应远小于 50 毫秒
        $this->assertLessThan(50.0, $totalTime, '节流窗口内的心跳调用应接近零开销');

        // 节流不应推进心跳时钟（未发生真实续期）
        $this->assertEquals($lastHeartbeatAt, $this->getInaccessibleProperty($semaphore, 'lastHeartbeatAt'));

        // 清理
        $semaphore->release();
    }
}
