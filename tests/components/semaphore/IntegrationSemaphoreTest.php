<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\components\semaphore;

use mikemadisonweb\rabbitmq\components\semaphore\IncrSemaphore;
use mikemadisonweb\rabbitmq\components\semaphore\ZsetSemaphore;
use mikemadisonweb\rabbitmq\tests\TestCase;
use yii\redis\Connection;

/**
 * Semaphore 集成测试
 * 
 * 使用真实的 Redis 连接测试 semaphore 的并发场景
 * 
 * 配置说明：
 * 1. 优先从配置文件读取（推荐）：
 *    - 复制 tests/config.local.php.example 为 tests/config.local.php
 *    - 编辑 tests/config.local.php，填入实际的 Redis 连接信息
 *    - config.local.php 会被 .gitignore 忽略，不会提交到版本库
 * 
 * 2. 环境变量方式（备选）：
 *    - REDIS_HOST: Redis 主机地址（默认: localhost）
 *    - REDIS_PORT: Redis 端口（默认: 6379）
 *    - REDIS_DATABASE: Redis 数据库（默认: 0）
 *    - REDIS_PASSWORD: Redis 密码（可选）
 * 
 * 3. 如果 Redis 不可用，测试会自动跳过
 * 
 * 运行方式：
 * php vendor/bin/phpunit tests/components/semaphore/IntegrationSemaphoreTest.php
 */
class IntegrationSemaphoreTest extends TestCase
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
            // 测试连接是否可用（使用 __call 调用 PING）
            $result = $redis->__call('ping', []);
            // PING 成功返回 true 或 'PONG'
            if ($result === true || $result === 'PONG' || $result === 1) {
                self::$redis = $redis;
            } else {
                self::$redis = null;
            }
        } catch (\Exception $e) {
            // Redis 不可用，测试将跳过
            // 输出错误信息用于调试（仅在详细模式下）
            if (getenv('PHPUNIT_VERBOSE')) {
                echo "Redis connection failed: " . $e->getMessage() . "\n";
                echo "Host: " . (getenv('REDIS_HOST') ?: 'not set') . "\n";
                echo "Port: " . (getenv('REDIS_PORT') ?: 'not set') . "\n";
            }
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
                // 清理测试使用的 key
                $testKeys = self::$redis->__call('keys', ['test:semaphore:*']);
                if (!empty($testKeys)) {
                    // 逐个删除 keys，避免 Redis Cluster 模式下的 CROSSSLOT 错误
                    foreach ($testKeys as $key) {
                        self::$redis->__call('del', [$key]);
                    }
                }
            } catch (\Exception $e) {
                // 忽略清理错误
            }
            self::closeRedisQuietly(self::$redis);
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
     * 读取 key 的类型（兼容 RESP2 字符串 / RESP3 table 返回形态）
     */
    private function getKeyType(string $key): string
    {
        $type = self::$redis->__call('type', [$key]);
        if (is_array($type)) {
            $type = $type['ok'] ?? 'none';
        }
        return (string)$type;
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
        
        // 如果密码是空字符串，转换为 null
        if ($password === '') {
            $password = null;
        }
        
        // 调试输出（仅在详细模式下）
        if (getenv('PHPUNIT_VERBOSE')) {
            echo "Redis config - Host: $host, Port: $port, Database: $database, Password: " . ($password ? '***' : 'none') . "\n";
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
     * 生成唯一的测试 key
     */
    private function generateTestKey(string $prefix = 'test:semaphore'): string
    {
        return $prefix . ':' . uniqid('', true);
    }

    /**
     * 测试 IncrSemaphore 的真实并发获取
     */
    public function testIncrSemaphoreRealConcurrentAcquire()
    {
        $limit = 5;
        $concurrentCount = 10;
        $key = $this->generateTestKey('test:incr:concurrent');
        
        $semaphores = [];
        $results = [];
        
        // 创建多个 semaphore 实例
        for ($i = 0; $i < $concurrentCount; $i++) {
            $semaphores[] = $this->createIncrSemaphore(self::$redis, $key, $limit, 600);
        }
        
        // 顺序执行 acquire（在实际场景中，这些操作会同时发生）
        // 但由于 Redis 的原子性，即使顺序执行也能验证 limit 的正确性
        for ($i = 0; $i < $concurrentCount; $i++) {
            $results[] = $semaphores[$i]->acquire();
        }
        
        // 验证成功数量不超过 limit
        $successCount = 0;
        foreach ($results as $result) {
            if ($result) {
                $successCount++;
            }
        }
        
        $this->assertEquals($limit, $successCount, "应该有 {$limit} 个成功获取");
        $this->assertLessThanOrEqual($limit, $successCount, "成功数量不应超过 limit");
        
        // 清理：释放所有已获取的 semaphore
        foreach ($semaphores as $index => $semaphore) {
            if ($results[$index]) {
                $semaphore->release();
            }
        }
    }

    /**
     * 测试获取-释放-再获取的完整流程（真实 Redis）
     */
    public function testRealAcquireReleaseAcquireFlow()
    {
        $key = $this->generateTestKey('test:acquire:release');
        $limit = 3;
        
        // 第一轮：获取
        $semaphore1 = $this->createIncrSemaphore(self::$redis, $key, $limit, 600);
        $result1 = $semaphore1->acquire();
        $this->assertTrue($result1, '第一次获取应该成功');
        
        // 释放
        $semaphore1->release();
        
        // 第二轮：再次获取
        $semaphore2 = $this->createIncrSemaphore(self::$redis, $key, $limit, 600);
        $result2 = $semaphore2->acquire();
        $this->assertTrue($result2, '释放后应该可以再次获取');
        
        // 清理
        $semaphore2->release();
    }

    /**
     * 测试达到 limit 后释放，其他实例可以获取（真实 Redis）
     */
    public function testRealAcquireUntilLimitThenReleaseAndAcquire()
    {
        $key = $this->generateTestKey('test:limit:release');
        $limit = 3;
        
        $semaphores = [];
        $results = [];
        
        // 创建多个实例
        for ($i = 0; $i < $limit + 2; $i++) {
            $semaphores[] = $this->createZsetSemaphore(self::$redis, $key, $limit, 600);
        }
        
        // 连续获取直到达到 limit
        for ($i = 0; $i < $limit; $i++) {
            $results[] = $semaphores[$i]->acquire();
            $this->assertTrue($results[$i], "第 " . ($i + 1) . " 次获取应该成功");
        }
        
        // 达到 limit 后应该无法获取
        $result = $semaphores[$limit]->acquire();
        $this->assertFalse($result, '达到 limit 后应该无法获取');
        
        // 释放第一个
        $semaphores[0]->release();
        
        // 释放后应该可以再次获取
        $result = $semaphores[$limit]->acquire();
        $this->assertTrue($result, '释放后应该可以再次获取');
        
        // 清理：释放所有已获取的
        for ($i = 1; $i < $limit; $i++) {
            $semaphores[$i]->release();
        }
        $semaphores[$limit]->release();
    }

    /**
     * 测试多次获取和释放的循环（真实 Redis）
     */
    public function testRealMultipleAcquireReleaseCycles()
    {
        $key = $this->generateTestKey('test:cycles');
        $limit = 5;
        $cycles = 10;
        
        $semaphore = $this->createIncrSemaphore(self::$redis, $key, $limit, 600);
        
        // 执行多次获取-释放循环
        for ($i = 0; $i < $cycles; $i++) {
            $result = $semaphore->acquire();
            $this->assertTrue($result, "第 " . ($i + 1) . " 次循环获取应该成功");
            
            $semaphore->release();
        }
    }

    /**
     * 测试 heartbeat 续期功能（真实 Redis）
     */
    public function testRealHeartbeat()
    {
        $key = $this->generateTestKey('test:heartbeat');
        
        $semaphore = $this->createIncrSemaphore(self::$redis, $key, 5, 10); // TTL = 10 秒
        
        // 获取 semaphore
        $result = $semaphore->acquire();
        $this->assertTrue($result, '获取应该成功');
        
        // 等待 3 秒，让 TTL 减少
        sleep(3);
        
        // 检查 TTL（应该小于 10）
        $ttl1 = self::$redis->__call('ttl', [$key]);
        $this->assertGreaterThan(0, $ttl1, 'TTL 应该大于 0');
        $this->assertLessThan(10, $ttl1, '等待后 TTL 应该小于 10');
        
        // 执行 heartbeat
        $semaphore->heartbeat();
        
        // 检查 TTL 是否被刷新（应该接近 10）
        $ttl2 = self::$redis->__call('ttl', [$key]);
        $this->assertGreaterThan($ttl1, $ttl2, 'heartbeat 后 TTL 应该被刷新');
        $this->assertLessThanOrEqual(10, $ttl2, 'TTL 应该小于等于 10');
        $this->assertGreaterThan(8, $ttl2, 'TTL 应该接近 10（至少大于 8）');
        
        // 清理
        $semaphore->release();
    }

    /**
     * 测试 acquire_wait 功能（真实 Redis）
     * 
     * 注意：由于 PHP 是单线程的，无法真正模拟异步释放场景
     * 此测试主要验证 acquire_wait 在信号量可用时能正确获取
     */
    public function testRealAcquireWait()
    {
        $key = $this->generateTestKey('test:acquire:wait');
        $limit = 1;
        
        // 第一个实例获取成功
        $semaphore1 = $this->createIncrSemaphore(self::$redis, $key, $limit, 600, 1); // acquireSleep = 1 秒
        $result1 = $semaphore1->acquire();
        $this->assertTrue($result1, '第一个实例应该成功获取');
        
        // 第二个实例应该无法立即获取（因为 limit = 1）
        $semaphore2 = $this->createIncrSemaphore(self::$redis, $key, $limit, 600, 1);
        $result2 = $semaphore2->acquire();
        $this->assertFalse($result2, '第二个实例应该无法立即获取');
        
        // 释放第一个实例
        $semaphore1->release();
        
        // 第二个实例使用 acquire_wait 应该可以获取
        // 由于信号量已经可用，acquire_wait 会立即成功（不会等待）
        $result3 = $semaphore2->acquire_wait();
        $this->assertTrue($result3, '释放后，acquire_wait 应该可以获取');
        
        // 验证 acquire_wait 的基本功能：能够成功获取已释放的信号量
        // 注意：在单线程环境中无法测试真正的等待行为，因为无法在 acquire_wait 执行过程中异步释放
        
        // 清理
        $semaphore2->release();
    }

    /**
     * 测试边界情况：limit = 1（真实 Redis）
     */
    public function testRealAcquireReleaseWithLimitOne()
    {
        $key = $this->generateTestKey('test:limit:one');
        
        $semaphore1 = $this->createZsetSemaphore(self::$redis, $key, 1, 600);
        $semaphore2 = $this->createZsetSemaphore(self::$redis, $key, 1, 600);
        $semaphore3 = $this->createZsetSemaphore(self::$redis, $key, 1, 600);
        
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
        
        // 清理
        $semaphore3->release();
    }

    /**
     * 测试并发场景：多个实例同时获取，验证实际成功数量（真实 Redis）
     * 
     * 这个测试模拟真实的并发场景，通过快速顺序执行来模拟并发
     */
    public function testRealConcurrentAcquireWithStatistics()
    {
        $key = $this->generateTestKey('test:concurrent:stats');
        $limit = 5;
        $concurrentCount = 20; // 20 个并发请求
        
        $semaphores = [];
        $results = [];
        $timings = [];
        
        // 创建多个 semaphore 实例
        for ($i = 0; $i < $concurrentCount; $i++) {
            $semaphores[] = $this->createZsetSemaphore(self::$redis, $key, $limit, 600);
        }
        
        // 快速顺序执行 acquire（模拟并发）
        $startTime = microtime(true);
        for ($i = 0; $i < $concurrentCount; $i++) {
            $acquireStart = microtime(true);
            $results[] = $semaphores[$i]->acquire();
            $acquireEnd = microtime(true);
            $timings[] = $acquireEnd - $acquireStart;
        }
        $endTime = microtime(true);
        
        // 统计结果
        $successCount = 0;
        $failCount = 0;
        foreach ($results as $result) {
            if ($result) {
                $successCount++;
            } else {
                $failCount++;
            }
        }
        
        // 验证结果
        $this->assertEquals($limit, $successCount, "应该有 {$limit} 个成功获取");
        $this->assertEquals($concurrentCount - $limit, $failCount, "应该有 " . ($concurrentCount - $limit) . " 个失败");
        $this->assertLessThan(5.0, $endTime - $startTime, "总执行时间应该小于 5 秒");
        
        // 输出统计信息（用于调试）
        $avgTime = array_sum($timings) / count($timings);
        $maxTime = max($timings);
        $minTime = min($timings);
        
        echo "\n并发测试统计:\n";
        echo "  总请求数: {$concurrentCount}\n";
        echo "  成功数: {$successCount}\n";
        echo "  失败数: {$failCount}\n";
        echo "  总耗时: " . round($endTime - $startTime, 3) . " 秒\n";
        echo "  平均耗时: " . round($avgTime * 1000, 2) . " 毫秒\n";
        echo "  最大耗时: " . round($maxTime * 1000, 2) . " 毫秒\n";
        echo "  最小耗时: " . round($minTime * 1000, 2) . " 毫秒\n";
        
        // 清理：释放所有已获取的 semaphore
        foreach ($semaphores as $index => $semaphore) {
            if ($results[$index]) {
                $semaphore->release();
            }
        }
    }

    /**
     * 测试 ZsetSemaphore 基础流转：acquire → heartbeat 续期 → release 清空（真实 Redis）
     */
    public function testZsetSemaphoreRealAcquireReleaseHeartbeat()
    {
        $key = $this->generateTestKey('test:semaphore:zset:basic');
        $limit = 3;
        $ttl = 3; // interval = 1 秒，便于快速触发心跳窗口

        $semaphore = $this->createZsetSemaphore(self::$redis, $key, $limit, $ttl);
        $token = $this->getInaccessibleProperty($semaphore, 'token');

        // 获取成功：zset 有一个成员（本进程 token），key 类型为 zset
        $this->assertTrue($semaphore->acquire(), '获取应该成功');
        $this->assertEquals('zset', $this->getKeyType($key), 'key 类型应该是 zset');
        $this->assertEquals(1, self::$redis->__call('zcard', [$key]));

        // 记录初始 score（= now + ttl）
        $scoreBefore = (float)self::$redis->__call('zscore', [$key, $token]);
        $this->assertGreaterThan(time(), $scoreBefore, 'score 应该是未来的过期时间戳');

        // 等待超过心跳节流窗口（1 秒）后心跳，score 应被刷新得更大
        sleep(2);
        $semaphore->heartbeat();
        $scoreAfter = (float)self::$redis->__call('zscore', [$key, $token]);
        $this->assertGreaterThan($scoreBefore + 1, $scoreAfter, 'heartbeat 后 score（过期时间戳）应该被刷新');

        // 释放后 zset 清空并立即删除 key
        $semaphore->release();
        $this->assertEquals(0, self::$redis->__call('zcard', [$key]));
        $this->assertEquals(0, self::$redis->__call('exists', [$key]), '释放后空集合应立即删除 key');
    }

    /**
     * 测试 ZsetSemaphore 核心特性：崩溃（未 release）的 token 过期后自动回收（真实 Redis）
     *
     * 这是 ZsetSemaphore 的核心优势（旧版整 key TTL 实现已删除）：
     * 崩溃进程的名额在 ttl 秒后被 acquire 自动回收，无需人工干预
     */
    public function testZsetSemaphoreCrashedTokenAutoRecycled()
    {
        $key = $this->generateTestKey('test:semaphore:zset:crash');
        $limit = 1;
        $ttl = 2;

        // 实例 A 获取后不释放（模拟进程崩溃）
        $semaphoreA = $this->createZsetSemaphore(self::$redis, $key, $limit, $ttl);
        $tokenA = $this->getInaccessibleProperty($semaphoreA, 'token');
        $this->assertTrue($semaphoreA->acquire(), 'A 获取应该成功');

        // 等待 token 过期（score = acquire+2，3 秒后必然过期）；key 兜底 EXPIRE = ttl*2 = 4 秒
        sleep(3);

        // 实例 B 应能获取：acquire 先清理过期成员再判 limit，A 的名额被自动回收
        $semaphoreB = $this->createZsetSemaphore(self::$redis, $key, $limit, $ttl);
        $tokenB = $this->getInaccessibleProperty($semaphoreB, 'token');
        $this->assertTrue($semaphoreB->acquire(), '崩溃 token 过期后，B 应能获取名额');

        // zset 只包含 B 的 token，A 的崩溃 token 已被清理
        $this->assertEquals(1, self::$redis->__call('zcard', [$key]));
        $this->assertNull(self::$redis->__call('zscore', [$key, $tokenA]), 'A 的崩溃 token 应已被回收');
        $this->assertNotNull(self::$redis->__call('zscore', [$key, $tokenB]), 'B 的 token 应在集合中');

        // 清理
        $semaphoreB->release();
    }

    /**
     * 测试 ZsetSemaphore 对旧版实现（已删除的 HashSemaphore）遗留 SET 类型 key 的自动迁移（真实 Redis）
     */
    public function testZsetSemaphoreMigratesLegacySetKey()
    {
        $key = $this->generateTestKey('test:semaphore:zset:migrate');

        // 先用 SADD 造一个旧版实现留下的 SET 类型 key
        self::$redis->__call('sadd', [$key, 'legacy-token-1', 'legacy-token-2']);
        self::$redis->__call('expire', [$key, 300]);
        $this->assertEquals('set', $this->getKeyType($key), '前置条件：key 应为旧版 SET 类型');

        // ZsetSemaphore acquire 时检测类型不兼容，DEL 旧 key 并重建为 zset（避免 WRONGTYPE）
        $semaphore = $this->createZsetSemaphore(self::$redis, $key, 5, 600);
        $this->assertTrue($semaphore->acquire(), '迁移旧 SET key 后获取应该成功');
        $this->assertEquals('zset', $this->getKeyType($key), 'key 应已迁移为 zset 类型');
        $this->assertEquals(1, self::$redis->__call('zcard', [$key]), '旧 token 不应残留');

        // 清理
        $semaphore->release();
    }

    /**
     * 测试 ZsetSemaphore 全挂死兜底：所有进程崩溃后 key 经 EXPIRE ttl*2 自动删除（真实 Redis）
     */
    public function testZsetSemaphoreKeyExpirySafetyNet()
    {
        $key = $this->generateTestKey('test:semaphore:zset:safety');
        $limit = 1;
        $ttl = 1; // 兜底 EXPIRE = ttl*2 = 2 秒

        $semaphore = $this->createZsetSemaphore(self::$redis, $key, $limit, $ttl);
        $this->assertTrue($semaphore->acquire(), '获取应该成功');

        // 模拟全部进程崩溃：不 release 也不 heartbeat，等待超过 ttl*2
        sleep(3);

        // key 已被兜底 EXPIRE 删除，不残留垃圾 key
        $this->assertEquals(0, self::$redis->__call('exists', [$key]), '全挂死后 key 应被兜底过期删除');
    }

    /**
     * 测试 ZsetSemaphore 的 limit 强制，以及持有者重复 acquire 的幂等性（真实 Redis）
     */
    public function testZsetSemaphoreLimitEnforcementReal()
    {
        $key = $this->generateTestKey('test:semaphore:zset:limit');
        $limit = 2;

        $semaphoreA = $this->createZsetSemaphore(self::$redis, $key, $limit, 600);
        $semaphoreB = $this->createZsetSemaphore(self::$redis, $key, $limit, 600);
        $semaphoreC = $this->createZsetSemaphore(self::$redis, $key, $limit, 600);

        $this->assertTrue($semaphoreA->acquire(), '第一个应该成功');
        $this->assertTrue($semaphoreB->acquire(), '第二个应该成功');
        $this->assertFalse($semaphoreC->acquire(), '达到 limit 后应该失败');

        // 释放一个名额后可以再次获取
        $semaphoreA->release();
        $this->assertTrue($semaphoreC->acquire(), '释放后应该可以再次获取');

        // 集合已满（B、C），持有者重复 acquire 应幂等成功，且不突破 limit
        $this->assertTrue($semaphoreC->acquire(), '集合满时持有者重复 acquire 应幂等成功');
        $this->assertEquals($limit, self::$redis->__call('zcard', [$key]));

        // 清理
        $semaphoreB->release();
        $semaphoreC->release();
    }

    /**
     * 回归测试：token 仍在 ZSET 中但 score <= now（期间无人调用 acquire 清理）时，
     * heartbeat() 不得将其静默复活，应判定为名额丢失、清理过期成员并触发告警（真实 Redis）
     */
    public function testZsetSemaphoreHeartbeatDoesNotReviveExpiredToken()
    {
        $key = $this->generateTestKey('test:semaphore:zset:expired-heartbeat');
        $ttl = 2; // key 兜底 EXPIRE = ttl*2 = 4 秒

        $logger = $this->getMockBuilder(\mikemadisonweb\rabbitmq\components\Logger::class)
            ->setMethods(['printInfo'])
            ->getMock();
        $logger->options = [
            'log' => false,
            'category' => 'application',
            'print_console' => true,
            'system_memory' => false,
        ];
        $logger->expects($this->once())
            ->method('printInfo')
            ->with($this->stringContains('已丢失'), $this->identicalTo(\yii\helpers\Console::FG_RED));

        $semaphore = new ZsetSemaphore(self::$redis, $key, 1, $logger, $ttl, 10);
        $token = $this->getInaccessibleProperty($semaphore, 'token');

        $this->assertTrue($semaphore->acquire(), '获取应该成功');

        // 等待超过 ttl（2 秒）但小于 key 兜底 EXPIRE（4 秒），期间无人调用 acquire 清理
        sleep(3);

        // 前置确认：token 仍在 ZSET 中但已过期
        $expiredScore = self::$redis->__call('zscore', [$key, $token]);
        $this->assertNotNull($expiredScore, '前置条件：token 应仍在 ZSET 中（未到 key 兜底过期）');

        $semaphore->heartbeat();

        $this->assertTrue($semaphore->isSlotLost(), 'score <= now 时 heartbeat 应判定名额已丢失');
        $this->assertNull(self::$redis->__call('zscore', [$key, $token]), '已过期 token 不应被续期复活，且应被清理');
        $this->assertEquals(0, self::$redis->__call('exists', [$key]), '最后一个过期 token 清理后空 key 应被删除');
    }

    /**
     * 回归测试：集合中同时存在已过期 token A 与仍有效的 token B 时，
     * A 调用 heartbeat() 应只 ZREM 清理 A 且不续期，不得误删 key 或影响 B 的有效名额（真实 Redis）
     */
    public function testZsetSemaphoreHeartbeatExpiredTokenKeepsOtherLiveTokens()
    {
        $key = $this->generateTestKey('test:semaphore:zset:expired-keep-others');

        $loggerA = $this->getMockBuilder(\mikemadisonweb\rabbitmq\components\Logger::class)
            ->setMethods(['printInfo'])
            ->getMock();
        $loggerA->options = [
            'log' => false,
            'category' => 'application',
            'print_console' => true,
            'system_memory' => false,
        ];
        $loggerA->expects($this->once())
            ->method('printInfo')
            ->with($this->stringContains('已丢失'), $this->identicalTo(\yii\helpers\Console::FG_RED));

        // A 的 ttl=2，B 的 ttl=60（B 在 A 尚未过期时获取，不会清理 A；随后 A 过期而 B 保持活跃）
        $semaphoreA = new ZsetSemaphore(self::$redis, $key, 2, $loggerA, 2, 10);
        $semaphoreB = $this->createZsetSemaphore(self::$redis, $key, 2, 60, 10);
        $tokenA = $this->getInaccessibleProperty($semaphoreA, 'token');
        $tokenB = $this->getInaccessibleProperty($semaphoreB, 'token');

        $this->assertTrue($semaphoreA->acquire(), 'A 获取应该成功');
        $this->assertTrue($semaphoreB->acquire(), 'B 获取应该成功');
        $scoreBBefore = self::$redis->__call('zscore', [$key, $tokenB]);

        // 等待超过 A 的 ttl（2 秒），期间无人调用 acquire 清理
        sleep(3);

        // 前置确认：A、B 均仍在 ZSET 中
        $this->assertEquals(2, self::$redis->__call('zcard', [$key]), '前置条件：A、B 应都在 ZSET 中');
        $this->assertNotNull(self::$redis->__call('zscore', [$key, $tokenA]));

        // A 心跳检测到自己过期：清理 A，但不应 DEL key 也不应影响 B
        $semaphoreA->heartbeat();

        $this->assertTrue($semaphoreA->isSlotLost(), 'A 应判定名额已丢失');
        $this->assertNull(self::$redis->__call('zscore', [$key, $tokenA]), 'A 的过期 token 应被 ZREM 清理');
        $this->assertEquals(1, self::$redis->__call('exists', [$key]), '仍有其他活跃 token 时不得删除 key');
        $this->assertEquals(1, self::$redis->__call('zcard', [$key]), 'ZSET 应仅保留活跃的 B');
        $this->assertEquals($scoreBBefore, self::$redis->__call('zscore', [$key, $tokenB]), 'B 的 score 不应受影响');

        // 清理 B
        $semaphoreB->release();
    }

    /**
     * 真实子进程集成测试：
     * 子进程通过 Consumer::consume() 获取真实 Redis ZsetSemaphore（limit=1, ttl=300），
     * 并在开启 ConsumerHeartbeat（heartbeat=2，SIGALRM 活跃）的消息回调中直接调用 exit(0) 绕过 finally。
     * 验证：
     * 1. 子进程退出码为 0；
     * 2. 退出后 Redis 对应 key 已被 __destruct() 立刻清理（ZCARD === 0 且 TTL === -2）；
     * 3. 新进程/新实例可立即抢占该 limit=1 的名额。
     */
    public function testConsumerExitZeroReleasesRealZsetSemaphoreImmediately()
    {
        if (!function_exists('proc_open')) {
            $this->markTestSkipped('proc_open() is required for real subprocess exit(0) verification.');
        }

        $key = $this->generateTestKey('test:semaphore:zset:exit-destruct');
        $bootstrapPath = realpath(__DIR__ . '/../../bootstrap.php');
        $configPath = __DIR__ . '/../../config.local.php';
        $vendorPath = $this->getVendorPath();

        $script = <<<'PHP'
<?php declare(strict_types=1);

require %BOOTSTRAP%;

use mikemadisonweb\rabbitmq\components\Consumer;
use mikemadisonweb\rabbitmq\components\Logger;
use mikemadisonweb\rabbitmq\components\Routing;
use mikemadisonweb\rabbitmq\components\semaphore\ZsetSemaphore;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPLazyConnection;
use PhpAmqpLib\Message\AMQPMessage;
use yii\console\Application;
use yii\redis\Connection;

$key = %KEY%;
$configPath = %CONFIG_PATH%;
$testConfig = file_exists($configPath) ? require $configPath : [];

$host = $testConfig['redis']['host'] ?? getenv('REDIS_HOST') ?: ($_ENV['REDIS_HOST'] ?? 'localhost');
$port = (int)($testConfig['redis']['port'] ?? getenv('REDIS_PORT') ?: ($_ENV['REDIS_PORT'] ?? 6379));
$database = (int)($testConfig['redis']['database'] ?? getenv('REDIS_DATABASE') ?: ($_ENV['REDIS_DATABASE'] ?? 0));
$password = $testConfig['redis']['password'] ?? getenv('REDIS_PASSWORD') ?: ($_ENV['REDIS_PASSWORD'] ?? null);
if ($password === '') {
    $password = null;
}

$redisConfig = [
    'hostname' => $host,
    'port' => $port,
    'database' => $database,
];
if ($password !== null && $password !== '') {
    $redisConfig['password'] = $password;
}

new Application([
    'id' => 'subprocess-exit-test',
    'basePath' => dirname(%BOOTSTRAP%),
    'vendorPath' => %VENDOR_PATH%,
    'components' => [
        'rabbitmq' => new class extends \yii\base\Component {},
    ],
]);

$redis = new Connection($redisConfig);
$logger = new Logger();
$logger->options = [
    'log' => false,
    'category' => 'application',
    'print_console' => false,
    'system_memory' => false,
];

$semaphore = new ZsetSemaphore($redis, $key, 1, $logger, 300, 1);

$channel = new class extends AMQPChannel {
    public $callbacks = [];
    public function __construct() {}
    public function getChannelId() { return 1; }
    public function basic_consume($queue = '', $consumer_tag = '', $no_local = false, $no_ack = false, $exclusive = false, $nowait = false, $callback = null, $ticket = null, $arguments = [])
    {
        $this->callbacks[$consumer_tag] = $callback;
        return $consumer_tag;
    }
    public function wait($allowed_methods = null, $non_blocking = false, $timeout = 0)
    {
        foreach ($this->callbacks as $cb) {
            $cb(new AMQPMessage('payload'));
        }
    }
    public function close($reply_code = 0, $reply_text = '', $method_sig = [0, 0]) {}
};

$conn = new class($channel) extends AMQPLazyConnection {
    private $stubChannel;
    public function __construct($stubChannel) { $this->stubChannel = $stubChannel; }
    public function connectOnConstruct(): bool { return false; }
    public function channel($channel_id = null) { return $this->stubChannel; }
    public function getHeartbeat() { return 2; }
    public function isConnected() { return true; }
    public function isWriting() { return false; }
    public function checkHeartBeat() {}
    public function close($reply_code = 0, $reply_text = '', $method_sig = [0, 0]) {}
    public function __destruct() {}
};

$routing = new class($conn) extends Routing {
    public function __construct($conn) {}
    public function declareAll(): bool { return true; }
};

$consumer = new Consumer($conn, $routing, $logger, false, $semaphore);
$consumer->setQueues([
    'test-exit-queue' => static function (AMQPMessage $msg) use ($redis, $key): void {
        $card = (int)$redis->__call('zcard', [$key]);
        echo "ACQUIRED:{$card}\n";
        if (function_exists('fflush')) {
            fflush(STDOUT);
        }
        // 模拟业务回调捕获特定异常后直接 exit(0)，跳过 onReceive/consume 的 finally 块
        exit(0);
    },
]);

// 放入容器单例模拟真实 Yii2 运行时生命周期
\Yii::$container->setSingleton('test.exit.consumer', static function () use ($consumer) {
    return $consumer;
});
\Yii::$container->get('test.exit.consumer');

$consumer->consume();
PHP;

        $script = str_replace(
            ['%BOOTSTRAP%', '%KEY%', '%CONFIG_PATH%', '%VENDOR_PATH%'],
            [var_export($bootstrapPath, true), var_export($key, true), var_export($configPath, true), var_export($vendorPath, true)],
            $script
        );

        $descriptors = [
            0 => ['pipe', 'r'],
            1 => ['pipe', 'w'],
            2 => ['pipe', 'w'],
        ];

        $process = proc_open(escapeshellarg(PHP_BINARY), $descriptors, $pipes);
        $this->assertIsResource($process, '应成功启动 PHP 子进程');

        fwrite($pipes[0], $script);
        fclose($pipes[0]);

        $stdout = stream_get_contents($pipes[1]);
        fclose($pipes[1]);

        $stderr = stream_get_contents($pipes[2]);
        fclose($pipes[2]);

        $exitCode = proc_close($process);

        $this->assertSame(0, $exitCode, "子进程退出码应为 0，stdout: {$stdout}, stderr: {$stderr}");
        $this->assertStringContainsString('ACQUIRED:1', $stdout, "子进程应成功获取信号量并进入回调，stdout: {$stdout}, stderr: {$stderr}");

        // 退出后信号量 key 应被 Consumer::__destruct() 立即清理
        $this->assertEquals(0, self::$redis->__call('zcard', [$key]), '子进程 exit(0) 后 ZCARD 应立即为 0');
        $this->assertEquals(-2, self::$redis->__call('ttl', [$key]), '子进程 exit(0) 后空 key 应被 DEL（TTL === -2）');

        // 新实例可立即抢占 limit=1 的名额
        $nextSemaphore = $this->createZsetSemaphore(self::$redis, $key, 1, 300, 1);
        $this->assertTrue($nextSemaphore->acquire(), '子进程 exit(0) 释放后，新进程应能立即抢占名额');
        $nextSemaphore->release();
    }
}

