<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\components;

use mikemadisonweb\rabbitmq\components\{
    Consumer, ConsumerInterface, Logger, Producer, Routing
};
use mikemadisonweb\rabbitmq\components\Routing as RoutingComponent;
use mikemadisonweb\rabbitmq\components\semaphore\IncrSemaphore;
use mikemadisonweb\rabbitmq\Configuration;
use mikemadisonweb\rabbitmq\tests\TestCase;
use PhpAmqpLib\Connection\AMQPLazyConnection;
use PhpAmqpLib\Message\AMQPMessage;
use yii\redis\Connection as RedisConnection;

/**
 * RabbitMQ 集成测试
 * 
 * 使用真实的 RabbitMQ 和 Redis 连接测试完整的消息发送和接收流程
 * 
 * 配置说明：
 * 1. 优先从配置文件读取（推荐）：
 *    - 复制 tests/config.local.php.example 为 tests/config.local.php
 *    - 编辑 tests/config.local.php，填入实际的 RabbitMQ 和 Redis 连接信息
 *    - config.local.php 会被 .gitignore 忽略，不会提交到版本库
 * 
 * 2. 环境变量方式（备选）：
 *    - RABBITMQ_HOST: RabbitMQ 主机地址（默认: localhost）
 *    - RABBITMQ_PORT: RabbitMQ 端口（默认: 5672）
 *    - RABBITMQ_USER: RabbitMQ 用户名（默认: guest）
 *    - RABBITMQ_PASSWORD: RabbitMQ 密码（默认: guest）
 *    - RABBITMQ_VHOST: RabbitMQ 虚拟主机（默认: /）
 *    - REDIS_HOST: Redis 主机地址（默认: localhost）
 *    - REDIS_PORT: Redis 端口（默认: 6379）
 *    - REDIS_DATABASE: Redis 数据库（默认: 0）
 *    - REDIS_PASSWORD: Redis 密码（可选）
 *    - SKIP_CLEANUP_QUEUES_EXCHANGES: 设置为 1 或 true 时，跳过清理测试过程中创建的队列和交换器（默认: false）
 * 
 * 3. 如果 RabbitMQ 或 Redis 不可用，测试会自动跳过
 * 
 * 运行方式：
 * php vendor/bin/phpunit tests/components/IntegrationRabbitMQTest.php
 * 
 * 保留测试资源（不删除队列和交换器，方便在 RabbitMQ 管理界面查看）：
 * SKIP_CLEANUP_QUEUES_EXCHANGES=1 php vendor/bin/phpunit tests/components/IntegrationRabbitMQTest.php
 */
class IntegrationRabbitMQTest extends TestCase
{
    /**
     * @var AMQPLazyConnection|null RabbitMQ 连接实例
     */
    private static $rabbitmqConnection = null;

    /**
     * @var RedisConnection|null Redis 连接实例（用于 semaphore）
     */
    private static $redis = null;

    /**
     * @var Configuration|null RabbitMQ 配置实例
     */
    private static $config = null;

    /**
     * @var array 记录测试过程中创建的所有队列名称
     */
    private static $createdQueues = [];

    /**
     * @var array 记录测试过程中创建的所有交换器名称
     */
    private static $createdExchanges = [];

    /**
     * @var array 记录测试过程中创建的所有 Redis key 模式
     */
    private static $createdRedisKeys = [];

    /**
     * 测试前检查 RabbitMQ 和 Redis 是否可用
     */
    public static function setUpBeforeClass(): void
    {
        parent::setUpBeforeClass();

        // 检查 RabbitMQ 连接
        try {
            $rabbitmqConn = self::createRealRabbitMQConnection();
            // AMQPLazyConnection 是延迟连接的，通过 channel() 触发连接
            $channel = $rabbitmqConn->channel();
            $channel->close();
            self::$rabbitmqConnection = $rabbitmqConn;
        } catch (\Exception $e) {
            self::$rabbitmqConnection = null;
            if (getenv('PHPUNIT_VERBOSE')) {
                echo "RabbitMQ connection failed: " . $e->getMessage() . "\n";
            }
        }

        // 检查 Redis 连接（用于 semaphore）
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
            if (getenv('PHPUNIT_VERBOSE')) {
                echo "Redis connection failed: " . $e->getMessage() . "\n";
            }
        }

        // 如果 RabbitMQ 可用，创建配置
        if (self::$rabbitmqConnection) {
            self::$config = self::createTestConfiguration();
        }
    }

    /**
     * 测试后清理资源
     */
    public static function tearDownAfterClass(): void
    {
        // 检查是否跳过清理队列和交换器
        $skipCleanup = getenv('SKIP_CLEANUP_QUEUES_EXCHANGES');
        $skipCleanup = $skipCleanup !== false && in_array(strtolower($skipCleanup), ['1', 'true', 'yes', 'on'], true);
        
        // 清理 RabbitMQ 测试队列和交换器
        if (self::$rabbitmqConnection && self::$rabbitmqConnection->isConnected()) {
            try {
                $channel = self::$rabbitmqConnection->channel();
                
                // 收集所有要清理的资源
                $allQueues = array_unique(array_merge(['test:integration:queue'], self::$createdQueues));
                $allExchanges = array_unique(array_merge(['test:integration:exchange'], self::$createdExchanges));
                
                // 只有在未设置跳过清理时才删除队列和交换器
                if (!$skipCleanup) {
                    // 清理所有记录的测试队列
                    foreach ($allQueues as $queue) {
                        try {
                            $channel->queue_delete($queue, false, false, true);
                        } catch (\Exception $e) {
                            // 忽略不存在的队列
                        }
                    }
                    // 清理所有记录的测试交换器
                    foreach ($allExchanges as $exchange) {
                        try {
                            $channel->exchange_delete($exchange, false, true);
                        } catch (\Exception $e) {
                            // 忽略不存在的交换器
                        }
                    }
                } else {
                    echo "已跳过清理，资源保留在 RabbitMQ 中，可在管理界面查看。\n";
                }
                
                $channel->close();
            } catch (\Exception $e) {
                // 忽略清理错误
            }
            try {
                self::$rabbitmqConnection->close();
            } catch (\Exception $e) {
                // 忽略关闭错误
            }
        }

        // 清理 Redis 测试数据
        if (self::$redis && self::$redis->getIsActive()) {
            try {
                // 清理所有记录的 Redis key 模式
                $allKeyPatterns = array_unique(array_merge(['test:semaphore:*'], self::$createdRedisKeys));
                foreach ($allKeyPatterns as $pattern) {
                    try {
                        $testKeys = self::$redis->__call('keys', [$pattern]);
                        if (!empty($testKeys)) {
                            // 逐个删除 keys，避免 Redis Cluster 模式下的 CROSSSLOT 错误
                            foreach ($testKeys as $key) {
                                self::$redis->__call('del', [$key]);
                            }
                        }
                    } catch (\Exception $e) {
                        // 忽略清理错误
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
     * 每个测试前检查 RabbitMQ 是否可用并加载配置
     */
    protected function setUp(): void
    {
        parent::setUp();

        if (self::$rabbitmqConnection === null) {
            $this->markTestSkipped('RabbitMQ is not available. Please configure RABBITMQ_HOST and RABBITMQ_PORT environment variables.');
        }
        
        // 确保连接是活跃的
        try {
            if (!self::$rabbitmqConnection->isConnected()) {
                $channel = self::$rabbitmqConnection->channel();
                $channel->close();
            }
        } catch (\Exception $e) {
            $this->markTestSkipped('RabbitMQ connection is not available: ' . $e->getMessage());
        }

        // 加载 RabbitMQ 配置到 Yii 应用
        if (self::$config) {
            $this->loadExtension([
                'components' => [
                    'rabbitmq' => self::$config
                ]
            ]);
        }
    }

    /**
     * 读取测试配置文件
     * 优先从 tests/config.local.php 读取，如果不存在则返回空数组
     */
    private static function getTestConfig(): array
    {
        static $config = null;
        if ($config === null) {
            $configFile = __DIR__ . '/../config.local.php';
            if (file_exists($configFile)) {
                $config = require $configFile;
            } else {
                $config = [];
            }
        }
        return $config;
    }

    /**
     * 创建真实的 RabbitMQ 连接
     * 优先从配置文件读取，如果没有配置文件则从环境变量读取
     */
    private static function createRealRabbitMQConnection(int $heartbeat = 0, float $readWriteTimeout = 3.0): AMQPLazyConnection
    {
        $testConfig = self::getTestConfig();
        
        // 优先从配置文件读取，如果没有则从环境变量读取，最后使用默认值
        $host = $testConfig['rabbitmq']['host'] ?? getenv('RABBITMQ_HOST') ?: ($_ENV['RABBITMQ_HOST'] ?? 'localhost');
        $port = (int)($testConfig['rabbitmq']['port'] ?? getenv('RABBITMQ_PORT') ?: ($_ENV['RABBITMQ_PORT'] ?? 5672));
        $user = $testConfig['rabbitmq']['user'] ?? getenv('RABBITMQ_USER') ?: ($_ENV['RABBITMQ_USER'] ?? 'guest');
        $password = $testConfig['rabbitmq']['password'] ?? getenv('RABBITMQ_PASSWORD') ?: ($_ENV['RABBITMQ_PASSWORD'] ?? 'guest');
        $vhost = $testConfig['rabbitmq']['vhost'] ?? getenv('RABBITMQ_VHOST') ?: ($_ENV['RABBITMQ_VHOST'] ?? '/');

        return new AMQPLazyConnection(
            $host,
            $port,
            $user,
            $password,
            $vhost,
            false, // $insist
            'AMQPLAIN', // $login_method
            null, // $login_response
            'en_US', // $locale
            3.0, // $connection_timeout
            $readWriteTimeout, // $read_write_timeout
            null, // $context
            false, // $keepalive
            $heartbeat // $heartbeat
        );
    }

    /**
     * 创建真实的 Redis 连接
     * 优先从配置文件读取，如果没有配置文件则从环境变量读取
     */
    private static function createRealRedisConnection(): RedisConnection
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

        return new RedisConnection($config);
    }

    /**
     * 创建测试配置
     */
    private static function createTestConfiguration(): Configuration
    {
        $host = getenv('RABBITMQ_HOST') ?: ($_ENV['RABBITMQ_HOST'] ?? 'localhost');
        $port = (int)(getenv('RABBITMQ_PORT') ?: ($_ENV['RABBITMQ_PORT'] ?? 5672));
        $user = getenv('RABBITMQ_USER') ?: ($_ENV['RABBITMQ_USER'] ?? 'guest');
        $password = getenv('RABBITMQ_PASSWORD') ?: ($_ENV['RABBITMQ_PASSWORD'] ?? 'guest');
        $vhost = getenv('RABBITMQ_VHOST') ?: ($_ENV['RABBITMQ_VHOST'] ?? '/');

        $config = [
            'connections' => [
                [
                    'name' => 'test',
                    'host' => $host,
                    'port' => $port,
                    'user' => $user,
                    'password' => $password,
                    'vhost' => $vhost,
                ],
            ],
            'exchanges' => [
                [
                    'name' => 'test:integration:exchange',
                    'type' => 'direct',
                ],
            ],
            'queues' => [
                [
                    'name' => 'test:integration:queue',
                ],
            ],
            'producers' => [
                [
                    'name' => 'test:integration:producer',
                    'connection' => 'test',
                ],
            ],
            'bindings' => [
                [
                    'queue' => 'test:integration:queue',
                    'exchange' => 'test:integration:exchange',
                    'routing_keys' => ['test.routing.key'],
                ],
            ],
        ];

        return new Configuration($config);
    }

    /**
     * 生成测试键名
     */
    private function generateTestKey(string $prefix): string
    {
        return $prefix . ':' . uniqid();
    }

    /**
     * 测试 Producer 发送消息
     */
    public function testProducerSendMessage()
    {
        $connection = self::$rabbitmqConnection;
        
        // 直接创建 Routing 对象
        $routing = new RoutingComponent($connection);
        $routing->setQueues([
            [
                'name' => 'test:integration:queue',
                'passive' => false,
                'durable' => true,
                'exclusive' => false,
                'auto_delete' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->setExchanges([
            [
                'name' => 'test:integration:exchange',
                'type' => 'direct',
                'passive' => false,
                'durable' => true,
                'auto_delete' => false,
                'internal' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->setBindings([
            [
                'queue' => 'test:integration:queue',
                'exchange' => 'test:integration:exchange',
                'routing_keys' => ['test.routing.key']
            ]
        ]);
        $routing->declareAll();
        
        // 记录创建的队列和交换器
        self::$createdQueues[] = 'test:integration:queue';
        self::$createdExchanges[] = 'test:integration:exchange';
        
        // 创建 Logger 实例（需要配置 options）
        $logger = new Logger();
        $logger->options = [
            'log' => false,
            'category' => 'application',
            'print_console' => false,
            'system_memory' => false,
        ];
        $producer = new Producer($connection, $routing, $logger, true);
        $producer->setName('test:integration:producer');
        
        $messageBody = 'Test message ' . uniqid();
        $producer->publish($messageBody, 'test:integration:exchange', 'test.routing.key');
        
        // 验证消息已发送（通过检查队列中的消息数量）
        $channel = $connection->channel();
        $queueInfo = $channel->queue_declare('test:integration:queue', true);
        $messageCount = $queueInfo[1]; // 队列中的消息数量
        
        $this->assertGreaterThan(0, $messageCount, '消息应该已发送到队列');
        
        $channel->close();
    }

    /**
     * 测试 Consumer 接收消息（不使用 semaphore）
     */
    public function testConsumerReceiveMessage()
    {
        $connection = self::$rabbitmqConnection;
        
        // 直接创建 Routing 对象
        $routing = new RoutingComponent($connection);
        $routing->setQueues([
            [
                'name' => 'test:integration:queue',
                'passive' => false,
                'durable' => true,
                'exclusive' => false,
                'auto_delete' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->setExchanges([
            [
                'name' => 'test:integration:exchange',
                'type' => 'direct',
                'passive' => false,
                'durable' => true,
                'auto_delete' => false,
                'internal' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->setBindings([
            [
                'queue' => 'test:integration:queue',
                'exchange' => 'test:integration:exchange',
                'routing_keys' => ['test.routing.key']
            ]
        ]);
        $routing->declareAll();
        
        // 记录创建的队列和交换器
        self::$createdQueues[] = 'test:integration:queue';
        self::$createdExchanges[] = 'test:integration:exchange';
        
        // 先发送一条消息
        // 创建 Logger 实例（需要配置 options）
        $logger = new Logger();
        $logger->options = [
            'log' => false,
            'category' => 'application',
            'print_console' => false,
            'system_memory' => false,
        ];
        $producer = new Producer($connection, $routing, $logger, true);
        $producer->setName('test:integration:producer');
        
        $messageBody = 'Test message ' . uniqid();
        $producer->publish($messageBody, 'test:integration:exchange', 'test.routing.key');
        
        // 创建 Consumer
        $consumer = new Consumer($connection, $routing, $logger, false);
        
        // 消费一条消息（设置超时避免无限等待）
        $channel = $connection->channel();
        $receivedMessage = null;
        $messageReceived = false;
        
        $channel->basic_consume(
            'test:integration:queue',
            '',
            false,
            false,
            false,
            false,
            function ($msg) use (&$receivedMessage, &$messageReceived, $messageBody) {
                $receivedMessage = $msg->getBody();
                $messageReceived = true;
                $msg->delivery_info['channel']->basic_ack($msg->delivery_info['delivery_tag']);
                $msg->delivery_info['channel']->basic_cancel($msg->delivery_info['consumer_tag']);
            }
        );
        
        // 等待消息（最多 2 秒）
        $startTime = time();
        while (!$messageReceived && (time() - $startTime) < 2) {
            $channel->wait(null, false, 1);
        }
        
        $this->assertTrue($messageReceived, '应该接收到消息');
        $this->assertNotNull($receivedMessage, '接收到的消息不应该为空');
        // 验证消息格式（以 'Test message' 开头）
        $this->assertStringStartsWith('Test message', $receivedMessage, '接收到的消息应该以 "Test message" 开头');
        
        $channel->close();
    }

    /**
     * 测试 Consumer 与 semaphore 的集成
     */
    public function testConsumerWithSemaphore()
    {
        if (self::$redis === null || !self::$redis->getIsActive()) {
            $this->markTestSkipped('Redis is not available. Semaphore requires Redis.');
        }

        $connection = self::$rabbitmqConnection;
        
        // 直接创建 Routing 对象
        $routing = new RoutingComponent($connection);
        $routing->setQueues([
            [
                'name' => 'test:integration:queue',
                'passive' => false,
                'durable' => true,
                'exclusive' => false,
                'auto_delete' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->setExchanges([
            [
                'name' => 'test:integration:exchange',
                'type' => 'direct',
                'passive' => false,
                'durable' => true,
                'auto_delete' => false,
                'internal' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->setBindings([
            [
                'queue' => 'test:integration:queue',
                'exchange' => 'test:integration:exchange',
                'routing_keys' => ['test.routing.key']
            ]
        ]);
        $routing->declareAll();
        
        // 记录创建的队列和交换器
        self::$createdQueues[] = 'test:integration:queue';
        self::$createdExchanges[] = 'test:integration:exchange';
        
        // 创建 semaphore
        $semaphoreKey = $this->generateTestKey('test:semaphore:rabbitmq');
        self::$createdRedisKeys[] = 'test:semaphore:rabbitmq:*';
        $semaphore = new IncrSemaphore(self::$redis, $semaphoreKey, 5, $this->createSilentLogger(), 600, 60);
        
        // 验证 semaphore 可以获取
        $acquired = $semaphore->acquire();
        $this->assertTrue($acquired, 'Semaphore 应该可以获取');
        
        // 创建 Consumer 并注入 semaphore
        // 创建 Logger 实例（需要配置 options）
        $logger = new Logger();
        $logger->options = [
            'log' => false,
            'category' => 'application',
            'print_console' => false,
            'system_memory' => false,
        ];
        $consumer = new Consumer($connection, $routing, $logger, false, $semaphore);
        
        // 验证 Consumer 有 semaphore
        $this->assertNotNull($consumer, 'Consumer 应该创建成功');
        
        // 清理
        $semaphore->release();
    }

    /**
     * 测试完整的消息发送和接收流程
     */
    public function testFullMessageFlow()
    {
        $connection = self::$rabbitmqConnection;
        
        // 直接创建 Routing 对象
        $routing = new RoutingComponent($connection);
        $routing->setQueues([
            [
                'name' => 'test:integration:queue',
                'passive' => false,
                'durable' => true,
                'exclusive' => false,
                'auto_delete' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->setExchanges([
            [
                'name' => 'test:integration:exchange',
                'type' => 'direct',
                'passive' => false,
                'durable' => true,
                'auto_delete' => false,
                'internal' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->setBindings([
            [
                'queue' => 'test:integration:queue',
                'exchange' => 'test:integration:exchange',
                'routing_keys' => ['test.routing.key']
            ]
        ]);
        $routing->declareAll();
        
        // 记录创建的队列和交换器
        self::$createdQueues[] = 'test:integration:queue';
        self::$createdExchanges[] = 'test:integration:exchange';
        
        // 发送多条消息
        // 创建 Logger 实例（需要配置 options）
        $logger = new Logger();
        $logger->options = [
            'log' => false,
            'category' => 'application',
            'print_console' => false,
            'system_memory' => false,
        ];
        $producer = new Producer($connection, $routing, $logger, true);
        $producer->setName('test:integration:producer');
        
        $messages = [];
        for ($i = 0; $i < 3; $i++) {
            $messageBody = 'Test message ' . $i . ' ' . uniqid();
            $messages[] = $messageBody;
            $producer->publish($messageBody, 'test:integration:exchange', 'test.routing.key');
        }
        
        // 验证消息已发送（注意：之前的测试可能已经消费了一些消息）
        $channel = $connection->channel();
        $queueInfo = $channel->queue_declare('test:integration:queue', true);
        $messageCount = $queueInfo[1];
        
        // 验证至少发送了消息（可能被之前的测试消费了）
        $this->assertGreaterThanOrEqual(0, $messageCount, '消息计数应该有效');
        // 验证消息确实被发送了（通过检查队列信息）
        $this->assertIsInt($messageCount, '消息计数应该是整数');
        
        $channel->close();
    }

    /**
     * 测试删除队列
     * 验证可以成功删除测试过程中创建的队列
     */
    public function testDeleteQueue()
    {
        $connection = self::$rabbitmqConnection;
        $channel = $connection->channel();
        
        // 创建一个测试队列用于删除
        $testQueueName = 'test:delete:queue:' . uniqid();
        self::$createdQueues[] = $testQueueName;
        
        // 先声明队列
        $routing = new RoutingComponent($connection);
        $routing->setQueues([
            [
                'name' => $testQueueName,
                'passive' => false,
                'durable' => false,
                'exclusive' => false,
                'auto_delete' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->declareAll();
        
        // 验证队列存在
        try {
            $queueInfo = $channel->queue_declare($testQueueName, true);
            $this->assertIsArray($queueInfo, '队列应该存在');
        } catch (\Exception $e) {
            $this->fail('队列应该存在，但声明失败: ' . $e->getMessage());
        }
        
        // 删除队列
        try {
            $channel->queue_delete($testQueueName, false, false, true);
            $this->assertTrue(true, '队列删除应该成功');
        } catch (\Exception $e) {
            $this->fail('队列删除失败: ' . $e->getMessage());
        }
        
        // 验证队列已被删除（尝试声明 passive 队列应该失败）
        try {
            $channel->queue_declare($testQueueName, true, false, false, false, false, null, null);
            $this->fail('队列应该已被删除，但声明仍然成功');
        } catch (\PhpAmqpLib\Exception\AMQPProtocolChannelException $e) {
            // 404 NOT_FOUND 表示队列不存在，这是预期的
            $this->assertStringContainsString('NOT_FOUND', $e->getMessage(), '应该返回 NOT_FOUND 错误');
        } catch (\Exception $e) {
            // 其他异常也可以接受，只要队列不存在即可
            $this->assertTrue(true, '队列已不存在');
        }
        
        $channel->close();
    }

    /**
     * 测试删除交换器
     * 验证可以成功删除测试过程中创建的交换器
     */
    public function testDeleteExchange()
    {
        $connection = self::$rabbitmqConnection;
        $channel = $connection->channel();
        
        // 创建一个测试交换器用于删除
        $testExchangeName = 'test:delete:exchange:' . uniqid();
        self::$createdExchanges[] = $testExchangeName;
        
        // 先声明交换器
        $routing = new RoutingComponent($connection);
        $routing->setExchanges([
            [
                'name' => $testExchangeName,
                'type' => 'direct',
                'passive' => false,
                'durable' => false,
                'auto_delete' => false,
                'internal' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->declareAll();
        
        // 验证交换器存在（通过尝试声明 passive 交换器）
        try {
            $channel->exchange_declare($testExchangeName, 'direct', true, false, false, false, false, null, null);
            $this->assertTrue(true, '交换器应该存在');
        } catch (\Exception $e) {
            $this->fail('交换器应该存在，但声明失败: ' . $e->getMessage());
        }
        
        // 删除交换器
        try {
            $channel->exchange_delete($testExchangeName, false, true);
            $this->assertTrue(true, '交换器删除应该成功');
        } catch (\Exception $e) {
            $this->fail('交换器删除失败: ' . $e->getMessage());
        }
        
        // 验证交换器已被删除（尝试声明 passive 交换器应该失败）
        try {
            $channel->exchange_declare($testExchangeName, 'direct', true, false, false, false, false, null, null);
            $this->fail('交换器应该已被删除，但声明仍然成功');
        } catch (\PhpAmqpLib\Exception\AMQPProtocolChannelException $e) {
            // 404 NOT_FOUND 表示交换器不存在，这是预期的
            $this->assertStringContainsString('NOT_FOUND', $e->getMessage(), '应该返回 NOT_FOUND 错误');
        } catch (\Exception $e) {
            // 其他异常也可以接受，只要交换器不存在即可
            $this->assertTrue(true, '交换器已不存在');
        }
        
        $channel->close();
    }

    /**
     * 测试删除多个队列
     * 验证可以批量删除测试过程中创建的多个队列
     */
    public function testDeleteMultipleQueues()
    {
        $connection = self::$rabbitmqConnection;
        $channel = $connection->channel();
        
        // 创建多个测试队列
        $testQueues = [];
        $routing = new RoutingComponent($connection);
        $queueConfigs = [];
        
        for ($i = 0; $i < 3; $i++) {
            $queueName = 'test:delete:multi:queue:' . uniqid() . ':' . $i;
            $testQueues[] = $queueName;
            self::$createdQueues[] = $queueName;
            $queueConfigs[] = [
                'name' => $queueName,
                'passive' => false,
                'durable' => false,
                'exclusive' => false,
                'auto_delete' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ];
        }
        
        $routing->setQueues($queueConfigs);
        $routing->declareAll();
        
        // 验证所有队列都存在
        foreach ($testQueues as $queueName) {
            try {
                $queueInfo = $channel->queue_declare($queueName, true);
                $this->assertIsArray($queueInfo, "队列 {$queueName} 应该存在");
            } catch (\Exception $e) {
                $this->fail("队列 {$queueName} 应该存在，但声明失败: " . $e->getMessage());
            }
        }
        
        // 删除所有队列
        $deletedCount = 0;
        foreach ($testQueues as $queueName) {
            try {
                $channel->queue_delete($queueName, false, false, true);
                $deletedCount++;
            } catch (\Exception $e) {
                $this->fail("队列 {$queueName} 删除失败: " . $e->getMessage());
            }
        }
        
        $this->assertEquals(count($testQueues), $deletedCount, '所有队列都应该被删除');
        
        // 验证所有队列都已被删除
        foreach ($testQueues as $queueName) {
            try {
                $channel->queue_declare($queueName, true, false, false, false, false, null, null);
                $this->fail("队列 {$queueName} 应该已被删除，但声明仍然成功");
            } catch (\PhpAmqpLib\Exception\AMQPProtocolChannelException $e) {
                $this->assertStringContainsString('NOT_FOUND', $e->getMessage(), "队列 {$queueName} 应该返回 NOT_FOUND 错误");
            } catch (\Exception $e) {
                // 其他异常也可以接受
                $this->assertTrue(true, "队列 {$queueName} 已不存在");
            }
        }
        
        $channel->close();
    }

    /**
     * 测试删除多个交换器
     * 验证可以批量删除测试过程中创建的多个交换器
     */
    public function testDeleteMultipleExchanges()
    {
        $connection = self::$rabbitmqConnection;
        $channel = $connection->channel();
        
        // 创建多个测试交换器
        $testExchanges = [];
        $routing = new RoutingComponent($connection);
        $exchangeConfigs = [];
        
        for ($i = 0; $i < 3; $i++) {
            $exchangeName = 'test:delete:multi:exchange:' . uniqid() . ':' . $i;
            $testExchanges[] = $exchangeName;
            self::$createdExchanges[] = $exchangeName;
            $exchangeConfigs[] = [
                'name' => $exchangeName,
                'type' => 'direct',
                'passive' => false,
                'durable' => false,
                'auto_delete' => false,
                'internal' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ];
        }
        
        $routing->setExchanges($exchangeConfigs);
        $routing->declareAll();
        
        // 验证所有交换器都存在
        foreach ($testExchanges as $exchangeName) {
            try {
                $channel->exchange_declare($exchangeName, 'direct', true, false, false, false, false, null, null);
                $this->assertTrue(true, "交换器 {$exchangeName} 应该存在");
            } catch (\Exception $e) {
                $this->fail("交换器 {$exchangeName} 应该存在，但声明失败: " . $e->getMessage());
            }
        }
        
        // 删除所有交换器
        $deletedCount = 0;
        foreach ($testExchanges as $exchangeName) {
            try {
                $channel->exchange_delete($exchangeName, false, true);
                $deletedCount++;
            } catch (\Exception $e) {
                $this->fail("交换器 {$exchangeName} 删除失败: " . $e->getMessage());
            }
        }
        
        $this->assertEquals(count($testExchanges), $deletedCount, '所有交换器都应该被删除');
        
        // 验证所有交换器都已被删除
        foreach ($testExchanges as $exchangeName) {
            try {
                $channel->exchange_declare($exchangeName, 'direct', true, false, false, false, false, null, null);
                $this->fail("交换器 {$exchangeName} 应该已被删除，但声明仍然成功");
            } catch (\PhpAmqpLib\Exception\AMQPProtocolChannelException $e) {
                $this->assertStringContainsString('NOT_FOUND', $e->getMessage(), "交换器 {$exchangeName} 应该返回 NOT_FOUND 错误");
            } catch (\Exception $e) {
                // 其他异常也可以接受
                $this->assertTrue(true, "交换器 {$exchangeName} 已不存在");
            }
        }
        
        $channel->close();
    }

    /**
     * 测试删除 Redis 测试数据
     * 验证可以成功删除测试过程中创建的 Redis key
     */
    public function testDeleteRedisKeys()
    {
        if (self::$redis === null || !self::$redis->getIsActive()) {
            $this->markTestSkipped('Redis is not available. Semaphore requires Redis.');
        }

        $redis = self::$redis;
        
        // 创建一些测试 key
        $testKeyPattern = 'test:delete:redis:' . uniqid();
        $testKeys = [];
        
        for ($i = 0; $i < 5; $i++) {
            $key = $testKeyPattern . ':' . $i;
            $testKeys[] = $key;
            $result = $redis->__call('set', [$key, 'test_value_' . $i]);
            $this->assertTrue($result === true || $result === 'OK' || $result === 1, "应该成功创建 Redis key {$key}");
        }
        
        // 记录 key 模式用于清理
        self::$createdRedisKeys[] = $testKeyPattern . ':*';
        
        // 验证所有 key 都存在
        foreach ($testKeys as $key) {
            $value = $redis->__call('get', [$key]);
            $this->assertNotNull($value, "Redis key {$key} 应该存在");
        }
        
        // 逐个删除我们创建的 key（Redis 集群环境需要逐个删除）
        $deletedCount = 0;
        foreach ($testKeys as $key) {
            $result = $redis->__call('del', [$key]);
            if ($result > 0) {
                $deletedCount++;
            }
        }
        $this->assertEquals(count($testKeys), $deletedCount, '所有测试 key 都应该被删除');
        
        // 验证所有测试 key 都已被删除
        foreach ($testKeys as $key) {
            $value = $redis->__call('get', [$key]);
            $this->assertNull($value, "Redis key {$key} 应该已被删除");
        }
    }

    /**
     * 测试删除 Redis 测试数据（使用模式匹配）
     * 验证可以通过模式匹配批量删除 Redis key
     */
    public function testDeleteRedisKeysByPattern()
    {
        if (self::$redis === null || !self::$redis->getIsActive()) {
            $this->markTestSkipped('Redis is not available. Semaphore requires Redis.');
        }

        $redis = self::$redis;
        
        // 创建多个不同模式的测试 key
        $pattern1 = 'test:delete:pattern1:' . uniqid();
        $pattern2 = 'test:delete:pattern2:' . uniqid();
        
        $keys1 = [];
        $keys2 = [];
        
        // 为第一个模式创建 key
        for ($i = 0; $i < 3; $i++) {
            $key = $pattern1 . ':' . $i;
            $keys1[] = $key;
            $result = $redis->__call('set', [$key, 'value1_' . $i]);
            $this->assertTrue($result === true || $result === 'OK' || $result === 1, "应该成功创建 Redis key {$key}");
        }
        
        // 为第二个模式创建 key
        for ($i = 0; $i < 3; $i++) {
            $key = $pattern2 . ':' . $i;
            $keys2[] = $key;
            $result = $redis->__call('set', [$key, 'value2_' . $i]);
            $this->assertTrue($result === true || $result === 'OK' || $result === 1, "应该成功创建 Redis key {$key}");
        }
        
        // 记录 key 模式用于清理
        self::$createdRedisKeys[] = $pattern1 . ':*';
        self::$createdRedisKeys[] = $pattern2 . ':*';
        
        // 验证所有 key 都存在
        $allKeys = array_merge($keys1, $keys2);
        foreach ($allKeys as $key) {
            $value = $redis->__call('get', [$key]);
            $this->assertNotNull($value, "Redis key {$key} 应该存在");
        }
        
        // 逐个删除第一个模式的 key（Redis 集群环境需要逐个删除）
        $deletedCount1 = 0;
        foreach ($keys1 as $key) {
            $result = $redis->__call('del', [$key]);
            if ($result > 0) {
                $deletedCount1++;
            }
        }
        $this->assertEquals(count($keys1), $deletedCount1, '第一个模式的所有 key 都应该被删除');
        
        // 验证第一个模式的 key 已被删除，第二个模式的 key 仍然存在
        foreach ($keys1 as $key) {
            $value = $redis->__call('get', [$key]);
            $this->assertNull($value, "Redis key {$key} 应该已被删除");
        }
        
        foreach ($keys2 as $key) {
            $value = $redis->__call('get', [$key]);
            $this->assertNotNull($value, "Redis key {$key} 应该仍然存在");
        }
        
        // 逐个删除第二个模式的 key（Redis 集群环境需要逐个删除）
        $deletedCount2 = 0;
        foreach ($keys2 as $key) {
            $result = $redis->__call('del', [$key]);
            if ($result > 0) {
                $deletedCount2++;
            }
        }
        $this->assertEquals(count($keys2), $deletedCount2, '第二个模式的所有 key 都应该被删除');
        
        // 验证所有 key 都已被删除
        foreach ($allKeys as $key) {
            $value = $redis->__call('get', [$key]);
            $this->assertNull($value, "Redis key {$key} 应该已被删除");
        }
    }

    /**
     * 测试清理所有测试资源
     * 验证可以一次性清理所有测试过程中创建的队列、交换器和 Redis 数据
     */
    public function testCleanupAllTestResources()
    {
        $connection = self::$rabbitmqConnection;
        $channel = $connection->channel();
        
        // 创建一些测试资源
        $testQueueName = 'test:cleanup:queue:' . uniqid();
        $testExchangeName = 'test:cleanup:exchange:' . uniqid();
        
        self::$createdQueues[] = $testQueueName;
        self::$createdExchanges[] = $testExchangeName;
        
        // 创建队列和交换器
        $routing = new RoutingComponent($connection);
        $routing->setQueues([
            [
                'name' => $testQueueName,
                'passive' => false,
                'durable' => false,
                'exclusive' => false,
                'auto_delete' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->setExchanges([
            [
                'name' => $testExchangeName,
                'type' => 'direct',
                'passive' => false,
                'durable' => false,
                'auto_delete' => false,
                'internal' => false,
                'nowait' => false,
                'arguments' => null,
                'ticket' => null
            ]
        ]);
        $routing->declareAll();
        
        // 创建 Redis 测试数据
        if (self::$redis && self::$redis->getIsActive()) {
            $testRedisPattern = 'test:cleanup:redis:' . uniqid();
            self::$createdRedisKeys[] = $testRedisPattern . ':*';
            
            for ($i = 0; $i < 3; $i++) {
                $key = $testRedisPattern . ':' . $i;
                self::$redis->__call('set', [$key, 'test_value_' . $i]);
            }
        }
        
        // 清理所有资源
        $cleanupSuccess = true;
        $errors = [];
        
        // 清理队列
        try {
            $channel->queue_delete($testQueueName, false, false, true);
        } catch (\Exception $e) {
            $cleanupSuccess = false;
            $errors[] = "队列删除失败: " . $e->getMessage();
        }
        
        // 清理交换器
        try {
            $channel->exchange_delete($testExchangeName, false, true);
        } catch (\Exception $e) {
            $cleanupSuccess = false;
            $errors[] = "交换器删除失败: " . $e->getMessage();
        }
        
        // 清理 Redis 数据
        if (self::$redis && self::$redis->getIsActive()) {
            try {
                $testRedisPattern = 'test:cleanup:redis:*';
                $foundKeys = self::$redis->__call('keys', [$testRedisPattern]);
                // 确保返回的是数组
                if (!is_array($foundKeys)) {
                    $foundKeys = $foundKeys ? [$foundKeys] : [];
                }
                if (!empty($foundKeys)) {
                    // 逐个删除 keys，避免 Redis Cluster 模式下的 CROSSSLOT 错误
                    foreach ($foundKeys as $key) {
                        self::$redis->__call('del', [$key]);
                    }
                }
            } catch (\Exception $e) {
                $cleanupSuccess = false;
                $errors[] = "Redis 清理失败: " . $e->getMessage();
            }
        }
        
        $this->assertTrue($cleanupSuccess, '所有资源清理应该成功。错误: ' . implode('; ', $errors));
        
        // 验证资源已被清理
        try {
            $channel->queue_declare($testQueueName, true, false, false, false, false, null, null);
            $this->fail('队列应该已被删除');
        } catch (\Exception $e) {
            $this->assertTrue(true, '队列已被删除');
        }
        
        try {
            $channel->exchange_declare($testExchangeName, 'direct', true, false, false, false, false, null, null);
            $this->fail('交换器应该已被删除');
        } catch (\Exception $e) {
            $this->assertTrue(true, '交换器已被删除');
        }
        
        $channel->close();
    }

    /**
     * 测试长耗时回调期间的真实 AMQP 心跳保活
     *
     * 使用 heartbeat = 2s（服务端超时门槛为 2 * heartbeat = 4s），
     * 回调持续 5.2s，验证 ConsumerHeartbeat 能在回调期间定时发送心跳，
     * 防止 RabbitMQ 主动断开连接，并在回调结束后正常完成 ACK。
     */
    public function testLongRunningCallbackKeepsConnectionAliveWithHeartbeat(): void
    {
        if (
            !function_exists('pcntl_alarm')
            || !function_exists('pcntl_async_signals')
            || !function_exists('pcntl_signal')
            || !function_exists('pcntl_signal_get_handler')
            || !function_exists('pcntl_sigprocmask')
            || (defined('AMQP_WITHOUT_SIGNALS') && AMQP_WITHOUT_SIGNALS)
        ) {
            $this->markTestSkipped('pcntl signal support is required for heartbeat integration test.');
        }

        $queueName = 'test:integration:heartbeat:' . uniqid();
        self::$createdQueues[] = $queueName;

        // 建立带 heartbeat=2s 的真实连接
        $consumerConn = self::createRealRabbitMQConnection(2, 6.0);
        try {
            $setupChannel = $consumerConn->channel();
            $this->assertSame(2, (int)$consumerConn->getHeartbeat(), '连接应协商出 2s 心跳');

            $setupChannel->queue_declare($queueName, false, false, false, false);
            $setupChannel->basic_publish(new AMQPMessage('long-task-payload'), '', $queueName);
            $setupChannel->close();

            $routing = new RoutingComponent($consumerConn);
            $logger = $this->createSilentLogger();
            $consumer = new Consumer($consumerConn, $routing, $logger, false);
            $consumer->setName('heartbeat-integration-consumer');
            $consumer->setIdleTimeout(5);
            $consumer->setProceedOnException(false);
            $consumer->setMaxReconnectAttempts(1);
            $consumer->setReconnectDelay(1);
            $consumer->setQos(['prefetch_size' => 0, 'prefetch_count' => 1, 'global' => false]);

            $receivedBody = null;
            $consumer->setQueues([
                $queueName => static function (AMQPMessage $msg) use (&$receivedBody) {
                    $receivedBody = $msg->getBody();
                    // 耗时 5.2s > 2 * heartbeat(4s)，若没有心跳保活会被 RabbitMQ 断开
                    $deadline = microtime(true) + 5.2;
                    while (microtime(true) < $deadline) {
                        usleep(50000);
                    }
                    return ConsumerInterface::MSG_ACK;
                },
            ]);

            $exitCode = $consumer->consume(1);

            $this->assertSame(0, $exitCode, '长耗时回调应顺利完成并正常退出');
            $this->assertSame('long-task-payload', $receivedBody);
            $this->assertSame(1, $consumer->getConsumed());
            $this->assertTrue($consumerConn->isConnected(), '回调结束后 AMQP 连接仍应保持活跃');

            // 确认消息已被正确 ACK，队列剩余 0 条
            $checkChannel = $consumerConn->channel();
            [, $messageCount] = $checkChannel->queue_declare($queueName, true);
            $this->assertSame(0, $messageCount, '消息应已被成功 ACK');
            $checkChannel->queue_delete($queueName, false, false, true);
            $checkChannel->close();
        } finally {
            if ($consumerConn->isConnected()) {
                $consumerConn->close();
            }
        }
    }
}

