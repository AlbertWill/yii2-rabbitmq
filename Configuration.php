<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq;

use mikemadisonweb\rabbitmq\components\Consumer;
use mikemadisonweb\rabbitmq\components\ConsumerHeartbeat;
use mikemadisonweb\rabbitmq\components\NamedConnection;
use mikemadisonweb\rabbitmq\components\Producer;
use mikemadisonweb\rabbitmq\components\Routing;
use mikemadisonweb\rabbitmq\components\semaphore\Semaphore;
use mikemadisonweb\rabbitmq\components\semaphore\ZsetSemaphore;
use mikemadisonweb\rabbitmq\exceptions\InvalidConfigException;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Connection\AMQPSSLConnection;
use Yii;
use yii\base\Component;
use yii\di\NotInstantiableException;
use yii\helpers\ArrayHelper;

class Configuration extends Component
{
    const CONNECTION_SERVICE_NAME = 'rabbit_mq.connection.%s';
    const CONSUMER_SERVICE_NAME = 'rabbit_mq.consumer.%s';
    const PRODUCER_SERVICE_NAME = 'rabbit_mq.producer.%s';
    const ROUTING_SERVICE_NAME = 'rabbit_mq.routing.%s';
    const LOGGER_SERVICE_NAME = 'rabbit_mq.logger';

    const DEFAULT_CONNECTION_NAME = 'default';
    const EXTENSION_CONTROLLER_ALIAS = 'rabbitmq';
    /**
     * Extension configuration default values
     * @var array
     */
    const DEFAULTS = [
        'auto_declare' => true,
        'connections' => [
            [
                'name' => self::DEFAULT_CONNECTION_NAME,
                // 声明了 $name 属性的 AMQPLazyConnection 子类，见 NamedConnection
                'type' => NamedConnection::class,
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
                'channel_rpc_timeout' => 0.0,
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
                'declare' => true,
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
                'declare' => true,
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
                'max_reconnect_attempts' => 3,//重连尝试次数
                'reconnect_delay' => 2,//重连休息秒数(秒)
                'serializer' => 'serialize',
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
                'idle_timeout' => 60,//idle超时时间
                'idle_timeout_exit_code' => null,
                'proceed_on_exception' => false,
                'max_reconnect_attempts' => 3,//最大连接重试次数
                'reconnect_delay' => 2,//重试间隔（秒）
                'semaphore' => [
                    'type' => null,//信号量类型，必须是 Semaphore 的子类
                    'limit' => null,//如果使用信号量控制，则这个值必须为正整数
                    'ttl' => null,//过期时间（秒）
                    'acquire_sleep' => null,//获取信号量失败时的等待间隔时间（秒）
                    'on_lost' => null,//名额丢失策略：'exit'（优雅退出重抢）或 'continue'（仅告警继续）
                ],
                'deserializer' => 'unserialize',
                'systemd' => [
                    'memory_limit' => 0,
                    'workers' => 1
                ],
            ],
        ],
        'logger' => [
            'log' => false,
            'category' => 'application',
            'print_console' => true,
            'system_memory' => false,
        ],
        'semaphore' => [//默认信号量配置
            'type'=>ZsetSemaphore::class,
            'redis_component_name'=>'redis',
            'limit'=>-1,//默认值-1代表不使用信号量控制
            'ttl'=>300,//默认值300秒
            'acquire_sleep'=>30,//获取信号量失败时的等待间隔时间（秒），详情参考README.md
            'on_lost'=>Semaphore::ON_LOST_EXIT,//名额丢失策略：默认优雅退出消费循环，交由进程管理器重启重新抢占
        ]
    ];

    public $auto_declare = true;
    public $connections = [];
    public $producers = [];
    public $consumers = [];
    public $queues = [];
    public $exchanges = [];
    public $bindings = [];
    public $logger = [];
    public $semaphore = [];

    protected $isLoaded = false;

    /**
     * Get passed configuration
     * @return Configuration
     * @throws InvalidConfigException
     */
    public function getConfig() : Configuration
    {
        if(!$this->isLoaded) {
            $this->normalizeConnections();
            $this->validate();
            $this->completeWithDefaults();
            $this->isLoaded = true;
        }

        return $this;
    }

    /**
     * Get connection service
     * @param string $connectionName
     * @return object|AbstractConnection
     * @throws NotInstantiableException
     * @throws \yii\base\InvalidConfigException
     */
    public function getConnection(string $connectionName = '') : AbstractConnection
    {
        if ('' === $connectionName) {
            $connectionName = self::DEFAULT_CONNECTION_NAME;
        }

        return Yii::$container->get(sprintf(self::CONNECTION_SERVICE_NAME, $connectionName));
    }

    /**
     * 检查并按需发送指定连接的 AMQP 心跳帧（供业务层在长任务步骤间一行调用）
     *
     * 仅在连接已建立且未处于写入状态时调用 checkHeartBeat()，不会触发懒连接意外建连。
     *
     * @param string $connectionName 连接名，留空表示默认连接
     * @throws \Throwable
     */
    public function checkHeartbeat(string $connectionName = ''): void
    {
        ConsumerHeartbeat::check($this->getConnection($connectionName));
    }

    /**
     * Get producer service
     * @param string $producerName
     * @return Producer|object
     * @throws \yii\base\InvalidConfigException
     * @throws NotInstantiableException
     */
    public function getProducer(string $producerName)
    {
        return Yii::$container->get(sprintf(self::PRODUCER_SERVICE_NAME, $producerName));
    }

    /**
     * Get consumer service
     * @param string $consumerName
     * @return Consumer|object
     * @throws NotInstantiableException
     * @throws \yii\base\InvalidConfigException
     */
    public function getConsumer(string $consumerName)
    {
        return Yii::$container->get(sprintf(self::CONSUMER_SERVICE_NAME, $consumerName));
    }

    /**
     * Get routing service
     * @param AbstractConnection $connection
     * @return Routing|object|string
     * @throws NotInstantiableException
     * @throws \yii\base\InvalidConfigException
     */
    public function getRouting(AbstractConnection $connection)
    {
        return Yii::$container->get(sprintf(self::ROUTING_SERVICE_NAME, $connection->name), ['conn' => $connection]);
    }

    /**
     * Config validation
     * @throws InvalidConfigException
     */
    protected function validate()
    {
        $this->validateTopLevel();
        $this->validateMultidimensional();
        $this->validateRequired();
        $this->validateDuplicateNames(['connections', 'exchanges', 'queues', 'producers', 'consumers']);
    }

    /**
     * Validate multidimensional entries names
     * @throws InvalidConfigException
     */
    protected function validateMultidimensional()
    {
        $multidimensional = [
            'connection' => $this->connections,
            'exchange' => $this->exchanges,
            'queue' => $this->queues,
            'binding' => $this->bindings,
            'producer' => $this->producers,
            'consumer' => $this->consumers,
        ];

        foreach ($multidimensional as $configName => $configItem) {
            if (!is_array($configItem)) {
                throw new InvalidConfigException("Every {$configName} entry should be of type array.");
            }
            foreach ($configItem as $key => $value) {
                if (!is_int($key)) {
                    throw new InvalidConfigException("Invalid key: `{$key}`. There should be a list of {$configName}s in the array.");
                }
            }
        }
    }

    /**
     * Validate top level options
     * @throws InvalidConfigException
     */
    protected function validateTopLevel()
    {
        if (($this->auto_declare !== null) && !is_bool($this->auto_declare)) {
            throw new InvalidConfigException("Option `auto_declare` should be of type boolean.");
        }

        if (!is_array($this->logger)) {
            throw new InvalidConfigException("Option `logger` should be of type array.");
        }

        $this->validateArrayFields($this->logger, self::DEFAULTS['logger']);

        // 校验全局 semaphore 配置
        if (!is_array($this->semaphore)) {
            throw new InvalidConfigException("Option `semaphore` should be of type array.");
        }

        $this->validateArrayFields($this->semaphore, self::DEFAULTS['semaphore']);

        // 校验 semaphore 配置的各个字段
        if (isset($this->semaphore['type']) && $this->semaphore['type'] !== null) {
            if (!is_string($this->semaphore['type'])) {
                throw new InvalidConfigException("Semaphore option `type` should be of type string.");
            }
            if (!class_exists($this->semaphore['type'])) {
                throw new InvalidConfigException("Semaphore class '{$this->semaphore['type']}' does not exist.");
            }
            if (!is_subclass_of($this->semaphore['type'], Semaphore::class)) {
                throw new InvalidConfigException("Semaphore class '{$this->semaphore['type']}' must extend " . Semaphore::class);
            }
        }

        if (isset($this->semaphore['redis_component_name']) && $this->semaphore['redis_component_name'] !== null) {
            if (!is_string($this->semaphore['redis_component_name'])) {
                throw new InvalidConfigException("Semaphore option `redis_component_name` should be of type string.");
            }
        }

        if (isset($this->semaphore['limit']) && $this->semaphore['limit'] !== null) {
            if (!is_int($this->semaphore['limit'])) {
                throw new InvalidConfigException("Semaphore option `limit` should be of type integer.");
            }
        }

        if (isset($this->semaphore['ttl']) && $this->semaphore['ttl'] !== null) {
            if (!is_int($this->semaphore['ttl']) || $this->semaphore['ttl'] <= 0) {
                throw new InvalidConfigException("Semaphore option `ttl` should be a positive integer.");
            }
        }

        if (isset($this->semaphore['acquire_sleep']) && $this->semaphore['acquire_sleep'] !== null) {
            if (!is_int($this->semaphore['acquire_sleep']) || $this->semaphore['acquire_sleep'] < 1) {
                throw new InvalidConfigException("Semaphore option `acquire_sleep` should be a positive integer (>= 1).");
            }
        }

        if (isset($this->semaphore['on_lost']) && $this->semaphore['on_lost'] !== null) {
            if (!is_string($this->semaphore['on_lost']) || !in_array($this->semaphore['on_lost'], Semaphore::VALID_ON_LOST_POLICIES, true)) {
                $allowed = implode(', ', Semaphore::VALID_ON_LOST_POLICIES);
                throw new InvalidConfigException("Semaphore option `on_lost` should be one of: {$allowed}.");
            }
        }
    }

    /**
     * Validate required options
     * @throws InvalidConfigException
     */
    protected function validateRequired()
    {
        foreach ($this->connections as $connection) {
            $this->validateArrayFields($connection, self::DEFAULTS['connections'][0]);
            if (!isset($connection['url']) && !isset($connection['host'])) {
                throw new InvalidConfigException('Either `url` or `host` options required for configuring connection.');
            }
            if (isset($connection['url']) && (isset($connection['host']) || isset($connection['port']))) {
                throw new InvalidConfigException('Connection options `url` and `host:port` should not be both specified, configuration is ambigious.');
            }
            if (!isset($connection['name'])) {
                throw new InvalidConfigException('Connection name is required when multiple connections is specified.');
            }
            if (isset($connection['type']) && !is_subclass_of($connection['type'], AbstractConnection::class)) {
                throw new InvalidConfigException('Connection type should be a subclass of PhpAmqpLib\Connection\AbstractConnection.');
            }
            if (!empty($connection['ssl_context']) && empty($connection['type'])) {
                throw new InvalidConfigException('If you are using a ssl connection, the connection type must be AMQPSSLConnection::class');
            }
            // 也接受 AMQPSSLConnection 的子类（如 NamedSSLConnection）
            if (!empty($connection['ssl_context']) && $connection['type'] !== AMQPSSLConnection::class
                && !is_subclass_of($connection['type'], AMQPSSLConnection::class)) {
                throw new InvalidConfigException('If you are using a ssl connection, the connection type must be AMQPSSLConnection::class');
            }
        }

        foreach ($this->exchanges as $exchange) {
            $this->validateArrayFields($exchange, self::DEFAULTS['exchanges'][0]);
            if (!isset($exchange['name'])) {
                throw new InvalidConfigException('Exchange name should be specified.');
            }
            if (!isset($exchange['type'])) {
                throw new InvalidConfigException('Exchange type should be specified.');
            }
            $allowed = ['direct', 'topic', 'fanout', 'headers'];
            if (!in_array($exchange['type'], $allowed, true)) {
                $allowed = implode(', ', $allowed);
                throw new InvalidConfigException("Unknown exchange type `{$exchange['type']}`. Allowed values are: {$allowed}");
            }
        }
        foreach ($this->queues as $queue) {
            $this->validateArrayFields($queue, self::DEFAULTS['queues'][0]);
        }
        foreach ($this->bindings as $binding) {
            $this->validateArrayFields($binding, self::DEFAULTS['bindings'][0]);
            if (!isset($binding['exchange'])) {
                throw new InvalidConfigException('Exchange name is required for binding.');
            }
            if (!$this->isNameExist($this->exchanges, $binding['exchange'])) {
                throw new InvalidConfigException("`{$binding['exchange']}` defined in binding doesn't configured in exchanges.");
            }
            if (isset($binding['routing_keys']) && !is_array($binding['routing_keys'])) {
                throw new InvalidConfigException('Option `routing_keys` should be an array.');
            }
            if ((!isset($binding['queue']) && !isset($binding['to_exchange'])) || isset($binding['queue'], $binding['to_exchange'])) {
                throw new InvalidConfigException('Either `queue` or `to_exchange` options should be specified to create binding.');
            }
            if (isset($binding['queue']) && !$this->isNameExist($this->queues, $binding['queue'])) {
                throw new InvalidConfigException("`{$binding['queue']}` defined in binding doesn't configured in queues.");
            }
        }
        foreach ($this->producers as $producer) {
            $this->validateArrayFields($producer, self::DEFAULTS['producers'][0]);
            if (!isset($producer['name'])) {
                throw new InvalidConfigException('Producer name is required.');
            }
            if (isset($producer['connection']) && !$this->isNameExist($this->connections, $producer['connection'])) {
                throw new InvalidConfigException("Connection `{$producer['connection']}` defined in producer doesn't configured in connections.");
            }
            if (isset($producer['safe']) && !is_bool($producer['safe'])) {
                throw new InvalidConfigException('Producer option safe should be of type boolean.');
            }
            if (!isset($producer['connection']) && !$this->isNameExist($this->connections, self::DEFAULT_CONNECTION_NAME)) {
                throw new InvalidConfigException("Connection for producer `{$producer['name']}` is required.");
            }
            if (isset($producer['serializer']) && !is_callable($producer['serializer'])) {
                throw new InvalidConfigException('Producer `serializer` option should be a callable.');
            }
            if (isset($producer['max_reconnect_attempts'])) {
                if (!is_int($producer['max_reconnect_attempts']) || $producer['max_reconnect_attempts'] < 1) {
                    throw new InvalidConfigException('Producer option `max_reconnect_attempts` should be a positive integer (>= 1).');
                }
            }
            if (isset($producer['reconnect_delay'])) {
                if (!is_int($producer['reconnect_delay']) || $producer['reconnect_delay'] < 0) {
                    throw new InvalidConfigException('Producer option `reconnect_delay` should be a non-negative integer (>= 0).');
                }
            }
        }
        foreach ($this->consumers as $consumer) {
            $this->validateArrayFields($consumer, self::DEFAULTS['consumers'][0]);
            if (!isset($consumer['name'])) {
                throw new InvalidConfigException('Consumer name is required.');
            }
            if (isset($consumer['connection']) && !$this->isNameExist($this->connections, $consumer['connection'])) {
                throw new InvalidConfigException("Connection `{$consumer['connection']}` defined in consumer doesn't configured in connections.");
            }
            if (!isset($consumer['connection']) && !$this->isNameExist($this->connections, self::DEFAULT_CONNECTION_NAME)) {
                throw new InvalidConfigException("Connection for consumer `{$consumer['name']}` is required.");
            }
            if (!isset($consumer['callbacks']) || empty($consumer['callbacks'])) {
                throw new InvalidConfigException("No callbacks specified for consumer `{$consumer['name']}`.");
            }
            if (isset($consumer['qos']) && !is_array($consumer['qos'])) {
                throw new InvalidConfigException('Consumer option `qos` should be of type array.');
            }
            if (isset($consumer['proceed_on_exception']) && !is_bool($consumer['proceed_on_exception'])) {
                throw new InvalidConfigException('Consumer option `proceed_on_exception` should be of type boolean.');
            }
            if (isset($consumer['max_reconnect_attempts'])) {
                if (!is_int($consumer['max_reconnect_attempts']) || $consumer['max_reconnect_attempts'] < 1) {
                    throw new InvalidConfigException('Consumer option `max_reconnect_attempts` should be a positive integer (>= 1).');
                }
            }
            if (isset($consumer['reconnect_delay'])) {
                if (!is_int($consumer['reconnect_delay']) || $consumer['reconnect_delay'] < 0) {
                    throw new InvalidConfigException('Consumer option `reconnect_delay` should be a non-negative integer (>= 0).');
                }
            }
            if (isset($consumer['systemd'])) {
                if (!is_array($consumer['systemd'])) {
                    throw new InvalidConfigException('Consumer option `systemd` should be of type array.');
                }
                if (isset($consumer['systemd']['memory_limit'])) {
                    if (!is_int($consumer['systemd']['memory_limit']) || $consumer['systemd']['memory_limit'] < 0) {
                        throw new InvalidConfigException('Consumer option `systemd.memory_limit` should be a non-negative integer (>= 0).');
                    }
                }
                if (isset($consumer['systemd']['workers'])) {
                    if (!is_int($consumer['systemd']['workers']) || $consumer['systemd']['workers'] < 1) {
                        throw new InvalidConfigException('Consumer option `systemd.workers` should be a positive integer (>= 1).');
                    }
                }
            }
            foreach ($consumer['callbacks'] as $queue => $callback) {
                if (!$this->isNameExist($this->queues, $queue)) {
                    throw new InvalidConfigException("Queue `{$queue}` from {$consumer['name']} is not defined in queues.");
                }
                if (!is_string($callback)) {
                    throw new InvalidConfigException('Consumer `callback` parameter value should be a class name or service name in DI container.');
                }
            }
            if (isset($consumer['deserializer']) && !is_callable($consumer['deserializer'])) {
                throw new InvalidConfigException('Consumer `deserializer` option should be a callable.');
            }

            // 校验 consumer 的 semaphore 配置
            if (isset($consumer['semaphore'])) {
                if (!is_array($consumer['semaphore'])) {
                    throw new InvalidConfigException("Consumer `{$consumer['name']}` option `semaphore` should be of type array.");
                }

                // 验证允许的字段（只允许 type、limit、ttl、acquire_sleep、on_lost，不允许 redis_component_name）
                $allowedSemaphoreFields = ['type', 'limit', 'ttl', 'acquire_sleep', 'on_lost'];
                $undeclaredFields = array_diff_key($consumer['semaphore'], array_flip($allowedSemaphoreFields));
                if (!empty($undeclaredFields)) {
                    $asString = json_encode($undeclaredFields);
                    throw new InvalidConfigException("Consumer `{$consumer['name']}` semaphore configuration contains unknown options: {$asString}");
                }

                // 校验各个字段的类型和值
                if (isset($consumer['semaphore']['type']) && $consumer['semaphore']['type'] !== null) {
                    if (!is_string($consumer['semaphore']['type'])) {
                        throw new InvalidConfigException("Consumer `{$consumer['name']}` semaphore option `type` should be of type string.");
                    }
                    if (!class_exists($consumer['semaphore']['type'])) {
                        throw new InvalidConfigException("Consumer `{$consumer['name']}` semaphore class '{$consumer['semaphore']['type']}' does not exist.");
                    }
                    if (!is_subclass_of($consumer['semaphore']['type'], Semaphore::class)) {
                        throw new InvalidConfigException("Consumer `{$consumer['name']}` semaphore class '{$consumer['semaphore']['type']}' must extend " . Semaphore::class);
                    }
                }

                if (isset($consumer['semaphore']['limit']) && $consumer['semaphore']['limit'] !== null) {
                    if (!is_int($consumer['semaphore']['limit'])) {
                        throw new InvalidConfigException("Consumer `{$consumer['name']}` semaphore option `limit` should be of type integer.");
                    }
                }

                if (isset($consumer['semaphore']['ttl']) && $consumer['semaphore']['ttl'] !== null) {
                    if (!is_int($consumer['semaphore']['ttl']) || $consumer['semaphore']['ttl'] <= 0) {
                        throw new InvalidConfigException("Consumer `{$consumer['name']}` semaphore option `ttl` should be a positive integer.");
                    }
                }

                if (isset($consumer['semaphore']['acquire_sleep']) && $consumer['semaphore']['acquire_sleep'] !== null) {
                    if (!is_int($consumer['semaphore']['acquire_sleep']) || $consumer['semaphore']['acquire_sleep'] < 1) {
                        throw new InvalidConfigException("Consumer `{$consumer['name']}` semaphore option `acquire_sleep` should be a positive integer (>= 1).");
                    }
                }

                if (isset($consumer['semaphore']['on_lost']) && $consumer['semaphore']['on_lost'] !== null) {
                    if (!is_string($consumer['semaphore']['on_lost']) || !in_array($consumer['semaphore']['on_lost'], Semaphore::VALID_ON_LOST_POLICIES, true)) {
                        $allowed = implode(', ', Semaphore::VALID_ON_LOST_POLICIES);
                        throw new InvalidConfigException("Consumer `{$consumer['name']}` semaphore option `on_lost` should be one of: {$allowed}.");
                    }
                }
            }
        }
    }

    /**
     * Validate config entry value
     * @param array $passed
     * @param array $required
     * @throws InvalidConfigException
     */
    protected function validateArrayFields(array $passed, array $required)
    {
        $undeclaredFields = array_diff_key($passed, $required);
        if (!empty($undeclaredFields)) {
            $asString = json_encode($undeclaredFields);
            throw new InvalidConfigException("Unknown options: {$asString}");
        }
    }

    /**
     * Check entrees for duplicate names
     * @param array $keys
     * @throws InvalidConfigException
     */
    protected function validateDuplicateNames(array $keys)
    {
        foreach ($keys as $key) {
            $names = [];
            foreach ($this->$key as $item) {
                if (!isset($item['name'])) {
                    $item['name'] = '';
                }
                if (isset($names[$item['name']])) {
                    throw new InvalidConfigException("Duplicate name `{$item['name']}` in {$key}");
                }
                $names[$item['name']] = true;
            }
        }
    }

    /**
     * Allow certain flexibility on connection configuration
     * @throws InvalidConfigException
     */
    protected function normalizeConnections()
    {
        if (empty($this->connections)) {
            throw new InvalidConfigException('Option `connections` should have at least one entry.');
        }
        if (ArrayHelper::isAssociative($this->connections)) {
            $this->connections[0] = $this->connections;
        }
        if (count($this->connections) === 1) {
            if (!isset($this->connections[0]['name'])) {
                $this->connections[0]['name'] = self::DEFAULT_CONNECTION_NAME;
            }
        }
    }

    /**
     * Merge passed config with extension defaults
     */
    protected function completeWithDefaults()
    {
        $defaults = self::DEFAULTS;
        if (null === $this->auto_declare) {
            $this->auto_declare = $defaults['auto_declare'];
        }
        if (empty($this->logger)) {
            $this->logger = $defaults['logger'];
        } else {
            foreach ($defaults['logger'] as $key => $option) {
                if (!isset($this->logger[$key])) {
                    $this->logger[$key] = $option;
                }
            }
        }
        if (empty($this->semaphore)) {
            $this->semaphore = $defaults['semaphore'];
        } else {
            foreach ($defaults['semaphore'] as $key => $option) {
                if (!isset($this->semaphore[$key])) {
                    $this->semaphore[$key] = $option;
                }
            }
        }
        $multi = ['connections', 'bindings', 'exchanges', 'queues', 'producers', 'consumers'];
        foreach ($multi as $key) {
            foreach ($this->$key as &$item) {
                $item = array_replace_recursive($defaults[$key][0], $item);
            }
        }
    }

    /**
     * Check if an entry with specific name exists in array
     * @param array $multidimentional
     * @param string $name
     * @return bool
     */
    private function isNameExist(array $multidimentional, string $name)
    {
        if($name == '') {
            foreach ($multidimentional as $item) {
                if (!isset($item['name'])) {
                    return true;
                }
            }
            return false;
        }
        $key = array_search($name, array_column($multidimentional, 'name'), true);
        if (is_int($key)) {
            return true;
        }

        return false;
    }
}
