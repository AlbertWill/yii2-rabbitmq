<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests;

use mikemadisonweb\rabbitmq\DependencyInjection;
use Yii;
use yii\helpers\ArrayHelper;
use yii\redis\Connection;

abstract class TestCase extends \PHPUnit\Framework\TestCase
{
    public static $params;

    /**
     * 是否需要调用 Reflection*::setAccessible()。
     * PHP 8.1 起私有成员默认可以通过反射访问，该方法不再起作用，PHP 8.5 起调用还会产生弃用提示
     */
    const NEEDS_SET_ACCESSIBLE = PHP_VERSION_ID < 80100;

    /**
     * Clean up after test.
     * By default the application created with [[mockApplication]] will be destroyed.
     */
    protected function tearDown(): void
    {
        parent::tearDown();
        $this->destroyApplication();
    }

    /**
     * Populates Yii::$app with a new application
     * The application will be destroyed on tearDown() automatically.
     * @param array $config The application configuration, if needed
     * @param string $appClass name of the application class to create
     */
    protected function mockApplication($config = [], $appClass = '\yii\console\Application')
    {
        new $appClass(ArrayHelper::merge([
            'id' => 'testapp',
            'basePath' => __DIR__,
            'vendorPath' => $this->getVendorPath(),
        ], $config));
    }

    protected function getVendorPath()
    {
        // 优先查找本地 vendor（不是符号链接）
        $localVendor = dirname(__DIR__) . '/vendor';
        if (is_dir($localVendor) && !is_link($localVendor)) {
            return $localVendor;
        }
        
        // 回退到外层 vendor
        $vendor = dirname(__DIR__, 2) . '/vendor';
        if (!is_dir($vendor)) {
            $vendor = dirname(__DIR__, 4);
        }
        return $vendor;
    }

    /**
     * Destroys application in Yii::$app by setting it to null.
     */
    protected function destroyApplication()
    {
        if (\Yii::$app && \Yii::$app->has('session', true)) {
            \Yii::$app->session->close();
        }
        \Yii::$app = null;
    }

    /**
     * Invokes a inaccessible method.
     * @param $object
     * @param $method
     * @param array $args
     * @param bool $revoke whether to make method inaccessible after execution
     * @return mixed
     * @since 2.0.11
     */
    protected function invokeMethod($object, $method, $args = [], $revoke = true)
    {
        $reflection = new \ReflectionObject($object);
        $method = $reflection->getMethod($method);
        if (self::NEEDS_SET_ACCESSIBLE) {
            $method->setAccessible(true);
        }
        $result = $method->invokeArgs($object, $args);
        if ($revoke && self::NEEDS_SET_ACCESSIBLE) {
            $method->setAccessible(false);
        }
        return $result;
    }

    /**
     * Sets an inaccessible object property to a designated value.
     * @param $object
     * @param $propertyName
     * @param $value
     * @param bool $revoke whether to make property inaccessible after setting
     * @since 2.0.11
     */
    protected function setInaccessibleProperty($object, $propertyName, $value, $revoke = true)
    {
        $class = new \ReflectionClass($object);
        while (!$class->hasProperty($propertyName)) {
            $class = $class->getParentClass();
        }
        $property = $class->getProperty($propertyName);
        if (self::NEEDS_SET_ACCESSIBLE) {
            $property->setAccessible(true);
        }
        $property->setValue($object, $value);
        if ($revoke && self::NEEDS_SET_ACCESSIBLE) {
            $property->setAccessible(false);
        }
    }

    /**
     * Gets an inaccessible object property.
     * @param $object
     * @param $propertyName
     * @param bool $revoke whether to make property inaccessible after getting
     * @return mixed
     */
    protected function getInaccessibleProperty($object, $propertyName, $revoke = true)
    {
        $class = new \ReflectionClass($object);
        while (!$class->hasProperty($propertyName)) {
            $class = $class->getParentClass();
        }
        $property = $class->getProperty($propertyName);
        if (self::NEEDS_SET_ACCESSIBLE) {
            $property->setAccessible(true);
        }
        $result = $property->getValue($object);
        if ($revoke && self::NEEDS_SET_ACCESSIBLE) {
            $property->setAccessible(false);
        }
        return $result;
    }

    /**
     * Load extension to test app instance
     * @param array $config
     * @throws \mikemadisonweb\rabbitmq\exceptions\InvalidConfigException
     */
    protected function loadExtension(array $config)
    {
        $this->mockApplication($config);
        $di = new DependencyInjection();
        $di->bootstrap(\Yii::$app);
    }

    /**
     * 创建一个禁用了输出的 Logger 实例（用于测试）
     * @return \mikemadisonweb\rabbitmq\components\Logger
     */
    protected function createSilentLogger()
    {
        $logger = new \mikemadisonweb\rabbitmq\components\Logger();
        $logger->options = [
            'log' => false,
            'category' => 'application',
            'print_console' => false,
            'system_memory' => false,
        ];
        return $logger;
    }

    /**
     * 测试类结束时关闭 Redis 连接，关闭过程中的错误一律忽略
     * 要捕到 Throwable：连的是 Redis 集群时 yii2-redis 会为 MOVED 重定向多开连接，
     * PHP 8 下 close() 对其中已关闭的连接续写 QUIT 抛的是 TypeError，不是 Exception
     */
    protected static function closeRedisQuietly(?Connection $redis): void
    {
        if ($redis === null || !$redis->getIsActive()) {
            return;
        }
        try {
            $redis->close();
        } catch (\Throwable $e) {
            // 忽略关闭错误
        }
    }
}
