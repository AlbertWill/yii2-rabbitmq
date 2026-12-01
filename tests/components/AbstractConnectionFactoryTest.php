<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\components;

use mikemadisonweb\rabbitmq\components\AbstractConnectionFactory;
use mikemadisonweb\rabbitmq\components\NamedConnection;
use mikemadisonweb\rabbitmq\components\NamedSSLConnection;
use mikemadisonweb\rabbitmq\tests\TestCase;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Connection\AMQPLazyConnection;
use PhpAmqpLib\Connection\AMQPSSLConnection;

class AbstractConnectionFactoryTest extends TestCase
{
    public function testCreateConnection() {
        $testOptions = [
            'name' => 'test',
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
        ];

        $factory = new AbstractConnectionFactory(NamedConnection::class, $testOptions);
        $connection = $factory->createConnection($testOptions['name']);
        $this->assertInstanceOf(AbstractConnection::class, $connection);
        $this->assertSame('test', $connection->name);
    }

    /**
     * 扩展用 $connection->name 标识连接，而 php-amqplib 的连接类没有这个属性。
     * 给对象动态添加属性自 PHP 8.2 起被弃用（PHP 9 直接报错），所以 name 必须是声明过的属性
     */
    public function testConnectionNameIsDeclaredProperty()
    {
        $this->assertTrue(is_subclass_of(NamedConnection::class, AMQPLazyConnection::class));
        $this->assertTrue(is_subclass_of(NamedSSLConnection::class, AMQPSSLConnection::class));
        $this->assertTrue(property_exists(NamedConnection::class, 'name'));
        $this->assertTrue(property_exists(NamedSSLConnection::class, 'name'));
    }
}
