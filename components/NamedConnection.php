<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\components;

use PhpAmqpLib\Connection\AMQPLazyConnection;

/**
 * 带连接名的延迟连接
 *
 * 扩展用 $connection->name 标识一个连接（重建连接、按连接隔离路由配置都依赖它），
 * 而 php-amqplib 的连接类没有这个属性。给对象动态添加属性自 PHP 8.2 起被弃用，PHP 9 会直接报错，
 * 所以在子类里声明。自定义 connections[].type 时，所用的连接类同样需要声明 public $name。
 */
class NamedConnection extends AMQPLazyConnection
{
    /**
     * @var string|null 连接名，对应 connections 配置里的 name
     */
    public $name;
}
