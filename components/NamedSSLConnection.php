<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\components;

use PhpAmqpLib\Connection\AMQPSSLConnection;

/**
 * 带连接名的 SSL 连接，用途同 NamedConnection
 *
 * connections[].ssl_context 非空时，连接类型必须是 AMQPSSLConnection 或它的子类；
 * 用这个类同样是为了把 $name 声明成真实属性，避免 PHP 8.2 起的动态属性弃用提示。
 */
class NamedSSLConnection extends AMQPSSLConnection
{
    /**
     * @var string|null 连接名，对应 connections 配置里的 name
     */
    public $name;
}
