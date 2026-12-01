<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\components;

use mikemadisonweb\rabbitmq\components\{
    Logger, Producer, Routing
};
use mikemadisonweb\rabbitmq\Configuration;
use mikemadisonweb\rabbitmq\events\RabbitMQPublisherEvent;
use mikemadisonweb\rabbitmq\exceptions\RuntimeException;
use mikemadisonweb\rabbitmq\tests\TestCase;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPLazyConnection;
use PhpAmqpLib\Exception\AMQPConnectionClosedException;
use PhpAmqpLib\Message\AMQPMessage;

class ProducerTest extends TestCase
{
    /**
     * Test without framework
     */
    public function testPublish()
    {
        $this->loadExtension([
            'components' => [
                'rabbitmq' => [
                    'class' => Configuration::class,
                    'connections' => [
                        [
                            'host' => 'unreal',
                        ],
                    ],
                ],
            ],
        ]);
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_publish');
        $connection
            ->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->exactly(2))
            ->method('declareAll');
        $routing->expects($this->exactly(2))
            ->method('isExchangeExists')
            ->willReturnOnConsecutiveCalls(true, false);
        $logger = $this->createMock(Logger::class);
        $producer = new Producer($connection, $routing, $logger, true);
        $producer->setSafe(true);
        // Good attempt
        $producer->publish('Test message', 'exist');
        // Non-existing exchange
        $this->expectException(RuntimeException::class);
        $producer->publish('Test message', 'not-exist');
    }

    /**
     * Test events
     */
    public function testPublishEvents()
    {
        $producerName = 'test';
        $msg = 'Some-message';
        $this->loadExtension([
            'components' => [
                'rabbitmq' => [
                    'class' => Configuration::class,
                    'connections' => [
                        [
                            'host' => 'unreal',
                        ],
                    ],
                    'producers' => [
                        [
                            'name' => $producerName,
                        ]
                    ],
                    'on before_publish' => function ($event) use ($msg) {
                        $this->assertInstanceOf(RabbitMQPublisherEvent::class, $event);
                        $this->assertSame($msg, $event->message->getBody());
                    },
                    'on after_publish' => function ($event) use ($msg) {
                        $this->assertInstanceOf(RabbitMQPublisherEvent::class, $event);
                        $this->assertSame($msg, $event->message->getBody());
                    },
                ],
            ],
        ]);
        $producer = \Yii::$app->rabbitmq->getProducer($producerName);
        $routing = $this->createMock(Routing::class);
        $routing->method('declareAll');
        $routing->method('isExchangeExists')
            ->willReturn(true);
        $this->setInaccessibleProperty($producer, 'routing', $routing);
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_publish');
        $connection
            ->method('channel')
            ->willReturn($channel);
        $this->setInaccessibleProperty($producer, 'conn', $connection);
        $producer->publish($msg, 'exchange');
    }

    /**
     * Test inside framework with different message types
     * @dataProvider checkMsgEncoding
     * @param $initial
     * @param $encoded
     */
    public function testPublishDifferentTypes($initial, $encoded)
    {
        $producerName = 'test';
        $this->loadExtension([
            'components' => [
                'rabbitmq' => [
                    'class' => Configuration::class,
                    'connections' => [
                        [
                            'host' => 'unreal',
                        ],
                    ],
                    'producers' => [
                        [
                            'name' => $producerName,
                        ]
                    ],
                    'on after_publish' => function ($event) use ($encoded) {
                        $this->assertSame($encoded, $event->message->getBody());
                    },
                ],
            ],
        ]);
        $producer = \Yii::$app->rabbitmq->getProducer($producerName);
        $routing = $this->createMock(Routing::class);
        $routing->method('declareAll');
        $routing->method('isExchangeExists')
            ->willReturn(true);
        $this->setInaccessibleProperty($producer, 'routing', $routing);
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_publish');
        $connection
            ->method('channel')
            ->willReturn($channel);
        $this->setInaccessibleProperty($producer, 'conn', $connection);
        $producer->publish($initial, 'exchange');
    }

    public function checkMsgEncoding() : array
    {
        return [
            ['String!', 'String!'],
            [['array'], 'a:1:{i:0;s:5:"array";}'],
            [1, 'i:1;'],
            [null, 'N;'],
            [new \StdClass(), 'O:8:"stdClass":0:{}'],
        ];
    }

    /**
     * 测试连接断开重连 - 验证异常识别
     * 由于重连逻辑需要实际配置，这里主要测试异常识别逻辑
     */
    public function testConnectionClosedReconnect()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->getMock();
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createSilentLogger();
        
        $producer = new Producer($connection, $routing, $logger, false);
        
        // 验证连接异常被识别为可恢复
        $isRecoverable = $this->invokeMethod($producer, 'isRecoverable', [
            new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection closed')
        ]);
        $this->assertTrue($isRecoverable, 'AMQPConnectionClosedException should be recoverable');
    }

    /**
     * 测试通道异常处理 - 验证异常识别
     */
    public function testChannelClosedException()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->getMock();
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createSilentLogger();
        
        $producer = new Producer($connection, $routing, $logger, false);
        
        // 验证通道异常被识别为可恢复
        $isRecoverable = $this->invokeMethod($producer, 'isRecoverable', [
            new \PhpAmqpLib\Exception\AMQPChannelClosedException('Channel closed')
        ]);
        $this->assertTrue($isRecoverable, 'AMQPChannelClosedException should be recoverable');
    }

    /**
     * 测试可恢复异常判断
     * 测试 isRecoverable 方法正确识别各种异常类型
     */
    public function testIsRecoverable()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->getMock();
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createSilentLogger();
        
        $producer = new Producer($connection, $routing, $logger, false);
        
        // 可恢复的异常
        $recoverableExceptions = [
            new \PhpAmqpLib\Exception\AMQPHeartbeatMissedException('Heartbeat missed'),
            new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection closed'),
            new \PhpAmqpLib\Exception\AMQPChannelClosedException('Channel closed'),
            new \PhpAmqpLib\Exception\AMQPIOException('IO error'),
            new \PhpAmqpLib\Exception\AMQPConnectionBlockedException('Connection blocked'),
            new \PhpAmqpLib\Exception\AMQPDataReadException('Data read error'),
            new \Exception('Broken pipe'),
            new \Exception('Socket closed'),
            new \Exception('Packets out of order'),
            new \Exception('Connection reset by peer'),
            new \Exception('write ECONNRESET'),
            new \Exception('timed out'),
            new \Exception('READ_ERROR'),
        ];
        
        foreach ($recoverableExceptions as $exception) {
            $isRecoverable = $this->invokeMethod($producer, 'isRecoverable', [$exception]);
            $this->assertTrue($isRecoverable, get_class($exception) . ' should be recoverable');
        }
        
        // 不可恢复的异常
        $nonRecoverableExceptions = [
            new \InvalidArgumentException('Invalid argument'),
            new \RuntimeException('Runtime error'),
            new \LogicException('Logic error'),
        ];
        
        foreach ($nonRecoverableExceptions as $exception) {
            $isRecoverable = $this->invokeMethod($producer, 'isRecoverable', [$exception]);
            $this->assertFalse($isRecoverable, get_class($exception) . ' should not be recoverable');
        }
    }

    /**
     * 测试重连失败场景 - 验证异常识别
     * 由于重连逻辑需要实际配置，这里主要测试异常识别逻辑
     */
    public function testReconnectFailure()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->getMock();
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createSilentLogger();
        
        $producer = new Producer($connection, $routing, $logger, false);
        
        // 验证连接异常被识别为可恢复
        $isRecoverable = $this->invokeMethod($producer, 'isRecoverable', [
            new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection closed')
        ]);
        $this->assertTrue($isRecoverable, 'Exception should be recoverable');
    }

    /**
     * 测试不可恢复异常
     * 验证非连接/通道异常被识别为不可恢复
     */
    public function testNonRecoverableException()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->getMock();
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createSilentLogger();
        
        $producer = new Producer($connection, $routing, $logger, false);
        
        // 验证不可恢复的异常被正确识别
        $nonRecoverableException = new \InvalidArgumentException('Invalid argument');
        $isRecoverable = $this->invokeMethod($producer, 'isRecoverable', [$nonRecoverableException]);
        $this->assertFalse($isRecoverable, 'Exception should not be recoverable');
    }

    /**
     * 测试关键字匹配的异常识别
     * 验证通过异常消息中的关键字识别可恢复异常
     */
    public function testKeywordBasedExceptionRecognition()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->getMock();
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createSilentLogger();
        
        $producer = new Producer($connection, $routing, $logger, false);
        
        // 测试各种关键字异常
        $keywordExceptions = [
            new \Exception('Broken pipe error'),
            new \Exception('Socket closed unexpectedly'),
            new \Exception('Packets out of order detected'),
            new \Exception('Connection reset by peer'),
            new \Exception('write ECONNRESET failed'),
            new \Exception('Operation timed out'),
            new \Exception('READ_ERROR occurred'),
        ];
        
        foreach ($keywordExceptions as $exception) {
            $isRecoverable = $this->invokeMethod($producer, 'isRecoverable', [$exception]);
            $this->assertTrue($isRecoverable, 'Exception with message "' . $exception->getMessage() . '" should be recoverable');
        }
    }
    /**
     * 创建一个 publish() 每次调用都记录消息体的通道，并让第 $failAttempts 次调用抛连接异常
     *
     * @param array $published
     * @param int $failAttempts
     * @return AMQPChannel
     */
    private function createPublishRecordingChannel(array &$published, int $failAttempts = 0): AMQPChannel
    {
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $channel->method('basic_publish')->willReturnCallback(function (AMQPMessage $msg) use (&$published, $failAttempts) {
            $published[] = $msg->getBody();
            if (count($published) <= $failAttempts) {
                throw new AMQPConnectionClosedException('The connection was closed.');
            }
        });

        return $channel;
    }

    /**
     * 创建一个"重连必定成功"的 Producer：handleReconnect() 被替换为接回给定的通道，
     * 这样不需要真实的 broker 就能验证 publish() 的重试逻辑
     *
     * @param AMQPChannel $channel
     * @return Producer
     */
    private function createProducerWithReconnectTo(AMQPChannel $channel): Producer
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->method('isExchangeExists')
            ->willReturn(true);
        // 事件通过 Yii::$app->rabbitmq 触发，这里只需要一个普通的 Component
        $this->mockApplication(['components' => ['rabbitmq' => ['class' => \yii\base\Component::class]]]);
        $producer = new class($connection, $routing, $this->createSilentLogger(), false) extends Producer {
            /** @var AMQPChannel 重连后可用的通道 */
            public $reconnectedChannel;
            /** @var array 重连期间经过 handleReconnect() 的次数 */
            public $reconnects = 0;

            protected function handleReconnect(\Throwable $origEx): void
            {
                $this->reconnects++;
                $this->conn->method('channel')->willReturn($this->reconnectedChannel);   // 模拟重连后的新通道
            }
        };
        $producer->reconnectedChannel = $channel;

        return $producer;
    }

    /**
     * 第一次发送遇到连接断开：重连后应当重发一次，且只重发一次
     */
    public function testPublishRetriesOnceAfterRecoverableFailure()
    {
        $published = [];
        $producer = $this->createProducerWithReconnectTo($this->createPublishRecordingChannel($published, 1));

        $producer->publish('Test message', 'exchange');

        $this->assertSame(['Test message', 'Test message'], $published, '第一次失败后应当重发同一条消息');
        $this->assertSame(1, $producer->reconnects);
    }

    /**
     * 重发也失败：把异常抛给调用方，不再继续重试
     */
    public function testPublishGivesUpWhenRetryFailsToo()
    {
        $published = [];
        $producer = $this->createProducerWithReconnectTo($this->createPublishRecordingChannel($published, 99));

        try {
            $producer->publish('Test message', 'exchange');
            $this->fail('重发失败后应当抛出异常');
        } catch (AMQPConnectionClosedException $e) {
            $this->assertSame('The connection was closed.', $e->getMessage());
        }

        $this->assertCount(2, $published, '原始一次 + 重发一次，不应更多');
        $this->assertSame(1, $producer->reconnects);
    }

    /**
     * 与连接无关的异常（如 safe 模式下交换器不存在）不触发重连和重发
     */
    public function testPublishIsNotRetriedOnNonRecoverableFailure()
    {
        $published = [];
        $channel = $this->createPublishRecordingChannel($published);
        $channel->method('basic_publish')->willReturnCallback(function () {
            throw new RuntimeException('Exchange `missing` does not declared in broker (You see this message because safe mode is ON).');
        });
        $producer = $this->createProducerWithReconnectTo($channel);

        try {
            $producer->publish('Test message', 'exchange');
            $this->fail('应当抛出异常');
        } catch (RuntimeException $e) {
            $this->assertStringContainsString('safe mode is ON', $e->getMessage());
        }

        $this->assertSame(0, $producer->reconnects, '非连接异常不应重连');
    }

    /**
     * before_publish 的处理器抛异常：消息不应被发出，异常原样传给调用方
     */
    public function testBeforePublishHandlerFailurePreventsPublish()
    {
        $this->mockApplication(['components' => ['rabbitmq' => [
            'class' => \yii\base\Component::class,
            'on before_publish' => function () {
                throw new \InvalidArgumentException('handler rejected the message');
            },
        ]]]);
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $channel->expects($this->never())
            ->method('basic_publish');
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->method('isExchangeExists')
            ->willReturn(true);
        $producer = new class($connection, $routing, $this->createSilentLogger(), false) extends Producer {
            public $reconnects = 0;

            protected function handleReconnect(\Throwable $origEx): void
            {
                $this->reconnects++;
            }
        };

        try {
            $producer->publish('Test message', 'exchange');
            $this->fail('处理器的异常应当抛出');
        } catch (\InvalidArgumentException $e) {
            $this->assertSame('handler rejected the message', $e->getMessage());
        }

        $this->assertSame(0, $producer->reconnects, '处理器抛出的非连接异常不应触发重连');
    }

    /**
     * publish() 的第 5 个参数 $headers：自定义消息头要原样写进发往 broker 的消息头（application_headers）。
     * 发送失败落库（RabbitPublishError）时 headers 会一并存下，补发靠的就是这条路径
     *
     * @dataProvider checkCustomHeaders
     * @param mixed $msgBody
     * @param bool $withHeaders 是否传入自定义消息头
     * @param array $expected 发出的消息应有的消息头；空数组表示不带消息头
     */
    public function testPublishAppliesCustomHeaders($msgBody, bool $withHeaders, array $expected)
    {
        $published = null;
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_publish')
            ->willReturnCallback(function (AMQPMessage $msg) use (&$published) {
                $published = $msg;
            });
        $producer = $this->createProducerWithReconnectTo($channel);
        // 容器创建 producer 时会注入配置里的 serializer，这里手工构造要自己设
        $producer->setSerializer('serialize');

        if ($withHeaders) {
            $producer->publish($msgBody, 'exchange', 'routing-key', [], ['trace_id' => 'abc']);
        } else {
            $producer->publish($msgBody, 'exchange', 'routing-key');
        }

        $this->assertInstanceOf(AMQPMessage::class, $published);
        if (empty($expected)) {
            $this->assertFalse($published->has('application_headers'), '没有自定义消息头时不应带 application_headers');
            return;
        }
        $this->assertSame($expected, $published->get('application_headers')->getNativeData());
    }

    public function checkCustomHeaders(): array
    {
        return [
            'custom headers' => ['Test message', true, ['trace_id' => 'abc']],
            // 非字符串消息体会被序列化：序列化标记要和自定义消息头合并在同一张表里
            'custom headers with serialized body' => [['counter' => 1], true, ['trace_id' => 'abc', 'rabbitmq.serialized' => 1]],
            'no headers' => ['Test message', false, []],
        ];
    }
}
