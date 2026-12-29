<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\components;

use mikemadisonweb\rabbitmq\components\{
    Consumer, ConsumerInterface, Logger, Routing
};
use mikemadisonweb\rabbitmq\components\semaphore\Semaphore;
use mikemadisonweb\rabbitmq\Configuration;
use mikemadisonweb\rabbitmq\events\RabbitMQConsumerEvent;
use mikemadisonweb\rabbitmq\exceptions\RuntimeException;
use mikemadisonweb\rabbitmq\tests\TestCase;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPLazyConnection;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;
use yii\console\Controller;

class ConsumerTest extends TestCase
{
    /**
     * @dataProvider checkConsume
     * @param $queues
     * @param $consumeCount
     */
    public function testConsume($queues, $consumeCount)
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->once())
            ->method('declareAll');
        $logger = $this->createSilentLogger();
        $consumer = new Consumer($connection, $routing, $logger, true);
        if (!empty($queues)) {
            $consumer->setQueues($queues);
        }
        $channel
            ->expects($consumeCount)
            ->method('basic_consume');
        $this->assertSame(Controller::EXIT_CODE_NORMAL, $consumer->consume());
    }

    public function checkConsume() : array
    {
        return [
            [[], $this->never()],
            [['queue' => 'callback'], $this->once()],
            [['queue1' => 'callback1', 'queue2' => 'callback2', 'queue3' => 'callback3'], $this->exactly(3)],
        ];
    }

    public function testNoAutoDeclare()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->never())
            ->method('declareAll');
        $logger = $this->createSilentLogger();
        $consumer = new Consumer($connection, $routing, $logger, false);
        $consumer->setQos(['prefetch_size' => 0, 'prefetch_count' => 0, 'global' => false]);
        $this->assertSame(Controller::EXIT_CODE_NORMAL, $consumer->consume());
    }

    public function testConsumeEvents()
    {
        $queue = 'test-queue';
        $msgBody = 'Test message!';
        $consumerName = 'test';
        $callbackName = 'MockCallback';
        $callback = $this->getMockBuilder(ConsumerInterface::class)
            ->setMockClassName($callbackName)
            ->getMock();
        $this->loadExtension([
            'components' => [
                'rabbitmq' => [
                    'class' => Configuration::class,
                    'connections' => [
                        [
                            'host' => 'unreal',
                        ],
                    ],
                    'queues' => [
                        [
                            'name' => $queue,
                        ],
                    ],
                    'consumers' => [
                        [
                            'name' => $consumerName,
                            'callbacks' => [$queue => $callbackName],
                        ]
                    ],
                    'on before_consume' => function ($event) use ($msgBody) {
                        $this->assertInstanceOf(RabbitMQConsumerEvent::class, $event);
                        $this->assertSame($msgBody, $event->message->getBody());
                    },
                    'on after_consume' => function ($event) use ($msgBody) {
                        $this->assertInstanceOf(RabbitMQConsumerEvent::class, $event);
                        $this->assertSame($msgBody, $event->message->getBody());
                    },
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
        $connection->method('channel')
            ->willReturn($channel);
        $logger = $this->createMock(Logger::class);
        $routing = $this->createMock(Routing::class);
        $consumer = \Yii::$app->rabbitmq->getConsumer($consumerName);
        $this->setInaccessibleProperty($consumer, 'routing', $routing);
        $this->setInaccessibleProperty($consumer, 'conn', $connection);
        $this->setInaccessibleProperty($consumer, 'logger', $logger);
        $msg = new AMQPMessage($msgBody);
        $this->invokeMethod($consumer, 'onReceive', [$msg, $queue, [$callback, 'execute']]);
    }

    public function testOnReceive()
    {
        $queue = 'test-queue';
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
        $callback = $this->createMock(ConsumerInterface::class);
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->never())
            ->method('declareAll');
        $logger = $this->createMock(Logger::class);
        $consumer = $this->getMockBuilder(Consumer::class)
            ->setConstructorArgs([$connection, $routing, $logger, false])
            ->setMethods(['sendResult'])
            ->getMock();
        $msgBody = 'Test message';
        $consumer->method('sendResult')
            ->willThrowException(new \Exception($msgBody));
        $msg = new AMQPMessage($msgBody);
        // No exception should be thrown
        $consumer->setProceedOnException(true);
        $before = $consumer->getConsumed();
        $this->assertTrue($this->invokeMethod($consumer, 'onReceive', [$msg, $queue, [$callback, 'execute']]));
        $this->assertSame($before + 1, $consumer->getConsumed());
        // Exception should be thrown
        $consumer->setProceedOnException(false);
        $this->expectExceptionMessage($msgBody);
        $callback->expects($this->once())
            ->method('execute');
        $logger->expects($this->once())
            ->method('logError');
        $this->invokeMethod($consumer, 'onReceive', [$msg, $queue, [$callback, 'execute']]);
    }

    /**
     * @dataProvider checkMsgTypes
     * @param $userData
     */
    public function testOnReceiveDifferentTypes($userData)
    {
        $queue = 'test-queue';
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
        $callback = $this->createMock(ConsumerInterface::class);
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->never())
            ->method('declareAll');
        $logger = $this->createMock(Logger::class);
        $consumer = $this->getMockBuilder(Consumer::class)
            ->setConstructorArgs([$connection, $routing, $logger, false])
            ->setMethods(['sendResult'])
            ->getMock();
        $consumer->setDeserializer('json_decode');
        $msgBody = json_encode($userData);
        $msg = new AMQPMessage($msgBody);
        $headers['rabbitmq.serialized'] = 1;
        $headersTable = new AMQPTable($headers);
        $msg->set('application_headers', $headersTable);
        $this->invokeMethod($consumer, 'onReceive', [$msg, $queue, [$callback, 'execute']]);
        $this->assertEquals($userData, $msg->getBody());
    }

    public function checkMsgTypes() : array
    {
        return [
            ['String!'],
            [['array']],
            [1],
            [1.1],
            [null],
            [new \StdClass()],
        ];
    }

    public function testForceStop()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_cancel');
        // 模拟已经注册了消费者（有 callbacks）
        $channel->callbacks = ['queue-unnamed-123' => 'callback'];
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->never())
            ->method('declareAll');
        $logger = $this->createMock(Logger::class);
        $consumer = $this->getMockBuilder(Consumer::class)
            ->setConstructorArgs([$connection, $routing, $logger, false])
            ->setMethods(['maybeStopConsumer'])
            ->getMock();
        $consumer->setQueues(['queue' => 'callback']);
        // 先调用 getChannel() 来设置 $this->ch，确保检查逻辑能正确工作
        $consumer->getChannel();
        // 模拟已经启动了消费
        $this->setInaccessibleProperty($consumer, 'consumingStarted', true);
        $consumer->stopDaemon();
    }

    public function testForceRestart()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        $consumer = $this->getMockBuilder(Consumer::class)
            ->setConstructorArgs([$connection, $routing, $logger, false])
            ->setMethods(['stopConsuming', 'renew', 'setup'])
            ->getMock();
        $consumer->expects($this->once())
            ->method('stopConsuming');
        $consumer->expects($this->once())
            ->method('renew');
        $consumer->expects($this->once())
            ->method('setup');
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->restartDaemon();
    }

    public function testConsumeWithoutSemaphore()
    {
        // 测试向后兼容：无 semaphore 时正常消费
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->once())
            ->method('declareAll');
        $logger = $this->createSilentLogger();
        // 不传入 semaphore（null）
        $consumer = new Consumer($connection, $routing, $logger, true, null);
        $consumer->setQueues(['queue' => 'callback']);
        $channel->expects($this->once())
            ->method('basic_consume');
        $this->assertSame(Controller::EXIT_CODE_NORMAL, $consumer->consume());
    }

    public function testConsumeWithSemaphoreAcquire()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->once())
            ->method('declareAll');
        $logger = $this->createSilentLogger();
        
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('acquire_wait')
            ->willReturn(true);
        
        $consumer = new Consumer($connection, $routing, $logger, true, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $channel->expects($this->once())
            ->method('basic_consume');
        $this->assertSame(Controller::EXIT_CODE_NORMAL, $consumer->consume());
    }

    public function testConsumeWithSemaphoreRelease()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->once())
            ->method('declareAll');
        $logger = $this->createSilentLogger();
        
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('acquire_wait')
            ->willReturn(true);
        $semaphore->expects($this->once())
            ->method('release');
        
        $consumer = new Consumer($connection, $routing, $logger, true, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $channel->expects($this->once())
            ->method('basic_consume');
        // consume() 会在 finally 块中释放信号量
        $this->assertSame(Controller::EXIT_CODE_NORMAL, $consumer->consume());
    }

    public function testStopDaemonReleasesSemaphore()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_cancel');
        // 模拟已经注册了消费者（有 callbacks）
        $channel->callbacks = ['queue-unnamed-123' => 'callback'];
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('release');
        
        $consumer = new Consumer($connection, $routing, $logger, false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        
        // 先调用 getChannel() 来设置 $this->ch，确保检查逻辑能正确工作
        $consumer->getChannel();
        
        // 先获取信号量（模拟已获取状态）
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);
        // 模拟已经启动了消费
        $this->setInaccessibleProperty($consumer, 'consumingStarted', true);
        
        $consumer->stopDaemon();
    }

    public function testRestartDaemonKeepsSemaphore()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $semaphore = $this->createMock(Semaphore::class);
        // restartDaemon 不应该释放信号量
        $semaphore->expects($this->never())
            ->method('release');
        
        $consumer = $this->getMockBuilder(Consumer::class)
            ->setConstructorArgs([$connection, $routing, $logger, false, $semaphore])
            ->setMethods(['stopConsuming', 'renew', 'setup'])
            ->getMock();
        $consumer->expects($this->once())
            ->method('stopConsuming');
        $consumer->expects($this->once())
            ->method('renew');
        $consumer->expects($this->once())
            ->method('setup');
        $consumer->setQueues(['queue' => 'callback']);
        
        // 先获取信号量（模拟已获取状态）
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);
        
        $consumer->restartDaemon();
    }

    public function testWaitForMessageHeartbeat()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('heartbeat');
        
        $consumer = new Consumer($connection, $routing, $logger, false, $semaphore);
        $consumer->setIdleTimeout(1);
        
        // 先获取信号量（模拟已获取状态）
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);
        
        // 模拟 wait() 正常返回
        $channel->expects($this->once())
            ->method('wait')
            ->willReturn(null);
        
        $result = $this->invokeMethod($consumer, 'waitForMessage', []);
        $this->assertFalse($result['needContinue']);
        $this->assertNull($result['exitCode']);
    }

    public function testWaitForMessageTimeoutHeartbeat()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('heartbeat');
        
        $consumer = new Consumer($connection, $routing, $logger, false, $semaphore);
        $consumer->setIdleTimeout(1);
        // 不设置 idleTimeoutExitCode，所以超时后 needContinue 应该保持为 true
        
        // 先获取信号量（模拟已获取状态）
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);
        
        // 模拟 wait() 超时
        $channel->expects($this->once())
            ->method('wait')
            ->willThrowException(new AMQPTimeoutException('Timeout'));
        
        $result = $this->invokeMethod($consumer, 'waitForMessage', []);
        // 当超时且没有设置 idleTimeoutExitCode 时，needContinue 应该保持为 true（默认值）
        $this->assertTrue($result['needContinue']);
        $this->assertNull($result['exitCode']);
    }

    public function testSemaphoreAcquireFailure()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        // 信号量获取被信号中断时，setup() 不会被执行，所以 declareAll() 不应该被调用
        $routing->expects($this->never())
            ->method('declareAll');
        $logger = $this->createSilentLogger();
        
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('acquire_wait')
            ->willReturn(false); // 返回 false 表示 sleep() 被信号中断
        
        $consumer = new Consumer($connection, $routing, $logger, true, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setName('test-consumer');
        
        // acquire_wait() 返回 false 时，acquireSemaphore() 会检查 forceStop
        // 如果 forceStop 为 true，会返回 false，consume() 会直接返回 ExitCode::OK
        // 这里模拟信号中断的情况，设置 forceStop 为 true
        $this->setInaccessibleProperty($consumer, 'forceStop', true);
        
        // 应该优雅退出，不抛出异常
        $result = $consumer->consume();
        $this->assertEquals(Controller::EXIT_CODE_NORMAL, $result);
    }

    public function testSemaphoreReleaseFailure()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('release')
            ->willThrowException(new \RuntimeException('Failed to release semaphore'));
        
        $consumer = new Consumer($connection, $routing, $logger, false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        
        // 先获取信号量（模拟已获取状态）
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);
        
        // release 失败不应该抛出异常，只记录日志
        $consumer->stopDaemon();
    }

    public function testSemaphoreHeartbeatFailure()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('heartbeat')
            ->willThrowException(new \RuntimeException('Failed to heartbeat'));
        
        $consumer = new Consumer($connection, $routing, $logger, false, $semaphore);
        $consumer->setIdleTimeout(1);
        
        // 先获取信号量（模拟已获取状态）
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);
        
        // 模拟 wait() 正常返回
        $channel->expects($this->once())
            ->method('wait')
            ->willReturn(null);
        
        // heartbeat 失败不应该抛出异常，只记录日志
        $result = $this->invokeMethod($consumer, 'waitForMessage', []);
        $this->assertFalse($result['needContinue']);
    }

    public function testConsumeExceptionReleasesSemaphore()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->once())
            ->method('declareAll');
        $logger = $this->createMock(Logger::class);
        
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('acquire_wait')
            ->willReturn(true);
        $semaphore->expects($this->once())
            ->method('release'); // 即使抛出异常，finally 块也应该释放
        
        $consumer = new Consumer($connection, $routing, $logger, true, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        
        // 模拟 waitForMessage 内部抛出异常（通过 wait 抛出异常）
        // waitForMessage 会捕获异常并重新抛出，导致 consume 循环退出
        $channel->expects($this->once())
            ->method('wait')
            ->willThrowException(new \Exception('Unexpected error'));
        
        // 设置 callbacks 不为空，让循环继续
        $channel->callbacks = ['callback1'];
        
        $this->expectException(\Exception::class);
        $this->expectExceptionMessage('Unexpected error');
        
        try {
            $consumer->consume();
        } catch (\Exception $e) {
            // 验证 semaphore 已被释放（finally 块应该执行）
            $this->assertFalse($this->getInaccessibleProperty($consumer, 'semaphoreAcquired'));
            throw $e;
        }
    }

    /**
     * 启动阶段就失败（连不上 MQ、声明拓扑或订阅被拒）：名额必须在异常抛出前释放。
     * 否则名额被已经退出的进程占到 ttl 过期，等待名额的进程这段时间内启动不了
     *
     * @dataProvider checkSetupFailures
     * @param \Throwable $exception
     */
    public function testSetupFailureReleasesSemaphore(\Throwable $exception)
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_consume')
            ->willThrowException($exception);
        // 订阅就失败了，不应该进入消费循环
        $channel->expects($this->never())
            ->method('wait');
        $connection->method('channel')
            ->willReturn($channel);
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->once())
            ->method('declareAll');
        $logger = $this->createSilentLogger();

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('acquire_wait')
            ->willReturn(true);
        // 已经拿到名额、但启动就失败了：必须释放一次
        $semaphore->expects($this->once())
            ->method('release');
        // 还没进入消费循环，不应该发心跳
        $semaphore->expects($this->never())
            ->method('heartbeat');

        $consumer = new Consumer($connection, $routing, $logger, true, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);

        try {
            $consumer->consume();
            $this->fail('setup() 的异常应当原样抛出');
        } catch (\Throwable $e) {
            $this->assertSame($exception, $e);
        }
        $this->assertFalse($this->getInaccessibleProperty($consumer, 'semaphoreAcquired'));
    }

    public function checkSetupFailures() : array
    {
        return [
            'connection failure' => [new \PhpAmqpLib\Exception\AMQPIOException('stream_socket_client(): Unable to connect')],
            'not an Exception' => [new \Error('setup exploded')],
        ];
    }

    /**
     * 测试连接断开重连 - 验证异常处理和重连逻辑
     * 由于重连逻辑复杂，这里主要测试 waitForMessage 方法对连接异常的处理
     */
    public function testConnectionClosedReconnect()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'reconnect', 'isConnected', 'close'])
            ->getMock();
        
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait', 'close', 'getChannelId', 'basic_consume', 'basic_qos'])
            ->getMock();
        
        $connection->method('channel')
            ->willReturn($channel);
        $connection->method('isConnected')
            ->willReturn(true);
        // reconnect 可能内部调用 disableHeartbeat，我们让它返回自身以支持链式调用
        $connection->method('reconnect')
            ->willReturnSelf();
        $connection->method('close')
            ->willReturn(null);
        
        $channel->method('getChannelId')
            ->willReturn(1);
        $channel->method('close')
            ->willReturn(null);
        $channel->method('basic_consume')
            ->willReturn(null);
        $channel->method('basic_qos')
            ->willReturn(null);
        
        $routing = $this->createMock(Routing::class);
        $routing->expects($this->atLeastOnce())
            ->method('declareAll');
        
        $logger = $this->createMock(Logger::class);
        $logger->expects($this->atLeastOnce())
            ->method('logDebug');
        
        $consumer = new Consumer($connection, $routing, $logger, true, null);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setMaxReconnectAttempts(3);
        $consumer->setReconnectDelay(0);
        
        // wait 抛出连接异常，重连成功后直接返回（不会再次调用 wait）
        $channel->expects($this->once())
            ->method('wait')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection closed'));
        
        // 测试 waitForMessage 方法处理连接异常
        // 重连成功后，needContinue 应该是 true，表示需要继续循环（在下一次循环中再次调用 wait）
        $result = $this->invokeMethod($consumer, 'waitForMessage', []);
        $this->assertTrue($result['needContinue'], 'Should continue loop after reconnection (will call wait again in next iteration)');
        $this->assertNull($result['exitCode'], 'Exit code should be null');
    }

    /**
     * 测试通道异常处理
     * 模拟 AMQPChannelClosedException 异常，验证通道重建逻辑
     */
    public function testChannelClosedException()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait', 'close', 'getChannelId', 'basic_consume', 'basic_qos'])
            ->getMock();
        
        $connection->method('channel')
            ->willReturn($channel);
        
        $channel->method('getChannelId')
            ->willReturn(1);
        $channel->method('basic_consume')
            ->willReturn(null);
        $channel->method('basic_qos')
            ->willReturn(null);
        
        $routing = $this->createMock(Routing::class);
        // 通道异常时，setup() 会被调用一次（重建通道时）
        $routing->expects($this->once())
            ->method('declareAll');
        
        $logger = $this->createMock(Logger::class);
        $logger->expects($this->atLeastOnce())
            ->method('logDebug');
        
        $consumer = new Consumer($connection, $routing, $logger, true, null);
        $consumer->setQueues(['queue' => 'callback']);
        
        // wait 抛出通道异常，通道重建成功后直接返回（不会再次调用 wait）
        $channel->expects($this->once())
            ->method('wait')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPChannelClosedException('Channel closed'));
        
        $channel->expects($this->once())
            ->method('close');
        
        $result = $this->invokeMethod($consumer, 'waitForMessage', []);
        $this->assertTrue($result['needContinue'], 'Should continue loop after channel rebuild (will call wait again in next iteration)');
    }

    /**
     * 测试重连失败场景
     * 模拟重连多次失败，验证抛出正确的异常
     */
    public function testReconnectFailure()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'reconnect', 'isConnected', 'close'])
            ->getMock();
        
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait', 'close', 'getChannelId', 'basic_consume', 'basic_qos'])
            ->getMock();
        
        $connection->method('channel')
            ->willReturn($channel);
        $connection->method('isConnected')
            ->willReturn(true);
        $connection->method('reconnect')
            ->willThrowException(new \Exception('Reconnect failed'));
        $connection->method('close')
            ->willReturn(null);
        
        $channel->method('getChannelId')
            ->willReturn(1);
        $channel->method('close')
            ->willReturn(null);
        $channel->method('basic_consume')
            ->willReturn(null);
        $channel->method('basic_qos')
            ->willReturn(null);
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $consumer = new Consumer($connection, $routing, $logger, true, null);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setMaxReconnectAttempts(2);
        $consumer->setReconnectDelay(0);
        
        // wait 抛出连接异常
        $channel->expects($this->once())
            ->method('wait')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection closed'));
        
        $this->expectException(\PhpAmqpLib\Exception\AMQPIOException::class);
        $this->expectExceptionMessage('MQ连接重试失败');
        
        $this->invokeMethod($consumer, 'waitForMessage', []);
    }

    /**
     * 测试 idle timeout 处理
     * 验证 waitForMessage 正确处理超时
     */
    public function testIdleTimeoutHandling()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait'])
            ->getMock();
        
        $connection->method('channel')
            ->willReturn($channel);
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $consumer = new Consumer($connection, $routing, $logger, false, null);
        $consumer->setIdleTimeout(1);
        $consumer->setIdleTimeoutExitCode(100);
        
        // wait 抛出超时异常
        $channel->expects($this->once())
            ->method('wait')
            ->willThrowException(new AMQPTimeoutException('Idle timeout'));
        
        $result = $this->invokeMethod($consumer, 'waitForMessage', []);
        
        $this->assertFalse($result['needContinue'], 'Should not continue when exit code is set');
        $this->assertEquals(100, $result['exitCode'], 'Should return configured exit code');
    }

    /**
     * 测试 idle timeout 无退出码
     * 验证当没有设置 idleTimeoutExitCode 时，超时后继续循环
     */
    public function testIdleTimeoutWithoutExitCode()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait'])
            ->getMock();
        
        $connection->method('channel')
            ->willReturn($channel);
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $consumer = new Consumer($connection, $routing, $logger, false, null);
        $consumer->setIdleTimeout(1);
        $consumer->setIdleTimeoutExitCode(null);
        
        // wait 抛出超时异常
        $channel->expects($this->once())
            ->method('wait')
            ->willThrowException(new AMQPTimeoutException('Idle timeout'));
        
        $result = $this->invokeMethod($consumer, 'waitForMessage', []);
        
        $this->assertTrue($result['needContinue'], 'Should continue when no exit code is set');
        $this->assertNull($result['exitCode'], 'Exit code should be null');
    }

    /**
     * 测试重连时信号量保持
     * 验证重连过程中信号量不被释放
     */
    public function testSemaphorePreservedDuringReconnect()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'reconnect', 'isConnected', 'close'])
            ->getMock();
        
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait', 'close', 'getChannelId', 'basic_consume', 'basic_qos'])
            ->getMock();
        
        $connection->method('channel')
            ->willReturn($channel);
        $connection->method('isConnected')
            ->willReturn(true);
        $connection->method('reconnect')
            ->willReturnSelf();
        $connection->method('close')
            ->willReturn(null);
        
        $channel->method('getChannelId')
            ->willReturn(1);
        $channel->method('close')
            ->willReturn(null);
        $channel->method('basic_consume')
            ->willReturn(null);
        $channel->method('basic_qos')
            ->willReturn(null);
        
        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        
        $semaphore = $this->createMock(Semaphore::class);
        // acquire_wait 在 consume() 方法中调用，不在 waitForMessage 中
        $semaphore->expects($this->never())
            ->method('acquire_wait');
        // 重连时不应该释放信号量
        $semaphore->expects($this->never())
            ->method('release');
        // 重连成功后应该刷新心跳
        $semaphore->expects($this->once())
            ->method('heartbeat');
        
        $consumer = new Consumer($connection, $routing, $logger, true, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setMaxReconnectAttempts(3);
        $consumer->setReconnectDelay(0);
        
        // 先获取信号量（模拟已获取状态）
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);
        
        // wait 抛出连接异常，重连成功后直接返回（不会再次调用 wait）
        $channel->expects($this->once())
            ->method('wait')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection closed'));
        
        // 模拟 setup 方法（重连后会调用一次）
        $routing->expects($this->once())
            ->method('declareAll');
        
        $result = $this->invokeMethod($consumer, 'waitForMessage', []);
        $this->assertTrue($result['needContinue'], 'Should continue loop after reconnection (will call wait again in next iteration)');
        
        // 验证信号量仍然被持有
        $this->assertTrue($this->getInaccessibleProperty($consumer, 'semaphoreAcquired'), 'Semaphore should still be acquired');
        // 避免方法结束 $consumer 析构兜底触发 release() 干扰上方 expects(never) 断言
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', false);
    }

    /**
     * 测试多种连接异常类型
     * 验证不同类型的连接异常都能触发重连
     */
    public function testVariousConnectionExceptions()
    {
        $exceptions = [
            new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection closed'),
            new \PhpAmqpLib\Exception\AMQPDataReadException('Data read error'),
            new \PhpAmqpLib\Exception\AMQPIOException('IO error'),
            new \PhpAmqpLib\Exception\AMQPBasicCancelException('Basic cancel'),
        ];
        
        foreach ($exceptions as $exception) {
            $connection = $this->getMockBuilder(AMQPLazyConnection::class)
                ->disableOriginalConstructor()
                ->setMethods(['channel', 'reconnect', 'isConnected', 'close'])
                ->getMock();
            
            $channel = $this->getMockBuilder(AMQPChannel::class)
                ->disableOriginalConstructor()
                ->setMethods(['wait', 'close', 'getChannelId', 'basic_consume', 'basic_qos'])
                ->getMock();
            
            $connection->method('channel')
                ->willReturn($channel);
            $connection->method('isConnected')
                ->willReturn(true);
            $connection->method('reconnect')
                ->willReturnSelf();
            $connection->method('close')
                ->willReturn(null);
            
            $channel->method('getChannelId')
                ->willReturn(1);
            $channel->method('close')
                ->willReturn(null);
            $channel->method('basic_consume')
                ->willReturn(null);
            $channel->method('basic_qos')
                ->willReturn(null);
            
            $routing = $this->createMock(Routing::class);
            $logger = $this->createMock(Logger::class);
            
            $consumer = new Consumer($connection, $routing, $logger, true, null);
            $consumer->setQueues(['queue' => 'callback']);
            $consumer->setMaxReconnectAttempts(3);
            $consumer->setReconnectDelay(0);
            
            // wait 抛出异常，重连成功后直接返回（不会再次调用 wait）
            $channel->expects($this->once())
                ->method('wait')
                ->willThrowException($exception);
            
            // 重连后会调用 setup，setup 会调用 declareAll
            $routing->expects($this->once())
                ->method('declareAll');
            
            $result = $this->invokeMethod($consumer, 'waitForMessage', []);
            $this->assertTrue($result['needContinue'], 'Should continue loop after handling ' . get_class($exception) . ' (will call wait again in next iteration)');
        }
    }

    /**
     * 回归测试：当连接在进入 renew() 前已被标记为断连（isConnected() === false）时，
     * 必须清空旧通道引用并执行 reconnect()，再通过新通道完成 setup()（basic_qos / basic_consume），
     * 不能因早退跳过重连或继续复用旧通道对象。
     *
     * @dataProvider checkDisconnectedReconnectExceptions
     * @param \Throwable $exception
     */
    public function testReconnectWhenConnectionAlreadyMarkedDisconnected(\Throwable $exception)
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'reconnect', 'isConnected', 'close'])
            ->getMock();

        $oldChannel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait', 'close', 'getChannelId', 'basic_consume', 'basic_qos'])
            ->getMock();

        $newChannel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait', 'close', 'getChannelId', 'basic_consume', 'basic_qos'])
            ->getMock();

        // 模拟 AbstractConnection 侧已将连接标记为断开
        $connection->method('isConnected')
            ->willReturn(false);
        $connection->expects($this->once())
            ->method('reconnect')
            ->willReturnSelf();
        $connection->expects($this->exactly(2))
            ->method('channel')
            ->willReturnOnConsecutiveCalls($oldChannel, $newChannel);
        $connection->method('close')
            ->willReturn(null);

        // 旧通道保持非空 channelId，用于验证 renew() 确实清空了 $this->ch 而非依赖 getChannelId() === null
        $oldChannel->method('getChannelId')
            ->willReturn(1);
        $oldChannel->expects($this->once())
            ->method('wait')
            ->willThrowException($exception);
        $oldChannel->expects($this->never())
            ->method('basic_qos');
        $oldChannel->expects($this->never())
            ->method('basic_consume');

        $newChannel->method('getChannelId')
            ->willReturn(2);
        $newChannel->expects($this->once())
            ->method('basic_qos')
            ->with(0, 1, false);
        $newChannel->expects($this->once())
            ->method('basic_consume');

        $routing = $this->createMock(Routing::class);
        $routing->expects($this->once())
            ->method('declareAll');

        $logger = $this->createMock(Logger::class);
        $logger->expects($this->atLeastOnce())
            ->method('logDebug');

        $consumer = new Consumer($connection, $routing, $logger, true, null);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setQos(['prefetch_size' => 0, 'prefetch_count' => 1, 'global' => false]);
        $consumer->setMaxReconnectAttempts(3);
        $consumer->setReconnectDelay(0);

        $result = $this->invokeMethod($consumer, 'waitForMessage', []);

        $this->assertSame(['needContinue' => true, 'exitCode' => null], $result);
        $this->assertSame($newChannel, $consumer->getChannel(), '重连后应当使用新通道，不再复用旧通道对象');
    }

    public function checkDisconnectedReconnectExceptions(): array
    {
        return [
            'heartbeat missed' => [new \PhpAmqpLib\Exception\AMQPHeartbeatMissedException('Missed server heartbeat')],
            'connection closed' => [new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection closed')],
        ];
    }

    /**
     * 回归测试：第 1 次 reconnect() 失败后 AbstractConnection::connect() 会将 isConnected 置为 false，
     * 第 2 次重试进入 renew() 时不能因 isConnected() === false 早退，必须再次执行 reconnect() 并最终恢复。
     */
    public function testReconnectRetrySucceedsAfterFirstFailureSetsDisconnected()
    {
        $connected = true;
        $reconnectCalls = 0;

        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'reconnect', 'isConnected', 'close'])
            ->getMock();

        $oldChannel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait', 'close', 'getChannelId', 'basic_consume', 'basic_qos'])
            ->getMock();

        $newChannel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['wait', 'close', 'getChannelId', 'basic_consume', 'basic_qos'])
            ->getMock();

        $connection->method('isConnected')
            ->willReturnCallback(function () use (&$connected) {
                return $connected;
            });

        $connection->expects($this->exactly(2))
            ->method('reconnect')
            ->willReturnCallback(function () use (&$connected, &$reconnectCalls, $connection) {
                $reconnectCalls++;
                if ($reconnectCalls === 1) {
                    // 模拟 AbstractConnection::connect() 失败时 catch 块将 isConnected 置为 false
                    $connected = false;
                    throw new \PhpAmqpLib\Exception\AMQPIOException('Temporary reconnect failure');
                }
                $connected = true;
                return $connection;
            });

        $connection->expects($this->exactly(2))
            ->method('channel')
            ->willReturnOnConsecutiveCalls($oldChannel, $newChannel);
        $connection->method('close')
            ->willReturn(null);

        $oldChannel->method('getChannelId')
            ->willReturn(1);
        $oldChannel->expects($this->once())
            ->method('wait')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection closed'));
        $oldChannel->expects($this->never())
            ->method('basic_consume');

        $newChannel->method('getChannelId')
            ->willReturn(2);
        $newChannel->expects($this->once())
            ->method('basic_consume');

        $routing = $this->createMock(Routing::class);
        $routing->expects($this->once())
            ->method('declareAll');

        $logger = $this->createMock(Logger::class);
        $logger->expects($this->atLeastOnce())
            ->method('logDebug');

        $consumer = new Consumer($connection, $routing, $logger, true, null);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setMaxReconnectAttempts(3);
        $consumer->setReconnectDelay(0);

        $result = $this->invokeMethod($consumer, 'waitForMessage', []);

        $this->assertTrue($connected, '第 2 次重试成功后连接状态应恢复为已连接');
        $this->assertSame(['needContinue' => true, 'exitCode' => null], $result);
        $this->assertSame($newChannel, $consumer->getChannel());
    }
    /**
     * 创建一个 channel() 总是返回给定通道的连接 mock
     */
    private function mockConnectionWithChannel(AMQPChannel $channel): AMQPLazyConnection
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $connection->method('channel')
            ->willReturn($channel);

        return $connection;
    }

    /**
     * 创建一个发往 broker 的调用都会被记录的消费者（$calls 里是 [方法名, 参数]）
     *
     * @param array $calls
     * @param bool $autoDeclare
     * @return array [Consumer, AMQPChannel]
     */
    private function createConsumerWithRecordingChannel(array &$calls, bool $autoDeclare = false): array
    {
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        foreach (['basic_ack', 'basic_reject', 'basic_consume', 'basic_cancel', 'basic_publish'] as $method) {
            $channel->method($method)->willReturnCallback(function (...$args) use (&$calls, $method) {
                $calls[] = [$method, $args];
            });
        }
        $connection = $this->mockConnectionWithChannel($channel);
        // 事件通过 Yii::$app->rabbitmq 触发，这里只需要一个普通的 Component
        $this->mockApplication(['components' => ['rabbitmq' => ['class' => \yii\base\Component::class]]]);
        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createSilentLogger(), $autoDeclare);

        return [$consumer, $channel];
    }

    /**
     * 回调的返回值决定消息在 broker 上的去向：确认、拒绝丢弃，或者拒绝并重新入队
     *
     * @dataProvider checkProcessFlags
     * @param mixed $processFlag
     * @param string $expectedMethod
     * @param array $expectedArgs
     */
    public function testSendResultMapsCallbackResultToBrokerMethod($processFlag, $expectedMethod, array $expectedArgs)
    {
        $calls = [];
        [$consumer, $channel] = $this->createConsumerWithRecordingChannel($calls);
        $msg = new AMQPMessage('Test message');
        $msg->delivery_info = ['channel' => $channel, 'delivery_tag' => 42];

        $this->invokeMethod($consumer, 'sendResult', [$msg, $processFlag]);

        // mock 记录下来的参数带有方法的默认值（如 basic_ack 的 $multiple），只比较扩展显式传入的部分
        $this->assertCount(1, $calls);
        $this->assertSame($expectedMethod, $calls[0][0]);
        $this->assertSame($expectedArgs, array_slice($calls[0][1], 0, count($expectedArgs)));
    }

    public function checkProcessFlags() : array
    {
        return [
            'MSG_ACK' => [ConsumerInterface::MSG_ACK, 'basic_ack', [42]],
            'true' => [true, 'basic_ack', [42]],
            'null (callback without return)' => [null, 'basic_ack', [42]],
            'MSG_REJECT' => [ConsumerInterface::MSG_REJECT, 'basic_reject', [42, false]],
            'MSG_REQUEUE' => [ConsumerInterface::MSG_REQUEUE, 'basic_reject', [42, true]],
            'false' => [false, 'basic_reject', [42, true]],
        ];
    }

    /**
     * 回调抛异常时消息不能被确认：它保持未确认状态，等连接断开后由 broker 重新投递
     */
    public function testFailedMessageIsLeftUnacknowledged()
    {
        $calls = [];
        [$consumer, $channel] = $this->createConsumerWithRecordingChannel($calls);
        $consumer->setProceedOnException(false);
        $msg = new AMQPMessage('Test message');
        $msg->delivery_info = ['channel' => $channel, 'delivery_tag' => 42];

        try {
            $this->invokeMethod($consumer, 'onReceive', [$msg, 'test-queue', function () {
                throw new \RuntimeException('callback failed');
            }]);
            $this->fail('回调的异常应当原样抛出');
        } catch (\RuntimeException $e) {
            $this->assertSame('callback failed', $e->getMessage());
        }

        $this->assertSame([], $calls, '失败的消息既不能 ack 也不能 reject');
        $this->assertSame(0, $consumer->getConsumed());
    }

    /**
     * 指定消息数量上限（控制台的 -m 选项）：消费够数量后取消订阅并退出
     */
    public function testConsumeStopsAfterMessageLimit()
    {
        $calls = [];
        [$consumer, $channel] = $this->createConsumerWithRecordingChannel($calls);
        $callback = $this->createMock(ConsumerInterface::class);
        $callback->expects($this->exactly(2))
            ->method('execute')
            ->willReturn(ConsumerInterface::MSG_ACK);
        $consumer->setQueues(['test-queue' => [$callback, 'execute']]);

        // basic_consume() 的第 7 个参数是消费者注册给 php-amqplib 的回调，模拟 broker 投递时就调用它
        $deliver = null;
        $channel->method('basic_consume')->willReturnCallback(function (...$args) use (&$deliver) {
            $deliver = $args[6];
        });
        $channel->method('wait')->willReturnCallback(function () use ($channel, &$deliver, &$calls) {
            $msg = new AMQPMessage('payload');
            $msg->delivery_info = ['channel' => $channel, 'delivery_tag' => count($calls)];
            $deliver($msg);
        });
        // 订阅保持非空：循环只能靠消息数量上限退出，而不是靠订阅被清空
        $channel->callbacks = ['tag' => 'callback'];

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $consumer->consume(2));
        $this->assertSame(2, $consumer->getConsumed());
        $this->assertSame(['basic_consume', 'basic_ack', 'basic_ack', 'basic_cancel'], array_column($calls, 0));
    }

    /**
     * 创建一个持有信号量名额的消费者，模拟「队列一直没有消息」
     *
     * wait() 每次都超时，并按请求的超时时间把消费者的空闲时钟往前拨（不用真的等待），
     * 请求的超时时间依次记进 $timeouts。$stopAfter 大于 0 时，等满这么多次后清空订阅，让 consume() 的循环结束
     *
     * @param int $interval 名额的续期检查间隔（ttl/3）
     * @param array $timeouts
     * @param int $stopAfter
     * @param Logger|null $logger
     * @return array [Consumer, Semaphore]
     */
    private function createConsumerHoldingSlot(int $interval, array &$timeouts, int $stopAfter = 0, ?Logger $logger = null): array
    {
        $consumer = null;
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        // 订阅不为空，consume() 才会进入消费循环
        $channel->callbacks = ['tag' => 'callback'];
        $channel->method('wait')->willReturnCallback(function ($allowedMethods, $nonBlocking, $timeout) use (&$timeouts, &$consumer, $channel, $stopAfter) {
            $timeouts[] = $timeout;
            // 模拟这一段等待真的过了 $timeout 秒
            $this->setInaccessibleProperty($consumer, 'lastActivityAt', $this->getInaccessibleProperty($consumer, 'lastActivityAt') - $timeout);
            if ($stopAfter > 0 && count($timeouts) >= $stopAfter) {
                $channel->callbacks = [];
            }
            throw new AMQPTimeoutException('The connection timed out while awaiting incoming data');
        });
        $connection = $this->mockConnectionWithChannel($channel);
        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->method('getHeartbeatInterval')
            ->willReturn($interval);
        $consumer = new Consumer($connection, $this->createMock(Routing::class), $logger ?: $this->createSilentLogger(), false, $semaphore);
        $consumer->setQueues(['test-queue' => 'callback']);
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);

        return [$consumer, $semaphore];
    }

    /**
     * 创建一个只统计「idle超时」日志条数的 Logger
     */
    private function createIdleLogCounter(array &$idleLogs): Logger
    {
        $logger = $this->createMock(Logger::class);
        $logger->method('logDebug')
            ->willReturnCallback(function ($message) use (&$idleLogs) {
                if (strpos($message, 'idle超时') !== false) {
                    $idleLogs[] = $message;
                }
            });

        return $logger;
    }

    /**
     * 防呆回归：ttl 配得比 idle_timeout 短（例：ttl 30、idle_timeout 60）。
     * 以前空闲时要等满 60 秒才续期一次，名额 30 秒就过期，第一次空闲就丢；
     * 现在单次等待不超过续期检查间隔（ttl/3 = 10 秒），醒来只续期，空闲满 idle_timeout 才算空闲超时
     *
     * @dataProvider checkIdleTimeoutSlices
     * @param int $idleTimeout
     * @param int $interval
     * @param array $expectedWaits 每次 wait() 请求的超时时间（秒）
     */
    public function testRenewsSlotWhileIdleUntilIdleTimeout(int $idleTimeout, int $interval, array $expectedWaits)
    {
        $timeouts = [];
        [$consumer, $semaphore] = $this->createConsumerHoldingSlot($interval, $timeouts);
        $consumer->setIdleTimeout($idleTimeout);
        $consumer->setIdleTimeoutExitCode(5);
        // 每醒一次都要续期
        $semaphore->expects($this->exactly(count($expectedWaits)))
            ->method('heartbeat');

        $this->assertSame(5, $consumer->consume(), '空闲满 idle_timeout 后按配置的退出码退出');

        $this->assertWaitTimeouts($expectedWaits, $timeouts);
    }

    public function checkIdleTimeoutSlices() : array
    {
        return [
            'ttl 30, idle_timeout 60' => [60, 10, [10, 10, 10, 10, 10, 10]],
            'ttl 30, idle_timeout 25（不是 10 的整数倍）' => [25, 10, [10, 10, 5]],
        ];
    }

    /**
     * 分段等待时，中途醒来只是为了续期：每醒一次续一次期，「idle超时」日志只在空闲满 idle_timeout 时才打
     * （idle_timeout = 0 表示不限时，永远不打），按 idle_timeout_exit_code 退出也只可能发生在那个时候
     *
     * @dataProvider checkWakeUpsBeforeIdleTimeout
     * @param int $idleTimeout
     * @param int $wakes 一共醒来几次（之后清空订阅，让 consume() 的循环结束）
     * @param int $expectedIdleLogs
     * @param int|null $exitCode
     */
    public function testWakeUpsOnlyRenewUntilIdleTimeout(int $idleTimeout, int $wakes, int $expectedIdleLogs, ?int $exitCode)
    {
        $idleLogs = [];
        $timeouts = [];
        [$consumer, $semaphore] = $this->createConsumerHoldingSlot(10, $timeouts, $wakes, $this->createIdleLogCounter($idleLogs));
        $consumer->setIdleTimeout($idleTimeout);
        $consumer->setIdleTimeoutExitCode($exitCode);
        // 每醒一次都要续期
        $semaphore->expects($this->exactly($wakes))
            ->method('heartbeat');

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $consumer->consume(), '没配退出码，或没配空闲超时：都不退出');

        $this->assertWaitTimeouts(array_fill(0, $wakes, 10), $timeouts);
        $this->assertCount($expectedIdleLogs, $idleLogs);
    }

    public function checkWakeUpsBeforeIdleTimeout() : array
    {
        return [
            // 续期检查间隔 10 秒；idle_timeout 60 → 第 6、12 次醒来时空闲满 60 秒，各打一条「idle超时」，没配退出码所以继续等
            'idle_timeout 60，不配退出码，空闲 130 秒' => [60, 13, 2, null],
            // 以前 idle_timeout = 0 时 wait() 一直阻塞，空闲期间永远不续期；配了退出码也不能因为空闲退出
            'idle_timeout 0（不限时），空闲 120 秒' => [0, 12, 0, 5],
        ];
    }

    /**
     * idle_timeout 不超过续期检查间隔时（默认配置 idle 60、ttl 300 就是），等待方式不变：
     * 等满 idle_timeout 超时，直接算一次空闲超时
     */
    public function testWaitIsNotCappedWhenIdleTimeoutIsShortEnough()
    {
        $timeouts = [];
        [$consumer, $semaphore] = $this->createConsumerHoldingSlot(100, $timeouts);
        $consumer->setIdleTimeout(60);
        $consumer->setIdleTimeoutExitCode(5);
        $semaphore->expects($this->once())
            ->method('heartbeat');

        $this->assertSame(5, $consumer->consume());

        $this->assertWaitTimeouts([60], $timeouts);
    }

    /**
     * 断言每次 wait() 请求的超时时间（秒）与期望一致
     * 允许 0.05 秒误差：最后一段是按剩余空闲时间算的，带小数
     */
    private function assertWaitTimeouts(array $expected, array $timeouts): void
    {
        $this->assertCount(count($expected), $timeouts, 'wait() 的调用次数');
        foreach ($expected as $i => $seconds) {
            $this->assertEqualsWithDelta($seconds, $timeouts[$i], 0.05, '第 ' . ($i + 1) . ' 段等待的时长');
        }
    }

    /**
     * 回归测试：stopDaemon() 时若 AMQP 连接已断开导致 basic_cancel() 抛异常，
     * 必须忽略取消异常、复位 consumingStarted 并必定执行 releaseSemaphore()；
     * 后续 maybeStopConsumer() 不得再次触发 basic_cancel() 抛异常。
     */
    public function testStopDaemonReleasesSemaphoreEvenWhenStopConsumingThrows()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_cancel'])
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_cancel')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection already closed'));
        $connection->method('channel')->willReturn($channel);

        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);
        $logger->expects($this->once())
            ->method('printInfo');

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('release');

        $consumer = new Consumer($connection, $routing, $logger, false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->getChannel();
        $this->setInaccessibleProperty($consumer, 'consumingStarted', true);
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);

        // 不应抛出异常，且必须释放信号量
        $consumer->stopDaemon();

        $this->assertFalse($this->getInaccessibleProperty($consumer, 'consumingStarted'), 'consumingStarted 应已复位为 false');
        $this->assertFalse($this->getInaccessibleProperty($consumer, 'semaphoreAcquired'), '信号量应已释放');
        // 后续 maybeStopConsumer() 返回 true 且不再调用 basic_cancel()（expects once 已保证）
        $this->assertTrue($this->invokeMethod($consumer, 'maybeStopConsumer', []));
    }

    /**
     * 回归测试：默认策略 on_lost=exit 下，心跳检测到信号量名额丢失后应立即取消订阅并优雅退出消费循环，
     * 不再继续消费（避免长期超限裸奔），也不再对已丢失名额重复调用 release()
     */
    public function testConsumeGracefullyExitsWhenSemaphoreSlotLostWithExitPolicy()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'basic_cancel', 'wait', 'getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $channel->method('basic_consume')->willReturnCallback(function ($queue, $tag, $nl, $na, $ex, $nw, $cb) use ($channel) {
            $channel->callbacks[$tag] = $cb;
        });
        // 模拟 basic_cancel 被调用（即便 mock 未清空 callbacks，forceStop 也应让循环立即退出）
        $channel->expects($this->once())
            ->method('basic_cancel');
        // 只能等待 1 次；名额丢失后必须退出，不能进入第 2 次 wait()
        $channel->expects($this->once())
            ->method('wait')
            ->willReturn(null);
        $connection->method('channel')->willReturn($channel);

        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->method('acquire_wait')->willReturn(true);
        $semaphore->method('getHeartbeatInterval')->willReturn(100);
        $semaphore->expects($this->once())->method('heartbeat');
        $semaphore->method('isSlotLost')->willReturn(true);
        // 名额已丢失，finally 中不应重复调用 Redis release()
        $semaphore->expects($this->never())->method('release');

        $consumer = new Consumer($connection, $routing, $logger, false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setIdleTimeout(60);
        // 默认策略即为 ON_LOST_EXIT
        $this->assertSame(Semaphore::ON_LOST_EXIT, $consumer->getSemaphoreOnLost());

        $exitCode = $consumer->consume();

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $exitCode);
        $this->assertFalse($this->getInaccessibleProperty($consumer, 'semaphoreAcquired'));
    }

    /**
     * 回归测试：策略 on_lost=continue 下，名额丢失后仅告警并继续消费循环，不中断进程
     */
    public function testConsumeContinuesWhenSemaphoreSlotLostWithContinuePolicy()
    {
        $waitCalls = 0;
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'basic_cancel', 'wait', 'getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $channel->method('basic_consume')->willReturnCallback(function ($queue, $tag, $nl, $na, $ex, $nw, $cb) use ($channel) {
            $channel->callbacks[$tag] = $cb;
        });
        $channel->expects($this->never())
            ->method('basic_cancel');
        // 第 1 次 wait 后名额已丢失，但因为 on_lost=continue，应继续进入第 2 次 wait
        $channel->expects($this->exactly(2))
            ->method('wait')
            ->willReturnCallback(function () use (&$waitCalls, $channel) {
                $waitCalls++;
                if ($waitCalls >= 2) {
                    $channel->callbacks = [];
                }
            });
        $connection->method('channel')->willReturn($channel);

        $routing = $this->createMock(Routing::class);
        $logger = $this->createMock(Logger::class);

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->method('acquire_wait')->willReturn(true);
        $semaphore->method('getHeartbeatInterval')->willReturn(100);
        $semaphore->expects($this->exactly(2))->method('heartbeat');
        $semaphore->method('isSlotLost')->willReturn(true);
        $semaphore->expects($this->once())->method('release');

        $consumer = new Consumer($connection, $routing, $logger, false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setIdleTimeout(60);
        $consumer->setSemaphoreOnLost(Semaphore::ON_LOST_CONTINUE);

        $exitCode = $consumer->consume();

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $exitCode);
    }

    public function testSetSemaphoreOnLostRejectsInvalidPolicy()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->getMock();
        $consumer = new Consumer(
            $connection,
            $this->createMock(Routing::class),
            $this->createMock(Logger::class),
            false
        );

        $this->expectException(\InvalidArgumentException::class);
        $consumer->setSemaphoreOnLost('invalid_policy');
    }

    /**
     * 回归测试：分段等待（$sliced = true）中途 AMQPTimeoutException 醒来续期时，
     * 若检测到名额丢失且 on_lost=exit，应立即停止消费并退出，不能继续等到 idle_timeout
     */
    public function testConsumeExitsWhenSlotLostOnSlicedWaitTimeout()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'basic_cancel', 'wait', 'getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $channel->method('basic_consume')->willReturnCallback(function ($queue, $tag, $nl, $na, $ex, $nw, $cb) use ($channel) {
            $channel->callbacks[$tag] = $cb;
        });
        $channel->expects($this->once())
            ->method('basic_cancel');
        // 分段等待第 1 次 wait(10) 超时醒来，检测到名额丢失后必须退出，不能进入第 2 次 wait
        $channel->expects($this->once())
            ->method('wait')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPTimeoutException('Timeout'));
        $connection->method('channel')->willReturn($channel);

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->method('acquire_wait')->willReturn(true);
        $semaphore->method('getHeartbeatInterval')->willReturn(10); // < idle_timeout(60) 触发分段等待
        $semaphore->expects($this->once())->method('heartbeat');
        $semaphore->method('isSlotLost')->willReturn(true);
        $semaphore->expects($this->never())->method('release');

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createMock(Logger::class), false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setIdleTimeout(60);
        $consumer->setIdleTimeoutExitCode(5);

        $exitCode = $consumer->consume();

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $exitCode, '分段等待中途名额丢失应优雅退出而非继续等待 idle_timeout');
    }

    /**
     * 回归测试：AMQP 断线重连（mqClosedException）耗时较长导致信号量过期时，
     * 重连后调用 heartbeatSemaphore() 检测到名额丢失，应按 on_lost=exit 取消订阅并立即退出
     */
    public function testConsumeExitsWhenSlotLostAfterMqReconnect()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'reconnect', 'isConnected', 'close'])
            ->getMock();
        $oldChannel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'basic_cancel', 'wait', 'getChannelId', 'close'])
            ->getMock();
        $newChannel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'basic_cancel', 'wait', 'getChannelId', 'close'])
            ->getMock();

        $oldChannel->method('getChannelId')->willReturn(1);
        $oldChannel->method('basic_consume')->willReturnCallback(function ($queue, $tag, $nl, $na, $ex, $nw, $cb) use ($oldChannel) {
            $oldChannel->callbacks[$tag] = $cb;
        });
        $oldChannel->expects($this->once())
            ->method('wait')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Broken pipe'));

        $newChannel->method('getChannelId')->willReturn(2);
        $newChannel->method('basic_consume')->willReturnCallback(function ($queue, $tag, $nl, $na, $ex, $nw, $cb) use ($newChannel) {
            $newChannel->callbacks[$tag] = $cb;
        });
        // 重连 setup() 后 heartbeatSemaphore() 检测到名额丢失，应立即在新通道上取消订阅且不进入 wait()
        $newChannel->expects($this->once())
            ->method('basic_cancel');
        $newChannel->expects($this->never())
            ->method('wait');

        $connection->expects($this->once())->method('reconnect');
        $connection->expects($this->exactly(2))
            ->method('channel')
            ->willReturnOnConsecutiveCalls($oldChannel, $newChannel);

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->method('acquire_wait')->willReturn(true);
        $semaphore->method('getHeartbeatInterval')->willReturn(100);
        $semaphore->expects($this->once())->method('heartbeat');
        $semaphore->method('isSlotLost')->willReturn(true);
        $semaphore->expects($this->never())->method('release');

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createMock(Logger::class), false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setIdleTimeout(60);
        $consumer->setMaxReconnectAttempts(3);
        $consumer->setReconnectDelay(0);

        $exitCode = $consumer->consume();

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $exitCode);
    }

    /**
     * 回归测试：通道重建（channelClosedException）后 heartbeatSemaphore() 检测到名额丢失时，
     * 应立即提前返回跳过 sleep($delay) 并优雅退出循环
     */
    public function testConsumeExitsImmediatelyWhenSlotLostAfterChannelRebuild()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'close'])
            ->getMock();
        $oldChannel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'basic_cancel', 'wait', 'getChannelId', 'close'])
            ->getMock();
        $newChannel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'basic_cancel', 'wait', 'getChannelId', 'close'])
            ->getMock();

        $oldChannel->method('getChannelId')->willReturn(1);
        $oldChannel->method('basic_consume')->willReturnCallback(function ($queue, $tag, $nl, $na, $ex, $nw, $cb) use ($oldChannel) {
            $oldChannel->callbacks[$tag] = $cb;
        });
        $oldChannel->expects($this->once())
            ->method('wait')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPChannelClosedException('Channel closed'));

        $newChannel->method('getChannelId')->willReturn(2);
        $newChannel->method('basic_consume')->willReturnCallback(function ($queue, $tag, $nl, $na, $ex, $nw, $cb) use ($newChannel) {
            $newChannel->callbacks[$tag] = $cb;
        });
        $newChannel->expects($this->once())->method('basic_cancel');
        $newChannel->expects($this->never())->method('wait');

        $connection->expects($this->exactly(2))
            ->method('channel')
            ->willReturnOnConsecutiveCalls($oldChannel, $newChannel);

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->method('acquire_wait')->willReturn(true);
        $semaphore->method('getHeartbeatInterval')->willReturn(100);
        $semaphore->expects($this->once())->method('heartbeat');
        $semaphore->method('isSlotLost')->willReturn(true);
        $semaphore->expects($this->never())->method('release');

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createMock(Logger::class), false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setIdleTimeout(60);
        // 设置较大 reconnectDelay=5，若未跳过 sleep 则耗时必然 >= 5s
        $consumer->setReconnectDelay(5);

        $start = microtime(true);
        $exitCode = $consumer->consume();
        $elapsed = microtime(true) - $start;

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $exitCode);
        $this->assertLessThan(1.0, $elapsed, '名额丢失后通道重建应提前返回，跳过 sleep($delay)');
    }

    /**
     * 回归测试：on_lost=exit 触发 safeStopConsuming() 时即使 basic_cancel() 抛异常，仍能优雅退出不崩溃
     */
    public function testSlotLostExitToleratesBasicCancelException()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'basic_cancel', 'wait', 'getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $channel->method('basic_consume')->willReturnCallback(function ($queue, $tag, $nl, $na, $ex, $nw, $cb) use ($channel) {
            $channel->callbacks[$tag] = $cb;
        });
        $channel->expects($this->once())
            ->method('basic_cancel')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Connection lost during cancel'));
        $channel->expects($this->once())
            ->method('wait')
            ->willReturn(null);
        $connection->method('channel')->willReturn($channel);

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->method('acquire_wait')->willReturn(true);
        $semaphore->method('getHeartbeatInterval')->willReturn(100);
        $semaphore->expects($this->once())->method('heartbeat');
        $semaphore->method('isSlotLost')->willReturn(true);
        $semaphore->expects($this->never())->method('release');

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createMock(Logger::class), false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setIdleTimeout(60);

        $exitCode = $consumer->consume();

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $exitCode);
        $this->assertFalse($this->getInaccessibleProperty($consumer, 'consumingStarted'));
    }

    /**
     * 端到端联动测试：Consumer 挂载真实 ZsetSemaphore 实例，
     * acquire 成功后在消费心跳中返回 0（名额丢失），验证 ZsetSemaphore 写红字+Yii::error 且 Consumer 优雅退出
     */
    public function testConsumeEndToEndWithRealZsetSemaphoreOnSlotLost()
    {
        $redis = $this->getMockBuilder(\yii\redis\Connection::class)
            ->setMethods(['getIsActive', '__call'])
            ->getMock();
        $redis->method('getIsActive')->willReturn(true);
        // 第 1 次 eval 是 acquire() -> 返回 1；第 2 次 eval 是 heartbeat() -> 返回 0（名额丢失）；不应有第 3 次（release）
        $redis->expects($this->exactly(2))
            ->method('__call')
            ->with('eval', $this->anything())
            ->willReturnOnConsecutiveCalls(1, 0);

        $logger = $this->getMockBuilder(Logger::class)
            ->setMethods(['printInfo', 'logDebug'])
            ->getMock();
        $logger->options = [
            'log' => false,
            'category' => 'rabbitmq.e2e',
            'print_console' => true,
            'system_memory' => false,
        ];
        $logger->expects($this->once())
            ->method('printInfo')
            ->with($this->stringContains('test:e2e:slot-lost'), $this->identicalTo(\yii\helpers\Console::FG_RED));

        $semaphore = new \mikemadisonweb\rabbitmq\components\semaphore\ZsetSemaphore(
            $redis,
            'test:e2e:slot-lost',
            1,
            $logger,
            30,
            1
        );

        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'basic_cancel', 'wait', 'getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $channel->method('basic_consume')->willReturnCallback(function ($queue, $tag, $nl, $na, $ex, $nw, $cb) use ($channel) {
            $channel->callbacks[$tag] = $cb;
        });
        $channel->expects($this->once())->method('basic_cancel');
        $channel->expects($this->once())
            ->method('wait')
            ->willReturnCallback(function () use ($semaphore) {
                // 模拟单条长耗时消息执行超过了心跳节流窗口（ttl/3=10s）
                $this->setInaccessibleProperty($semaphore, 'lastHeartbeatAt', time() - 20);
            });
        $connection->method('channel')->willReturn($channel);

        $yiiLogger = \Yii::getLogger();
        $yiiLogger->messages = [];

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $logger, false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->setIdleTimeout(60);

        $exitCode = $consumer->consume();

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $exitCode);
        $this->assertTrue($semaphore->isSlotLost());
        $this->assertFalse($this->getInaccessibleProperty($consumer, 'semaphoreAcquired'));

        $matchedErrors = array_filter($yiiLogger->messages, function ($item) {
            return $item[1] === \yii\log\Logger::LEVEL_ERROR
                && $item[2] === 'rabbitmq.e2e'
                && is_string($item[0])
                && strpos($item[0], 'test:e2e:slot-lost') !== false;
        });
        $this->assertCount(1, $matchedErrors, '端到端名额丢失应记录 1 条 Yii::error');
    }

    /**
     * 回归测试：stopDaemon() 中 basic_cancel() 与 semaphore->release() 同时抛异常时，
     * 信号处理器依然安全完成不崩溃，且状态全部复位
     */
    public function testStopDaemonHandlesBothStopConsumingAndReleaseExceptions()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_cancel'])
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_cancel')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPConnectionClosedException('AMQP disconnected'));
        $connection->method('channel')->willReturn($channel);

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('release')
            ->willThrowException(new \RuntimeException('Redis also down'));

        $logger = $this->createMock(Logger::class);
        $logger->expects($this->once())->method('printInfo');

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $logger, false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->getChannel();
        $this->setInaccessibleProperty($consumer, 'consumingStarted', true);
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);

        $consumer->stopDaemon();

        $this->assertFalse($this->getInaccessibleProperty($consumer, 'consumingStarted'));
        $this->assertFalse($this->getInaccessibleProperty($consumer, 'semaphoreAcquired'));
    }

    /**
     * 回归测试：直接调用 stopConsuming() 时若 basic_cancel() 抛异常，finally 块仍需复位 consumingStarted
     */
    public function testStopConsumingDirectCallResetsConsumingStartedOnException()
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_cancel'])
            ->getMock();
        $channel->expects($this->once())
            ->method('basic_cancel')
            ->willThrowException(new \PhpAmqpLib\Exception\AMQPConnectionClosedException('Closed'));
        $connection->method('channel')->willReturn($channel);

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createMock(Logger::class), false);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->getChannel();
        $this->setInaccessibleProperty($consumer, 'consumingStarted', true);

        try {
            $consumer->stopConsuming();
            $this->fail('直接调用 stopConsuming() 应继续向外抛出取消异常');
        } catch (\PhpAmqpLib\Exception\AMQPConnectionClosedException $e) {
            // 预期
        }

        $this->assertFalse($this->getInaccessibleProperty($consumer, 'consumingStarted'), 'finally 应已复位 consumingStarted');
        // 再次调用应为 no-op（basic_cancel expects once）
        $consumer->stopConsuming();
    }

    /**
     * 析构兜底测试：持有信号量且未走 finally / stopDaemon()，直接触发 __destruct()
     * 应释放信号量 1 次，并先释放信号量再调用 parent::__destruct() 关闭通道与连接
     */
    public function testDestructReleasesHeldSemaphoreAndClosesConnection(): void
    {
        $events = [];

        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'isConnected', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $channel->expects($this->once())
            ->method('close')
            ->willReturnCallback(function () use (&$events): void {
                $events[] = 'channel_close';
            });

        $connection->method('channel')->willReturn($channel);
        $connection->method('isConnected')->willReturn(true);
        $connection->expects($this->once())
            ->method('close')
            ->willReturnCallback(function () use (&$events): void {
                $events[] = 'connection_close';
            });

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('release')
            ->willReturnCallback(function () use (&$events): void {
                $events[] = 'semaphore_release';
            });

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createSilentLogger(), false, $semaphore);
        $consumer->getChannel();
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);

        // 模拟未经过 finally / stopDaemon() 直接析构（如业务回调内 exit(0)）
        unset($consumer);

        $this->assertSame(
            ['semaphore_release', 'channel_close', 'connection_close'],
            $events,
            '析构应先释放信号量，再调用父类析构关闭通道与连接'
        );
    }

    /**
     * 幂等测试：通过 finally 释放后再触发 __destruct()，release() 全程只调用 1 次
     */
    public function testDestructDoesNotReleaseAgainAfterFinally(): void
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'isConnected', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_consume', 'getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $connection->method('channel')->willReturn($channel);
        $connection->method('isConnected')->willReturn(false);

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())->method('acquire_wait')->willReturn(true);
        $semaphore->expects($this->once())->method('release');

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createSilentLogger(), false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);

        $this->assertSame(Controller::EXIT_CODE_NORMAL, $consumer->consume());
        $this->assertFalse($this->getInaccessibleProperty($consumer, 'semaphoreAcquired'));

        // 显式触发析构不应重复释放
        unset($consumer);
    }

    /**
     * 幂等测试：通过 stopDaemon() 释放后再触发 __destruct()，release() 全程只调用 1 次
     */
    public function testDestructDoesNotReleaseAgainAfterStopDaemon(): void
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'isConnected', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['basic_cancel', 'getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $connection->method('channel')->willReturn($channel);
        $connection->method('isConnected')->willReturn(false);

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())->method('release');

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createMock(Logger::class), false, $semaphore);
        $consumer->setQueues(['queue' => 'callback']);
        $consumer->getChannel();
        $this->setInaccessibleProperty($consumer, 'consumingStarted', true);
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);

        $consumer->stopDaemon();
        $this->assertFalse($this->getInaccessibleProperty($consumer, 'semaphoreAcquired'));

        // 显式触发析构不应重复释放
        unset($consumer);
    }

    /**
     * 析构健壮性测试：release() 与 logger->logDebug() 均抛出 \Error（非 \Exception）时，
     * __destruct() 必须吞掉异常不产生未捕获致命错误，且仍执行 parent::__destruct() 关闭连接
     */
    public function testDestructSwallowsErrorFromReleaseAndLoggerAndStillClosesConnection(): void
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'isConnected', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $channel->expects($this->once())->method('close');

        $connection->method('channel')->willReturn($channel);
        $connection->method('isConnected')->willReturn(true);
        $connection->expects($this->once())->method('close');

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('release')
            ->willThrowException(new \Error('Redis connection already destroyed during shutdown'));

        $logger = $this->createMock(Logger::class);
        $logger->method('logDebug')
            ->willThrowException(new \Error('Logger/STDOUT unavailable during shutdown'));

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $logger, false, $semaphore);
        $consumer->getChannel();
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);

        // 不应抛出任何 \Throwable，且 channel/connection 的 close() 必须仍被调用
        unset($consumer);
    }

    /**
     * 幂等重入测试：调用 semaphore->release() 前 semaphoreAcquired 已置为 false，
     * 即使 release() 执行期间被异步信号重入 stopDaemon()，也不会重复调用 release()
     */
    public function testReleaseSemaphoreClearsFlagBeforeReleasePreventingReentrancy(): void
    {
        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'isConnected', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $connection->method('channel')->willReturn($channel);
        $connection->method('isConnected')->willReturn(false);

        $consumer = null;
        $flagDuringRelease = null;

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('release')
            ->willReturnCallback(function () use (&$consumer, &$flagDuringRelease): void {
                $flagDuringRelease = $this->getInaccessibleProperty($consumer, 'semaphoreAcquired');
                // 模拟极端异步信号重入 stopDaemon()
                $consumer->stopDaemon();
            });

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createMock(Logger::class), false, $semaphore);
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);

        $this->invokeMethod($consumer, 'releaseSemaphore', []);

        $this->assertFalse($flagDuringRelease, '调用 semaphore->release() 之前应已将 semaphoreAcquired 置为 false');
    }

    /**
     * Fork 隔离测试：若当前 PID 与获取信号量时的 owner PID 不一致（pcntl_fork() 子进程），
     * 析构时不得释放父进程持有的信号量名额，但仍应关闭连接
     */
    public function testDestructDoesNotReleaseParentSemaphoreInForkedChildPid(): void
    {
        if (!function_exists('getmypid') || !is_int(getmypid())) {
            $this->markTestSkipped('getmypid() is required for fork PID guard test.');
        }

        $connection = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'isConnected', 'close'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['getChannelId', 'close'])
            ->getMock();
        $channel->method('getChannelId')->willReturn(1);
        $connection->method('channel')->willReturn($channel);
        $connection->method('isConnected')->willReturn(true);
        $connection->expects($this->once())->method('close');

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->never())->method('release');

        $consumer = new Consumer($connection, $this->createMock(Routing::class), $this->createSilentLogger(), false, $semaphore);
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);
        // 模拟父进程 PID 与当前进程不同
        $this->setInaccessibleProperty($consumer, 'semaphoreOwnerPid', getmypid() + 100000);

        unset($consumer);
    }
}
