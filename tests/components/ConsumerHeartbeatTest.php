<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\components;

use mikemadisonweb\rabbitmq\components\Consumer;
use mikemadisonweb\rabbitmq\components\ConsumerHeartbeat;
use mikemadisonweb\rabbitmq\components\ConsumerInterface;
use mikemadisonweb\rabbitmq\components\Logger;
use mikemadisonweb\rabbitmq\components\Routing;
use mikemadisonweb\rabbitmq\components\semaphore\Semaphore;
use mikemadisonweb\rabbitmq\Configuration;
use mikemadisonweb\rabbitmq\events\RabbitMQConsumerEvent;
use mikemadisonweb\rabbitmq\tests\TestCase;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPLazyConnection;
use PhpAmqpLib\Exception\AMQPConnectionClosedException;
use PhpAmqpLib\Exception\AMQPHeartbeatMissedException;
use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Exception\AMQPRuntimeException;
use PhpAmqpLib\Exception\AMQPSocketException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;

/**
 * ConsumerHeartbeat 单元测试
 *
 * 覆盖信号接管保护、长回调定时心跳、非异步模式下的 SIGTERM 延迟派发保护、
 * 心跳超时异常转换以及与 Consumer::onReceive() 的联动行为。
 */
class ConsumerHeartbeatTest extends TestCase
{
    /** @var bool */
    private $savedAsync;

    /** @var int|callable */
    private $savedAlrmHandler;

    /** @var int|callable */
    private $savedTermHandler;

    /** @var bool 标记 setUp() 是否已成功保存信号状态，避免 markTestSkipped() 后 tearDown() 误用 null */
    private $signalsSaved = false;

    protected function setUp(): void
    {
        parent::setUp();
        $this->signalsSaved = false;

        if (
            !function_exists('pcntl_alarm')
            || !function_exists('pcntl_async_signals')
            || !function_exists('pcntl_signal')
            || !function_exists('pcntl_signal_get_handler')
            || !function_exists('pcntl_sigprocmask')
        ) {
            $this->markTestSkipped('pcntl signal functions are required for ConsumerHeartbeat tests.');
        }

        if (defined('AMQP_WITHOUT_SIGNALS') && AMQP_WITHOUT_SIGNALS) {
            $this->markTestSkipped('AMQP_WITHOUT_SIGNALS is enabled.');
        }

        $this->savedAsync = pcntl_async_signals();
        $this->savedAlrmHandler = pcntl_signal_get_handler(SIGALRM);
        $this->savedTermHandler = pcntl_signal_get_handler(SIGTERM);
        $this->signalsSaved = true;

        pcntl_alarm(0);
        pcntl_signal(SIGALRM, SIG_DFL);
        pcntl_sigprocmask(SIG_UNBLOCK, [SIGALRM, SIGTERM, SIGINT, SIGHUP]);
        pcntl_async_signals(false);
    }

    protected function tearDown(): void
    {
        if ($this->signalsSaved) {
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, $this->savedAlrmHandler);
            pcntl_signal(SIGTERM, $this->savedTermHandler);
            pcntl_async_signals($this->savedAsync);
            pcntl_sigprocmask(SIG_UNBLOCK, [SIGALRM, SIGTERM, SIGINT, SIGHUP]);
            $this->signalsSaved = false;
        }

        parent::tearDown();
    }

    public function testStartReturnsNullWhenHeartbeatDisabled(): void
    {
        $conn = $this->createConnectionMock(0);
        $this->assertNull(ConsumerHeartbeat::start($conn));
        $this->assertFalse(pcntl_async_signals());
        $this->assertSame(SIG_DFL, pcntl_signal_get_handler(SIGALRM));
    }

    /**
     * @dataProvider provideHeartbeatIntervals
     */
    public function testCalculateIntervalAvoidsEvenHeartbeatSkip(int $timeout, int $expectedInterval): void
    {
        $this->assertSame($expectedInterval, ConsumerHeartbeat::calculateInterval($timeout));
        if ($timeout >= 3) {
            $this->assertGreaterThan($timeout / 2, $expectedInterval, '间隔必须严格大于 heartbeat/2，避免 check_heartbeat() 跳过');
            $this->assertLessThan($timeout, $expectedInterval, '间隔必须小于 1 * heartbeat');
        }
    }

    public function provideHeartbeatIntervals(): array
    {
        return [
            '1s'  => [1, 1],
            '2s'  => [2, 1],
            '3s'  => [3, 2],
            '4s'  => [4, 3],
            '15s' => [15, 8],
            '30s' => [30, 16],
            '60s' => [60, 31],
        ];
    }

    public function testStartRespectsExistingSigalrmHandler(): void
    {
        $customHandler = static function (): void {
        };
        pcntl_signal(SIGALRM, $customHandler);

        $conn = $this->createConnectionMock(4);
        $this->assertNull(ConsumerHeartbeat::start($conn));
        $this->assertSame($customHandler, pcntl_signal_get_handler(SIGALRM));
        $this->assertFalse(pcntl_async_signals());
    }

    public function testStartRespectsExistingAlarmTimer(): void
    {
        pcntl_alarm(10);

        $conn = $this->createConnectionMock(4);
        $heartbeat = ConsumerHeartbeat::start($conn);

        $remaining = pcntl_alarm(0);
        $this->assertNull($heartbeat);
        $this->assertGreaterThan(0, $remaining, '原有 alarm 定时器应被保留');
        $this->assertSame(SIG_DFL, pcntl_signal_get_handler(SIGALRM));
    }

    public function testStartRespectsBlockedSigalrm(): void
    {
        pcntl_sigprocmask(SIG_BLOCK, [SIGALRM]);

        $conn = $this->createConnectionMock(4);
        $this->assertNull(ConsumerHeartbeat::start($conn));

        // 确认 SIGALRM 仍保持原屏蔽状态，且 SIGTERM 未被误留为屏蔽状态
        pcntl_sigprocmask(SIG_UNBLOCK, [SIGALRM, SIGTERM], $old);
        $this->assertContains(SIGALRM, $old);
        $this->assertNotContains(SIGTERM, $old);
    }

    public function testSendsHeartbeatDuringCallbackAndRestoresSignalState(): void
    {
        $checks = 0;
        $conn = $this->createConnectionMock(2, true, false);
        $conn->method('checkHeartBeat')
            ->willReturnCallback(static function () use (&$checks): void {
                $checks++;
            });

        $heartbeat = ConsumerHeartbeat::start($conn);
        $this->assertInstanceOf(ConsumerHeartbeat::class, $heartbeat);
        $this->assertTrue(pcntl_async_signals());

        try {
            $this->busyWait(1.3);
        } finally {
            $heartbeat->stop();
        }

        // 幂等校验
        $heartbeat->stop();

        $this->assertGreaterThanOrEqual(1, $checks, '回调期间应触发至少一次 checkHeartBeat()');
        $this->assertFalse(pcntl_async_signals(), 'stop() 后应恢复原有的 async 开关');
        $this->assertSame(SIG_DFL, pcntl_signal_get_handler(SIGALRM), 'stop() 后应恢复原有的 SIGALRM 处理器');
        $this->assertSame(0, pcntl_alarm(0), 'stop() 后应清除 alarm 定时器');
    }

    public function testTickSkipsCheckHeartbeatWhileWriting(): void
    {
        $conn = $this->createConnectionMock(4, true, true);
        $conn->expects($this->never())
            ->method('checkHeartBeat');

        $heartbeat = ConsumerHeartbeat::start($conn);
        $this->assertNotNull($heartbeat);

        try {
            $heartbeat->tick();
            $this->assertNull($heartbeat->getFailure());
        } finally {
            $heartbeat->stop();
        }
    }

    public function testDeferredTerminationSignalDoesNotRunMidCallback(): void
    {
        if (!function_exists('posix_kill') || !function_exists('posix_getpid') || !function_exists('pcntl_signal_dispatch')) {
            $this->markTestSkipped('posix_kill/posix_getpid/pcntl_signal_dispatch are required.');
        }

        $termHandled = false;
        pcntl_signal(SIGTERM, static function () use (&$termHandled): void {
            $termHandled = true;
        });

        $conn = $this->createConnectionMock(10, true, false);
        $heartbeat = ConsumerHeartbeat::start($conn);
        $this->assertNotNull($heartbeat);

        try {
            // 模拟回调执行期间收到 SIGTERM（如 docker stop / supervisor stop）
            posix_kill(posix_getpid(), SIGTERM);
            $this->busyWait(0.1);
            $this->assertFalse($termHandled, '回调执行期间 SIGTERM 不应重入触发');
        } finally {
            $heartbeat->stop();
        }

        $this->assertFalse(pcntl_async_signals(), 'stop() 应先恢复 async=false');
        $this->assertFalse($termHandled, 'stop() 解除屏蔽后，非异步模式下仍应等待 dispatchSignals()');

        pcntl_signal_dispatch();
        $this->assertTrue($termHandled, '排队中的 SIGTERM 不应丢失，应在下一次 pcntl_signal_dispatch() 执行');
    }

    public function testPreQueuedTerminationSignalDoesNotRunMidCallbackOnSigalrm(): void
    {
        if (!function_exists('posix_kill') || !function_exists('posix_getpid') || !function_exists('pcntl_signal_dispatch')) {
            $this->markTestSkipped('posix_kill/posix_getpid/pcntl_signal_dispatch are required.');
        }

        $termCount = 0;
        $termHandler = static function () use (&$termCount): void {
            $termCount++;
        };
        pcntl_signal(SIGTERM, $termHandler);

        // 在 start() 之前就已有 SIGTERM 进入 PHP 内部 pcntl 队列（例如 read() 收消息期间到达）
        posix_kill(posix_getpid(), SIGTERM);

        $checks = 0;
        $conn = $this->createConnectionMock(2, true, false);
        $conn->method('checkHeartBeat')
            ->willReturnCallback(static function () use (&$checks): void {
                $checks++;
            });

        $heartbeat = ConsumerHeartbeat::start($conn);
        $this->assertNotNull($heartbeat);

        try {
            // 等待首个 SIGALRM 触发，同时再发一次 SIGTERM 检验合并去重
            posix_kill(posix_getpid(), SIGTERM);
            $this->busyWait(1.3);
            $this->assertGreaterThanOrEqual(1, $checks, '回调期间 SIGALRM 应已触发');
            $this->assertSame(0, $termCount, 'start() 前已入队的 SIGTERM 不应被 SIGALRM 顺带在回调中途触发');
        } finally {
            $heartbeat->stop();
        }

        $this->assertFalse(pcntl_async_signals());
        $this->assertSame($termHandler, pcntl_signal_get_handler(SIGTERM), 'stop() 应还原原 SIGTERM 处理器');
        $this->assertSame(0, $termCount, 'stop() 解除屏蔽后非异步模式下仍应等待 dispatchSignals()');

        pcntl_signal_dispatch();
        $this->assertSame(1, $termCount, '排队及回调期间到达的 SIGTERM 应合并后在下一次 dispatchSignals() 执行一次');
    }

    public function testPreQueuedTerminationSignalNotLostOnShortCallback(): void
    {
        if (!function_exists('posix_kill') || !function_exists('posix_getpid') || !function_exists('pcntl_signal_dispatch')) {
            $this->markTestSkipped('posix_kill/posix_getpid/pcntl_signal_dispatch are required.');
        }

        $termCount = 0;
        $termHandler = static function () use (&$termCount): void {
            $termCount++;
        };
        pcntl_signal(SIGTERM, $termHandler);
        posix_kill(posix_getpid(), SIGTERM);

        $conn = $this->createConnectionMock(10, true, false);
        $heartbeat = ConsumerHeartbeat::start($conn);
        $this->assertNotNull($heartbeat);
        // 短回调在首个 SIGALRM 到来前即结束
        $heartbeat->stop();

        $this->assertSame($termHandler, pcntl_signal_get_handler(SIGTERM));
        $this->assertSame(0, $termCount);

        pcntl_signal_dispatch();
        $this->assertSame(1, $termCount, '短回调结束后预入队的 SIGTERM 仍应正常派发一次');
    }

    public function testTickWrapsWriteTimeoutAsIoException(): void
    {
        $conn = $this->createConnectionMock(4, true, false);
        $timeoutEx = AMQPTimeoutException::writeTimeout(3);
        $conn->method('checkHeartBeat')
            ->willThrowException($timeoutEx);

        $heartbeat = ConsumerHeartbeat::start($conn);
        $this->assertNotNull($heartbeat);

        try {
            $heartbeat->tick();
            $failure = $heartbeat->getFailure();
            $this->assertInstanceOf(AMQPIOException::class, $failure);
            $this->assertSame($timeoutEx, $failure->getPrevious());
        } finally {
            $heartbeat->stop();
        }
    }

    public function testConsumerOnReceiveThrowsHeartbeatFailureBeforeAckEvenWhenProceedOnException(): void
    {
        $this->loadMinimalExtension();

        $conn = $this->createConnectionMock(2, true, false);
        $conn->method('checkHeartBeat')
            ->willThrowException(new AMQPHeartbeatMissedException('Missed server heartbeat'));

        $routing = $this->createMock(Routing::class);
        $logger = $this->createSilentLogger();
        $consumer = $this->getMockBuilder(Consumer::class)
            ->setConstructorArgs([$conn, $routing, $logger, false])
            ->setMethods(['sendResult'])
            ->getMock();
        $consumer->setProceedOnException(true);
        // 心跳已失败时不应继续对断连通道发 ACK
        $consumer->expects($this->never())
            ->method('sendResult');

        $callbackFinished = false;
        $callback = function () use (&$callbackFinished) {
            $this->busyWait(1.3);
            $callbackFinished = true;
            return ConsumerInterface::MSG_ACK;
        };

        $caught = null;
        try {
            $this->invokeMethod($consumer, 'onReceive', [new AMQPMessage('payload'), 'test-q', $callback]);
        } catch (AMQPHeartbeatMissedException $e) {
            $caught = $e;
        }

        $this->assertTrue($callbackFinished, '信号处理器不应中断正在执行的业务回调');
        $this->assertInstanceOf(AMQPHeartbeatMissedException::class, $caught, '即使 proceedOnException=true 也必须抛出心跳传输异常以触发重连');
        $this->assertSame(0, $consumer->getConsumed(), '未 ACK 的消息不应计入 consumed');
        $this->assertFalse(pcntl_async_signals(), '异常退出后也应恢复信号状态');
        $this->assertSame(SIG_DFL, pcntl_signal_get_handler(SIGALRM));
    }

    public function testConsumerOnReceiveThrowsHeartbeatFailureDuringAfterConsume(): void
    {
        $inAfterConsume = false;
        $this->loadExtension([
            'components' => [
                'rabbitmq' => [
                    'class' => Configuration::class,
                    'connections' => [
                        ['host' => 'unreal'],
                    ],
                    'on after_consume' => function (RabbitMQConsumerEvent $event) use (&$inAfterConsume): void {
                        $inAfterConsume = true;
                        $this->busyWait(1.3);
                    },
                ],
            ],
        ]);

        $conn = $this->createConnectionMock(2, true, false);
        $conn->method('checkHeartBeat')
            ->willReturnCallback(static function () use (&$inAfterConsume): void {
                if ($inAfterConsume) {
                    throw new AMQPHeartbeatMissedException('Lost during after_consume');
                }
            });

        $routing = $this->createMock(Routing::class);
        $logger = $this->createSilentLogger();
        $consumer = $this->getMockBuilder(Consumer::class)
            ->setConstructorArgs([$conn, $routing, $logger, false])
            ->setMethods(['sendResult'])
            ->getMock();
        $consumer->setProceedOnException(true);
        $consumer->expects($this->once())
            ->method('sendResult');

        $caught = null;
        try {
            $this->invokeMethod($consumer, 'onReceive', [
                new AMQPMessage('payload'),
                'test-q',
                static function () {
                    return ConsumerInterface::MSG_ACK;
                },
            ]);
        } catch (AMQPHeartbeatMissedException $e) {
            $caught = $e;
        }

        $this->assertInstanceOf(AMQPHeartbeatMissedException::class, $caught);
        $this->assertSame(1, $consumer->getConsumed(), 'ACK 已完成后 consumed 应正常递增');
        $this->assertFalse(pcntl_async_signals());
        $this->assertSame(SIG_DFL, pcntl_signal_get_handler(SIGALRM));
    }

    public function testStaticCheckGuardsConnectionState(): void
    {
        // null 连接安全跳过
        ConsumerHeartbeat::check(null);

        // 未连接跳过
        $disconnected = $this->createConnectionMock(10, false, false);
        $disconnected->expects($this->never())->method('checkHeartBeat');
        ConsumerHeartbeat::check($disconnected);

        // 写入中跳过
        $writing = $this->createConnectionMock(10, true, true);
        $writing->expects($this->never())->method('checkHeartBeat');
        ConsumerHeartbeat::check($writing);

        // 已连接且空闲时调用 checkHeartBeat()
        $healthy = $this->createConnectionMock(10, true, false);
        $healthy->expects($this->once())->method('checkHeartBeat');
        ConsumerHeartbeat::check($healthy);
    }

    public function testStaticCheckWrapsTimeoutAndRuntimeTransportExceptionsAsIoException(): void
    {
        // 1. AMQPTimeoutException -> AMQPIOException（避免被 Consumer::waitForMessage() 误判为 idle_timeout）
        $timeoutEx = AMQPTimeoutException::writeTimeout(3);
        $connTimeout = $this->createConnectionMock(10, true, false);
        $connTimeout->method('checkHeartBeat')->willThrowException($timeoutEx);
        try {
            ConsumerHeartbeat::check($connTimeout);
            $this->fail('应抛出包装后的 AMQPIOException');
        } catch (AMQPIOException $e) {
            $this->assertSame($timeoutEx, $e->getPrevious());
        }

        // 2. AMQPRuntimeException -> AMQPIOException（StreamIO::write() 失败走重连而非崩溃）
        $runtimeEx = new AMQPRuntimeException('Error sending data');
        $connRuntime = $this->createConnectionMock(10, true, false);
        $connRuntime->method('checkHeartBeat')->willThrowException($runtimeEx);
        try {
            ConsumerHeartbeat::check($connRuntime);
            $this->fail('应抛出包装后的 AMQPIOException');
        } catch (AMQPIOException $e) {
            $this->assertSame($runtimeEx, $e->getPrevious());
        }

        // 3. AMQPSocketException -> AMQPIOException（SocketIO::write() 失败走重连而非崩溃）
        $socketEx = new AMQPSocketException('Socket was null');
        $connSocket = $this->createConnectionMock(10, true, false);
        $connSocket->method('checkHeartBeat')->willThrowException($socketEx);
        try {
            ConsumerHeartbeat::check($connSocket);
            $this->fail('应抛出包装后的 AMQPIOException');
        } catch (AMQPIOException $e) {
            $this->assertSame($socketEx, $e->getPrevious());
        }

        // 4. AMQPConnectionClosedException / AMQPHeartbeatMissedException 原样透传
        $missedEx = new AMQPHeartbeatMissedException('Missed server heartbeat');
        $connMissed = $this->createConnectionMock(10, true, false);
        $connMissed->method('checkHeartBeat')->willThrowException($missedEx);
        try {
            ConsumerHeartbeat::check($connMissed);
            $this->fail('应原样抛出 AMQPHeartbeatMissedException');
        } catch (AMQPConnectionClosedException $e) {
            $this->assertSame($missedEx, $e);
        }
    }

    public function testStaticCheckPreventsReentrancyDuringHeartbeatCheck(): void
    {
        $calls = 0;
        $conn = $this->createConnectionMock(10, true, false);
        $conn->method('checkHeartBeat')
            ->willReturnCallback(static function () use (&$calls, $conn): void {
                $calls++;
                // 模拟 checkHeartBeat() 执行写帧期间被 SIGALRM 触发重入 check()
                ConsumerHeartbeat::check($conn);
            });

        ConsumerHeartbeat::check($conn);
        $this->assertSame(1, $calls, '重入期间不应重复调用 checkHeartBeat()');

        // 退出后重入锁应已释放，下次调用正常生效
        ConsumerHeartbeat::check($conn);
        $this->assertSame(2, $calls);
    }

    public function testCheckForMessageExtractsConnectionAndChecksHeartbeat(): void
    {
        // 无 channel 或 delivery_info['channel'] 非对象时安全跳过
        ConsumerHeartbeat::checkForMessage(new AMQPMessage('no-channel'));
        $badMsg = new AMQPMessage('bad-channel');
        $badMsg->delivery_info['channel'] = 'not-an-object';
        ConsumerHeartbeat::checkForMessage($badMsg);

        // 通过 setChannel() 关联的连接
        $conn = $this->createConnectionMock(10, true, false);
        $conn->expects($this->once())->method('checkHeartBeat');
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->setMethods(['getConnection'])
            ->getMock();
        $channel->method('getConnection')->willReturn($conn);

        $msg = new AMQPMessage('with-channel');
        $msg->setChannel($channel);
        ConsumerHeartbeat::checkForMessage($msg);
    }

    public function testConfigurationCheckHeartbeatDelegatesByConnectionName(): void
    {
        $this->loadExtension([
            'components' => [
                'rabbitmq' => [
                    'class' => Configuration::class,
                    'connections' => [
                        ['name' => 'default', 'host' => 'unreal'],
                        ['name' => 'batch', 'host' => 'unreal'],
                    ],
                ],
            ],
        ]);

        $batchConn = $this->createConnectionMock(10, true, false);
        $batchConn->expects($this->once())->method('checkHeartBeat');
        \Yii::$container->set(sprintf(Configuration::CONNECTION_SERVICE_NAME, 'batch'), $batchConn);

        \Yii::$app->rabbitmq->checkHeartbeat('batch');
    }

    public function testKeepAliveReturnsResultAndRestoresSignalState(): void
    {
        $checks = 0;
        $conn = $this->createConnectionMock(2, true, false);
        $conn->method('checkHeartBeat')
            ->willReturnCallback(static function () use (&$checks): void {
                $checks++;
            });

        $result = ConsumerHeartbeat::keepAlive($conn, function () {
            $this->busyWait(1.3);
            return 'job-ok';
        });

        $this->assertSame('job-ok', $result);
        $this->assertGreaterThanOrEqual(1, $checks);
        $this->assertFalse(pcntl_async_signals());
        $this->assertSame(SIG_DFL, pcntl_signal_get_handler(SIGALRM));
    }

    public function testKeepAliveThrowsHeartbeatFailure(): void
    {
        $conn = $this->createConnectionMock(2, true, false);
        $conn->method('checkHeartBeat')
            ->willThrowException(new AMQPHeartbeatMissedException('Missed server heartbeat'));

        $this->expectException(AMQPHeartbeatMissedException::class);
        ConsumerHeartbeat::keepAlive($conn, function () {
            $this->busyWait(1.3);
            return 'done';
        });
    }

    /**
     * disarm() 应解除 SIGALRM 闹钟与回调并恢复 async 状态，
     * 但不得重发/触发回调期间被延迟的 SIGTERM，且后续 tick()/stop() 均为 no-op
     */
    public function testDisarmStopsSigalrmWithoutRequeuingDeferredSignals(): void
    {
        $termCalls = 0;
        pcntl_signal(SIGTERM, static function () use (&$termCalls): void {
            $termCalls++;
        });

        $conn = $this->createConnectionMock(2, true, false);
        $conn->expects($this->never())->method('checkHeartBeat');

        $heartbeat = ConsumerHeartbeat::start($conn);
        $this->assertNotNull($heartbeat);
        $this->assertTrue(pcntl_async_signals());
        $this->assertSame([$heartbeat, 'tick'], pcntl_signal_get_handler(SIGALRM));

        // 模拟回调期间拦截到排队中的 SIGTERM
        $heartbeat->deferSignal(SIGTERM);

        $heartbeat->disarm();

        $this->assertSame(0, pcntl_alarm(0), 'disarm() 应清除 SIGALRM 定时器');
        $this->assertSame(SIG_DFL, pcntl_signal_get_handler(SIGALRM), 'disarm() 应还原 SIGALRM 处理器');
        $this->assertFalse(pcntl_async_signals(), 'disarm() 应恢复原有的 async 开关');

        // 后续误触 tick() 与 stop() 均应幂等早退
        $heartbeat->tick();
        $heartbeat->stop();
        pcntl_signal_dispatch();

        $this->assertSame(0, $termCalls, 'disarm() 不得在析构退出阶段重发延迟的 SIGTERM');
    }

    /**
     * ConsumerHeartbeat 自身析构时应自动 disarm() 解除残留的 SIGALRM 定时器
     */
    public function testDestructDisarmsActiveHeartbeat(): void
    {
        $conn = $this->createConnectionMock(4, true, false);
        $heartbeat = ConsumerHeartbeat::start($conn);
        $this->assertNotNull($heartbeat);
        $this->assertSame([$heartbeat, 'tick'], pcntl_signal_get_handler(SIGALRM));

        // 释放外部引用并模拟析构（pcntl 处理器数组本身持有引用，故显式调用 __destruct 验证）
        $heartbeat->__destruct();

        $this->assertSame(0, pcntl_alarm(0));
        $this->assertSame(SIG_DFL, pcntl_signal_get_handler(SIGALRM));
        $this->assertFalse(pcntl_async_signals());
    }

    /**
     * 联动测试：Consumer 析构时若存在尚未 stop() 的活跃 ConsumerHeartbeat（如回调内 exit(0) 跳过 finally），
     * 应先 disarm() 解除 SIGALRM 定时器，再执行 semaphore->release()，避免 Redis I/O 被异步 SIGALRM 干扰
     */
    public function testConsumerDestructDisarmsActiveHeartbeatBeforeReleasingSemaphore(): void
    {
        $conn = $this->createConnectionMock(4, true, false);
        $heartbeat = ConsumerHeartbeat::start($conn);
        $this->assertNotNull($heartbeat);
        $this->assertGreaterThan(0, pcntl_alarm(4));

        $alarmDuringRelease = null;
        $alrmHandlerDuringRelease = null;
        $asyncDuringRelease = null;

        $semaphore = $this->createMock(Semaphore::class);
        $semaphore->expects($this->once())
            ->method('release')
            ->willReturnCallback(static function () use (&$alarmDuringRelease, &$alrmHandlerDuringRelease, &$asyncDuringRelease): void {
                $alarmDuringRelease = pcntl_alarm(0);
                $alrmHandlerDuringRelease = pcntl_signal_get_handler(SIGALRM);
                $asyncDuringRelease = pcntl_async_signals();
            });

        $consumer = new Consumer($conn, $this->createMock(Routing::class), $this->createSilentLogger(), false, $semaphore);
        $this->setInaccessibleProperty($consumer, 'semaphoreAcquired', true);
        $this->setInaccessibleProperty($consumer, 'activeHeartbeat', $heartbeat);

        unset($consumer);

        $this->assertSame(0, $alarmDuringRelease, '执行 semaphore->release() 前 SIGALRM 闹钟应已清空');
        $this->assertSame(SIG_DFL, $alrmHandlerDuringRelease, '执行 semaphore->release() 前 SIGALRM 处理器应已还原');
        $this->assertFalse($asyncDuringRelease, '执行 semaphore->release() 前 pcntl_async_signals 应已关闭');
    }

    private function createConnectionMock(int $heartbeat, bool $connected = true, bool $writing = false)
    {
        $conn = $this->getMockBuilder(AMQPLazyConnection::class)
            ->disableOriginalConstructor()
            ->setMethods(['channel', 'getHeartbeat', 'isConnected', 'isWriting', 'checkHeartBeat'])
            ->getMock();
        $channel = $this->getMockBuilder(AMQPChannel::class)
            ->disableOriginalConstructor()
            ->getMock();
        $conn->method('channel')->willReturn($channel);
        $conn->method('getHeartbeat')->willReturn($heartbeat);
        $conn->method('isConnected')->willReturn($connected);
        $conn->method('isWriting')->willReturn($writing);

        return $conn;
    }

    private function loadMinimalExtension(): void
    {
        $this->loadExtension([
            'components' => [
                'rabbitmq' => [
                    'class' => Configuration::class,
                    'connections' => [
                        ['host' => 'unreal'],
                    ],
                ],
            ],
        ]);
    }

    /**
     * 按墙钟时间等待（usleep 会被 SIGALRM 提前中断，需要循环补足剩余时间）
     */
    private function busyWait(float $seconds): void
    {
        $deadline = microtime(true) + $seconds;
        while (microtime(true) < $deadline) {
            usleep(20000);
        }
    }
}
