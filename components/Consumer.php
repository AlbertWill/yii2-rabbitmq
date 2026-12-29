<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\components;

use BadFunctionCallException;
use ErrorException;
use mikemadisonweb\rabbitmq\components\semaphore\Semaphore;
use mikemadisonweb\rabbitmq\events\RabbitMQConsumerEvent;
use mikemadisonweb\rabbitmq\exceptions\RuntimeException;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Exception\AMQPBasicCancelException;
use PhpAmqpLib\Exception\AMQPChannelClosedException;
use PhpAmqpLib\Exception\AMQPConnectionClosedException;
use PhpAmqpLib\Exception\AMQPDataReadException;
use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Exception\AMQPProtocolChannelException;
use PhpAmqpLib\Message\AMQPMessage;
use Throwable;
use yii\console\ExitCode;

/**
 * Service that receives AMQP Messages
 *
 * @package mikemadisonweb\rabbitmq\components
 */
class Consumer extends BaseRabbitMQ
{
    protected $deserializer;

    protected $qos;

    protected $idleTimeout;

    protected $idleTimeoutExitCode;

    protected $queues = [];

    protected $memoryLimit = 0;

    protected $proceedOnException;

    protected $name = 'unnamed';

    /** @var string 消费者唯一标识，用于生成 consumer tag */
    private $id;

    /** @var int 目标消息数量，0 表示无限消费 */
    private $target;

    /** @var int 已消费的消息数量 */
    private $consumed = 0;

    /** @var bool 强制停止标志，由信号处理器设置 */
    private $forceStop = false;

    /** @var int 重试计数 */
    private $reconnectAttempts = 0;

    /** @var int 最大连接重试次数 */
    protected $maxReconnectAttempts;

    /** @var int 重试间隔（秒） */
    protected $reconnectDelay;

    /** @var Semaphore|null 信号量实例 */
    protected $semaphore;

    /** @var bool 是否已获取信号量 */
    private $semaphoreAcquired = false;

    /** @var int|null 获取信号量时的进程 PID，防止 pcntl_fork() 子进程退出时误释放父进程名额 */
    private $semaphoreOwnerPid = null;

    /** @var ConsumerHeartbeat|null 当前消息处理期间活跃的 AMQP 心跳保活器 */
    private $activeHeartbeat = null;

    /** @var string 信号量名额丢失后的处理策略（Semaphore::ON_LOST_EXIT / Semaphore::ON_LOST_CONTINUE） */
    protected $semaphoreOnLost = Semaphore::ON_LOST_EXIT;

    /** @var bool 是否已启动消费（已调用 startConsuming） */
    private $consumingStarted = false;

    /** @var float 最近一次活动（开始消费或处理完一条消息）的时刻，用来判断是否空闲满 idle_timeout */
    private $lastActivityAt = 0.0;

    /**
     * @param AbstractConnection $conn
     * @param Routing $routing
     * @param Logger $logger
     * @param bool $autoDeclare
     * @param Semaphore|null $semaphore
     */
    public function __construct(AbstractConnection $conn, Routing $routing, Logger $logger, bool $autoDeclare, ?Semaphore $semaphore = null)
    {
        parent::__construct($conn, $routing, $logger, $autoDeclare);
        $this->semaphore = $semaphore;
    }

    /**
     * 析构兜底清理
     *
     * 业务回调内直接调用 exit()/die()（含 Yii::$app->end()）时，PHP 会跳过 consume()/onReceive() 的 finally 块，
     * 也不会触发 SIGTERM 信号处理器，但仍会执行对象析构。
     * 此处先解除可能残留的 AMQP 心跳 SIGALRM 定时器（避免异步信号干扰 Redis I/O），
     * 再兜底释放仍持有的信号量，最后调用父类析构关闭 AMQP 通道与连接。
     */
    public function __destruct()
    {
        $this->disarmActiveHeartbeat();
        $this->releaseSemaphore();
        parent::__destruct();
    }

    /**
     * Set the memory limit
     *
     * @param int $memoryLimit
     */
    public function setMemoryLimit($memoryLimit)
    {
        $this->memoryLimit = $memoryLimit;
    }

    /**
     * Get the memory limit
     *
     * @return int
     */
    public function getMemoryLimit(): int
    {
        return $this->memoryLimit;
    }

    /**
     * @param array $queues
     */
    public function setQueues(array $queues)
    {
        $this->queues = $queues;
    }

    /**
     * @return array
     */
    public function getQueues(): array
    {
        return $this->queues;
    }

    /**
     * @param $idleTimeout
     */
    public function setIdleTimeout($idleTimeout)
    {
        $this->idleTimeout = $idleTimeout;
    }

    public function getIdleTimeout()
    {
        return $this->idleTimeout;
    }

    /**
     * Set exit code to be returned when there is a timeout exception
     *
     * @param int|null $idleTimeoutExitCode
     */
    public function setIdleTimeoutExitCode($idleTimeoutExitCode)
    {
        $this->idleTimeoutExitCode = $idleTimeoutExitCode;
    }

    /**
     * Get exit code to be returned when there is a timeout exception
     *
     * @return int|null
     */
    public function getIdleTimeoutExitCode()
    {
        return $this->idleTimeoutExitCode;
    }

    /**
     * @return mixed
     */
    public function getDeserializer(): callable
    {
        return $this->deserializer;
    }

    /**
     * @param mixed $deserializer
     */
    public function setDeserializer(callable $deserializer)
    {
        $this->deserializer = $deserializer;
    }

    /**
     * @return mixed
     */
    public function getQos(): array
    {
        return $this->qos;
    }

    /**
     * @param mixed $qos
     */
    public function setQos(array $qos)
    {
        $this->qos = $qos;
    }

    /**
     * @param string $name
     */
    public function setName(string $name)
    {
        $this->name = $name;
    }

    /**
     * @return string
     */
    public function getName(): string
    {
        return $this->name;
    }

    /**
     * Resets the consumed property.
     * Use when you want to call start() or consume() multiple times.
     */
    public function getConsumed(): int
    {
        return $this->consumed;
    }

    /**
     * Resets the consumed property.
     * Use when you want to call start() or consume() multiple times.
     */
    public function resetConsumed()
    {
        $this->consumed = 0;
    }

    /**
     * @return mixed
     */
    public function getProceedOnException(): bool
    {
        return $this->proceedOnException;
    }

    /**
     * @param mixed $proceedOnException
     */
    public function setProceedOnException(bool $proceedOnException)
    {
        $this->proceedOnException = $proceedOnException;
    }

    /**
     * @return int
     */
    public function getMaxReconnectAttempts(): int
    {
        return $this->maxReconnectAttempts;
    }

    /**
     * @param int $maxReconnectAttempts
     */
    public function setMaxReconnectAttempts(int $maxReconnectAttempts): void
    {
        $this->maxReconnectAttempts = $maxReconnectAttempts;
    }

    /**
     * @return int
     */
    public function getReconnectDelay(): int
    {
        return $this->reconnectDelay;
    }

    /**
     * @param int $reconnectDelay
     */
    public function setReconnectDelay(int $reconnectDelay): void
    {
        $this->reconnectDelay = $reconnectDelay;
    }

    /**
     * @return string
     */
    public function getSemaphoreOnLost(): string
    {
        return $this->semaphoreOnLost;
    }

    /**
     * 设置信号量名额丢失后的处理策略
     *
     * @param string $onLost Semaphore::ON_LOST_EXIT 或 Semaphore::ON_LOST_CONTINUE
     */
    public function setSemaphoreOnLost(string $onLost): void
    {
        if (!in_array($onLost, Semaphore::VALID_ON_LOST_POLICIES, true)) {
            throw new \InvalidArgumentException(
                sprintf(
                    'Invalid semaphore on_lost policy `%s`. Allowed values: %s.',
                    $onLost,
                    implode(', ', Semaphore::VALID_ON_LOST_POLICIES)
                )
            );
        }

        $this->semaphoreOnLost = $onLost;
    }

    /**
     * Consume designated number of messages (0 means infinite)
     *
     * 信号量生命周期说明：
     * - 信号量在消费者启动时获取（先于 setup()），在整个消费生命周期内保持
     * - 只在消费者进程真正停止前释放：stopDaemon()（信号触发）、循环退出（finally 块）、
     *   以及 __destruct() 兜底释放（覆盖业务回调内直接调用 exit()/die()/Yii::$app->end() 绕过 finally 的场景；
     *   若发生 kill -9 / OOM 等硬杀导致析构未执行，仍依赖 ZsetSemaphore 的 ttl 自动回收）
     * - setup() 也在 finally 的保护范围内：连接 MQ、声明拓扑、订阅任一步失败，都先释放信号量再把异常抛出
     * - 通过 semaphoreAcquired 标志避免重复释放（释放前即置位），并通过获取时的 PID 防止 fork 子进程误释放父进程名额
     * - 在 wait() 正常返回或超时后调用 heartbeat() 刷新信号量 TTL，防止长时间无消息时信号量过期
     * - restartDaemon() 重启消费时保持信号量（不释放也不重新获取）
     *
     * @param int $msgAmount
     *
     * @return int
     * @throws BadFunctionCallException
     * @throws RuntimeException
     * @throws AMQPTimeoutException
     * @throws ErrorException
     */
    public function consume($msgAmount = 0): int
    {
        $this->target = $msgAmount;

        // 获取信号量
        if (!$this->acquireSemaphore()) {
            return ExitCode::OK;
        }

        try {
            // 获取信号量成功，注册消费者。
            // 必须放在 try 里：连接 MQ、声明拓扑、订阅任一步失败时，由 finally 释放信号量后再抛出异常，
            // 否则名额会被已经退出的进程占到 ttl 过期，等待名额的进程这段时间内启动不了
            $this->setup();

            while (count($this->getChannel()->callbacks)) {

                if ($this->maybeStopConsumer()) {
                    break;
                }

                // 等待消息并处理异常
                $result = $this->waitForMessage();
                // 指定了退出码，直接退出进程
                if ($result['exitCode'] !== null) {
                    return $result['exitCode'];
                }
                // 需要继续循环
                if ($result['needContinue']) {
                    continue;
                }

                // 处理挂起的信号
                $this->dispatchSignals();

            }
        } finally {
            // 离开 try 时统一释放信号量：循环结束，或上面的 setup() 失败（通过检查 semaphoreAcquired 避免重复释放）
            $this->releaseSemaphore();
        }

        return ExitCode::OK;
    }

    /**
     * Stop consuming messages
     * 停止消费消息（取消订阅），不释放信号量
     */
    public function stopConsuming()
    {
        if (!$this->consumingStarted) {
            return;
        }

        try {
            foreach ($this->queues as $name => $options)
            {
                $this->getChannel()->basic_cancel($this->getConsumerTag($name), false, true);
            }
        } finally {
            $this->consumingStarted = false;
        }
    }

    /**
     * 安全停止消费（取消订阅），忽略连接已断开等异常并确保 consumingStarted 复位
     */
    private function safeStopConsuming(): void
    {
        try {
            $this->stopConsuming();
        } catch (\Throwable $e) {
            $this->consumingStarted = false;
            $this->logger->logDebug("停止消费（取消订阅）时发生异常，已忽略: {$e->getMessage()}");
        }
    }

    /**
     * Force stop the consumer
     * 停止消费者并释放信号量
     */
    public function stopDaemon()
    {
        $this->forceStop = true;
        // 取消订阅（连接已断开时忽略异常，保证 releaseSemaphore() 必定执行且不再触发二次取消）
        $this->safeStopConsuming();
        // 释放信号量
        $this->releaseSemaphore();

        $this->logger->printInfo("\nConsumer stopped by user.\n");
    }

    /**
     * Force restart the consumer
     * 重启消费（停止消费、重建连接、重新设置），保持信号量
     */
    public function restartDaemon()
    {
        $this->stopConsuming();
        $this->renew();
        $this->setup();
        // 信号量保持（因为 stopConsuming() 不再释放信号量）
        $this->logger->printInfo("\nConsumer has been restarted.\n");
    }

    /**
     * Sets the qos settings for the current channel
     * This method needs a connection to broker
     */
    protected function setQosOptions()
    {
        if (empty($this->qos))
        {
            return;
        }
        $prefetchSize  = $this->qos['prefetch_size'] ?? null;
        $prefetchCount = $this->qos['prefetch_count'] ?? null;
        $global        = $this->qos['global'] ?? null;
        $this->getChannel()->basic_qos($prefetchSize, $prefetchCount, $global);
    }

    /**
     * Start consuming messages
     *
     * @throws RuntimeException
     */
    protected function startConsuming()
    {
        $this->id = $this->generateUniqueId();
        foreach ($this->queues as $queue => $callback)
        {
            $that = $this;
            $this->getChannel()->basic_consume(
                $queue,
                $this->getConsumerTag($queue),
                null,
                null,
                null,
                null,
                function (AMQPMessage $msg) use ($that, $queue, $callback)
                {
                    // Execute user-defined callback
                    $that->onReceive($msg, $queue, $callback);
                }
            );
        }
        $this->consumingStarted = true;
        // （重新）开始消费，空闲时间从这里算起
        $this->lastActivityAt = microtime(true);
    }

    /**
     * Decide whether it's time to stop consuming
     *
     * @throws BadFunctionCallException
     */
    protected function maybeStopConsumer(): bool
    {
        $this->dispatchSignals();
        if ($this->forceStop || ($this->consumed === $this->target && $this->target > 0))
        {
            $this->stopConsuming();

            return true;
        }

        if (0 !== $this->getMemoryLimit() && $this->isRamAlmostOverloaded())
        {
            $this->stopConsuming();

            return true;
        }

        return false;
    }

    /**
     * Callback that will be fired upon receiving new message
     *
     * @param AMQPMessage $msg
     * @param             $queueName
     * @param             $callback
     *
     * @return bool
     * @throws Throwable
     */
    protected function onReceive(AMQPMessage $msg, string $queueName, callable $callback): bool
    {
        $heartbeat = ConsumerHeartbeat::start($this->conn);
        $this->activeHeartbeat = $heartbeat;
        try {
            $this->processDelivery($msg, $queueName, $callback, $heartbeat);
        } finally {
            $this->activeHeartbeat = null;
            if ($heartbeat !== null) {
                $heartbeat->stop();
            }
        }

        if ($heartbeat !== null) {
            // AFTER_CONSUME 等事件耗时较长时，ACK 之后也可能发生心跳断连，此处抛出以触发外层重连
            $heartbeat->throwIfFailed();
        }

        return true;
    }

    /**
     * 处理单条消息的完整投递流程（事件触发、反序列化、业务回调、ACK/REJECT、日志）
     *
     * @param AMQPMessage $msg
     * @param string $queueName
     * @param callable $callback
     * @param ConsumerHeartbeat|null $heartbeat
     *
     * @throws Throwable
     */
    private function processDelivery(
        AMQPMessage $msg,
        string $queueName,
        callable $callback,
        ?ConsumerHeartbeat $heartbeat
    ): void {
        $timeStart = microtime(true);
        \Yii::$app->rabbitmq->trigger(
            RabbitMQConsumerEvent::BEFORE_CONSUME,
            new RabbitMQConsumerEvent(
                [
                    'message'  => $msg,
                    'consumer' => $this,
                ]
            )
        );

        try
        {
            // deserialize message back to initial data type
            if ($msg->has('application_headers') &&
                isset($msg->get('application_headers')->getNativeData()['rabbitmq.serialized']))
            {
                $msg->setBody(call_user_func($this->deserializer, $msg->getBody()));
            }
            // process message and return the result code back to broker
            $processFlag = $callback($msg);
            if ($heartbeat !== null)
            {
                // 回调期间心跳已失败时不再向坏连接发 ACK，直接抛出走连接恢复流程
                $heartbeat->throwIfFailed();
            }
            $this->sendResult($msg, $processFlag);
            \Yii::$app->rabbitmq->trigger(
                RabbitMQConsumerEvent::AFTER_CONSUME,
                new RabbitMQConsumerEvent(
                    [
                        'message'  => $msg,
                        'consumer' => $this,
                    ]
                )
            );

            $this->logger->printResult($queueName, $processFlag, $timeStart);
            $this->logger->log(
                'Queue message processed.',
                $msg,
                [
                    'queue'       => $queueName,
                    'processFlag' => $processFlag,
                    'timeStart'   => $timeStart,
                    'memory'      => true,
                ]
            );
        }
        catch (Throwable $e)
        {
            $this->logger->logError($e, $msg);
            // 心跳传输异常不受 proceedOnException 抑制，必须向外抛出以便 waitForMessage() 触发重连
            if (!$this->proceedOnException || ($heartbeat !== null && $e === $heartbeat->getFailure()))
            {
                throw $e;
            }
        }
        $this->consumed++;
    }

    /**
     * Mark message status based on return code from callback
     *
     * @param AMQPMessage $msg
     * @param             $processFlag
     */
    protected function sendResult(AMQPMessage $msg, $processFlag)
    {
        // true in testing environment
        if (!isset($msg->delivery_info['channel']))
        {
            return;
        }

        // respond to the broker with appropriate reply code
        if ($processFlag === ConsumerInterface::MSG_REQUEUE || false === $processFlag)
        {
            // Reject and requeue message to RabbitMQ
            $msg->delivery_info['channel']->basic_reject($msg->delivery_info['delivery_tag'], true);
        }
        elseif ($processFlag === ConsumerInterface::MSG_REJECT)
        {
            // Reject and drop
            $msg->delivery_info['channel']->basic_reject($msg->delivery_info['delivery_tag'], false);
        }
        else
        {
            // Remove message from queue only if callback return not false
            $msg->delivery_info['channel']->basic_ack($msg->delivery_info['delivery_tag']);
        }
    }

    /**
     * Checks if memory in use is greater or equal than memory allowed for this process
     *
     * @return boolean
     */
    protected function isRamAlmostOverloaded(): bool
    {
        return memory_get_usage(true) >= ($this->getMemoryLimit() * 1024 * 1024);
    }

    /**
     * @param string $queueName
     *
     * @return string
     */
    protected function getConsumerTag(string $queueName): string
    {
        return sprintf('%s-%s-%s', $queueName, $this->name, $this->id);
    }

    /**
     * @return string
     */
    protected function generateUniqueId(): string
    {
        return uniqid('rabbitmq_', true);
    }

    protected function setup()
    {
        $this->resetConsumed();
        if ($this->autoDeclare)
        {
            $this->routing->declareAll();
        }
        $this->setQosOptions();
        $this->startConsuming();
    }

    /**
     * mq连接断开异常处理
     * 注意：重连时信号量保持不变（信号量基于 Redis，不依赖于 RabbitMQ 连接）
     * 如果重连时间较长，信号量可能会过期，但 wait() 超时后会调用 heartbeat() 刷新 TTL
     *
     * @param $e
     * @throws AMQPIOException
     */
    private function mqClosedException($e): void
    {
        for ($this->reconnectAttempts = 1; $this->reconnectAttempts <= $this->maxReconnectAttempts; $this->reconnectAttempts++) {
            try {
                //重建mq连接
                $this->renew();
                //重建channel通道
                $this->setup();
                $this->reconnectAttempts = 0;
                $this->logger->logDebug("连接重建成功");
                // 重连成功后刷新信号量 TTL，防止重连期间信号量过期
                $this->heartbeatSemaphore();
                return;
            } catch (\Exception $reopenEx) {
                $this->logger->logDebug("重建连接失败: {$reopenEx->getMessage()}");

                if ($this->reconnectAttempts < $this->maxReconnectAttempts) {
                    sleep($this->reconnectDelay); // 等待再试
                }
            }
        }

        // 抛出包含原始异常的新异常
        throw new AMQPIOException("MQ连接重试失败（尝试次数: {$this->maxReconnectAttempts})", 0, $e);
    }

    /**
     * mq通道异常处理
     * 注意：通道重建时信号量保持不变（信号量基于 Redis，不依赖于 RabbitMQ 通道）
     *
     * @param $e
     */
    private function channelClosedException($e): void
    {
        // 尝试关闭旧通道并重置通道引用，强制创建新通道
        try {
            $this->getChannel()->close();
        } catch (\Throwable $closeEx) {
            // 关闭失败不影响重建流程，记录日志后继续
            $this->logger->logDebug("关闭通道时发生异常: {$closeEx->getMessage()}");
        }
        $this->ch = null;

        //重建channel通道
        try {
            $this->logger->logDebug("开始重建通道...");

            $this->setup();

            // 通道重建成功后刷新信号量 TTL（虽然通道重建通常很快，但为保险起见）
            $this->heartbeatSemaphore();
            if ($this->forceStop) {
                return;
            }

            // 通道重建成功后休眠一段时间，因为setup()不抛出异常不代表通道重建成功
            $delay = $this->reconnectDelay > 0 ? $this->reconnectDelay : 2;
            $this->logger->logDebug("通道重建成功！等待 {$delay} 秒后开始使用...");
            sleep($delay);

        } catch (\Exception | \Throwable $chanEx) {
            $this->logger->logDebug("通道重建失败: {$chanEx->getMessage()}");
            // 如果重建失败，抛出原始异常，让上层处理（可能会触发连接重建）
            throw $e;
        }

    }

    /**
     * 等待消息并处理异常
     * 封装 wait() 操作及其异常处理逻辑
     *
     * @return array{needContinue: bool, exitCode: int|null} 返回是否继续循环和退出码
     *   - needContinue: true 表示需要继续循环（跳过后续代码），false 表示继续执行后续代码
     *   - exitCode: 如果指定了退出码则返回退出码，否则为 null
     * @throws \Exception 其他异常直接抛出
     */
    private function waitForMessage(): array
    {
        $needContinue = true;  // 默认需要 continue（异常情况跳过后续代码）
        $exitCode = null;
        [$waitTimeout, $sliced] = $this->getWaitTimeout();

        try {
            $this->getChannel()->wait(null, false, $waitTimeout);

            // wait() 在回调执行完才返回：收到消息就算一次活动，空闲时间从这里重新算
            $this->lastActivityAt = microtime(true);
            // wait() 正常返回后调用心跳刷新信号量 TTL
            $this->heartbeatSemaphore();
            // 正常返回时，不需要 continue，继续执行后续代码
            $needContinue = false;
        } catch (AMQPTimeoutException $e) {
            // wait() 超时后调用心跳刷新信号量 TTL
            $this->heartbeatSemaphore();

            // 分段等待时，中途醒来只是为了续期：空闲还没满 idle_timeout，不打日志、不退出，回去接着等
            if ($sliced && !$this->isIdleTimeoutReached()) {
                return ['needContinue' => true, 'exitCode' => null];
            }
            if ($sliced) {
                // 空闲超时处理过了（没配退出码就继续等），空闲时间重新开始计
                $this->lastActivityAt = microtime(true);
            }

            $this->logger->logDebug("idle超时[" . get_class($e) . "]:" . $e->getMessage());

            // 指定了退出码，返回退出码（不继续循环）
            if (null !== $this->getIdleTimeoutExitCode()) {
                $needContinue = false;
                $exitCode = $this->getIdleTimeoutExitCode();
            }
        } catch (AMQPConnectionClosedException | AMQPDataReadException | AMQPIOException | AMQPBasicCancelException $e) {
            $this->logger->logDebug("连接断开[" . get_class($e) . "]:" . $e->getMessage());

            //mq连接异常处理
            $this->mqClosedException($e);
        } catch (AMQPProtocolChannelException | AMQPChannelClosedException $e) {
            $this->logger->logDebug("通道异常[" . get_class($e) . "]:" . $e->getMessage());

            //mq通道异常处理
            $this->channelClosedException($e);
        } catch (\Exception $e) {
            $this->logger->logDebug("捕获异常[" . get_class($e) . "]:" . $e->getMessage());

            throw $e;
        }

        return ['needContinue' => $needContinue, 'exitCode' => $exitCode];
    }

    /**
     * 本轮 wait() 的超时时间（秒），以及是否处于分段等待
     *
     * 防呆：持有信号量名额时，单次等待最长不超过「续期检查间隔」（ttl/3）。
     * idle_timeout 比它长或为 0（不限时）的话就分段等待，每段醒来续一次期再接着等，
     * 这样 ttl 配得再短、idle_timeout 配得再长，也不会因为队列空闲、迟迟不醒而来不及续期，把名额弄丢。
     * 分段等待不改变 idle_timeout 的含义：要空闲满 idle_timeout 才算空闲超时（见 isIdleTimeoutReached()）
     *
     * @return array{0: mixed, 1: bool} [超时时间, 是否分段等待]
     */
    private function getWaitTimeout(): array
    {
        $idleSeconds = $this->getIdleSeconds();
        $renewInterval = $this->holdsSemaphore() ? $this->semaphore->getHeartbeatInterval() : 0;

        // 没持有名额、idle_timeout 本来就不超过续期检查间隔：照原样等
        if ($renewInterval <= 0 || ($idleSeconds > 0 && $idleSeconds <= $renewInterval)) {
            return [$this->getIdleTimeout(), false];
        }
        // idle_timeout 不限时：每一段都等满一个续期检查间隔
        if ($idleSeconds <= 0) {
            return [$renewInterval, true];
        }

        // 这一段只等到下一个续期检查点或者 idle_timeout 到点，取更早的那个。
        // 留 10 毫秒下限：wait() 的超时传 0 表示不限时，不能让它变成 0
        $idleLeft = $idleSeconds - $this->getIdleFor();

        return [max(0.01, min($renewInterval, $idleLeft)), true];
    }

    /**
     * 是否已经空闲满 idle_timeout
     * 留 5 毫秒容差：最后一段的时长是按剩余空闲时间算的，浮点误差可能让实际等待差一点点
     */
    private function isIdleTimeoutReached(): bool
    {
        $idleSeconds = $this->getIdleSeconds();

        return $idleSeconds > 0 && $this->getIdleFor() >= $idleSeconds - 0.005;
    }

    /**
     * idle_timeout 换算成秒；没配置或为 0（不限时）时是 0.0
     */
    private function getIdleSeconds(): float
    {
        $idleTimeout = $this->getIdleTimeout();

        return is_numeric($idleTimeout) ? max(0.0, (float)$idleTimeout) : 0.0;
    }

    /**
     * 距最近一次活动（开始消费或处理完一条消息）过了多少秒
     */
    private function getIdleFor(): float
    {
        return microtime(true) - $this->lastActivityAt;
    }

    /**
     * 当前是否持有信号量名额
     */
    private function holdsSemaphore(): bool
    {
        return $this->semaphore !== null && $this->semaphoreAcquired;
    }

    /**
     * 获取信号量
     * 在消费者启动时调用，在整个消费生命周期内保持信号量
     *
     * @return bool 返回 true 表示成功获取，返回 false 表示需要退出（被信号中断或 acquireSleep=0 时达到 limit）
     */
    private function acquireSemaphore(): bool
    {
        if ($this->semaphore === null || $this->semaphoreAcquired) {
            return true;
        }

        // 尝试获取信号量
        if ($this->semaphore->acquire_wait()) {
            $this->semaphoreAcquired = true;
            $pid = function_exists('getmypid') ? getmypid() : false;
            $this->semaphoreOwnerPid = is_int($pid) ? $pid : null;
            return true;
        }

        $this->semaphoreAcquired = false;
        $this->semaphoreOwnerPid = null;

        // 处理挂起的信号，确保信号处理器能够执行
        $this->dispatchSignals();

        // 返回 false 让上层优雅退出
        return false;
    }

    /**
     * 释放信号量
     * 在消费者进程停止前调用（finally / stopDaemon / __destruct），通过先置位 semaphoreAcquired 保证幂等
     */
    private function releaseSemaphore(): void
    {
        if (!$this->holdsSemaphore()) {
            return;
        }

        if ($this->semaphoreOwnerPid !== null && function_exists('getmypid')) {
            $currentPid = getmypid();
            if (is_int($currentPid) && $currentPid !== $this->semaphoreOwnerPid) {
                // pcntl_fork() 子进程退出时不得释放父进程持有的信号量名额
                $this->semaphoreAcquired = false;
                $this->semaphoreOwnerPid = null;
                return;
            }
        }

        // 先复位状态再调用 release()，避免极端异步信号重入导致二次释放（如 IncrSemaphore 多减一次）
        $this->semaphoreAcquired = false;
        $this->semaphoreOwnerPid = null;

        try {
            $this->semaphore->release();
            $this->safeLogDebug("[Semaphore] 信号量已释放!");
        } catch (\Throwable $e) {
            // 释放失败（含析构期对象顺序不确定触发的 \Error）不影响主流程及后续 parent::__destruct()
            $this->safeLogDebug("[Semaphore] 信号量释放失败!");
        }
    }

    /**
     * 析构期安全解除当前活跃的 AMQP 心跳定时器
     */
    private function disarmActiveHeartbeat(): void
    {
        if ($this->activeHeartbeat === null) {
            return;
        }

        $heartbeat = $this->activeHeartbeat;
        $this->activeHeartbeat = null;
        try {
            $heartbeat->disarm();
        } catch (\Throwable $e) {
            // 析构期忽略清理异常，确保后续释放信号量与关闭连接继续执行
        }
    }

    /**
     * 安全输出调试日志，析构期 Logger/STDOUT 不可用时不向外抛异常
     */
    private function safeLogDebug(string $message): void
    {
        if ($this->logger === null) {
            return;
        }

        try {
            $this->logger->logDebug($message);
        } catch (\Throwable $e) {
            // 忽略析构期日志输出异常
        }
    }

    /**
     * 心跳刷新信号量 TTL
     * 在 wait() 超时或正常返回后调用，防止长时间无消息时信号量过期
     * 心跳失败不影响主流程；若检测到名额已丢失且策略为 exit，则优雅停止消费等待重启重新抢占
     */
    private function heartbeatSemaphore(): void
    {
        if (!$this->holdsSemaphore()) {
            return;
        }

        try {
            $this->semaphore->heartbeat();
        } catch (\Exception $e) {
            // 心跳失败不影响主流程，继续执行
            return;
        }

        if ($this->semaphore->isSlotLost() && $this->semaphoreOnLost === Semaphore::ON_LOST_EXIT) {
            // 名额已丢失：不再持有有效名额，立即停止消费并置 forceStop，由进程管理器重启后重新抢占
            $this->semaphoreAcquired = false;
            $this->semaphoreOwnerPid = null;
            $this->forceStop = true;
            $this->safeStopConsuming();
            $this->logger->logDebug('[Semaphore] 检测到名额已丢失，已按 on_lost=exit 策略停止消费');
        }
    }

    /**
     * 处理挂起的信号
     *
     * @throws BadFunctionCallException 当 pcntl_signal_dispatch 函数不可用时抛出
     */
    private function dispatchSignals(): void
    {
        if (extension_loaded('pcntl') && (defined('AMQP_WITHOUT_SIGNALS') ? !AMQP_WITHOUT_SIGNALS : true))
        {
            if (!function_exists('pcntl_signal_dispatch'))
            {
                throw new BadFunctionCallException(
                    "Function 'pcntl_signal_dispatch' is referenced in the php.ini 'disable_functions' and can't be called."
                );
            }
            pcntl_signal_dispatch();
        }
    }
}

