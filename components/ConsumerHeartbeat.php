<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\components;

use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Exception\AMQPConnectionClosedException;
use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Exception\AMQPRuntimeException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use Throwable;

/**
 * 消费者长耗时回调期间的 AMQP 心跳保活器
 *
 * PHP 消费者在执行消息回调期间同步阻塞，无法回到 channel->wait() 读取/发送心跳帧。
 * 当连接协商的 heartbeat > 0 且运行在支持 pcntl 信号的 CLI 环境下，
 * 本类在单条消息处理期间（before_consume ~ after_consume）通过 SIGALRM + pcntl_async_signals
 * 按大于 heartbeat / 2 的安全间隔（timeout <= 2 时为 1s，否则为 floor(timeout / 2) + 1 秒）
 * 定时调用 $connection->checkHeartBeat() 维持连接活跃，
 * 处理结束后在 finally 中恢复原有信号处理器、异步信号开关与信号掩码。
 *
 * @package mikemadisonweb\rabbitmq\components
 */
final class ConsumerHeartbeat
{
    /** @var array<string, bool> 正在执行 checkHeartBeat() 的连接哈希集合，防止手动 check() 期间被 SIGALRM 重入 */
    private static $checkingConnections = [];

    /** @var AbstractConnection */
    private $connection;

    /** @var int 心跳发送间隔（秒） */
    private $interval;

    /** @var int 启动前的 SIGALRM 处理器（SIG_DFL 或 SIG_IGN） */
    private $previousHandler;

    /** @var bool 启动前的 pcntl_async_signals 状态 */
    private $previousAsync;

    /** @var int[] 本次临时屏蔽的终止/重启信号，stop() 时在关闭 async 后解除屏蔽 */
    private $deferredSignals;

    /** @var array<int, callable> 非异步模式下临时替换为 deferSignal() 的终止/重启信号原处理器 */
    private $savedDeferredHandlers = [];

    /** @var array<int, bool> start() 前已进入 PHP 内部队列并在回调期间被 deferSignal() 拦截的信号 */
    private $caughtDeferredSignals = [];

    /** @var Throwable|null tick() 期间捕获的连接传输异常 */
    private $failure;

    /** @var bool 是否已停止（保证 stop() 幂等） */
    private $stopped = false;

    /**
     * @param AbstractConnection $connection
     * @param int $interval
     * @param int $previousHandler
     * @param bool $previousAsync
     * @param int[] $deferredSignals
     */
    private function __construct(
        AbstractConnection $connection,
        int $interval,
        int $previousHandler,
        bool $previousAsync,
        array $deferredSignals
    ) {
        $this->connection = $connection;
        $this->interval = $interval;
        $this->previousHandler = $previousHandler;
        $this->previousAsync = $previousAsync;
        $this->deferredSignals = $deferredSignals;
    }

    /**
     * 启动单条消息处理期间的心跳保活
     *
     * 不满足条件时返回 null（不抛异常，静默降级）：
     * - 连接未开启心跳（negotiated heartbeat <= 0）
     * - 非 CLI 环境或显式禁用了信号（AMQP_WITHOUT_SIGNALS）
     * - 缺少必需的 pcntl 函数
     * - 业务已自行注册 SIGALRM 处理器、屏蔽了 SIGALRM、或已有活跃的 pcntl_alarm()
     *
     * @param AbstractConnection $connection
     * @return self|null
     */
    public static function start(AbstractConnection $connection): ?self
    {
        $timeout = (int)$connection->getHeartbeat();
        if (
            $timeout <= 0
            || PHP_SAPI !== 'cli'
            || (defined('AMQP_WITHOUT_SIGNALS') && AMQP_WITHOUT_SIGNALS)
            || !function_exists('pcntl_alarm')
            || !function_exists('pcntl_async_signals')
            || !function_exists('pcntl_signal')
            || !function_exists('pcntl_signal_get_handler')
            || !function_exists('pcntl_sigprocmask')
        ) {
            return null;
        }

        // SIGALRM 和 alarm 定时器是进程级共享资源：若业务已注册自定义处理器，不抢占
        $previousHandler = pcntl_signal_get_handler(SIGALRM);
        if (!in_array($previousHandler, [SIG_DFL, SIG_IGN], true)) {
            return null;
        }

        $previousAsync = pcntl_async_signals();
        $signalsToBlock = [SIGALRM];
        if (!$previousAsync) {
            // Consumer 默认通过 consume() 循环中的 pcntl_signal_dispatch() 延迟处理 SIGTERM/SIGINT/SIGHUP；
            // 临时开启 pcntl_async_signals(true) 期间屏蔽这些信号，避免 stopDaemon()/restartDaemon()
            // 在回调中途重入、提前释放信号量或重建连接破坏当前消息的 ACK。
            // 信号不会被丢弃，只会在内核排队，stop() 关闭 async 后解除屏蔽，交由下一次 dispatchSignals() 优雅处理。
            $signalsToBlock = array_merge($signalsToBlock, [SIGTERM, SIGINT, SIGHUP]);
        }

        if (!pcntl_sigprocmask(SIG_BLOCK, $signalsToBlock, $previouslyBlocked)) {
            return null;
        }
        if (!is_array($previouslyBlocked)) {
            $previouslyBlocked = [];
        }

        $deferredSignals = $previousAsync
            ? []
            : array_values(array_diff([SIGTERM, SIGINT, SIGHUP], $previouslyBlocked));

        // 业务自身屏蔽了 SIGALRM 时不强行解除
        if (in_array(SIGALRM, $previouslyBlocked, true)) {
            if ($deferredSignals !== []) {
                pcntl_sigprocmask(SIG_UNBLOCK, $deferredSignals);
            }
            return null;
        }

        $started = false;
        $alrmInstalled = false;
        $sender = null;
        try {
            $remaining = pcntl_alarm(0);
            if ($remaining > 0) {
                // 业务已有活跃的 alarm 定时器，原样恢复并放弃接管
                pcntl_alarm($remaining);
                return null;
            }

            $sender = new self(
                $connection,
                self::calculateInterval($timeout),
                $previousHandler,
                $previousAsync,
                $deferredSignals
            );
            if (!pcntl_signal(SIGALRM, [$sender, 'tick'])) {
                return null;
            }
            $alrmInstalled = true;

            if (!$previousAsync) {
                // pcntl_sigprocmask(SIG_BLOCK) 只拦截后续到达内核的新信号；
                // 若 SIGTERM/SIGINT/SIGHUP 在 start() 之前已进入 PHP 内部信号队列，
                // 开启 pcntl_async_signals(true) 后首个 SIGALRM 触发时会顺带派发它们导致中途重入。
                // 此处临时接管已注册的自定义处理器，将其延迟到 stop() 恢复 async=false 后再放回队列。
                foreach ([SIGTERM, SIGINT, SIGHUP] as $signo) {
                    $handler = pcntl_signal_get_handler($signo);
                    if (!in_array($handler, [SIG_DFL, SIG_IGN], true) && is_callable($handler)) {
                        if (pcntl_signal($signo, [$sender, 'deferSignal'])) {
                            $sender->savedDeferredHandlers[$signo] = $handler;
                        }
                    }
                }
            }

            pcntl_async_signals(true);
            pcntl_alarm($sender->interval);
            $started = true;

            return $sender;
        } finally {
            if ($started) {
                pcntl_sigprocmask(SIG_UNBLOCK, [SIGALRM]);
            } else {
                if ($alrmInstalled && $sender !== null && pcntl_signal_get_handler(SIGALRM) === [$sender, 'tick']) {
                    pcntl_signal(SIGALRM, $previousHandler);
                }
                if ($sender !== null) {
                    foreach ($sender->savedDeferredHandlers as $signo => $handler) {
                        if (pcntl_signal_get_handler($signo) === [$sender, 'deferSignal']) {
                            pcntl_signal($signo, $handler);
                        }
                    }
                }
                pcntl_sigprocmask(SIG_UNBLOCK, array_merge([SIGALRM], $deferredSignals));
            }
        }
    }

    /**
     * 安全检查并在需要时发送一次 AMQP 心跳帧（供业务层手动保活或内部 tick 复用）
     *
     * 仅在连接已建立且当前未处于写入/心跳检查状态时调用 checkHeartBeat()；
     * php-amqplib 内部自带 heartbeat / 2 节流，未到周期不会真正发包，可放心高频调用。
     * 将心跳写入超时（AMQPTimeoutException）以及底层写入运行时/套接字异常统一包装为 AMQPIOException，
     * 避免被 Consumer::waitForMessage() 误判为 idle_timeout 或漏掉连接重建。
     *
     * @param AbstractConnection|null $connection
     * @throws Throwable
     */
    public static function check(?AbstractConnection $connection): void
    {
        if ($connection === null || !$connection->isConnected() || $connection->isWriting()) {
            return;
        }

        $connectionKey = spl_object_hash($connection);
        if (isset(self::$checkingConnections[$connectionKey])) {
            return;
        }

        self::$checkingConnections[$connectionKey] = true;
        try {
            $connection->checkHeartBeat();
        } catch (AMQPTimeoutException $e) {
            // 心跳写入超时属于连接 I/O 异常；转换为 AMQPIOException 避免被 Consumer::waitForMessage() 误判为 idle_timeout
            throw new AMQPIOException('Heartbeat write timed out: ' . $e->getMessage(), (int)$e->getCode(), $e);
        } catch (AMQPConnectionClosedException | AMQPIOException $e) {
            throw $e;
        } catch (AMQPRuntimeException $e) {
            // StreamIO::write() 可能抛 AMQPRuntimeException、SocketIO::write() 可能抛 AMQPSocketException；
            // 统一包装为 AMQPIOException，确保 Consumer::waitForMessage() 触发连接重建而非进程崩溃
            throw new AMQPIOException('Heartbeat transport error: ' . $e->getMessage(), (int)$e->getCode(), $e);
        } finally {
            unset(self::$checkingConnections[$connectionKey]);
        }
    }

    /**
     * 从消费消息中提取所属连接并安全发送心跳（适用于 ConsumerInterface::execute() 内部一行调用）
     *
     * @param AMQPMessage $msg
     * @throws Throwable
     */
    public static function checkForMessage(AMQPMessage $msg): void
    {
        $channel = $msg->getChannel();
        if ($channel === null && isset($msg->delivery_info['channel'])) {
            $channel = $msg->delivery_info['channel'];
        }
        $connection = (is_object($channel) && method_exists($channel, 'getConnection'))
            ? $channel->getConnection()
            : null;

        self::check($connection instanceof AbstractConnection ? $connection : null);
    }

    /**
     * 在自动心跳保活保护下执行长耗时回调（适用于 Consumer 之外的独立 CLI 任务）
     *
     * 自动完成 start() -> 执行回调 -> finally 中 stop() -> throwIfFailed()，并透传回调返回值。
     *
     * @param AbstractConnection $connection
     * @param callable $callback
     * @return mixed
     * @throws Throwable
     */
    public static function keepAlive(AbstractConnection $connection, callable $callback)
    {
        $heartbeat = self::start($connection);
        try {
            $result = $callback();
        } finally {
            if ($heartbeat !== null) {
                $heartbeat->stop();
            }
        }

        if ($heartbeat !== null) {
            $heartbeat->throwIfFailed();
        }

        return $result;
    }

    /**
     * 计算 SIGALRM 定时器的触发间隔（秒）
     *
     * AbstractIO::check_heartbeat() 仅在 ($now - $last_write) > ($heartbeat / 2) 时才真正发帧。
     * 若偶数 heartbeat（如 4s/30s/60s）直接用 heartbeat / 2 作为闹钟间隔，由于 write 耗时与时钟抖动，
     * 下一次触发时常出现 29.99x < 30.0 而被跳过，导致实际发帧间隔翻倍到接近 1 * heartbeat。
     * 因此对 >= 3s 的心跳使用 floor(timeout / 2) + 1（如 60s -> 31s、30s -> 16s、4s -> 3s），
     * 确保每次唤醒都稳定越过 heartbeat / 2 且远小于 1 * heartbeat。
     *
     * @param int $timeout 协商后的 heartbeat（秒）
     * @return int
     */
    public static function calculateInterval(int $timeout): int
    {
        if ($timeout <= 2) {
            return 1;
        }

        return (int)floor($timeout / 2) + 1;
    }

    /**
     * 获取当前实例的定时器间隔（秒）
     *
     * @return int
     */
    public function getInterval(): int
    {
        return $this->interval;
    }

    /**
     * 暂存 start() 前已进入 PHP 内部队列的终止/重启信号，避免在回调中途重入
     *
     * @internal
     * @param int $signo
     */
    public function deferSignal(int $signo): void
    {
        $this->caughtDeferredSignals[$signo] = true;
    }

    /**
     * SIGALRM 信号回调：检查并发送心跳帧
     *
     * @internal
     */
    public function tick(): void
    {
        if ($this->stopped) {
            return;
        }

        try {
            self::check($this->connection);
        } catch (Throwable $e) {
            // 不在信号处理器内中断业务回调；暂存异常，交由 Consumer 主流程在 ACK 前统一恢复/重连
            $this->failure = $e;
            return;
        }

        pcntl_alarm($this->interval);
    }

    /**
     * 返回 tick() 期间捕获的异常（无异常时返回 null）
     *
     * @return Throwable|null
     */
    public function getFailure(): ?Throwable
    {
        return $this->failure;
    }

    /**
     * 若心跳期间发生连接异常则抛出，触发 Consumer 重连/恢复路径
     *
     * @throws Throwable
     */
    public function throwIfFailed(): void
    {
        if ($this->failure !== null) {
            throw $this->failure;
        }
    }

    /**
     * 析构兜底：若回调内直接 exit() 跳过 finally，则解除残留的 SIGALRM 定时器
     */
    public function __destruct()
    {
        $this->disarm();
    }

    /**
     * 仅停止 SIGALRM 心跳定时器并禁止后续 tick()（不重发/不解封延迟的终止信号）
     *
     * 用于进程析构阶段（如业务回调内直接调用 exit() 跳过 finally）的兜底清理：
     * 防止析构期间执行 Redis 信号量释放等 I/O 时被残留的 SIGALRM 异步中断，
     * 同时避免在进程已退出阶段向自身重发/解封 SIGTERM/SIGINT/SIGHUP 触发重连或立即强杀。
     */
    public function disarm(): void
    {
        if ($this->stopped) {
            return;
        }
        $this->stopped = true;
        $this->caughtDeferredSignals = [];

        if (
            function_exists('pcntl_signal_get_handler')
            && function_exists('pcntl_signal')
            && function_exists('pcntl_alarm')
            && pcntl_signal_get_handler(SIGALRM) === [$this, 'tick']
        ) {
            // 先忽略再清闹钟最后还原，丢弃回调期间可能滞留的 SIGALRM
            pcntl_signal(SIGALRM, SIG_IGN);
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, $this->previousHandler);
        }

        if (function_exists('pcntl_async_signals')) {
            pcntl_async_signals($this->previousAsync);
        }
    }

    /**
     * 停止心跳定时器并还原进程信号状态（幂等）
     */
    public function stop(): void
    {
        if ($this->stopped) {
            return;
        }
        $this->stopped = true;

        if (pcntl_signal_get_handler(SIGALRM) === [$this, 'tick']) {
            // 先忽略再清闹钟最后还原，丢弃回调期间可能滞留的 SIGALRM
            pcntl_signal(SIGALRM, SIG_IGN);
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, $this->previousHandler);
        }

        // 先恢复原有的 async 开关并还原临时接管的信号处理器，
        // 若回调期间拦截到 start() 前已在 PHP 队列中排队的终止/重启信号，
        // 在仍处于 SIG_BLOCK 状态时用 posix_kill() 重新挂回内核（与期间可能新到达的同类信号自动合并），
        // 再解除屏蔽，确保所有排队信号回到原有的延迟派发（dispatchSignals）流程且不会丢弃或重复触发。
        pcntl_async_signals($this->previousAsync);

        foreach ($this->savedDeferredHandlers as $signo => $originalHandler) {
            if (pcntl_signal_get_handler($signo) === [$this, 'deferSignal']) {
                pcntl_signal($signo, $originalHandler);
            }
        }

        $caught = array_keys($this->caughtDeferredSignals);
        $this->caughtDeferredSignals = [];
        $canRequeue = $caught !== [] && function_exists('posix_kill') && function_exists('posix_getpid');

        if ($canRequeue) {
            $pid = posix_getpid();
            foreach ($caught as $signo) {
                posix_kill($pid, $signo);
            }
        }

        if ($this->deferredSignals !== []) {
            pcntl_sigprocmask(SIG_UNBLOCK, $this->deferredSignals);
        }

        if ($caught !== [] && !$canRequeue) {
            // 极端环境无 ext-posix 时兜底直接触发原处理器，确保终止/重启信号不丢失
            foreach ($caught as $signo) {
                if (isset($this->savedDeferredHandlers[$signo]) && is_callable($this->savedDeferredHandlers[$signo])) {
                    $handler = $this->savedDeferredHandlers[$signo];
                    $handler($signo);
                }
            }
        }
    }
}
