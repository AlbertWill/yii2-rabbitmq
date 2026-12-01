<?php declare(strict_types=1);

namespace mikemadisonweb\rabbitmq\tests\models;

use mikemadisonweb\rabbitmq\components\Producer;
use mikemadisonweb\rabbitmq\Configuration;
use mikemadisonweb\rabbitmq\migrations\M201026132305RabbitPublishError;
use mikemadisonweb\rabbitmq\models\RabbitPublishError;
use mikemadisonweb\rabbitmq\tests\TestCase;

/**
 * 发送失败落库与补发
 *
 * 数据库用 sqlite 内存库、缓存用内存缓存，不依赖外部服务
 */
class RabbitPublishErrorTest extends TestCase
{
    const PRODUCER = 'test_producer';

    protected function setUp(): void
    {
        parent::setUp();
        $this->loadExtension([
            'components' => [
                'db' => ['class' => \yii\db\Connection::class, 'dsn' => 'sqlite::memory:'],
                'cache' => ['class' => \yii\caching\ArrayCache::class],
                'rabbitmq' => [
                    'class' => Configuration::class,
                    'connections' => [
                        ['host' => 'unreal'],
                    ],
                    'producers' => [
                        ['name' => self::PRODUCER],
                    ],
                ],
            ],
        ]);
        // 建表：直接执行扩展自带的迁移
        ob_start();
        (new M201026132305RabbitPublishError(['db' => \Yii::$app->db]))->safeUp();
        ob_end_clean();
    }

    /**
     * 写入一条发送失败的消息
     */
    private function seed(array $attributes = []): RabbitPublishError
    {
        $model = new RabbitPublishError();
        $model->producerName = self::PRODUCER;
        $model->exchangeName = 'test_exchange';
        $model->msgBody = '{"counter":1}';
        $model->errorMsg = 'broker down';
        foreach ($attributes as $name => $value) {
            $model->$name = $value;
        }
        $model->saveItem();

        return RabbitPublishError::findOne($model->id);
    }

    /**
     * 把指定名称的 producer 替换成一个 mock
     */
    private function useProducerMock(Producer $producer): void
    {
        \Yii::$container->set(sprintf(Configuration::PRODUCER_SERVICE_NAME, self::PRODUCER), $producer);
    }

    public function testMigrationDownDropsTable()
    {
        $schema = \Yii::$app->db->schema;
        $this->assertNotNull($schema->getTableSchema('rabbit_publish_error'));

        ob_start();
        (new M201026132305RabbitPublishError(['db' => \Yii::$app->db]))->safeDown();
        ob_end_clean();
        $schema->refresh();

        $this->assertNull($schema->getTableSchema('rabbit_publish_error'));
    }

    public function testSaveItemStoresMessageAndOptions()
    {
        $model = $this->seed([
            'routingKey' => 'orders',
            'additionalProperties' => ['priority' => 5],
            'headers' => ['trace_id' => 'abc'],
        ]);

        $this->assertGreaterThan(0, $model->id);
        $this->assertSame('{"counter":1}', $model->message);
        $this->assertSame('broker down', $model->error);
        $this->assertSame(1, $model->counter);
        $this->assertNotNull($model->created_at, 'TimestampBehavior 应写入 created_at');
        $this->assertSame([
            'exchangeName' => 'test_exchange',
            'producerName' => self::PRODUCER,
            'routingKey' => 'orders',
            'additionalProperties' => ['priority' => 5],
            'headers' => ['trace_id' => 'abc'],
        ], json_decode($model->options, true), '补发所需的信息都要存下来');
    }

    /**
     * @dataProvider checkMissingFields
     * @param string $field
     */
    public function testSaveItemRequiresMandatoryFields(string $field)
    {
        $model = new RabbitPublishError();
        $model->producerName = self::PRODUCER;
        $model->exchangeName = 'test_exchange';
        $model->msgBody = 'body';
        $model->errorMsg = 'error';
        $model->$field = null;

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage("Field {$field} is required!");
        $model->saveItem();
    }

    public function checkMissingFields(): array
    {
        return [
            ['producerName'],
            ['msgBody'],
            ['exchangeName'],
            ['errorMsg'],
        ];
    }

    public function testRePublishSendsMessageAndDeletesRow()
    {
        $model = $this->seed(['routingKey' => 'orders', 'additionalProperties' => ['priority' => 5]]);
        $producer = $this->createMock(Producer::class);
        $producer->expects($this->once())
            ->method('publish')
            ->with('{"counter":1}', 'test_exchange', 'orders', ['priority' => 5], null);
        $this->useProducerMock($producer);

        (new RabbitPublishError())->rePublish();

        $this->assertNull(RabbitPublishError::findOne($model->id), '补发成功的记录应当删除');
        $this->assertFalse(\Yii::$app->cache->exists('rabbit_publish_error'), '补发结束后应当释放锁');
    }

    public function testRePublishKeepsRowAndCountsFailedAttempt()
    {
        $model = $this->seed();
        $producer = $this->createMock(Producer::class);
        $producer->expects($this->once())
            ->method('publish')
            ->willThrowException(new \RuntimeException('broker still down'));
        $this->useProducerMock($producer);

        (new RabbitPublishError())->rePublish();

        $row = RabbitPublishError::findOne($model->id);
        $this->assertNotNull($row, '补发失败的记录应当保留');
        $this->assertSame(2, $row->counter);
        $this->assertSame('broker still down', $row->error);
        $this->assertFalse(\Yii::$app->cache->exists('rabbit_publish_error'), '补发结束后应当释放锁');
    }

    public function testRePublishSkipsWhileAnotherRunIsInProgress()
    {
        $this->seed();
        $producer = $this->createMock(Producer::class);
        $producer->expects($this->never())
            ->method('publish');
        $this->useProducerMock($producer);
        \Yii::$app->cache->set('rabbit_publish_error', true);

        (new RabbitPublishError())->rePublish();

        $this->assertTrue(\Yii::$app->cache->exists('rabbit_publish_error'), '锁属于正在执行的那次补发，不应被别人删掉');
        $this->assertSame(1, (int) RabbitPublishError::find()->count());
    }

    public function testRePublishContinuesWithRemainingRowsAfterOneFails()
    {
        $failing = $this->seed(['producerName' => 'no_such_producer']);
        $ok = $this->seed();
        $producer = $this->createMock(Producer::class);
        $producer->expects($this->once())
            ->method('publish');
        $this->useProducerMock($producer);

        (new RabbitPublishError())->rePublish();

        $this->assertNotNull(RabbitPublishError::findOne($failing->id), 'producer 已不存在：记录保留');
        $this->assertNull(RabbitPublishError::findOne($ok->id), '后面的记录不受影响，照常补发');
    }
}
