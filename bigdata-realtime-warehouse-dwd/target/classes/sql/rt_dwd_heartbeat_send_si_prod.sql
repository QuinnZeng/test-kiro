SET parallelism.default = 1;
SET execution.checkpointing.interval = '60 s';
SET execution.checkpointing.mode = EXACTLY_ONCE;
SET execution.checkpointing.storage = filesystem;
SET execution.checkpointing.dir = 's3://fwh-bigdata-prod/flink-checkpoints/dwd_heartbeat_10s_send/';
SET execution.checkpointing.min-pause = '30 s';
SET execution.checkpointing.timeout = '2 min';
SET execution.checkpointing.max-concurrent-checkpoints = 1;
SET execution.checkpointing.externalized-checkpoint-retention = RETAIN_ON_CANCELLATION;
SET execution.checkpointing.num-retained = 3;
SET table.local-time-zone = UTC;
-- regular join 会保存状态，需要设置合理的状态 TTL。
SET 'table.exec.state.ttl' = '1 h';

-- ============================================================
-- Heartbeat Source（用于产生10s心跳数据，推进kafka的水印）
-- ============================================================
CREATE TABLE heartbeat_10s_source (
    `utcTime` TIMESTAMP(3)
) WITH (
    'connector' = 'heartbeat',
    'cron' = '0/10 * * * * ?'
);

-- ============================================================
-- Kafka Sink（用于承接10s心跳数据）
-- ============================================================
CREATE TABLE heartbeat_10s_sink (
    `isHeartbeat` INT,
    `utcTime` STRING,
    `processTime` STRING,
    `ts` BIGINT
) WITH (
    'connector' = 'kafka',
    'topic' = 'heartbeat_10s',
    'properties.bootstrap.servers' = 'b-1.prod.bi5bef.c14.kafka.us-west-2.amazonaws.com:9098,b-2.prod.bi5bef.c14.kafka.us-west-2.amazonaws.com:9098,b-3.prod.bi5bef.c14.kafka.us-west-2.amazonaws.com:9098',
    'properties.aws.region' = 'us-west-2',
    'properties.group.id' = 'hour-electricity',
    'properties.security.protocol' = 'SASL_SSL',
    'properties.sasl.mechanism' = 'AWS_MSK_IAM',
    'properties.sasl.jaas.config' = 'software.amazon.msk.auth.iam.IAMLoginModule required;',
    'properties.sasl.client.callback.handler.class' = 'software.amazon.msk.auth.iam.IAMClientCallbackHandler',
    'properties.ssl.truststore.location' = '/etc/pki/java/cacerts',
    'properties.ssl.truststore.password' = 'changeit',
    'properties.admin.request.timeout.ms' = '120000',
    'properties.admin.metadata.max.age.ms' = '300000',
    'properties.metadata.max.age.ms' = '300000',
    'properties.retry.backoff.ms' = '2000',
    'properties.reconnect.backoff.max.ms' = '10000',
    'properties.connections.max.idle.ms' = '300000',
    'properties.enable.auto.commit' = 'false',
    'format' = 'json',
    'sink.delivery-guarantee' = 'at-least-once'
);

-- ============================================================
-- 将心跳数据写入kafka，由Kafka Source消费
-- ============================================================
INSERT INTO heartbeat_10s_sink
SELECT
    1 AS isHeartbeat,
    DATE_FORMAT(utcTime, 'yyyy-MM-dd''T''HH:mm:ss') AS utcTime,
    DATE_FORMAT(utcTime, 'yyyy-MM-dd HH:mm:ss') AS processTime,
    UNIX_TIMESTAMP(DATE_FORMAT(utcTime, 'yyyy-MM-dd HH:mm:ss')) AS ts
FROM heartbeat_10s_source;