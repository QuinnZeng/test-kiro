SET parallelism.default = 2;
SET execution.checkpointing.interval = '60 s';
SET execution.checkpointing.mode = EXACTLY_ONCE;
SET execution.checkpointing.storage = filesystem;
SET execution.checkpointing.dir = 's3://fwh-bigdata-prod/flink-checkpoints/dwd_device_hour_electric_si/';
SET execution.checkpointing.min-pause = '30 s';
SET execution.checkpointing.timeout = '2 min';
SET execution.checkpointing.max-concurrent-checkpoints = 1;
SET execution.checkpointing.externalized-checkpoint-retention = RETAIN_ON_CANCELLATION;
SET execution.checkpointing.num-retained = 3;
SET table.local-time-zone = UTC;
-- regular join 会保存状态，需要设置合理的状态 TTL。
SET 'table.exec.state.ttl' = '3 h';

-- ============================================================
-- Kafka Source
-- ============================================================
CREATE TABLE ods_hes_kafka_flat_data_201_fix_si (
    `gatewayId` STRING,
    `deviceTime` STRING,
    `kwhLoad` DECIMAL(12,4),
    `kwhSun` DECIMAL(12,4),
    `mode` INT,
    `utcTime` STRING,
    `isHeartbeat` INT,
    `gateway_id` AS COALESCE(`gatewayId`, '__heartbeat__'),
    `device_time` AS COALESCE(`deviceTime`, '1970-01-01 09:00:00'),
    `is_heartbeat` AS COALESCE(`isHeartbeat`, 0),
    `utc_time_ts` AS TO_TIMESTAMP(
        `utcTime`,
        'yyyy-MM-dd''T''HH:mm:ss'
    ),
    WATERMARK FOR `utc_time_ts` AS `utc_time_ts` - INTERVAL '20' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'bigdata_protocol_201_flat;heartbeat_10s',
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
    'scan.startup.mode' = 'latest-offset',
    'scan.watermark.idle-timeout'='30s',
    'format' = 'json'
);

-- ============================================================
-- StarRocks Sink
-- ============================================================
CREATE TABLE `dwd_device_hour_electric_si` (
    `gateway_id` STRING,
    `dt` STRING,
    `device_time` STRING,
    `time_range` STRING,
    `mode` INT,
    `max_kwh_load` DECIMAL(18, 6),
    `prev_kwh_load` DECIMAL(18, 6),
    `max_kwh_sun` DECIMAL(18, 6),
    `prev_kwh_sun` DECIMAL(18, 6),
    `kwh_load` DECIMAL(18, 6),
    `kwh_sun` DECIMAL(18, 6),
    PRIMARY KEY (
        `gateway_id`,
        `dt`,
        `device_time`
    ) NOT ENFORCED
) WITH (
    'connector' = 'starrocks',
    'jdbc-url' = 'jdbc:mysql://starrock.hes-prod.com:9030/fwh_bigdata?useSSL=false&useUnicode=true&characterEncoding=UTF-8',
    'load-url' = 'starrock.hes-prod.com:8030',
    'database-name' = 'fwh_bigdata',
    'table-name' = 'dwd_device_hour_electric_si',
    'username' = 'bigdata',
    'password' = 'BCD7E7609E7212FF736639763D93E1BB',
    'sink.parallelism' = '1',
    'sink.semantic' = 'at-least-once',
    'sink.buffer-flush.interval-ms' = '5000'
);


-- ============================================================
-- deviceTime 转换
--
-- 00:00:00 ～ 00:09:59：
--     调整为前一天 23:59:59
-- 其他时间：
--     保持不变
-- ============================================================
CREATE TEMPORARY VIEW device_time_normalized AS
SELECT
    `gateway_id`,
    `kwhLoad`,
    `kwhSun`,
    `mode`,
    `utc_time_ts`,
    CASE
        WHEN DATE_FORMAT(
            TO_TIMESTAMP(`device_time`, 'yyyy-MM-dd HH:mm:ss'),
            'HH:mm:ss'
        ) BETWEEN '00:00:00' AND '00:09:59'
        THEN
            TIMESTAMPADD(
                SECOND,
                -1,
                CAST(
                    DATE_FORMAT(
                        TO_TIMESTAMP(
                            `device_time`,
                            'yyyy-MM-dd HH:mm:ss'
                        ),
                        'yyyy-MM-dd'
                    ) || ' 00:00:00'
                    AS TIMESTAMP(3)
                )
            )
        ELSE
            TO_TIMESTAMP(
                `device_time`,
                'yyyy-MM-dd HH:mm:ss'
            )
    END AS `device_time_mode`,
    `is_heartbeat`
FROM ods_hes_kafka_flat_data_201_fix_si
WHERE
    `gateway_id` IS NOT NULL
    AND `device_time` IS NOT NULL
    AND `utc_time_ts` IS NOT NULL;


-- ============================================================
-- 拆分 device_date、device_time_part，并计算 time_range
--
-- time_range 可以统一通过：
--     device_time_mode 减 1 秒，再截取小时
--
-- 示例：
-- 01:00:00 - 1 秒 = 00:59:59 => 00:00:00
-- 01:00:01 - 1 秒 = 01:00:00 => 01:00:00
-- 02:00:00 - 1 秒 = 01:59:59 => 01:00:00
--
-- 00:00～00:09 已经被转换为前一天 23:59:59，
-- 所以自然归属前一天 23:00:00。
-- ============================================================
CREATE TEMPORARY VIEW device_time_dimension AS
SELECT
    `gateway_id`,
    `kwhLoad`,
    `kwhSun`,
    `mode`,
    `utc_time_ts`,
    `device_time_mode`,

    DATE_FORMAT(
        `device_time_mode`,
        'yyyy-MM-dd'
    ) AS `device_date`,

    DATE_FORMAT(
        `device_time_mode`,
        'HH:mm:ss'
    ) AS `device_time_part`,

    DATE_FORMAT(
        TIMESTAMPADD(
            SECOND,
            -1,
            `device_time_mode`
        ),
        'HH:00:00'
    ) AS `time_range`,

    -- 用于关联上一设备小时，避免使用字符串计算。
    CAST(
        DATE_FORMAT(
            TIMESTAMPADD(
                SECOND,
                -1,
                `device_time_mode`
            ),
            'yyyy-MM-dd HH:00:00'
        )
        AS TIMESTAMP(3)
    ) AS `device_hour_ts`,

    `is_heartbeat`

FROM device_time_normalized;


-- ============================================================
-- 按 utc_time_ts 创建 1 小时滚动窗口
--
-- 窗口关闭后输出每个设备小时的最大累计值。
-- ============================================================
CREATE TEMPORARY VIEW hour_window_agg AS
SELECT
    `gateway_id`,
    `device_date`,
    `time_range`,
    `device_hour_ts`,
    MAX(`mode`) AS `max_mode`,
    MAX(`kwhLoad`) AS `max_kwh_load`,
    MAX(`kwhSun`) AS `max_kwh_sun`,
    `window_start`,
    `window_end`,
    `window_time`
FROM TABLE(
    TUMBLE(
        TABLE device_time_dimension,
        DESCRIPTOR(`utc_time_ts`),
        INTERVAL '1' HOUR,
        INTERVAL '30' SECOND
    )
)
WHERE
    `is_heartbeat` = 0
GROUP BY
    `gateway_id`,
    `device_date`,
    `time_range`,
    `device_hour_ts`,
    `window_start`,
    `window_end`,
    `window_time`;


-- ============================================================
-- 取每个设备小时的上一小时累计值，并计算出差值，写入 StarRocks
--
-- pre.device_hour_ts = cur.device_hour_ts - 1 小时
-- ============================================================
INSERT INTO dwd_device_hour_electric_si
SELECT
    cur.`gateway_id`,
    cur.`device_date` AS `dt`,
    CONCAT(
        cur.`device_date`,
        ' ',
        cur.`time_range`
    ) AS `device_time`,
    cur.`time_range`,
    cur.`max_mode` AS `mode`,
    cur.`max_kwh_load`,
    CASE
        WHEN cur.`time_range` = '00:00:00'
            THEN CAST(NULL AS DECIMAL(12, 4))
        ELSE pre.`max_kwh_load`
    END AS `prev_kwh_load`,
    cur.`max_kwh_sun`,
    CASE
        WHEN cur.`time_range` = '00:00:00'
            THEN CAST(NULL AS DECIMAL(12, 4))
        ELSE pre.`max_kwh_sun`
    END AS `prev_kwh_sun`,
    CAST(
        CASE
            WHEN cur.`time_range` = '00:00:00'
                THEN cur.`max_kwh_load`
            ELSE cur.`max_kwh_load` - pre.`max_kwh_load`
        END
        AS DECIMAL(13, 4)
    ) AS `kwh_load`,
    CAST(
        CASE
            WHEN cur.`time_range` = '00:00:00'
                THEN cur.`max_kwh_sun`
            ELSE cur.`max_kwh_sun` - pre.`max_kwh_sun`
        END
        AS DECIMAL(13, 4)
    ) AS `kwh_sun`
FROM hour_window_agg AS cur
LEFT JOIN hour_window_agg AS pre
ON cur.`gateway_id` = pre.`gateway_id`
AND pre.`device_hour_ts` =
    TIMESTAMPADD(
        HOUR,
        -1,
        cur.`device_hour_ts`
    );