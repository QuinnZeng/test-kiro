-- ============================================
-- DWD 层 DPT 下发工单明细宽表 DDL
-- 表名: dwd_operation_dpt_send_order_detail_si
-- ============================================

CREATE TABLE IF NOT EXISTS `fwh_bigdata`.`dwd_operation_dpt_send_order_detail_si` (
    -- ========== 明细主键信息 ==========
    `id`                    BIGINT          COMMENT '主键ID',
    `order_id`              BIGINT          COMMENT '订单ID (关联 dpt_send_order.id)',

    -- ========== 退化订单主表字段 ==========
    `order_no`              VARCHAR(64)     COMMENT '订单编号',
    `dpt_type`              INT             COMMENT 'DPT 类型: 0-Modbus, 1-AWS, 2-AWS-V2',
    `dpt_type_desc`         VARCHAR(32)     COMMENT 'DPT 类型描述',
    `dpt_version`           VARCHAR(32)     COMMENT 'DPT 版本',
    `per_version`           VARCHAR(32)     COMMENT 'PER 版本',
    `financier_tag`         VARCHAR(64)     COMMENT '金融标签',

    -- ========== 设备信息 ==========
    `gateway_id`            VARCHAR(64)     COMMENT '网关ID',
    `fhp_name`              VARCHAR(128)    COMMENT 'FHP 名称',
    `dpt_info_id`           BIGINT          COMMENT 'DPT 信息 ID',

    -- ========== 下发状态 ==========
    `send_status`           INT             COMMENT '下发状态: 0-下发中, 1-成功, 2-失败',
    `send_status_desc`      VARCHAR(32)     COMMENT '下发状态描述',

    -- ========== 失败原因 ==========
    `reason`                VARCHAR(512)    COMMENT '失败原因',

    -- ========== 时间字段 ==========
    `send_time`             DATETIME        COMMENT '下发时间',
    `create_time`           DATETIME        COMMENT '创建时间 (明细表)',
    `order_create_time`     DATETIME        COMMENT '订单创建时间 (主表)'
)
PRIMARY KEY (`id`)
DISTRIBUTED BY HASH(`id`) BUCKETS 8
PROPERTIES (
    "replication_num" = "3",
    "enable_persistent_index" = "true"
);

-- 创建索引
CREATE INDEX IF NOT EXISTS idx_order_id ON `fwh_bigdata`.`dwd_operation_dpt_send_order_detail_si` (`order_id`);
CREATE INDEX IF NOT EXISTS idx_gateway_id ON `fwh_bigdata`.`dwd_operation_dpt_send_order_detail_si` (`gateway_id`);
CREATE INDEX IF NOT EXISTS idx_send_status ON `fwh_bigdata`.`dwd_operation_dpt_send_order_detail_si` (`send_status`);
CREATE INDEX IF NOT EXISTS idx_create_time ON `fwh_bigdata`.`dwd_operation_dpt_send_order_detail_si` (`create_time`);
