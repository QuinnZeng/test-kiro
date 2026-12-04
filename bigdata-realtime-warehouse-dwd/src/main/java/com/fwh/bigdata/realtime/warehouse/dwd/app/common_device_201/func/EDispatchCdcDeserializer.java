package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.D201JoinEvent;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.util.Collector;

import java.io.IOException;
import java.util.*;

/**
 * 反序列化来自kafka的E调度日志CDC数据
 *
 * @author soren.huang
 */
public class EDispatchCdcDeserializer implements DeserializationSchema<D201JoinEvent> {

    private EnvConfig envConfig;

    public EDispatchCdcDeserializer() {

    }

    public EDispatchCdcDeserializer(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    private final Set<String> mayRepairGatewayIds = new HashSet<>(12000);

    @Override
    public void open(InitializationContext context) throws Exception {
        List<String> ids = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT gateway_id FROM dwd_201_repair_device_di", 3,
                rs -> rs.getString("gateway_id"));
        mayRepairGatewayIds.addAll(ids);
    }

    @Override
    public D201JoinEvent deserialize(byte[] message) throws IOException {
        return null;
    }

    @Override
    public void deserialize(byte[] message, Collector<D201JoinEvent> out) throws IOException {
        if (message == null) {
            return;
        }
        String json = new String(message);

        JSONObject jo = JSON.parseObject(json);
        String op = jo.getString("op");
        // 删除数据或快照数据，都直接过滤掉，只接受插入或更新的cdc增量数据
        if ("d".equals(op) || "r".equals(op)) {
            return;
        }
        JSONObject data = jo.getJSONObject("data");
        String gatewayId = data.getString("gateway_id");
        // 只需要待修复的设备的e调度数据
        if (!mayRepairGatewayIds.contains(gatewayId)) {
            return;
        }
        Map<String, String> map = new HashMap<>();
        map.put("gateway_id", gatewayId);
        map.put("id", data.getString("id"));
        map.put("day_time", data.getString("day_time"));
        map.put("show_work_mode", data.getString("show_work_mode"));
        map.put("flag", data.getString("flag"));
        map.put("update_time", data.getString("update_time"));
        D201JoinEvent event = D201JoinEvent.ofEDispatch(map);
        out.collect(event);
    }

    @Override
    public boolean isEndOfStream(D201JoinEvent d201JoinEvent) {
        return false;
    }

    @Override
    public TypeInformation<D201JoinEvent> getProducedType() {
        return TypeInformation.of(D201JoinEvent.class);
    }
}
