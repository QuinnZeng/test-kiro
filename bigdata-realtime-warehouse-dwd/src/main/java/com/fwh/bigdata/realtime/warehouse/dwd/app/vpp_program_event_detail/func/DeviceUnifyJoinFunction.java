package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_event_detail.func;

import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 【DWD 层】program_device_unify 流式 LEFT JOIN —— 为事件补充设备注册信息
 *
 * <h3>在数据流中的位置</h3>
 * 位于 DwdVppProgramEventDetailJob 和 DwdVppStormInEventDetailJob 数据流中，
 * 在异步维表关联之后。通过 Flink 的 KeyedCoProcessFunction 实现两条流的实时 JOIN。
 *
 * <h3>为什么用流式 JOIN 而不是维表查询？</h3>
 * program_device_unify 是通过 CDC 实时同步的数据，设备的注册状态（state）、
 * 安装地址（apply_address）等字段会随时变化。流式 JOIN 可以保证使用最新的 CDC 数据。
 *
 * <h3>JOIN 语义</h3>
 * <ul>
 *   <li>LEFT JOIN：左侧（主流事件数据）一定输出，右侧（device_unify）可能为空</li>
 *   <li>key = program_unify_id + ":" + gateway_id</li>
 *   <li>右侧使用 ValueState 只保留最新一条数据（CDC update 会覆盖旧值）</li>
 * </ul>
 *
 * @author fwh
 */
public class DeviceUnifyJoinFunction
        extends KeyedCoProcessFunction<String, JSONObject, JSONObject, JSONObject> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DeviceUnifyJoinFunction.class);

    /** 缓存最新的 device_unify 数据 */
    private transient ValueState<JSONObject> deviceUnifyState;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        deviceUnifyState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("device-unify", TypeInformation.of(JSONObject.class)));
    }

    /** 左侧：主流数据到达，关联 device_unify 状态 */
    @Override
    public void processElement1(JSONObject event, Context ctx, Collector<JSONObject> out) throws Exception {
        // DELETE 消息直接透传，不做 JOIN
        if ("DELETE".equals(event.getString("_op"))) {
            out.collect(event);
            return;
        }

        JSONObject result = new JSONObject(event);
        JSONObject dim = deviceUnifyState.value();

        if (dim != null) {
            LOG.info("DeviceUnify JOIN 命中, key: {}, state: {}, gateway_id: {}",
                    ctx.getCurrentKey(), dim.getString("state"), dim.getString("gateway_id"));
            result.put("state", dim.getString("state"));
            result.put("state_code", dim.getString("state_code"));
            result.put("device_id", dim.getString("device_id"));
            result.put("apply_address", dim.getString("apply_address"));
            result.put("install_name", dim.getString("install_name"));
            result.put("install_id", dim.getString("install_id"));
            result.put("to_c_program_id", dim.getLong("to_c_program_id"));
            result.put("to_c_program_name", dim.getString("to_c_program_name"));
            result.put("enroll_commit_time", dim.get("enroll_commit_time"));
            result.put("enroll_approved_time", dim.get("enroll_approved_time"));
            result.put("un_enroll_commit_time", dim.get("un_enroll_commit_time"));
            result.put("un_enroll_completed_time", dim.get("un_enroll_completed_time"));
            result.put("rejected_time", dim.get("rejected_time"));
            result.put("re_submit_time", dim.get("re_submit_time"));
            result.put("program_attending_status", dim.get("program_attending_status"));
        } else {
            LOG.info("DeviceUnify JOIN 未命中, key: {}", ctx.getCurrentKey());
        }
        out.collect(result);
    }

    /** 右侧：device_unify CDC 数据到达，更新状态 */
    @Override
    public void processElement2(JSONObject deviceUnify, Context ctx, Collector<JSONObject> out) throws Exception {
        LOG.info("DeviceUnify 状态更新, key: {}, id: {}", ctx.getCurrentKey(), deviceUnify.getLong("id"));
        deviceUnifyState.update(deviceUnify);
    }
}
