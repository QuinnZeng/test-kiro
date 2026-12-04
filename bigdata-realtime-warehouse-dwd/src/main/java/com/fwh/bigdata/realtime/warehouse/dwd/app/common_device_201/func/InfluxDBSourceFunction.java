package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.InfluxDBClientOptions;
import com.influxdb.query.FluxRecord;
import com.influxdb.query.FluxTable;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * 查询InfluxDB的source方法，注意url要以https://开头
 */
public class InfluxDBSourceFunction extends RichParallelSourceFunction<String> {

    private final String url;
    private final String token;
    private final String org;
    private final String bucket;
    private final String fluxQuery;
    private transient InfluxDBClient influxDBClient;


    public InfluxDBSourceFunction(String url, String token, String org, String bucket, String fluxQuery) {
        this.url = url;
        this.token = token;
        this.org = org;
        this.bucket = bucket;
        this.fluxQuery = fluxQuery;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        influxDBClient = initInfluxDBClient(Boolean.TRUE, url, token, org, bucket);
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
//        Instant startTime = DateUtils.parseInstant("2026-01-01 00:00:00", defaultFormat);
//        Instant stopTime = DateUtils.parseInstant("2026-07-28 00:00:00", defaultFormat);
//        // 构造 Flux 动态增量查询语句
//        String fluxQuery = String.format(
//                "from(bucket: \"%s\") " +
//                        "|> range(start: %s, stop: %s) " +
//                        "|> filter(fn: (r) => r[\"_measurement\"] == \"iot_mqtt_comm_log\") " +
//                        "|> filter(fn: (r) => r[\"_field\"] == \"log_data\") " +
//                        "|> filter(fn: (r) => r[\"cmd_type\"] == \"101\") " +
//                        "|> filter(fn: (r) => r[\"gateway_id\"] == \"10071717B61360523210\")",
//                bucket,
//                startTime.toString(),
//                stopTime.toString()
//        );

        // 执行 Flux 查询
        List<FluxTable> tables = influxDBClient.getQueryApi().query(fluxQuery, org);

//        List<Tuple2<Long, String>> list = new ArrayList<>();
        for (FluxTable table : tables) {
            for (FluxRecord record : table.getRecords()) {
                //String json = JSON.toJSONString(record.getValue());
                String json = Objects.requireNonNull(record.getValue()).toString();
                JSONObject jo = JSON.parseObject(json);
                Long timeStamp = jo.getLong("timeStamp");
//                list.add(Tuple2.of(timeStamp, json));
                 ctx.collect(json);
            }
        }
//        list.sort(Comparator.comparingLong(t -> t.f0));
//        for (Tuple2<Long, String> t2 : list) {
//            ctx.collect(t2.f1);
//        }

    }

    @Override
    public void cancel() {

    }

    @Override
    public void close() throws Exception {
        if (influxDBClient != null) {
            influxDBClient.close();
        }
        super.close();
    }

    private static InfluxDBClient initInfluxDBClient(Boolean sslFlag, String url, String token, String org, String bucket) {
        try {
            InfluxDBClient influxDBClient;
            if (sslFlag) {
                influxDBClient = getInfluxDBClientWithSSL(url, token, org, bucket);
            } else {
                influxDBClient = getInfluxDBClientNoSSL(url, token, org, bucket);
            }
            System.out.printf("ping %s, InfluxDBClient init successful!%n", influxDBClient.ping());
            // log.info("ping {}, InfluxDBClient init successful!", influxDBClient.ping());
            return influxDBClient;
        } catch (Exception e) {
            throw new RuntimeException(e);
            // log.error("InfluxDBClient init fail, {}", e.getMessage(), e);
        }

    }

    private static InfluxDBClient getInfluxDBClientNoSSL(String url, String token, String org, String bucket) {
        InfluxDBClientOptions options = InfluxDBClientOptions.builder()
                .url(url)
                .authenticateToken(token.toCharArray())
                .org(org)
                .bucket(bucket)
                .build();
        return InfluxDBClientFactory.create(options);
    }

    private static InfluxDBClient getInfluxDBClientWithSSL(String url, String token, String org, String bucket) throws Exception {
        javax.net.ssl.TrustManager[] trustAllCerts = new javax.net.ssl.TrustManager[]{
                new javax.net.ssl.X509TrustManager() {
                    public void checkClientTrusted(java.security.cert.X509Certificate[] chain, String authType) {}
                    public void checkServerTrusted(java.security.cert.X509Certificate[] chain, String authType) {}
                    public java.security.cert.X509Certificate[] getAcceptedIssuers() { return new java.security.cert.X509Certificate[]{}; }
                }
        };
        javax.net.ssl.SSLContext sslContext = javax.net.ssl.SSLContext.getInstance("TLS");
        sslContext.init(null, trustAllCerts, new java.security.SecureRandom());

        okhttp3.OkHttpClient.Builder builder = new okhttp3.OkHttpClient.Builder()
                .sslSocketFactory(sslContext.getSocketFactory(), (javax.net.ssl.X509TrustManager) trustAllCerts[0])
                .hostnameVerifier((hostname, session) -> true);

        InfluxDBClientOptions options = InfluxDBClientOptions.builder()
                .url(url)
                .okHttpClient(builder)
                .authenticateToken(token.toCharArray())
                .org(org)
                .bucket(bucket)
                .build();

        return InfluxDBClientFactory.create(options);
    }
}
