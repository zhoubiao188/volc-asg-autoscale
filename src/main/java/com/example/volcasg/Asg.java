package com.example.volcasg;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

/**
 * 模拟火山引擎「弹性伸缩 AS」的伸缩组控制器。
 *
 * 对外的行为对齐控制台里的几个关键参数：
 *  - 最小 / 最大实例数（min / max）
 *  - 伸缩规则：目标追踪，目标是「单实例 QPS」（target）
 *  - 采样周期 sample：多久看一次指标（对应 CLB 监控 1 分钟的聚合粒度，这里缩短为秒级便于复现）
 *  - 冷却时间 cooldown：一次伸缩动作之后，多久之内不再动
 *  - 缩容优雅退出 drain：先从 CLB 摘流，等 drain 秒再销毁实例
 *
 * 实例就是一个独立的 java 进程（真进程，不是线程），这样缩容 kill 掉的时候
 * 正在处理的请求会真的连接重置 —— 和真实 ECS 被释放一样。
 */
public final class Asg {

    static final class Event {
        final long ts;
        final String type;
        final String detail;
        Event(long ts, String type, String detail) { this.ts = ts; this.type = type; this.detail = detail; }
    }

    static final class Sample {
        final long ts; final int n; final long qps;
        Sample(long ts, int n, long qps) { this.ts = ts; this.n = n; this.qps = qps; }
    }

    // ---- 伸缩组配置 ----
    static volatile int min = 2, max = 8;
    static volatile int targetQps = 350;      // 单实例目标 QPS
    static volatile int sampleSec = 3;
    static volatile int cooldownSec = 15;
    static volatile int drainSec = 8;
    static volatile int step = 2;             // 一次扩几台

    static final Map<Integer, Process> PROCS = new LinkedHashMap<>();
    static final List<Event> EVENTS = new ArrayList<>();
    static final List<Sample> SAMPLES = new ArrayList<>();
    static final Object LOCK = new Object();

    static String classpath = "target/classes";
    static String logDir = "logs";
    static String clbBase = "http://127.0.0.1:18300";
    static int basePort = 18301;
    static long lastChangeAt = 0L;
    static long lastSampleAt = System.currentTimeMillis();
    static long lastFwd = 0L;
    static final HttpClient HC = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(500)).build();

    public static void main(String[] args) throws Exception {
        int port = 18390;
        for (String a : args) {
            if (a.startsWith("--port=")) port = Integer.parseInt(a.substring(7));
            else if (a.startsWith("--cp=")) classpath = a.substring(5);
            else if (a.startsWith("--logdir=")) logDir = a.substring(9);
            else if (a.startsWith("--clb=")) clbBase = a.substring(6);
            else if (a.startsWith("--min=")) min = Integer.parseInt(a.substring(6));
            else if (a.startsWith("--max=")) max = Integer.parseInt(a.substring(6));
            else if (a.startsWith("--target=")) targetQps = Integer.parseInt(a.substring(9));
            else if (a.startsWith("--sample=")) sampleSec = Integer.parseInt(a.substring(9));
            else if (a.startsWith("--cooldown=")) cooldownSec = Integer.parseInt(a.substring(11));
            else if (a.startsWith("--drain=")) drainSec = Integer.parseInt(a.substring(8));
            else if (a.startsWith("--step=")) step = Integer.parseInt(a.substring(7));
        }
        new File(logDir).mkdirs();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 128);
        server.setExecutor(Executors.newCachedThreadPool());

        server.createContext("/asg/config", ex -> {
            Map<String, String> q = query(ex);
            synchronized (LOCK) {
                if (q.containsKey("min")) min = Integer.parseInt(q.get("min"));
                if (q.containsKey("max")) max = Integer.parseInt(q.get("max"));
                if (q.containsKey("target")) targetQps = Integer.parseInt(q.get("target"));
                if (q.containsKey("sample")) sampleSec = Integer.parseInt(q.get("sample"));
                if (q.containsKey("cooldown")) cooldownSec = Integer.parseInt(q.get("cooldown"));
                if (q.containsKey("drain")) drainSec = Integer.parseInt(q.get("drain"));
                if (q.containsKey("step")) step = Integer.parseInt(q.get("step"));
            }
            write(ex, 200, "{\"ok\":true}");
        });

        // 重置伸缩组：销毁全部实例，按 min 重新拉起
        server.createContext("/asg/reset", ex -> {
            synchronized (LOCK) {
                for (Integer p : new ArrayList<>(PROCS.keySet())) destroy(p, 0);
                sleepQuiet(800);   // 等操作系统释放端口
                EVENTS.clear();
                SAMPLES.clear();
                lastChangeAt = 0;
                lastFwd = clbFwd();
                lastSampleAt = System.currentTimeMillis();
                for (int i = 0; i < min; i++) spawn();
                event("RESET", "min=" + min + " max=" + max + " target=" + targetQps + "/instance");
            }
            write(ex, 200, "{\"ok\":true,\"instances\":" + PROCS.size() + "}");
        });

        server.createContext("/asg/status", ex -> {
            StringBuilder sb = new StringBuilder();
            synchronized (LOCK) {
                sb.append("{\"min\":").append(min).append(",\"max\":").append(max)
                  .append(",\"target\":").append(targetQps)
                  .append(",\"sample\":").append(sampleSec)
                  .append(",\"cooldown\":").append(cooldownSec)
                  .append(",\"drain\":").append(drainSec)
                  .append(",\"step\":").append(step)
                  .append(",\"now\":").append(System.currentTimeMillis())
                  .append(",\"instances\":[");
                boolean f = true;
                for (Integer p : PROCS.keySet()) {
                    if (!f) sb.append(',');
                    f = false;
                    sb.append("{\"port\":").append(p).append(",\"pid\":").append(PROCS.get(p).pid()).append('}');
                }
                sb.append("],\"events\":[");
                f = true;
                for (Event e : EVENTS) {
                    if (!f) sb.append(',');
                    f = false;
                    sb.append("{\"t\":").append(e.ts).append(",\"type\":\"").append(e.type)
                      .append("\",\"detail\":\"").append(e.detail).append("\"}");
                }
                sb.append("],\"samples\":[");
                f = true;
                for (Sample s : SAMPLES) {
                    if (!f) sb.append(',');
                    f = false;
                    sb.append("{\"t\":").append(s.ts).append(",\"n\":").append(s.n)
                      .append(",\"qps\":").append(s.qps).append('}');
                }
                sb.append("]}");
            }
            write(ex, 200, sb.toString());
        });

        server.start();
        System.out.println("[asg] up on :" + port + " min=" + min + " max=" + max
                + " target=" + targetQps + " sample=" + sampleSec + "s cooldown=" + cooldownSec + "s drain=" + drainSec + "s");

        synchronized (LOCK) {
            lastFwd = clbFwd();
            for (int i = 0; i < min; i++) spawn();
            event("RESET", "min=" + min + " max=" + max + " target=" + targetQps + "/instance");
        }

        Thread t = new Thread(Asg::loop, "asg-loop");
        t.setDaemon(false);
        t.start();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            synchronized (LOCK) {
                for (Integer p : new ArrayList<>(PROCS.keySet())) {
                    Process pr = PROCS.get(p);
                    if (pr != null) pr.destroyForcibly();
                }
            }
        }));
    }

    /** 采样 + 决策 */
    private static void loop() {
        while (true) {
            try { Thread.sleep(500); } catch (InterruptedException e) { return; }
            long now = System.currentTimeMillis();
            if (now - lastSampleAt < sampleSec * 1000L) continue;
            synchronized (LOCK) {
                long cur = clbFwd();
                if (cur < 0) {          // 采集失败：这一轮不算，绝不能当 0（否则负数 QPS 会误判缩容）
                    System.out.println("[asg] sample skipped (clb unreachable)");
                    continue;
                }
                long qps = Math.round((cur - lastFwd) * 1000.0 / Math.max(1, now - lastSampleAt));
                lastFwd = cur;
                lastSampleAt = now;
                int n = PROCS.size();
                SAMPLES.add(new Sample(now, n, qps));
                System.out.println("[asg] sample qps=" + qps + " instances=" + n
                        + " perInstance=" + (n == 0 ? 0 : qps / n) + " target=" + targetQps);

                int need = (int) Math.ceil(qps / (double) targetQps);
                need = Math.max(min, Math.min(max, need));
                int cur2 = n;
                if (need > cur2 && now - lastChangeAt >= cooldownSec * 1000L) {
                    int toAdd = Math.min(step, Math.min(max - cur2, need - cur2));
                    for (int i = 0; i < toAdd; i++) spawn();
                    lastChangeAt = now;
                    event("SCALE_OUT", "+" + toAdd + " → " + PROCS.size() + " 台（qps=" + qps + "，need=" + need + "）");
                } else if (need < cur2 && now - lastChangeAt >= cooldownSec * 1000L) {
                    int toRemove = Math.min(Math.min(step, cur2 - min), cur2 - need);
                    List<Integer> ports = new ArrayList<>(PROCS.keySet());
                    for (int i = 0; i < toRemove; i++) destroy(ports.get(ports.size() - 1 - i), drainSec);
                    lastChangeAt = System.currentTimeMillis();
                    event("SCALE_IN", "-" + toRemove + " → " + PROCS.size() + " 台（qps=" + qps + "，need=" + need + "）");
                }
            }
        }
    }

    private static void spawn() {
        for (int attempt = 0; attempt < 20; attempt++) {
            int port = basePort;
            while (PROCS.containsKey(port) || !portFree(port)) port++;
            try {
                String java = System.getProperty("java.home") + "/bin/java";
                ProcessBuilder pb = new ProcessBuilder(java, "--enable-preview", "-cp", classpath,
                        "com.example.volcasg.InstanceApp",
                        "--port=" + port, "--id=i-" + String.format("%05d", port - basePort + 1));
                File log = new File(logDir, "instance-" + port + ".log");
                pb.redirectErrorStream(true);
                pb.redirectOutput(ProcessBuilder.Redirect.appendTo(log));
                Process pr = pb.start();
                PROCS.put(port, pr);
                sleepQuiet(400);
                if (!pr.isAlive()) {          // 起来就挂了，换端口重试
                    PROCS.remove(port);
                    continue;
                }
                httpGet(clbBase + "/clb/register?port=" + port);
                System.out.println("[asg] spawn :" + port + " pid=" + pr.pid());
                return;
            } catch (IOException e) {
                System.out.println("[asg] spawn failed: " + e);
            }
        }
        System.out.println("[asg] spawn FAILED after retries");
    }

    private static boolean portFree(int port) {
        try (java.net.ServerSocket ss = new java.net.ServerSocket()) {
            ss.setReuseAddress(true);
            ss.bind(new java.net.InetSocketAddress("127.0.0.1", port));
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private static void sleepQuiet(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    /** 先从 CLB 摘流，等 drain 秒，再销毁进程 */
    private static void destroy(int port, int drainSeconds) {
        Process pr = PROCS.remove(port);
        httpGet(clbBase + "/clb/deregister?port=" + port);
        int inFlight = 0;
        if (drainSeconds > 0) {
            for (int i = 0; i < drainSeconds * 10; i++) {
                try { Thread.sleep(100); } catch (InterruptedException e) { break; }
                int cur = statInt(port, "inFlight");
                if (cur <= 0) break;
                inFlight = cur;
            }
        } else {
            inFlight = statInt(port, "inFlight");
        }
        if (pr != null) {
            pr.destroy();
            try {
                if (!pr.waitFor(2, java.util.concurrent.TimeUnit.SECONDS)) {
                    pr.destroyForcibly();
                    pr.waitFor(2, java.util.concurrent.TimeUnit.SECONDS);
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
        System.out.println("[asg] destroy :" + port + " drain=" + drainSeconds + "s inFlightAtKill=" + inFlight);
        if (inFlight > 0) event("KILL_INFLIGHT", ":" + port + " 销毁时仍有 " + inFlight + " 个请求在处理");
    }

    private static int statInt(int port, String field) {
        try {
            String body = httpGet("http://127.0.0.1:" + port + "/stats");
            int i = body.indexOf("\"" + field + "\":");
            if (i < 0) return 0;
            int j = i + field.length() + 3;
            int k = j;
            while (k < body.length() && (Character.isDigit(body.charAt(k)) || body.charAt(k) == '-')) k++;
            return Integer.parseInt(body.substring(j, k));
        } catch (Exception e) {
            return 0;
        }
    }

    private static long clbFwd() {
        try {
            String body = httpGet(clbBase + "/clb/status");
            int i = body.indexOf("\"fwd\":");
            if (i < 0) return -1;
            int j = i + 6;
            int k = j;
            while (k < body.length() && Character.isDigit(body.charAt(k))) k++;
            return Long.parseLong(body.substring(j, k));
        } catch (Exception e) {
            return -1;
        }
    }

    private static String httpGet(String url) {
        try {
            HttpRequest req = HttpRequest.newBuilder().uri(URI.create(url))
                    .timeout(Duration.ofMillis(3000)).GET().build();
            return HC.send(req, HttpResponse.BodyHandlers.ofString()).body();
        } catch (Exception e) {
            return "";
        }
    }

    private static void event(String type, String detail) {
        EVENTS.add(new Event(System.currentTimeMillis(), type, detail));
        System.out.println("[asg] EVENT " + type + " " + detail);
    }

    private static Map<String, String> query(HttpExchange ex) {
        Map<String, String> m = new LinkedHashMap<>();
        String q = ex.getRequestURI().getQuery();
        if (q == null) return m;
        for (String kv : q.split("&")) {
            int i = kv.indexOf('=');
            if (i > 0) m.put(kv.substring(0, i), kv.substring(i + 1));
        }
        return m;
    }

    private static void write(HttpExchange ex, int code, String body) {
        try {
            byte[] b = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            ex.sendResponseHeaders(code, b.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(b); }
        } catch (IOException ignore) {
        } finally {
            ex.close();
        }
    }
}
