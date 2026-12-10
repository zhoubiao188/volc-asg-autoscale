package com.example.volcasg;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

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
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 模拟火山引擎 CLB（七层监听 + 轮询 + 健康检查）。
 *
 * 三个关键行为，和线上 CLB 保持一致：
 *  1) 只把流量转给「健康」的后端，健康检查默认 2 秒一次、连续 2 次成功才上线；
 *  2) 后端被摘除后立刻不再转发（对应 CLB 的「摘流」）；
 *  3) 上游超时 / 连不上，返回 504 / 502 而不是把连接挂死。
 */
public final class Clb {

    static final class Backend {
        final int port;
        final AtomicInteger okStreak = new AtomicInteger();
        final AtomicInteger failStreak = new AtomicInteger();
        volatile boolean healthy = false;
        volatile boolean registered = true;
        final AtomicLong forwarded = new AtomicLong();
        volatile long wentHealthyAt = 0L;

        Backend(int port) { this.port = port; }
    }

    static final Map<Integer, Backend> BACKENDS = new ConcurrentHashMap<>();
    static final AtomicLong fwd = new AtomicLong();
    static final AtomicLong e503 = new AtomicLong();
    static final AtomicLong e504 = new AtomicLong();
    static final AtomicLong e502 = new AtomicLong();
    static final AtomicInteger rr = new AtomicInteger();
    static volatile long upstreamTimeoutMs = 3000L;

    public static void main(String[] args) throws Exception {
        int port = 18300;
        for (String a : args) {
            if (a.startsWith("--port=")) port = Integer.parseInt(a.substring(7));
            if (a.startsWith("--timeout=")) upstreamTimeoutMs = Long.parseLong(a.substring(10));
        }

        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(500))
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();

        Thread health = new Thread(Clb::healthLoop, "clb-health");
        health.setDaemon(true);
        health.start();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 8192);
        // 用虚拟线程做代理：否则高并发时 CLB 自己的线程池排队会把延迟算进上游耗时，
        // 实测过 1024 个平台线程的版本，1300 QPS 下会凭空多出 1.5s 的"网关排队"。
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/api/", ex -> {
            Backend b = pick();
            if (b == null) {
                e503.incrementAndGet();
                write(ex, 503, "{\"err\":\"no healthy backend\"}");
                return;
            }
            // QPS 在「转发的那一刻」就计数：超时的请求同样占用了后端容量，
            // 如果只在成功时计数，扩容就会对过载视而不见 —— 这是第一版踩的坑。
            b.forwarded.incrementAndGet();
            fwd.incrementAndGet();

            String path = ex.getRequestURI().getRawPath()
                    + (ex.getRequestURI().getRawQuery() == null ? "" : "?" + ex.getRequestURI().getRawQuery());
            try {
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create("http://127.0.0.1:" + b.port + path))
                        .timeout(Duration.ofMillis(upstreamTimeoutMs))
                        .GET().build();
                HttpResponse<byte[]> resp = client.send(req, HttpResponse.BodyHandlers.ofByteArray());
                write(ex, resp.statusCode(), new String(resp.body(), StandardCharsets.UTF_8));
            } catch (java.net.http.HttpTimeoutException te) {
                e504.incrementAndGet();
                write(ex, 504, "{\"err\":\"upstream timeout\"}");
            } catch (Exception e) {
                e502.incrementAndGet();
                write(ex, 502, "{\"err\":\"upstream broken\"}");
            }
        });

        server.createContext("/clb/register", ex -> {
            int p = intParam(ex, "port", 0);
            if (p > 0) BACKENDS.computeIfAbsent(p, Backend::new).registered = true;
            write(ex, 200, "{\"ok\":true}");
        });

        server.createContext("/clb/deregister", ex -> {
            int p = intParam(ex, "port", 0);
            Backend b = BACKENDS.get(p);
            if (b != null) {
                b.registered = false;     // 立刻摘流，不等健康检查
                b.healthy = false;
            }
            write(ex, 200, "{\"ok\":true}");
        });

        server.createContext("/clb/timeout", ex -> {
            upstreamTimeoutMs = intParam(ex, "ms", (int) upstreamTimeoutMs);
            write(ex, 200, "{\"timeout\":" + upstreamTimeoutMs + "}");
        });

        server.createContext("/clb/status", ex -> {
            StringBuilder sb = new StringBuilder("{\"fwd\":" + fwd.get()
                    + ",\"e503\":" + e503.get() + ",\"e504\":" + e504.get() + ",\"e502\":" + e502.get()
                    + ",\"timeout\":" + upstreamTimeoutMs + ",\"backends\":[");
            boolean first = true;
            for (Backend b : new ArrayList<>(BACKENDS.values())) {
                if (!first) sb.append(',');
                first = false;
                sb.append("{\"port\":").append(b.port)
                  .append(",\"registered\":").append(b.registered)
                  .append(",\"healthy\":").append(b.healthy)
                  .append(",\"forwarded\":").append(b.forwarded.get())
                  .append(",\"since\":").append(b.wentHealthyAt).append('}');
            }
            sb.append("]}");
            write(ex, 200, sb.toString());
        });

        server.start();
        System.out.println("[clb] up on :" + port + " upstreamTimeout=" + upstreamTimeoutMs + "ms");
    }

    /** 轮询：只在健康且未被摘除的后端里挑。 */
    private static Backend pick() {
        List<Backend> list = new ArrayList<>(BACKENDS.values());
        int n = list.size();
        if (n == 0) return null;
        int start = Math.abs(rr.getAndIncrement());
        for (int i = 0; i < n; i++) {
            Backend b = list.get((start + i) % n);
            if (b.registered && b.healthy) return b;
        }
        return null;
    }

    private static void healthLoop() {
        HttpClient hc = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(300)).build();
        while (true) {
            for (Backend b : new ArrayList<>(BACKENDS.values())) {
                if (!b.registered) continue;
                boolean ok;
                try {
                    HttpRequest req = HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + b.port + "/health"))
                            .timeout(Duration.ofMillis(800)).GET().build();
                    ok = hc.send(req, HttpResponse.BodyHandlers.discarding()).statusCode() == 200;
                } catch (Exception e) {
                    ok = false;
                }
                if (ok) {
                    b.failStreak.set(0);
                    if (b.okStreak.incrementAndGet() >= 2 && !b.healthy) {
                        b.healthy = true;
                        b.wentHealthyAt = System.currentTimeMillis();
                        System.out.println("[clb] +healthy :" + b.port);
                    }
                } else {
                    b.okStreak.set(0);
                    if (b.failStreak.incrementAndGet() >= 3 && b.healthy) {
                        b.healthy = false;
                        System.out.println("[clb] -unhealthy :" + b.port);
                    }
                }
            }
            try { Thread.sleep(2000); } catch (InterruptedException e) { return; }
        }
    }

    static int intParam(HttpExchange ex, String key, int def) {
        String q = ex.getRequestURI().getQuery();
        if (q == null) return def;
        for (String kv : q.split("&")) {
            int i = kv.indexOf('=');
            if (i > 0 && kv.substring(0, i).equals(key)) {
                try { return Integer.parseInt(kv.substring(i + 1)); } catch (NumberFormatException e) { return def; }
            }
        }
        return def;
    }

    static void write(HttpExchange ex, int code, String body) {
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
