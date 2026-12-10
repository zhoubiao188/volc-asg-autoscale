package com.example.volcasg;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 模拟一台「2 核 4G」的 ECS 上的 Java 业务进程。
 *
 * 单机处理能力 = 并发工作槽位 / 单请求耗时。
 * 这里 slots=8、单请求 20ms，所以单机上限约 400 QPS。
 *
 * 排队模型刻意做成「队列几乎无限长」（waitQueueMs 默认 8 秒），
 * 这与生产上 Tomcat 默认 queueSize 很大、请求一直排队的表现一致：
 * 流量超了不会立刻报错，而是延迟一路涨到调用方超时 —— 这才是弹性伸缩要解决的问题。
 */
public final class InstanceApp {

    static final AtomicLong served = new AtomicLong();
    static final AtomicLong rejected = new AtomicLong();
    static volatile long workMs = 20L;
    static volatile long waitQueueMs = 8000L;
    static volatile boolean draining = false;
    static volatile String id = "i-unknown";
    static Semaphore slots;

    public static void main(String[] args) throws Exception {
        int port = 18301;
        int threads = 8;
        for (String a : args) {
            if (a.startsWith("--port=")) port = Integer.parseInt(a.substring(7));
            else if (a.startsWith("--id=")) id = a.substring(5);
            else if (a.startsWith("--threads=")) threads = Integer.parseInt(a.substring(10));
            else if (a.startsWith("--work=")) workMs = Long.parseLong(a.substring(7));
            else if (a.startsWith("--wait=")) waitQueueMs = Long.parseLong(a.substring(7));
        }
        slots = new Semaphore(threads, true);
        final int p = port;
        final int slotsN = threads;

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 4096);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/api/quote", ex -> {
            if (draining) {
                write(ex, 503, "{\"err\":\"draining\"}");
                return;
            }
            boolean got;
            try {
                got = slots.tryAcquire(waitQueueMs, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                got = false;
            }
            if (!got) {
                rejected.incrementAndGet();
                write(ex, 503, "{\"err\":\"overload\"}");
                return;
            }
            try {
                try {
                    Thread.sleep(workMs);          // 模拟查库 + 计价 + 拼装
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
                served.incrementAndGet();
                write(ex, 200, "{\"ok\":true,\"inst\":\"" + id + "\"}");
            } finally {
                slots.release();
            }
        });

        server.createContext("/health", ex -> {
            // 健康检查永远快速返回：实例"活着"，只是满了 —— 这也是为什么
            // 光靠健康检查无法发现容量不足，必须靠 QPS/RT 指标驱动扩容
            write(ex, 200, "{\"ok\":true}");
        });

        server.createContext("/drain", ex -> {
            String q = ex.getRequestURI().getQuery();
            draining = q != null && q.contains("on=1");
            write(ex, 200, "{\"draining\":" + draining + "}");
        });

        server.createContext("/stats", ex -> {
            String body = "{\"id\":\"" + id + "\",\"port\":" + p
                    + ",\"served\":" + served.get()
                    + ",\"rejected\":" + rejected.get()
                    + ",\"inFlight\":" + (slotsN - slots.availablePermits())
                    + ",\"queued\":" + slots.getQueueLength()
                    + ",\"slots\":" + slotsN + ",\"work\":" + workMs + "}";
            write(ex, 200, body);
        });

        server.start();
        System.out.println("[instance] " + id + " up on :" + port + " slots=" + threads
                + " work=" + workMs + "ms cap~" + (threads * 1000 / Math.max(1, workMs)) + "qps");
    }

    private static void write(HttpExchange ex, int code, String body) {
        try {
            byte[] b = body.getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
            ex.sendResponseHeaders(code, b.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(b); }
        } catch (IOException ignore) {
            // 客户端已超时断开，正常
        } finally {
            ex.close();
        }
    }
}
