import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 开环压测器：按「目标 RPS」匀速发压，随时间线性爬坡（模拟大促流量上涨）。
 *
 * 与常见的「固定并发数」压测不同，开环才能回答一个问题：
 * 「业务方每秒一定要打进来 1300 个请求，系统扛得住吗？」
 * 扛不住的时候，你会看到错误率上升、P99 顶到超时值。
 */
public final class Load {

    static final class Bucket {
        int[] lat = new int[256];
        int n = 0;
        int ok = 0, e503 = 0, e504 = 0, other = 0, conn = 0, drop = 0;

        synchronized void add(int code, int latencyMs) {
            if (n == lat.length) lat = Arrays.copyOf(lat, n * 2);
            lat[n++] = latencyMs;
            if (code == 200) ok++;
            else if (code == 503) e503++;
            else if (code == 504) e504++;
            else other++;
        }

        synchronized void addErr(int code) {
            if (code == 503) e503++;
            else if (code == 504) e504++;
            else if (code == -1) conn++;
            else if (code == -2) drop++;
            else other++;
        }

        synchronized int[] pcts() {
            if (n == 0) return new int[]{0, 0, 0};
            int[] c = Arrays.copyOf(lat, n);
            Arrays.sort(c);
            return new int[]{c[(int) (n * 0.50)], c[(int) Math.min(n - 1, n * 0.95)], c[(int) Math.min(n - 1, n * 0.99)]};
        }

        synchronized int done() { return ok + e503 + e504 + other + conn + drop; }
    }

    public static void main(String[] args) throws Exception {
        String url = "http://127.0.0.1:18300/api/quote?sku=%d";
        int start = 100, end = 1300, ramp = 50, hold = 15, timeout = 6000, cap = 900;
        for (String a : args) {
            if (a.startsWith("--url=")) url = a.substring(6);
            else if (a.startsWith("--start=")) start = Integer.parseInt(a.substring(8));
            else if (a.startsWith("--end=")) end = Integer.parseInt(a.substring(6));
            else if (a.startsWith("--ramp=")) ramp = Integer.parseInt(a.substring(7));
            else if (a.startsWith("--hold=")) hold = Integer.parseInt(a.substring(7));
            else if (a.startsWith("--timeout=")) timeout = Integer.parseInt(a.substring(10));
            else if (a.startsWith("--cap=")) cap = Integer.parseInt(a.substring(6));
        }
        final int total = ramp + hold;
        final int startR = start, endR = end, rampS = ramp, to = timeout, capN = cap;

        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(1000))
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .build();

        Bucket[] buckets = new Bucket[total + 5];
        for (int i = 0; i < buckets.length; i++) buckets[i] = new Bucket();
        AtomicInteger inFlight = new AtomicInteger();
        AtomicLong seq = new AtomicLong();
        long t0 = System.currentTimeMillis();
        long endAt = t0 + total * 1000L;

        double acc = 0;
        long lastTick = t0;
        while (true) {
            long now = System.currentTimeMillis();
            if (now >= endAt) break;
            int sec = (int) ((now - t0) / 1000);
            double rate = sec < rampS ? startR + (endR - startR) * (sec / (double) rampS) : endR;
            long dt = now - lastTick;
            lastTick = now;
            acc += rate * dt / 1000.0;
            int due = (int) acc;
            acc -= due;
            for (int i = 0; i < due; i++) {
                if (inFlight.get() >= capN) {
                    buckets[Math.min(sec, buckets.length - 1)].addErr(-2);
                    continue;
                }
                inFlight.incrementAndGet();
                long id = seq.incrementAndGet();
                long begin = System.nanoTime();
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(String.format(url, id)))
                        .timeout(Duration.ofMillis(to)).GET().build();
                final int bsec = sec;
                client.sendAsync(req, HttpResponse.BodyHandlers.discarding())
                        .whenComplete((resp, err) -> {
                            int ms = (int) ((System.nanoTime() - begin) / 1_000_000);
                            Bucket b = buckets[Math.min(bsec, buckets.length - 1)];
                            if (err != null) {
                                String m = String.valueOf(err);
                                if (m.contains("Timeout")) b.addErr(504);
                                else b.addErr(-1);
                            } else {
                                b.add(resp.statusCode(), ms);
                            }
                            inFlight.decrementAndGet();
                        });
            }
            Thread.sleep(1);
        }

        // 等最后一批请求收尾（最多再等超时时间）
        long waitUntil = System.currentTimeMillis() + to + 2000;
        while (inFlight.get() > 0 && System.currentTimeMillis() < waitUntil) Thread.sleep(50);

        System.out.println("sec,target,actual,ok,e503,e504,conn,drop,p50,p95,p99");
        long tOk = 0, tErr = 0, tAll = 0;
        long sumP99 = 0, sumP50 = 0;
        int peakActual = 0;
        List<Integer> allLat = new ArrayList<>();
        for (int i = 0; i < total; i++) {
            Bucket b = buckets[i];
            int[] p = b.pcts();
            int actual = b.done();
            int err = b.e503 + b.e504 + b.other + b.conn + b.drop;
            double rate = i < rampS ? startR + (endR - startR) * (i / (double) rampS) : endR;
            System.out.printf("%d,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d%n",
                    i, (int) rate, actual, b.ok, b.e503, b.e504, b.conn, b.drop, p[0], p[1], p[2]);
            tOk += b.ok;
            tErr += err;
            tAll += actual;
            sumP50 += p[0];
            sumP99 += p[2];
            if (actual > peakActual) peakActual = actual;
        }
        System.out.println();
        System.out.println("==== 汇总 ====");
        System.out.printf("总请求 %d，成功 %d，失败 %d，成功率 %.1f%%%n",
                tAll, tOk, tErr, tAll == 0 ? 0 : tOk * 100.0 / tAll);
        System.out.printf("平均达成 RPS %.0f（目标峰值 %d），峰值 %d RPS%n",
                tOk / (double) total, endR, peakActual);
        System.out.printf("平均 P50 %dms，平均 P99 %dms%n", sumP50 / total, sumP99 / total);
    }
}
