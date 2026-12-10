#!/usr/bin/env bash
# 一键复现全部实验：bash bench/bench.sh [s0 s1 s2 s3 s4 s5]
# 注意：所有进程由本脚本拉起并回收，请不要把 start/bench 拆成两次命令执行。
set -uo pipefail
cd "$(dirname "$0")/.."
export JAVA_HOME=${JAVA_HOME:-$(/usr/libexec/java_home -v 19 2>/dev/null)}
export PATH="$JAVA_HOME/bin:$PATH"

CP=target/classes
CLB=http://127.0.0.1:18300
ASG=http://127.0.0.1:18390
OUT="logs/bench-$(date +%Y%m%d-%H%M%S).txt"
mkdir -p logs bench/out
T0=0
WINDOW=0

log() { echo "$@" | tee -a "$OUT"; }

stop_all() {
  pkill -f "com.example.volcasg.Asg" 2>/dev/null
  pkill -f "com.example.volcasg.InstanceApp" 2>/dev/null
  pkill -f "com.example.volcasg.Clb" 2>/dev/null
  # 等端口真正释放，否则下一个场景的进程会 BindException 静默退出
  for _ in $(seq 1 40); do
    if ! lsof -nP -iTCP:18300 -sTCP:LISTEN >/dev/null 2>&1 \
       && ! lsof -nP -iTCP:18390 -sTCP:LISTEN >/dev/null 2>&1; then
      return
    fi
    sleep 0.25
  done
  echo "  !! 端口未释放，强制清理" >&2
  pkill -9 -f "com.example.volcasg" 2>/dev/null
  sleep 1
}

start_clb() {
  java --enable-preview -cp $CP com.example.volcasg.Clb --port=18300 --timeout=3000 > logs/clb.log 2>&1 &
  sleep 1.5
  if ! lsof -nP -iTCP:18300 -sTCP:LISTEN >/dev/null 2>&1; then
    echo "  !! CLB 未起来" >&2; cat logs/clb.log >&2
  fi
}

# start_asg MIN MAX TARGET SAMPLE COOLDOWN DRAIN STEP
start_asg() {
  java --enable-preview -cp $CP com.example.volcasg.Asg --port=18390 --cp=$CP \
       --min=$1 --max=$2 --target=$3 --sample=$4 --cooldown=$5 --drain=$6 --step=$7 \
       > logs/asg.log 2>&1 &
  sleep 1
  curl -s "$ASG/asg/config?min=$1&max=$2&target=$3&sample=$4&cooldown=$5&drain=$6&step=$7" > /dev/null
  curl -s "$ASG/asg/reset" > /dev/null
  sleep 6
  if ! curl -s --max-time 2 "$ASG/asg/status" > /dev/null; then
    echo "  !! 伸缩控制器未起来" >&2; cat logs/asg.log >&2
  fi
}

# load START END RAMP HOLD
load() {
  java --enable-preview -cp bench/out Load --url="$CLB/api/quote?sku=%d" \
       --start=$1 --end=$2 --ramp=$3 --hold=$4 --timeout=6000 --cap=5000 2>&1 | tee -a "$OUT"
}

dump_asg() {
  curl -s "$ASG/asg/status" | python3 -c '
import json,sys
d=json.load(sys.stdin); t0=float(sys.argv[1])/1000.0; win=float(sys.argv[2])
print("  配置: min=%s max=%s 目标=%s QPS/台 采样=%ss 冷却=%ss 优雅退出=%ss 步长=%s"%(
      d["min"],d["max"],d["target"],d["sample"],d["cooldown"],d["drain"],d["step"]))
print("  结束时实例: %d 台 -> %s"%(len(d["instances"]), ",".join(str(i["port"]) for i in d["instances"])))
print("  伸缩时间线（t 相对压测开始）:")
for e in d["events"]:
    t=e["t"]/1000.0-t0
    if -3 <= t <= win+3:
        print("    t=%+6.1fs  %-14s %s"%(t, e["type"], e["detail"]))
print("  采样(秒 t/实例数 n/总 QPS):")
print("    "+"  ".join("%+.0f/%d/%d"%(s["t"]/1000.0-t0,s["n"],s["qps"]) for s in d["samples"]
                        if -3 <= s["t"]/1000.0-t0 <= win+3))
' "$1" "$2" | tee -a "$OUT"
}

diff_clb() {
  python3 - "$1" "$2" "${3:-1}" <<'PY' | tee -a "$OUT"
import json,sys
a=json.load(open(sys.argv[1])); b=json.load(open(sys.argv[2])); win=float(sys.argv[3])
am={x["port"]:x["forwarded"] for x in a["backends"]}
tot=0; rows=[]
for x in b["backends"]:
    d=x["forwarded"]-am.get(x["port"],0)
    if d>0: rows.append((x["port"], d/win)); tot+=d
print("  窗口 %.0fs 内各实例实际分摊："%win)
for p,q in rows: print("    :%d  %6.0f QPS"%(p,q))
print("    合计 %.0f QPS / %d 台，单台均值 %.0f QPS"%(tot/win, len(rows), tot/win/max(1,len(rows))))
PY
}

header() { log ""; log "########## $1 ##########"; log "$2"; }

# ============ S0 固定 2 台 ============
s0() {
  header "S0 固定容量：min=max=2，等于没开弹性伸缩" \
         "流量从 100 QPS 线性爬到 1300 QPS（50 秒），再维持 20 秒。单机上限约 400 QPS。"
  stop_all; start_clb; start_asg 2 2 350 3 10 8 2
  T0=$(($(date +%s) * 1000)); WINDOW=70
  curl -s "$CLB/clb/status" > /tmp/clb-a.json
  load 100 1300 50 20
  curl -s "$CLB/clb/status" > /tmp/clb-b.json
  log ""; log "--- 伸缩组 ---"; dump_asg "$T0" "$WINDOW"
  log "--- CLB ---"; log "  $(cat /tmp/clb-b.json)"
  diff_clb /tmp/clb-a.json /tmp/clb-b.json 70
  sleep 2; stop_all
}

# ============ S1 弹性 2→6 ============
s1() {
  header "S1 弹性伸缩：min=2 max=6，目标 350 QPS/台，采样 3s，冷却 10s，步长 2" \
         "同一波流量。观察扩容触发时刻、扩容后的 P99 与错误率。"
  stop_all; start_clb; start_asg 2 6 350 3 10 8 2
  T0=$(($(date +%s) * 1000)); WINDOW=70
  curl -s "$CLB/clb/status" > /tmp/clb-a.json
  load 100 1300 50 20
  curl -s "$CLB/clb/status" > /tmp/clb-b.json
  log ""; log "--- 伸缩组 ---"; dump_asg "$T0" "$WINDOW"
  log "--- CLB ---"; log "  $(cat /tmp/clb-b.json)"
  diff_clb /tmp/clb-a.json /tmp/clb-b.json 70
  sleep 2; stop_all
}

# ============ S2 保守配置 ============
s2() {
  header "S2 保守配置：采样 20s + 冷却 60s（很多人照抄控制台默认 1 分钟粒度）" \
         "同一波流量、同样的 min/max/目标值，只把指标粒度调粗、冷却拉长。"
  stop_all; start_clb; start_asg 2 6 350 20 60 8 2
  T0=$(($(date +%s) * 1000)); WINDOW=70
  curl -s "$CLB/clb/status" > /tmp/clb-a.json
  load 100 1300 50 20
  curl -s "$CLB/clb/status" > /tmp/clb-b.json
  log ""; log "--- 伸缩组 ---"; dump_asg "$T0" "$WINDOW"
  log "--- CLB ---"; log "  $(cat /tmp/clb-b.json)"
  diff_clb /tmp/clb-a.json /tmp/clb-b.json 70
  sleep 2; stop_all
}

# ============ S3 V 型流量 + 激进缩容 ============
s3() {
  header "S3 V 型流量 + 激进缩容：drain=0，一次砍 2 台" \
         "1300 QPS 掉到 100 并维持 40 秒（触发缩容），随后 20 秒内反弹回 1300 QPS。"
  stop_all; start_clb; start_asg 2 6 350 3 10 0 2
  T0=$(($(date +%s) * 1000)); WINDOW=100
  curl -s "$CLB/clb/status" > /tmp/clb-a.json
  load 1300 100 20 40
  log ""; log ">>> 流量反弹 <<<"
  load 100 1300 20 20
  curl -s "$CLB/clb/status" > /tmp/clb-b.json
  log ""; log "--- 伸缩组 ---"; dump_asg "$T0" "$WINDOW"
  log "--- CLB ---"; log "  $(cat /tmp/clb-b.json)"
  diff_clb /tmp/clb-a.json /tmp/clb-b.json 100
  sleep 2; stop_all
}

# ============ S4 V 型流量 + 优雅缩容 ============
s4() {
  header "S4 V 型流量 + 优雅缩容：drain=8s，一次只砍 1 台" \
         "同样的流量曲线，缩容前先从 CLB 摘流、等 in-flight 归零再销毁，且逐步缩。"
  stop_all; start_clb; start_asg 2 6 350 3 10 8 1
  T0=$(($(date +%s) * 1000)); WINDOW=100
  curl -s "$CLB/clb/status" > /tmp/clb-a.json
  load 1300 100 20 40
  log ""; log ">>> 流量反弹 <<<"
  load 100 1300 20 20
  curl -s "$CLB/clb/status" > /tmp/clb-b.json
  log ""; log "--- 伸缩组 ---"; dump_asg "$T0" "$WINDOW"
  log "--- CLB ---"; log "  $(cat /tmp/clb-b.json)"
  diff_clb /tmp/clb-a.json /tmp/clb-b.json 100
  sleep 2; stop_all
}

# ============ S5 固定 8 台（成本对照） ============
s5() {
  header "S5 过度配置：min=max=8，固定 8 台跑同一波流量" \
         "看单机实际分摊 QPS，算资源利用率。"
  stop_all; start_clb; start_asg 8 8 350 3 10 8 1
  T0=$(($(date +%s) * 1000)); WINDOW=70
  curl -s "$CLB/clb/status" > /tmp/clb-a.json
  load 100 1300 50 20
  curl -s "$CLB/clb/status" > /tmp/clb-b.json
  log ""; log "--- 伸缩组 ---"; dump_asg "$T0" "$WINDOW"
  log "--- CLB ---"; log "  $(cat /tmp/clb-b.json)"
  diff_clb /tmp/clb-a.json /tmp/clb-b.json 70
  sleep 2; stop_all
}

SCEN="${*:-s0 s1 s2 s3 s4 s5}"
for s in $SCEN; do
  case "$s" in
    s0) s0 ;; s1) s1 ;; s2) s2 ;; s3) s3 ;; s4) s4 ;; s5) s5 ;;
    *) log "unknown scenario: $s" ;;
  esac
done

log ""
log "全部完成，日志：$OUT"
