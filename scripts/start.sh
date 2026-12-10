#!/usr/bin/env bash
# 手动起服务：bash scripts/start.sh [min] [max] [target]
set -uo pipefail
cd "$(dirname "$0")/.."
export JAVA_HOME=${JAVA_HOME:-$(/usr/libexec/java_home -v 19 2>/dev/null)}
export PATH="$JAVA_HOME/bin:$PATH"
CP=target/classes
MIN=${1:-2}; MAX=${2:-6}; TARGET=${3:-350}
mkdir -p logs
java --enable-preview -cp $CP com.example.volcasg.Clb --port=18300 --timeout=3000 > logs/clb.log 2>&1 &
sleep 1.5
java --enable-preview -cp $CP com.example.volcasg.Asg --port=18390 --cp=$CP --min=$MIN --max=$MAX \
     --target=$TARGET --sample=3 --cooldown=10 --drain=8 --step=1 > logs/asg.log 2>&1 &
sleep 6
curl -s http://127.0.0.1:18390/asg/status; echo
echo "CLB=18300  ASG=18390  实例端口=18301.."
