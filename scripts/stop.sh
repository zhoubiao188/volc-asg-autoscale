#!/usr/bin/env bash
set -uo pipefail
pkill -f "com.example.volcasg.Asg" 2>/dev/null
pkill -f "com.example.volcasg.InstanceApp" 2>/dev/null
pkill -f "com.example.volcasg.Clb" 2>/dev/null
sleep 1
echo stopped
