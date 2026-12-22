#!/usr/bin/env bash

# 停机脚本通常不是节点的父进程，不能用 wait，僵尸进程也仍能通过 kill -0。
optical_node_pid_running() {
  local pid="$1" stat
  if IFS= read -r stat 2>/dev/null < "/proc/${pid}/stat"; then
    stat="${stat##*) }"
    [[ "${stat%% *}" != Z && "${stat%% *}" != X ]]
  else
    kill -0 "${pid}" 2>/dev/null || [[ -d "/proc/${pid}" ]]
  fi
}

stop_optical_node() {
  local pid_file="$1" log_file="$2"
  local timeout_sec="${OPTICAL_NODE_STOP_TIMEOUT_SEC:-30}"
  local pid exe tick=0
  [[ -f "${pid_file}" ]] || return 0
  pid="$(<"${pid_file}")" || return 1
  if [[ ! "${pid}" =~ ^[1-9][0-9]{0,6}$ || "${pid}" == 1 ]]; then
    echo "[ERROR] Invalid optical_node PID file ${pid_file}" >&2
    return 1
  fi
  if [[ ! "${timeout_sec}" =~ ^[1-9][0-9]{0,5}$ ]]; then
    echo "[ERROR] OPTICAL_NODE_STOP_TIMEOUT_SEC must be an integer from 1 to 999999" >&2
    return 1
  fi
  # 残留 PID 可能已被系统分配给其他程序。
  exe="$(readlink "/proc/${pid}/exe" 2>/dev/null || true)"
  if [[ "${exe##*/}" != optical_node_server && "${exe##*/}" != "optical_node_server (deleted)" ]]; then
    if optical_node_pid_running "${pid}"; then
      echo "[ERROR] Cannot verify optical_node_server pid=${pid}, check ${pid_file}" >&2
      return 1
    fi
  elif kill -TERM "${pid}" 2>/dev/null; then
    echo "[WAIT] optical_node pid=${pid} SIGTERM timeout=${timeout_sec}s"
    while optical_node_pid_running "${pid}"; do
      if ((tick >= timeout_sec * 10)); then
        echo "[ERROR] optical_node pid=${pid} still running after ${timeout_sec}s, kept ${pid_file}. Check ${log_file}" >&2
        return 1
      fi
      sleep 0.1
      ((++tick))
    done
  elif optical_node_pid_running "${pid}"; then
    echo "[ERROR] Cannot send SIGTERM to optical_node pid=${pid}" >&2
    return 1
  fi
  if [[ -f "${pid_file}" && "$(<"${pid_file}")" != "${pid}" ]]; then
    echo "[ERROR] PID changed while stopping optical_node, kept ${pid_file}" >&2
    return 1
  fi
  rm -f "${pid_file}"
  echo "[STOP] optical_node pid=${pid}"
}
