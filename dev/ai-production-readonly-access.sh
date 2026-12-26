#!/bin/zsh
# AI 专用的生产只读访问入口。
#
# 这个脚本不接受任意 SQL，不打印 DSN/密码，不自行实现 SSH 逻辑。
# 编译检查、账号/地址/库校验和隧道的开关都由 run-local-production-readonly.sh
# 统一处理：失败或用完时只关闭本次新开的隧道，原来就开着的不动。
set -euo pipefail

script_dir="${0:A:h}"
tunnel_runner="${script_dir}/run-local-production-readonly.sh"
action="${1:-help}"

fail() {
  print -u2 -- "ai-production-readonly: $*"
  exit 1
}

usage() {
  print -- 'Usage:'
  print -- '  dev/ai-production-readonly-access.sh start'
  print -- '  dev/ai-production-readonly-access.sh stop'
  print -- '  dev/ai-production-readonly-access.sh probe'
  print -- '  dev/ai-production-readonly-access.sh channel <CHANNEL_IDS>'
  print -- '  dev/ai-production-readonly-access.sh request <REQUEST_IDS>'
  print -- '  dev/ai-production-readonly-access.sh usage <USER_IDS> <UTC_FROM_UNIX> <UTC_TO_UNIX>'
  print -- '  dev/ai-production-readonly-access.sh raw-user <USER_ID> <UTC_HOUR_UNIX>'
  print -- '  dev/ai-production-readonly-access.sh raw-email <EMAIL> <UTC_HOUR_UNIX>'
  print -- '  dev/ai-production-readonly-access.sh finance-credit <UTC_FROM_UNIX> <UTC_TO_UNIX>'
  print
  print -- 'start leaves the loopback-only tunnel running; stop closes it.'
  print -- 'Query/probe commands close the tunnel afterwards only when they opened it themselves.'
  print -- 'Arbitrary SQL is intentionally unsupported.'
}

require_arg_count() {
  local expected="$1"
  shift
  [[ "$#" -eq "$expected" ]] || fail "invalid arguments; run with help"
}

case "$action" in
  start)
    require_arg_count 0 "${@:2}"
    exec "$tunnel_runner" preflight
    ;;
  stop)
    require_arg_count 0 "${@:2}"
    exec "$tunnel_runner" tunnel-stop
    ;;
  probe)
    require_arg_count 0 "${@:2}"
    exec "$tunnel_runner" probe
    ;;
  channel)
    require_arg_count 1 "${@:2}"
    exec "$tunnel_runner" inspect -channels "$2"
    ;;
  request)
    require_arg_count 1 "${@:2}"
    exec "$tunnel_runner" inspect -requests "$2"
    ;;
  usage)
    require_arg_count 3 "${@:2}"
    exec "$tunnel_runner" inspect -usage-users "$2" -usage-from "$3" -usage-to "$4"
    ;;
  raw-user)
    require_arg_count 2 "${@:2}"
    exec "$tunnel_runner" inspect -raw-page-user "$2" -raw-page-hour "$3"
    ;;
  raw-email)
    require_arg_count 2 "${@:2}"
    exec "$tunnel_runner" inspect -raw-page-email "$2" -raw-page-hour "$3"
    ;;
  finance-credit)
    require_arg_count 2 "${@:2}"
    exec "$tunnel_runner" inspect -finance-credit-from "$2" -finance-credit-to "$3"
    ;;
  help|-h|--help)
    usage
    ;;
  *)
    usage >&2
    fail "unknown action: $action"
    ;;
esac
