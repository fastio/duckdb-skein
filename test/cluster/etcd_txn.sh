#!/usr/bin/env bash
# One change of the configuration of the cluster in etcd and its generation, in one transaction, as every writer of
# the configuration does (see the configuration doc). Through etcd's JSON gateway, with nothing but bash.
#
#   etcd_txn.sh <host:port> <config prefix> <generation> put <key> <value>
#   etcd_txn.sh <host:port> <config prefix> <generation> del <key>
set -euo pipefail
etcd="$1" prefix="$2" generation="$3" op="$4" key="$5" value="${6:-}"
b() { printf %s "$1" | base64 | tr -d '\n'; }
case "$op" in
put) change="{\"requestPut\":{\"key\":\"$(b "$prefix$key")\",\"value\":\"$(b "$value")\"}}" ;;
del) change="{\"requestDeleteRange\":{\"key\":\"$(b "$prefix$key")\"}}" ;;
*)
	echo "etcd_txn.sh: put or del, not $op" >&2
	exit 2
	;;
esac
body="{\"success\":[$change,{\"requestPut\":{\"key\":\"$(b "${prefix}generation")\",\"value\":\"$(b "$generation")\"}}]}"
exec 3<> "/dev/tcp/${etcd%:*}/${etcd##*:}"
printf 'POST /v3/kv/txn HTTP/1.0\r\nHost: etcd\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s' "${#body}" "$body" >&3
answer="$(cat <&3)"
case "$answer" in
*'"succeeded":true'*) ;;
*)
	echo "etcd_txn.sh: etcd did not take it: $answer" >&2
	exit 1
	;;
esac
