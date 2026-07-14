#!/usr/bin/env bash
#
# Test the kalshi-data-plugin listening-markets HTTP endpoint with curl.
#
# The plugin must be running with the HTTP server enabled:
#   HTTP_ENABLED=true go run ./cmd/server
#
# Override the server location with BASE_URL, e.g.:
#   BASE_URL=http://localhost:8081 ./scripts/listening-markets.sh for-event <ticker>
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8081}"

usage() {
	cat <<EOF
Usage: $0 <command> [args]

Commands:
  create <marketTicker> <YES|NO>   Register a listening market by market ticker + outcome
  remove <marketTicker> <YES|NO>   Unregister a listening market by market ticker + outcome
  market <marketTicker>            List a single market's outcomes with listening status
  for-event <eventTicker>          List an event's market outcomes with listening status
  event <eventTicker>              Fetch an event by ticker

Environment:
  BASE_URL   Base URL of the HTTP server (default: http://localhost:8081)
EOF
}

# pretty prints a JSON body through jq when possible, falling back to raw output
# (so non-JSON responses such as "404 page not found" are shown as-is).
pretty() {
	local body
	body="$(cat)"
	if command -v jq >/dev/null 2>&1; then
		printf '%s' "$body" | jq . 2>/dev/null || printf '%s\n' "$body"
	else
		printf '%s\n' "$body"
	fi
}

# request runs curl, prints the HTTP status to stderr, and pretty-prints the body.
request() {
	local tmp status
	tmp="$(mktemp)"
	status="$(curl -sS -o "$tmp" -w '%{http_code}' "$@")"
	printf 'HTTP %s\n' "$status" >&2
	pretty <"$tmp"
	rm -f "$tmp"
}

case "${1:-}" in
create)
	market_ticker="${2:?marketTicker required}"
	outcome="${3:?outcome (YES|NO) required}"
	request -X POST "$BASE_URL/listening-markets" \
		-H 'Content-Type: application/json' \
		-d "{\"marketTicker\":\"$market_ticker\",\"outcome\":\"$outcome\"}"
	;;
remove)
	market_ticker="${2:?marketTicker required}"
	outcome="${3:?outcome (YES|NO) required}"
	request -X DELETE -G "$BASE_URL/listening-markets" \
		--data-urlencode "marketTicker=$market_ticker" --data-urlencode "outcome=$outcome"
	;;
market)
	ticker="${2:?marketTicker required}"
	request -G "$BASE_URL/listening-markets" --data-urlencode "ticker=$ticker"
	;;
for-event)
	ticker="${2:?eventTicker required}"
	request -G "$BASE_URL/listening-markets/for-event" --data-urlencode "ticker=$ticker"
	;;
event)
	ticker="${2:?eventTicker required}"
	request -G "$BASE_URL/events" --data-urlencode "ticker=$ticker"
	;;
*)
	usage
	exit 1
	;;
esac
