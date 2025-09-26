# cf-tester

Simple Go load / rate test tool to flex Cloudflare Rate Limits and Security Rules by sending HTTP requests at a controlled rate and concurrency.

## Overview

cf-tester is a single-file Go tool that emits HTTP requests at a configured requests-per-second (RPS) rate and fans them out across worker goroutines (concurrency). It prints per-second stats and a final summary (totals, successes, failures, avg latency, status-code breakdown).

Use it to validate origin behavior, exercise Cloudflare rules, or test your own origin under rate-limited conditions. Be careful — testing public services can trigger blocks. Prefer a test endpoint or whitelist your IP in Cloudflare while you run.

## Prerequisites

Go 1.18+ (module-enabled)

Network access to the target URL

## Build

### clone the repo
git clone https://your.git.host/youruser/cf_tester.git
cd cf_tester

### initialize modules and download deps (if any)
go mod tidy

### build binary
go build -o cf-tester ./    # builds main package in the repo to ./cf-tester

### OR build a specific file

go build -o cf-tester cfload.go


### You can also run without building:

go run .
# or
go run cfload.go

Usage
./cf-tester -url <target> [flags]

## Important flags

-url string — Target URL (required)

-rate float — Rate in requests per second (can be fractional). Default: 1

-concurrency int — Number of parallel workers (fan-out). Default: 1

-method string — HTTP method (GET, POST, PUT, PATCH, DELETE). Default: GET

-body string — Request body for POST/PUT/PATCH (raw string)

-H "Key: Value" — Add header; can repeat -H multiple times

-duration duration — Duration to run (e.g. 30s, 1m). 0 means run until Ctrl+C. Default: 30s

-timeout duration — Per-request timeout (default 10s)

-v — Verbose: print each request result

## Examples

Run 50 requests/sec for 30s with 10 workers (GET):

./cf-tester -url https://example.com/path -rate 50 -concurrency 10 -method GET -duration 30s


Send POST requests (JSON body) at 5 rps with 5 workers for 1 minute:

./cf-tester \
  -url https://example.com/api \
  -rate 5 \
  -concurrency 5 \
  -method POST \
  -body '{"hello":"world"}' \
  -H "Content-Type: application/json" \
  -duration 1m


Run until you manually stop (no duration):

./cf-tester -url https://example.com/health -rate 2 -concurrency 2 -duration 0


Verbose output (prints each request result):

./cf-tester -url https://example.com -rate 1 -v

## Notes & tips

The rate controls average RPS; concurrency controls parallelism. Increase both to create higher sustained load.

The tool uses a token/ticker approach and allows small bursts (buffered tokens). Adjust flags and system limits if you need very large rates.

Cloudflare and many origins will block or throttle aggressive traffic—use a test origin or whitelist your IP to avoid unexpected blocks.

For more advanced needs (percentiles, CSV output, TLS options, file-based bodies) I can add features — tell me which you'd like next.
