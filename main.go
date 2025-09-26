// cfload.go
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type headerFlags []string

func (h *headerFlags) String() string { return strings.Join(*h, ", ") }
func (h *headerFlags) Set(v string) error {
	*h = append(*h, v)
	return nil
}

func parseHeaders(h headerFlags) http.Header {
	out := http.Header{}
	for _, kv := range h {
		parts := strings.SplitN(kv, ":", 2)
		if len(parts) != 2 {
			continue
		}
		k := strings.TrimSpace(parts[0])
		v := strings.TrimSpace(parts[1])
		if k == "" {
			continue
		}
		out.Add(k, v)
	}
	return out
}

func main() {
	var (
		target      = flag.String("url", "", "Target URL (required)")
		rate        = flag.Float64("rate", 1.0, "Rate: requests per second (can be fractional, >0)")
		concurrency = flag.Int("concurrency", 1, "Number of parallel workers (fan-out)")
		method      = flag.String("method", "GET", "HTTP method (GET or POST)")
		body        = flag.String("body", "", "Request body (for POST/PUT). If empty, no body sent.")
		durationS   = flag.Duration("duration", 30*time.Second, "Duration to run (e.g. 30s, 1m). 0 for until Ctrl+C")
		timeoutS    = flag.Duration("timeout", 10*time.Second, "Per-request timeout")
		verbose     = flag.Bool("v", false, "Verbose: print each request result")
	)
	var headers headerFlags
	flag.Var(&headers, "H", "Header to add, format: 'Key: Value'. Can be provided multiple times.")
	flag.Parse()

	if *target == "" {
		fmt.Fprintln(os.Stderr, "error: -url is required")
		flag.Usage()
		os.Exit(2)
	}
	if *rate <= 0 {
		fmt.Fprintln(os.Stderr, "error: -rate must be > 0")
		os.Exit(2)
	}
	if *concurrency <= 0 {
		fmt.Fprintln(os.Stderr, "error: -concurrency must be >= 1")
		os.Exit(2)
	}
	meth := strings.ToUpper(*method)
	if meth != "GET" && meth != "POST" && meth != "PUT" && meth != "DELETE" && meth != "PATCH" {
		fmt.Fprintln(os.Stderr, "error: method must be GET/POST/PUT/DELETE/PATCH")
		os.Exit(2)
	}

	parsedHeaders := parseHeaders(headers)

	// HTTP client tuned for concurrency
	tr := &http.Transport{
		MaxIdleConns:        *concurrency * 4,
		MaxIdleConnsPerHost: *concurrency * 4,
		IdleConnTimeout:     90 * time.Second,
	}
	client := &http.Client{
		Transport: tr,
		Timeout:   *timeoutS,
	}

	// Channels & counters
	tokens := make(chan struct{}, 10000) // buffer tokens so small bursts allowed
	var total int64
	var success int64
	var failed int64
	var totalLatencyNs int64

	// status code counts map
	statusCounts := make(map[int]int64)
	var statusMu sync.Mutex

	// worker function
	var wg sync.WaitGroup
	worker := func(id int, ctx context.Context) {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-tokens:
				if !ok {
					return
				}
				start := time.Now()
				var reqBody io.Reader
				if (meth == "POST" || meth == "PUT" || meth == "PATCH") && *body != "" {
					reqBody = bytes.NewReader([]byte(*body))
				}
				req, err := http.NewRequestWithContext(ctx, meth, *target, reqBody)
				if err != nil {
					atomic.AddInt64(&failed, 1)
					atomic.AddInt64(&total, 1)
					if *verbose {
						fmt.Printf("[worker %d] request create error: %v\n", id, err)
					}
					continue
				}
				// add headers
				for k, vals := range parsedHeaders {
					for _, v := range vals {
						req.Header.Add(k, v)
					}
				}

				resp, err := client.Do(req)
				lat := time.Since(start)
				atomic.AddInt64(&totalLatencyNs, lat.Nanoseconds())
				atomic.AddInt64(&total, 1)

				if err != nil {
					atomic.AddInt64(&failed, 1)
					if *verbose {
						fmt.Printf("[worker %d] error: %v\n", id, err)
					}
					continue
				}

				// read and drain body (but don't keep it)
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()

				statusMu.Lock()
				statusCounts[resp.StatusCode]++
				statusMu.Unlock()

				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					atomic.AddInt64(&success, 1)
				} else {
					atomic.AddInt64(&failed, 1)
				}
				if *verbose {
					fmt.Printf("[worker %d] %d %s (latency=%s)\n", id, resp.StatusCode, resp.Status, lat)
				}
			}
		}
	}

	// start workers
	ctx, cancel := context.WithCancel(context.Background())
	for i := 0; i < *concurrency; i++ {
		wg.Add(1)
		go worker(i+1, ctx)
	}

	// token producer: produce at rate rps
	// compute interval as time.Duration; handle fractional rates
	intervalNs := float64(time.Second) / *rate
	ticker := time.NewTicker(time.Duration(intervalNs))
	done := make(chan struct{})

	// If duration specified, set up cancel after duration
	if *durationS > 0 {
		go func() {
			time.Sleep(*durationS)
			close(done)
		}()
	}

	// stats reporter
	tickerReport := time.NewTicker(1 * time.Second)
	reportDone := make(chan struct{})
	go func() {
		defer tickerReport.Stop()
		var lastTotal int64
		for {
			select {
			case <-reportDone:
				return
			case <-tickerReport.C:
				nowTotal := atomic.LoadInt64(&total)
				nowSuccess := atomic.LoadInt64(&success)
				nowFailed := atomic.LoadInt64(&failed)
				delta := nowTotal - lastTotal
				lastTotal = nowTotal
				avgLatency := time.Duration(0)
				if nowTotal > 0 {
					avgLatency = time.Duration(atomic.LoadInt64(&totalLatencyNs) / nowTotal)
				}
				fmt.Printf("[stats] rps=%.1f  total=%d  (+%d) success=%d failed=%d avgLat=%s\n",
					float64(delta)/1.0, nowTotal, delta, nowSuccess, nowFailed, avgLatency)
			}
		}
	}()

loop:
	for {
		select {
		case <-done:
			break loop
		case <-tokens: // ensure no accidental pre-fill, put back
			// (this branch will rarely fire because tokens not pre-filled)
		default:
			// produce a token per tick
			select {
			case <-done:
				break loop
			case t := <-ticker.C:
				_ = t
				// push token, non-blocking (drop if buffer full to avoid blocking)
				select {
				case tokens <- struct{}{}:
				default:
				}
			}
		}
	}

	// stop ticker and workers
	ticker.Stop()
	// close tokens so workers finish after consuming
	close(tokens)

	// allow some time for inflight requests (workers) to finish, but also enforce a timeout
	finishCtx, finishCancel := context.WithTimeout(context.Background(), 15*time.Second)
	go func() {
		wg.Wait()
		finishCancel()
	}()
	<-finishCtx.Done()
	cancel() // cancel worker contexts
	// stop stats reporter
	close(reportDone)

	// Summarize
	totalFinal := atomic.LoadInt64(&total)
	successFinal := atomic.LoadInt64(&success)
	failedFinal := atomic.LoadInt64(&failed)
	avgLat := time.Duration(0)
	if totalFinal > 0 {
		avgLat = time.Duration(atomic.LoadInt64(&totalLatencyNs) / totalFinal)
	}

	fmt.Printf("\n=== Summary ===\n")
	fmt.Printf("Target: %s\n", *target)
	fmt.Printf("Method: %s  Rate: %.3f rps  Concurrency: %d\n", meth, *rate, *concurrency)
	if *durationS > 0 {
		fmt.Printf("Duration: %s\n", durationS.String())
	} else {
		fmt.Printf("Duration: (manual stop)\n")
	}
	fmt.Printf("Total requests: %d\n", totalFinal)
	fmt.Printf("Success (2xx): %d\n", successFinal)
	fmt.Printf("Failed (non-2xx or errors): %d\n", failedFinal)
	fmt.Printf("Avg latency: %s\n", avgLat)

	fmt.Println("Status code breakdown:")
	statusMu.Lock()
	for code, cnt := range statusCounts {
		fmt.Printf("  %d -> %d\n", code, cnt)
	}
	statusMu.Unlock()
}

