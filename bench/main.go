// olbench: closed-loop load generator for Open Loop (stdlib only).
//
//	olbench -mode http      -bases a,b -c 32 -d 10s -method GET -path /api/v1/loops/{id} -ids ids.txt
//	olbench -mode lifecycle -bases a,b -c 8  -d 20s -routing same|random -out ids.txt
//	olbench -mode sse       -bases a,b -c 500 -d 20s -ids ids.txt
//
// Every run prints one JSON line.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	mode    = flag.String("mode", "http", "http|lifecycle|sse")
	basesF  = flag.String("bases", "http://127.0.0.1:8080", "comma separated replica origins")
	conc    = flag.Int("c", 8, "concurrency")
	dur     = flag.Duration("d", 10*time.Second, "duration")
	method  = flag.String("method", "GET", "")
	path    = flag.String("path", "/healthz", "path; {id} is replaced by a loop id")
	body    = flag.String("body", "", "JSON body; {n} is replaced by a counter")
	idsF    = flag.String("ids", "", "file with loop ids")
	idMode  = flag.String("idmode", "random", "random|single|own (own: worker i uses ids[i])")
	routing = flag.String("routing", "random", "random|same|sticky (sticky: replica by loop id)")
	label   = flag.String("label", "", "")
	out     = flag.String("out", "", "lifecycle: append created loop ids here")
	cadence = flag.Int("cadence", 0, "lifecycle: cadence_seconds for created loops")
	steps   = flag.String("steps", "full", "lifecycle: full|create (create only)")
	timeout = flag.Duration("timeout", 60*time.Second, "per request timeout")
)

var bases []string
var client *http.Client

type rec struct {
	mu   sync.Mutex
	lat  map[string][]float64
	code map[string]map[int]int
	errs map[string]string
}

func newRec() *rec {
	return &rec{lat: map[string][]float64{}, code: map[string]map[int]int{}, errs: map[string]string{}}
}

func (r *rec) add(step string, ms float64, code int, sample string) {
	r.mu.Lock()
	r.lat[step] = append(r.lat[step], ms)
	if r.code[step] == nil {
		r.code[step] = map[int]int{}
	}
	r.code[step][code]++
	if code < 200 || code >= 300 {
		k := fmt.Sprintf("%s/%d", step, code)
		if _, ok := r.errs[k]; !ok {
			if len(sample) > 300 {
				sample = sample[:300]
			}
			r.errs[k] = sample
		}
	}
	r.mu.Unlock()
}

func pct(v []float64, p float64) float64 {
	if len(v) == 0 {
		return 0
	}
	i := int(float64(len(v)-1) * p)
	return float64(int(v[i]*100)) / 100
}

func (r *rec) summary(elapsed float64) map[string]any {
	res := map[string]any{}
	for step, v := range r.lat {
		sort.Float64s(v)
		ok := 0
		codes := map[string]int{}
		for c, n := range r.code[step] {
			codes[fmt.Sprint(c)] = n
			if c >= 200 && c < 300 {
				ok += n
			}
		}
		res[step] = map[string]any{
			"n": len(v), "ok": ok, "rps": float64(int(float64(len(v))/elapsed*10)) / 10,
			"ok_rps": float64(int(float64(ok)/elapsed*10)) / 10,
			"p50":    pct(v, 0.50), "p90": pct(v, 0.90), "p99": pct(v, 0.99), "max": pct(v, 1), "codes": codes,
		}
	}
	return res
}

func do(r *rec, step, base, m, p string, b []byte) (int, []byte) {
	var rd io.Reader
	if b != nil {
		rd = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(m, base+p, rd)
	if b != nil {
		req.Header.Set("content-type", "application/json")
	}
	t0 := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		r.add(step, float64(time.Since(t0).Microseconds())/1000, 0, err.Error())
		return 0, nil
	}
	data, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	r.add(step, float64(time.Since(t0).Microseconds())/1000, resp.StatusCode, string(data))
	return resp.StatusCode, data
}

func readIDs() []string {
	if *idsF == "" {
		return nil
	}
	raw, err := os.ReadFile(*idsF)
	if err != nil {
		panic(err)
	}
	return strings.Fields(string(raw))
}

func baseFor(rng *rand.Rand, id string, fixed int) string {
	switch *routing {
	case "same":
		return bases[fixed%len(bases)]
	case "sticky":
		h := 0
		for _, c := range id {
			h = h*31 + int(c)
		}
		if h < 0 {
			h = -h
		}
		return bases[h%len(bases)]
	}
	return bases[rng.Intn(len(bases))]
}

func runHTTP() map[string]any {
	ids := readIDs()
	r := newRec()
	var n int64
	deadline := time.Now().Add(*dur)
	var wg sync.WaitGroup
	t0 := time.Now()
	for i := 0; i < *conc; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(i) + 1))
			for time.Now().Before(deadline) {
				id := ""
				if len(ids) > 0 {
					switch *idMode {
					case "single":
						id = ids[0]
					case "own":
						id = ids[i%len(ids)]
					default:
						id = ids[rng.Intn(len(ids))]
					}
				}
				p := strings.ReplaceAll(*path, "{id}", id)
				var b []byte
				if *body != "" {
					k := atomic.AddInt64(&n, 1)
					b = []byte(strings.ReplaceAll(strings.ReplaceAll(*body, "{n}", fmt.Sprint(k)), "{id}", id))
				}
				do(r, "req", baseFor(rng, id, i), *method, p, b)
			}
		}(i)
	}
	wg.Wait()
	return map[string]any{"steps": r.summary(time.Since(t0).Seconds()), "errors": r.errs}
}

func jget(data []byte, keys ...string) string {
	var v any
	if json.Unmarshal(data, &v) != nil {
		return ""
	}
	for _, k := range keys {
		m, ok := v.(map[string]any)
		if !ok {
			return ""
		}
		v = m[k]
	}
	s, _ := v.(string)
	return s
}

func runLifecycle() map[string]any {
	r := newRec()
	deadline := time.Now().Add(*dur)
	var wg sync.WaitGroup
	var done, failed int64
	var idsMu sync.Mutex
	var created []string
	t0 := time.Now()
	for i := 0; i < *conc; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(i) + 1))
			for k := 0; time.Now().Before(deadline); k++ {
				cyc0 := time.Now()
				fixed := rng.Intn(len(bases))
				b := func(id string) string { return baseFor(rng, id, fixed) }
				j := func(v any) []byte { x, _ := json.Marshal(v); return x }
				st, data := do(r, "1_loop_create", b(""), "POST", "/api/v1/loops", j(map[string]any{
					"name": fmt.Sprintf("bench %d-%d-%d", i, k, time.Now().UnixNano()), "repo": "acme/storefront", "template": "custom",
					"metric_name": "checkout_conversion_bps", "metric_unit": "bps", "target_value": 450, "baseline_value": 320,
					"cadence_seconds": *cadence,
				}))
				id := jget(data, "loop", "id")
				if st != 201 || id == "" {
					atomic.AddInt64(&failed, 1)
					time.Sleep(50 * time.Millisecond)
					continue
				}
				idsMu.Lock()
				created = append(created, id)
				idsMu.Unlock()
				if *steps == "create" {
					atomic.AddInt64(&done, 1)
					continue
				}
				lp := "/api/v1/loops/" + id
				ok := func(st, want int) bool {
					if st != want {
						atomic.AddInt64(&failed, 1)
						return false
					}
					return true
				}
				st, _ = do(r, "2_signal_ingest", b(id), "POST", lp+"/signals", j(map[string]any{
					"summary": "Measured mobile checkout conversion at 325 bps", "metrics": map[string]int{"checkout_conversion_bps": 325}, "severity": "warn"}))
				if !ok(st, 201) {
					continue
				}
				st, _ = do(r, "3_suggestion_create", b(id), "POST", lp+"/suggestions", j(map[string]any{
					"title": "Collapse shipping and payment", "rationale": "28% mobile drop-off on shipping confirmation",
					"expected_impact": "Lift conversion to 460+ bps", "confidence_pct": 89}))
				if !ok(st, 201) {
					continue
				}
				st, _ = do(r, "4_solution_create", b(id), "POST", lp+"/solutions", j(map[string]any{
					"title": "Inline express payment selector", "summary": "Render saved address and express payment inline.",
					"tradeoffs": "Keeps fallback behind toggle.", "files_scope": []string{"src/checkout/Summary.tsx"},
					"verification_plan": "Run checkout E2E suite."}))
				if !ok(st, 201) {
					continue
				}
				st, data = do(r, "5_advance_build", b(id), "POST", lp+"/advance", nil)
				run := jget(data, "run", "id")
				if !ok(st, 200) || run == "" {
					continue
				}
				st, _ = do(r, "6_run_report_pr", b(id), "POST", lp+"/runs/"+run+"/pr", j(map[string]any{
					"pr_url": "dry-run://acme/storefront/pull/1", "pr_number": 1, "test_summary": "64 tests passed"}))
				if !ok(st, 200) {
					continue
				}
				st, _ = do(r, "7_advance_merge", b(id), "POST", lp+"/advance", nil)
				if !ok(st, 200) {
					continue
				}
				st, _ = do(r, "8_signal_post_merge", b(id), "POST", lp+"/signals", j(map[string]any{
					"summary": "Post-merge conversion rose to 472 bps", "metrics": map[string]int{"checkout_conversion_bps": 472}, "severity": "info"}))
				if !ok(st, 201) {
					continue
				}
				st, data = do(r, "9_reflection_create", b(id), "POST", lp+"/reflections", j(map[string]any{
					"learning": "Single-sheet checkout cut drop-off.", "next_action": "Converged."}))
				if !ok(st, 201) {
					continue
				}
				if jget(data, "loop", "stage") != "converged" {
					atomic.AddInt64(&failed, 1)
					r.add("9_not_converged", 0, 599, string(data))
					continue
				}
				r.add("0_full_cycle", float64(time.Since(cyc0).Microseconds())/1000, 200, "")
				atomic.AddInt64(&done, 1)
			}
		}(i)
	}
	wg.Wait()
	el := time.Since(t0).Seconds()
	if *out != "" {
		f, _ := os.OpenFile(*out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		f.WriteString(strings.Join(created, "\n") + "\n")
		f.Close()
	}
	return map[string]any{"cycles_ok": done, "cycles_failed": failed, "cycles_per_s": float64(int(float64(done)/el*100)) / 100,
		"loops_created": len(created), "steps": r.summary(el), "errors": r.errs}
}

// sse: open -c streams spread over replicas, then post signals to ids (one every 100 ms,
// routed per -routing) and measure delivery ratio and server-stamp -> receipt latency.
func runSSE() map[string]any {
	ids := readIDs()
	r := newRec()
	var connected, connFail, events int64
	var latMu sync.Mutex
	var lats []float64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	sseClient := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 0, DisableKeepAlives: true,
		DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext}}
	tc := time.Now()
	var ready sync.WaitGroup
	for i := 0; i < *conc; i++ {
		wg.Add(1)
		ready.Add(1)
		go func(i int) {
			defer wg.Done()
			req, _ := http.NewRequest("GET", bases[i%len(bases)]+"/api/v1/events", nil)
			resp, err := sseClient.Do(req)
			if err != nil || resp.StatusCode != 200 {
				atomic.AddInt64(&connFail, 1)
				ready.Done()
				return
			}
			atomic.AddInt64(&connected, 1)
			ready.Done()
			go func() { <-stop; resp.Body.Close() }()
			sc := bufio.NewScanner(resp.Body)
			sc.Buffer(make([]byte, 1<<20), 1<<24)
			for sc.Scan() {
				line := sc.Text()
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				var ev struct {
					Kind string `json:"kind"`
					At   int64  `json:"at_ms"`
				}
				if json.Unmarshal([]byte(line[6:]), &ev) != nil {
					continue
				}
				atomic.AddInt64(&events, 1)
				d := float64(time.Now().UnixMilli() - ev.At)
				latMu.Lock()
				lats = append(lats, d)
				latMu.Unlock()
			}
		}(i)
	}
	ready.Wait()
	connectS := time.Since(tc).Seconds()
	time.Sleep(time.Second)
	rng := rand.New(rand.NewSource(7))
	deadline := time.Now().Add(*dur)
	writes := 0
	for time.Now().Before(deadline) && len(ids) > 0 {
		id := ids[writes%len(ids)]
		st, _ := do(r, "signal_ingest", baseFor(rng, id, 0), "POST", "/api/v1/loops/"+id+"/signals",
			[]byte(`{"summary":"sse probe","metrics":{"checkout_conversion_bps":330},"severity":"info"}`))
		if st == 201 {
			writes++
		}
		time.Sleep(100 * time.Millisecond)
	}
	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()
	sort.Float64s(lats)
	per := 0.0
	if writes > 0 && connected > 0 {
		per = float64(events) / float64(writes) / float64(connected)
	}
	return map[string]any{"connected": connected, "connect_failed": connFail, "connect_s": connectS, "writes_ok": writes,
		"events_received": events, "events_per_write_per_conn": float64(int(per*100)) / 100,
		"delivery_ms": map[string]any{"p50": pct(lats, 0.5), "p90": pct(lats, 0.9), "p99": pct(lats, 0.99), "max": pct(lats, 1)},
		"steps":       r.summary(dur.Seconds()), "errors": r.errs}
}

func main() {
	flag.Parse()
	bases = strings.Split(*basesF, ",")
	client = &http.Client{Timeout: *timeout, Transport: &http.Transport{
		MaxIdleConns: 4096, MaxIdleConnsPerHost: 4096, MaxConnsPerHost: 0,
		DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext}}
	var res map[string]any
	switch *mode {
	case "lifecycle":
		res = runLifecycle()
	case "sse":
		res = runSSE()
	default:
		res = runHTTP()
	}
	res["label"] = *label
	res["mode"] = *mode
	res["c"] = *conc
	res["d_s"] = dur.Seconds()
	res["routing"] = *routing
	res["replicas"] = len(bases)
	o, _ := json.Marshal(res)
	fmt.Println(string(o))
}
