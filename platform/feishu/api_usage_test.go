package feishu

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/chenhg5/cc-connect/core"
)

// quotaEnv is a platform with api_usage on, a stub API and a hand-set clock.
type quotaEnv struct {
	t      *testing.T
	srv    *quotaStub
	dir    string
	usage  map[string]any
	p      *interactivePlatform
	u      *apiUsage
	clock  time.Time
	alerts [][]string
	// alertErr is what the alert command returns.
	alertErr error
}

// Noon UTC+8 in the middle of a month.
var quotaStart = time.Date(2026, 3, 15, 12, 0, 0, 0, apiQuotaZone)

func newQuotaEnv(t *testing.T, usage map[string]any) *quotaEnv {
	t.Helper()
	e := &quotaEnv{t: t, srv: newQuotaStub(t), dir: t.TempDir(), clock: quotaStart, usage: map[string]any{
		"enabled": true, "alert_command": []any{"notify", "{title}", "{body}"},
	}}
	for k, v := range usage {
		e.usage[k] = v
	}
	e.restart()
	return e
}

// restart builds the platform again from the files, as a new process would.
func (e *quotaEnv) restart() {
	e.t.Helper()
	cfg, err := parseAPIUsageConfig("feishu", quotaOpts(e.dir, e.usage))
	if err != nil {
		e.t.Fatal(err)
	}
	u := newAPIUsage(*cfg)
	u.now = func() time.Time { return e.clock }
	u.runAlert = func(_ context.Context, argv []string) error {
		e.alerts = append(e.alerts, argv)
		return e.alertErr
	}
	u.calibrate() // again, now with the test's clock
	apiUsagesMu.Lock()
	apiUsages[cfg.statePath] = u
	apiUsagesMu.Unlock()
	e.u = u
	e.p = newQuotaPlatform(e.t, e.srv, quotaOpts(e.dir, e.usage)).(*interactivePlatform)
	if e.p.usage != u {
		e.t.Fatal("platform does not use the prepared counter")
	}
	u.platforms = []*Platform{e.p.Platform} // without the background loop
}

func (e *quotaEnv) reply(text string) error {
	return e.p.Reply(context.Background(), quotaChat, text)
}

func (e *quotaEnv) mustReply(text string) {
	e.t.Helper()
	if err := e.reply(text); err != nil {
		e.t.Fatalf("reply %q: %v", text, err)
	}
}

func (e *quotaEnv) mustHold(text string) {
	e.t.Helper()
	if err := e.reply(text); !errors.Is(err, core.ErrMessageHeld) {
		e.t.Fatalf("reply %q = %v, want it held", text, err)
	}
}

func (e *quotaEnv) total() int64 {
	e.u.mu.Lock()
	defer e.u.mu.Unlock()
	return e.u.month(monthOf(e.clock)).Total
}

func (e *quotaEnv) waiting() int {
	e.u.mu.Lock()
	defer e.u.mu.Unlock()
	return len(e.u.outbox.Entries)
}

func (e *quotaEnv) tick() { e.u.tick(context.Background()) }

func (e *quotaEnv) takeAlerts() [][]string {
	a := e.alerts
	e.alerts = nil
	return a
}

func TestCountedAPI(t *testing.T) {
	for _, c := range []struct{ method, path, want string }{
		{"POST", "/open-apis/im/v1/messages", "POST /im/v1/messages"},
		{"PATCH", "/open-apis/im/v1/messages/om_1", "PATCH /im/v1/messages/:id"},
		{"POST", "/open-apis/im/v1/messages/om_1/reactions", "POST /im/v1/messages/:id/reactions"},
		{"DELETE", "/open-apis/im/v1/messages/om_1/reactions/r1", "DELETE /im/v1/messages/:id/reactions/:id"},
		{"GET", "/open-apis/im/v1/messages/om_1/resources/file_1", "GET /im/v1/messages/:id/resources/:id"},
		{"POST", "/open-apis/im/v1/images", "POST /im/v1/images"},
		{"PUT", "/open-apis/cardkit/v1/cards/c1/elements/e1/content", "PUT /cardkit/v1/cards/:id/elements/:id/content"},
		{"GET", "/open-apis/bot/v3/info", "GET /bot/v3/info"},
		{"POST", "/open-apis/some_new_service/v1/things", "POST /some_new_service/v1/things"},
		// exempt
		{"POST", "/open-apis/auth/v3/tenant_access_token/internal", ""},
		{"GET", "/open-apis/authen/v1/user_info", ""},
		{"GET", "/open-apis/contact/v3/users/ou_1", ""},
		{"GET", "/open-apis/event/v1/outbound_ip", ""},
		{"POST", "/open-apis/speech_to_text/v1/speech/file_recognize", ""},
		{"POST", "/open-apis/bot/v2/hook/abc", ""},
		{"POST", "/callback/ws/endpoint", ""},
	} {
		got, ok := countedAPI(c.method, &url.URL{Path: c.path})
		if got != c.want || ok != (c.want != "") {
			t.Errorf("countedAPI(%s %s) = %q, %v; want %q", c.method, c.path, got, ok, c.want)
		}
	}
}

func TestAPIUsage_CountsEveryKindOfCall(t *testing.T) {
	e := newQuotaEnv(t, nil)
	ctx := context.Background()
	id := e.p.addReactionWithEmoji("om_user", "OnIt")
	e.p.removeReaction("om_user", id)
	e.mustReply("text")
	if err := e.p.PatchCardMessage(ctx, "om_new", core.NewCard().Markdown("x").Build()); err != nil {
		t.Fatal(err)
	}
	if err := e.p.SendImage(ctx, quotaChat, core.ImageAttachment{Data: []byte("png")}); err != nil {
		t.Fatal(err)
	}
	if err := e.p.SendFile(ctx, quotaChat, core.FileAttachment{FileName: "a.txt", Data: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.p.downloadResource("om_user", "file_9", "file"); err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{
		"POST /im/v1/messages/:id/reactions":       1,
		"DELETE /im/v1/messages/:id/reactions/:id": 1,
		"POST /im/v1/messages/:id/reply":           3, // text, image, file
		"PATCH /im/v1/messages/:id":                1,
		"POST /im/v1/images":                       1,
		"POST /im/v1/files":                        1,
		"GET /im/v1/messages/:id/resources/:id":    1,
	}
	got := e.u.month(monthOf(e.clock)).APIs
	for api, n := range want {
		if got[api] != n {
			t.Errorf("%s counted %d times, want %d", api, got[api], n)
		}
	}
	if len(got) != len(want) || e.total() != 9 {
		t.Errorf("total %d, per API %v; want 9 over %d APIs", e.total(), got, len(want))
	}
	if e.srv.tokens == 0 {
		t.Error("no token call was made, so the test does not show that they are exempt")
	}
	if n := len(e.srv.take()); int64(n) != e.total() {
		t.Errorf("the API saw %d calls, counted %d", n, e.total())
	}
}

func TestAPIUsage_ExemptCallsDoNotCount(t *testing.T) {
	e := newQuotaEnv(t, nil)
	c := e.u.client(e.srv.Client())
	for _, path := range []string{"/open-apis/contact/v3/users/ou_1", "/open-apis/event/v1/outbound_ip", "/open-apis/im/v1/chats/oc_1"} {
		resp, err := c.Get(e.srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	if n := len(e.srv.take()); n != 3 || e.total() != 1 {
		t.Errorf("%d calls made, %d counted; want 3 and 1 (the chat lookup)", n, e.total())
	}
}

func TestAPIUsage_FailedCallsDoNotCount(t *testing.T) {
	for _, c := range []struct {
		status int
		body   string
		want   int64
	}{
		{400, `{"code":230001,"msg":"param invalid"}`, 0},
		{403, `{"code":230002,"msg":"bot not in chat"}`, 0},
		{500, `{"code":1,"msg":"internal"}`, 0},
		{429, `not json`, 0},
		// The rules only exempt 4xx and 5xx, so this one is counted.
		{200, `{"code":230099,"msg":"card error"}`, 1},
	} {
		e := newQuotaEnv(t, nil)
		e.srv.setRespond(func(apiCall) (int, string) { return c.status, c.body })
		err := e.reply("x")
		if err == nil || errors.Is(err, core.ErrMessageHeld) {
			t.Errorf("%d: error = %v, want an ordinary failure", c.status, err)
		}
		if len(e.srv.take()) == 0 || e.total() != c.want || e.waiting() != 0 {
			t.Errorf("%d %s: counted %d, held %d; want %d and 0", c.status, c.body, e.total(), e.waiting(), c.want)
		}
	}
}

func TestAPIUsage_ConcurrentCallsAllCount(t *testing.T) {
	e := newQuotaEnv(t, nil)
	const workers, each = 16, 10
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range each {
				if err := e.reply("x"); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if e.total() != workers*each {
		t.Errorf("counted %d, want %d", e.total(), workers*each)
	}
	e.restart()
	if e.total() != workers*each {
		t.Errorf("after a restart: %d, want %d", e.total(), workers*each)
	}
}

func TestAPIUsage_NewMonthStartsAtZero(t *testing.T) {
	e := newQuotaEnv(t, map[string]any{"alert_thresholds": []any{int64(2)}})
	e.clock = time.Date(2026, 3, 31, 23, 59, 0, 0, apiQuotaZone)
	e.mustReply("a")
	e.mustReply("b")
	e.tick()
	if n := len(e.takeAlerts()); n != 1 {
		t.Fatalf("%d alerts in March, want 1", n)
	}
	// 16:00 UTC is midnight in UTC+8.
	e.clock = time.Date(2026, 3, 31, 16, 0, 0, 0, time.UTC)
	if e.total() != 0 {
		t.Fatalf("April starts at %d", e.total())
	}
	e.mustReply("c")
	e.tick()
	if n := len(e.takeAlerts()); e.total() != 1 || n != 0 {
		t.Fatalf("April: total %d, %d alerts; want 1 and 0", e.total(), n)
	}
	e.mustReply("d")
	e.tick()
	if n := len(e.takeAlerts()); n != 1 {
		t.Fatalf("%d alerts in April, want 1", n)
	}
	if got := e.u.state.Months["2026-03"].Total; got != 2 {
		t.Errorf("March kept as %d, want 2", got)
	}
}

func TestAPIUsage_ThresholdAlertsOncePerMonth(t *testing.T) {
	e := newQuotaEnv(t, map[string]any{"calibration": "2026-03:6998"})
	e.mustReply("6999")
	e.tick()
	if a := e.takeAlerts(); len(a) != 0 {
		t.Fatalf("alert before the threshold: %v", a)
	}
	e.mustReply("7000")
	e.tick()
	e.tick()
	want := []string{"notify", "feishu API: 7000 calls this month", "Passed the warning line of 7000."}
	if a := e.takeAlerts(); len(a) != 1 || !slices.Equal(a[0], want) {
		t.Fatalf("alerts = %q, want one %q", a, want)
	}
	e.restart()
	e.mustReply("7001")
	e.tick()
	if a := e.takeAlerts(); len(a) != 0 {
		t.Fatalf("repeated after a restart: %v", a)
	}
	e.usage["calibration"] = "2026-03:8999"
	e.restart()
	e.mustReply("9000")
	e.tick()
	if a := e.takeAlerts(); len(a) != 1 || !strings.Contains(a[0][2], "9000") {
		t.Fatalf("alerts at 9000 = %q", a)
	}
}

func TestAPIUsage_PassingTwoThresholdsAtOnceIsOneAlert(t *testing.T) {
	e := newQuotaEnv(t, map[string]any{"calibration": "2026-03:9500"})
	e.tick()
	e.tick()
	if a := e.takeAlerts(); len(a) != 1 || !strings.Contains(a[0][2], "9000") {
		t.Fatalf("alerts = %q, want one for 9000", a)
	}
}

func TestAPIUsage_FailedAlertIsTriedAgain(t *testing.T) {
	e := newQuotaEnv(t, map[string]any{"calibration": "2026-03:7000"})
	e.alertErr = errors.New("exit status 1")
	e.tick()
	e.tick()
	if n := len(e.takeAlerts()); n != 1 {
		t.Fatalf("%d attempts at once, want 1", n)
	}
	e.alertErr = nil
	e.clock = e.clock.Add(alertRetryDelay)
	e.tick()
	e.tick()
	if n := len(e.takeAlerts()); n != 1 {
		t.Fatalf("%d alerts after the retry delay, want 1", n)
	}
}

func TestRunAlertCommand(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("needs a shell script")
	}
	dir := t.TempDir()
	out, script := filepath.Join(dir, "out"), filepath.Join(dir, "notify")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nprintf '%s|' \"$@\" > "+out+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// No shell is involved, so nothing in the text is expanded.
	if err := runAlertCommand(context.Background(), []string{script, "a b", "$(id) `id`"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(out); string(got) != "a b|$(id) `id`|" {
		t.Errorf("command got %q", got)
	}
	if err := runAlertCommand(context.Background(), []string{"false"}); err == nil {
		t.Error("a failing command was reported as successful")
	}
}

func TestAPIUsage_CalibrationAppliesOnce(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.mustReply("a")
	e.usage["calibration"] = "2026-03:6500"
	e.restart()
	if e.total() != 6500 {
		t.Fatalf("total = %d, want 6500", e.total())
	}
	e.mustReply("b")
	e.restart()
	if e.total() != 6501 {
		t.Fatalf("after a restart: %d, want 6501", e.total())
	}
	e.clock = e.clock.AddDate(0, 1, 0)
	e.restart()
	if e.total() != 0 {
		t.Fatalf("March's calibration applied to April: %d", e.total())
	}
}

func TestAPIUsage_UnusableFilesDoNotStopMessages(t *testing.T) {
	t.Run("corrupt", func(t *testing.T) {
		e := newQuotaEnv(t, nil)
		for _, name := range []string{"feishu-api-usage.json", "feishu-api-usage-outbox.json"} {
			if err := os.WriteFile(filepath.Join(e.dir, name), []byte(`{"months": {"2026`), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		e.restart()
		e.mustReply("a")
		if e.total() != 1 {
			t.Errorf("total = %d, want 1", e.total())
		}
		if aside, _ := filepath.Glob(filepath.Join(e.dir, "*.corrupt-*")); len(aside) != 2 {
			t.Errorf("moved aside: %v, want both files", aside)
		}
	})
	t.Run("not writable", func(t *testing.T) {
		e := newQuotaEnv(t, nil)
		blocked := filepath.Join(e.dir, "file")
		if err := os.WriteFile(blocked, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		e.u.cfg.statePath = filepath.Join(blocked, "usage.json")
		e.u.cfg.outboxPath = filepath.Join(blocked, "outbox.json")
		e.mustReply("a")
		e.srv.usedUp()
		e.mustHold("b")
		e.srv.setRespond(nil)
		e.clock = e.clock.Add(defaultProbeInterval)
		e.srv.take()
		e.tick()
		if c := e.srv.take(); len(c) != 1 || !strings.Contains(c[0].text(), "b") || e.waiting() != 0 {
			t.Errorf("resend from memory: calls %v, waiting %d", c, e.waiting())
		}
	})
}

func TestAPIUsage_UsedUpBlocksCountedCallsOnly(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("first")
	e.srv.take()
	e.clock = e.clock.Add(defaultProbeInterval - time.Second)
	e.mustHold("second")
	e.p.addReactionWithEmoji("om_user", "OnIt")
	if _, err := e.p.SendPreviewStart(context.Background(), quotaChat, "preview"); err == nil {
		t.Error("preview reported as sent")
	}
	if c := e.srv.take(); len(c) != 0 {
		t.Errorf("calls during the outage: %v", c)
	}
	if e.waiting() != 2 {
		t.Errorf("%d messages held, want 2 (no preview)", e.waiting())
	}
	resp, err := e.u.client(e.srv.Client()).Get(e.srv.URL + "/open-apis/contact/v3/users/ou_1")
	if err != nil {
		t.Fatalf("exempt call blocked: %v", err)
	}
	_ = resp.Body.Close()
}

// The quota code decides, whatever the HTTP status.
func TestAPIUsage_UsedUpWithStatus200(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.setRespond(func(apiCall) (int, string) { return 200, quotaUsedUpBody })
	e.mustHold("a")
	if e.total() != 0 {
		t.Errorf("a refused call was counted")
	}
}

// A downloaded file that happens to contain the code is just a file.
func TestAPIUsage_DownloadedFileIsNotAnError(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.setRespond(func(apiCall) (int, string) { return 200, quotaUsedUpBody })
	data, err := e.p.downloadResource("om_user", "file_1", "file")
	if err != nil || string(data) != quotaUsedUpBody {
		t.Fatalf("download = %q, %v", data, err)
	}
	if e.u.state.ExhaustedMonth != "" {
		t.Error("the file's content was taken for a refusal")
	}
}

func TestAPIUsage_ProbeEverySixHours(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("m0")
	e.srv.take()
	probes := 0
	for range 24 * 60 / 10 { // a day in steps of 10 minutes
		e.clock = e.clock.Add(10 * time.Minute)
		e.tick()
		probes += len(e.srv.take())
	}
	if probes != 4 {
		t.Errorf("%d calls in a day, want 4 probes", probes)
	}
	if e.waiting() != 1 {
		t.Errorf("held messages: %d, want 1", e.waiting())
	}
	// The outage and the next probe survive a restart.
	e.restart()
	e.clock = e.clock.Add(time.Hour)
	e.mustHold("m1")
	if c := e.srv.take(); len(c) != 0 {
		t.Errorf("call right after a restart: %v", c)
	}
}

func TestAPIUsage_SuccessfulProbeRestoresAtOnce(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("held")
	e.srv.setRespond(nil)
	e.mustHold("still held")
	e.clock = e.clock.Add(defaultProbeInterval)
	e.srv.take()
	e.mustReply("the probe")
	e.mustReply("right after")
	if n := len(e.srv.take()); n != 2 {
		t.Errorf("%d calls, want 2", n)
	}
	e.tick()
	c := e.srv.take()
	if len(c) != 1 || !strings.Contains(c[0].text(), "still held") {
		t.Errorf("resend = %v", c)
	}
}

func TestAPIUsage_OnlyOneProbeAtATime(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("a")
	e.srv.take()
	e.clock = e.clock.Add(defaultProbeInterval)
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() { _ = e.reply(fmt.Sprintf("b%d", i)) })
	}
	wg.Wait()
	if n := len(e.srv.take()); n != 1 {
		t.Errorf("%d calls, want 1", n)
	}
	if e.waiting() != 21 {
		t.Errorf("%d held, want 21", e.waiting())
	}
}

// A probe that is never answered does not stand in the way of the next one.
func TestAPIUsage_UnansweredProbeIsGivenUp(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("a")
	e.clock = e.clock.Add(defaultProbeInterval)
	if ok, probe := e.u.admit(e.clock); !ok || !probe {
		t.Fatal("no probe after the interval")
	}
	e.srv.setRespond(nil)
	e.srv.take()
	e.clock = e.clock.Add(probeTimeout + probeRetryDelay - time.Second)
	e.mustHold("b")
	if n := len(e.srv.take()); n != 0 {
		t.Fatalf("%d calls before the next probe is due", n)
	}
	e.clock = e.clock.Add(time.Second)
	e.mustReply("c")
}

// The client that repeats a call with a fresh token counts too.
func TestAPIUsage_ReplayClientCounts(t *testing.T) {
	e := newQuotaEnv(t, nil)
	n := 0
	e.srv.setRespond(func(apiCall) (int, string) {
		if n++; n <= 2 {
			return 200, `{"code":99991663,"msg":"Invalid access token for authorization"}`
		}
		return 200, `{"code":0,"data":{"message_id":"om_x"}}`
	})
	e.mustReply("x")
	calls := e.srv.take()
	if len(calls) != 3 || int64(len(calls)) != e.total() { // the SDK repeats once by itself, then the replay client
		t.Errorf("%d calls made, %d counted", len(calls), e.total())
	}
}

// A probe that fails for another reason proves nothing either way.
func TestAPIUsage_UnclearProbe(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("a")
	e.srv.setRespond(func(apiCall) (int, string) { return 400, `{"code":230002,"msg":"bot not in chat"}` })
	e.clock = e.clock.Add(defaultProbeInterval)
	if err := e.reply("b"); err == nil || errors.Is(err, core.ErrMessageHeld) {
		t.Fatalf("probe error = %v", err)
	}
	e.srv.take()
	e.mustHold("c")
	if n := len(e.srv.take()); n != 0 {
		t.Fatalf("outage ended by an unrelated error")
	}
	e.srv.setRespond(nil)
	e.clock = e.clock.Add(probeRetryDelay)
	e.mustReply("d")
}

// A call already on its way when the quota ran out must not end the outage.
func TestAPIUsage_LateSuccessDoesNotRestore(t *testing.T) {
	e := newQuotaEnv(t, nil)
	started, release := make(chan struct{}), make(chan struct{})
	e.srv.setRespond(func(c apiCall) (int, string) {
		if strings.Contains(c.Body, "slow") {
			close(started)
			<-release
			return 200, `{"code":0,"data":{"message_id":"om_x"}}`
		}
		return 400, quotaUsedUpBody
	})
	slow := make(chan error, 1)
	go func() { slow <- e.reply("slow") }()
	<-started
	e.mustHold("refused")
	close(release)
	if err := <-slow; err != nil {
		t.Fatal(err)
	}
	e.srv.take()
	e.mustHold("later")
	if n := len(e.srv.take()); n != 0 || e.total() != 1 {
		t.Errorf("%d calls, total %d; want 0 and 1", n, e.total())
	}
}

func TestAPIUsage_NewMonthEndsOutage(t *testing.T) {
	e := newQuotaEnv(t, map[string]any{"probe_interval_mins": int64(100000)})
	e.clock = time.Date(2026, 3, 31, 23, 0, 0, 0, apiQuotaZone)
	e.srv.usedUp()
	e.mustHold("held")
	e.srv.setRespond(nil)
	e.srv.take()
	e.clock = time.Date(2026, 3, 31, 23, 59, 59, 0, apiQuotaZone)
	e.tick()
	if c := e.srv.take(); len(c) != 0 {
		t.Fatalf("call before the month ended: %v", c)
	}
	e.clock = time.Date(2026, 4, 1, 0, 0, 0, 0, apiQuotaZone)
	e.tick()
	if c := e.srv.take(); len(c) != 1 || e.waiting() != 0 {
		t.Fatalf("calls in the new month: %v, waiting %d", c, e.waiting())
	}
	if e.total() != 1 {
		t.Errorf("April total = %d, want the resend", e.total())
	}
}

func TestAPIUsage_UsedUpAlertHasNoContent(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("secret one")
	e.mustHold("secret two")
	e.tick()
	e.tick()
	want := []string{"notify", "feishu API quota used up for this month", "2 messages waiting."}
	if a := e.takeAlerts(); len(a) != 1 || !slices.Equal(a[0], want) {
		t.Fatalf("alerts = %q, want one %q", a, want)
	}
	e.mustHold("secret three")
	e.clock = e.clock.Add(time.Hour)
	e.tick()
	if a := e.takeAlerts(); len(a) != 0 {
		t.Fatalf("reminder too early: %q", a)
	}
	e.clock = e.clock.Add(usedUpReminder)
	e.tick()
	if a := e.takeAlerts(); len(a) != 1 || a[0][2] != "3 messages waiting." {
		t.Fatalf("reminder = %q", a)
	}
}

func TestAPIUsage_BotOpenIDSurvivesOutage(t *testing.T) {
	e := newQuotaEnv(t, nil)
	if id, err := e.p.fetchBotOpenID(); err != nil || id != "ou_bot" {
		t.Fatalf("open_id = %q, %v", id, err)
	}
	e.srv.usedUp()
	e.mustHold("x")
	e.restart()
	e.srv.take()
	id, err := e.p.fetchBotOpenID()
	if err != nil || id != "ou_bot" || len(e.srv.take()) != 0 {
		t.Fatalf("open_id during the outage = %q, %v", id, err)
	}
}

func TestParseAPIUsageConfig(t *testing.T) {
	good := map[string]any{
		"enabled": true, "alert_thresholds": []any{int64(9), int64(3)}, "alert_command": []any{"n", "{title}"},
		"calibration": "2026-12:6500", "probe_interval_mins": int64(30), "outbox_max_items": int64(5),
		"outbox_max_bytes": int64(300000), "tenant": "other",
	}
	cfg, err := parseAPIUsageConfig("lark", quotaOpts("/data", good))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(cfg.thresholds, []int64{3, 9}) || cfg.probeInterval != 30*time.Minute || cfg.outboxMaxItems != 5 ||
		cfg.outboxMaxBytes != 300000 || cfg.statePath != filepath.Join("/data", "lark-api-usage-other.json") {
		t.Errorf("config = %+v", cfg)
	}
	for key, v := range map[string]any{
		"alert_thresholds": "7000", "alert_command": "notify me", "calibration": "6500", "tenant": "../x",
		"probe_interval_mins": int64(0), "outbox_max_items": int64(0), "outbox_max_bytes": int64(10),
	} {
		if _, err := newPlatform("feishu", "http://127.0.0.1:1", quotaOpts(t.TempDir(), map[string]any{"enabled": true, key: v})); err == nil {
			t.Errorf("%s = %v accepted", key, v)
		}
	}
	if _, err := parseAPIUsageConfig("feishu", quotaOpts("", map[string]any{"enabled": true})); err == nil {
		t.Error("accepted without a data directory")
	}
}

// Platforms of one organization share the count, and the background loop runs
// from the first Start to the last Stop.
func TestAPIUsage_SharedByPlatforms(t *testing.T) {
	srv, dir := newQuotaStub(t), t.TempDir()
	a := newQuotaPlatform(t, srv, quotaOpts(dir, map[string]any{"enabled": true})).(*interactivePlatform)
	b := newQuotaPlatform(t, srv, quotaOpts(dir, map[string]any{"enabled": true})).(*interactivePlatform)
	if a.usage != b.usage {
		t.Fatal("two counters for one file")
	}
	a.usage.start(a.Platform)
	b.usage.start(b.Platform)
	a.usage.stop(a.Platform)
	if a.usage.cancel == nil {
		t.Error("loop stopped while a platform still runs")
	}
	a.usage.stop(b.Platform)
	if a.usage.cancel != nil {
		t.Error("loop still running after the last platform stopped")
	}
}

// The commented example must be a working configuration.
func TestAPIUsage_ExampleConfig(t *testing.T) {
	data, err := os.ReadFile("../../config.example.toml")
	if err != nil {
		t.Fatal(err)
	}
	_, block, ok := strings.Cut(string(data), "# [projects.platforms.options.api_usage]\n")
	if !ok {
		t.Fatal("no api_usage example")
	}
	var lines []string
	for line := range strings.Lines(block) {
		line, commented := strings.CutPrefix(line, "# ")
		if !commented {
			if strings.HasPrefix(line, "#") {
				continue // a continuation of the comment above
			}
			break
		}
		lines = append(lines, line)
	}
	var usage map[string]any
	if _, err := toml.Decode(strings.Join(lines, ""), &usage); err != nil {
		t.Fatal(err)
	}
	cfg, err := parseAPIUsageConfig("feishu", quotaOpts("/data", usage))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.calibration != "2026-12:6500" || len(cfg.alertCommand) != 3 || len(usage) != 8 {
		t.Errorf("config = %+v from %v", cfg, usage)
	}
	// The values shown for the optional settings are the defaults.
	def, err := parseAPIUsageConfig("feishu", quotaOpts("/data", map[string]any{"enabled": true}))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(cfg.thresholds, def.thresholds) || cfg.probeInterval != def.probeInterval ||
		cfg.outboxMaxItems != def.outboxMaxItems || cfg.outboxMaxBytes != def.outboxMaxBytes {
		t.Errorf("example %+v differs from the defaults %+v", cfg, def)
	}
}

var _ http.RoundTripper = (*apiUsageTransport)(nil)
