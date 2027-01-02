package feishu

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// Feishu limits how many OpenAPI calls all custom apps of an organization may
// make together in a calendar month (10,000 on the free plan). Past the limit
// every counted call fails with code 99991403 until the next month.
//
// With [projects.platforms.options.api_usage] enabled, the platform counts its
// own calls, warns before the limit, and once the limit is hit stops calling
// and keeps outgoing messages in a file until the quota is back (see
// api_outbox.go). Without that table none of this code runs.
//
// What counts, following Feishu's published rules:
//
//   - a 2xx response of any API not in exemptAPIServices counts;
//   - a 4xx or 5xx response does not ("a failed call that returns a 4xx/5xx
//     error code does not use the quota");
//   - the rules do not say whether HTTP 200 with a non-zero body code counts.
//     It is counted: an early warning is better than a late one;
//   - a request that got no response is not counted, though Feishu may have
//     processed it.
//
// Calls made by other programs of the same organization are not seen here, so
// the count is a lower bound; "calibration" sets it to the number shown in the
// admin console.

// apiQuotaExhaustedCode is the body code of a call refused because the
// organization has used up its monthly calls.
const apiQuotaExhaustedCode = 99991403

// exemptAPIServices are the services (first path segment after /open-apis/)
// that do not use the quota: authentication, event subscription, contacts,
// HR, hiring, performance, access control, app engine, AI and the agent
// builder. Everything else, including services unknown here, counts.
var exemptAPIServices = map[string]bool{
	"auth": true, "authen": true,
	"event":   true,
	"contact": true,
	"corehr":  true, "ehr": true,
	"hire":        true,
	"performance": true,
	"acs":         true,
	"apaas":       true,
	"aily":        true,
	"document_ai": true, "optical_char_recognition": true, "speech_to_text": true, "translation": true,
}

// apiQuotaZone is the time zone of the monthly reset. Feishu documents "the
// 1st of the next month" without a zone or an hour; if this is wrong, the
// probes find out within one probe interval.
var apiQuotaZone = time.FixedZone("UTC+8", 8*60*60)

const (
	defaultProbeInterval  = 6 * time.Hour
	probeRetryDelay       = 5 * time.Minute // after a probe that got no clear answer
	probeTimeout          = 2 * time.Minute // a probe without an answer by then has failed
	usageTickInterval     = 30 * time.Second
	alertTimeout          = 30 * time.Second
	alertRetryDelay       = 10 * time.Minute
	usedUpReminder        = 6 * time.Hour    // between "N waiting" alerts while N grows
	outboxNearlyFull      = 80               // percent
	dropAlertInterval     = 30 * time.Minute // between "N messages dropped" alerts
	refusedListed         = 10               // refused messages named in one alert
	usageMonthsKept       = 12
	defaultOutboxItems    = 500
	defaultOutboxBytes    = 2 << 20
	minOutboxBytes        = 256 << 10
	quotaResponseMaxBytes = 64 << 10 // an error response is far smaller
)

// errAPIQuotaExhausted is the error of a counted call that was refused by
// Feishu, or not made at all, because the monthly quota is used up. It has the
// form of Feishu's own errors, so that a log search for "code=N " finds both.
var errAPIQuotaExhausted = fmt.Errorf("code=%d msg=%w", apiQuotaExhaustedCode, core.ErrSendQuotaExhausted)

type apiUsageConfig struct {
	name           string // platform name, for alerts and logs
	statePath      string
	outboxPath     string
	thresholds     []int64 // ascending
	alertCommand   []string
	calibration    string // "YYYY-MM:calls"
	probeInterval  time.Duration
	outboxMaxItems int
	outboxMaxBytes int
	language       core.Language
}

var (
	calibrationRe = regexp.MustCompile(`^(\d{4}-(?:0[1-9]|1[0-2])):(\d{1,15})$`)
	tenantRe      = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

// parseAPIUsageConfig reads the api_usage table of the platform options. It
// returns nil when the feature is not enabled.
func parseAPIUsageConfig(name string, opts map[string]any) (*apiUsageConfig, error) {
	raw, ok := opts["api_usage"].(map[string]any)
	if !ok {
		if opts["api_usage"] != nil {
			return nil, fmt.Errorf("%s: api_usage must be a table", name)
		}
		return nil, nil
	}
	if enabled, _ := raw["enabled"].(bool); !enabled {
		return nil, nil
	}
	bad := func(key string, v any) error {
		return fmt.Errorf("%s: invalid api_usage.%s: %v", name, key, v)
	}
	dataDir, _ := opts["cc_data_dir"].(string)
	if dataDir == "" {
		return nil, fmt.Errorf("%s: api_usage needs a data directory", name)
	}
	cfg := &apiUsageConfig{
		name:           name,
		thresholds:     []int64{7000, 9000},
		probeInterval:  defaultProbeInterval,
		outboxMaxItems: defaultOutboxItems,
		outboxMaxBytes: defaultOutboxBytes,
	}
	lang, _ := opts["cc_language"].(string)
	cfg.language = core.NormalizeLanguageString(lang)
	if cfg.language == core.LangAuto && name == "feishu" {
		// There is no user message to detect the language from.
		cfg.language = core.LangChinese
	}

	base := name + "-api-usage"
	if v, ok := raw["tenant"]; ok {
		s, _ := v.(string)
		if !tenantRe.MatchString(s) {
			return nil, bad("tenant", v)
		}
		base += "-" + s
	}
	cfg.statePath = filepath.Join(dataDir, base+".json")
	cfg.outboxPath = filepath.Join(dataDir, base+"-outbox.json")

	if v, ok := raw["alert_thresholds"]; ok {
		list, isList := v.([]any)
		if !isList {
			return nil, bad("alert_thresholds", v)
		}
		cfg.thresholds = nil
		for _, item := range list {
			n, err := coerceMilliseconds(item)
			if err != nil || n <= 0 {
				return nil, bad("alert_thresholds", item)
			}
			cfg.thresholds = append(cfg.thresholds, n)
		}
		slices.Sort(cfg.thresholds)
	}
	if v, ok := raw["alert_command"]; ok {
		list, isList := v.([]any)
		if !isList {
			return nil, bad("alert_command", "want a list: program, then arguments")
		}
		for _, item := range list {
			s, isString := item.(string)
			if !isString {
				return nil, bad("alert_command", "every item must be a string")
			}
			cfg.alertCommand = append(cfg.alertCommand, s)
		}
		if len(cfg.alertCommand) > 0 && cfg.alertCommand[0] == "" {
			return nil, bad("alert_command", "the program is empty")
		}
	}
	if v, ok := raw["calibration"]; ok {
		s, _ := v.(string)
		if s != "" && !calibrationRe.MatchString(s) {
			return nil, bad("calibration", fmt.Sprintf("%v (want \"YYYY-MM:calls\")", v))
		}
		cfg.calibration = s
	}
	for _, opt := range []struct {
		key string
		min int64
		set func(int64)
	}{
		{"probe_interval_mins", 1, func(n int64) { cfg.probeInterval = time.Duration(n) * time.Minute }},
		{"outbox_max_items", 1, func(n int64) { cfg.outboxMaxItems = int(n) }},
		{"outbox_max_bytes", minOutboxBytes, func(n int64) { cfg.outboxMaxBytes = int(n) }},
	} {
		v, ok := raw[opt.key]
		if !ok {
			continue
		}
		n, err := coerceMilliseconds(v)
		if err != nil || n < opt.min || n > 1<<31-1 {
			return nil, bad(opt.key, fmt.Sprintf("%v (minimum %d)", v, opt.min))
		}
		opt.set(n)
	}
	return cfg, nil
}

type monthUsage struct {
	// Total is the number of calls used this month: counted here, plus what
	// calibration added.
	Total int64 `json:"total"`
	// APIs is what was counted here, per API.
	APIs map[string]int64 `json:"apis"`
	// Alerted lists the thresholds already announced this month.
	Alerted []int64 `json:"alerted,omitempty"`
}

// apiUsageState is the content of the state file.
type apiUsageState struct {
	Months map[string]*monthUsage `json:"months"`

	// ExhaustedMonth is the month whose quota is used up, "" when it is not.
	ExhaustedMonth string    `json:"exhausted_month,omitempty"`
	ExhaustedAt    time.Time `json:"exhausted_at,omitzero"`
	NextProbe      time.Time `json:"next_probe,omitzero"`
	// UsedUpAlertAt and UsedUpAlertCount describe the last "quota used up, N
	// waiting" alert of this outage.
	UsedUpAlertAt    time.Time `json:"used_up_alert_at,omitzero"`
	UsedUpAlertCount int       `json:"used_up_alert_count,omitempty"`

	// Calibration is the last calibration applied, so that a restart does not
	// apply it again on top of the calls counted since.
	Calibration string `json:"calibration,omitempty"`
	// BotOpenIDs caches the bot's own open_id per app: a restart during an
	// outage cannot ask for it, and group messages need it.
	BotOpenIDs map[string]string `json:"bot_open_ids,omitempty"`
}

// apiUsage counts the calls of one organization and holds its outbox. All
// platforms of the process with the same state file share one.
type apiUsage struct {
	now      func() time.Time
	runAlert func(ctx context.Context, argv []string) error

	mu         sync.Mutex
	cfg        apiUsageConfig
	state      apiUsageState
	outbox     apiOutbox
	nextAlert  time.Time            // after a failed alert
	flushRetry map[string]time.Time // per outbox target, after a failed resend
	flushDelay map[string]time.Duration
	saveFailed map[string]bool // per file, to log a broken disk once

	saveMu sync.Mutex // one writer at a time; taken before mu
	tickMu sync.Mutex // one alert and resend round at a time

	runMu     sync.Mutex
	platforms []*Platform
	cancel    context.CancelFunc
	done      chan struct{}
}

var (
	apiUsagesMu sync.Mutex
	apiUsages   = map[string]*apiUsage{} // key: state file path
)

// sharedAPIUsage returns the counter for cfg's state file, creating it on
// first use.
func sharedAPIUsage(cfg apiUsageConfig) *apiUsage {
	apiUsagesMu.Lock()
	defer apiUsagesMu.Unlock()
	if u := apiUsages[cfg.statePath]; u != nil {
		u.reconfigure(cfg)
		return u
	}
	u := newAPIUsage(cfg)
	apiUsages[cfg.statePath] = u
	return u
}

func newAPIUsage(cfg apiUsageConfig) *apiUsage {
	u := &apiUsage{
		now:        time.Now,
		runAlert:   runAlertCommand,
		cfg:        cfg,
		flushRetry: map[string]time.Time{},
		flushDelay: map[string]time.Duration{},
		saveFailed: map[string]bool{},
	}
	loadJSONFile(cfg.name, cfg.statePath, &u.state)
	loadJSONFile(cfg.name, cfg.outboxPath, &u.outbox)
	u.outbox.measure()
	u.calibrate()
	return u
}

func (u *apiUsage) reconfigure(cfg apiUsageConfig) {
	u.mu.Lock()
	changed := !reflect.DeepEqual(u.cfg, cfg)
	u.cfg = cfg
	u.mu.Unlock()
	if changed {
		slog.Warn(cfg.name+": platforms sharing one API usage file have different api_usage settings; the last one applies", "file", cfg.statePath)
		u.calibrate()
	}
}

// loadJSONFile reads path into v. A file that cannot be used is moved aside
// rather than overwritten, and v stays empty.
func loadJSONFile(name, path string, v any) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err == nil {
		if err = json.Unmarshal(data, v); err == nil {
			return
		}
		reflect.ValueOf(v).Elem().SetZero()
	}
	aside := path + ".corrupt-" + time.Now().UTC().Format("20060102T150405.000")
	moveErr := os.Rename(path, aside)
	slog.Error(name+": API usage file is not usable, starting without it", "file", path, "error", err, "moved_to", aside, "move_error", moveErr)
}

func monthOf(t time.Time) string { return t.In(apiQuotaZone).Format("2006-01") }

// month returns the record of month m, creating it and dropping the oldest
// ones as needed. u.mu must be held.
func (u *apiUsage) month(m string) *monthUsage {
	if u.state.Months == nil {
		u.state.Months = map[string]*monthUsage{}
	}
	rec := u.state.Months[m]
	if rec == nil {
		rec = &monthUsage{}
		u.state.Months[m] = rec
		for len(u.state.Months) > usageMonthsKept {
			oldest := m
			for k := range u.state.Months {
				oldest = min(oldest, k)
			}
			delete(u.state.Months, oldest)
			if oldest == m {
				break
			}
		}
	}
	if rec.APIs == nil {
		rec.APIs = map[string]int64{}
	}
	return rec
}

// calibrate applies the configured calibration once, if it is for this month.
func (u *apiUsage) calibrate() {
	u.mu.Lock()
	c := u.cfg.calibration
	m := calibrationRe.FindStringSubmatch(c)
	if m == nil || c == u.state.Calibration || m[1] != monthOf(u.now()) {
		u.mu.Unlock()
		return
	}
	total, _ := strconv.ParseInt(m[2], 10, 64) // the pattern allows 15 digits
	rec := u.month(m[1])
	old := rec.Total
	rec.Total = total
	u.state.Calibration = c
	name := u.cfg.name
	u.mu.Unlock()
	slog.Info(name+": API usage calibrated", "month", m[1], "from", old, "to", total)
	u.saveState()
}

func (u *apiUsage) saveState() {
	u.save(func() (string, any) { return u.cfg.statePath, &u.state })
}

// save writes what pick returns (called with u.mu held). A failure is logged
// and otherwise ignored: counting must not get in the way of messages.
func (u *apiUsage) save(pick func() (path string, v any)) {
	u.saveMu.Lock()
	defer u.saveMu.Unlock()

	u.mu.Lock()
	path, v := pick()
	data, err := json.MarshalIndent(v, "", "  ")
	name := u.cfg.name
	u.mu.Unlock()

	if err == nil {
		err = core.AtomicWriteFile(path, data, 0o600)
	}
	if err == nil {
		// AtomicWriteFile's last resort writes in place and keeps the mode.
		err = os.Chmod(path, 0o600)
	}

	u.mu.Lock()
	failedBefore := u.saveFailed[path]
	u.saveFailed[path] = err != nil
	u.mu.Unlock()
	switch {
	case err != nil && !failedBefore:
		slog.Error(name+": cannot save API usage file; continuing in memory", "file", path, "error", err)
	case err == nil && failedBefore:
		slog.Info(name+": API usage file saved again", "file", path)
	}
}

// exhausted reports whether the quota is used up at now, and forgets an
// outage of an earlier month. u.mu must be held.
func (u *apiUsage) exhausted(now time.Time) bool {
	if u.state.ExhaustedMonth == "" {
		return false
	}
	if monthOf(now) > u.state.ExhaustedMonth {
		u.recovered("new month")
		return false
	}
	return true
}

// recovered ends the outage. u.mu must be held.
func (u *apiUsage) recovered(why string) {
	slog.Info(u.cfg.name+": API quota available again", "reason", why, "exhausted_month", u.state.ExhaustedMonth, "messages_waiting", len(u.outbox.Entries))
	u.state.ExhaustedMonth = ""
	u.state.ExhaustedAt = time.Time{}
	u.state.NextProbe = time.Time{}
	u.state.UsedUpAlertAt = time.Time{}
	u.state.UsedUpAlertCount = 0
}

// probeDue reports whether a call may go out during an outage to see if the
// quota is back. A next probe further away than the interval means the clock
// was changed. u.mu must be held.
func (u *apiUsage) probeDue(now time.Time) bool {
	return !now.Before(u.state.NextProbe) || u.state.NextProbe.Sub(now) > max(u.cfg.probeInterval, probeTimeout+probeRetryDelay)
}

// admit decides whether a counted call may be made. During an outage one call
// per probe interval passes, as the probe; its caller must report the outcome.
func (u *apiUsage) admit(now time.Time) (ok, probe bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if !u.exhausted(now) {
		return true, false
	}
	if !u.probeDue(now) {
		return false, false
	}
	// Until its outcome sets another time. A probe that is never answered
	// counts as one without a clear answer.
	u.state.NextProbe = now.Add(probeTimeout + min(probeRetryDelay, u.cfg.probeInterval))
	return true, true
}

// callSucceeded counts a call made at start. Only a probe ends an outage: any
// other call that succeeds during one was already on its way when it began.
func (u *apiUsage) callSucceeded(api string, start time.Time, probe bool) {
	u.mu.Lock()
	rec := u.month(monthOf(start))
	rec.Total++
	rec.APIs[api]++
	if probe && u.state.ExhaustedMonth != "" {
		u.recovered("probe succeeded")
	}
	u.mu.Unlock()
	u.saveState()
}

// callRefused records that Feishu refused a call for the quota.
func (u *apiUsage) callRefused(start time.Time) {
	u.mu.Lock()
	now := u.now()
	if monthOf(start) != monthOf(now) {
		// Refused for a month that has ended meanwhile.
		u.mu.Unlock()
		return
	}
	starts := u.state.ExhaustedMonth == ""
	if starts {
		// Nothing is tried until the quota is back, so no held message is
		// failing meanwhile: stop the clock of every one, not only of those a
		// resend met the end of the quota with. Set-aside messages keep theirs.
		for _, m := range u.outbox.Entries {
			u.outbox.change(m, func() { m.FailingSince = time.Time{} })
		}
		// Nor is a chat refusing meanwhile: its hour starts again with the
		// first refusal after the outage. AlertedAt stays, to keep one a day.
		for _, c := range u.outbox.Refusing {
			c.Since, c.Last = time.Time{}, time.Time{}
		}
		u.state.ExhaustedAt = now
		slog.Error(u.cfg.name+": monthly API quota used up; holding messages until it is back",
			"code", apiQuotaExhaustedCode, "month", monthOf(now), "calls_counted", u.month(monthOf(now)).Total)
	}
	u.state.ExhaustedMonth = monthOf(now)
	u.state.NextProbe = now.Add(u.cfg.probeInterval)
	u.mu.Unlock()
	if starts {
		// Before the state: should the process stop in between, the next
		// process knows no outage, and its first refusal clears them again.
		u.saveOutbox()
	}
	u.saveState()
}

// probeUnclear records a probe that failed for another reason, which says
// nothing about the quota.
func (u *apiUsage) probeUnclear() {
	u.mu.Lock()
	u.state.NextProbe = u.now().Add(min(probeRetryDelay, u.cfg.probeInterval))
	u.mu.Unlock()
	u.saveState()
}

// allowProbe makes the next call during an outage a probe.
func (u *apiUsage) allowProbe() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if now := u.now(); u.exhausted(now) {
		u.state.NextProbe = now
	}
}

func (u *apiUsage) botOpenID(appID string) string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.state.BotOpenIDs[appID]
}

func (u *apiUsage) rememberBotOpenID(appID, openID string) {
	u.mu.Lock()
	if openID == "" || u.state.BotOpenIDs[appID] == openID {
		u.mu.Unlock()
		return
	}
	if u.state.BotOpenIDs == nil {
		u.state.BotOpenIDs = map[string]string{}
	}
	u.state.BotOpenIDs[appID] = openID
	u.mu.Unlock()
	u.saveState()
}

// countedAPI returns the name a call is counted under, with IDs replaced so
// that the set of names stays small, or false for a call that does not count.
func countedAPI(method string, u *url.URL) (string, bool) {
	_, rest, ok := strings.Cut(u.EscapedPath(), "/open-apis/")
	if !ok {
		return "", false
	}
	segs := strings.Split(strings.Trim(rest, "/"), "/")
	if segs[0] == "" || exemptAPIServices[segs[0]] {
		return "", false
	}
	if strings.HasPrefix(rest, "bot/v2/hook/") {
		return "", false // group webhook
	}
	// /{service}/{version}/{resource}/{id}/{resource}/{id}...
	for i := 3; i < len(segs); i += 2 {
		segs[i] = ":id"
	}
	return method + " /" + strings.Join(segs, "/"), true
}

// apiUsageTransport counts the calls going through base and refuses them
// while the quota is used up.
type apiUsageTransport struct {
	usage *apiUsage
	base  http.RoundTripper
}

// client returns c with its calls counted.
func (u *apiUsage) client(c *http.Client) *http.Client {
	counted := *c
	base := c.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	counted.Transport = &apiUsageTransport{usage: u, base: base}
	return &counted
}

func (t *apiUsageTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	api, counts := countedAPI(req.Method, req.URL)
	if !counts {
		return t.base.RoundTrip(req)
	}
	start := t.usage.now()
	ok, probe := t.usage.admit(start)
	if !ok {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, errAPIQuotaExhausted
	}
	resp, err := t.base.RoundTrip(req)
	switch {
	case err != nil:
		if probe {
			t.usage.probeUnclear()
		}
	case isQuotaExhaustedResponse(req, resp):
		_ = resp.Body.Close()
		t.usage.callRefused(start)
		return nil, errAPIQuotaExhausted
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		t.usage.callSucceeded(api, start, probe)
	case probe:
		t.usage.probeUnclear()
	}
	return resp, err
}

// isQuotaExhaustedResponse looks for the quota code in the response body and
// leaves the body readable from the start.
func isQuotaExhaustedResponse(req *http.Request, resp *http.Response) bool {
	if resp.StatusCode < 300 {
		if !strings.Contains(resp.Header.Get("Content-Type"), "json") {
			return false
		}
		if req.Method == http.MethodGet && isDownloadPath(req.URL.Path) {
			return false // the body is the user's own file, whatever it says
		}
	}
	head, err := io.ReadAll(io.LimitReader(resp.Body, quotaResponseMaxBytes))
	var rest io.Reader = resp.Body
	if err != nil {
		rest = failingReader{err}
	}
	resp.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(head), rest), resp.Body}
	if err != nil || len(head) == quotaResponseMaxBytes {
		return false
	}
	var body struct {
		Code int `json:"code"`
	}
	return json.Unmarshal(head, &body) == nil && body.Code == apiQuotaExhaustedCode
}

func isDownloadPath(path string) bool {
	return strings.Contains(path, "/resources/") ||
		strings.Contains(path, "/im/v1/images/") || strings.Contains(path, "/im/v1/files/")
}

type failingReader struct{ err error }

func (r failingReader) Read([]byte) (int, error) { return 0, r.err }

// start registers p as able to resend held messages of its app, and starts
// the background loop with the first platform.
func (u *apiUsage) start(p *Platform) {
	u.runMu.Lock()
	defer u.runMu.Unlock()
	if slices.Contains(u.platforms, p) {
		return
	}
	u.platforms = append(u.platforms, p)
	if u.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	u.cancel = cancel
	done := make(chan struct{})
	u.done = done
	go func() {
		defer close(done)
		ticker := time.NewTicker(usageTickInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				u.tick(ctx)
			}
		}
	}()
}

// stop unregisters p. With the last platform it ends the background loop and
// waits for it.
func (u *apiUsage) stop(p *Platform) {
	u.runMu.Lock()
	u.platforms = slices.DeleteFunc(u.platforms, func(q *Platform) bool { return q == p })
	if len(u.platforms) > 0 || u.cancel == nil {
		u.runMu.Unlock()
		return
	}
	cancel, done := u.cancel, u.done
	u.cancel, u.done = nil, nil
	u.runMu.Unlock()
	cancel()
	<-done
}

// tick sends due alerts, then held messages if the quota allows.
func (u *apiUsage) tick(ctx context.Context) {
	u.tickMu.Lock()
	defer u.tickMu.Unlock()
	u.sendAlerts(ctx)
	u.flushOutbox(ctx)
}

// sendAlerts announces a threshold passed this month (the highest one, once),
// an outage (when it starts, and again when more messages are waiting), an
// outbox that is nearly full or has dropped messages, and held messages that
// Feishu refused to take or that keep failing, and chats that take nothing. An
// alert counts as sent only when the command succeeded; otherwise it is tried
// again later. Alerts carry numbers, times and chat IDs, never message content.
func (u *apiUsage) sendAlerts(ctx context.Context) {
	now := u.now()
	i18n := func() *core.I18n { return core.NewI18n(u.cfg.language) }

	u.mu.Lock()
	if now.Before(u.nextAlert) {
		u.mu.Unlock()
		return
	}
	type alert struct {
		title, body string
		sent        func() // called with u.mu held
		outbox      bool   // sent changes the outbox file, not the state file
	}
	var due []alert
	if u.exhausted(now) {
		waiting := len(u.outbox.Entries)
		first := u.state.UsedUpAlertAt.IsZero()
		if first || (waiting > u.state.UsedUpAlertCount && now.Sub(u.state.UsedUpAlertAt) >= usedUpReminder) {
			due = append(due, alert{
				title: i18n().Tf(core.MsgAPIUsageUsedUpTitle, u.cfg.name),
				body:  i18n().Tf(core.MsgAPIUsageUsedUpBody, waiting),
				sent: func() {
					u.state.UsedUpAlertAt = now
					u.state.UsedUpAlertCount = waiting
				},
			})
		}
	}
	rec := u.month(monthOf(now))
	total := rec.Total
	var passed []int64
	for _, t := range u.cfg.thresholds {
		if total >= t {
			passed = append(passed, t)
		}
	}
	if len(passed) > 0 && !slices.Contains(rec.Alerted, passed[len(passed)-1]) {
		due = append(due, alert{
			title: i18n().Tf(core.MsgAPIUsageWarnTitle, u.cfg.name, total),
			body:  i18n().Tf(core.MsgAPIUsageWarnBody, passed[len(passed)-1]),
			sent:  func() { rec.Alerted = passed },
		})
	}
	if percent := u.outbox.percentFull(u.cfg.outboxMaxItems, u.cfg.outboxMaxBytes); percent >= outboxNearlyFull && !u.outbox.FullAlerted {
		due = append(due, alert{
			title:  i18n().Tf(core.MsgAPIUsageNearlyFullTitle, u.cfg.name),
			body:   i18n().Tf(core.MsgAPIUsageNearlyFullBody, len(u.outbox.Entries), percent),
			sent:   func() { u.outbox.FullAlerted = true },
			outbox: true,
		})
	}
	if n := u.outbox.DropsUnreported; n > 0 && now.Sub(u.outbox.DropAlertAt) >= dropAlertInterval {
		due = append(due, alert{
			title: i18n().Tf(core.MsgAPIUsageDroppedTitle, u.cfg.name),
			body:  i18n().Tf(core.MsgAPIUsageDroppedBody, n),
			sent: func() {
				u.outbox.DropsUnreported -= n
				u.outbox.DropAlertAt = now
			},
			outbox: true,
		})
	}
	// list names messages by chat, time and error code.
	list := func(head core.MsgKey, messages []*heldMessage) string {
		lines := []string{i18n().Tf(head, len(messages))}
		for i, m := range messages {
			if i == refusedListed {
				lines = append(lines, "…")
				break
			}
			chat := cmp.Or(m.Target.ChatID, m.Target.SessionKey, m.Target.ReplyTo)
			lines = append(lines, fmt.Sprintf("%s, %s, code %d", chat, m.At.In(apiQuotaZone).Format("01-02 15:04"), m.Code))
		}
		return strings.Join(lines, "\n")
	}
	var stuck, refused, aside []*heldMessage
	for _, m := range u.outbox.Entries {
		if m.Stuck && !m.StuckTold {
			stuck = append(stuck, m)
		}
	}
	for _, m := range u.outbox.Rejected {
		switch {
		case m.Reported:
		case m.FailingSince.IsZero():
			refused = append(refused, m)
		default:
			aside = append(aside, m)
		}
	}
	for _, a := range []struct {
		messages    []*heldMessage
		title, head core.MsgKey
		told        func(*heldMessage)
	}{
		{stuck, core.MsgAPIUsageStuckTitle, core.MsgAPIUsageStuckBody, func(m *heldMessage) { m.StuckTold = true }},
		{refused, core.MsgAPIUsageRejectedTitle, core.MsgAPIUsageRejectedBody, func(m *heldMessage) { m.Reported = true }},
		{aside, core.MsgAPIUsageStuckTitle, core.MsgAPIUsageStuckAsideBody, func(m *heldMessage) { m.Reported = true }},
	} {
		if len(a.messages) == 0 {
			continue
		}
		due = append(due, alert{
			title: i18n().Tf(a.title, u.cfg.name),
			body:  list(a.head, a.messages),
			sent: func() {
				for _, m := range a.messages {
					u.outbox.change(m, func() { a.told(m) })
				}
			},
			outbox: true,
		})
	}
	var refusing []*refusingChat
	for _, c := range u.outbox.Refusing {
		if !c.Since.IsZero() && c.Last.Sub(c.Since) >= refusingAlertAfter && c.Last.After(c.AlertedAt) && now.Sub(c.AlertedAt) >= refusingAlertInterval {
			refusing = append(refusing, c)
		}
	}
	if len(refusing) > 0 {
		slices.SortFunc(refusing, func(a, b *refusingChat) int { return a.Since.Compare(b.Since) })
		lines := []string{i18n().Tf(core.MsgAPIUsageRefusingBody, len(refusing))}
		for i, c := range refusing {
			if i == refusedListed {
				lines = append(lines, "…")
				break
			}
			n := 0
			for _, m := range u.outbox.Entries {
				if m.Target.key() == c.Target.key() {
					n++
				}
			}
			chat := cmp.Or(c.Target.ChatID, c.Target.SessionKey, c.Target.ReplyTo)
			lines = append(lines, fmt.Sprintf("%s, %s, code %d, %s", chat, c.Since.In(apiQuotaZone).Format("01-02 15:04"), c.Code, i18n().Tf(core.MsgAPIUsageUsedUpBody, n)))
		}
		due = append(due, alert{
			title: i18n().Tf(core.MsgAPIUsageRefusingTitle, u.cfg.name),
			body:  strings.Join(lines, "\n"),
			sent: func() {
				for _, c := range refusing {
					c.AlertedAt = now
				}
			},
			outbox: true,
		})
	}
	name := u.cfg.name
	command := slices.Clone(u.cfg.alertCommand)
	u.mu.Unlock()

	for _, a := range due {
		slog.Warn(name+": API usage alert", "title", a.title, "body", a.body)
		if len(command) > 0 {
			r := strings.NewReplacer("{title}", a.title, "{body}", a.body)
			argv := make([]string, len(command))
			for i, arg := range command {
				argv[i] = r.Replace(arg)
			}
			actx, cancel := context.WithTimeout(ctx, alertTimeout)
			err := u.runAlert(actx, argv)
			cancel()
			if err != nil {
				slog.Error(name+": API usage alert command failed; will try again", "error", err)
				u.mu.Lock()
				u.nextAlert = now.Add(alertRetryDelay)
				u.mu.Unlock()
				return
			}
		}
		u.mu.Lock()
		a.sent()
		u.mu.Unlock()
		if a.outbox {
			u.saveOutbox()
		} else {
			u.saveState()
		}
	}
}

// runAlertCommand runs argv without a shell. Its output is not logged: it may
// echo credentials the command uses.
func runAlertCommand(ctx context.Context, argv []string) error {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.WaitDelay = 5 * time.Second
	return cmd.Run()
}
