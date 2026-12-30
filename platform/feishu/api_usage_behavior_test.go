package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/chenhg5/cc-connect/core"
)

// The tests in this file use only the constructor, the options and the files,
// so they also run (and fail) on code without api_usage.

// apiCall is a request the stub received, other than for a token.
type apiCall struct {
	Method, Path string
	Body         string
}

// text is the message body of a send or reply.
func (c apiCall) text() string {
	var req struct {
		Content string `json:"content"`
	}
	_ = json.Unmarshal([]byte(c.Body), &req)
	return req.Content
}

// quotaStub is a local stand-in for the Feishu OpenAPI.
type quotaStub struct {
	*httptest.Server

	mu     sync.Mutex
	calls  []apiCall
	tokens int
	// respond overrides the answer to a non-token call; nil means success.
	respond func(c apiCall) (status int, body string)
}

const quotaUsedUpBody = `{"code":99991403,"msg":"This month's API call quota has been exceeded"}`

func newQuotaStub(t *testing.T) *quotaStub {
	t.Helper()
	s := &quotaStub{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		if strings.HasPrefix(r.URL.Path, "/open-apis/auth/") {
			s.mu.Lock()
			s.tokens++
			s.mu.Unlock()
			_, _ = io.WriteString(w, `{"code":0,"msg":"ok","expire":7200,"tenant_access_token":"t-stub"}`)
			return
		}
		body, _ := io.ReadAll(r.Body)
		c := apiCall{Method: r.Method, Path: r.URL.Path, Body: string(body)}
		s.mu.Lock()
		s.calls = append(s.calls, c)
		respond := s.respond
		s.mu.Unlock()
		status, answer := http.StatusOK, `{"code":0,"msg":"ok","data":{"message_id":"om_new","reaction_id":"r1","image_key":"img_1","file_key":"file_1"},"bot":{"open_id":"ou_bot"}}`
		if respond != nil {
			status, answer = respond(c)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *quotaStub) setRespond(f func(apiCall) (int, string)) {
	s.mu.Lock()
	s.respond = f
	s.mu.Unlock()
}

func (s *quotaStub) usedUp() {
	s.setRespond(func(apiCall) (int, string) { return http.StatusBadRequest, quotaUsedUpBody })
}

// take returns the calls since the last take.
func (s *quotaStub) take() []apiCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.calls
	s.calls = nil
	return c
}

func quotaOpts(dir string, usage map[string]any) map[string]any {
	opts := map[string]any{"app_id": "cli_quota", "app_secret": "s", "cc_data_dir": dir, "cc_language": "en"}
	if usage != nil {
		opts["api_usage"] = usage
	}
	return opts
}

func newQuotaPlatform(t *testing.T, srv *quotaStub, opts map[string]any) core.Platform {
	t.Helper()
	p, err := newPlatform("feishu", srv.URL, opts)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

var quotaChat = replyContext{messageID: "om_user", chatID: "oc_a", sessionKey: "feishu:oc_a:ou_u"}

func TestAPIUsage_CountsCallsInDataDir(t *testing.T) {
	srv, dir := newQuotaStub(t), t.TempDir()
	p := newQuotaPlatform(t, srv, quotaOpts(dir, map[string]any{"enabled": true}))
	for range 3 {
		if err := p.Reply(context.Background(), quotaChat, "hi"); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "feishu-api-usage.json"))
	if err != nil {
		t.Fatalf("no usage file: %v", err)
	}
	var f struct {
		Months map[string]struct {
			Total int
			APIs  map[string]int
		}
	}
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	if len(f.Months) != 1 {
		t.Fatalf("months = %v, want one", f.Months)
	}
	for _, m := range f.Months {
		if m.Total != 3 || m.APIs["POST /im/v1/messages/:id/reply"] != 3 {
			t.Fatalf("usage = %+v, want 3 replies", m)
		}
	}
}

func TestAPIUsage_StopsCallingAndKeepsMessagesWhenUsedUp(t *testing.T) {
	srv, dir := newQuotaStub(t), t.TempDir()
	srv.usedUp()
	p := newQuotaPlatform(t, srv, quotaOpts(dir, map[string]any{"enabled": true}))
	for i := range 4 {
		if err := p.Reply(context.Background(), quotaChat, fmt.Sprintf("answer %d", i)); err == nil {
			t.Fatal("reply reported as sent")
		}
	}
	if n := len(srv.take()); n != 1 {
		t.Errorf("%d calls reached the API, want only the first", n)
	}
	path := filepath.Join(dir, "feishu-api-usage-outbox.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("messages were not kept: %v", err)
	}
	for i := range 4 {
		if !strings.Contains(string(data), fmt.Sprintf("answer %d", i)) {
			t.Errorf("outbox lacks message %d", i)
		}
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Errorf("outbox mode = %v, want 0600", fi.Mode().Perm())
	}
}

// Without the option nothing changes: every message still goes to the API,
// the error is the API's own, and no file appears.
func TestAPIUsage_OffChangesNothing(t *testing.T) {
	for name, usage := range map[string]map[string]any{"absent": nil, "disabled": {"enabled": false}} {
		t.Run(name, func(t *testing.T) {
			srv, dir := newQuotaStub(t), t.TempDir()
			srv.usedUp()
			p := newQuotaPlatform(t, srv, quotaOpts(dir, usage))
			for range 3 {
				err := p.Reply(context.Background(), quotaChat, "hi")
				want := "feishu: reply failed code=99991403 msg=This month's API call quota has been exceeded"
				if err == nil || err.Error() != want {
					t.Fatalf("error = %v, want %q", err, want)
				}
			}
			if n := len(srv.take()); n != 3 {
				t.Errorf("%d calls reached the API, want 3", n)
			}
			if files, _ := os.ReadDir(dir); len(files) != 0 {
				t.Errorf("files in the data directory: %v", files)
			}
		})
	}
}
