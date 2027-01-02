package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// deliveryPlatform fails or holds what is sent, as configured.
type deliveryPlatform struct {
	*cujReplyCtxPlatform
	mu       sync.Mutex
	err      error
	attempts []string
	images   int
}

func newDeliveryPlatform(err error) *deliveryPlatform {
	return &deliveryPlatform{cujReplyCtxPlatform: &cujReplyCtxPlatform{stubPlatformEngine: &stubPlatformEngine{n: "test"}}, err: err}
}

func (p *deliveryPlatform) Send(ctx context.Context, rctx any, content string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.attempts = append(p.attempts, content)
	if p.err != nil {
		return p.err
	}
	return p.cujReplyCtxPlatform.Send(ctx, rctx, content)
}

func (p *deliveryPlatform) Reply(ctx context.Context, rctx any, content string) error {
	return p.Send(ctx, rctx, content)
}

func (p *deliveryPlatform) SendImage(context.Context, any, ImageAttachment) error {
	p.images++
	return p.err
}

func (p *deliveryPlatform) tried() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.attempts...)
}

func (p *deliveryPlatform) setErr(err error) {
	p.mu.Lock()
	p.err = err
	p.mu.Unlock()
}

var (
	errTestHeld   = fmt.Errorf("%w: %w", ErrMessageHeld, ErrSendQuotaExhausted)
	errTestBroken = errors.New("chat is gone")
)

func newDeliveryEngine(t *testing.T, p Platform, fail bool) (*Engine, *cujAgent) {
	t.Helper()
	agent := &cujAgent{}
	e := NewEngine("test", agent, []Platform{p}, t.TempDir()+"/sessions.json", LangEnglish)
	t.Cleanup(func() { _ = e.Stop() })
	e.SetFailUndeliveredJobs(fail)
	return e, agent
}

func answer(text string) []Event {
	return []Event{{Type: EventText, Content: text}, {Type: EventResult, Content: text, Done: true}}
}

func TestJobs_UndeliveredResult(t *testing.T) {
	for _, c := range []struct {
		name    string
		sendErr error
		fail    bool
		wantErr bool
	}{
		{"delivered", nil, true, false},
		{"send fails", errTestBroken, true, true},
		{"held for later", errTestHeld, true, true},
		{"send fails, option off", errTestBroken, false, false},
		{"held, option off", errTestHeld, false, false},
	} {
		check := func(t *testing.T, err error) {
			t.Helper()
			if (err != nil) != c.wantErr {
				t.Fatalf("job error = %v, want error: %v", err, c.wantErr)
			}
			if c.wantErr && !errors.Is(err, c.sendErr) {
				t.Errorf("job error %v does not name the cause", err)
			}
		}
		for _, mode := range []string{"reuse", "new_per_run"} {
			t.Run(c.name+"/cron/"+mode, func(t *testing.T) {
				p := newDeliveryPlatform(c.sendErr)
				e, agent := newDeliveryEngine(t, p, c.fail)
				agent.setNextSessionEvents(answer("report"), 0)
				check(t, e.ExecuteCronJob(&CronJob{ID: "c", SessionKey: "test:u", Prompt: "go", SessionMode: mode}))
			})
			t.Run(c.name+"/timer/"+mode, func(t *testing.T) {
				p := newDeliveryPlatform(c.sendErr)
				e, agent := newDeliveryEngine(t, p, c.fail)
				agent.setNextSessionEvents(answer("report"), 0)
				check(t, e.ExecuteTimerJob(&TimerJob{ID: "t", SessionKey: "test:u", Prompt: "go", SessionMode: mode}))
			})
		}
		if runtime.GOOS != "windows" {
			t.Run(c.name+"/shell", func(t *testing.T) {
				e, _ := newDeliveryEngine(t, newDeliveryPlatform(c.sendErr), c.fail)
				check(t, e.ExecuteCronJob(&CronJob{ID: "c", SessionKey: "test:u", Exec: "echo hi"}))
				check(t, e.ExecuteTimerJob(&TimerJob{ID: "t", SessionKey: "test:u", Exec: "echo hi"}))
			})
		}
	}
}

// A failure of one run is not blamed on the next one on the same session, and
// a reply that is silent on purpose is not a failure.
func TestJobs_UndeliveredResultIsPerRun(t *testing.T) {
	p := newDeliveryPlatform(errTestBroken)
	e, agent := newDeliveryEngine(t, p, true)
	agent.setNextSessionEvents(answer("one"), 0)
	job := &TimerJob{ID: "t", SessionKey: "test:u", Prompt: "go"}
	if err := e.ExecuteTimerJob(job); err == nil {
		t.Fatal("undelivered run succeeded")
	}
	p.setErr(nil)
	if err := e.ExecuteTimerJob(job); err != nil {
		t.Fatalf("next run: %v", err)
	}

	p = newDeliveryPlatform(errTestBroken)
	e, agent = newDeliveryEngine(t, p, true)
	agent.setNextSessionEvents(answer("NO_REPLY"), 0)
	if err := e.ExecuteTimerJob(&TimerJob{ID: "t", SessionKey: "test:u", Prompt: "go", Mute: false}); err != nil {
		t.Fatalf("silent run: %v", err)
	}
}

// The scheduler records the failure, which is what a job list shows.
func TestTimerScheduler_UndeliveredRunIsRecordedAsFailed(t *testing.T) {
	store, err := NewTimerStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	e, agent := newDeliveryEngine(t, newDeliveryPlatform(errTestHeld), true)
	agent.setNextSessionEvents(answer("report"), 0)
	ts := NewTimerScheduler(store)
	ts.RegisterEngine("test", e)
	if err := store.Add(&TimerJob{ID: "t", Project: "test", SessionKey: "test:u", Prompt: "go"}); err != nil {
		t.Fatal(err)
	}
	ts.executeJob("t")
	if got := store.Get("t").LastError; !strings.Contains(got, "not delivered") {
		t.Errorf("last_error = %q", got)
	}
}

// Every chunk of a long answer is handed to a platform that holds messages,
// each exactly once.
func TestHeldMessage_LongAnswerIsHeldCompletely(t *testing.T) {
	p := newDeliveryPlatform(errTestHeld)
	e, agent := newDeliveryEngine(t, p, false)
	long := strings.Repeat("a", maxPlatformMessageLen) + strings.Repeat("b", maxPlatformMessageLen) + "c"
	agent.setNextSessionEvents(answer(long), 0)
	if err := e.ExecuteTimerJob(&TimerJob{ID: "t", SessionKey: "test:u", Prompt: "go", Description: "d"}); err != nil {
		t.Fatal(err)
	}
	var got strings.Builder
	for _, s := range p.tried() {
		if !strings.HasPrefix(s, "⏰") {
			got.WriteString(strings.TrimSpace(s))
		}
	}
	if got.String() != long {
		t.Errorf("platform was given %d bytes of %d", got.Len(), len(long))
	}
}

type footerHoldingPlatform struct{ *deliveryPlatform }

func (p *footerHoldingPlatform) SendWithStatusFooter(ctx context.Context, rctx any, content, _ string) error {
	return p.Send(ctx, rctx, content)
}

// A chunk held on the footer path is not sent again through the fallback.
func TestHeldMessage_FooterChunkHasNoFallback(t *testing.T) {
	for _, c := range []struct {
		err          error
		tries, heard int
	}{{errTestHeld, 1, 1}, {errTestBroken, 2, 0}} {
		p := &footerHoldingPlatform{newDeliveryPlatform(c.err)}
		heard := 0
		ok := sendChunksWithStatusFooter(context.Background(), p, "ctx", "body", "footer", func(pl Platform, rctx any, s string) error {
			return pl.Send(context.Background(), rctx, s)
		}, func(error) { heard++ })
		if len(p.tried()) != c.tries || heard != c.heard || ok != (c.err == errTestHeld) {
			t.Errorf("%v: ok %v, %d tries, %d reports; want %d and %d", c.err, ok, len(p.tried()), heard, c.tries, c.heard)
		}
	}
}

// An external send whose text is held still hands over the attachments, and
// tells the caller that nothing has arrived.
func TestSendToSession_HeldTextStillPassesAttachments(t *testing.T) {
	p := newDeliveryPlatform(errTestHeld)
	e, agent := newDeliveryEngine(t, p, false)
	agent.setNextSessionEvents(answer("x"), 0)
	if err := e.ExecuteTimerJob(&TimerJob{ID: "t", SessionKey: "test:u", Prompt: "go"}); err != nil {
		t.Fatal(err)
	}
	err := e.SendToSessionWithAttachments("test:u", "text", []ImageAttachment{{Data: []byte("a")}, {Data: []byte("b")}}, nil, nil, false)
	if !errors.Is(err, ErrMessageHeld) || p.images != 2 {
		t.Errorf("error %v, %d images; want held and 2", err, p.images)
	}
	// The text is held, an attachment is lost: that is a failure, whatever
	// comes after it.
	if err := p2(ErrSendQuotaExhausted, errTestHeld); errors.Is(err, ErrMessageHeld) {
		t.Errorf("lost attachment reported as held: %v", err)
	}
	p.setErr(errTestBroken)
	p.images = 0
	err = e.SendToSessionWithAttachments("test:u", "text", []ImageAttachment{{Data: []byte("a")}}, nil, nil, false)
	if !errors.Is(err, errTestBroken) || p.images != 0 {
		t.Errorf("other failure: error %v, %d images; want it to stop", err, p.images)
	}
}

func p2(errs ...error) error {
	var parts multiPartSend
	_ = parts.check(errTestHeld)
	for _, err := range errs {
		if err := parts.check(err); err != nil {
			return err
		}
	}
	return parts.held
}

// The API answers a held message with 202, so that no caller sends it again;
// every other failure stays an error.
func TestHandleSend_HeldIsAccepted(t *testing.T) {
	for _, c := range []struct {
		err    error
		status int
	}{{nil, http.StatusOK}, {errTestHeld, http.StatusAccepted}, {ErrSendQuotaExhausted, http.StatusInternalServerError}, {errTestBroken, http.StatusInternalServerError}} {
		p := newDeliveryPlatform(nil)
		e, agent := newDeliveryEngine(t, p, false)
		agent.setNextSessionEvents(answer("x"), 0)
		if err := e.ExecuteTimerJob(&TimerJob{ID: "t", SessionKey: "test:u", Prompt: "go"}); err != nil {
			t.Fatal(err)
		}
		p.setErr(c.err)
		rec := httptest.NewRecorder()
		s := &APIServer{engines: map[string]*Engine{"test": e}}
		s.handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", strings.NewReader(`{"session_key":"test:u","message":"digest"}`)))
		if rec.Code != c.status || (c.status == http.StatusAccepted) != strings.Contains(rec.Body.String(), `"held"`) {
			t.Errorf("%v: status %d %s, want %d", c.err, rec.Code, rec.Body, c.status)
		}
		rec = httptest.NewRecorder()
		(&ManagementServer{}).handleProjectSend(rec, httptest.NewRequest(http.MethodPost, "/send", strings.NewReader(`{"session_key":"test:u","message":"digest"}`)), e)
		if (rec.Code == http.StatusOK) != (c.status < 300) || strings.Contains(rec.Body.String(), "message held") != errors.Is(c.err, ErrMessageHeld) {
			t.Errorf("management, %v: status %d %s", c.err, rec.Code, rec.Body)
		}
	}
}

type previewHoldingPlatform struct {
	*deliveryPlatform
	updateErr error
}

func (p *previewHoldingPlatform) SendPreviewStart(context.Context, any, string) (any, error) {
	return "h", nil
}
func (p *previewHoldingPlatform) UpdateMessage(context.Context, any, string) error {
	return p.updateErr
}

// Text committed to a preview that can no longer be updated is handed over as
// a message when the quota ran out, and only then.
func TestStreamPreview_FreezeWithoutQuotaSendsText(t *testing.T) {
	for _, c := range []struct {
		err  error
		want int
	}{{nil, 0}, {errTestBroken, 0}, {ErrSendQuotaExhausted, 1}} {
		p := &previewHoldingPlatform{newDeliveryPlatform(errTestHeld), c.err}
		cfg := DefaultStreamPreviewCfg()
		cfg.MaxChars = 5 // the preview itself is cut short; the message must not be
		sp := newStreamPreview(cfg, p, "ctx", context.Background(), nil)
		sp.previewMsgID = "h"
		sp.fullText = "the whole text"
		sp.freeze()
		if got := p.tried(); len(got) != c.want || (c.want == 1 && got[0] != "the whole text") {
			t.Errorf("update error %v: sent %q, want %d messages", c.err, got, c.want)
		}
	}
}

func TestSendShellJobResult_ProgressUpdateFails(t *testing.T) {
	for _, c := range []struct {
		updateErr error
		fail      bool
		sends     int
	}{{nil, true, 0}, {errTestBroken, false, 0}, {errTestBroken, true, 1}, {ErrSendQuotaExhausted, false, 1}} {
		p := &previewHoldingPlatform{newDeliveryPlatform(nil), c.updateErr}
		e, _ := newDeliveryEngine(t, p, c.fail)
		if err := e.sendShellJobResult(p, "ctx", "h", "out"); err != nil {
			t.Errorf("%+v: %v", c, err)
		}
		if len(p.tried()) != c.sends {
			t.Errorf("%+v: %d messages", c, len(p.tried()))
		}
	}
}

// strictPlatform holds a message unless the caller forbids it.
type strictPlatform struct{ *deliveryPlatform }

func (p *strictPlatform) Send(ctx context.Context, _ any, _ string) error {
	if MayHold(ctx) {
		return errTestHeld
	}
	return ErrSendQuotaExhausted
}

func (p *strictPlatform) SendFile(ctx context.Context, rctx any, _ FileAttachment) error {
	return p.Send(ctx, rctx, "")
}

func TestHandleSend_RequireDelivery(t *testing.T) {
	p := &strictPlatform{newDeliveryPlatform(nil)}
	e, agent := newDeliveryEngine(t, p, false)
	e.SetAttachmentSendEnabled(true)
	agent.setNextSessionEvents(answer("NO_REPLY"), 0)
	if err := e.ExecuteTimerJob(&TimerJob{ID: "t", SessionKey: "test:u", Prompt: "go"}); err != nil {
		t.Fatal(err)
	}
	s := &APIServer{engines: map[string]*Engine{"test": e}}
	for body, want := range map[string]int{
		`{"session_key":"test:u","message":"x"}`:                                                    http.StatusAccepted,
		`{"session_key":"test:u","message":"x","require_delivery":true}`:                            http.StatusInternalServerError,
		`{"session_key":"test:u","files":[{"FileName":"a","Data":"YQ=="}],"require_delivery":true}`: http.StatusInternalServerError,
		`{"session_key":"test:u","tts_text":"x","require_delivery":true}`:                           http.StatusBadRequest,
	} {
		rec := httptest.NewRecorder()
		s.handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", strings.NewReader(body)))
		if rec.Code != want {
			t.Errorf("%s: %d %s, want %d", body, rec.Code, rec.Body, want)
		}
	}
	RegisterAgent(agent.Name(), func(map[string]any) (Agent, error) { return &cujAgent{}, nil })
	body, _ := json.Marshal(map[string]any{"session_key": "test:u", "message": "x", "work_dir": t.TempDir(), "require_delivery": true})
	rec := httptest.NewRecorder()
	s.handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", bytes.NewReader(body)))
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "held") || !strings.Contains(rec.Body.String(), ErrSendQuotaExhausted.Error()) {
		t.Errorf("work dir request: %d %s", rec.Code, rec.Body)
	}
	err := e.sendToSessionInWorkDir(WithoutHold(e.ctx), "test:u", "x", nil, nil, t.TempDir(), nil, false)
	if errors.Is(err, ErrMessageHeld) || !errors.Is(err, ErrSendQuotaExhausted) {
		t.Errorf("work dir send: %v", err)
	}
}
