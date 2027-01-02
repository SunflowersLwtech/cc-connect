package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

func init() { resendPause = 0 }

// backInService ends the outage: the API answers again and a probe is due.
func (e *quotaEnv) backInService() {
	e.srv.setRespond(nil)
	e.srv.take()
	e.clock = e.clock.Add(defaultProbeInterval)
}

func TestAPIOutbox_ResentAsOneMessage(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("alpha")
	e.clock = e.clock.Add(time.Minute)
	e.mustHold("beta")
	e.restart() // the messages come from the file
	e.backInService()
	e.tick()
	calls := e.srv.take()
	if len(calls) != 1 || calls[0].Path != "/open-apis/im/v1/messages" || !strings.Contains(calls[0].Body, "oc_a") {
		t.Fatalf("calls = %v, want one new message in the chat", calls)
	}
	text := calls[0].text()
	for _, want := range []string{"2 messages held", "03-15 12:00", "alpha", "03-15 12:01", "beta"} {
		if !strings.Contains(text, want) {
			t.Errorf("resent message lacks %q: %s", want, text)
		}
	}
	data, err := os.ReadFile(e.u.cfg.outboxPath)
	if err != nil || strings.Contains(string(data), "alpha") || e.waiting() != 0 {
		t.Errorf("outbox after the resend: %s, %v", data, err)
	}
	e.clock = e.clock.Add(time.Hour)
	e.tick()
	if c := e.srv.take(); len(c) != 0 {
		t.Errorf("sent again: %v", c)
	}
}

func TestAPIOutbox_FailedResendKeepsMessages(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("alpha")
	e.backInService()
	e.mustReply("the probe")
	e.srv.setRespond(func(apiCall) (int, string) { return 400, `{"code":230002,"msg":"bot not in chat"}` })
	e.srv.take()
	e.tick()
	e.tick()
	if n := len(e.srv.take()); n != 2 { // the resend, then the notice that shows it is the chat
		t.Errorf("%d calls, want 2 before the retry delay", n)
	}
	data, _ := os.ReadFile(e.u.cfg.outboxPath)
	if e.waiting() != 1 || !strings.Contains(string(data), "alpha") {
		t.Fatalf("message lost by a failed resend: %s", data)
	}
	e.srv.setRespond(nil)
	e.clock = e.clock.Add(flushRetryInitial)
	e.tick()
	if c := e.srv.take(); len(c) != 1 || !strings.Contains(c[0].text(), "alpha") || e.waiting() != 0 {
		t.Errorf("retry: calls %v, waiting %d", c, e.waiting())
	}
}

func TestAPIOutbox_ChatsAreNotMixed(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("for a")
	other := replyContext{messageID: "om_b", chatID: "oc_b", sessionKey: "feishu:oc_b:ou_u"}
	if err := e.p.Send(context.Background(), other, "for b"); !errors.Is(err, core.ErrMessageHeld) {
		t.Fatal(err)
	}
	e.backInService()
	// Chat a cannot be reached; chat b must still get its message.
	e.srv.setRespond(func(c apiCall) (int, string) {
		if strings.Contains(c.Body, "oc_a") {
			return 400, `{"code":230002,"msg":"bot not in chat"}`
		}
		return 200, `{"code":0,"data":{"message_id":"om_x"}}`
	})
	e.mustReplyIn(other, "the probe")
	e.srv.take()
	e.tick()
	for _, c := range e.srv.take() {
		toA, toB := strings.Contains(c.Body, "oc_a"), strings.Contains(c.Body, "oc_b")
		if toA == toB || (toB && !strings.Contains(c.text(), "for b")) || (toA && strings.Contains(c.text(), "for b")) || (toB && strings.Contains(c.text(), "for a")) {
			t.Errorf("wrong content for the chat: %s", c.Body)
		}
	}
	if e.waiting() != 1 || e.u.outbox.Entries[0].Text != "for a" {
		t.Errorf("waiting = %d, want only the message for a", e.waiting())
	}
}

func (e *quotaEnv) mustReplyIn(rc replyContext, text string) {
	e.t.Helper()
	if err := e.p.Reply(context.Background(), rc, text); err != nil {
		e.t.Fatal(err)
	}
}

func TestAPIOutbox_ThreadStaysInThread(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.p.threadIsolation = true
	thread := replyContext{messageID: "om_t1", chatID: "oc_a", sessionKey: "feishu:oc_a:root:om_root"}
	e.srv.usedUp()
	for i, id := range []string{"om_t1", "om_t2"} {
		thread.messageID = id
		if err := e.p.Reply(context.Background(), thread, fmt.Sprintf("in thread %d", i)); !errors.Is(err, core.ErrMessageHeld) {
			t.Fatal(err)
		}
	}
	e.backInService()
	e.tick()
	c := e.srv.take()
	if len(c) != 1 || c[0].Path != "/open-apis/im/v1/messages/om_t2/reply" || !strings.Contains(c[0].Body, `"reply_in_thread":true`) {
		t.Fatalf("calls = %v, want one reply in the thread", c)
	}
}

func TestAPIOutbox_FullDropsOldestAndSaysSo(t *testing.T) {
	e := newQuotaEnv(t, map[string]any{"outbox_max_items": int64(3)})
	e.srv.usedUp()
	for i := range 5 {
		e.mustHold(fmt.Sprintf("message-%d", i))
	}
	if e.waiting() != 3 {
		t.Fatalf("%d held, want 3", e.waiting())
	}
	e.restart()
	e.backInService()
	e.tick()
	c := e.srv.take()
	if len(c) != 1 {
		t.Fatalf("calls = %v", c)
	}
	text := c[0].text()
	if !strings.Contains(text, "2 older messages were dropped") || strings.Contains(text, "message-1") ||
		!strings.Contains(text, "message-2") || !strings.Contains(text, "message-4") {
		t.Errorf("resent: %s", text)
	}
	if len(e.u.outbox.Dropped) != 0 {
		t.Error("dropped count not cleared")
	}
}

func TestAPIOutbox_FileStaysWithinMaxBytes(t *testing.T) {
	e := newQuotaEnv(t, map[string]any{"outbox_max_bytes": int64(minOutboxBytes)})
	e.srv.usedUp()
	for i := range 40 {
		e.mustHold(fmt.Sprintf("%d %s", i, strings.Repeat("字\"\n", 4000)))
	}
	fi, err := os.Stat(e.u.cfg.outboxPath)
	if err != nil {
		t.Fatal(err)
	}
	// The list around the entries is not part of the budget.
	if fi.Size() > minOutboxBytes+1024 || fi.Size() < minOutboxBytes/2 {
		t.Errorf("file has %d bytes, limit %d", fi.Size(), minOutboxBytes)
	}
}

func TestAPIOutbox_LongContentFitsTheAPI(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	long := strings.Repeat("长文\n\"q\" ", 40000) // over any single message
	e.mustHold(long)
	e.mustHold("tail")
	e.backInService()
	e.tick()
	var got strings.Builder
	calls := e.srv.take()
	for _, c := range calls {
		if len(c.Body) > 150<<10 {
			t.Errorf("request of %d bytes", len(c.Body))
		}
		got.WriteString(c.text())
	}
	if n := strings.Count(got.String(), "长文"); n != 40000 || !strings.Contains(got.String(), "tail") || e.waiting() != 0 {
		t.Errorf("%d of 40000 pieces delivered in %d messages, waiting %d", n, len(calls), e.waiting())
	}
}

func TestAPIOutbox_RepeatedSendIsHeldOnce(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("same")
	if err := e.p.SendWithStatusFooter(context.Background(), quotaChat, "same", "model · 5%"); !errors.Is(err, core.ErrMessageHeld) {
		t.Fatal(err)
	}
	if e.waiting() != 1 {
		t.Errorf("%d held, want 1", e.waiting())
	}
	e.clock = e.clock.Add(heldRepeatWindow + time.Second)
	e.mustHold("same")
	if e.waiting() != 2 {
		t.Errorf("a later message with the same text was swallowed")
	}
}

func TestAPIOutbox_CardsAndAttachments(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	ctx := context.Background()
	card := core.NewCard().Title("Title", "blue").Markdown("card body").Build()
	if err := e.p.SendCard(ctx, quotaChat, card); !errors.Is(err, core.ErrMessageHeld) {
		t.Errorf("card: %v", err)
	}
	rich := e.p.BuildRichCard(core.CardStatusDone, "", nil, "rich body", false, "")
	if err := e.p.Send(ctx, quotaChat, rich); !errors.Is(err, core.ErrMessageHeld) {
		t.Errorf("rich card: %v", err)
	}
	err := e.p.SendFile(ctx, quotaChat, core.FileAttachment{FileName: "report.pdf", Data: make([]byte, 3000)})
	if !errors.Is(err, core.ErrSendQuotaExhausted) || errors.Is(err, core.ErrMessageHeld) {
		t.Errorf("file: %v, want a quota error that does not claim the file was kept", err)
	}
	e.backInService()
	e.tick()
	c := e.srv.take()
	if len(c) != 1 {
		t.Fatalf("calls = %v", c)
	}
	for _, want := range []string{"card body", "rich body", "report.pdf (3 KB)"} {
		if !strings.Contains(c[0].text(), want) {
			t.Errorf("resent message lacks %q: %s", want, c[0].text())
		}
	}
	if strings.Contains(c[0].text(), `\"schema\"`) {
		t.Errorf("raw card JSON in the resent message: %s", c[0].text())
	}
}

const auditRefusal = `{"code":230028,"msg":"The messages do NOT pass the audit"}`

// refuse makes the API reject every request containing word.
func (e *quotaEnv) refuse(word string) {
	e.srv.setRespond(func(c apiCall) (int, string) {
		if strings.Contains(c.Body, word) {
			return 400, auditRefusal
		}
		return 200, `{"code":0,"data":{"message_id":"om_x"}}`
	})
}

// newMonth moves the clock past the end of the outage.
func (e *quotaEnv) newMonth() {
	e.srv.take()
	e.takeAlerts()
	e.clock = time.Date(2026, 4, 1, 0, 1, 0, 0, apiQuotaZone)
}

// arrived is the text of the calls that were not refused.
func arrived(calls []apiCall, word string) string {
	var b strings.Builder
	for _, c := range calls {
		if !strings.Contains(c.Body, word) {
			b.WriteString(c.text() + "\n")
		}
	}
	return b.String()
}

// A message the API refuses for its content does not hold up the others: they
// arrive in the same round, and the refused one is kept apart and reported
// once in the chat and once through the alert command.
func TestAPIOutbox_RefusedMessageDoesNotBlockTheChat(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	for _, s := range []string{"decision-1", "POISON", "decision-2"} {
		e.mustHold(s)
	}
	e.newMonth()
	e.refuse("POISON")
	e.tick()
	got := arrived(e.srv.take(), "POISON")
	for _, want := range []string{"3 messages were held", "decision-1", "decision-2", "1 messages could not be delivered"} {
		if strings.Count(got, want) != 1 {
			t.Errorf("%q arrived %d times, want once:\n%s", want, strings.Count(got, want), got)
		}
	}
	e.restart()
	e.tick()
	e.tick()
	want := []string{"notify", "feishu refused held messages", "⚠️ 1 messages could not be delivered: the platform refused their content. They are kept in the outbox file for 30 days.\noc_a, 03-15 12:00, code 230028"}
	if a := e.takeAlerts(); len(a) != 1 || !slices.Equal(a[0], want) {
		t.Errorf("alerts = %q, want one %q", a, want)
	}
	if e.waiting() != 0 || len(e.u.outbox.Rejected) != 1 || e.u.outbox.Rejected[0].Text != "POISON" || e.u.outbox.Rejected[0].Code != 230028 {
		t.Errorf("waiting %d, rejected %+v", e.waiting(), e.u.outbox.Rejected)
	}
	if c := e.srv.take(); len(c) != 0 {
		t.Errorf("sent again: %v", c)
	}
	e.restart() // the report is not repeated by a new process
	e.tick()
	if a := e.takeAlerts(); len(a) != 0 {
		t.Errorf("reported again: %q", a)
	}
	e.clock = e.clock.Add(rejectedKept)
	e.tick()
	if data, _ := os.ReadFile(e.u.cfg.outboxPath); strings.Contains(string(data), "POISON") || e.u.outbox.bytes != 0 {
		t.Errorf("rejected message kept too long: %s (%d bytes)", data, e.u.outbox.bytes)
	}
}

// Finding the culprit takes few calls: they use the quota.
func TestAPIOutbox_RefusedMessageIsFoundByHalving(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	for i := range 64 {
		if i == 20 {
			e.mustHold("POISON")
		}
		e.mustHold(fmt.Sprintf("message-%02d;", i))
	}
	e.newMonth()
	e.refuse("POISON")
	e.tick()
	calls := e.srv.take()
	got := arrived(calls, "POISON")
	for i := range 64 {
		if strings.Count(got, fmt.Sprintf("message-%02d;", i)) != 1 {
			t.Errorf("message %d arrived %d times", i, strings.Count(got, fmt.Sprintf("message-%02d;", i)))
		}
	}
	if len(calls) > 18 {
		t.Errorf("%d calls", len(calls))
	}
}

func TestAPIOutbox_OnlyMessageRefused(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("POISON")
	e.newMonth()
	e.refuse("POISON")
	e.tick()
	e.restart() // it was saved, and counts towards the size of the file
	if e.waiting() != 0 || len(e.u.outbox.Rejected) != 1 || e.u.outbox.bytes < len("POISON") {
		t.Errorf("waiting %d, rejected %d", e.waiting(), len(e.u.outbox.Rejected))
	}
}

// Refused as a card, accepted as plain text.
func TestAPIOutbox_RefusedMarkupGoesOutAsText(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("**bold** decision")
	e.newMonth()
	e.srv.setRespond(func(c apiCall) (int, string) {
		if strings.Contains(c.Body, "decision") && !strings.Contains(c.Body, `"msg_type":"text"`) {
			return 400, `{"code":230099,"msg":"card content"}`
		}
		return 200, `{"code":0,"data":{"message_id":"om_x"}}`
	})
	e.tick()
	c := e.srv.take()
	if last := c[len(c)-1]; !strings.Contains(last.text(), "decision") || !strings.Contains(last.Body, `"msg_type":"text"`) || e.waiting()+len(e.u.outbox.Rejected) != 0 {
		t.Errorf("calls %v, waiting %d, rejected %d", c, e.waiting(), len(e.u.outbox.Rejected))
	}
}

// Failures that say nothing about the messages keep all of them queued:
// a chat that takes nothing, a rate limit, a server error.
func TestAPIOutbox_OtherFailuresSetNothingAside(t *testing.T) {
	for _, c := range []struct {
		status, code, calls int
	}{{400, 230002, 2}, {400, 99991400, 1}, {200, 99991400, 1}, {429, 11232, 1}, {400, 230020, 1}, {500, 230028, 1},
		{400, 230049, 1}, {200, 230049, 1}, {200, 1500, 1}, {200, 2200, 1}, {200, 5000, 1}} {
		e := newQuotaEnv(t, nil)
		e.srv.usedUp()
		e.mustHold("a")
		e.mustHold("b")
		e.newMonth()
		e.srv.setRespond(func(apiCall) (int, string) { return c.status, fmt.Sprintf(`{"code":%d,"msg":"x"}`, c.code) })
		e.tick()
		e.tick()
		if n := len(e.srv.take()); n != c.calls || e.waiting() != 2 || len(e.u.outbox.Rejected) != 0 || e.u.state.ExhaustedMonth != "" {
			t.Errorf("%d/%d: %d calls (want %d), waiting %d, rejected %d, exhausted %q", c.status, c.code, n, c.calls, e.waiting(), len(e.u.outbox.Rejected), e.u.state.ExhaustedMonth)
		}
	}
}

// The quota runs out again halfway: what was not sent stays queued.
func TestAPIOutbox_InterruptedPartsKeepTheRest(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	for _, s := range []string{"one", "POISON", "three", "four"} {
		e.mustHold(s)
	}
	e.newMonth()
	e.srv.setRespond(func(c apiCall) (int, string) {
		switch {
		case strings.Contains(c.Body, "three"):
			if strings.Contains(c.Body, "POISON") {
				return 400, auditRefusal
			}
			return 400, quotaUsedUpBody
		case strings.Contains(c.Body, "POISON"):
			return 400, auditRefusal
		}
		return 200, `{"code":0,"data":{"message_id":"om_x"}}`
	})
	e.tick()
	var left []string
	for _, m := range e.u.outbox.Entries {
		left = append(left, m.Text)
	}
	if !slices.Equal(left, []string{"three", "four"}) || len(e.u.outbox.Rejected) != 1 {
		t.Errorf("queued %q, rejected %d", left, len(e.u.outbox.Rejected))
	}
}

// The quota is back in the middle of the month and the resend is the probe:
// a refused message must not make it look as if the quota were still used up.
func TestAPIOutbox_RefusedResendAsProbeStillEndsOutage(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("decision")
	e.mustHold("POISON")
	e.backInService()
	e.refuse("POISON")
	e.tick()
	if got := arrived(e.srv.take(), "POISON"); !strings.Contains(got, "decision") || e.u.state.ExhaustedMonth != "" || e.waiting() != 0 {
		t.Errorf("arrived %q, exhausted %q, waiting %d", got, e.u.state.ExhaustedMonth, e.waiting())
	}
}

// A message sent into the chat rather than as a reply is held as well.
func TestAPIOutbox_NewMessageIsHeld(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	rc := replyContext{chatID: "oc_a", sessionKey: "feishu:oc_a:ou_u"}
	if err := e.p.Send(context.Background(), rc, "scheduled report"); !errors.Is(err, core.ErrMessageHeld) || e.waiting() != 1 {
		t.Errorf("error %v, waiting %d", err, e.waiting())
	}
}

func uuidOf(c apiCall) string {
	var req struct{ UUID string }
	_ = json.Unmarshal([]byte(c.Body), &req)
	return req.UUID
}

// The process dies in the middle of the parts, before it could save. The new
// one sends the same parts under the same dedup keys, in the same order.
func TestAPIOutbox_RestartDuringPartsRepeatsNothing(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	for _, s := range []string{"one", "two", "POISON", "four"} {
		e.mustHold(s)
	}
	e.newMonth()
	saved, err := os.ReadFile(e.u.cfg.outboxPath)
	if err != nil {
		t.Fatal(err)
	}
	e.refuse("POISON")
	e.tick()
	first := e.srv.take()
	if err := os.WriteFile(e.u.cfg.outboxPath, saved, 0o600); err != nil {
		t.Fatal(err)
	}
	e.restart()
	e.clock = e.clock.Add(time.Minute)
	e.tick()
	second := e.srv.take()
	if len(first) != len(second) {
		t.Fatalf("%d calls, then %d", len(first), len(second))
	}
	seen := map[string]bool{}
	for i := range first {
		id := uuidOf(first[i])
		if id == "" || len(id) > 50 || id != uuidOf(second[i]) || seen[id] {
			t.Errorf("call %d: uuid %q, then %q", i, id, uuidOf(second[i]))
		}
		seen[id] = true
	}
	got := arrived(first, "POISON")
	if a, b := strings.Index(got, "one"), strings.Index(got, "four"); a < 0 || b < a || strings.Index(got, "two") < a || strings.Index(got, "two") > b {
		t.Errorf("order: %s", got)
	}
}

func TestAPIOutbox_FullnessAlerts(t *testing.T) {
	e := newQuotaEnv(t, map[string]any{"outbox_max_items": int64(10)})
	e.srv.usedUp()
	hold := func(n int) {
		for range n {
			e.clock = e.clock.Add(time.Second)
			e.mustHold("m" + e.clock.Format("150405"))
		}
	}
	bodies := func() (got []string) {
		e.tick()
		for _, a := range e.takeAlerts() {
			got = append(got, a[2])
		}
		return got
	}
	hold(7)
	if got := bodies(); len(got) != 1 { // the quota is used up
		t.Fatalf("at 70%%: %q", got)
	}
	hold(1)
	if got := bodies(); len(got) != 1 || got[0] != "8 messages waiting, 80% full. Once it is full the oldest are dropped." {
		t.Fatalf("at 80%%: %q", got)
	}
	hold(2)
	if got := bodies(); len(got) != 0 {
		t.Fatalf("said twice: %q", got)
	}
	hold(3)
	if got := bodies(); len(got) != 1 || got[0] != "The 3 oldest messages were dropped because the file was full." {
		t.Fatalf("after 3 drops: %q", got)
	}
	hold(4)
	e.restart()
	if got := bodies(); len(got) != 0 {
		t.Fatalf("second drop alert too early: %q", got)
	}
	e.clock = e.clock.Add(dropAlertInterval)
	if got := bodies(); len(got) != 1 || got[0] != "The 4 oldest messages were dropped because the file was full." {
		t.Fatalf("after 4 more: %q", got)
	}
	e.newMonth()
	e.srv.setRespond(nil)
	e.tick()
	e.tick()
	if e.u.outbox.FullAlerted {
		t.Error("no new warning possible after the file was emptied")
	}
}

// A refused message makes room only after it has been reported.
func TestAPIOutbox_UnreportedRefusalIsNotEvicted(t *testing.T) {
	var o apiOutbox
	reported, unreported := &heldMessage{ID: "r", Reported: true}, &heldMessage{ID: "u"}
	o.Rejected = []*heldMessage{unreported, reported}
	o.measure()
	for i := range 3 {
		o.add(&heldMessage{ID: fmt.Sprint(i)}, 3, 1<<20)
	}
	if len(o.Rejected) != 1 || o.Rejected[0] != unreported || len(o.Entries) != 2 || o.DropsUnreported != 1 {
		t.Errorf("rejected %d, waiting %d, drops %d", len(o.Rejected), len(o.Entries), o.DropsUnreported)
	}
}

// captureLog returns what is logged while the test runs, as the program
// writes it.
func captureLog(t *testing.T) *bytes.Buffer {
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &buf
}

// Every held message leaves an error line a log watcher can find: the words of
// a failed send, and the code followed by a space. That includes messages held
// when no call reached Feishu, and sends for which core logs nothing.
func TestAPIOutbox_HeldMessageIsLoggedAsFailedSend(t *testing.T) {
	line := regexp.MustCompile(`(?m)^time=\S+ level=ERROR msg="platform send failed[^"]*" .*[ "]code=99991403 `)
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	ctx := context.Background()
	card := core.NewCard().Markdown("card").Build()
	for name, send := range map[string]func() error{
		"reply":  func() error { return e.p.Reply(ctx, quotaChat, "one") },
		"footer": func() error { return e.p.SendWithStatusFooter(ctx, quotaChat, "two", "model") },
		"card":   func() error { return e.p.SendCard(ctx, quotaChat, card) },
		"file": func() error {
			return e.p.SendFile(ctx, quotaChat, core.FileAttachment{FileName: "a", Data: []byte("a")})
		},
	} {
		log := captureLog(t)
		if err := send(); err == nil {
			t.Fatalf("%s reported as sent", name)
		}
		if n := len(line.FindAllString(log.String(), -1)); n != 1 {
			t.Errorf("%s: %d lines, want 1:\n%s", name, n, log)
		}
		if strings.Contains(log.String(), "two") {
			t.Errorf("%s: message text in the log", name)
		}
	}
}

// A caller that must know whether the message arrived gets a plain failure and
// nothing is kept; once the quota is back the same call succeeds.
func TestAPIOutbox_WithoutHold(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	ctx := core.WithoutHold(context.Background())
	for range 2 { // refused by Feishu, then without a call
		for name, err := range map[string]error{
			"reply":  e.p.Reply(ctx, quotaChat, "is it back?"),
			"footer": e.p.SendWithStatusFooter(ctx, quotaChat, "is it back?", "model"),
			"image":  e.p.SendImage(ctx, quotaChat, core.ImageAttachment{Data: []byte("a")}),
		} {
			if !errors.Is(err, core.ErrSendQuotaExhausted) || errors.Is(err, core.ErrMessageHeld) {
				t.Errorf("%s: %v", name, err)
			}
		}
	}
	if e.waiting() != 0 {
		t.Errorf("%d messages held", e.waiting())
	}
	e.backInService()
	if err := e.p.Reply(ctx, quotaChat, "is it back?"); err != nil {
		t.Errorf("after the quota came back: %v", err)
	}
}

// The notice goes through, a part keeps failing for a reason that is not
// counted as Feishu's own: the retry delay must still grow, or the bot spends
// the quota on notices.
func TestAPIOutbox_FailingPartIsRetriedLessAndLess(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("LIMITED")
	e.mustHold("POISON")
	e.newMonth()
	e.srv.setRespond(func(c apiCall) (int, string) {
		switch {
		case strings.Contains(c.Body, "POISON"):
			return 400, auditRefusal
		case strings.Contains(c.Body, "LIMITED"):
			return 400, `{"code":230020,"msg":"rate limited"}`
		}
		return 200, `{"code":0,"data":{"message_id":"om_x"}}`
	})
	for range 10 * 24 * 6 { // 10 days
		e.tick()
		e.clock = e.clock.Add(10 * time.Minute)
	}
	if n := len(e.srv.take()); n > 150 || n < 30 || e.waiting() != 2 {
		t.Errorf("%d calls in 10 days, waiting %d", n, e.waiting())
	}
}

// Once all messages are dealt with, the next failure starts at the first
// delay again, also when every one of them was refused.
func TestAPIOutbox_DelayStartsOverAfterRefusals(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("POISON")
	e.newMonth()
	e.srv.setRespond(func(apiCall) (int, string) { return 500, `{"code":1,"msg":"internal"}` })
	e.tick()
	e.clock = e.clock.Add(flushRetryInitial)
	e.refuse("POISON")
	e.tick()
	if len(e.u.outbox.Rejected) != 1 || len(e.u.flushDelay) != 0 || len(e.u.flushRetry) != 0 {
		t.Errorf("rejected %d, delays %v, retries %v", len(e.u.outbox.Rejected), e.u.flushDelay, e.u.flushRetry)
	}
}

// Replies in a thread are split and deduplicated like messages in a chat.
func TestAPIOutbox_RefusedInThread(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.p.threadIsolation = true
	e.srv.usedUp()
	for i, text := range []string{"decision", "POISON"} {
		rc := replyContext{messageID: fmt.Sprintf("om_t%d", i), chatID: "oc_a", sessionKey: "feishu:oc_a:root:om_root"}
		if err := e.p.Reply(context.Background(), rc, text); !errors.Is(err, core.ErrMessageHeld) {
			t.Fatal(err)
		}
	}
	e.newMonth()
	saved, err := os.ReadFile(e.u.cfg.outboxPath)
	if err != nil {
		t.Fatal(err)
	}
	e.refuse("POISON")
	e.tick()
	first := e.srv.take()
	if got := arrived(first, "POISON"); !strings.Contains(got, "decision") || len(e.u.outbox.Rejected) != 1 {
		t.Fatalf("arrived %q, rejected %d", got, len(e.u.outbox.Rejected))
	}
	if err := os.WriteFile(e.u.cfg.outboxPath, saved, 0o600); err != nil {
		t.Fatal(err)
	}
	e.restart()
	e.p.threadIsolation = true
	e.tick()
	second := e.srv.take()
	if len(first) != len(second) {
		t.Fatalf("%d calls, then %d", len(first), len(second))
	}
	for i := range first {
		if !strings.HasSuffix(first[i].Path, "/reply") || uuidOf(first[i]) != uuidOf(second[i]) {
			t.Errorf("call %d: %s, uuid %q then %q", i, first[i].Path, uuidOf(first[i]), uuidOf(second[i]))
		}
	}
}

// The notice also reports dropped messages, once.
func TestAPIOutbox_NoticeReportsDrops(t *testing.T) {
	e := newQuotaEnv(t, map[string]any{"outbox_max_items": int64(2)})
	e.srv.usedUp()
	for _, s := range []string{"a", "b", "POISON"} {
		e.mustHold(s)
	}
	e.newMonth()
	e.refuse("POISON")
	e.tick()
	e.tick()
	if got := arrived(e.srv.take(), "POISON"); strings.Count(got, "1 older messages were dropped") != 1 || len(e.u.outbox.Dropped) != 0 {
		t.Errorf("arrived %q, still counted %v", got, e.u.outbox.Dropped)
	}
}

// Only as many reported refusals make room as needed, the oldest first.
func TestAPIOutbox_EvictsNoMoreRefusalsThanNeeded(t *testing.T) {
	var o apiOutbox
	for i := range 5 {
		o.Rejected = append(o.Rejected, &heldMessage{ID: fmt.Sprint(i), Reported: true})
	}
	o.measure()
	o.add(&heldMessage{ID: "new"}, 5, 1<<20)
	if len(o.Rejected) != 4 || o.Rejected[0].ID != "1" || len(o.Entries) != 1 {
		t.Errorf("%d refusals left, %d waiting", len(o.Rejected), len(o.Entries))
	}
}

// stuckEnv holds texts and ends the outage; from then on the API answers every
// request containing STUCK with status and code.
func stuckEnv(t *testing.T, status, code int, texts ...string) *quotaEnv {
	t.Helper()
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	for _, s := range texts {
		e.mustHold(s)
	}
	e.newMonth()
	e.srv.setRespond(func(c apiCall) (int, string) {
		if strings.Contains(c.Body, "STUCK") {
			return status, fmt.Sprintf(`{"code":%d,"msg":"x"}`, code)
		}
		return 200, `{"code":0,"data":{"message_id":"om_x"}}`
	})
	return e
}

// pass lets d go by in ticks of a minute.
func (e *quotaEnv) pass(d time.Duration) {
	for end := e.clock.Add(d); e.clock.Before(end); {
		e.tick()
		e.clock = e.clock.Add(time.Minute)
	}
}

func queued(e *quotaEnv) (texts []string) {
	for _, m := range e.u.outbox.Entries {
		texts = append(texts, m.Text)
	}
	return texts
}

// A message that keeps meeting internal errors is named after an hour and set
// aside after six; what is before it goes out at the first point, what is
// behind it at the second. A restart in between changes nothing.
func TestAPIOutbox_StuckMessage(t *testing.T) {
	for _, c := range []struct{ status, code int }{{500, 1}, {200, 5000}, {400, 230049}} {
		e := stuckEnv(t, c.status, c.code, "before", "STUCK", "behind-1", "behind-2")
		e.pass(59 * time.Minute)
		if got := arrived(e.srv.take(), "STUCK"); got != "" || len(e.takeAlerts()) != 0 {
			t.Errorf("%v: before the hour: %q", c, got)
		}
		e.pass(5 * time.Minute)
		if got := queued(e); !slices.Equal(got, []string{"STUCK", "behind-1", "behind-2"}) {
			t.Errorf("%v: queued after an hour: %q", c, got)
		}
		where := fmt.Sprintf("oc_a, 03-15 12:00, code %d", c.code)
		if a := e.takeAlerts(); len(a) != 1 || a[0][1] != "feishu: a held message keeps failing" || !strings.HasPrefix(a[0][2], "1 messages have failed for over an hour") || !strings.HasSuffix(a[0][2], where) {
			t.Errorf("%v: alerts after an hour: %q", c, a)
		}
		if got := arrived(e.srv.take(), "STUCK"); strings.Count(got, "before") != 1 || strings.Contains(got, "behind") {
			t.Errorf("%v: arrived after an hour: %q", c, got)
		}
		e.restart()
		e.pass(4*time.Hour + 50*time.Minute)
		if got := arrived(e.srv.take(), "STUCK"); got != "" || len(e.takeAlerts()) != 0 || e.waiting() != 3 {
			t.Errorf("%v: between the two points: arrived %q, waiting %d", c, got, e.waiting())
		}
		e.pass(20 * time.Minute)
		got := arrived(e.srv.take(), "STUCK")
		for _, want := range []string{"behind-1", "behind-2", "1 messages could not be delivered: they failed for 6 hours"} {
			if strings.Count(got, want) != 1 {
				t.Errorf("%v: %q arrived %d times after six hours", c, want, strings.Count(got, want))
			}
		}
		if a := e.takeAlerts(); len(a) != 1 || !strings.Contains(a[0][2], "failed for 6 hours") || !strings.HasSuffix(a[0][2], where) {
			t.Errorf("%v: alerts after six hours: %q", c, a)
		}
		if r := e.u.outbox.Rejected; e.waiting() != 0 || len(r) != 1 || r[0].Text != "STUCK" || r[0].Code != c.code {
			t.Errorf("%v: waiting %d, set aside %+v", c, e.waiting(), r)
		}
		bytes := e.u.outbox.bytes
		if e.u.outbox.measure(); bytes != e.u.outbox.bytes {
			t.Errorf("%v: size %d, measured %d", c, bytes, e.u.outbox.bytes)
		}
		e.pass(24 * time.Hour)
		if n := len(e.srv.take()); n != 0 || len(e.takeAlerts()) != 0 {
			t.Errorf("%v: %d calls afterwards", c, n)
		}
	}
}

// Feishu fails for everything: that is reported once, and nothing is set aside
// however long it takes. Then all of it goes out.
func TestAPIOutbox_NothingSetAsideWhileFeishuIsDown(t *testing.T) {
	e := stuckEnv(t, 500, 1, "a", "b")
	e.srv.setRespond(func(apiCall) (int, string) { return 500, `{"code":1,"msg":"x"}` })
	e.pass(48 * time.Hour)
	if a := e.takeAlerts(); len(a) != 1 || e.waiting() != 2 || len(e.u.outbox.Rejected) != 0 {
		t.Errorf("alerts %q, waiting %d, set aside %d", a, e.waiting(), len(e.u.outbox.Rejected))
	}
	e.srv.take()
	e.srv.setRespond(nil)
	e.pass(7 * time.Hour)
	if got := arrived(e.srv.take(), "no such text"); !strings.Contains(got, "**\\na") || !strings.Contains(got, "**\\nb") || e.waiting() != 0 {
		t.Errorf("arrived %q, waiting %d", got, e.waiting())
	}
}

// Feishu goes down again right after the notice: a message leaves the queue
// only when the chat takes something at that very moment.
func TestAPIOutbox_OnlyTheNoticeGoesOut(t *testing.T) {
	e := stuckEnv(t, 500, 1, "a", "b")
	e.srv.setRespond(func(c apiCall) (int, string) {
		if strings.Contains(c.Body, "follow in parts") {
			return 200, `{"code":0,"data":{"message_id":"om_x"}}`
		}
		return 500, `{"code":1,"msg":"x"}`
	})
	e.pass(30 * time.Hour)
	if e.waiting() != 2 || len(e.u.outbox.Rejected) != 0 {
		t.Errorf("waiting %d, set aside %d", e.waiting(), len(e.u.outbox.Rejected))
	}
}

// Rate limits, the gateway and a network error are not counted, and neither
// alert nor move anything.
func TestAPIOutbox_OtherErrorsAreNotStuck(t *testing.T) {
	for _, c := range []struct{ status, code int }{{400, 230020}, {429, 1}, {400, 99991400}, {500, 99991400}, {500, 11232}, {0, 0}} {
		e := stuckEnv(t, c.status, c.code, "STUCK", "behind")
		if c.status == 0 {
			retries := maxTransientRetries
			maxTransientRetries = 0 // they wait in real time
			t.Cleanup(func() { maxTransientRetries = retries })
			e.srv.CloseClientConnections()
			_ = e.srv.Listener.Close()
		}
		e.pass(8 * time.Hour)
		if a := e.takeAlerts(); len(a) != 0 || e.waiting() != 2 {
			t.Errorf("%v: alerts %q, waiting %d", c, a, e.waiting())
		}
	}
}

// Time without quota is not time spent failing.
func TestAPIOutbox_OutageStopsTheStuckClock(t *testing.T) {
	e := stuckEnv(t, 500, 1, "STUCK", "behind")
	e.pass(20 * time.Minute)
	e.srv.usedUp()
	e.pass(20 * time.Minute)
	e.takeAlerts()
	e.clock = time.Date(2026, 5, 1, 0, 1, 0, 0, apiQuotaZone)
	e.srv.setRespond(func(c apiCall) (int, string) { return 500, `{"code":1,"msg":"x"}` })
	e.pass(30 * time.Minute)
	if a := e.takeAlerts(); len(a) != 0 || e.waiting() != 2 {
		t.Errorf("alerts %q, waiting %d", a, e.waiting())
	}
}

// The outage stops the clock of every held message, not only of those whose
// resend met the end of the quota: during an outage only one chat is probed,
// and a chat that was not keeps its clock. Once the quota is back, its first
// internal error would set its message aside at once, as failing for 6 hours.
func TestAPIOutbox_OutageStopsEveryStuckClock(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("A1")
	other := replyContext{messageID: "om_b", chatID: "oc_b", sessionKey: "feishu:oc_b:ou_u"}
	if err := e.p.Send(context.Background(), other, "B1"); !errors.Is(err, core.ErrMessageHeld) {
		t.Fatalf("B1: %v", err)
	}
	// Both chats meet internal errors for 40 minutes; then an ordinary reply,
	// not a resend, finds the quota used up.
	e.newMonth()
	e.srv.setRespond(func(apiCall) (int, string) { return 500, `{"code":1,"msg":"x"}` })
	e.pass(40 * time.Minute)
	e.srv.usedUp()
	_ = e.reply("starts the outage")
	e.restart() // what the outage did is in the files
	e.pass(48 * time.Hour)
	e.takeAlerts()
	// A new month: notices go out, the held messages still fail.
	e.clock = time.Date(2026, 5, 1, 0, 1, 0, 0, apiQuotaZone)
	e.srv.setRespond(func(c apiCall) (int, string) {
		if strings.Contains(c.Body, "follow in parts") || strings.Contains(c.Body, "could not be delivered") {
			return 200, `{"code":0,"data":{"message_id":"om_x"}}`
		}
		return 500, `{"code":1,"msg":"x"}`
	})
	e.pass(3 * time.Minute)
	if a := e.takeAlerts(); len(a) != 0 || !slices.Contains(queued(e), "B1") {
		t.Errorf("3 minutes into the new month: queued %q, alerts %q", queued(e), a)
	}
}

// A refused call that holds nothing (a reaction, say) saves the stopped clocks
// as well: a restart during the outage does not bring them back.
func TestAPIOutbox_OutageStartIsSaved(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("A1")
	e.newMonth()
	e.srv.setRespond(func(apiCall) (int, string) { return 500, `{"code":1,"msg":"x"}` })
	e.pass(10 * time.Minute)
	if e.waiting() != 1 || e.u.outbox.Entries[0].FailingSince.IsZero() {
		t.Fatalf("A1 is not failing: waiting %d", e.waiting())
	}
	e.u.callRefused(e.clock)
	e.restart()
	if e.waiting() != 1 || !e.u.outbox.Entries[0].FailingSince.IsZero() {
		t.Errorf("after a restart in the outage: waiting %d, failing since %v", e.waiting(), e.u.outbox.Entries[0].FailingSince)
	}
}

func TestTemporaryCode_ServerTimeout(t *testing.T) {
	err := fmt.Errorf("feishu: reply api call: %w", &larkcore.ServerTimeoutError{})
	if code, ok := temporaryCode(err); !ok || code != 504 {
		t.Errorf("%d, %v", code, ok)
	}
}

const refusedByChat = `{"code":230002,"msg":"bot not in chat"}`

// A chat that takes nothing is reported after an hour and then once a day; its
// messages stay and go out when it takes them again. Those of another chat,
// which is only rate limited, are not counted in, and a restart changes
// nothing.
func TestAPIOutbox_RefusingChat(t *testing.T) {
	e := newQuotaEnv(t, nil)
	e.srv.usedUp()
	e.mustHold("one")
	e.mustHold("two")
	other := replyContext{messageID: "om_b", chatID: "oc_b", sessionKey: "feishu:oc_b:ou_u"}
	if err := e.p.Send(context.Background(), other, "for b"); !errors.Is(err, core.ErrMessageHeld) {
		t.Fatal(err)
	}
	e.newMonth()
	e.srv.setRespond(func(c apiCall) (int, string) {
		if strings.Contains(c.Body, "oc_a") {
			return 400, refusedByChat
		}
		return 400, `{"code":230020,"msg":"rate limited"}`
	})
	e.pass(40 * time.Minute)
	e.restart()
	e.pass(19 * time.Minute)
	if a := e.takeAlerts(); len(a) != 0 || e.waiting() != 3 {
		t.Fatalf("before the hour: alerts %q, waiting %d", a, e.waiting())
	}
	e.pass(5 * time.Minute)
	a := e.takeAlerts()
	if len(a) != 1 || a[0][1] != "feishu: a chat takes no messages" || !strings.HasPrefix(a[0][2], "1 chats have refused every message") || !strings.HasSuffix(a[0][2], "\noc_a, 04-01 00:01, code 230002, 2 messages waiting.") {
		t.Fatalf("after an hour: %q", a)
	}
	e.restart()
	e.pass(22 * time.Hour)
	if a := e.takeAlerts(); len(a) != 0 {
		t.Errorf("again within a day: %q", a)
	}
	e.pass(3 * 24 * time.Hour)
	if a := e.takeAlerts(); len(a) != 3 || e.waiting() != 3 || len(e.u.outbox.Rejected) != 0 {
		t.Errorf("three more days: %d alerts, waiting %d, set aside %d", len(a), e.waiting(), len(e.u.outbox.Rejected))
	}
	e.srv.take()
	e.srv.setRespond(nil)
	e.pass(7 * time.Hour)
	if got := arrived(e.srv.take(), "no such text"); strings.Count(got, "one") != 1 || strings.Count(got, "two") != 1 || e.waiting() != 0 {
		t.Errorf("arrived %q, waiting %d", got, e.waiting())
	}
}

// The chat takes something in between: the hour starts again. It refuses for
// an hour again on the same day: no second alert.
func TestAPIOutbox_RefusingChatRecovers(t *testing.T) {
	e := stuckEnv(t, 0, 0, "one")
	refuse := func() { e.srv.setRespond(func(apiCall) (int, string) { return 400, refusedByChat }) }
	hold := func(s string) {
		e.u.hold(heldTarget{AppID: "cli_quota", ChatID: "oc_a"}, s)
	}
	refuse()
	e.pass(40 * time.Minute)
	e.srv.setRespond(nil)
	e.pass(time.Hour)
	if e.waiting() != 0 {
		t.Fatalf("waiting %d", e.waiting())
	}
	refuse()
	hold("two")
	e.pass(50 * time.Minute)
	if a := e.takeAlerts(); len(a) != 0 {
		t.Fatalf("the time before the delivery was counted: %q", a)
	}
	e.pass(20 * time.Minute)
	if a := e.takeAlerts(); len(a) != 1 {
		t.Fatalf("second refusal: %q", a)
	}
	e.srv.setRespond(nil)
	e.pass(7 * time.Hour)
	refuse()
	hold("three")
	e.pass(3 * time.Hour)
	if a := e.takeAlerts(); len(a) != 0 || e.waiting() != 1 {
		t.Errorf("same day: %q, waiting %d", a, e.waiting())
	}
	e.srv.setRespond(nil)
	e.pass(30 * time.Hour)
	hold("four")
	e.pass(time.Hour)
	if e.waiting() != 0 || len(e.u.outbox.Refusing) != 0 {
		t.Errorf("waiting %d, still remembered: %d", e.waiting(), len(e.u.outbox.Refusing))
	}
}

// A rate limit says nothing about the chat.
func TestAPIOutbox_RateLimitIsNoRefusal(t *testing.T) {
	e := stuckEnv(t, 0, 0, "one")
	e.srv.setRespond(func(apiCall) (int, string) { return 400, `{"code":230020,"msg":"rate limited"}` })
	e.pass(5 * time.Hour)
	if a := e.takeAlerts(); len(a) != 0 || len(e.u.outbox.Refusing) != 0 {
		t.Errorf("alerts %q, refusing %d", a, len(e.u.outbox.Refusing))
	}
}

// refusingAlerts picks the "a chat takes no messages" alerts out of a.
func refusingAlerts(a [][]string) (n int, bodies []string) {
	for _, x := range a {
		if strings.Contains(x[1], "takes no messages") {
			n++
			bodies = append(bodies, x[2])
		}
	}
	return n, bodies
}

// The generic rate limits, and 55001 ("call less often"), say nothing about
// the chat or the message, even at HTTP 400: no refusing-chat alert, nothing
// set aside.
func TestAPIOutbox_GenericRateLimitIsNoRefusal(t *testing.T) {
	for _, code := range []int{1000004, 1000005, 55001, 90217} {
		e := stuckEnv(t, 0, 0, "one")
		body := fmt.Sprintf(`{"code":%d,"msg":"x"}`, code)
		e.srv.setRespond(func(apiCall) (int, string) { return 400, body })
		e.pass(3 * time.Hour)
		if n, b := refusingAlerts(e.takeAlerts()); n != 0 || len(e.u.outbox.Rejected) != 0 {
			t.Errorf("%d at 400: %d refusing alerts %q, set aside %d", code, n, b, len(e.u.outbox.Rejected))
		}
	}
}

// Nothing is tried while the quota is used up, so a chat is not refusing
// meanwhile either: its hour starts again with the first refusal after the
// outage.
func TestAPIOutbox_OutageRestartsTheRefusingHour(t *testing.T) {
	e := stuckEnv(t, 0, 0, "one")
	e.srv.setRespond(func(apiCall) (int, string) { return 400, refusedByChat })
	e.pass(10 * time.Minute)
	e.srv.usedUp()
	_ = e.reply("starts the outage")
	e.restart()
	e.pass(2 * 24 * time.Hour)
	e.takeAlerts()
	e.clock = time.Date(2026, 5, 1, 0, 1, 0, 0, apiQuotaZone)
	e.srv.setRespond(func(apiCall) (int, string) { return 400, refusedByChat })
	e.pass(50 * time.Minute)
	if n, b := refusingAlerts(e.takeAlerts()); n != 0 {
		t.Errorf("50 minutes of refusals after the outage: %q", b)
	}
	e.pass(20 * time.Minute)
	if n, _ := refusingAlerts(e.takeAlerts()); n != 1 {
		t.Errorf("no alert after a real hour: %d", n)
	}
}
