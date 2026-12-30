package feishu

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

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
	if n := len(e.srv.take()); n != 1 {
		t.Errorf("%d attempts, want 1 before the retry delay", n)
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
		if toA == toB || strings.Contains(c.text(), "for a") != toA || strings.Contains(c.text(), "for b") != toB {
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
