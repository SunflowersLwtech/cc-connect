package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/chenhg5/cc-connect/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// Messages that cannot be sent because the monthly API quota is used up are
// kept in the outbox file. When the quota is back, each chat gets what it
// missed as one message, and only what was sent leaves the file.
//
// The file is bounded by outbox_max_items and outbox_max_bytes. When it is
// full the oldest messages are dropped, and the resend says how many.
// Attachments are not stored, only a line naming them. If the process dies
// between a resend and the save after it, that message is sent twice.

const (
	// A card or post may have 30 KB per request, a text message 150 KB.
	heldFormattedMaxBytes = 28 << 10
	heldTextMaxBytes      = 140 << 10
	// heldEntryMaxBytes leaves room for the header of the resent message.
	heldEntryMaxBytes = 100 << 10

	// heldRepeatWindow: the same text for the same chat within this time is
	// one message that its sender tried to send twice.
	heldRepeatWindow = 10 * time.Minute

	flushRetryInitial = 10 * time.Minute
	flushRetryMax     = 6 * time.Hour
)

// heldTarget is where a held message goes.
type heldTarget struct {
	AppID  string `json:"app_id"`
	ChatID string `json:"chat_id"`
	// ReplyTo and SessionKey are set for a thread only. Outside threads the
	// messages are not sent as replies: they answer different messages.
	ReplyTo    string `json:"reply_to,omitempty"`
	SessionKey string `json:"session_key,omitempty"`
}

// key identifies the conversation: a thread has one root but many messages
// that can be replied to.
func (t heldTarget) key() string {
	if t.SessionKey != "" {
		return t.AppID + "|" + t.SessionKey
	}
	return t.AppID + "|" + t.ChatID + "|" + t.ReplyTo
}

type heldMessage struct {
	ID     string     `json:"id"`
	Target heldTarget `json:"target"`
	At     time.Time  `json:"at"`
	Text   string     `json:"text"`

	size int
}

type droppedMessages struct {
	Target heldTarget `json:"target"`
	Count  int        `json:"count"`
}

// apiOutbox is the content of the outbox file, oldest message first.
type apiOutbox struct {
	Entries []*heldMessage              `json:"entries"`
	Dropped map[string]*droppedMessages `json:"dropped,omitempty"` // by target key

	bytes int
}

func (m *heldMessage) measure() int {
	data, _ := json.MarshalIndent(m, "    ", "  ")
	m.size = len(data) + len(",\n    ")
	return m.size
}

func (o *apiOutbox) measure() {
	o.bytes = 0
	for _, m := range o.Entries {
		o.bytes += m.measure()
	}
}

// add appends a message and drops the oldest ones beyond the limits. It
// returns how many it dropped.
func (o *apiOutbox) add(m *heldMessage, maxItems, maxBytes int) (dropped int) {
	o.Entries = append(o.Entries, m)
	o.bytes += m.measure()
	for len(o.Entries) > 1 && (len(o.Entries) > maxItems || o.bytes > maxBytes) {
		old := o.Entries[0]
		o.Entries = o.Entries[1:]
		o.bytes -= old.size
		if o.Dropped == nil {
			o.Dropped = map[string]*droppedMessages{}
		}
		d := o.Dropped[old.Target.key()]
		if d == nil {
			d = &droppedMessages{Target: old.Target}
			o.Dropped[old.Target.key()] = d
		}
		d.Count++
		dropped++
	}
	return dropped
}

// repeats reports whether the same text was held for the same target just
// before now.
func (o *apiOutbox) repeats(key, text string, now time.Time) bool {
	for i := len(o.Entries) - 1; i >= 0; i-- {
		m := o.Entries[i]
		if now.Sub(m.At) > heldRepeatWindow {
			return false
		}
		if m.Text == text && m.Target.key() == key {
			return true
		}
	}
	return false
}

// hold puts text into the outbox and saves it.
func (u *apiUsage) hold(target heldTarget, text string) {
	u.mu.Lock()
	now := u.now()
	dropped := 0
	parts := splitHeldText(text)
	for _, part := range parts {
		// The parts of one long text may well be equal to each other.
		if len(parts) == 1 && u.outbox.repeats(target.key(), part, now) {
			continue
		}
		m := &heldMessage{ID: newMessageUUID(), Target: target, At: now, Text: part}
		dropped += u.outbox.add(m, u.cfg.outboxMaxItems, u.cfg.outboxMaxBytes)
	}
	name, waiting := u.cfg.name, len(u.outbox.Entries)
	u.mu.Unlock()
	if dropped > 0 {
		slog.Error(name+": outbox full, dropped the oldest messages", "dropped", dropped, "waiting", waiting)
	}
	slog.Info(name+": message held until the API quota is back", "content_len", len(text), "waiting", waiting)
	u.saveOutbox()
}

func (u *apiUsage) saveOutbox() {
	u.save(func() (string, any) { return u.cfg.outboxPath, &u.outbox })
}

// requestBytes is the size of a message body inside the request, where it is
// a JSON string.
func requestBytes(body string) int {
	data, _ := json.Marshal(body)
	return len(data)
}

func heldTextBody(text string) string {
	data, _ := json.Marshal(map[string]string{"text": text})
	return string(data)
}

// splitHeldText cuts a text that would not fit into one message.
func splitHeldText(text string) []string {
	if requestBytes(heldTextBody(text)) <= heldEntryMaxBytes {
		return []string{text}
	}
	cut := len(text) / 2
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}
	if cut == 0 {
		return []string{text}
	}
	return append(splitHeldText(text[:cut]), splitHeldText(text[cut:])...)
}

// holdOnQuota is applied to the result of sending text. If the quota is used
// up it keeps the text and returns an error wrapping core.ErrMessageHeld;
// otherwise it returns err unchanged.
func (p *Platform) holdOnQuota(rctx any, text string, err error) error {
	if p.usage == nil || !errors.Is(err, core.ErrSendQuotaExhausted) || errors.Is(err, core.ErrMessageHeld) {
		return err
	}
	rc, ok := rctx.(replyContext)
	if !ok || strings.TrimSpace(text) == "" {
		return err
	}
	if isCardJSON(text) {
		text = extractInteractiveCardText(text)
	}
	target := heldTarget{AppID: p.appID, ChatID: rc.chatID}
	if p.shouldReplyInThread(rc) {
		target.SessionKey = rc.sessionKey
	}
	if target.SessionKey != "" || rc.chatID == "" {
		target.ReplyTo = rc.messageID
	}
	if target.ChatID == "" && target.ReplyTo == "" {
		return err
	}
	p.usage.hold(target, text)
	return fmt.Errorf("%w: %w", core.ErrMessageHeld, err)
}

// holdCardOnQuota is holdOnQuota for a card, which is kept as text: its
// buttons would act on a state that is long gone when it is resent.
func (p *Platform) holdCardOnQuota(rctx any, card *core.Card, err error) error {
	if p.usage == nil || card == nil || !errors.Is(err, core.ErrSendQuotaExhausted) {
		return err
	}
	return p.holdOnQuota(rctx, card.RenderText(), err)
}

// noteUnsentAttachment leaves a line in the outbox for an attachment that
// could not be sent. The attachment itself is not kept, so the error stays
// what it was.
func (p *Platform) noteUnsentAttachment(rctx any, name string, size int, err error) error {
	if p.usage == nil || !errors.Is(err, core.ErrSendQuotaExhausted) {
		return err
	}
	note := p.usage.i18n().Tf(core.MsgAPIUsageHeldAttachment, fmt.Sprintf("%s (%d KB)", name, (size+1023)/1024))
	_ = p.holdOnQuota(rctx, note, err)
	return err
}

func (u *apiUsage) i18n() *core.I18n {
	u.mu.Lock()
	defer u.mu.Unlock()
	return core.NewI18n(u.cfg.language)
}

// heldBatch is what one resent message contains.
type heldBatch struct {
	target  heldTarget
	entries []*heldMessage
	dropped int
	content string
}

// nextBatch builds the next message for key: every message waiting for that
// target, or as many as fit.
func (u *apiUsage) nextBatch(key string) *heldBatch {
	u.mu.Lock()
	defer u.mu.Unlock()
	b := &heldBatch{}
	d := u.outbox.Dropped[key]
	if d != nil {
		b.target, b.dropped = d.Target, d.Count
	}
	i18n := core.NewI18n(u.cfg.language)
	compose := func(entries []*heldMessage) string {
		var parts []string
		if b.dropped > 0 {
			parts = append(parts, i18n.Tf(core.MsgAPIUsageHeldDropped, b.dropped))
		}
		if len(entries) > 0 {
			parts = append(parts, i18n.Tf(core.MsgAPIUsageHeldHeader, len(entries)))
		}
		for _, m := range entries {
			parts = append(parts, "**"+m.At.In(apiQuotaZone).Format("01-02 15:04")+"**\n"+m.Text)
		}
		return strings.Join(parts, "\n\n")
	}
	for _, m := range u.outbox.Entries {
		if m.Target.key() != key {
			continue
		}
		next := append(b.entries[:len(b.entries):len(b.entries)], m)
		content := compose(next)
		if len(b.entries) > 0 && requestBytes(heldTextBody(content)) > heldTextMaxBytes {
			break
		}
		b.entries, b.content = next, content
		b.target = m.Target // in a thread, reply to the latest message
	}
	if len(b.entries) == 0 {
		if b.dropped == 0 {
			return nil
		}
		b.content = compose(nil)
	}
	return b
}

// batchSent removes a delivered batch from the outbox.
func (u *apiUsage) batchSent(key string, b *heldBatch) {
	u.mu.Lock()
	sent := make(map[string]bool, len(b.entries))
	for _, m := range b.entries {
		sent[m.ID] = true
	}
	kept := make([]*heldMessage, 0, len(u.outbox.Entries))
	for _, m := range u.outbox.Entries {
		if sent[m.ID] {
			u.outbox.bytes -= m.size
			continue
		}
		kept = append(kept, m)
	}
	u.outbox.Entries = kept
	if d := u.outbox.Dropped[key]; d != nil {
		if d.Count -= b.dropped; d.Count <= 0 {
			delete(u.outbox.Dropped, key)
		}
	}
	delete(u.flushRetry, key)
	delete(u.flushDelay, key)
	u.mu.Unlock()
	u.saveOutbox()
}

// dueTargets lists the targets of app appID with something to send now. During
// an outage there are none, except when a probe is due: the resend is then the
// probe.
func (u *apiUsage) dueTargets(appID string) []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	now := u.now()
	if u.exhausted(now) && !u.probeDue(now) {
		return nil
	}
	var keys []string
	seen := map[string]bool{}
	add := func(t heldTarget) {
		key := t.key()
		if t.AppID != appID || seen[key] || now.Before(u.flushRetry[key]) {
			return
		}
		seen[key] = true
		keys = append(keys, key)
	}
	for _, m := range u.outbox.Entries {
		add(m.Target)
	}
	for _, d := range u.outbox.Dropped {
		add(d.Target)
	}
	return keys
}

// flushOutbox resends what is waiting, one message per chat. A chat that
// cannot be reached keeps its messages and is tried again later; it does not
// hold up the others.
func (u *apiUsage) flushOutbox(ctx context.Context) {
	u.runMu.Lock()
	platforms := append([]*Platform(nil), u.platforms...)
	u.runMu.Unlock()
	done := map[string]bool{}
	for _, p := range platforms {
		if done[p.appID] {
			continue
		}
		done[p.appID] = true
		for _, key := range u.dueTargets(p.appID) {
			for b := u.nextBatch(key); b != nil; b = u.nextBatch(key) {
				err := p.sendHeld(ctx, b)
				if err != nil && (errors.Is(err, core.ErrSendQuotaExhausted) || ctx.Err() != nil) {
					return
				}
				if err != nil {
					u.mu.Lock()
					delay := min(max(2*u.flushDelay[key], flushRetryInitial), flushRetryMax)
					u.flushDelay[key] = delay
					u.flushRetry[key] = u.now().Add(delay)
					u.mu.Unlock()
					slog.Error(p.tag()+": resending held messages failed; keeping them", "messages", len(b.entries), "retry_in", delay, "error", err)
					break
				}
				u.batchSent(key, b)
				slog.Info(p.tag()+": held messages delivered", "messages", len(b.entries), "dropped", b.dropped)
			}
		}
	}
}

func (p *Platform) sendHeld(ctx context.Context, b *heldBatch) error {
	content := p.resolveMentionsInContent(ctx, b.target.ChatID, b.content)
	msgType, body := buildReplyContent(content)
	if msgType != larkim.MsgTypeText && requestBytes(body) > heldFormattedMaxBytes {
		msgType, body = larkim.MsgTypeText, heldTextBody(content)
	}
	if b.target.ReplyTo != "" {
		rc := replyContext{messageID: b.target.ReplyTo, chatID: b.target.ChatID, sessionKey: b.target.SessionKey}
		err := p.replyMessage(ctx, rc, msgType, body)
		if err == nil || b.target.ChatID == "" || errors.Is(err, core.ErrSendQuotaExhausted) || !isMessageWithdrawnError(err) {
			return err
		}
		// The message to reply to is gone; the chat is not.
	}
	return p.createMessage(ctx, b.target.ChatID, msgType, body, "send held messages")
}
