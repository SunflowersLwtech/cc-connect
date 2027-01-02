package feishu

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/chenhg5/cc-connect/core"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// Messages that cannot be sent because the monthly API quota is used up are
// kept in the outbox file. When the quota is back, each chat gets what it
// missed as one message, and only what was sent leaves the file.
//
// If Feishu refuses such a message for what is in it (content audit, size,
// card syntax), it is sent in smaller and smaller parts to find the culprit.
// A single message that is refused even as plain text is moved to "rejected"
// in the file, and the chat and the alert command are told. It stays there
// for rejectedKept, or until the file is full. The same happens to a message
// that meets nothing but temporary errors for stuckAsideAfter, provided that
// the chat takes other messages at that moment.
//
// The file is bounded by outbox_max_items and outbox_max_bytes. When it is
// full the oldest messages are dropped, and the resend says how many.
// Attachments are not stored, only a line naming them. If the process dies
// between a resend and the save after it, or the response is lost, the message
// is sent again. Feishu drops the repetition if the same messages go out
// together again within an hour; otherwise they arrive twice, which is better
// than not at all.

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

	// resendTimeout bounds one resend including its retries, some of whose
	// lookups have no deadline of their own.
	resendTimeout = 5 * time.Minute

	rejectedKept = 30 * 24 * time.Hour

	// A message that keeps meeting temporary errors holds up its chat. After
	// stuckAlertAfter it is singled out and reported, after stuckAsideAfter it
	// is set aside.
	stuckAlertAfter = time.Hour
	stuckAsideAfter = 6 * time.Hour

	// A chat that refuses everything is reported after refusingAlertAfter, and
	// not more than once per refusingAlertInterval.
	refusingAlertAfter    = time.Hour
	refusingAlertInterval = 24 * time.Hour
)

// resendPause keeps the parts of a refused message below the rate limit of a
// chat (5 per second). It is a var so tests can remove it.
var resendPause = 300 * time.Millisecond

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
	// Code is Feishu's error code, for a rejected message.
	Code int `json:"code,omitempty"`
	// Reported is set once the alert command knows of a rejected message.
	Reported bool `json:"reported,omitempty"`
	// FailingSince is when a resend with this message first met a temporary
	// error of Feishu's, with nothing but such errors since. In a rejected
	// message it tells one that kept failing from one that was refused.
	FailingSince time.Time `json:"failing_since,omitzero"`
	// Stuck is set when the message was found to be the one that fails, or the
	// first one in a chat that takes nothing; StuckTold once the alert command
	// knows.
	Stuck     bool `json:"stuck,omitempty"`
	StuckTold bool `json:"stuck_told,omitempty"`

	size int
}

type droppedMessages struct {
	Target heldTarget `json:"target"`
	Count  int        `json:"count"`
}

// refusingChat is a chat that refuses even the notice before a split, for
// example because the bot was removed from it. Its messages stay queued.
type refusingChat struct {
	Target heldTarget `json:"target"`
	Code   int        `json:"code"`
	// Since and Last are the first and the latest refusal with nothing
	// delivered in between; both are zero once the chat takes messages again.
	Since time.Time `json:"since,omitzero"`
	Last  time.Time `json:"last,omitzero"`
	// AlertedAt outlives the refusals, to limit the alerts of a chat.
	AlertedAt time.Time `json:"alerted_at,omitzero"`
}

// apiOutbox is the content of the outbox file, oldest message first.
type apiOutbox struct {
	Entries []*heldMessage              `json:"entries"`
	Dropped map[string]*droppedMessages `json:"dropped,omitempty"` // by target key
	// Rejected are messages Feishu refused to take.
	Rejected []*heldMessage `json:"rejected,omitempty"`
	// Refusing are the chats that take nothing at all, by target key.
	Refusing map[string]*refusingChat `json:"refusing,omitempty"`

	// FullAlerted is set after the "nearly full" alert, until there is room
	// again. DropsUnreported counts dropped messages since DropAlertAt.
	FullAlerted     bool      `json:"full_alerted,omitempty"`
	DropsUnreported int       `json:"drops_unreported,omitempty"`
	DropAlertAt     time.Time `json:"drop_alert_at,omitzero"`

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
	for _, m := range o.Rejected {
		o.bytes += m.measure()
	}
}

// percentFull is how much of the larger-used limit is taken.
func (o *apiOutbox) percentFull(maxItems, maxBytes int) int {
	return max((len(o.Entries)+len(o.Rejected))*100/maxItems, o.bytes*100/maxBytes)
}

// add appends a message and drops the oldest ones beyond the limits, rejected
// ones that were reported first. It returns how many waiting ones it dropped.
func (o *apiOutbox) add(m *heldMessage, maxItems, maxBytes int) (dropped int) {
	o.Entries = append(o.Entries, m)
	o.bytes += m.measure()
	full := func() bool { return len(o.Entries)+len(o.Rejected) > maxItems || o.bytes > maxBytes }
	for i := 0; i < len(o.Rejected) && full(); {
		if !o.Rejected[i].Reported {
			i++
			continue
		}
		o.bytes -= o.Rejected[i].size
		o.Rejected = slices.Delete(o.Rejected, i, i+1)
	}
	for len(o.Entries) > 1 && full() {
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
	o.DropsUnreported += dropped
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
	slog.Info(name+": message held", "waiting", waiting)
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
// up it keeps the text and returns an error wrapping core.ErrMessageHeld,
// unless ctx forbids that (core.WithoutHold);
// otherwise it returns err unchanged.
func (p *Platform) holdOnQuota(ctx context.Context, rctx any, text string, err error) error {
	if p.usage == nil || !errors.Is(err, core.ErrSendQuotaExhausted) || errors.Is(err, core.ErrMessageHeld) || !core.MayHold(ctx) {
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
	// The user is not getting this message now. Say so for every message, in
	// the words of a failed send: log watchers look for them and the code, and
	// core does not log a held message on all of its paths.
	slog.Error("platform send failed, message held until the API quota is back", "platform", p.tag(), "error", err, "content_len", len(text))
	return fmt.Errorf("%w: %w", core.ErrMessageHeld, err)
}

// holdCardOnQuota is holdOnQuota for a card, which is kept as text: its
// buttons would act on a state that is long gone when it is resent.
func (p *Platform) holdCardOnQuota(ctx context.Context, rctx any, card *core.Card, err error) error {
	if p.usage == nil || card == nil || !errors.Is(err, core.ErrSendQuotaExhausted) {
		return err
	}
	return p.holdOnQuota(ctx, rctx, card.RenderText(), err)
}

// noteUnsentAttachment leaves a line in the outbox for an attachment that
// could not be sent. The attachment itself is not kept, so the error stays
// what it was.
func (p *Platform) noteUnsentAttachment(ctx context.Context, rctx any, name string, size int, err error) error {
	if p.usage == nil || !errors.Is(err, core.ErrSendQuotaExhausted) {
		return err
	}
	note := p.usage.i18n().Tf(core.MsgAPIUsageHeldAttachment, fmt.Sprintf("%s (%d KB)", name, (size+1023)/1024))
	_ = p.holdOnQuota(ctx, rctx, note, err)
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
	plain   bool   // send as plain text
	about   string // for a notice: what it is, to tell its uuid from others
}

// uuid is the dedup key of the resend. It follows from the messages, so a
// resend of the same messages repeated within an hour (its response was lost,
// or the process died before it could save) does not post them twice.
func (b *heldBatch) uuid() string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%t|%d", b.about, b.plain, b.dropped)
	for _, m := range b.entries {
		_, _ = fmt.Fprintf(h, "|%s", m.ID)
	}
	return hex.EncodeToString(h.Sum(nil))[:40]
}

// composeHeld writes messages one below the other, each with its time.
func composeHeld(entries []*heldMessage) string {
	parts := make([]string, len(entries))
	for i, m := range entries {
		parts[i] = "**" + m.At.In(apiQuotaZone).Format("01-02 15:04") + "**\n" + m.Text
	}
	return strings.Join(parts, "\n\n")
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
		if len(entries) > 0 {
			parts = append(parts, composeHeld(entries))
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
	u.dropsTold(key, b.dropped)
	u.chatAccepts(key)
	u.flushed(key)
	u.mu.Unlock()
	u.saveOutbox()
}

// dropsTold takes n dropped messages, which the chat now knows about, off the
// count. u.mu must be held.
func (u *apiUsage) dropsTold(key string, n int) {
	if d := u.outbox.Dropped[key]; d != nil {
		if d.Count -= n; d.Count <= 0 {
			delete(u.outbox.Dropped, key)
		}
	}
}

// flushed resets the retry delay of a target. u.mu must be held.
func (u *apiUsage) flushed(key string) {
	delete(u.flushRetry, key)
	delete(u.flushDelay, key)
}

// change edits a message and keeps the size of the file right. u.mu must be
// held.
func (o *apiOutbox) change(m *heldMessage, edit func()) {
	old := m.size
	edit()
	m.measure()
	if slices.Contains(o.Entries, m) || slices.Contains(o.Rejected, m) {
		o.bytes += m.size - old
	}
}

// noteFailure records the outcome of sending entries: a temporary error starts
// their clock, the end of the quota stops it, as nothing is tried then (the
// start of an outage stops the clock of every held message, in callRefused).
// Other errors (network, rate limit) say nothing and leave it alone.
func (u *apiUsage) noteFailure(entries []*heldMessage, err error) {
	code, temporary := temporaryCode(err)
	usedUp := errors.Is(err, core.ErrSendQuotaExhausted)
	if !temporary && !usedUp {
		return
	}
	u.mu.Lock()
	now := u.now()
	for _, m := range entries {
		u.outbox.change(m, func() {
			if usedUp {
				m.FailingSince = time.Time{}
				return
			}
			m.Code = code
			if m.FailingSince.IsZero() {
				m.FailingSince = now
			}
		})
	}
	u.mu.Unlock()
	u.saveOutbox()
}

// chatRefuses records that the chat of key took nothing. u.mu must be held.
func (u *apiUsage) chatRefuses(key string, target heldTarget, code int) {
	c := u.outbox.Refusing[key]
	if c == nil {
		if u.outbox.Refusing == nil {
			u.outbox.Refusing = map[string]*refusingChat{}
		}
		c = &refusingChat{Target: target}
		u.outbox.Refusing[key] = c
	}
	c.Code, c.Last = code, u.now()
	if c.Since.IsZero() {
		c.Since = c.Last
	}
}

// chatAccepts records that the chat of key took a message. u.mu must be held.
func (u *apiUsage) chatAccepts(key string) {
	if c := u.outbox.Refusing[key]; c != nil {
		c.Since, c.Last = time.Time{}, time.Time{}
		if u.now().Sub(c.AlertedAt) >= refusingAlertInterval {
			delete(u.outbox.Refusing, key)
		}
	}
}

// failingFor is how long m has met temporary errors only.
func (u *apiUsage) failingFor(m *heldMessage) time.Duration {
	u.mu.Lock()
	defer u.mu.Unlock()
	if m.FailingSince.IsZero() {
		return 0
	}
	return u.now().Sub(m.FailingSince)
}

// markStuck has m reported to the alert command, once.
func (u *apiUsage) markStuck(m *heldMessage) {
	u.mu.Lock()
	if m.Stuck {
		u.mu.Unlock()
		return
	}
	u.outbox.change(m, func() { m.Stuck = true })
	u.mu.Unlock()
	u.saveOutbox()
}

// dueForParts reports whether it is time to look for the message that fails:
// once after stuckAlertAfter, and from stuckAsideAfter on.
func (u *apiUsage) dueForParts(entries []*heldMessage) bool {
	d := u.failingFor(entries[0])
	u.mu.Lock()
	defer u.mu.Unlock()
	return d >= stuckAsideAfter || d >= stuckAlertAfter && !entries[0].Stuck
}

// setAside moves a message Feishu does not take out of the queue: refused for
// what is in it, or stuck.
func (u *apiUsage) setAside(m *heldMessage, code int, stuck bool) {
	u.mu.Lock()
	waiting := len(u.outbox.Entries)
	u.outbox.Entries = slices.DeleteFunc(u.outbox.Entries, func(e *heldMessage) bool { return e.ID == m.ID })
	if len(u.outbox.Entries) == waiting { // dropped meanwhile, and counted as such
		u.mu.Unlock()
		return
	}
	u.outbox.bytes -= m.size
	m.Code = code
	if !stuck {
		m.FailingSince = time.Time{}
	}
	u.outbox.bytes += m.measure()
	u.outbox.Rejected = append(u.outbox.Rejected, m)
	name := u.cfg.name
	u.mu.Unlock()
	slog.Error(name+": Feishu does not take a held message; set aside in the outbox file", "id", m.ID, "code", code, "kept_failing", stuck, "content_len", len(m.Text))
	u.saveOutbox()
}

// expireRejected forgets rejected messages older than rejectedKept.
func (u *apiUsage) expireRejected() {
	u.mu.Lock()
	now, n := u.now(), len(u.outbox.Rejected)
	u.outbox.Rejected = slices.DeleteFunc(u.outbox.Rejected, func(m *heldMessage) bool {
		old := now.Sub(m.At) > rejectedKept
		if old {
			u.outbox.bytes -= m.size
		}
		return old
	})
	changed := len(u.outbox.Rejected) != n
	u.mu.Unlock()
	if changed {
		u.saveOutbox()
	}
}

// apiRejection is the error of a call that Feishu answered with an error code.
type apiRejection struct {
	status, code int
	text         string
}

func (e *apiRejection) Error() string { return e.text }

func newAPIRejection(resp *larkcore.ApiResp, code int, text string) error {
	e := &apiRejection{code: code, text: text}
	if resp != nil {
		e.status = resp.StatusCode
	}
	return e
}

// rejectionCode returns the code of an error that sending the same request
// again will not cure. Codes from 99990000 up come from the gateway (token,
// permission, rate, quota). The listed ones are rate limits, "the message is
// being sent" and internal errors. None of them says anything about the
// message.
func rejectionCode(err error) (int, bool) {
	var r *apiRejection
	if !errors.As(err, &r) || r.status >= 500 || r.status == http.StatusTooManyRequests || r.code >= 99990000 {
		return 0, false
	}
	if isRateLimitCode(r.code) || isTemporaryCode(r.code) {
		return 0, false
	}
	return r.code, true
}

// isRateLimitCode reports the codes that ask to call less often. The message
// APIs document only 230020; the generic ones (1000004 method, 1000005 app,
// 90217 TooManyRequest) and 55001 ("call less often, try later") come from the
// generic error code list and may come with HTTP 400. None of them says
// anything about the chat or the message.
func isRateLimitCode(code int) bool {
	switch code {
	case 230020, 11232, 11233, 11247,
		1000004, 1000005, 90217, // generic rate limits
		55001: // "server internal error, call less often"
		return true
	}
	return false
}

func isTemporaryCode(code int) bool {
	switch code {
	case 230049, // still being sent
		1500, 2200, 5000: // internal
		return true
	}
	return false
}

// temporaryCode returns the code of an error that Feishu itself calls
// temporary: its own failure, not a network error, a rate limit or anything
// the gateway answers. The code of a server timeout is 504.
func temporaryCode(err error) (int, bool) {
	var timeout *larkcore.ServerTimeoutError
	if errors.As(err, &timeout) {
		return http.StatusGatewayTimeout, true
	}
	var r *apiRejection
	if !errors.As(err, &r) || r.status == http.StatusTooManyRequests || r.code >= 99990000 || isRateLimitCode(r.code) {
		return 0, false
	}
	return r.code, r.status >= 500 || isTemporaryCode(r.code)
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
	u.expireRejected()
	u.mu.Lock()
	if u.outbox.FullAlerted && u.outbox.percentFull(u.cfg.outboxMaxItems, u.cfg.outboxMaxBytes) < outboxNearlyFull/2 {
		u.outbox.FullAlerted = false // saved with the next change
	}
	u.mu.Unlock()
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
				apart := false
				if code, rejected := rejectionCode(err); rejected && len(b.entries) > 0 {
					slog.Warn(p.tag()+": held messages refused; sending them in parts", "messages", len(b.entries), "code", code)
					err, apart = u.sendInParts(ctx, p, key, b), true
				} else if err != nil && len(b.entries) > 0 {
					u.noteFailure(b.entries, err)
					if code, temporary := temporaryCode(err); temporary && u.dueForParts(b.entries) {
						slog.Warn(p.tag()+": held messages keep failing; looking for the one", "messages", len(b.entries), "code", code)
						err, apart = u.sendInParts(ctx, p, key, b), true
					}
				}
				if err != nil && (errors.Is(err, core.ErrSendQuotaExhausted) || ctx.Err() != nil) {
					return
				}
				if err != nil {
					u.mu.Lock()
					refusal, refused := rejectionCode(err)
					if refused { // of the notice: a refusal of a message does not end up here
						u.chatRefuses(key, b.target, refusal)
					}
					delay := min(max(2*u.flushDelay[key], flushRetryInitial), flushRetryMax)
					u.flushDelay[key] = delay
					delay = u.untilNextMark(key, delay)
					u.flushRetry[key] = u.now().Add(delay)
					u.mu.Unlock()
					if refused {
						u.saveOutbox()
					}
					slog.Error(p.tag()+": resending held messages failed; keeping them", "messages", len(b.entries), "retry_in", delay, "error", err)
					break
				}
				if apart {
					u.mu.Lock()
					u.flushed(key)
					u.mu.Unlock()
					continue // each part was taken off the queue by itself
				}
				u.batchSent(key, b)
				slog.Info(p.tag()+": held messages delivered", "messages", len(b.entries), "dropped", b.dropped)
			}
		}
	}
}

// untilNextMark shortens a retry delay so that the first waiting message is
// tried when it reaches stuckAlertAfter and stuckAsideAfter, and a refusing
// chat when it reaches refusingAlertAfter. u.mu must be held.
func (u *apiUsage) untilNextMark(key string, delay time.Duration) time.Duration {
	if c := u.outbox.Refusing[key]; c != nil && !c.Since.IsZero() {
		if left := c.Since.Add(refusingAlertAfter).Sub(u.now()); left > 0 {
			delay = min(delay, left)
		}
	}
	for _, m := range u.outbox.Entries {
		if m.Target.key() != key {
			continue
		}
		if m.FailingSince.IsZero() {
			break
		}
		for _, mark := range []time.Duration{stuckAlertAfter, stuckAsideAfter} {
			if left := m.FailingSince.Add(mark).Sub(u.now()); left > 0 {
				return min(delay, left)
			}
		}
		break
	}
	return delay
}

// sendInParts sends the messages of b, which was refused as a whole or keeps
// failing, in halves down to single messages, and sets aside the ones refused
// alone or stuck for too long. It starts with a short notice: when that does
// not go out either, the reason is the chat and not what the messages say, and
// all of them stay queued. The error, if any,
// is why it stopped; the messages not dealt with are still queued then.
func (u *apiUsage) sendInParts(ctx context.Context, p *Platform, key string, b *heldBatch) error {
	i18n := u.i18n()
	notice := i18n.Tf(core.MsgAPIUsageHeldInParts, len(b.entries))
	if b.dropped > 0 {
		notice = i18n.Tf(core.MsgAPIUsageHeldDropped, b.dropped) + "\n\n" + notice
	}
	// The refused message may have been the probe of an outage, which left it
	// open whether the quota is back. The notice settles that.
	u.allowProbe()
	if err := p.sendHeld(ctx, &heldBatch{target: b.target, content: notice, about: "in parts", dropped: b.dropped, entries: b.entries}); err != nil {
		if _, temporary := temporaryCode(err); temporary && u.failingFor(b.entries[0]) >= stuckAlertAfter {
			u.markStuck(b.entries[0])
		}
		return err
	}
	// The notice is no progress: the retry delay stays, or a part that keeps
	// failing would bring the notice again every flushRetryInitial.
	u.mu.Lock()
	u.dropsTold(key, b.dropped)
	u.chatAccepts(key)
	u.mu.Unlock()
	u.saveOutbox()

	pause := func() {
		select {
		case <-ctx.Done():
		case <-time.After(resendPause):
		}
	}
	rejected := 0
	var send func(entries []*heldMessage) error
	halves := func(entries []*heldMessage) error {
		if err := send(entries[:len(entries)/2]); err != nil {
			return err
		}
		return send(entries[len(entries)/2:])
	}
	send = func(entries []*heldMessage) error {
		part := &heldBatch{target: entries[len(entries)-1].Target, entries: entries, content: composeHeld(entries)}
		pause()
		err := p.sendHeld(ctx, part)
		if _, refused := rejectionCode(err); refused && len(entries) == 1 {
			part.plain = true // it may be the markup
			pause()
			err = p.sendHeld(ctx, part)
		}
		if err == nil {
			u.batchSent(key, part)
			slog.Info(p.tag()+": held messages delivered", "messages", len(entries))
			return nil
		}
		code, refused := rejectionCode(err)
		if !refused {
			u.noteFailure(entries, err)
			code, temporary := temporaryCode(err)
			failing := u.failingFor(entries[0])
			if !temporary || failing < stuckAlertAfter {
				return err
			}
			if len(entries) > 1 {
				return halves(entries)
			}
			if failing < stuckAsideAfter {
				u.markStuck(entries[0])
				return err
			}
			// Feishu may have gone down since the notice. The message leaves
			// the queue only if the chat takes the news of that.
			pause()
			news := i18n.Tf(core.MsgAPIUsageStuckAsideBody, 1)
			if err := p.sendHeld(ctx, &heldBatch{target: part.target, content: news, about: "stuck", entries: entries}); err != nil {
				return err
			}
			u.setAside(entries[0], code, true)
			return nil
		}
		if len(entries) > 1 {
			return halves(entries)
		}
		u.setAside(entries[0], code, false)
		rejected++
		return nil
	}
	var err error
	if len(b.entries) == 1 {
		err = send(b.entries)
	} else {
		err = halves(b.entries)
	}
	if rejected > 0 {
		pause()
		if err := p.sendHeld(ctx, &heldBatch{target: b.target, content: i18n.Tf(core.MsgAPIUsageRejectedBody, rejected), about: "refused", entries: b.entries}); err != nil {
			slog.Error(p.tag()+": could not tell the chat about refused messages", "messages", rejected, "error", err)
		}
	}
	return err
}

func (p *Platform) sendHeld(ctx context.Context, b *heldBatch) error {
	ctx, cancel := context.WithTimeout(ctx, resendTimeout)
	defer cancel()
	ctx = withMessageUUID(ctx, b.uuid())
	content := p.resolveMentionsInContent(ctx, b.target.ChatID, b.content)
	msgType, body := buildReplyContent(content)
	if b.plain {
		msgType, body = larkim.MsgTypeText, heldTextBody(content)
	}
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
