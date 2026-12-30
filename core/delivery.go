package core

import (
	"context"
	"errors"
	"fmt"
)

// ErrSendQuotaExhausted marks a platform call that was refused because the
// platform's API quota is used up. Retrying does not help until the quota is
// restored.
var ErrSendQuotaExhausted = errors.New("platform API quota used up")

// ErrMessageHeld marks a message that was not sent but that the platform kept
// and will send later by itself. The user has not seen it, so it is still an
// error; but the caller must not send the content again another way, and must
// go on with the rest of the reply (the next chunk of a long answer is a
// message of its own, which the platform has not kept yet).
var ErrMessageHeld = errors.New("message held for later delivery")

type withoutHoldKey struct{}

// WithoutHold marks a send whose caller has to know whether the message
// arrived: a platform that cannot deliver it now must not hold it.
func WithoutHold(ctx context.Context) context.Context {
	return context.WithValue(ctx, withoutHoldKey{}, true)
}

// MayHold reports whether a message sent with ctx may be held.
func MayHold(ctx context.Context) bool { return ctx.Value(withoutHoldKey{}) == nil }

// noteDelivery records err, the result of sending a part of a turn's answer,
// for the cron or timer run that takes it with takeDeliveryError. It returns
// the error the turn has to act on: nil for a held message, which needs no
// fallback and does not stop the turn.
func (s *Session) noteDelivery(err error) error {
	if err == nil {
		return nil
	}
	s.deliveryMu.Lock()
	s.deliveryErr = err
	s.deliveryMu.Unlock()
	if errors.Is(err, ErrMessageHeld) {
		return nil
	}
	return err
}

// takeDeliveryError returns the last recorded delivery error and clears it.
func (s *Session) takeDeliveryError() error {
	s.deliveryMu.Lock()
	defer s.deliveryMu.Unlock()
	err := s.deliveryErr
	s.deliveryErr = nil
	return err
}

// SetFailUndeliveredJobs makes a cron or timer run fail when its result could
// not be sent, instead of being recorded as completed. Off by default. Call it
// before the engine starts.
func (e *Engine) SetFailUndeliveredJobs(fail bool) {
	e.failUndeliveredJobs = fail
}

// undeliveredJobErr turns the error of sending a job's result into the job's
// own error, or nil when that is not configured.
func (e *Engine) undeliveredJobErr(err error) error {
	if err == nil || !e.failUndeliveredJobs {
		return nil
	}
	return fmt.Errorf("result not delivered: %w", err)
}

// sendShellJobResult sends the final output of a shell job: into the progress
// message when there is one, otherwise as a new message.
//
// A failed update of the progress message has always been ignored. It is sent
// as a new message only when the platform is out of quota (so that the
// platform can hold it) or when undelivered jobs count as failed.
func (e *Engine) sendShellJobResult(p Platform, replyCtx, progressHandle any, content string) error {
	if progressHandle != nil {
		err := updaterFor(p).UpdateMessage(e.ctx, progressHandle, content)
		if err == nil || (!e.failUndeliveredJobs && !errors.Is(err, ErrSendQuotaExhausted)) {
			return nil
		}
	}
	return e.sendWithError(p, replyCtx, content)
}

// multiPartSend tracks one external send made of a text and attachments. When
// the platform is out of quota the remaining parts are still handed to it, so
// that it can hold or note each of them; held is then the result of the send:
// ErrMessageHeld only when every part it could not send was held.
type multiPartSend struct{ held error }

// check returns the error that ends the send, if any.
func (m *multiPartSend) check(err error) error {
	if errors.Is(err, ErrMessageHeld) || errors.Is(err, ErrSendQuotaExhausted) {
		if m.held == nil || errors.Is(m.held, ErrMessageHeld) {
			m.held = err
		}
		return nil
	}
	return err
}
