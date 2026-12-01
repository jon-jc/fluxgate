package pubsubx

import (
	"context"
	"errors"
	"fmt"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2"
)

// RawMessage is a message exactly as the broker delivered it.
type RawMessage struct {
	// ID is the broker's identifier for the message on the topic it was
	// pulled from.
	ID string
	// Data is the undecoded body.
	Data []byte
	// Attributes are the message attributes.
	Attributes map[string]string
	// PublishTime is when the broker accepted the message on that topic.
	PublishTime time.Time
}

// RawHandler processes one undecoded message. Returning nil acknowledges it;
// an error hands it back for redelivery.
type RawHandler func(ctx context.Context, m RawMessage) error

// RawSubscriber pulls messages without decoding them.
//
// It exists for the dead-letter topic, whose messages are there precisely
// because they may not decode: Subscriber rejects such a message before any
// handler sees it, which is right for the working subscription and useless for
// reading what failed.
type RawSubscriber struct {
	sub  *pubsub.Subscriber
	name string
}

// rawOutstandingBytes bounds the memory held by undecoded messages awaiting a
// handler. An envelope may be as large as maxEnvelopeBytes, so this is sized
// in a few of those rather than in typical messages.
const rawOutstandingBytes = 4 * maxEnvelopeBytes

// NewRawSubscriber builds a RawSubscriber that holds at most maxOutstanding
// unacknowledged messages.
func NewRawSubscriber(client *pubsub.Client, subscription string, maxOutstanding int) (*RawSubscriber, error) {
	switch {
	case client == nil:
		return nil, errors.New("pubsub: client is required")
	case subscription == "":
		return nil, errors.New("pubsub: subscription is required")
	case maxOutstanding <= 0:
		return nil, errors.New("pubsub: outstanding message limit must be positive")
	}

	sub := client.Subscriber(subscription)
	sub.ReceiveSettings = pubsub.ReceiveSettings{
		MaxOutstandingMessages: maxOutstanding,
		MaxOutstandingBytes:    rawOutstandingBytes,
		NumGoroutines:          1,
		MaxExtension:           2 * time.Minute,
	}
	return &RawSubscriber{sub: sub, name: subscription}, nil
}

// Receive runs handle for each message until ctx is cancelled, which returns
// nil. Any other return is the reason pulling stopped: a subscription that
// does not exist, or one this identity may not read.
func (s *RawSubscriber) Receive(ctx context.Context, handle RawHandler) error {
	err := s.sub.Receive(ctx, func(ctx context.Context, msg *pubsub.Message) {
		if settleErr := invokeRaw(ctx, handle, msg); settleErr != nil {
			msg.Nack()
			return
		}
		msg.Ack()
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("receive on %s: %w", s.name, err)
	}
	return nil
}

// invokeRaw runs the handler, converting a panic into an error. A panic on a
// Receive goroutine would take the process down with it, and the message that
// caused it would be redelivered to the replacement.
func invokeRaw(ctx context.Context, handle RawHandler, msg *pubsub.Message) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("handler panicked: %v", rec)
		}
	}()
	return handle(ctx, RawMessage{
		ID:          msg.ID,
		Data:        msg.Data,
		Attributes:  msg.Attributes,
		PublishTime: msg.PublishTime,
	})
}
