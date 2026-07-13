package kafka

import (
	"context"
	"errors"
	"sync"
)

// Reader represents a Kafka reader.
type Reader struct {
	mu     sync.Mutex
	done   chan struct{}
	cancel context.CancelFunc
	ctx    context.Context
}

// Close closes the reader and unblocks any pending ReadMessage calls.
func (r *Reader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	select {
	case <-r.done:
		return nil
	default:
		close(r.done)
		r.cancel()
	}
	return nil
}

// ReadMessage reads the next message from the reader.
func (r *Reader) ReadMessage(ctx context.Context) (Message, error) {
	for {
		select {
		case <-r.done:
			return Message{}, errors.New("reader closed")
		case <-ctx.Done():
			return Message{}, ctx.Err()
		default:
			// Logic to attempt connection or read message
			// If reconnection is needed, it must select on r.done
			return Message{}, nil
		}
	}
}

type Message struct{}
