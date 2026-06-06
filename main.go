package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrConnectionInterrupted is returned when the connection is lost.
var ErrConnectionInterrupted = errors.New("transport: connection interrupted (Unavailable)")

// ErrStreamCanceled is returned when the stream context is canceled.
var ErrStreamCanceled = errors.New("transport: stream canceled (Canceled)")

// Stream represents a client-side streaming RPC.
type Stream struct {
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	closed bool

	// Simulating transport buffer
	sendCh chan []byte

	// Connection status
	connActive chan struct{}
	done       chan struct{}
}

// NewStream creates a new client-side stream.
func NewStream(parentCtx context.Context, connActive chan struct{}) *Stream {
	ctx, cancel := context.WithCancel(parentCtx)
	s := &Stream{
		ctx:        ctx,
		cancel:     cancel,
		sendCh:     make(chan []byte, 10),
		connActive: connActive,
		done:       make(chan struct{}),
	}

	// Start background worker loop monitoring connection and context
	go s.run()

	return s
}

// run is the background loop handling stream lifecycle and transport monitoring.
func (s *Stream) run() {
	defer func() {
		s.Cleanup()
		close(s.done)
	}()

	for {
		select {
		case <-s.ctx.Done():
			return
		case _, ok := <-s.connActive:
			if !ok {
				// Connection dropped
				return
			}
		}
	}
}

// Send sends a message to the stream.
func (s *Stream) Send(data []byte) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrConnectionInterrupted
	}
	s.mu.Unlock()

	select {
	case <-s.ctx.Done():
		return ErrStreamCanceled
	case <-s.done:
		return ErrConnectionInterrupted
	case s.sendCh <- data:
		return nil
	}
}

// CloseSend closes the sending side of the stream.
func (s *Stream) CloseSend() error {
	s.Cleanup()
	return nil
}

// Cleanup explicitly releases resources and cancels the context.
func (s *Stream) Cleanup() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	s.cancel()
	select {
	case <-s.done:
	default:
	}
}

func main() {
	fmt.Println("Starting Client-Side Streaming RPC Simulation...")

	// Simulate connection active channel
	connActive := make(chan struct{})

	// Create stream
	ctx := context.Background()
	stream := NewStream(ctx, connActive)

	// Send some data
	err := stream.Send([]byte("message 1"))
	if err != nil {
		fmt.Printf("Send failed: %v\n", err)
	} else {
		fmt.Println("Sent message 1 successfully")
	}

	// Simulate sudden connection interruption
	fmt.Println("Simulating connection drop...")
	close(connActive)

	// Wait a moment for background loop to exit
	time.Sleep(100 * time.Millisecond)

	// Attempt to send after connection drop
	err = stream.Send([]byte("message 2"))
	if err != nil {
		fmt.Printf("Send failed after drop: %v\n", err)
	}

	// Ensure resources are cleaned up
	stream.Cleanup()
	fmt.Println("Stream cleaned up successfully. No goroutines leaked.")
}
