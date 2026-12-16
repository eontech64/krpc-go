package krpcgo

import (
	"context"
	"sync"

	"github.com/atburke/krpc-go/lib/utils"
	"github.com/ztrue/tracerr"
)

// StreamClient routes stream updates, which the KRPCClient receives on its
// connection, to the local listeners of each stream.
type StreamClient struct {
	sync.RWMutex
	streams map[uint64]*streamManager
}

// NewStreamClient creates a new stream client.
func NewStreamClient() *StreamClient {
	return &StreamClient{
		streams: make(map[uint64]*streamManager),
	}
}

func (s *StreamClient) getStreamManager(id uint64) *streamManager {
	s.RLock()
	sm, ok := s.streams[id]
	s.RUnlock()
	if ok {
		return sm
	}

	s.Lock()
	defer s.Unlock()
	// Check if the stream was created by another thread in between locks.
	sm, ok = s.streams[id]
	if ok {
		return sm
	}
	sm = newStreamManager(id)
	s.streams[id] = sm
	return sm
}

// WriteToStream writes data to a particular stream.
func (s *StreamClient) WriteToStream(id uint64, b []byte) {
	sm := s.getStreamManager(id)
	sm.write(b)
}

// GetStream gets a byte stream for a particular stream ID.
func (s *StreamClient) GetStream(id uint64) *Stream[[]byte] {
	return s.getStreamManager(id).newStream()
}

// DeleteStream removes a byte stream for a particular stream ID. Note that
// if the stream hasn't yet been closed on the kRPC server, a new local stream
// will eventually be recreated.
func (s *StreamClient) DeleteStream(id uint64) {
	s.Lock()
	defer s.Unlock()
	delete(s.streams, id)
}

type streamManager struct {
	id       uint64
	channels map[int]chan []byte
	newID    func() int
	sync.RWMutex
}

func newStreamManager(id uint64) *streamManager {
	return &streamManager{
		id:       id,
		channels: make(map[int]chan []byte),
		newID:    utils.NewIDGenerator(),
	}
}

func (sm *streamManager) newStream() *Stream[[]byte] {
	sm.Lock()
	defer sm.Unlock()

	c := make(chan []byte)
	idx := sm.newID()
	sm.channels[idx] = c
	s := &Stream[[]byte]{
		C:     c,
		ID:    sm.id,
		clone: sm.newStream,
	}
	s.AddCloser(func() error {
		sm.deleteStream(idx)
		return nil
	})
	return s
}

func (sm *streamManager) deleteStream(idx int) {
	sm.Lock()
	defer sm.Unlock()

	delete(sm.channels, idx)
}

func (sm *streamManager) write(b []byte) {
	sm.RLock()
	defer sm.RUnlock()

	for _, ch := range sm.channels {
		select {
		case ch <- b:
		// Don't update channel if no one is listening.
		default:
		}
	}
}

// Stream is a struct for receiving stream data.
type Stream[T any] struct {
	C       chan T
	ID      uint64
	clone   func() *Stream[T]
	closers []func() error
}

// Clone clones the stream for another thread to listen on.
func (s *Stream[T]) Clone() *Stream[T] {
	return s.clone()
}

func (s *Stream[T]) AddCloser(close func() error) {
	s.closers = append(s.closers, close)
}

// Close closes the stream.
func (s *Stream[T]) Close() error {
	for _, close := range s.closers {
		if err := close(); err != nil {
			return tracerr.Wrap(err)
		}
	}
	return nil
}

// MapStream converts a stream to another type.
func MapStream[S, T any](src *Stream[S], m func(S) T) *Stream[T] {
	ctx, cancel := context.WithCancel(context.Background())
	dst := &Stream[T]{
		C:  make(chan T),
		ID: src.ID,
		clone: func() *Stream[T] {
			return MapStream(src.Clone(), m)
		},
	}

	dst.AddCloser(func() error {
		cancel()
		return tracerr.Wrap(src.Close())
	})

	go func() {
		for {
			select {
			case data := <-src.C:
				dst.C <- m(data)
			case <-ctx.Done():
				return
			}
		}
	}()

	return dst
}
