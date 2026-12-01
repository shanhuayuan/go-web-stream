package store

import (
	"errors"
	"sync"

	"github.com/shanhuayuna/go-web-stream/message"
)

type MemoryStore struct {
	mu           sync.RWMutex
	messages     []message.Message
	baseOffset   int64
	maxRetention int
}

func NewMemoryStore(maxRetention int) (*MemoryStore, error) {
	if maxRetention <= 0 {
		return nil, errors.New("")
	}

	s := &MemoryStore{
		messages:     make([]message.Message, 0, maxRetention),
		maxRetention: maxRetention,
		baseOffset:   0,
	}
	return s, nil
}

func (s *MemoryStore) Append(msg message.Message) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	nextOffset := s.baseOffset + int64(len(s.messages))
	msg.Offset = nextOffset

	if len(s.messages) >= s.maxRetention {
		s.messages = s.messages[1:]
		s.baseOffset++
	}

	s.messages = append(s.messages, msg)
	return nextOffset, nil
}

func (s *MemoryStore) Since(fromOffset int64) ([]message.Message, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if fromOffset < s.baseOffset {
		return nil, errors.New("")
	}

	sliceIndex := int(fromOffset - s.baseOffset)

	if sliceIndex >= len(s.messages) {
		return []message.Message{}, nil
	}

	result := make([]message.Message, len(s.messages)-sliceIndex)
	copy(result, s.messages[sliceIndex:])
	return result, nil
}

func (s *MemoryStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.messages)
}

func (s *MemoryStore) LatestOffset() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.messages) == 0 {
		return -1
	}

	return s.messages[len(s.messages)-1].Offset
}

func (s *MemoryStore) Close() error {
	return nil
}

var _ Store = (*MemoryStore)(nil)
