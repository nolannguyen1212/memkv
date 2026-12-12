package replication

import "sync"

type Backlog struct {
	ring *ringBuffer
	mu   sync.RWMutex
}

func NewBacklog(capacity int) *Backlog {
	return &Backlog{ring: newRingBuffer(capacity)}
}

func (backlog *Backlog) Write(data []byte) {
	backlog.mu.Lock()
	defer backlog.mu.Unlock()
	backlog.ring.write(data)
}

func (backlog *Backlog) CurrentOffset() int64 {
	backlog.mu.RLock()
	defer backlog.mu.RUnlock()
	return backlog.ring.tail
}

func (backlog *Backlog) CanServe(offset int64) bool {
	backlog.mu.RLock()
	defer backlog.mu.RUnlock()
	return backlog.ring.contains(offset)
}

func (backlog *Backlog) ReadFrom(offset int64) []byte {
	backlog.mu.RLock()
	defer backlog.mu.RUnlock()
	return backlog.ring.readFrom(offset)
}
