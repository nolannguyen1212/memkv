package replication

type ringBuffer struct {
	data []byte
	head int64
	tail int64
}

func newRingBuffer(capacity int) *ringBuffer {
	return &ringBuffer{data: make([]byte, capacity)}
}

func (ring *ringBuffer) write(data []byte) {
	capacity := int64(len(ring.data))

	if int64(len(data)) > capacity {
		ring.tail += int64(len(data)) - capacity
		data = data[len(data)-len(ring.data):]
	}

	start := ring.tail % capacity
	copied := copy(ring.data[start:], data)
	copy(ring.data, data[copied:])
	ring.tail += int64(len(data))
	ring.head = max(ring.head, ring.tail-capacity)
}

func (ring *ringBuffer) contains(offset int64) bool {
	return ring.head <= offset && offset <= ring.tail
}

func (ring *ringBuffer) readFrom(offset int64) []byte {
	if !ring.contains(offset) {
		return nil
	}

	result := make([]byte, ring.tail-offset)
	copied := copy(result, ring.data[offset%int64(len(ring.data)):])
	copy(result[copied:], ring.data)
	return result
}
