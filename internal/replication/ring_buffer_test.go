package replication

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestRingBufferWrapsAroundTheEnd(t *testing.T) {
	ring := newRingBuffer(5)
	ring.write([]byte("abcd"))
	ring.write([]byte("efg"))

	if ring.head != 2 || ring.tail != 7 {
		t.Fatalf("head, tail = %d, %d, want 2, 7", ring.head, ring.tail)
	}

	if actual := string(ring.readFrom(2)); actual != "cdefg" {
		t.Fatalf("readFrom(2) = %q, want cdefg", actual)
	}

	if actual := string(ring.readFrom(5)); actual != "fg" {
		t.Fatalf("readFrom(5) = %q, want fg", actual)
	}
}

func TestRingBufferKeepsOnlyTheLastBytesOfALargeWrite(t *testing.T) {
	ring := newRingBuffer(4)
	ring.write([]byte("ab"))
	ring.write([]byte("cdefghi"))

	if ring.head != 5 || ring.tail != 9 {
		t.Fatalf("head, tail = %d, %d, want 5, 9", ring.head, ring.tail)
	}

	if actual := string(ring.readFrom(5)); actual != "fghi" {
		t.Fatalf("readFrom(5) = %q, want fghi", actual)
	}
}

func TestRingBufferRejectsOffsetsOutsideTheWindow(t *testing.T) {
	ring := newRingBuffer(4)
	ring.write([]byte("abcdef"))

	for _, offset := range []int64{-1, 1, 7} {
		if ring.contains(offset) || ring.readFrom(offset) != nil {
			t.Fatalf("offset %d is outside [2, 6] but was served", offset)
		}
	}

	if actual := ring.readFrom(6); actual == nil || len(actual) != 0 {
		t.Fatalf("readFrom(tail) = %v, want an empty slice", actual)
	}
}

func TestRingBufferMatchesASimpleModel(t *testing.T) {
	random := rand.New(rand.NewSource(1))

	for _, capacity := range []int{1, 3, 8, 64} {
		ring := newRingBuffer(capacity)
		var model []byte

		for range 500 {
			data := make([]byte, random.Intn(2*capacity+1))
			random.Read(data)
			ring.write(data)
			model = append(model, data...)
			window := model[max(0, len(model)-capacity):]
			offset := int64(len(model) - len(window) + random.Intn(len(window)+1))

			if actual := ring.readFrom(offset); !bytes.Equal(actual, model[offset:]) {
				t.Fatalf("capacity %d: readFrom(%d) = %q, want %q", capacity, offset, actual, model[offset:])
			}
		}
	}
}
