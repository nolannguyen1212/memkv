package replication

import (
	"bytes"
	"testing"
)

func BenchmarkBacklogWrite(b *testing.B) {
	for name, size := range map[string]int{"64B": 64, "4KB": 4 << 10} {
		b.Run(name, func(b *testing.B) {
			backlog := NewBacklog(1 << 20)
			data := bytes.Repeat([]byte("x"), size)
			b.SetBytes(int64(size))

			for b.Loop() {
				backlog.Write(data)
			}
		})
	}
}

func BenchmarkBacklogReadFrom(b *testing.B) {
	backlog := NewBacklog(1 << 20)
	backlog.Write(bytes.Repeat([]byte("x"), 3<<19))
	offset := backlog.CurrentOffset() - 64<<10
	b.SetBytes(64 << 10)

	for b.Loop() {
		backlog.ReadFrom(offset)
	}
}
