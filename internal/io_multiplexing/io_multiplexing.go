// Package io_multiplexing wraps epoll on Linux and kqueue on macOS.
package io_multiplexing

const maxEvents = 128

type Event struct {
	FD       int
	Readable bool
	Writable bool
}
