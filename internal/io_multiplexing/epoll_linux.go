package io_multiplexing

import (
	"errors"
	"time"

	"golang.org/x/sys/unix"
)

type Multiplexer struct {
	epollFD int
	native  []unix.EpollEvent
	events  []Event
}

func New() (*Multiplexer, error) {
	epollFD, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)

	if err != nil {
		return nil, err
	}

	return &Multiplexer{epollFD: epollFD, native: make([]unix.EpollEvent, maxEvents)}, nil
}

func (multiplexer *Multiplexer) Add(fd int) error {
	return multiplexer.control(unix.EPOLL_CTL_ADD, fd, unix.EPOLLIN)
}

func (multiplexer *Multiplexer) Watch(fd int, writable bool) error {
	interest := uint32(unix.EPOLLIN)

	if writable {
		interest |= unix.EPOLLOUT
	}

	return multiplexer.control(unix.EPOLL_CTL_MOD, fd, interest)
}

func (multiplexer *Multiplexer) Remove(fd int) error {
	return multiplexer.control(unix.EPOLL_CTL_DEL, fd, 0)
}

func (multiplexer *Multiplexer) Wait(timeout time.Duration) ([]Event, error) {
	count, err := unix.EpollWait(multiplexer.epollFD, multiplexer.native, int(timeout.Milliseconds()))

	if errors.Is(err, unix.EINTR) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	multiplexer.events = multiplexer.events[:0]

	for _, event := range multiplexer.native[:count] {
		multiplexer.events = append(multiplexer.events, Event{
			FD:       int(event.Fd),
			Readable: event.Events&(unix.EPOLLIN|unix.EPOLLHUP|unix.EPOLLERR) != 0,
			Writable: event.Events&unix.EPOLLOUT != 0,
		})
	}

	return multiplexer.events, nil
}

func (multiplexer *Multiplexer) Close() {
	_ = unix.Close(multiplexer.epollFD)
}

func (multiplexer *Multiplexer) control(operation, fd int, interest uint32) error {
	return unix.EpollCtl(multiplexer.epollFD, operation, fd, &unix.EpollEvent{Events: interest, Fd: int32(fd)})
}
