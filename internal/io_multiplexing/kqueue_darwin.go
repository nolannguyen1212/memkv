package io_multiplexing

import (
	"errors"
	"time"

	"golang.org/x/sys/unix"
)

type Multiplexer struct {
	kqueueFD int
	native   []unix.Kevent_t
	events   []Event
}

func New() (*Multiplexer, error) {
	kqueueFD, err := unix.Kqueue()

	if err != nil {
		return nil, err
	}

	unix.CloseOnExec(kqueueFD)
	return &Multiplexer{kqueueFD: kqueueFD, native: make([]unix.Kevent_t, maxEvents)}, nil
}

func (multiplexer *Multiplexer) Add(fd int) error {
	return multiplexer.control(fd, unix.EVFILT_READ, unix.EV_ADD)
}

func (multiplexer *Multiplexer) Watch(fd int, writable bool) error {
	if writable {
		return multiplexer.control(fd, unix.EVFILT_WRITE, unix.EV_ADD)
	}

	return multiplexer.control(fd, unix.EVFILT_WRITE, unix.EV_DELETE)
}

func (multiplexer *Multiplexer) Remove(fd int) error {
	if err := multiplexer.Watch(fd, false); err != nil && !errors.Is(err, unix.ENOENT) {
		return err
	}

	return multiplexer.control(fd, unix.EVFILT_READ, unix.EV_DELETE)
}

func (multiplexer *Multiplexer) Wait(timeout time.Duration) ([]Event, error) {
	limit := unix.NsecToTimespec(timeout.Nanoseconds())
	count, err := unix.Kevent(multiplexer.kqueueFD, nil, multiplexer.native, &limit)

	if errors.Is(err, unix.EINTR) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	multiplexer.events = multiplexer.events[:0]

	for _, event := range multiplexer.native[:count] {
		multiplexer.events = append(multiplexer.events, Event{
			FD:       int(event.Ident),
			Readable: event.Filter == unix.EVFILT_READ,
			Writable: event.Filter == unix.EVFILT_WRITE,
		})
	}

	return multiplexer.events, nil
}

func (multiplexer *Multiplexer) Close() {
	_ = unix.Close(multiplexer.kqueueFD)
}

func (multiplexer *Multiplexer) control(ident, filter, flags int) error {
	var change unix.Kevent_t
	unix.SetKevent(&change, ident, filter, flags)
	_, err := unix.Kevent(multiplexer.kqueueFD, []unix.Kevent_t{change}, nil, nil)
	return err
}
