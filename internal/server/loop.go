package server

import (
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/nolannguyen1212/memkv/internal/engine"
	"github.com/nolannguyen1212/memkv/internal/io_multiplexing"
	"golang.org/x/sys/unix"
)

const (
	idleCheckInterval = 100 * time.Millisecond
	acceptRetryDelay  = 10 * time.Millisecond
)

type eventLoop struct {
	server      *Server
	multiplexer *io_multiplexing.Multiplexer
	listenerFD  int
	clients     map[int]*client
	dirty       []*client
	buffer      []byte
}

func (server *Server) runEventLoop(listener net.Listener) error {
	tcpListener, ok := listener.(*net.TCPListener)

	if !ok {
		return errors.Join(fmt.Errorf("serve %T: listener must be TCP", listener), listener.Close())
	}

	if !server.trackEventLoop() {
		return nil
	}

	defer server.waitGroup.Done()
	file, err := tcpListener.File()

	if err != nil {
		return errors.Join(fmt.Errorf("duplicate listener: %w", err), listener.Close())
	}

	defer func() { _ = file.Close() }()
	events, err := newEventLoop(server, file)

	if err != nil {
		return errors.Join(fmt.Errorf("start event loop: %w", err), listener.Close())
	}

	defer events.multiplexer.Close()
	return events.run()
}

func (server *Server) trackEventLoop() bool {
	server.connMutex.Lock()
	defer server.connMutex.Unlock()

	if server.stopping() {
		return false
	}

	server.waitGroup.Add(1)
	return true
}

func (server *Server) stopping() bool {
	select {
	case <-server.shutdownChan:
		return true
	case <-server.ctx.Done():
		return true
	default:
		return false
	}
}

func newEventLoop(server *Server, listener *os.File) (*eventLoop, error) {
	listenerFD := int(listener.Fd())

	if err := unix.SetNonblock(listenerFD, true); err != nil {
		return nil, err
	}

	multiplexer, err := io_multiplexing.New()

	if err != nil {
		return nil, err
	}

	if err := multiplexer.Add(listenerFD); err != nil {
		multiplexer.Close()
		return nil, err
	}

	return &eventLoop{
		server:      server,
		multiplexer: multiplexer,
		listenerFD:  listenerFD,
		clients:     make(map[int]*client),
		buffer:      make([]byte, readBufferSize),
	}, nil
}

func (events *eventLoop) run() error {
	defer events.server.ctx.Batch(events.closeClients)

	for !events.server.stopping() {
		ready, err := events.multiplexer.Wait(idleCheckInterval)

		if err != nil {
			return fmt.Errorf("wait for events: %w", err)
		}

		events.server.ctx.Batch(func() { events.readReady(ready) })
		events.server.ctx.Batch(func() { events.finish(ready) })
	}

	return nil
}

func (events *eventLoop) readReady(ready []io_multiplexing.Event) {
	for _, event := range ready {
		if current := events.clients[event.FD]; current != nil && event.Readable {
			events.read(current)
		}
	}
}

func (events *eventLoop) finish(ready []io_multiplexing.Event) {
	acceptable := false

	for _, event := range ready {
		if event.FD == events.listenerFD {
			acceptable = true
		} else if current := events.clients[event.FD]; current != nil && event.Writable {
			events.write(current)
		}
	}

	for _, current := range events.dirty {
		events.write(current)
	}

	events.dirty = events.dirty[:0]
	events.closeIdle()

	if acceptable {
		events.accept()
	}
}

func (events *eventLoop) accept() {
	for {
		fd, _, err := unix.Accept(events.listenerFD)

		if errors.Is(err, unix.EAGAIN) {
			return
		}

		if err != nil {
			events.server.logger.Error("accept connection", "error", err)
			time.Sleep(acceptRetryDelay)
			return
		}

		unix.CloseOnExec(fd)

		if err := errors.Join(unix.SetNonblock(fd, true), events.multiplexer.Add(fd)); err != nil {
			events.server.logger.Error("watch connection", "error", err)
			_ = unix.Close(fd)
			continue
		}

		_ = unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_NODELAY, 1)
		_ = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE, 1)

		events.clients[fd] = &client{
			fd: fd,
			session: session{
				context:       engine.NewClientContext(events.server.ctx),
				authenticated: events.server.config.Auth == "",
			},
			lastActive: time.Now(),
		}
		events.server.ctx.ConnectionOpened()
	}
}

func (events *eventLoop) closeIdle() {
	for _, current := range events.clients {
		if time.Since(current.lastActive) > events.server.config.ReadTimeout {
			events.drop(current)
		}
	}
}

func (events *eventLoop) closeClients() {
	for _, current := range events.clients {
		events.drop(current)
	}
}
