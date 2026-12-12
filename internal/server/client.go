package server

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"time"

	"github.com/nolannguyen1212/memkv/internal/engine"
	"github.com/nolannguyen1212/memkv/internal/resp"
	"golang.org/x/sys/unix"
)

const (
	readBufferSize = 64 << 10
	outputLimit    = 256 << 20
)

type client struct {
	fd         int
	session    session
	input      []byte
	output     []byte
	lastActive time.Time
	writing    bool
	closing    bool
	closed     bool
}

func (events *eventLoop) read(current *client) {
	count, err := unix.Read(current.fd, events.buffer)

	if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EINTR) {
		return
	}

	if err != nil {
		events.drop(current)
		return
	}

	if count == 0 {
		current.closing = true
		events.dirty = append(events.dirty, current)
		return
	}

	current.lastActive = time.Now()
	current.input = append(current.input, events.buffer[:count]...)
	events.process(current)
}

func (events *eventLoop) process(current *client) {
	consumed := 0
	send := func(result engine.Result) { events.send(current, result) }

	for !current.closed {
		request, length, status := resp.DecodeFrame(current.input[consumed:], events.server.config.RESPLimits)

		if status == resp.StatusIncomplete {
			break
		}

		if status == resp.StatusInvalid {
			current.closing = true
			events.dirty = append(events.dirty, current)
			break
		}

		command, valid := parseCommand(request)
		rejection, rejected := current.session.reject(command, valid)

		switch {
		case rejected:
			events.server.ctx.Reply(rejection, send)
		case command.Name == "PSYNC":
			events.handOff(current, current.input[consumed:])
			return
		default:
			result := events.server.ctx.Execute(current.session.context, command, send)
			events.server.record(&current.session, command, result)
		}

		consumed += length
	}

	current.input = append(current.input[:0], current.input[consumed:]...)

	if len(current.input) == 0 && cap(current.input) > readBufferSize {
		current.input = nil
	}
}

func (events *eventLoop) send(current *client, result engine.Result) {
	if current.closed {
		return
	}

	current.output = append(current.output, resp.Encode(resultToRESP(result))...)
	events.dirty = append(events.dirty, current)

	if len(current.output) > outputLimit {
		events.drop(current)
	}
}

func (events *eventLoop) write(current *client) {
	if current.closed {
		return
	}

	if len(current.output) > 0 {
		count, err := unix.Write(current.fd, current.output)

		if err != nil && !errors.Is(err, unix.EAGAIN) && !errors.Is(err, unix.EINTR) {
			events.drop(current)
			return
		}

		if count > 0 {
			current.output = current.output[count:]
			current.lastActive = time.Now()
		}
	}

	if current.closing {
		events.drop(current)
		return
	}

	if writing := len(current.output) > 0; writing != current.writing {
		if err := events.multiplexer.Watch(current.fd, writing); err != nil {
			events.drop(current)
			return
		}

		current.writing = writing
	}
}

func (events *eventLoop) drop(current *client) {
	if current.closed {
		return
	}

	current.closed = true
	delete(events.clients, current.fd)
	_ = unix.Close(current.fd)
	events.server.ctx.Forget(current.session.context.ID)
	events.server.ctx.ConnectionClosed()
}

func (events *eventLoop) handOff(current *client, input []byte) {
	events.server.ctx.Flush()

	if current.closed {
		return
	}

	if err := events.multiplexer.Remove(current.fd); err != nil {
		events.drop(current)
		return
	}

	current.closed = true
	delete(events.clients, current.fd)
	file := os.NewFile(uintptr(current.fd), "replica")
	conn, err := net.FileConn(file)
	_ = file.Close()

	if err == nil && !events.server.trackConnection(conn) {
		err = errors.Join(net.ErrClosed, conn.Close())
	}

	if err != nil {
		events.server.logger.Error("hand off connection", "error", err)
		events.server.ctx.ConnectionClosed()
		return
	}

	current.session.context.Connection = conn
	go events.server.resumeSession(conn, bytes.Clone(input), current.output, current.session)
}

func (server *Server) resumeSession(conn net.Conn, input, output []byte, current session) {
	err := conn.SetWriteDeadline(time.Now().Add(server.config.WriteTimeout))

	if err == nil {
		_, err = conn.Write(output)
	}

	if err != nil {
		_ = conn.Close()
	}

	source := io.MultiReader(bytes.NewReader(input), conn)
	server.runSession(conn, source, current.context, current.authenticated)
}
