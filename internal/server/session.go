package server

import "github.com/nolannguyen1212/memkv/internal/engine"

type session struct {
	context       *engine.ConnContext
	authenticated bool
}

func (current *session) reject(command engine.Command, valid bool) (engine.Result, bool) {
	if !valid {
		return engine.Result{Type: engine.ResultError, String: "ERR invalid command frame"}, true
	}

	if current.authenticated || command.Name == "AUTH" || command.Name == "PING" {
		return engine.Result{}, false
	}

	return engine.Result{Type: engine.ResultError, String: "NOAUTH Authentication required."}, true
}

func (server *Server) record(current *session, command engine.Command, result engine.Result) {
	if !current.authenticated && command.Name == "AUTH" {
		current.authenticated = result.Type == engine.ResultSimpleString && result.String == "OK"
		return
	}

	server.ctx.CommandProcessed()
}
