package engine

func (ctx *Context) Batch(run func()) {
	ctx.mu.Lock()
	defer ctx.mu.Unlock()

	run()
	ctx.Flush()
}

func (ctx *Context) Execute(connection *ConnContext, command Command, send func(Result)) Result {
	var result Result

	ctx.grouped(func() {
		ctx.Store.Maintain(ctx.Store.Now())
		appendsBefore := ctx.groupAppends()
		result = executeOwned(connection, command.Name, command.Args)
		ctx.respond(send, result, appendsBefore)
	})

	if ctx.group != nil && ctx.group.appends >= ctx.group.limit {
		ctx.flushGroup()
	}

	return result
}

func (ctx *Context) Reply(result Result, send func(Result)) {
	ctx.grouped(func() {
		ctx.respond(send, result, ctx.groupAppends())
	})
}

func (ctx *Context) Flush() {
	if ctx.group != nil {
		ctx.flushGroup()
	}
}

func (ctx *Context) Forget(connectionID uint64) {
	ctx.watches.unwatch(connectionID)
}

func (ctx *Context) Done() <-chan struct{} {
	return ctx.done
}

func (ctx *Context) grouped(run func()) {
	if ctx.group == nil {
		run()
		return
	}

	ctx.group.active = true
	defer func() { ctx.group.active = false }()
	run()
}
