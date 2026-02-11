package handler

import (
	"context"

	main_handler "github.com/Rivalz-ai/worker-strategy.max-yield-v2/modules/main/handler"

	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/platform/base/event"
	"github.com/Rivalz-ai/worker-strategy.max-yield-v2/worker"
)

type Handler struct {
	wk *worker.Worker
}

func (h *Handler) Init(wk *worker.Worker) {
	h.wk = wk
}
func (h *Handler) ProcessEvent(e event.Event, ctx context.Context) error {
	handler := &main_handler.MainHandler{}
	handler.Init(h.wk)
	return handler.ProcessEvent(e, ctx)
}
