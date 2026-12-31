package localworld

import (
	"context"

	"github.com/eriicafes/go-workflow/worlds"
)

// EventsSubscribe pushes the run's events after afterSlot as they commit, in
// this process or in another on the same database.
func (w *World) EventsSubscribe(ctx context.Context, runID worlds.RunID, afterSlot uint64, onEvent func(worlds.Event), onError func(error)) func() {
	return worlds.FeedEvents(ctx, w, runID, afterSlot, func() (<-chan struct{}, func()) {
		return w.signals.wait(subject{runEvents, string(runID)})
	}, onEvent, onError)
}
