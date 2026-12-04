package discovery

import "context"

type Event = string

const (
	EventUnknown = Event("")
	EventInit    = Event("init")
	EventTick    = Event("tick")
	EventForce   = Event("force")
)

type ctxEventTypeKey struct{}

func EventType(ctx context.Context) Event {
	if eventType, ok := ctx.Value(ctxEventTypeKey{}).(Event); ok {
		return eventType
	}

	return EventUnknown
}

func WithEvent(ctx context.Context, event Event) context.Context {
	return context.WithValue(ctx,
		ctxEventTypeKey{},
		event,
	)
}
