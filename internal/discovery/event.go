package discovery

import "context"

const (
	EventInit  = "init"
	EventTick  = "tick"
	EventForce = "force"
)

type eventKey struct{}

func EventType(ctx context.Context) string {
	event, _ := ctx.Value(eventKey{}).(string)

	return event
}

func WithEvent(ctx context.Context, event string) context.Context {
	return context.WithValue(ctx, eventKey{}, event)
}
