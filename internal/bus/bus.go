// Package bus routes, labels and publishes event-core's proto events.
//
// Routing comes from the (eventcore.v1.event) and (eventcore.v1.job)
// options of the messages registered in protoregistry.GlobalFiles.
// Metadata travels in NATS headers and the body is the proto-encoded
// event (D7), so readers can inspect events without decoding them.
package bus

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
)

// Header names (D7).
const (
	headerSpec        = "Ec-Spec"
	headerID          = "Ec-Id"
	headerType        = "Ec-Type"
	headerTime        = "Ec-Time"
	headerSource      = "Ec-Source"
	headerTraceparent = "traceparent"
	headerMsgID       = "Nats-Msg-Id"
)

// specVersion is the value of the Ec-Spec header: the metadata format
// version.
const specVersion = "1"

// defaultMaxAttempts applies when a job option leaves max_attempts at 0.
const defaultMaxAttempts = 5

// DefaultPool is the pool of jobs pushed and subscribed without
// WithPool.
const DefaultPool = "default"

var (
	// ErrNotAnEvent is returned by Publish for a message whose type has
	// no (eventcore.v1.event) option.
	ErrNotAnEvent = errors.New("bus: message type has no (eventcore.v1.event) option")
	// ErrNotAJob is returned by KindOf for a message whose type has no
	// (eventcore.v1.job) option.
	ErrNotAJob = errors.New("bus: message type has no (eventcore.v1.job) option")
)

var (
	placeholderValuePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	literalTokenPattern     = regexp.MustCompile(`^[a-z0-9_-]+$`)
	// poolPattern is stricter than placeholderValuePattern: no "_", so
	// ConsumerName stays unambiguous, and at most 32 bytes.
	poolPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)
)

// Meta is the metadata of a published event, carried in its headers.
type Meta struct {
	ID, Type, Source, Subject string
	Time                      time.Time
}

// Route says where events of one type are published.
type Route struct {
	Type    string // full proto name
	Subject string // template, e.g. "job.run.{pool}.{kind}"
	Stream  string // empty = not stored
}

// JobKind describes one job payload type.
type JobKind struct {
	Kind        string
	PayloadType string // full proto name
	MaxAttempts int    // option value, or 5
}

// Routes returns the routes of all registered messages with the
// (eventcore.v1.event) option, sorted by Type.
func Routes() []Route {
	var routes []Route
	rangeMessages(func(md protoreflect.MessageDescriptor) {
		if r, ok := routeOf(md); ok {
			routes = append(routes, r)
		}
	})
	sort.Slice(routes, func(i, j int) bool { return routes[i].Type < routes[j].Type })
	return routes
}

// JobKinds returns all registered messages with the (eventcore.v1.job)
// option, sorted by Kind.
func JobKinds() []JobKind {
	var kinds []JobKind
	rangeMessages(func(md protoreflect.MessageDescriptor) {
		if k, ok := jobKindOf(md); ok {
			kinds = append(kinds, k)
		}
	})
	sort.Slice(kinds, func(i, j int) bool { return kinds[i].Kind < kinds[j].Kind })
	return kinds
}

// KindOf returns the job kind declared on payload's type, or an error
// wrapping ErrNotAJob.
func KindOf(payload proto.Message) (JobKind, error) {
	md := payload.ProtoReflect().Descriptor()
	k, ok := jobKindOf(md)
	if !ok {
		return JobKind{}, fmt.Errorf("%w: %s", ErrNotAJob, md.FullName())
	}
	return k, nil
}

// ValidatePool returns an error when pool doesn't match
// ^[a-z0-9][a-z0-9-]{0,31}$.
func ValidatePool(pool string) error {
	if !poolPattern.MatchString(pool) {
		return fmt.Errorf("bus: pool %q does not match %s", pool, poolPattern)
	}
	return nil
}

// ConsumerName returns the durable name of the consumer that serves
// jobs of kind in pool: "worker-" + pool + "_" + kind.
func ConsumerName(pool, kind string) string {
	return "worker-" + pool + "_" + kind
}

// JobSubject returns the subject jobs of kind in pool are published on:
// "job.run." + pool + "." + kind.
func JobSubject(pool, kind string) string {
	return "job.run." + pool + "." + kind
}

// Publish publishes msg on the subject of its route with event-core's
// headers. Stored events go through JetStream and wait for the ack, so
// the caller bounds the wait with ctx. An empty id means a new UUIDv7.
func Publish(ctx context.Context, nc *nats.Conn, js jetstream.JetStream, source string, msg proto.Message, id string) (Meta, error) {
	md := msg.ProtoReflect().Descriptor()
	route, ok := routeOf(md)
	if !ok {
		return Meta{}, fmt.Errorf("%w: %s", ErrNotAnEvent, md.FullName())
	}
	return publish(ctx, nc, js, route, source, msg, id)
}

// publish publishes msg according to route. It is split from Publish so
// tests can exercise routes that no registered schema uses.
func publish(ctx context.Context, nc *nats.Conn, js jetstream.JetStream, route Route, source string, msg proto.Message, id string) (Meta, error) {
	subject, err := fillSubject(route.Subject, msg.ProtoReflect())
	if err != nil {
		return Meta{}, fmt.Errorf("bus: %s: %w", route.Type, err)
	}
	body, err := proto.Marshal(msg)
	if err != nil {
		return Meta{}, fmt.Errorf("bus: encode %s: %w", route.Type, err)
	}
	if id == "" {
		u, err := uuid.NewV7()
		if err != nil {
			return Meta{}, fmt.Errorf("bus: new event id: %w", err)
		}
		id = u.String()
	}
	meta := Meta{
		ID:      id,
		Type:    route.Type,
		Source:  source,
		Subject: subject,
		Time:    time.Now().UTC(),
	}

	m := nats.NewMsg(subject)
	m.Data = body
	m.Header.Set(headerSpec, specVersion)
	m.Header.Set(headerID, meta.ID)
	m.Header.Set(headerType, meta.Type)
	m.Header.Set(headerTime, meta.Time.Format(time.RFC3339Nano))
	m.Header.Set(headerSource, meta.Source)
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		m.Header.Set(headerTraceparent, fmt.Sprintf("00-%s-%s-%s", sc.TraceID(), sc.SpanID(), sc.TraceFlags()))
	}

	if route.Stream == "" {
		if err := nc.PublishMsg(m); err != nil {
			return Meta{}, fmt.Errorf("bus: publish %s on %s: %w", route.Type, subject, err)
		}
		return meta, nil
	}
	m.Header.Set(headerMsgID, meta.ID)
	if _, err := js.PublishMsg(ctx, m); err != nil {
		return Meta{}, fmt.Errorf("bus: publish %s on %s to stream %s: %w", route.Type, subject, route.Stream, err)
	}
	return meta, nil
}

// ReadMeta reads an event's metadata from the headers of m without
// decoding its body. It fails when Ec-Type is missing or Ec-Time can't
// be parsed.
func ReadMeta(m *nats.Msg) (Meta, error) {
	typ := m.Header.Get(headerType)
	if typ == "" {
		return Meta{}, fmt.Errorf("bus: message on %s has no %s header", m.Subject, headerType)
	}
	t, err := time.Parse(time.RFC3339Nano, m.Header.Get(headerTime))
	if err != nil {
		return Meta{}, fmt.Errorf("bus: message on %s: parse %s header: %w", m.Subject, headerTime, err)
	}
	return Meta{
		ID:      m.Header.Get(headerID),
		Type:    typ,
		Source:  m.Header.Get(headerSource),
		Subject: m.Subject,
		Time:    t,
	}, nil
}

// fillSubject replaces each {name} token of template with the value of
// msg's top-level string field name.
func fillSubject(template string, msg protoreflect.Message) (string, error) {
	tokens := strings.Split(template, ".")
	fields := msg.Descriptor().Fields()
	for i, token := range tokens {
		name, ok := strings.CutPrefix(token, "{")
		if ok {
			name, ok = strings.CutSuffix(name, "}")
		}
		if !ok {
			if !literalTokenPattern.MatchString(token) {
				return "", fmt.Errorf("subject template %q: literal token %q does not match %s", template, token, literalTokenPattern)
			}
			continue
		}
		fd := fields.ByName(protoreflect.Name(name))
		if fd == nil || fd.Kind() != protoreflect.StringKind || fd.Cardinality() == protoreflect.Repeated {
			return "", fmt.Errorf("subject template %q: placeholder %q does not name a top-level string field", template, token)
		}
		value := msg.Get(fd).String()
		if !placeholderValuePattern.MatchString(value) {
			return "", fmt.Errorf("subject template %q: value %q of field %s does not match %s", template, value, name, placeholderValuePattern)
		}
		tokens[i] = value
	}
	return strings.Join(tokens, "."), nil
}

// rangeMessages calls fn for every message, nested ones included, of
// every file in protoregistry.GlobalFiles.
func rangeMessages(fn func(protoreflect.MessageDescriptor)) {
	protoregistry.GlobalFiles.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		walkMessages(fd.Messages(), fn)
		return true
	})
}

func walkMessages(mds protoreflect.MessageDescriptors, fn func(protoreflect.MessageDescriptor)) {
	for i := range mds.Len() {
		md := mds.Get(i)
		fn(md)
		walkMessages(md.Messages(), fn)
	}
}

func routeOf(md protoreflect.MessageDescriptor) (Route, bool) {
	opts := md.Options()
	if opts == nil || !proto.HasExtension(opts, eventcorev1.E_Event) {
		return Route{}, false
	}
	ev := proto.GetExtension(opts, eventcorev1.E_Event).(*eventcorev1.EventOptions)
	return Route{Type: string(md.FullName()), Subject: ev.GetSubject(), Stream: ev.GetStream()}, true
}

func jobKindOf(md protoreflect.MessageDescriptor) (JobKind, bool) {
	opts := md.Options()
	if opts == nil || !proto.HasExtension(opts, eventcorev1.E_Job) {
		return JobKind{}, false
	}
	job := proto.GetExtension(opts, eventcorev1.E_Job).(*eventcorev1.JobOptions)
	maxAttempts := int(job.GetMaxAttempts())
	if maxAttempts == 0 {
		maxAttempts = defaultMaxAttempts
	}
	return JobKind{Kind: job.GetKind(), PayloadType: string(md.FullName()), MaxAttempts: maxAttempts}, true
}
