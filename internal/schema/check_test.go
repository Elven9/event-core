package schema_test

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
)

const maxAttemptsLimit = 20

var (
	kindPattern    = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	literalPattern = regexp.MustCompile(`^[a-z0-9_-]+$`)
)

// checkSchemas checks every message in files against the schema rules and
// returns all problems found, joined, or nil.
func checkSchemas(files *protoregistry.Files) error {
	var errs []error
	kinds := map[string]protoreflect.FullName{}
	files.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		walkMessages(fd.Messages(), func(md protoreflect.MessageDescriptor) {
			errs = append(errs, checkMessage(md, kinds)...)
		})
		return true
	})
	return errors.Join(errs...)
}

func walkMessages(mds protoreflect.MessageDescriptors, fn func(protoreflect.MessageDescriptor)) {
	for i := range mds.Len() {
		md := mds.Get(i)
		fn(md)
		walkMessages(md.Messages(), fn)
	}
}

func checkMessage(md protoreflect.MessageDescriptor, kinds map[string]protoreflect.FullName) []error {
	opts := md.Options()
	if opts == nil {
		return nil
	}
	hasEvent := proto.HasExtension(opts, eventcorev1.E_Event)
	hasJob := proto.HasExtension(opts, eventcorev1.E_Job)
	var errs []error
	if hasEvent && hasJob {
		errs = append(errs, fmt.Errorf("%s: has both (event) and (job)", md.FullName()))
	}
	if hasEvent {
		ev := proto.GetExtension(opts, eventcorev1.E_Event).(*eventcorev1.EventOptions)
		errs = append(errs, checkSubject(md, ev.GetSubject())...)
	}
	if hasJob {
		job := proto.GetExtension(opts, eventcorev1.E_Job).(*eventcorev1.JobOptions)
		kind := job.GetKind()
		if !kindPattern.MatchString(kind) {
			errs = append(errs, fmt.Errorf("%s: job kind %q does not match %s", md.FullName(), kind, kindPattern))
		} else if other, dup := kinds[kind]; dup {
			errs = append(errs, fmt.Errorf("%s: job kind %q is already used by %s", md.FullName(), kind, other))
		} else {
			kinds[kind] = md.FullName()
		}
		if job.GetMaxAttempts() > maxAttemptsLimit {
			errs = append(errs, fmt.Errorf("%s: max_attempts %d is above %d", md.FullName(), job.GetMaxAttempts(), maxAttemptsLimit))
		}
	}
	return errs
}

func checkSubject(md protoreflect.MessageDescriptor, subject string) []error {
	var errs []error
	for token := range strings.SplitSeq(subject, ".") {
		name, isPlaceholder := strings.CutPrefix(token, "{")
		if isPlaceholder {
			name, isPlaceholder = strings.CutSuffix(name, "}")
		}
		if !isPlaceholder {
			if !literalPattern.MatchString(token) {
				errs = append(errs, fmt.Errorf("%s: subject %q: literal token %q does not match %s", md.FullName(), subject, token, literalPattern))
			}
			continue
		}
		fd := md.Fields().ByName(protoreflect.Name(name))
		if fd == nil || fd.Kind() != protoreflect.StringKind || fd.Cardinality() == protoreflect.Repeated {
			errs = append(errs, fmt.Errorf("%s: subject %q: placeholder %q does not name a top-level string field", md.FullName(), subject, token))
		}
	}
	return errs
}
