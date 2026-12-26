package schema_test

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	eventcorev1 "github.com/Elven9/event-core/gen/go/eventcore/v1"
	eventcoretestv1 "github.com/Elven9/event-core/internal/gen/go/eventcoretest/v1"
)

func TestRegisteredSchemasFollowRules(t *testing.T) {
	t.Parallel()
	// Reference both packages so their files are in GlobalFiles.
	_ = eventcorev1.File_eventcore_v1_job_proto
	_ = eventcoretestv1.File_eventcoretest_v1_echo_proto

	if err := checkSchemas(protoregistry.GlobalFiles); err != nil {
		t.Fatalf("schema rules violated:\n%v", err)
	}
}

func TestCheckSchemasRejectsInvalidOptions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		msgs    []*descriptorpb.DescriptorProto
		wantErr string // empty means the check passes
	}{
		{
			name: "valid event and job",
			msgs: []*descriptorpb.DescriptorProto{
				message("Ev", eventOpt("a.{kind}"), stringField("kind", 1)),
				message("Pay", jobOpt("pay", 20)),
			},
		},
		{
			name:    "template names a non-string field",
			msgs:    []*descriptorpb.DescriptorProto{message("Ev", eventOpt("a.{n}"), int32Field("n", 1))},
			wantErr: `placeholder "{n}" does not name a top-level string field`,
		},
		{
			name:    "template names a missing field",
			msgs:    []*descriptorpb.DescriptorProto{message("Ev", eventOpt("a.{missing}"))},
			wantErr: `placeholder "{missing}" does not name a top-level string field`,
		},
		{
			name:    "template has an invalid literal token",
			msgs:    []*descriptorpb.DescriptorProto{message("Ev", eventOpt("A.b"))},
			wantErr: `literal token "A" does not match`,
		},
		{
			name:    "invalid kind",
			msgs:    []*descriptorpb.DescriptorProto{message("Pay", jobOpt("Bad.Kind", 0))},
			wantErr: `job kind "Bad.Kind" does not match`,
		},
		{
			name: "duplicate kind",
			msgs: []*descriptorpb.DescriptorProto{
				message("Pay1", jobOpt("pay", 0)),
				message("Pay2", jobOpt("pay", 0)),
			},
			wantErr: `job kind "pay" is already used by`,
		},
		{
			name:    "max_attempts above 20",
			msgs:    []*descriptorpb.DescriptorProto{message("Pay", jobOpt("pay", 21))},
			wantErr: "max_attempts 21 is above 20",
		},
		{
			name:    "message with both options",
			msgs:    []*descriptorpb.DescriptorProto{message("Both", eventOpt("a.b"), jobOpt("both", 0))},
			wantErr: "has both (event) and (job)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := checkSchemas(newFiles(t, tt.msgs...))
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("checkSchemas() = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("checkSchemas() = %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

// newFiles builds a registry holding one file with the given messages.
func newFiles(t *testing.T, msgs ...*descriptorpb.DescriptorProto) *protoregistry.Files {
	t.Helper()
	fdp := &descriptorpb.FileDescriptorProto{
		Name:        proto.String("schematest/v1/test.proto"),
		Package:     proto.String("schematest.v1"),
		Syntax:      proto.String("proto3"),
		MessageType: msgs,
	}
	fd, err := protodesc.NewFile(fdp, nil)
	if err != nil {
		t.Fatalf("build file descriptor: %v", err)
	}
	files := new(protoregistry.Files)
	if err := files.RegisterFile(fd); err != nil {
		t.Fatalf("register file: %v", err)
	}
	return files
}

type messageOption func(*descriptorpb.DescriptorProto)

func message(name string, opts ...messageOption) *descriptorpb.DescriptorProto {
	m := &descriptorpb.DescriptorProto{Name: proto.String(name), Options: &descriptorpb.MessageOptions{}}
	for _, o := range opts {
		o(m)
	}
	return m
}

func eventOpt(subject string) messageOption {
	return func(m *descriptorpb.DescriptorProto) {
		proto.SetExtension(m.GetOptions(), eventcorev1.E_Event, &eventcorev1.EventOptions{Subject: subject})
	}
}

func jobOpt(kind string, maxAttempts uint32) messageOption {
	return func(m *descriptorpb.DescriptorProto) {
		proto.SetExtension(m.GetOptions(), eventcorev1.E_Job, &eventcorev1.JobOptions{Kind: kind, MaxAttempts: maxAttempts})
	}
}

func stringField(name string, number int32) messageOption {
	return field(name, number, descriptorpb.FieldDescriptorProto_TYPE_STRING)
}

func int32Field(name string, number int32) messageOption {
	return field(name, number, descriptorpb.FieldDescriptorProto_TYPE_INT32)
}

func field(name string, number int32, typ descriptorpb.FieldDescriptorProto_Type) messageOption {
	return func(m *descriptorpb.DescriptorProto) {
		m.Field = append(m.Field, &descriptorpb.FieldDescriptorProto{
			Name:     proto.String(name),
			Number:   proto.Int32(number),
			Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
			Type:     typ.Enum(),
			JsonName: proto.String(name),
		})
	}
}
