package otredis

import (
	"context"
	"strings"
	"testing"

	"github.com/go-redis/redis/v8"
	"github.com/opentracing/opentracing-go"
	"github.com/opentracing/opentracing-go/mocktracer"
	"go.opentelemetry.io/otel/semconv"
)

func recordedStatement(t *testing.T, cmd redis.Cmder) string {
	t.Helper()
	tracer := mocktracer.New()
	hook := &opentracingHook{tracer: tracer}
	ctx, err := hook.BeforeProcess(context.Background(), cmd)
	if err != nil {
		t.Fatal(err)
	}
	span := opentracing.SpanFromContext(ctx).(*mocktracer.MockSpan)
	tag := span.Tag(string(semconv.DBStatementKey))
	statement, ok := tag.(string)
	if !ok {
		t.Fatalf("db.statement tag is %T, want string", tag)
	}
	return statement
}

func TestBeforeProcessRedactsSecrets(t *testing.T) {
	const secret = "s3cr3t-pass"

	tests := []struct {
		name string
		args []interface{}
		want string
	}{
		{
			name: "AUTH secret",
			args: []interface{}{"auth", secret},
			want: "auth ?",
		},
		{
			name: "AUTH username secret",
			args: []interface{}{"auth", "alice", secret},
			want: "auth alice ?",
		},
		{
			name: "HELLO AUTH username secret",
			args: []interface{}{"hello", "3", "AUTH", "default", secret},
			want: "hello 3 AUTH default ?",
		},
		{
			name: "HELLO AUTH with SETNAME",
			args: []interface{}{"hello", "3", "AUTH", "default", secret, "SETNAME", "worker"},
			want: "hello 3 AUTH default ? SETNAME worker",
		},
		{
			name: "CONFIG SET requirepass",
			args: []interface{}{"config", "set", "requirepass", secret},
			want: "config set requirepass ?",
		},
		{
			name: "MIGRATE AUTH",
			args: []interface{}{"migrate", "host", "6379", "key", "0", "1000", "AUTH", secret},
			want: "migrate host 6379 key 0 1000 AUTH ?",
		},
		{
			name: "MIGRATE AUTH2",
			args: []interface{}{"migrate", "host", "6379", "key", "0", "1000", "AUTH2", "alice", secret},
			want: "migrate host 6379 key 0 1000 AUTH2 alice ?",
		},
		{
			name: "URL secret",
			args: []interface{}{"set", "url", "redis://alice:" + secret + "@redis:6379/0"},
			want: "set url redis://alice:?@redis:6379/0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := redis.NewCmd(context.Background(), tt.args...)
			got := recordedStatement(t, cmd)
			if got != tt.want {
				t.Fatalf("db.statement = %q, want %q", got, tt.want)
			}
			if strings.Contains(got, secret) {
				t.Fatalf("db.statement leaked secret: %q", got)
			}
		})
	}
}

func TestBeforeProcessKeepsNonSecretCommandsUnchanged(t *testing.T) {
	tests := []struct {
		name string
		args []interface{}
		want string
	}{
		{
			name: "GET",
			args: []interface{}{"get", "mykey"},
			want: "get mykey",
		},
		{
			name: "SET",
			args: []interface{}{"set", "mykey", "myvalue"},
			want: "set mykey myvalue",
		},
		{
			name: "HELLO without AUTH",
			args: []interface{}{"hello", "3", "SETNAME", "worker"},
			want: "hello 3 SETNAME worker",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := redis.NewCmd(context.Background(), tt.args...)
			if got := recordedStatement(t, cmd); got != tt.want {
				t.Fatalf("db.statement = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestBeforeProcessDoesNotMutateCommandArgs(t *testing.T) {
	const secret = "s3cr3t-pass"
	cmd := redis.NewCmd(context.Background(), "auth", secret)
	recordedStatement(t, cmd)
	if got := cmd.Args()[1]; got != secret {
		t.Fatalf("command args were mutated: got %v", got)
	}
}

func TestBeforeProcessPipelineRedactsSecrets(t *testing.T) {
	const secret = "s3cr3t-pass"
	cmds := []redis.Cmder{
		redis.NewCmd(context.Background(), "auth", secret),
		redis.NewCmd(context.Background(), "hello", "3", "AUTH", "default", secret),
		redis.NewCmd(context.Background(), "get", "mykey"),
	}
	tracer := mocktracer.New()
	hook := &opentracingHook{tracer: tracer}
	ctx, err := hook.BeforeProcessPipeline(context.Background(), cmds)
	if err != nil {
		t.Fatal(err)
	}
	span := opentracing.SpanFromContext(ctx).(*mocktracer.MockSpan)
	statement, _ := span.Tag(string(semconv.DBStatementKey)).(string)
	if strings.Contains(statement, secret) {
		t.Fatalf("pipeline db.statement leaked secret: %q", statement)
	}
	want := "auth ?\nhello 3 AUTH default ?\nget mykey"
	if statement != want {
		t.Fatalf("pipeline db.statement = %q, want %q", statement, want)
	}
}
