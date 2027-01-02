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

const testSecret = "s3cr3t-pw"

func TestHookRedactsCredentialCommands(t *testing.T) {
	cases := []struct {
		name, wantStatement, wantOperation string
		args                               []interface{}
	}{
		{"auth password", "auth ?", "auth", []interface{}{"auth", testSecret}},
		{"auth acl", "auth ? ?", "auth", []interface{}{"auth", "user", testSecret}},
		{"hello with auth", "hello ? ? ? ?", "hello", []interface{}{"hello", "3", "AUTH", "default", testSecret}},
		{"hello without auth", "hello 3", "hello", []interface{}{"hello", "3"}},
		{"acl setuser", "acl setuser ? ? ?", "acl", []interface{}{"acl", "setuser", "bob", "on", ">" + testSecret}},
		{"config set requirepass", "config set ? ?", "config", []interface{}{"config", "set", "requirepass", testSecret}},
		{"config set masterauth", "config set ? ?", "config", []interface{}{"config", "set", "masterauth", testSecret}},
		{"config set requirepass second pair", "config set ? ? ? ?", "config", []interface{}{"config", "set", "maxmemory", "100mb", "requirepass", testSecret}},
		{"config set masterauth second pair", "config set ? ? ? ?", "config", []interface{}{"config", "set", "maxmemory", "100mb", "masterauth", testSecret}},
		{"config set maxmemory", "config set maxmemory 100mb", "config", []interface{}{"config", "set", "maxmemory", "100mb"}},
		{"migrate auth", "migrate ? ? ? ? ? ? ?", "migrate", []interface{}{"migrate", "host", "6379", "key", "0", "1000", "AUTH", testSecret}},
		{"migrate auth2", "migrate ? ? ? ? ? ? ? ?", "migrate", []interface{}{"migrate", "host", "6379", "key", "0", "1000", "AUTH2", "user", testSecret}},
		{"migrate without auth", "migrate host 6379 key 0 1000", "migrate", []interface{}{"migrate", "host", "6379", "key", "0", "1000"}},
		{"sentinel set auth-pass", "sentinel set ? ? ?", "sentinel", []interface{}{"sentinel", "set", "mymaster", "auth-pass", testSecret}},
		{"sentinel config set auth-user", "sentinel config set ? ?", "sentinel", []interface{}{"sentinel", "config", "set", "auth-user", testSecret}},
		{"regular command", "set key value", "set", []interface{}{"set", "key", "value"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hook := &opentracingHook{tracer: mocktracer.New(), config: Config{Host: "localhost", Port: 6379}}
			cmd := redis.NewStatusCmd(context.Background(), tc.args...)
			ctx, _ := hook.BeforeProcess(context.Background(), cmd)
			span := opentracing.SpanFromContext(ctx).(*mocktracer.MockSpan)
			statement := span.Tag(string(semconv.DBStatementKey))
			operation := span.Tag(string(semconv.DBOperationKey))
			if statement != tc.wantStatement || operation != tc.wantOperation || span.OperationName != tc.wantOperation {
				t.Fatalf("got statement=%q operation=%q span=%q, want %q %q", statement, operation, span.OperationName, tc.wantStatement, tc.wantOperation)
			}
			if strings.Contains(statement.(string), testSecret) || strings.Contains(operation.(string), testSecret) ||
				strings.Contains(span.OperationName, testSecret) {
				t.Fatalf("password leaked into span: %q %q %q", statement, operation, span.OperationName)
			}
		})
	}
}

func TestHookRedactsPipelineCredentials(t *testing.T) {
	hook := &opentracingHook{tracer: mocktracer.New(), config: Config{Host: "localhost", Port: 6379}}
	cmds := []redis.Cmder{
		redis.NewStatusCmd(context.Background(), "auth", testSecret),
		redis.NewStatusCmd(context.Background(), "hello", "3", "AUTH", "default", testSecret),
		redis.NewStatusCmd(context.Background(), "set", "key", "value"),
	}
	ctx, _ := hook.BeforeProcessPipeline(context.Background(), cmds)
	span := opentracing.SpanFromContext(ctx).(*mocktracer.MockSpan)
	statement := span.Tag(string(semconv.DBStatementKey)).(string)
	operation := span.Tag(string(semconv.DBOperationKey)).(string)
	wantStatement := "auth ?\nhello ? ? ? ?\nset key value"
	if statement != wantStatement || operation != "auth hello set" || span.OperationName != "pipeline auth hello set" {
		t.Fatalf("got statement=%q operation=%q span=%q", statement, operation, span.OperationName)
	}
	if strings.Contains(statement, testSecret) || strings.Contains(operation, testSecret) ||
		strings.Contains(span.OperationName, testSecret) {
		t.Fatalf("password leaked into pipeline span: %q %q %q", statement, operation, span.OperationName)
	}
}
