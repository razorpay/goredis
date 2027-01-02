package otredis

import (
	"context"
	"strings"

	"github.com/go-redis/redis/extra/rediscmd"
	"github.com/go-redis/redis/v8"
	"github.com/opentracing/opentracing-go"
	"github.com/opentracing/opentracing-go/ext"
	"go.opentelemetry.io/otel/semconv"
)

type Config struct {
	Host     string
	Port     uint16
	Database int
}

type opentracingHook struct {
	tracer opentracing.Tracer
	config Config
}

var _ redis.Hook = &opentracingHook{}

func argText(v interface{}) string {
	if b, ok := v.([]byte); ok {
		return string(b)
	}
	s, _ := v.(string)
	return s
}

func hasArg(args []interface{}, start int, targets ...string) bool {
	for _, arg := range args[start:] {
		s := argText(arg)
		for _, target := range targets {
			if strings.EqualFold(s, target) {
				return true
			}
		}
	}
	return false
}

// redactPrefix returns the number of leading tokens to keep for credential
// commands, or 0 when no redaction is needed.
func redactPrefix(args []interface{}) int {
	if len(args) == 0 {
		return 0
	}
	switch strings.ToLower(argText(args[0])) {
	case "auth":
		return 1
	case "hello":
		if hasArg(args, 1, "auth") {
			return 1
		}
	case "acl":
		if len(args) > 1 && strings.EqualFold(argText(args[1]), "setuser") {
			return 2
		}
	case "config":
		if len(args) > 2 && strings.EqualFold(argText(args[1]), "set") {
			for i := 2; i < len(args); i += 2 {
				if p := argText(args[i]); strings.EqualFold(p, "requirepass") || strings.EqualFold(p, "masterauth") {
					return 2
				}
			}
		}
	case "migrate":
		if hasArg(args, 1, "auth", "auth2") {
			return 1
		}
	case "sentinel":
		if len(args) > 1 && strings.EqualFold(argText(args[1]), "set") && hasArg(args, 2, "auth-pass", "auth-user") {
			return 2
		}
		if len(args) > 2 && strings.EqualFold(argText(args[1]), "config") &&
			strings.EqualFold(argText(args[2]), "set") && hasArg(args, 3, "auth-pass", "auth-user") {
			return 3
		}
	}
	return 0
}

func redactedCmdString(cmd redis.Cmder) string {
	args := cmd.Args()
	prefix := redactPrefix(args)
	if prefix == 0 {
		return rediscmd.CmdString(cmd)
	}
	if len(args) > 33 {
		args = args[:33]
	}
	parts := make([]string, len(args))
	for i, arg := range args {
		if i < prefix {
			parts[i] = argText(arg)
		} else {
			parts[i] = "?"
		}
	}
	s := strings.Join(parts, " ")
	if err := cmd.Err(); err != nil {
		s += ": " + err.Error()
	}
	return s
}

func redactedCmdsString(cmds []redis.Cmder) (string, string) {
	seen := make(map[string]struct{}, 10)
	var names, lines []string
	for i, cmd := range cmds {
		if i > 100 {
			break
		}
		lines = append(lines, redactedCmdString(cmd))
		if name := cmd.FullName(); len(names) < 10 {
			if _, ok := seen[name]; !ok {
				seen[name] = struct{}{}
				names = append(names, name)
			}
		}
	}
	return strings.Join(names, " "), strings.Join(lines, "\n")
}

func (h *opentracingHook) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	span, _ := opentracing.StartSpanFromContextWithTracer(ctx, h.tracer, cmd.FullName())

	ext.SpanKindRPCClient.Set(span)

	// to maintain compatibility with opentelemetry convention
	span.SetTag(string(semconv.DBSystemRedis.Key), semconv.DBSystemRedis.Value.AsString())
	span.SetTag(string(semconv.DBRedisDBIndexKey), h.config.Database)
	span.SetTag(string(semconv.NetTransportTCP.Key), semconv.NetTransportTCP.Value.AsString())
	span.SetTag(string(semconv.DBOperationKey), cmd.FullName())
	span.SetTag(string(semconv.NetPeerNameKey), h.config.Host)
	span.SetTag(string(semconv.NetPeerPortKey), h.config.Port)
	span.SetTag(string(semconv.DBStatementKey), redactedCmdString(cmd))

	ctx = opentracing.ContextWithSpan(ctx, span)

	return ctx, nil
}

func (h *opentracingHook) AfterProcess(ctx context.Context, cmd redis.Cmder) error {
	span := opentracing.SpanFromContext(ctx)

	if err := cmd.Err(); err != nil {
		if err != redis.Nil {
			ext.LogError(span, err)
		}
	}

	span.Finish()
	return nil
}

func (h *opentracingHook) BeforeProcessPipeline(ctx context.Context, cmds []redis.Cmder) (context.Context, error) {
	summary, cmdsString := redactedCmdsString(cmds)
	span, ctx := opentracing.StartSpanFromContextWithTracer(ctx, h.tracer, "pipeline "+summary)

	ext.SpanKindRPCClient.Set(span)

	// to maintain compatibility with opentelemetry convention
	span.SetTag(string(semconv.DBSystemRedis.Key), semconv.DBSystemRedis.Value.AsString())
	span.SetTag(string(semconv.DBRedisDBIndexKey), h.config.Database)
	span.SetTag(string(semconv.NetTransportTCP.Key), semconv.NetTransportTCP.Value.AsString())
	span.SetTag(string(semconv.NetPeerNameKey), h.config.Host)
	span.SetTag(string(semconv.NetPeerPortKey), h.config.Port)
	span.SetTag(string(semconv.DBOperationKey), summary)
	span.SetTag(string(semconv.DBStatementKey), cmdsString)
	span.SetTag("db.redis.num_cmd", len(cmds))

	ctx = opentracing.ContextWithSpan(ctx, span)
	return ctx, nil
}

func (h *opentracingHook) AfterProcessPipeline(ctx context.Context, cmds []redis.Cmder) error {
	span := opentracing.SpanFromContext(ctx)
	if err := cmds[0].Err(); err != nil {
		if err != redis.Nil {
			ext.LogError(span, err)
		}
	}

	span.Finish()
	return nil
}

// Client is the interface returned by Wrap.
//
// Client implements redis.UniversalClient
type Client interface {
	redis.UniversalClient

	// ClusterClient returns the wrapped *redis.ClusterClient,
	// or nil if a non-cluster client is wrapped.
	Cluster() *redis.ClusterClient

	// Ring returns the wrapped *redis.Ring,
	// or nil if a non-ring client is wrapped.
	RingClient() *redis.Ring
}

// Wrap wraps client such that executed commands are reported as spans to tracer,
// using the command's associated context.
func Wrap(client redis.UniversalClient, tracer opentracing.Tracer, config Config) Client {
	if tracer == nil {
		tracer = opentracing.GlobalTracer()
	}

	client.AddHook(&opentracingHook{tracer: tracer, config: config})

	switch client.(type) {
	case *redis.Client:
		return contextClient{Client: client.(*redis.Client), tracer: tracer}
	case *redis.ClusterClient:
		return contextClusterClient{ClusterClient: client.(*redis.ClusterClient), tracer: tracer}
	case *redis.Ring:
		return contextRingClient{Ring: client.(*redis.Ring), tracer: tracer}
	}

	return client.(Client)
}

type contextClient struct {
	*redis.Client
	tracer opentracing.Tracer
	config Config
}

func (c contextClient) Cluster() *redis.ClusterClient {
	return nil
}

func (c contextClient) RingClient() *redis.Ring {
	return nil
}

type contextClusterClient struct {
	*redis.ClusterClient
	tracer opentracing.Tracer
	config Config
}

func (c contextClusterClient) Cluster() *redis.ClusterClient {
	return c.ClusterClient
}

func (c contextClusterClient) RingClient() *redis.Ring {
	return nil
}

type contextRingClient struct {
	*redis.Ring
	tracer opentracing.Tracer
	config Config
}

func (c contextRingClient) Cluster() *redis.ClusterClient {
	return nil
}

func (c contextRingClient) RingClient() *redis.Ring {
	return c.Ring
}
