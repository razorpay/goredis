package otredis

import (
	"context"
	"fmt"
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
	span.SetTag(string(semconv.DBStatementKey), sanitizedCmdString(cmd))

	ctx = opentracing.ContextWithSpan(ctx, span)

	return ctx, nil
}

func sanitizedCmdString(cmd redis.Cmder) string {
	return rediscmd.CmdString(sanitizeCmd(cmd))
}

func sanitizedCmdsString(cmds []redis.Cmder) (string, string) {
	sanitized := make([]redis.Cmder, len(cmds))
	for i, cmd := range cmds {
		sanitized[i] = sanitizeCmd(cmd)
	}
	return rediscmd.CmdsString(sanitized)
}

func sanitizeCmd(cmd redis.Cmder) redis.Cmder {
	args := cmd.Args()
	if len(args) == 0 {
		return cmd
	}

	redacted, changed := redactArgs(args)
	if !changed {
		return cmd
	}

	safe := redis.NewCmd(context.Background(), redacted...)
	if err := cmd.Err(); err != nil {
		safe.SetErr(err)
	}
	return safe
}

func redactArgs(args []interface{}) ([]interface{}, bool) {
	redacted := make([]interface{}, len(args))
	copy(redacted, args)
	changed := false

	switch strings.ToLower(argString(redacted[0])) {
	case "auth":
		if len(redacted) >= 2 {
			redacted[len(redacted)-1] = "?"
			changed = true
		}
	case "hello":
		i := 1
		if i < len(redacted) && !strings.EqualFold(argString(redacted[i]), "auth") && !strings.EqualFold(argString(redacted[i]), "setname") {
			i++
		}
		for i < len(redacted) {
			switch strings.ToLower(argString(redacted[i])) {
			case "auth":
				if i+2 < len(redacted) {
					redacted[i+2] = "?"
					changed = true
				} else if i+1 < len(redacted) {
					redacted[i+1] = "?"
					changed = true
				}
				i += 3
			case "setname":
				i += 2
			default:
				i++
			}
		}
	case "config":
		if len(redacted) >= 4 && strings.EqualFold(argString(redacted[1]), "set") {
			for i := 2; i+1 < len(redacted); i += 2 {
				switch strings.ToLower(argString(redacted[i])) {
				case "requirepass", "masterauth":
					redacted[i+1] = "?"
					changed = true
				}
			}
		}
	case "migrate":
		for i := 6; i < len(redacted); i++ {
			switch strings.ToLower(argString(redacted[i])) {
			case "auth":
				if i+1 < len(redacted) {
					redacted[i+1] = "?"
					changed = true
					i++
				}
			case "auth2":
				if i+2 < len(redacted) {
					redacted[i+2] = "?"
					changed = true
					i += 2
				}
			case "keys":
				i = len(redacted)
			}
		}
	}

	for i, arg := range redacted {
		switch v := arg.(type) {
		case string:
			if sanitized, ok := redactURLPassword(v); ok {
				redacted[i] = sanitized
				changed = true
			}
		case []byte:
			if sanitized, ok := redactURLPassword(string(v)); ok {
				redacted[i] = []byte(sanitized)
				changed = true
			}
		}
	}

	return redacted, changed
}

func redactURLPassword(s string) (string, bool) {
	scheme := strings.Index(s, "://")
	if scheme < 0 {
		return s, false
	}
	authorityStart := scheme + 3
	authorityEnd := len(s)
	if i := strings.IndexAny(s[authorityStart:], "/?#"); i >= 0 {
		authorityEnd = authorityStart + i
	}
	at := strings.LastIndex(s[authorityStart:authorityEnd], "@")
	if at < 0 {
		return s, false
	}
	at += authorityStart
	colon := strings.Index(s[authorityStart:at], ":")
	if colon < 0 {
		return s, false
	}
	colon += authorityStart
	if colon+1 >= at {
		return s, false
	}
	if s[colon+1:at] == "?" {
		return s, false
	}
	return s[:colon+1] + "?" + s[at:], true
}

func argString(v interface{}) string {
	switch v := v.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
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
	summary, cmdsString := sanitizedCmdsString(cmds)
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
