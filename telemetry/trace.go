package telemetry

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const (
	maxSpanAttributes      = 64
	maxAttributeValueBytes = 256
	maxSpanLinks           = 16
)

// boundedSpanProcessor 把 Span.End 与网络导出隔离；队列满时明确丢弃并计数。
type boundedSpanProcessor struct {
	exporter     sdktrace.SpanExporter
	queue        chan sdktrace.ReadOnlySpan
	stop         chan struct{}
	done         chan struct{}
	closed       atomic.Bool
	pending      atomic.Int64
	active       atomic.Int64
	mu           sync.Mutex
	shutdownOnce sync.Once
	err          error
	drop         func(string)
}

func newBoundedSpanProcessor(exporter sdktrace.SpanExporter, capacity int, drop func(string)) *boundedSpanProcessor {
	p := &boundedSpanProcessor{exporter: exporter, queue: make(chan sdktrace.ReadOnlySpan, capacity), stop: make(chan struct{}), done: make(chan struct{}), drop: drop}
	go p.run()
	return p
}

func (p *boundedSpanProcessor) OnStart(context.Context, sdktrace.ReadWriteSpan) {}

func (p *boundedSpanProcessor) OnEnd(span sdktrace.ReadOnlySpan) {
	if p == nil || span == nil {
		return
	}
	if p.closed.Load() {
		return
	}
	p.active.Add(1)
	defer p.active.Add(-1)
	if p.closed.Load() {
		return
	}
	p.pending.Add(1)
	select {
	case p.queue <- span:
	default:
		p.pending.Add(-1)
		p.drop("trace")
	}
}

func (p *boundedSpanProcessor) ForceFlush(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		return ErrInvalidOption
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for p.pending.Load() != 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

func (p *boundedSpanProcessor) Shutdown(ctx context.Context) error {
	if p == nil {
		return nil
	}
	if ctx == nil {
		return ErrInvalidOption
	}
	p.shutdownOnce.Do(func() {
		p.closed.Store(true)
		close(p.stop)
	})
	select {
	case <-p.done:
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *boundedSpanProcessor) run() {
	defer close(p.done)
	for {
		select {
		case span := <-p.queue:
			p.export(span)
		case <-p.stop:
			for {
				select {
				case span := <-p.queue:
					p.export(span)
				default:
					if p.active.Load() != 0 {
						time.Sleep(time.Millisecond)
						continue
					}
					if p.exporter != nil {
						if err := p.exporter.Shutdown(context.Background()); err != nil {
							p.recordError(err)
						}
					}
					return
				}
			}
		}
	}
}

func (p *boundedSpanProcessor) export(span sdktrace.ReadOnlySpan) {
	defer func() {
		p.pending.Add(-1)
		if recover() != nil {
			p.drop("trace")
			p.recordError(errExportFailed)
		}
	}()
	if p.exporter == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultHTTPTimeout)
	err := p.exporter.ExportSpans(ctx, []sdktrace.ReadOnlySpan{span})
	cancel()
	if err != nil {
		p.drop("trace")
		p.recordError(err)
	}
}

func (p *boundedSpanProcessor) recordError(err error) {
	if err == nil {
		return
	}
	p.mu.Lock()
	if p.err == nil {
		p.err = err
	}
	p.mu.Unlock()
}

// fixedOperationSpanName 将公共Tracer输入规范为固定操作名，拒绝任意字符串外泄。
func fixedOperationSpanName(name string) (string, bool) {
	name = strings.TrimSpace(name)
	for _, operation := range operationValues {
		if name == operation || strings.HasPrefix(name, operation+" ") || strings.HasPrefix(name, operation+"/") || strings.HasPrefix(name, operation+"_") {
			return operation, true
		}
	}
	return "", false
}
