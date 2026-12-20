package otel

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Content types OTLP/HTTP accepts.
const (
	contentTypeProtobuf = "application/x-protobuf"
	contentTypeJSON     = "application/json"
)

// NewRequest returns an empty Export*ServiceRequest for the signal, the
// message type stored in the signal's files.
func NewRequest(sig Signal) proto.Message {
	switch sig {
	case SignalTraces:
		return &coltracepb.ExportTraceServiceRequest{}
	case SignalMetrics:
		return &colmetricspb.ExportMetricsServiceRequest{}
	case SignalLogs:
		return &collogspb.ExportLogsServiceRequest{}
	}
	return nil
}

func newResponse(sig Signal) proto.Message {
	switch sig {
	case SignalTraces:
		return &coltracepb.ExportTraceServiceResponse{}
	case SignalMetrics:
		return &colmetricspb.ExportMetricsServiceResponse{}
	case SignalLogs:
		return &collogspb.ExportLogsServiceResponse{}
	}
	return nil
}

// countRecords counts the signal's records in an Export request: spans,
// metric data points or log records.
func countRecords(sig Signal, msg proto.Message) int {
	n := 0
	switch req := msg.(type) {
	case *coltracepb.ExportTraceServiceRequest:
		for _, rs := range req.GetResourceSpans() {
			for _, ss := range rs.GetScopeSpans() {
				n += len(ss.GetSpans())
			}
		}
	case *colmetricspb.ExportMetricsServiceRequest:
		for _, rm := range req.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					switch d := m.GetData().(type) {
					case *metricspb.Metric_Gauge:
						n += len(d.Gauge.GetDataPoints())
					case *metricspb.Metric_Sum:
						n += len(d.Sum.GetDataPoints())
					case *metricspb.Metric_Histogram:
						n += len(d.Histogram.GetDataPoints())
					case *metricspb.Metric_ExponentialHistogram:
						n += len(d.ExponentialHistogram.GetDataPoints())
					case *metricspb.Metric_Summary:
						n += len(d.Summary.GetDataPoints())
					}
				}
			}
		}
	case *collogspb.ExportLogsServiceRequest:
		for _, rl := range req.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				n += len(sl.GetLogRecords())
			}
		}
	}
	return n
}

// gRPC services: each Export buffers the request and acknowledges it.

type traceService struct {
	coltracepb.UnimplementedTraceServiceServer
	t *Tool
}

func (s traceService) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	if err := s.t.accept(SignalTraces, req, nil); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

type metricsService struct {
	colmetricspb.UnimplementedMetricsServiceServer
	t *Tool
}

func (s metricsService) Export(_ context.Context, req *colmetricspb.ExportMetricsServiceRequest) (*colmetricspb.ExportMetricsServiceResponse, error) {
	if err := s.t.accept(SignalMetrics, req, nil); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &colmetricspb.ExportMetricsServiceResponse{}, nil
}

type logsService struct {
	collogspb.UnimplementedLogsServiceServer
	t *Tool
}

func (s logsService) Export(_ context.Context, req *collogspb.ExportLogsServiceRequest) (*collogspb.ExportLogsServiceResponse, error) {
	if err := s.t.accept(SignalLogs, req, nil); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &collogspb.ExportLogsServiceResponse{}, nil
}

func (t *Tool) newGRPCServer() *grpc.Server {
	srv := grpc.NewServer(grpc.MaxRecvMsgSize(maxRequestBytes))
	if t.signals[SignalTraces] {
		coltracepb.RegisterTraceServiceServer(srv, traceService{t: t})
	}
	if t.signals[SignalMetrics] {
		colmetricspb.RegisterMetricsServiceServer(srv, metricsService{t: t})
	}
	if t.signals[SignalLogs] {
		collogspb.RegisterLogsServiceServer(srv, logsService{t: t})
	}
	return srv
}

func (t *Tool) newHTTPServer() *http.Server {
	mux := http.NewServeMux()
	for _, sig := range AllSignals {
		if t.signals[sig] {
			mux.Handle("/v1/"+string(sig), t.httpHandler(sig))
		}
	}
	return &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      30 * time.Second,
	}
}

// httpHandler serves one OTLP/HTTP path: a protobuf or JSON body, plain or
// gzip, answered with the empty response in the request's encoding.
func (t *Tool) httpHandler(sig Signal) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ct, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil {
			http.Error(w, fmt.Sprintf("bad content type: %v", err), http.StatusUnsupportedMediaType)
			return
		}
		var isJSON bool
		switch ct {
		case contentTypeProtobuf, "application/protobuf":
		case contentTypeJSON:
			isJSON = true
		default:
			http.Error(w, fmt.Sprintf("unsupported content type %q (want %s or %s)", ct, contentTypeProtobuf, contentTypeJSON), http.StatusUnsupportedMediaType)
			return
		}

		body, err := readBody(w, r)
		if err != nil {
			code := http.StatusBadRequest
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) || errors.Is(err, errBodyTooLarge) {
				code = http.StatusRequestEntityTooLarge
			}
			http.Error(w, fmt.Sprintf("reading body: %v", err), code)
			return
		}

		msg := NewRequest(sig)
		var raw []byte
		if isJSON {
			if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(body, msg); err != nil {
				http.Error(w, fmt.Sprintf("decoding JSON %s request: %v", sig, err), http.StatusBadRequest)
				return
			}
		} else {
			if err := proto.Unmarshal(body, msg); err != nil {
				http.Error(w, fmt.Sprintf("decoding protobuf %s request: %v", sig, err), http.StatusBadRequest)
				return
			}
			raw = body
		}
		if err := t.accept(sig, msg, raw); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		resp := newResponse(sig)
		var out []byte
		if isJSON {
			out, err = protojson.Marshal(resp)
			w.Header().Set("Content-Type", contentTypeJSON)
		} else {
			out, err = proto.Marshal(resp)
			w.Header().Set("Content-Type", contentTypeProtobuf)
		}
		if err != nil {
			http.Error(w, fmt.Sprintf("encoding response: %v", err), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(out)
	})
}

var errBodyTooLarge = errors.New("body exceeds the request size limit")

// readBody reads the request body, decoding Content-Encoding: gzip, bounded
// by maxRequestBytes before and after decompression.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	var rd io.Reader = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	switch enc := r.Header.Get("Content-Encoding"); enc {
	case "", "identity":
	case "gzip":
		zr, err := gzip.NewReader(rd)
		if err != nil {
			return nil, fmt.Errorf("gzip: %w", err)
		}
		defer func() { _ = zr.Close() }()
		rd = zr
	default:
		return nil, fmt.Errorf("unsupported content encoding %q", enc)
	}
	body, err := io.ReadAll(io.LimitReader(rd, maxRequestBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxRequestBytes {
		return nil, errBodyTooLarge
	}
	return body, nil
}
