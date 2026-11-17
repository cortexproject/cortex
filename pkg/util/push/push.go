package push

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/exp/api/remote"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/schema"
	"github.com/prometheus/prometheus/util/compression"
	"github.com/weaveworks/common/httpgrpc"
	"github.com/weaveworks/common/middleware"

	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/util"
	util_api "github.com/cortexproject/cortex/pkg/util/api"
	"github.com/cortexproject/cortex/pkg/util/clientid"
	"github.com/cortexproject/cortex/pkg/util/extract"
	"github.com/cortexproject/cortex/pkg/util/log"
	"github.com/cortexproject/cortex/pkg/util/users"
	"github.com/cortexproject/cortex/pkg/util/validation"
)

const (
	remoteWriteVersionHeader        = "X-Prometheus-Remote-Write-Version"
	remoteWriteVersion1HeaderValue  = "0.1.0"
	remoteWriteVersion20HeaderValue = "2.0.0"
	appProtoContentType             = "application/x-protobuf"
	appProtoV1ContentType           = "application/x-protobuf;proto=prometheus.WriteRequest"
	appProtoV2ContentType           = "application/x-protobuf;proto=io.prometheus.write.v2.Request"

	rw20WrittenSamplesHeader    = "X-Prometheus-Remote-Write-Samples-Written"
	rw20WrittenHistogramsHeader = "X-Prometheus-Remote-Write-Histograms-Written"
	rw20WrittenExemplarsHeader  = "X-Prometheus-Remote-Write-Exemplars-Written"

	labelValuePRW1     = "prw1"
	labelValuePRW2     = "prw2"
	labelValueOTLP     = "otlp"
	labelValueOTLPGRPC = "otlp_grpc"
	labelValueUnknown  = "unknown"
)

// Func defines the type of the push. It is similar to http.HandlerFunc.
type Func func(context.Context, *cortexpb.WriteRequest) (*cortexpb.WriteResponse, error)

// Handler is a http.Handler which accepts WriteRequests.
func Handler(remoteWrite2Enabled bool, acceptUnknownRemoteWriteContentType bool, maxRecvMsgSize int, overrides *validation.Overrides, sourceIPs *middleware.SourceIPExtractor, push Func, requestTotal *prometheus.CounterVec) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		logger := log.WithContext(ctx, log.Logger)
		if sourceIPs != nil {
			source := sourceIPs.Get(r)
			if source != "" {
				ctx = util.AddSourceIPsToOutgoingContext(ctx, source)
				logger = log.WithSourceIPs(source, logger)
			}
		}
		ctx = clientid.InjectIntoContext(ctx, clientid.ExtractFromHTTPRequest(r))

		handlePRW1 := func() {
			var req cortexpb.PreallocWriteRequest
			err := util.ParseProtoReader(ctx, r.Body, int(r.ContentLength), maxRecvMsgSize, &req, util.RawSnappy)
			if err != nil {
				level.Error(logger).Log("err", err.Error())
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}

			req.SkipLabelNameValidation = false
			if req.Source == 0 {
				req.Source = cortexpb.API
			}

			if _, err := push(ctx, &req.WriteRequest); err != nil {
				if errors.Is(err, context.Canceled) {
					err = httpgrpc.Errorf(util_api.StatusClientClosedRequest, "%s", err.Error())
				}
				resp, ok := httpgrpc.HTTPResponseFromError(err)
				if !ok {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				if resp.GetCode()/100 == 5 {
					level.Error(logger).Log("msg", "push error", "err", err)
				} else if resp.GetCode() != http.StatusAccepted && resp.GetCode() != http.StatusTooManyRequests && resp.GetCode() != util_api.StatusClientClosedRequest {
					level.Warn(logger).Log("msg", "push refused", "err", err)
				}
				http.Error(w, string(resp.Body), int(resp.Code))
			}
		}

		handlePRW2 := func() {
			userID, err := users.TenantID(ctx)
			if err != nil {
				http.Error(w, err.Error(), http.StatusUnauthorized)
				return
			}

			req := cortexpb.PreallocWriteRequestV2FromPool()
			// v1 request is put back into the pool by the Distributor.
			defer cortexpb.ReuseWriteRequestV2(req)

			err = util.ParseProtoReader(ctx, r.Body, int(r.ContentLength), maxRecvMsgSize, req, util.RawSnappy)
			if err != nil {
				level.Error(logger).Log("err", err.Error())
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}

			req.SkipLabelNameValidation = false
			if req.Source == 0 {
				req.Source = cortexpb.API
			}

			// convertErr is a non-retriable bad request error. The series that converted
			// successfully are still pushed, so the request is partially written.
			v1Req, convertErr := convertV2RequestToV1(req, overrides.EnableTypeAndUnitLabels(userID), overrides.EnableStartTimestamp(userID))
			if convertErr != nil {
				level.Warn(logger).Log("msg", "remote write v2 request partially converted", "err", convertErr)
			}

			v1Req.SkipLabelNameValidation = false
			if v1Req.Source == 0 {
				v1Req.Source = cortexpb.API
			}

			// The Distributor owns the pooled TimeSeries, so push must be called even when
			// every series was skipped.
			writeResp, err := push(ctx, &v1Req.WriteRequest)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					err = httpgrpc.Errorf(util_api.StatusClientClosedRequest, "%s", err.Error())
				}
				resp, ok := httpgrpc.HTTPResponseFromError(err)
				if !ok {
					setPRW2RespHeader(w, 0, 0, 0)
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				// For the case of HA deduplication, add the stats headers from the push response.
				if writeResp != nil {
					setPRW2RespHeader(w, writeResp.Samples, writeResp.Histograms, writeResp.Exemplars)
				} else {
					setPRW2RespHeader(w, 0, 0, 0)
				}
				if resp.GetCode()/100 == 5 {
					level.Error(logger).Log("msg", "push error", "err", err)
				} else if resp.GetCode() != http.StatusAccepted && resp.GetCode() != http.StatusTooManyRequests && resp.GetCode() != util_api.StatusClientClosedRequest {
					level.Warn(logger).Log("msg", "push refused", "err", err)
				}
				body := string(resp.Body)
				// Any other status takes precedence over convertErr (e.g. a 5xx must be retried),
				// but on a 400 both are reported so the client sees every rejected series.
				if resp.GetCode() == http.StatusBadRequest && convertErr != nil {
					body = convertErr.Error() + "\n" + body
				}
				http.Error(w, body, int(resp.Code))
				return
			}

			setPRW2RespHeader(w, writeResp.Samples, writeResp.Histograms, writeResp.Exemplars)
			if convertErr != nil {
				http.Error(w, convertErr.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}

		// follow Prometheus https://github.com/prometheus/prometheus/blob/v3.3.1/storage/remote/write_handler.go#L121
		contentType := r.Header.Get("Content-Type")
		if contentType == "" {
			contentType = appProtoContentType
		}

		msgType, err := remote.ParseProtoMsg(contentType)
		contentTypeUnknownOrInvalid := false
		if msgType != remote.WriteV1MessageType && msgType != remote.WriteV2MessageType {
			if acceptUnknownRemoteWriteContentType {
				contentTypeUnknownOrInvalid = true
				msgType = remote.WriteV1MessageType
				level.Debug(logger).Log("msg", "Treating unknown or invalid content-type as remote write v1", "content_type", contentType, "msgType", msgType, "err", err)
			} else {
				if err != nil {
					level.Error(logger).Log("msg", "Content-type header invalid or message type not accepted", "content_type", contentType, "err", err)
					http.Error(w, err.Error(), http.StatusUnsupportedMediaType)
				} else {
					errMsg := fmt.Sprintf("%v protobuf message is not accepted by this server; only accepts %v or %v", msgType, remote.WriteV1MessageType, remote.WriteV2MessageType)
					level.Error(logger).Log("msg", "Not accepted msg type", "msgType", msgType)
					http.Error(w, errMsg, http.StatusUnsupportedMediaType)
				}
				return
			}
		}

		if requestTotal != nil {
			requestTotal.WithLabelValues(getTypeLabel(msgType, contentTypeUnknownOrInvalid)).Inc()
		}

		enc := r.Header.Get("Content-Encoding")
		if enc == "" {
		} else if enc != compression.Snappy {
			err := fmt.Errorf("%v encoding (compression) is not accepted by this server; only %v is acceptable", enc, compression.Snappy)
			level.Error(logger).Log("msg", "Error decoding remote write request", "err", err)
			http.Error(w, err.Error(), http.StatusUnsupportedMediaType)
			return
		}

		switch msgType {
		case remote.WriteV1MessageType:
			handlePRW1()
		case remote.WriteV2MessageType:
			if !remoteWrite2Enabled {
				errMsg := fmt.Sprintf("%v protobuf message is not accepted by this server; only accepts %v", msgType, remote.WriteV1MessageType)
				http.Error(w, errMsg, http.StatusUnsupportedMediaType)
				return
			}
			handlePRW2()
		}
	})
}

func setPRW2RespHeader(w http.ResponseWriter, samples, histograms, exemplars int64) {
	w.Header().Set(rw20WrittenSamplesHeader, strconv.FormatInt(samples, 10))
	w.Header().Set(rw20WrittenHistogramsHeader, strconv.FormatInt(histograms, 10))
	w.Header().Set(rw20WrittenExemplarsHeader, strconv.FormatInt(exemplars, 10))
}

// v2MetadataKey identifies a unique piece of metadata within a v2 request.
type v2MetadataKey struct {
	metricFamilyName string
	metricType       cortexpb.MetadataV2_MetricType
	helpRef          uint32
	unitRef          uint32
}

// maxConversionErrs is the maximum number of per-series conversion errors reported back
// to the client.
const maxConversionErrs = 10

// conversionErrs collects per-series conversion errors, keeping at most maxConversionErrs
// of them while still reporting the total count.
type conversionErrs struct {
	errs  []error
	count int
}

func (c *conversionErrs) add(err error) {
	c.count++
	if len(c.errs) < maxConversionErrs {
		c.errs = append(c.errs, err)
	}
}

// err joins the collected errors, summarizing the ones that were left out.
func (c *conversionErrs) err() error {
	if c.count == 0 {
		return nil
	}
	if omitted := c.count - len(c.errs); omitted > 0 {
		return errors.Join(append(c.errs, fmt.Errorf("%d more errors omitted", omitted))...)
	}
	return errors.Join(c.errs...)
}

// convertV2RequestToV1 converts a remote write v2 request into a v1 one.
//
// Malformed series are skipped and their errors are joined into the returned error,
// which is always a non-retriable bad request error. Series that converted successfully
// are still returned, so the request can be partially written, following the Prometheus
// receiver behavior.
func convertV2RequestToV1(req *cortexpb.PreallocWriteRequestV2, enableTypeAndUnitLabels bool, enableStartTimestamp bool) (cortexpb.PreallocWriteRequest, error) {
	var v1Req cortexpb.PreallocWriteRequest
	v1Timeseries := make([]cortexpb.PreallocTimeseries, 0, len(req.Timeseries))
	var v1Metadata []*cortexpb.MetricMetadata
	// v2 attaches metadata to every series, so a metric family repeats once per series.
	seenMetadata := make(map[v2MetadataKey]struct{})
	var badRequestErrs conversionErrs

	b := labels.NewScratchBuilder(0)
	symbols := req.Symbols
	for _, v2Ts := range req.Timeseries {
		lbs, err := v2Ts.ToLabels(&b, symbols)
		if err != nil {
			badRequestErrs.add(fmt.Errorf("parsing labels for series %v: %w", v2Ts.LabelsRefs, err))
			continue
		}

		if len(v2Ts.Samples) == 0 && len(v2Ts.Histograms) == 0 {
			badRequestErrs.add(fmt.Errorf("TimeSeries must contain at least one sample or histogram for series %v", lbs.String()))
			continue
		}

		// An out of range UnitRef only invalidates the metadata, so keep the series and
		// let convertV2ToV1Metadata report it.
		var unit string
		if int(v2Ts.Metadata.UnitRef) < len(symbols) {
			unit = symbols[v2Ts.Metadata.UnitRef]
		} else if enableTypeAndUnitLabels {
			// The unit is part of the series identity here, so keeping the series would
			// store it under a label set the sender never sent.
			badRequestErrs.add(fmt.Errorf("invalid UnitRef %d: exceeds symbols length %d", v2Ts.Metadata.UnitRef, len(symbols)))
			continue
		}

		metricType := v2Ts.Metadata.Type
		shouldAttachTypeAndUnitLabels := enableTypeAndUnitLabels && (metricType != cortexpb.METRIC_TYPE_UNSPECIFIED || unit != "")
		if shouldAttachTypeAndUnitLabels {
			slb := labels.NewScratchBuilder(lbs.Len() + 2) // for __type__ and __unit__
			lbs.Range(func(l labels.Label) {
				// Skip __type__ and __unit__ labels to prevent duplication,
				// We append these labels from metadata.
				if l.Name != model.MetricTypeLabel && l.Name != model.MetricUnitLabel {
					slb.Add(l.Name, l.Value)
				}
			})
			schema.Metadata{Type: cortexpb.MetadataV2MetricTypeToMetricType(metricType), Unit: unit}.AddToLabels(&slb)
			slb.Sort()
			lbs = slb.Labels()
		}

		ts := cortexpb.TimeseriesFromPool()
		ts.Labels = cortexpb.FromLabelsToLabelAdapters(lbs)
		ts.Samples = ts.Samples[:0]
		for _, sample := range v2Ts.Samples {
			if enableStartTimestamp {
				// Use created_timestamp as a fallback for start_timestamp_ms when not set.
				if sample.StartTimestampMs == 0 {
					sample.StartTimestampMs = v2Ts.CreatedTimestamp
				}
			} else {
				sample.StartTimestampMs = 0
			}
			ts.Samples = append(ts.Samples, sample)
		}

		ts.Exemplars = convertV2ToV1Exemplars(&b, symbols, lbs, v2Ts.Exemplars, ts.Exemplars[:0], &badRequestErrs)

		ts.Histograms = ts.Histograms[:0]
		for _, histogram := range v2Ts.Histograms {
			if enableStartTimestamp {
				// Use created_timestamp as a fallback for start_timestamp_ms when not set.
				if histogram.StartTimestampMs == 0 {
					histogram.StartTimestampMs = v2Ts.CreatedTimestamp
				}
			} else {
				histogram.StartTimestampMs = 0
			}
			ts.Histograms = append(ts.Histograms, histogram)
		}

		v1Timeseries = append(v1Timeseries, cortexpb.PreallocTimeseries{
			TimeSeries: ts,
		})

		if shouldConvertV2Metadata(v2Ts.Metadata) {
			// The series has already been appended above, so only its metadata is dropped here.
			metricName, err := extract.MetricNameFromLabels(lbs)
			if err != nil {
				badRequestErrs.add(err)
				continue
			}

			key := v2MetadataKey{
				metricFamilyName: metricName,
				metricType:       v2Ts.Metadata.Type,
				helpRef:          v2Ts.Metadata.HelpRef,
				unitRef:          v2Ts.Metadata.UnitRef,
			}
			if _, ok := seenMetadata[key]; !ok {
				metadata, err := convertV2ToV1Metadata(metricName, symbols, v2Ts.Metadata)
				if err != nil {
					badRequestErrs.add(err)
					continue
				}
				seenMetadata[key] = struct{}{}
				v1Metadata = append(v1Metadata, metadata)
			}
		}
	}

	v1Req.Timeseries = v1Timeseries
	v1Req.Metadata = v1Metadata

	return v1Req, badRequestErrs.err()
}

func shouldConvertV2Metadata(metadata cortexpb.MetadataV2) bool {
	return !(metadata.HelpRef == 0 && metadata.UnitRef == 0 && metadata.Type == cortexpb.METRIC_TYPE_UNSPECIFIED) //nolint:staticcheck
}

func convertV2ToV1Metadata(name string, symbols []string, metadata cortexpb.MetadataV2) (*cortexpb.MetricMetadata, error) {
	t := cortexpb.UNKNOWN

	switch metadata.Type {
	case cortexpb.METRIC_TYPE_COUNTER:
		t = cortexpb.COUNTER
	case cortexpb.METRIC_TYPE_GAUGE:
		t = cortexpb.GAUGE
	case cortexpb.METRIC_TYPE_HISTOGRAM:
		t = cortexpb.HISTOGRAM
	case cortexpb.METRIC_TYPE_GAUGEHISTOGRAM:
		t = cortexpb.GAUGEHISTOGRAM
	case cortexpb.METRIC_TYPE_SUMMARY:
		t = cortexpb.SUMMARY
	case cortexpb.METRIC_TYPE_INFO:
		t = cortexpb.INFO
	case cortexpb.METRIC_TYPE_STATESET:
		t = cortexpb.STATESET
	}

	if int(metadata.UnitRef) >= len(symbols) {
		return nil, fmt.Errorf("invalid UnitRef %d: exceeds symbols length %d", metadata.UnitRef, len(symbols))
	}
	if int(metadata.HelpRef) >= len(symbols) {
		return nil, fmt.Errorf("invalid HelpRef %d: exceeds symbols length %d", metadata.HelpRef, len(symbols))
	}

	return &cortexpb.MetricMetadata{
		Type:             t,
		MetricFamilyName: name,
		Unit:             symbols[metadata.UnitRef],
		Help:             symbols[metadata.HelpRef],
	}, nil
}

// convertV2ToV1Exemplars converts the exemplars of a single series. A malformed exemplar is
// skipped and reported, following the Prometheus receiver behavior.
func convertV2ToV1Exemplars(b *labels.ScratchBuilder, symbols []string, seriesLabels labels.Labels, v2Exemplars []cortexpb.ExemplarV2, v1Exemplars []cortexpb.Exemplar, badRequestErrs *conversionErrs) []cortexpb.Exemplar {
	for _, e := range v2Exemplars {
		lbs, err := e.ToLabels(b, symbols)
		if err != nil {
			badRequestErrs.add(fmt.Errorf("parsing exemplar for series %v: %w", seriesLabels.String(), err))
			continue
		}
		v1Exemplars = append(v1Exemplars, cortexpb.Exemplar{
			Labels:      cortexpb.FromLabelsToLabelAdapters(lbs),
			Value:       e.Value,
			TimestampMs: e.Timestamp,
		})
	}
	return v1Exemplars
}

func getTypeLabel(msgType remote.WriteMessageType, unknownOrInvalidContentType bool) string {
	if unknownOrInvalidContentType {
		return labelValueUnknown
	}
	if msgType == remote.WriteV1MessageType {
		return labelValuePRW1
	}
	return labelValuePRW2
}
