package ruler

import (
	"bytes"
	"encoding/json"
	"errors"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"

	"github.com/cortexproject/cortex/pkg/cortexpb"
	"github.com/cortexproject/cortex/pkg/querier/tripperware"
	"github.com/cortexproject/cortex/pkg/util/api"
)

const (
	statusError = "error"
)

type JsonDecoder struct{}
type ProtobufDecoder struct{}
type Warnings []string

type DecodedResult struct {
	Vector                promql.Vector
	Warnings              Warnings
	TotalQueryableSamples int64
	// HasStats is false when the response has no samples stats.
	HasStats bool
}

type Decoder interface {
	Decode(body []byte) (DecodedResult, error)
	ContentType() string
}

func (j JsonDecoder) ContentType() string {
	return "application/json"
}

func (j JsonDecoder) Decode(body []byte) (DecodedResult, error) {
	var response api.Response

	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&response); err != nil {
		return DecodedResult{}, err
	}
	if response.Status == statusError {
		return DecodedResult{Warnings: response.Warnings}, errors.New(response.Error)
	}
	data := struct {
		Type   model.ValueType `json:"resultType"`
		Result json.RawMessage `json:"result"`
		Stats  *struct {
			Samples *struct {
				TotalQueryableSamples int64 `json:"totalQueryableSamples"`
			} `json:"samples"`
		} `json:"stats,omitempty"`
	}{}

	if responseDataBytes, err := json.Marshal(response.Data); err != nil {
		return DecodedResult{Warnings: response.Warnings}, err
	} else {
		if err = json.Unmarshal(responseDataBytes, &data); err != nil {
			return DecodedResult{Warnings: response.Warnings}, err
		}
	}

	var samples int64
	hasStats := data.Stats != nil && data.Stats.Samples != nil
	if hasStats {
		samples = data.Stats.Samples.TotalQueryableSamples
	}

	switch data.Type {
	case model.ValScalar:
		var scalar model.Scalar
		if err := json.Unmarshal(data.Result, &scalar); err != nil {
			return DecodedResult{}, err
		}
		return DecodedResult{Vector: scalarToPromQLVector(scalar), Warnings: response.Warnings, TotalQueryableSamples: samples, HasStats: hasStats}, nil
	case model.ValVector:
		var vector model.Vector
		if err := json.Unmarshal(data.Result, &vector); err != nil {
			return DecodedResult{}, err
		}
		return DecodedResult{Vector: j.vectorToPromQLVector(vector), Warnings: response.Warnings, TotalQueryableSamples: samples, HasStats: hasStats}, nil
	default:
		return DecodedResult{Warnings: response.Warnings}, errors.New("rule result is not a vector or scalar")
	}
}

func (j JsonDecoder) vectorToPromQLVector(vector model.Vector) promql.Vector {
	v := make([]promql.Sample, 0, len(vector))
	for _, sample := range vector {
		builder := labels.NewBuilder(labels.EmptyLabels())
		for k, v := range sample.Metric {
			builder.Set(string(k), string(v))
		}
		v = append(v, promql.Sample{
			T:      int64(sample.Timestamp),
			F:      float64(sample.Value),
			Metric: builder.Labels(),
		})
	}
	return v
}

func (p ProtobufDecoder) ContentType() string {
	return tripperware.QueryResponseCortexMIMEType
}

func (p ProtobufDecoder) Decode(body []byte) (DecodedResult, error) {
	resp := tripperware.PrometheusResponse{}
	if err := resp.Unmarshal(body); err != nil {
		return DecodedResult{}, err
	}

	if resp.Status == statusError {
		return DecodedResult{Warnings: resp.Warnings}, errors.New(resp.Error)
	}

	samples := resp.Data.GetStats().GetSamples().GetTotalQueryableSamples()
	hasStats := resp.Data.GetStats().GetSamples() != nil

	switch resp.Data.ResultType {
	case "scalar":
		data := struct {
			Type   model.ValueType `json:"resultType"`
			Result json.RawMessage `json:"result"`
		}{}

		if err := json.Unmarshal(resp.Data.Result.GetRawBytes(), &data); err != nil {
			return DecodedResult{}, err
		}

		var s model.Scalar
		if err := json.Unmarshal(data.Result, &s); err != nil {
			return DecodedResult{}, err
		}
		return DecodedResult{Vector: scalarToPromQLVector(s), Warnings: resp.Warnings, TotalQueryableSamples: samples, HasStats: hasStats}, nil
	case "vector":
		return DecodedResult{Vector: p.vectorToPromQLVector(resp.Data.Result.GetVector()), Warnings: resp.Warnings, TotalQueryableSamples: samples, HasStats: hasStats}, nil
	default:
		return DecodedResult{Warnings: resp.Warnings}, errors.New("rule result is not a vector or scalar")
	}
}

func (p ProtobufDecoder) vectorToPromQLVector(vector *tripperware.Vector) promql.Vector {
	v := make([]promql.Sample, 0, len(vector.Samples))
	for _, sample := range vector.Samples {
		metric := cortexpb.FromLabelAdaptersToLabels(sample.Labels)

		if sample.Sample != nil {
			v = append(v, promql.Sample{
				T:      sample.Sample.TimestampMs,
				F:      sample.Sample.Value,
				Metric: metric,
			})
		}

		if sample.RawHistogram != nil {
			v = append(v, promql.Sample{
				T:      sample.RawHistogram.TimestampMs,
				H:      cortexpb.FloatHistogramProtoToFloatHistogram(*sample.RawHistogram),
				Metric: metric,
			})
		}
	}

	return v
}

func scalarToPromQLVector(s model.Scalar) promql.Vector {
	return promql.Vector{promql.Sample{
		T:      int64(s.Timestamp),
		F:      float64(s.Value),
		Metric: labels.Labels{},
	}}
}
