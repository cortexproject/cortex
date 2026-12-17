package tsdb

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	prom_tsdb "github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSplitMatchersForHead(t *testing.T) {
	ctx := context.Background()

	ir := &mockIndexReader{
		labelValues: map[string][]string{
			"__name__":  {"cpu", "memory", "disk"},
			"pod":       generateValues("pod-", 50000),
			"namespace": {"prod", "staging", "dev"},
			"service":   {"api", "worker", "gateway", "frontend", "backend"},
			"job":       {"api", "worker", "gateway"},
		},
		postingsCounts: map[string]int{
			"__name__\xffcpu":      1000,
			"__name__\xffmemory":   800,
			"service\xffapi":       200,
			"service\xffworker":    300,
			"namespace\xffprod":    500,
			"namespace\xffstaging": 300,
			"namespace\xffdev":     200,
		},
	}

	tests := []struct {
		name           string
		matchers       []*labels.Matcher
		maxCardinality int
		wantSelect     int
		wantLazy       int
		wantLazyLabels []string
	}{
		{
			name: "regex on high-cardinality label with selective equality matcher - deferred",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
				labels.MustNewMatcher(labels.MatchEqual, "service", "api"),
				labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*alan.*"),
			},
			maxCardinality: 10000,
			wantSelect:     2, // __name__ + service
			wantLazy:       1,
			wantLazyLabels: []string{"pod"},
		},
		{
			name: "regex on high-cardinality label with only __name__ equality - deferred (name is selective)",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
				labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*alan.*"),
			},
			maxCardinality: 10000,
			wantSelect:     1,
			wantLazy:       1,
			wantLazyLabels: []string{"pod"},
		},
		{
			name: "regex on low-cardinality label - NOT deferred regardless",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
				labels.MustNewMatcher(labels.MatchEqual, "service", "api"),
				labels.MustNewMatcher(labels.MatchRegexp, "namespace", "prod|staging"),
			},
			maxCardinality: 10000,
			wantSelect:     3, // namespace only has 3 values, below threshold
			wantLazy:       0,
		},
		{
			name: "no __name__ matcher - nothing deferred",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*alan.*"),
				labels.MustNewMatcher(labels.MatchEqual, "namespace", "prod"),
			},
			maxCardinality: 10000,
			wantSelect:     2,
			wantLazy:       0,
		},
		{
			name: "disabled when maxCardinality is 0",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
				labels.MustNewMatcher(labels.MatchEqual, "service", "api"),
				labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*alan.*"),
			},
			maxCardinality: 0,
			wantSelect:     3,
			wantLazy:       0,
		},
		{
			name: "negative regex on high-cardinality with selective matcher - deferred",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
				labels.MustNewMatcher(labels.MatchEqual, "namespace", "prod"),
				labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ".*test.*"),
			},
			maxCardinality: 10000,
			wantSelect:     2,
			wantLazy:       1,
			wantLazyLabels: []string{"pod"},
		},
		{
			name: "__name__ regex is never deferred",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
				labels.MustNewMatcher(labels.MatchEqual, "service", "api"),
				labels.MustNewMatcher(labels.MatchRegexp, "__name__", "cpu|memory"),
			},
			maxCardinality: 1,
			wantSelect:     3,
			wantLazy:       0,
		},
		{
			name: "single matcher - nothing deferred",
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
			},
			maxCardinality: 1,
			wantSelect:     1,
			wantLazy:       0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			selectMs, lazyMs := splitMatchersForHeadWithConfig(ctx, ir, tt.matchers, lazyMatcherConfig{
				MaxCardinality: tt.maxCardinality,
				// Use ratio=1 so this test continues to assert on the old
				// (cardinality > minSelectPostings) gate semantics. Cost-ratio
				// behavior is covered separately in TestSplitMatchersForHead_CostRatio.
				SimpleRatio:  1,
				ComplexRatio: 1,
			}, newLabelCardinalityCache())
			assert.Len(t, selectMs, tt.wantSelect, "select matchers count")
			assert.Len(t, lazyMs, tt.wantLazy, "lazy matchers count")

			for i, name := range tt.wantLazyLabels {
				assert.Equal(t, name, lazyMs[i].Name)
			}
		})
	}
}

func TestFetchWithLazyMatchers(t *testing.T) {
	ctx := context.Background()

	// Build an in-memory head with known series
	ir := &mockIndexReaderWithSeries{
		labelValues: map[string][]string{
			"__name__": {"cpu"},
			"pod":      {"web-1", "web-2", "worker-1", "worker-2", "api-1"},
			"service":  {"frontend", "backend"},
		},
		series: map[storage.SeriesRef]labels.Labels{
			1: labels.FromStrings("__name__", "cpu", "pod", "web-1", "service", "frontend"),
			2: labels.FromStrings("__name__", "cpu", "pod", "web-2", "service", "frontend"),
			3: labels.FromStrings("__name__", "cpu", "pod", "worker-1", "service", "backend"),
			4: labels.FromStrings("__name__", "cpu", "pod", "worker-2", "service", "backend"),
			5: labels.FromStrings("__name__", "cpu", "pod", "api-1", "service", "backend"),
		},
	}

	cache := &blocksPostingsForMatchersCache{
		postingsForMatchersFunc: func(_ context.Context, ix prom_tsdb.IndexReader, ms ...*labels.Matcher) (index.Postings, error) {
			// Simulate: selectMs = [__name__="cpu", service="frontend"] -> returns refs 1, 2
			return index.NewListPostings([]storage.SeriesRef{1, 2, 3, 4, 5}[:2]), nil
		},
	}

	selectMs := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
		labels.MustNewMatcher(labels.MatchEqual, "service", "frontend"),
	}
	lazyMs := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchRegexp, "pod", "web.*"),
	}

	refs, size, err := cache.fetchWithLazyMatchers(ctx, ir, selectMs, lazyMs)
	assert.NoError(t, err)
	assert.Equal(t, int64(len(refs)*8), size)
	// Both series 1 and 2 have pod=web-*, so both should match
	assert.Equal(t, []storage.SeriesRef{1, 2}, refs)
}

func TestFetchWithLazyMatchers_FiltersCorrectly(t *testing.T) {
	ctx := context.Background()

	ir := &mockIndexReaderWithSeries{
		labelValues: map[string][]string{
			"pod": {"web-1", "worker-1", "web-2"},
		},
		series: map[storage.SeriesRef]labels.Labels{
			1: labels.FromStrings("pod", "web-1"),
			2: labels.FromStrings("pod", "worker-1"),
			3: labels.FromStrings("pod", "web-2"),
		},
	}

	cache := &blocksPostingsForMatchersCache{
		postingsForMatchersFunc: func(_ context.Context, _ prom_tsdb.IndexReader, _ ...*labels.Matcher) (index.Postings, error) {
			return index.NewListPostings([]storage.SeriesRef{1, 2, 3}), nil
		},
	}

	selectMs := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
	}
	lazyMs := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchRegexp, "pod", "web.*"),
	}

	refs, _, err := cache.fetchWithLazyMatchers(ctx, ir, selectMs, lazyMs)
	assert.NoError(t, err)
	assert.Equal(t, []storage.SeriesRef{1, 3}, refs)
}

// The cache charges len(refs)*8 bytes, so the result must not keep the
// unfiltered postings array reachable.
func TestFetchWithLazyMatchers_ResultDoesNotRetainUnfilteredRefs(t *testing.T) {
	const selected = 1000

	ids := make([]storage.SeriesRef, 0, selected)
	series := make(map[storage.SeriesRef]labels.Labels, selected)
	for i := range selected {
		ref := storage.SeriesRef(i + 1)
		pod := "worker"
		if i < 2 {
			pod = "web"
		}
		ids = append(ids, ref)
		series[ref] = labels.FromStrings("pod", pod)
	}
	ir := &mockIndexReaderWithSeries{series: series}
	cache := &blocksPostingsForMatchersCache{
		postingsForMatchersFunc: func(_ context.Context, _ prom_tsdb.IndexReader, _ ...*labels.Matcher) (index.Postings, error) {
			return index.NewListPostings(ids), nil
		},
	}

	selectMs := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu")}
	lazyMs := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "pod", "web")}

	refs, size, err := cache.fetchWithLazyMatchers(context.Background(), ir, selectMs, lazyMs)
	assert.NoError(t, err)
	assert.Equal(t, []storage.SeriesRef{1, 2}, refs)
	assert.Equal(t, len(refs), cap(refs))
	assert.Equal(t, int64(cap(refs)*8), size)
}

// TestFetchWithLazyMatchers_BufferReuseSafety guards the per-series label
// buffer reuse in fetchWithLazyMatchers.
func TestFetchWithLazyMatchers_BufferReuseSafety(t *testing.T) {
	ctx := context.Background()

	const totalSeries = 500
	series := make(map[storage.SeriesRef]labels.Labels, totalSeries)
	refs := make([]storage.SeriesRef, totalSeries)
	var wantMatches []storage.SeriesRef
	for i := range totalSeries {
		ref := storage.SeriesRef(i + 1)
		refs[i] = ref
		// Half the series share a single "web-shared" pod value (exercises the
		// per-value cache-hit branch across many overwritten buffers); the other
		// half get distinct values, alternating match/no-match.
		var pod string
		switch {
		case i%2 == 0:
			pod = "web-shared" // matches web.*
		case i%4 == 1:
			pod = "web-" + string(rune('a'+i%26)) // distinct, matches web.*
		default:
			pod = "db-" + string(rune('a'+i%26)) // distinct, does not match
		}
		series[ref] = labels.FromStrings("__name__", "cpu", "pod", pod)
		if pod == "web-shared" || (len(pod) >= 4 && pod[:4] == "web-") {
			wantMatches = append(wantMatches, ref)
		}
	}

	ir := &mockIndexReaderWithSeries{
		mockIndexReader: mockIndexReader{},
		series:          series,
	}
	cache := &blocksPostingsForMatchersCache{
		postingsForMatchersFunc: func(_ context.Context, _ prom_tsdb.IndexReader, _ ...*labels.Matcher) (index.Postings, error) {
			return index.NewListPostings(append([]storage.SeriesRef(nil), refs...)), nil
		},
	}

	got, _, err := cache.fetchWithLazyMatchers(ctx, ir,
		[]*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu")},
		[]*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "pod", "web.*")},
	)
	assert.NoError(t, err)
	assert.Equal(t, wantMatches, got, "buffer reuse must not corrupt cached label values")
}

func TestFetchWithLazyMatchers_SkipsGCdSeries(t *testing.T) {
	ctx := context.Background()

	ir := &mockIndexReaderWithError{
		mockIndexReader: mockIndexReader{},
		series: map[storage.SeriesRef]labels.Labels{
			1: labels.FromStrings("__name__", "cpu", "pod", "web-0"),
			3: labels.FromStrings("__name__", "cpu", "pod", "web-1"),
		},
		errOnRef: 2,
		err:      storage.ErrNotFound,
	}

	cache := &blocksPostingsForMatchersCache{
		postingsForMatchersFunc: func(_ context.Context, _ prom_tsdb.IndexReader, _ ...*labels.Matcher) (index.Postings, error) {
			return index.NewListPostings([]storage.SeriesRef{1, 2, 3}), nil
		},
	}

	refs, _, err := cache.fetchWithLazyMatchers(ctx, ir,
		[]*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu")},
		[]*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "pod", "web.*")},
	)
	assert.NoError(t, err, "ErrNotFound should not propagate — Head GC'd series must be skipped")
	assert.Equal(t, []storage.SeriesRef{1, 3}, refs, "only non-Head GC'd matching series should be returned")
}

func TestFetchWithLazyMatchers_PropagatesSeriesError(t *testing.T) {
	ctx := context.Background()
	injectedErr := errors.New("injected disk error")

	ir := &mockIndexReaderWithError{
		labelValues:    map[string][]string{"pod": {"web-0", "web-1", "db-0"}},
		postingsCounts: map[string]int{"__name__\xffcpu": 3},
		series: map[storage.SeriesRef]labels.Labels{
			1: labels.FromStrings("__name__", "cpu", "pod", "web-0"),
			2: labels.FromStrings("__name__", "cpu", "pod", "db-0"),
			3: labels.FromStrings("__name__", "cpu", "pod", "web-1"),
		},
		errOnRef: 2,
		err:      injectedErr,
	}

	cache := &blocksPostingsForMatchersCache{
		postingsForMatchersFunc: func(_ context.Context, _ prom_tsdb.IndexReader, _ ...*labels.Matcher) (index.Postings, error) {
			return index.NewListPostings([]storage.SeriesRef{1, 2, 3}), nil
		},
	}
	selectMs := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "cpu"),
	}
	lazyMs := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchRegexp, "pod", "web.*"),
	}

	_, _, err := cache.fetchWithLazyMatchers(ctx, ir, selectMs, lazyMs)
	assert.ErrorIs(t, err, injectedErr)
}

// mockIndexReaderWithError returns an error for a specific series ref.
type mockIndexReaderWithError struct {
	mockIndexReaderWithSeries
	errOnRef storage.SeriesRef
	err      error
}

func (m *mockIndexReaderWithError) Series(id storage.SeriesRef, builder *labels.ScratchBuilder, chks *[]chunks.Meta) error {
	if id == m.errOnRef {
		return m.err
	}
	return m.mockIndexReaderWithSeries.Series(id, builder, chks)
}

// --- Mocks ---

type mockIndexReader struct {
	prom_tsdb.IndexReader
	labelValues    map[string][]string
	postingsCounts map[string]int // "name\xffvalue" -> count
}

func (m *mockIndexReader) LabelValues(_ context.Context, name string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, error) {
	return m.labelValues[name], nil
}

func (m *mockIndexReader) Close() error              { return nil }
func (m *mockIndexReader) Symbols() index.StringIter { return nil }
func (m *mockIndexReader) LabelNames(_ context.Context, _ ...*labels.Matcher) ([]string, error) {
	return nil, nil
}
func (m *mockIndexReader) SortedLabelValues(_ context.Context, _ string, _ *storage.LabelHints, _ ...*labels.Matcher) ([]string, error) {
	return nil, nil
}
func (m *mockIndexReader) Postings(_ context.Context, name string, values ...string) (index.Postings, error) {
	if m.postingsCounts != nil && len(values) == 1 {
		key := name + "\xff" + values[0]
		if n, ok := m.postingsCounts[key]; ok {
			refs := make([]storage.SeriesRef, n)
			for i := range refs {
				refs[i] = storage.SeriesRef(i + 1)
			}
			return index.NewListPostings(refs), nil
		}
	}
	return index.EmptyPostings(), nil
}
func (m *mockIndexReader) PostingsForLabelMatching(_ context.Context, _ string, _ func(string) bool) index.Postings {
	return index.EmptyPostings()
}
func (m *mockIndexReader) PostingsForAllLabelValues(_ context.Context, _ string) index.Postings {
	return index.EmptyPostings()
}
func (m *mockIndexReader) SortedPostings(p index.Postings) index.Postings               { return p }
func (m *mockIndexReader) ShardedPostings(p index.Postings, _, _ uint64) index.Postings { return p }
func (m *mockIndexReader) Series(_ storage.SeriesRef, _ *labels.ScratchBuilder, _ *[]chunks.Meta) error {
	return nil
}
func (m *mockIndexReader) LabelNamesFor(_ context.Context, _ index.Postings) ([]string, error) {
	return nil, nil
}

// mockIndexReaderWithSeries extends mockIndexReader with series label data
type mockIndexReaderWithSeries struct {
	mockIndexReader
	series map[storage.SeriesRef]labels.Labels
}

func (m *mockIndexReaderWithSeries) Series(id storage.SeriesRef, builder *labels.ScratchBuilder, _ *[]chunks.Meta) error {
	lbls, ok := m.series[id]
	if !ok {
		return storage.ErrNotFound
	}
	builder.Assign(lbls)
	return nil
}

func generateValues(prefix string, count int) []string {
	vals := make([]string, count)
	for i := range vals {
		vals[i] = prefix + string(rune('0'+i%10)) + string(rune('0'+i/10%10))
	}
	return vals
}

// TestRegexCostClass verifies the complexity classifier we use to choose
// the cardinality:postings ratio gate. The classifier MUST agree with the
// fast-path semantics in postingsForMatcher: regexes that prometheus would
// short-circuit via setMatches or prefix-only matching are "simple" (cheap
// per-call); everything else (multi-substring contains, captures, character
// classes) is "complex" (expensive per-call, lazy iteration wins at lower
// cardinality:postings ratio).
func TestRegexCostClass(t *testing.T) {
	cases := []struct {
		name      string
		matcher   *labels.Matcher
		wantClass regexCost
	}{
		{
			"prefix only - cheap containsInOrder fast-reject",
			labels.MustNewMatcher(labels.MatchRegexp, "x", "foo.*"),
			regexCostSimple,
		},
		{
			"single contains - moderate",
			labels.MustNewMatcher(labels.MatchRegexp, "x", ".*foo.*"),
			regexCostSimple,
		},
		{
			"multi-substring contains - complex",
			labels.MustNewMatcher(labels.MatchRegexp, "x", ".*foo.*bar.*"),
			regexCostComplex,
		},
		{
			"capture group + literal - complex",
			labels.MustNewMatcher(labels.MatchRegexp, "x", "(.+)-(.+)-(.+)"),
			regexCostComplex,
		},
		{
			"alternation of contains - complex",
			labels.MustNewMatcher(labels.MatchRegexp, "x", ".*a.*|.*b.*|.*c.*"),
			regexCostComplex,
		},
		{
			"plain anchored regex with character class - complex",
			labels.MustNewMatcher(labels.MatchRegexp, "x", "^foo[0-9]+$"),
			regexCostComplex,
		},
		{
			"NotRegexp single contains - moderate",
			labels.MustNewMatcher(labels.MatchNotRegexp, "x", ".*foo.*"),
			regexCostSimple,
		},
		{
			"NotRegexp multi-substring - complex",
			labels.MustNewMatcher(labels.MatchNotRegexp, "x", ".*a.*b.*"),
			regexCostComplex,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := regexCostClass(tc.matcher)
			assert.Equal(t, tc.wantClass, got, "%s: got %v want %v", tc.matcher.String(), got, tc.wantClass)
		})
	}
}

// TestSplitMatchersForHead_ZeroRatioUsesDefaults verifies that programmatic
// callers who construct lazyMatcherConfig without going through flag
// registration get the calibrated defaults (6 and 2), NOT a clamped 1 (which
// would silently re-introduce the original broken gate). See the regexCost
// docstring for the cost model.
func TestSplitMatchersForHead_ZeroRatioUsesDefaults(t *testing.T) {
	ctx := context.Background()
	ir := &mockIndexReader{
		labelValues: map[string][]string{
			"__name__": {"metric_a"},
			"pod":      generateValues("pod-", 30000),
		},
		postingsCounts: map[string]int{
			"__name__\xffmetric_a": 10000,
		},
	}
	matchers := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "metric_a"),
		// simple regex: prefix-only.
		labels.MustNewMatcher(labels.MatchRegexp, "pod", "foo.*"),
	}
	// Cardinality:postings ratio = 30000/10000 = 3.
	// With ratio=1 (clamped), 3 > 1 → would defer.
	// With default ratio=6, 3 > 6 is false → must NOT defer.
	cfg := lazyMatcherConfig{
		MaxCardinality: 1000,
		// SimpleRatio and ComplexRatio left zero — must use defaults.
	}
	_, lazyMs := splitMatchersForHeadWithConfig(ctx, ir, matchers, cfg, newLabelCardinalityCache())
	assert.Len(t, lazyMs, 0, "zero SimpleRatio must default to %d, not be clamped to 1", defaultSimpleCostRatio)
}

// The original gate was `cardinality > minSelectPostings`, which incorrectly
// deferred regex evaluation when LabelValueFor (per-series) cost would exceed
// PostingsForLabelMatching (per-value) cost. The fixed gate is
// `cardinality > minSelectPostings * ratio` where ratio depends on regex cost
// class:
//   - simple regex (prefix-only / single contains): ratio=6 (LabelValueFor is
//     ~5x more expensive than a fast-path regex evaluation, +1 margin)
//   - complex regex (multi-substring, capture, char class): ratio=2 (per-call
//     regex cost is high enough that lazy wins at lower ratio)
func TestSplitMatchersForHead_CostRatio(t *testing.T) {
	const (
		simpleRatio  = 6
		complexRatio = 2
	)
	// Build an index where __name__=metric_a has 10000 series and pod has
	// varying cardinalities to test the gate.
	build := func(podCard int) *mockIndexReader {
		return &mockIndexReader{
			labelValues: map[string][]string{
				"__name__": {"metric_a"},
				"pod":      generateValues("pod-", podCard),
			},
			postingsCounts: map[string]int{
				"__name__\xffmetric_a": 10000,
			},
		}
	}

	cases := []struct {
		name          string
		podCard       int
		regex         string
		simpleRatio   int
		complexRatio  int
		wantLazyCount int
	}{
		{
			// 20K cardinality, 10K postings → ratio = 2 → for SIMPLE regex this
			// is below the 6x threshold; should NOT defer (this is the
			// `balanced_select` failure mode the original code triggered).
			name:          "simple regex 2x ratio - NOT deferred (cost gate)",
			podCard:       20000,
			regex:         "foo.*",
			simpleRatio:   simpleRatio,
			complexRatio:  complexRatio,
			wantLazyCount: 0,
		},
		{
			// 100K cardinality, 10K postings → ratio = 10 → above 6x; defer.
			name:          "simple regex 10x ratio - deferred",
			podCard:       100000,
			regex:         "foo.*",
			simpleRatio:   simpleRatio,
			complexRatio:  complexRatio,
			wantLazyCount: 1,
		},
		{
			// 25K cardinality, 10K postings → ratio = 2.5 → above complex
			// threshold of 2; defer.
			name:          "complex regex 2.5x ratio - deferred",
			podCard:       25000,
			regex:         ".*foo.*bar.*",
			simpleRatio:   simpleRatio,
			complexRatio:  complexRatio,
			wantLazyCount: 1,
		},
		{
			// 15K cardinality, 10K postings → ratio = 1.5 → below complex
			// threshold of 2; do NOT defer.
			name:          "complex regex 1.5x ratio - NOT deferred",
			podCard:       15000,
			regex:         ".*foo.*bar.*",
			simpleRatio:   simpleRatio,
			complexRatio:  complexRatio,
			wantLazyCount: 0,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ir := build(tc.podCard)
			matchers := []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchEqual, "__name__", "metric_a"),
				labels.MustNewMatcher(labels.MatchRegexp, "pod", tc.regex),
			}
			cfg := lazyMatcherConfig{
				MaxCardinality: 1000, // engage threshold (< all podCard above)
				SimpleRatio:    tc.simpleRatio,
				ComplexRatio:   tc.complexRatio,
			}
			_, lazyMs := splitMatchersForHeadWithConfig(ctx, ir, matchers, cfg, newLabelCardinalityCache())
			assert.Len(t, lazyMs, tc.wantLazyCount,
				"podCard=%d regex=%q: lazyCount mismatch", tc.podCard, tc.regex)
		})
	}
}

func TestIsLabelPresenceMatcher(t *testing.T) {
	cases := []struct {
		matcher *labels.Matcher
		want    bool
	}{
		{labels.MustNewMatcher(labels.MatchEqual, "pod", ""), true},
		{labels.MustNewMatcher(labels.MatchNotEqual, "pod", ""), true},
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", ""), true},
		{labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ""), true},
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", ".+"), true},
		{labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ".+"), true},

		{labels.MustNewMatcher(labels.MatchEqual, "pod", "a"), false},
		{labels.MustNewMatcher(labels.MatchNotEqual, "pod", "a"), false},
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", ".*"), false},
		{labels.MustNewMatcher(labels.MatchRegexp, "pod", "a.+"), false},
		{labels.MustNewMatcher(labels.MatchNotEqual, labels.MetricName, ""), false},
		{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".+"), false},
	}
	for _, tc := range cases {
		t.Run(tc.matcher.String(), func(t *testing.T) {
			assert.Equal(t, tc.want, isLabelPresenceMatcher(tc.matcher))
		})
	}
}

// TestSplitMatchersForHead_PresenceMatchers verifies that label presence
// matchers are deferred under the same cardinality and cost ratio gates as
// regex matchers, using the presence ratio.
func TestSplitMatchersForHead_PresenceMatchers(t *testing.T) {
	const (
		selected       = 10000
		maxCardinality = 1000
	)
	ctx := context.Background()
	build := func(podCard int) *mockIndexReader {
		return &mockIndexReader{
			labelValues: map[string][]string{
				labels.MetricName: {"metric_a"},
				"pod":             generateValues("pod-", podCard),
				"job":             {"a"},
			},
			postingsCounts: map[string]int{
				labels.MetricName + "\xffmetric_a": selected,
				// A series without "pod" has no posting for pod="", but a
				// non-empty count here proves pod="" never feeds
				// minSelectPostings.
				"pod\xff": 1,
			},
		}
	}
	presence := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, "pod", ""),
		labels.MustNewMatcher(labels.MatchNotEqual, "pod", ""),
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ""),
		labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ""),
		labels.MustNewMatcher(labels.MatchRegexp, "pod", ".+"),
		labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ".+"),
	}
	nameMatcher := labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "metric_a")

	cases := []struct {
		name          string
		podCard       int
		withName      bool
		presenceRatio int
		wantLazy      bool
	}{
		// 30000 / 10000 = 3 > 2.
		{name: "above presence ratio - deferred", podCard: 30000, withName: true, presenceRatio: 2, wantLazy: true},
		// 15000 / 10000 = 1.5 <= 2.
		{name: "below presence ratio - NOT deferred", podCard: 15000, withName: true, presenceRatio: 2, wantLazy: false},
		// 30000 / 10000 = 3 <= 4.
		{name: "custom presence ratio - NOT deferred", podCard: 30000, withName: true, presenceRatio: 4, wantLazy: false},
		// Zero ratio uses the default of 2.
		{name: "zero presence ratio uses default - deferred", podCard: 30000, withName: true, presenceRatio: 0, wantLazy: true},
		{name: "below max cardinality - NOT deferred", podCard: maxCardinality, withName: true, presenceRatio: 2, wantLazy: false},
		{name: "no __name__ equality - NOT deferred", podCard: 30000, withName: false, presenceRatio: 2, wantLazy: false},
	}

	for _, tc := range cases {
		for _, m := range presence {
			t.Run(tc.name+"/"+m.String(), func(t *testing.T) {
				ms := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "job", "a"), m}
				if tc.withName {
					ms = append(ms, nameMatcher)
				}
				cfg := lazyMatcherConfig{
					MaxCardinality: maxCardinality,
					PresenceRatio:  tc.presenceRatio,
					// Keep the regex ratios far away from the presence ratio so
					// the test fails if the wrong ratio is applied.
					SimpleRatio:  100,
					ComplexRatio: 100,
				}
				selectMs, lazyMs := splitMatchersForHeadWithConfig(ctx, build(tc.podCard), ms, cfg, newLabelCardinalityCache())
				if !tc.wantLazy {
					assert.Empty(t, lazyMs)
					assert.Len(t, selectMs, len(ms))
					return
				}
				assert.Equal(t, []*labels.Matcher{m}, lazyMs)
				assert.Len(t, selectMs, len(ms)-1)
			})
		}
	}
}

// TestFetchWithLazyMatchers_PresenceMatchersMatchEager checks on a real head
// that deferring presence matchers returns exactly the series the eager
// PostingsForMatchers path returns, including series without the label.
func TestFetchWithLazyMatchers_PresenceMatchersMatchEager(t *testing.T) {
	const (
		selectedSeries = 200
		otherSeries    = 5000
	)
	ctx := context.Background()
	opts := prom_tsdb.DefaultHeadOptions()
	opts.ChunkDirRoot = t.TempDir()
	head, err := prom_tsdb.NewHead(nil, nil, nil, nil, opts, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, head.Close()) })

	app := head.Appender(ctx)
	for i := 0; i < selectedSeries; i++ {
		b := labels.NewScratchBuilder(5)
		b.Add(labels.MetricName, "m")
		b.Add("id", strconv.Itoa(i))
		b.Add("job", []string{"a", "b"}[i%2])
		// Every third series has no pod, the others have a distinct pod.
		if i%3 != 0 {
			b.Add("pod", "pod-"+strconv.Itoa(i))
		}
		// container is missing, "POD" or an application name.
		switch i % 4 {
		case 1:
			b.Add("container", "POD")
		case 2, 3:
			b.Add("container", "app-"+strconv.Itoa(i%5))
		}
		b.Sort()
		_, err := app.Append(0, b.Labels(), 0, 0)
		require.NoError(t, err)
	}
	// Raise the cardinality of pod and container well above the selected set.
	for i := 0; i < otherSeries; i++ {
		_, err := app.Append(0, labels.FromStrings(labels.MetricName, "other", "pod", "other-"+strconv.Itoa(i), "container", "c-"+strconv.Itoa(i)), 0, 0)
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())

	ix, err := head.Index()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ix.Close()) })

	cfg := lazyMatcherConfig{MaxCardinality: 100, PresenceRatio: 2}
	c := &blocksPostingsForMatchersCache{postingsForMatchersFunc: prom_tsdb.PostingsForMatchers}
	name := labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "m")

	queries := [][]*labels.Matcher{
		{name, labels.MustNewMatcher(labels.MatchEqual, "pod", "")},
		{name, labels.MustNewMatcher(labels.MatchNotEqual, "pod", "")},
		{name, labels.MustNewMatcher(labels.MatchRegexp, "pod", "")},
		{name, labels.MustNewMatcher(labels.MatchNotRegexp, "pod", "")},
		{name, labels.MustNewMatcher(labels.MatchRegexp, "pod", ".+")},
		{name, labels.MustNewMatcher(labels.MatchNotRegexp, "pod", ".+")},
		// Another matcher on the same label stays in the select set.
		{name, labels.MustNewMatcher(labels.MatchNotEqual, "container", ""), labels.MustNewMatcher(labels.MatchNotEqual, "container", "POD")},
		{name, labels.MustNewMatcher(labels.MatchEqual, "container", ""), labels.MustNewMatcher(labels.MatchEqual, "job", "a")},
		{name, labels.MustNewMatcher(labels.MatchNotEqual, "pod", ""), labels.MustNewMatcher(labels.MatchRegexp, "container", ".+")},
	}
	for _, ms := range queries {
		t.Run(fmt.Sprint(ms), func(t *testing.T) {
			eagerPostings, err := prom_tsdb.PostingsForMatchers(ctx, ix, ms...)
			require.NoError(t, err)
			want, err := index.ExpandPostings(eagerPostings)
			require.NoError(t, err)

			selectMs, lazyMs := splitMatchersForHeadWithConfig(ctx, ix, ms, cfg, newLabelCardinalityCache())
			require.NotEmpty(t, lazyMs, "expected at least one deferred matcher")

			got, _, err := c.fetchWithLazyMatchers(ctx, ix, selectMs, lazyMs)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}
