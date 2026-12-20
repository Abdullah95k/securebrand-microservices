package discovery

import (
	"context"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	analysisv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/analysis/v1"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// AnalysisIntake takes analysis's keyword records into the keyword table:
// a keyword's variants (analysis.keyword_variants.v1) and the keywords
// analysis found next to tracked brands (analysis.discovered_keywords.v1).
// Both topics are compacted and keyed by keyword ID; a record is the whole
// set for its key, the highest version wins, and a tombstone removes the
// set (its keywords are turned off, not deleted). Terms and keyword IDs
// (which hold the spelling) are never logged.
type AnalysisIntake struct {
	DB pgxBeginner
	// Production applies the contract's production checks.
	Production bool
	// Now is the clock (tests); nil = time.Now.
	Now func() time.Time
}

// Variants takes one analysis.keyword_variants.v1 record. Only a database
// error is returned (the consumer retries it); a record that fails the
// contract's checks is counted and skipped.
func (in *AnalysisIntake) Variants(ctx context.Context, r *kgo.Record) error {
	key := string(r.Key)
	if key == "" {
		metrics.KeywordRecords.WithLabelValues(SourceVariant, "invalid").Inc()
		return nil
	}
	if r.Value == nil {
		return in.apply(ctx, SourceVariant, key, 0, true, nil)
	}
	var m analysisv1.KeywordVariants
	if err := proto.Unmarshal(r.Value, &m); err != nil || m.GetKeywordId() != key ||
		conformance.KeywordVariants(&m, conformance.Options{Production: in.Production}) != nil {
		metrics.KeywordRecords.WithLabelValues(SourceVariant, "invalid").Inc()
		return nil
	}
	kws := make([]SourceKeyword, 0, len(m.GetVariants()))
	for _, v := range m.GetVariants() {
		// An ambiguous variant (a common word, another name) is kept off:
		// searched on its own it would find unrelated posts.
		kws = append(kws, SourceKeyword{Term: v.GetSpelling(), Language: v.GetLanguage(), Group: m.GetGroup(),
			KeywordID: v.GetKeywordId(), Enabled: !v.GetAmbiguous()})
	}
	return in.apply(ctx, SourceVariant, key, m.GetVersion(), false, kws)
}

// Discovered takes one analysis.discovered_keywords.v1 record, as
// Variants does. A term already past its expiry is kept off (analysis
// sends a tombstone for it as well).
func (in *AnalysisIntake) Discovered(ctx context.Context, r *kgo.Record) error {
	key := string(r.Key)
	if key == "" {
		metrics.KeywordRecords.WithLabelValues(SourceDiscovered, "invalid").Inc()
		return nil
	}
	if r.Value == nil {
		return in.apply(ctx, SourceDiscovered, key, 0, true, nil)
	}
	var m analysisv1.DiscoveredKeyword
	if err := proto.Unmarshal(r.Value, &m); err != nil || m.GetKeywordId() != key ||
		conformance.DiscoveredKeyword(&m, conformance.Options{Production: in.Production}) != nil {
		metrics.KeywordRecords.WithLabelValues(SourceDiscovered, "invalid").Inc()
		return nil
	}
	now := time.Now
	if in.Now != nil {
		now = in.Now
	}
	expired := !m.GetPinned() && !m.GetExpiresAt().AsTime().After(now())
	kws := []SourceKeyword{{Term: m.GetSpelling(), Language: m.GetLanguage(), Group: m.GetGroup(),
		KeywordID: m.GetKeywordId(), Enabled: !m.GetAmbiguous() && !expired}}
	return in.apply(ctx, SourceDiscovered, key, m.GetVersion(), false, kws)
}

func (in *AnalysisIntake) apply(ctx context.Context, source, key string, version uint32, tombstone bool, kws []SourceKeyword) error {
	applied, st, err := SyncVersioned(ctx, in.DB, source, key, version, tombstone, kws)
	if err != nil {
		return err
	}
	res := "applied"
	switch {
	case !applied:
		res = "stale"
	case tombstone:
		res = "removed"
	}
	metrics.KeywordRecords.WithLabelValues(source, res).Inc()
	if st.Skipped > 0 {
		metrics.KeywordRecords.WithLabelValues(source, "skipped_terms").Add(float64(st.Skipped))
	}
	return nil
}
