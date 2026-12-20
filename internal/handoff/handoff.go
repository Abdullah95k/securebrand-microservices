// Package handoff is fbs's side of discovery.candidate.v1, the unified
// contract's one hand-off for accounts any collector finds: it takes the
// candidates other collectors aim at Facebook into the mentions flow, and
// sends fbs's decision on every account in that flow back as the
// candidate's outcome. (The candidates fbs finds for the other platforms go
// out with what the persister stores: contract.Candidates.)
package handoff

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	discoveryv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/discovery/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/mentions"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
	"github.com/abdullah95k/securebrand-microservices/internal/relevance"
)

// Intake takes the candidates other collectors aim at Facebook into the
// mentions flow, as POST /v1/discovery/candidates does: the same checks,
// lists and priority, the collector's name as the source.
type Intake struct {
	DB *pgxpool.Pool
	// HMACKey (privacy.author_hmac_key) names erased people.
	HMACKey []byte
	// Weight is the priority a new candidate starts with
	// (mentions.candidate_weight).
	Weight float64
}

// Handle takes one record. Only a database error is returned (the
// consumer retries it); a record that holds no Facebook account is counted
// and skipped.
func (in *Intake) Handle(ctx context.Context, r *kgo.Record) error {
	var c discoveryv1.Candidate
	if err := proto.Unmarshal(r.Value, &c); err != nil {
		metrics.CandidatesIn.WithLabelValues("invalid").Inc()
		return nil
	}
	res, err := in.Take(ctx, &c)
	if err != nil {
		return err
	}
	metrics.CandidatesIn.WithLabelValues(res).Inc()
	return nil
}

// Take puts one candidate through the flow and says what became of it:
// new, counted (one more sighting of an account in the list), ignored
// (erased), invalid or skipped (for another platform, or a decision rather
// than a proposal, fbs's own outcomes included).
func (in *Intake) Take(ctx context.Context, c *discoveryv1.Candidate) (string, error) {
	if c.GetTargetPlatform() != contract.Platform || c.GetFoundBy() == collector {
		return "skipped", nil
	}
	if o := c.GetOutcome(); o != discoveryv1.Outcome_OUTCOME_UNSPECIFIED && o != discoveryv1.Outcome_OUTCOME_PENDING {
		return "skipped", nil
	}
	ref := facebookRef(c.GetAccount())
	if ref == "" {
		return "invalid", nil
	}
	erased, err := mentions.Erased(ctx, in.DB, in.HMACKey, ref)
	if err != nil {
		return "", err
	}
	if erased {
		return "ignored", nil
	}
	src, ok := mentions.CleanSource(c.GetFoundBy())
	if !ok {
		src = "contract"
	}
	cand := mentions.Candidate{Ref: ref, Source: src, Boost: in.Weight}
	if s := c.GetSource(); s != discoveryv1.Source_SOURCE_UNSPECIFIED {
		cand.Found = s.String()
	}
	for _, e := range c.GetEvidence() {
		if cand.EvidenceURL == "" && webURL(e.GetUrl()) {
			cand.EvidenceURL = e.GetUrl()
		}
		if k := strings.TrimSpace(e.GetKeyword()); cand.Keyword == "" && k != "" && utf8.RuneCountInString(k) <= 200 {
			cand.Keyword = k
		}
	}
	_, created, err := mentions.AddCandidate(ctx, in.DB, cand)
	if err != nil {
		return "", err
	}
	if created {
		return "new", nil
	}
	return "counted", nil
}

// collector is fbs's name in the contract's registry.
const collector = "fbs"

// facebookRef is the mentions flow's reference (id:<n> or v:<vanity>) for a
// candidate's account: its numeric ID, else its link or handle.
func facebookRef(a *contentv1.AccountRef) string {
	if a == nil || (a.GetPlatform() != "" && a.GetPlatform() != contract.Platform) {
		return ""
	}
	native := a.GetNativeId()
	if native == "" {
		native = strings.TrimPrefix(a.GetId(), "fb:account:")
	}
	if _, err := strconv.ParseInt(native, 10, 64); err == nil {
		if ref := mentions.NormalizeRef("id:" + native); ref != "" {
			return ref
		}
	}
	for _, s := range []string{a.GetUrl(), a.GetHandle()} {
		if ref := mentions.NormalizeRef(s); ref != "" {
			return ref
		}
	}
	return ""
}

// webURL: an http(s) link of at most 2048 characters (POST
// /v1/discovery/candidates' rule for evidence_url).
func webURL(s string) bool {
	u, err := url.Parse(s)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Host != "" && len(s) <= 2048
}

// Outcomes sends fbs's decision on every account in the mentions flow as a
// candidate with target fb: the hand-back for the accounts other collectors
// proposed, and the accounts fbs found itself (tags, mentions, co-authors,
// shares, commenters), so the platform sees every account found and what
// became of it. checked_accounts.decided_at says what changed since
// outcome_sent_at; a send that fails is sent again on the next tick.
type Outcomes struct {
	DB  *pgxpool.Pool
	Pub *contract.Publisher
	// Batch is the most decisions one send takes (default 500).
	Batch int
}

// Work sends one batch, and reports whether a full one went (more wait).
func (o *Outcomes) Work(ctx context.Context) (bool, error) {
	n := o.Batch
	if n <= 0 {
		n = 500
	}
	rows, err := o.DB.Query(ctx, `
		SELECT a.account_ref, coalesce(a.account_id, 0), a.kind, a.source, a.status, coalesce(a.reason, ''), a.vias,
		       a.mentions, a.pages, a.added_at IS NOT NULL, coalesce(a.first_post_id, 0), coalesce(a.first_comment_id, 0),
		       coalesce(a.keyword, ''), coalesce(a.evidence_url, ''), coalesce(a.found_source, ''), a.first_seen_at,
		       a.decided_at, coalesce(p.name, ''), p.verified, coalesce(p.profile_pic_url, ''), p.relevance_score,
		       p.relevance_rules
		FROM checked_accounts a LEFT JOIN pages p ON p.page_id = a.account_id
		WHERE a.decided_at IS NOT NULL AND (a.outcome_sent_at IS NULL OR a.outcome_sent_at < a.decided_at)
		ORDER BY a.decided_at LIMIT $1`, n)
	if err != nil {
		return false, err
	}
	var ds []Decision
	for rows.Next() {
		var d Decision
		if err := rows.Scan(&d.Ref, &d.ID, &d.Kind, &d.Source, &d.Status, &d.Reason, &d.Vias, &d.Mentions, &d.Pages, &d.Added,
			&d.FirstPost, &d.FirstComment, &d.Keyword, &d.EvidenceURL, &d.Found, &d.FirstSeen, &d.DecidedAt, &d.Name,
			&d.Verified, &d.Picture, &d.RelevanceScore, &d.RelevanceRules); err != nil {
			rows.Close()
			return false, err
		}
		ds = append(ds, d)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(ds) == 0 {
		return false, err
	}
	evs := make([]contract.Event, len(ds))
	refs := make([]string, len(ds))
	ats := make([]time.Time, len(ds))
	for i, d := range ds {
		evs[i] = Outcome(d, o.Pub.Meta)
		refs[i], ats[i] = d.Ref, d.DecidedAt
	}
	// contract_state isn't used: decided_at is the record of what changed.
	if res := o.Pub.PublishAll(ctx, evs); res.Failed > 0 {
		return false, fmt.Errorf("handoff: %d outcomes not delivered", res.Failed)
	}
	// An outcome the conformance check refused stays refused: it is marked
	// sent too, not retried for ever (it is logged and counted).
	_, err = o.DB.Exec(ctx, `UPDATE checked_accounts a SET outcome_sent_at = u.at
		FROM unnest($1::text[], $2::timestamptz[]) AS u(ref, at) WHERE a.account_ref = u.ref`, refs, ats)
	return len(ds) == n, err
}

// Decision is an account in the mentions flow as fbs decided on it.
type Decision struct {
	Ref, Kind, Source, Status, Reason string
	ID                                int64
	Vias                              []string
	Mentions                          int64
	Pages                             int32
	Added                             bool
	FirstPost, FirstComment           int64
	Keyword, EvidenceURL, Found       string
	FirstSeen, DecidedAt              time.Time
	// What fbs read of it, when it read its page.
	Name     string
	Verified *bool
	Picture  string
	// The Iraq relevance of its page (pages.relevance_*), once read.
	RelevanceScore *float32
	RelevanceRules []string
}

// viaSources map how fbs's own data named an account to the contract's
// Source, strongest first: the first of an account's vias in this order
// says how it was found.
var viaSources = []struct {
	via string
	src discoveryv1.Source
}{
	{mentions.ViaCoauthor, discoveryv1.Source_SOURCE_COAUTHOR},
	{mentions.ViaTag, discoveryv1.Source_SOURCE_TAG},
	{mentions.ViaShare, discoveryv1.Source_SOURCE_SHARE},
	{mentions.ViaLink, discoveryv1.Source_SOURCE_LINK_IN_CONTENT},
	{mentions.ViaAuthor, discoveryv1.Source_SOURCE_COMMENTER},
}

// Source is how an account was found: what the proposing collector said,
// else the strongest way fbs's own data named it. A candidate sent to POST
// /v1/discovery/candidates is a link another collector read in a profile
// (D-065).
func Source(d Decision) (discoveryv1.Source, string) {
	if s, ok := discoveryv1.Source_value[d.Found]; ok && s != 0 {
		return discoveryv1.Source(s), ""
	}
	if d.Source != mentions.SourceMention {
		return discoveryv1.Source_SOURCE_PROFILE_LINK, ""
	}
	for _, v := range viaSources {
		for _, have := range d.Vias {
			if have == v.via {
				return v.src, v.via
			}
		}
	}
	return discoveryv1.Source_SOURCE_MENTION, ""
}

// Result maps an account's status to the candidate's outcome and scope.
// A public account the add cap holds back (tests, a canary) is still
// pending.
func Result(d Decision) (discoveryv1.Outcome, contentv1.CollectionScope, *bool) {
	no, yes := false, true
	switch d.Status {
	case mentions.StatusListed:
		if d.Added {
			return discoveryv1.Outcome_OUTCOME_ADDED, contentv1.CollectionScope_COLLECTION_SCOPE_FULL, &no
		}
		return discoveryv1.Outcome_OUTCOME_ALREADY_LISTED, contentv1.CollectionScope_COLLECTION_SCOPE_FULL, nil
	case mentions.StatusPublic:
		if d.Added {
			return discoveryv1.Outcome_OUTCOME_ADDED, contentv1.CollectionScope_COLLECTION_SCOPE_FULL, &no
		}
		return discoveryv1.Outcome_OUTCOME_PENDING, contentv1.CollectionScope_COLLECTION_SCOPE_UNSPECIFIED, &no
	case mentions.StatusPrivate:
		return discoveryv1.Outcome_OUTCOME_SECOND_LIST, contentv1.CollectionScope_COLLECTION_SCOPE_PROFILE_ONLY, &yes
	case mentions.StatusUnavailable:
		return discoveryv1.Outcome_OUTCOME_UNAVAILABLE, contentv1.CollectionScope_COLLECTION_SCOPE_UNSPECIFIED, nil
	}
	return discoveryv1.Outcome_OUTCOME_PENDING, contentv1.CollectionScope_COLLECTION_SCOPE_UNSPECIFIED, nil
}

// pageRelevance is the relevance the persister stored for the account's
// page: nil when it was never read, or nothing matched.
func pageRelevance(d Decision) *contentv1.Relevance {
	if d.RelevanceScore == nil || len(d.RelevanceRules) == 0 {
		return nil
	}
	s := float64(*d.RelevanceScore)
	rel := s >= relevance.Threshold
	return &contentv1.Relevance{Relevant: &rel, MatchedRules: d.RelevanceRules, Score: &s}
}

// Outcome is the candidate that carries fbs's decision on an account, with
// everything fbs knows of it. Its ID names the decision, so a repeat send
// has the same event ID.
func Outcome(d Decision, m contract.Meta) contract.Event {
	acc := contract.FacebookRef(d.Ref, d.ID)
	acc.DisplayName, acc.Verified, acc.PictureUrl = d.Name, d.Verified, d.Picture
	if d.Kind == mentions.KindPage {
		acc.Type = contentv1.AccountType_ACCOUNT_TYPE_PAGE
	}
	foundBy, from := collector, contract.Platform
	if d.Source != mentions.SourceMention {
		foundBy, from = d.Source, contract.CollectorPlatform[d.Source]
	}
	src, via := Source(d)
	outcome, scope, private := Result(d)
	ev := &discoveryv1.Evidence{Keyword: d.Keyword, Url: d.EvidenceURL, Sightings: d.Mentions, DistinctSources: int64(d.Pages), Via: via}
	switch {
	case d.FirstComment > 0:
		ev.ContentId = contract.CommentID(d.FirstComment)
	case d.FirstPost > 0:
		ev.ContentId = contract.PostID(d.FirstPost)
	}
	c := &discoveryv1.Candidate{
		TargetPlatform: contract.Platform,
		Account:        acc,
		FoundAt:        timestamppb.New(d.FirstSeen),
		FoundBy:        foundBy,
		SourcePlatform: from,
		Source:         src,
		Evidence:       []*discoveryv1.Evidence{ev},
		IsPrivate:      private,
		Outcome:        outcome,
		OutcomeReason:  d.Reason,
		Scope:          scope,
		DecidedAt:      timestamppb.New(d.DecidedAt),
		Relevance:      pageRelevance(d),
		Provenance: &contentv1.Provenance{Collector: m.Collector, CollectorVersion: m.CollectorVersion,
			Acquisition: m.Acquisition},
	}
	account := acc.GetHandle()
	if account == "" {
		account = acc.GetNativeId()
	}
	return contract.CandidateEvent(c, contract.CandidateKey(contract.Platform, account),
		"outcome:"+d.Ref+"|"+strconv.FormatInt(d.DecidedAt.UnixMicro(), 10))
}
