package contract

import (
	"context"
	"errors"
	"fmt"
	"time"

	contracts "github.com/abdullah95k/securebrand-contracts"
	"github.com/abdullah95k/securebrand-contracts/conformance"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// TopicErasureOutcomes carries fbs's answer to each of the platform's
// erasure requests, keyed "<request_id>:fbs" (registry/topics.yaml). The
// platform creates it.
const TopicErasureOutcomes = "lifecycle.erasure_outcomes.v1"

// ErasureOutcomes answers the platform's erasure requests (D-098, contracts
// v1.18.0), so that the portal can tell a person their data is gone. An
// answer goes out only in apply mode, and only once the request is over:
//
//   - done, or nothing held: after its second pass (which ends once all it
//     publishes again is delivered) and, where raw files are kept, after a
//     sweep that started later went through them;
//   - refused: at once.
//
// A request that failed on errors after every try gets none: no answer
// means "not yet". An answer that can't be delivered is tried again, and
// the request counts as unanswered until it is. No answer, and no log, says
// whom a request names. An answer carries the person's further IDs that fbs
// found and the request did not name (D-127): the platform sends the request
// again with them, and that is answered anew.
type ErasureOutcomes struct {
	Pub  *Publisher
	Mode string
	// Raw: raw files are kept (s3.raw_bucket), so a request is done only
	// once the sweep cleaned them (erasure_requests.raw_done_at).
	Raw bool
}

// Work sends the answers that are due, and reports whether it sent any.
func (o *ErasureOutcomes) Work(ctx context.Context) (bool, error) {
	if o.Mode != gdpr.ModeApply {
		return false, nil
	}
	sent, err := o.answer(ctx)
	var n int64
	if e := o.Pub.DB.QueryRow(ctx, `SELECT count(*) FROM erasure_requests
		WHERE source = 'lifecycle' AND request_id <> '' AND outcome_sent_at IS NULL`).Scan(&n); e == nil {
		metrics.ErasureUnanswered.Set(float64(n))
	}
	return sent > 0, err
}

func (o *ErasureOutcomes) answer(ctx context.Context) (int, error) {
	type answer struct {
		id              uuid.UUID
		request         string
		status, refusal string
		held            bool
		found           []string
		record          []byte
		finished        time.Time
	}
	// Sweeps clean the raw files of every erased account at once: when one
	// that ran since the request came changed any, "nothing held" can't be
	// told for this one. A reference stands for one subject; should two share
	// one, the answer waits for both.
	rows, err := o.Pub.DB.Query(ctx, `
		WITH r AS (
			SELECT *, coalesce(refusal IS NOT NULL OR status = 'done' AND (NOT $1 OR raw_done_at IS NOT NULL), false) AS over
			FROM erasure_requests WHERE source = 'lifecycle' AND request_id <> '')
		SELECT id, request_id, status, coalesce(refusal, ''),
			held OR $1 AND EXISTS (SELECT FROM raw_erasure_sweeps s WHERE coalesce(s.finished_at >= r.created_at, true)
				AND s.lines_rewritten + s.lines_dropped > 0),
			ARRAY(SELECT jsonb_array_elements_text(input->'found')), record_hash,
			CASE WHEN $1 THEN greatest(completed_at, raw_done_at) ELSE completed_at END AS finished
		FROM r WHERE over AND outcome_sent_at IS NULL
			AND NOT EXISTS (SELECT FROM r x WHERE x.request_id = r.request_id AND NOT x.over)
		ORDER BY finished LIMIT 100`, o.Raw)
	if err != nil {
		return 0, err
	}
	due, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (a answer, err error) {
		return a, row.Scan(&a.id, &a.request, &a.status, &a.refusal, &a.held, &a.found, &a.record, &a.finished)
	})
	if err != nil {
		return 0, err
	}
	sent := 0
	var refused error
	for _, a := range due {
		m := gdpr.Outcome(a.request, a.refusal, a.held || len(a.found) > 0, a.found, a.finished)
		if conformance.ErasureOutcome(m, conformance.Options{Production: o.Pub.Production}) != nil {
			// Checked when the request came in; what the check says may quote it.
			refused = errors.New("contract: an answer to an erasure request fails the contract's checks; not sent")
			continue
		}
		v, err := proto.Marshal(m)
		if err != nil {
			return sent, err
		}
		if err := o.Pub.Producer.ProduceSync(ctx, &kgo.Record{Topic: o.Pub.Producer.Topic(TopicErasureOutcomes),
			Key: []byte(a.request + ":" + m.Service), Value: v, Headers: []kgo.RecordHeader{
				{Key: HeaderType, Value: []byte(proto.MessageName(m))},
				{Key: HeaderContract, Value: []byte(contracts.Version)},
				{Key: kafka.HeaderContentType, Value: []byte(kafka.ContentTypeProto)},
			}}); err != nil {
			return sent, fmt.Errorf("contract: an answer to an erasure request was not delivered: %w", err)
		}
		// Not one that was queued again meanwhile.
		if _, err := o.Pub.DB.Exec(ctx, `UPDATE erasure_requests SET outcome_sent_at = now()
			WHERE id = $1 AND status = $2 AND record_hash IS NOT DISTINCT FROM $3`, a.id, a.status, a.record); err != nil {
			return sent, err
		}
		sent++
		result := a.refusal
		switch {
		case result != "":
		case a.held:
			result = "done"
		default:
			result = "nothing_held"
		}
		metrics.ErasureOutcomes.WithLabelValues(result).Inc()
	}
	return sent, refused
}
