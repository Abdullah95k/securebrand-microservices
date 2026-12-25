package gdpr

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/abdullah95k/securebrand-microservices/internal/fb/fbref"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// TopicLifecycleErasure is where the client portal sends people's accepted
// requests (D-098): compacted, keyed by the subject, kept for good.
const TopicLifecycleErasure = "lifecycle.erasure.v1"

// Why a request is refused (erasure_requests.refusal).
const (
	// RefusedInvalid: the record fails the contract's checks, or its subject
	// is no Facebook account ID.
	RefusedInvalid = "invalid"
	// RefusedTaken: its replacement ID already stands for another account.
	RefusedTaken = "replacement_taken"
)

// Lifecycle takes the platform's erasure requests and queues the Facebook
// accounts' for the Eraser; the rest it counts and leaves (other
// platforms' accounts, people known only by face). In record mode it only
// counts. Every request is answered once it is carried out or refused
// (contract.ErasureOutcomes): one that can't be is stored as refused, with
// its reference and nothing of its subject. A record seen again (a replay,
// or the topic read from the start) is not carried out twice: it is answered
// again, and one that failed is tried again. A request sent again (another
// record) is carried out and answered again (D-127). Nothing about a subject
// is logged: the contract's checks quote the subject's ID, so their errors
// are counted, never shown.
type Lifecycle struct {
	DB         *pgxpool.Pool
	HMACKey    []byte
	Mode       string
	Production bool
}

// Handle takes one record: an error means it wasn't stored and the
// consumer retries it.
func (l *Lifecycle) Handle(ctx context.Context, r *kgo.Record) error {
	outcome, err := l.takeAt(ctx, r.Value, r.Timestamp)
	if err != nil {
		return err
	}
	metrics.ErasureRecords.WithLabelValues(outcome).Inc()
	return nil
}

// takeAt takes a record's value, sent at the given time.
func (l *Lifecycle) takeAt(ctx context.Context, value []byte, at time.Time) (string, error) {
	var m lifecyclev1.Erasure
	if value == nil || proto.Unmarshal(value, &m) != nil {
		return "invalid", nil // it names no request to answer
	}
	valid := conformance.Erasure(&m, conformance.Options{Production: l.Production}) == nil
	if m.GetSubjectType() != lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT || m.GetPlatform() != "fb" {
		switch {
		case !valid:
			return "invalid", nil // not fbs's to answer
		case m.GetSubjectType() != lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT:
			return "person", nil // a person has no platform
		}
		return "other_platform", nil
	}
	native := strings.TrimPrefix(m.GetSubjectId(), "fb:account:")
	ref := accountRef(native)
	valid = valid && ref != ""
	if l.Mode != ModeApply {
		if !valid {
			return "invalid", nil
		}
		return "recorded", nil
	}
	natives, aliases := []string{native}, []string{}
	for _, id := range m.GetSubjectAliases() {
		id = strings.TrimPrefix(id, "fb:account:")
		natives = append(natives, id)
		alias := accountRef(id)
		if alias == "" {
			alias = "id:" + id // an ID of a kind fbs doesn't know: as written
		}
		aliases = append(aliases, alias)
	}
	sum := sha256.Sum256(value)
	q := lifecycleRequest{id: m.GetRequestId(), record: sum[:], at: at, input: []byte("{}")}
	if !answerable(q.id, natives, m.GetReplacementId()) {
		q.id = ""
	}
	if !valid {
		if q.id == "" {
			return "invalid", nil
		}
		q.refusal = RefusedInvalid
		_, err := l.store(ctx, q)
		return "invalid", err
	}
	if len(l.HMACKey) == 0 {
		return "", errors.New("gdpr: privacy.author_hmac_key is not set; erasure requests can't be queued")
	}
	if q.id == "" {
		slog.Error("an erasure request's own reference is missing or names an account; it is carried out, and can't be answered")
	}
	q.key, q.orderRef, q.replacement = RefKey(l.HMACKey, ref), m.GetOwnerOrderRef(), m.GetReplacementId()
	in := input{Aliases: aliases, Handle: m.GetSubjectHandleSha256()}
	if n, ok := strings.CutPrefix(ref, "id:"); ok {
		in.AuthorID = n
	} else {
		in.AccountRef = ref
	}
	var err error
	if q.input, err = json.Marshal(in); err != nil {
		return "", err
	}
	return l.store(ctx, q)
}

// accountRef is the reference of an account ID's native part: a number, a
// code as Facebook gives commenters, or a handle. "" for anything else.
func accountRef(native string) string {
	for _, f := range []func(string) string{fbref.ID, fbref.Code, fbref.Vanity} {
		if ref := f(native); ref != "" {
			return ref
		}
	}
	return ""
}

// answerable reports whether an answer may carry the request's reference:
// it never names what the request names (the subject, its further IDs, the
// replacement), so neither may what it repeats of the request.
func answerable(id string, natives []string, replacement string) bool {
	if conformance.ErasureOutcome(Outcome(id, RefusedInvalid, false, nil, time.Now()), conformance.Options{}) != nil {
		return false
	}
	_, random, _ := strings.Cut(replacement, ":account:erased:")
	for _, s := range append(natives, random) {
		// A shorter one is in many references by chance.
		if len(s) >= 5 && strings.Contains(strings.ToLower(id), strings.ToLower(s)) {
			return false
		}
	}
	return true
}

// Outcome is the answer to a request (lifecycle.erasure_outcomes.v1): the
// refusal, or else whether fbs held anything about the subject, and the IDs
// of the same person that it found and the request did not name (found).
func Outcome(requestID, refusal string, held bool, found []string, finished time.Time) *lifecyclev1.ErasureOutcome {
	o := &lifecyclev1.ErasureOutcome{EventId: requestID + ":fbs:" + strconv.FormatInt(finished.UnixMilli(), 10), RequestId: requestID,
		Service: "fbs", Platform: "fb", SubjectType: lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT, FinishedAt: timestamppb.New(finished)}
	switch {
	case refusal == RefusedTaken:
		o.Result, o.Reason = lifecyclev1.ErasureResult_ERASURE_RESULT_REFUSED, lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_REPLACEMENT_TAKEN
	case refusal != "":
		o.Result, o.Reason = lifecyclev1.ErasureResult_ERASURE_RESULT_REFUSED, lifecyclev1.ErasureRefusal_ERASURE_REFUSAL_INVALID
	case held:
		o.Result = lifecyclev1.ErasureResult_ERASURE_RESULT_DONE
	default:
		o.Result = lifecyclev1.ErasureResult_ERASURE_RESULT_NOTHING_HELD
	}
	if refusal == "" {
		for _, id := range found {
			o.SubjectAliases = append(o.SubjectAliases, "fb:account:"+id)
		}
	}
	return o
}

type lifecycleRequest struct {
	id                    string // the record's request_id
	key                   []byte // nil when refused
	input                 []byte // JSON
	orderRef, replacement string
	refusal               string // set for one refused at once
	record                []byte // the hash of the record
	at                    time.Time
}

// store queues a request, or keeps it as refused. One stored before is
// carried out again when another record of it arrives: the platform sends a
// request again with a new event ID, to name more IDs of the person or to
// have it done once more (D-127). The same record again (a replay), or an
// older one, changes nothing: a request that had failed is tried again,
// unless the account has a later one, and one that is done is answered again.
func (l *Lifecycle) store(ctx context.Context, q lifecycleRequest) (string, error) {
	id, _ := uuid.NewV7()
	status := "pending"
	if q.refusal != "" {
		status = "failed"
	}
	args := []any{q.id, q.key, q.input, status, q.orderRef, q.replacement, q.refusal, q.record, q.at}
	tag, err := l.DB.Exec(ctx, `INSERT INTO erasure_requests (id, subject_type, source, request_id, author_key, input, status, created_at,
			request_ref, replacement_id, refusal, completed_at, record_hash, record_at)
		VALUES ($10, 'account', 'lifecycle', $1, $2, $3, $4, now(), nullif($5, ''), nullif($6, ''), nullif($7, ''), CASE WHEN $7 <> '' THEN now() END, $8, $9)
		ON CONFLICT (request_id, coalesce(author_key, ''::bytea)) WHERE source = 'lifecycle' DO NOTHING`, append(args, id)...)
	if err != nil || tag.RowsAffected() > 0 {
		return "queued", err
	}
	const same = ` WHERE source = 'lifecycle' AND request_id = $1 AND coalesce(author_key, ''::bytea) = coalesce($2::bytea, ''::bytea)`
	// What earlier passes found stays in the input: their rows are gone.
	const newer = `(r.record_hash IS DISTINCT FROM $8 AND coalesce(r.record_at <= $9, true))`
	tag, err = l.DB.Exec(ctx, `UPDATE erasure_requests r SET input = input || $3::jsonb, status = $4, request_ref = nullif($5, ''),
			replacement_id = nullif($6, ''), refusal = nullif($7, ''), completed_at = CASE WHEN $7 <> '' THEN now() END,
			passes = 0, attempts = 0, next_attempt_at = NULL, error = NULL, outcome_sent_at = NULL, raw_done_at = NULL,
			created_at = CASE WHEN `+newer+` THEN now() ELSE created_at END, record_hash = $8, record_at = $9`+same+`
			AND (`+newer+` OR status = 'failed' AND record_hash = $8
				AND NOT EXISTS (SELECT FROM erasure_requests o WHERE o.source = 'lifecycle' AND o.author_key = r.author_key AND o.created_at > r.created_at))`,
		args...)
	if err != nil || tag.RowsAffected() > 0 {
		return "queued", err
	}
	_, err = l.DB.Exec(ctx, `UPDATE erasure_requests SET outcome_sent_at = NULL`+same+` AND status = 'done'`, q.id, q.key)
	return "replay", err
}
