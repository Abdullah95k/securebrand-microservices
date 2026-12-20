package gdpr

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"github.com/abdullah95k/securebrand-contracts/conformance"
	lifecyclev1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/lifecycle/v1"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"github.com/abdullah95k/securebrand-microservices/internal/platform/metrics"
)

// TopicLifecycleErasure is where the client portal sends people's accepted
// requests (D-098): compacted, keyed by the subject, kept for good.
const TopicLifecycleErasure = "lifecycle.erasure.v1"

// Lifecycle takes the platform's erasure requests and queues the Facebook
// accounts' for the Eraser; the rest it counts and leaves (other
// platforms' accounts, people known only by face). In record mode it only
// counts. A request seen again (a replay, or the topic read from the start)
// changes nothing. Nothing about a subject is logged: the contract's
// checks quote the subject's ID, so their errors are counted, never shown.
type Lifecycle struct {
	DB         *pgxpool.Pool
	HMACKey    []byte
	Mode       string
	Production bool
}

// Handle takes one record: an error means it wasn't stored and the
// consumer retries it.
func (l *Lifecycle) Handle(ctx context.Context, r *kgo.Record) error {
	outcome, err := l.take(ctx, r.Value)
	if err != nil {
		return err
	}
	metrics.ErasureRecords.WithLabelValues(outcome).Inc()
	return nil
}

func (l *Lifecycle) take(ctx context.Context, value []byte) (string, error) {
	var m lifecyclev1.Erasure
	if value == nil || proto.Unmarshal(value, &m) != nil {
		return "invalid", nil
	}
	if conformance.Erasure(&m, conformance.Options{Production: l.Production}) != nil {
		return "invalid", nil
	}
	if m.GetSubjectType() != lifecyclev1.SubjectType_SUBJECT_TYPE_ACCOUNT {
		return "person", nil // a person has no platform
	}
	if m.GetPlatform() != "fb" {
		return "other_platform", nil
	}
	if l.Mode != ModeApply {
		return "recorded", nil
	}
	if len(l.HMACKey) == 0 {
		return "", errors.New("gdpr: privacy.author_hmac_key is not set; erasure requests can't be queued")
	}
	native := strings.TrimPrefix(m.GetSubjectId(), "fb:account:")
	in := map[string]string{"request_id": m.GetRequestId()}
	var key []byte
	if _, err := strconv.ParseInt(native, 10, 64); err == nil {
		in["author_id"], key = native, AuthorKey(l.HMACKey, native)
	} else {
		ref := "v:" + strings.ToLower(native) // known by a handle
		in["account_ref"], key = ref, RefKey(l.HMACKey, ref)
	}
	b, _ := json.Marshal(in)
	id, _ := uuid.NewV7()
	tag, err := l.DB.Exec(ctx, `INSERT INTO erasure_requests (id, subject_type, source, author_key, input, status, created_at,
		request_ref, replacement_id) VALUES ($1, 'account', 'lifecycle', $2, $3, 'pending', now(), $4, $5)
		ON CONFLICT (author_key) WHERE source = 'lifecycle' DO NOTHING`,
		id, key, b, m.GetOwnerOrderRef(), m.GetReplacementId())
	if err != nil {
		return "", err
	}
	if tag.RowsAffected() == 0 {
		return "replay", nil
	}
	return "queued", nil
}
