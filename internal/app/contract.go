package app

import (
	"context"
	"strings"
	"time"

	contentv1 "github.com/abdullah95k/securebrand-contracts/gen/go/securebrand/content/v1"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/contract"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
	"github.com/abdullah95k/securebrand-microservices/internal/handoff"
	"github.com/abdullah95k/securebrand-microservices/internal/platform/kafka"
)

// ContractDeliveryTimeout bounds how long a contract event's send may take.
const ContractDeliveryTimeout = 30 * time.Second

// ContractPublisher publishes on the unified contract's topics through the
// cluster fbs uses (kafka.*), with contract.topic_prefix in place of fbs's
// own topic prefix: content.* are the platform's topics, not fbs's.
func ContractPublisher(cfg *config.Config, db *pgxpool.Pool, version string) (*contract.Publisher, error) {
	kc, err := KafkaClient(cfg, "-contract")
	if err != nil {
		return nil, err
	}
	kc.TopicPrefix = cfg.Contract.TopicPrefix
	// A send that can't be delivered fails within the timeout and is counted
	// (the backfill sends it later): the persister never waits on it for long.
	p, err := kafka.NewProducer(kc, kgo.RecordDeliveryTimeout(ContractDeliveryTimeout))
	if err != nil {
		return nil, err
	}
	return &contract.Publisher{DB: db, Producer: p, Production: cfg.Service.Env == "prod",
		Meta: contract.Meta{Collector: "fbs", CollectorVersion: version,
			Acquisition: contentv1.Acquisition_ACQUISITION_SCRAPED_LOGGED_OUT}}, nil
}

// CandidateGroup is the consumer group that reads discovery.candidate.v1.
const CandidateGroup = "fbs-candidates"

// CandidateConsumer reads discovery.candidate.v1 (the platform's topic, with
// contract.topic_prefix) from the start, so no candidate sent before fbs
// first ran is missed.
func CandidateConsumer(cfg *config.Config, in *handoff.Intake) (*kafka.Consumer, error) {
	kc, err := KafkaClient(cfg, "-candidates")
	if err != nil {
		return nil, err
	}
	kc.TopicPrefix = cfg.Contract.TopicPrefix
	return kafka.NewConsumer(kafka.ConsumerConfig{ClientConfig: kc, Group: CandidateGroup, Topics: []string{contract.TopicCandidate},
		MaxInflight: 8, MaxInflightPerPartition: 1, CommitInterval: 5 * time.Second, DrainTimeout: 10 * time.Second}, in.Handle)
}

// Consumer groups that read analysis's keyword topics.
const (
	KeywordVariantsGroup    = "fbs-keyword-variants"
	DiscoveredKeywordsGroup = "fbs-discovered-keywords"
)

// Analysis's keyword topics (registry/topics.yaml).
const (
	TopicKeywordVariants    = "analysis.keyword_variants.v1"
	TopicDiscoveredKeywords = "analysis.discovered_keywords.v1"
)

// KeywordConsumer reads one of analysis's keyword topics (the platform's,
// with contract.topic_prefix) from the start: both are compacted, so
// reading from the start gives every keyword's latest record.
func KeywordConsumer(cfg *config.Config, group, topic string, handle func(context.Context, *kgo.Record) error) (*kafka.Consumer, error) {
	kc, err := KafkaClient(cfg, "-"+strings.TrimPrefix(group, "fbs-"))
	if err != nil {
		return nil, err
	}
	kc.TopicPrefix = cfg.Contract.TopicPrefix
	return kafka.NewConsumer(kafka.ConsumerConfig{ClientConfig: kc, Group: group, Topics: []string{topic},
		MaxInflight: 4, MaxInflightPerPartition: 1, CommitInterval: 5 * time.Second, DrainTimeout: 10 * time.Second}, handle)
}

// Consumer groups that read lifecycle.erasure.v1: fbs-erasure queues the
// requests (privacy.erasure_mode apply), fbs-erasure-record only counts
// them, so the switch to apply reads the topic from the start again and no
// request is missed.
const (
	ErasureGroup       = "fbs-erasure"
	ErasureRecordGroup = "fbs-erasure-record"
)

// AccountRequestsGroup reads registry.account_request.v1.
const AccountRequestsGroup = "fbs-account-requests"

// ErasureConsumer reads lifecycle.erasure.v1 (the platform's, with
// contract.topic_prefix) from the start: compacted and kept for good, it
// holds every request ever accepted.
func ErasureConsumer(cfg *config.Config, l *gdpr.Lifecycle) (*kafka.Consumer, error) {
	group := ErasureRecordGroup
	if cfg.Privacy.ErasureMode == gdpr.ModeApply {
		group = ErasureGroup
	}
	return KeywordConsumer(cfg, group, gdpr.TopicLifecycleErasure, l.Handle)
}
