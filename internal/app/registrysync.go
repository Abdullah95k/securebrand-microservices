package app

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/abdullah95k/securebrand-microservices/configs"
	"github.com/abdullah95k/securebrand-microservices/internal/config"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/browser"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/detect"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/docids"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/registry"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/session"
	"github.com/abdullah95k/securebrand-microservices/internal/media"
	"github.com/abdullah95k/securebrand-microservices/internal/registrysync"
)

// NewRegistrySync builds the registry sync: its own small identity pool
// on the configured tier (by default the first tier routed for the
// "registry_sync" class), and the registry for the client parameters.
// Callers run reg.Reload before each sync, or reg.Run alongside.
// rdb, when set, shares the exits' page-load pacing with the crawlers
// (fb.proxy.page_loads.shared); nil paces registry-sync's page loads alone.
func NewRegistrySync(ctx context.Context, cfg *config.Config, db *pgxpool.Pool, rdb *redis.Client, doers session.DoerFactory) (*registrysync.Sync, *registry.DB, error) {
	seedBytes, err := configs.FS.ReadFile(cfg.FB.RegistrySeed)
	if err != nil {
		return nil, nil, fmt.Errorf("registry seed: %w", err)
	}
	seed, err := registry.ParseSeed(seedBytes)
	if err != nil {
		return nil, nil, err
	}
	reg, err := registry.NewDB(ctx, db, seed)
	if err != nil {
		return nil, nil, err
	}
	fpBytes, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, err := session.LoadFingerprints(fpBytes)
	if err != nil {
		return nil, nil, err
	}
	proxies, err := proxy.New(cfg.FB.Proxy)
	if err != nil {
		return nil, nil, err
	}
	if cfg.FB.Proxy.PageLoads.Shared && rdb != nil {
		proxies.SharePageGate(rdb, cfg.Kafka.TopicPrefix)
	}
	// Its canary page loads go ahead of the crawlers' (ClaimPageLoad).
	proxies.SetPageLoadHolder("registry-sync")
	rc := cfg.RegistrySync
	if rc.Tier == "" {
		rc.Tier = proxies.TiersFor("registry_sync")[0]
	}
	var sessions session.Store
	if rdb != nil && cfg.Crawler.ResumeByNeed {
		sessions = &session.RedisStore{R: rdb, NS: cfg.Kafka.TopicPrefix} // for HandOver; it takes none
	}
	pool, err := session.NewPool(session.PoolConfig{
		BaseURL: cfg.FB.BaseURL, Profile: cfg.FB.FingerprintProfile, Timeout: cfg.FB.RequestTimeout,
		IdentityRPS: cfg.FB.IdentityRPS, IdentityBurst: cfg.FB.IdentityBurst,
		MaxRequestsMin: cfg.FB.IdentityMaxRequestsMin, MaxRequestsMax: cfg.FB.IdentityMaxRequestsMax,
		MaxPerTier: len(rc.CanaryPages) + 2,
		Store:      sessions,
	}, proxies, fps, doers)
	if err != nil {
		return nil, nil, err
	}
	rules := detect.DefaultRules()
	s := &registrysync.Sync{
		DB: db, Cfg: rc, Pool: pool, Proxies: proxies, Rules: rules, Params: reg.ClientParams,
		Loader:         &session.Loader{Rules: rules, AcceptLanguage: cfg.FB.AcceptLanguage, Gate: proxies},
		AcceptLanguage: cfg.FB.AcceptLanguage, Locale: cfg.FB.Locale,
		Fetch: docids.HTTPFetcher(media.NewHTTPClient()),
	}
	if cfg.FB.Browser.Enabled {
		b, err := browser.NewBootstrapper(cfg.FB.Browser, cfg.FB.AcceptLanguage)
		if err != nil {
			return nil, nil, fmt.Errorf("fb.browser is enabled: %w", err)
		}
		s.Loader.Browser = b
		s.Render = b.Capture
	}
	return s, reg, nil
}
