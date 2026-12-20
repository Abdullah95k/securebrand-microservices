package session

import (
	"fmt"

	"gopkg.in/yaml.v3"
)

// Fingerprint is a consistent browser identity: the tls-client profile and
// the headers that must agree with it.
type Fingerprint struct {
	Profile         string `yaml:"-"`
	UserAgent       string `yaml:"user_agent"`
	SecChUa         string `yaml:"sec_ch_ua"`
	SecChUaMobile   string `yaml:"sec_ch_ua_mobile"`
	SecChUaPlatform string `yaml:"sec_ch_ua_platform"`
	// DevicePixelRatios are the screen pixel ratios of real devices that
	// run this browser (window.devicePixelRatio). Each identity keeps one
	// of them as its screen: it sets the dpr parameter and the scale
	// variable of its requests, as the browser on that screen would.
	DevicePixelRatios []float64 `yaml:"device_pixel_ratios"`
}

// LoadFingerprints parses configs/fingerprints.yaml.
func LoadFingerprints(b []byte) (map[string]Fingerprint, error) {
	var doc struct {
		Profiles map[string]Fingerprint `yaml:"profiles"`
	}
	if err := yaml.Unmarshal(b, &doc); err != nil {
		return nil, fmt.Errorf("session: fingerprints: %w", err)
	}
	for k, v := range doc.Profiles {
		for _, r := range v.DevicePixelRatios {
			if r < 1 || r > 4 {
				return nil, fmt.Errorf("session: fingerprints: %s: device pixel ratio %v is not a screen's", k, r)
			}
		}
		v.Profile = k
		doc.Profiles[k] = v
	}
	return doc.Profiles, nil
}
