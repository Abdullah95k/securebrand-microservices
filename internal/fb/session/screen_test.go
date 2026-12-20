package session

import (
	"fmt"
	"slices"
	"testing"

	"github.com/abdullah95k/securebrand-microservices/configs"
	"github.com/abdullah95k/securebrand-microservices/internal/fb/proxy"
)

// Every fingerprint has the screens of its system: Windows identities spread
// over the display scalings, Macs are Retina. An identity keeps its screen
// for good (the same id gives the same ratio, as after a restore).
func TestIdentitiesKeepARealScreen(t *testing.T) {
	b, _ := configs.FS.ReadFile("fingerprints.yaml")
	fps, err := LoadFingerprints(b)
	if err != nil {
		t.Fatal(err)
	}
	for name, fp := range fps {
		if len(fp.DevicePixelRatios) == 0 {
			t.Fatalf("%s lists no screens", name)
		}
		seen := map[float64]bool{}
		for i := range 200 {
			id := fmt.Sprintf("id-%d", i)
			a := newIdentity(id, proxy.Endpoint{}, fp, nil, nil, 1, 1, 0)
			if !slices.Contains(fp.DevicePixelRatios, a.DPR()) {
				t.Fatalf("%s: %v is not one of its screens", name, a.DPR())
			}
			if again := newIdentity(id, proxy.Endpoint{}, fp, nil, nil, 1, 1, 0); again.DPR() != a.DPR() {
				t.Fatalf("%s: identity %s changed screen: %v then %v", name, id, a.DPR(), again.DPR())
			}
			seen[a.DPR()] = true
		}
		if len(seen) != len(fp.DevicePixelRatios) {
			t.Fatalf("%s: 200 identities used %d of its %d screens", name, len(seen), len(fp.DevicePixelRatios))
		}
	}
	if r := fps["chrome_133"].DevicePixelRatios; !slices.Equal(r, []float64{2}) {
		t.Fatalf("macOS screens %v, want Retina only", r)
	}
	if d := newIdentity("x", proxy.Endpoint{}, Fingerprint{}, nil, nil, 1, 1, 0).DPR(); d != 0 {
		t.Fatalf("a fingerprint without screens gave %v, want 0 (the configured dpr)", d)
	}
	if _, err := LoadFingerprints([]byte("profiles:\n  x:\n    device_pixel_ratios: [0.5]\n")); err == nil {
		t.Fatal("a 0.5 screen was accepted")
	}
}
