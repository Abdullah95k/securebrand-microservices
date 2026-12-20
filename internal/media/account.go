package media

import (
	"strconv"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
	"github.com/abdullah95k/securebrand-microservices/internal/gdpr"
)

// readyAccount is the account a MediaReady names (account_id), in the
// unified contract's form: for a profile picture or cover, the account it
// shows; for the media of a post or comment, the post's page account. An
// erased account is named by its replacement ID (D-098), never by its
// stand-in number; sup must hold the stand-in's entry. "" when unknown.
func readyAccount(kind fbv1.MediaKind, ownerID, pageID int64, sup *gdpr.Suppression) string {
	id := pageID
	if gdpr.ProfileImage(kind) && ownerID != 0 {
		id = ownerID
	}
	switch {
	case id > 0:
		return "fb:account:" + strconv.FormatInt(id, 10)
	case id < 0:
		return sup.Synthetic(id)
	}
	return ""
}
