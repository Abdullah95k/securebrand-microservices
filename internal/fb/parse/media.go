package parse

import (
	"net/url"
	"path"
	"strconv"

	"github.com/tidwall/gjson"

	fbv1 "github.com/abdullah95k/securebrand-microservices/gen/go/securebrand/fb/v1"
)

// Media typenames collected by the parsers.
var mediaTypenames = []string{"Photo", "Video", "Sticker", "GenericAttachmentMedia", "Gif"}

func isMedia(tn string) bool {
	for _, t := range mediaTypenames {
		if t == tn {
			return true
		}
	}
	return false
}

// Owner identifies who a media item belongs to.
type Owner struct {
	Type      string // post | comment | page
	ID        int64
	PostID    int64
	PageID    int64
	CommentID int64
	Comment   bool // comment attachment kinds
	Reel      bool
}

// mediaItem is one photo, video or other media, in each copy an answer has of
// it.
type mediaItem struct {
	typename string
	copies   []gjson.Result
}

// ownMedia returns the media nodes that are owns, each once: Facebook names a
// post's photo or video by its id alone first (attachments[].media), gives it
// with its addresses under attachments[].styles.attachment.media, and repeats
// both in the story's nested copies.
func ownMedia(all []*Node, owns func(*Node) bool) []*mediaItem {
	var out []*mediaItem
	byID := map[string]*mediaItem{}
	for _, x := range all {
		if !isMedia(x.Typename) || !owns(x) {
			continue
		}
		id := x.V.Get("id").String()
		it := byID[x.Typename+id]
		if it == nil {
			it = &mediaItem{typename: x.Typename}
			out = append(out, it)
			if id != "" {
				byID[x.Typename+id] = it
			}
		}
		it.copies = append(it.copies, x.All()...)
	}
	return out
}

// files converts a media into one Media per downloadable variant (original
// photo; sd/hd/thumbnail for video), each from the first copy that has its
// address, a photo from the one where it is largest. None of them may.
func (it *mediaItem) files(o Owner) []*fbv1.Media {
	if it.typename == "Video" && !o.Comment {
		probeCaptions(it.copies...)
	}
	var out []*fbv1.Media
	at := map[string]int{}
	for _, c := range it.copies {
		for _, m := range mediaVariants(c, it.typename, o) {
			if i, ok := at[m.Variant]; !ok {
				at[m.Variant] = len(out)
				out = append(out, m)
			} else if it.typename == "Photo" && m.Width > out[i].Width {
				out[i] = m
			}
		}
		if len(out) > 0 && (it.typename == "GenericAttachmentMedia" || it.typename == "Gif") {
			break // moving or still: one file, not both
		}
	}
	if alt := firstOf(it.copies, altKeys...).String(); alt != "" {
		for _, m := range out {
			m.AltText = alt
		}
	}
	return out
}

var altKeys = []string{"accessibility_caption", "alt_text", "accessibility_label"}

// delivery is where Facebook's newer player finds a video's addresses. The
// older fields, videoDeliveryLegacyFields among them, go first while an
// answer has them.
const delivery = "videoDeliveryResponseFragment.videoDeliveryResponseResult."

// mediaVariants is files for one copy of a media node.
func mediaVariants(n gjson.Result, typename string, o Owner) []*fbv1.Media {
	fbID := n.Get("id").String()
	mk := func(variant, url string, kind fbv1.MediaKind, w, h int64) *fbv1.Media {
		if url == "" {
			return nil
		}
		id := fbID
		if id == "" {
			id = url
		}
		m := &fbv1.Media{
			MediaId: MediaID(id, variant), FbMediaId: id, Kind: kind, Variant: variant,
			OwnerType: o.Type, OwnerId: o.ID, PostId: o.PostID, PageId: o.PageID,
			SourceUrl: url, SourceExpiresAt: URLExpiry(url), Width: int32(w), Height: int32(h),
		}
		if o.CommentID != 0 {
			cid := o.CommentID
			m.CommentId = &cid
		}
		return m
	}
	var out []*fbv1.Media
	add := func(m *fbv1.Media) {
		if m != nil {
			out = append(out, m)
		}
	}
	switch typename {
	case "Photo":
		img := First(n, "photo_image", "image", "viewer_image", "large_share_image", "preview_image", "blurred_image")
		kind := fbv1.MediaKind_MEDIA_KIND_PHOTO
		if o.Comment {
			kind = fbv1.MediaKind_MEDIA_KIND_COMMENT_PHOTO
		}
		add(mk("original", img.Get("uri").String(), kind, img.Get("width").Int(), img.Get("height").Int()))
	case "Video":
		kind := fbv1.MediaKind_MEDIA_KIND_VIDEO
		if o.Reel || n.Get("is_reel").Bool() {
			kind = fbv1.MediaKind_MEDIA_KIND_REEL
		}
		if o.Comment {
			kind = fbv1.MediaKind_MEDIA_KIND_COMMENT_VIDEO
		}
		w, h := First(n, "width", "original_width").Int(), First(n, "height", "original_height").Int()
		durMS := First(n, "playable_duration_in_ms").Int()
		if durMS == 0 {
			durMS = int64(First(n, "length_in_second", "playable_duration").Float() * 1000)
		}
		dash := First(n, "dash_manifest_url", "dash_manifest_urls.0.manifest_url", delivery+"dash_manifest_urls.0.manifest_url").String()
		thumb := First(n, "preferred_thumbnail.image.uri", "thumbnailImage.uri", "thumbnail_image.uri", "image.uri").String()
		for _, v := range []struct {
			variant string
			url     string
		}{
			{"sd", First(n, "browser_native_sd_url", "playable_url", "videoDeliveryLegacyFields.browser_native_sd_url",
				delivery+`progressive_urls.#(metadata.quality=="SD").progressive_url`).String()},
			{"hd", First(n, "browser_native_hd_url", "playable_url_quality_hd", "videoDeliveryLegacyFields.browser_native_hd_url",
				delivery+`progressive_urls.#(metadata.quality=="HD").progressive_url`).String()},
		} {
			if m := mk(v.variant, v.url, kind, w, h); m != nil {
				m.DurationMs = durMS
				m.DashManifestUrl = dash
				m.ThumbnailUrl = thumb
				m.Mime = "video/mp4"
				add(m)
			}
		}
		add(mk("thumbnail", thumb, fbv1.MediaKind_MEDIA_KIND_THUMBNAIL, 0, 0))
	case "Sticker":
		img := First(n, "image", "sticker_image", "preview_image")
		add(mk("original", img.Get("uri").String(), fbv1.MediaKind_MEDIA_KIND_STICKER, img.Get("width").Int(), img.Get("height").Int()))
	case "GenericAttachmentMedia", "Gif":
		if anim := First(n, "animated_image", "animated_gif"); anim.Exists() {
			add(mk("original", anim.Get("uri").String(), fbv1.MediaKind_MEDIA_KIND_COMMENT_GIF, anim.Get("width").Int(), anim.Get("height").Int()))
			break
		}
		img := First(n, "image", "large_share_image")
		kind := fbv1.MediaKind_MEDIA_KIND_THUMBNAIL
		if o.Comment {
			kind = fbv1.MediaKind_MEDIA_KIND_COMMENT_PHOTO
		}
		add(mk("link_preview", img.Get("uri").String(), kind, img.Get("width").Int(), img.Get("height").Int()))
	}
	return out
}

// PageImages returns a page's profile picture and cover photo as media
// (D-061, the owner, 13 Nov: monitored pages' pictures go to analysis).
// Their IDs follow the picture's own file in its link, not the link's
// signed query, so the same picture read again is the same media (and is
// not downloaded again), and a changed picture is new media.
func PageImages(p *fbv1.Page) []*fbv1.Media {
	var out []*fbv1.Media
	add := func(img *fbv1.ImageRef, kind fbv1.MediaKind, variant string) {
		if img == nil || img.Url == "" {
			return
		}
		id := imageFileID(img.Url)
		if id == "" {
			return
		}
		out = append(out, &fbv1.Media{MediaId: MediaID(id, variant), FbMediaId: id, Kind: kind, Variant: variant,
			OwnerType: "page", OwnerId: p.PageId, PageId: p.PageId, SourceUrl: img.Url,
			SourceExpiresAt: URLExpiry(img.Url), Width: img.Width, Height: img.Height})
	}
	add(p.GetProfilePicture(), fbv1.MediaKind_MEDIA_KIND_PROFILE_PIC, "profile")
	add(p.GetCoverPhoto(), fbv1.MediaKind_MEDIA_KIND_COVER, "cover")
	return out
}

// AuthorPicture returns a commenter's or reply author's profile picture as
// media (D-097, the owner, 20 Dec), from the link the comment already
// carries: owned by the author's account (owner "account", and page_id the
// account, as a page's own picture has), its ID following the picture's
// file, so an unchanged picture is the same media and is downloaded once,
// and a changed one is new media. nil without a numeric id or a picture.
func AuthorPicture(a *fbv1.Author) *fbv1.Media {
	if a == nil || a.AvatarUrl == "" {
		return nil
	}
	id, err := strconv.ParseInt(a.Id, 10, 64)
	if err != nil || id <= 0 {
		return nil
	}
	fid := imageFileID(a.AvatarUrl)
	if fid == "" {
		return nil
	}
	return &fbv1.Media{MediaId: MediaID(fid, "profile"), FbMediaId: fid, Kind: fbv1.MediaKind_MEDIA_KIND_PROFILE_PIC,
		Variant: "profile", OwnerType: OwnerAccount, OwnerId: id, PageId: id, SourceUrl: a.AvatarUrl,
		SourceExpiresAt: URLExpiry(a.AvatarUrl), AuthorKey: a.AuthorKey}
}

// OwnerAccount is the owner type of an account's own picture that isn't a
// monitored page's (a commenter's).
const OwnerAccount = "account"

// imageFileID is the media ID of a picture by its file (ImageFile).
func imageFileID(raw string) string {
	f := ImageFile(raw)
	if f == "" {
		return ""
	}
	return "image:" + f
}

// ImageFile is the file name of a picture's link, without its query: the
// part of an fbcdn link that changes only when the picture does.
func ImageFile(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	base := path.Base(u.Path)
	if base == "" || base == "." || base == "/" {
		return ""
	}
	return base
}
