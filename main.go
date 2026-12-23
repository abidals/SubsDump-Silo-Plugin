// SubsDump subtitle sync plugin for Silo.
//
// A scheduled task that walks the Silo catalog, finds media files missing a
// configured subtitle language, searches a SubsDump archive for a match, and
// uploads the subtitle as a Silo stored track (shared with every viewer,
// sync-corrected by Silo on playback). No subtitle files are written next to
// the media; the tracks live in Silo's database.
//
// Configuration (global, set in Admin > Integrations > Plugins > the plugin):
//
//	subsdump_base_url   SubsDump instance URL (internal entrance URL works)
//	silo_api_key        Silo API key (sa_...) for subtitle read/upload
//	languages           comma-separated names/codes, default english,arabic
//	max_uploads_per_run safety cap per run, default 20
package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"golang.org/x/text/encoding"
	"golang.org/x/text/encoding/charmap"
	"golang.org/x/text/transform"

	"google.golang.org/protobuf/types/known/structpb"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	sdkruntime "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/runtime"
)

//go:embed manifest.json
var manifestJSON []byte

var activeConfig atomic.Pointer[config]

type config struct {
	subsdumpBaseURL string
	siloAPIKey      string
	languages       []string
	maxUploads      int
}

// langNames canonicalizes codes/aliases so "en", "eng" and "english" compare
// equal on both the SubsDump side and the Silo stored-track side.
var langNames = map[string]string{
	"en": "english", "eng": "english",
	"ar": "arabic", "ara": "arabic",
	"fr": "french", "fra": "french",
	"es": "spanish", "spa": "spanish",
	"de": "german", "deu": "german",
	"it": "italian", "ita": "italian",
	"tr": "turkish", "tur": "turkish",
	"fa": "farsi", "fas": "farsi", "per": "farsi",
	"ur": "urdu", "urd": "urdu",
	"zh": "chinese", "zho": "chinese",
	"ja": "japanese", "jpn": "japanese",
	"ko": "korean", "kor": "korean",
	"ru": "russian", "rus": "russian",
	"pt": "portuguese", "por": "portuguese",
}

func normLang(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	if v, ok := langNames[s]; ok {
		return v
	}
	return s
}

// api is a throttled HTTP client: a minimum gap between requests keeps the
// Silo API rate limiter calm, and 429 answers are retried after the
// server-provided Retry-After delay.
type api struct {
	client    *http.Client
	apiKey    string
	minGap    time.Duration
	lastReqAt time.Time
}

func (a *api) request(ctx context.Context, method, endpoint, contentType string, body func() io.Reader) (*http.Response, error) {
	for attempt := 0; ; attempt++ {
		if gap := a.minGap - time.Since(a.lastReqAt); gap > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(gap):
			}
		}
		var rdr io.Reader
		if body != nil {
			rdr = body()
		}
		req, err := http.NewRequestWithContext(ctx, method, endpoint, rdr)
		if err != nil {
			return nil, err
		}
		if a.apiKey != "" {
			req.Header.Set("Authorization", "Bearer "+a.apiKey)
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		resp, err := a.client.Do(req)
		a.lastReqAt = time.Now()
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 6 {
			delay := retryAfter(resp)
			resp.Body.Close()
			debugf("api: 429 on %s %s; retrying in %s (attempt %d)", method, endpoint, delay, attempt+1)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(delay):
			}
			continue
		}
		return resp, nil
	}
}

func retryAfter(resp *http.Response) time.Duration {
	if v := resp.Header.Get("Retry-After"); v != "" {
		if secs, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && secs >= 0 {
			return time.Duration(secs) * time.Second
		}
	}
	return 3 * time.Second
}

type scheduledTaskServer struct {
	pluginv1.UnimplementedScheduledTaskServer
}

func (s *scheduledTaskServer) Run(ctx context.Context, _ *pluginv1.RunScheduledTaskRequest) (*pluginv1.RunScheduledTaskResponse, error) {
	debugf("Run: start")
	cfg := activeConfig.Load()
	if cfg == nil {
		debugf("Run: no active config")
		return nil, errors.New("plugin is not configured: set SubsDump base URL and Silo API key in the plugin settings")
	}
	debugf("Run: config loaded base=%s langs=%v max=%d", cfg.subsdumpBaseURL, cfg.languages, cfg.maxUploads)
	hostClient := sdkruntime.Host()
	if hostClient == nil {
		debugf("Run: host broker not bound")
		return nil, errors.New("host broker not bound yet; try running the task again")
	}
	host, err := hostClient.GetHostInfo(ctx)
	if err != nil {
		debugf("Run: GetHostInfo failed: %v", err)
		return nil, fmt.Errorf("host info: %w", err)
	}
	base := host.InternalBaseURL
	if base == "" {
		base = host.PublicBaseURL
	}
	if base == "" {
		return nil, errors.New("host exposed no base URL")
	}

	// The host cancels a task run after roughly ten seconds, so one run only
	// processes a slice of the library and the resume point is persisted;
	// later runs continue where the previous one stopped.
	start := time.Now()
	budget := 7500 * time.Millisecond
	outOfTime := func() bool { return time.Since(start) > budget }

	silo := &api{client: &http.Client{Timeout: 60 * time.Second}, apiKey: cfg.siloAPIKey, minGap: 250 * time.Millisecond}
	subs := &api{client: &http.Client{Timeout: 60 * time.Second}, minGap: 100 * time.Millisecond}
	stats := runStats{Languages: len(cfg.languages)}

	// One pass over every stored subtitle replaces a per-file query: the
	// per-file endpoint rate-limits quickly on a full library sweep.
	stored, err := storedSubtitleIndex(ctx, silo, base)
	if err != nil {
		debugf("Run: stored subtitle index failed: %v", err)
		return out(&stats, fmt.Errorf("read stored subtitles: %w", err))
	}
	debugf("Run: stored index files=%d elapsed=%s", len(stored), time.Since(start).Round(time.Millisecond))

	resume := loadState()
	if resume == nil {
		resume = &sweepState{}
	}
	pruneState(resume)
	if detectDeletions(resume, stored) > 0 {
		debugf("Run: deletion detection rejected %d track(s)", len(resume.Rejected))
	}
	if resume.MediaType != "" {
		debugf("Run: resuming type=%s cursor=%t item=%d", resume.MediaType, resume.Cursor != "", resume.ItemIndex)
	}
	st := resume // persistent bookkeeping across exit paths
	resumeType := st.MediaType

scan:
	for _, mediaType := range []string{"movie", "episode"} {
		if resumeType != "" && resumeType != mediaType {
			continue // this run continues the stored sweep position only
		}
		cursor := ""
		skipItem := 0
		if mediaType == resumeType {
			cursor, skipItem = st.Cursor, st.ItemIndex
		}
		for page := 0; ; page++ {
			items, next, err := listCatalog(ctx, silo, base, mediaType, cursor)
			if err != nil {
				debugf("Run: catalog list failed type=%s: %v", mediaType, err)
				st.MediaType, st.Cursor, st.ItemIndex = mediaType, cursor, 0
				saveState(st)
				return out(&stats, fmt.Errorf("list catalog (%s): %w", mediaType, err))
			}
			debugf("Run: catalog type=%s page=%d items=%d hasNext=%v", mediaType, page, len(items), next != "")
			for i := range items {
				if i < skipItem {
					continue
				}
				if outOfTime() || ctx.Err() != nil {
					st.MediaType, st.Cursor, st.ItemIndex = mediaType, cursor, i
					saveState(st)
					debugf("Run: slice complete, resuming next run type=%s item=%d", mediaType, i)
					return out(&stats, nil)
				}
				item := &items[i]
				searchTitle := item.Title
				if item.Type == "episode" && item.SeriesTitle != "" {
					searchTitle = item.SeriesTitle
				}
				for _, v := range item.Versions {
					if v.FileID == "" {
						continue
					}
					stats.Scanned++
					if err := syncFile(ctx, silo, subs, cfg, base, v, searchTitle, item.ImdbID, item.Year, stored, st, &stats); err != nil {
						stats.Errors++
						debugf("Run: sync %s failed: %v", v.FileID, err)
					}
					if stats.Uploaded >= cfg.maxUploads {
						st.MediaType, st.Cursor, st.ItemIndex = mediaType, cursor, i+1
						saveState(st)
						break scan
					}
				}
				skipItem = 0
			}
			cursor = next
			if cursor == "" {
				// This type is exhausted; if it was the resumed one, drop
				// the resume point so the following type proceeds this run.
				if mediaType == resumeType {
					st.MediaType, st.Cursor, st.ItemIndex = "", "", 0
				}
				break
			}
		}
	}
	// Both types finished: drop the resume point so the next run starts over.
	st.MediaType, st.Cursor, st.ItemIndex = "", "", 0
	saveState(st)
	debugf("Run: full sweep done scanned=%d uploaded=%d skipped=%d errors=%d elapsed=%s",
		stats.Scanned, stats.Uploaded, stats.Skipped, stats.Errors, time.Since(start).Round(time.Millisecond))
	return out(&stats, nil)
}

// sweepState is the persisted resume point of an interrupted library sweep,
// plus the bookkeeping the rejection memory needs: which tracks this plugin
// uploaded (so a deletion by the user is noticed) and which SubsDump ids the
// user rejected by deleting them (TTL-bounded).
type sweepState struct {
	MediaType string `json:"media_type"`
	Cursor    string `json:"cursor"`
	ItemIndex int    `json:"item_index"`

	Uploads  map[string][]uploadedTrack `json:"uploads,omitempty"`
	Rejected map[string]time.Time       `json:"rejected,omitempty"`
}

type uploadedTrack struct {
	SubID   int       `json:"sub_id"`
	Lang    string    `json:"lang"`
	Release string    `json:"release"`
	At      time.Time `json:"at"`
}

const statePath = "/tmp/subsdump-subtitle-sync-state.json"

func loadState() *sweepState {
	data, err := os.ReadFile(statePath)
	if err != nil {
		return nil
	}
	var st sweepState
	if json.Unmarshal(data, &st) != nil || st.MediaType == "" {
		return nil
	}
	return &st
}

func saveState(st *sweepState) {
	if st == nil {
		_ = os.Remove(statePath)
		return
	}
	data, err := json.Marshal(st)
	if err != nil {
		return
	}
	_ = os.WriteFile(statePath, data, 0o644)
}

// fileVersion is one playable file of a catalog item.
type fileVersion struct {
	FileID     string `json:"file_id"`
	Resolution string `json:"resolution"`
	CodecVideo string `json:"codec_video"`
	Container  string `json:"container"`
	FileSize   int64  `json:"file_size"`
}

// catalogItem mirrors the fields of GET /api/v2/admin/catalog/items this
// plugin needs; unknown fields are ignored.
type catalogItem struct {
	Type        string        `json:"type"`
	Title       string        `json:"title"`
	SeriesTitle string        `json:"series_title"`
	Year        int           `json:"year"`
	ImdbID      string        `json:"imdb_id"`
	Versions    []fileVersion `json:"versions"`
}

func listCatalog(ctx context.Context, a *api, siloBase, mediaType, cursor string) ([]catalogItem, string, error) {
	q := url.Values{}
	q.Set("type", mediaType)
	q.Set("limit", "200")
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	resp, err := a.request(ctx, http.MethodGet, siloBase+"/api/v2/admin/catalog/items?"+q.Encode(), "", nil)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return nil, "", fmt.Errorf("%s %s", resp.Status, msg)
	}
	var payload struct {
		Items []catalogItem `json:"items"`
		Page  struct {
			NextCursor string `json:"next_cursor"`
			HasMore    bool   `json:"has_more"`
		} `json:"page"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, "", err
	}
	next := ""
	if payload.Page.HasMore {
		next = payload.Page.NextCursor
	}
	return payload.Items, next, nil
}

// storedSubtitleIndex maps media file id -> set of normalized languages that
// already have a stored subtitle, read from one paginated pass of
// GET /api/v2/admin/subtitles.
func storedSubtitleIndex(ctx context.Context, a *api, siloBase string) (map[string]map[string]bool, error) {
	index := map[string]map[string]bool{}
	cursor := ""
	for page := 0; page < 500; page++ {
		q := url.Values{}
		q.Set("limit", "200")
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		resp, err := a.request(ctx, http.MethodGet, siloBase+"/api/v2/admin/subtitles?"+q.Encode(), "", nil)
		if err != nil {
			return nil, err
		}
		var payload struct {
			Items []struct {
				MediaFileID string `json:"media_file_id"`
				Language    string `json:"language"`
			} `json:"items"`
			Page struct {
				NextCursor string `json:"next_cursor"`
				HasMore    bool   `json:"has_more"`
			} `json:"page"`
		}
		decodeErr := json.NewDecoder(resp.Body).Decode(&payload)
		resp.Body.Close()
		if decodeErr != nil {
			return nil, decodeErr
		}
		if resp.StatusCode/100 != 2 {
			return nil, fmt.Errorf("list stored subtitles: %s", resp.Status)
		}
		for _, it := range payload.Items {
			if it.MediaFileID == "" {
				continue
			}
			langs := index[it.MediaFileID]
			if langs == nil {
				langs = map[string]bool{}
				index[it.MediaFileID] = langs
			}
			langs[normLang(it.Language)] = true
		}
		if !payload.Page.HasMore {
			break
		}
		cursor = payload.Page.NextCursor
		if cursor == "" {
			break
		}
	}
	return index, nil
}

type runStats struct {
	Scanned   int
	Uploaded  int
	Skipped   int
	Errors    int
	Languages int
}

func out(stats *runStats, err error) (*pluginv1.RunScheduledTaskResponse, error) {
	if err != nil {
		return nil, err
	}
	s, _ := structpb.NewStruct(map[string]any{
		"scanned":  stats.Scanned,
		"uploaded": stats.Uploaded,
		"skipped":  stats.Skipped,
		"errors":   stats.Errors,
	})
	return &pluginv1.RunScheduledTaskResponse{Output: s}, nil
}

func syncFile(ctx context.Context, silo, subs *api, cfg *config, siloBase string, file fileVersion, title, imdbID string, itemYear int, stored map[string]map[string]bool, st *sweepState, stats *runStats) error {
	have := stored[file.FileID]
	rejected := func(release string) bool {
		if st.Rejected == nil {
			return false
		}
		// Rejection keys carry the language; check any language for this file.
		for lang, exp := range st.Rejected {
			if time.Now().Before(exp) && strings.HasPrefix(lang, file.FileID+"|") &&
				strings.HasSuffix(lang, "|"+release) {
				return true
			}
		}
		return false
	}
	for _, target := range cfg.languages {
		want := normLang(target)
		if have[want] {
			continue
		}
		if stats.Uploaded >= cfg.maxUploads {
			return nil
		}
		id, release, score, err := searchBest(ctx, subs, cfg, title, imdbID, target, file, itemYear, rejected)
		if err != nil {
			stats.Errors++
			debugf("Run: search %s %q failed: %v", target, title, err)
			continue
		}
		if id == 0 {
			stats.Skipped++
			debugf("Run: no eligible %s release for %q (best below score %d or all rejected)", target, title, minMatchScore)
			continue
		}
		body, err := fetchContent(ctx, subs, cfg, id)
		if err != nil {
			// 422 and friends: this archive entry has no usable content;
			// treat it as "nothing for this language" and move on.
			stats.Skipped++
			debugf("Run: content %d unavailable: %v", id, err)
			continue
		}
		storedID, storedLang, err := uploadTrack(ctx, silo, cfg, siloBase, file.FileID, target, release, body)
		if err != nil {
			stats.Errors++
			debugf("Run: upload %d failed: %v", id, err)
			continue
		}
		// Closed loop: Silo detects the real content language and stores
		// that. When it disagrees with the wanted language the archive was
		// mislabeled or mixed — withdraw the track and reject the release so
		// a wrong-language subtitle never lingers in the library.
		if want != "" && storedLang != "" && normLang(storedLang) != want {
			if derr := deleteTrack(ctx, silo, siloBase, storedID); derr != nil {
				debugf("Run: withdraw %d failed: %v", storedID, derr)
			}
			if st.Rejected == nil {
				st.Rejected = map[string]time.Time{}
			}
			st.Rejected[rejKeyFor(file.FileID, want, release)] = time.Now().Add(30 * 24 * time.Hour)
			stats.Errors++
			debugf("Run: withdrew sub id=%d stored=%s wanted=%s file=%s title=%q", storedID, storedLang, want, file.FileID, title)
			continue
		}
		stats.Uploaded++
		if langs := stored[file.FileID]; langs != nil {
			langs[want] = true // never re-upload within this run's sweep
		} else {
			stored[file.FileID] = map[string]bool{want: true}
		}
		if st.Uploads == nil {
			st.Uploads = map[string][]uploadedTrack{}
		}
		st.Uploads[file.FileID] = append(st.Uploads[file.FileID], uploadedTrack{
			Lang: want, Release: release, At: time.Now(),
		})
		debugf("Run: uploaded sub id=%d score=%d lang=%s file=%s title=%q release=%q", id, score, target, file.FileID, title, release)
	}
	return nil
}

// rejKeyFor is the rejection-memory key: file | language | release.
func rejKeyFor(fileID, lang, release string) string {
	return fileID + "|" + lang + "|" + release
}

// pruneState drops expired rejections and caps the upload bookkeeping so the
// state file stays small across years of runs.
func pruneState(st *sweepState) {
	now := time.Now()
	for k, exp := range st.Rejected {
		if now.After(exp) {
			delete(st.Rejected, k)
		}
	}
	if len(st.Uploads) > 5000 {
		st.Uploads = map[string][]uploadedTrack{}
	}
}

// detectDeletions compares the plugin's upload bookkeeping against Silo's
// current stored tracks: a recorded (file, language) track that is gone was
// deleted by the user, so its release is rejected for the TTL window.
func detectDeletions(st *sweepState, stored map[string]map[string]bool) int {
	if len(st.Uploads) == 0 {
		return 0
	}
	changed := 0
	for fileID, tracks := range st.Uploads {
		kept := tracks[:0]
		for _, t := range tracks {
			if stored[fileID][t.Lang] {
				kept = append(kept, t)
				continue
			}
			if time.Since(t.At) < 10*time.Minute {
				kept = append(kept, t) // too fresh to conclude deletion
				continue
			}
			if st.Rejected == nil {
				st.Rejected = map[string]time.Time{}
			}
			st.Rejected[fileID+"|"+t.Lang+"|"+t.Release] = time.Now().Add(30 * 24 * time.Hour)
			changed++
			debugf("State: rejection recorded file=%s lang=%s release=%q", fileID, t.Lang, t.Release)
		}
		if len(kept) == 0 {
			delete(st.Uploads, fileID)
		} else {
			st.Uploads[fileID] = kept
		}
	}
	return changed
}

type subsDumpResult struct {
	ID         int    `json:"id"`
	UploadedAt string `json:"uploaded_at"`
	Language   struct {
		Code string `json:"code"`
		Name string `json:"name"`
	} `json:"language"`
	// archive is nested: {"archive": {"available": true, "format": "zip"}}
	Archive struct {
		Available bool `json:"available"`
	} `json:"archive"`
	Releases   []string `json:"releases"`
	Properties struct {
		Resolutions []string `json:"resolutions"`
		Sources     []string `json:"sources"`
	} `json:"properties"`
}

// declaresLang reports whether the result's declared language matches the
// wanted normalized language. SubsDump's own filter is not strict enough on
// its own: mixed-language archives and mislabeled entries exist, and every
// mismatch trains a wrong-language track into the library.
func (r subsDumpResult) declaresLang(want string) bool {
	return normLang(r.Language.Code) == want || normLang(r.Language.Name) == want
}

// minMatchScore is the fixed internal quality bar: a candidate must reach it
// to be attached. Below it the language stays missing — a wrong release is
// worse than none, because Silo's audio sync cannot repair a different cut.
const minMatchScore = 3

// camJunkRe rejects camera and screener rips outright.
var camJunkRe = regexp.MustCompile(`(?i)\b(cam|hdcam|hd cam|camcorder|telesync|telecine|ts|hd ts|hdts|hdtc|dvdscr|dvd scr|dvd screener|bdcam|workprint)\b`)

var yearRe = regexp.MustCompile(`(19|20)\d{2}`)

// scoreCandidate rates one SubsDump release against the actual file. Release
// names carry the strongest signal (source, resolution, codec, group), with
// the structured properties as fallback.
func scoreCandidate(r subsDumpResult, file fileVersion, itemYear int) (int, string) {
	rel := ""
	if len(r.Releases) > 0 {
		rel = r.Releases[0]
	}
	norm := strings.ToLower(rel)
	for _, sep := range []string{".", "_", "-", "+", ":", "[", "]", "(", ")"} {
		norm = strings.ReplaceAll(norm, sep, " ")
	}
	if camJunkRe.MatchString(norm) {
		return -100, "cam-junk"
	}
	score := 0
	reasons := []string{}

	// Year: a release year that contradicts the item means wrong movie.
	if itemYear > 0 {
		if strings.Contains(norm, strconv.Itoa(itemYear)) {
			score += 1
			reasons = append(reasons, "year+")
		} else if y := yearRe.FindString(norm); y != "" && y != strconv.Itoa(itemYear) {
			return -100, "wrong-year-" + y
		}
	}

	// Resolution: exact match is the strongest single signal. relRes stays
	// empty when the release carries no resolution evidence at all.
	fileRes := strings.ToLower(strings.TrimSpace(file.Resolution))
	relRes := ""
	if fileRes != "" {
		for _, res := range r.Properties.Resolutions {
			if strings.EqualFold(strings.TrimSpace(res), fileRes) {
				relRes = fileRes
				break
			}
		}
	}
	if relRes == "" && fileRes != "" {
		for _, tok := range []string{"2160p", "1080p", "720p", "576p", "480p", "360p"} {
			if strings.Contains(norm, tok) {
				relRes = tok
				break
			}
		}
	}
	switch {
	case fileRes == "" || relRes == "":
		reasons = append(reasons, "res?")
	case relRes == fileRes:
		score += 4
		reasons = append(reasons, "res+")
	case (fileRes == "1080p" && relRes == "720p") || (fileRes == "720p" && relRes == "1080p") ||
		(fileRes == "1080p" && relRes == "2160p") || (fileRes == "2160p" && relRes == "1080p"):
		reasons = append(reasons, "res~")
	default:
		score -= 1
		reasons = append(reasons, "res-"+relRes)
	}

	// Era/codec: SD-era encodes (XviD/DivX/DVDRip) desync against modern HD
	// files (PAL 25fps speedups, different cuts); matching codec is a bonus.
	switch {
	case strings.Contains(norm, "xvid") || strings.Contains(norm, "divx") || strings.Contains(norm, "dvdrip") || strings.Contains(norm, "dvd "):
		score -= 3
		reasons = append(reasons, "sd-era")
	default:
		fileCodec := strings.ToLower(file.CodecVideo)
		if (fileCodec == "hevc" || fileCodec == "h265") &&
			(strings.Contains(norm, "x265") || strings.Contains(norm, "hevc") || strings.Contains(norm, "h265") || strings.Contains(norm, "10bit")) {
			score += 3
			reasons = append(reasons, "codec+")
		} else if (fileCodec == "avc" || fileCodec == "avc1" || fileCodec == "h264") &&
			(strings.Contains(norm, "x264") || strings.Contains(norm, "h264")) {
			score += 2
			reasons = append(reasons, "codec+")
		}
	}

	// Source: retail/streaming origins share the theatrical cut; TV and DVD
	// edits do not.
	{
		srcMatched := false
		for _, s := range r.Properties.Sources {
			switch strings.ToLower(s) {
			case "bluray", "bdrip", "remux", "webdl", "web-dl":
				srcMatched = true
			}
		}
		if !srcMatched {
			for _, tok := range []string{"bluray", "blu ray", "bdrip", "bdremux", "brremux", "remux", "web dl", "webdl", "webrip", "itunes", "amzn", "maxon", "hmax", "dsnp", "hulu"} {
				if strings.Contains(norm, tok) {
					srcMatched = true
					break
				}
			}
		}
		if srcMatched {
			score += 2
			reasons = append(reasons, "src+")
		}
		if strings.Contains(norm, "hdtv") || strings.Contains(norm, "pdtv") {
			score -= 1
			reasons = append(reasons, "tv-")
		}
	}

	return score, strings.Join(reasons, ",")
}

// searchBest returns the highest-scoring available SubsDump release for the
// language, or id 0 when nothing reaches minMatchScore (or every decent
// candidate was rejected by the user before).
func searchBest(ctx context.Context, a *api, cfg *config, title, imdbID, language string, file fileVersion, itemYear int, rejected func(release string) bool) (int, string, int, error) {
	q := url.Values{}
	q.Set("title", title)
	q.Set("language", normLang(language))
	q.Set("per_page", "30")
	if imdbID != "" {
		q.Set("imdb_id", imdbID)
	}
	resp, err := a.request(ctx, http.MethodGet, cfg.subsdumpBaseURL+"/api/v1/subtitles?"+q.Encode(), "", nil)
	if err != nil {
		return 0, "", 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return 0, "", 0, fmt.Errorf("SubsDump search: %s", resp.Status)
	}
	var payload struct {
		Subtitles []subsDumpResult `json:"subtitles"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return 0, "", 0, err
	}
	bestID, bestRel, bestScore := 0, "", minMatchScore-1
	bestAt := ""
	want := normLang(language)
	for _, r := range payload.Subtitles {
		if !r.Archive.Available || !r.declaresLang(want) {
			continue
		}
		release := ""
		if len(r.Releases) > 0 {
			release = r.Releases[0]
		}
		if rejected(release) {
			continue
		}
		score, _ := scoreCandidate(r, file, itemYear)
		if score < minMatchScore {
			continue
		}
		// Higher score wins; ties prefer the newer upload, then the bigger id.
		if score > bestScore || (score == bestScore && (r.UploadedAt > bestAt || (r.UploadedAt == bestAt && r.ID > bestID))) {
			bestID, bestRel, bestScore, bestAt = r.ID, release, score, r.UploadedAt
		}
	}
	return bestID, bestRel, bestScore, nil
}

func fetchContent(ctx context.Context, a *api, cfg *config, id int) ([]byte, error) {
	resp, err := a.request(ctx, http.MethodGet,
		fmt.Sprintf("%s/api/v1/subtitles/%d/content", cfg.subsdumpBaseURL, id), "", nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("SubsDump content: %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return nil, err
	}
	return toUTF8(body), nil
}

// toUTF8 converts legacy single-byte encodings to UTF-8. Subscene-era
// Arabic subtitles are commonly Windows-1256 or ISO-8859-6; uploaded as-is,
// Silo's language detection reads mojibake and mislabels the track (cp1256
// Arabic was stored as "en"). Already-UTF-8 content passes through
// untouched; when nothing decodes with Arabic evidence the original wins.
func toUTF8(body []byte) []byte {
	if utf8.Valid(body) {
		return body
	}
	candidates := []struct {
		name    string
		charmap encoding.Encoding
	}{
		{"cp1256", charmap.Windows1256},
		{"iso-8859-6", charmap.ISO8859_6},
		{"cp1252", charmap.Windows1252},
	}
	bestName, bestBytes, bestScore := "", []byte(nil), 0
	for _, c := range candidates {
		decoded, err := io.ReadAll(transform.NewReader(bytes.NewReader(body), c.charmap.NewDecoder()))
		if err != nil {
			continue
		}
		score := 0
		for _, r := range string(decoded) {
			if (r >= 0x0600 && r <= 0x06FF) || // Arabic
				(r >= 0xFB50 && r <= 0xFDFF) || // Arabic Presentation Forms-A
				(r >= 0xFE70 && r <= 0xFEFF) { // Presentation Forms-B
				score++
			}
		}
		if score > bestScore {
			bestName, bestBytes, bestScore = c.name, decoded, score
		}
	}
	if bestScore > 10 && bestBytes != nil {
		debugf("encoding: converted %s -> UTF-8 (%d arabic runes)", bestName, bestScore)
		return bestBytes
	}
	return body
}

// langISO maps normalized language names to ISO 639-1 codes for the upload
// form's language hint (the field takes BCP 47 tags or ISO codes, not names).
var langISO = map[string]string{
	"english": "en", "arabic": "ar", "french": "fr", "spanish": "es",
	"german": "de", "italian": "it", "turkish": "tr", "farsi": "fa",
	"urdu": "ur", "chinese": "zh", "japanese": "ja", "korean": "ko",
	"russian": "ru", "portuguese": "pt",
}

func uploadTrack(ctx context.Context, a *api, cfg *config, siloBase, mediaID, language, release string, body []byte) (int, string, error) {
	// Build the multipart body once per language-hint variant: the
	// Content-Type header must carry the same boundary as the bytes, so
	// retries replay the identical buffer.
	build := func(withLang bool) ([]byte, string, error) {
		var buf bytes.Buffer
		w := multipart.NewWriter(&buf)
		_ = w.WriteField("media_file_id", mediaID)
		if withLang {
			if code, ok := langISO[normLang(language)]; ok {
				_ = w.WriteField("language", code)
			}
		}
		if release != "" {
			_ = w.WriteField("release_name", release)
		}
		part, err := w.CreateFormFile("file", "subtitle.srt")
		if err != nil {
			return nil, "", err
		}
		if _, err := part.Write(body); err != nil {
			return nil, "", err
		}
		if err := w.Close(); err != nil {
			return nil, "", err
		}
		return buf.Bytes(), w.FormDataContentType(), nil
	}

	post := func(bytesBody []byte, contentType string) (*http.Response, error) {
		return a.request(ctx, http.MethodPost, siloBase+"/api/v2/subtitles/upload", contentType,
			func() io.Reader { return bytes.NewReader(bytesBody) })
	}

	// First attempt omits the language so Silo detects the real content
	// language — ground truth for the verification loop below. When
	// detection refuses the content, retry once with the ISO code hint.
	bodyBytes, contentType, err := build(false)
	if err != nil {
		return 0, "", err
	}
	resp, err := post(bodyBytes, contentType)
	if err != nil {
		return 0, "", err
	}
	if resp.StatusCode == http.StatusBadRequest {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		if strings.Contains(string(msg), "could not detect subtitle language") {
			debugf("upload: detection failed for file=%s; retrying with ISO hint", mediaID)
			bodyBytes, contentType, err = build(true)
			if err != nil {
				return 0, "", err
			}
			resp, err = post(bodyBytes, contentType)
			if err != nil {
				return 0, "", err
			}
		} else {
			return 0, "", fmt.Errorf("upload: %s %s", resp.Status, msg)
		}
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return 0, "", fmt.Errorf("upload: %s %s", resp.Status, msg)
	}
	// The response carries the track as Silo stored it, including the
	// language it actually detected from the content.
	var payload struct {
		Subtitle struct {
			ID       string `json:"id"`
			Language string `json:"language"`
		} `json:"subtitle"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return 0, "", nil // upload succeeded; verification simply unavailable
	}
	storedID := 0
	if n, err := strconv.Atoi(payload.Subtitle.ID); err == nil {
		storedID = n
	}
	return storedID, payload.Subtitle.Language, nil
}

// deleteTrack removes a stored subtitle by id (admin endpoint) — used to
// withdraw tracks whose stored language does not match what was asked. The
// endpoint requires the resource's current ETag, so read it first.
func deleteTrack(ctx context.Context, a *api, siloBase string, storedID int) error {
	if storedID == 0 {
		return nil
	}
	endpoint := fmt.Sprintf("%s/api/v2/admin/subtitles/%d", siloBase, storedID)
	getReq, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return err
	}
	etag := ""
	getReq.Header.Set("Authorization", "Bearer "+a.apiKey)
	resp, err := a.client.Do(getReq)
	if err != nil {
		return err
	}
	etag = resp.Header.Get("ETag")
	resp.Body.Close()

	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+a.apiKey)
	if etag != "" {
		req.Header.Set("If-Match", etag)
	}
	resp2, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp2.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp2.Body, 512))
	if resp2.StatusCode/100 != 2 && resp2.StatusCode != http.StatusNotFound {
		return fmt.Errorf("delete track %d: %s", storedID, resp2.Status)
	}
	return nil
}

func main() {
	// ServeManifestWithOptions loads the embedded manifest itself (stamping
	// Checksum with this binary's sha256), installs the default Runtime
	// server that answers GetManifest — including the `manifest` subcommand
	// the host runs during upload inspection — and serves our capability
	// servers. Do not shadow the `manifest` subcommand here: printing the
	// raw embedded JSON would report the __CHECKSUM__ placeholder instead of
	// the binary's real hash and make the host reject the upload.
	sdkruntime.ServeManifestWithOptions(manifestJSON, "",
		sdkruntime.CapabilityServers{
			ScheduledTask: &scheduledTaskServer{},
		},
		sdkruntime.WithConfigure(func(_ context.Context, entries []*pluginv1.ConfigEntry) error {
			// Configure must succeed even with no entries (fresh install):
			// returning an error here makes the host abandon the plugin
			// start. Missing settings are reported by the task run instead.
			cfg := &config{languages: []string{"english", "arabic"}, maxUploads: 20}
			for _, entry := range entries {
				if entry == nil {
					continue
				}
				fields := entry.GetValue().GetFields()
				keys := make([]string, 0, len(fields))
				for k := range fields {
					keys = append(keys, k)
				}
				debugf("Configure: entry key=%q fields=%v", entry.GetKey(), keys)
				// The host delivers our single "settings" entry; tolerate a
				// future host that keys entries per field.
				if entry.GetKey() != "settings" && fields["subsdump_base_url"] == nil {
					continue
				}
				cfg.subsdumpBaseURL = strings.TrimRight(fieldString(fields["subsdump_base_url"]), "/")
				cfg.siloAPIKey = fieldString(fields["silo_api_key"])
				if raw := fieldString(fields["languages"]); raw != "" {
					var langs []string
					for _, part := range strings.Split(raw, ",") {
						if t := strings.TrimSpace(part); t != "" {
							langs = append(langs, t)
						}
					}
					if len(langs) > 0 {
						cfg.languages = langs
					}
				}
				if v := fields["max_uploads_per_run"]; v != nil {
					if n := v.GetNumberValue(); n > 0 {
						cfg.maxUploads = int(n)
					}
				}
			}
			configured := cfg.subsdumpBaseURL != "" && cfg.siloAPIKey != ""
			if configured {
				activeConfig.Store(cfg)
			} else {
				activeConfig.Store(nil)
			}
			debugf("Configure: done entries=%d configured=%v", len(entries), configured)
			return nil
		}))
}

// debugLog is a best-effort append-only trace for diagnosing runs; the host
// surfaces no plugin stderr, so the plugin writes its own trace next to the
// media server's temp dir. Failures are ignored.
const debugLogPath = "/tmp/subsdump-subtitle-sync.log"

func debugf(format string, args ...any) {
	line := time.Now().UTC().Format(time.RFC3339) + " " + fmt.Sprintf(format, args...) + "\n"
	f, err := os.OpenFile(debugLogPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.WriteString(line)
	_, _ = os.Stderr.WriteString(line)
}

// fieldString reads a config value that may arrive as a JSON string or a
// number, so numeric form controls survive either host encoding.
func fieldString(v *structpb.Value) string {
	switch {
	case v == nil:
		return ""
	case v.GetStringValue() != "":
		return v.GetStringValue()
	case v.GetNumberValue() != 0:
		return strconv.FormatFloat(v.GetNumberValue(), 'f', -1, 64)
	default:
		return ""
	}
}
