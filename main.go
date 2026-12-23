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
	"strconv"
	"strings"
	"sync/atomic"
	"time"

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
	if resume != nil {
		debugf("Run: resuming type=%s cursor=%t", resume.MediaType, resume.Cursor != "")
	}

scan:
	for _, mediaType := range []string{"movie", "episode"} {
		if resume != nil && resume.MediaType != mediaType {
			continue // this run continues the stored sweep position only
		}
		cursor := ""
		if resume != nil {
			cursor = resume.Cursor
		}
		for page := 0; page < 200; page++ {
			items, next, err := listCatalog(ctx, silo, base, mediaType, cursor)
			if err != nil {
				debugf("Run: catalog list failed type=%s: %v", mediaType, err)
				saveState(&sweepState{MediaType: mediaType, Cursor: cursor})
				return out(&stats, fmt.Errorf("list catalog (%s): %w", mediaType, err))
			}
			debugf("Run: catalog type=%s page=%d items=%d hasNext=%v", mediaType, page, len(items), next != "")
			skip := 0
			if resume != nil {
				skip = resume.ItemIndex
			}
			resume = nil
			for i := range items {
				if i < skip {
					continue
				}
				if outOfTime() || ctx.Err() != nil {
					saveState(&sweepState{MediaType: mediaType, Cursor: cursor, ItemIndex: i})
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
					if err := syncFile(ctx, silo, subs, cfg, base, v.FileID, searchTitle, item.ImdbID, stored, &stats); err != nil {
						stats.Errors++
						debugf("Run: sync %s failed: %v", v.FileID, err)
					}
					if stats.Uploaded >= cfg.maxUploads {
						saveState(&sweepState{MediaType: mediaType, Cursor: cursor})
						break scan
					}
				}
			}
			cursor = next
			if cursor == "" {
				break
			}
		}
	}
	// Both types finished: drop the resume point so the next run starts over.
	saveState(nil)
	debugf("Run: full sweep done scanned=%d uploaded=%d skipped=%d errors=%d elapsed=%s",
		stats.Scanned, stats.Uploaded, stats.Skipped, stats.Errors, time.Since(start).Round(time.Millisecond))
	return out(&stats, nil)
}

// sweepState is the persisted resume point of an interrupted library sweep.
type sweepState struct {
	MediaType string `json:"media_type"`
	Cursor    string `json:"cursor"`
	ItemIndex int    `json:"item_index"`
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

// catalogItem mirrors the fields of GET /api/v2/admin/catalog/items this
// plugin needs; unknown fields are ignored.
type catalogItem struct {
	Type        string `json:"type"`
	Title       string `json:"title"`
	SeriesTitle string `json:"series_title"`
	Year        int    `json:"year"`
	ImdbID      string `json:"imdb_id"`
	Versions    []struct {
		FileID string `json:"file_id"`
	} `json:"versions"`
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

func syncFile(ctx context.Context, silo, subs *api, cfg *config, siloBase, fileID, title, imdbID string, stored map[string]map[string]bool, stats *runStats) error {
	have := stored[fileID]
	for _, target := range cfg.languages {
		want := normLang(target)
		if have[want] {
			continue
		}
		if stats.Uploaded >= cfg.maxUploads {
			return nil
		}
		id, release, err := searchSubsDump(ctx, subs, cfg, title, imdbID, target)
		if err != nil {
			stats.Errors++
			debugf("Run: search %s %q failed: %v", target, title, err)
			continue
		}
		if id == 0 {
			stats.Skipped++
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
		if err := uploadTrack(ctx, silo, cfg, siloBase, fileID, target, release, body); err != nil {
			stats.Errors++
			debugf("Run: upload %d failed: %v", id, err)
			continue
		}
		stats.Uploaded++
		if langs := stored[fileID]; langs != nil {
			langs[want] = true // never re-upload within this run's sweep
		} else {
			stored[fileID] = map[string]bool{want: true}
		}
		debugf("Run: uploaded sub id=%d lang=%s file=%s title=%q", id, target, fileID, title)
	}
	return nil
}

type subsDumpResult struct {
	ID int `json:"id"`
	// archive is nested: {"archive": {"available": true, "format": "zip"}}
	Archive struct {
		Available bool `json:"available"`
	} `json:"archive"`
	Releases []string `json:"releases"`
}

func searchSubsDump(ctx context.Context, a *api, cfg *config, title, imdbID, language string) (int, string, error) {
	q := url.Values{}
	q.Set("title", title)
	q.Set("language", normLang(language))
	q.Set("per_page", "10")
	if imdbID != "" {
		q.Set("imdb_id", imdbID)
	}
	resp, err := a.request(ctx, http.MethodGet, cfg.subsdumpBaseURL+"/api/v1/subtitles?"+q.Encode(), "", nil)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return 0, "", fmt.Errorf("SubsDump search: %s", resp.Status)
	}
	var payload struct {
		Subtitles []subsDumpResult `json:"subtitles"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return 0, "", err
	}
	for _, r := range payload.Subtitles {
		if r.Archive.Available {
			release := ""
			if len(r.Releases) > 0 {
				release = r.Releases[0]
			}
			return r.ID, release, nil
		}
	}
	return 0, "", nil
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
	return io.ReadAll(io.LimitReader(resp.Body, 32<<20))
}

func uploadTrack(ctx context.Context, a *api, cfg *config, siloBase, mediaID, language, release string, body []byte) error {
	// Build the multipart body once: the Content-Type header must carry the
	// same boundary as the bytes, so retries replay the identical buffer.
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	_ = w.WriteField("media_file_id", mediaID)
	_ = w.WriteField("language", language)
	if release != "" {
		_ = w.WriteField("release_name", release)
	}
	part, err := w.CreateFormFile("file", "subtitle.srt")
	if err != nil {
		return err
	}
	if _, err := part.Write(body); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	contentType := w.FormDataContentType()
	bodyBytes := buf.Bytes()

	resp, err := a.request(ctx, http.MethodPost, siloBase+"/api/v2/subtitles/upload", contentType,
		func() io.Reader { return bytes.NewReader(bodyBytes) })
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("upload: %s %s", resp.Status, msg)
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
