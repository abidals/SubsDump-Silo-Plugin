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
	debugf("Run: host info internal=%s public=%s", host.InternalBaseURL, host.PublicBaseURL)
	base := host.InternalBaseURL
	if base == "" {
		base = host.PublicBaseURL
	}
	if base == "" {
		return nil, errors.New("host exposed no base URL")
	}

	client := &http.Client{Timeout: 120 * time.Second}
	stats := runStats{Languages: len(cfg.languages)}

	// The running server may not implement the RuntimeHost.ListLibraryMedia
	// RPC (it answers Unimplemented), so enumerate through the HTTP catalog
	// API instead, which the configured API key can read.
scan:
	for _, mediaType := range []string{"movie", "episode"} {
		cursor := ""
		for page := 0; page < 200; page++ {
			items, next, err := listCatalog(ctx, client, cfg, base, mediaType, cursor)
			if err != nil {
				debugf("Run: catalog list failed type=%s: %v", mediaType, err)
				return out(&stats, fmt.Errorf("list catalog (%s): %w", mediaType, err))
			}
			debugf("Run: catalog type=%s page=%d items=%d hasNext=%v", mediaType, page, len(items), next != "")
			for i := range items {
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
					if err := syncFile(ctx, client, cfg, base, v.FileID, searchTitle, item.ImdbID, &stats); err != nil {
						stats.Errors++
						debugf("Run: sync %s failed: %v", v.FileID, err)
					}
					if stats.Uploaded >= cfg.maxUploads {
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
	return out(&stats, nil)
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

func listCatalog(ctx context.Context, client *http.Client, cfg *config, siloBase, mediaType, cursor string) ([]catalogItem, string, error) {
	q := url.Values{}
	q.Set("type", mediaType)
	q.Set("limit", "200")
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		siloBase+"/api/v2/admin/catalog/items?"+q.Encode(), nil)
	req.Header.Set("Authorization", "Bearer "+cfg.siloAPIKey)
	resp, err := client.Do(req)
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

func syncFile(ctx context.Context, client *http.Client, cfg *config, siloBase, fileID, title, imdbID string, stats *runStats) error {
	stored, err := storedLanguages(ctx, client, cfg, siloBase, fileID)
	if err != nil {
		return fmt.Errorf("stored subtitles: %w", err)
	}
	for _, target := range cfg.languages {
		if want := normLang(target); contains(stored, want) {
			continue
		}
		if stats.Uploaded >= cfg.maxUploads {
			return nil
		}
		id, release, err := searchSubsDump(ctx, client, cfg, title, imdbID, target)
		if err != nil {
			return fmt.Errorf("search %s: %w", target, err)
		}
		if id == 0 {
			stats.Skipped++
			continue
		}
		body, err := fetchContent(ctx, client, cfg, id)
		if err != nil {
			return fmt.Errorf("fetch %d: %w", id, err)
		}
		if err := uploadTrack(ctx, client, cfg, siloBase, fileID, target, release, body); err != nil {
			return fmt.Errorf("upload %d: %w", id, err)
		}
		stats.Uploaded++
		debugf("Run: uploaded sub id=%d lang=%s file=%s title=%q", id, target, fileID, title)
	}
	return nil
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func storedLanguages(ctx context.Context, client *http.Client, cfg *config, siloBase, mediaID string) ([]string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		siloBase+"/api/v2/subtitles/"+url.PathEscape(mediaID), nil)
	req.Header.Set("Authorization", "Bearer "+cfg.siloAPIKey)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("GET subtitles: %s", resp.Status)
	}
	var payload struct {
		Subtitles []struct {
			Language string `json:"language"`
		} `json:"subtitles"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return nil, err
	}
	var langs []string
	for _, s := range payload.Subtitles {
		langs = append(langs, normLang(s.Language))
	}
	return langs, nil
}

type subsDumpResult struct {
	ID int `json:"id"`
	// archive is nested: {"archive": {"available": true, "format": "zip"}}
	Archive struct {
		Available bool `json:"available"`
	} `json:"archive"`
	Releases []string `json:"releases"`
}

func searchSubsDump(ctx context.Context, client *http.Client, cfg *config, title, imdbID, language string) (int, string, error) {
	q := url.Values{}
	q.Set("title", title)
	q.Set("language", normLang(language))
	q.Set("per_page", "10")
	if imdbID != "" {
		q.Set("imdb_id", imdbID)
	}
	endpoint := cfg.subsdumpBaseURL + "/api/v1/subtitles?" + q.Encode()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	resp, err := client.Do(req)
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

func fetchContent(ctx context.Context, client *http.Client, cfg *config, id int) ([]byte, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		fmt.Sprintf("%s/api/v1/subtitles/%d/content", cfg.subsdumpBaseURL, id), nil)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("SubsDump content: %s", resp.Status)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 32<<20))
}

func uploadTrack(ctx context.Context, client *http.Client, cfg *config, siloBase, mediaID, language, release string, body []byte) error {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	_ = w.WriteField("media_file_id", mediaID)
	_ = w.WriteField("language", language)
	if release != "" {
		_ = w.WriteField("release_name", release)
	}
	part, err := w.CreateFormFile("file", "subtitle")
	if err != nil {
		return err
	}
	if _, err := part.Write(body); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, siloBase+"/api/v2/subtitles/upload", &buf)
	req.Header.Set("Authorization", "Bearer "+cfg.siloAPIKey)
	req.Header.Set("Content-Type", w.FormDataContentType())
	resp, err := client.Do(req)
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
