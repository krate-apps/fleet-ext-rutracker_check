// Command rutracker_check-worker checks tracker topics for updated/deleted torrents.
package main

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	ID      any             `json:"id"`
}

type trackerRule struct {
	Name        string `json:"name"`
	AnnounceRE  string `json:"announceRE"`
	TopicRE     string `json:"topicRE"`
	DownloadURL string `json:"downloadURL"`
	HashAPI     string `json:"hashAPI,omitempty"`
}

type settings struct {
	Enabled     bool          `json:"enabled"`
	AutoReplace bool          `json:"autoReplace"`
	IntervalMin int           `json:"intervalMin"`
	Trackers    []trackerRule `json:"trackers"`
}

type checkResult struct {
	Hash      string `json:"hash"`
	Name      string `json:"name,omitempty"`
	Tracker   string `json:"tracker,omitempty"`
	Topic     string `json:"topic,omitempty"`
	Status    string `json:"status"`
	RemoteHash string `json:"remoteHash,omitempty"`
	Message   string `json:"message,omitempty"`
	Replaced  bool   `json:"replaced,omitempty"`
}

var (
	mu       sync.Mutex
	nextHost = int64(1)
	pending  = map[int64]chan hostReply{}
	outMu    sync.Mutex
)

type hostReply struct {
	result json.RawMessage
	err    string
}

func main() {
	go loopCheck()

	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 64*1024), 8<<20)
	for in.Scan() {
		line := in.Bytes()
		if len(line) == 0 {
			continue
		}
		var probe map[string]json.RawMessage
		if err := json.Unmarshal(line, &probe); err != nil {
			continue
		}
		if _, hasMethod := probe["method"]; !hasMethod {
			var resp struct {
				ID     any             `json:"id"`
				Result json.RawMessage `json:"result"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(line, &resp); err != nil {
				continue
			}
			idNum, ok := asInt64(resp.ID)
			if !ok {
				continue
			}
			mu.Lock()
			ch := pending[idNum]
			delete(pending, idNum)
			mu.Unlock()
			if ch == nil {
				continue
			}
			msg := ""
			if resp.Error != nil {
				msg = resp.Error.Message
			}
			ch <- hostReply{result: resp.Result, err: msg}
			continue
		}

		var req request
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}
		switch req.Method {
		case "fleet.handshake", "fleet.ping", "ext.activate", "ext.deactivate", "ext.health", "ext.upgrade":
			reply(req.ID, map[string]any{"ok": true})
		case "fleet.shutdown":
			reply(req.ID, map[string]any{"ok": true})
			return
		case "ext.rutracker_check.getSettings":
			st, err := loadSettings()
			if err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			reply(req.ID, map[string]any{
				"enabled":      st.Enabled,
				"autoReplace":  st.AutoReplace,
				"intervalMin":  st.IntervalMin,
				"trackers":     st.Trackers,
				"trackersText": trackersText(st.Trackers),
			})
		case "ext.rutracker_check.saveSettings":
			var p struct {
				Enabled      bool          `json:"enabled"`
				AutoReplace  bool          `json:"autoReplace"`
				IntervalMin  int           `json:"intervalMin"`
				TrackersText string        `json:"trackersText"`
				Trackers     []trackerRule `json:"trackers"`
			}
			if err := json.Unmarshal(req.Params, &p); err != nil {
				replyErr(req.ID, "invalid settings")
				continue
			}
			st := settings{Enabled: p.Enabled, AutoReplace: p.AutoReplace, IntervalMin: p.IntervalMin}
			if strings.TrimSpace(p.TrackersText) != "" {
				parsed, err := parseTrackersText(p.TrackersText)
				if err != nil {
					replyErr(req.ID, err.Error())
					continue
				}
				st.Trackers = parsed
			} else {
				st.Trackers = p.Trackers
			}
			if err := validateSettings(st); err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			if err := saveSettings(&st); err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			reply(req.ID, map[string]any{
				"enabled":      st.Enabled,
				"autoReplace":  st.AutoReplace,
				"intervalMin":  st.IntervalMin,
				"trackers":     st.Trackers,
				"trackersText": trackersText(st.Trackers),
			})
		case "ext.rutracker_check.resetDefaults":
			st := defaultSettings()
			if err := saveSettings(&st); err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			reply(req.ID, map[string]any{
				"enabled":      st.Enabled,
				"autoReplace":  st.AutoReplace,
				"intervalMin":  st.IntervalMin,
				"trackers":     st.Trackers,
				"trackersText": trackersText(st.Trackers),
			})
		case "ext.rutracker_check.check":
			var p struct {
				HashesText string   `json:"hashesText"`
				Hashes     []string `json:"hashes"`
				Replace    *bool    `json:"replace"`
			}
			_ = json.Unmarshal(req.Params, &p)
			st, err := loadSettings()
			if err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			replace := st.AutoReplace
			if p.Replace != nil {
				replace = *p.Replace
			}
			hashes := p.Hashes
			if strings.TrimSpace(p.HashesText) != "" {
				hashes = nil
				for _, line := range strings.Split(p.HashesText, "\n") {
					h := strings.ToUpper(strings.TrimSpace(line))
					if h != "" {
						hashes = append(hashes, h)
					}
				}
			}
			results, err := checkTorrents(st, hashes, replace)
			if err != nil {
				replyErr(req.ID, err.Error())
				continue
			}
			reply(req.ID, map[string]any{"results": results, "count": len(results)})
		default:
			replyErr(req.ID, fmt.Sprintf("method not found: %s", req.Method))
		}
	}
}

func loopCheck() {
	time.Sleep(5 * time.Second)
	for {
		st, err := loadSettings()
		interval := 60
		if err == nil && st.IntervalMin > 0 {
			interval = st.IntervalMin
		}
		if err == nil && st.Enabled && st.IntervalMin > 0 {
			_, _ = checkTorrents(st, nil, st.AutoReplace)
		}
		time.Sleep(time.Duration(interval) * time.Minute)
	}
}

func defaultSettings() settings {
	return settings{
		Enabled:     false,
		AutoReplace: false,
		IntervalMin: 60,
		Trackers: []trackerRule{{
			Name:        "RuTracker",
			AnnounceRE:  `(?i)rutracker\.|t-ru\.org`,
			TopicRE:     `(?i)viewtopic\.php\?t=(\d+)`,
			DownloadURL: "https://rutracker.org/forum/dl.php?t={topic}",
			HashAPI:     "https://api.rutracker.cc/v1/get_tor_hash?by=topic_id&val={topic}",
		}},
	}
}

func trackersText(rules []trackerRule) string {
	lines := make([]string, 0, len(rules))
	for _, r := range rules {
		line := r.Name + "::" + r.AnnounceRE + "::" + r.TopicRE + "::" + r.DownloadURL
		if strings.TrimSpace(r.HashAPI) != "" {
			line += "::" + r.HashAPI
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n")
}

func parseTrackersText(text string) ([]trackerRule, error) {
	out := make([]trackerRule, 0)
	seen := map[string]struct{}{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Split(line, "::")
		if len(parts) < 4 {
			return nil, fmt.Errorf("expected Name::announceRE::topicRE::downloadURL[::hashAPI] on line %q", line)
		}
		rule := trackerRule{
			Name:        strings.TrimSpace(parts[0]),
			AnnounceRE:  strings.TrimSpace(parts[1]),
			TopicRE:     strings.TrimSpace(parts[2]),
			DownloadURL: strings.TrimSpace(parts[3]),
		}
		if len(parts) >= 5 {
			rule.HashAPI = strings.TrimSpace(parts[4])
		}
		key := strings.ToLower(rule.Name)
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("duplicate tracker name %q", rule.Name)
		}
		seen[key] = struct{}{}
		out = append(out, rule)
	}
	return out, nil
}

func validateSettings(st settings) error {
	if st.IntervalMin < 0 || st.IntervalMin > 24*60 {
		return fmt.Errorf("intervalMin must be 0..1440")
	}
	if len(st.Trackers) == 0 {
		return fmt.Errorf("at least one tracker required")
	}
	if len(st.Trackers) > 20 {
		return fmt.Errorf("too many trackers (max 20)")
	}
	for _, r := range st.Trackers {
		if strings.TrimSpace(r.Name) == "" {
			return fmt.Errorf("tracker name required")
		}
		if _, err := regexp.Compile(r.AnnounceRE); err != nil {
			return fmt.Errorf("tracker %q announceRE: %v", r.Name, err)
		}
		re, err := regexp.Compile(r.TopicRE)
		if err != nil {
			return fmt.Errorf("tracker %q topicRE: %v", r.Name, err)
		}
		if re.NumSubexp() < 1 {
			return fmt.Errorf("tracker %q topicRE must capture topic id", r.Name)
		}
		u := strings.TrimSpace(r.DownloadURL)
		if !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
			return fmt.Errorf("tracker %q downloadURL must be http(s)", r.Name)
		}
		if !strings.Contains(u, "{topic}") {
			return fmt.Errorf("tracker %q downloadURL must contain {topic}", r.Name)
		}
		if parsed, err := url.Parse(u); err != nil || parsed.Host == "" {
			return fmt.Errorf("tracker %q has invalid downloadURL", r.Name)
		}
		if api := strings.TrimSpace(r.HashAPI); api != "" {
			if !strings.HasPrefix(api, "http://") && !strings.HasPrefix(api, "https://") {
				return fmt.Errorf("tracker %q hashAPI must be http(s)", r.Name)
			}
			if !strings.Contains(api, "{topic}") {
				return fmt.Errorf("tracker %q hashAPI must contain {topic}", r.Name)
			}
		}
	}
	return nil
}

func loadSettings() (settings, error) {
	raw, err := hostCall("fleet.storage.get", map[string]any{"key": "settings"})
	if err != nil {
		return settings{}, err
	}
	if string(raw) == "null" || len(raw) == 0 {
		return defaultSettings(), nil
	}
	var st settings
	if err := json.Unmarshal(raw, &st); err != nil || len(st.Trackers) == 0 {
		return defaultSettings(), nil
	}
	return st, nil
}

func saveSettings(st *settings) error {
	_, err := hostCall("fleet.storage.put", map[string]any{"key": "settings", "value": st})
	return err
}

func checkTorrents(st settings, wantHashes []string, replace bool) ([]checkResult, error) {
	raw, err := hostCall("fleet.torrents.list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var payload struct {
		Torrents []struct {
			Hash     string `json:"hash"`
			Name     string `json:"name"`
			Complete bool   `json:"complete"`
			State    string `json:"state"`
		} `json:"torrents"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	want := map[string]struct{}{}
	for _, h := range wantHashes {
		want[strings.ToUpper(strings.TrimSpace(h))] = struct{}{}
	}
	results := make([]checkResult, 0)
	for _, t := range payload.Torrents {
		hash := strings.ToUpper(strings.TrimSpace(t.Hash))
		if len(want) > 0 {
			if _, ok := want[hash]; !ok {
				continue
			}
		} else if !t.Complete {
			continue
		}
		res := checkOne(st, hash, t.Name, replace)
		results = append(results, res)
		if res.Status == "unreachable" {
			// Stop the pass when the tracker is unreachable (ruTorrent behaviour).
			break
		}
	}
	_ = saveLastResults(results)
	return results, nil
}

func checkOne(st settings, hash, name string, replace bool) checkResult {
	res := checkResult{Hash: hash, Name: name, Status: "skip"}
	trackersRaw, err := hostCall("fleet.trackers.list", map[string]any{"hash": hash})
	if err != nil {
		res.Status = "error"
		res.Message = err.Error()
		return res
	}
	var trPayload struct {
		Trackers []struct {
			URL string `json:"url"`
		} `json:"trackers"`
	}
	_ = json.Unmarshal(trackersRaw, &trPayload)
	announceBlob := ""
	for _, tr := range trPayload.Trackers {
		announceBlob += tr.URL + "\n"
	}
	metaRaw, err := hostCall("fleet.torrents.metainfo", map[string]any{"hash": hash})
	comment := ""
	if err == nil {
		var meta struct {
			Comment  string `json:"comment"`
			Announce string `json:"announce"`
		}
		_ = json.Unmarshal(metaRaw, &meta)
		comment = meta.Comment
		if meta.Announce != "" {
			announceBlob += meta.Announce + "\n"
		}
	}
	var matched *trackerRule
	for i := range st.Trackers {
		re, err := regexp.Compile(st.Trackers[i].AnnounceRE)
		if err != nil {
			continue
		}
		if re.MatchString(announceBlob) || re.MatchString(comment) {
			matched = &st.Trackers[i]
			break
		}
	}
	if matched == nil {
		res.Status = "skip"
		res.Message = "no matching tracker"
		return res
	}
	res.Tracker = matched.Name
	topicRE, err := regexp.Compile(matched.TopicRE)
	if err != nil {
		res.Status = "error"
		res.Message = err.Error()
		return res
	}
	m := topicRE.FindStringSubmatch(comment)
	if m == nil {
		m = topicRE.FindStringSubmatch(announceBlob)
	}
	if len(m) < 2 {
		res.Status = "skip"
		res.Message = "topic id not found in comment"
		return res
	}
	topic := m[1]
	res.Topic = topic

	if api := strings.TrimSpace(matched.HashAPI); api != "" {
		apiURL := strings.ReplaceAll(api, "{topic}", topic)
		body, status, err := httpFetch(apiURL)
		if err == nil && status == 200 {
			if remote := extractAPIHash(body, topic); remote != "" {
				res.RemoteHash = remote
				if strings.EqualFold(remote, hash) {
					res.Status = "uptodate"
					return res
				}
			} else if apiSaysDeleted(body, topic) {
				res.Status = "deleted"
				res.Message = "topic deleted according to hash API"
				return res
			}
		}
	}

	dlURL := strings.ReplaceAll(matched.DownloadURL, "{topic}", topic)
	bodyB64, status, err := httpFetchBase64(dlURL)
	if err != nil {
		res.Status = "unreachable"
		res.Message = err.Error()
		return res
	}
	if status != 200 {
		res.Status = "unreachable"
		res.Message = fmt.Sprintf("HTTP %d", status)
		return res
	}
	raw, err := base64.StdEncoding.DecodeString(bodyB64)
	if err != nil || looksLikeHTML(raw) {
		res.Status = "deleted"
		res.Message = "download did not return a torrent"
		return res
	}
	remoteHash, err := infoHashFromTorrent(raw)
	if err != nil {
		res.Status = "error"
		res.Message = err.Error()
		return res
	}
	res.RemoteHash = remoteHash
	if strings.EqualFold(remoteHash, hash) {
		res.Status = "uptodate"
		return res
	}
	res.Status = "updated"
	if !replace {
		res.Message = "hash changed; replace disabled"
		return res
	}
	if _, err := hostCall("fleet.torrents.add", map[string]any{
		"torrentBase64": bodyB64,
		"start":         true,
	}); err != nil {
		res.Status = "error"
		res.Message = "add failed: " + err.Error()
		return res
	}
	if _, err := hostCall("fleet.torrents.action", map[string]any{
		"action": "erase",
		"hashes": []string{hash},
	}); err != nil {
		res.Message = "added new torrent but erase old failed: " + err.Error()
		res.Replaced = true
		return res
	}
	res.Replaced = true
	res.Message = "replaced with " + remoteHash
	return res
}

func extractAPIHash(body, topic string) string {
	var parsed map[string]any
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		return ""
	}
	result, _ := parsed["result"].(map[string]any)
	if result == nil {
		return ""
	}
	val, ok := result[topic]
	if !ok {
		return ""
	}
	switch v := val.(type) {
	case string:
		return strings.ToUpper(strings.TrimSpace(v))
	case map[string]any:
		if h, ok := v["hash"].(string); ok {
			return strings.ToUpper(strings.TrimSpace(h))
		}
	}
	return ""
}

func apiSaysDeleted(body, topic string) bool {
	var parsed map[string]any
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		return false
	}
	result, _ := parsed["result"].(map[string]any)
	if result == nil {
		return false
	}
	val, ok := result[topic].(map[string]any)
	if !ok {
		return false
	}
	if _, hasHash := val["hash"]; hasHash && val["hash"] == nil {
		if code, ok := val["error_code"].(float64); ok && int(code) == 1 {
			return true
		}
	}
	if code, ok := val["error_code"].(float64); ok && int(code) == 1 {
		if val["hash"] == nil {
			return true
		}
	}
	return false
}

func looksLikeHTML(raw []byte) bool {
	s := strings.TrimLeft(string(raw), "\uFEFF \t\r\n")
	if s == "" {
		return true
	}
	return s[0] == '<' || strings.HasPrefix(strings.ToLower(s), "error:")
}

func infoHashFromTorrent(raw []byte) (string, error) {
	// Prefer host-side parse via re-add is unavailable; decode info dict locally.
	// Minimal bencode walk for infohash — reuse JSON bridge by asking host after add is wrong.
	// Inline SHA1 of info dict via a tiny decoder.
	return torrentInfoHash(raw)
}

func saveLastResults(results []checkResult) error {
	_, err := hostCall("fleet.storage.put", map[string]any{"key": "lastResults", "value": results})
	return err
}

func httpFetch(u string) (body string, status int, err error) {
	raw, err := hostCall("fleet.http.fetch", map[string]any{"url": u})
	if err != nil {
		return "", 0, err
	}
	var out struct {
		Status int    `json:"status"`
		Body   string `json:"body"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", 0, err
	}
	return out.Body, out.Status, nil
}

func httpFetchBase64(u string) (bodyB64 string, status int, err error) {
	raw, err := hostCall("fleet.http.fetch", map[string]any{"url": u})
	if err != nil {
		return "", 0, err
	}
	var out struct {
		Status     int    `json:"status"`
		BodyBase64 string `json:"bodyBase64"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", 0, err
	}
	return out.BodyBase64, out.Status, nil
}

func hostCall(method string, params any) (json.RawMessage, error) {
	ch := make(chan hostReply, 1)
	mu.Lock()
	id := nextHost
	nextHost++
	pending[id] = ch
	mu.Unlock()

	b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
		"id":      id,
	})
	if err != nil {
		mu.Lock()
		delete(pending, id)
		mu.Unlock()
		return nil, err
	}
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()

	select {
	case reply := <-ch:
		if reply.err != "" {
			return nil, fmt.Errorf("%s", reply.err)
		}
		if len(reply.result) == 0 {
			return json.RawMessage("null"), nil
		}
		return reply.result, nil
	case <-time.After(60 * time.Second):
		mu.Lock()
		delete(pending, id)
		mu.Unlock()
		return nil, fmt.Errorf("host call timeout")
	}
}

func reply(id any, result any) {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "result": result, "id": id})
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
}

func replyErr(id any, msg string) {
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"error":   map[string]any{"code": -32000, "message": msg},
		"id":      id,
	})
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}
