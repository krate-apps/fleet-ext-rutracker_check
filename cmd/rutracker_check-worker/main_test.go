package main

import "testing"

func TestParseAndValidateTrackers(t *testing.T) {
	rules, err := parseTrackersText("RuTracker::(?i)rutracker|t-ru\\.org::t=(\\d+)::https://rutracker.org/forum/dl.php?t={topic}::https://api.example/h?t={topic}")
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) != 1 || rules[0].Name != "RuTracker" || rules[0].HashAPI == "" {
		t.Fatalf("%#v", rules)
	}
	st := defaultSettings()
	if err := validateSettings(st); err != nil {
		t.Fatal(err)
	}
	if err := validateSettings(settings{Trackers: []trackerRule{{Name: "x", AnnounceRE: "(", TopicRE: "t=(\\d+)", DownloadURL: "https://x/{topic}"}}}); err == nil {
		t.Fatal("expected announceRE error")
	}
}

func TestTorrentInfoHash(t *testing.T) {
	// Minimal single-file torrent (valid bencode lengths).
	raw := []byte("d8:announce3:udp4:infod6:lengthi1e4:name5:a.txt12:piece lengthi16384e6:pieces20:aaaaaaaaaaaaaaaaaaaaee")
	h, err := torrentInfoHash(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(h) != 40 {
		t.Fatalf("hash %q", h)
	}
	h2, err := torrentInfoHash(raw)
	if err != nil || h2 != h {
		t.Fatalf("unstable hash %q vs %q", h, h2)
	}
}
