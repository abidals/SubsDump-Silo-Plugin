package main

import "testing"

func TestScoreCandidate(t *testing.T) {
	file := fileVersion{FileID: "11150", Resolution: "1080p", CodecVideo: "hevc", Container: "mp4"}
	cases := []struct {
		name string
		rel  string
		srcs []string
		res  []string
		want bool // eligible (>= minMatchScore)
	}{
		{"dvdrip-xvid (the wrong one attached before)", "Captain.America.The.Winter.Soldier.2014.DVDRip.XViD.AC3-juggs[ETRG]", []string{"DVD"}, nil, false},
		{"x265-10bit (likely same encode)", "Captain America - The Winter Soldier (2014)  (1080p x265 10bit S89 Joy", []string{}, []string{"1080p"}, true},
		{"1080p-bluray-x264", "Captain.America.The.Winter.Soldier.2014.1080p.BluRay.x264-SPARKS", []string{"BluRay"}, []string{"1080p"}, true},
		{"hdcam", "Captain.America.The.Winter.Soldier.2014.HDCAM.R6.HC.XviD.MP3-RARBG", nil, []string{"720p"}, false},
		{"720p-bluray-yify", "Captain America The Winter Soldier 2014 720p BluRay x264 YIFY", []string{"BluRay"}, []string{"720p"}, true},
		{"no-signal-generic", "Captain America (2014)", nil, nil, false},
		{"wrong-year", "Captain.America.The.First.Avenger.2011.1080p.BluRay.x264", []string{"BluRay"}, []string{"1080p"}, false},
		{"2160-remux-for-1080-file", "Captain.America.The.Winter.Soldier.2014.2160p.BluRay.Remux", []string{"BluRay"}, []string{"2160p"}, true},
	}
	for _, c := range cases {
		r := subsDumpResult{Releases: []string{c.rel}}
		r.Properties.Resolutions = c.res
		r.Properties.Sources = c.srcs
		score, reasons := scoreCandidate(r, file, 2014)
		got := score >= minMatchScore
		t.Logf("%-45s score=%3d eligible=%-5v (%s)", c.name, score, got, reasons)
		if got != c.want {
			t.Errorf("%s: score=%d eligible=%v want=%v", c.name, score, got, c.want)
		}
	}
}