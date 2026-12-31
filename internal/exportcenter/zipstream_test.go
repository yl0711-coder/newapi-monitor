package exportcenter

import (
	"archive/zip"
	"bytes"
	"context"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

func TestCRCCombine(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		a, b := make([]byte, r.IntN(5000)), make([]byte, r.IntN(5000))
		for i := range a {
			a[i] = byte(r.Uint32())
		}
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		if got, want := crcCombine(crc32.ChecksumIEEE(a), crc32.ChecksumIEEE(b), int64(len(b))), crc32.ChecksumIEEE(append(a, b...)); got != want {
			t.Fatalf("got %x want %x", got, want)
		}
	}
}

func TestZipJoinsChunks(t *testing.T) {
	store, want := map[string][]byte{}, map[string]string{}
	var files []zipFile
	for _, name := range []string{"2026-12-01.csv", "2026-12-02.csv", "空.csv"} {
		f := zipFile{Name: name}
		for i := range 3 {
			raw := strings.Repeat(name+",行,"+string(rune('a'+i))+"\r\n", 4000*i)
			if name == "空.csv" {
				raw = ""
			}
			p, err := pack([]byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			key := name + string(rune('0'+i))
			store[key] = p.Data
			want[name] += raw
			f.Chunks = append(f.Chunks, Chunk{Key: key, Size: p.Size, Packed: int64(len(p.Data)), CRC: p.CRC})
		}
		files = append(files, f)
	}
	read := func(_ context.Context, k string) ([]byte, error) { return store[k], nil }
	var out bytes.Buffer
	if err := writeZip(context.Background(), &out, files, time.Unix(1798700000, 0), read); err != nil {
		t.Fatal(err)
	}
	z, err := zip.NewReader(bytes.NewReader(out.Bytes()), int64(out.Len()))
	if err != nil || len(z.File) != 3 {
		t.Fatal(err, len(z.File))
	}
	for _, f := range z.File {
		if f.CreatorVersion>>8 != 3 || f.Mode() != 0o644 || f.Modified.Format("2006-01-02 15:04:05") != "2026-12-31 14:53:20" {
			t.Fatal(f.CreatorVersion, f.Mode(), f.Modified)
		}
		r, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(r) // also verifies the CRC
		if err != nil || string(got) != want[f.Name] {
			t.Fatal(f.Name, err, len(got))
		}
	}
	store["2026-12-01.csv1"] = store["2026-12-01.csv1"][1:]
	if err := writeZip(context.Background(), io.Discard, files, time.Now(), read); err == nil {
		t.Fatal("a damaged chunk must fail the export")
	}
}
