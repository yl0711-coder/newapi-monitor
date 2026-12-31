package exportcenter

import (
	"bytes"
	"context"
	"testing"
	"time"
)

func TestWriteCSV(t *testing.T) {
	store := map[string][]byte{}
	read := func(_ context.Context, k string) ([]byte, error) { return bytes.Clone(store[k]), nil }
	add := func(name string, texts ...string) zipFile {
		f := zipFile{Name: name}
		for i, s := range texts {
			p, err := pack([]byte(s))
			if err != nil {
				t.Fatal(err)
			}
			key := name + string(rune('0'+i))
			store[key] = p.Data
			f.Chunks = append(f.Chunks, Chunk{Key: key, Size: p.Size, Packed: int64(len(p.Data)), CRC: p.CRC})
		}
		return f
	}
	files := []zipFile{add("a", "\ufeffh\n2\n", "1\n"), add("b", "\ufeffh\n"), add("c", "\ufeffh\n4\n", "", "3\n")}
	var out bytes.Buffer
	if err := writeCSV(t.Context(), &out, files, time.Now(), read); err != nil || out.String() != "\ufeffh\n4\n3\n2\n1\n" {
		t.Fatalf("%v %q", err, out.String())
	}
	out.Reset()
	if err := writeCSV(t.Context(), &out, files[1:2], time.Now(), read); err != nil || out.String() != "\ufeffh\n" {
		t.Fatalf("no records: %v %q", err, out.String())
	}
	store["c0"][3] ^= 0x20
	if err := writeCSV(t.Context(), &out, files, time.Now(), read); err == nil {
		t.Fatal("a damaged chunk was delivered")
	}
}

func TestSizeDecidesTheFileType(t *testing.T) {
	db, o := testDB(t), &memory{m: map[string][]byte{}}
	f := &fake{reads: map[string]int{}, count: pages * perPage}
	c := start(t, db, f, o)
	for i, join := range []int64{2 * pages * perPage, 2*pages*perPage - 1} { // exactly the limit, one over
		r := request(1, string(rune('a'+i)), 2)
		r.JoinRows = join
		v, err := c.Create(t.Context(), r)
		if err != nil {
			t.Fatal(err)
		}
		v = await(t, c, 1, v.ID, Ready)
		ext := []string{".csv", ".zip"}[i]
		if v.Name != r.Key+ext || !bytes.HasSuffix([]byte(v.ObjectKey), []byte(v.ID+ext)) || !o.has(v.ObjectKey) {
			t.Fatal(v.Name, v.ObjectKey)
		}
		if ext == ".zip" {
			checkZip(t, o, v)
		}
	}
}
