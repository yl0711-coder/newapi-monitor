package exportcenter

import (
	"archive/zip"
	"bytes"
	"compress/flate"
	"context"
	"hash/crc32"
	"io"
	"time"
)

// A chunk is stored as raw deflate that ends on a byte boundary without the
// final block, so the chunks of one file can be joined without recompression.
var deflateEnd = []byte{0x01, 0x00, 0x00, 0xff, 0xff}

type packed struct {
	Data []byte
	Size int64
	CRC  uint32
}

func pack(raw []byte) (packed, error) {
	var out bytes.Buffer
	w, err := flate.NewWriter(&out, flate.DefaultCompression)
	if err != nil {
		return packed{}, err
	}
	if _, err = w.Write(raw); err != nil {
		return packed{}, err
	}
	if err = w.Flush(); err != nil { // byte-aligned, not final
		return packed{}, err
	}
	return packed{out.Bytes(), int64(len(raw)), crc32.ChecksumIEEE(raw)}, nil
}

// crcCombine returns the CRC-32 of A+B from the CRC-32 of each and len(B).
// Feeding a zero byte to the register is linear, so len(B) of them is a matrix
// power.
func crcCombine(a, b uint32, lenB int64) uint32 {
	var step [32]uint32 // one zero byte
	for i := range step {
		v := uint32(1) << i
		for range 8 {
			if v&1 == 1 {
				v = v>>1 ^ crc32.IEEE
			} else {
				v >>= 1
			}
		}
		step[i] = v
	}
	for n := lenB; n > 0; n >>= 1 {
		if n&1 == 1 {
			a = matrixTimes(&step, a)
		}
		var square [32]uint32
		for i := range square {
			square[i] = matrixTimes(&step, step[i])
		}
		step = square
	}
	return a ^ b
}

func matrixTimes(m *[32]uint32, v uint32) uint32 {
	var out uint32
	for i := 0; v != 0; i, v = i+1, v>>1 {
		if v&1 == 1 {
			out ^= m[i]
		}
	}
	return out
}

var beijing = time.FixedZone("CST", 8*3600)

// dosTime is the zone-less clock time a zip shows.
func dosTime(t time.Time) (date, clock uint16) {
	y, m, d := t.Date()
	return uint16((y-1980)<<9 | int(m)<<5 | d), uint16(t.Hour()<<11 | t.Minute()<<5 | t.Second()/2) //nolint:gosec // fits for years 1980 to 2107
}

type zipFile struct {
	Name   string
	Chunks []Chunk
}

// writeZip joins stored chunks into a zip, holding one chunk in memory.
func writeZip(ctx context.Context, dst io.Writer, files []zipFile, at time.Time, read func(context.Context, string) ([]byte, error)) error {
	z := zip.NewWriter(dst)
	for _, f := range files {
		// CreateRaw writes the header as given. Without a Unix creator, macOS
		// unzip misreads Chinese names; without a time, files date from 1980.
		h := &zip.FileHeader{Name: f.Name, Method: zip.Deflate, Flags: 0x800, CreatorVersion: 3<<8 | 20, ReaderVersion: 20}
		h.SetMode(0o644)
		h.ModifiedDate, h.ModifiedTime = dosTime(at.In(beijing)) //nolint:staticcheck // CreateRaw ignores Modified
		h.CompressedSize64 = uint64(len(deflateEnd))
		for _, c := range f.Chunks {
			h.CRC32 = crcCombine(h.CRC32, c.CRC, c.Size)
			h.CompressedSize64 += uint64(c.Packed) //nolint:gosec // sizes are never negative
			h.UncompressedSize64 += uint64(c.Size) //nolint:gosec // sizes are never negative
		}
		w, err := z.CreateRaw(h)
		if err != nil {
			return err
		}
		for _, c := range f.Chunks {
			data, err := read(ctx, c.Key)
			if err != nil {
				return err
			}
			if int64(len(data)) != c.Packed {
				return errChunkDamaged
			}
			if _, err := w.Write(data); err != nil {
				return err
			}
		}
		if _, err := w.Write(deflateEnd); err != nil {
			return err
		}
	}
	return z.Close()
}
