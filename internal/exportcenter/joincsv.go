package exportcenter

import (
	"bytes"
	"compress/flate"
	"context"
	"hash/crc32"
	"io"
	"slices"
	"time"
)

func unpack(data []byte, c Chunk) ([]byte, error) {
	if int64(len(data)) != c.Packed {
		return nil, errChunkDamaged
	}
	raw, err := io.ReadAll(flate.NewReader(io.MultiReader(bytes.NewReader(data), bytes.NewReader(deflateEnd))))
	if err != nil || int64(len(raw)) != c.Size || crc32.ChecksumIEEE(raw) != c.CRC {
		return nil, errChunkDamaged
	}
	return raw, nil
}

// writeCSV joins the parts into one CSV with one header line. Rows are newest
// first inside a part, so the last part comes first.
func writeCSV(ctx context.Context, dst io.Writer, files []zipFile, _ time.Time, read func(context.Context, string) ([]byte, error)) error {
	header := true
	for _, f := range slices.Backward(files) {
		for i, c := range f.Chunks {
			data, err := read(ctx, c.Key)
			if err != nil {
				return err
			}
			if data, err = unpack(data, c); err != nil {
				return err
			}
			if i == 0 && !header {
				data = data[bytes.IndexByte(data, '\n')+1:]
			}
			header = false
			if _, err := dst.Write(data); err != nil {
				return err
			}
		}
	}
	return nil
}
