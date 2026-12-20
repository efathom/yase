package index

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"math"
	"os"
)

const (
	walFile           = "vectors.wal"
	walHeaderSize     = 13 // 4 magic + 1 op + 4 payloadLen + 4 crc32
	walOpUpsertBatch  = byte(1)
	walOpDeleteBatch  = byte(2)
	maxWALRecordBytes = 256 << 20 // 256 MiB safety cap per record
)

var walRecordMagic = [4]byte{'Y', 'W', 'A', 'L'}

// vectorWAL is an append-only write-ahead log for vector mutations between
// checkpoints. It lives inside the active generation directory and is truncated
// on every successful Checkpoint (and replaced cleanly on Compact).
//
// Callers must hold HybridEngine.writeMu for all operations.
type vectorWAL struct {
	path   string
	vecDim int
	f      *os.File
}

func openVectorWAL(path string, vecDim int) (*vectorWAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open vector wal: %w", err)
	}
	return &vectorWAL{path: path, vecDim: vecDim, f: f}, nil
}

func (w *vectorWAL) appendRecord(op byte, payload []byte) error {
	if w == nil || w.f == nil {
		return nil
	}
	if len(payload) > maxWALRecordBytes {
		return fmt.Errorf("wal record too large (%d bytes)", len(payload))
	}
	buf := make([]byte, walHeaderSize+len(payload))
	copy(buf[0:4], walRecordMagic[:])
	buf[4] = op
	binary.LittleEndian.PutUint32(buf[5:9], uint32(len(payload)))
	crc := crc32.NewIEEE()
	_, _ = crc.Write([]byte{op})
	_, _ = crc.Write(payload)
	binary.LittleEndian.PutUint32(buf[9:13], crc.Sum32())
	copy(buf[walHeaderSize:], payload)

	if _, err := w.f.Write(buf); err != nil {
		return fmt.Errorf("write vector wal: %w", err)
	}
	return nil
}

func (w *vectorWAL) AppendUpsert(deletes []uint32, docs []preparedDoc) error {
	if w == nil || w.f == nil {
		return nil
	}
	if len(deletes) == 0 && len(docs) == 0 {
		return nil
	}
	docStride := 4 + w.vecDim*4
	payloadSize := 4 + len(deletes)*4 + 4 + len(docs)*docStride
	payload := make([]byte, payloadSize)
	off := 0

	binary.LittleEndian.PutUint32(payload[off:off+4], uint32(len(deletes)))
	off += 4
	for _, id := range deletes {
		binary.LittleEndian.PutUint32(payload[off:off+4], id)
		off += 4
	}
	binary.LittleEndian.PutUint32(payload[off:off+4], uint32(len(docs)))
	off += 4
	for i := range docs {
		binary.LittleEndian.PutUint32(payload[off:off+4], docs[i].doc.ID)
		off += 4
		for _, v := range docs[i].vec {
			binary.LittleEndian.PutUint32(payload[off:off+4], math.Float32bits(v))
			off += 4
		}
	}
	return w.appendRecord(walOpUpsertBatch, payload)
}

func (w *vectorWAL) AppendDelete(deletes []uint32) error {
	if w == nil || w.f == nil || len(deletes) == 0 {
		return nil
	}
	payload := make([]byte, 4+len(deletes)*4)
	binary.LittleEndian.PutUint32(payload[0:4], uint32(len(deletes)))
	off := 4
	for _, id := range deletes {
		binary.LittleEndian.PutUint32(payload[off:off+4], id)
		off += 4
	}
	return w.appendRecord(walOpDeleteBatch, payload)
}

// Sync flushes buffered WAL writes to stable storage.
func (w *vectorWAL) Sync() error {
	if w == nil || w.f == nil {
		return nil
	}
	return w.f.Sync()
}

// Truncate resets the WAL to 0 bytes after a durable snapshot checkpoint.
func (w *vectorWAL) Truncate() error {
	if w == nil || w.f == nil {
		return nil
	}
	if err := w.f.Truncate(0); err != nil {
		return fmt.Errorf("truncate vector wal: %w", err)
	}
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek vector wal: %w", err)
	}
	return w.f.Sync()
}

func (w *vectorWAL) Close() error {
	if w == nil || w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// replayWAL applies any committed vector mutations recorded after the last
// snapshot. An incomplete or CRC-mismatched tail record (caused by a crash
// mid-write) stops replay cleanly and is truncated away.
func (he *HybridEngine) replayWAL(path string) (int, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("open wal for replay: %w", err)
	}
	defer f.Close()

	var validOffset int64
	replayed := 0
	var hdr [walHeaderSize]byte

	truncateTail := func(reason string, rerr error) {
		slog.Warn("wal: truncating incomplete tail record", "path", path, "offset", validOffset, "reason", reason, "error", rerr)
		_ = f.Truncate(validOffset)
		_ = f.Sync()
	}

	for {
		_, err := io.ReadFull(f, hdr[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			truncateTail("short header", err)
			break
		}
		if [4]byte(hdr[0:4]) != walRecordMagic {
			truncateTail("bad magic", nil)
			break
		}
		op := hdr[4]
		payloadLen := binary.LittleEndian.Uint32(hdr[5:9])
		wantCRC := binary.LittleEndian.Uint32(hdr[9:13])
		if payloadLen > maxWALRecordBytes {
			truncateTail("payload too large", nil)
			break
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(f, payload); err != nil {
			truncateTail("short payload", err)
			break
		}
		crc := crc32.NewIEEE()
		_, _ = crc.Write([]byte{op})
		_, _ = crc.Write(payload)
		if crc.Sum32() != wantCRC {
			truncateTail("crc mismatch", nil)
			break
		}

		if err := he.applyWALRecord(op, payload); err != nil {
			truncateTail("invalid record payload", err)
			break
		}
		validOffset += int64(walHeaderSize) + int64(payloadLen)
		replayed++
	}

	if replayed > 0 {
		he.gen.Add(1)
	}
	return replayed, nil
}

func (he *HybridEngine) applyWALRecord(op byte, payload []byte) error {
	switch op {
	case walOpUpsertBatch:
		if len(payload) < 8 {
			return errors.New("upsert payload too short")
		}
		off := 0
		numDeletes := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if numDeletes < 0 || off+numDeletes*4+4 > len(payload) {
			return errors.New("invalid delete count")
		}
		var deletes []uint32
		if numDeletes > 0 {
			deletes = make([]uint32, numDeletes)
			for i := 0; i < numDeletes; i++ {
				deletes[i] = binary.LittleEndian.Uint32(payload[off : off+4])
				off += 4
			}
		}
		numDocs := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		docStride := 4 + he.VecDim*4
		if numDocs < 0 || off+numDocs*docStride != len(payload) {
			return errors.New("invalid doc count or vector dimension")
		}
		he.removeVectors(deletes)
		vec := make([]float32, he.VecDim)
		for i := 0; i < numDocs; i++ {
			id := binary.LittleEndian.Uint32(payload[off : off+4])
			off += 4
			for d := 0; d < he.VecDim; d++ {
				vec[d] = math.Float32frombits(binary.LittleEndian.Uint32(payload[off : off+4]))
				off += 4
			}
			he.observeID(id)
			if err := he.restoreVector(id, vec); err != nil {
				return err
			}
		}
		return nil

	case walOpDeleteBatch:
		if len(payload) < 4 {
			return errors.New("delete payload too short")
		}
		numDeletes := int(binary.LittleEndian.Uint32(payload[0:4]))
		if numDeletes < 0 || 4+numDeletes*4 != len(payload) {
			return errors.New("invalid delete count")
		}
		deletes := make([]uint32, numDeletes)
		off := 4
		for i := 0; i < numDeletes; i++ {
			deletes[i] = binary.LittleEndian.Uint32(payload[off : off+4])
			off += 4
		}
		he.removeVectors(deletes)
		return nil

	default:
		return fmt.Errorf("unknown wal op %d", op)
	}
}
