/*
 * SPDX-License-Identifier: Apache-2.0
 */

package table

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/s2"
	"github.com/stretchr/testify/require"

	"github.com/dgraph-io/badger/v4/fb"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/badger/v4/y"
	"github.com/dgraph-io/ristretto/v2"
	"github.com/dgraph-io/ristretto/v2/z"
)

type tableKind struct {
	codec  options.CompressionType
	cipher string
}

func (k tableKind) String() string { return fmt.Sprintf("codec=%d/cipher=%s", k.codec, k.cipher) }

func (k tableKind) options(t testing.TB) Options {
	opts := Options{BlockSize: 4 << 10, BloomFalsePositive: 0.01, TableSize: 4 << 20,
		Compression: k.codec, ZSTDCompressionLevel: 1}
	switch k.cipher {
	case "aes":
		opts.DataKey = &pb.DataKey{Data: bytes.Repeat([]byte{7}, 32)}
	case "xchacha":
		opts.DataKey = &pb.DataKey{Data: bytes.Repeat([]byte{7}, 32),
			EncryptionAlgo: pb.EncryptionAlgo_xchacha20_poly1305}
	}
	if opts.DataKey != nil {
		cache, err := ristretto.NewCache(&ristretto.Config[uint64, *fb.TableIndex]{
			NumCounters: 1000, MaxCost: 1 << 20, BufferItems: 64})
		require.NoError(t, err)
		t.Cleanup(cache.Close)
		opts.IndexCache = cache
	}
	return opts
}

func forEachTableKind(run func(tableKind)) {
	for _, codec := range []options.CompressionType{options.None, options.Snappy, options.ZSTD, options.NornicColumnar} {
		for _, cipher := range []string{"none", "aes", "xchacha"} {
			run(tableKind{codec, cipher})
		}
	}
}

func numberedKey(i int) []byte {
	return y.KeyWithTs(binary.BigEndian.AppendUint64([]byte("key/"), uint64(i)), 1)
}

// halfRandomValue returns size bytes, the first of them random and the others zero.
func halfRandomValue(rng *rand.Rand, size, random int) y.ValueStruct {
	value := make([]byte, size)
	rng.Read(value[:random])
	return y.ValueStruct{Value: value}
}

// liveMemory returns the memory in use, also what a build with jemalloc has outside of the heap.
func liveMemory() int {
	runtime.GC()
	runtime.GC() // Two cycles empty a sync.Pool.
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int(m.HeapAlloc) + int(z.NumAllocBytes())
}

// A finished table takes about as much memory as its file has bytes.
func TestFinishedTableMemory(t *testing.T) {
	forEachTableKind(func(kind tableKind) {
		for _, random := range []int{300, 1000} {
			t.Run(fmt.Sprintf("%s/random=%d", kind, random), func(t *testing.T) {
				rng := rand.New(rand.NewSource(1))
				b := NewTableBuilder(kind.options(t))
				for i := range 6000 {
					b.Add(numberedKey(i), halfRandomValue(rng, 1000, random), 0)
				}
				bd := b.Done()
				size, limit := bd.Size, bd.Size*3/2
				if kind.codec == options.None && kind.cipher == "none" {
					limit = size * 7 / 4 // The raw blocks are the records, with the room they were given.
				}
				// Compare with and without the table, as the compressors keep memory of their own.
				finished := liveMemory()
				runtime.KeepAlive(bd)
				b.Close()
				held := finished - liveMemory()
				require.LessOrEqual(t, held, limit, "for a file of %d bytes", size)
				require.Greater(t, held, size*3/4, "for a file of %d bytes", size)
			})
		}
	})
}

func TestBufferClass(t *testing.T) {
	lengths := make(map[int]int)
	for size := 1; size <= math.MaxUint32; size += 1 + size/100 {
		class, length := bufferClass(size)
		require.GreaterOrEqual(t, length, size)
		require.LessOrEqual(t, length, max(size+size/4, 8))
		require.Less(t, class, len(freeBuffers))
		again, same := bufferClass(length)
		require.Equal(t, []int{class, length}, []int{again, same}, "a buffer goes back where it came from")
		if known, ok := lengths[class]; ok {
			require.Equal(t, known, length)
		}
		lengths[class] = length
	}
}

// Builders side by side share the buffers of their raw blocks. Every table must still hold
// its own entries, and each record what the codec makes of that block alone.
func TestTablesFromSharedBuffers(t *testing.T) {
	sizes := []int{0, 20, 700, 3000, 5000, 40 << 10, 256 << 10}
	build := func(kind tableKind, seed int64) ([]byte, []y.ValueStruct) {
		rng := rand.New(rand.NewSource(seed))
		b := NewTableBuilder(kind.options(t))
		defer b.Close()
		var values []y.ValueStruct
		for i := range 400 {
			size := sizes[rng.Intn(len(sizes)-1)]
			if i%97 == 0 {
				size = sizes[len(sizes)-1]
			}
			values = append(values, halfRandomValue(rng, size, size/3))
			b.Add(numberedKey(i), values[i], 0)
		}
		return b.Finish(), values
	}
	check := func(kind tableKind, seed int64) error {
		data, values := build(kind, seed)
		opts := kind.options(t)
		tbl, err := OpenInMemoryTable(data, 1, &opts)
		if err != nil {
			return err
		}
		if err := tbl.VerifyChecksum(); err != nil {
			return err
		}
		it := tbl.NewIterator(NOCACHE)
		defer it.Close()
		n := 0
		for it.Rewind(); it.Valid(); it.Next() {
			if !bytes.Equal(it.Key(), numberedKey(n)) || !bytes.Equal(it.Value().Value, values[n].Value) {
				return fmt.Errorf("entry %d differs", n)
			}
			n++
		}
		if n != len(values) {
			return fmt.Errorf("%d entries of %d", n, len(values))
		}
		if kind.cipher != "none" {
			return nil // A fresh nonce makes each record different.
		}
		plain := tableKind{codec: options.None, cipher: "none"}
		plainData, _ := build(plain, seed)
		plainOpts := plain.options(t)
		raw, err := OpenInMemoryTable(plainData, 2, &plainOpts)
		if err != nil {
			return err
		}
		if raw.offsetsLength() != tbl.offsetsLength() {
			return fmt.Errorf("%d blocks, %d without compression", tbl.offsetsLength(), raw.offsetsLength())
		}
		for i := range raw.offsetsLength() {
			block, err := blockBytes(raw, i)
			if err != nil {
				return err
			}
			switch kind.codec {
			case options.Snappy:
				block = s2.EncodeSnappy(nil, block)
			case options.ZSTD:
				block, err = y.ZSTDCompress(nil, block, 1)
			case options.NornicColumnar:
				block, err = compressColumnarBlock(block, 1)
			}
			if err != nil {
				return err
			}
			if record, err := blockBytes(tbl, i); err != nil || !bytes.Equal(block, record) {
				return fmt.Errorf("record %d differs, error %v", i, err)
			}
		}
		return nil
	}
	var wg sync.WaitGroup
	forEachTableKind(func(kind tableKind) {
		for seed := range int64(3) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := check(kind, seed); err != nil {
					t.Errorf("%s seed %d: %v", kind, seed, err)
				}
			}()
		}
	})
	wg.Wait()
}

func blockBytes(tbl *Table, i int) ([]byte, error) {
	index, err := tbl.readTableIndex()
	if err != nil {
		return nil, err
	}
	var offset fb.BlockOffset
	if !index.Offsets(&offset, i) {
		return nil, fmt.Errorf("no block %d", i)
	}
	return tbl.read(int(offset.Offset()), int(offset.Len()))
}

// Close may come in the middle of a build, after a failed write and after the table was
// written, where it finds the builder closed.
func TestCloseBuilder(t *testing.T) {
	forEachTableKind(func(kind tableKind) {
		t.Run(kind.String(), func(t *testing.T) {
			opts := kind.options(t)
			fill := func() *Builder {
				rng := rand.New(rand.NewSource(1))
				b := NewTableBuilder(opts)
				for i := range 500 {
					b.Add(numberedKey(i), halfRandomValue(rng, 1000, 300), 0)
				}
				return b
			}
			goroutines := runtime.NumGoroutine()
			abandoned := fill()
			abandoned.Close()
			for range 500 { // A goroutine ends shortly after it has reported that it is done.
				if runtime.NumGoroutine() <= goroutines {
					break
				}
				time.Sleep(time.Millisecond)
			}
			require.LessOrEqual(t, runtime.NumGoroutine(), goroutines)
			abandoned.Close()

			dir, written := t.TempDir(), fill()
			tbl, err := CreateTable(filepath.Join(dir, "000001.sst"), written)
			require.NoError(t, err)
			defer func() { require.NoError(t, tbl.DecrRef()) }()
			require.Nil(t, written.blockList)
			written.Close()
			require.NoError(t, tbl.VerifyChecksum())

			refused := fill()
			_, err = CreateTable(filepath.Join(dir, "missing", "000002.sst"), refused)
			require.Error(t, err)
			refused.Close()
			require.Nil(t, refused.blockList)
		})
	})
}

// The goroutines of a builder follow the limit of the process, for every codec.
func TestBuilderGoroutinesFollowGOMAXPROCS(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	forEachTableKind(func(kind tableKind) {
		opts := kind.options(t)
		before := runtime.NumGoroutine()
		b := NewTableBuilder(opts)
		require.LessOrEqual(t, runtime.NumGoroutine()-before, 2, kind)
		b.Close()
	})
}

// BenchmarkBuilderTable builds tables of 4 MiB input one after the other, like a compaction.
func BenchmarkBuilderTable(b *testing.B) {
	for _, codec := range []options.CompressionType{options.None, options.Snappy, options.ZSTD} {
		for _, shape := range []struct{ size, random int }{{64, 20}, {1 << 10, 320}, {1 << 10, 1 << 10}, {16 << 10, 4 << 10}, {16 << 10, 16 << 10}} {
			b.Run(fmt.Sprintf("codec=%d/value=%d/random=%d", codec, shape.size, shape.random), func(b *testing.B) {
				opts := tableKind{codec: codec}.options(b)
				rng := rand.New(rand.NewSource(7))
				values := make([]y.ValueStruct, 64)
				for i := range values {
					values[i] = halfRandomValue(rng, shape.size, shape.random)
				}
				keys := make([][]byte, (4<<20)/shape.size)
				for i := range keys {
					keys[i] = numberedKey(i)
				}
				b.SetBytes(4 << 20)
				b.ReportAllocs()
				for b.Loop() {
					builder := NewTableBuilder(opts)
					for i, key := range keys {
						builder.Add(key, values[i%len(values)], 0)
					}
					builder.Done()
					builder.Close()
				}
			})
		}
	}
}
