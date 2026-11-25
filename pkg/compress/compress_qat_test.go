//go:build qat

/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package compress

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/hungys/go-lz4"
)

func qatOrSkip(t testing.TB) {
	qatWanted = true
	qatAdaptive = false // tests expect QAT to take every eligible block
	qatOnce.Do(qatInit)
	if !qatComp.Load() {
		t.Skip("no usable QAT compression instance")
	}
}

// Text-like data with long repeats and a zero run, so every LZ4 sequence type
// and hardware block boundary shows up.
func qatTestData(size int) []byte {
	words := []string{"juicefs ", "chunk ", "slice ", "block ", "object ", "storage ", "metadata ", "\n"}
	r := rand.New(rand.NewSource(int64(size)))
	var b bytes.Buffer
	for b.Len() < size {
		switch r.Intn(10) {
		case 0:
			b.Write(make([]byte, r.Intn(4096)))
		case 1:
			if b.Len() > 0 {
				off := r.Intn(b.Len())
				b.Write(b.Bytes()[off : off+r.Intn(b.Len()-off)%2048])
			}
		default:
			b.WriteString(words[r.Intn(len(words))])
		}
	}
	return b.Bytes()[:size]
}

func TestQATLZ4Interop(t *testing.T) {
	qatOrSkip(t)
	// blocks above 1 MiB are split into several requests
	for _, size := range []int{qatMinSize, 1 << 20, 4 << 20, 3<<20 + 12345} {
		qatRoundTrip(t, qatTestData(size))
	}
}

// Random data is left to software LZ4 by the probe; forced onto QAT
// it comes back as hundreds of all-literal blocks and must be stored as
// literals, not fall back to software.
func TestQATLZ4Incompressible(t *testing.T) {
	qatOrSkip(t)
	r := rand.New(rand.NewSource(1))
	defer func() { qatProbeOn = true }()
	for _, size := range []int{256 << 10, 1 << 20, 4 << 20} {
		src := make([]byte, size)
		r.Read(src)
		dst := make([]byte, lz4.CompressBound(size))
		qatProbeOn = true
		if _, ok := qatLZ4Compress(dst, src); ok {
			t.Fatalf("size %d: random data should be left to software LZ4", size)
		}
		qatProbeOn = false
		qatRoundTrip(t, src)
		// compressible runs 512 KiB apart: > 128 all-literal hardware blocks in
		// a row must still merge (MAX_SEGS)
		for off := 0; off+16384 <= size; off += 512 << 10 {
			copy(src[off:off+16384], qatTestData(16384))
		}
		if n, ok := qatLZ4Compress(dst, src); !ok || n >= size {
			t.Fatalf("size %d: mixed data should be merged, not stored: n=%d ok=%v", size, n, ok)
		}
		qatRoundTrip(t, src)
	}
	qatProbeOn = true
	if !qatProbe(qatTestData(1 << 20)) {
		t.Fatal("compressible data should go to QAT")
	}
}

func qatRoundTrip(t *testing.T, src []byte) {
	t.Helper()
	size := len(src)
	dst := make([]byte, lz4.CompressBound(size))
	n, ok := qatLZ4Compress(dst, src)
	if !ok {
		t.Fatalf("size %d: QAT compression failed", size)
	}
	// The output must be a standard LZ4 block that software clients can read.
	out := make([]byte, size)
	m, err := lz4.DecompressSafe(dst[:n], out)
	if err != nil || m != size || !bytes.Equal(out, src) {
		t.Fatalf("size %d: liblz4 cannot decode QAT output: n=%d err=%v", size, m, err)
	}
}

func TestQATLZ4SmallBlocksUseSoftware(t *testing.T) {
	qatOrSkip(t)
	src := qatTestData(qatMinSize - 1)
	if _, ok := qatLZ4Compress(make([]byte, len(src)*2), src); ok {
		t.Fatal("blocks below qatMinSize should not be sent to QAT")
	}
	testCompress(t, NewCompressor("lz4"))
}

// The cheaper path takes every block except one in 2*qatExplore, which
// measures the other one.
func TestQATRoute(t *testing.T) {
	saved := qatAdaptive
	qatAdaptive = true
	defer func() { qatAdaptive = saved }()
	count := func(r *qatRoute) (n int) {
		for i := 0; i < 64*qatExplore; i++ {
			if r.useQAT() {
				n++
			}
		}
		return
	}
	var r qatRoute
	if n := count(&r); n != 64*qatExplore-32 {
		t.Fatalf("no measurements yet: QAT took %d blocks, want all but software probes", n)
	}
	r.qat.Store(1000)
	r.sw.Store(100)
	if n := count(&r); n != 32 {
		t.Fatalf("QAT slower: QAT took %d blocks, want only its 32 probes", n)
	}
	r.qat.Store(50)
	if n := count(&r); n != 64*qatExplore-32 {
		t.Fatalf("QAT faster: QAT took %d blocks, want all but 32 software probes", n)
	}
}

// Software vs QAT LZ4 compression on any file cut into 1 MiB and 4 MiB (the default
// --block-size) blocks, as JuiceFS stores them:
//
//	PAYLOAD=<file> go test -tags qat -run '^$' -bench QATLZ4Corpus -cpu 1,16 ./pkg/compress
func BenchmarkQATLZ4Corpus(b *testing.B) {
	data, err := os.ReadFile(os.Getenv("PAYLOAD"))
	if err != nil || len(data) < 4<<20 {
		b.Skip("set PAYLOAD to a file of at least 4 MiB")
	}
	qatOrSkip(b)
	for _, bs := range []int{1 << 20, 4 << 20} {
		blocks := make([][]byte, len(data)/bs)
		for i := range blocks {
			blocks[i] = data[i*bs : (i+1)*bs]
		}
		for _, c := range []struct {
			name     string
			compress func(dst, src []byte) (int, error)
		}{
			{"sw", func(dst, src []byte) (int, error) { return lz4.CompressDefault(src, dst) }},
			{"qat", LZ4{}.Compress},
		} {
			total := 0
			dst := make([]byte, lz4.CompressBound(bs))
			for _, blk := range blocks {
				n, err := c.compress(dst, blk)
				if err != nil {
					b.Fatal(err)
				}
				total += n
			}
			ratio := float64(len(blocks)*bs) / float64(total)
			b.Run(fmt.Sprintf("%dM/%s", bs>>20, c.name), func(b *testing.B) {
				qatCorpusRun(b, bs, len(blocks), ratio, func(i int, buf []byte) error {
					_, err := c.compress(buf, blocks[i])
					return err
				})
			})
		}
	}
}

// Reports throughput (MB/s), process CPU per block and the compression ratio.
func qatCorpusRun(b *testing.B, bs, nblocks int, ratio float64, op func(i int, buf []byte) error) {
	var next atomic.Int64
	var ru0, ru1 syscall.Rusage
	b.SetBytes(int64(bs))
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru0)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		buf := make([]byte, lz4.CompressBound(bs))
		for pb.Next() {
			if err := op(int(next.Add(1))%nblocks, buf); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru1)
	cpu := syscall.TimevalToNsec(ru1.Utime) - syscall.TimevalToNsec(ru0.Utime) +
		syscall.TimevalToNsec(ru1.Stime) - syscall.TimevalToNsec(ru0.Stime)
	b.ReportMetric(float64(cpu)/float64(b.N), "cpu-ns/op")
	b.ReportMetric(ratio, "ratio")
}
