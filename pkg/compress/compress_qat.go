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

/*
#cgo LDFLAGS: -ldl
#include "qat_lz4.h"
*/
import "C"

import (
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/hungys/go-lz4"
	"github.com/juicedata/juicefs/pkg/utils"
)

// LZ4 blocks of at least qatMinSize bytes (up to JFS_QAT_LZ4_MAX_KB, default
// 1 MiB) go to Intel QAT when JFS_QAT_LZ4=1. The output is a standard LZ4
// block, so data stays readable without QAT. Hosts without qatlib or QAT
// devices, failed requests, and instances that hang (JFS_QAT_LZ4_TIMEOUT_MS,
// default 1000) or keep failing all fall back to the software codec. When every
// QAT instance is busy, or QAT has recently been slower than software LZ4
// (JFS_QAT_LZ4_ADAPTIVE=0 disables the comparison), blocks go to software.
const qatMinSize = 64 << 10

var (
	qatWanted          = os.Getenv("JFS_QAT_LZ4") == "1"
	qatOnce            sync.Once
	qatComp, qatDecomp atomic.Bool
	logger             = utils.GetLogger("juicefs")
)

// qatInit runs in the background after the first LZ4 call: `juicefs mount -d`
// forks helper processes that never touch data and must not take QAT
// instances, and qatlib start-up takes seconds (DMA mappings), during which
// software LZ4 keeps serving.
func qatInit() {
	level := 1
	if v, err := strconv.Atoi(os.Getenv("JFS_QAT_LZ4_LEVEL")); err == nil {
		level = v
	}
	n := int(C.qlz4_init(C.int(level)))
	if n <= 0 {
		if n == -6 {
			logger.Warnf("QAT LZ4 unavailable (qatlib not installed), using software LZ4")
		} else {
			logger.Warnf("QAT LZ4 unavailable (init %d), using software LZ4", n)
		}
		return
	}
	qatComp.Store(true)
	// QAT does not decode every block liblz4 produces (those fall back to
	// software); JFS_QAT_LZ4_DECOMP=0 skips the attempt on volumes written by
	// software clients.
	qatDecomp.Store(os.Getenv("JFS_QAT_LZ4_DECOMP") != "0")
	logger.Infof("QAT LZ4 enabled: %d instances, level %d, decompress %v", n, level, qatDecomp.Load())
	if os.Getenv("JFS_QAT_LZ4_STATS") == "1" {
		go func() {
			for range time.Tick(30 * time.Second) {
				var s C.struct_qlz4_stats
				C.qlz4_get_stats(&s)
				logger.Infof("QAT LZ4 stats: compress ok %d (literals %d) fallback %d skipped %d, decompress ok %d fallback %d skipped %d, instances %d, busy %d, ns/KiB compress qat %d sw %d, decompress qat %d sw %d",
					s.comp_ok, s.comp_raw, s.comp_fallback, qatSkipped.Load(), s.decomp_ok, s.decomp_fallback, qatDecompSkipped.Load(), C.qlz4_live(),
					qatBusy.Load(), qatCompRoute.qat.Load(), qatCompRoute.sw.Load(), qatDecompRoute.qat.Load(), qatDecompRoute.sw.Load())
			}
		}()
	}
}

// qatLZ4Compress compresses src on QAT or, when QAT is busy or currently
// slower, on software LZ4; false leaves the block to the caller's software path.
func qatLZ4Compress(dst, src []byte) (int, bool) {
	if !qatWanted || len(src) < qatMinSize || len(dst) == 0 {
		return 0, false
	}
	qatOnce.Do(func() { go qatInit() })
	if !qatComp.Load() {
		return 0, false
	}
	if !qatProbe(src) {
		qatSkipped.Add(1)
		return 0, false
	}
	r, start := &qatCompRoute, time.Now()
	if r.useQAT() {
		n := int(C.qlz4_compress(unsafe.Pointer(&src[0]), C.int(len(src)), unsafe.Pointer(&dst[0]), C.int(len(dst))))
		if n > 0 {
			r.qat.add(start, len(src))
			return n, true
		}
		if n != C.QLZ4_BUSY {
			qatCheckLive()
			n, err := lz4.CompressDefault(src, dst)
			r.qat.add(start, len(src)) // a failed attempt costs QAT plus software
			return n, err == nil
		}
		qatBusy.Add(1)
		start = time.Now()
	}
	n, err := lz4.CompressDefault(src, dst)
	r.sw.add(start, len(src))
	return n, err == nil
}

var (
	qatAdaptive                  = os.Getenv("JFS_QAT_LZ4_ADAPTIVE") != "0"
	qatCompRoute, qatDecompRoute qatRoute
	qatBusy                      atomic.Uint64
)

// qatExplore: every qatExplore-th block measures the path not currently preferred.
const qatExplore = 32

// qatRoute keeps the recent cost (ns per KiB, moving average) of one direction
// on QAT and on software LZ4.
type qatRoute struct {
	calls   atomic.Uint64
	qat, sw qatCost
}

// useQAT picks the cheaper path; exploration alternates between both so a
// path that recovers or degrades is noticed.
func (r *qatRoute) useQAT() bool {
	if !qatAdaptive {
		return true
	}
	c := r.calls.Add(1)
	if c%qatExplore == 0 {
		return c%(2*qatExplore) == 0
	}
	q, s := r.qat.Load(), r.sw.Load()
	return q == 0 || s == 0 || q <= s
}

type qatCost struct{ atomic.Int64 }

// add folds one sample in with weight 1/8; racing updates may drop a sample.
func (c *qatCost) add(start time.Time, n int) {
	x := int64(time.Since(start)) << 10 / int64(n)
	if old := c.Load(); old != 0 {
		x = old + (x-old)/8
	}
	c.Store(x)
}

// qatCheckLive turns QAT off for good once every instance has been retired.
func qatCheckLive() {
	if C.qlz4_live() == 0 && qatComp.Swap(false) {
		qatDecomp.Store(false)
		logger.Warnf("QAT LZ4: no usable QAT instance left (hung or failing), using software LZ4")
	}
}

const qatProbeSize = 1 << 10

var (
	qatProbeOn       = os.Getenv("JFS_QAT_LZ4_PROBE") != "0"
	qatSkipped       atomic.Uint64
	qatDecompSkipped atomic.Uint64
)

// qatProbe reports whether src looks compressible, from software LZ4 on two
// 1 KiB samples. Incompressible blocks cost more on QAT (DMA copies, polling)
// than on software LZ4, which skips through them quickly.
func qatProbe(src []byte) bool {
	if !qatProbeOn {
		return true
	}
	var buf [qatProbeSize + qatProbeSize/255 + 16]byte
	for _, off := range []int{len(src)/4 - qatProbeSize/2, len(src)/4*3 - qatProbeSize/2} {
		n, err := lz4.CompressDefault(src[off:off+qatProbeSize], buf[:])
		if err == nil && n > 0 && n < qatProbeSize*15/16 {
			return true
		}
	}
	return false
}

func qatLZ4Decompress(dst, src []byte) (int, bool) {
	if !qatWanted || len(dst) < qatMinSize || len(src) == 0 {
		return 0, false
	}
	qatOnce.Do(func() { go qatInit() })
	if !qatDecomp.Load() {
		return 0, false
	}
	// Barely compressed blocks are mostly literals: software decoding is a near memcpy.
	if qatProbeOn && len(src) >= len(dst)/16*15 {
		qatDecompSkipped.Add(1)
		return 0, false
	}
	r, start := &qatDecompRoute, time.Now()
	if r.useQAT() {
		n := int(C.qlz4_decompress(unsafe.Pointer(&src[0]), C.int(len(src)), unsafe.Pointer(&dst[0]), C.int(len(dst))))
		// JuiceFS decodes whole blocks into exact-size buffers; anything short is redone in software.
		if n == len(dst) {
			r.qat.add(start, len(dst))
			return n, true
		}
		if n != C.QLZ4_BUSY {
			if n < 0 {
				qatCheckLive()
			}
			n, err := lz4.DecompressSafe(src, dst)
			r.qat.add(start, len(dst))
			return n, err == nil
		}
		qatBusy.Add(1)
		start = time.Now()
	}
	n, err := lz4.DecompressSafe(src, dst)
	r.sw.add(start, len(dst))
	return n, err == nil
}
