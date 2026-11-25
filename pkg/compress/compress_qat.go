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
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/hungys/go-lz4"
	"github.com/juicedata/juicefs/pkg/utils"
)

// LZ4 compression of blocks of at least qatMinSize bytes goes to Intel QAT
// (JFS_QAT_LZ4=0 turns it off); blocks above 1 MiB are sent as several
// requests. The output is a standard LZ4 block, so data stays readable without
// QAT. Decompression stays on software LZ4, which is already fast (GB/s per
// core). Hosts without qatlib or QAT devices use software LZ4. When every QAT
// instance is busy, or QAT has recently been slower than software LZ4, blocks
// go to software.
const qatMinSize = 64 << 10

var (
	qatWanted = os.Getenv("JFS_QAT_LZ4") != "0"
	qatOnce   sync.Once
	qatComp   atomic.Bool
	logger    = utils.GetLogger("juicefs")
)

// qatInit runs in the background after the first LZ4 call: `juicefs mount -d`
// forks helper processes that never touch data and must not take QAT
// instances, and qatlib start-up takes seconds (DMA mappings), during which
// software LZ4 keeps serving.
func qatInit() {
	n := int(C.qlz4_init(1))
	if n <= 0 {
		if n == -6 {
			logger.Warnf("QAT LZ4 unavailable (qatlib not installed), using software LZ4")
		} else {
			logger.Warnf("QAT LZ4 unavailable (init %d), using software LZ4", n)
		}
		return
	}
	qatComp.Store(true)
	logger.Infof("QAT LZ4 enabled: %d instances", n)
	if os.Getenv("JFS_QAT_LZ4_STATS") == "1" {
		go func() {
			for range time.Tick(30 * time.Second) {
				var s C.struct_qlz4_stats
				C.qlz4_get_stats(&s)
				logger.Infof("QAT LZ4 stats: compress ok %d (literals %d) fallback %d skipped %d, instances %d, busy %d, ns/KiB qat %d sw %d",
					s.comp_ok, s.comp_raw, s.comp_fallback, qatSkipped.Load(), C.qlz4_live(),
					qatBusy.Load(), qatCompRoute.qat.Load(), qatCompRoute.sw.Load())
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
	qatAdaptive  = true // tests turn it off to force QAT
	qatCompRoute qatRoute
	qatBusy      atomic.Uint64
)

// qatExplore: every qatExplore-th block measures the path not currently preferred.
const qatExplore = 32

// qatRoute keeps the recent cost (ns per KiB, moving average) of compression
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
		logger.Warnf("QAT LZ4: no usable QAT instance left (hung or failing), using software LZ4")
	}
}

const qatProbeSize = 1 << 10

var (
	qatProbeOn = true // tests turn it off to force QAT
	qatSkipped atomic.Uint64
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
