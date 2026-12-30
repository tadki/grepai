package mcp

import (
	"log"
	"time"

	"github.com/yoanbernabeu/grepai/search"
)

// logSearchTiming emits the single greppable timing line for one grepai_search
// request through the standard logger (stderr with timestamp). Segments that
// never ran are reported as 0; total_ms covers the whole handler invocation.
func logSearchTiming(mode string, start time.Time, t search.Timings) {
	log.Printf("grepai_search_timing mode=%s embed_ms=%d dense_ms=%d lexical_ms=%d fallback_ms=%d total_ms=%d",
		mode, t.Embed.Milliseconds(), t.Dense.Milliseconds(), t.Lexical.Milliseconds(),
		t.Fallback.Milliseconds(), time.Since(start).Milliseconds())
}
