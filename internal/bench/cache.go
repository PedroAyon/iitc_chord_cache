package bench

import (
	"fmt"
	"math/rand"
	"os"
	"text/tabwriter"
	"time"

	"chord/internal/chord"
	"chord/internal/utils"
)

// CacheConfig drives an in-process comparison of the cache policies: no cluster,
// only the stores, replaying the same key sequence the way a node uses its cache.
type CacheConfig struct {
	Keys       int     `json:"keys"`
	Capacities []int   `json:"capacities"`
	Requests   int     `json:"requests"`
	ZipfS      float64 `json:"zipf_s"`
	Seed       int64   `json:"seed"`
	Out        string  `json:"-"`
}

type CacheResult struct {
	Policy       string  `json:"policy"`
	Distribution string  `json:"distribution"`
	Capacity     int     `json:"capacity"`
	Requests     int     `json:"requests"`
	Hits         int     `json:"hits"`
	HitRatePct   float64 `json:"hit_rate_pct"`
	NsPerOp      float64 `json:"ns_per_op"`
	AvgSize      float64 `json:"avg_size"`
	MaxSize      int     `json:"max_size"`
}

// sizeSampleEvery is how many requests pass between two Size() samples.
const sizeSampleEvery = 1000

type CacheReport struct {
	Config  CacheConfig   `json:"config"`
	Results []CacheResult `json:"results"`
}

func RunCaches(cfg CacheConfig) error {
	keys := make([]string, cfg.Keys)
	for i := range keys {
		keys[i] = string(chord.IDBytes(chord.HashID(utils.FileName(i))))
	}

	report := CacheReport{Config: cfg}
	for _, dist := range []string{"uniform", "zipf"} {
		seq := keySequence(dist, cfg)
		for _, capacity := range cfg.Capacities {
			for _, policy := range chord.CachePolicyNames() {
				r, err := runCache(policy, keys, seq, capacity)
				if err != nil {
					return err
				}
				r.Distribution = dist
				report.Results = append(report.Results, r)
			}
		}
	}
	printCacheResults(cfg, report.Results)
	return save(cfg.Out, report)
}

func keySequence(dist string, cfg CacheConfig) []int {
	r := rand.New(rand.NewSource(cfg.Seed))
	zipf := rand.NewZipf(r, cfg.ZipfS, 1, uint64(cfg.Keys-1))
	seq := make([]int, cfg.Requests)
	for i := range seq {
		if dist == "zipf" {
			seq[i] = int(zipf.Uint64())
		} else {
			seq[i] = r.Intn(cfg.Keys)
		}
	}
	return seq
}

// runCache replays seq like GetFile does: look the key up and, on a miss, store its owner.
func runCache(policy string, keys []string, seq []int, capacity int) (CacheResult, error) {
	newStore, err := chord.CachePolicy(policy)
	if err != nil {
		return CacheResult{}, err
	}
	store, err := newStore(capacity, 0)
	if err != nil {
		return CacheResult{}, fmt.Errorf("%s: %w", policy, err)
	}
	defer store.Close()

	hits, samples, sizeSum, maxSize := 0, 0, 0, 0
	start := time.Now()
	for i, k := range seq {
		key := keys[k]
		if _, ok := store.Get(key); ok {
			hits++
		} else {
			store.Set(key, "owner")
		}
		if i%sizeSampleEvery == sizeSampleEvery-1 {
			size := store.Size()
			samples++
			sizeSum += size
			maxSize = max(maxSize, size)
		}
	}
	elapsed := time.Since(start)

	r := CacheResult{
		Policy:     policy,
		Capacity:   capacity,
		Requests:   len(seq),
		Hits:       hits,
		HitRatePct: 100 * float64(hits) / float64(len(seq)),
		NsPerOp:    float64(elapsed.Nanoseconds()) / float64(len(seq)),
		MaxSize:    maxSize,
	}
	if samples > 0 {
		r.AvgSize = float64(sizeSum) / float64(samples)
	}
	return r, nil
}

func printCacheResults(cfg CacheConfig, results []CacheResult) {
	fmt.Printf("%d keys, %d requests per run\n\n", cfg.Keys, cfg.Requests)
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "DISTRIBUTION\tCAPACITY\tPOLICY\tHIT RATE\tAVG SIZE\tMAX SIZE\tNS/OP")
	for _, r := range results {
		fmt.Fprintf(w, "%s\t%d\t%s\t%.2f %%\t%.1f\t%d\t%.1f\n",
			r.Distribution, r.Capacity, r.Policy, r.HitRatePct, r.AvgSize, r.MaxSize, r.NsPerOp)
	}
	w.Flush()
}
