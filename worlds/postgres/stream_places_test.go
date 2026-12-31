package postgresworld

import (
	"strconv"
	"testing"
	"time"
)

// TestStreamPlacesAreBounded checks the places remembered stay under their
// limit, and that those of old walks are removed.
func TestStreamPlacesAreBounded(t *testing.T) {
	var places streamPlaces
	id := "chnk_1"
	keep := func(key string) {
		for index := range 100 {
			start := places.at(key, index)
			if !places.keep(key, start, streamTail{last: id, chunks: 100, known: true}, streamPlace{index, &id}, streamPlace{index + 1, &id}) {
				t.Fatal("a place that holds was refused")
			}
		}
	}
	held := func() int {
		count := len(places.walks)
		for _, walk := range places.walks {
			count += len(walk.before)
		}
		return count
	}
	for stream := range 200 {
		keep(strconv.Itoa(stream))
	}
	if places.count != held() || places.count != maxStreamPlaces {
		t.Fatalf("%d places are counted and %d held, of at most %d", places.count, held(), maxStreamPlaces)
	}
	for _, walk := range places.walks {
		walk.began = walk.began.Add(-streamPlacesAge)
	}
	places.pruned = time.Time{}
	if start := places.at("0", 50); start.walk != nil || start.skip != 50 {
		t.Fatalf("a read goes on from an old walk: %+v", start)
	}
	keep("new")
	if len(places.walks) != 1 || places.count != held() {
		t.Fatalf("%d walks are kept and %d places counted, %d held", len(places.walks), places.count, held())
	}
}
