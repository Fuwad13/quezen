package live

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestGroupRebuildsWhenASharedCallIsTooOld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group[int]
		release := make(chan struct{})
		first := make(chan int, 1)
		go func() {
			v, _ := g.Do(1, 5, func() (int, int64, error) {
				<-release
				return 5, 5, nil
			})
			first <- v
		}()
		synctest.Wait()

		var calls atomic.Int64
		results := make([]int, 10)
		var wg sync.WaitGroup
		for i := range results {
			wg.Go(func() {
				results[i], _ = g.Do(1, 6, func() (int, int64, error) {
					calls.Add(1)
					time.Sleep(time.Second)
					return 6, 6, nil
				})
			})
		}
		synctest.Wait()
		if n := calls.Load(); n != 0 {
			t.Fatalf("rebuilds = %d while one was running, want 0", n)
		}
		close(release)
		wg.Wait()

		if v := <-first; v != 5 {
			t.Fatalf("first caller = %d, want 5", v)
		}
		for i, v := range results {
			if v != 6 {
				t.Fatalf("caller %d for version 6 = %d, want 6", i, v)
			}
		}
		if n := calls.Load(); n != 1 {
			t.Fatalf("rebuilds for version 6 = %d, want 1", n)
		}
	})
}

func TestGroupSharesErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g Group[int]
		boom := errors.New("boom")
		release := make(chan struct{})
		go func() {
			_, _ = g.Do(1, 5, func() (int, int64, error) {
				<-release
				return 0, 0, boom
			})
		}()
		synctest.Wait()

		got := make(chan error, 1)
		go func() {
			_, err := g.Do(1, 6, func() (int, int64, error) { return 6, 6, nil })
			got <- err
		}()
		synctest.Wait()
		close(release)
		if err := <-got; !errors.Is(err, boom) {
			t.Fatalf("error = %v, want the shared one", err)
		}
	})
}

func TestGroupReturnsItsOwnCallWhateverTheVersion(t *testing.T) {
	var g Group[int]
	calls := 0
	v, err := g.Do(1, 9, func() (int, int64, error) {
		calls++
		return 5, 5, nil
	})
	if v != 5 || err != nil || calls != 1 {
		t.Fatalf("result = %d, %v after %d calls; want 5 after 1", v, err, calls)
	}
}
