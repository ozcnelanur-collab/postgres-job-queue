package lease

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// fakeAPI veritabanısız runner testleri için: tek iş verir, heartbeat'e hbErr döner.
// lease ve hb claim cevabında runner'a giden süreler.
type fakeAPI struct {
	lease, hb time.Duration
	hbErr     error
	finished  atomic.Bool
	claimed   atomic.Bool
}

func (f *fakeAPI) Claim(context.Context, string) (Attempt, bool, error) {
	if f.claimed.Swap(true) {
		return Attempt{}, false, nil
	}
	return Attempt{ID: 1, JobID: 1, Number: 1, Lease: f.lease, HeartbeatEvery: f.hb}, true, nil
}
func (f *fakeAPI) Heartbeat(context.Context, int64) error { return f.hbErr }
func (f *fakeAPI) Finish(context.Context, int64, string) error {
	f.finished.Store(true)
	return nil
}

// blockUntilDone uzun süren bir işi taklit eder: yalnız ctx iptal edilince döner.
func blockUntilDone(ctx context.Context, _ Attempt) (string, error) {
	<-ctx.Done()
	return "", ctx.Err()
}

func TestRunner_StopsItselfWhenHeartbeatsFail(t *testing.T) {
	api := &fakeAPI{lease: 600 * time.Millisecond, hb: 100 * time.Millisecond, hbErr: errors.New("ağ hatası")}
	r := &Runner{ID: "A", API: api, SafetyMargin: 150 * time.Millisecond,
		Work: blockUntilDone}

	start := time.Now()
	_, err := r.RunOne(context.Background())
	took := time.Since(start)

	if !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("err = %v, ErrLeaseExpired bekleniyordu", err)
	}
	if api.finished.Load() {
		t.Fatal("lease dolan runner finish göndermemeli")
	}
	// Lease − pay = 450 ms; runner lease'ten (600 ms) önce durmuş olmalı.
	if took < 400*time.Millisecond || took >= 600*time.Millisecond {
		t.Fatalf("runner %v sonra durdu, 450 ms civarı bekleniyordu", took)
	}
}

// hangingAPI ağın koptuğu anı taklit eder: ilk heartbeat başarılı, sonrakiler hata dönmez,
// ctx bitene kadar askıda kalır (gerçekte TCP bağlantısı cevapsız beklerken olan şey).
type hangingAPI struct {
	fakeAPI
	calls        atomic.Int32
	firstHbStart atomic.Int64 // ilk (başarılı) heartbeat'in gönderildiği an
}

func (h *hangingAPI) Heartbeat(ctx context.Context, _ int64) error {
	if h.calls.Add(1) == 1 {
		h.firstHbStart.Store(time.Now().UnixNano())
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

// Heartbeat askıda kalınca runner yine kendi süresinde (son başarılı heartbeat + Lease − SafetyMargin)
// durmalı; API'nin lease'i dolmadan, yani iş başka runner'a verilmeden önce.
// Hata dönen heartbeat'i deneyen yukarıdaki test bu durumu görmüyordu.
func TestRunner_StopsInTimeWhenHeartbeatHangs(t *testing.T) {
	const (
		lease  = 600 * time.Millisecond
		hb     = 200 * time.Millisecond
		margin = 100 * time.Millisecond
	)
	for round := range 10 {
		api := &hangingAPI{fakeAPI: fakeAPI{lease: lease, hb: hb}}
		r := &Runner{ID: "A", API: api, SafetyMargin: margin, Work: blockUntilDone}

		_, err := r.RunOne(context.Background())
		stoppedAt := time.Now()

		if !errors.Is(err, ErrLeaseExpired) {
			t.Fatalf("tur %d: err = %v, ErrLeaseExpired bekleniyordu", round, err)
		}
		// Son başarılı heartbeat'ten sonra geçen süre: lease − pay (500 ms) civarı olmalı,
		// API'nin lease'ine (600 ms) asla ulaşmamalı.
		sinceLastOK := stoppedAt.Sub(time.Unix(0, api.firstHbStart.Load()))
		if sinceLastOK < lease-margin-20*time.Millisecond || sinceLastOK >= lease {
			t.Fatalf("tur %d: runner son başarılı heartbeat'ten %v sonra durdu; %v civarı ve %v'den önce bekleniyordu",
				round, sinceLastOK, lease-margin, lease)
		}
	}
}

func TestRunner_StopsOn409(t *testing.T) {
	api := &fakeAPI{lease: 5 * time.Second, hb: 50 * time.Millisecond, hbErr: ErrStale}
	r := &Runner{ID: "A", API: api, SafetyMargin: time.Second,
		Work: blockUntilDone}

	start := time.Now()
	_, err := r.RunOne(context.Background())

	if !errors.Is(err, ErrStale) {
		t.Fatalf("err = %v, ErrStale bekleniyordu", err)
	}
	if api.finished.Load() {
		t.Fatal("409 alan runner finish göndermemeli")
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("409'dan sonra iş hemen durmalı, %v sürdü", took)
	}
}

func TestRunner_FinishesWhenHeartbeatsSucceed(t *testing.T) {
	api := &fakeAPI{lease: 300 * time.Millisecond, hb: 50 * time.Millisecond}
	r := &Runner{ID: "A", API: api, SafetyMargin: 50 * time.Millisecond,
		Work: func(ctx context.Context, _ Attempt) (string, error) {
			// Lease'ten uzun süren iş: heartbeat'ler sürdükçe bırakılmamalı.
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(time.Second):
				return "ok", nil
			}
		}}

	if _, err := r.RunOne(context.Background()); err != nil {
		t.Fatalf("err = %v", err)
	}
	if !api.finished.Load() {
		t.Fatal("finish gönderilmeliydi")
	}
}
