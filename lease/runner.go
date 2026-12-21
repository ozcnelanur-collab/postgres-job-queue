package lease

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// ErrLeaseExpired: runner son başarılı heartbeat'ten beri lease süresini (eksi güvenlik payı)
// doldurdu ve işi kendisi bıraktı. API büyük ihtimalle işi başkasına vermiştir.
var ErrLeaseExpired = errors.New("lease doldu, runner işi bıraktı")

// API runner'ın kullandığı uçlar. Deneyde doğrudan Store; gerçekte HTTP istemcisi.
type API interface {
	Claim(ctx context.Context, runnerID string) (Attempt, bool, error)
	Heartbeat(ctx context.Context, attemptID int64) error
	Finish(ctx context.Context, attemptID int64, result string) error
}

// Runner işi alır, çalışırken heartbeat gönderir ve bitince finish der.
type Runner struct {
	ID  string
	API API

	// Lease ve heartbeat aralığı runner'da ayar değil: her işte claim cevabından
	// (Attempt.Lease, Attempt.HeartbeatEvery) okunur.
	// SafetyMargin: lease dolmadan bu kadar önce runner işi kendisi bırakır.
	SafetyMargin time.Duration
	// Idle: iş yokken yeniden sormadan önceki bekleme.
	Idle time.Duration

	// Work işin kendisi. ctx iptal edilince (409 ya da lease doldu) hemen dönmeli.
	Work func(ctx context.Context, a Attempt) (string, error)
	// OnClaim isteğe bağlı: iş alınınca çağrılır (test ve demo için).
	OnClaim func(Attempt)
}

// RunOne bir iş alıp çalıştırır. İş yoksa false döner.
//
// Lease'i runner da kendi tarafında sayar, ama sayacı son başarılı heartbeat
// isteğini GÖNDERDİĞİ andan başlatır. API heartbeat'i bu andan sonra alır, yani
// runner'ın sayacı API'ninkinden önce dolar. Cevabın geldiği andan saysaydı,
// API işi başkasına verdikten sonra da bir süre çalışmaya devam edebilirdi.
func (r *Runner) RunOne(ctx context.Context) (bool, error) {
	sent := time.Now()
	a, ok, err := r.API.Claim(ctx, r.ID)
	if err != nil || !ok {
		return false, err
	}
	if r.OnClaim != nil {
		r.OnClaim(a)
	}

	workCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var lastOK atomic.Int64 // son başarılı heartbeat isteğinin gönderildiği an
	lastOK.Store(sent.UnixNano())
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		tick := time.NewTicker(a.HeartbeatEvery)
		defer tick.Stop()
		for {
			deadline := time.Unix(0, lastOK.Load()).Add(a.Lease - r.SafetyMargin)
			// Süre dolduysa select'e girmeden dur: askıda kalan bir heartbeat dönünce
			// select hazır bekleyen tick'i seçip yeni bir heartbeat başlatabiliyordu.
			if !time.Now().Before(deadline) {
				cancel(ErrLeaseExpired)
				return
			}
			stop := time.NewTimer(time.Until(deadline))
			select {
			case <-workCtx.Done():
				stop.Stop()
				return
			case <-stop.C:
				cancel(ErrLeaseExpired)
				return
			case <-tick.C:
				stop.Stop()
				at := time.Now()
				// Ağ koptuğunda istek çoğu zaman hata dönmez, askıda kalır. İsteğe runner'ın
				// kendi süresinden (deadline) uzun beklemeye izin verilmez.
				hbDeadline := at.Add(a.HeartbeatEvery)
				if deadline.Before(hbDeadline) {
					hbDeadline = deadline
				}
				hbCtx, hbCancel := context.WithDeadline(workCtx, hbDeadline)
				err := r.API.Heartbeat(hbCtx, a.ID)
				hbCancel()
				switch {
				case err == nil:
					lastOK.Store(at.UnixNano())
				case errors.Is(err, ErrStale):
					cancel(ErrStale) // 409: deneme artık bizim değil
					return
				default:
					// Ağ hatası: bir sonraki tick'te yeniden dener; lease sayacı işlemeye devam eder.
				}
			}
		}
	}()

	result, workErr := r.Work(workCtx, a)
	cause := context.Cause(workCtx) // cancel(nil)'dan önce okunmalı
	cancel(nil)
	<-hbDone

	if errors.Is(cause, ErrStale) || errors.Is(cause, ErrLeaseExpired) {
		return true, cause // log, çıktı ve finish gönderilmez
	}
	if workErr != nil {
		return true, workErr
	}
	return true, r.API.Finish(ctx, a.ID, result)
}

// Run ctx bitene kadar iş alır. 409 ya da lease dolması işi bırakmaktır, döngü sürer.
func (r *Runner) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		ok, err := r.RunOne(ctx)
		switch {
		case ctx.Err() != nil:
			return nil
		case errors.Is(err, ErrStale), errors.Is(err, ErrLeaseExpired):
			continue
		case err != nil:
			return err
		case !ok:
			select {
			case <-ctx.Done():
			case <-time.After(r.Idle):
			}
		}
	}
	return nil
}
