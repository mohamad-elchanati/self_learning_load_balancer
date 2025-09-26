package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"time"
)

func main() {
	port := flag.Int("port", 9001, "port to listen on")
	delay := flag.Duration("delay", 50*time.Millisecond, "base response delay")
	jitter := flag.Duration("jitter", 25*time.Millisecond, "random delay jitter")
	failRate := flag.Float64("fail-rate", 0.0, "probability [0,1] to return 500")
	flag.Parse()

	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	http.HandleFunc("/", func(w http.ResponseWriter, rreq *http.Request) {
		// Simulate work
		d := *delay
		if *jitter > 0 {
			jd := time.Duration(r.Int63n(int64(*jitter)))
			d += jd
		}
		time.Sleep(d)

		// Occasionally fail
		if *failRate > 0 && r.Float64() < *failRate {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintf(w, "demo backend error\n")
			return
		}

		fmt.Fprintf(w, "ok\n")
	})

	addr := fmt.Sprintf(":%d", *port)
	log.Printf("demo backend listening on %s (delay=%s jitter=%s fail=%.2f)", addr, delay.String(), jitter.String(), *failRate)
	log.Fatal(http.ListenAndServe(addr, nil))
}
