// Command backend is what the end-to-end test puts behind the proxy: an HTTP
// server that says which backend it is, what it was sent in the request
// headers the test has the proxy set and add to, and which request headers
// it was sent at all. With SERVE_DIR set it also serves the files of that
// directory under /file/, which is how the test reads a file of a pod whose
// images have no shell. PORT, 8080 unless set, is the port it listens on.
// With TLS_DIR set it serves TLS, with the tls.crt and tls.key of that
// directory. X-Backend-Pod names the pod that answered, which is how the test
// sees which of several replicas a sticky session landed on. X-Seen-Forwarded-For
// holds every X-Forwarded-For value, in order, and X-Seen-Remote the address
// the connection came from: the client address the proxy resolved is the last
// of the first, which is how the test reads it. It takes OTLP/HTTP pushes
// under /v1/ and gives the headers of the last one at /otlp-headers.
// /siteverify stands in for a captcha provider.
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
)

func main() {
	name := os.Getenv("NAME")
	pod, _ := os.Hostname()
	if dir := os.Getenv("SERVE_DIR"); dir != "" {
		http.Handle("/file/", http.StripPrefix("/file/", http.FileServer(http.Dir(dir))))
	}
	var mu sync.Mutex
	var captured []byte
	uploads := 0
	http.HandleFunc("/policy-edges/upload", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if r.Method != http.MethodPut || err != nil {
			http.Error(w, "want a PUT with a body", http.StatusBadRequest)
			return
		}
		mu.Lock()
		captured, uploads = body, uploads+1
		mu.Unlock()
	})
	http.HandleFunc("/captured", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("X-Uploads", fmt.Sprint(uploads))
		w.Write(captured)
	})
	// The headers of the last OTLP/HTTP push, for the test that points a
	// proxy's telemetry here.
	var otlp http.Header
	http.HandleFunc("/v1/", func(_ http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		otlp = r.Header.Clone()
	})
	http.HandleFunc("/otlp-headers", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if err := json.NewEncoder(w).Encode(otlp); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
	// A captcha provider's siteverify: a POST is kept and accepted, a GET
	// gives back the form last posted.
	var siteverify []byte
	http.HandleFunc("/siteverify", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method != http.MethodPost {
			w.Write(siteverify)
			return
		}
		if err := r.ParseForm(); err != nil {
			http.Error(w, "want a form", http.StatusBadRequest)
			return
		}
		siteverify = []byte(r.PostForm.Encode())
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"success":true}`)
	})
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Backend", name)
		w.Header().Set("X-Backend-Pod", pod)
		w.Header().Set("X-Seen-From-Gateway", r.Header.Get("X-From-Gateway"))
		// Every value, in the order they came: a header that was added to
		// has the client's own first.
		w.Header().Set("X-Seen-Added", strings.Join(r.Header.Values("X-Added"), "|"))
		w.Header().Set("X-Seen-Forwarded-For", strings.Join(r.Header.Values("X-Forwarded-For"), "|"))
		w.Header().Set("X-Seen-Remote", r.RemoteAddr)
		// The names alone, in lower case: enough to tell what the proxy
		// put in on the way.
		names := make([]string, 0, len(r.Header))
		for name := range r.Header {
			names = append(names, strings.ToLower(name))
		}
		sort.Strings(names)
		w.Header().Set("X-Seen-Headers", strings.Join(names, ","))
		fmt.Fprintf(w, "backend=%s host=%s path=%s\n", name, r.Host, r.URL.Path)
	})
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	if dir := os.Getenv("TLS_DIR"); dir != "" {
		log.Fatal(http.ListenAndServeTLS(":"+port, dir+"/tls.crt", dir+"/tls.key", nil))
	}
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
