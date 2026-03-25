package main

import (
	"compress/gzip"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

const uploadDir = "./uploads"

func main() {
	if err := os.MkdirAll(uploadDir, 0o755); err != nil {
		log.Fatal(err)
	}

	http.HandleFunc("/upload", handleUpload)
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "redline server running")
	})

	addr := ":8080"
	log.Printf("redline server listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}

func handleUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}

	filename := r.Header.Get("X-Filename")
	if filename == "" {
		filename = fmt.Sprintf("upload_%d", time.Now().UnixNano())
	}
	// Sanitize filename
	filename = filepath.Base(filename)

	start := time.Now()

	gz, err := gzip.NewReader(r.Body)
	if err != nil {
		http.Error(w, "failed to read gzip stream: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer gz.Close()

	dst, err := os.Create(filepath.Join(uploadDir, filename))
	if err != nil {
		http.Error(w, "failed to create file: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer dst.Close()

	written, err := io.Copy(dst, gz)
	if err != nil {
		http.Error(w, "failed to write file: "+err.Error(), http.StatusInternalServerError)
		return
	}

	elapsed := time.Since(start)
	compressedSize := r.ContentLength
	ratio := float64(0)
	if compressedSize > 0 {
		ratio = float64(written) / float64(compressedSize)
	}

	log.Printf("received %s: %d bytes (compressed: %d, ratio: %.1fx) in %s",
		filename, written, compressedSize, ratio, elapsed)

	fmt.Fprintf(w, "OK: %s (%d bytes, %s)\n", filename, written, elapsed)
}
