package main

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"crypto/rand"
	"encoding/hex"
)

const (
	uploadDir = "./uploads"
	bufSize   = 256 * 1024 // 256 KB I/O buffer
)

// In-memory tracker for chunked uploads.
type uploadSession struct {
	Filename  string
	NumChunks int
	TempDir   string
	CreatedAt time.Time
}

var (
	sessions   = make(map[string]*uploadSession)
	sessionsMu sync.Mutex
)

func main() {
	if err := os.MkdirAll(uploadDir, 0o755); err != nil {
		log.Fatal(err)
	}

	http.HandleFunc("/upload", handleUpload)
	http.HandleFunc("/upload/init", handleInit)
	http.HandleFunc("/upload/chunk", handleChunk)
	http.HandleFunc("/upload/complete", handleComplete)
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "redline server running")
	})

	addr := ":8080"
	log.Printf("redline server listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, nil))
}

// handleUpload handles single-file (non-chunked) uploads.
func handleUpload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}

	filename := filepath.Base(r.Header.Get("X-Filename"))
	if filename == "" || filename == "." {
		filename = fmt.Sprintf("upload_%d", time.Now().UnixNano())
	}

	start := time.Now()

	gz, err := gzip.NewReader(r.Body)
	if err != nil {
		http.Error(w, "bad gzip: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer gz.Close()

	dst, err := os.Create(filepath.Join(uploadDir, filename))
	if err != nil {
		http.Error(w, "create file: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer dst.Close()

	bw := bufio.NewWriterSize(dst, bufSize)
	written, err := io.Copy(bw, bufio.NewReaderSize(gz, bufSize))
	if err != nil {
		http.Error(w, "write: "+err.Error(), http.StatusInternalServerError)
		return
	}
	bw.Flush()

	elapsed := time.Since(start)
	log.Printf("received %s: %d bytes in %s", filename, written, elapsed)
	fmt.Fprintf(w, "OK: %s (%d bytes, %s)\n", filename, written, elapsed)
}

// handleInit starts a new chunked upload session.
func handleInit(w http.ResponseWriter, r *http.Request) {
	filename := filepath.Base(r.URL.Query().Get("filename"))
	if filename == "" || filename == "." {
		filename = fmt.Sprintf("upload_%d", time.Now().UnixNano())
	}
	numChunks, _ := strconv.Atoi(r.URL.Query().Get("chunks"))
	if numChunks <= 0 {
		http.Error(w, "invalid chunks param", http.StatusBadRequest)
		return
	}

	id := genID()
	tempDir, err := os.MkdirTemp("", "redline-"+id+"-")
	if err != nil {
		http.Error(w, "tmpdir: "+err.Error(), http.StatusInternalServerError)
		return
	}

	sessionsMu.Lock()
	sessions[id] = &uploadSession{
		Filename:  filename,
		NumChunks: numChunks,
		TempDir:   tempDir,
		CreatedAt: time.Now(),
	}
	sessionsMu.Unlock()

	log.Printf("init upload %s: %s (%d chunks)", id, filename, numChunks)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"upload_id": id})
}

// handleChunk receives a single compressed chunk.
func handleChunk(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}

	uploadID := r.URL.Query().Get("upload_id")
	index, _ := strconv.Atoi(r.URL.Query().Get("index"))

	sessionsMu.Lock()
	sess, ok := sessions[uploadID]
	sessionsMu.Unlock()
	if !ok {
		http.Error(w, "unknown upload_id", http.StatusBadRequest)
		return
	}

	gz, err := gzip.NewReader(r.Body)
	if err != nil {
		http.Error(w, "bad gzip: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer gz.Close()

	chunkPath := filepath.Join(sess.TempDir, fmt.Sprintf("chunk_%06d", index))
	f, err := os.Create(chunkPath)
	if err != nil {
		http.Error(w, "create chunk: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer f.Close()

	bw := bufio.NewWriterSize(f, bufSize)
	written, err := io.Copy(bw, bufio.NewReaderSize(gz, bufSize))
	if err != nil {
		http.Error(w, "write chunk: "+err.Error(), http.StatusInternalServerError)
		return
	}
	bw.Flush()

	log.Printf("chunk %d for %s: %d bytes", index, uploadID, written)
	fmt.Fprintf(w, "OK: chunk %d (%d bytes)\n", index, written)
}

// handleComplete reassembles chunks into the final file.
func handleComplete(w http.ResponseWriter, r *http.Request) {
	uploadID := r.URL.Query().Get("upload_id")

	sessionsMu.Lock()
	sess, ok := sessions[uploadID]
	sessionsMu.Unlock()
	if !ok {
		http.Error(w, "unknown upload_id", http.StatusBadRequest)
		return
	}

	start := time.Now()
	dstPath := filepath.Join(uploadDir, sess.Filename)
	dst, err := os.Create(dstPath)
	if err != nil {
		http.Error(w, "create file: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer dst.Close()

	bw := bufio.NewWriterSize(dst, bufSize)
	var totalWritten int64
	for i := 0; i < sess.NumChunks; i++ {
		chunkPath := filepath.Join(sess.TempDir, fmt.Sprintf("chunk_%06d", i))
		cf, err := os.Open(chunkPath)
		if err != nil {
			http.Error(w, fmt.Sprintf("missing chunk %d: %v", i, err), http.StatusInternalServerError)
			return
		}
		n, err := io.Copy(bw, bufio.NewReaderSize(cf, bufSize))
		cf.Close()
		if err != nil {
			http.Error(w, fmt.Sprintf("reassemble chunk %d: %v", i, err), http.StatusInternalServerError)
			return
		}
		totalWritten += n
	}
	bw.Flush()

	// Clean up temp files.
	os.RemoveAll(sess.TempDir)
	sessionsMu.Lock()
	delete(sessions, uploadID)
	sessionsMu.Unlock()

	elapsed := time.Since(start)
	log.Printf("completed %s: %d bytes reassembled in %s", sess.Filename, totalWritten, elapsed)
	fmt.Fprintf(w, "OK: %s (%d bytes, reassembled in %s)\n", sess.Filename, totalWritten, elapsed)
}

func genID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return hex.EncodeToString(b)
}
