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

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: %s <file> [server-url]\n", os.Args[0])
		os.Exit(1)
	}

	filePath := os.Args[1]
	serverURL := "http://localhost:8080/upload"
	if len(os.Args) >= 3 {
		serverURL = os.Args[2]
	}

	f, err := os.Open(filePath)
	if err != nil {
		log.Fatalf("open file: %v", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		log.Fatalf("stat file: %v", err)
	}
	originalSize := info.Size()

	// Use a pipe: gzip writes compressed data into the pipe,
	// HTTP client reads from the pipe — fully streaming, no temp file.
	pr, pw := io.Pipe()

	// Compress in a goroutine so the HTTP request streams as we compress.
	go func() {
		gz, _ := gzip.NewWriterLevel(pw, gzip.BestSpeed)
		if _, err := io.Copy(gz, f); err != nil {
			pw.CloseWithError(err)
			return
		}
		gz.Close()
		pw.Close()
	}()

	start := time.Now()

	req, err := http.NewRequest(http.MethodPost, serverURL, pr)
	if err != nil {
		log.Fatalf("create request: %v", err)
	}
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-Filename", filepath.Base(filePath))

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Fatalf("upload failed: %v", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	elapsed := time.Since(start)

	if resp.StatusCode != http.StatusOK {
		log.Fatalf("server error %d: %s", resp.StatusCode, body)
	}

	speed := float64(originalSize) / elapsed.Seconds() / (1024 * 1024)
	fmt.Printf("uploaded %s (%d bytes) in %s (%.1f MB/s)\n",
		filepath.Base(filePath), originalSize, elapsed, speed)
	fmt.Printf("server: %s", body)
}
