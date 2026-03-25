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
	"sync"
	"sync/atomic"
	"time"
)

const (
	chunkSize  = 8 * 1024 * 1024 // 8 MB per chunk
	bufSize    = 256 * 1024      // 256 KB I/O buffer
	maxWorkers = 4               // concurrent upload workers
)

type chunkResult struct {
	Index int
	Size  int64
	Err   error
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: %s <file> [server-url]\n", os.Args[0])
		os.Exit(1)
	}

	filePath := os.Args[1]
	serverURL := "http://localhost:8080"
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
	filename := filepath.Base(filePath)

	// For small files, do a single streaming upload (simpler & fast enough).
	if originalSize <= int64(chunkSize) {
		start := time.Now()
		uploadSingle(f, serverURL+"/upload", filename)
		elapsed := time.Since(start)
		speed := float64(originalSize) / elapsed.Seconds() / (1024 * 1024)
		fmt.Printf("uploaded %s (%d bytes) in %s (%.1f MB/s)\n", filename, originalSize, elapsed, speed)
		return
	}

	// Large file: parallel chunked upload.
	numChunks := int((originalSize + int64(chunkSize) - 1) / int64(chunkSize))
	fmt.Printf("uploading %s (%d bytes) in %d chunks with %d workers...\n",
		filename, originalSize, numChunks, maxWorkers)

	start := time.Now()

	// Initiate chunked upload session.
	initResp, err := http.Post(serverURL+"/upload/init?filename="+filename+"&chunks="+fmt.Sprint(numChunks), "", nil)
	if err != nil {
		log.Fatalf("init upload: %v", err)
	}
	defer initResp.Body.Close()
	if initResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(initResp.Body)
		log.Fatalf("init failed %d: %s", initResp.StatusCode, body)
	}
	var initData struct {
		UploadID string `json:"upload_id"`
	}
	json.NewDecoder(initResp.Body).Decode(&initData)

	// Upload chunks in parallel using a worker pool.
	var compressedTotal atomic.Int64
	jobs := make(chan int, numChunks)
	results := make(chan chunkResult, numChunks)

	var wg sync.WaitGroup
	for w := 0; w < maxWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				// Open a separate file handle per worker to allow concurrent reads.
				cf, err := os.Open(filePath)
				if err != nil {
					results <- chunkResult{Index: idx, Err: err}
					continue
				}
				offset := int64(idx) * int64(chunkSize)
				remaining := originalSize - offset
				size := int64(chunkSize)
				if remaining < size {
					size = remaining
				}
				section := io.NewSectionReader(cf, offset, size)
				compressedBytes := uploadChunk(section, serverURL, initData.UploadID, idx)
				compressedTotal.Add(compressedBytes)
				cf.Close()
				results <- chunkResult{Index: idx, Size: size}
			}
		}()
	}

	for i := 0; i < numChunks; i++ {
		jobs <- i
	}
	close(jobs)

	go func() {
		wg.Wait()
		close(results)
	}()

	for r := range results {
		if r.Err != nil {
			log.Fatalf("chunk %d failed: %v", r.Index, r.Err)
		}
	}

	// Finalize.
	finalResp, err := http.Post(serverURL+"/upload/complete?upload_id="+initData.UploadID, "", nil)
	if err != nil {
		log.Fatalf("finalize: %v", err)
	}
	defer finalResp.Body.Close()
	body, _ := io.ReadAll(finalResp.Body)

	elapsed := time.Since(start)
	speed := float64(originalSize) / elapsed.Seconds() / (1024 * 1024)
	compressed := compressedTotal.Load()
	ratio := float64(originalSize) / float64(compressed)
	fmt.Printf("uploaded %s (%d bytes, compressed to %d, %.1fx ratio) in %s (%.1f MB/s effective)\n",
		filename, originalSize, compressed, ratio, elapsed, speed)
	fmt.Printf("server: %s", body)
}

func uploadSingle(r io.Reader, url, filename string) {
	pr, pw := io.Pipe()
	go func() {
		bw := bufio.NewWriterSize(pw, bufSize)
		gz, _ := gzip.NewWriterLevel(bw, gzip.BestSpeed)
		io.Copy(gz, bufio.NewReaderSize(r, bufSize))
		gz.Close()
		bw.Flush()
		pw.Close()
	}()

	req, _ := http.NewRequest(http.MethodPost, url, pr)
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-Filename", filename)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Fatalf("upload failed: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		log.Fatalf("server error %d: %s", resp.StatusCode, body)
	}
	fmt.Printf("server: %s", body)
}

func uploadChunk(r io.Reader, serverURL, uploadID string, index int) int64 {
	pr, pw := io.Pipe()
	var compressed atomic.Int64

	go func() {
		cw := &countWriter{w: pw, n: &compressed}
		bw := bufio.NewWriterSize(cw, bufSize)
		gz, _ := gzip.NewWriterLevel(bw, gzip.BestSpeed)
		io.Copy(gz, bufio.NewReaderSize(r, bufSize))
		gz.Close()
		bw.Flush()
		pw.Close()
	}()

	url := fmt.Sprintf("%s/upload/chunk?upload_id=%s&index=%d", serverURL, uploadID, index)
	req, _ := http.NewRequest(http.MethodPost, url, pr)
	req.Header.Set("Content-Encoding", "gzip")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Fatalf("chunk %d upload failed: %v", index, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Fatalf("chunk %d: server returned %d", index, resp.StatusCode)
	}
	return compressed.Load()
}

type countWriter struct {
	w io.Writer
	n *atomic.Int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n.Add(int64(n))
	return n, err
}
