package main

import (
	"bufio"
	"bytes"
	"container/heap"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
)

type URLValue struct {
	url   string
	value int64
}

type MinHeap []URLValue

func (h MinHeap) Len() int           { return len(h) }
func (h MinHeap) Less(i, j int) bool { return h[i].value < h[j].value }
func (h MinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *MinHeap) Push(x interface{}) {
	urlValue, ok := x.(URLValue)
	if !ok {
		return
	}

	*h = append(*h, urlValue)
}

func (h *MinHeap) Pop() interface{} {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]

	return x
}

const (
	chunkSize         = 4 * 1024 * 1024
	topN              = 10
	requiredArgs      = 2
	workerCount       = 4
	requiredLineParts = 2
)

func main() {
	if len(os.Args) != requiredArgs {
		fmt.Println("Usage: go run main.go <filepath>")
		os.Exit(1)
	}

	filePath := os.Args[1]

	file, err := os.Open(filePath)
	if err != nil {
		fmt.Printf("Error opening file: %v\n", err)
		os.Exit(1)
	}

	defer file.Close()

	lineChan := make(chan []byte, workerCount)
	resultChan := make(chan *MinHeap, workerCount)
	var wg sync.WaitGroup

	for i := 0; i < workerCount; i++ {
		wg.Add(1)

		go worker(lineChan, resultChan, &wg)
	}

	aggregatorDone := make(chan struct{})
	globalHeap := &MinHeap{}
	heap.Init(globalHeap)

	go aggregateResults(resultChan, globalHeap, aggregatorDone)

	readFileInChunks(file, lineChan)

	close(lineChan)
	wg.Wait()
	close(resultChan)
	<-aggregatorDone

	printResults(globalHeap)
}

func readFileInChunks(file *os.File, dataChan chan<- []byte) {
	reader := bufio.NewReaderSize(file, chunkSize)
	remaining := make([]byte, 0, chunkSize)

	for {
		buf := make([]byte, chunkSize)

		n, err := reader.Read(buf)
		if err != nil && n == 0 {
			break
		}

		buf = buf[:n]
		lastNewLine := bytes.LastIndex(buf, []byte{'\n'})

		var chunk []byte
		if lastNewLine >= 0 {
			chunk = append(remaining, buf[:lastNewLine+1]...)
			remaining = make([]byte, len(buf[lastNewLine+1:]))
			copy(remaining, buf[lastNewLine+1:])
		} else {
			remaining = append(remaining, buf...)
			continue
		}

		dataChan <- chunk
	}

	if len(remaining) > 0 {
		dataChan <- remaining
	}
}

func worker(lineChan <-chan []byte, resultChan chan<- *MinHeap, wg *sync.WaitGroup) {
	defer wg.Done()
	localHeap := &MinHeap{}
	heap.Init(localHeap)

	for line := range lineChan {
		scanner := bufio.NewScanner(bytes.NewReader(line))
		for scanner.Scan() {
			line := scanner.Text()
			parts := strings.Fields(line)

			if len(parts) < requiredLineParts {
				continue
			}

			value, err := strconv.ParseInt(parts[1], 10, 64)
			if err != nil {
				continue
			}

			if localHeap.Len() < topN || value > (*localHeap)[0].value {
				heap.Push(localHeap, URLValue{parts[0], value})

				if localHeap.Len() > topN {
					heap.Pop(localHeap)
				}
			}
		}
	}

	resultChan <- localHeap
}

func aggregateResults(resultChan <-chan *MinHeap, globalHeap *MinHeap, done chan<- struct{}) {
	for workerHeap := range resultChan {
		for _, item := range *workerHeap {
			if globalHeap.Len() < topN || item.value > (*globalHeap)[0].value {
				heap.Push(globalHeap, item)

				if globalHeap.Len() > topN {
					heap.Pop(globalHeap)
				}
			}
		}
	}

	close(done)
}

func printResults(heap *MinHeap) {
	results := make([]string, heap.Len())

	for i := heap.Len() - 1; i >= 0; i-- {
		if urlValue, ok := heap.Pop().(URLValue); ok {
			results[i] = urlValue.url
		} else {
			results[i] = ""
		}
	}

	for _, url := range results {
		fmt.Println(url)
	}
}
