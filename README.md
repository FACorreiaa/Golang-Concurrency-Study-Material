# Go study material with concurrency patterns

## Worker Pool 

A worker pool pattern is useful for managing a fixed number of goroutines that process tasks from a shared channel. This can be used for processing HTTP requests or background jobs.

```go
package main

import (
	"fmt"
	"net/http"
	"time"
)

const workerCount = 5

func worker(id int, jobs <-chan int, results chan<- string) {
	for job := range jobs {
		fmt.Printf("Worker %d started job %d\n", id, job)
		time.Sleep(1 * time.Second) // Simulate processing
		fmt.Printf("Worker %d finished job %d\n", id, job)
		results <- fmt.Sprintf("Job %d processed by worker %d", job, id)
	}
}

func main() {
	jobs := make(chan int, 100)
	results := make(chan string, 100)

	// Start worker pool
	for w := 1; w <= workerCount; w++ {
		go worker(w, jobs, results)
	}

	// Simulate incoming HTTP requests
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		for j := 1; j <= 10; j++ {
			jobs <- j
		}
		close(jobs)

		// Collect results
		for i := 1; i <= 10; i++ {
			fmt.Fprintln(w, <-results)
		}
	})

	fmt.Println("Server started on :8080")
	http.ListenAndServe(":8080", nil)
}
```

## Fan out, Fan in

This pattern involves multiple goroutines processing incoming tasks in parallel (fan-out) and then aggregating the results into a single channel (fan-in).

```go
package main

import (
	"fmt"
	"math/rand"
	"net/http"
	"time"
)

func fetchData(id int, ch chan<- string) {
	time.Sleep(time.Duration(rand.Intn(3)) * time.Second)
	ch <- fmt.Sprintf("Worker %d completed fetching data", id)
}

func main() {
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		numWorkers := 5
		ch := make(chan string, numWorkers)

		// Fan-out
		for i := 1; i <= numWorkers; i++ {
			go fetchData(i, ch)
		}

		// Fan-in: Collect results
		for i := 1; i <= numWorkers; i++ {
			fmt.Fprintln(w, <-ch)
		}
	})

	fmt.Println("Server started on :8080")
	http.ListenAndServe(":8080", nil)
}

```

## Rate Limiting with Channels

Rate-limiting patterns can be implemented using a channel as a token bucket. This ensures requests are processed at a consistent rate.

```go
package main

import (
	"fmt"
	"net/http"
	"time"
)

func rateLimiter(limit int, interval time.Duration) <-chan struct{} {
	tokens := make(chan struct{}, limit)

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for range ticker.C {
			select {
			case tokens <- struct{}{}:
			default: // Prevent overfilling
			}
		}
	}()

	return tokens
}

func main() {
	limiter := rateLimiter(3, time.Second) // Allow 3 requests per second

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-limiter:
			fmt.Fprintln(w, "Request processed")
		default:
			http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
		}
	})

	fmt.Println("Server started on :8080")
	http.ListenAndServe(":8080", nil)
}
```

## Rate Limiting with Channels

Rate-limiting patterns can be implemented using a channel as a token bucket. This ensures requests are processed at a consistent rate.

```go
package main

import (
	"fmt"
	"net/http"
	"time"
)

func rateLimiter(limit int, interval time.Duration) <-chan struct{} {
	tokens := make(chan struct{}, limit)

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for range ticker.C {
			select {
			case tokens <- struct{}{}:
			default: // Prevent overfilling
			}
		}
	}()

	return tokens
}

func main() {
	limiter := rateLimiter(3, time.Second) // Allow 3 requests per second

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-limiter:
			fmt.Fprintln(w, "Request processed")
		default:
			http.Error(w, "Too Many Requests", http.StatusTooManyRequests)
		}
	})

	fmt.Println("Server started on :8080")
	http.ListenAndServe(":8080", nil)
}
```

## Request Context for Cancellation

Using Go's context package to handle request timeouts and cancellations ensures resources are not wasted on abandoned or long-running requests.

```go
package main

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

func handleRequest(ctx context.Context) error {
	select {
	case <-time.After(3 * time.Second): // Simulate work
		return nil
	case <-ctx.Done():
		return ctx.Err() // Request canceled or timed out
	}
}

func main() {
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		err := handleRequest(ctx)
		if err != nil {
			http.Error(w, err.Error(), http.StatusRequestTimeout)
			return
		}

		fmt.Fprintln(w, "Request processed")
	})

	fmt.Println("Server started on :8080")
	http.ListenAndServe(":8080", nil)
}
```

## Channel Multiplexing

Using select statements, you can multiplex multiple channels to prioritize or manage multiple inputs.

```go
package main

import (
	"fmt"
	"net/http"
	"time"
)

func backgroundJob(name string, ch chan string) {
	time.Sleep(2 * time.Second)
	ch <- fmt.Sprintf("%s completed", name)
}

func main() {
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		ch1 := make(chan string)
		ch2 := make(chan string)

		go backgroundJob("Job1", ch1)
		go backgroundJob("Job2", ch2)

		select {
		case res := <-ch1:
			fmt.Fprintln(w, res)
		case res := <-ch2:
			fmt.Fprintln(w, res)
		case <-time.After(3 * time.Second):
			http.Error(w, "Timeout", http.StatusRequestTimeout)
		}
	})

	fmt.Println("Server started on :8080")
	http.ListenAndServe(":8080", nil)
}
```

## Batching with Timers

Combine multiple requests into a batch to improve efficiency by processing them together at regular intervals.

```go
package main

import (
	"fmt"
	"net/http"
	"sync"
	"time"
)

func main() {
	var mu sync.Mutex
	batch := []string{}

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		batch = append(batch, r.URL.Query().Get("data"))
		mu.Unlock()

		fmt.Fprintln(w, "Request queued")
	})

	go func() {
		for {
			time.Sleep(5 * time.Second)
			mu.Lock()
			if len(batch) > 0 {
				fmt.Println("Processing batch:", batch)
				batch = []string{}
			}
			mu.Unlock()
		}
	}()

	fmt.Println("Server started on :8080")
	http.ListenAndServe(":8080", nil)
}
```

## Async Processing with Goroutines

For non-blocking operations (e.g., logging, sending analytics), you can delegate tasks to a goroutine without blocking the HTTP handler.

```go
package main

import (
	"fmt"
	"net/http"
	"time"
)

func logRequest(r *http.Request) {
	time.Sleep(2 * time.Second) // Simulate logging delay
	fmt.Println("Logged request:", r.URL.Path)
}

func main() {
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		go logRequest(r) // Fire-and-forget
		fmt.Fprintln(w, "Request processed")
	})

	fmt.Println("Server started on :8080")
	http.ListenAndServe(":8080", nil)
}
```

