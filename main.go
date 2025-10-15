package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/ninedraft/stack"
)

type ItemToPush struct {
	Value string    `json:"value"`
	TTL   *Duration `json:"ttl,omitempty"`
}

type Duration struct {
	time.Duration
}

func (duration *Duration) UnmarshalJSON(data []byte) error {
	var str string
	if err := json.Unmarshal(data, &str); err != nil {
		return err
	}

	d, err := time.ParseDuration(str)
	if err != nil {
		return err
	}

	duration.Duration = d

	return nil
}

func (duration *Duration) MarshalJSON() ([]byte, error) {
	if duration == nil {
		return []byte("null"), nil
	}

	return json.Marshal(duration.String())
}

type Item struct {
	Value                string     `json:"value"`
	DeadlineUntilDeleted *time.Time `json:"deadline_until_deleted,omitempty"`
	TTL                  *Duration  `json:"ttl,omitempty"`
	PushedAt             time.Time  `json:"pushed_at"`

	id             *int        `json:"-"`
	cancelDeletion func() bool `json:"-"`
}

type Request struct {
	N int `json:"n,omitempty"`
}

type Items struct {
	Items []Item `json:"items"`
}

type transportType string

const (
	transportStdio transportType = "stdio"
	transportSSE   transportType = "sse"
)

var allTransports = []transportType{
	transportStdio,
	transportSSE,
}

var availableTransports = strings.Join([]string{
	string(transportStdio),
	string(transportSSE),
}, ", ")

func run() (int, error) {
	var serve = "stdio"
	flag.StringVar(&serve, "serve", serve, "the transport to serve on: "+availableTransports)

	var sseAddr = "localhost:4571"
	flag.StringVar(&sseAddr, "sse-addr", sseAddr, "the address to serve the SSE transport on (only applies if -serve=sse)")
	flag.Parse()

	serveAs := transportType(serve)

	if !slices.Contains(allTransports, serveAs) {
		return 1, fmt.Errorf("unknown transport: %q, must be one of: %s", serve, availableTransports)
	}

	if _, _, err := net.SplitHostPort(sseAddr); serveAs == transportSSE && err != nil {
		return 1, fmt.Errorf("invalid -sse-addr %q: %w", sseAddr, err)
	}

	ctx := context.Background()

	server := mcp.NewServer(&mcp.Implementation{
		Name:    "mcp-lifo",
		Version: "v0.0.1",
		Title:   "stack memory",
	}, nil)

	mu := &sync.RWMutex{}
	lifo := stack.Stack[Item]{}

	mcp.AddTool(server,
		&mcp.Tool{
			Name: "push",
			Description: "Push a value onto the stack memory. Will return the new stack height. " +
				"Use it for complex memory management, e.g. to store intermediate results or while walking solution graphs. " +
				"TTL is optional and if set, the item will be automatically deleted after the TTL has expired. " +
				"It's format is a Go duration string, e.g. '1m10s' for 1 minute 10 seconds, '10s' for 10 seconds or '1h' for one hour.",
		},
		func(ctx context.Context, req *mcp.CallToolRequest, args ItemToPush) (*mcp.CallToolResult, any, error) {
			ttl := time.Duration(0)
			if args.TTL != nil {
				ttl = args.TTL.Duration
			}

			if ttl < 0 {
				return nil, nil, fmt.Errorf("ttl must be non-negative")
			}
			now := time.Now()

			mu.Lock()
			defer mu.Unlock()

			id := new(int)
			index := lifo.Len()
			cancelDeletion := func() bool { return false }

			if ttl > 0 {
				cancelDeletion = time.AfterFunc(ttl, func() {
					mu.Lock()
					defer mu.Unlock()

					lifo = slices.DeleteFunc(lifo, func(item Item) bool {
						return item.id == id
					})
				}).Stop
			}

			var deadline *time.Time
			if ttl > 0 {
				d := now.Add(ttl)
				deadline = &d
			}

			lifo.Push(Item{
				Value:                args.Value,
				PushedAt:             now,
				DeadlineUntilDeleted: deadline,
				TTL: &Duration{
					Duration: ttl,
				},

				cancelDeletion: cancelDeletion,
				id:             id,
			})

			n := index + 1

			return &mcp.CallToolResult{
				Content: []mcp.Content{
					&mcp.TextContent{Text: fmt.Sprintf("Stack height: %d", n)},
				},
			}, nil, nil
		})

	mcp.AddTool(server,
		&mcp.Tool{
			Name:        "pop",
			Description: "Pop a value off the stack. Will return the popped value and its push time.",
		},
		func(ctx context.Context, req *mcp.CallToolRequest, args Request) (*mcp.CallToolResult, any, error) {
			mu.Lock()
			defer mu.Unlock()

			if lifo.Len() == 0 {
				return &mcp.CallToolResult{
					Content: []mcp.Content{
						&mcp.TextContent{Text: "Stack is empty"},
					},
				}, nil, nil
			}

			items := make([]Item, 0, min(max(1, args.N), lifo.Len()))
			items = lifo.PopMany(items, cap(items))

			for _, item := range items {
				if item.cancelDeletion != nil {
					item.cancelDeletion()
				}
			}

			return &mcp.CallToolResult{
				Content: []mcp.Content{
					&mcp.TextContent{Text: fmt.Sprintf("Stack height %d", lifo.Len())},
				},
				StructuredContent: Items{
					Items: items,
				},
			}, nil, nil
		})

	mcp.AddTool(server,
		&mcp.Tool{
			Name:        "peek",
			Description: "Peek at the top value of the stack. Will return the value and its push time without removing it from the stack.",
		},
		func(ctx context.Context, req *mcp.CallToolRequest, args Request) (*mcp.CallToolResult, any, error) {
			mu.RLock()
			defer mu.RUnlock()

			if lifo.Len() == 0 {
				return &mcp.CallToolResult{
					Content: []mcp.Content{
						&mcp.TextContent{Text: "Stack is empty"},
					},
				}, nil, nil
			}

			items := make([]Item, 0, min(max(1, args.N), lifo.Len()))
			items = lifo.PeekMany(items, cap(items))

			return &mcp.CallToolResult{
				Content: []mcp.Content{
					&mcp.TextContent{
						Text: fmt.Sprintf("Stack height %d", lifo.Len()),
					},
				},
				StructuredContent: Items{Items: items},
			}, nil, nil
		})

	var transport mcp.Transport = &mcp.StdioTransport{}
	if serveAs == transportSSE {
		transport = &mcp.SSEServerTransport{
			Endpoint: sseAddr,
		}
	}

	transport = &mcp.LoggingTransport{
		Transport: transport,
		Writer:    os.Stderr,
	}

	if err := server.Run(ctx, transport); err != nil {
		return 1, fmt.Errorf("serving mcp: %w", err)
	}

	return 0, nil
}

func main() {
	code, err := run()
	if err != nil {
		fmt.Fprintf(os.Stderr, "\n\nERROR: %v\n\n", err)
	}

	if code != 0 {
		os.Exit(code)
	}
}
