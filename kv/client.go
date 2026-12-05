package kv

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Client talks to the cluster. It does not need to know who the leader is:
// followers redirect it there, and if a node is down it tries the next one.
type Client struct {
	Nodes   []string      // HTTP addresses of all nodes, "host:port"
	Timeout time.Duration // give up after this long (default 10s)

	http *http.Client
	next int // start with the node that answered last time
}

func NewClient(nodes []string) *Client {
	return &Client{Nodes: nodes, http: &http.Client{Timeout: 4 * time.Second}}
}

// Answer is a reply together with the node that gave it.
type Answer struct {
	Reply
	Node int // id of the node that answered (the leader)
}

func (c *Client) Set(key, value string) (Answer, error) {
	return c.do(http.MethodPut, key, value)
}

func (c *Client) Get(key string) (Answer, error) {
	return c.do(http.MethodGet, key, "")
}

func (c *Client) Delete(key string) (Answer, error) {
	return c.do(http.MethodDelete, key, "")
}

// Status asks one node directly, without redirects or retries.
func (c *Client) Status(addr string) (StatusReply, error) {
	var st StatusReply
	resp, err := c.http.Get("http://" + addr + "/status")
	if err != nil {
		return st, err
	}
	defer resp.Body.Close()
	return st, json.NewDecoder(resp.Body).Decode(&st)
}

func (c *Client) do(method, key, body string) (Answer, error) {
	if len(c.Nodes) == 0 {
		return Answer{}, errors.New("no nodes given")
	}
	timeout := c.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	deadline := time.Now().Add(timeout)
	path := "/kv/" + url.PathEscape(key)
	lastErr := errors.New("no node answered")

	for attempt := 0; time.Now().Before(deadline); attempt++ {
		if attempt > 0 && attempt%len(c.Nodes) == 0 {
			time.Sleep(300 * time.Millisecond) // went round all nodes: wait for an election
		}
		i := (c.next + attempt) % len(c.Nodes)
		req, err := http.NewRequest(method, "http://"+c.Nodes[i]+path, strings.NewReader(body))
		if err != nil {
			return Answer{}, err
		}
		// Go's client follows the 307 to the leader, resending method and body.
		resp, err := c.http.Do(req)
		if err != nil {
			lastErr = err // node down, or redirected to a leader that just died
			continue
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		var ans Answer
		if err := json.Unmarshal(data, &ans.Reply); err != nil {
			lastErr = fmt.Errorf("bad reply from %s: %s", resp.Request.URL.Host, data)
			continue
		}
		ans.Node, _ = strconv.Atoi(resp.Header.Get("X-Raft-Node"))
		if resp.StatusCode == http.StatusServiceUnavailable {
			lastErr = errors.New(ans.Error) // no leader yet, or it lost leadership
			continue
		}
		c.rememberLeader(resp.Request.URL.Host)
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
			return ans, fmt.Errorf("%s: %s", resp.Status, ans.Error)
		}
		return ans, nil
	}
	return Answer{}, fmt.Errorf("gave up after %v: %w", timeout, lastErr)
}

func (c *Client) rememberLeader(host string) {
	for i, n := range c.Nodes {
		if n == host {
			c.next = i
			return
		}
	}
}
