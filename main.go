// blueairceramics watches the Blue Air Ceramics "pre-made items" collection and sends a
// Telegram message with a direct checkout link whenever an item stops being sold out.
//
// The storefront is Shopify. The "sold out - keep checking back" label on the page is
// rendered from the same inventory data exposed by the collection's products.json
// feed, so we read that feed (all pages) instead of scraping HTML/images.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	baseURL        = "https://blueairceramics.com"
	collectionPath = "/collections/pre-made-items"
	userAgent      = "Mozilla/5.0 (compatible; blueairceramics-watcher/1.0; personal stock alert)"
	pageSize       = 30 // products per page; a shorter page means it was the last one
)

// rateLimitedError is returned when the shop answers HTTP 429 (too many requests).
type rateLimitedError struct{ retryAfter time.Duration }

func (e rateLimitedError) Error() string {
	return fmt.Sprintf("rate limited by shop (HTTP 429), backing off %s", e.retryAfter)
}

// ---------- Shopify feed ----------

type productsResponse struct {
	Products []product `json:"products"`
}

type product struct {
	ID       int64     `json:"id"`
	Title    string    `json:"title"`
	Handle   string    `json:"handle"`
	Variants []variant `json:"variants"`
}

type variant struct {
	ID        int64  `json:"id"`
	Title     string `json:"title"`
	Price     string `json:"price"`
	Available bool   `json:"available"`
}

// item is one purchasable variant that is currently in stock.
type item struct {
	VariantID   int64
	Name        string
	Price       string
	ProductURL  string
	CheckoutURL string
}

func fetchPage(ctx context.Context, c *http.Client, page int) ([]product, error) {
	// Same ?page=N pagination as the storefront URLs, e.g.
	// https://blueairceramics.com/collections/pre-made-items?page=2
	// (the .json feed just returns that page's products as data).
	u := fmt.Sprintf("%s%s/products.json?limit=%d&page=%d", baseURL, collectionPath, pageSize, page)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept", "application/json")

	resp, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		wait := 60 * time.Second
		if secs, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && secs > 0 {
			wait = time.Duration(secs) * time.Second
		}
		return nil, rateLimitedError{retryAfter: wait}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: HTTP %d", u, resp.StatusCode)
	}
	var pr productsResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 10<<20)).Decode(&pr); err != nil {
		return nil, fmt.Errorf("decode %s: %w", u, err)
	}
	return pr.Products, nil
}

// fetchInStock walks ?page=1, ?page=2, ... until a page comes back empty (or adds
// nothing new), and returns every in-stock variant found across all of them.
// maxPages is only a safety cap against a runaway loop.
func fetchInStock(ctx context.Context, c *http.Client, maxPages int) (map[int64]item, error) {
	inStock := map[int64]item{}
	seenProducts := map[int64]bool{}
	for page := 1; page <= maxPages; page++ {
		products, err := fetchPage(ctx, c, page)
		if err != nil {
			return nil, err
		}
		if len(products) == 0 {
			break // past the last page
		}
		newOnPage := 0
		for _, p := range products {
			if seenProducts[p.ID] {
				continue
			}
			seenProducts[p.ID] = true
			newOnPage++
			for _, v := range p.Variants {
				if !v.Available {
					continue
				}
				name := p.Title
				if v.Title != "" && v.Title != "Default Title" {
					name += " - " + v.Title
				}
				inStock[v.ID] = item{
					VariantID:  v.ID,
					Name:       name,
					Price:      v.Price,
					ProductURL: fmt.Sprintf("%s/products/%s", baseURL, p.Handle),
					// Cart permalink: adds 1x this variant and sends you to Shopify checkout,
					// where Apple Pay / Shop Pay / Google Pay buttons are shown.
					CheckoutURL: fmt.Sprintf("%s/cart/%d:1", baseURL, v.ID),
				}
			}
		}
		if newOnPage == 0 || len(products) < pageSize {
			break // repeated page, or a short page = the last one (saves a request)
		}
	}
	return inStock, nil
}

// ---------- Telegram ----------

type link struct{ Label, URL string }

type notifier interface {
	Send(ctx context.Context, text string, links []link) error
}

type dryRunNotifier struct{}

func (dryRunNotifier) Send(_ context.Context, text string, links []link) error {
	log.Printf("[dry-run] would send Telegram message:\n%s", text)
	for _, l := range links {
		log.Printf("[dry-run]   button %q -> %s", l.Label, l.URL)
	}
	return nil
}

type telegramNotifier struct{ token, chatID string }

func (t telegramNotifier) Send(ctx context.Context, text string, links []link) error {
	payload := map[string]any{
		"chat_id":                  t.chatID,
		"text":                     text,
		"disable_web_page_preview": true,
	}
	if len(links) > 0 {
		row := make([]map[string]string, 0, len(links))
		for _, l := range links {
			row = append(row, map[string]string{"text": l.Label, "url": l.URL})
		}
		payload["reply_markup"] = map[string]any{"inline_keyboard": [][]map[string]string{row}}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://api.telegram.org/bot"+t.token+"/sendMessage", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := doTelegram(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("telegram HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

// doTelegram performs the request but strips the URL (which contains the bot token)
// from any transport error so the token never ends up in logs.
func doTelegram(req *http.Request) (*http.Response, error) {
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			return nil, fmt.Errorf("telegram request failed: %w", ue.Err)
		}
		return nil, errors.New("telegram request failed")
	}
	return resp, nil
}

// printChatIDs lists chats that have recently messaged the bot, so you can find your chat ID.
func printChatIDs(ctx context.Context, token string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		"https://api.telegram.org/bot"+token+"/getUpdates", nil)
	if err != nil {
		return err
	}
	resp, err := doTelegram(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var out struct {
		OK     bool `json:"ok"`
		Result []struct {
			Message struct {
				Chat struct {
					ID        int64  `json:"id"`
					FirstName string `json:"first_name"`
					Username  string `json:"username"`
					Type      string `json:"type"`
				} `json:"chat"`
			} `json:"message"`
		} `json:"result"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return err
	}
	if !out.OK {
		return fmt.Errorf("telegram returned HTTP %d - check TELEGRAM_BOT_TOKEN", resp.StatusCode)
	}
	seen := map[int64]bool{}
	for _, r := range out.Result {
		c := r.Message.Chat
		if c.ID == 0 || seen[c.ID] {
			continue
		}
		seen[c.ID] = true
		fmt.Printf("chat id: %d   (%s %s @%s)\n", c.ID, c.Type, c.FirstName, c.Username)
	}
	if len(seen) == 0 {
		return errors.New("no messages found - open your bot in Telegram, press Start (or send it any message), then run again")
	}
	return nil
}

func newNotifier(dryRun bool) (notifier, error) {
	if dryRun {
		return dryRunNotifier{}, nil
	}
	n := telegramNotifier{token: os.Getenv("TELEGRAM_BOT_TOKEN"), chatID: os.Getenv("TELEGRAM_CHAT_ID")}
	if n.token == "" || n.chatID == "" {
		return nil, errors.New("set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID (or use -dry-run)")
	}
	return n, nil
}

func formatMessage(it item) (string, []link) {
	return it.Name, []link{
		{Label: "🛒 Apple Pay", URL: it.CheckoutURL},
	}
}

// ---------- main loop ----------

func main() {
	interval := flag.Duration("interval", 1*time.Second, "time between checks (minimum 1s)")
	maxPages := flag.Int("pages", 50, "safety cap on pages to walk (it stops at the first empty page anyway)")
	test := flag.Bool("test", false, "send a test Telegram message and exit")
	dryRun := flag.Bool("dry-run", false, "print messages instead of sending them")
	findChat := flag.Bool("chat-id", false, "print your Telegram chat ID (needs TELEGRAM_BOT_TOKEN) and exit")
	flag.Parse()

	if *interval < time.Second {
		*interval = time.Second
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *findChat {
		token := os.Getenv("TELEGRAM_BOT_TOKEN")
		if token == "" {
			log.Fatal("set TELEGRAM_BOT_TOKEN first")
		}
		if err := printChatIDs(ctx, token); err != nil {
			log.Fatal(err)
		}
		return
	}

	n, err := newNotifier(*dryRun)
	if err != nil {
		log.Fatal(err)
	}

	if *test {
		if err := n.Send(ctx, "✅ blueairceramics watcher test message - notifications are working.", nil); err != nil {
			log.Fatalf("test message failed: %v", err)
		}
		log.Println("test message sent")
		return
	}

	client := &http.Client{Timeout: 20 * time.Second}
	previous := map[int64]bool{} // variant ID -> was in stock last check
	failures := 0                // consecutive failed checks, for backoff
	log.Printf("watching %s%s every %s", baseURL, collectionPath, *interval)

	for {
		started := time.Now()
		current, err := fetchInStock(ctx, client, *maxPages)
		extraWait := time.Duration(0)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			// Exponential backoff on errors (capped at 5 min); honour Retry-After on 429.
			extraWait = *interval << min(failures, 8)
			if extraWait > 5*time.Minute {
				extraWait = 5 * time.Minute
			}
			var rl rateLimitedError
			if errors.As(err, &rl) && rl.retryAfter > extraWait {
				extraWait = rl.retryAfter
			}
			log.Printf("check failed (retrying in %s): %v", extraWait, err)
		} else {
			failures = 0
			log.Printf("poll ok: %d variant(s) in stock (%s)", len(current), time.Since(started).Round(time.Millisecond))
			for id, it := range current {
				if previous[id] {
					continue // already notified for this stock window
				}
				log.Printf("NEW IN STOCK: %s", it.Name)
				text, links := formatMessage(it)
				if err := n.Send(ctx, text, links); err != nil {
					log.Printf("notification failed for %q: %v", it.Name, err)
					delete(current, id) // retry on next check
				}
			}
			next := make(map[int64]bool, len(current))
			for id := range current {
				next[id] = true
			}
			previous = next
		}

		// ±10% jitter so we don't poll on a rigid beat.
		wait := *interval + time.Duration((rand.Float64()*0.2-0.1)*float64(*interval))
		if extraWait > wait {
			wait = extraWait
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}
