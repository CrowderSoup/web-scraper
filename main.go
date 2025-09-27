package main

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"html/template"
	"log"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/PuerkitoBio/goquery"
	"github.com/gocolly/colly/v2"
)

//go:embed templates/index.html
var indexHTML string

//go:embed templates/results.html
var resultsHTML string

var (
	tplIndex   *template.Template
	tplResults *template.Template
)

func init() {
	// shared funcs
	fm := template.FuncMap{
		"add": func(a, b int) int { return a + b },
	}

	// parse templates
	tplIndex = template.Must(template.New("index").Parse(indexHTML))
	tplResults = template.Must(template.New("results").Funcs(fm).Parse(resultsHTML))
}

const (
	maxDepth         = 5
	defaultTimeout   = 30 * time.Second
	maxResultsToShow = 200 // safety cap; you can raise this if you want
)

type resultPage struct {
	URL      string
	Title    string
	Hits     int
	Snippets []string
}

type scrapeResponse struct {
	StartedURL string
	Keywords   []string
	Pages      []resultPage
	Duration   time.Duration
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", handleIndex)
	mux.HandleFunc("POST /scrape", handleScrape)

	srv := &http.Server{
		Addr:              ":8080",
		Handler:           logRequests(mux),
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("listening on http://localhost:8080")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func handleIndex(w http.ResponseWriter, r *http.Request) {
	_ = tplIndex.Execute(w, map[string]any{
		"MaxDepth": maxDepth,
	})
}

func handleScrape(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}

	rawURL := strings.TrimSpace(r.FormValue("url"))
	rawKeywords := strings.TrimSpace(r.FormValue("keywords"))

	// Basic validation
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		http.Error(w, "please provide a valid absolute URL (including http/https)", http.StatusBadRequest)
		return
	}

	// Limit crawl to same host
	host := u.Hostname()
	allowed := []string{host}
	if !strings.HasPrefix(host, "www.") {
		allowed = append(allowed, "www."+host)
	}

	// Normalize keywords
	keywords := splitKeywords(rawKeywords)
	if len(keywords) == 0 {
		http.Error(w, "please provide at least one keyword", http.StatusBadRequest)
		return
	}

	// Precompile regexes (case-insensitive, word-ish match but tolerant)
	var regs []*regexp.Regexp
	for _, kw := range keywords {
		pat := regexp.QuoteMeta(kw)
		re := regexp.MustCompile(`(?i)` + pat)
		regs = append(regs, re)
	}

	// Context with timeout for the whole crawl
	ctx, cancel := context.WithTimeout(r.Context(), defaultTimeout)
	defer cancel()

	type pageHit struct {
		URL      string
		Title    string
		Hits     int
		Snippets []string
	}

	resultsCh := make(chan pageHit, 128)
	var wg sync.WaitGroup

	c := colly.NewCollector(
		colly.AllowedDomains(allowed...),
		colly.MaxDepth(maxDepth),
		colly.Async(true),
		colly.UserAgent("Colly-HTMX-Demo/1.0"),
	)

	// Tame parallelism so we don't overload hosts
	if err := c.Limit(&colly.LimitRule{
		DomainGlob:  "*",
		Parallelism: 4,
		RandomDelay: 500 * time.Millisecond,
	}); err != nil {
		http.Error(w, "failed to set limits", http.StatusInternalServerError)
		return
	}

	// Respect the global context
	c.WithTransport(http.DefaultTransport)
	c.OnRequest(func(rq *colly.Request) {
		select {
		case <-ctx.Done():
			rq.Abort()
		default:
		}
	})

	// Extract links to follow
	c.OnHTML("a[href]", func(e *colly.HTMLElement) {
		link := e.Request.AbsoluteURL(strings.TrimSpace(e.Attr("href")))
		if link == "" {
			return
		}
		// Let AllowedDomains + MaxDepth do the heavy lifting
		_ = e.Request.Visit(link)
	})

	// Process each page for keyword hits
	c.OnResponse(func(resp *colly.Response) {
		// Stop early if context is done
		select {
		case <-ctx.Done():
			return
		default:
		}

		doc, err := goquery.NewDocumentFromReader(bytes.NewReader(resp.Body))
		if err != nil {
			return
		}
		title := strings.TrimSpace(doc.Find("title").First().Text())
		bodyText := squeezeSpaces(strings.TrimSpace(doc.Find("body").Text()))
		if bodyText == "" {
			return
		}

		hits, snippets := matchSnippets(bodyText, regs, 120 /* radius */, 3 /* max per page */)
		if hits > 0 {
			resultsCh <- pageHit{
				URL:      resp.Request.URL.String(),
				Title:    title,
				Hits:     hits,
				Snippets: snippets,
			}
		}
	})

	c.OnError(func(r *colly.Response, err error) {
		// Non-fatal; just log
		log.Printf("error %d on %s: %v", r.StatusCode, r.Request.URL, err)
	})

	// Collector runner
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = c.Visit(u.String())
		c.Wait()
		close(resultsCh)
	}()

	var pages []resultPage
collect:
	for {
		select {
		case <-ctx.Done():
			// Timed out; stop collecting
			break collect
		case ph, ok := <-resultsCh:
			if !ok {
				break collect
			}
			pages = append(pages, resultPage(ph))
			if len(pages) >= maxResultsToShow {
				break collect
			}
		}
	}

	wg.Wait()

	respData := scrapeResponse{
		StartedURL: u.String(),
		Keywords:   keywords,
		Pages:      pages,
		Duration:   time.Since(start),
	}

	// Render results partial for htmx swap
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tplResults.Execute(w, respData); err != nil {
		http.Error(w, "template error", http.StatusInternalServerError)
		return
	}
}

func splitKeywords(s string) []string {
	parts := strings.FieldsFunc(s, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r' || r == '\t'
	})
	out := make([]string, 0, len(parts))
	seen := map[string]struct{}{}
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		lp := strings.ToLower(p)
		if _, ok := seen[lp]; ok {
			continue
		}
		seen[lp] = struct{}{}
		out = append(out, p)
	}
	return out
}

func matchSnippets(text string, regs []*regexp.Regexp, radius, maxPerPage int) (int, []string) {
	type hit struct {
		start int
		end   int
		word  string
	}
	var hits []hit
	for _, re := range regs {
		locs := re.FindAllStringIndex(text, -1)
		for _, loc := range locs {
			hits = append(hits, hit{start: loc[0], end: loc[1], word: text[loc[0]:loc[1]]})
		}
	}
	if len(hits) == 0 {
		return 0, nil
	}

	// Build snippets (avoid overlaps, cap count)
	snips := make([]string, 0, maxPerPage)
	used := 0
	for _, h := range hits {
		if used >= maxPerPage {
			break
		}
		from := h.start - radius
		if from < 0 {
			from = 0
		}
		to := h.end + radius
		if to > len(text) {
			to = len(text)
		}
		sn := strings.TrimSpace(text[from:to])
		// Indicate trimming
		if from > 0 {
			sn = "… " + sn
		}
		if to < len(text) {
			sn = sn + " …"
		}
		snips = append(snips, sn)
		used++
	}
	return len(hits), snips
}

func squeezeSpaces(s string) string {
	// collapse whitespace to single spaces
	space := regexp.MustCompile(`\s+`)
	return space.ReplaceAllString(s, " ")
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.Printf("%s %s", r.Method, r.URL.String())
		next.ServeHTTP(w, r)
	})
}
