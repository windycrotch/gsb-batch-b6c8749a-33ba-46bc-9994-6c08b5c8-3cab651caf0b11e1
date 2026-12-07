package main

import (
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Obs is one reader HTTP observation captured by a concurrency hammer.
type Obs struct {
	Path   string
	Status int
	Title  string
	Slug   string
	Err    string
}

func oneReader(cl *Client, base, path string) Obs {
	st, env, _, err := cl.Do("GET", base, path, "", nil)
	o := Obs{Path: path, Status: st}
	if err != nil {
		o.Err = err.Error()
		return o
	}
	if b, perr := parseBlog(env.Data); perr == nil && b != nil {
		o.Title = b.Title
		o.Slug = b.Slug
	}
	return o
}

// parallelBurst fires total requests spread round-robin over paths, all
// released simultaneously through a start channel.
func parallelBurst(h *Harness, paths []string, total int) []Obs {
	var wg sync.WaitGroup
	var mu sync.Mutex
	obs := make([]Obs, 0, total)
	start := make(chan struct{})
	for i := 0; i < total; i++ {
		p := paths[i%len(paths)]
		wg.Add(1)
		go func(path string) {
			defer wg.Done()
			<-start
			o := oneReader(h.fast, h.cfg.BlogBase, path)
			mu.Lock()
			obs = append(obs, o)
			mu.Unlock()
		}(p)
	}
	close(start)
	wg.Wait()
	return obs
}

// hammer runs workers continuously for duration across the given paths.
func hammer(h *Harness, paths []string, duration time.Duration, workers int) []Obs {
	end := time.Now().Add(duration)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var obs []Obs
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(time.Now().UnixNano() + int64(worker)*7919))
			for time.Now().Before(end) {
				p := paths[r.Intn(len(paths))]
				o := oneReader(h.fast, h.cfg.BlogBase, p)
				mu.Lock()
				obs = append(obs, o)
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	return obs
}

func hammerAsync(h *Harness, paths []string, duration time.Duration, workers int) <-chan []Obs {
	ch := make(chan []Obs, 1)
	go func() { ch <- hammer(h, paths, duration, workers) }()
	return ch
}

func summarize(obs []Obs) (total, n200, n404, n5xx, nErr int, sample string) {
	for _, o := range obs {
		total++
		switch {
		case o.Err != "":
			nErr++
			if sample == "" {
				sample = fmt.Sprintf("%+v", o)
			}
		case o.Status == 200:
			n200++
			if sample == "" {
				sample = fmt.Sprintf("%+v", o)
			}
		case o.Status == 404:
			n404++
		case o.Status >= 500:
			n5xx++
			if sample == "" {
				sample = fmt.Sprintf("%+v", o)
			}
		default:
			if sample == "" {
				sample = fmt.Sprintf("%+v", o)
			}
		}
	}
	return
}

// assertObsAll asserts every observation matches the expected status/content.
func assertObsAll(h *Harness, obs []Obs, wantStatus int, wantTitle, wantSlug, name string) {
	bad := 0
	var sample string
	for _, o := range obs {
		ok := o.Status == wantStatus && o.Err == ""
		if ok && wantTitle != "" && o.Title != wantTitle {
			ok = false
		}
		if ok && wantSlug != "" && o.Slug != wantSlug {
			ok = false
		}
		if !ok {
			bad++
			if sample == "" {
				sample = fmt.Sprintf("%+v", o)
			}
		}
	}
	h.chk.Check(bad == 0, name,
		fmt.Sprintf("requests=%d bad=%d sample=%s", len(obs), bad, sample))
}

func checkReaderVersion(h *Harness, path, wantTitle, wantSlug, name string) *Blog {
	st, b, env, err := h.readerGet(path)
	detail := fmt.Sprintf("path=%s status=%d code=%s message=%s err=%v", path, st, env.Code, env.Message, err)
	h.chk.Check(err == nil && st == 200 && b != nil && b.Title == wantTitle && b.Slug == wantSlug, name,
		detail+" got="+fmt.Sprintf("%+v", b))
	return b
}

func checkReader404(h *Harness, path, name string) {
	st, _, env, err := h.readerGet(path)
	h.chk.Check(err == nil && st == 404, name,
		fmt.Sprintf("path=%s status=%d code=%s message=%s err=%v", path, st, env.Code, env.Message, err))
}

// ---------------------------------------------------------------------------
// Suite 1: normal lifecycle, every write invalidates both read paths.
// ---------------------------------------------------------------------------

func suiteNormal(h *Harness) {
	tag := h.tag
	slug1 := "n-slug-" + tag
	slug2 := "n-slug-new-" + tag
	titleV1 := "Normal Title v1 " + tag
	titleV2 := "Normal Title v2 " + tag
	titleV3 := "Normal Title v3 " + tag
	bodyV2Text := "Normal draft body v2 " + tag

	b := h.createBlog(slug1, titleV1)
	if b == nil || b.ID == "" {
		return
	}
	id := b.ID
	h.state.Normal = &BlogRef{ID: id, Slug: slug1, NewSlug: slug2, Title: titleV3}

	// Author reads its own freshly created draft.
	st, env, _, err := h.cl.Do("GET", h.cfg.BlogBase, "/author/id/"+id, h.state.Token, nil)
	ab, _ := parseBlog(env.Data)
	h.chk.Check(err == nil && st == 200 && ab.Submitted == false && ab.Drafted == true && ab.Published == false,
		"author GET own draft: drafted=true, submitted=false, published=false",
		fmt.Sprintf("status=%d blog=%+v err=%v message=%s", st, ab, err, env.Message))

	drafts, stList, _ := h.authorList("drafts")
	h.chk.Check(stList == 200 && listHas(drafts, id), "author drafts list contains the new blog",
		fmt.Sprintf("status=%d ids=%v", stList, blogIDs(drafts)))
	submitted, stList, _ := h.authorList("submitted")
	h.chk.Check(stList == 200 && !listHas(submitted, id), "author submitted list empty of the fresh draft",
		fmt.Sprintf("ids=%v", blogIDs(submitted)))
	published, stList, _ := h.authorList("published")
	h.chk.Check(stList == 200 && !listHas(published, id), "author published list empty of the fresh draft",
		fmt.Sprintf("ids=%v", blogIDs(published)))

	// A draft must not be readable on either public path.
	checkReader404(h, "/id/"+id, "draft: reader id path returns 404")
	checkReader404(h, "/slug/"+slug1, "draft: reader slug path returns 404")

	// Author updates title/description/draft text.
	updateBody := map[string]any{
		"_id":         id,
		"title":       titleV2,
		"description": "Normal description v2 " + tag,
		"draftText":   bodyV2Text,
	}
	st, env, _ = h.api("PUT", "/author/", updateBody)
	ub, _ := parseBlog(env.Data)
	h.chk.Check(st == 200 && env.Code == "10000" && ub.Title == titleV2,
		"author update returns the new title v2",
		fmt.Sprintf("status=%d message=%s title=%q", st, env.Message, ub.Title))

	// Submit: the blog must move to the submitted list and out of drafts.
	st, env, _ = h.api("PUT", "/author/submit/id/"+id, nil)
	h.chk.Check(st == 200 && env.Code == "10000", "author submit succeeds",
		fmt.Sprintf("status=%d message=%s", st, env.Message))

	st, env, _, _ = h.cl.Do("GET", h.cfg.BlogBase, "/author/id/"+id, h.state.Token, nil)
	ab2, _ := parseBlog(env.Data)
	h.chk.Check(st == 200 && ab2.Submitted == true && ab2.Drafted == false,
		"author GET after submit: submitted=true, drafted=false (list state coherent)",
		fmt.Sprintf("status=%d blog=%+v", st, ab2))

	submitted, _, _ = h.authorList("submitted")
	h.chk.Check(listHas(submitted, id), "after submit: blog appears in /author/submitted immediately",
		fmt.Sprintf("ids=%v", blogIDs(submitted)))
	drafts, _, _ = h.authorList("drafts")
	h.chk.Check(!listHas(drafts, id), "after submit: blog leaves /author/drafts",
		fmt.Sprintf("ids=%v", blogIDs(drafts)))

	// Still not public until the editor publishes.
	checkReader404(h, "/id/"+id, "submitted-not-published: id path 404")
	checkReader404(h, "/slug/"+slug1, "submitted-not-published: slug path 404")

	// Editor publishes (real editor route + EDITOR role granted to the user).
	st, env, _ = h.api("PUT", "/editor/publish/id/"+id, nil)
	h.chk.Check(st == 200 && env.Code == "10000", "editor publish succeeds",
		fmt.Sprintf("status=%d message=%s", st, env.Message))

	published, _, _ = h.authorList("published")
	h.chk.Check(listHas(published, id), "after publish: blog appears in /author/published",
		fmt.Sprintf("ids=%v", blogIDs(published)))

	// Prime both reader paths and verify v2 content + cross-path equality.
	rID := checkReaderVersion(h, "/id/"+id, titleV2, slug1, "after publish: id path serves v2")
	rSlug := checkReaderVersion(h, "/slug/"+slug1, titleV2, slug1, "after publish: slug path serves v2")
	h.chk.Check(rID != nil && rID.Text == bodyV2Text,
		"public text is the published draft snapshot (draftText copied to text)",
		fmt.Sprintf("text=%q", rID.Text))

	st1, e1, _, _ := h.fast.Do("GET", h.cfg.BlogBase, "/id/"+id, "", nil)
	st2, e2, _, _ := h.fast.Do("GET", h.cfg.BlogBase, "/slug/"+slug1, "", nil)
	h.chk.Check(st1 == 200 && st2 == 200 && rawCanonical(e1.Data) == rawCanonical(e2.Data),
		"id and slug read paths return byte-semantically identical content",
		fmt.Sprintf("st=%d/%d", st1, st2))
	_ = rSlug

	// Rename slug AND change title while the blog is published: the exact
	// scenario that previously left stale id/old-slug keys alive.
	renameBody := map[string]any{
		"_id":         id,
		"title":       titleV3,
		"slug":        slug2,
		"description": "Normal description v3 " + tag,
	}
	st, env, _ = h.api("PUT", "/author/", renameBody)
	ub3, _ := parseBlog(env.Data)
	h.chk.Check(st == 200 && env.Code == "10000" && ub3.Slug == slug2 && ub3.Title == titleV3,
		"rename+retitle update returns new slug/title",
		fmt.Sprintf("status=%d message=%s slug=%q title=%q", st, env.Message, ub3.Slug, ub3.Title))

	// Repeated immediate reads: no stale window after the write response.
	for round := 1; round <= 5; round++ {
		checkReaderVersion(h, "/id/"+id, titleV3, slug2,
			fmt.Sprintf("rename settled round %d: id path serves v3/new-slug", round))
		checkReaderVersion(h, "/slug/"+slug2, titleV3, slug2,
			fmt.Sprintf("rename settled round %d: new slug serves v3", round))
		checkReader404(h, "/slug/"+slug1,
			fmt.Sprintf("rename settled round %d: OLD slug is 404", round))
	}

	// Simultaneous burst right after the rename.
	burst := parallelBurst(h, []string{"/id/" + id, "/slug/" + slug2}, 40)
	assertObsAll(h, burst, 200, titleV3, slug2,
		"post-rename parallel burst (40 requests): every id/new-slug read is v3")
	oldBurst := parallelBurst(h, []string{"/slug/" + slug1}, 12)
	assertObsAll(h, oldBurst, 404, "", "",
		"post-rename parallel burst on OLD slug: all 404")

	st1, e1, _, _ = h.fast.Do("GET", h.cfg.BlogBase, "/id/"+id, "", nil)
	st2, e2, _, _ = h.fast.Do("GET", h.cfg.BlogBase, "/slug/"+slug2, "", nil)
	h.chk.Check(st1 == 200 && st2 == 200 && rawCanonical(e1.Data) == rawCanonical(e2.Data),
		"after rename: id and NEW slug paths return identical v3 content",
		fmt.Sprintf("st=%d/%d", st1, st2))

	// White-box cache protocol evidence (Redis DB 2 of verify-redis-blog).
	wantIDPtr := "L" + id + ":5" // create=1, update v2=2, submit=3, publish=4, rename=5
	h.chk.Check(h.dk.RedisGet("blog:id:"+id) == wantIDPtr,
		"redis: id pointer fenced to live revision 5",
		"got="+h.dk.RedisGet("blog:id:"+id))
	h.chk.Check(h.dk.RedisGet("blog:slug:"+slug2) == wantIDPtr,
		"redis: new-slug pointer fenced to live revision 5",
		"got="+h.dk.RedisGet("blog:slug:"+slug2))
	h.chk.Check(h.dk.RedisGet("blog:slug:"+slug1) == "T"+id+":5",
		"redis: OLD slug pointer is a tombstone at revision 5",
		"got="+h.dk.RedisGet("blog:slug:"+slug1))
	h.chk.Check(h.dk.RedisExists("blog_"+id) == 0,
		"redis: legacy fixed id key blog_<id> removed",
		fmt.Sprintf("exists=%d", h.dk.RedisExists("blog_"+id)))
	h.chk.Check(h.dk.RedisExists("blog_"+slug1) == 0,
		"redis: legacy fixed old-slug key blog_<oldslug> removed",
		fmt.Sprintf("exists=%d", h.dk.RedisExists("blog_"+slug1)))

	// Deactivate / take offline (DELETE /author/id/:id).
	st, env, _ = h.api("DELETE", "/author/id/"+id, nil)
	h.chk.Check(st == 200 && env.Code == "10000", "author deactivate (offline) succeeds",
		fmt.Sprintf("status=%d message=%s", st, env.Message))

	for round := 1; round <= 4; round++ {
		checkReader404(h, "/id/"+id, fmt.Sprintf("offline round %d: id path 404", round))
		checkReader404(h, "/slug/"+slug2, fmt.Sprintf("offline round %d: current slug 404", round))
		checkReader404(h, "/slug/"+slug1, fmt.Sprintf("offline round %d: old slug 404", round))
	}
	offBurst := parallelBurst(h, []string{"/id/" + id, "/slug/" + slug2, "/slug/" + slug1}, 36)
	assertObsAll(h, offBurst, 404, "", "", "post-deactivate parallel burst: all reader paths 404")

	h.chk.Check(h.dk.RedisGet("blog:id:"+id) == "T"+id+":6",
		"redis: id pointer tombstoned at revision 6 (deactivate)",
		"got="+h.dk.RedisGet("blog:id:"+id))
	h.chk.Check(h.dk.RedisGet("blog:slug:"+slug2) == "T"+id+":6",
		"redis: current-slug pointer tombstoned at revision 6",
		"got="+h.dk.RedisGet("blog:slug:"+slug2))

	for _, kind := range []string{"drafts", "submitted", "published"} {
		bs, lst, _ := h.authorList(kind)
		h.chk.Check(lst == 200 && !listHas(bs, id),
			"after deactivate: blog absent from /author/"+kind,
			fmt.Sprintf("ids=%v", blogIDs(bs)))
	}
	st, env, _, _ = h.cl.Do("GET", h.cfg.BlogBase, "/author/id/"+id, h.state.Token, nil)
	h.chk.Check(st == 404, "author GET deactivated blog returns 404 (status filter)",
		fmt.Sprintf("status=%d message=%s", st, env.Message))
}

// ---------------------------------------------------------------------------
// Suite 2: concurrency.
// ---------------------------------------------------------------------------

func suiteConcurrency(h *Harness) {
	// ---- C1: continuous rapid submit/withdraw on an unpublished blog ----
	c1slug := "c-sw-" + h.tag
	c1 := h.createBlog(c1slug, "Concurrency SubmitWithdraw "+h.tag)
	if c1 == nil || c1.ID == "" {
		return
	}
	c1id := c1.ID
	checkReader404(h, "/id/"+c1id, "C1 baseline: unpublished blog id 404")
	checkReader404(h, "/slug/"+c1slug, "C1 baseline: unpublished blog slug 404")

	burstDur := 4 * time.Second
	var writerWG sync.WaitGroup
	var writerMu sync.Mutex
	writerBad := 0
	writerCalls := 0
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		end := time.Now().Add(burstDur)
		i := 0
		for time.Now().Before(end) {
			path := "/author/submit/id/" + c1id
			if i%2 == 1 {
				path = "/author/withdraw/id/" + c1id
			}
			st, env, _, _ := h.cl.Do("PUT", h.cfg.BlogBase, path, h.state.Token, nil)
			writerMu.Lock()
			writerCalls++
			if st != 200 || env.Code != "10000" {
				writerBad++
			}
			writerMu.Unlock()
			i++
		}
	}()

	readerObs := hammer(h, []string{"/id/" + c1id, "/slug/" + c1slug}, burstDur, 6)

	// Concurrent author list polling.
	listStop := make(chan struct{})
	var listMu sync.Mutex
	submittedSeesTrue, submittedSeesFalse := 0, 0
	draftsSeesTrue, draftsSeesFalse := 0, 0
	var listWG sync.WaitGroup
	listWG.Add(1)
	go func() {
		defer listWG.Done()
		ticker := time.NewTicker(120 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-listStop:
				return
			case <-ticker.C:
				subs, _, _ := h.authorList("submitted")
				drafts, _, _ := h.authorList("drafts")
				listMu.Lock()
				if listHas(subs, c1id) {
					submittedSeesTrue++
				} else {
					submittedSeesFalse++
				}
				if listHas(drafts, c1id) {
					draftsSeesTrue++
				} else {
					draftsSeesFalse++
				}
				listMu.Unlock()
			}
		}
	}()

	writerWG.Wait()
	close(listStop)
	listWG.Wait()

	h.chk.Check(writerBad == 0,
		fmt.Sprintf("C1: all %d rapid submit/withdraw writes succeeded", writerCalls),
		fmt.Sprintf("bad=%d", writerBad))

	total, n200, n404, n5xx, nErr, sample := summarize(readerObs)
	h.chk.Check(n200 == 0 && n5xx == 0 && nErr == 0,
		fmt.Sprintf("C1: %d concurrent reader requests during submit/withdraw burst never leaked the unpublished blog", total),
		fmt.Sprintf("200=%d 404=%d 5xx=%d err=%d sample=%s", n200, n404, n5xx, nErr, sample))
	h.chk.Check(n404 == total, "C1: every concurrent reader request was a clean 404",
		fmt.Sprintf("total=%d 404=%d", total, n404))

	// Settle on withdraw and verify author lists/state converge.
	st, env, _ := h.api("PUT", "/author/withdraw/id/"+c1id, nil)
	h.chk.Check(st == 200, "C1: final withdraw settles the blog to draft", env.Message)
	st, env, _, _ = h.cl.Do("GET", h.cfg.BlogBase, "/author/id/"+c1id, h.state.Token, nil)
	c1priv, _ := parseBlog(env.Data)
	h.chk.Check(st == 200 && c1priv.Submitted == false && c1priv.Drafted == true,
		"C1: author GET after burst shows submitted=false/drafted=true",
		fmt.Sprintf("status=%d blog=%+v", st, c1priv))
	subs, _, _ := h.authorList("submitted")
	drafts, _, _ := h.authorList("drafts")
	h.chk.Check(!listHas(subs, c1id), "C1: settled blog absent from /author/submitted", "")
	h.chk.Check(listHas(drafts, c1id), "C1: settled blog present in /author/drafts", "")
	checkReader404(h, "/id/"+c1id, "C1 settled: id 404")
	checkReader404(h, "/slug/"+c1slug, "C1 settled: slug 404")
	fmt.Printf("       (C1 list polling observed submitted present=%d/absent=%d, drafts present=%d/absent=%d -- intermediate states expected during the burst)\n",
		submittedSeesTrue, submittedSeesFalse, draftsSeesTrue, draftsSeesFalse)

	// ---- C2: slug-rename races, including renaming back to a tombstoned slug ----
	s0 := "c-rename-s0-" + h.tag
	c2 := h.createBlog(s0, "Race Title r1 "+h.tag)
	if c2 == nil || c2.ID == "" {
		return
	}
	c2id := c2.ID
	h.submitAndPublish(c2id)
	_, _, _, _ = h.readerGet("/id/" + c2id)
	_, _, _, _ = h.readerGet("/slug/" + s0)

	type cycle struct{ oldSlug, newSlug, title string }
	cycles := []cycle{
		{s0, "c-rename-s1-" + h.tag, "Race Title r2 " + h.tag},
		{"c-rename-s1-" + h.tag, "c-rename-s2-" + h.tag, "Race Title r3 " + h.tag},
		{"c-rename-s2-" + h.tag, "c-rename-s3-" + h.tag, "Race Title r4 " + h.tag},
		{"c-rename-s3-" + h.tag, s0, "Race Title r5 " + h.tag}, // reuse the original slug
	}
	allowedTitles := map[string]bool{
		"Race Title r1 " + h.tag: true,
		"Race Title r2 " + h.tag: true,
		"Race Title r3 " + h.tag: true,
		"Race Title r4 " + h.tag: true,
		"Race Title r5 " + h.tag: true,
	}

	for i, cy := range cycles {
		paths := []string{"/id/" + c2id, "/slug/" + cy.oldSlug, "/slug/" + cy.newSlug}
		obsCh := hammerAsync(h, paths, 1400*time.Millisecond, 8)
		time.Sleep(250 * time.Millisecond) // let the hammer populate caches / be in flight
		renameBody := map[string]any{"_id": c2id, "title": cy.title, "slug": cy.newSlug}
		st, env, _ := h.api("PUT", "/author/", renameBody)
		h.chk.Check(st == 200 && env.Code == "10000",
			fmt.Sprintf("C2 cycle %d: rename %s -> %s", i+1, cy.oldSlug, cy.newSlug),
			fmt.Sprintf("status=%d message=%s", st, env.Message))
		obs := <-obsCh

		// Safety property over the whole race stream: a 200 on a slug path must
		// carry the SAME slug as the requested key (no "new slug -> old
		// content/key mismatch"), titles must be committed versions of this
		// blog, and there must be no 5xx/transport errors.
		badStream := 0
		var sample string
		for _, o := range obs {
			bad := false
			if o.Err != "" || o.Status >= 500 {
				bad = true
			}
			if o.Status == 200 {
				if !allowedTitles[o.Title] {
					bad = true
				}
				if strings.HasPrefix(o.Path, "/slug/") {
					want := strings.TrimPrefix(o.Path, "/slug/")
					if o.Slug != want {
						bad = true
					}
				}
			}
			if bad {
				badStream++
				if sample == "" {
					sample = fmt.Sprintf("%+v", o)
				}
			}
		}
		h.chk.Check(badStream == 0,
			fmt.Sprintf("C2 cycle %d: race stream (%d reads) has no mismatch/5xx", i+1, len(obs)),
			fmt.Sprintf("bad=%d sample=%s", badStream, sample))

		// The strict no-window check: a simultaneous burst immediately after
		// the write response must all see the NEW version.
		burst := parallelBurst(h, []string{"/id/" + c2id, "/slug/" + cy.newSlug}, 30)
		assertObsAll(h, burst, 200, cy.title, cy.newSlug,
			fmt.Sprintf("C2 cycle %d settled burst: id+new-slug all serve %q", i+1, cy.title))

		checkReaderVersion(h, "/id/"+c2id, cy.title, cy.newSlug,
			fmt.Sprintf("C2 cycle %d settled: id path = new version", i+1))
		checkReaderVersion(h, "/slug/"+cy.newSlug, cy.title, cy.newSlug,
			fmt.Sprintf("C2 cycle %d settled: new slug = new version", i+1))
		checkReader404(h, "/slug/"+cy.oldSlug,
			fmt.Sprintf("C2 cycle %d settled: old slug %s is 404", i+1, cy.oldSlug))
	}

	// After cycling back to the original slug (which had been tombstoned),
	// the reused key must serve the newest content, while the intermediate
	// slugs stay dead.
	checkReaderVersion(h, "/slug/"+s0, "Race Title r5 "+h.tag, s0,
		"C2 final: reused original slug (previously tombstoned) serves r5, not stale r1")
	checkReaderVersion(h, "/id/"+c2id, "Race Title r5 "+h.tag, s0,
		"C2 final: id path serves r5 with the reused slug")
	for _, dead := range []string{"c-rename-s1-" + h.tag, "c-rename-s2-" + h.tag, "c-rename-s3-" + h.tag} {
		checkReader404(h, "/slug/"+dead, "C2 final: retired intermediate slug "+dead+" is 404")
	}

	// ---- C3: rapid submit/withdraw on an already-published blog while ----
	// ---- readers hammer both paths; content is unchanged by these flags. ----
	c3slug := "c-pub-sw-" + h.tag
	c3title := "Race Pub r1 " + h.tag
	c3 := h.createBlog(c3slug, c3title)
	if c3 == nil || c3.ID == "" {
		return
	}
	c3id := c3.ID
	h.submitAndPublish(c3id)
	_, _, _, _ = h.readerGet("/id/" + c3id)
	_, _, _, _ = h.readerGet("/slug/" + c3slug)

	dur := 4 * time.Second
	var wg3 sync.WaitGroup
	var mu3 sync.Mutex
	w3Bad, w3Calls := 0, 0
	wg3.Add(1)
	go func() {
		defer wg3.Done()
		end := time.Now().Add(dur)
		i := 0
		for time.Now().Before(end) {
			path := "/author/submit/id/" + c3id
			if i%2 == 1 {
				path = "/author/withdraw/id/" + c3id
			}
			st, env, _, _ := h.cl.Do("PUT", h.cfg.BlogBase, path, h.state.Token, nil)
			mu3.Lock()
			w3Calls++
			if st != 200 || env.Code != "10000" {
				w3Bad++
			}
			mu3.Unlock()
			i++
		}
	}()
	obs3 := hammer(h, []string{"/id/" + c3id, "/slug/" + c3slug}, dur, 8)
	wg3.Wait()

	h.chk.Check(w3Bad == 0, fmt.Sprintf("C3: %d rapid submit/withdraw writes on published blog succeeded", w3Calls),
		fmt.Sprintf("bad=%d", w3Bad))
	assertObsAll(h, obs3, 200, c3title, c3slug,
		fmt.Sprintf("C3: %d concurrent reader requests always served the consistent published version", len(obs3)))
	checkReaderVersion(h, "/id/"+c3id, c3title, c3slug, "C3 settled: id path consistent")
	checkReaderVersion(h, "/slug/"+c3slug, c3title, c3slug, "C3 settled: slug path consistent")
}

func blogIDs(bs []Blog) []string {
	ids := make([]string, 0, len(bs))
	for _, b := range bs {
		ids = append(ids, b.ID)
	}
	return ids
}

// ---------------------------------------------------------------------------
// Suite 3: Redis outage / cache anomaly and recovery.
// ---------------------------------------------------------------------------

func suiteFailure(h *Harness) {
	fslug := "f-fail-" + h.tag
	fnew := "f-fail-new-" + h.tag
	ft1 := "Fail Title v1 " + h.tag
	ft2 := "Fail Title v2 " + h.tag

	f := h.createBlog(fslug, ft1)
	if f == nil || f.ID == "" {
		return
	}
	fid := f.ID
	h.state.Failure = &BlogRef{ID: fid, Slug: fslug, NewSlug: fnew, Title: ft2, OldTitle: ft1}
	h.submitAndPublish(fid)

	// Prime both cache paths.
	for i := 0; i < 3; i++ {
		_, _, _, _ = h.readerGet("/id/" + fid)
		_, _, _, _ = h.readerGet("/slug/" + fslug)
	}
	before := h.dk.RedisDBSize()
	h.chk.Check(before > 0, "F: reader traffic populated the Redis cache before fault injection",
		fmt.Sprintf("DBSIZE=%d", before))
	h.chk.Check(h.dk.RedisGet("blog:id:"+fid) == "L"+fid+":3",
		"F: primed id pointer at revision 3 (create=1, submit=2, publish=3)",
		"got="+h.dk.RedisGet("blog:id:"+fid))

	// Inject the fault: Redis blog container stopped.
	if err := h.dk.StopRedis(); err != nil {
		h.chk.Check(false, "F: stop verify-redis-blog container", err.Error())
		return
	}
	h.chk.Check(true, "F: injected Redis outage by stopping verify-redis-blog", "")
	time.Sleep(2 * time.Second)

	// Reads during the outage must fall back to MongoDB and return v1.
	for i := 1; i <= 4; i++ {
		checkReaderVersion(h, "/id/"+fid, ft1, fslug,
			fmt.Sprintf("F outage read #%d: id path falls back to DB (v1)", i))
		checkReaderVersion(h, "/slug/"+fslug, ft1, fslug,
			fmt.Sprintf("F outage read #%d: slug path falls back to DB (v1)", i))
	}

	// A successful write while the cache is down must still commit to MongoDB
	// and the subsequent reads must observe it (cache reconciliation failures
	// must not block or corrupt the write).
	upd := map[string]any{
		"_id":         fid,
		"title":       ft2,
		"slug":        fnew,
		"description": "Fail description v2 " + h.tag,
	}
	st, env, _ := h.api("PUT", "/author/", upd)
	h.chk.Check(st == 200 && env.Code == "10000",
		"F: rename+update write succeeds while Redis is unavailable",
		fmt.Sprintf("status=%d message=%s", st, env.Message))

	for i := 1; i <= 3; i++ {
		checkReaderVersion(h, "/id/"+fid, ft2, fnew,
			fmt.Sprintf("F outage after write #%d: id serves committed v2", i))
		checkReaderVersion(h, "/slug/"+fnew, ft2, fnew,
			fmt.Sprintf("F outage after write #%d: new slug serves committed v2", i))
		checkReader404(h, "/slug/"+fslug,
			fmt.Sprintf("F outage after write #%d: old slug 404 from DB", i))
	}
	outBurst := parallelBurst(h, []string{"/id/" + fid, "/slug/" + fnew}, 24)
	assertObsAll(h, outBurst, 200, ft2, fnew,
		"F outage burst: all id/new-slug reads return DB truth v2")
	oldBurst := parallelBurst(h, []string{"/slug/" + fslug}, 8)
	assertObsAll(h, oldBurst, 404, "", "", "F outage burst: old slug all 404")

	// Recover Redis.
	if err := h.dk.StartRedis(); err != nil {
		h.chk.Check(false, "F: start verify-redis-blog container", err.Error())
		return
	}
	h.chk.Check(true, "F: Redis recovered (container started)", "")

	// Wait for the service-side reconnect reconciler to log the FLUSH (its
	// down->up transition watcher runs every second). The blog log path is
	// passed by run.sh; if unavailable, fall back to a fixed grace wait.
	flushed := h.waitForCacheFlushLog(30 * time.Second)
	if h.cfg.BlogLog != "" {
		h.chk.Check(flushed, "F: blog reconnect reconciler flushed the cache DB after Redis recovery",
			"flush marker not found in "+h.cfg.BlogLog+" within 30s")
	} else {
		time.Sleep(3 * time.Second)
	}
	time.Sleep(500 * time.Millisecond)

	// Immediate post-recovery correctness: cache was cleared, reads rebuild
	// from the committed database state (v2/new slug).
	for i := 1; i <= 4; i++ {
		checkReaderVersion(h, "/id/"+fid, ft2, fnew,
			fmt.Sprintf("F recovery read #%d: id correct after cache rebuild", i))
		checkReaderVersion(h, "/slug/"+fnew, ft2, fnew,
			fmt.Sprintf("F recovery read #%d: new slug correct after cache rebuild", i))
		checkReader404(h, "/slug/"+fslug,
			fmt.Sprintf("F recovery read #%d: old slug still 404", i))
	}
	recBurst := parallelBurst(h, []string{"/id/" + fid, "/slug/" + fnew}, 30)
	assertObsAll(h, recBurst, 200, ft2, fnew,
		"F recovery burst: all reads correct after Redis restoration")

	// Cache is repopulated with the fenced revision 4 token.
	h.chk.Check(h.dk.RedisGet("blog:id:"+fid) == "L"+fid+":4",
		"F: post-recovery id pointer rebuilt at revision 4",
		"got="+h.dk.RedisGet("blog:id:"+fid))
	h.chk.Check(h.dk.RedisGet("blog:slug:"+fnew) == "L"+fid+":4",
		"F: post-recovery new-slug pointer rebuilt at revision 4",
		"got="+h.dk.RedisGet("blog:slug:"+fnew))
	h.chk.Check(h.dk.RedisDBSize() > 0, "F: cache repopulated after recovery",
		fmt.Sprintf("DBSIZE=%d", h.dk.RedisDBSize()))
}

// waitForCacheFlushLog polls the blog service log for the reconnect flush
// marker emitted by StartCacheReconnectReconciler.
func (h *Harness) waitForCacheFlushLog(d time.Duration) bool {
	if h.cfg.BlogLog == "" {
		return false
	}
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if b, err := readFileTail(h.cfg.BlogLog); err == nil && strings.Contains(string(b), "flushing blog cache DB") {
			return true
		}
		time.Sleep(500 * time.Millisecond)
	}
	return false
}

// runBootdown is the -bootdown mode: run.sh has stopped Redis and restarted
// the blog service, so this verifies a fresh process with no cache and no
// reachable Redis still serves correct database content.
func runBootdown(cfg Config, chk *Checker) int {
	st, err := loadState(cfg.StateFile)
	if err != nil {
		fmt.Println("bootdown: cannot load state file:", err)
		return 2
	}
	f := st.Failure
	if f == nil {
		fmt.Println("bootdown: state file has no failure blog reference")
		return 2
	}
	cl := &Client{hc: &http.Client{Timeout: 20 * time.Second}}
	get := func(path string) (int, *Blog, error) {
		s, env, _, err := cl.Do("GET", cfg.BlogBase, path, "", nil)
		b, _ := parseBlog(env.Data)
		return s, b, err
	}

	s1, b1, err := get("/id/" + f.ID)
	chk.Check(err == nil && s1 == 200 && b1 != nil && b1.Title == f.Title && b1.Slug == f.NewSlug,
		"BOOTDOWN (blog restarted, Redis down): id path serves committed DB truth",
		fmt.Sprintf("status=%d blog=%+v err=%v", s1, b1, err))

	s2, b2, err := get("/slug/" + f.NewSlug)
	chk.Check(err == nil && s2 == 200 && b2 != nil && b2.Title == f.Title && b2.Slug == f.NewSlug,
		"BOOTDOWN (blog restarted, Redis down): new-slug path serves committed DB truth",
		fmt.Sprintf("status=%d blog=%+v err=%v", s2, b2, err))

	s3, _, err := get("/slug/" + f.Slug)
	chk.Check(err == nil && s3 == 404,
		"BOOTDOWN (blog restarted, Redis down): old slug returns 404",
		fmt.Sprintf("status=%d err=%v", s3, err))

	return chk.Summary()
}
