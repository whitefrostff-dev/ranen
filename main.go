package main

import (
	"bytes"
	"compress/gzip"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"log"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
)

type User struct {
	ID, Email, Name, Username     string
	Country                       string
	Verified, Admin, Banned, Hide bool
	Seen                          int64
	Following                     []string
	DOB                           string
	Agreed                        int64
	Bio                           string
	Website                       string
	Saved                         []string
	Avatar, Cover                 string
	Blocked                       []string
}
type Comment struct {
	ID, Parent string
	User, Text string
	TS         int64
	Likes      []string
}
type Post struct {
	More                        []string
	Poll                        *Poll
	ID, User, Text, Media, Kind string
	TS                          int64
	Likes                       []string
	Comments                    []Comment
	Comm                        string
}
type Msg struct {
	From, To, Text, Kind, Media string
	TS                          int64
	Read                        bool
	ID, Reply                   string
	Edited                      bool
	React                       map[string]string
	Exp                         int64
	Rd                          bool
}
type Notif struct {
	To, From, Type, Post string
	TS                   int64
	Seen                 bool
}
type Group struct {
	ID, Name, Owner string
	Members         []string
	Msgs            []Msg
}
type Status struct {
	ID, User, Text, Media, Kind string
	TS                          int64
}
type ChPost struct {
	Text string
	TS   int64
}
type Channel struct {
	ID, Name, Desc, Owner string
	Subs                  []string
	Posts                 []ChPost
}
type Report struct {
	ID, Post, By, Reason string
	TS                   int64
}
type State struct {
	X        Extra
	X2       Ext2
	X3       Ext3
	X4       Ext4
	X5       Ext5
	X6       Ext6
	X7       Ext7
	X8       Ext8
	X9       Ext9
	X10      Ext10
	X11      Ext11
	X12      Ext12
	X13      Ext13
	X14      Ext14
	X15      Ext15
	X18      Ext18
	Users    map[string]*User
	Posts    []*Post
	Msgs     []Msg
	Notifs   []Notif
	Sess     map[string]string
	Groups   []*Group
	Statuses []*Status
	Channels []*Channel
	Reports  []*Report
	Notice   string
	SessTS   map[string]int64
	Log      []string
}

var (
	S   = State{Users: map[string]*User{}, Sess: map[string]string{}}
	mu  sync.Mutex
	env = os.Getenv
)

// ---------- storage: Neon (state), Supabase (media), or local state.json ----------
func sb(method, path string, body io.Reader, ct string) (*http.Response, error) {
	r, _ := http.NewRequest(method, env("SUPABASE_URL")+path, body)
	r.Header.Set("apikey", env("SUPABASE_KEY"))
	r.Header.Set("Authorization", "Bearer "+env("SUPABASE_KEY"))
	r.Header.Set("Prefer", "resolution=merge-duplicates")
	if ct != "" {
		r.Header.Set("Content-Type", ct)
	}
	if method == "POST" && strings.HasPrefix(path, "/storage/v1/object/media/") {
		r.Header.Set("Cache-Control", "max-age=31536000")
	}
	return hu.Do(r)
}

// Neon (Postgres) over HTTPS: no driver needed. Set DATABASE_URL to your Neon connection string.
func neon(q string, p ...any) ([]map[string]json.RawMessage, error) {
	u, e := url.Parse(env("DATABASE_URL"))
	if e != nil {
		return nil, e
	}
	if p == nil {
		p = []any{}
	}
	b, _ := json.Marshal(map[string]any{"query": q, "params": p})
	r, _ := http.NewRequest("POST", "https://"+u.Hostname()+"/sql", bytes.NewReader(b))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Neon-Connection-String", env("DATABASE_URL"))
	resp, e := hc.Do(r)
	if e != nil {
		return nil, e
	}
	defer resp.Body.Close()
	var o struct {
		Rows    []map[string]json.RawMessage
		Message string
	}
	json.NewDecoder(resp.Body).Decode(&o)
	if resp.StatusCode > 299 {
		return nil, errors.New(o.Message)
	}
	return o.Rows, nil
}

func load() {
	loaded := false
	if env("DATABASE_URL") != "" {
		neon("CREATE TABLE IF NOT EXISTS store(key text PRIMARY KEY, value jsonb NOT NULL)")
		for _, t := range rowTables {
			neon("CREATE TABLE IF NOT EXISTS " + t + "(n bigserial, id text PRIMARY KEY, ts bigint NOT NULL DEFAULT 0, data jsonb NOT NULL)")
		}
		if ok, err := loadTables(); err != nil {
			log.Fatal("cannot read the database, refusing to start so no data is overwritten: ", err)
		} else if ok {
			loaded = true
		} else if loadParts() {
			loaded = true
		} else if rows, e := neon("SELECT value::text AS v FROM store WHERE key='state'"); e == nil && len(rows) > 0 {
			raw := rows[0]["v"]
			if len(raw) > 0 && raw[0] == '"' {
				var t string
				json.Unmarshal(raw, &t)
				raw = json.RawMessage(t)
			}
			loaded = json.Unmarshal(raw, &S) == nil
		}
	}
	if !loaded && env("SUPABASE_URL") != "" { // one-time move of old data from Supabase
		if r, e := sb("GET", "/rest/v1/store?key=eq.state&select=value", nil, ""); e == nil {
			defer r.Body.Close()
			var a []struct{ Value State }
			json.NewDecoder(r.Body).Decode(&a)
			if len(a) > 0 {
				S = a[0].Value
			}
		}
	} else if !loaded && env("DATABASE_URL") == "" {
		b, _ := os.ReadFile("state.json")
		json.Unmarshal(b, &S)
	}
	if S.Users == nil {
		S.Users = map[string]*User{}
	}
	if S.Sess == nil {
		S.Sess = map[string]string{}
	}
	if S.SessTS == nil {
		S.SessTS = map[string]int64{}
	}
}

var saveCh = make(chan []byte, 1)

func saveOld() { // call while holding mu; only the newest state is written
	b, _ := json.Marshal(S)
	select {
	case <-saveCh:
	default:
	}
	saveCh <- b
}
func writerOld() {
	for b := range saveCh {
		if env("DATABASE_URL") != "" {
			neon("INSERT INTO store(key,value) VALUES('state',$1::jsonb) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", string(b))
		} else {
			os.WriteFile("state.json", b, 0644)
		}
	}
}
func old13(d string) bool {
	t, e := time.Parse("2006-01-02", d)
	return e == nil && t.Year() > 1900 && !t.After(time.Now().AddDate(-13, 0, 0))
}

// ---------- helpers ----------
func uid() string {
	b := make([]byte, 12)
	rand.Read(b)
	return hex.EncodeToString(b)
}
func js(w http.ResponseWriter, v any) {
	if u, ok := v.(*User); ok {
		v = pubUser(u)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
func fail(w http.ResponseWriter, c int, m string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(c)
	json.NewEncoder(w).Encode(map[string]string{"error": m})
}
func in(r *http.Request) map[string]string {
	m := map[string]string{}
	json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20)).Decode(&m)
	return m
}
func has(a []string, s string) bool {
	for _, x := range a {
		if x == s {
			return true
		}
	}
	return false
}
func del(a []string, s string) []string {
	o := []string{}
	for _, x := range a {
		if x != s {
			o = append(o, x)
		}
	}
	return o
}
func now() int64 { return time.Now().Unix() }
func note(to, from, typ, post string) {
	if to == "" || to == from {
		return
	}
	award(from, typ)
	if has(x().Mute[to], from) {
		return
	}
	if nOff(to, typ) {
		if typ == "msg" {
			sse(to, "msg")
		}
		return
	}
	S.Notifs = append(S.Notifs, Notif{to, from, typ, post, now(), false})
	push(to, typ)
	if len(S.Notifs) > 2000 {
		S.Notifs = S.Notifs[1000:]
	}
}
func uv(id string) map[string]any {
	u := S.Users[id]
	if u == nil {
		return map[string]any{"ID": id, "Username": "deleted"}
	}
	seen := u.Seen
	if u.Hide {
		seen = 0
	}
	m := map[string]any{"ID": u.ID, "Username": u.Username, "Verified": u.Verified, "On": now()-u.Seen < 120 && !u.Hide, "Seen": seen, "Av": u.Avatar, "Priv": x().Priv[u.ID], "Pin": x().Pin[u.ID]}
	if c := S.X6.Cos[u.ID]; c != nil {
		if c.Frame != "" {
			m["Fr"] = c.Frame
		}
		if c.Name != "" {
			m["Nc"] = c.Name
		}
		if c.Bub != "" {
			m["Bub"] = c.Bub
		}
		if c.Badge != "" {
			m["Bd"] = c.Badge
		}
	}
	return m
}
func hasExternalSocialLink(text string) bool {
	lower := strings.ToLower(text)
	for _, host := range []string{"tiktok.com", "vm.tiktok.com", "instagram.com", "instagr.am", "facebook.com", "fb.watch", "youtube.com", "youtu.be", "x.com", "twitter.com", "snapchat.com", "pinterest.com", "threads.net", "linkedin.com", "t.me", "telegram.me"} {
		if strings.Contains(lower, host) {
			return true
		}
	}
	return false
}

func pv(p *Post) map[string]any {
	cs := []map[string]any{}
	for _, c := range p.Comments {
		cs = append(cs, map[string]any{"ID": c.ID, "Parent": c.Parent, "U": uv(c.User), "Text": c.Text, "TS": c.TS, "Likes": c.Likes})
	}
	m := map[string]any{"ID": p.ID, "U": uv(p.User), "Text": p.Text, "Media": p.Media, "Kind": p.Kind, "TS": p.TS, "Likes": p.Likes, "C": cs, "More": p.More, "Poll": p.Poll, "Sens": x().Sens[p.ID], "Rep": repOf(p.ID), "Views": x2().Views[p.ID], "PinC": x2().PinC[p.ID], "Comm": p.Comm, "Opt": x3().PO[p.ID]}
	if o := x3().PO[p.ID]; o != nil && o.Duet != "" {
		if d := fp(o.Duet); d != nil {
			m["DuetU"] = uv(d.User)["Username"]
		}
	}
	return m
}
func fpOld(id string) *Post {
	for _, p := range S.Posts {
		if p.ID == id {
			return p
		}
	}
	return nil
}
func fg(id string) *Group {
	for _, g := range S.Groups {
		if g.ID == id {
			return g
		}
	}
	return nil
}
func fc(id string) *Channel {
	for _, c := range S.Channels {
		if c.ID == id {
			return c
		}
	}
	return nil
}
func okMedia(m string) bool { return okMedia2(m) }
func cut(s string) string {
	r := []rune(s)
	if len(r) > 30 {
		return string(r[:30])
	}
	return s
}
func api(path string, f func(u *User, w http.ResponseWriter, r *http.Request)) {
	http.HandleFunc("/api/"+path, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		u := S.Users[S.Sess[r.Header.Get("X-Token")]]
		if u == nil {
			fail(w, 401, "Please log in")
			return
		}
		tok := r.Header.Get("X-Token")
		if ts, k := S.SessTS[tok]; k && now()-ts > 2592000 {
			delete(S.Sess, tok)
			delete(S.SessTS, tok)
			fail(w, 401, "Session expired")
			return
		}
		if !rate(u.ID) {
			fail(w, 429, "Slow down a little")
			return
		}
		if u.Banned {
			fail(w, 403, "This account is banned")
			return
		}
		if x15().Maint && !ccCan(u, "admin.access") {
			mm := x15().MaintMsg
			if mm == "" {
				mm = "Amlink is down for a short maintenance. Please try again soon."
			}
			fail(w, 503, mm)
			return
		}
		u.Seen = now()
		// Cloudflare's country header is a country-level signal (not GPS).
		// Only trust it when the app is behind Cloudflare; unknown is shown otherwise.
		if cc := strings.ToUpper(strings.TrimSpace(r.Header.Get("CF-IPCountry"))); len(cc) == 2 && cc != "XX" && cc != "T1" {
			u.Country = cc
		}
		f(u, w, r)
	})
}

func blk(a, b *User) bool { return has(a.Blocked, b.ID) || has(b.Blocked, a.ID) }

var rl = map[string][2]int64{}

func rate(id string) bool {
	t := now() / 60
	v := rl[id]
	if v[0] != t {
		v = [2]int64{t, 0}
	}
	v[1]++
	rl[id] = v
	return v[1] <= 150
}
func alog(u *User, s string) {
	S.Log = append(S.Log, time.Now().Format("2006-01-02 15:04")+" @"+u.Username+": "+s)
	if len(S.Log) > 2000 {
		S.Log = S.Log[1000:]
	}
}

func main() {
	load()
	fillIDs(true)
	fillCIDs()
	modHits = x5().Hits
	go writer()
	go janitor()
	go func() {
		c := make(chan os.Signal, 1)
		signal.Notify(c, syscall.SIGINT, syscall.SIGTERM)
		<-c
		mu.Lock()
		b, _ := json.Marshal(S)
		mu.Unlock()
		flush(b)
		os.Exit(0)
	}()
	admin := env("ADMIN_EMAIL")
	if admin == "" {
		admin = "admin-not-set@invalid.local"
	}
	ok := map[string]bool{"ok": true}
	extra(ok)
	extra2()
	extra3()
	extra4()

	// removes a user and everything that points at them
	purge := func(id string) {
		purgeMore(id)
		delete(S.Users, id)
		ps := S.Posts[:0]
		for _, p := range S.Posts {
			if p.User != id {
				ps = append(ps, p)
			}
		}
		S.Posts = ps
		for t, v := range S.Sess {
			if v == id {
				delete(S.Sess, t)
			}
		}
		for _, o := range S.Users {
			o.Following = del(o.Following, id)
		}
	}

	http.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		nt := S.Notice
		mu.Unlock()
		js(w, map[string]any{"Notice": nt, "Client": env("GOOGLE_CLIENT_ID"), "Fb": map[string]string{"apiKey": env("FIREBASE_API_KEY"), "authDomain": env("FIREBASE_AUTH_DOMAIN"), "projectId": env("FIREBASE_PROJECT_ID"), "appId": env("FIREBASE_APP_ID")}})
	})

	http.HandleFunc("/api/login", func(w http.ResponseWriter, r *http.Request) {
		lb := in(r)
		resp, e := hc.Get("https://oauth2.googleapis.com/tokeninfo?id_token=" + url.QueryEscape(lb["credential"]))
		if e != nil {
			fail(w, 502, "Google check failed")
			return
		}
		defer resp.Body.Close()
		var t struct{ Aud, Email, Name, Sub, Email_verified string }
		json.NewDecoder(resp.Body).Decode(&t)
		if resp.StatusCode != 200 || t.Aud != env("GOOGLE_CLIENT_ID") || t.Sub == "" {
			fail(w, 401, "Google sign-in was rejected")
			return
		}
		mu.Lock()
		defer mu.Unlock()
		u := S.Users[t.Sub]
		if u == nil {
			if m := growBetaCheck(lb["ref"]); m != "" {
				fail(w, 403, m)
				return
			}
			u = &User{ID: t.Sub, Email: t.Email, Name: t.Name, Following: []string{}}
			S.Users[t.Sub] = u
			x().Born[u.ID] = now()
			growBetaUsed(lb["ref"])
		}
		if t.Email == admin && t.Email_verified == "true" {
			u.Admin, u.Verified = true, true
		}
		tok := uid() + uid()
		S.Sess[tok] = t.Sub
		S.SessTS[tok] = now()
		xdev(tok, r)
		save()
		js(w, map[string]any{"token": tok, "me": pubUser(u)})
	})

	// Email sign-in: Firebase checks the password, we check the Firebase token.
	http.HandleFunc("/api/fblogin", func(w http.ResponseWriter, r *http.Request) {
		b := in(r)
		body, _ := json.Marshal(map[string]string{"idToken": b["token"]})
		resp, e := hc.Post("https://identitytoolkit.googleapis.com/v1/accounts:lookup?key="+url.QueryEscape(env("FIREBASE_API_KEY")), "application/json", bytes.NewReader(body))
		if e != nil {
			fail(w, 502, "Firebase check failed")
			return
		}
		defer resp.Body.Close()
		var t struct {
			Users []struct {
				LocalId, Email string
				EmailVerified  bool
			}
		}
		json.NewDecoder(resp.Body).Decode(&t)
		if resp.StatusCode != 200 || len(t.Users) == 0 {
			fail(w, 401, "Sign-in was rejected")
			return
		}
		f := t.Users[0]
		mu.Lock()
		defer mu.Unlock()
		var u *User
		if f.EmailVerified { // only link to an older account when the email is verified
			for _, o := range S.Users {
				if o.Email == f.Email {
					u = o
					break
				}
			}
		}
		if u == nil {
			u = S.Users[f.LocalId]
		}
		if u == nil {
			n := strings.TrimSpace(b["name"])
			if n == "" || rn(n) > 60 || !old13(b["dob"]) || b["terms"] != "1" {
				fail(w, 400, "Finish creating your account first")
				return
			}
			if m := growBetaCheck(b["ref"]); m != "" {
				fail(w, 403, m)
				return
			}
			u = &User{ID: f.LocalId, Email: f.Email, Name: n, DOB: b["dob"], Agreed: now(), Following: []string{}}
			S.Users[u.ID] = u
			x().Born[u.ID] = now()
			growBetaUsed(b["ref"])
		}
		x().NoVer[u.ID] = !f.EmailVerified
		if f.EmailVerified && f.Email == admin {
			u.Admin, u.Verified = true, true
		}
		tok := uid() + uid()
		S.Sess[tok] = u.ID
		S.SessTS[tok] = now()
		xdev(tok, r)
		save()
		js(w, map[string]any{"token": tok, "me": pubUser(u)})
	})

	http.HandleFunc("/api/upload", func(w http.ResponseWriter, r *http.Request) {
		u := authUser(r)
		ct := r.Header.Get("Content-Type")
		if u == nil {
			fail(w, 401, "Please log in")
			return
		}
		ct = strings.Split(ct, ";")[0]
		ext, good := okTypes[ct]
		if !good {
			fail(w, 400, "Only images and videos")
			return
		}
		if !vidOK(u, ct, r.Header.Get("X-Scan")) {
			fail(w, 400, "This video needs a safety check first. Refresh the app and try again.")
			return
		}
		name := uid() + "." + ext
		data, good := readUpload(w, r, ct)
		if !good {
			return
		}
		if scanMedia(ct, data) {
			fail(w, 400, "This image breaks Amlink's content rules")
			return
		}
		resp, e := sb("POST", "/storage/v1/object/media/"+name, bytes.NewReader(data), ct)
		if e != nil || resp.StatusCode > 299 {
			fail(w, 500, "Upload failed")
			return
		}
		resp.Body.Close()
		js(w, map[string]string{"url": env("SUPABASE_URL") + "/storage/v1/object/public/media/" + name})
	})

	// Files in chats: PDF, Office, text, CSV, ZIP (25 MB). The type is checked by file signature, never by name alone.
	http.HandleFunc("/api/fileupload", func(w http.ResponseWriter, r *http.Request) {
		u := authUser(r)
		if u == nil {
			fail(w, 401, "Please log in")
			return
		}
		ext := strings.ToLower(strings.TrimSpace(r.Header.Get("X-File-Ext")))
		mime, known := fileTypes[ext]
		if !known {
			fail(w, 400, "That file type is not allowed. Use PDF, Word, Excel, PowerPoint, text, CSV or ZIP.")
			return
		}
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 25<<20))
		if err != nil || len(b) == 0 {
			fail(w, 400, "File is empty or too big (25 MB max)")
			return
		}
		if !fileSigOK(ext, b) {
			fail(w, 400, "That file does not look like a real ."+ext+" file")
			return
		}
		name := uid() + "." + ext
		resp, e := sb("POST", "/storage/v1/object/media/"+name, bytes.NewReader(b), mime)
		if e != nil || resp.StatusCode > 299 {
			fail(w, 500, "Upload failed")
			return
		}
		resp.Body.Close()
		js(w, map[string]any{"url": env("SUPABASE_URL") + "/storage/v1/object/public/media/" + name, "size": len(b)})
	})

	api("me", func(u *User, w http.ResponseWriter, r *http.Request) { js(w, u) })

	api("username", func(u *User, w http.ResponseWriter, r *http.Request) {
		n := strings.ToLower(strings.TrimSpace(in(r)["u"]))
		if len(n) < 3 || len(n) > 20 {
			fail(w, 400, "Use 3 to 20 characters")
			return
		}
		for _, c := range n {
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
				fail(w, 400, "Use letters, numbers and _ only")
				return
			}
		}
		for _, o := range S.Users {
			if o.Username == n && o.ID != u.ID {
				fail(w, 400, "That username is taken")
				return
			}
		}
		u.Username = n
		save()
		js(w, u)
	})

	api("feed", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		n, _ := strconv.Atoi(r.URL.Query().Get("n"))
		if n < 60 || n > 1000 {
			n = 60
		}
		for i := len(S.Posts) - 1; i >= 0 && len(out) < n; i-- {
			if S.Posts[i].Comm != "" || S.X7.Flag[S.Posts[i].ID] {
				continue
			}
			if o := S.Users[S.Posts[i].User]; o != nil && (o.Banned || blk(u, o) || priv(u, o)) {
				continue
			}
			out = append(out, pv(S.Posts[i]))
		}
		js(w, out)
	})

	api("post", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		if x().NoVer[u.ID] {
			fail(w, 403, "Verify your email first (check your inbox), then log in again")
			return
		}
		if strings.TrimSpace(b["text"]) == "" && b["media"] == "" {
			fail(w, 400, "Write something or add a photo or video")
			return
		}
		if rn(b["text"]) > 2000 || !okMedia(b["media"]) {
			fail(w, 400, "Invalid post")
			return
		}
		k := b["kind"]
		if k != "image" && k != "video" {
			k = ""
		}
		S.Posts = append(S.Posts, &Post{ID: uid(), User: u.ID, Text: b["text"], Media: b["media"], Kind: k, TS: now(), Likes: []string{}})
		save()
		js(w, ok)
	})

	api("like", func(u *User, w http.ResponseWriter, r *http.Request) {
		p := fp(in(r)["id"])
		if p != nil && hid(u, p.User) {
			p = nil
		}
		if p == nil {
			fail(w, 404, "Post not found")
			return
		}
		if has(p.Likes, u.ID) {
			p.Likes = del(p.Likes, u.ID)
		} else {
			p.Likes = append(p.Likes, u.ID)
			note(p.User, u.ID, "like", p.ID)
		}
		save()
		js(w, pv(p))
	})

	api("clike", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p := fp(b["id"])
		i, e := strconv.Atoi(b["i"])
		if p == nil || e != nil || i < 0 || i >= len(p.Comments) {
			fail(w, 400, "Invalid comment")
			return
		}
		c := &p.Comments[i]
		if has(c.Likes, u.ID) {
			c.Likes = del(c.Likes, u.ID)
		} else {
			c.Likes = append(c.Likes, u.ID)
		}
		save()
		js(w, pv(p))
	})

	api("search", func(u *User, w http.ResponseWriter, r *http.Request) {
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		out := []map[string]any{}
		for _, o := range S.Users {
			if o.ID == u.ID || o.Username == "" || o.Banned || blk(u, o) {
				continue
			}
			if (q == "" && has(u.Following, o.ID)) || (q != "" && (strings.Contains(o.Username, q) || strings.Contains(strings.ToLower(o.Name), q))) {
				out = append(out, uv(o.ID))
			}
		}
		js(w, out)
	})

	api("msgs", func(u *User, w http.ResponseWriter, r *http.Request) {
		p := r.URL.Query().Get("w")
		out, ch := []Msg{}, false
		for i := range S.Msgs {
			m := &S.Msgs[i]
			if (m.From == u.ID && m.To == p) || (m.From == p && m.To == u.ID) {
				if m.To == u.ID && !m.Read {
					m.Read, ch = true, true
				}
				out = append(out, *m)
			}
		}
		if ch {
			save()
		}
		js(w, out)
	})

	api("msg", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		t := strings.TrimSpace(b["text"])
		if S.Users[b["to"]] == nil || blk(u, S.Users[b["to"]]) || (t == "" && b["media"] == "") || rn(t) > 30000 || !okMedia(b["media"]) {
			fail(w, 400, "Invalid message")
			return
		}
		k := b["kind"]
		if k != "image" && k != "video" && k != "audio" && k != "file" {
			k = ""
		}
		S.Msgs = append(S.Msgs, Msg{From: u.ID, To: b["to"], Text: t, Kind: k, Media: b["media"], TS: now()})
		note(b["to"], u.ID, "msg", "")
		save()
		js(w, ok)
	})

	api("verify", func(u *User, w http.ResponseWriter, r *http.Request) {
		o := S.Users[in(r)["id"]]
		if !u.Admin || o == nil {
			fail(w, 403, "Admins only")
			return
		}
		o.Verified = !o.Verified
		alog(u, "toggled verified on @"+o.Username)
		save()
		js(w, uv(o.ID))
	})

	api("active", func(u *User, w http.ResponseWriter, r *http.Request) {
		u.Hide = !u.Hide
		save()
		js(w, u)
	})

	api("notifs", func(u *User, w http.ResponseWriter, r *http.Request) {
		list, n, mm := r.URL.Query().Get("c") == "", 0, 0
		out := []map[string]any{}
		for i := len(S.Notifs) - 1; i >= 0 && len(out) < 40; i-- {
			x := &S.Notifs[i]
			if x.To != u.ID {
				continue
			}
			if !x.Seen {
				n++
				if x.Type == "msg" {
					mm++
				}
			}
			if list {
				out = append(out, map[string]any{"U": uv(x.From), "Type": x.Type, "TS": x.TS, "New": !x.Seen})
				x.Seen = true
			}
		}
		if list {
			save()
		}
		js(w, map[string]any{"N": n, "M": mm, "L": out})
	})

	// ---------- Admin ----------
	api("admin", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !u.Admin {
			fail(w, 403, "Admins only")
			return
		}
		us := []map[string]any{}
		on, bn, vr, rv := 0, 0, 0, 0
		for _, o := range S.Users {
			m := uv(o.ID)
			m["Banned"], m["Email"], m["Admin"], m["Country"] = o.Banned, o.Email, o.Admin, o.Country
			m["Mod"] = S.X7.Mods[o.ID]
			us = append(us, m)
			if now()-o.Seen < 120 && !o.Hide {
				on++
			}
			if o.Banned {
				bn++
			}
			if o.Verified {
				vr++
			}
		}
		pl := []map[string]any{}
		for i := len(S.Posts) - 1; i >= 0; i-- {
			if S.Posts[i].Kind == "video" {
				rv++
			}
			if len(pl) < 40 {
				pl = append(pl, pv(S.Posts[i]))
			}
		}
		rp := []map[string]any{}
		for _, x := range S.Reports {
			m := map[string]any{"ID": x.ID, "By": uv(x.By), "Reason": x.Reason, "TS": x.TS}
			if p := fp(x.Post); p != nil {
				m["P"] = pv(p)
			}
			rp = append(rp, m)
		}
		countries := map[string]int{}
		for _, o := range S.Users {
			if o.Country != "" {
				countries[o.Country]++
			}
		}
		js(w, map[string]any{"Countries": countries, "Users": len(S.Users), "Posts": len(S.Posts), "Msgs": len(S.Msgs), "L": us, "Online": on, "Banned": bn, "Verified": vr, "Reels": rv, "Groups": len(S.Groups), "Channels": len(S.Channels), "Moments": len(S.Statuses), "PL": pl, "R": rp, "Notice": S.Notice, "Log": S.Log})
	})

	api("ban", func(u *User, w http.ResponseWriter, r *http.Request) {
		o := S.Users[in(r)["id"]]
		if !u.Admin || o == nil || o.Admin {
			fail(w, 403, "Not allowed")
			return
		}
		o.Banned = !o.Banned
		alog(u, "toggled ban on @"+o.Username)
		save()
		js(w, map[string]bool{"Banned": o.Banned})
	})

	api("adminrole", func(u *User, w http.ResponseWriter, r *http.Request) {
		o := S.Users[in(r)["id"]]
		if !u.Admin || o == nil || o.ID == u.ID || o.Email == admin || !ccOwner(u) {
			fail(w, 403, "Only the Owner can change admin access")
			return
		}
		o.Admin = !o.Admin
		alog(u, "toggled admin on @"+o.Username)
		if o.Admin {
			o.Verified = true
		}
		save()
		js(w, map[string]bool{"Admin": o.Admin})
	})

	api("deluser", func(u *User, w http.ResponseWriter, r *http.Request) {
		o := S.Users[in(r)["id"]]
		if !u.Admin || o == nil || o.Admin {
			fail(w, 403, "Not allowed")
			return
		}
		alog(u, "deleted user @"+o.Username)
		purge(o.ID)
		save()
		js(w, ok)
	})

	api("notice", func(u *User, w http.ResponseWriter, r *http.Request) {
		t := strings.TrimSpace(in(r)["text"])
		if !u.Admin || rn(t) > 200 {
			fail(w, 403, "Not allowed")
			return
		}
		S.Notice = t
		alog(u, "updated the notice")
		save()
		js(w, ok)
	})

	api("repclr", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !u.Admin {
			fail(w, 403, "Admins only")
			return
		}
		id := in(r)["id"]
		keep := S.Reports[:0]
		for _, x := range S.Reports {
			if x.ID != id {
				keep = append(keep, x)
			}
		}
		S.Reports = keep
		save()
		js(w, ok)
	})

	api("delpost", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		for i, p := range S.Posts {
			if p.ID == id {
				if p.User != u.ID && !u.Admin && !commMod(p.Comm, u.ID) {
					fail(w, 403, "Not allowed")
					return
				}
				dropFiles(append([]string{p.Media}, p.More...)...)
				if o := x3().PO[p.ID]; o != nil {
					dropFiles(o.Poster)
					delete(x3().PO, p.ID)
				}
				S.Posts = append(S.Posts[:i], S.Posts[i+1:]...)
				save()
				js(w, ok)
				return
			}
		}
		fail(w, 404, "Post not found")
	})

	// ---------- Saved posts, reports, account deletion ----------
	api("save", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		if fp(id) == nil {
			fail(w, 404, "Post not found")
			return
		}
		if has(u.Saved, id) {
			u.Saved = del(u.Saved, id)
		} else {
			u.Saved = append(u.Saved, id)
		}
		save()
		js(w, u)
	})
	api("saved", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		for _, id := range u.Saved {
			if p := fp(id); p != nil {
				out = append(out, pv(p))
			}
		}
		js(w, out)
	})
	api("report", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p := fp(b["id"])
		if p == nil || p.User == u.ID {
			fail(w, 400, "You cannot report this post")
			return
		}
		for _, x := range S.Reports {
			if x.Post == p.ID && x.By == u.ID {
				js(w, ok)
				return
			}
		}
		why := strings.TrimSpace(b["reason"])
		if len(why) > 200 {
			why = trunc(why, 200)
		}
		S.Reports = append(S.Reports, &Report{uid(), p.ID, u.ID, why, now()})
		autoFlag(p.ID)
		save()
		js(w, ok)
	})
	api("delme", func(u *User, w http.ResponseWriter, r *http.Request) {
		if u.Admin {
			fail(w, 403, "Admins cannot delete their own account here")
			return
		}
		purge(u.ID)
		save()
		js(w, ok)
	})

	// ---------- Profiles, friends and online status ----------
	api("profile", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		if id == "" {
			id = u.ID
		}
		o := S.Users[id]
		if o == nil {
			fail(w, 404, "User not found")
			return
		}
		if (o.Banned && !u.Admin) || (id != u.ID && blk(u, o)) {
			fail(w, 404, "User not found")
			return
		}
		fol, lk, ps := 0, 0, []map[string]any{}
		for _, x := range S.Users {
			if has(x.Following, id) {
				fol++
			}
		}
		for i := len(S.Posts) - 1; i >= 0; i-- {
			if p := S.Posts[i]; p.User == id && p.Comm == "" && !priv(u, o) {
				lk += len(p.Likes)
				if len(ps) < 60 {
					ps = append(ps, pv(p))
				}
			}
		}
		js(w, map[string]any{"U": uv(id), "Name": o.Name, "Bio": o.Bio, "Website": o.Website, "Following": len(o.Following), "Followers": fol, "Likes": lk, "Posts": ps, "IsMe": id == u.ID, "Cover": o.Cover, "Blocked": has(u.Blocked, id)})
	})
	api("bio", func(u *User, w http.ResponseWriter, r *http.Request) {
		bd := in(r)
		b := strings.TrimSpace(bd["bio"])
		if rn(b) > 120 {
			fail(w, 400, "Bio is too long (120 characters max)")
			return
		}
		if n := strings.TrimSpace(bd["name"]); n != "" && rn(n) <= 60 {
			u.Name = n
		}
		u.Bio = b
		if wv, ok := bd["website"]; ok {
			wv = strings.TrimSpace(wv)
			if wv != "" && !strings.HasPrefix(wv, "http://") && !strings.HasPrefix(wv, "https://") {
				wv = "https://" + wv
			}
			if rn(wv) > 120 || strings.ContainsAny(wv, " <>\"'`") {
				fail(w, 400, "That website link is not valid")
				return
			}
			u.Website = wv
		}
		if v, k := bd["avatar"]; k && okMedia(v) {
			u.Avatar = v
		}
		if v, k := bd["cover"]; k && okMedia(v) {
			u.Cover = v
		}
		save()
		js(w, u)
	})
	api("friends", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		for _, o := range S.Users {
			if o.ID == u.ID || o.Username == "" || o.Banned || blk(u, o) {
				continue
			}
			if (now()-o.Seen < 120 && !o.Hide) || has(u.Following, o.ID) {
				out = append(out, uv(o.ID))
			}
		}
		js(w, out)
	})

	// ---------- Moments (24h status) ----------
	api("status", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		k := b["kind"]
		if k != "image" && k != "video" {
			k = ""
		}
		if (strings.TrimSpace(b["text"]) == "" && b["media"] == "") || rn(b["text"]) > 300 || !okMedia(b["media"]) {
			fail(w, 400, "Add text, a photo or a video")
			return
		}
		S.Statuses = append(S.Statuses, &Status{uid(), u.ID, b["text"], b["media"], k, now()})
		save()
		js(w, ok)
	})
	api("statuses", func(u *User, w http.ResponseWriter, r *http.Request) {
		keep, out := S.Statuses[:0], []map[string]any{}
		for _, s := range S.Statuses {
			if now()-s.TS > 86400 {
				continue
			}
			keep = append(keep, s)
			if s.User == u.ID || has(u.Following, s.User) {
				out = append(out, map[string]any{"ID": s.ID, "U": uv(s.User), "Text": s.Text, "Media": s.Media, "Kind": s.Kind, "TS": s.TS})
			}
		}
		S.Statuses = keep
		js(w, out)
	})

	// ---------- Circles (group chats) ----------
	api("gcreate", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		n, m := strings.TrimSpace(b["name"]), []string{u.ID}
		for _, id := range strings.Split(b["members"], ",") {
			if S.Users[id] != nil && !has(m, id) {
				m = append(m, id)
			}
		}
		if n == "" || rn(n) > 40 || len(m) < 2 {
			fail(w, 400, "Name the circle and add at least one person")
			return
		}
		g := &Group{ID: uid(), Name: n, Owner: u.ID, Members: m}
		S.Groups = append(S.Groups, g)
		save()
		js(w, map[string]string{"id": g.ID})
	})
	api("groups", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		for _, g := range S.Groups {
			if has(g.Members, u.ID) {
				l := ""
				if n := len(g.Msgs); n > 0 {
					l = cut(g.Msgs[n-1].Text)
				}
				out = append(out, map[string]any{"ID": g.ID, "Name": g.Name, "N": len(g.Members), "Last": l})
			}
		}
		js(w, out)
	})
	api("gmsgs", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := fg(r.URL.Query().Get("g"))
		if g == nil || !has(g.Members, u.ID) {
			fail(w, 403, "Not in this circle")
			return
		}
		out, st := []map[string]any{}, len(g.Msgs)-200
		if st < 0 {
			st = 0
		}
		for _, m := range g.Msgs[st:] {
			out = append(out, map[string]any{"U": uv(m.From), "Me": m.From == u.ID, "Text": m.Text, "TS": m.TS})
		}
		js(w, out)
	})
	api("gmsg", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		g, t := fg(b["g"]), strings.TrimSpace(b["text"])
		if g == nil || !has(g.Members, u.ID) || t == "" || rn(t) > 30000 {
			fail(w, 400, "Invalid message")
			return
		}
		g.Msgs = append(g.Msgs, Msg{From: u.ID, To: g.ID, Text: t, TS: now()})
		for _, m := range g.Members {
			note(m, u.ID, "msg", "")
		}
		save()
		js(w, ok)
	})

	// ---------- Broadcasts (channels) ----------
	api("chcreate", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		n := strings.TrimSpace(b["name"])
		if n == "" || rn(n) > 40 || rn(b["desc"]) > 200 {
			fail(w, 400, "Give your broadcast a name")
			return
		}
		S.Channels = append(S.Channels, &Channel{ID: uid(), Name: n, Desc: b["desc"], Owner: u.ID, Subs: []string{u.ID}})
		save()
		js(w, ok)
	})
	api("channels", func(u *User, w http.ResponseWriter, r *http.Request) {
		if id := r.URL.Query().Get("id"); id != "" {
			c := fc(id)
			if c == nil {
				fail(w, 404, "Not found")
				return
			}
			ps := []ChPost{}
			for i := len(c.Posts) - 1; i >= 0; i-- {
				ps = append(ps, c.Posts[i])
			}
			js(w, map[string]any{"Name": c.Name, "Desc": c.Desc, "Mine": c.Owner == u.ID, "Posts": ps})
			return
		}
		out := []map[string]any{}
		for _, c := range S.Channels {
			l := ""
			if n := len(c.Posts); n > 0 {
				l = cut(c.Posts[n-1].Text)
			}
			out = append(out, map[string]any{"ID": c.ID, "Name": c.Name, "N": len(c.Subs), "Sub": has(c.Subs, u.ID), "Mine": c.Owner == u.ID, "Last": l})
		}
		js(w, out)
	})
	api("chsub", func(u *User, w http.ResponseWriter, r *http.Request) {
		c := fc(in(r)["id"])
		if c == nil || c.Owner == u.ID {
			fail(w, 400, "Invalid broadcast")
			return
		}
		if has(c.Subs, u.ID) {
			c.Subs = del(c.Subs, u.ID)
		} else {
			c.Subs = append(c.Subs, u.ID)
		}
		save()
		js(w, ok)
	})
	api("chpost", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		c, t := fc(b["id"]), strings.TrimSpace(b["text"])
		if c == nil || c.Owner != u.ID || t == "" || rn(t) > 500 {
			fail(w, 400, "Only the owner can post an update")
			return
		}
		c.Posts = append(c.Posts, ChPost{t, now()})
		for _, s := range c.Subs {
			note(s, u.ID, "msg", "")
		}
		save()
		js(w, ok)
	})

	api("onep", func(u *User, w http.ResponseWriter, r *http.Request) {
		p := fp(r.URL.Query().Get("id"))
		if p != nil && hid(u, p.User) {
			p = nil
		}
		if p == nil {
			fail(w, 404, "Post not found")
			return
		}
		js(w, pv(p))
	})
	api("editpost", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p, t := fp(b["id"]), strings.TrimSpace(b["text"])
		if p == nil || p.User != u.ID || rn(t) > 2000 || (t == "" && p.Media == "") {
			fail(w, 400, "Cannot edit this post")
			return
		}
		p.Text = t
		save()
		js(w, pv(p))
	})
	api("delcomment", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p := fp(b["id"])
		i, e := strconv.Atoi(b["i"])
		if p == nil || e != nil || i < 0 || i >= len(p.Comments) {
			fail(w, 400, "Invalid comment")
			return
		}
		if p.Comments[i].User != u.ID && p.User != u.ID && !u.Admin {
			fail(w, 403, "Not allowed")
			return
		}
		p.Comments = append(p.Comments[:i], p.Comments[i+1:]...)
		save()
		js(w, pv(p))
	})
	api("explore", func(u *User, w http.ResponseWriter, r *http.Request) {
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		out := []map[string]any{}
		for i := len(S.Posts) - 1; i >= 0 && len(out) < 40; i-- {
			p := S.Posts[i]
			if p.Comm != "" {
				continue
			}
			if o := S.Users[p.User]; o != nil && (o.Banned || blk(u, o) || priv(u, o)) {
				continue
			}
			if q == "" || strings.Contains(strings.ToLower(p.Text), q) {
				out = append(out, pv(p))
			}
		}
		js(w, out)
	})
	api("block", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		if id == u.ID || S.Users[id] == nil {
			fail(w, 400, "Invalid user")
			return
		}
		if has(u.Blocked, id) {
			u.Blocked = del(u.Blocked, id)
		} else {
			u.Blocked = append(u.Blocked, id)
			u.Following = del(u.Following, id)
		}
		save()
		js(w, u)
	})
	api("flist", func(u *User, w http.ResponseWriter, r *http.Request) {
		id, t := r.URL.Query().Get("id"), r.URL.Query().Get("t")
		o := S.Users[id]
		if o == nil {
			fail(w, 404, "User not found")
			return
		}
		out := []map[string]any{}
		for _, x := range S.Users {
			if x.Username == "" || blk(u, x) {
				continue
			}
			if (t == "following" && has(o.Following, x.ID)) || (t != "following" && has(x.Following, id)) {
				out = append(out, uv(x.ID))
			}
		}
		js(w, out)
	})
	api("inbox", func(u *User, w http.ResponseWriter, r *http.Request) {
		type cv struct {
			id   string
			last Msg
			un   int
		}
		m := map[string]*cv{}
		for _, x := range S.Msgs {
			if x.From != u.ID && x.To != u.ID {
				continue
			}
			p := x.To
			if x.From != u.ID {
				p = x.From
			}
			c := m[p]
			if c == nil {
				c = &cv{id: p}
				m[p] = c
			}
			c.last = x
			if x.To == u.ID && !x.Read {
				c.un++
			}
		}
		list := []*cv{}
		for _, c := range m {
			if o := S.Users[c.id]; o != nil && !blk(u, o) {
				list = append(list, c)
			}
		}
		sort.Slice(list, func(a, b int) bool { return list[a].last.TS > list[b].last.TS })
		out := []map[string]any{}
		for _, c := range list {
			l := cut(c.last.Text)
			if l == "" {
				l = "Media"
			}
			out = append(out, map[string]any{"U": uv(c.id), "Last": l, "TS": c.last.TS, "Un": c.un, "Mine": c.last.From == u.ID})
		}
		js(w, out)
	})
	api("export", func(u *User, w http.ResponseWriter, r *http.Request) {
		mine := []map[string]any{}
		for _, p := range S.Posts {
			if p.User == u.ID {
				mine = append(mine, pv(p))
			}
		}
		js(w, map[string]any{"Account": u, "Posts": mine})
	})

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch p {
		case "/icon-192.png", "/icon-512.png", "/icon-maskable.png", "/apple-touch-icon.png":
			w.Header().Set("Cache-Control", "public, max-age=604800")
			http.ServeFile(w, r, p[1:])
			return
		case "/privacy", "/terms":
			http.ServeFile(w, r, p[1:]+".html")
			return
		case "/.well-known/assetlinks.json":
			http.ServeFile(w, r, "assetlinks.json")
			return
		}
		if strings.HasPrefix(p, "/google") && strings.HasSuffix(p, ".html") && !strings.Contains(p[1:], "/") {
			http.ServeFile(w, r, p[1:])
			return
		}
		if xstatic(w, r) {
			return
		}
		if p != "/" {
			http.NotFound(w, r)
			return
		}
		serveIndex(w, r)
	})

	port := env("PORT")
	if port == "" {
		port = "8080"
	}
	(&http.Server{Addr: ":" + port, Handler: cors(edge(modMW(http.DefaultServeMux))), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}).ListenAndServe()
}

// cors lets the Android/iPhone app (which runs from its own local address) call this server
func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o := r.Header.Get("Origin")
		if o == "https://localhost" || o == "capacitor://localhost" || o == "http://localhost" {
			h := w.Header()
			h.Set("Access-Control-Allow-Origin", o)
			h.Set("Vary", "Origin")
			h.Set("Access-Control-Allow-Headers", "Content-Type, X-Token")
			h.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			if r.Method == "OPTIONS" {
				w.WriteHeader(204)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// ---------- v4 additions ----------

type Poll struct {
	Opts  []string
	Votes map[string]int
}
type URep struct {
	ID, Kind, Target, Post, By, Reason, Text string
	Idx                                      int
	TS                                       int64
}
type Extra struct {
	Priv   map[string]bool
	Req    map[string][]string
	Pin    map[string]string
	Mute   map[string][]string
	GAdm   map[string][]string
	MView  map[string][]string
	MReact map[string]map[string]string
	Dev    map[string]*Dev
	NoVer  map[string]bool
	Born   map[string]int64
	Susp   map[string]int64
	Sens   map[string]bool
	Words  []string
	URep   []*URep
}

var hub = map[string][]chan string{}
var atRe = regexp.MustCompile(`@(\w{3,20})`)
var tagRe = regexp.MustCompile(`#\w+`)

func x() *Extra {
	e := &S.X
	if e.Priv == nil {
		e.Priv = map[string]bool{}
	}
	if e.Req == nil {
		e.Req = map[string][]string{}
	}
	if e.Pin == nil {
		e.Pin = map[string]string{}
	}
	if e.Mute == nil {
		e.Mute = map[string][]string{}
	}
	if e.GAdm == nil {
		e.GAdm = map[string][]string{}
	}
	if e.MView == nil {
		e.MView = map[string][]string{}
	}
	if e.Dev == nil {
		e.Dev = map[string]*Dev{}
	}
	if e.NoVer == nil {
		e.NoVer = map[string]bool{}
	}
	if e.Born == nil {
		e.Born = map[string]int64{}
	}
	if e.Susp == nil {
		e.Susp = map[string]int64{}
	}
	if e.Sens == nil {
		e.Sens = map[string]bool{}
	}
	if e.MReact == nil {
		e.MReact = map[string]map[string]string{}
	}
	return e
}
func push(to, ev string) {
	if strings.HasPrefix(ev, "game:") || strings.HasPrefix(ev, "match:") {
		webPushTo(to, "yourmove")
	} else {
		webPushTo(to, ev)
	}
	for _, c := range hub[to] {
		select {
		case c <- ev:
		default:
		}
	}
}
func priv(v, o *User) bool {
	return o != nil && v.ID != o.ID && x().Priv[o.ID] && !has(v.Following, o.ID)
}

var xfiles = map[string][2]string{
	"/sw.js":         {"text/javascript", swJS},
	"/manifest.json": {"application/manifest+json", `{"name":"Amlink","short_name":"Amlink","start_url":"/","scope":"/","display":"standalone","background_color":"#000000","theme_color":"#000000","id":"/","lang":"en","description":"Connect, create, discover and grow.","categories":["social"],"orientation":"portrait","icons":[{"src":"/icon-192.png","sizes":"192x192","type":"image/png","purpose":"any"},{"src":"/icon-512.png","sizes":"512x512","type":"image/png","purpose":"any"},{"src":"/icon-maskable.png","sizes":"512x512","type":"image/png","purpose":"maskable"},{"src":"/icon.svg","sizes":"any","type":"image/svg+xml","purpose":"any"}]}`},
	"/icon.svg":      {"image/svg+xml", `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#ffd978"/><stop offset=".35" stop-color="#8fe3ff"/><stop offset=".7" stop-color="#e3a6ff"/><stop offset="1" stop-color="#ffd978"/></linearGradient></defs><rect width="512" height="512" fill="#000"/><text x="256" y="350" font-family="Arial,sans-serif" font-size="300" font-weight="700" text-anchor="middle" fill="url(#g)">A</text></svg>`},
}

func xstatic(w http.ResponseWriter, r *http.Request) bool {
	f, k := xfiles[r.URL.Path]
	if !k {
		return false
	}
	w.Header().Set("Content-Type", f[0])
	w.Write([]byte(f[1]))
	return true
}
func mentions(u *User, text, post string) {
	seen := map[string]bool{}
	for _, m := range atRe.FindAllStringSubmatch(strings.ToLower(text), 8) {
		for _, o := range S.Users {
			if o.Username == m[1] && !seen[o.ID] && !blk(u, o) {
				seen[o.ID] = true
				note(o.ID, u.ID, "mention", post)
			}
		}
	}
}
func fst(id string) *Status {
	for _, s := range S.Statuses {
		if s.ID == id {
			return s
		}
	}
	return nil
}

func extra(ok map[string]bool) {
	// ---- posts: polls, multiple photos, mentions ----
	api("post2", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		t := strings.TrimSpace(b["text"])
		if x().NoVer[u.ID] {
			fail(w, 403, "Verify your email first (check your inbox), then log in again")
			return
		}
		var media []string
		for _, m := range strings.Split(b["media"], ",") {
			if m != "" {
				if !okMedia(m) {
					fail(w, 400, "Invalid post")
					return
				}
				media = append(media, m)
			}
		}
		var pl *Poll
		if b["poll"] != "" {
			var o []string
			for _, s := range strings.Split(b["poll"], "|") {
				if s = strings.TrimSpace(s); s != "" && rn(s) <= 40 {
					o = append(o, s)
				}
			}
			if len(o) < 2 || len(o) > 4 {
				fail(w, 400, "A poll needs 2 to 4 options")
				return
			}
			pl = &Poll{o, map[string]int{}}
		}
		if (t == "" && len(media) == 0 && pl == nil) || rn(t) > 2000 || len(media) > 10 {
			fail(w, 400, "Invalid post")
			return
		}
		k := b["kind"]
		if k != "image" && k != "video" {
			k = ""
		}
		p := &Post{ID: uid(), User: u.ID, Text: t, Kind: k, TS: now(), Likes: []string{}, Poll: pl}
		if len(media) > 0 {
			p.Media, p.More = media[0], media[1:]
		}
		S.Posts = append(S.Posts, p)
		if b["sens"] == "1" {
			x().Sens[p.ID] = true
		}
		mentions(u, t, p.ID)
		save()
		js(w, ok)
	})
	api("vote", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p := fp(b["id"])
		i, e := strconv.Atoi(b["i"])
		if p == nil || p.Poll == nil || e != nil || i < 0 || i >= len(p.Poll.Opts) || hid(u, p.User) {
			fail(w, 400, "Invalid vote")
			return
		}
		if p.Poll.Votes == nil {
			p.Poll.Votes = map[string]int{}
		}
		if _, v := p.Poll.Votes[u.ID]; !v {
			p.Poll.Votes[u.ID] = i
			save()
		}
		js(w, pv(p))
	})
	api("comment2", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p, t := fp(b["id"]), strings.TrimSpace(b["text"])
		if p == nil || t == "" || rn(t) > 300 || hid(u, p.User) {
			fail(w, 400, "Invalid comment")
			return
		}
		p.Comments = append(p.Comments, Comment{ID: uid(), User: u.ID, Text: t, TS: now()})
		note(p.User, u.ID, "comment", p.ID)
		mentions(u, t, p.ID)
		save()
		js(w, pv(p))
	})
	api("byname", func(u *User, w http.ResponseWriter, r *http.Request) {
		n := strings.ToLower(in(r)["u"])
		for _, o := range S.Users {
			if o.Username == n && n != "" {
				js(w, map[string]string{"id": o.ID})
				return
			}
		}
		fail(w, 404, "User not found")
	})

	// ---- notifications that know who/what to open ----
	api("notifs2", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		for i := len(S.Notifs) - 1; i >= 0 && len(out) < 40; i-- {
			n := &S.Notifs[i]
			if n.To != u.ID {
				continue
			}
			out = append(out, map[string]any{"U": uv(n.From), "Type": n.Type, "Post": n.Post, "TS": n.TS, "New": !n.Seen})
			n.Seen = true
		}
		save()
		js(w, out)
	})
	api("nclear", func(u *User, w http.ResponseWriter, r *http.Request) {
		keep := S.Notifs[:0]
		for _, n := range S.Notifs {
			if n.To != u.ID {
				keep = append(keep, n)
			}
		}
		S.Notifs = keep
		save()
		js(w, ok)
	})

	// ---- real-time: server-sent events + typing ----
	http.HandleFunc("/api/stream", func(w http.ResponseWriter, r *http.Request) {
		fl, can := w.(http.Flusher)
		mu.Lock()
		id := takeTicket(r.URL.Query().Get("k"))
		mu.Unlock()
		if id == "" || !can {
			http.Error(w, "no", 401)
			return
		}
		ch := make(chan string, 64)
		mu.Lock()
		hub[id] = append(hub[id], ch)
		mu.Unlock()
		defer func() {
			mu.Lock()
			l := hub[id]
			for i, c := range l {
				if c == ch {
					hub[id] = append(l[:i:i], l[i+1:]...)
					break
				}
			}
			mu.Unlock()
		}()
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")
		fmt.Fprint(w, ": hi\n\n")
		fl.Flush()
		tk := time.NewTicker(25 * time.Second)
		defer tk.Stop()
		for {
			select {
			case m := <-ch:
				fmt.Fprintf(w, "data: %s\n\n", m)
				fl.Flush()
			case <-tk.C:
				mu.Lock()
				if o := S.Users[id]; o != nil {
					if o.Banned {
						mu.Unlock()
						return
					}
					o.Seen = now()
				}
				mu.Unlock()
				fmt.Fprint(w, ": p\n\n")
				fl.Flush()
			case <-r.Context().Done():
				return
			}
		}
	})
	api("typing", func(u *User, w http.ResponseWriter, r *http.Request) {
		if o := S.Users[in(r)["to"]]; o != nil && !blk(u, o) {
			push(o.ID, "typing:"+u.ID)
		}
		js(w, ok)
	})
	api("unsend", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		ts, _ := strconv.ParseInt(b["ts"], 10, 64)
		for i, m := range S.Msgs {
			if m.From == u.ID && m.To == b["to"] && m.TS == ts {
				S.Msgs = append(S.Msgs[:i], S.Msgs[i+1:]...)
				break
			}
		}
		save()
		js(w, ok)
	})

	// ---- moments: views, reactions, replies ----
	api("mview", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		if s := fst(id); s != nil && s.User != u.ID && !has(x().MView[id], u.ID) {
			x().MView[id] = append(x().MView[id], u.ID)
			save()
		}
		js(w, ok)
	})
	api("mreact", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		s := fst(b["id"])
		if s == nil || s.User == u.ID || !strings.Contains("❤️😂😮😢🔥👏", b["e"]) || b["e"] == "" {
			fail(w, 400, "Invalid reaction")
			return
		}
		if x().MReact[s.ID] == nil {
			x().MReact[s.ID] = map[string]string{}
		}
		x().MReact[s.ID][u.ID] = b["e"]
		note(s.User, u.ID, "mreact", "")
		save()
		js(w, ok)
	})
	api("mreply", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		s, t := fst(b["id"]), strings.TrimSpace(b["text"])
		if s == nil || t == "" || rn(t) > 500 || S.Users[s.User] == nil || blk(u, S.Users[s.User]) {
			fail(w, 400, "Invalid reply")
			return
		}
		S.Msgs = append(S.Msgs, Msg{From: u.ID, To: s.User, Text: "↩ Moment reply: " + t, TS: now()})
		note(s.User, u.ID, "msg", "")
		save()
		js(w, ok)
	})
	api("mstats", func(u *User, w http.ResponseWriter, r *http.Request) {
		s := fst(in(r)["id"])
		if s == nil || s.User != u.ID {
			fail(w, 403, "Not allowed")
			return
		}
		v, rc := []map[string]any{}, []map[string]any{}
		for _, id := range x().MView[s.ID] {
			v = append(v, uv(id))
		}
		for id, e := range x().MReact[s.ID] {
			rc = append(rc, map[string]any{"U": uv(id), "E": e})
		}
		js(w, map[string]any{"V": v, "R": rc})
	})

	// ---- circle management ----
	api("ginfo", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := fg(r.URL.Query().Get("g"))
		if g == nil || !has(g.Members, u.ID) {
			fail(w, 403, "Not in this circle")
			return
		}
		m := []map[string]any{}
		for _, id := range g.Members {
			role := "member"
			if id == g.Owner {
				role = "owner"
			} else if has(x().GAdm[g.ID], id) {
				role = "admin"
			}
			m = append(m, map[string]any{"U": uv(id), "Role": role})
		}
		js(w, map[string]any{"Name": g.Name, "Owner": u.ID == g.Owner, "CanEdit": u.ID == g.Owner || has(x().GAdm[g.ID], u.ID), "M": m})
	})
	api("gmanage", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		g := fg(b["g"])
		if g == nil || !has(g.Members, u.ID) {
			fail(w, 403, "Not in this circle")
			return
		}
		e, id := x(), b["id"]
		adm := u.ID == g.Owner || has(e.GAdm[g.ID], u.ID)
		switch b["op"] {
		case "rename":
			n := strings.TrimSpace(b["name"])
			if !adm || n == "" || rn(n) > 40 {
				fail(w, 403, "Not allowed")
				return
			}
			g.Name = n
		case "add":
			o := S.Users[id]
			if !adm || o == nil || has(g.Members, id) || blk(u, o) {
				fail(w, 403, "Not allowed")
				return
			}
			g.Members = append(g.Members, id)
			note(id, u.ID, "msg", "")
		case "remove":
			if !adm || id == g.Owner || id == u.ID || (has(e.GAdm[g.ID], id) && u.ID != g.Owner) {
				fail(w, 403, "Not allowed")
				return
			}
			g.Members = del(g.Members, id)
			e.GAdm[g.ID] = del(e.GAdm[g.ID], id)
		case "admin":
			if u.ID != g.Owner || id == u.ID || !has(g.Members, id) {
				fail(w, 403, "Not allowed")
				return
			}
			if has(e.GAdm[g.ID], id) {
				e.GAdm[g.ID] = del(e.GAdm[g.ID], id)
			} else {
				e.GAdm[g.ID] = append(e.GAdm[g.ID], id)
			}
		case "leave":
			g.Members = del(g.Members, u.ID)
			e.GAdm[g.ID] = del(e.GAdm[g.ID], u.ID)
			if len(g.Members) == 0 {
				keep := S.Groups[:0]
				for _, h := range S.Groups {
					if h != g {
						keep = append(keep, h)
					}
				}
				S.Groups = keep
			} else if g.Owner == u.ID {
				g.Owner = g.Members[0]
			}
		default:
			fail(w, 400, "Unknown action")
			return
		}
		save()
		js(w, ok)
	})

	// ---- private accounts and follow requests ----
	api("follow2", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		o, e := S.Users[id], x()
		if o == nil || id == u.ID || blk(u, o) {
			fail(w, 400, "Invalid user")
			return
		}
		if has(u.Following, id) {
			u.Following = del(u.Following, id)
		} else if has(e.Req[id], u.ID) {
			e.Req[id] = del(e.Req[id], u.ID)
		} else if e.Priv[id] {
			e.Req[id] = append(e.Req[id], u.ID)
			note(id, u.ID, "freq", "")
		} else {
			u.Following = append(u.Following, id)
			note(id, u.ID, "follow", "")
		}
		save()
		js(w, u)
	})
	api("xme", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x()
		req, sent := []map[string]any{}, []string{}
		for _, id := range e.Req[u.ID] {
			req = append(req, uv(id))
		}
		for t, l := range e.Req {
			if has(l, u.ID) {
				sent = append(sent, t)
			}
		}
		js(w, map[string]any{"Priv": e.Priv[u.ID], "Req": req, "Sent": sent, "Muted": e.Mute[u.ID]})
	})
	api("setpriv", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x()
		e.Priv[u.ID] = !e.Priv[u.ID]
		if !e.Priv[u.ID] {
			for _, id := range e.Req[u.ID] {
				if o := S.Users[id]; o != nil && !has(o.Following, u.ID) {
					o.Following = append(o.Following, u.ID)
				}
			}
			delete(e.Req, u.ID)
		}
		save()
		js(w, map[string]bool{"Priv": e.Priv[u.ID]})
	})
	api("reqact", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		e, id := x(), b["id"]
		if !has(e.Req[u.ID], id) {
			fail(w, 404, "No such request")
			return
		}
		e.Req[u.ID] = del(e.Req[u.ID], id)
		if o := S.Users[id]; o != nil && b["v"] == "1" && !has(o.Following, u.ID) {
			o.Following = append(o.Following, u.ID)
			note(id, u.ID, "facc", "")
		}
		save()
		js(w, ok)
	})

	// ---- reporting users and comments ----
	api("report2", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		k, why := b["kind"], strings.TrimSpace(b["reason"])
		if len(why) > 200 {
			why = trunc(why, 200)
		}
		rp := &URep{ID: uid(), Kind: k, By: u.ID, Reason: why, TS: now()}
		if k == "user" {
			if S.Users[b["id"]] == nil || b["id"] == u.ID {
				fail(w, 400, "Invalid report")
				return
			}
			rp.Target = b["id"]
		} else if k == "comment" {
			p := fp(b["id"])
			i, e := strconv.Atoi(b["i"])
			if p == nil || e != nil || i < 0 || i >= len(p.Comments) || p.Comments[i].User == u.ID {
				fail(w, 400, "Invalid report")
				return
			}
			c := []rune(p.Comments[i].Text)
			if len(c) > 100 {
				c = c[:100]
			}
			rp.Target, rp.Post, rp.Idx, rp.Text = p.Comments[i].User, p.ID, i, string(c)
		} else {
			fail(w, 400, "Invalid report")
			return
		}
		for _, o := range x().URep {
			if o.By == u.ID && o.Kind == k && o.Target == rp.Target && o.Post == rp.Post && o.Idx == rp.Idx {
				js(w, ok)
				return
			}
		}
		x().URep = append(x().URep, rp)
		save()
		js(w, ok)
	})
	api("ureports", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !u.Admin {
			fail(w, 403, "Admins only")
			return
		}
		out := []map[string]any{}
		for _, o := range x().URep {
			out = append(out, map[string]any{"ID": o.ID, "Kind": o.Kind, "By": uv(o.By), "To": uv(o.Target), "Text": o.Text, "Reason": o.Reason, "TS": o.TS})
		}
		js(w, out)
	})
	api("ucact", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		if !u.Admin {
			fail(w, 403, "Admins only")
			return
		}
		keep := []*URep{}
		for _, o := range x().URep {
			if o.ID != b["id"] {
				keep = append(keep, o)
				continue
			}
			switch b["op"] {
			case "ban":
				if t := S.Users[o.Target]; t != nil && !t.Admin {
					t.Banned = true
					alog(u, "banned @"+t.Username+" from a report")
				}
			case "delc":
				if p := fp(o.Post); p != nil && o.Idx < len(p.Comments) && p.Comments[o.Idx].Text != "" && strings.HasPrefix(p.Comments[o.Idx].Text, o.Text) {
					p.Comments = append(p.Comments[:o.Idx], p.Comments[o.Idx+1:]...)
				}
			}
		}
		S.X.URep = keep
		save()
		js(w, ok)
	})

	// ---- discovery, pin, mute ----
	api("discover", func(u *User, w http.ResponseWriter, r *http.Request) {
		cnt := map[string]int{}
		for _, o := range S.Users {
			for _, f := range o.Following {
				cnt[f]++
			}
		}
		type sc struct {
			id string
			s  int
		}
		l := []sc{}
		for _, o := range S.Users {
			if o.ID == u.ID || o.Username == "" || o.Banned || has(u.Following, o.ID) || blk(u, o) {
				continue
			}
			s := cnt[o.ID]
			for _, f := range u.Following {
				if fo := S.Users[f]; fo != nil && has(fo.Following, o.ID) {
					s += 5
				}
			}
			l = append(l, sc{o.ID, s})
		}
		sort.Slice(l, func(a, b int) bool { return l[a].s > l[b].s })
		ppl := boosted(u)
		have := map[string]bool{}
		for _, m := range ppl {
			have[m["ID"].(string)] = true
		}
		for i := 0; i < len(l) && len(ppl) < 8; i++ {
			if !have[l[i].id] {
				ppl = append(ppl, uv(l[i].id))
			}
		}
		tags, cut7 := map[string]int{}, now()-7*86400
		for _, p := range S.Posts {
			if p.TS < cut7 || p.Comm != "" || x().Priv[p.User] {
				continue
			}
			seen := map[string]bool{}
			for _, t := range tagRe.FindAllString(strings.ToLower(p.Text), -1) {
				if !seen[t] {
					seen[t] = true
					tags[t]++
				}
			}
		}
		type tc struct {
			T string
			N int
		}
		tl := []tc{}
		for t, n := range tags {
			tl = append(tl, tc{t, n})
		}
		sort.Slice(tl, func(a, b int) bool { return tl[a].N > tl[b].N || (tl[a].N == tl[b].N && tl[a].T < tl[b].T) })
		if len(tl) > 8 {
			tl = tl[:8]
		}
		js(w, map[string]any{"People": ppl, "Tags": tl})
	})
	api("pin", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		p := fp(id)
		if p == nil || p.User != u.ID {
			fail(w, 400, "Cannot pin this post")
			return
		}
		if x().Pin[u.ID] == id {
			delete(x().Pin, u.ID)
		} else {
			x().Pin[u.ID] = id
		}
		save()
		js(w, map[string]string{"Pin": x().Pin[u.ID]})
	})
	api("mute", func(u *User, w http.ResponseWriter, r *http.Request) {
		id, e := in(r)["id"], x()
		if id == u.ID || S.Users[id] == nil {
			fail(w, 400, "Invalid user")
			return
		}
		m := !has(e.Mute[u.ID], id)
		if m {
			e.Mute[u.ID] = append(e.Mute[u.ID], id)
		} else {
			e.Mute[u.ID] = del(e.Mute[u.ID], id)
		}
		save()
		js(w, map[string]bool{"Muted": m})
	})
}

// ---------- v5: fixes ----------
var (
	hc      = &http.Client{Timeout: 15 * time.Second}
	hu      = &http.Client{Timeout: 3 * time.Minute}
	saveSig = make(chan struct{}, 1)
	saveVer = 0
	pver    = -1
	pidx    = map[string]*Post{}
	okTypes = map[string]string{"image/jpeg": "jpg", "image/png": "png", "image/gif": "gif", "image/webp": "webp", "image/avif": "avif", "image/heic": "heic", "image/heif": "heif", "video/mp4": "mp4", "video/webm": "webm", "video/quicktime": "mov", "video/3gpp": "3gp", "audio/webm": "weba", "audio/mp4": "m4a", "audio/mpeg": "mp3", "audio/ogg": "ogg", "audio/wav": "wav", "audio/aac": "aac"}
)

func rn(s string) int { return utf8.RuneCountInString(s) }
func trunc(s string, n int) string {
	r := []rune(s)
	if len(r) > n {
		return string(r[:n])
	}
	return s
}

// save is called while holding mu; the state is written at most every 1.5 seconds
func save() {
	fillIDs(false)
	saveVer++
	select {
	case saveSig <- struct{}{}:
	default:
	}
}
func writer() {
	for range saveSig {
		time.Sleep(1500 * time.Millisecond)
		flushParts()
	}
}
func flush(b []byte) {
	flushParts()
}

// fp finds a post through an index that is rebuilt whenever the state changes
var pxN int
var pxLast string

func fp(id string) *Post {
	n := len(S.Posts)
	last := ""
	if n > 0 {
		last = S.Posts[n-1].ID
	}
	if n != pxN || last != pxLast || len(pidx) != n {
		pidx = make(map[string]*Post, n)
		for _, p := range S.Posts {
			pidx[p.ID] = p
		}
		pxN, pxLast = n, last
	}
	return pidx[id]
}

// hid: true when viewer u must not see or interact with content by user id
func hid(u *User, id string) bool {
	o := S.Users[id]
	return o == nil || o.Banned || blk(u, o) || priv(u, o)
}

// authUser checks the session, expiry, ban and rate limit (used by upload)
func authUser(r *http.Request) *User {
	mu.Lock()
	defer mu.Unlock()
	tok := r.Header.Get("X-Token")
	u := S.Users[S.Sess[tok]]
	if u == nil || u.Banned {
		return nil
	}
	if ts, k := S.SessTS[tok]; k && now()-ts > 2592000 {
		return nil
	}
	if !rate(u.ID) {
		return nil
	}
	u.Seen = now()
	return u
}

// janitor clears expired sessions, old rate-limit entries and stale moment data
func janitor() {
	for range time.Tick(10 * time.Minute) {
		mu.Lock()
		t := now()
		for tok := range S.Sess {
			ts, k := S.SessTS[tok]
			if !k {
				S.SessTS[tok] = t
			} else if t-ts > 2592000 {
				delete(S.Sess, tok)
				delete(S.SessTS, tok)
			}
		}
		for tok := range S.SessTS {
			if _, k := S.Sess[tok]; !k {
				delete(S.SessTS, tok)
			}
		}
		for id, v := range rl {
			if v[0] < t/60-2 {
				delete(rl, id)
			}
		}
		for tok := range x().Dev {
			if _, k := S.Sess[tok]; !k {
				delete(x().Dev, tok)
			}
		}
		live := map[string]bool{}
		for _, s := range S.Statuses {
			live[s.ID] = true
		}
		for id := range x().MView {
			if !live[id] {
				delete(x().MView, id)
			}
		}
		for id := range x().MReact {
			if !live[id] {
				delete(x().MReact, id)
			}
		}
		save()
		mu.Unlock()
	}
}

// purgeMore removes everything else that belongs to a deleted account (call before deleting the user)
func purgeMore(id string) {
	purgeX5(id)
	purgeX7(id)
	purgeX8(id)
	e := x()
	var files []string
	if u := S.Users[id]; u != nil {
		files = append(files, u.Avatar, u.Cover)
	}
	for _, p := range S.Posts {
		if p.User == id {
			files = append(files, p.Media)
			files = append(files, p.More...)
			if o := x3().PO[p.ID]; o != nil {
				files = append(files, o.Poster)
				delete(x3().PO, p.ID)
			}
			continue
		}
		cs := p.Comments[:0:0]
		for _, c := range p.Comments {
			if c.User != id {
				c.Likes = del(c.Likes, id)
				cs = append(cs, c)
			}
		}
		p.Comments = cs
		p.Likes = del(p.Likes, id)
		if p.Poll != nil {
			delete(p.Poll.Votes, id)
		}
	}
	ks := S.Statuses[:0]
	for _, s := range S.Statuses {
		if s.User == id {
			files = append(files, s.Media)
		} else {
			ks = append(ks, s)
		}
	}
	S.Statuses = ks
	km := S.Msgs[:0]
	for _, m := range S.Msgs {
		if m.From == id || m.To == id {
			files = append(files, m.Media)
			continue
		}
		km = append(km, m)
	}
	S.Msgs = km
	kn := S.Notifs[:0]
	for _, n := range S.Notifs {
		if n.To != id && n.From != id {
			kn = append(kn, n)
		}
	}
	S.Notifs = kn
	kg := S.Groups[:0]
	for _, g := range S.Groups {
		if !has(g.Members, id) {
			kg = append(kg, g)
			continue
		}
		g.Members = del(g.Members, id)
		e.GAdm[g.ID] = del(e.GAdm[g.ID], id)
		if len(g.Members) == 0 {
			continue
		}
		if g.Owner == id {
			g.Owner = g.Members[0]
		}
		kg = append(kg, g)
	}
	S.Groups = kg
	kc := S.Channels[:0]
	for _, c := range S.Channels {
		if c.Owner == id {
			continue
		}
		c.Subs = del(c.Subs, id)
		kc = append(kc, c)
	}
	S.Channels = kc
	delete(e.Priv, id)
	delete(e.Req, id)
	delete(e.Pin, id)
	delete(e.Mute, id)
	delete(e.NoVer, id)
	delete(e.Born, id)
	delete(e.Susp, id)
	delete(S.X2.Push, id)
	purgeComms(id)
	for k, l := range e.Req {
		e.Req[k] = del(l, id)
	}
	for k, l := range e.Mute {
		e.Mute[k] = del(l, id)
	}
	ku := []*URep{}
	for _, r := range e.URep {
		if r.By != id && r.Target != id {
			ku = append(ku, r)
		}
	}
	e.URep = ku
	go func(fs []string) {
		pre := env("SUPABASE_URL") + "/storage/v1/object/public/media/"
		for _, f := range fs {
			if n := strings.TrimPrefix(f, pre); n != f && n != "" && !strings.Contains(n, "/") {
				if r, err := sb("DELETE", "/storage/v1/object/media/"+n, nil, ""); err == nil {
					r.Body.Close()
				}
			}
		}
	}(files)
}

// ---------- v6: For You ranking ----------
func extra2() {
	api("foryou", func(u *User, w http.ResponseWriter, r *http.Request) {
		vid := r.URL.Query().Get("k") == "video"
		aff := map[string]int{}
		for _, p := range growRecent(6000) {
			if has(p.Likes, u.ID) {
				aff[p.User]++
			}
		}
		type sp struct {
			p *Post
			s float64
		}
		l := []sp{}
		t := float64(now())
		for _, p := range growRecent(6000) {
			if p.Comm != "" || (vid && p.Kind != "video") || hid(u, p.User) || S.X7.Flag[p.ID] {
				continue
			}
			h := (t - float64(p.TS)) / 3600
			e := float64(len(p.Likes)) + 2*float64(len(p.Comments))
			if p.Poll != nil {
				e += float64(len(p.Poll.Votes))
			}
			s := (1 + e) / math.Pow(h+2, 1.3)
			if has(u.Following, p.User) {
				s *= 2.5
			}
			s *= 1 + 0.3*float64(aff[p.User])
			if p.User == u.ID {
				s *= 0.5
			}
			s *= interestBoost(u.ID, p)
			l = append(l, sp{p, s})
		}
		sort.Slice(l, func(a, b int) bool { return l[a].s > l[b].s })
		out := []map[string]any{}
		for i := 0; i < len(l) && i < 60; i++ {
			out = append(out, pv(l[i].p))
		}
		js(w, out)
	})
}

// ---------- v7: security and moderation ----------
type Dev struct {
	UA, IP string
	TS     int64
}

func tid(t string) string {
	h := sha256.Sum256([]byte(t))
	return hex.EncodeToString(h[:6])
}
func cip(r *http.Request) string {
	if f := r.Header.Get("X-Forwarded-For"); f != "" {
		parts := strings.Split(f, ",")
		hops := 0
		if n, e := strconv.Atoi(env("PROXY_HOPS")); e == nil && n >= 1 {
			hops = n
		}
		if hops == 0 {
			return strings.TrimSpace(parts[0])
		}
		if hops > len(parts) {
			hops = len(parts)
		}
		return strings.TrimSpace(parts[len(parts)-hops])
	}
	a := r.RemoteAddr
	if i := strings.LastIndex(a, ":"); i > 0 {
		a = a[:i]
	}
	return a
}

// xdev records the device for a new session and alerts the user about a login from a new device (call with mu held)
func xdev(tok string, r *http.Request) {
	id := S.Sess[tok]
	ua := trunc(r.UserAgent(), 160)
	had, known := false, false
	for t, d := range x().Dev {
		if S.Sess[t] == id {
			had = true
			if d.UA == ua {
				known = true
			}
		}
	}
	x().Dev[tok] = &Dev{ua, cip(r), now()}
	if had && !known {
		S.Notifs = append(S.Notifs, Notif{id, id, "login", "", now(), false})
		push(id, "login")
	}
}

var modPaths = map[string]string{"/api/post": "p", "/api/post2": "p", "/api/status": "p", "/api/chpost": "p", "/api/comment": "c", "/api/comment2": "c", "/api/comment3": "c", "/api/msg": "m", "/api/gmsg": "m", "/api/bio": "t", "/api/editpost": "t", "/api/chcreate": "t", "/api/gcreate": "t"}
var modHits = map[string][]int64{}

func modMW(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cl, k := modPaths[r.URL.Path]; k && r.Method == "POST" {
			b, _ := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
			r.Body = io.NopCloser(bytes.NewReader(b))
			if code, msg := modCheck(r, b, cl); msg != "" {
				fail(w, code, msg)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
func badText(s string, words []string) bool {
	l := strings.ToLower(s)
	for _, w := range words {
		if w != "" && strings.Contains(l, w) {
			return true
		}
	}
	return false
}
func modCheck(r *http.Request, b []byte, cl string) (int, string) {
	mu.Lock()
	defer mu.Unlock()
	u := S.Users[S.Sess[r.Header.Get("X-Token")]]
	if u == nil || u.Admin {
		return 0, ""
	}
	e := x()
	if t := e.Susp[u.ID]; t > now() {
		return 403, fmt.Sprintf("Your account is suspended from posting for about %d more hours", (t-now())/3600+1)
	}
	var m map[string]any
	json.Unmarshal(b, &m)
	for k, v := range m {
		if s, ok := v.(string); ok && k != "media" && k != "avatar" && k != "cover" && k != "id" && k != "g" && k != "to" && k != "token" && k != "parent" && badText(s, e.Words) {
			return 400, "That contains words that are not allowed on Amlink"
		}
	}
	if born, k := e.Born[u.ID]; k && cl != "t" && now()-born < 86400 {
		lim := map[string]int{"p": 5, "c": 30, "m": 40}[cl]
		key := u.ID + cl
		h := modHits[key][:0:0]
		for _, t := range modHits[key] {
			if now()-t < 3600 {
				h = append(h, t)
			}
		}
		if len(h) >= lim {
			modHits[key] = h
			return 429, "New accounts have posting limits during the first day. Try again later."
		}
		modHits[key] = append(h, now())
	}
	return 0, ""
}

func extra3() {
	ok := map[string]bool{"ok": true}
	api("sessions", func(u *User, w http.ResponseWriter, r *http.Request) {
		cur := r.Header.Get("X-Token")
		out := []map[string]any{}
		for t, id := range S.Sess {
			if id != u.ID {
				continue
			}
			m := map[string]any{"ID": tid(t), "Me": t == cur, "UA": "", "IP": "", "TS": S.SessTS[t]}
			if d := x().Dev[t]; d != nil {
				m["UA"], m["IP"], m["TS"] = d.UA, d.IP, d.TS
			}
			out = append(out, m)
		}
		sort.Slice(out, func(a, b int) bool { return out[a]["TS"].(int64) > out[b]["TS"].(int64) })
		js(w, out)
	})
	api("revoke", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		cur := r.Header.Get("X-Token")
		for t, o := range S.Sess {
			if o == u.ID && (tid(t) == b["id"] || (b["all"] == "1" && (t != cur || b["me"] == "1"))) {
				delete(S.Sess, t)
				delete(S.SessTS, t)
				delete(x().Dev, t)
			}
		}
		save()
		js(w, ok)
	})
	api("sens", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		p := fp(id)
		if p == nil || (p.User != u.ID && !u.Admin) {
			fail(w, 403, "Not allowed")
			return
		}
		x().Sens[id] = !x().Sens[id]
		save()
		js(w, map[string]bool{"Sens": x().Sens[id]})
	})
	api("modq", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !u.Admin && !isMod(u.ID) {
			fail(w, 403, "Admins only")
			return
		}
		q := []map[string]any{}
		for _, rp := range S.Reports {
			m := map[string]any{"ID": rp.ID, "Kind": "post", "By": uv(rp.By), "To": uv(""), "Reason": rp.Reason, "TS": rp.TS, "Text": ""}
			if p := fp(rp.Post); p != nil {
				m["To"], m["Text"] = uv(p.User), trunc(p.Text, 80)
			}
			q = append(q, m)
		}
		for _, o := range x().URep {
			q = append(q, map[string]any{"ID": o.ID, "Kind": o.Kind, "By": uv(o.By), "To": uv(o.Target), "Reason": o.Reason, "TS": o.TS, "Text": o.Text})
		}
		ws := x().Words
		if ws == nil {
			ws = []string{}
		}
		js(w, map[string]any{"Q": q, "Words": ws})
	})
	api("modwords", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !u.Admin {
			fail(w, 403, "Admins only")
			return
		}
		var ws []string
		for _, s := range strings.Split(strings.ToLower(in(r)["w"]), ",") {
			if s = strings.TrimSpace(s); s != "" && rn(s) <= 40 && len(ws) < 200 {
				ws = append(ws, s)
			}
		}
		x().Words = ws
		alog(u, "updated blocked words")
		save()
		js(w, ok)
	})
	api("modact", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !u.Admin && !isMod(u.ID) {
			fail(w, 403, "Admins only")
			return
		}
		b := in(r)
		id, op := b["id"], b["op"]
		if !u.Admin && (op == "ban" || op == "susp7") {
			fail(w, 403, "Only an admin can do that")
			return
		}
		var target, post, ctext string
		cidx, found := -1, false
		for _, rp := range S.Reports {
			if rp.ID == id {
				found, post = true, rp.Post
				if p := fp(post); p != nil {
					target = p.User
				}
			}
		}
		for _, o := range x().URep {
			if o.ID == id {
				found, target, post, ctext, cidx = true, o.Target, o.Post, o.Text, o.Idx
				if o.Kind == "message" {
					cidx = -2
				}
			}
		}
		if !found {
			fail(w, 404, "Report not found")
			return
		}
		t, e := S.Users[target], x()
		switch op {
		case "dismiss":
			if cidx == -1 {
				delete(x7().Flag, post)
			}
		case "delete":
			if cidx == -2 {
				for i := range S.Msgs {
					if S.Msgs[i].ID == post {
						dropFiles(S.Msgs[i].Media)
						S.Msgs = append(S.Msgs[:i], S.Msgs[i+1:]...)
						break
					}
				}
			} else if cidx >= 0 {
				if p := fp(post); p != nil && cidx < len(p.Comments) && strings.HasPrefix(p.Comments[cidx].Text, ctext) {
					p.Comments = append(p.Comments[:cidx], p.Comments[cidx+1:]...)
				}
			} else {
				for i, p := range S.Posts {
					if p.ID == post {
						S.Posts = append(S.Posts[:i], S.Posts[i+1:]...)
						break
					}
				}
			}
		case "sens":
			if cidx < 0 {
				e.Sens[post] = true
			}
		case "warn", "susp1", "susp7", "ban":
			if t != nil && !t.Admin {
				typ := "warn"
				switch op {
				case "susp1":
					e.Susp[target], typ = now()+86400, "susp"
				case "susp7":
					e.Susp[target], typ = now()+7*86400, "susp"
				case "ban":
					t.Banned = true
				}
				if op != "ban" {
					S.Notifs = append(S.Notifs, Notif{target, target, typ, "", now(), false})
					push(target, typ)
				}
				alog(u, op+" on @"+t.Username)
			}
		default:
			fail(w, 400, "Unknown action")
			return
		}
		keep := S.Reports[:0]
		for _, rp := range S.Reports {
			if rp.ID != id {
				keep = append(keep, rp)
			}
		}
		S.Reports = keep
		ku := []*URep{}
		for _, o := range e.URep {
			if o.ID != id {
				ku = append(ku, o)
			}
		}
		e.URep = ku
		save()
		js(w, ok)
	})
}

// =====================================================================
// ---------- v8: fixes and new features ----------
// =====================================================================

// Ext2 holds the v8 data.
type Ext2 struct {
	Views         map[string]int
	Rep           map[string]string        // repost id -> original post id
	MW            map[string][]string      // muted words per user
	Hid           map[string][]string      // "not interested" post ids per user
	Tags          map[string][]string      // followed hashtags per user
	Push          map[string][]string      // web push endpoints per user
	PinC          map[string]string        // post id -> pinned comment id
	VReq          map[string]*VRq          // verification requests by user id
	Comms         []*Comm                  // communities
	CommElections map[string]*CommElection // monthly community elections
	Disap         map[string]int64         // disappearing-message timer per chat (seconds)
}

var (
	mediaRe = regexp.MustCompile(`^[0-9a-f]{24}\.[a-z0-9]{2,5}$`)
	tagOne  = regexp.MustCompile(`^#\w{1,30}$`)
	partH   = map[string][32]byte{}
	partMu  sync.Mutex
	oldGone bool
)

func init() {
	modPaths["/api/msg2"], modPaths["/api/gmsg2"], modPaths["/api/repost"], modPaths["/api/mact"] = "m", "m", "p", "t"
	vapidInit()
	extra5()
	extra6()
	extra7()
}

func x2() *Ext2 {
	e := &S.X2
	if e.Views == nil {
		e.Views = map[string]int{}
	}
	if e.Rep == nil {
		e.Rep = map[string]string{}
	}
	if e.MW == nil {
		e.MW = map[string][]string{}
	}
	if e.Hid == nil {
		e.Hid = map[string][]string{}
	}
	if e.Tags == nil {
		e.Tags = map[string][]string{}
	}
	if e.PinC == nil {
		e.PinC = map[string]string{}
	}
	if e.VReq == nil {
		e.VReq = map[string]*VRq{}
	}
	if e.CommElections == nil {
		e.CommElections = map[string]*CommElection{}
	}
	if e.Disap == nil {
		e.Disap = map[string]int64{}
	}
	return e
}

// FIX 1: never send DOB / consent time to the browser
func pubUser(u *User) *User {
	c := *u
	c.DOB, c.Agreed = "", 0
	return &c
}

// FIX 2: strict media URL check (no path tricks)
func okMedia2(m string) bool {
	if m == "" {
		return true
	}
	p := env("SUPABASE_URL") + "/storage/v1/object/public/media/"
	return strings.HasPrefix(m, p) && mediaRe.MatchString(strings.TrimPrefix(m, p))
}

// FIX 3: read the upload (30 MB max) and reject files that are really text/html/scripts
func readUpload(w http.ResponseWriter, r *http.Request, ct string) ([]byte, bool) {
	b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 30<<20))
	if err != nil || len(b) == 0 {
		fail(w, 400, "Upload is empty or too big (30 MB max)")
		return nil, false
	}
	n := len(b)
	if n > 512 {
		n = 512
	}
	s := http.DetectContentType(b[:n])
	if strings.HasPrefix(s, "text/") || (strings.HasPrefix(s, "application/") && s != "application/octet-stream" && s != "application/ogg") {
		fail(w, 400, "That is not a real image, video or audio file")
		return nil, false
	}
	return b, true
}

// FIX 4: every message gets an id (old ones are filled in once at start)
func fillIDs(all bool) {
	for i := len(S.Msgs) - 1; i >= 0; i-- {
		if S.Msgs[i].ID == "" {
			S.Msgs[i].ID = uid()
		} else if !all {
			break
		}
	}
}

// FIX 5: the state is saved as 4 separate rows and only changed rows are written
func rawJSON(raw json.RawMessage) []byte {
	if len(raw) > 0 && raw[0] == '"' {
		var t string
		json.Unmarshal(raw, &t)
		return []byte(t)
	}
	return raw
}
func loadParts() bool {
	rows, e := neon("SELECT key, value::text AS v FROM store WHERE key LIKE 's\\_%'")
	if e != nil || len(rows) == 0 {
		return false
	}
	m := map[string][]byte{}
	for _, r := range rows {
		var k string
		json.Unmarshal(r["key"], &k)
		m[k] = rawJSON(r["v"])
	}
	if m["s_rest"] == nil {
		return false
	}
	json.Unmarshal(m["s_rest"], &S)
	if b := m["s_users"]; b != nil {
		json.Unmarshal(b, &S.Users)
	}
	if b := m["s_posts"]; b != nil {
		json.Unmarshal(b, &S.Posts)
	}
	if b := m["s_msgs"]; b != nil {
		json.Unmarshal(b, &S.Msgs)
	}
	return true
}
func flushParts() {
	if env("DATABASE_URL") == "" {
		mu.Lock()
		b, _ := json.Marshal(S)
		mu.Unlock()
		if os.WriteFile("state.json.tmp", b, 0644) == nil {
			os.Rename("state.json.tmp", "state.json")
		}
		return
	}
	mu.Lock()
	var us, ps, ms []rowT
	for id, u := range S.Users {
		b, _ := json.Marshal(u)
		us = append(us, rowT{id, 0, b})
	}
	for _, p := range S.Posts {
		b, _ := json.Marshal(p)
		ps = append(ps, rowT{p.ID, p.TS, b})
	}
	for _, m := range S.Msgs {
		b, _ := json.Marshal(m)
		ms = append(ms, rowT{m.ID, m.TS, b})
	}
	r := S
	r.Users, r.Posts, r.Msgs = nil, nil, nil
	rest, _ := json.Marshal(r)
	mu.Unlock()
	partMu.Lock()
	defer partMu.Unlock()
	all := syncTable("app_users", us, rowH["app_users"])
	all = syncTable("app_posts", ps, rowH["app_posts"]) && all
	all = syncTable("app_msgs", ms, rowH["app_msgs"]) && all
	h := sha256.Sum256(rest)
	if partH["s_rest"] != h {
		if _, e := neon("INSERT INTO store(key,value) VALUES('s_rest',$1::jsonb) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value", string(rest)); e != nil {
			all = false
		} else {
			partH["s_rest"] = h
		}
	}
	if all && !rowsMarked { // marker last: only set once every table is safely written
		if _, e := neon("INSERT INTO store(key,value) VALUES('rows_v1','1'::jsonb) ON CONFLICT (key) DO NOTHING"); e == nil {
			rowsMarked = true
		}
	}
	if all && !oldGone { // the old single-row copy is removed once the new rows are safe
		if _, e := neon("DELETE FROM store WHERE key='state'"); e == nil {
			oldGone = true
		}
	}
}

// ---------- storage clean-up ----------
func dropFiles(fs ...string) {
	pre := env("SUPABASE_URL") + "/storage/v1/object/public/media/"
	var names []string
	for _, f := range fs {
		if n := strings.TrimPrefix(f, pre); n != f && mediaRe.MatchString(n) {
			names = append(names, n)
		}
	}
	if len(names) == 0 {
		return
	}
	go func() {
		for _, n := range names {
			if r, err := sb("DELETE", "/storage/v1/object/media/"+n, nil, ""); err == nil {
				r.Body.Close()
			}
		}
	}()
}
func v8janitor() {
	for range time.Tick(10 * time.Minute) {
		mu.Lock()
		var fs []string
		ks := S.Statuses[:0]
		for _, s := range S.Statuses {
			if now()-s.TS > 86400 {
				if !hlKeep(s.Media) {
					fs = append(fs, s.Media)
				}
			} else {
				ks = append(ks, s)
			}
		}
		S.Statuses = ks
		kn := S.Notifs[:0]
		for _, n := range S.Notifs {
			if now()-n.TS < 30*86400 {
				kn = append(kn, n)
			}
		}
		S.Notifs = kn
		save()
		mu.Unlock()
		dropFiles(fs...)
	}
}

// ---------- features ----------
func repOf(id string) any {
	o := x2().Rep[id]
	if o == "" {
		return nil
	}
	p := fp(o)
	if p == nil || x().Priv[p.User] {
		return map[string]any{"Gone": true}
	}
	return map[string]any{"ID": p.ID, "U": uv(p.User), "Text": p.Text, "Media": p.Media, "Kind": p.Kind}
}

func extra4() {
	ok := map[string]bool{"ok": true}
	go v8janitor()

	// circles with photos / videos / voice
	api("gmsg2", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		g, t := fg(b["g"]), strings.TrimSpace(b["text"])
		k := b["kind"]
		if k != "image" && k != "video" && k != "audio" && k != "file" {
			k = ""
		}
		if g == nil || !has(g.Members, u.ID) || (t == "" && b["media"] == "") || rn(t) > 30000 || !okMedia(b["media"]) {
			fail(w, 400, "Invalid message")
			return
		}
		g.Msgs = append(g.Msgs, Msg{From: u.ID, To: g.ID, Text: t, Kind: k, Media: b["media"], TS: now()})
		puzzleCheck(g, u, t)
		for _, m := range g.Members {
			note(m, u.ID, "msg", "")
		}
		save()
		js(w, ok)
	})
	api("gmsgs2", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := fg(r.URL.Query().Get("g"))
		if g == nil || !has(g.Members, u.ID) {
			fail(w, 403, "Not in this circle")
			return
		}
		out, st := []map[string]any{}, len(g.Msgs)-200
		if st < 0 {
			st = 0
		}
		for _, m := range g.Msgs[st:] {
			out = append(out, map[string]any{"U": uv(m.From), "Me": m.From == u.ID, "Text": m.Text, "TS": m.TS, "Media": m.Media, "Kind": m.Kind})
		}
		js(w, out)
	})

	// chat: reply, react, edit, unsend (by id)
	api("msg2", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		t, o := strings.TrimSpace(b["text"]), S.Users[b["to"]]
		k := b["kind"]
		if k != "image" && k != "video" && k != "audio" && k != "file" {
			k = ""
		}
		if o == nil || blk(u, o) || (t == "" && b["media"] == "") || rn(t) > 30000 || !okMedia(b["media"]) {
			fail(w, 400, "Invalid message")
			return
		}
		rp := b["reply"]
		if rp != "" {
			found := false
			for i := len(S.Msgs) - 1; i >= 0 && i > len(S.Msgs)-500; i-- {
				if S.Msgs[i].ID == rp {
					found = true
					break
				}
			}
			if !found {
				rp = ""
			}
		}
		S.Msgs = append(S.Msgs, Msg{From: u.ID, To: o.ID, Text: t, Kind: k, Media: b["media"], TS: now(), Reply: rp, Exp: dexp(u.ID, o.ID)})
		note(o.ID, u.ID, "msg", "")
		save()
		js(w, ok)
	})
	api("mact", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		for i := range S.Msgs {
			m := &S.Msgs[i]
			if m.ID != b["id"] || (m.From != u.ID && m.To != u.ID) {
				continue
			}
			other := m.To
			if m.From != u.ID {
				other = m.From
			}
			switch b["op"] {
			case "react":
				e := b["e"]
				if e == "" || !strings.Contains("❤️😂😮😢🔥👍", e) {
					fail(w, 400, "Invalid reaction")
					return
				}
				if m.React == nil {
					m.React = map[string]string{}
				}
				if m.React[u.ID] == e {
					delete(m.React, u.ID)
				} else {
					m.React[u.ID] = e
				}
			case "edit":
				t := strings.TrimSpace(b["text"])
				if m.From != u.ID || m.Media != "" || t == "" || rn(t) > 30000 {
					fail(w, 400, "Cannot edit this message")
					return
				}
				m.Text, m.Edited = t, true
			case "unsend":
				if m.From != u.ID {
					fail(w, 403, "Not allowed")
					return
				}
				dropFiles(m.Media)
				S.Msgs = append(S.Msgs[:i], S.Msgs[i+1:]...)
			default:
				fail(w, 400, "Unknown action")
				return
			}
			push(other, "msg")
			save()
			js(w, ok)
			return
		}
		fail(w, 404, "Message not found")
	})

	// reposts and quote posts
	api("repost", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		o, t := fp(b["id"]), strings.TrimSpace(b["text"])
		if o == nil || hid(u, o.User) || rn(t) > 500 || x().NoVer[u.ID] {
			fail(w, 400, "You cannot repost this")
			return
		}
		if q := fp(x2().Rep[o.ID]); q != nil {
			o = q
		}
		p := &Post{ID: uid(), User: u.ID, Text: t, TS: now(), Likes: []string{}}
		S.Posts = append(S.Posts, p)
		x2().Rep[p.ID] = o.ID
		note(o.User, u.ID, "repost", o.ID)
		mentions(u, t, p.ID)
		save()
		js(w, ok)
	})

	// Detect outbound social-platform links in captions. Such posts remain on the
	// creator profile and Following feed, but are excluded from For You discovery.
	// This is a distribution rule, not deletion or account punishment.
	// (The matcher intentionally targets known external social/video destinations.)
	//
	// Viral ranking below emphasizes engagement rates and completion signals while
	// retaining recency, creator affinity and exposure for newer creators.
	//
	// helper is local to this file to avoid changing the persisted post schema.

	// Reels recommendation feed: ranks public video posts using recency, follows,
	// creator affinity and aggregate engagement. No external tracking is used.
	api("reelsfeed", func(u *User, w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("n"))
		if limit < 1 || limit > 100 {
			limit = 60
		}
		e := x10()
		followingOnly := r.URL.Query().Get("mode") == "following"
		type scored struct {
			p     *Post
			score float64
		}
		ranked := []scored{}
		nowTS := now()
		for _, p := range S.Posts {
			if p.Kind != "video" || p.Media == "" || p.Comm != "" || x7().Flag[p.ID] || p.User == "" {
				continue
			}
			// Keep external-platform promotion links out of For You recommendations.
			// They remain visible on the creator's profile and to followers.
			if !followingOnly && hasExternalSocialLink(p.Text) {
				continue
			}
			if followingOnly && p.User != u.ID && !has(u.Following, p.User) {
				continue
			}
			owner := S.Users[p.User]
			if owner == nil || owner.Banned || blk(u, owner) || priv(u, owner) {
				continue
			}
			if p.User != u.ID && has(u.Blocked, p.User) {
				continue
			}
			age := float64(nowTS - p.TS)
			if age < 0 {
				age = 0
			}
			views := e.Views[p.ID]
			if views < 1 {
				views = 1
			}
			likes, comments, shares := len(p.Likes), len(p.Comments), e.Shares[p.ID]
			// Rate-based engagement lets a new creator's well-performing reel compete
			// with established accounts instead of ranking only by raw totals.
			engagementRate := float64(likes*3+comments*5+shares*4) / float64(views)
			if engagementRate > 2.5 {
				engagementRate = 2.5
			}
			score := 28.0/(1.0+age/43200.0) + engagementRate*34
			score += float64(e.CreatorAffinity[u.ID][p.User]) * 2.2
			score += float64(likes)*0.08 + float64(comments)*0.18 + float64(shares)*0.22
			if has(u.Following, p.User) {
				score += 12
			}
			if p.User == u.ID {
				score -= 1000
			}
			if signal := e.Signals[u.ID][p.ID]; signal < 0 {
				score += float64(signal) * 7
			} else if signal > 0 {
				score += float64(signal) * 1.2
			}
			// Small discovery boost prevents new accounts from being buried.
			if views < 100 {
				score += 8
			}
			ranked = append(ranked, scored{p, score})
		}
		sort.SliceStable(ranked, func(i, j int) bool { return ranked[i].score > ranked[j].score })
		if len(ranked) > limit {
			ranked = ranked[:limit]
		}
		out := []map[string]any{}
		for _, v := range ranked {
			out = append(out, pv(v.p))
		}
		js(w, out)
	})

	// Count a reel view once per viewer per 24 hours to limit refresh inflation.
	api("reelview", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		p := fp(id)
		if p == nil || p.Kind != "video" || hid(u, p.User) {
			fail(w, 404, "Reel not found")
			return
		}
		e := x10()
		key := u.ID + "|" + id
		if now()-e.Seen[key] >= 86400 {
			e.Seen[key] = now()
			e.Views[id]++
			if u.ID != p.User {
				if e.CreatorAffinity[u.ID] == nil {
					e.CreatorAffinity[u.ID] = map[string]int{}
				}
				e.CreatorAffinity[u.ID][p.User]++
			}
			save()
		}
		js(w, map[string]int{"Views": e.Views[id]})
	})

	// Record explicit reel engagement for recommendation ranking and creator analytics.
	api("reelsignal", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p := fp(b["id"])
		kind := b["kind"]
		weights := map[string]int{"like": 3, "comment": 4, "save": 5, "share": 3, "skip": -1, "complete": 2}
		wgt, ok := weights[kind]
		if p == nil || p.Kind != "video" || !ok || hid(u, p.User) {
			fail(w, 400, "Invalid reel engagement")
			return
		}
		e := x10()
		if e.Signals[u.ID] == nil {
			e.Signals[u.ID] = map[string]int{}
		}
		v := e.Signals[u.ID][p.ID] + wgt
		if v > 100 {
			v = 100
		}
		if v < -20 {
			v = -20
		}
		e.Signals[u.ID][p.ID] = v
		if u.ID != p.User {
			if e.CreatorAffinity[u.ID] == nil {
				e.CreatorAffinity[u.ID] = map[string]int{}
			}
			e.CreatorAffinity[u.ID][p.User] += wgt
			if e.CreatorAffinity[u.ID][p.User] > 100 {
				e.CreatorAffinity[u.ID][p.User] = 100
			}
			if e.CreatorAffinity[u.ID][p.User] < -20 {
				e.CreatorAffinity[u.ID][p.User] = -20
			}
		}
		if kind == "share" {
			e.Shares[p.ID]++
		}
		save()
		js(w, map[string]bool{"ok": true})
	})

	// views (batched by the browser) shown to the post owner
	api("pview", func(u *User, w http.ResponseWriter, r *http.Request) {
		for i, id := range strings.Split(in(r)["ids"], ",") {
			if i >= 30 {
				break
			}
			if p := fp(id); p != nil && p.User != u.ID && !hid(u, p.User) {
				x2().Views[id]++
				reachAdd(id, u.ID)
			}
		}
		js(w, ok)
	})

	// muted words, not interested, followed tags
	api("v8me", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x2()
		js(w, map[string]any{"W": e.MW[u.ID], "Hid": e.Hid[u.ID], "Tags": e.Tags[u.ID]})
	})
	api("mw", func(u *User, w http.ResponseWriter, r *http.Request) {
		if v, k := in(r)["w"]; k {
			var ws []string
			for _, s := range strings.Split(strings.ToLower(v), ",") {
				if s = strings.TrimSpace(s); s != "" && rn(s) <= 30 && len(ws) < 50 {
					ws = append(ws, s)
				}
			}
			x2().MW[u.ID] = ws
			save()
		}
		js(w, map[string]any{"W": x2().MW[u.ID]})
	})
	api("hidepost", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		h := x2().Hid[u.ID]
		if fp(id) != nil && !has(h, id) {
			h = append(h, id)
			if len(h) > 500 {
				h = h[1:]
			}
			x2().Hid[u.ID] = h
			save()
		}
		js(w, ok)
	})
	api("tagfol", func(u *User, w http.ResponseWriter, r *http.Request) {
		t := strings.ToLower(strings.TrimSpace(in(r)["t"]))
		if !tagOne.MatchString(t) {
			fail(w, 400, "Invalid tag")
			return
		}
		e := x2()
		if has(e.Tags[u.ID], t) {
			e.Tags[u.ID] = del(e.Tags[u.ID], t)
		} else if len(e.Tags[u.ID]) < 50 {
			e.Tags[u.ID] = append(e.Tags[u.ID], t)
		}
		save()
		js(w, map[string]any{"Tags": e.Tags[u.ID]})
	})
}

// ---------- service worker (shows a notification for every push) ----------
const swJS = `const C='amlink-v5';
self.addEventListener('install',e=>{self.skipWaiting();e.waitUntil(caches.open(C).then(c=>c.add('/')).catch(()=>{}))});
self.addEventListener('activate',e=>e.waitUntil(caches.keys().then(k=>Promise.all(k.filter(x=>x!=C).map(x=>caches.delete(x)))).then(()=>clients.claim())));
self.addEventListener('fetch',e=>{if(e.request.mode=='navigate')e.respondWith(fetch(e.request).catch(()=>caches.match('/')))});
self.addEventListener('push',e=>{let d={};try{d=e.data?e.data.json():{}}catch(x){}e.waitUntil(self.registration.showNotification(d.title||'Amlink',{body:d.body||'You have new activity',icon:'/icon.svg',badge:'/icon.svg',tag:'amlink'}))});
self.addEventListener('notificationclick',e=>{e.notification.close();e.waitUntil(clients.matchAll({type:'window',includeUncontrolled:true}).then(l=>{for(const c of l){if('focus' in c)return c.focus()}return clients.openWindow('/')}))});
`

// ---------- web push (VAPID, no payload, so no extra library is needed) ----------
var (
	vKey      *ecdsa.PrivateKey
	vPub      string
	pushLast  = map[string]int64{}
	pushHosts = []string{"fcm.googleapis.com", ".push.services.mozilla.com", ".push.apple.com", ".notify.windows.com"}
	pushCl    = &http.Client{Timeout: 10 * time.Second}
	pushEv    = map[string]bool{"like": true, "comment": true, "reply": true, "follow": true, "msg": true, "mention": true, "freq": true, "facc": true, "repost": true, "mreact": true, "login": true, "warn": true, "susp": true, "vok": true, "vno": true, "missed": true}
)

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }
func pad32(b []byte) []byte {
	if len(b) >= 32 {
		return b
	}
	o := make([]byte, 32)
	copy(o[32-len(b):], b)
	return o
}

func vapidInit() {
	if pb, e := base64.RawURLEncoding.DecodeString(env("VAPID_PRIVATE")); e == nil && len(pb) == 32 {
		k := &ecdsa.PrivateKey{D: new(big.Int).SetBytes(pb)}
		k.PublicKey.Curve = elliptic.P256()
		k.PublicKey.X, k.PublicKey.Y = k.PublicKey.Curve.ScalarBaseMult(pb)
		vKey = k
	} else {
		k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		vKey = k
		log.Println("VAPID_PRIVATE is not set. Add this to your Render environment so alerts keep working after a restart:")
		log.Println("VAPID_PRIVATE=" + b64(pad32(k.D.Bytes())))
	}
	vPub = b64(elliptic.Marshal(elliptic.P256(), vKey.PublicKey.X, vKey.PublicKey.Y))
}

func pushOK(ep string) bool {
	u, e := url.Parse(ep)
	if e != nil || u.Scheme != "https" || u.User != nil || len(ep) > 600 {
		return false
	}
	h := strings.ToLower(u.Hostname())
	for _, s := range pushHosts {
		if h == s || (strings.HasPrefix(s, ".") && strings.HasSuffix(h, s)) {
			return true
		}
	}
	return false
}

func vapidAuth(ep string) (string, error) {
	u, e := url.Parse(ep)
	if e != nil {
		return "", e
	}
	sub := env("ADMIN_EMAIL")
	if sub == "" {
		sub = "admin@example.com"
	}
	cl, _ := json.Marshal(map[string]any{"aud": u.Scheme + "://" + u.Host, "exp": time.Now().Add(12 * time.Hour).Unix(), "sub": "mailto:" + sub})
	signing := b64([]byte(`{"typ":"JWT","alg":"ES256"}`)) + "." + b64(cl)
	sum := sha256.Sum256([]byte(signing))
	r, s, e := ecdsa.Sign(rand.Reader, vKey, sum[:])
	if e != nil {
		return "", e
	}
	sig := append(pad32(r.Bytes()), pad32(s.Bytes())...)
	return "vapid t=" + signing + "." + b64(sig) + ", k=" + vPub, nil
}

// webPushTo is called from push() while mu is held. Only users with no open app get a push.
func webPushTo(to, ev string) {
	if !pushEv[ev] || len(hub[to]) > 0 {
		return
	}
	eps := S.X2.Push[to]
	if len(eps) == 0 || now()-pushLast[to] < 15 || growPushBlocked(to) {
		return
	}
	pushLast[to] = now()
	cp := append([]string(nil), eps...)
	go func() {
		for _, ep := range cp {
			sendPush(to, ep)
		}
	}()
}

func sendPush(user, ep string) {
	if !pushOK(ep) {
		return
	}
	auth, e := vapidAuth(ep)
	if e != nil {
		return
	}
	req, e := http.NewRequest("POST", ep, nil)
	if e != nil {
		return
	}
	req.Header.Set("Authorization", auth)
	req.Header.Set("TTL", "86400")
	req.Header.Set("Urgency", "normal")
	resp, e := pushCl.Do(req)
	if e != nil {
		return
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode == 404 || resp.StatusCode == 410 {
		mu.Lock()
		e2 := x2()
		if e2.Push != nil {
			e2.Push[user] = del(e2.Push[user], ep)
		}
		save()
		mu.Unlock()
	}
}

// ---------- comment ids (needed for replies) ----------
func fillCIDs() {
	for _, p := range S.Posts {
		for i := range p.Comments {
			if p.Comments[i].ID == "" {
				p.Comments[i].ID = uid()
			}
		}
	}
}

// ---------- link previews (safe against server-side request forgery) ----------
type lpEnt struct {
	d  map[string]string
	ts int64
}

var (
	lpMu    sync.Mutex
	lpCache = map[string]lpEnt{}
	metaRe  = regexp.MustCompile(`(?is)<meta\s[^>]*>`)
	attrRe  = regexp.MustCompile(`(?is)([\w:-]+)\s*=\s*(?:"([^"]*)"|'([^']*)')`)
	titleRe = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)
	lpClean = strings.NewReplacer("'", "%27", "(", "%28", ")", "%29", "\"", "%22", "\\", "%5C", " ", "%20", "<", "%3C", ">", "%3E")
)

func publicIP(ip net.IP) bool {
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return false
	}
	if v4 := ip.To4(); v4 != nil && v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127 {
		return false
	}
	return true
}

func lpClient() *http.Client {
	d := &net.Dialer{Timeout: 5 * time.Second, Control: func(network, address string, c syscall.RawConn) error {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return err
		}
		ip := net.ParseIP(host)
		if ip == nil || !publicIP(ip) {
			return errors.New("blocked address")
		}
		return nil
	}}
	tr := &http.Transport{DialContext: d.DialContext, TLSHandshakeTimeout: 5 * time.Second, ResponseHeaderTimeout: 6 * time.Second, DisableKeepAlives: true}
	return &http.Client{Timeout: 8 * time.Second, Transport: tr, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 3 {
			return errors.New("too many redirects")
		}
		return nil
	}}
}

func parseMeta(body string) map[string]string {
	m := map[string]string{}
	for _, tag := range metaRe.FindAllString(body, -1) {
		key, val := "", ""
		for _, a := range attrRe.FindAllStringSubmatch(tag, -1) {
			v := a[2]
			if v == "" {
				v = a[3]
			}
			switch strings.ToLower(a[1]) {
			case "property", "name":
				key = strings.ToLower(v)
			case "content":
				val = v
			}
		}
		if key != "" && val != "" {
			if _, k := m[key]; !k {
				m[key] = html.UnescapeString(val)
			}
		}
	}
	return m
}

func first(m map[string]string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(m[k]); v != "" {
			return v
		}
	}
	return ""
}

func fetchPreview(raw string) (map[string]string, error) {
	u, e := url.Parse(raw)
	if e != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || len(raw) > 500 {
		return nil, errors.New("bad url")
	}
	if p := u.Port(); p != "" && p != "80" && p != "443" {
		return nil, errors.New("bad port")
	}
	req, _ := http.NewRequest("GET", u.String(), nil)
	req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; AmlinkBot/1.0)")
	req.Header.Set("Accept", "text/html,application/xhtml+xml")
	resp, e := lpClient().Do(req)
	if e != nil {
		return nil, e
	}
	defer resp.Body.Close()
	if resp.StatusCode > 299 || !strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "html") {
		return nil, errors.New("no preview")
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 512<<10))
	body := string(b)
	m := parseMeta(body)
	title := first(m, "og:title", "twitter:title")
	if title == "" {
		if t := titleRe.FindStringSubmatch(body); t != nil {
			title = strings.TrimSpace(html.UnescapeString(t[1]))
		}
	}
	desc := first(m, "og:description", "twitter:description", "description")
	img := first(m, "og:image", "twitter:image")
	final := resp.Request.URL
	if img != "" {
		if iu, e := final.Parse(img); e == nil && (iu.Scheme == "http" || iu.Scheme == "https") {
			img = lpClean.Replace(iu.String())
		} else {
			img = ""
		}
	}
	site := first(m, "og:site_name")
	if site == "" {
		site = strings.TrimPrefix(strings.ToLower(final.Hostname()), "www.")
	}
	if title == "" && desc == "" && img == "" {
		return nil, errors.New("no preview")
	}
	return map[string]string{"url": final.String(), "title": trunc(title, 120), "desc": trunc(desc, 200), "image": img, "site": trunc(site, 60)}, nil
}

// ---------- safety scan (OpenAI moderation, free). Set OPENAI_API_KEY to turn on. ----------
// modBlocked returns true when any of the images (data URLs) should be blocked.
// If the key is missing or the check fails, nothing is blocked.
func modBlocked(urls []string) bool {
	key := env("OPENAI_API_KEY")
	if key == "" || len(urls) == 0 {
		return false
	}
	items := []any{}
	for _, u := range urls {
		items = append(items, map[string]any{"type": "image_url", "image_url": map[string]string{"url": u}})
	}
	body, _ := json.Marshal(map[string]any{"model": "omni-moderation-latest", "input": items})
	req, _ := http.NewRequest("POST", "https://api.openai.com/v1/moderations", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key)
	resp, e := hc.Do(req)
	if e != nil {
		log.Println("scan failed:", e)
		return false
	}
	defer resp.Body.Close()
	var o struct {
		Results []struct {
			Categories map[string]bool    `json:"categories"`
			Scores     map[string]float64 `json:"category_scores"`
		} `json:"results"`
	}
	json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&o)
	if resp.StatusCode != 200 || len(o.Results) == 0 {
		log.Println("scan status:", resp.StatusCode)
		return false
	}
	for _, r := range o.Results {
		c, s := r.Categories, r.Scores
		if c["sexual/minors"] || s["sexual/minors"] > 0.2 || c["sexual"] || s["sexual"] > 0.7 || c["violence/graphic"] || s["violence/graphic"] > 0.7 {
			return true
		}
	}
	return false
}

func scanMedia(ct string, data []byte) bool {
	if env("OPENAI_API_KEY") == "" || len(data) > 15<<20 {
		return false
	}
	switch ct {
	case "image/jpeg", "image/png", "image/webp", "image/gif":
	default:
		return false
	}
	return modBlocked([]string{"data:" + ct + ";base64," + base64.StdEncoding.EncodeToString(data)})
}

// ---------- routes ----------
func extra5() {
	ok := map[string]bool{"ok": true}

	http.HandleFunc("/api/pushkey", func(w http.ResponseWriter, r *http.Request) {
		js(w, map[string]string{"key": vPub})
	})

	api("pushsub", func(u *User, w http.ResponseWriter, r *http.Request) {
		ep := in(r)["endpoint"]
		if !pushOK(ep) {
			fail(w, 400, "This browser is not supported for alerts")
			return
		}
		e := x2()
		if e.Push == nil {
			e.Push = map[string][]string{}
		}
		for k, l := range e.Push {
			if k != u.ID && has(l, ep) {
				e.Push[k] = del(l, ep)
			}
		}
		if !has(e.Push[u.ID], ep) {
			l := append(e.Push[u.ID], ep)
			if len(l) > 5 {
				l = l[len(l)-5:]
			}
			e.Push[u.ID] = l
			save()
		}
		js(w, ok)
	})

	api("pushoff", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x2()
		if e.Push != nil {
			e.Push[u.ID] = del(e.Push[u.ID], in(r)["endpoint"])
			save()
		}
		js(w, ok)
	})

	// threaded replies: replies to a reply attach to the top comment (two levels, like Instagram)
	api("comment3", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p, t := fp(b["id"]), strings.TrimSpace(b["text"])
		if p == nil || t == "" || rn(t) > 300 || hid(u, p.User) {
			fail(w, 400, "Invalid comment")
			return
		}
		if !canComment(u, p) {
			fail(w, 403, "The author limited who can comment on this post")
			return
		}
		fillCIDs()
		c := Comment{ID: uid(), User: u.ID, Text: t, TS: now()}
		replyTo := ""
		if pr := b["parent"]; pr != "" {
			for _, o := range p.Comments {
				if o.ID == pr {
					c.Parent = o.ID
					if o.Parent != "" {
						c.Parent = o.Parent
					}
					replyTo = o.User
					break
				}
			}
		}
		p.Comments = append(p.Comments, c)
		if ru := S.Users[replyTo]; replyTo != "" && ru != nil && !blk(u, ru) {
			note(replyTo, u.ID, "reply", p.ID)
			if p.User != replyTo {
				note(p.User, u.ID, "comment", p.ID)
			}
		} else {
			note(p.User, u.ID, "comment", p.ID)
		}
		mentions(u, t, p.ID)
		save()
		js(w, pv(p))
	})

	// link preview: the slow network fetch runs without holding the big lock
	http.HandleFunc("/api/preview", func(w http.ResponseWriter, r *http.Request) {
		if authUser(r) == nil {
			fail(w, 429, "Slow down a little")
			return
		}
		raw := strings.TrimSpace(r.URL.Query().Get("url"))
		lpMu.Lock()
		if c, k := lpCache[raw]; k && now()-c.ts < 6*3600 {
			lpMu.Unlock()
			if c.d == nil {
				fail(w, 404, "No preview")
				return
			}
			js(w, c.d)
			return
		}
		lpMu.Unlock()
		d, e := fetchPreview(raw)
		lpMu.Lock()
		if len(lpCache) > 500 {
			lpCache = map[string]lpEnt{}
		}
		lpCache[raw] = lpEnt{d, now()}
		lpMu.Unlock()
		if e != nil {
			fail(w, 404, "No preview")
			return
		}
		js(w, d)
	})
}

// =====================================================================
// ---------- v12: row-per-item storage, video scan, pinned comments, chat search ----------
// =====================================================================

var (
	rowTables  = []string{"app_users", "app_posts", "app_msgs"}
	rowH       = map[string]map[string][32]byte{"app_users": {}, "app_posts": {}, "app_msgs": {}}
	rowsMarked bool
	vtMu       sync.Mutex
	vToks      = map[string]vTokEnt{}
)

type rowT struct {
	id string
	ts int64
	b  []byte
}
type vTokEnt struct {
	user string
	exp  int64
}

// pageRows reads a table in pages of 500 so one response never gets too big
func pageRows(tbl string, each func(raw []byte) error) error {
	last := "0"
	for {
		rows, e := neon("SELECT n::text AS n, data::text AS d FROM "+tbl+" WHERE n > $1::bigint ORDER BY n LIMIT 500", last)
		if e != nil {
			return e
		}
		for _, r := range rows {
			if err := each(rawJSON(r["d"])); err != nil {
				return err
			}
			last = string(rawJSON(r["n"]))
		}
		if len(rows) < 500 {
			return nil
		}
	}
}

// loadTables returns (false, nil) when the database has not been moved to rows yet.
func loadTables() (bool, error) {
	m, e := neon("SELECT 1 AS x FROM store WHERE key='rows_v1'")
	if e != nil {
		return false, e
	}
	if len(m) == 0 {
		return false, nil
	}
	rr, e := neon("SELECT value::text AS v FROM store WHERE key='s_rest'")
	if e != nil || len(rr) == 0 {
		return false, errors.New("the rest row is missing")
	}
	if err := json.Unmarshal(rawJSON(rr[0]["v"]), &S); err != nil {
		return false, err
	}
	S.Users, S.Posts, S.Msgs = map[string]*User{}, nil, nil
	if err := pageRows("app_users", func(b []byte) error {
		var u User
		if err := json.Unmarshal(b, &u); err != nil {
			return err
		}
		S.Users[u.ID] = &u
		return nil
	}); err != nil {
		return false, err
	}
	if err := pageRows("app_posts", func(b []byte) error {
		var p Post
		if err := json.Unmarshal(b, &p); err != nil {
			return err
		}
		S.Posts = append(S.Posts, &p)
		return nil
	}); err != nil {
		return false, err
	}
	if err := pageRows("app_msgs", func(b []byte) error {
		var mm Msg
		if err := json.Unmarshal(b, &mm); err != nil {
			return err
		}
		S.Msgs = append(S.Msgs, mm)
		return nil
	}); err != nil {
		return false, err
	}
	rowsMarked = true
	primeRows()
	return true, nil
}

// primeRows remembers what is already in the database so only changed rows are written
func primeRows() {
	for id, u := range S.Users {
		b, _ := json.Marshal(u)
		rowH["app_users"][id] = sha256.Sum256(b)
	}
	for _, p := range S.Posts {
		b, _ := json.Marshal(p)
		rowH["app_posts"][p.ID] = sha256.Sum256(b)
	}
	for _, m := range S.Msgs {
		b, _ := json.Marshal(m)
		rowH["app_msgs"][m.ID] = sha256.Sum256(b)
	}
}

// syncTable writes only new or changed rows and deletes rows that no longer exist
func syncTable(tbl string, rows []rowT, hs map[string][32]byte) bool {
	type chg struct {
		id   string
		h    [32]byte
		item map[string]any
	}
	cur := make(map[string]bool, len(rows))
	var list []chg
	for _, r := range rows {
		if r.id == "" || cur[r.id] {
			continue
		}
		cur[r.id] = true
		h := sha256.Sum256(r.b)
		if o, k := hs[r.id]; k && o == h {
			continue
		}
		list = append(list, chg{r.id, h, map[string]any{"id": r.id, "ts": r.ts, "data": json.RawMessage(r.b)}})
	}
	good := true
	for i := 0; i < len(list); i += 150 {
		j := i + 150
		if j > len(list) {
			j = len(list)
		}
		items := make([]map[string]any, 0, j-i)
		for _, c := range list[i:j] {
			items = append(items, c.item)
		}
		b, _ := json.Marshal(items)
		if _, e := neon("INSERT INTO "+tbl+"(id,ts,data) SELECT t.e->>'id', (t.e->>'ts')::bigint, t.e->'data' FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS t(e,o) ORDER BY t.o ON CONFLICT (id) DO UPDATE SET ts=EXCLUDED.ts, data=EXCLUDED.data", string(b)); e != nil {
			log.Println("save failed for", tbl, e)
			good = false
			break
		}
		for _, c := range list[i:j] {
			hs[c.id] = c.h
		}
	}
	var gone []string
	for id := range hs {
		if !cur[id] {
			gone = append(gone, id)
		}
	}
	for i := 0; i < len(gone); i += 400 {
		j := i + 400
		if j > len(gone) {
			j = len(gone)
		}
		b, _ := json.Marshal(gone[i:j])
		if _, e := neon("DELETE FROM "+tbl+" WHERE id IN (SELECT jsonb_array_elements_text($1::jsonb))", string(b)); e != nil {
			good = false
			break
		}
		for _, id := range gone[i:j] {
			delete(hs, id)
		}
	}
	return good
}

// vidOK: when the scan is on, a video upload needs a one-time token from /api/vscan
func vidOK(u *User, ct, tok string) bool {
	if !strings.HasPrefix(ct, "video/") || env("OPENAI_API_KEY") == "" {
		return true
	}
	vtMu.Lock()
	defer vtMu.Unlock()
	e, k := vToks[tok]
	if !k || e.user != u.ID || e.exp < now() {
		return false
	}
	delete(vToks, tok)
	return true
}

func extra6() {
	ok := map[string]bool{"ok": true}

	// the browser sends 3 still frames of the video; if they pass, it gets a one-time upload token
	http.HandleFunc("/api/vscan", func(w http.ResponseWriter, r *http.Request) {
		u := authUser(r)
		if u == nil {
			fail(w, 429, "Slow down a little")
			return
		}
		var b struct{ Frames []string }
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 3<<20)).Decode(&b) != nil || len(b.Frames) < 1 || len(b.Frames) > 4 {
			fail(w, 400, "We could not check this video")
			return
		}
		for _, f := range b.Frames {
			if !strings.HasPrefix(f, "data:image/jpeg;base64,") || len(f) > 700000 {
				fail(w, 400, "We could not check this video")
				return
			}
		}
		if modBlocked(b.Frames) {
			fail(w, 400, "This video breaks Amlink's content rules")
			return
		}
		tok := uid() + uid()
		vtMu.Lock()
		for t, e := range vToks {
			if e.exp < now() {
				delete(vToks, t)
			}
		}
		vToks[tok] = vTokEnt{u.ID, now() + 600}
		vtMu.Unlock()
		js(w, map[string]string{"token": tok})
	})

	// pin one top-level comment on your own post
	api("pinc", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p := fp(b["id"])
		if p == nil || p.User != u.ID {
			fail(w, 400, "Only the post owner can pin a comment")
			return
		}
		fillCIDs()
		found := false
		for _, c := range p.Comments {
			if c.ID == b["cid"] {
				if c.Parent != "" {
					fail(w, 400, "Pin a main comment, not a reply")
					return
				}
				found = true
				break
			}
		}
		if !found {
			fail(w, 404, "Comment not found")
			return
		}
		e := x2()
		if e.PinC[p.ID] == b["cid"] {
			delete(e.PinC, p.ID)
		} else {
			e.PinC[p.ID] = b["cid"]
		}
		save()
		js(w, pv(p))
	})

	// search inside one conversation
	api("msearch", func(u *User, w http.ResponseWriter, r *http.Request) {
		p := r.URL.Query().Get("w")
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		out := []map[string]any{}
		o := S.Users[p]
		if rn(q) < 2 || o == nil || blk(u, o) {
			js(w, out)
			return
		}
		for i := len(S.Msgs) - 1; i >= 0 && len(out) < 40; i-- {
			m := S.Msgs[i]
			if !((m.From == u.ID && m.To == p) || (m.From == p && m.To == u.ID)) {
				continue
			}
			if strings.Contains(strings.ToLower(m.Text), q) {
				out = append(out, map[string]any{"ID": m.ID, "Me": m.From == u.ID, "TS": m.TS, "Text": trunc(m.Text, 120)})
			}
		}
		js(w, out)
	})
	_ = ok
}

// =====================================================================
// ---------- v13: verification requests, communities, disappearing messages, calls ----------
// =====================================================================

type VRq struct {
	Reason, Link, Status string
	TS                   int64
}
type Comm struct {
	ID, Name, Desc, Rules, Owner                             string
	Category, Tags, Welcome, Announcement, Pinned, President string
	TS                                                       int64
	Mods, Members, Banned                                    []string
}
type CommElection struct {
	Period     string
	Candidates []string
	Votes      map[string]string // voter ID -> candidate ID
}

func fcm(id string) *Comm {
	for _, c := range S.X2.Comms {
		if c.ID == id {
			return c
		}
	}
	return nil
}
func commMod(cid, uid string) bool {
	if cid == "" {
		return false
	}
	c := fcm(cid)
	return c != nil && (c.Owner == uid || has(c.Mods, uid))
}
func dropCommPosts(cid string) {
	var fs []string
	ps := S.Posts[:0]
	for _, p := range S.Posts {
		if p.Comm == cid {
			fs = append(fs, p.Media)
			fs = append(fs, p.More...)
			continue
		}
		ps = append(ps, p)
	}
	S.Posts = ps
	dropFiles(fs...)
}

// purgeComms removes a deleted account from every community (call with mu held)
func purgeComms(id string) {
	delete(S.X2.VReq, id)
	keep := S.X2.Comms[:0]
	for _, c := range S.X2.Comms {
		c.Members, c.Mods, c.Banned = del(c.Members, id), del(c.Mods, id), del(c.Banned, id)
		if c.Owner == id {
			if len(c.Mods) > 0 {
				c.Owner = c.Mods[0]
			} else if len(c.Members) > 0 {
				c.Owner = c.Members[0]
			} else {
				dropCommPosts(c.ID)
				continue
			}
		}
		keep = append(keep, c)
	}
	S.X2.Comms = keep
}

func pairKey(a, b string) string {
	if a > b {
		a, b = b, a
	}
	return a + "|" + b
}

// dexp gives the expiry time for a new message in this chat (0 = never)
func dexp(a, b string) int64 {
	if s := x2().Disap[pairKey(a, b)]; s > 0 {
		return now() + s
	}
	return 0
}

func extra7() {
	ok := map[string]bool{"ok": true}
	modPaths["/api/commcreate"], modPaths["/api/commpost"], modPaths["/api/vreq"] = "t", "p", "t"

	// messages that reached their timer are removed every 30 seconds
	go func() {
		for range time.Tick(30 * time.Second) {
			mu.Lock()
			var fs []string
			keep := S.Msgs[:0]
			changed := false
			for _, m := range S.Msgs {
				if m.Exp > 0 && m.Exp <= now() {
					fs = append(fs, m.Media)
					changed = true
					continue
				}
				keep = append(keep, m)
			}
			S.Msgs = keep
			if changed {
				save()
			}
			mu.Unlock()
			dropFiles(fs...)
		}
	}()

	// ---------- verification requests ----------
	api("vreq", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		why, link := strings.TrimSpace(b["reason"]), strings.TrimSpace(b["link"])
		if u.Verified {
			fail(w, 400, "You are already verified")
			return
		}
		if rn(why) < 10 || rn(why) > 300 {
			fail(w, 400, "Write 10 to 300 characters about why you should be verified")
			return
		}
		if link != "" && (len(link) > 200 || !(strings.HasPrefix(link, "https://") || strings.HasPrefix(link, "http://"))) {
			fail(w, 400, "The link must start with http:// or https://")
			return
		}
		e := x2()
		if o := e.VReq[u.ID]; o != nil {
			if o.Status == "pending" {
				fail(w, 400, "Your request is already under review")
				return
			}
			if o.Status == "rejected" && now()-o.TS < 7*86400 {
				fail(w, 400, "You can apply again in a few days")
				return
			}
		}
		e.VReq[u.ID] = &VRq{why, link, "pending", now()}
		save()
		js(w, ok)
	})
	api("vstatus", func(u *User, w http.ResponseWriter, r *http.Request) {
		st, wait := "none", int64(0)
		if o := x2().VReq[u.ID]; o != nil {
			st = o.Status
			if st == "rejected" {
				wait = 7*86400 - (now() - o.TS)
				if wait < 0 {
					wait = 0
				}
			}
		}
		js(w, map[string]any{"Status": st, "Wait": wait})
	})
	api("vreqs", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !u.Admin {
			fail(w, 403, "Admins only")
			return
		}
		type it struct {
			id string
			q  *VRq
		}
		l := []it{}
		for id, q := range x2().VReq {
			if q.Status == "pending" && S.Users[id] != nil {
				l = append(l, it{id, q})
			}
		}
		sort.Slice(l, func(a, b int) bool { return l[a].q.TS < l[b].q.TS })
		out := []map[string]any{}
		for _, i := range l {
			out = append(out, map[string]any{"U": uv(i.id), "Reason": i.q.Reason, "Link": i.q.Link, "TS": i.q.TS})
		}
		js(w, out)
	})
	api("vact", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		o, e := S.Users[b["id"]], x2()
		q := e.VReq[b["id"]]
		if !u.Admin || o == nil || q == nil || q.Status != "pending" {
			fail(w, 403, "Not allowed")
			return
		}
		if b["v"] == "1" {
			o.Verified = true
			delete(e.VReq, o.ID)
			note(o.ID, u.ID, "vok", "")
			alog(u, "approved verification for @"+o.Username)
		} else {
			q.Status, q.TS = "rejected", now()
			note(o.ID, u.ID, "vno", "")
			alog(u, "rejected verification for @"+o.Username)
		}
		save()
		js(w, ok)
	})

	// ---------- communities ----------
	api("commcreate", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		n, d, ru := strings.TrimSpace(b["name"]), strings.TrimSpace(b["desc"]), strings.TrimSpace(b["rules"])
		if rn(n) < 3 || rn(n) > 40 || rn(d) > 200 || rn(ru) > 500 || rn(b["welcome"]) > 300 {
			fail(w, 400, "The name must be 3 to 40 characters")
			return
		}
		owned := 0
		for _, c := range S.X2.Comms {
			if strings.EqualFold(c.Name, n) {
				fail(w, 400, "That name is taken")
				return
			}
			if c.Owner == u.ID {
				owned++
			}
		}
		if owned >= 5 {
			fail(w, 400, "You can own up to 5 communities")
			return
		}
		cat := strings.TrimSpace(b["category"])
		allowedCats := map[string]bool{"General": true, "Technology": true, "Gaming": true, "Education": true, "Business": true, "Entertainment": true, "Lifestyle": true, "Sports": true, "Creators": true, "Local": true}
		if !allowedCats[cat] {
			cat = "General"
		}
		tags := strings.TrimSpace(b["tags"])
		if len(tags) > 240 {
			tags = tags[:240]
		}
		c := &Comm{ID: uid(), Name: n, Desc: d, Rules: ru, Owner: u.ID, TS: now(), Members: []string{u.ID}, Category: cat, Tags: tags, Welcome: strings.TrimSpace(b["welcome"])}
		S.X2.Comms = append(S.X2.Comms, c)
		save()
		js(w, map[string]string{"id": c.ID})
	})
	api("comms", func(u *User, w http.ResponseWriter, r *http.Request) {
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		list := []*Comm{}
		for _, c := range S.X2.Comms {
			if q == "" || strings.Contains(strings.ToLower(c.Name), q) || strings.Contains(strings.ToLower(c.Desc), q) || strings.Contains(strings.ToLower(c.Tags), q) || strings.Contains(strings.ToLower(c.Category), q) {
				list = append(list, c)
			}
		}
		sort.Slice(list, func(a, b int) bool { return len(list[a].Members) > len(list[b].Members) })
		out := []map[string]any{}
		for i := 0; i < len(list); i++ {
			c := list[i]
			out = append(out, map[string]any{"ID": c.ID, "Name": c.Name, "Desc": c.Desc, "N": len(c.Members), "Joined": has(c.Members, u.ID), "Category": c.Category, "Tags": c.Tags, "Announcement": c.Announcement})
		}
		js(w, out)
	})
	api("comm", func(u *User, w http.ResponseWriter, r *http.Request) {
		c := fcm(r.URL.Query().Get("id"))
		if c == nil {
			fail(w, 404, "Community not found")
			return
		}
		ps := []map[string]any{}
		pinnedIncluded := false
		for i := len(S.Posts) - 1; i >= 0 && len(ps) < 60; i-- {
			if p := S.Posts[i]; p.Comm == c.ID && !hid(u, p.User) {
				ps = append(ps, pv(p))
				if p.ID == c.Pinned {
					pinnedIncluded = true
				}
			}
		}
		if c.Pinned != "" && !pinnedIncluded {
			for _, p := range S.Posts {
				if p.ID == c.Pinned && p.Comm == c.ID && !hid(u, p.User) {
					ps = append([]map[string]any{pv(p)}, ps...)
					break
				}
			}
		}
		mod := c.Owner == u.ID || has(c.Mods, u.ID)
		res := map[string]any{"Name": c.Name, "Desc": c.Desc, "Rules": c.Rules, "Welcome": c.Welcome, "Category": c.Category, "Tags": c.Tags, "Announcement": c.Announcement, "Pinned": c.Pinned, "N": len(c.Members), "Joined": has(c.Members, u.ID), "Owner": c.Owner == u.ID, "Mod": mod, "Posts": ps}
		if mod {
			m := []map[string]any{}
			for _, id := range c.Members {
				role := "member"
				if id == c.Owner {
					role = "owner"
				} else if has(c.Mods, id) {
					role = "mod"
				}
				m = append(m, map[string]any{"U": uv(id), "Role": role})
			}
			res["M"] = m
		}
		js(w, res)
	})
	api("commjoin", func(u *User, w http.ResponseWriter, r *http.Request) {
		c := fcm(in(r)["id"])
		if c == nil {
			fail(w, 404, "Community not found")
			return
		}
		if has(c.Banned, u.ID) {
			fail(w, 403, "You were removed from this community")
			return
		}
		if has(c.Members, u.ID) {
			if c.Owner == u.ID {
				fail(w, 400, "Owners cannot leave. Delete the community instead")
				return
			}
			c.Members, c.Mods = del(c.Members, u.ID), del(c.Mods, u.ID)
		} else {
			c.Members = append(c.Members, u.ID)
		}
		save()
		js(w, ok)
	})
	api("commpost", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		c := fcm(b["id"])
		if c == nil || !has(c.Members, u.ID) {
			fail(w, 403, "Join this community to post")
			return
		}
		if x().NoVer[u.ID] {
			fail(w, 403, "Verify your email first (check your inbox), then log in again")
			return
		}
		t := strings.TrimSpace(b["text"])
		var media []string
		for _, m := range strings.Split(b["media"], ",") {
			if m != "" {
				if !okMedia(m) {
					fail(w, 400, "Invalid post")
					return
				}
				media = append(media, m)
			}
		}
		if (t == "" && len(media) == 0) || rn(t) > 2000 || len(media) > 10 {
			fail(w, 400, "Invalid post")
			return
		}
		k := b["kind"]
		if k != "image" && k != "video" {
			k = ""
		}
		p := &Post{ID: uid(), User: u.ID, Text: t, Kind: k, TS: now(), Likes: []string{}, Comm: c.ID}
		if len(media) > 0 {
			p.Media, p.More = media[0], media[1:]
		}
		S.Posts = append(S.Posts, p)
		mentions(u, t, p.ID)
		save()
		js(w, ok)
	})
	api("commact", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		c := fcm(b["id"])
		if c == nil {
			fail(w, 404, "Community not found")
			return
		}
		owner := c.Owner == u.ID
		mod := owner || has(c.Mods, u.ID)
		id := b["uid"]
		switch b["op"] {
		case "edit":
			d, ru := strings.TrimSpace(b["desc"]), strings.TrimSpace(b["rules"])
			name, welcome := strings.TrimSpace(b["name"]), strings.TrimSpace(b["welcome"])
			cat := strings.TrimSpace(b["category"])
			allowedCats := map[string]bool{"General": true, "Technology": true, "Gaming": true, "Education": true, "Business": true, "Entertainment": true, "Lifestyle": true, "Sports": true, "Creators": true, "Local": true}
			tags := strings.TrimSpace(b["tags"])
			if !mod || rn(d) > 200 || rn(ru) > 500 || rn(welcome) > 300 || len(tags) > 240 || (cat != "" && !allowedCats[cat]) || (name != "" && (rn(name) < 3 || rn(name) > 40)) {
				fail(w, 400, "Check the community details and try again")
				return
			}
			if name != "" {
				for _, other := range S.X2.Comms {
					if other != c && strings.EqualFold(other.Name, name) {
						fail(w, 400, "That name is taken")
						return
					}
				}
				c.Name = name
			}
			c.Desc, c.Rules, c.Welcome = d, ru, welcome
			if cat != "" {
				c.Category = cat
			}
			c.Tags = tags
		case "announce":
			msg := strings.TrimSpace(b["text"])
			if !mod || rn(msg) > 500 {
				fail(w, 403, "Only moderators can publish an announcement (max 500 characters)")
				return
			}
			c.Announcement = msg
		case "pin":
			pid := strings.TrimSpace(b["post"])
			found := false
			if !mod {
				fail(w, 403, "Only moderators can pin posts")
				return
			}
			for _, p := range S.Posts {
				if p.ID == pid && p.Comm == c.ID {
					found = true
					break
				}
			}
			if !found {
				fail(w, 404, "Community post not found")
				return
			}
			c.Pinned = pid
		case "unpin":
			if !mod {
				fail(w, 403, "Only moderators can unpin posts")
				return
			}
			c.Pinned = ""
		case "mod":
			if !owner || id == c.Owner || !has(c.Members, id) {
				fail(w, 403, "Not allowed")
				return
			}
			if has(c.Mods, id) {
				c.Mods = del(c.Mods, id)
			} else {
				c.Mods = append(c.Mods, id)
			}
		case "kick":
			if !mod || id == c.Owner || id == u.ID || !has(c.Members, id) || (has(c.Mods, id) && !owner) {
				fail(w, 403, "Not allowed")
				return
			}
			c.Members, c.Mods = del(c.Members, id), del(c.Mods, id)
			if !has(c.Banned, id) {
				c.Banned = append(c.Banned, id)
			}
		case "del":
			if !owner && !u.Admin {
				fail(w, 403, "Not allowed")
				return
			}
			dropCommPosts(c.ID)
			keep := S.X2.Comms[:0]
			for _, h := range S.X2.Comms {
				if h != c {
					keep = append(keep, h)
				}
			}
			S.X2.Comms = keep
		default:
			fail(w, 400, "Unknown action")
			return
		}
		save()
		js(w, ok)
	})

	// ---------- monthly community elections ----------
	api("commelection", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		c := fcm(r.URL.Query().Get("id"))
		if c == nil {
			c = fcm(b["id"])
		}
		if c == nil {
			fail(w, 404, "Community not found")
			return
		}
		period := time.Now().UTC().Format("2006-01")
		e := x2()
		election := e.CommElections[c.ID]
		if election == nil || election.Period != period {
			election = &CommElection{Period: period, Candidates: []string{}, Votes: map[string]string{}}
			e.CommElections[c.ID] = election
		}
		followers, engagement := 0, 0
		for _, other := range S.Users {
			if has(other.Following, u.ID) {
				followers++
			}
		}
		for _, p := range S.Posts {
			if p.Comm == c.ID && p.TS >= now()-30*86400 {
				if p.User == u.ID {
					engagement += 1 + len(p.Likes) + len(p.Comments)
				} else {
					for _, cm := range p.Comments {
						if cm.User == u.ID {
							engagement++
						}
					}
				}
			}
		}
		joined := has(c.Members, u.ID)
		canNominate := joined && followers >= 100 && engagement >= 500 && !has(election.Candidates, u.ID)
		switch b["op"] {
		case "nominate":
			if !joined {
				fail(w, 403, "Join this community first")
				return
			}
			if followers < 100 || engagement < 500 {
				fail(w, 403, "You need 100 followers and 500 community engagement points to nominate")
				return
			}
			if !has(election.Candidates, u.ID) {
				election.Candidates = append(election.Candidates, u.ID)
			}
			save()
			js(w, map[string]bool{"ok": true})
			return
		case "vote":
			candidate := b["candidate"]
			if !joined || !has(election.Candidates, candidate) || candidate == u.ID {
				fail(w, 400, "Join the community and choose a valid candidate")
				return
			}
			election.Votes[u.ID] = candidate
			save()
			js(w, map[string]bool{"ok": true})
			return
		}
		type candidateView struct {
			U     map[string]any
			Votes int
		}
		counts := map[string]int{}
		for _, candidate := range election.Votes {
			counts[candidate]++
		}
		candidates := []candidateView{}
		for _, id := range election.Candidates {
			if S.Users[id] != nil {
				candidates = append(candidates, candidateView{uv(id), counts[id]})
			}
		}
		if c.President == "" {
			best := ""
			max := 0
			for id, n := range counts {
				if n > max {
					best, max = id, n
				}
			}
			if best != "" {
				c.President = best
				save()
			}
		}
		var president any
		if c.President != "" && S.Users[c.President] != nil {
			president = uv(c.President)
		}
		js(w, map[string]any{"Period": period, "President": president, "Candidates": candidates, "Joined": joined, "CanNominate": canNominate, "Eligible": joined && followers >= 100 && engagement >= 500, "Followers": followers, "Engagement": engagement, "MyVote": election.Votes[u.ID]})
	})

	// ---------- disappearing messages ----------
	api("disap", func(u *User, w http.ResponseWriter, r *http.Request) {
		js(w, map[string]int64{"Secs": x2().Disap[pairKey(u.ID, r.URL.Query().Get("w"))]})
	})
	api("disapset", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		o := S.Users[b["to"]]
		secs, _ := strconv.ParseInt(b["secs"], 10, 64)
		if o == nil || blk(u, o) || (secs != 0 && secs != 86400 && secs != 604800) {
			fail(w, 400, "Invalid setting")
			return
		}
		e, key, label := x2(), pairKey(u.ID, o.ID), "off"
		if secs == 0 {
			delete(e.Disap, key)
		} else {
			e.Disap[key] = secs
			label = "24 hours"
			if secs == 604800 {
				label = "7 days"
			}
		}
		S.Msgs = append(S.Msgs, Msg{From: u.ID, To: o.ID, Text: "⏱ Disappearing messages: " + label, TS: now()})
		note(o.ID, u.ID, "msg", "")
		save()
		js(w, ok)
	})

	// ---------- voice and video calls (WebRTC): the server only passes the setup messages along ----------
	api("callsig", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		o := S.Users[b["to"]]
		t := b["type"]
		if o == nil || o.Banned || blk(u, o) {
			fail(w, 400, "You cannot call this person")
			return
		}
		if !has(u.Following, o.ID) && !has(o.Following, u.ID) {
			fail(w, 403, "Follow each other to call")
			return
		}
		switch t {
		case "offer", "answer", "ice", "end", "busy", "decline":
		default:
			fail(w, 400, "Invalid call message")
			return
		}
		if len(b["data"]) > 20000 {
			fail(w, 400, "Invalid call message")
			return
		}
		msg, _ := json.Marshal(map[string]any{"from": u.ID, "type": t, "data": b["data"], "U": uv(u.ID)})
		if t == "offer" && len(hub[o.ID]) == 0 {
			note(o.ID, u.ID, "missed", "")
		}
		push(o.ID, "call:"+string(msg))
		js(w, ok)
	})
	api("ice", func(u *User, w http.ResponseWriter, r *http.Request) {
		js(w, map[string]string{"url": env("TURN_URL"), "user": env("TURN_USER"), "pass": env("TURN_PASS")})
	})
}

// =====================================================================
// ---------- v14: studio options, scheduled posts, collections, comment controls ----------
// PASTE THIS AT THE VERY BOTTOM OF main.go
// =====================================================================

type POpt struct {
	Poster string
	Alt    string
	CM     int     // who can comment: 0 everyone, 1 people the author follows, 2 nobody
	Dur    float64 // length in seconds of an edited video
	Duet   string  // id of the reel this one is a duet with
}
type SchP struct {
	ID, User, Text, Media, Kind, Poll string
	More                              []string
	At                                int64
	Sens                              bool
	Opt                               POpt
}
type Ext3 struct {
	PO   map[string]*POpt
	Sch  []*SchP
	Coll map[string]map[string][]string
}

func x3() *Ext3 {
	e := &S.X3
	if e.PO == nil {
		e.PO = map[string]*POpt{}
	}
	if e.Coll == nil {
		e.Coll = map[string]map[string][]string{}
	}
	return e
}

// canComment: the post owner chooses who may comment
func canComment(u *User, p *Post) bool {
	if p.User == u.ID || u.Admin {
		return true
	}
	o := x3().PO[p.ID]
	if o == nil || o.CM == 0 {
		return true
	}
	if o.CM == 2 {
		return false
	}
	a := S.Users[p.User]
	return a != nil && has(a.Following, u.ID)
}

// buildPost turns a studio request into a real post (call with mu held)
func buildPost(s *SchP) *Post {
	p := &Post{ID: uid(), User: s.User, Text: s.Text, Kind: s.Kind, TS: now(), Likes: []string{}}
	if s.Poll != "" {
		var o []string
		for _, v := range strings.Split(s.Poll, "|") {
			if v = strings.TrimSpace(v); v != "" {
				o = append(o, v)
			}
		}
		if len(o) >= 2 && len(o) <= 4 {
			p.Poll = &Poll{o, map[string]int{}}
		}
	}
	if s.Media != "" {
		p.Media, p.More = s.Media, s.More
	}
	S.Posts = append(S.Posts, p)
	if s.Kind == "video" {
		award(s.User, "reel")
	} else {
		award(s.User, "post")
	}
	if s.Sens {
		x().Sens[p.ID] = true
	}
	if s.Opt.Poster != "" || s.Opt.Alt != "" || s.Opt.CM != 0 || s.Opt.Dur > 0 || s.Opt.Duet != "" {
		o := s.Opt
		x3().PO[p.ID] = &o
	}
	if u := S.Users[s.User]; u != nil {
		mentions(u, s.Text, p.ID)
	}
	return p
}

func init() {
	modPaths["/api/post4"], modPaths["/api/colladd"] = "p", "t"
	extra8()
}

func extra8() {
	ok := map[string]bool{"ok": true}

	// scheduled posts go live from here, checked every 20 seconds
	go func() {
		for range time.Tick(20 * time.Second) {
			mu.Lock()
			e := x3()
			keep := e.Sch[:0]
			changed := false
			for _, s := range e.Sch {
				if s.At > now() {
					keep = append(keep, s)
					continue
				}
				if u := S.Users[s.User]; u != nil && !u.Banned {
					buildPost(s)
				}
				changed = true
			}
			e.Sch = keep
			if changed {
				save()
			}
			mu.Unlock()
		}
	}()

	// studio: post or reel with cover, alt text, comment control, poll, schedule
	api("post4", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		if x().NoVer[u.ID] {
			fail(w, 403, "Verify your email first (check your inbox), then log in again")
			return
		}
		t := strings.TrimSpace(b["text"])
		var media []string
		for _, m := range strings.Split(b["media"], ",") {
			if m != "" {
				if !okMedia(m) {
					fail(w, 400, "Invalid post")
					return
				}
				media = append(media, m)
			}
		}
		k := b["kind"]
		if k != "image" && k != "video" {
			k = ""
		}
		if k == "" && len(media) > 0 {
			k = "image"
		}
		poll := ""
		if b["poll"] != "" {
			n := 0
			for _, s := range strings.Split(b["poll"], "|") {
				if s = strings.TrimSpace(s); s != "" && rn(s) <= 40 {
					n++
				}
			}
			if n < 2 || n > 4 {
				fail(w, 400, "A poll needs 2 to 4 options")
				return
			}
			poll = b["poll"]
		}
		poster := b["poster"]
		if !okMedia(poster) {
			fail(w, 400, "Invalid post")
			return
		}
		cm, _ := strconv.Atoi(b["cm"])
		if cm < 0 || cm > 2 {
			cm = 0
		}
		dur, _ := strconv.ParseFloat(b["dur"], 64)
		if dur < 0 || dur > 600 || dur != dur {
			dur = 0
		}
		duet := ""
		if d := fp(b["duet"]); d != nil && d.Kind == "video" && !hid(u, d.User) {
			duet = d.ID
		}
		if (t == "" && len(media) == 0 && poll == "") || rn(t) > 2000 || len(media) > 10 {
			fail(w, 400, "Invalid post")
			return
		}
		s := &SchP{ID: uid(), User: u.ID, Text: t, Kind: k, Poll: poll, Sens: b["sens"] == "1", Opt: POpt{poster, trunc(strings.TrimSpace(b["alt"]), 200), cm, dur, duet}}
		if len(media) > 0 {
			s.Media, s.More = media[0], media[1:]
		}
		at, _ := strconv.ParseInt(b["at"], 10, 64)
		if at > now()+90 {
			if at > now()+60*86400 {
				fail(w, 400, "You can schedule up to 60 days ahead")
				return
			}
			n := 0
			for _, o := range x3().Sch {
				if o.User == u.ID {
					n++
				}
			}
			if n >= 20 {
				fail(w, 400, "You can have 20 scheduled posts at a time")
				return
			}
			s.At = at
			x3().Sch = append(x3().Sch, s)
			save()
			js(w, map[string]any{"ok": true, "scheduled": at})
			return
		}
		p := buildPost(s)
		if duet != "" {
			if d := fp(duet); d != nil {
				note(d.User, u.ID, "duet", d.ID)
			}
		}
		save()
		js(w, map[string]any{"ok": true, "id": p.ID})
	})
	api("sched", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		for _, s := range x3().Sch {
			if s.User == u.ID {
				out = append(out, map[string]any{"ID": s.ID, "At": s.At, "Text": s.Text, "Kind": s.Kind, "Media": s.Media})
			}
		}
		js(w, out)
	})
	api("schedel", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		e := x3()
		keep := []*SchP{}
		for _, s := range e.Sch {
			if !(s.ID == id && s.User == u.ID) {
				keep = append(keep, s)
			}
		}
		e.Sch = keep
		save()
		js(w, ok)
	})

	// collections for saved posts
	api("coll", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		cs := x3().Coll[u.ID]
		names := make([]string, 0, len(cs))
		for n := range cs {
			names = append(names, n)
		}
		sort.Strings(names)
		out := []map[string]any{}
		for _, n := range names {
			cover := ""
			for _, pid := range cs[n] {
				if p := fp(pid); p != nil {
					if p.Kind == "video" {
						if o := x3().PO[p.ID]; o != nil {
							cover = o.Poster
						}
					} else {
						cover = p.Media
					}
					if cover != "" {
						break
					}
				}
			}
			out = append(out, map[string]any{"Name": n, "N": len(cs[n]), "Has": has(cs[n], id), "Cover": cover})
		}
		js(w, out)
	})
	api("colladd", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		n := strings.TrimSpace(b["name"])
		p := fp(b["id"])
		if rn(n) < 1 || rn(n) > 30 || p == nil || hid(u, p.User) {
			fail(w, 400, "Invalid collection")
			return
		}
		e := x3()
		if e.Coll[u.ID] == nil {
			e.Coll[u.ID] = map[string][]string{}
		}
		cs := e.Coll[u.ID]
		if _, k := cs[n]; !k && len(cs) >= 20 {
			fail(w, 400, "You can have up to 20 collections")
			return
		}
		had := has(cs[n], p.ID)
		if had {
			cs[n] = del(cs[n], p.ID)
		} else if len(cs[n]) < 500 {
			cs[n] = append(cs[n], p.ID)
		}
		if cs[n] == nil {
			cs[n] = []string{}
		}
		save()
		js(w, map[string]bool{"Has": !had})
	})
	api("colldel", func(u *User, w http.ResponseWriter, r *http.Request) {
		if cs := x3().Coll[u.ID]; cs != nil {
			delete(cs, in(r)["name"])
			save()
		}
		js(w, ok)
	})
	api("collget", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		for _, id := range x3().Coll[u.ID][r.URL.Query().Get("name")] {
			if p := fp(id); p != nil && !hid(u, p.User) {
				out = append(out, pv(p))
			}
		}
		js(w, out)
	})
}

// =====================================================================
// ---------- Batch 1: XP, streaks, coins, badges, challenges, arcade ----------
// =====================================================================

type GP struct {
	ID                      string
	XP, Coins, Streak, Best int
	Day, Claim, CDay        string
	Badges, Done            []string
	Cnt                     map[string]int
}
type Ext4 struct {
	G  map[string]*GP
	Sc map[string]map[string]int
}

func x4() *Ext4 {
	e := &S.X4
	if e.G == nil {
		e.G = map[string]*GP{}
	}
	if e.Sc == nil {
		e.Sc = map[string]map[string]int{}
	}
	return e
}
func today() string  { return time.Now().UTC().Format("2006-01-02") }
func lvl(xp int) int { return int(math.Sqrt(float64(xp)/50)) + 1 }

func gpf(id string) *GP {
	e := x4()
	g := e.G[id]
	if g == nil {
		g = &GP{}
		e.G[id] = g
	}
	g.ID = id
	if g.Cnt == nil {
		g.Cnt = map[string]int{}
	}
	if g.CDay != today() { // new day: reset daily counters, keep lifetime ones (t_*)
		n := map[string]int{}
		for k, v := range g.Cnt {
			if strings.HasPrefix(k, "t_") {
				n[k] = v
			}
		}
		g.Cnt, g.CDay, g.Done = n, today(), nil
	}
	return g
}

var chal = []struct {
	K  string
	N  int
	XP int
	T  string
}{{"post", 1, 40, "Post something"}, {"comment", 3, 30, "Comment 3 times"}, {"like", 5, 20, "Like 5 posts"}}

var xpTab = map[string]int{"post": 15, "reel": 25, "comment": 5, "like": 1, "follow": 3, "msg": 1, "reply": 4, "play": 2}

func badge(g *GP, b string) {
	if !has(g.Badges, b) {
		g.Badges = append(g.Badges, b)
		g.Coins += 20
		ledger(g.ID, 20, "badge", "Achievement badge unlocked")
	}
}
func checkBadges(g *GP) {
	if g.Cnt["t_post"] >= 1 {
		badge(g, "first_post")
	}
	if g.Cnt["t_reel"] >= 1 {
		badge(g, "first_reel")
	}
	if g.Cnt["t_comment"] >= 50 {
		badge(g, "chatty")
	}
	if g.Streak >= 7 {
		badge(g, "streak7")
	}
	if lvl(g.XP) >= 5 {
		badge(g, "level5")
	}
}

// award is called with mu held
func award(id, kind string) {
	xp, k := xpTab[kind]
	if !k || S.Users[id] == nil {
		return
	}
	g := gpf(id)
	g.Cnt[kind]++
	g.Cnt["t_"+kind]++
	if g.Cnt[kind] <= 30 { // daily cap per action, stops farming
		g.XP += xp
	}
	for _, c := range chal {
		if c.K == kind && g.Cnt[kind] >= c.N && !has(g.Done, c.K) {
			g.Done = append(g.Done, c.K)
			g.XP += c.XP
			g.Coins += 10
			ledger(id, 10, "challenge", "Daily challenge: "+c.T)
		}
	}
	checkBadges(g)
}

func touch(id string) {
	g := gpf(id)
	t := today()
	if g.Day == t {
		return
	}
	y := time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")
	if g.Day == y {
		g.Streak++
	} else {
		g.Streak = 1
	}
	g.Day = t
	if g.Streak > g.Best {
		g.Best = g.Streak
	}
	g.XP += 10
	checkBadges(g)
}

func init() { extra9() }

func extra9() {
	caps := map[string]int{"snake": 2000, "memory": 1000, "streetracer": 100000, "skyparkour": 100000, "lostisland": 100000, "neonrunner": 100000, "amlinkfps": 100000, "granny": 100000}

	api("gme", func(u *User, w http.ResponseWriter, r *http.Request) {
		touch(u.ID)
		g := gpf(u.ID)
		l := lvl(g.XP)
		ch := []map[string]any{}
		for _, c := range chal {
			h := g.Cnt[c.K]
			if h > c.N {
				h = c.N
			}
			ch = append(ch, map[string]any{"T": c.T, "N": c.N, "Have": h, "Done": has(g.Done, c.K), "XP": c.XP})
		}
		save()
		js(w, map[string]any{"XP": g.XP, "Level": l, "From": 50 * (l - 1) * (l - 1), "Next": 50 * l * l, "Coins": g.Coins, "Streak": g.Streak, "Best": g.Best, "Badges": g.Badges, "Claim": g.Claim != today(), "Chal": ch, "Inf": u.Admin})
	})

	api("gclaim", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := gpf(u.ID)
		if g.Claim == today() {
			fail(w, 400, "You already claimed today. Come back tomorrow")
			return
		}
		b := make([]byte, 1)
		rand.Read(b)
		prizes := []int{10, 10, 15, 20, 25, 50, 100}
		p := prizes[int(b[0])%len(prizes)]
		st := g.Streak
		if st > 7 {
			st = 7
		}
		p += st * 5
		g.Coins += p
		ledger(u.ID, p, "reward", "Daily reward")
		g.Claim = today()
		save()
		js(w, map[string]int{"Won": p, "Coins": g.Coins})
	})

	api("gscore", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		game := b["game"]
		sc, _ := strconv.Atoi(b["score"])
		mx, k := caps[game]
		if !k || sc <= 0 || sc > mx {
			fail(w, 400, "Score rejected")
			return
		}
		tk, tokOK := gTok[b["tok"]]
		delete(gTok, b["tok"])
		el := int(now() - tk.ts)
		if !tokOK || tk.user != u.ID || tk.game != game || el < 3 {
			fail(w, 400, "Score rejected. Start a new game and try again")
			return
		}
		if game == "snake" && (sc%10 != 0 || float64(el) < float64(sc/10)*0.4) {
			fail(w, 400, "Score rejected")
			return
		}
		if strings.HasPrefix(game, "streetracer") || game == "streetracer" || game == "skyparkour" || game == "lostisland" || game == "neonrunner" || game == "amlinkfps" || game == "granny" {
			if el < 8 || sc > el*450 {
				fail(w, 400, "Score rejected. Play a full round and submit again")
				return
			}
		}
		if game == "memory" {
			lim := 820 - 5*(el-2)
			if lim < 50 {
				lim = 50
			}
			if sc > lim {
				fail(w, 400, "Score rejected")
				return
			}
		}
		e := x4()
		if e.Sc[game] == nil {
			e.Sc[game] = map[string]int{}
		}
		old := e.Sc[game][u.ID]
		isNew := sc > old
		if isNew {
			e.Sc[game][u.ID] = sc
			old = sc
		}
		award(u.ID, "play")
		save()
		js(w, map[string]any{"Best": old, "New": isNew})
	})

	api("gboard", func(u *User, w http.ResponseWriter, r *http.Request) {
		game := r.URL.Query().Get("g")
		type row struct {
			id string
			v  int
		}
		l := []row{}
		if game == "xp" {
			for id, g := range x4().G {
				l = append(l, row{id, g.XP})
			}
		} else if game == "wins" {
			for id, g := range x4().G {
				if n := g.Cnt["t_gwin"]; n > 0 {
					l = append(l, row{id, n})
				}
			}
		} else {
			for id, v := range x4().Sc[game] {
				l = append(l, row{id, v})
			}
		}
		sort.Slice(l, func(a, c int) bool { return l[a].v > l[c].v })
		// The Top 1 badge is a live title: it follows the current global leader per 3D game.
		if game == "streetracer" || game == "skyparkour" || game == "lostisland" || game == "neonrunner" || game == "amlinkfps" || game == "granny" {
			badgeID := "top1_" + game
			for _, gp := range x4().G {
				filtered := gp.Badges[:0]
				for _, b := range gp.Badges {
					if b != badgeID {
						filtered = append(filtered, b)
					}
				}
				gp.Badges = filtered
			}
			if len(l) > 0 {
				if leader := x4().G[l[0].id]; leader != nil && !has(leader.Badges, badgeID) {
					leader.Badges = append(leader.Badges, badgeID)
				}
			}
			save()
		}
		out := []map[string]any{}
		for _, it := range l {
			if o := S.Users[it.id]; o == nil || o.Banned || o.Username == "" || (r.URL.Query().Get("f") == "1" && it.id != u.ID && !has(u.Following, it.id)) {
				continue
			}
			out = append(out, map[string]any{"U": uv(it.id), "V": it.v})
			if len(out) >= 20 {
				break
			}
		}
		js(w, out)
	})
}

// =====================================================================
// ---------- Batch A: performance and security fixes, links, highlights, insights, settings ----------
// =====================================================================

type HLItem struct {
	Media, Kind, Text string
	TS                int64
}
type HL struct {
	ID, Title string
	TS        int64
	Items     []HLItem
}
type Ext5 struct {
	HL    map[string][]*HL
	NS    map[string]map[string]bool // notification groups switched OFF
	NoRR  map[string]bool            // read receipts off
	Reach map[string]int
	GSeen map[string]map[string]int64
	Hits  map[string][]int64 // new-account posting limits, kept across restarts
}

func x5() *Ext5 {
	e := &S.X5
	if e.HL == nil {
		e.HL = map[string][]*HL{}
	}
	if e.NS == nil {
		e.NS = map[string]map[string]bool{}
	}
	if e.NoRR == nil {
		e.NoRR = map[string]bool{}
	}
	if e.Reach == nil {
		e.Reach = map[string]int{}
	}
	if e.GSeen == nil {
		e.GSeen = map[string]map[string]int64{}
	}
	if e.Hits == nil {
		e.Hits = map[string][]int64{}
	}
	return e
}

var nGroups = map[string]string{"like": "likes", "mreact": "likes", "comment": "comments", "reply": "comments", "follow": "follows", "freq": "follows", "facc": "follows", "msg": "messages", "mention": "mentions", "repost": "reposts"}

func nOff(to, typ string) bool {
	g, k := nGroups[typ]
	return k && x5().NS[to][g]
}
func sse(to, ev string) {
	for _, c := range hub[to] {
		select {
		case c <- ev:
		default:
		}
	}
}

// ---------- message index ----------
var (
	pairIx = map[string][]int{}
	userIx = map[string][]int{}
	mxN    int
	mxLast string
)

func msgIdx() { // call with mu held
	n := len(S.Msgs)
	if mxN > n || (mxN > 0 && S.Msgs[mxN-1].ID != mxLast) {
		pairIx, userIx, mxN, mxLast = map[string][]int{}, map[string][]int{}, 0, ""
	}
	for i := mxN; i < n; i++ {
		m := &S.Msgs[i]
		k := pairKey(m.From, m.To)
		pairIx[k] = append(pairIx[k], i)
		userIx[m.From] = append(userIx[m.From], i)
		if m.To != m.From {
			userIx[m.To] = append(userIx[m.To], i)
		}
	}
	mxN = n
	if n > 0 {
		mxLast = S.Msgs[n-1].ID
	}
}

// ---------- hashtag index ----------
var (
	tagIx  = map[string][]*Post{}
	tgN    int
	tgLast string
	tgAt   int64
)

func tagIdx() {
	n := len(S.Posts)
	last := ""
	if n > 0 {
		last = S.Posts[n-1].ID
	}
	if n == tgN && last == tgLast && now()-tgAt < 60 {
		return
	}
	tagIx = map[string][]*Post{}
	for _, p := range S.Posts {
		if p.Comm != "" || p.Text == "" {
			continue
		}
		seen := map[string]bool{}
		for _, t := range tagRe.FindAllString(strings.ToLower(p.Text), -1) {
			if !seen[t] {
				seen[t] = true
				tagIx[t] = append(tagIx[t], p)
			}
		}
	}
	tgN, tgLast, tgAt = n, last, now()
}

// ---------- post reach (approximate unique viewers) ----------
var (
	reachSet = map[string]map[string]struct{}{}
	reachN   int
)

func reachAdd(pid, uid string) {
	s := reachSet[pid]
	if s == nil {
		if reachN > 200000 {
			reachSet, reachN = map[string]map[string]struct{}{}, 0
		}
		s = map[string]struct{}{}
		reachSet[pid] = s
	}
	if _, k := s[uid]; k || len(s) >= 2000 {
		return
	}
	s[uid] = struct{}{}
	reachN++
	x5().Reach[pid]++
}

// ---------- highlights ----------
func hlKeep(m string) bool {
	if m == "" {
		return false
	}
	for _, l := range S.X5.HL {
		for _, h := range l {
			for _, it := range h.Items {
				if it.Media == m {
					return true
				}
			}
		}
	}
	return false
}
func statusUses(m string) bool {
	for _, s := range S.Statuses {
		if s.Media == m {
			return true
		}
	}
	return false
}
func purgeX5(id string) {
	e := x5()
	var fs []string
	for _, h := range e.HL[id] {
		for _, it := range h.Items {
			fs = append(fs, it.Media)
		}
	}
	delete(e.HL, id)
	delete(e.NS, id)
	delete(e.NoRR, id)
	for _, m := range e.GSeen {
		delete(m, id)
	}
	dropFiles(fs...)
}

// ---------- one-time live-stream tickets: the login token never appears in a URL ----------
type sTixE struct {
	user string
	exp  int64
}

var sTix = map[string]sTixE{}

func takeTicket(k string) string { // call with mu held
	e, ok := sTix[k]
	delete(sTix, k)
	if !ok || e.exp < now() {
		return ""
	}
	return e.user
}

// ---------- edge: path aliases, pretty links, optional per-IP limit ----------
var aliasPaths = map[string]string{"/api/msgs": "/api/msgs3", "/api/inbox": "/api/inbox3", "/api/search": "/api/search3", "/api/explore": "/api/explore3", "/api/msearch": "/api/msearch3"}
var (
	ipMu  sync.Mutex
	ipHit = map[string][2]int64{}
)

func ipAllow(key string, lim int64) bool {
	t := now() / 60
	ipMu.Lock()
	defer ipMu.Unlock()
	if len(ipHit) > 50000 {
		ipHit = map[string][2]int64{}
	}
	v := ipHit[key]
	if v[0] != t {
		v = [2]int64{t, 0}
	}
	v[1]++
	ipHit[key] = v
	return v[1] <= lim
}

// edge: per-IP limits are OFF unless you set IP_LIMIT (requests per minute per IP)
func edge(next http.Handler) http.Handler {
	lim, _ := strconv.ParseInt(env("IP_LIMIT"), 10, 64)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if r.Method == "GET" || r.Method == "HEAD" {
			if p == "/healthz" {
				w.Write([]byte("ok"))
				return
			}
			if p == "/" || strings.HasPrefix(p, "/u/") || strings.HasPrefix(p, "/tag/") || strings.HasPrefix(p, "/p/") || strings.HasPrefix(p, "/g/") {
				servePage(w, r)
				return
			}
		}
		if lim > 0 && strings.HasPrefix(p, "/api/") && p != "/api/stream" {
			ip := cip(r)
			if !ipAllow("a|"+ip, lim) || ((p == "/api/login" || p == "/api/fblogin") && !ipAllow("l|"+ip, 30)) {
				fail(w, 429, "Too many requests. Try again in a minute.")
				return
			}
		}
		if a, k := aliasPaths[p]; k {
			r.URL.Path = a
		}
		next.ServeHTTP(w, r)
	})
}

// ---------- shareable pages with link previews ----------
var (
	ogUser = regexp.MustCompile(`^\w{3,20}$`)
	ogTag  = regexp.MustCompile(`^\w{1,30}$`)
	ogID   = regexp.MustCompile(`^[0-9a-f]{24}$`)
)

func ogTags(r *http.Request) string {
	p := r.URL.Path
	n, tag, pid, gm := "", "", "", ""
	switch {
	case strings.HasPrefix(p, "/u/"):
		n = p[3:]
	case strings.HasPrefix(p, "/tag/"):
		tag = p[5:]
	case strings.HasPrefix(p, "/p/"):
		pid = p[3:]
	case strings.HasPrefix(p, "/g/"):
		gm = p[3:]
	default:
		n, pid = r.URL.Query().Get("u"), r.URL.Query().Get("p")
	}
	n = strings.ToLower(n)
	if !ogUser.MatchString(n) {
		n = ""
	}
	if !ogTag.MatchString(tag) {
		tag = ""
	}
	if !ogID.MatchString(pid) {
		pid = ""
	}
	title, desc, img := "", "", ""
	mu.Lock()
	if n != "" {
		for _, o := range S.Users {
			if o.Username == n && !o.Banned {
				title = o.Name + " (@" + o.Username + ") on Amlink"
				if !x().Priv[o.ID] {
					desc, img = o.Bio, o.Avatar
				}
				if desc == "" {
					desc = "Follow @" + o.Username + " on Amlink"
				}
				break
			}
		}
	} else if gm == "snake" || gm == "memory" || gm == "word" {
		names := map[string]string{"snake": "Snake", "memory": "Memory Match", "word": "the Daily Word"}
		from, sc := r.URL.Query().Get("from"), r.URL.Query().Get("s")
		title, desc = "Play "+names[gm]+" on Amlink", "Play games with friends on Amlink"
		if v, e := strconv.Atoi(sc); e == nil && v > 0 && v < 100000 && ogUser.MatchString(from) {
			title, desc = "Can you beat @"+from+" at "+names[gm]+"?", "@"+from+" scored "+strconv.Itoa(v)+". Play on Amlink and try to beat it."
		}
	} else if tag != "" {
		title, desc = "#"+tag+" on Amlink", "See posts tagged #"+tag+" on Amlink"
	} else if pid != "" {
		if q := fp(pid); q != nil && q.Comm == "" {
			if o := S.Users[q.User]; o != nil && !o.Banned && !x().Priv[o.ID] {
				title, desc = "@"+o.Username+" on Amlink", trunc(q.Text, 160)
				if q.Kind == "image" {
					img = q.Media
				} else if op := x3().PO[q.ID]; op != nil {
					img = op.Poster
				}
			}
		}
	}
	mu.Unlock()
	if title == "" {
		return ""
	}
	s := `<meta property="og:site_name" content="Amlink"><meta property="og:title" content="` + html.EscapeString(title) + `"><meta property="og:description" content="` + html.EscapeString(desc) + `"><meta name="twitter:card" content="summary">`
	if img != "" {
		s += `<meta property="og:image" content="` + html.EscapeString(img) + `">`
	}
	return s
}

// servePage sends index.html (the whole app lives in that one file) with link-preview tags added for /u/, /tag/ and /p/ links
var pageGz = map[string][]byte{}
var pageMu sync.Mutex

func servePage(w http.ResponseWriter, r *http.Request) {
	b, err := os.ReadFile("index.html")
	if err != nil {
		http.ServeFile(w, r, "index.html")
		return
	}
	s := string(b)
	og := ogTags(r)
	if og != "" {
		if i := strings.Index(s, "</head>"); i >= 0 {
			s = s[:i] + og + s[i:]
		}
	}
	sum := sha256.Sum256([]byte(s))
	tag := "\"" + hex.EncodeToString(sum[:8]) + "\""
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("ETag", tag)
	w.Header().Add("Vary", "Accept-Encoding")
	if strings.Contains(r.Header.Get("If-None-Match"), tag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		pageMu.Lock()
		z, ok := pageGz[tag]
		if !ok {
			lvl := gzip.DefaultCompression
			if og != "" {
				lvl = gzip.BestSpeed
			}
			var buf bytes.Buffer
			zw, _ := gzip.NewWriterLevel(&buf, lvl)
			zw.Write([]byte(s))
			zw.Close()
			z = buf.Bytes()
			if len(pageGz) > 40 {
				pageGz = map[string][]byte{}
			}
			pageGz[tag] = z
		}
		pageMu.Unlock()
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", strconv.Itoa(len(z)))
		w.Write(z)
		return
	}
	w.Write([]byte(s))
}

// serveIndex is kept because the "/" route calls it
func serveIndex(w http.ResponseWriter, r *http.Request) { servePage(w, r) }

func init() {
	modPaths["/api/hladd"] = "t"
	extraB()
	go func() { // keeps a free Render instance awake
		base := env("RENDER_EXTERNAL_URL")
		if base == "" {
			return
		}
		for range time.Tick(10 * time.Minute) {
			if r, e := hc.Get(base + "/healthz"); e == nil {
				r.Body.Close()
			}
		}
	}()
}

func extraB() {
	ok := map[string]bool{"ok": true}

	api("streamticket", func(u *User, w http.ResponseWriter, r *http.Request) {
		for k, e := range sTix {
			if e.exp < now() {
				delete(sTix, k)
			}
		}
		k := uid() + uid()
		sTix[k] = sTixE{u.ID, now() + 60}
		js(w, map[string]string{"k": k})
	})

	// ----- indexed chat reads -----
	api("msgs3", func(u *User, w http.ResponseWriter, r *http.Request) {
		p := r.URL.Query().Get("w")
		out, ch := []Msg{}, false
		noRR := x5().NoRR[u.ID]
		msgIdx()
		for _, i := range pairIx[pairKey(u.ID, p)] {
			m := &S.Msgs[i]
			if m.To == u.ID && !m.Rd {
				m.Rd, ch = true, true
			}
			if m.To == u.ID && !m.Read && !noRR {
				m.Read, ch = true, true
			}
			c := *m
			if m.From == u.ID && noRR {
				c.Read = false
			}
			out = append(out, c)
		}
		if ch {
			save()
		}
		js(w, out)
	})
	api("inbox3", func(u *User, w http.ResponseWriter, r *http.Request) {
		type cv struct {
			id   string
			last Msg
			un   int
		}
		m := map[string]*cv{}
		msgIdx()
		for _, i := range userIx[u.ID] {
			mm := S.Msgs[i]
			p := mm.To
			if mm.From != u.ID {
				p = mm.From
			}
			c := m[p]
			if c == nil {
				c = &cv{id: p}
				m[p] = c
			}
			c.last = mm
			if mm.To == u.ID && !mm.Read && !mm.Rd {
				c.un++
			}
		}
		list := []*cv{}
		for _, c := range m {
			if o := S.Users[c.id]; o != nil && !blk(u, o) {
				list = append(list, c)
			}
		}
		sort.Slice(list, func(a, b int) bool { return list[a].last.TS > list[b].last.TS })
		out := []map[string]any{}
		for _, c := range list {
			l := cut(c.last.Text)
			if l == "" {
				l = "Media"
			}
			if strings.HasPrefix(c.last.Text, "🎮 ") {
				l = "🎮 Game challenge"
			}
			out = append(out, map[string]any{"U": uv(c.id), "Last": l, "TS": c.last.TS, "Un": c.un, "Mine": c.last.From == u.ID})
		}
		js(w, out)
	})
	api("msearch3", func(u *User, w http.ResponseWriter, r *http.Request) {
		p := r.URL.Query().Get("w")
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		out := []map[string]any{}
		o := S.Users[p]
		if rn(q) < 2 || o == nil || blk(u, o) {
			js(w, out)
			return
		}
		msgIdx()
		l := pairIx[pairKey(u.ID, p)]
		for k := len(l) - 1; k >= 0 && len(out) < 40; k-- {
			m := S.Msgs[l[k]]
			if strings.Contains(strings.ToLower(m.Text), q) {
				out = append(out, map[string]any{"ID": m.ID, "Me": m.From == u.ID, "TS": m.TS, "Text": trunc(m.Text, 120)})
			}
		}
		js(w, out)
	})

	// ----- ranked search and hashtag index -----
	api("search3", func(u *User, w http.ResponseWriter, r *http.Request) {
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		type hit struct {
			id string
			s  int
		}
		hs := []hit{}
		for _, o := range S.Users {
			if o.ID == u.ID || o.Username == "" || o.Banned || blk(u, o) {
				continue
			}
			sc := 0
			switch {
			case q == "":
				if !has(u.Following, o.ID) {
					continue
				}
				sc = 1
			case o.Username == q:
				sc = 100
			case strings.HasPrefix(o.Username, q):
				sc = 80
			case strings.Contains(o.Username, q):
				sc = 50
			case strings.Contains(strings.ToLower(o.Name), q):
				sc = 30
			default:
				continue
			}
			if has(u.Following, o.ID) {
				sc += 5
			}
			if o.Verified {
				sc += 3
			}
			hs = append(hs, hit{o.ID, sc})
		}
		sort.Slice(hs, func(a, b int) bool {
			if hs[a].s != hs[b].s {
				return hs[a].s > hs[b].s
			}
			return hs[a].id < hs[b].id
		})
		lim := 30
		if q == "" {
			lim = 200
		}
		out := []map[string]any{}
		for i := 0; i < len(hs) && i < lim; i++ {
			out = append(out, uv(hs[i].id))
		}
		js(w, out)
	})
	api("explore3", func(u *User, w http.ResponseWriter, r *http.Request) {
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		out := []map[string]any{}
		vis := func(p *Post) bool {
			if p.Comm != "" || S.X7.Flag[p.ID] {
				return false
			}
			o := S.Users[p.User]
			return !(o != nil && (o.Banned || blk(u, o) || priv(u, o)))
		}
		if len(q) > 1 && q[0] == '#' && tagOne.MatchString(q) {
			tagIdx()
			l := tagIx[q]
			for i := len(l) - 1; i >= 0 && len(out) < 40; i-- {
				p := l[i]
				if fp(p.ID) != p || !vis(p) || !strings.Contains(strings.ToLower(p.Text), q) {
					continue
				}
				out = append(out, pv(p))
			}
			js(w, out)
			return
		}
		seenP := map[string]bool{}
		if q != "" { // whole-word matches come from the word index
			if toks := wordTok.FindAllString(q, -1); len(toks) > 0 {
				wordIdx()
				l := wordIx[toks[0]]
				for i := len(l) - 1; i >= 0 && len(out) < 40; i-- {
					p := l[i]
					if fp(p.ID) != p || !vis(p) || !strings.Contains(strings.ToLower(p.Text), q) {
						continue
					}
					seenP[p.ID] = true
					out = append(out, pv(p))
				}
			}
		}
		scanned := 0 // partial words are found by a scan of the newest 5000 posts
		for i := len(S.Posts) - 1; i >= 0 && len(out) < 40 && scanned < 5000; i-- {
			scanned++
			p := S.Posts[i]
			if seenP[p.ID] || !vis(p) {
				continue
			}
			if q == "" || strings.Contains(strings.ToLower(p.Text), q) {
				out = append(out, pv(p))
			}
		}
		js(w, out)
	})

	// ----- backups and audit log (admin only) -----
	http.HandleFunc("/api/backup", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		u := S.Users[S.Sess[r.Header.Get("X-Token")]]
		if u == nil || !u.Admin || u.Banned {
			mu.Unlock()
			fail(w, 403, "Admins only")
			return
		}
		c := S
		c.Sess, c.SessTS = nil, nil // login tokens are never exported
		c.X.Dev = nil
		c.X2.Push = nil
		b, _ := json.Marshal(c)
		alog(u, "downloaded a backup")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Disposition", `attachment; filename="amlink-backup.json"`)
		w.Write(b)
	})
	api("auditlog", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !u.Admin {
			fail(w, 403, "Admins only")
			return
		}
		js(w, S.Log)
	})

	// ----- highlights -----
	api("hlist", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		o := S.Users[id]
		out := []map[string]any{}
		if o == nil || o.Banned || (id != u.ID && (blk(u, o) || priv(u, o))) {
			js(w, out)
			return
		}
		for _, h := range x5().HL[id] {
			cover := ""
			if len(h.Items) > 0 && h.Items[0].Kind != "video" {
				cover = h.Items[0].Media
			}
			out = append(out, map[string]any{"ID": h.ID, "Title": h.Title, "Cover": cover, "Items": h.Items})
		}
		js(w, out)
	})
	api("hladd", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		t := strings.TrimSpace(b["title"])
		if rn(t) < 1 || rn(t) > 20 {
			fail(w, 400, "Give the highlight a short title (up to 20 characters)")
			return
		}
		e := x5()
		if len(e.HL[u.ID]) >= 10 {
			fail(w, 400, "You can have up to 10 highlights")
			return
		}
		var items []HLItem
		seen := map[string]bool{}
		for _, id := range strings.Split(b["ids"], ",") {
			if s := fst(id); s != nil && s.User == u.ID && !seen[id] && len(items) < 30 {
				seen[id] = true
				items = append(items, HLItem{s.Media, s.Kind, s.Text, s.TS})
			}
		}
		if len(items) == 0 {
			fail(w, 400, "Pick at least one moment")
			return
		}
		e.HL[u.ID] = append(e.HL[u.ID], &HL{ID: uid(), Title: t, TS: now(), Items: items})
		save()
		js(w, ok)
	})
	api("hldel", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		e := x5()
		keep, gone := []*HL{}, []string{}
		for _, h := range e.HL[u.ID] {
			if h.ID == id {
				for _, it := range h.Items {
					gone = append(gone, it.Media)
				}
			} else {
				keep = append(keep, h)
			}
		}
		e.HL[u.ID] = keep
		var fs []string
		for _, m := range gone {
			if m != "" && !hlKeep(m) && !statusUses(m) {
				fs = append(fs, m)
			}
		}
		dropFiles(fs...)
		save()
		js(w, ok)
	})

	// ----- per-post insights -----
	api("pstats", func(u *User, w http.ResponseWriter, r *http.Request) {
		p := fp(r.URL.Query().Get("id"))
		if p == nil || p.User != u.ID {
			fail(w, 403, "Not allowed")
			return
		}
		saves, reposts, votes := 0, 0, 0
		for _, o := range S.Users {
			if has(o.Saved, p.ID) {
				saves++
			}
		}
		for _, o := range x2().Rep {
			if o == p.ID {
				reposts++
			}
		}
		if p.Poll != nil {
			votes = len(p.Poll.Votes)
		}
		js(w, map[string]any{"Views": x2().Views[p.ID], "Reach": x5().Reach[p.ID], "Likes": len(p.Likes), "Comments": len(p.Comments), "Saves": saves, "Reposts": reposts, "Votes": votes})
	})

	// ----- notification settings and read receipts -----
	api("nsget", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x5()
		off := map[string]bool{}
		for k, v := range e.NS[u.ID] {
			off[k] = v
		}
		js(w, map[string]any{"Off": off, "RR": !e.NoRR[u.ID]})
	})
	api("nsset", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		k, on := b["k"], b["on"] == "1"
		e := x5()
		if k == "RR" {
			if on {
				delete(e.NoRR, u.ID)
			} else {
				e.NoRR[u.ID] = true
			}
		} else {
			good := false
			for _, g := range nGroups {
				if g == k {
					good = true
				}
			}
			if !good {
				fail(w, 400, "Unknown setting")
				return
			}
			if e.NS[u.ID] == nil {
				e.NS[u.ID] = map[string]bool{}
			}
			if on {
				delete(e.NS[u.ID], k)
			} else {
				e.NS[u.ID][k] = true
			}
		}
		save()
		js(w, ok)
	})
	api("gseen", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := fg(r.URL.Query().Get("g"))
		if g == nil || !has(g.Members, u.ID) {
			fail(w, 403, "Not in this circle")
			return
		}
		e := x5()
		if !e.NoRR[u.ID] {
			if e.GSeen[g.ID] == nil {
				e.GSeen[g.ID] = map[string]int64{}
			}
			e.GSeen[g.ID][u.ID] = now()
		}
		var lt int64
		for i := len(g.Msgs) - 1; i >= 0; i-- {
			if g.Msgs[i].From == u.ID {
				lt = g.Msgs[i].TS
				break
			}
		}
		by := []map[string]any{}
		if lt > 0 && !e.NoRR[u.ID] {
			for id, ts := range e.GSeen[g.ID] {
				if id != u.ID && ts >= lt && has(g.Members, id) {
					by = append(by, uv(id))
				}
			}
			sort.Slice(by, func(a, b int) bool { return by[a]["Username"].(string) < by[b]["Username"].(string) })
		}
		js(w, map[string]any{"By": by})
	})

	// ----- report a message -----
	api("mreport", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		why := trunc(strings.TrimSpace(b["reason"]), 200)
		for i := len(S.Msgs) - 1; i >= 0; i-- {
			m := &S.Msgs[i]
			if m.ID != b["id"] {
				continue
			}
			if m.To != u.ID || S.Users[m.From] == nil {
				break
			}
			for _, o := range x().URep {
				if o.By == u.ID && o.Kind == "message" && o.Post == m.ID {
					js(w, ok)
					return
				}
			}
			txt := trunc(m.Text, 100)
			if txt == "" {
				txt = "[photo, video or voice note]"
			}
			x().URep = append(x().URep, &URep{ID: uid(), Kind: "message", Target: m.From, Post: m.ID, By: u.ID, Reason: why, Text: txt, TS: now()})
			save()
			js(w, ok)
			return
		}
		fail(w, 400, "You cannot report this message")
	})
}

// =====================================================================
// ---------- Batch 2: multiplayer games, daily word, shop, invites, interests ----------
// =====================================================================

type Cos struct {
	Own              []string
	Frame, Name, Bub string
	Badge            string
	GameSkin         string
}
type Game struct {
	Tour                              string // set when the game belongs to a cup
	Aux, Qi, A1, A2, Lq, La1, La2, Mv int    // checkers chain, trivia state, move counter
	QTS                               int64
	F1, F2, Sh1, Sh2, Bx, Qs          []int // battleship fleets and shots, dots-and-boxes owners, trivia questions
	ID, Kind, A, B, Turn, Status, Win string
	Board                             []int
	P1, P2, L1, L2                    string // rock-paper-scissors picks and the last revealed round
	S1, S2, Rd, LW                    int
	TS, Upd                           int64
	Paid                              bool
}
type WS struct {
	Day  string
	G    []string
	Done bool
	Won  bool
}
type Ext6 struct {
	Cos   map[string]*Cos
	Games map[string]*Game
	Word  map[string]*WS
	Code  map[string]string // user -> invite code
	CodeU map[string]string // invite code -> user
	RefBy map[string]string // invited user -> inviter
	RefN  map[string]int
	Int   map[string][]string
}

func x6() *Ext6 {
	e := &S.X6
	if e.Cos == nil {
		e.Cos = map[string]*Cos{}
	}
	if e.Games == nil {
		e.Games = map[string]*Game{}
	}
	if e.Word == nil {
		e.Word = map[string]*WS{}
	}
	if e.Code == nil {
		e.Code = map[string]string{}
	}
	if e.CodeU == nil {
		e.CodeU = map[string]string{}
	}
	if e.RefBy == nil {
		e.RefBy = map[string]string{}
	}
	if e.RefN == nil {
		e.RefN = map[string]int{}
	}
	if e.Int == nil {
		e.Int = map[string][]string{}
	}
	return e
}

// ---------- games ----------
func gameKind(k string) bool {
	return k == "ttt" || k == "c4" || k == "rps" || k == "chk" || k == "bs" || k == "dab" || k == "tri"
}

func newGame(kind, a, b string) *Game {
	g := &Game{ID: uid(), Kind: kind, A: a, B: b, Turn: a, Status: "active", TS: now(), Upd: now()}
	switch kind {
	case "ttt":
		g.Board = make([]int, 9)
	case "c4":
		g.Board = make([]int, 42)
	case "rps":
		g.Turn = ""
	case "chk":
		g.Board = make([]int, 64)
		for i := range g.Board {
			if r, c := i/8, i%8; (r+c)%2 == 1 {
				if r < 3 {
					g.Board[i] = 2
				} else if r > 4 {
					g.Board[i] = 1
				}
			}
		}
	case "bs":
		g.F1, g.F2 = placeFleet(), placeFleet()
		g.Sh1, g.Sh2 = make([]int, 100), make([]int, 100)
	case "dab":
		g.Board, g.Bx = make([]int, 40), make([]int, 16)
	case "tri":
		g.Turn = ""
		triNew(g)
	}
	x6().Games[g.ID] = g
	return g
}

func activeGames(id string) int {
	n := 0
	for _, g := range x6().Games {
		if g.Status == "active" && (g.A == id || g.B == id) {
			n++
		}
	}
	return n
}

func gameView(g *Game, me string) map[string]any {
	p := 1
	if me == g.B {
		p = 2
	}
	my, opp := g.P1, g.P2
	if p == 2 {
		my, opp = g.P2, g.P1
	}
	v := map[string]any{"ID": g.ID, "Kind": g.Kind, "Board": g.Board, "Turn": g.Turn, "Status": g.Status, "Win": g.Win, "Me": p,
		"A": uv(g.A), "B": uv(g.B), "S1": g.S1, "S2": g.S2, "Rd": g.Rd, "L1": g.L1, "L2": g.L2, "LW": g.LW, "My": my, "OppPicked": opp != ""}
	return gameViewX(v, g, me, p)
}

func lineWin(b []int, p int) bool {
	ls := [][3]int{{0, 1, 2}, {3, 4, 5}, {6, 7, 8}, {0, 3, 6}, {1, 4, 7}, {2, 5, 8}, {0, 4, 8}, {2, 4, 6}}
	for _, l := range ls {
		if b[l[0]] == p && b[l[1]] == p && b[l[2]] == p {
			return true
		}
	}
	return false
}

func c4Win(b []int, r, c, p int) bool {
	dirs := [][2]int{{0, 1}, {1, 0}, {1, 1}, {1, -1}}
	for _, d := range dirs {
		n := 1
		for s := -1; s <= 1; s += 2 {
			rr, cc := r+d[0]*s, c+d[1]*s
			for rr >= 0 && rr < 6 && cc >= 0 && cc < 7 && b[rr*7+cc] == p {
				n++
				rr += d[0] * s
				cc += d[1] * s
			}
		}
		if n >= 4 {
			return true
		}
	}
	return false
}

// 0 = tie, 1 = first picker wins, 2 = second wins
func rpsWinner(a, b string) int {
	if a == b {
		return 0
	}
	if (a == "r" && b == "s") || (a == "s" && b == "p") || (a == "p" && b == "r") {
		return 1
	}
	return 2
}

// payGame gives the rewards once, when a game ends (call with mu held)
func payGame(g *Game) {
	if g.Paid {
		return
	}
	g.Paid = true
	defer tourAdvance(g)
	enough := false
	if g.Kind == "rps" {
		enough = g.S1+g.S2 >= 2
	} else if g.Kind == "tri" {
		enough = true
	} else if g.Kind == "chk" || g.Kind == "bs" || g.Kind == "dab" {
		enough = g.Mv >= 6
	} else {
		n := 0
		for _, v := range g.Board {
			if v != 0 {
				n++
			}
		}
		enough = n >= 5
	}
	if !enough {
		return
	}
	switch g.Status {
	case "won":
		lo := g.A
		if g.Win == g.A {
			lo = g.B
		}
		gw := gpf(g.Win)
		if gw.Cnt["gwin"] < 5 { // daily cap, stops win-trading
			gw.Cnt["gwin"]++
			gw.XP += 25
			gw.Coins += 10
			ledger(g.Win, 10, "game", "Won a multiplayer game")
		}
		gw.Cnt["t_gwin"]++
		badge(gw, "gamer")
		gpf(lo).XP += 3
		checkBadges(gw)
	case "draw":
		gpf(g.A).XP += 5
		gpf(g.B).XP += 5
	}
}

type qEnt struct {
	user string
	ts   int64
}

var (
	gQueue = map[string][]qEnt{}
	gMatch = map[string]string{} // waiting user -> game id they were matched into
)

func qDrop(id string) {
	for k, l := range gQueue {
		n := l[:0:0]
		for _, e := range l {
			if e.user != id && now()-e.ts < 75 {
				n = append(n, e)
			}
		}
		gQueue[k] = n
	}
}

// ---------- daily word ----------
var wordList = strings.Fields(`about above actor adult after again agree ahead alarm album alert alive allow alone along angel anger angle angry apart apple apply arena argue arise armed aside asset audio avoid awake award aware badly baker basic beach began begin being below bench berry birth black blame blank blind block blood board boost brain brand brave bread break brick brief bring broad brown build burst buyer cabin candy carry catch cause chain chair chalk charm chart chase cheap check chest chief child chill civil claim class clean clear clerk click climb clock close cloud coach coast color count court cover craft crash crazy cream crime cross crowd crown cycle daily dance dealt death debut delay depth doubt dozen draft drama dream dress drink drive eager early earth eight elite empty enemy enjoy enter entry equal error event every exact exist extra faith false fancy fault field fifth fight final first flame flash fleet floor focus force frame fresh front fruit funny giant given glass globe glory grace grade grain grand grant grass great green greet group grown guard guess guest guide habit happy harsh heart heavy hello honey honor horse hotel house human humor ideal image index inner input issue joint judge juice knife known label large laser later laugh layer learn lemon level light limit lunch magic major maker march match maybe mayor media metal model money month moral motor mouse mouth movie music naive nerve never newly night noble noise north novel nurse ocean offer often olive onion order other ought outer owner paint panel paper party peace phase phone photo piano pilot pitch place plain plane plant plate point power press price pride prime print prize proof proud queen quick quiet radio raise range rapid ratio reach ready realm relax reply right river robot rough round route royal rural salad scale scene scope score sense serve seven shade shake shape share sharp sheep sheet shelf shell shift shine shirt shock shoot short shown sight skill sleep slice slide small smart smile smoke solid solve sorry sound south space spare speak speed spend spice split sport staff stage stair stamp stand start state steam steel stick still stock stone store storm story strip study style sugar suite sunny super sweet swing table taste teach thank their theme there thick thing think third those three throw tiger title today token total touch tough tower trace track trade trail train treat trend trial tribe trick truck truly trust truth twice uncle under union unity until upper urban usage usual valid value video visit vital voice waste watch water wheel where which while white whole whose woman world worry worth would write wrong yield young youth`)

var wordRe = regexp.MustCompile(`^[a-z]{5}$`)

func wordOf(day string) string {
	h := sha256.Sum256([]byte(day + env("WORD_SALT")))
	n := int(h[0])<<24 | int(h[1])<<16 | int(h[2])<<8 | int(h[3])
	if n < 0 {
		n = -n
	}
	return wordList[n%len(wordList)]
}

// feedback: 2 = right spot, 1 = in the word, 0 = not in the word
func wordFB(guess, ans string) string {
	res := []byte("00000")
	left := map[byte]int{}
	for i := 0; i < 5; i++ {
		if guess[i] == ans[i] {
			res[i] = '2'
		} else {
			left[ans[i]]++
		}
	}
	for i := 0; i < 5; i++ {
		if res[i] == '2' {
			continue
		}
		if left[guess[i]] > 0 {
			res[i] = '1'
			left[guess[i]]--
		}
	}
	return string(res)
}

func wordState(id string) *WS {
	e := x6()
	ws := e.Word[id]
	if ws == nil || ws.Day != today() {
		ws = &WS{Day: today()}
		e.Word[id] = ws
	}
	return ws
}

func wordView(ws *WS) map[string]any {
	ans := wordOf(ws.Day)
	gs := []map[string]string{}
	for _, g := range ws.G {
		gs = append(gs, map[string]string{"W": g, "F": wordFB(g, ans)})
	}
	out := map[string]any{"Day": ws.Day, "G": gs, "Done": ws.Done, "Won": ws.Won, "Max": 6}
	if ws.Done && !ws.Won {
		out["Answer"] = ans
	}
	return out
}

// ---------- shop ----------
type ShopItem struct {
	ID, Type, Name string
	Price, Lvl     int
}

var shopItems = []ShopItem{
	{"fr_gold", "frame", "Gold ring", 100, 1},
	{"fr_neon", "frame", "Neon ring", 150, 2},
	{"fr_rainbow", "frame", "Rainbow ring", 300, 4},
	{"fr_fire", "frame", "Fire ring", 500, 6},
	{"nc_blue", "name", "Blue name", 80, 1},
	{"nc_pink", "name", "Pink name", 80, 1},
	{"nc_green", "name", "Green name", 80, 1},
	{"nc_shine", "name", "Shiny name", 400, 5},
	{"bb_ocean", "bubble", "Ocean bubbles", 120, 2},
	{"bb_sunset", "bubble", "Sunset bubbles", 120, 2},
	{"bb_forest", "bubble", "Forest bubbles", 120, 3},
	{"bb_night", "bubble", "Midnight bubbles", 200, 4},
	{"bd_vip", "badge", "VIP badge", 300, 1},
	{"bd_star", "badge", "Star badge", 400, 2},
	{"bd_flame", "badge", "Flame badge", 600, 3},
	{"bd_crown", "badge", "Crown badge", 900, 4},
	{"bd_diamond", "badge", "Diamond badge", 1500, 5},
	{"bd_royal", "badge", "Royal badge", 2000, 6},
	{"bd_legend", "badge", "Legend badge", 3500, 8},
	{"bd_elite", "badge", "Elite badge", 5000, 10},
	{"car_silver", "game", "Street Racer · Silver paint", 180, 2},
	{"car_neon", "game", "Street Racer · Neon paint", 320, 4},
	{"parkour_trail", "game", "Sky Parkour · Light trail", 220, 3},
	{"island_explorer", "game", "Lost Island · Explorer outfit", 260, 3},
	{"runner_pulse", "game", "Neon Runner · Pulse trail", 240, 3},
	{"car_gold", "game", "Street Racer · Gold paint", 420, 5},
	{"car_crimson", "game", "Street Racer · Crimson paint", 360, 4},
}

func shopItem(id string) *ShopItem {
	for i := range shopItems {
		if shopItems[i].ID == id {
			return &shopItems[i]
		}
	}
	return nil
}
func setEq(c *Cos, it *ShopItem) {
	switch it.Type {
	case "frame":
		c.Frame = it.ID
	case "name":
		c.Name = it.ID
	case "bubble":
		c.Bub = it.ID
	case "badge":
		c.Badge = it.ID
	case "game":
		c.GameSkin = it.ID
	}
}

// ---------- invites and interests ----------
const codeAlpha = "abcdefghjkmnpqrstuvwxyz23456789"

func refCode(id string) string {
	e := x6()
	if c := e.Code[id]; c != "" {
		return c
	}
	for t := 0; t < 20; t++ {
		b := make([]byte, 6)
		rand.Read(b)
		for i := range b {
			b[i] = codeAlpha[int(b[i])%len(codeAlpha)]
		}
		c := string(b)
		if _, k := e.CodeU[c]; !k {
			e.Code[id] = c
			e.CodeU[c] = id
			return c
		}
	}
	return ""
}

var interestList = []string{"music", "sports", "comedy", "gaming", "food", "travel", "fashion", "tech", "art", "study"}
var interestWords = map[string][]string{
	"music": {"music", "song", "album", "concert", "afrobeats", "lyrics"}, "sports": {"football", "soccer", "basketball", "sport", "sports", "goal", "match"},
	"comedy": {"funny", "comedy", "meme", "memes", "lol", "joke"}, "gaming": {"game", "games", "gaming", "gamer", "ps5", "xbox", "fifa"},
	"food": {"food", "cook", "cooking", "recipe", "jollof", "restaurant"}, "travel": {"travel", "trip", "vacation", "flight", "beach"},
	"fashion": {"fashion", "style", "outfit", "ootd"}, "tech": {"tech", "code", "coding", "ai", "app", "phone"},
	"art": {"art", "draw", "drawing", "design", "photo", "paint"}, "study": {"study", "school", "exam", "learn", "class"},
}

func interestBoost(uid string, p *Post) float64 {
	mine := S.X6.Int[uid]
	if len(mine) == 0 || p.Text == "" {
		return 1
	}
	toks := map[string]bool{}
	for _, t := range wordTok.FindAllString(strings.ToLower(p.Text), -1) {
		toks[t] = true
	}
	n := 0
	for _, it := range mine {
		for _, w := range interestWords[it] {
			if toks[w] {
				n++
				break
			}
		}
	}
	if n > 3 {
		n = 3
	}
	return 1 + 0.4*float64(n)
}

// ---------- word index for post search ----------
var (
	wordIx  = map[string][]*Post{}
	wxN     int
	wxLast  string
	wxAt    int64
	wordTok = regexp.MustCompile(`[\p{L}\p{N}_]{3,}`)
)

func wordIdx() {
	n := len(S.Posts)
	last := ""
	if n > 0 {
		last = S.Posts[n-1].ID
	}
	if n == wxN && last == wxLast && now()-wxAt < 60 {
		return
	}
	wordIx = map[string][]*Post{}
	for _, p := range S.Posts {
		if p.Comm != "" || p.Text == "" {
			continue
		}
		seen := map[string]bool{}
		for _, t := range wordTok.FindAllString(strings.ToLower(p.Text), -1) {
			if !seen[t] {
				seen[t] = true
				wordIx[t] = append(wordIx[t], p)
			}
		}
	}
	wxN, wxLast, wxAt = n, last, now()
}

func init() {
	extra10()
}

func extra10() {
	ok := map[string]bool{"ok": true}

	// housekeeping: old games, old word states, stale abuse counters, expired queue entries
	go func() {
		for range time.Tick(10 * time.Minute) {
			mu.Lock()
			e := x6()
			forfeitStale(e)
			for id, g := range e.Games {
				if (g.Status != "active" && now()-g.Upd > 3*86400) || now()-g.Upd > 7*86400 {
					delete(e.Games, id)
				}
			}
			for id, ws := range e.Word {
				y := time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")
				if ws.Day != today() && ws.Day != y {
					delete(e.Word, id)
				}
			}
			for k, l := range modHits {
				if len(l) == 0 || now()-l[len(l)-1] > 3600 {
					delete(modHits, k)
				}
			}
			qDrop("")
			for u, id := range gMatch {
				if g := e.Games[id]; g == nil || now()-g.TS > 300 {
					delete(gMatch, u)
				}
			}
			mu.Unlock()
		}
	}()

	// ----- challenge a friend (also posts a game card in the chat) -----
	api("gnew", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		o := S.Users[b["to"]]
		k := b["kind"]
		if o == nil || o.ID == u.ID || o.Banned || blk(u, o) || !gameKind(k) {
			fail(w, 400, "You cannot challenge this person")
			return
		}
		for _, g := range x6().Games { // one open game of the same kind per pair
			if g.Status == "active" && g.Kind == k && ((g.A == u.ID && g.B == o.ID) || (g.A == o.ID && g.B == u.ID)) {
				js(w, map[string]string{"id": g.ID})
				return
			}
		}
		if activeGames(u.ID) >= 8 {
			fail(w, 400, "You have too many open games. Finish or resign one first")
			return
		}
		g := newGame(k, u.ID, o.ID)
		S.Msgs = append(S.Msgs, Msg{From: u.ID, To: o.ID, Text: "🎮 " + k + " " + g.ID, TS: now(), Exp: dexp(u.ID, o.ID)})
		note(o.ID, u.ID, "msg", "")
		push(o.ID, "game:"+g.ID)
		save()
		js(w, map[string]string{"id": g.ID})
	})
	api("gget", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := x6().Games[r.URL.Query().Get("id")]
		if g == nil || (g.A != u.ID && g.B != u.ID) {
			fail(w, 404, "Game not found")
			return
		}
		if triTick(g) {
			save()
		}
		js(w, gameView(g, u.ID))
	})
	api("gmine", func(u *User, w http.ResponseWriter, r *http.Request) {
		l := []*Game{}
		for _, g := range x6().Games {
			if g.A == u.ID || g.B == u.ID {
				l = append(l, g)
			}
		}
		sort.Slice(l, func(a, b int) bool { return l[a].Upd > l[b].Upd })
		out := []map[string]any{}
		for i := 0; i < len(l) && i < 30; i++ {
			g := l[i]
			opp := g.A
			if opp == u.ID {
				opp = g.B
			}
			mine := false
			if g.Status == "active" {
				if g.Kind == "rps" || g.Kind == "tri" {
					if g.Kind == "tri" {
						if (g.A == u.ID && g.A1 == 0) || (g.B == u.ID && g.A2 == 0) {
							mine = true
						}
					} else if (g.A == u.ID && g.P1 == "") || (g.B == u.ID && g.P2 == "") {
						mine = true
					}
				} else {
					mine = g.Turn == u.ID
				}
			}
			out = append(out, map[string]any{"ID": g.ID, "Kind": g.Kind, "Status": g.Status, "Win": g.Win, "Opp": uv(opp), "Upd": g.Upd, "Mine": mine})
		}
		js(w, out)
	})
	api("gmove", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		g := x6().Games[b["id"]]
		if g == nil || (g.A != u.ID && g.B != u.ID) {
			fail(w, 404, "Game not found")
			return
		}
		if g.Status != "active" {
			fail(w, 400, "This game is over")
			return
		}
		isA := u.ID == g.A
		opp := g.B
		p := 1
		if !isA {
			opp, p = g.A, 2
		}
		if g.Kind == "chk" || g.Kind == "bs" || g.Kind == "dab" || g.Kind == "tri" {
			if msg := newKindMove(g, u.ID, b["m"]); msg != "" {
				fail(w, 400, msg)
				return
			}
			g.Upd = now()
			save()
			push(opp, "game:"+g.ID)
			js(w, gameView(g, u.ID))
			return
		}
		if g.Kind == "rps" {
			m := b["m"]
			if m != "r" && m != "p" && m != "s" {
				fail(w, 400, "Pick rock, paper or scissors")
				return
			}
			if (isA && g.P1 != "") || (!isA && g.P2 != "") {
				fail(w, 400, "You already picked. Wait for your opponent")
				return
			}
			if isA {
				g.P1 = m
			} else {
				g.P2 = m
			}
			if g.P1 != "" && g.P2 != "" {
				g.L1, g.L2 = g.P1, g.P2
				g.LW = rpsWinner(g.P1, g.P2)
				if g.LW == 1 {
					g.S1++
				} else if g.LW == 2 {
					g.S2++
				}
				g.P1, g.P2 = "", ""
				g.Rd++
				if g.S1 >= 2 {
					g.Status, g.Win = "won", g.A
				} else if g.S2 >= 2 {
					g.Status, g.Win = "won", g.B
				}
				if g.Status != "active" {
					payGame(g)
				}
			}
		} else {
			if g.Turn != u.ID {
				fail(w, 400, "It is not your turn")
				return
			}
			m, e := strconv.Atoi(b["m"])
			won := false
			if g.Kind == "ttt" {
				if e != nil || m < 0 || m > 8 || g.Board[m] != 0 {
					fail(w, 400, "That square is taken")
					return
				}
				g.Board[m] = p
				won = lineWin(g.Board, p)
			} else {
				if e != nil || m < 0 || m > 6 {
					fail(w, 400, "Pick a column")
					return
				}
				row := -1
				for rr := 5; rr >= 0; rr-- {
					if g.Board[rr*7+m] == 0 {
						row = rr
						break
					}
				}
				if row < 0 {
					fail(w, 400, "That column is full")
					return
				}
				g.Board[row*7+m] = p
				won = c4Win(g.Board, row, m, p)
			}
			full := true
			for _, v := range g.Board {
				if v == 0 {
					full = false
					break
				}
			}
			if won {
				g.Status, g.Win = "won", u.ID
			} else if full {
				g.Status = "draw"
			} else {
				g.Turn = opp
			}
			if g.Status != "active" {
				payGame(g)
			}
		}
		g.Upd = now()
		save()
		push(opp, "game:"+g.ID)
		js(w, gameView(g, u.ID))
	})
	api("gresign", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := x6().Games[in(r)["id"]]
		if g == nil || (g.A != u.ID && g.B != u.ID) || g.Status != "active" {
			fail(w, 400, "You cannot resign this game")
			return
		}
		opp := g.A
		if opp == u.ID {
			opp = g.B
		}
		g.Status, g.Win, g.Paid, g.Upd = "resigned", opp, true, now()
		tourAdvance(g)
		save()
		push(opp, "game:"+g.ID)
		js(w, gameView(g, u.ID))
	})

	// ----- quick match: play a random person who is waiting -----
	api("gqjoin", func(u *User, w http.ResponseWriter, r *http.Request) {
		k := in(r)["kind"]
		if !gameKind(k) {
			fail(w, 400, "Unknown game")
			return
		}
		if activeGames(u.ID) >= 8 {
			fail(w, 400, "You have too many open games. Finish or resign one first")
			return
		}
		qDrop(u.ID)
		for i, e := range gQueue[k] {
			o := S.Users[e.user]
			if o == nil || o.Banned || blk(u, o) {
				continue
			}
			gQueue[k] = append(gQueue[k][:i:i], gQueue[k][i+1:]...)
			a, bb := e.user, u.ID
			rb := make([]byte, 1)
			rand.Read(rb)
			if rb[0]%2 == 0 {
				a, bb = bb, a
			}
			g := newGame(k, a, bb)
			gMatch[e.user] = g.ID
			push(e.user, "match:"+g.ID)
			save()
			js(w, map[string]any{"id": g.ID})
			return
		}
		gQueue[k] = append(gQueue[k], qEnt{u.ID, now()})
		delete(gMatch, u.ID)
		js(w, map[string]any{"wait": true})
	})
	api("gqpoll", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := gMatch[u.ID]
		if id != "" {
			delete(gMatch, u.ID)
			if g := x6().Games[id]; g != nil {
				js(w, map[string]any{"id": id})
				return
			}
		}
		js(w, map[string]any{"wait": true})
	})
	api("gqcancel", func(u *User, w http.ResponseWriter, r *http.Request) {
		qDrop(u.ID)
		js(w, ok)
	})

	// ----- daily word -----
	api("wget", func(u *User, w http.ResponseWriter, r *http.Request) {
		js(w, wordView(wordState(u.ID)))
	})
	api("wguess", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := strings.ToLower(strings.TrimSpace(in(r)["w"]))
		ws := wordState(u.ID)
		if ws.Done {
			fail(w, 400, "You already finished today's word")
			return
		}
		if !wordRe.MatchString(g) {
			fail(w, 400, "Type a 5-letter word")
			return
		}
		ws.G = append(ws.G, g)
		gg := gpf(u.ID)
		if g == wordOf(ws.Day) {
			ws.Done, ws.Won = true, true
			left := 6 - len(ws.G)
			gg.XP += 20 + left*5
			gg.Coins += 10 + left*5
			ledger(u.ID, 10+left*5, "word", "Solved the Daily Word")
			gg.Cnt["t_word"]++
			badge(gg, "wordsmith")
			award(u.ID, "play")
		} else if len(ws.G) >= 6 {
			ws.Done = true
			gg.XP += 3
		}
		save()
		js(w, wordView(ws))
	})

	// ----- shop -----
	api("shop", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := gpf(u.ID)
		own, eq := map[string]bool{}, map[string]bool{}
		if c := x6().Cos[u.ID]; c != nil {
			for _, id := range c.Own {
				own[id] = true
			}
			eq[c.Frame], eq[c.Name], eq[c.Bub], eq[c.Badge], eq[c.GameSkin] = true, true, true, true, true
		}
		items := []map[string]any{}
		for _, it := range shopItems {
			items = append(items, map[string]any{"ID": it.ID, "Type": it.Type, "Name": it.Name, "Price": it.Price, "Lvl": it.Lvl, "Own": own[it.ID], "Eq": eq[it.ID]})
		}
		js(w, map[string]any{"Items": items, "Coins": g.Coins, "Level": lvl(g.XP), "Inf": u.Admin})
	})
	api("shopbuy", func(u *User, w http.ResponseWriter, r *http.Request) {
		it := shopItem(in(r)["id"])
		if it == nil {
			fail(w, 400, "Unknown item")
			return
		}
		g := gpf(u.ID)
		e := x6()
		c := e.Cos[u.ID]
		if c == nil {
			c = &Cos{}
			e.Cos[u.ID] = c
		}
		if has(c.Own, it.ID) {
			fail(w, 400, "You already own this")
			return
		}
		if !u.Admin && lvl(g.XP) < it.Lvl {
			fail(w, 400, fmt.Sprintf("Reach level %d to unlock this", it.Lvl))
			return
		}
		if !spendCoins(u, g, it.Price) {
			fail(w, 400, "Not enough Ran Coin")
			return
		}
		ledger(u.ID, spentAmt(u, it.Price), "shop", "Bought "+it.Name+adminNote(u))
		c.Own = append(c.Own, it.ID)
		setEq(c, it)
		save()
		js(w, map[string]int{"Coins": g.Coins})
	})
	api("shopeq", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		e := x6()
		c := e.Cos[u.ID]
		if c == nil {
			c = &Cos{}
			e.Cos[u.ID] = c
		}
		if b["id"] == "" {
			switch b["type"] {
			case "frame":
				c.Frame = ""
			case "name":
				c.Name = ""
			case "bubble":
				c.Bub = ""
			case "badge":
				c.Badge = ""
			case "game":
				c.GameSkin = ""
			default:
				fail(w, 400, "Unknown type")
				return
			}
		} else {
			it := shopItem(b["id"])
			if it == nil || !has(c.Own, it.ID) {
				fail(w, 403, "You do not own this")
				return
			}
			setEq(c, it)
		}
		save()
		js(w, ok)
	})
	api("cosme", func(u *User, w http.ResponseWriter, r *http.Request) {
		c := x6().Cos[u.ID]
		if c == nil {
			c = &Cos{}
		}
		js(w, map[string]string{"Frame": c.Frame, "Name": c.Name, "Bub": c.Bub, "Badge": c.Badge, "GameSkin": c.GameSkin})
	})

	// ----- invites -----
	api("refcode", func(u *User, w http.ResponseWriter, r *http.Request) {
		c := refCode(u.ID)
		save()
		js(w, map[string]any{"Code": c, "N": x6().RefN[u.ID]})
	})
	api("refclaim", func(u *User, w http.ResponseWriter, r *http.Request) {
		code := strings.ToLower(strings.TrimSpace(in(r)["code"]))
		e := x6()
		inv := e.CodeU[code]
		iu := S.Users[inv]
		if _, done := e.RefBy[u.ID]; done || inv == "" || inv == u.ID || iu == nil || iu.Banned || blk(u, iu) {
			fail(w, 400, "This invite link cannot be used")
			return
		}
		born, k := x().Born[u.ID]
		if !k || now()-born > 7*86400 {
			fail(w, 400, "Invite links only work for new accounts")
			return
		}
		if e.RefN[inv] >= 50 {
			fail(w, 400, "This invite link has reached its limit")
			return
		}
		e.RefBy[u.ID] = inv
		e.RefN[inv]++
		x14().RefPend[u.ID] = now()
		save()
		js(w, map[string]int{"Coins": 0})
	})

	// ----- interests -----
	api("intget", func(u *User, w http.ResponseWriter, r *http.Request) {
		m := x6().Int[u.ID]
		if m == nil {
			m = []string{}
		}
		js(w, map[string]any{"List": interestList, "Mine": m})
	})
	api("intset", func(u *User, w http.ResponseWriter, r *http.Request) {
		var out []string
		for _, s := range strings.Split(strings.ToLower(in(r)["list"]), ",") {
			s = strings.TrimSpace(s)
			if has(interestList, s) && !has(out, s) && len(out) < 10 {
				out = append(out, s)
			}
		}
		x6().Int[u.ID] = out
		save()
		js(w, ok)
	})
}

// =====================================================================
// ---------- Batch 4: tournaments, party games, safety pack, duets ----------
// =====================================================================

type TM struct {
	ID, A, B, Game, Win string
	Round               int
}
type Tour struct {
	ID, Kind, Status, Champ string
	Players                 []string
	M                       []*TM
	TS                      int64
}
type Appeal struct {
	ID, User, Kind, Ref, Text, Status string
	TS                                int64
}
type Puz struct {
	Ans string
	Exp int64
}
type Ext7 struct {
	Tours map[string]*Tour
	Flag  map[string]bool // posts hidden from feeds after several reports
	Mods  map[string]bool // moderators who are not admins
	Apps  []*Appeal
	Puz   map[string]*Puz
}

func x7() *Ext7 {
	e := &S.X7
	if e.Tours == nil {
		e.Tours = map[string]*Tour{}
	}
	if e.Flag == nil {
		e.Flag = map[string]bool{}
	}
	if e.Mods == nil {
		e.Mods = map[string]bool{}
	}
	if e.Puz == nil {
		e.Puz = map[string]*Puz{}
	}
	return e
}
func isMod(id string) bool { return S.X7.Mods[id] }

// ---------- tournaments: 8 players, 3 rounds, knockout ----------
func tourMatch(t *Tour, round int, a, b string) {
	m := &TM{ID: uid(), Round: round, A: a, B: b}
	g := newGame(t.Kind, a, b)
	g.Tour = t.ID
	m.Game = g.ID
	t.M = append(t.M, m)
	push(a, "game:"+g.ID)
	push(b, "game:"+g.ID)
}

func tourStart(t *Tour) {
	ps := append([]string(nil), t.Players...)
	for i := len(ps) - 1; i > 0; i-- {
		rb := make([]byte, 1)
		rand.Read(rb)
		j := int(rb[0]) % (i + 1)
		ps[i], ps[j] = ps[j], ps[i]
	}
	t.Status = "running"
	for i := 0; i+1 < len(ps); i += 2 {
		tourMatch(t, 1, ps[i], ps[i+1])
	}
}

// tourAdvance is called when a game ends (mu held)
func tourAdvance(g *Game) {
	if g.Tour == "" {
		return
	}
	t := x7().Tours[g.Tour]
	if t == nil || t.Status != "running" {
		return
	}
	var m *TM
	for _, x := range t.M {
		if x.Game == g.ID {
			m = x
		}
	}
	if m == nil || m.Win != "" {
		return
	}
	if g.Status == "draw" { // sudden death: play again right away
		ng := newGame(t.Kind, g.A, g.B)
		ng.Tour = t.ID
		m.Game = ng.ID
		push(g.A, "game:"+ng.ID)
		push(g.B, "game:"+ng.ID)
		return
	}
	if g.Win == "" {
		return
	}
	m.Win = g.Win
	var ws []string
	total := 0
	for _, x := range t.M {
		if x.Round == m.Round {
			total++
			if x.Win != "" {
				ws = append(ws, x.Win)
			}
		}
	}
	if len(ws) < total {
		return
	}
	if total == 1 { // the final is over
		t.Status, t.Champ = "done", m.Win
		ru := m.A
		if m.Win == m.A {
			ru = m.B
		}
		gw := gpf(m.Win)
		gw.Coins += 100
		ledger(m.Win, 100, "cup", "Won a cup")
		gw.XP += 60
		badge(gw, "champion")
		gr := gpf(ru)
		gr.Coins += 40
		ledger(ru, 40, "cup", "Cup runner-up")
		gr.XP += 20
		for _, p := range t.Players {
			push(p, "game:"+g.ID)
		}
		return
	}
	for i := 0; i+1 < len(ws); i += 2 {
		tourMatch(t, m.Round+1, ws[i], ws[i+1])
	}
}

// ---------- party games for circles ----------
var truths = []string{"What is the most embarrassing thing you have done in public?", "Who was your first crush?", "What is a secret talent nobody knows about?", "What is the last lie you told?", "What song do you secretly love?", "What is your biggest fear?", "Which friend here would you trust with your phone?", "What is the worst gift you ever received?"}
var dares = []string{"Send a voice note singing the chorus of any song.", "Change your profile photo to a funny face for one hour.", "Send the 5th photo in your gallery.", "Talk in rhymes for the next 5 messages.", "Post a compliment to everyone in this circle.", "Send a selfie making your silliest face.", "Say something nice about each person here.", "Write a short poem about this circle."}
var wyrs = []string{"Have free food for life OR free flights for life?", "Be able to fly OR be invisible?", "Always be 10 minutes late OR always be 20 minutes early?", "Live without music OR live without movies?", "Know when you will die OR how you will die?", "Have no phone for a month OR no friends for a month?"}
var puzzles = []struct{ E, A string }{{"🦁👑", "lion king"}, {"🕷️👨", "spider man"}, {"❄️👸", "frozen"}, {"🌊🐠🔍", "finding nemo"}, {"🏠⬆️🎈", "up"}, {"🐍🍎", "adam and eve"}, {"⭐🌍⚔️", "star wars"}, {"🍕🐢", "ninja turtles"}, {"🚢🧊💔", "titanic"}, {"🧙‍♂️💍", "lord of the rings"}, {"🎤🇳🇬", "afrobeats"}, {"⚽🏆🌍", "world cup"}, {"🌧️☂️", "umbrella"}, {"🔥🐉", "dragon"}, {"🍯🐝", "honey bee"}}

func puzzleCheck(g *Group, u *User, t string) {
	pz := x7().Puz[g.ID]
	if pz == nil || pz.Exp < now() {
		return
	}
	if strings.EqualFold(strings.TrimSpace(t), pz.Ans) {
		delete(x7().Puz, g.ID)
		gg := gpf(u.ID)
		if gg.Cnt["puz"] < 10 {
			gg.Cnt["puz"]++
			gg.XP += 5
			gg.Coins += 2
			ledger(u.ID, 2, "party", "Won an emoji guess")
		}
		g.Msgs = append(g.Msgs, Msg{From: u.ID, To: g.ID, Text: "✅ Got it! The answer was " + pz.Ans, TS: now()})
	}
}

// ---------- safety ----------
func autoFlag(pid string) {
	p := fp(pid)
	if p == nil || x7().Flag[pid] {
		return
	}
	seen := map[string]bool{}
	for _, rp := range S.Reports {
		if rp.Post == pid {
			seen[rp.By] = true
		}
	}
	if len(seen) < 3 {
		return
	}
	x7().Flag[pid] = true
	x().Sens[pid] = true
	S.Notifs = append(S.Notifs, Notif{p.User, p.User, "flag", pid, now(), false})
	push(p.User, "flag")
}

func purgeX7(id string) {
	e7, e6, e4 := x7(), x6(), x4()
	delete(e7.Mods, id)
	for k, t := range e7.Tours {
		if t.Status == "open" {
			t.Players = del(t.Players, id)
			if len(t.Players) == 0 {
				delete(e7.Tours, k)
			}
		}
	}
	keep := e7.Apps[:0]
	for _, a := range e7.Apps {
		if a.User != id {
			keep = append(keep, a)
		}
	}
	e7.Apps = keep
	for k, g := range e6.Games {
		if g.A == id || g.B == id {
			delete(e6.Games, k)
		}
	}
	delete(e6.Cos, id)
	delete(e6.Word, id)
	delete(e6.Int, id)
	delete(e6.RefBy, id)
	if c := e6.Code[id]; c != "" {
		delete(e6.CodeU, c)
	}
	delete(e6.Code, id)
	delete(e4.G, id)
	for _, m := range e4.Sc {
		delete(m, id)
	}
}

func init() {
	pushEv["yourmove"] = true
	pushEv["flag"] = true
	pushEv["aok"] = true
	pushEv["ano"] = true
	pushEv["duet"] = true
	nGroups["duet"] = "reposts"
	extra11()
}

func extra11() {
	ok := map[string]bool{"ok": true}

	// housekeeping for old tournaments
	go func() {
		for range time.Tick(15 * time.Minute) {
			mu.Lock()
			for id, t := range x7().Tours {
				age := now() - t.TS
				if (t.Status == "done" && age > 7*86400) || (t.Status == "open" && age > 3*86400) || age > 14*86400 {
					delete(x7().Tours, id)
				}
			}
			// a player who does not move for 24 hours forfeits their cup match, so cups always finish
			for _, t := range x7().Tours {
				if t.Status != "running" {
					continue
				}
				for _, m := range append([]*TM(nil), t.M...) {
					g := x6().Games[m.Game]
					if m.Win != "" || g == nil || g.Status != "active" || now()-g.Upd < 86400 {
						continue
					}
					loser := g.A
					if g.Kind == "rps" {
						if g.P1 != "" && g.P2 == "" {
							loser = g.B
						}
					} else if g.Turn == g.B {
						loser = g.B
					}
					winner := g.A
					if loser == g.A {
						winner = g.B
					}
					g.Status, g.Win, g.Paid, g.Upd = "resigned", winner, true, now()
					tourAdvance(g)
				}
			}
			mu.Unlock()
		}
	}()

	// ----- tournaments -----
	api("tlist", func(u *User, w http.ResponseWriter, r *http.Request) {
		open, mine := []map[string]any{}, []map[string]any{}
		ts := []*Tour{}
		for _, t := range x7().Tours {
			ts = append(ts, t)
		}
		sort.Slice(ts, func(a, b int) bool { return ts[a].TS > ts[b].TS })
		for _, t := range ts {
			joined := has(t.Players, u.ID)
			row := map[string]any{"ID": t.ID, "Kind": t.Kind, "Status": t.Status, "N": len(t.Players), "In": joined}
			if joined {
				mine = append(mine, row)
			} else if t.Status == "open" {
				open = append(open, row)
			}
		}
		js(w, map[string]any{"Open": open, "Mine": mine})
	})
	api("tjoin", func(u *User, w http.ResponseWriter, r *http.Request) {
		k := in(r)["kind"]
		if !gameKind(k) {
			fail(w, 400, "Unknown game")
			return
		}
		live := 0
		for _, t := range x7().Tours {
			if has(t.Players, u.ID) && t.Status != "done" {
				live++
				if t.Kind == k {
					fail(w, 400, "You are already in a cup for this game")
					return
				}
			}
		}
		if live >= 3 {
			fail(w, 400, "You can be in up to 3 cups at a time")
			return
		}
		var t *Tour
		for _, c := range x7().Tours {
			if c.Kind == k && c.Status == "open" && len(c.Players) < 8 && (t == nil || c.TS < t.TS) {
				t = c
			}
		}
		if t == nil {
			t = &Tour{ID: uid(), Kind: k, Status: "open", TS: now()}
			x7().Tours[t.ID] = t
		}
		t.Players = append(t.Players, u.ID)
		if len(t.Players) == 8 {
			tourStart(t)
		}
		save()
		js(w, map[string]string{"id": t.ID})
	})
	api("tleave", func(u *User, w http.ResponseWriter, r *http.Request) {
		t := x7().Tours[in(r)["id"]]
		if t == nil || t.Status != "open" || !has(t.Players, u.ID) {
			fail(w, 400, "You cannot leave this cup")
			return
		}
		t.Players = del(t.Players, u.ID)
		if len(t.Players) == 0 {
			delete(x7().Tours, t.ID)
		}
		save()
		js(w, ok)
	})
	api("tget", func(u *User, w http.ResponseWriter, r *http.Request) {
		t := x7().Tours[r.URL.Query().Get("id")]
		if t == nil {
			fail(w, 404, "Cup not found")
			return
		}
		ps := []map[string]any{}
		for _, id := range t.Players {
			ps = append(ps, uv(id))
		}
		rounds := map[int][]map[string]any{}
		for _, m := range t.M {
			st := ""
			if g := x6().Games[m.Game]; g != nil {
				st = g.Status
			}
			rounds[m.Round] = append(rounds[m.Round], map[string]any{"A": uv(m.A), "B": uv(m.B), "Game": m.Game, "Win": m.Win, "St": st, "Mine": m.Win == "" && (m.A == u.ID || m.B == u.ID)})
		}
		out := [][]map[string]any{}
		for i := 1; i <= 3; i++ {
			if l, k := rounds[i]; k {
				out = append(out, l)
			}
		}
		res := map[string]any{"ID": t.ID, "Kind": t.Kind, "Status": t.Status, "Players": ps, "Rounds": out, "In": has(t.Players, u.ID)}
		if t.Champ != "" {
			res["Champ"] = uv(t.Champ)
		}
		js(w, res)
	})

	// ----- party games in circles -----
	api("pgame", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		g := fg(b["g"])
		if g == nil || !has(g.Members, u.ID) || len(g.Members) == 0 {
			fail(w, 403, "Not in this circle")
			return
		}
		pick := func(n int) int {
			rb := make([]byte, 2)
			rand.Read(rb)
			return (int(rb[0])<<8 | int(rb[1])) % n
		}
		who := "someone"
		if o := S.Users[g.Members[pick(len(g.Members))]]; o != nil && o.Username != "" {
			who = "@" + o.Username
		}
		var txt string
		switch b["kind"] {
		case "truth":
			txt = "🎲 Truth for " + who + ": " + truths[pick(len(truths))]
		case "dare":
			txt = "🎲 Dare for " + who + ": " + dares[pick(len(dares))]
		case "wyr":
			txt = "🎲 Would you rather… " + wyrs[pick(len(wyrs))] + " Reply A or B!"
		case "emoji":
			pz := puzzles[pick(len(puzzles))]
			x7().Puz[g.ID] = &Puz{Ans: pz.A, Exp: now() + 600}
			txt = "🧩 Emoji guess: " + pz.E + "  (type your answer, the first correct one wins)"
		default:
			fail(w, 400, "Unknown game")
			return
		}
		g.Msgs = append(g.Msgs, Msg{From: u.ID, To: g.ID, Text: txt, TS: now()})
		for _, m := range g.Members {
			note(m, u.ID, "msg", "")
		}
		save()
		js(w, ok)
	})

	// ----- moderators -----
	api("modme", func(u *User, w http.ResponseWriter, r *http.Request) {
		js(w, map[string]bool{"Mod": u.Admin || isMod(u.ID)})
	})
	api("modrole", func(u *User, w http.ResponseWriter, r *http.Request) {
		o := S.Users[in(r)["id"]]
		if !u.Admin || o == nil || o.Admin {
			fail(w, 403, "Not allowed")
			return
		}
		x7().Mods[o.ID] = !x7().Mods[o.ID]
		alog(u, "toggled moderator on @"+o.Username)
		save()
		js(w, map[string]bool{"Mod": x7().Mods[o.ID]})
	})

	// ----- appeals: works for banned users too, so it is not behind the normal login check -----
	http.HandleFunc("/api/appeal", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		u := S.Users[S.Sess[r.Header.Get("X-Token")]]
		if u == nil {
			fail(w, 401, "Please log in")
			return
		}
		if !ipAllow("ap|"+u.ID, 5) {
			fail(w, 429, "Slow down a little")
			return
		}
		b := in(r)
		txt := strings.TrimSpace(b["text"])
		if rn(txt) < 10 || rn(txt) > 500 {
			fail(w, 400, "Explain in 10 to 500 characters")
			return
		}
		for _, a := range x7().Apps {
			if a.User == u.ID && a.Status == "pending" {
				fail(w, 400, "Your appeal is already under review")
				return
			}
		}
		kind := "other"
		if u.Banned {
			kind = "ban"
		} else if x().Susp[u.ID] > now() {
			kind = "suspension"
		}
		x7().Apps = append(x7().Apps, &Appeal{ID: uid(), User: u.ID, Kind: kind, Ref: trunc(b["ref"], 40), Text: txt, Status: "pending", TS: now()})
		if len(x7().Apps) > 500 {
			x7().Apps = x7().Apps[100:]
		}
		save()
		js(w, map[string]bool{"ok": true})
	})
	api("appeals", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !u.Admin && !isMod(u.ID) {
			fail(w, 403, "Moderators only")
			return
		}
		out := []map[string]any{}
		for _, a := range x7().Apps {
			if a.Status == "pending" && S.Users[a.User] != nil && len(out) < 50 {
				out = append(out, map[string]any{"ID": a.ID, "U": uv(a.User), "Kind": a.Kind, "Text": a.Text, "TS": a.TS})
			}
		}
		js(w, out)
	})
	api("appealact", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		if !u.Admin && !isMod(u.ID) {
			fail(w, 403, "Moderators only")
			return
		}
		for _, a := range x7().Apps {
			if a.ID != b["id"] || a.Status != "pending" {
				continue
			}
			o := S.Users[a.User]
			if o == nil {
				a.Status = "closed"
				break
			}
			if b["v"] == "1" {
				if a.Kind == "ban" && !u.Admin {
					fail(w, 403, "Only an admin can lift a ban")
					return
				}
				o.Banned = false
				delete(x().Susp, o.ID)
				if a.Ref != "" {
					delete(x7().Flag, a.Ref)
				}
				a.Status = "approved"
				S.Notifs = append(S.Notifs, Notif{o.ID, o.ID, "aok", "", now(), false})
				push(o.ID, "aok")
			} else {
				a.Status = "rejected"
				S.Notifs = append(S.Notifs, Notif{o.ID, o.ID, "ano", "", now(), false})
				push(o.ID, "ano")
			}
			alog(u, a.Status+" an appeal from @"+o.Username)
			save()
			js(w, ok)
			return
		}
		fail(w, 404, "Appeal not found")
	})
}

// =====================================================================
// ---------- Batch 5: Checkers, Battleship, Dots and Boxes, Trivia, Ran Coin wallet, gifts, boost ----------
// =====================================================================

// ---------- checkers (English draughts: captures are compulsory, men that reach the far side become kings) ----------
func chkOwner(v int) int {
	if v == 1 || v == 3 {
		return 1
	}
	if v == 2 || v == 4 {
		return 2
	}
	return 0
}

func chkMoves(b []int, p, only int) (caps, simple [][2]int) {
	for i, v := range b {
		if chkOwner(v) != p || (only >= 0 && i != only) {
			continue
		}
		r, c := i/8, i%8
		for _, dr := range []int{-1, 1} {
			if (v == 1 && dr != -1) || (v == 2 && dr != 1) {
				continue
			}
			for _, dc := range []int{-1, 1} {
				r1, c1 := r+dr, c+dc
				if r1 < 0 || r1 > 7 || c1 < 0 || c1 > 7 {
					continue
				}
				t := b[r1*8+c1]
				if t == 0 {
					simple = append(simple, [2]int{i, r1*8 + c1})
				} else if chkOwner(t) != p {
					r2, c2 := r+2*dr, c+2*dc
					if r2 >= 0 && r2 <= 7 && c2 >= 0 && c2 <= 7 && b[r2*8+c2] == 0 {
						caps = append(caps, [2]int{i, r2*8 + c2})
					}
				}
			}
		}
	}
	return
}

func chkLegal(g *Game, p int) [][2]int {
	only := -1
	if g.Aux > 0 {
		only = g.Aux - 1
	}
	c, s := chkMoves(g.Board, p, only)
	if len(c) > 0 || only >= 0 {
		return c
	}
	return s
}

// chkApply plays a move and reports whether the same player must keep jumping
func chkApply(g *Game, p, from, to int) bool {
	b := g.Board
	v := b[from]
	r1, c1, r2, c2 := from/8, from%8, to/8, to%8
	capture := r2-r1 == 2 || r1-r2 == 2
	man := v == 1 || v == 2
	b[from] = 0
	if capture {
		b[((r1+r2)/2)*8+(c1+c2)/2] = 0
	}
	promoted := false
	if v == 1 && r2 == 0 {
		v, promoted = 3, true
	}
	if v == 2 && r2 == 7 {
		v, promoted = 4, true
	}
	b[to] = v
	g.Aux = 0
	if capture || man {
		g.Rd = 0
	} else {
		g.Rd++
	}
	if capture && !promoted {
		if c, _ := chkMoves(b, p, to); len(c) > 0 {
			g.Aux = to + 1
			return true
		}
	}
	return false
}

// ---------- battleship ----------
var shipLens = []int{5, 4, 3, 3, 2}

func placeFleet() []int {
	for {
		f := make([]int, 100)
		all := true
		for id, L := range shipLens {
			placed := false
			for t := 0; t < 200 && !placed; t++ {
				rb := make([]byte, 3)
				rand.Read(rb)
				horiz := rb[0]%2 == 0
				r, c := int(rb[1])%10, int(rb[2])%10
				if (horiz && c+L > 10) || (!horiz && r+L > 10) {
					continue
				}
				free := true
				for k := 0; k < L; k++ {
					rr, cc := r, c
					if horiz {
						cc += k
					} else {
						rr += k
					}
					if f[rr*10+cc] != 0 {
						free = false
						break
					}
				}
				if !free {
					continue
				}
				for k := 0; k < L; k++ {
					rr, cc := r, c
					if horiz {
						cc += k
					} else {
						rr += k
					}
					f[rr*10+cc] = id + 1
				}
				placed = true
			}
			if !placed {
				all = false
				break
			}
		}
		if all {
			return f
		}
	}
}

// lengths of the ships that are completely hit
func sunkShips(fleet, shots []int) []int {
	out := []int{}
	for id := 1; id <= len(shipLens); id++ {
		whole, n := true, 0
		for i, v := range fleet {
			if v == id {
				n++
				if shots[i] != 2 {
					whole = false
				}
			}
		}
		if whole && n > 0 {
			out = append(out, shipLens[id-1])
		}
	}
	return out
}

// ---------- dots and boxes (4 x 4 boxes) ----------
func dabBox(e []int, r, c int) bool {
	return e[r*4+c] != 0 && e[(r+1)*4+c] != 0 && e[20+r*5+c] != 0 && e[20+r*5+c+1] != 0
}

// ---------- trivia battle ----------
type TQ struct {
	T string
	O [4]string
	C int
}

var triBank = []TQ{
	{"What is the capital of Australia?", [4]string{"Sydney", "Melbourne", "Canberra", "Perth"}, 2},
	{"Which planet is known as the Red Planet?", [4]string{"Venus", "Mars", "Jupiter", "Mercury"}, 1},
	{"How many players does one football team have on the pitch?", [4]string{"9", "10", "11", "12"}, 2},
	{"What is the largest ocean on Earth?", [4]string{"Atlantic", "Indian", "Pacific", "Arctic"}, 2},
	{"What is the chemical symbol for gold?", [4]string{"Ag", "Au", "Gd", "Go"}, 1},
	{"Who painted the Mona Lisa?", [4]string{"Michelangelo", "Leonardo da Vinci", "Raphael", "Van Gogh"}, 1},
	{"Which country won the 2018 FIFA World Cup?", [4]string{"Croatia", "Belgium", "France", "Brazil"}, 2},
	{"Which African country has the largest population?", [4]string{"Nigeria", "Ethiopia", "Egypt", "South Africa"}, 0},
	{"How many continents are there?", [4]string{"5", "6", "7", "8"}, 2},
	{"What is the hardest natural substance?", [4]string{"Gold", "Iron", "Diamond", "Quartz"}, 2},
	{"Which gas do plants take in from the air?", [4]string{"Oxygen", "Nitrogen", "Carbon dioxide", "Helium"}, 2},
	{"The Great Wall is in which country?", [4]string{"India", "China", "Japan", "Mongolia"}, 1},
	{"Lagos is a city in which country?", [4]string{"Ghana", "Nigeria", "Kenya", "Senegal"}, 1},
	{"Which instrument has 88 keys?", [4]string{"Guitar", "Violin", "Piano", "Flute"}, 2},
	{"What is the fastest land animal?", [4]string{"Lion", "Cheetah", "Horse", "Leopard"}, 1},
	{"How long is a normal football match without extra time?", [4]string{"80 minutes", "90 minutes", "100 minutes", "120 minutes"}, 1},
	{"Who wrote Romeo and Juliet?", [4]string{"Charles Dickens", "William Shakespeare", "Mark Twain", "Jane Austen"}, 1},
	{"What is the currency of Japan?", [4]string{"Yuan", "Won", "Yen", "Ringgit"}, 2},
	{"Which planet is famous for its rings?", [4]string{"Mars", "Saturn", "Venus", "Mercury"}, 1},
	{"At what temperature does water boil at sea level?", [4]string{"90 °C", "100 °C", "110 °C", "120 °C"}, 1},
	{"What is the largest animal on Earth?", [4]string{"Elephant", "Blue whale", "Giraffe", "Shark"}, 1},
	{"What is the capital of Canada?", [4]string{"Toronto", "Vancouver", "Ottawa", "Montreal"}, 2},
	{"Which language has the most native speakers?", [4]string{"English", "Spanish", "Mandarin Chinese", "Hindi"}, 2},
	{"In which year did humans first land on the Moon?", [4]string{"1959", "1969", "1979", "1989"}, 1},
	{"Which is the longest river in Africa?", [4]string{"Niger", "Congo", "Nile", "Zambezi"}, 2},
	{"How many strings does a standard guitar have?", [4]string{"4", "5", "6", "7"}, 2},
	{"What is H2O more commonly called?", [4]string{"Salt", "Water", "Bleach", "Oxygen"}, 1},
	{"Rio de Janeiro is a city in which country?", [4]string{"Argentina", "Brazil", "Portugal", "Chile"}, 1},
	{"What is the smallest prime number?", [4]string{"0", "1", "2", "3"}, 2},
	{"Which organ pumps blood around the body?", [4]string{"Lungs", "Liver", "Heart", "Kidney"}, 2},
	{"Which mountain is the highest above sea level?", [4]string{"K2", "Mount Everest", "Kilimanjaro", "Denali"}, 1},
	{"Which sport is played at Wimbledon?", [4]string{"Golf", "Tennis", "Cricket", "Rugby"}, 1},
	{"Which company makes the iPhone?", [4]string{"Samsung", "Apple", "Google", "Sony"}, 1},
	{"How many days are in a leap year?", [4]string{"364", "365", "366", "367"}, 2},
	{"In which country is the Eiffel Tower?", [4]string{"Italy", "France", "Spain", "Belgium"}, 1},
	{"Which set contains the primary colours of light?", [4]string{"Red, yellow, blue", "Red, green, blue", "Cyan, magenta, yellow", "Black, white, grey"}, 1},
	{"Which is the smallest continent by land area?", [4]string{"Europe", "Australia (Oceania)", "Antarctica", "South America"}, 1},
	{"Who is known as the King of Pop?", [4]string{"Elvis Presley", "Michael Jackson", "Prince", "Justin Bieber"}, 1},
	{"Which metal is liquid at room temperature?", [4]string{"Iron", "Mercury", "Lead", "Tin"}, 1},
	{"The pyramids of Giza are in which country?", [4]string{"Morocco", "Egypt", "Sudan", "Libya"}, 1},
}

func triNew(g *Game) {
	idx := make([]int, len(triBank))
	for i := range idx {
		idx[i] = i
	}
	for i := len(idx) - 1; i > 0; i-- {
		rb := make([]byte, 2)
		rand.Read(rb)
		j := (int(rb[0])<<8 | int(rb[1])) % (i + 1)
		idx[i], idx[j] = idx[j], idx[i]
	}
	g.Qs, g.Qi, g.QTS, g.A1, g.A2 = idx[:7], 0, now(), 0, 0
}

func triResolve(g *Game) {
	q := triBank[g.Qs[g.Qi]]
	g.Lq, g.La1, g.La2 = g.Qs[g.Qi]+1, g.A1, g.A2
	if g.A1 == q.C+1 {
		g.S1 += 10
	}
	if g.A2 == q.C+1 {
		g.S2 += 10
	}
	g.A1, g.A2 = 0, 0
	g.Qi++
	g.QTS, g.Upd = now(), now()
	if g.Qi >= len(g.Qs) {
		switch {
		case g.S1 > g.S2:
			g.Status, g.Win = "won", g.A
		case g.S2 > g.S1:
			g.Status, g.Win = "won", g.B
		default:
			g.Status = "draw"
		}
		payGame(g)
	}
}

// triTick moves the quiz on when both players answered or 15 seconds passed; returns true if anything changed
func triTick(g *Game) bool {
	if g.Kind != "tri" || g.Status != "active" || g.Qi >= len(g.Qs) {
		return false
	}
	if (g.A1 != 0 && g.A2 != 0) || now()-g.QTS >= 15 {
		triResolve(g)
		return true
	}
	return false
}

// newKindMove plays one move of the four new games. It returns an error message, or "" when the move was accepted.
func newKindMove(g *Game, uid, ms string) string {
	isA := uid == g.A
	p, opp := 1, g.B
	if !isA {
		p, opp = 2, g.A
	}
	if g.Kind != "tri" && g.Turn != uid {
		return "It is not your turn"
	}
	switch g.Kind {
	case "chk":
		pr := strings.Split(ms, "-")
		if len(pr) != 2 {
			return "Pick a piece and a square"
		}
		from, e1 := strconv.Atoi(pr[0])
		to, e2 := strconv.Atoi(pr[1])
		if e1 != nil || e2 != nil {
			return "Invalid move"
		}
		legal := false
		for _, mv := range chkLegal(g, p) {
			if mv[0] == from && mv[1] == to {
				legal = true
			}
		}
		if !legal {
			return "That move is not allowed"
		}
		if !chkApply(g, p, from, to) {
			g.Turn = opp
			if c, s := chkMoves(g.Board, 3-p, -1); len(c)+len(s) == 0 {
				g.Status, g.Win = "won", uid
			} else if g.Rd >= 80 {
				g.Status = "draw"
			}
		}
	case "bs":
		idx, e := strconv.Atoi(ms)
		if e != nil || idx < 0 || idx > 99 {
			return "Pick a square"
		}
		shots, target := g.Sh1, g.F2
		if !isA {
			shots, target = g.Sh2, g.F1
		}
		if shots[idx] != 0 {
			return "You already fired there"
		}
		if target[idx] != 0 {
			shots[idx] = 2
		} else {
			shots[idx] = 1
		}
		hits := 0
		for _, v := range shots {
			if v == 2 {
				hits++
			}
		}
		if hits >= 17 {
			g.Status, g.Win = "won", uid
		} else {
			g.Turn = opp
		}
	case "dab":
		m, e := strconv.Atoi(ms)
		if e != nil || m < 0 || m > 39 || g.Board[m] != 0 {
			return "That line is already drawn"
		}
		g.Board[m] = p
		var cand [][2]int
		if m < 20 {
			hr, hc := m/4, m%4
			if hr > 0 {
				cand = append(cand, [2]int{hr - 1, hc})
			}
			if hr < 4 {
				cand = append(cand, [2]int{hr, hc})
			}
		} else {
			k := m - 20
			vr, vc := k/5, k%5
			if vc > 0 {
				cand = append(cand, [2]int{vr, vc - 1})
			}
			if vc < 4 {
				cand = append(cand, [2]int{vr, vc})
			}
		}
		got := 0
		for _, bx := range cand {
			if g.Bx[bx[0]*4+bx[1]] == 0 && dabBox(g.Board, bx[0], bx[1]) {
				g.Bx[bx[0]*4+bx[1]] = p
				got++
			}
		}
		if p == 1 {
			g.S1 += got
		} else {
			g.S2 += got
		}
		if got == 0 {
			g.Turn = opp
		}
		if g.S1+g.S2 == 16 {
			switch {
			case g.S1 > g.S2:
				g.Status, g.Win = "won", g.A
			case g.S2 > g.S1:
				g.Status, g.Win = "won", g.B
			default:
				g.Status = "draw"
			}
		}
	case "tri":
		triTick(g)
		if g.Status != "active" {
			return "This game is over"
		}
		pr := strings.Split(ms, ":")
		if len(pr) != 2 {
			return "Pick an answer"
		}
		qn, e1 := strconv.Atoi(pr[0])
		o, e2 := strconv.Atoi(pr[1])
		if e1 != nil || e2 != nil || o < 0 || o > 3 {
			return "Pick an answer"
		}
		if qn != g.Qi {
			return "That question has already ended"
		}
		if (isA && g.A1 != 0) || (!isA && g.A2 != 0) {
			return "You already answered"
		}
		if isA {
			g.A1 = o + 1
		} else {
			g.A2 = o + 1
		}
		triTick(g)
	default:
		return "Unknown game"
	}
	g.Mv++
	if g.Status != "active" {
		payGame(g)
	}
	return ""
}

// gameViewX adds what each of the new games needs to show
func gameViewX(v map[string]any, g *Game, me string, p int) map[string]any {
	switch g.Kind {
	case "chk":
		if g.Status == "active" && g.Turn == me {
			v["Moves"] = chkLegal(g, p)
		}
	case "bs":
		mine, myShots, theirShots, theirFleet := g.F1, g.Sh1, g.Sh2, g.F2
		if p == 2 {
			mine, myShots, theirShots, theirFleet = g.F2, g.Sh2, g.Sh1, g.F1
		}
		v["F"], v["SH"], v["OS"] = mine, myShots, theirShots
		v["OppSunk"], v["MySunk"] = sunkShips(theirFleet, myShots), sunkShips(mine, theirShots)
		if g.Status != "active" {
			v["OppF"] = theirFleet
		}
	case "dab":
		v["Bx"] = g.Bx
	case "tri":
		ma, oa := g.A1, g.A2
		if p == 2 {
			ma, oa = g.A2, g.A1
		}
		v["My"], v["OppPicked"] = ma, oa != 0
		v["QT"] = len(g.Qs)
		if g.Status == "active" && g.Qi < len(g.Qs) {
			q := triBank[g.Qs[g.Qi]]
			left := 15 - int(now()-g.QTS)
			if left < 0 {
				left = 0
			}
			v["Q"] = map[string]any{"T": q.T, "O": q.O[:]}
			v["QN"], v["Left"] = g.Qi+1, left
		}
		if g.Lq > 0 {
			lq := triBank[g.Lq-1]
			la, lb := g.La1, g.La2
			if p == 2 {
				la, lb = lb, la
			}
			v["LQ"] = map[string]any{"T": lq.T, "O": lq.O[:], "C": lq.C}
			v["LA"] = []int{la, lb}
		}
	}
	return v
}

// ---------- Ran Coin: history, gifts, profile boost ----------
type Led struct {
	ID, User, Kind, Note string
	D                    int
	TS                   int64
}
type Ext8 struct {
	Led   []*Led
	Boost map[string]int64
	GSent map[string]int
	GGot  map[string]int
	GDay  map[string]int
}

func x8() *Ext8 {
	e := &S.X8
	if e.Boost == nil {
		e.Boost = map[string]int64{}
	}
	if e.GSent == nil {
		e.GSent = map[string]int{}
	}
	if e.GGot == nil {
		e.GGot = map[string]int{}
	}
	if e.GDay == nil {
		e.GDay = map[string]int{}
	}
	return e
}

func ledger(id string, d int, kind, note string) {
	e := x8()
	e.Led = append(e.Led, &Led{uid(), id, kind, note, d, now()})
	if len(e.Led) > 20000 {
		e.Led = e.Led[5000:]
	}
}

type GiftT struct {
	ID, Name, Icon string
	Price          int
}

var giftList = []GiftT{{"rose", "Rose", "🌹", 10}, {"heart", "Heart", "💖", 25}, {"star", "Star", "⭐", 50}, {"crown", "Crown", "👑", 100}, {"rocket", "Rocket", "🚀", 250}, {"diamond", "Diamond", "💎", 500}}
var boostTiers = map[string][2]int{"d1": {100, 86400}, "d3": {250, 3 * 86400}, "d7": {500, 7 * 86400}}

// boosted returns up to 3 promoted people for the "who to follow" lists, rotating every 10 minutes
func boosted(u *User) []map[string]any {
	type be struct{ id, key string }
	l := []be{}
	bucket := strconv.FormatInt(now()/600, 10)
	for id, t := range S.X8.Boost {
		o := S.Users[id]
		if t <= now() || id == u.ID || has(u.Following, id) || o == nil || o.Banned || o.Username == "" || blk(u, o) {
			continue
		}
		h := sha256.Sum256([]byte(id + bucket))
		l = append(l, be{id, hex.EncodeToString(h[:4])})
	}
	sort.Slice(l, func(a, b int) bool { return l[a].key < l[b].key })
	out := []map[string]any{}
	for i := 0; i < len(l) && i < 3; i++ {
		m := uv(l[i].id)
		m["Promoted"] = true
		out = append(out, m)
	}
	return out
}

func purgeX8(id string) {
	e := x8()
	delete(e.Boost, id)
	delete(e.GSent, id)
	delete(e.GGot, id)
	keep := e.Led[:0]
	for _, l := range e.Led {
		if l.User != id {
			keep = append(keep, l)
		}
	}
	e.Led = keep
}

func init() {
	pushEv["gift"] = true
	extra12()
}

func extra12() {
	go func() { // forget old daily gift counters
		for range time.Tick(30 * time.Minute) {
			mu.Lock()
			for k := range x8().GDay {
				if !strings.HasSuffix(k, today()) {
					delete(x8().GDay, k)
				}
			}
			mu.Unlock()
		}
	}()

	api("wallet", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := gpf(u.ID)
		e := x8()
		rows := []map[string]any{}
		for i := len(e.Led) - 1; i >= 0 && len(rows) < 40; i-- {
			if l := e.Led[i]; l.User == u.ID {
				rows = append(rows, map[string]any{"D": l.D, "Kind": l.Kind, "Note": l.Note, "TS": l.TS})
			}
		}
		js(w, map[string]any{"Coins": g.Coins, "Level": lvl(g.XP), "Rows": rows, "Sent": e.GSent[u.ID], "Got": e.GGot[u.ID], "Boost": e.Boost[u.ID], "Inf": u.Admin})
	})
	api("giftlist", func(u *User, w http.ResponseWriter, r *http.Request) {
		js(w, map[string]any{"Gifts": giftList, "Coins": gpf(u.ID).Coins, "Inf": u.Admin})
	})
	api("giftsend", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		o := S.Users[b["to"]]
		var gt *GiftT
		for i := range giftList {
			if giftList[i].ID == b["id"] {
				gt = &giftList[i]
			}
		}
		if gt == nil || o == nil || o.ID == u.ID || o.Banned || blk(u, o) {
			fail(w, 400, "You cannot send this gift")
			return
		}
		e := x8()
		key := u.ID + "|" + today()
		if e.GDay[key] >= 50 {
			fail(w, 400, "You reached today's gift limit")
			return
		}
		g := gpf(u.ID)
		if !spendCoins(u, g, gt.Price) {
			fail(w, 400, "Not enough Ran Coin")
			return
		}
		back := gt.Price / 2 // the receiver gets half in Ran Coin
		gpf(o.ID).Coins += back
		e.GDay[key]++
		e.GSent[u.ID]++
		e.GGot[o.ID]++
		ledger(u.ID, spentAmt(u, gt.Price), "gift", "Sent a "+gt.Name+" to @"+o.Username+adminNote(u))
		ledger(o.ID, back, "gift", "Received a "+gt.Name+" from @"+u.Username)
		S.Msgs = append(S.Msgs, Msg{From: u.ID, To: o.ID, Text: "🎁 Sent you a " + gt.Name + " " + gt.Icon, TS: now(), Exp: dexp(u.ID, o.ID)})
		note(o.ID, u.ID, "gift", "")
		push(o.ID, "msg")
		save()
		js(w, map[string]int{"Coins": g.Coins})
	})
	api("boostbuy", func(u *User, w http.ResponseWriter, r *http.Request) {
		t, k := boostTiers[in(r)["tier"]]
		if !k {
			fail(w, 400, "Unknown boost")
			return
		}
		e := x8()
		if e.Boost[u.ID]-now() > 14*86400 {
			fail(w, 400, "Your profile is already boosted for a long time")
			return
		}
		g := gpf(u.ID)
		if !spendCoins(u, g, t[0]) {
			fail(w, 400, "Not enough Ran Coin")
			return
		}
		start := e.Boost[u.ID]
		if start < now() {
			start = now()
		}
		e.Boost[u.ID] = start + int64(t[1])
		ledger(u.ID, spentAmt(u, t[0]), "boost", "Profile boost"+adminNote(u))
		save()
		js(w, map[string]any{"Coins": g.Coins, "Until": e.Boost[u.ID]})
	})
}

// =====================================================================
// ---------- Batch 6: unlimited Ran Coin for admins, score verification, abandoned games ----------
// =====================================================================

// spendCoins takes a price from a balance. Admins have unlimited Ran Coin and are never charged.
func spendCoins(u *User, g *GP, price int) bool {
	if u.Admin {
		return true
	}
	if g.Coins < price {
		return false
	}
	g.Coins -= price
	return true
}

// spentAmt is the amount to write in the history: negative for a normal user, 0 for an admin
func spentAmt(u *User, price int) int {
	if u.Admin {
		return 0
	}
	return -price
}

func adminNote(u *User) string {
	if u.Admin {
		return " (free for admins)"
	}
	return ""
}

// ---------- solo-game scores must come from a game the server saw start ----------
type gTokE struct {
	user, game string
	ts         int64
}

var gTok = map[string]gTokE{}

// ---------- games nobody finishes ----------
// forfeitStale ends games where nobody has moved for 2 days, so people are never stuck at the open-games limit
func forfeitStale(e *Ext6) {
	for _, g := range e.Games {
		if g.Status != "active" || g.Tour != "" || now()-g.Upd < 2*86400 {
			continue
		}
		loser := g.A
		switch g.Kind {
		case "rps":
			if g.P1 != "" && g.P2 == "" {
				loser = g.B
			}
		case "tri":
			if g.A1 != 0 && g.A2 == 0 {
				loser = g.B
			}
		default:
			if g.Turn == g.B {
				loser = g.B
			}
		}
		winner := g.A
		if loser == g.A {
			winner = g.B
		}
		g.Status, g.Win, g.Paid, g.Upd = "resigned", winner, true, now()
		push(winner, "game:"+g.ID)
	}
}

func init() { extra13() }

func extra13() {
	api("gstart", func(u *User, w http.ResponseWriter, r *http.Request) {
		game := in(r)["game"]
		if game != "snake" && game != "memory" && game != "streetracer" && game != "skyparkour" && game != "lostisland" && game != "neonrunner" && game != "amlinkfps" && game != "granny" {
			fail(w, 400, "Unknown game")
			return
		}
		if len(gTok) > 5000 {
			for k, t := range gTok {
				if now()-t.ts > 3600 {
					delete(gTok, k)
				}
			}
		}
		tok := uid() + uid()
		gTok[tok] = gTokE{u.ID, game, now()}
		js(w, map[string]string{"tok": tok})
	})
}

// =====================================================================
// Amlink live 3D race rooms (HTTP state sync; no external websocket service)
// =====================================================================
type GRoomPlayer struct {
	User     string
	Ready    bool
	Score    int
	Progress int
	Lane     int
	Finished bool
	Updated  int64
	D        string // small per-player game state (e.g. position) shared with the room, max 400 bytes
}
type GRoom struct {
	ID, Code, Game, Host, Status string
	Created, StartAt, Updated    int64
	Players                      map[string]*GRoomPlayer
}
type Ext9 struct{ Rooms map[string]*GRoom }

func x9() *Ext9 {
	e := &S.X9
	if e.Rooms == nil {
		e.Rooms = map[string]*GRoom{}
	}
	return e
}

// Reels engagement and recommendation signals. Persisted with the main state.
type Ext10 struct {
	Views           map[string]int            `json:"views"`
	Seen            map[string]int64          `json:"seen"`            // user|post -> last counted view timestamp
	Signals         map[string]map[string]int `json:"signals"`         // user -> post -> weighted engagement
	CreatorAffinity map[string]map[string]int `json:"creatorAffinity"` // viewer -> creator -> score
	Shares          map[string]int            `json:"shares"`
}

func x10() *Ext10 {
	e := &S.X10
	if e.Views == nil {
		e.Views = map[string]int{}
	}
	if e.Seen == nil {
		e.Seen = map[string]int64{}
	}
	if e.Signals == nil {
		e.Signals = map[string]map[string]int{}
	}
	if e.CreatorAffinity == nil {
		e.CreatorAffinity = map[string]map[string]int{}
	}
	if e.Shares == nil {
		e.Shares = map[string]int{}
	}
	return e
}

func liveGameOK(g string) bool {
	return g == "streetracer" || g == "skyparkour" || g == "lostisland" || g == "neonrunner" || g == "granny"
}
func roomPlayerView(p *GRoomPlayer) map[string]any {
	return map[string]any{"U": uv(p.User), "Ready": p.Ready, "Score": p.Score, "Progress": p.Progress, "Lane": p.Lane, "Finished": p.Finished, "D": p.D}
}
func roomView(g *GRoom) map[string]any {
	ps := []map[string]any{}
	for _, p := range g.Players {
		if S.Users[p.User] != nil {
			ps = append(ps, roomPlayerView(p))
		}
	}
	sort.Slice(ps, func(i, j int) bool { return ps[i]["Score"].(int) > ps[j]["Score"].(int) })
	return map[string]any{"ID": g.ID, "Code": g.Code, "Game": g.Game, "Host": g.Host, "Status": g.Status, "StartAt": g.StartAt, "Players": ps, "MaxPlayers": 4}
}
func roomMember(g *GRoom, uid string) bool { return g != nil && g.Players[uid] != nil }
func init()                                { extra14() }
func extra14() {
	api("roomcreate", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		game := b["game"]
		if !liveGameOK(game) {
			fail(w, 400, "Unknown 3D game")
			return
		}
		for _, old := range x9().Rooms {
			if old.Status != "finished" && roomMember(old, u.ID) && now()-old.Updated < 3600 {
				fail(w, 409, "Leave your current race room first")
				return
			}
		}
		code := ""
		for i := 0; i < 6; i++ {
			code += strings.ToUpper(uid()[:1])
		}
		id := uid()
		g := &GRoom{ID: id, Code: code, Game: game, Host: u.ID, Status: "waiting", Created: now(), Updated: now(), Players: map[string]*GRoomPlayer{u.ID: {User: u.ID, Updated: now()}}}
		x9().Rooms[id] = g
		save()
		js(w, roomView(g))
	})
	api("roomlist", func(u *User, w http.ResponseWriter, r *http.Request) {
		game := r.URL.Query().Get("g")
		out := []map[string]any{}
		for _, g := range x9().Rooms {
			if g.Status == "waiting" && (game == "" || g.Game == game) && len(g.Players) < 4 && now()-g.Updated < 1800 {
				out = append(out, roomView(g))
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i]["ID"].(string) > out[j]["ID"].(string) })
		if len(out) > 20 {
			out = out[:20]
		}
		js(w, out)
	})
	api("roomjoin", func(u *User, w http.ResponseWriter, r *http.Request) {
		code := strings.ToUpper(strings.TrimSpace(in(r)["code"]))
		var g *GRoom
		for _, v := range x9().Rooms {
			if v.Code == code {
				g = v
				break
			}
		}
		if g == nil || g.Status != "waiting" || now()-g.Updated > 1800 {
			fail(w, 404, "Room not found or already started")
			return
		}
		if !roomMember(g, u.ID) && len(g.Players) >= 4 {
			fail(w, 409, "This room is full")
			return
		}
		if !roomMember(g, u.ID) {
			g.Players[u.ID] = &GRoomPlayer{User: u.ID, Updated: now()}
		}
		g.Updated = now()
		save()
		js(w, roomView(g))
	})
	api("roomready", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		g := x9().Rooms[id]
		if !roomMember(g, u.ID) || g.Status != "waiting" {
			fail(w, 404, "Waiting room not found")
			return
		}
		g.Players[u.ID].Ready = true
		g.Players[u.ID].Updated = now()
		g.Updated = now()
		save()
		js(w, roomView(g))
	})
	api("roomstart", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		g := x9().Rooms[id]
		if !roomMember(g, u.ID) || g.Host != u.ID {
			fail(w, 403, "Only the room host can start the race")
			return
		}
		if g.Status != "waiting" || len(g.Players) < 2 {
			fail(w, 400, "At least two players are needed")
			return
		}
		for _, p := range g.Players {
			if !p.Ready {
				fail(w, 400, "Everyone must be ready first")
				return
			}
		}
		g.Status = "countdown"
		g.StartAt = now() + 5
		g.Updated = now()
		save()
		js(w, roomView(g))
	})
	api("roomstate", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		g := x9().Rooms[id]
		if !roomMember(g, u.ID) {
			fail(w, 404, "You are not in this room")
			return
		}
		if g.Status == "countdown" && now() >= g.StartAt {
			g.Status = "racing"
			g.Updated = now()
			save()
		}
		js(w, roomView(g))
	})
	api("roomtick", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		g := x9().Rooms[b["id"]]
		if !roomMember(g, u.ID) || g.Status != "racing" {
			fail(w, 409, "Race is not active")
			return
		}
		p := g.Players[u.ID]
		score, _ := strconv.Atoi(b["score"])
		progress, _ := strconv.Atoi(b["progress"])
		lane, _ := strconv.Atoi(b["lane"])
		if score < p.Score {
			score = p.Score
		}
		if score > 100000 {
			score = 100000
		}
		if progress < p.Progress {
			progress = p.Progress
		}
		if progress > 100 {
			progress = 100
		}
		if lane < -1 {
			lane = -1
		}
		if lane > 1 {
			lane = 1
		}
		p.Score, p.Progress, p.Lane, p.Updated = score, progress, lane, now()
		if d := b["d"]; len(d) <= 400 {
			p.D = strings.ToValidUTF8(d, "")
		}
		if b["finished"] == "true" {
			p.Finished = true
			p.Progress = 100
		}
		all := true
		for _, q := range g.Players {
			if !q.Finished {
				all = false
				break
			}
		}
		if all {
			g.Status = "finished"
		}
		g.Updated = now()
		save()
		js(w, roomView(g))
	})
	api("roomleave", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		g := x9().Rooms[id]
		if !roomMember(g, u.ID) {
			js(w, map[string]bool{"ok": true})
			return
		}
		delete(g.Players, u.ID)
		if len(g.Players) == 0 || g.Host == u.ID {
			g.Status = "finished"
		}
		g.Updated = now()
		save()
		js(w, map[string]bool{"ok": true})
	})
}

// ---------- Amlink Empire: server-authoritative two-player kingdom tactics ----------
type EmpirePoint struct {
	X float64 `json:"x"`
	Z float64 `json:"z"`
}
type EmpireLiveUnit struct {
	ID        string        `json:"id"`
	Owner     string        `json:"owner"`
	Team      int           `json:"team"`
	Type      string        `json:"type"`
	X         float64       `json:"x"`
	Z         float64       `json:"z"`
	HP        int           `json:"hp"`
	Path      []EmpirePoint `json:"path"`
	PathIndex int           `json:"pathIndex"`
	AttackAt  int64         `json:"attackAt"`
}
type EmpireBattle struct {
	ID, Code, Host, Opponent, Status string
	Players                          []string
	Turn                             int
	HP                               map[string]int
	Gold                             map[string]int
	Army                             map[string]map[string]int
	Buildings                        map[string]map[string]int `json:"buildings,omitempty"`
	LiveUnits                        []EmpireLiveUnit          `json:"liveUnits,omitempty"`
	LastTick                         int64                     `json:"lastTick,omitempty"`
	Pending                          map[string]string
	Log                              []string
	Created, Updated                 int64
}
type Ext11 struct {
	Battles    map[string]*EmpireBattle   `json:"empireBattles"`
	Inventory  map[string]map[string]int  `json:"raceInventory"`
	Cars       map[string][]string        `json:"raceCars"`
	StoreOwned map[string]map[string]bool `json:"gameStoreOwned"`
}

func x11() *Ext11 {
	if S.X11.Battles == nil {
		S.X11.Battles = map[string]*EmpireBattle{}
	}
	if S.X11.Inventory == nil {
		S.X11.Inventory = map[string]map[string]int{}
	}
	if S.X11.Cars == nil {
		S.X11.Cars = map[string][]string{}
	}
	if S.X11.StoreOwned == nil {
		S.X11.StoreOwned = map[string]map[string]bool{}
	}
	return &S.X11
}
func empireView(g *EmpireBattle, uid string) map[string]any {
	return map[string]any{"ID": g.ID, "Code": g.Code, "Host": g.Host, "Opponent": g.Opponent, "Status": g.Status, "Players": len(g.Players), "Turn": g.Turn, "HP": g.HP, "Gold": g.Gold, "Army": g.Army, "Buildings": g.Buildings, "LiveUnits": g.LiveUnits, "Pending": g.Pending, "Log": g.Log, "Me": uid, "Updated": g.Updated}
}
func empireMember(g *EmpireBattle, uid string) bool {
	return g != nil && (g.Host == uid || g.Opponent == uid)
}
func empireResolve(g *EmpireBattle) {
	a, b := g.Host, g.Opponent
	if g.Pending[a] == "" || g.Pending[b] == "" {
		return
	}
	power := func(uid string, tactic string) int {
		ar := g.Army[uid]
		p := ar["spearmen"]*2 + ar["swordsmen"]*3 + ar["archers"]*2 + ar["knights"]*5 + ar["guards"]*3
		switch tactic {
		case "defend":
			p = p*3/4 + ar["guards"]*2
		case "flank":
			p = p + ar["knights"]*2 - ar["guards"]
		default:
			p = p + ar["swordsmen"]
		}
		if p < 1 {
			p = 1
		}
		return p
	}
	pa, pb := power(a, g.Pending[a]), power(b, g.Pending[b])
	damage := func(att, def int) int {
		d := att/4 + 1
		if d > 22 {
			d = 22
		}
		if def > att {
			d = 1
		}
		return d
	}
	da, db := damage(pb, pa), damage(pa, pb)
	if g.Pending[a] == "defend" {
		da = (da + 1) / 2
	}
	if g.Pending[b] == "defend" {
		db = (db + 1) / 2
	}
	// Defensive structures reduce incoming damage; gold mines increase round income.
	if g.Buildings != nil {
		defence := func(uid string) int { b := g.Buildings[uid]; return b["cannon"]*2 + b["archer_tower"]*2 + b["wall"] }
		da = max(1, da-defence(a))
		db = max(1, db-defence(b))
		g.Gold[a] += 4 + g.Buildings[a]["gold_mine"]*2
		g.Gold[b] += 4 + g.Buildings[b]["gold_mine"]*2
	} else {
		g.Gold[a] += 5
		g.Gold[b] += 5
	}
	g.HP[a] -= da
	g.HP[b] -= db
	g.Log = append(g.Log, fmt.Sprintf("Turn %d: both kingdoms clashed. %s lost %d health; %s lost %d health.", g.Turn, a, da, b, db))
	g.Pending[a], g.Pending[b] = "", ""
	g.Turn++
	if g.HP[a] <= 0 || g.HP[b] <= 0 {
		g.Status = "finished"
		if g.HP[a] > g.HP[b] {
			g.Log = append(g.Log, "The host kingdom wins the battle.")
		} else if g.HP[b] > g.HP[a] {
			g.Log = append(g.Log, "The challenger kingdom wins the battle.")
		} else {
			g.Log = append(g.Log, "The battle ends in a draw.")
		}
	}
	if len(g.Log) > 40 {
		g.Log = g.Log[len(g.Log)-40:]
	}
}

// Empire uses server-authoritative movement. A small grid A* routes troops around
// the rival's perimeter wall and through its gate; clients only render server state.
func empirePath(team int, lane int) []EmpirePoint {
	const cell = 1.0
	startX, goalX := -10, 14
	if team == 1 {
		startX, goalX = 10, -14
	}
	startZ := float64(lane) * 3
	sx, sz := int(math.Round(float64(startX)/cell)), int(math.Round(startZ/cell))
	gx, gz := int(math.Round(float64(goalX)/cell)), 0
	key := func(x, z int) string { return fmt.Sprintf("%d,%d", x, z) }
	blocked := func(x, z int) bool {
		// Opponent's two side walls; the central gate remains open.
		wallX := 12
		if team == 1 {
			wallX = -12
		}
		if x == wallX && z >= -7 && z <= 7 && (z < -1 || z > 1) {
			return true
		}
		// Decorative building footprints around both keeps.
		for _, cx := range []int{-17, 17} {
			if x >= cx-2 && x <= cx+2 && z >= -2 && z <= 2 {
				return true
			}
		}
		return false
	}
	type node struct {
		x, z int
		f, g int
	}
	open := []node{{sx, sz, absInt(gx-sx) + absInt(gz-sz), 0}}
	came := map[string]string{}
	cost := map[string]int{key(sx, sz): 0}
	closed := map[string]bool{}
	dirs := [][2]int{{1, 0}, {-1, 0}, {0, 1}, {0, -1}}
	for len(open) > 0 {
		best := 0
		for i := 1; i < len(open); i++ {
			if open[i].f < open[best].f {
				best = i
			}
		}
		cur := open[best]
		open = append(open[:best], open[best+1:]...)
		ck := key(cur.x, cur.z)
		if closed[ck] {
			continue
		}
		closed[ck] = true
		if cur.x == gx && cur.z == gz {
			rev := []EmpirePoint{{X: float64(gx), Z: float64(gz)}}
			k := ck
			for k != key(sx, sz) {
				prev, ok := came[k]
				if !ok {
					break
				}
				var x, z int
				fmt.Sscanf(prev, "%d,%d", &x, &z)
				rev = append(rev, EmpirePoint{X: float64(x), Z: float64(z)})
				k = prev
			}
			for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
				rev[i], rev[j] = rev[j], rev[i]
			}
			return rev
		}
		for _, d := range dirs {
			nx, nz := cur.x+d[0], cur.z+d[1]
			if nx < -22 || nx > 22 || nz < -12 || nz > 12 || blocked(nx, nz) {
				continue
			}
			nk := key(nx, nz)
			ng := cur.g + 1
			if old, ok := cost[nk]; ok && ng >= old {
				continue
			}
			cost[nk] = ng
			came[nk] = ck
			h := absInt(gx-nx) + absInt(gz-nz)
			open = append(open, node{nx, nz, ng + h, ng})
		}
	}
	// Safe fallback through the gate if the grid is unexpectedly blocked.
	return []EmpirePoint{{X: float64(startX), Z: startZ}, {X: float64(func() int {
		if team == 0 {
			return 12
		}
		return -12
	}()), Z: 0}, {X: float64(goalX), Z: 0}}
}
func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}
func empireTick(g *EmpireBattle) bool {
	// Only simulate an active battle with two kingdoms. Without this guard a waiting
	// room reads the missing opponent's HP as 0 and is instantly marked "finished".
	if g.Status != "active" || g.Opponent == "" {
		return false
	}
	nowMS := time.Now().UnixMilli()
	if g.LastTick == 0 {
		g.LastTick = nowMS
		return false
	}
	dt := float64(nowMS-g.LastTick) / 1000
	if dt < .25 {
		return false
	}
	if dt > 1.5 {
		dt = 1.5
	}
	g.LastTick = nowMS
	changed := false
	speed := 2.7 * dt
	for i := range g.LiveUnits {
		u := &g.LiveUnits[i]
		if u.HP <= 0 {
			continue
		}
		// Units engage nearby enemies before continuing toward the opposing keep.
		enemyIdx := -1
		best := 1.15
		for j := range g.LiveUnits {
			v := &g.LiveUnits[j]
			if v.HP <= 0 || v.Team == u.Team {
				continue
			}
			d := math.Hypot(v.X-u.X, v.Z-u.Z)
			if d < best {
				best = d
				enemyIdx = j
			}
		}
		if enemyIdx >= 0 {
			v := &g.LiveUnits[enemyIdx]
			if u.AttackAt <= nowMS {
				v.HP -= 12
				u.AttackAt = nowMS + 900
				changed = true
			}
			continue
		}
		if u.PathIndex < len(u.Path) {
			pt := u.Path[u.PathIndex]
			dx, dz := pt.X-u.X, pt.Z-u.Z
			dist := math.Hypot(dx, dz)
			if dist <= speed || dist < .08 {
				u.X, u.Z = pt.X, pt.Z
				u.PathIndex++
			} else {
				u.X += dx / dist * speed
				u.Z += dz / dist * speed
			}
			changed = true
		} else {
			def := g.Opponent
			if u.Team == 1 {
				def = g.Host
			}
			if g.HP[def] > 0 {
				g.HP[def] -= 5
				u.HP = 0
				g.Log = append(g.Log, fmt.Sprintf("%s troop reached the keep and dealt 5 damage.", u.Type))
				changed = true
			}
		}
	}
	kept := g.LiveUnits[:0]
	for _, u := range g.LiveUnits {
		if u.HP > 0 {
			kept = append(kept, u)
		}
	}
	if len(kept) != len(g.LiveUnits) {
		changed = true
	}
	g.LiveUnits = kept
	if g.HP[g.Host] <= 0 || g.HP[g.Opponent] <= 0 {
		g.Status = "finished"
		if g.HP[g.Host] > g.HP[g.Opponent] {
			g.Log = append(g.Log, "The host kingdom wins the raid.")
		} else if g.HP[g.Opponent] > g.HP[g.Host] {
			g.Log = append(g.Log, "The challenger kingdom wins the raid.")
		}
		changed = true
	}
	if changed {
		g.Updated = now()
		if len(g.Log) > 40 {
			g.Log = g.Log[len(g.Log)-40:]
		}
	}
	return changed
}

func extraEmpire() {
	api("empirecreate", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := uid()
		code := ""
		for i := 0; i < 6; i++ {
			code += strings.ToUpper(uid()[:1])
		}
		g := &EmpireBattle{ID: id, Code: code, Host: u.ID, Status: "waiting", Players: []string{u.ID}, Turn: 1, HP: map[string]int{u.ID: 100}, Gold: map[string]int{u.ID: 25}, Army: map[string]map[string]int{u.ID: {"spearmen": 3, "swordsmen": 2, "archers": 2, "knights": 0, "guards": 1}}, Buildings: map[string]map[string]int{u.ID: {"town_hall": 1, "barracks": 1, "gold_mine": 1, "cannon": 1, "archer_tower": 1, "wall": 1}}, Pending: map[string]string{}, Created: now(), Updated: now()}
		x11().Battles[id] = g
		save()
		js(w, empireView(g, u.ID))
	})
	api("empirelist", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		for _, g := range x11().Battles {
			if g.Status == "waiting" && g.Host != u.ID && now()-g.Updated < 3600 {
				out = append(out, map[string]any{"ID": g.ID, "Code": g.Code, "Players": len(g.Players), "Status": g.Status})
			}
		}
		js(w, out)
	})
	api("empirejoin", func(u *User, w http.ResponseWriter, r *http.Request) {
		code := strings.ToUpper(strings.TrimSpace(in(r)["code"]))
		var g *EmpireBattle
		for _, v := range x11().Battles {
			if v.Code == code {
				g = v
				break
			}
		}
		if g == nil {
			fail(w, 404, "Empire battle code was not found. Check the six characters or create a new battle.")
			return
		}
		// Let the creator reopen their own room code without adding themselves twice.
		if g.Host == u.ID {
			js(w, empireView(g, u.ID))
			return
		}
		if g.Status != "waiting" {
			fail(w, 409, "This Empire battle has already started or finished.")
			return
		}
		g.Opponent = u.ID
		g.Players = append(g.Players, u.ID)
		g.HP[u.ID] = 100
		g.Gold[u.ID] = 25
		g.Army[u.ID] = map[string]int{"spearmen": 3, "swordsmen": 2, "archers": 2, "knights": 0, "guards": 1}
		if g.Buildings == nil {
			g.Buildings = map[string]map[string]int{}
		}
		g.Buildings[u.ID] = map[string]int{"town_hall": 1, "barracks": 1, "gold_mine": 1, "cannon": 1, "archer_tower": 1, "wall": 1}
		g.Status = "active"
		g.Updated = now()
		g.Log = append(g.Log, "A rival kingdom has joined. Prepare your armies!")
		save()
		js(w, empireView(g, u.ID))
	})
	api("empirestate", func(u *User, w http.ResponseWriter, r *http.Request) {
		g := x11().Battles[r.URL.Query().Get("id")]
		if !empireMember(g, u.ID) {
			fail(w, 404, "Empire battle not found")
			return
		}
		if empireTick(g) {
			save()
		}
		js(w, empireView(g, u.ID))
	})
	api("empiredeploy", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		g := x11().Battles[b["id"]]
		if !empireMember(g, u.ID) || g.Status != "active" {
			fail(w, 409, "Empire raid is not active")
			return
		}
		if len(g.LiveUnits) >= 60 {
			fail(w, 400, "Battlefield troop limit reached")
			return
		}
		unit := b["unit"]
		costs := map[string]int{"spearmen": 3, "swordsmen": 4, "archers": 3, "knights": 6, "guards": 5}
		if _, ok := costs[unit]; !ok {
			fail(w, 400, "Unknown troop type")
			return
		}
		if g.Army[u.ID][unit] < 1 {
			fail(w, 400, "Recruit this troop before deploying it")
			return
		}
		lane, _ := strconv.Atoi(b["lane"])
		if lane < -1 || lane > 1 {
			lane = 0
		}
		team := 0
		if u.ID == g.Opponent {
			team = 1
		}
		g.Army[u.ID][unit]--
		startX := -10.0
		if team == 1 {
			startX = 10
		}
		hp := 30
		if unit == "knights" || unit == "guards" {
			hp = 48
		}
		if unit == "archers" {
			hp = 22
		}
		g.LiveUnits = append(g.LiveUnits, EmpireLiveUnit{ID: uid(), Owner: u.ID, Team: team, Type: unit, X: startX, Z: float64(lane) * 3, HP: hp, Path: empirePath(team, lane), AttackAt: time.Now().UnixMilli()})
		g.Log = append(g.Log, fmt.Sprintf("%s deployed a %s troop on lane %d.", map[bool]string{true: "Rival", false: "Your"}[team == 1], unit, lane+2))
		g.Updated = now()
		save()
		js(w, empireView(g, u.ID))
	})
	api("empireact", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		g := x11().Battles[b["id"]]
		if !empireMember(g, u.ID) || g.Status != "active" {
			fail(w, 409, "Empire battle is not active")
			return
		}
		if g.Pending[u.ID] != "" {
			fail(w, 409, "Your action is already submitted; waiting for your rival")
			return
		}
		switch b["action"] {
		case "recruit":
			unit := b["unit"]
			costs := map[string]int{"spearmen": 3, "swordsmen": 4, "archers": 3, "knights": 6, "guards": 5}
			cost, ok := costs[unit]
			if !ok {
				fail(w, 400, "Unknown troop type")
				return
			}
			if g.Gold[u.ID] < cost {
				fail(w, 400, "Not enough kingdom gold")
				return
			}
			g.Gold[u.ID] -= cost
			g.Army[u.ID][unit]++
			g.Log = append(g.Log, "A kingdom recruited "+unit+".")
		case "build":
			name := b["building"]
			costs := map[string]int{"barracks": 12, "gold_mine": 10, "cannon": 14, "archer_tower": 14, "wall": 8, "town_hall": 30}
			cost, ok := costs[name]
			if !ok {
				fail(w, 400, "Unknown building")
				return
			}
			if g.Buildings == nil {
				g.Buildings = map[string]map[string]int{}
			}
			if g.Buildings[u.ID] == nil {
				g.Buildings[u.ID] = map[string]int{"town_hall": 1}
			}
			level := g.Buildings[u.ID][name]
			if level >= 5 {
				fail(w, 400, "This building is already at maximum level")
				return
			}
			if name != "town_hall" && level >= g.Buildings[u.ID]["town_hall"]+1 {
				fail(w, 400, "Upgrade your Town Hall first")
				return
			}
			cost = cost * (level + 1)
			if g.Gold[u.ID] < cost {
				fail(w, 400, "Not enough kingdom gold")
				return
			}
			g.Gold[u.ID] -= cost
			g.Buildings[u.ID][name] = level + 1
			g.Log = append(g.Log, fmt.Sprintf("A kingdom upgraded %s to level %d.", strings.ReplaceAll(name, "_", " "), level+1))
		case "attack":
			t := b["tactic"]
			if t != "balanced" && t != "defend" && t != "flank" {
				fail(w, 400, "Choose a valid battle tactic")
				return
			}
			g.Pending[u.ID] = t
			g.Log = append(g.Log, "A kingdom submitted its battle tactic.")
			empireResolve(g)
		default:
			fail(w, 400, "Unknown Empire action")
			return
		}
		g.Updated = now()
		save()
		js(w, empireView(g, u.ID))
	})
	// Game marketplace endpoints. The browser catalog is display-only; prices and ownership are enforced here.
	api("gamestore", func(u *User, w http.ResponseWriter, r *http.Request) {
		game := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("game")))
		prices := map[string]map[string]int{
			"streetracer": {"starter_gt": 0, "silver_gt": 180, "neon_hyper": 320, "crimson_v12": 520, "phantom_xr": 680, "volt_apex": 760, "aurora_gt": 820, "titan_rs": 880, "eclipse_s": 940, "inferno_x": 1020, "nebula_r": 1100, "monarch_gt": 1180, "raptor_9": 1260, "tempest_v": 1340, "onyx_black": 1420, "solar_flare": 1500, "arctic_wolf": 1580, "scarlet_gt": 1660, "blue_streak": 1740, "copperhead": 1820, "phantom_e": 1900, "zenith_r": 1980, "drift_king": 2060, "obsidian_x": 2140, "sapphire_v": 2220, "rose_gold": 2300, "venom_gt": 2380, "storm_chaser": 2460, "dragon_r": 2540, "apex_one": 2800},
			"lostisland":  {"palm_camp": 120, "explorer_pack": 180, "azure_pickaxe": 220, "reef_boat": 300},
			"neonrunner":  {"cyber_suit": 140, "plasma_trail": 180, "pulse_board": 240, "holo_runner": 320},
			"skyparkour":  {"cloud_glider": 120, "sky_sneakers": 160, "aurora_trail": 200, "wing_cape": 280},
			"empire":      {"royal_banner": 120, "stone_keep_skin": 240, "golden_armour": 300, "dragon_standard": 420},
		}
		list, ok := prices[game]
		if !ok {
			fail(w, 400, "Unknown game store")
			return
		}
		owned := x11().StoreOwned[u.ID]
		if owned == nil {
			owned = map[string]bool{}
			x11().StoreOwned[u.ID] = owned
		}
		if game == "streetracer" {
			for _, id := range x11().Cars[u.ID] {
				owned[id] = true
			}
			if !owned["starter_gt"] {
				owned["starter_gt"] = true
				x11().Cars[u.ID] = append(x11().Cars[u.ID], "starter_gt")
			}
		}
		items := []map[string]any{}
		for id, price := range list {
			items = append(items, map[string]any{"id": id, "price": price})
		}
		sort.Slice(items, func(i, j int) bool { return items[i]["id"].(string) < items[j]["id"].(string) })
		js(w, map[string]any{"Game": game, "Coins": gpf(u.ID).Coins, "Owned": owned, "Items": items})
	})
	api("gamebuy", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		game := strings.ToLower(strings.TrimSpace(b["game"]))
		id := strings.TrimSpace(b["id"])
		prices := map[string]map[string]int{
			"streetracer": {"starter_gt": 0, "silver_gt": 180, "neon_hyper": 320, "crimson_v12": 520, "phantom_xr": 680, "volt_apex": 760, "aurora_gt": 820, "titan_rs": 880, "eclipse_s": 940, "inferno_x": 1020, "nebula_r": 1100, "monarch_gt": 1180, "raptor_9": 1260, "tempest_v": 1340, "onyx_black": 1420, "solar_flare": 1500, "arctic_wolf": 1580, "scarlet_gt": 1660, "blue_streak": 1740, "copperhead": 1820, "phantom_e": 1900, "zenith_r": 1980, "drift_king": 2060, "obsidian_x": 2140, "sapphire_v": 2220, "rose_gold": 2300, "venom_gt": 2380, "storm_chaser": 2460, "dragon_r": 2540, "apex_one": 2800},
			"lostisland":  {"palm_camp": 120, "explorer_pack": 180, "azure_pickaxe": 220, "reef_boat": 300},
			"neonrunner":  {"cyber_suit": 140, "plasma_trail": 180, "pulse_board": 240, "holo_runner": 320},
			"skyparkour":  {"cloud_glider": 120, "sky_sneakers": 160, "aurora_trail": 200, "wing_cape": 280},
			"empire":      {"royal_banner": 120, "stone_keep_skin": 240, "golden_armour": 300, "dragon_standard": 420},
		}
		price, ok := prices[game][id]
		if !ok {
			fail(w, 400, "Unknown store item")
			return
		}
		e := x11()
		if e.StoreOwned[u.ID] == nil {
			e.StoreOwned[u.ID] = map[string]bool{}
		}
		if e.StoreOwned[u.ID][id] {
			fail(w, 409, "You already own this item")
			return
		}
		if price > 0 && !spendCoins(u, gpf(u.ID), price) {
			fail(w, 400, "Not enough Ran Coin")
			return
		}
		e.StoreOwned[u.ID][id] = true
		if game == "streetracer" {
			e.Cars[u.ID] = append(e.Cars[u.ID], id)
		}
		if price > 0 {
			ledger(u.ID, spentAmt(u, price), "game-store", "Unlocked "+id+" in "+game)
		}
		save()
		js(w, map[string]any{"ok": true, "Owned": e.StoreOwned[u.ID], "Coins": gpf(u.ID).Coins})
	})
	// Cars and boosters are bought with earned Ran Coins; no external payment is processed here.
	api("raceuse", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		id := b["id"]
		if id != "nitro_small" && id != "nitro_large" {
			fail(w, 400, "Unknown booster")
			return
		}
		inv := x11().Inventory[u.ID]
		if inv == nil || inv[id] < 1 {
			fail(w, 400, "You do not own this booster")
			return
		}
		inv[id]--
		save()
		js(w, map[string]any{"Inventory": inv})
	})
	api("racegarage", func(u *User, w http.ResponseWriter, r *http.Request) {
		owned := x11().Cars[u.ID]
		if !has(owned, "starter_gt") {
			owned = append(owned, "starter_gt")
			x11().Cars[u.ID] = owned
		}
		js(w, map[string]any{"Cars": owned, "Inventory": x11().Inventory[u.ID], "Coins": gpf(u.ID).Coins})
	})
	api("racebuy", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		id := b["id"]
		prices := map[string]int{"silver_gt": 180, "neon_hyper": 320, "crimson_v12": 520, "nitro_small": 45, "nitro_large": 110}
		price, ok := prices[id]
		if !ok {
			fail(w, 400, "Unknown garage item")
			return
		}
		if id == "nitro_small" || id == "nitro_large" {
			inv := x11().Inventory[u.ID]
			if inv == nil {
				inv = map[string]int{}
				x11().Inventory[u.ID] = inv
			}
			if !spendCoins(u, gpf(u.ID), price) {
				fail(w, 400, "Not enough Ran Coin")
				return
			}
			inv[id]++
			ledger(u.ID, spentAmt(u, price), "race", "Bought race booster")
			save()
			js(w, map[string]any{"Inventory": inv, "Coins": gpf(u.ID).Coins})
			return
		}
		cars := x11().Cars[u.ID]
		if has(cars, id) {
			fail(w, 400, "You already own this car")
			return
		}
		if !spendCoins(u, gpf(u.ID), price) {
			fail(w, 400, "Not enough Ran Coin")
			return
		}
		x11().Cars[u.ID] = append(cars, id)
		ledger(u.ID, spentAmt(u, price), "race", "Bought race car")
		save()
		js(w, map[string]any{"Cars": x11().Cars[u.ID], "Coins": gpf(u.ID).Coins})
	})
}
func init() { extraEmpire() }

// ---------- Lost Island shared persistent world (voice chat intentionally deferred) ----------
type IslandPlayer struct {
	User    string  `json:"user"`
	X       float64 `json:"x"`
	Z       float64 `json:"z"`
	Updated int64   `json:"updated"`
	Online  bool    `json:"online"`
}
type IslandBuild struct {
	ID       string  `json:"id"`
	Owner    string  `json:"owner"`
	Kind     string  `json:"kind"`
	X        float64 `json:"x"`
	Z        float64 `json:"z"`
	Rotation int     `json:"rotation"`
	Name     string  `json:"name"`
	Created  int64   `json:"created"`
}
type IslandWorld struct {
	ID         string                    `json:"id"`
	Code       string                    `json:"code"`
	Name       string                    `json:"name"`
	Owner      string                    `json:"owner"`
	Private    bool                      `json:"private"`
	Players    map[string]*IslandPlayer  `json:"players"`
	Builds     []IslandBuild             `json:"builds"`
	Resources  map[string]map[string]int `json:"resources"`
	Reputation map[string]int            `json:"reputation"`
	Created    int64                     `json:"created"`
	Updated    int64                     `json:"updated"`
}
type Ext12 struct {
	Worlds map[string]*IslandWorld `json:"islandWorlds"`
}

func x12() *Ext12 {
	if S.X12.Worlds == nil {
		S.X12.Worlds = map[string]*IslandWorld{}
	}
	return &S.X12
}
func islandWorldView(w *IslandWorld, me string) map[string]any {
	ps := []map[string]any{}
	for id, p := range w.Players {
		if now()-p.Updated > 35 {
			p.Online = false
		}
		if p.Online && S.Users[id] != nil {
			ps = append(ps, map[string]any{"U": uv(id), "X": p.X, "Z": p.Z, "Owner": id == w.Owner})
		}
	}
	sort.Slice(ps, func(i, j int) bool {
		return ps[i]["U"].(map[string]any)["Username"].(string) < ps[j]["U"].(map[string]any)["Username"].(string)
	})
	res := w.Resources[me]
	if res == nil {
		res = map[string]int{"wood": 30, "stone": 20, "food": 15, "crystal": 0}
		w.Resources[me] = res
	}
	return map[string]any{"ID": w.ID, "Code": w.Code, "Name": w.Name, "Owner": w.Owner, "Private": w.Private, "Players": ps, "Builds": w.Builds, "Resources": res, "Reputation": w.Reputation[me], "MaxPlayers": 30}
}
func islandOnlineCount(w *IslandWorld) int {
	n := 0
	for _, p := range w.Players {
		if p.Online && now()-p.Updated < 35 {
			n++
		}
	}
	return n
}
func islandFind(code string) *IslandWorld {
	for _, w := range x12().Worlds {
		if strings.EqualFold(w.Code, code) || w.ID == code {
			return w
		}
	}
	return nil
}
func init() { extraLostIsland() }
func extraLostIsland() {
	api("islandlist", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		for _, v := range x12().Worlds {
			if !v.Private && now()-v.Updated < 86400 {
				out = append(out, map[string]any{"ID": v.ID, "Code": v.Code, "Name": v.Name, "Players": islandOnlineCount(v), "Owner": uv(v.Owner)})
			}
		}
		sort.Slice(out, func(i, j int) bool { return out[i]["Players"].(int) > out[j]["Players"].(int) })
		if len(out) > 30 {
			out = out[:30]
		}
		js(w, out)
	})
	api("islandcreate", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		name := strings.TrimSpace(b["name"])
		if name == "" {
			name = "" + u.Username + "'s Island"
		}
		if len([]rune(name)) > 32 {
			name = string([]rune(name)[:32])
		}
		priv := b["private"] == "true"
		code := strings.ToUpper(uid()[:6])
		id := uid()
		world := &IslandWorld{ID: id, Code: code, Name: name, Owner: u.ID, Private: priv, Players: map[string]*IslandPlayer{}, Resources: map[string]map[string]int{}, Reputation: map[string]int{}, Created: now(), Updated: now()}
		world.Players[u.ID] = &IslandPlayer{User: u.ID, Updated: now(), Online: true}
		world.Resources[u.ID] = map[string]int{"wood": 50, "stone": 35, "food": 25, "crystal": 0}
		x12().Worlds[id] = world
		save()
		js(w, islandWorldView(world, u.ID))
	})
	api("islandjoin", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		world := islandFind(strings.TrimSpace(b["code"]))
		if world == nil || (world.Private && world.Owner != u.ID && !strings.EqualFold(world.Code, b["code"])) {
			fail(w, 404, "Island not found or private invite code is invalid")
			return
		}
		online := 0
		for _, p := range world.Players {
			if p.Online && now()-p.Updated < 35 {
				online++
			}
		}
		if world.Players[u.ID] == nil && online >= 30 {
			fail(w, 409, "This island is full. Try another island.")
			return
		}
		if world.Players[u.ID] == nil {
			world.Players[u.ID] = &IslandPlayer{User: u.ID, Updated: now(), Online: true}
		}
		if world.Resources[u.ID] == nil {
			world.Resources[u.ID] = map[string]int{"wood": 30, "stone": 20, "food": 15, "crystal": 0}
		}
		world.Players[u.ID].Online = true
		world.Players[u.ID].Updated = now()
		world.Updated = now()
		save()
		js(w, islandWorldView(world, u.ID))
	})
	api("islandstate", func(u *User, w http.ResponseWriter, r *http.Request) {
		world := islandFind(r.URL.Query().Get("id"))
		if world == nil || world.Players[u.ID] == nil {
			fail(w, 404, "Island session not found")
			return
		}
		p := world.Players[u.ID]
		p.Online = true
		p.Updated = now()
		world.Updated = now()
		js(w, islandWorldView(world, u.ID))
	})
	api("islandmove", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		world := islandFind(b["id"])
		if world == nil || world.Players[u.ID] == nil {
			fail(w, 404, "Island session not found")
			return
		}
		x, _ := strconv.ParseFloat(b["x"], 64)
		z, _ := strconv.ParseFloat(b["z"], 64)
		if math.IsNaN(x) || math.IsInf(x, 0) || math.IsNaN(z) || math.IsInf(z, 0) {
			fail(w, 400, "Invalid position")
			return
		}
		if x < -48 {
			x = -48
		}
		if x > 48 {
			x = 48
		}
		if z < -48 {
			z = -48
		}
		if z > 48 {
			z = 48
		}
		p := world.Players[u.ID]
		p.X = x
		p.Z = z
		p.Updated = now()
		p.Online = true
		world.Updated = now()
		js(w, map[string]bool{"ok": true})
	})
	api("islandgather", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		world := islandFind(b["id"])
		if world == nil || world.Players[u.ID] == nil {
			fail(w, 404, "Island session not found")
			return
		}
		kind := b["kind"]
		if kind != "wood" && kind != "stone" && kind != "food" && kind != "crystal" {
			fail(w, 400, "Unknown resource")
			return
		}
		res := world.Resources[u.ID]
		if res == nil {
			res = map[string]int{"wood": 30, "stone": 20, "food": 15, "crystal": 0}
			world.Resources[u.ID] = res
		}
		gain := 5
		if kind == "crystal" {
			gain = 1
		}
		if res[kind] >= 9999 {
			fail(w, 400, "Your storage is full")
			return
		}
		res[kind] += gain
		world.Reputation[u.ID]++
		world.Updated = now()
		save()
		js(w, islandWorldView(world, u.ID))
	})
	api("islandbuild", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		world := islandFind(b["id"])
		if world == nil || world.Players[u.ID] == nil {
			fail(w, 404, "Island session not found")
			return
		}
		kind := b["kind"]
		costs := map[string]map[string]int{"cabin": {"wood": 20, "stone": 5}, "house": {"wood": 35, "stone": 20}, "farm": {"wood": 15, "stone": 5}, "bridge": {"wood": 25, "stone": 10}, "dock": {"wood": 30, "stone": 15}, "village": {"wood": 60, "stone": 45}, "decoration": {"wood": 5, "stone": 2}}
		cost, ok := costs[kind]
		if !ok {
			fail(w, 400, "Unknown building")
			return
		}
		if len(world.Builds) >= 500 {
			fail(w, 409, "This island has reached its building limit")
			return
		}
		res := world.Resources[u.ID]
		for k, n := range cost {
			if res[k] < n {
				fail(w, 400, "Not enough resources: collect more "+k)
				return
			}
		}
		x, _ := strconv.ParseFloat(b["x"], 64)
		z, _ := strconv.ParseFloat(b["z"], 64)
		// Reject NaN/Inf: they would be saved into the world and break JSON for every player.
		if math.IsNaN(x) || math.IsInf(x, 0) || math.IsNaN(z) || math.IsInf(z, 0) {
			fail(w, 400, "Invalid build position")
			return
		}
		if x < -45 {
			x = -45
		}
		if x > 45 {
			x = 45
		}
		if z < -45 {
			z = -45
		}
		if z > 45 {
			z = 45
		}
		for _, v := range world.Builds {
			if math.Hypot(v.X-x, v.Z-z) < 2.8 {
				fail(w, 409, "That spot is too close to another building")
				return
			}
		}
		for k, n := range cost {
			res[k] -= n
		}
		world.Builds = append(world.Builds, IslandBuild{ID: uid(), Owner: u.ID, Kind: kind, X: x, Z: z, Name: cut(kind), Created: now()})
		world.Reputation[u.ID] += 5
		world.Updated = now()
		save()
		js(w, islandWorldView(world, u.ID))
	})
	api("islandleave", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		world := islandFind(b["id"])
		if world != nil {
			if p := world.Players[u.ID]; p != nil {
				p.Online = false
				p.Updated = now()
			}
			world.Updated = now()
			save()
		}
		js(w, map[string]bool{"ok": true})
	})
}

// Allowed chat file types (extension -> content type).
var fileTypes = map[string]string{
	"pdf": "application/pdf", "doc": "application/msword",
	"docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	"xls":  "application/vnd.ms-excel",
	"xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
	"ppt":  "application/vnd.ms-powerpoint",
	"pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
	"txt":  "text/plain", "csv": "text/csv", "rtf": "application/rtf", "zip": "application/zip",
	"odt": "application/vnd.oasis.opendocument.text", "ods": "application/vnd.oasis.opendocument.spreadsheet",
	"odp": "application/vnd.oasis.opendocument.presentation",
}

// fileSigOK checks the real file signature so a script or web page cannot be uploaded as a "document".
func fileSigOK(ext string, b []byte) bool {
	has := func(p string) bool { return bytes.HasPrefix(b, []byte(p)) }
	switch ext {
	case "pdf":
		n := len(b)
		if n > 1024 {
			n = 1024
		}
		return bytes.Contains(b[:n], []byte("%PDF-"))
	case "docx", "xlsx", "pptx", "zip", "odt", "ods", "odp":
		return has("PK\x03\x04")
	case "doc", "xls", "ppt":
		return has("\xD0\xCF\x11\xE0")
	case "rtf":
		return has("{\\rtf")
	case "txt", "csv":
		n := len(b)
		if n > 4096 {
			n = 4096
		}
		if bytes.IndexByte(b[:n], 0) >= 0 {
			return false
		}
		h := strings.ToLower(string(b[:n]))
		for _, bad := range []string{"<script", "<html", "<svg", "<iframe", "<!doctype"} {
			if strings.Contains(h, bad) {
				return false
			}
		}
		return true
	}
	return false
}

// ---------- Ads manager and extended admin panel ----------
type AdvCampaign struct {
	ID, Name, Advertiser, Headline, Text, Media, Kind, URL, CTA, Status, Note string
	Start, End, Created, Updated                                              int64
	Budget, CPM, Spend                                                        float64
	Countries, Hist                                                           []string
	Reason                                                                    string
	Approved                                                                  bool
	AgeMin, AgeMax, FreqCap, Imps, Clicks                                     int
	Reach                                                                     map[string]bool
	Daily                                                                     map[string][2]int
	UD                                                                        map[string]int
}
type Ext13 struct {
	Ads   map[string]*AdvCampaign `json:"adCampaigns"`
	Off   bool                    `json:"adsOff"`
	Every int                     `json:"adsEvery"`
}

func x13() *Ext13 {
	if S.X13.Ads == nil {
		S.X13.Ads = map[string]*AdvCampaign{}
	}
	if S.X13.Every < 3 {
		S.X13.Every = 8
	}
	return &S.X13
}
func advDay(ts int64) string { return time.Unix(ts, 0).UTC().Format("2006-01-02") }
func advLive(a *AdvCampaign, t int64) bool {
	if a.Status != "active" {
		return false
	}
	if a.Start > 0 && t < a.Start {
		return false
	}
	if a.End > 0 && t > a.End {
		return false
	}
	if a.Budget > 0 && a.Spend >= a.Budget {
		return false
	}
	return true
}
func advState(a *AdvCampaign, t int64) string {
	if a.Status == "active" {
		if (a.Budget > 0 && a.Spend >= a.Budget) || (a.End > 0 && t > a.End) {
			return "completed"
		}
		if a.Start > 0 && t < a.Start {
			return "scheduled"
		}
	}
	return a.Status
}
func advAge(dob string) int {
	d, err := time.Parse("2006-01-02", strings.TrimSpace(dob))
	if err != nil {
		return -1
	}
	n := time.Now().UTC()
	y := n.Year() - d.Year()
	if n.YearDay() < d.YearDay() {
		y--
	}
	return y
}
func advTarget(a *AdvCampaign, u *User) bool {
	g := advAge(u.DOB)
	if g >= 0 && g < 18 {
		return false
	}
	if len(a.Countries) > 0 && u.Country != "" && !has(a.Countries, strings.ToUpper(u.Country)) {
		return false
	}
	if g >= 0 {
		if a.AgeMin > 0 && g < a.AgeMin {
			return false
		}
		if a.AgeMax > 0 && g > a.AgeMax {
			return false
		}
	}
	return true
}
func advSeries(a *AdvCampaign, days int) []map[string]any {
	out := []map[string]any{}
	for i := days - 1; i >= 0; i-- {
		d := advDay(now() - int64(i)*86400)
		v := a.Daily[d]
		out = append(out, map[string]any{"D": d, "I": v[0], "C": v[1]})
	}
	return out
}
func advView(a *AdvCampaign) map[string]any {
	ctr := 0.0
	if a.Imps > 0 {
		ctr = float64(a.Clicks) * 100 / float64(a.Imps)
	}
	return map[string]any{"ID": a.ID, "Name": a.Name, "Advertiser": a.Advertiser, "Headline": a.Headline, "Text": a.Text, "Media": a.Media, "Kind": a.Kind, "URL": a.URL, "CTA": a.CTA, "Status": a.Status, "State": advState(a, now()), "Note": a.Note,
		"Start": a.Start, "End": a.End, "Created": a.Created, "Updated": a.Updated, "Budget": a.Budget, "CPM": a.CPM, "Spend": a.Spend, "Countries": a.Countries,
		"AgeMin": a.AgeMin, "AgeMax": a.AgeMax, "FreqCap": a.FreqCap, "Imps": a.Imps, "Clicks": a.Clicks, "CTR": ctr, "Reach": len(a.Reach), "Series": advSeries(a, 14), "Reason": a.Reason, "Hist": a.Hist, "Approved": a.Approved}
}
func advHist(a *AdvCampaign, u *User, ev string) {
	a.Hist = append(a.Hist, time.Now().UTC().Format("2006-01-02 15:04")+" @"+u.Username+": "+ev)
	if len(a.Hist) > 40 {
		a.Hist = a.Hist[len(a.Hist)-40:]
	}
}
func advAdmin(u *User, w http.ResponseWriter) bool {
	if !u.Admin {
		fail(w, 403, "Admins only")
		return false
	}
	return true
}
func advNum(s string, def, lo, hi float64) float64 {
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return def
	}
	if f < lo {
		return lo
	}
	if f > hi {
		return hi
	}
	return f
}
func advClip(s string, n int) string {
	s = strings.TrimSpace(s)
	if rn(s) > n {
		s = string([]rune(s)[:n])
	}
	return s
}
func advDate(s string, endOfDay bool) int64 {
	d, err := time.Parse("2006-01-02", strings.TrimSpace(s))
	if err != nil {
		return 0
	}
	t := d.Unix()
	if endOfDay {
		t += 86399
	}
	return t
}
func advBump(a *AdvCampaign, u *User, imp bool) {
	day := advDay(now())
	if a.Daily == nil {
		a.Daily = map[string][2]int{}
	}
	v := a.Daily[day]
	if imp {
		v[0]++
		a.Imps++
		a.Spend += a.CPM / 1000
		if a.Reach == nil {
			a.Reach = map[string]bool{}
		}
		if len(a.Reach) < 20000 {
			a.Reach[u.ID] = true
		}
	} else {
		v[1]++
		a.Clicks++
	}
	a.Daily[day] = v
	if len(a.Daily) > 400 {
		for k := range a.Daily {
			if k < advDay(now()-370*86400) {
				delete(a.Daily, k)
			}
		}
	}
}
func init() { extraAds() }
func extraAds() {
	// served to every signed-in user: the ads that may be shown now
	api("adfeed", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x13()
		out := []map[string]any{}
		if !e.Off {
			t := now()
			day := advDay(t)
			c := []*AdvCampaign{}
			for _, a := range e.Ads {
				if !advLive(a, t) || !advTarget(a, u) {
					continue
				}
				if a.FreqCap > 0 && a.UD[u.ID+"|"+day] >= a.FreqCap {
					continue
				}
				c = append(c, a)
			}
			sort.Slice(c, func(i, j int) bool {
				if c[i].Imps != c[j].Imps {
					return c[i].Imps < c[j].Imps
				}
				return c[i].ID < c[j].ID
			})
			for _, a := range c {
				if len(out) >= 4 {
					break
				}
				out = append(out, map[string]any{"ID": a.ID, "Advertiser": a.Advertiser, "Headline": a.Headline, "Text": a.Text, "Media": a.Media, "Kind": a.Kind, "CTA": a.CTA, "URL": a.URL})
			}
		}
		js(w, map[string]any{"Every": e.Every, "Ads": out})
	})
	api("adimp", func(u *User, w http.ResponseWriter, r *http.Request) {
		a := x13().Ads[in(r)["id"]]
		if a == nil || x13().Off || !advLive(a, now()) {
			js(w, map[string]bool{"ok": true})
			return
		}
		if a.UD == nil {
			a.UD = map[string]int{}
		}
		day := advDay(now())
		k := u.ID + "|" + day
		if a.UD[k] >= 20 {
			js(w, map[string]bool{"ok": true})
			return
		}
		if len(a.UD) > 5000 {
			for kk := range a.UD {
				if !strings.HasSuffix(kk, "|"+day) {
					delete(a.UD, kk)
				}
			}
		}
		a.UD[k]++
		advBump(a, u, true)
		save()
		js(w, map[string]bool{"ok": true})
	})
	api("adclick", func(u *User, w http.ResponseWriter, r *http.Request) {
		a := x13().Ads[in(r)["id"]]
		if a == nil {
			fail(w, 404, "Ad not found")
			return
		}
		advBump(a, u, false)
		save()
		js(w, map[string]any{"URL": a.URL})
	})
	// ----- admin only -----
	api("adslist", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "ads.view") {
			return
		}
		e := x13()
		l := []*AdvCampaign{}
		for _, a := range e.Ads {
			l = append(l, a)
		}
		sort.Slice(l, func(i, j int) bool { return l[i].Created > l[j].Created })
		out := []map[string]any{}
		for _, a := range l {
			out = append(out, advView(a))
		}
		js(w, map[string]any{"Ads": out, "Off": e.Off, "Every": e.Every})
	})
	api("adsave", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "ads.manage") {
			return
		}
		b := in(r)
		name := advClip(b["name"], 80)
		if name == "" {
			fail(w, 400, "Give the campaign a name")
			return
		}
		link := strings.TrimSpace(b["url"])
		ll := strings.ToLower(link)
		if link != "" && !strings.HasPrefix(ll, "https://") && !strings.HasPrefix(ll, "http://") {
			fail(w, 400, "The link must start with https://")
			return
		}
		if rn(link) > 500 {
			fail(w, 400, "The link is too long")
			return
		}
		media := strings.TrimSpace(b["media"])
		if media != "" && !strings.HasPrefix(media, "/") && !strings.HasPrefix(strings.ToLower(media), "https://") && !strings.HasPrefix(strings.ToLower(media), "http://") {
			fail(w, 400, "Invalid media")
			return
		}
		if rn(media) > 600 {
			fail(w, 400, "Invalid media")
			return
		}
		if strings.TrimSpace(b["headline"]) == "" && strings.TrimSpace(b["text"]) == "" && media == "" {
			fail(w, 400, "Add a headline, some text or an image")
			return
		}
		e := x13()
		var a *AdvCampaign
		if id := b["id"]; id != "" {
			a = e.Ads[id]
			if a == nil {
				fail(w, 404, "Ad not found")
				return
			}
		} else {
			a = &AdvCampaign{ID: uid(), Created: now(), Reach: map[string]bool{}, Daily: map[string][2]int{}, UD: map[string]int{}}
			e.Ads[a.ID] = a
		}
		a.Name = name
		a.Advertiser = advClip(b["advertiser"], 60)
		if a.Advertiser == "" {
			a.Advertiser = "Amlink"
		}
		a.Headline = advClip(b["headline"], 90)
		a.Text = advClip(b["text"], 500)
		a.Media = media
		a.Kind = "image"
		if b["kind"] == "video" {
			a.Kind = "video"
		}
		a.URL = link
		a.CTA = advClip(b["cta"], 24)
		if a.CTA == "" {
			a.CTA = "Learn more"
		}
		a.Note = advClip(b["note"], 300)
		st := b["status"]
		if st != "active" && st != "paused" && st != "draft" {
			st = "draft"
		}
		rev := ccCan(u, "ads.review")
		if st == "active" && !rev {
			st = "pending"
		}
		if a.Status == "active" && !rev && st != "pending" {
			a.Approved = false
		}
		if st == "active" && rev {
			a.Approved = true
			a.Reason = ""
		}
		if !rev {
			a.Approved = false
		}
		a.Status = st
		advHist(a, u, "saved as "+st)
		a.Start = advDate(b["start"], false)
		a.End = advDate(b["end"], true)
		if b["end"] == "" || a.End == 0 {
			a.End = 0
		}
		a.Budget = advNum(b["budget"], 0, 0, 1000000)
		a.CPM = advNum(b["cpm"], 2, 0.1, 1000)
		a.AgeMin = int(advNum(b["agemin"], 0, 0, 120))
		a.AgeMax = int(advNum(b["agemax"], 0, 0, 120))
		a.FreqCap = int(advNum(b["freq"], 3, 0, 50))
		a.Countries = []string{}
		for _, c := range strings.FieldsFunc(strings.ToUpper(b["countries"]), func(r rune) bool { return r == ',' || r == ' ' || r == ';' }) {
			if len(c) == 2 && !has(a.Countries, c) {
				a.Countries = append(a.Countries, c)
			}
		}
		a.Updated = now()
		ccLog(u, "saved ad \""+a.Name+"\" ("+a.Status+")")
		save()
		js(w, advView(a))
	})
	api("adstatus", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "ads.view") {
			return
		}
		b := in(r)
		a := x13().Ads[b["id"]]
		st := b["status"]
		if a == nil || (st != "active" && st != "paused" && st != "draft") {
			fail(w, 400, "Not allowed")
			return
		}
		allowed := false
		switch st {
		case "paused":
			allowed = ccCan(u, "ads.pause") || ccCan(u, "ads.manage")
		case "active":
			allowed = ccCan(u, "ads.review") || (a.Status == "paused" && a.Approved && ccCan(u, "ads.manage"))
		default:
			allowed = ccCan(u, "ads.manage")
		}
		if !allowed {
			fail(w, 403, "Access denied. Ads must be approved by a reviewer before they go live.")
			return
		}
		if st == "active" && ccCan(u, "ads.review") {
			a.Approved = true
			a.Reason = ""
		}
		a.Status = st
		advHist(a, u, "set to "+st)
		a.Updated = now()
		ccLog(u, "set ad \""+a.Name+"\" to "+st)
		save()
		js(w, advView(a))
	})
	api("addel", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "ads.manage") {
			return
		}
		a := x13().Ads[in(r)["id"]]
		if a == nil {
			fail(w, 404, "Ad not found")
			return
		}
		ccLog(u, "deleted ad \""+a.Name+"\"")
		delete(x13().Ads, a.ID)
		save()
		js(w, map[string]bool{"ok": true})
	})
	api("adreview", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "ads.review") {
			return
		}
		b := in(r)
		a := x13().Ads[b["id"]]
		if a == nil {
			fail(w, 404, "Ad not found")
			return
		}
		reason := advClip(b["reason"], 300)
		if b["ok"] == "1" {
			a.Status, a.Approved, a.Reason = "active", true, ""
			advHist(a, u, "approved")
			ccAudit(u, "approved ad", a.Name, reason)
		} else {
			if rn(reason) < 3 {
				fail(w, 400, "Please explain why the ad is rejected")
				return
			}
			a.Status, a.Approved, a.Reason = "rejected", false, reason
			advHist(a, u, "rejected: "+reason)
			ccAudit(u, "rejected ad", a.Name, reason)
		}
		a.Updated = now()
		save()
		js(w, advView(a))
	})
	api("adsettings", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "ads.manage") {
			return
		}
		b := in(r)
		e := x13()
		e.Off = b["off"] == "1"
		e.Every = int(advNum(b["every"], 8, 3, 30))
		ccLog(u, "updated ad settings")
		save()
		js(w, map[string]any{"Off": e.Off, "Every": e.Every})
	})
	api("adminstats", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "analytics.view") {
			return
		}
		const days = 14
		t := now()
		t0 := t - t%86400 - int64(days-1)*86400
		labels := make([]string, days)
		posts := make([]int, days)
		signups := make([]int, days)
		imps := make([]int, days)
		clicks := make([]int, days)
		for i := 0; i < days; i++ {
			labels[i] = advDay(t0 + int64(i)*86400)
		}
		idx := func(ts int64) int {
			if ts < t0 {
				return -1
			}
			i := int((ts - t0) / 86400)
			if i >= days {
				return -1
			}
			return i
		}
		reels := 0
		for _, p := range S.Posts {
			if p.Kind == "video" {
				reels++
			}
			if i := idx(p.TS); i >= 0 {
				posts[i]++
			}
		}
		on, d1, d7, bn, vr := 0, 0, 0, 0, 0
		countries := map[string]int{}
		for _, o := range S.Users {
			if i := idx(o.Agreed); i >= 0 {
				signups[i]++
			}
			if now()-o.Seen < 120 && !o.Hide {
				on++
			}
			if now()-o.Seen < 86400 {
				d1++
			}
			if now()-o.Seen < 7*86400 {
				d7++
			}
			if o.Banned {
				bn++
			}
			if o.Verified {
				vr++
			}
			if o.Country != "" {
				countries[o.Country]++
			}
		}
		live, spend, ti, tc := 0, 0.0, 0, 0
		for _, a := range x13().Ads {
			if advLive(a, t) {
				live++
			}
			spend += a.Spend
			ti += a.Imps
			tc += a.Clicks
			for i := 0; i < days; i++ {
				v := a.Daily[labels[i]]
				imps[i] += v[0]
				clicks[i] += v[1]
			}
		}
		type cc struct {
			C string
			N int
		}
		cl := []cc{}
		for k, v := range countries {
			cl = append(cl, cc{k, v})
		}
		sort.Slice(cl, func(i, j int) bool {
			if cl[i].N != cl[j].N {
				return cl[i].N > cl[j].N
			}
			return cl[i].C < cl[j].C
		})
		if len(cl) > 8 {
			cl = cl[:8]
		}
		js(w, map[string]any{"Labels": labels, "Posts14": posts, "Signups14": signups, "Imps14": imps, "Clicks14": clicks,
			"Users": len(S.Users), "Posts": len(S.Posts), "Reels": reels, "Msgs": len(S.Msgs), "Online": on, "Active1": d1, "Active7": d7, "Banned": bn, "Verified": vr,
			"Reports": len(S.Reports), "LiveAds": live, "AdSpend": spend, "AdImps": ti, "AdClicks": tc, "Countries": cl})
	})
}

// ---------- Growth plan: metrics, genuine referrals, creators, feedback, business pages, events, daily spark, launch plan, beta ----------
type GrowProf struct {
	State, City, School, Goal string
	Done                      bool
	TS                        int64
}
type CrApp struct {
	User, Niche, Links, About, Status, Note string
	TS, Reviewed                            int64
}
type FbItem struct {
	ID, User, Cat, Text, Status, Reply string
	TS                                 int64
}
type BizPage struct {
	Owner, Name, Cat, About, Phone, Site, City, State, Hours, Logo string
	Created, Updated                                                int64
}
type EventItem struct {
	ID, Owner, Title, About, Place, Cat, Cover, Link, State string
	Start, End, Created                                    int64
	Online                                                 bool
	Going, Maybe                                           []string
}
type PushPref struct {
	QOn                        bool
	QStart, QEnd, TZ, Cap      int
}
type Ext14 struct {
	PushPref  map[string]*PushPref      `json:"gPushPref"`
	Act       map[string]map[string]int `json:"gAct"`
	Sess      map[string]int            `json:"gSess"`
	Errs      map[string]int            `json:"gErrs"`
	ErrLog    []string                  `json:"gErrLog"`
	Prof      map[string]*GrowProf      `json:"gProf"`
	RefPend   map[string]int64          `json:"gRefPend"`
	RefOK     map[string]bool           `json:"gRefOK"`
	CrApps    map[string]*CrApp         `json:"gCrApps"`
	Creators  map[string]int64          `json:"gCreators"`
	Fb        []*FbItem                 `json:"gFb"`
	Biz       map[string]*BizPage       `json:"gBiz"`
	Ev        map[string]*EventItem     `json:"gEv"`
	Prompts   map[string]string         `json:"gPrompts"`
	Plan      map[string]bool           `json:"gPlan"`
	PlanQ     map[string]string         `json:"gPlanQ"`
	PlanStart int64                     `json:"gPlanStart"`
	Market    string                    `json:"gMarket"`
	Beta      bool                      `json:"gBeta"`
	BetaCap   int                       `json:"gBetaCap"`
	BetaCodes map[string]int            `json:"gBetaCodes"`
}

func x14() *Ext14 {
	e := &S.X14
	if e.Act == nil {
		e.Act = map[string]map[string]int{}
	}
	if e.Sess == nil {
		e.Sess = map[string]int{}
	}
	if e.Errs == nil {
		e.Errs = map[string]int{}
	}
	if e.Prof == nil {
		e.Prof = map[string]*GrowProf{}
	}
	if e.RefPend == nil {
		e.RefPend = map[string]int64{}
	}
	if e.RefOK == nil {
		e.RefOK = map[string]bool{}
	}
	if e.CrApps == nil {
		e.CrApps = map[string]*CrApp{}
	}
	if e.Creators == nil {
		e.Creators = map[string]int64{}
	}
	if e.Biz == nil {
		e.Biz = map[string]*BizPage{}
	}
	if e.Ev == nil {
		e.Ev = map[string]*EventItem{}
	}
	if e.Prompts == nil {
		e.Prompts = map[string]string{}
	}
	if e.Plan == nil {
		e.Plan = map[string]bool{}
	}
	if e.PlanQ == nil {
		e.PlanQ = map[string]string{}
	}
	if e.BetaCodes == nil {
		e.BetaCodes = map[string]int{}
	}
	if e.PushPref == nil {
		e.PushPref = map[string]*PushPref{}
	}
	return e
}

// growRecent returns the newest n posts (posts are stored oldest to newest).
func growRecent(n int) []*Post {
	if len(S.Posts) <= n {
		return S.Posts
	}
	return S.Posts[len(S.Posts)-n:]
}

var growPushCnt = map[string]int{}
var growPushDay string

// growPushBlocked decides whether a push notification may be sent right now (daily limit and quiet hours).
func growPushBlocked(to string) bool {
	e := x14()
	day := advDay(now())
	if growPushDay != day {
		growPushCnt = map[string]int{}
		growPushDay = day
	}
	pr := e.PushPref[to]
	limit := 20
	if pr != nil && pr.Cap >= 1 && pr.Cap <= 50 {
		limit = pr.Cap
	}
	if growPushCnt[to] >= limit {
		return true
	}
	if pr != nil && pr.QOn {
		m := int((now()+int64(pr.TZ)*60)%86400) / 60
		if pr.QStart <= pr.QEnd {
			if m >= pr.QStart && m < pr.QEnd {
				return true
			}
		} else if m >= pr.QStart || m < pr.QEnd {
			return true
		}
	}
	growPushCnt[to]++
	return false
}
func growHM(s string, def int) int {
	var h, m int
	if _, err := fmt.Sscanf(strings.TrimSpace(s), "%d:%d", &h, &m); err != nil || h < 0 || h > 23 || m < 0 || m > 59 {
		return def
	}
	return h*60 + m
}

var growPulse = map[string]int64{}
var growErrRate = map[string]int{}
var bizCats = []string{"Food & drink", "Fashion & beauty", "Tech & gadgets", "Education & tutoring", "Entertainment & events", "Services", "Health & fitness", "Creative & media", "Retail & shops", "Other"}
var eventCats = []string{"Campus", "Music", "Gaming", "Business", "Creative", "Sports", "Community", "Online", "Other"}
var sparkDefaults = []string{
	"Show us the view from where you are right now.", "Share a song you cannot stop playing this week.", "What is a small win you had today?", "Post a photo of something made in your city.",
	"Teach us one thing you learned recently in 30 seconds.", "Introduce yourself in one sentence and one photo.", "What is the best food where you live?", "Share your study or work setup.",
	"Post something that made you laugh this week.", "Who is a creator people should know about? Tell us why.", "Show a talent you have that nobody expects.", "Share a throwback that still makes you smile.",
	"What is one local business you love?", "Show your outfit of the day.", "Post your favourite game moment.", "Share a goal you are working on this month.",
	"Describe your campus or neighbourhood in three words and a photo.", "What are you grateful for today?", "Share a skill you want to learn next.", "Post the best advice you ever received.",
	"Show us your workspace or your hobby corner.", "Share a playlist idea for a road trip.", "Tell us about a place everyone should visit in your country.", "Share a quick recipe from home.",
	"Post a sunrise or sunset near you.", "What is the best thing you read, watched or played lately?", "Show us your pet or your favourite animal.", "Share a dance, a sound or a beat you made.",
	"Post something you built or created this week.", "Say something kind to a stranger on Amlink.",
}

func growClip(s string, n int) string { return advClip(s, n) }

func growRefCheck(id string) {
	e := x14()
	x := x6()
	if _, pend := e.RefPend[id]; !pend || e.RefOK[id] {
		return
	}
	inv := x.RefBy[id]
	if inv == "" || S.Users[inv] == nil || S.Users[id] == nil {
		return
	}
	days := 0
	for _, m := range e.Act {
		if m[id] > 0 {
			days++
		}
	}
	if days < 2 {
		return
	}
	posted := false
	for i := len(S.Posts) - 1; i >= 0; i-- {
		if S.Posts[i].User == id {
			posted = true
			break
		}
	}
	if !posted {
		return
	}
	e.RefOK[id] = true
	delete(e.RefPend, id)
	gi, gu := gpf(inv), gpf(id)
	gi.Coins += 50
	gu.Coins += 50
	ledger(inv, 50, "invite", "Your invited friend became an active member")
	ledger(id, 50, "invite", "Welcome bonus for joining with an invite")
	gi.XP += 20
	gu.XP += 20
	n := 0
	for k := range e.RefOK {
		if x.RefBy[k] == inv {
			n++
		}
	}
	if n >= 3 {
		badge(gi, "recruiter")
	}
	save()
}

// growBetaCheck returns an error message when a brand-new account may not be created yet ("" means allowed).
func growBetaCheck(ref string) string {
	e := x14()
	if !e.Beta {
		return ""
	}
	if e.BetaCap > 0 && len(S.Users) >= e.BetaCap {
		return "Amlink's beta is full right now. Please try again soon."
	}
	ref = strings.ToLower(strings.TrimSpace(ref))
	if ref != "" {
		if _, ok := x6().CodeU[ref]; ok {
			return ""
		}
		if n, ok := e.BetaCodes[ref]; ok && n < 50 {
			return ""
		}
	}
	return "Amlink is in a private beta. Ask a friend who is on Amlink for their invite link."
}
func growBetaUsed(ref string) {
	ref = strings.ToLower(strings.TrimSpace(ref))
	e := x14()
	if _, ok := e.BetaCodes[ref]; ok {
		e.BetaCodes[ref]++
	}
}

func growUserList(ids []string, max int) []map[string]any {
	out := []map[string]any{}
	for _, id := range ids {
		if len(out) >= max {
			break
		}
		if S.Users[id] != nil && !S.Users[id].Banned {
			out = append(out, uv(id))
		}
	}
	return out
}
func growSparkText(day string) string {
	e := x14()
	if t := e.Prompts[day]; t != "" {
		return t
	}
	d, err := time.Parse("2006-01-02", day)
	if err != nil {
		return sparkDefaults[0]
	}
	return sparkDefaults[int(d.Unix()/86400)%len(sparkDefaults)]
}
func growEventView(ev *EventItem, me string) map[string]any {
	st := ""
	if has(ev.Going, me) {
		st = "going"
	} else if has(ev.Maybe, me) {
		st = "maybe"
	}
	return map[string]any{"ID": ev.ID, "Title": ev.Title, "About": ev.About, "Place": ev.Place, "Cat": ev.Cat, "Cover": ev.Cover, "Link": ev.Link, "State": ev.State, "Start": ev.Start, "End": ev.End, "Online": ev.Online,
		"Going": len(ev.Going), "Maybe": len(ev.Maybe), "Me": st, "Owner": uv(ev.Owner), "Mine": ev.Owner == me}
}
func growBizView(b *BizPage) map[string]any {
	return map[string]any{"Owner": uv(b.Owner), "ID": b.Owner, "Name": b.Name, "Cat": b.Cat, "About": b.About, "Phone": b.Phone, "Site": b.Site, "City": b.City, "State": b.State, "Hours": b.Hours, "Logo": b.Logo, "Updated": b.Updated}
}
func growHTTPS(s string) bool {
	l := strings.ToLower(strings.TrimSpace(s))
	return strings.HasPrefix(l, "https://") || strings.HasPrefix(l, "http://")
}
func growMedia(s string) bool {
	s = strings.TrimSpace(s)
	l := strings.ToLower(s)
	return s == "" || strings.HasPrefix(s, "/") || strings.HasPrefix(l, "https://") || strings.HasPrefix(l, "http://")
}

func init() { extraGrowth() }
func extraGrowth() {
	okv := map[string]bool{"ok": true}
	// ----- activity heartbeat (powers DAU, WAU, retention and session length) -----
	api("pulse", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x14()
		t := now()
		day := advDay(t)
		m := e.Act[day]
		if m == nil {
			m = map[string]int{}
			e.Act[day] = m
			cut := advDay(t - 45*86400)
			for k := range e.Act {
				if k < cut {
					delete(e.Act, k)
				}
			}
			for k := range e.Sess {
				if k < cut {
					delete(e.Sess, k)
				}
			}
			for k := range e.Errs {
				if k < cut {
					delete(e.Errs, k)
				}
			}
		}
		if in(r)["s"] == "1" {
			e.Sess[day]++
		}
		if t-growPulse[u.ID] >= 45 {
			growPulse[u.ID] = t
			m[u.ID] += 60
		} else if m[u.ID] == 0 {
			m[u.ID] = 1
		}
		growRefCheck(u.ID)
		js(w, okv)
	})
	api("errlog", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		day := advDay(now())
		k := u.ID + day
		if growErrRate[k] >= 5 {
			js(w, okv)
			return
		}
		if len(growErrRate) > 5000 {
			growErrRate = map[string]int{}
		}
		growErrRate[k]++
		e := x14()
		e.Errs[day]++
		e.ErrLog = append(e.ErrLog, time.Now().UTC().Format("2006-01-02 15:04")+" "+growClip(b["page"], 30)+": "+growClip(b["msg"], 200))
		if len(e.ErrLog) > 60 {
			e.ErrLog = e.ErrLog[len(e.ErrLog)-60:]
		}
		js(w, okv)
	})
	api("growthstats", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "analytics.view") {
			return
		}
		e := x14()
		t := now()
		const days = 14
		t0 := t - t%86400 - int64(days-1)*86400
		labels := []string{}
		dau := []int{}
		regs := []int{}
		regMap := map[string]int{}
		for _, b := range x().Born {
			regMap[advDay(b)]++
		}
		for i := 0; i < days; i++ {
			d := advDay(t0 + int64(i)*86400)
			labels = append(labels, d)
			dau = append(dau, len(e.Act[d]))
			regs = append(regs, regMap[d])
		}
		uniq := func(n int) int {
			set := map[string]bool{}
			for i := 0; i < n; i++ {
				for id := range e.Act[advDay(t-int64(i)*86400)] {
					set[id] = true
				}
			}
			return len(set)
		}
		since := ""
		for d := range e.Act {
			if since == "" || d < since {
				since = d
			}
		}
		ret := func(n int) map[string]any {
			elig, back := 0, 0
			for id, b := range x().Born {
				if S.Users[id] == nil || since == "" || advDay(b) < since {
					continue
				}
				td := advDay(b + int64(n)*86400)
				if td >= advDay(t) {
					continue
				}
				elig++
				if e.Act[td][id] > 0 {
					back++
				}
			}
			pct := 0.0
			if elig > 0 {
				pct = float64(back) * 100 / float64(elig)
			}
			return map[string]any{"N": elig, "Back": back, "Pct": pct}
		}
		secs, ud, sess, errs := 0, 0, 0, 0
		for i := 0; i < 7; i++ {
			d := advDay(t - int64(i)*86400)
			for _, s := range e.Act[d] {
				secs += s
				ud++
			}
			sess += e.Sess[d]
			errs += e.Errs[d]
		}
		avgDay, avgSess, crash := 0.0, 0.0, 0.0
		if ud > 0 {
			avgDay = float64(secs) / float64(ud) / 60
		}
		if sess > 0 {
			avgSess = float64(secs) / float64(sess) / 60
			crash = float64(errs) * 100 / float64(sess)
		}
		wau := uniq(7)
		p7, prev, cur := 0, map[string]bool{}, map[string]bool{}
		for _, p := range S.Posts {
			if p.TS >= t-7*86400 {
				p7++
				cur[p.User] = true
			} else if p.TS >= t-14*86400 {
				prev[p.User] = true
			}
		}
		kept := 0
		for id := range prev {
			if cur[id] {
				kept++
			}
		}
		cr := 0.0
		if len(prev) > 0 {
			cr = float64(kept) * 100 / float64(len(prev))
		}
		ppa := 0.0
		if wau > 0 {
			ppa = float64(p7) / float64(wau)
		}
		perInv := map[string]int{}
		for id := range e.RefOK {
			perInv[x6().RefBy[id]]++
		}
		type ti struct {
			U map[string]any
			N int
		}
		top := []ti{}
		for id, n := range perInv {
			top = append(top, ti{uv(id), n})
		}
		sort.Slice(top, func(i, j int) bool { return top[i].N > top[j].N })
		if len(top) > 5 {
			top = top[:5]
		}
		sinceOut := since
		js(w, map[string]any{"Labels": labels, "DAU14": dau, "Regs14": regs, "DAU": len(e.Act[advDay(t)]), "WAU": wau, "MAU": uniq(30), "Since": sinceOut,
			"D1": ret(1), "D7": ret(7), "D30": ret(30), "AvgDayMin": avgDay, "AvgSessMin": avgSess, "Sessions7": sess, "PostsPerActive": ppa, "Posts7": p7,
			"CreatorKeep": cr, "CreatorBase": len(prev), "Creators": len(e.Creators), "Users": len(S.Users),
			"LinksMade": len(x6().Code), "Invited": len(x6().RefBy), "Genuine": len(e.RefOK), "Pending": len(e.RefPend), "TopInviters": top,
			"Errors7": errs, "CrashRate": crash, "ErrLog": e.ErrLog})
	})

	// ----- onboarding profile and local discovery -----
	api("gprofget", func(u *User, w http.ResponseWriter, r *http.Request) {
		p := x14().Prof[u.ID]
		if p == nil {
			p = &GrowProf{}
		}
		mine := x6().Int[u.ID]
		if mine == nil {
			mine = []string{}
		}
		js(w, map[string]any{"State": p.State, "City": p.City, "School": p.School, "Goal": p.Goal, "Done": p.Done, "Interests": mine, "List": interestList})
	})
	api("gprofset", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p := x14().Prof[u.ID]
		if p == nil {
			p = &GrowProf{}
			x14().Prof[u.ID] = p
		}
		p.State = growClip(b["state"], 40)
		p.City = growClip(b["city"], 40)
		p.School = growClip(b["school"], 60)
		g := b["goal"]
		if g == "student" || g == "creator" || g == "business" || g == "explore" {
			p.Goal = g
		}
		p.Done = true
		p.TS = now()
		if b["list"] != "" {
			var out []string
			for _, s := range strings.Split(strings.ToLower(b["list"]), ",") {
				s = strings.TrimSpace(s)
				if has(interestList, s) && !has(out, s) && len(out) < 10 {
					out = append(out, s)
				}
			}
			x6().Int[u.ID] = out
		}
		save()
		js(w, okv)
	})
	api("gdiscover", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x14()
		mp := e.Prof[u.ID]
		myInt := x6().Int[u.ID]
		ok := func(o *User) bool {
			return o.ID != u.ID && !o.Banned && !has(u.Following, o.ID) && !blk(u, o) && !x().Priv[o.ID]
		}
		type sc struct {
			ID string
			N  int
		}
		like := []sc{}
		local := []string{}
		for id, o := range S.Users {
			if !ok(o) {
				continue
			}
			n := 0
			for _, i := range x6().Int[id] {
				if has(myInt, i) {
					n++
				}
			}
			if n > 0 {
				like = append(like, sc{id, n})
			}
			if mp != nil && mp.State != "" && e.Prof[id] != nil && strings.EqualFold(e.Prof[id].State, mp.State) {
				local = append(local, id)
			}
		}
		sort.Slice(like, func(i, j int) bool {
			if like[i].N != like[j].N {
				return like[i].N > like[j].N
			}
			return like[i].ID < like[j].ID
		})
		sort.Strings(local)
		likeIDs := []string{}
		for _, s := range like {
			likeIDs = append(likeIDs, s.ID)
		}
		cre := []string{}
		for id := range e.Creators {
			if S.Users[id] != nil && ok(S.Users[id]) {
				cre = append(cre, id)
			}
		}
		sort.Slice(cre, func(i, j int) bool { return e.Creators[cre[i]] > e.Creators[cre[j]] })
		lp := []map[string]any{}
		if mp != nil && mp.State != "" {
			for i := len(S.Posts) - 1; i >= 0 && len(lp) < 12; i-- {
				p := S.Posts[i]
				if p.TS < now()-7*86400 {
					continue
				}
				if p.Comm != "" || p.User == u.ID || S.Users[p.User] == nil || S.Users[p.User].Banned || x().Priv[p.User] || blk(u, S.Users[p.User]) {
					continue
				}
				if q := e.Prof[p.User]; q != nil && strings.EqualFold(q.State, mp.State) {
					lp = append(lp, pv(p))
				}
			}
		}
		state := ""
		if mp != nil {
			state = mp.State
		}
		js(w, map[string]any{"Like": growUserList(likeIDs, 12), "Local": growUserList(local, 12), "Creators": growUserList(cre, 12), "LocalPosts": lp, "State": state})
	})

	// ----- daily spark (a repeatable reason to come back) -----
	api("sparktoday", func(u *User, w http.ResponseWriter, r *http.Request) {
		t := now()
		day := advDay(t)
		start := t - t%86400
		tag := "#amlinkspark"
		joined := map[string]bool{}
		mine := map[string]bool{}
		for i := len(S.Posts) - 1; i >= 0; i-- {
			p := S.Posts[i]
			if p.TS < t-40*86400 {
				continue
			}
			if !strings.Contains(strings.ToLower(p.Text), tag) {
				continue
			}
			d := advDay(p.TS)
			if p.TS >= start {
				joined[p.User] = true
			}
			if p.User == u.ID {
				mine[d] = true
			}
		}
		streak := 0
		for i := 0; i < 40; i++ {
			d := advDay(t - int64(i)*86400)
			if mine[d] {
				streak++
			} else if i > 0 {
				break
			}
		}
		js(w, map[string]any{"Day": day, "Prompt": growSparkText(day), "Tag": "#AmlinkSpark", "Joined": len(joined), "Done": mine[day], "Streak": streak})
	})
	api("sparkset", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "notify.send") {
			return
		}
		b := in(r)
		day := strings.TrimSpace(b["day"])
		if _, err := time.Parse("2006-01-02", day); err != nil {
			day = advDay(now())
		}
		x14().Prompts[day] = growClip(b["text"], 160)
		if x14().Prompts[day] == "" {
			delete(x14().Prompts, day)
		}
		ccLog(u, "set the Daily Spark for "+day)
		save()
		js(w, map[string]any{"Day": day, "Prompt": growSparkText(day)})
	})

	// ----- early creator programme -----
	api("crlist", func(u *User, w http.ResponseWriter, r *http.Request) {
		ids := []string{}
		for id := range x14().Creators {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		js(w, map[string]any{"IDs": ids})
	})
	api("crstatus", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x14()
		_, isC := e.Creators[u.ID]
		a := e.CrApps[u.ID]
		out := map[string]any{"Creator": isC, "Total": len(e.Creators)}
		if a != nil {
			out["App"] = map[string]any{"Niche": a.Niche, "Links": a.Links, "About": a.About, "Status": a.Status, "Note": a.Note, "TS": a.TS}
		}
		js(w, out)
	})
	api("crapply", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		e := x14()
		if _, ok := e.Creators[u.ID]; ok {
			fail(w, 400, "You are already an Early Creator")
			return
		}
		niche, about, links := growClip(b["niche"], 60), growClip(b["about"], 600), growClip(b["links"], 300)
		if niche == "" || rn(about) < 20 {
			fail(w, 400, "Tell us your niche and a little about your content (at least 20 characters)")
			return
		}
		a := e.CrApps[u.ID]
		if a != nil && a.Status == "rejected" && now()-a.Reviewed < 7*86400 {
			fail(w, 400, "You can apply again 7 days after the last review")
			return
		}
		e.CrApps[u.ID] = &CrApp{User: u.ID, Niche: niche, Links: links, About: about, Status: "pending", TS: now()}
		save()
		js(w, okv)
	})
	api("cradmin", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "creators.manage") {
			return
		}
		e := x14()
		l := []*CrApp{}
		for _, a := range e.CrApps {
			l = append(l, a)
		}
		sort.Slice(l, func(i, j int) bool {
			if (l[i].Status == "pending") != (l[j].Status == "pending") {
				return l[i].Status == "pending"
			}
			return l[i].TS > l[j].TS
		})
		apps := []map[string]any{}
		for _, a := range l {
			if len(apps) >= 100 {
				break
			}
			apps = append(apps, map[string]any{"U": uv(a.User), "Niche": a.Niche, "Links": a.Links, "About": a.About, "Status": a.Status, "Note": a.Note, "TS": a.TS})
		}
		cs := []map[string]any{}
		for id, ts := range e.Creators {
			m := uv(id)
			m["Since"] = ts
			cs = append(cs, m)
		}
		sort.Slice(cs, func(i, j int) bool { return cs[i]["Since"].(int64) > cs[j]["Since"].(int64) })
		js(w, map[string]any{"Apps": apps, "Creators": cs, "Target": 100})
	})
	api("crreview", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "creators.manage") {
			return
		}
		b := in(r)
		e := x14()
		id := b["id"]
		if id == "" {
			if t := ccFindUser(b["ident"]); t != nil {
				id = t.ID
			}
		}
		if S.Users[id] == nil {
			fail(w, 404, "User not found")
			return
		}
		a := e.CrApps[id]
		switch b["op"] {
		case "approve":
			e.Creators[id] = now()
			if a != nil {
				a.Status, a.Reviewed = "approved", now()
			}
			ccLog(u, "approved @"+S.Users[id].Username+" as an Early Creator")
		case "reject":
			if a != nil {
				a.Status, a.Reviewed, a.Note = "rejected", now(), growClip(b["note"], 200)
			}
			ccLog(u, "declined the creator application of @"+S.Users[id].Username)
		case "remove":
			delete(e.Creators, id)
			if a != nil {
				a.Status = "removed"
			}
			ccLog(u, "removed @"+S.Users[id].Username+" from Early Creators")
		case "grant":
			e.Creators[id] = now()
			ccLog(u, "granted Early Creator to @"+S.Users[id].Username)
		default:
			fail(w, 400, "Not allowed")
			return
		}
		save()
		js(w, okv)
	})

	// ----- calm notifications: quiet hours and a daily limit -----
	api("pushprefget", func(u *User, w http.ResponseWriter, r *http.Request) {
		p := x14().PushPref[u.ID]
		if p == nil {
			p = &PushPref{QStart: 22 * 60, QEnd: 7 * 60, Cap: 20}
		}
		js(w, map[string]any{"QOn": p.QOn, "QStart": p.QStart, "QEnd": p.QEnd, "Cap": p.Cap, "TZ": p.TZ})
	})
	api("pushprefset", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		p := &PushPref{QOn: b["qon"] == "1", QStart: growHM(b["qstart"], 22*60), QEnd: growHM(b["qend"], 7*60)}
		p.Cap = int(advNum(b["cap"], 20, 1, 50))
		p.TZ = int(advNum(b["tz"], 0, -720, 840))
		x14().PushPref[u.ID] = p
		save()
		js(w, okv)
	})
	// ----- creator studio: simple, honest numbers about your own posts -----
	api("creatorstats", func(u *User, w http.ResponseWriter, r *http.Request) {
		t := now()
		const days = 28
		t0 := t - t%86400 - int64(days-1)*86400
		labels := make([]string, days)
		posts := make([]int, days)
		reacts := make([]int, days)
		for i := 0; i < days; i++ {
			labels[i] = advDay(t0 + int64(i)*86400)
		}
		type tp struct {
			P *Post
			E int
		}
		top := []tp{}
		hourE, hourN := [24]int{}, [24]int{}
		total, reels := 0, 0
		l28, c28, p28, lPrev, cPrev, pPrev, reels28 := 0, 0, 0, 0, 0, 0, 0
		active := map[string]bool{}
		for _, p := range S.Posts {
			if p.User != u.ID {
				continue
			}
			total++
			if p.Kind == "video" {
				reels++
			}
			e := len(p.Likes) + 2*len(p.Comments)
			if p.TS >= t-90*86400 {
				top = append(top, tp{p, e})
			}
			h := int((p.TS % 86400) / 3600)
			hourE[h] += e
			hourN[h]++
			if p.TS >= t0 {
				i := int((p.TS - t0) / 86400)
				if i >= 0 && i < days {
					posts[i]++
					reacts[i] += len(p.Likes) + len(p.Comments)
					active[labels[i]] = true
				}
				p28++
				l28 += len(p.Likes)
				c28 += len(p.Comments)
				if p.Kind == "video" {
					reels28++
				}
			} else if p.TS >= t0-int64(days)*86400 {
				pPrev++
				lPrev += len(p.Likes)
				cPrev += len(p.Comments)
			}
		}
		sort.Slice(top, func(i, j int) bool { return top[i].E > top[j].E })
		tops := []map[string]any{}
		for _, x := range top {
			if len(tops) >= 5 {
				break
			}
			tops = append(tops, map[string]any{"ID": x.P.ID, "Text": advClip(x.P.Text, 120), "Kind": x.P.Kind, "Media": x.P.Media, "TS": x.P.TS, "Likes": len(x.P.Likes), "Comments": len(x.P.Comments)})
		}
		type hs struct {
			H   int
			Avg float64
			N   int
		}
		hl := []hs{}
		for h := 0; h < 24; h++ {
			if hourN[h] > 0 {
				hl = append(hl, hs{h, float64(hourE[h]) / float64(hourN[h]), hourN[h]})
			}
		}
		sort.Slice(hl, func(i, j int) bool { return hl[i].Avg > hl[j].Avg })
		if len(hl) > 3 {
			hl = hl[:3]
		}
		followers := 0
		for _, o := range S.Users {
			if has(o.Following, u.ID) {
				followers++
			}
		}
		_, ec := x14().Creators[u.ID]
		js(w, map[string]any{"Labels": labels, "Posts": posts, "Reacts": reacts, "Followers": followers, "Following": len(u.Following), "Total": total, "Reels": reels,
			"P28": p28, "L28": l28, "C28": c28, "Reels28": reels28, "PPrev": pPrev, "LPrev": lPrev, "CPrev": cPrev, "DaysActive": len(active), "Top": tops, "Hours": hl, "Early": ec})
	})
	// ----- feedback channel -----
	api("fbsend", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		e := x14()
		text := growClip(b["text"], 1500)
		cat := b["cat"]
		if cat != "bug" && cat != "idea" && cat != "safety" && cat != "other" {
			cat = "other"
		}
		if rn(text) < 5 {
			fail(w, 400, "Please write a little more")
			return
		}
		n := 0
		for _, f := range e.Fb {
			if f.User == u.ID && now()-f.TS < 86400 {
				n++
			}
		}
		if n >= 5 {
			fail(w, 429, "You have sent a lot of feedback today. Please try again tomorrow")
			return
		}
		e.Fb = append(e.Fb, &FbItem{ID: uid(), User: u.ID, Cat: cat, Text: text, Status: "new", TS: now()})
		if len(e.Fb) > 3000 {
			e.Fb = e.Fb[len(e.Fb)-3000:]
		}
		save()
		js(w, okv)
	})
	api("fbmine", func(u *User, w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		l := x14().Fb
		for i := len(l) - 1; i >= 0 && len(out) < 20; i-- {
			if l[i].User == u.ID {
				out = append(out, map[string]any{"Cat": l[i].Cat, "Text": l[i].Text, "Status": l[i].Status, "Reply": l[i].Reply, "TS": l[i].TS})
			}
		}
		js(w, out)
	})
	api("fblist", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "support.view") {
			return
		}
		out := []map[string]any{}
		l := x14().Fb
		for i := len(l) - 1; i >= 0 && len(out) < 200; i-- {
			out = append(out, map[string]any{"ID": l[i].ID, "U": uv(l[i].User), "Cat": l[i].Cat, "Text": l[i].Text, "Status": l[i].Status, "Reply": l[i].Reply, "TS": l[i].TS})
		}
		js(w, out)
	})
	api("fbset", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "support.reply") {
			return
		}
		b := in(r)
		for _, f := range x14().Fb {
			if f.ID == b["id"] {
				if s := b["status"]; s == "new" || s == "seen" || s == "planned" || s == "done" {
					f.Status = s
				}
				if _, has := b["reply"]; has {
					f.Reply = growClip(b["reply"], 400)
				}
				save()
				js(w, okv)
				return
			}
		}
		fail(w, 404, "Not found")
	})

	// ----- business pages -----
	api("bizsave", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		name := growClip(b["name"], 60)
		if rn(name) < 2 {
			fail(w, 400, "Give your business a name")
			return
		}
		cat := b["cat"]
		if !has(bizCats, cat) {
			cat = "Other"
		}
		site := strings.TrimSpace(b["site"])
		if site != "" && (!growHTTPS(site) || rn(site) > 300) {
			fail(w, 400, "The website must start with https://")
			return
		}
		logo := strings.TrimSpace(b["logo"])
		if !growMedia(logo) || rn(logo) > 600 {
			fail(w, 400, "Invalid logo")
			return
		}
		e := x14()
		p := e.Biz[u.ID]
		if p == nil {
			p = &BizPage{Owner: u.ID, Created: now()}
			e.Biz[u.ID] = p
		}
		p.Name, p.Cat, p.About = name, cat, growClip(b["about"], 600)
		p.Phone, p.Site, p.City, p.State = growClip(b["phone"], 30), site, growClip(b["city"], 40), growClip(b["state"], 40)
		p.Hours, p.Logo, p.Updated = growClip(b["hours"], 80), logo, now()
		save()
		js(w, growBizView(p))
	})
	api("bizget", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := r.URL.Query().Get("id")
		if id == "" {
			id = u.ID
		}
		p := x14().Biz[id]
		if p == nil || S.Users[id] == nil || S.Users[id].Banned {
			js(w, map[string]any{"None": true})
			return
		}
		js(w, growBizView(p))
	})
	api("bizlist", func(u *User, w http.ResponseWriter, r *http.Request) {
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		cat := r.URL.Query().Get("cat")
		st := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("state")))
		l := []*BizPage{}
		for id, p := range x14().Biz {
			o := S.Users[id]
			if o == nil || o.Banned || blk(u, o) {
				continue
			}
			if cat != "" && p.Cat != cat {
				continue
			}
			if st != "" && strings.ToLower(p.State) != st {
				continue
			}
			if q != "" && !strings.Contains(strings.ToLower(p.Name+" "+p.About+" "+p.City), q) {
				continue
			}
			l = append(l, p)
		}
		sort.Slice(l, func(i, j int) bool { return l[i].Updated > l[j].Updated })
		out := []map[string]any{}
		for _, p := range l {
			if len(out) >= 40 {
				break
			}
			out = append(out, growBizView(p))
		}
		js(w, map[string]any{"List": out, "Cats": bizCats})
	})
	api("bizdel", func(u *User, w http.ResponseWriter, r *http.Request) {
		id := in(r)["id"]
		if id == "" {
			id = u.ID
		}
		if id != u.ID && !u.Admin {
			fail(w, 403, "Not allowed")
			return
		}
		if x14().Biz[id] != nil {
			delete(x14().Biz, id)
			if id != u.ID {
				ccLog(u, "removed a business page")
			}
			save()
		}
		js(w, okv)
	})

	// ----- community events -----
	api("evlist", func(u *User, w http.ResponseWriter, r *http.Request) {
		scope := r.URL.Query().Get("scope")
		l := []*EventItem{}
		for _, ev := range x14().Ev {
			o := S.Users[ev.Owner]
			if o == nil || o.Banned || blk(u, o) {
				continue
			}
			if scope == "mine" {
				if ev.Owner != u.ID && !has(ev.Going, u.ID) && !has(ev.Maybe, u.ID) {
					continue
				}
			}
			if ev.Start < now()-6*3600 && scope != "mine" {
				continue
			}
			l = append(l, ev)
		}
		sort.Slice(l, func(i, j int) bool { return l[i].Start < l[j].Start })
		out := []map[string]any{}
		for _, ev := range l {
			if len(out) >= 40 {
				break
			}
			out = append(out, growEventView(ev, u.ID))
		}
		js(w, map[string]any{"List": out, "Cats": eventCats})
	})
	api("evcreate", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		title := growClip(b["title"], 80)
		if rn(title) < 3 {
			fail(w, 400, "Give the event a title")
			return
		}
		st, err := strconv.ParseInt(strings.TrimSpace(b["start"]), 10, 64)
		if err != nil || st < now()-86400 || st > now()+400*86400 {
			fail(w, 400, "Pick a date and time in the next year")
			return
		}
		link := strings.TrimSpace(b["link"])
		if link != "" && (!growHTTPS(link) || rn(link) > 300) {
			fail(w, 400, "The link must start with https://")
			return
		}
		cover := strings.TrimSpace(b["cover"])
		if !growMedia(cover) || rn(cover) > 600 {
			fail(w, 400, "Invalid cover image")
			return
		}
		n := 0
		for _, ev := range x14().Ev {
			if ev.Owner == u.ID && ev.Start > now()-6*3600 {
				n++
			}
		}
		if n >= 5 && !u.Admin {
			fail(w, 400, "You can have up to 5 upcoming events")
			return
		}
		cat := b["cat"]
		if !has(eventCats, cat) {
			cat = "Community"
		}
		ev := &EventItem{ID: uid(), Owner: u.ID, Title: title, About: growClip(b["about"], 800), Place: growClip(b["place"], 120), Cat: cat, Cover: cover, Link: link, State: growClip(b["state"], 40),
			Start: st, Created: now(), Online: b["online"] == "1", Going: []string{u.ID}, Maybe: []string{}}
		x14().Ev[ev.ID] = ev
		save()
		js(w, growEventView(ev, u.ID))
	})
	api("evrsvp", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		ev := x14().Ev[b["id"]]
		if ev == nil {
			fail(w, 404, "Event not found")
			return
		}
		ev.Going, ev.Maybe = del(ev.Going, u.ID), del(ev.Maybe, u.ID)
		if b["v"] == "going" && len(ev.Going) < 5000 {
			ev.Going = append(ev.Going, u.ID)
		} else if b["v"] == "maybe" && len(ev.Maybe) < 5000 {
			ev.Maybe = append(ev.Maybe, u.ID)
		}
		save()
		js(w, growEventView(ev, u.ID))
	})
	api("evdel", func(u *User, w http.ResponseWriter, r *http.Request) {
		ev := x14().Ev[in(r)["id"]]
		if ev == nil || (ev.Owner != u.ID && !u.Admin) {
			fail(w, 403, "Not allowed")
			return
		}
		if ev.Owner != u.ID {
			ccLog(u, "removed the event \""+ev.Title+"\"")
		}
		delete(x14().Ev, ev.ID)
		save()
		js(w, okv)
	})

	// ----- my invites (genuine referrals) -----
	api("refstatus", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x14()
		x := x6()
		code := refCode(u.ID)
		joined, genuine, pending := []map[string]any{}, 0, 0
		for id, inv := range x.RefBy {
			if inv != u.ID || S.Users[id] == nil {
				continue
			}
			m := uv(id)
			if e.RefOK[id] {
				m["Status"] = "active"
				genuine++
			} else {
				m["Status"] = "pending"
				pending++
			}
			joined = append(joined, m)
		}
		sort.Slice(joined, func(i, j int) bool {
			return joined[i]["Username"].(string) < joined[j]["Username"].(string)
		})
		if len(joined) > 50 {
			joined = joined[:50]
		}
		save()
		js(w, map[string]any{"Code": code, "Joined": len(joined), "Genuine": genuine, "Pending": pending, "List": joined})
	})

	// ----- launch plan, market focus and controlled beta (admin) -----
	api("planget", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "settings.manage") {
			return
		}
		e := x14()
		codes := map[string]int{}
		for k, v := range e.BetaCodes {
			codes[k] = v
		}
		js(w, map[string]any{"Start": e.PlanStart, "Checks": e.Plan, "Q": e.PlanQ, "Market": e.Market, "Beta": e.Beta, "BetaCap": e.BetaCap, "Codes": codes, "Users": len(S.Users)})
	})
	api("planset", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "settings.manage") {
			return
		}
		b := in(r)
		e := x14()
		if k := b["key"]; k != "" && rn(k) <= 40 {
			if b["on"] == "1" {
				e.Plan[k] = true
			} else {
				delete(e.Plan, k)
			}
		}
		if s, has := b["start"]; has {
			e.PlanStart = advDate(s, false)
		}
		if m := b["market"]; m == "nigeria" || m == "africa" || m == "global" {
			e.Market = m
		}
		if k := b["q"]; k == "who" || k == "edge" || k == "why" {
			e.PlanQ[k] = growClip(b["text"], 600)
		}
		if _, has := b["beta"]; has {
			e.Beta = b["beta"] == "1"
			e.BetaCap = int(advNum(b["cap"], 0, 0, 1000000))
			ccLog(u, "updated the beta settings")
		}
		if b["newcode"] == "1" {
			c := "b" + strings.ToLower(uid()[:6])
			e.BetaCodes[c] = 0
			ccLog(u, "created a beta invite code")
		}
		if c := b["delcode"]; c != "" {
			delete(e.BetaCodes, c)
		}
		save()
		js(w, okv)
	})
}

// ---------- Control Center: staff, departments, roles, permissions, tasks, audit trail ----------
type StaffRec struct {
	UID, Dept, Role, Status, Note, By string
	Perms, Manages                    []string
	Invited, Updated, LastAct, LastIn int64
}
type DeptRec struct {
	ID, Name, Manager string
}
type TaskRec struct {
	ID, Title, Desc, Dept, Assignee, Priority, Status, By string
	Due, TS, Upd                                          int64
	Notes                                                 []string
}
type AuditRec struct {
	TS                                             int64
	Actor, ActorName, Role, Action, Target, Reason string
}
type PendInvite struct {
	Email, Dept, Role, Note, By string
	Perms, Manages              []string
	TS                          int64
}
type Ext15 struct {
	Staff    map[string]*StaffRec   `json:"ccStaff"`
	Depts    map[string]*DeptRec    `json:"ccDepts"`
	Tasks    map[string]*TaskRec    `json:"ccTasks"`
	Pending  map[string]*PendInvite `json:"ccPending"`
	Audit    []*AuditRec            `json:"ccAudit"`
	Maint    bool                   `json:"ccMaint"`
	MaintMsg string                 `json:"ccMaintMsg"`
}

var ccPerms = []string{"admin.access", "users.view", "users.view_all", "users.verify", "users.suspend", "users.delete",
	"moderation.review", "moderation.remove", "support.view", "support.reply",
	"ads.view", "ads.manage", "ads.review", "ads.pause",
	"analytics.view", "analytics.export", "creators.manage", "notify.send", "tasks.manage",
	"staff.view", "staff.invite", "staff.manage", "settings.manage", "security.view", "audit.view"}
var ccRoles = []string{"superadmin", "manager", "operator", "moderator", "analyst"}
var ccDeptTpl = map[string][]string{
	"administration": {"admin.access", "users.view", "users.view_all", "users.verify", "notify.send", "tasks.manage", "creators.manage"},
	"support":        {"admin.access", "support.view", "support.reply", "users.view"},
	"moderation":     {"admin.access", "moderation.review", "moderation.remove", "users.view"},
	"advertising":    {"admin.access", "ads.view", "ads.manage", "ads.pause"},
	"community":      {"admin.access", "creators.manage", "notify.send", "users.view"},
	"gaming":         {"admin.access"},
	"technical":      {"admin.access", "analytics.view", "security.view"},
	"analytics":      {"admin.access", "analytics.view", "analytics.export"},
}
var ccRoleTpl = map[string][]string{
	"superadmin": {"admin.access", "users.view", "users.view_all", "users.verify", "users.suspend", "users.delete", "moderation.review", "moderation.remove", "support.view", "support.reply",
		"ads.view", "ads.manage", "ads.review", "ads.pause", "analytics.view", "analytics.export", "creators.manage", "notify.send", "tasks.manage", "staff.view"},
	"manager":   {"admin.access", "tasks.manage", "staff.view", "analytics.view"},
	"operator":  {"admin.access"},
	"moderator": {"admin.access", "moderation.review", "users.view"},
	"analyst":   {"admin.access", "analytics.view", "analytics.export"},
}
var ccDeptNames = [][2]string{{"administration", "Administration"}, {"support", "User Support"}, {"moderation", "Content Moderation"}, {"advertising", "Advertising & Marketing"},
	{"community", "Community Management"}, {"gaming", "Gaming & Tournaments"}, {"technical", "Technical Operations"}, {"analytics", "Analytics"}}

func x15() *Ext15 {
	e := &S.X15
	if e.Staff == nil {
		e.Staff = map[string]*StaffRec{}
	}
	if e.Depts == nil {
		e.Depts = map[string]*DeptRec{}
	}
	if e.Tasks == nil {
		e.Tasks = map[string]*TaskRec{}
	}
	if e.Pending == nil {
		e.Pending = map[string]*PendInvite{}
	}
	if len(e.Depts) == 0 {
		for _, d := range ccDeptNames {
			e.Depts[d[0]] = &DeptRec{ID: d[0], Name: d[1]}
		}
	}
	return e
}

// The Owner is the account whose verified email matches ADMIN_EMAIL (the existing trusted setup).
func ccOwner(u *User) bool {
	e := strings.TrimSpace(env("ADMIN_EMAIL"))
	return u != nil && e != "" && u.Admin && strings.EqualFold(u.Email, e)
}
func ccSensitive(p string) bool {
	return p == "staff.invite" || p == "staff.manage" || p == "settings.manage" || p == "security.view" || p == "audit.view"
}

// ccCan is the single permission check used by every Control Center endpoint (default deny).
func ccCan(u *User, perm string) bool {
	if u == nil || u.Banned {
		return false
	}
	if ccOwner(u) {
		return true
	}
	if s := x15().Staff[u.ID]; s != nil {
		return s.Status == "active" && has(s.Perms, perm)
	}
	if u.Admin {
		return !ccSensitive(perm)
	}
	return false
}
func ccNeed(u *User, w http.ResponseWriter, perm string) bool {
	if !ccCan(u, perm) {
		fail(w, 403, "Access denied. You do not have permission for this.")
		return false
	}
	if s := x15().Staff[u.ID]; s != nil {
		s.LastAct = now()
	}
	return true
}
func ccAudit(u *User, action, target, reason string) {
	e := x15()
	role := "admin"
	if ccOwner(u) {
		role = "owner"
	} else if s := e.Staff[u.ID]; s != nil {
		role = s.Role + "/" + s.Dept
	}
	e.Audit = append(e.Audit, &AuditRec{TS: now(), Actor: u.ID, ActorName: u.Username, Role: role, Action: advClip(action, 200), Target: advClip(target, 120), Reason: advClip(reason, 300)})
	if len(e.Audit) > 20000 {
		e.Audit = e.Audit[len(e.Audit)-20000:]
	}
	alog(u, strings.TrimSpace(action+" "+target))
}
func ccLog(u *User, s string) { ccAudit(u, s, "", "") }
func ccParseList(s string, allowed []string) []string {
	out := []string{}
	for _, p := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' || r == ';' }) {
		p = strings.ToLower(strings.TrimSpace(p))
		if has(allowed, p) && !has(out, p) {
			out = append(out, p)
		}
	}
	return out
}
func ccDeptIDs() []string {
	ids := []string{}
	for id := range x15().Depts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
func ccFindUser(ident string) *User {
	ident = strings.ToLower(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(ident), "@")))
	if ident == "" {
		return nil
	}
	for _, o := range S.Users {
		if strings.ToLower(o.Username) == ident || strings.ToLower(o.Email) == ident || o.ID == ident {
			return o
		}
	}
	return nil
}

// ccProtected is true when the actor must not act on the target (Owner, admins and staff are protected from non-Owners).
func ccProtected(actor, t *User) bool {
	if ccOwner(t) {
		return true
	}
	if ccOwner(actor) {
		return false
	}
	if t.Admin {
		return true
	}
	if s := x15().Staff[t.ID]; s != nil && (s.Status == "active" || s.Status == "suspended") {
		return true
	}
	return false
}
func ccPurge(id string) {
	purgeMore(id)
	delete(S.Users, id)
	ps := S.Posts[:0]
	for _, p := range S.Posts {
		if p.User != id {
			ps = append(ps, p)
		}
	}
	S.Posts = ps
	for t, v := range S.Sess {
		if v == id {
			delete(S.Sess, t)
		}
	}
	for _, o := range S.Users {
		o.Following = del(o.Following, id)
	}
}
func ccSignOut(id string) {
	for t, v := range S.Sess {
		if v == id {
			delete(S.Sess, t)
			delete(S.SessTS, t)
		}
	}
}
func ccPage(r *http.Request) int {
	p, err := strconv.Atoi(r.URL.Query().Get("p"))
	if err != nil || p < 1 {
		return 1
	}
	return p
}
func ccTaskVisible(u *User, t *TaskRec) bool {
	if ccOwner(u) {
		return true
	}
	s := x15().Staff[u.ID]
	if s == nil {
		return u.Admin
	}
	if s.Status != "active" {
		return false
	}
	if t.Assignee == u.ID || t.By == u.ID || has(s.Manages, t.Dept) {
		return true
	}
	return t.Assignee == "" && t.Dept == s.Dept
}

// ccDeptScope: may the user manage work inside this department?
func ccDeptScope(u *User, dept string) bool {
	if ccOwner(u) || (u.Admin && x15().Staff[u.ID] == nil) {
		return true
	}
	s := x15().Staff[u.ID]
	return s != nil && s.Status == "active" && has(s.Manages, dept)
}

func init() { extraCC() }
func extraCC() {
	okv := map[string]bool{"ok": true}
	api("ccme", func(u *User, w http.ResponseWriter, r *http.Request) {
		e := x15()
		if e.Staff[u.ID] == nil && u.Email != "" && !x().NoVer[u.ID] {
			k := strings.ToLower(u.Email)
			if p := e.Pending[k]; p != nil {
				e.Staff[u.ID] = &StaffRec{UID: u.ID, Dept: p.Dept, Role: p.Role, Status: "invited", Note: p.Note, By: p.By, Perms: p.Perms, Manages: p.Manages, Invited: p.TS, Updated: now()}
				delete(e.Pending, k)
				save()
			}
		}
		perms := []string{}
		for _, p := range ccPerms {
			if ccCan(u, p) {
				perms = append(perms, p)
			}
		}
		out := map[string]any{"Owner": ccOwner(u), "Perms": perms, "Access": ccCan(u, "admin.access"), "Legacy": u.Admin && e.Staff[u.ID] == nil && !ccOwner(u)}
		if s := e.Staff[u.ID]; s != nil {
			dn := ""
			if d := e.Depts[s.Dept]; d != nil {
				dn = d.Name
			}
			out["Staff"] = map[string]any{"Role": s.Role, "Dept": s.Dept, "DeptName": dn, "Status": s.Status, "Manages": s.Manages, "By": uv(s.By)}
			if s.Status == "active" {
				if now()-s.LastAct > 1800 {
					s.LastIn = now()
				}
				s.LastAct = now()
			}
		}
		js(w, out)
	})
	api("ccaccept", func(u *User, w http.ResponseWriter, r *http.Request) {
		s := x15().Staff[u.ID]
		if s == nil || s.Status != "invited" {
			fail(w, 400, "There is no invitation to answer")
			return
		}
		if in(r)["ok"] == "1" {
			s.Status, s.Updated, s.LastIn, s.LastAct = "active", now(), now(), now()
			ccAudit(u, "accepted the staff invitation", "@"+u.Username, "")
		} else {
			delete(x15().Staff, u.ID)
			ccAudit(u, "declined the staff invitation", "@"+u.Username, "")
		}
		save()
		js(w, okv)
	})
	api("ccstaff", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "staff.view") {
			return
		}
		e := x15()
		full := ccCan(u, "staff.manage")
		me := e.Staff[u.ID]
		rows := []map[string]any{}
		for id, s := range e.Staff {
			if o := S.Users[id]; o != nil {
				if !full && !ccOwner(u) && (me == nil || !has(me.Manages, s.Dept)) {
					continue
				}
				m := uv(id)
				m["Role"], m["Dept"], m["Status"], m["Manages"], m["Invited"], m["LastAct"], m["LastIn"] = s.Role, s.Dept, s.Status, s.Manages, s.Invited, s.LastAct, s.LastIn
				if full {
					m["Perms"], m["Note"], m["Email"] = s.Perms, s.Note, o.Email
				}
				rows = append(rows, m)
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i]["Username"].(string) < rows[j]["Username"].(string) })
		depts := []map[string]any{}
		for _, id := range ccDeptIDs() {
			d := e.Depts[id]
			n := 0
			for _, s := range e.Staff {
				if s.Dept == id && (s.Status == "active" || s.Status == "invited") {
					n++
				}
			}
			m := map[string]any{"ID": d.ID, "Name": d.Name, "Count": n, "Manager": d.Manager}
			if o := S.Users[d.Manager]; o != nil {
				m["ManagerName"] = o.Username
			}
			depts = append(depts, m)
		}
		out := map[string]any{"Staff": rows, "Depts": depts, "Roles": ccRoles, "Perms": ccPerms, "RoleTpl": ccRoleTpl, "DeptTpl": ccDeptTpl, "Full": full}
		if full {
			pend := []map[string]any{}
			for _, p := range e.Pending {
				pend = append(pend, map[string]any{"Email": p.Email, "Dept": p.Dept, "Role": p.Role, "TS": p.TS})
			}
			out["Pending"] = pend
		}
		if ccOwner(u) {
			leg := []map[string]any{}
			for id, o := range S.Users {
				if o.Admin && !ccOwner(o) && e.Staff[id] == nil {
					leg = append(leg, uv(id))
				}
			}
			out["LegacyAdmins"] = leg
		}
		js(w, out)
	})
	api("ccstaffadd", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "staff.invite") {
			return
		}
		b := in(r)
		e := x15()
		dept, role := b["dept"], b["role"]
		if e.Depts[dept] == nil || !has(ccRoles, role) {
			fail(w, 400, "Choose a department and a role")
			return
		}
		if (role == "superadmin" || role == "manager") && !ccOwner(u) {
			fail(w, 403, "Only the Owner can create Super Admins and Department Managers")
			return
		}
		perms := ccParseList(b["perms"], ccPerms)
		for _, p := range perms {
			if !ccCan(u, p) {
				fail(w, 403, "You cannot grant a permission you do not have ("+p+")")
				return
			}
		}
		if !has(perms, "admin.access") {
			perms = append(perms, "admin.access")
		}
		manages := []string{}
		if role == "manager" {
			manages = ccParseList(b["manages"], ccDeptIDs())
			if len(manages) == 0 {
				manages = []string{dept}
			}
		}
		note := advClip(b["note"], 300)
		ident := strings.TrimSpace(b["ident"])
		t := ccFindUser(ident)
		if t == nil {
			l := strings.ToLower(ident)
			if !strings.Contains(l, "@") || rn(l) > 120 {
				fail(w, 404, "No Amlink account with that username. Ask them to sign up first, or invite them by email address.")
				return
			}
			e.Pending[l] = &PendInvite{Email: l, Dept: dept, Role: role, Note: note, By: u.ID, Perms: perms, Manages: manages, TS: now()}
			ccAudit(u, "invited a staff member by email", l, role+" in "+dept)
			save()
			js(w, map[string]any{"Pending": true})
			return
		}
		if ccOwner(t) || t.ID == u.ID {
			fail(w, 400, "That account cannot be added as staff")
			return
		}
		if s := e.Staff[t.ID]; s != nil && s.Status != "revoked" {
			fail(w, 400, "That person is already on the team. Edit them from the staff list.")
			return
		}
		e.Staff[t.ID] = &StaffRec{UID: t.ID, Dept: dept, Role: role, Status: "invited", Note: note, By: u.ID, Perms: perms, Manages: manages, Invited: now(), Updated: now()}
		ccAudit(u, "invited staff member", "@"+t.Username, role+" in "+dept)
		save()
		js(w, map[string]any{"Pending": false})
	})
	api("ccstaffset", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "staff.manage") {
			return
		}
		b := in(r)
		e := x15()
		s := e.Staff[b["id"]]
		t := S.Users[b["id"]]
		if s == nil || t == nil {
			fail(w, 404, "Staff member not found")
			return
		}
		if ccOwner(t) {
			fail(w, 400, "The Owner cannot be changed here")
			return
		}
		if !ccOwner(u) && (s.UID == u.ID || s.Role == "superadmin" || s.Role == "manager") {
			fail(w, 403, "Only the Owner can change this account")
			return
		}
		reason := advClip(b["reason"], 300)
		switch b["op"] {
		case "update":
			role, dept := b["role"], b["dept"]
			if role == "" {
				role = s.Role
			}
			if dept == "" {
				dept = s.Dept
			}
			if !has(ccRoles, role) || e.Depts[dept] == nil {
				fail(w, 400, "Invalid role or department")
				return
			}
			if (role == "superadmin" || role == "manager") && !ccOwner(u) {
				fail(w, 403, "Only the Owner can make Super Admins and Department Managers")
				return
			}
			perms := ccParseList(b["perms"], ccPerms)
			for _, p := range perms {
				if !ccCan(u, p) {
					fail(w, 403, "You cannot grant a permission you do not have ("+p+")")
					return
				}
			}
			if !has(perms, "admin.access") && s.Status == "active" {
				perms = append(perms, "admin.access")
			}
			added, removed := []string{}, []string{}
			for _, p := range perms {
				if !has(s.Perms, p) {
					added = append(added, p)
				}
			}
			for _, p := range s.Perms {
				if !has(perms, p) {
					removed = append(removed, p)
				}
			}
			s.Role, s.Dept, s.Perms = role, dept, perms
			s.Manages = []string{}
			if role == "manager" {
				s.Manages = ccParseList(b["manages"], ccDeptIDs())
				if len(s.Manages) == 0 {
					s.Manages = []string{dept}
				}
			}
			if _, has := b["note"]; has {
				s.Note = advClip(b["note"], 300)
			}
			s.Updated = now()
			ccAudit(u, "changed access for @"+t.Username+" (role "+role+", dept "+dept+")", "+"+strings.Join(added, ",")+" -"+strings.Join(removed, ","), reason)
		case "suspend":
			s.Status, s.Updated = "suspended", now()
			ccAudit(u, "suspended staff access", "@"+t.Username, reason)
		case "reinstate":
			if s.Status != "suspended" {
				fail(w, 400, "Only suspended staff can be reinstated")
				return
			}
			s.Status, s.Updated = "active", now()
			ccAudit(u, "reinstated staff access", "@"+t.Username, reason)
		case "revoke":
			s.Status, s.Perms, s.Manages, s.Updated = "revoked", []string{}, []string{}, now()
			for _, d := range e.Depts {
				if d.Manager == s.UID {
					d.Manager = ""
				}
			}
			ccAudit(u, "revoked staff access", "@"+t.Username, reason)
		case "signout":
			ccSignOut(t.ID)
			ccAudit(u, "signed a staff member out of every device", "@"+t.Username, reason)
		default:
			fail(w, 400, "Not allowed")
			return
		}
		save()
		js(w, okv)
	})
	api("ccdeptsave", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "staff.manage") {
			return
		}
		b := in(r)
		e := x15()
		id := b["id"]
		name := advClip(b["name"], 50)
		if b["del"] == "1" {
			for _, s := range e.Staff {
				if s.Dept == id && s.Status != "revoked" {
					fail(w, 400, "Move or revoke this department's staff first")
					return
				}
			}
			if d := e.Depts[id]; d != nil {
				delete(e.Depts, id)
				ccAudit(u, "deleted department", d.Name, "")
				save()
			}
			js(w, okv)
			return
		}
		d := e.Depts[id]
		if d == nil {
			if rn(name) < 2 {
				fail(w, 400, "Give the department a name")
				return
			}
			id = strings.ToLower(uid()[:8])
			d = &DeptRec{ID: id}
			e.Depts[id] = d
		}
		if rn(name) >= 2 {
			d.Name = name
		}
		if _, has := b["manager"]; has {
			m := b["manager"]
			if m != "" {
				if s := e.Staff[m]; s == nil || s.Status != "active" {
					fail(w, 400, "The manager must be an active staff member")
					return
				}
			}
			d.Manager = m
		}
		ccAudit(u, "updated department", d.Name, "")
		save()
		js(w, okv)
	})

	// ----- tasks -----
	api("cctasks", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "admin.access") {
			return
		}
		mine := r.URL.Query().Get("scope") == "mine"
		l := []*TaskRec{}
		for _, t := range x15().Tasks {
			if !ccTaskVisible(u, t) || (mine && t.Assignee != u.ID) {
				continue
			}
			l = append(l, t)
		}
		rank := map[string]int{"urgent": 0, "high": 1, "normal": 2, "low": 3}
		done := func(t *TaskRec) int {
			if t.Status == "completed" {
				return 1
			}
			return 0
		}
		sort.Slice(l, func(i, j int) bool {
			if done(l[i]) != done(l[j]) {
				return done(l[i]) < done(l[j])
			}
			if rank[l[i].Priority] != rank[l[j].Priority] {
				return rank[l[i].Priority] < rank[l[j].Priority]
			}
			return l[i].TS > l[j].TS
		})
		out := []map[string]any{}
		for _, t := range l {
			if len(out) >= 200 {
				break
			}
			dn := t.Dept
			if d := x15().Depts[t.Dept]; d != nil {
				dn = d.Name
			}
			m := map[string]any{"ID": t.ID, "Title": t.Title, "Desc": t.Desc, "Dept": t.Dept, "DeptName": dn, "Priority": t.Priority, "Status": t.Status, "Due": t.Due, "TS": t.TS, "Upd": t.Upd, "Notes": t.Notes, "Mine": t.Assignee == u.ID,
				"Can": (t.Assignee == u.ID) || (ccCan(u, "tasks.manage") && ccDeptScope(u, t.Dept))}
			if t.Assignee != "" {
				m["Assignee"] = uv(t.Assignee)
			}
			out = append(out, m)
		}
		js(w, map[string]any{"Tasks": out, "CanCreate": ccCan(u, "tasks.manage")})
	})
	api("cctasksave", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "admin.access") {
			return
		}
		b := in(r)
		e := x15()
		stOK := func(s string) bool { return s == "open" || s == "progress" || s == "waiting" || s == "completed" }
		prOK := func(s string) bool { return s == "low" || s == "normal" || s == "high" || s == "urgent" }
		if id := b["id"]; id != "" {
			t := e.Tasks[id]
			if t == nil || !ccTaskVisible(u, t) {
				fail(w, 404, "Task not found")
				return
			}
			manage := ccCan(u, "tasks.manage") && ccDeptScope(u, t.Dept)
			if !manage && t.Assignee != u.ID {
				fail(w, 403, "Access denied. This task is not assigned to you.")
				return
			}
			if st := b["status"]; stOK(st) {
				t.Status = st
			}
			if n := advClip(b["note"], 300); n != "" {
				t.Notes = append(t.Notes, time.Now().UTC().Format("2006-01-02 15:04")+" @"+u.Username+": "+n)
				if len(t.Notes) > 30 {
					t.Notes = t.Notes[len(t.Notes)-30:]
				}
			}
			if manage {
				if v := advClip(b["title"], 100); rn(v) >= 3 {
					t.Title = v
				}
				if _, has := b["desc"]; has {
					t.Desc = advClip(b["desc"], 800)
				}
				if p := b["priority"]; prOK(p) {
					t.Priority = p
				}
				if _, has := b["due"]; has {
					t.Due = advDate(b["due"], false)
				}
				if a, has := b["assignee"]; has {
					if a == "" {
						t.Assignee = ""
					} else if s := e.Staff[a]; s != nil && s.Status == "active" {
						t.Assignee = a
					}
				}
			}
			t.Upd = now()
			save()
			js(w, okv)
			return
		}
		if !ccCan(u, "tasks.manage") {
			fail(w, 403, "Access denied. You cannot create tasks.")
			return
		}
		dept := b["dept"]
		if e.Depts[dept] == nil || !ccDeptScope(u, dept) {
			fail(w, 403, "Access denied. Choose a department you manage.")
			return
		}
		title := advClip(b["title"], 100)
		if rn(title) < 3 {
			fail(w, 400, "Give the task a title")
			return
		}
		pr := b["priority"]
		if !prOK(pr) {
			pr = "normal"
		}
		t := &TaskRec{ID: uid(), Title: title, Desc: advClip(b["desc"], 800), Dept: dept, Priority: pr, Status: "open", By: u.ID, Due: advDate(b["due"], false), TS: now(), Upd: now()}
		if a := b["assignee"]; a != "" {
			if s := e.Staff[a]; s != nil && s.Status == "active" {
				t.Assignee = a
			}
		}
		e.Tasks[t.ID] = t
		if len(e.Tasks) > 5000 {
			for id, x := range e.Tasks {
				if x.Status == "completed" && now()-x.Upd > 90*86400 {
					delete(e.Tasks, id)
				}
			}
		}
		ccAudit(u, "created task", title, "")
		save()
		js(w, okv)
	})
	api("cctaskdel", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "tasks.manage") {
			return
		}
		t := x15().Tasks[in(r)["id"]]
		if t == nil || !ccDeptScope(u, t.Dept) {
			fail(w, 403, "Access denied")
			return
		}
		delete(x15().Tasks, t.ID)
		ccAudit(u, "deleted task", t.Title, "")
		save()
		js(w, okv)
	})

	// ----- users (permission-filtered, paginated) -----
	api("ccusers", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "users.view") {
			return
		}
		all := ccCan(u, "users.view_all")
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		f := r.URL.Query().Get("f")
		l := []*User{}
		for id, o := range S.Users {
			switch f {
			case "banned":
				if !o.Banned {
					continue
				}
			case "verified":
				if !o.Verified {
					continue
				}
			case "admin":
				if !o.Admin {
					continue
				}
			case "staff":
				if x15().Staff[id] == nil {
					continue
				}
			case "online":
				if now()-o.Seen > 120 || o.Hide {
					continue
				}
			}
			if q != "" && !(strings.Contains(strings.ToLower(o.Username), q) || o.ID == q || (all && strings.Contains(strings.ToLower(o.Email), q))) {
				continue
			}
			l = append(l, o)
		}
		sort.Slice(l, func(i, j int) bool {
			if l[i].Seen != l[j].Seen {
				return l[i].Seen > l[j].Seen
			}
			return l[i].ID < l[j].ID
		})
		const per = 25
		p := ccPage(r)
		total := len(l)
		pages := (total + per - 1) / per
		if pages < 1 {
			pages = 1
		}
		if p > pages {
			p = pages
		}
		out := []map[string]any{}
		for i := (p - 1) * per; i < total && i < p*per; i++ {
			o := l[i]
			m := uv(o.ID)
			m["Banned"], m["Seen"], m["Admin"], m["Joined"] = o.Banned, o.Seen, o.Admin, x().Born[o.ID]
			if s := x15().Staff[o.ID]; s != nil && s.Status != "revoked" {
				m["StaffRole"] = s.Role
			}
			if ccOwner(o) {
				m["Owner"] = true
			}
			if all {
				m["Email"], m["Country"] = o.Email, o.Country
			}
			out = append(out, m)
		}
		js(w, map[string]any{"Total": total, "Page": p, "Pages": pages, "List": out, "All": all,
			"CanVerify": ccCan(u, "users.verify"), "CanSuspend": ccCan(u, "users.suspend"), "CanDelete": ccCan(u, "users.delete")})
	})
	api("ccuseract", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		t := S.Users[b["id"]]
		op := b["op"]
		reason := advClip(b["reason"], 300)
		if t == nil {
			fail(w, 404, "User not found")
			return
		}
		need := ""
		switch op {
		case "verify", "unverify":
			need = "users.verify"
		case "suspend", "reinstate":
			need = "users.suspend"
		case "delete":
			need = "users.delete"
		default:
			fail(w, 400, "Not allowed")
			return
		}
		if !ccNeed(u, w, need) {
			return
		}
		if t.ID == u.ID || ccProtected(u, t) {
			fail(w, 403, "Access denied. This account is protected.")
			return
		}
		if (op == "suspend" || op == "delete") && rn(reason) < 3 {
			fail(w, 400, "Please write a short reason")
			return
		}
		switch op {
		case "verify":
			t.Verified = true
			ccAudit(u, "verified account", "@"+t.Username, reason)
		case "unverify":
			t.Verified = false
			ccAudit(u, "removed verification from", "@"+t.Username, reason)
		case "suspend":
			t.Banned = true
			ccAudit(u, "suspended account", "@"+t.Username, reason)
		case "reinstate":
			t.Banned = false
			ccAudit(u, "reinstated account", "@"+t.Username, reason)
		case "delete":
			ccAudit(u, "deleted account", "@"+t.Username, reason)
			ccPurge(t.ID)
		}
		save()
		js(w, okv)
	})

	// ----- moderation -----
	api("ccposts", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "moderation.review") {
			return
		}
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		const per = 20
		p := ccPage(r)
		out := []map[string]any{}
		skip, total := (p-1)*per, 0
		for i := len(S.Posts) - 1; i >= 0; i-- {
			po := S.Posts[i]
			if q != "" {
				un := ""
				if o := S.Users[po.User]; o != nil {
					un = strings.ToLower(o.Username)
				}
				if !strings.Contains(strings.ToLower(po.Text), q) && !strings.Contains(un, q) {
					continue
				}
			}
			total++
			if total > skip && len(out) < per {
				out = append(out, pv(po))
			}
		}
		js(w, map[string]any{"List": out, "Page": p, "Total": total, "More": total > p*per, "CanRemove": ccCan(u, "moderation.remove")})
	})
	api("ccreports", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "moderation.review") {
			return
		}
		rp := []map[string]any{}
		for _, x := range S.Reports {
			if len(rp) >= 200 {
				break
			}
			m := map[string]any{"ID": x.ID, "By": uv(x.By), "Reason": x.Reason, "TS": x.TS}
			if po := fp(x.Post); po != nil {
				m["P"] = pv(po)
			}
			rp = append(rp, m)
		}
		js(w, map[string]any{"List": rp, "CanRemove": ccCan(u, "moderation.remove")})
	})
	api("ccmodact", func(u *User, w http.ResponseWriter, r *http.Request) {
		b := in(r)
		reason := advClip(b["reason"], 300)
		switch b["op"] {
		case "dismiss":
			if !ccNeed(u, w, "moderation.review") {
				return
			}
			keep := S.Reports[:0]
			for _, x := range S.Reports {
				if x.ID != b["id"] {
					keep = append(keep, x)
				}
			}
			S.Reports = keep
			ccAudit(u, "dismissed a report", b["id"], reason)
			save()
			js(w, okv)
		case "remove":
			if !ccNeed(u, w, "moderation.remove") {
				return
			}
			if rn(reason) < 3 {
				fail(w, 400, "Please write a short reason")
				return
			}
			for i, po := range S.Posts {
				if po.ID == b["id"] {
					who := po.User
					if o := S.Users[who]; o != nil && ccProtected(u, o) {
						fail(w, 403, "Access denied. This account is protected.")
						return
					}
					dropFiles(append([]string{po.Media}, po.More...)...)
					if o := x3().PO[po.ID]; o != nil {
						dropFiles(o.Poster)
						delete(x3().PO, po.ID)
					}
					S.Posts = append(S.Posts[:i], S.Posts[i+1:]...)
					keep := S.Reports[:0]
					for _, x := range S.Reports {
						if x.Post != b["id"] {
							keep = append(keep, x)
						}
					}
					S.Reports = keep
					ccAudit(u, "removed a post", b["id"], reason)
					save()
					js(w, okv)
					return
				}
			}
			fail(w, 404, "Post not found")
		default:
			fail(w, 400, "Not allowed")
		}
	})
	api("ccnotice", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "notify.send") {
			return
		}
		if r.Method == http.MethodPost {
			t := strings.TrimSpace(in(r)["text"])
			if rn(t) > 200 {
				fail(w, 400, "Keep it under 200 characters")
				return
			}
			S.Notice = t
			ccAudit(u, "updated the announcement banner (reaches every user)", "", t)
			save()
		}
		js(w, map[string]any{"Notice": S.Notice})
	})

	// ----- audit trail, security centre, platform settings -----
	api("ccaudit", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "audit.view") {
			return
		}
		q := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("q")))
		const per = 50
		p := ccPage(r)
		out := []map[string]any{}
		skip, total := (p-1)*per, 0
		l := x15().Audit
		for i := len(l) - 1; i >= 0; i-- {
			a := l[i]
			if q != "" && !strings.Contains(strings.ToLower(a.Action+" "+a.Target+" "+a.ActorName+" "+a.Reason), q) {
				continue
			}
			total++
			if total > skip && len(out) < per {
				out = append(out, map[string]any{"TS": a.TS, "Actor": a.ActorName, "Role": a.Role, "Action": a.Action, "Target": a.Target, "Reason": a.Reason})
			}
		}
		legacy := []string{}
		if p == 1 && q == "" {
			for i := len(S.Log) - 1; i >= 0 && len(legacy) < 60; i-- {
				legacy = append(legacy, S.Log[i])
			}
		}
		js(w, map[string]any{"List": out, "Page": p, "Total": total, "More": total > p*per, "Legacy": legacy})
	})
	api("ccsecurity", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "security.view") {
			return
		}
		e := x15()
		rows := []map[string]any{}
		for id, s := range e.Staff {
			if S.Users[id] == nil {
				continue
			}
			m := uv(id)
			m["Role"], m["Dept"], m["Status"], m["LastAct"], m["LastIn"], m["Seen"] = s.Role, s.Dept, s.Status, s.LastAct, s.LastIn, S.Users[id].Seen
			rows = append(rows, m)
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i]["LastAct"].(int64) > rows[j]["LastAct"].(int64) })
		ch := []map[string]any{}
		for i := len(e.Audit) - 1; i >= 0 && len(ch) < 40; i-- {
			a := e.Audit[i]
			if strings.Contains(a.Action, "staff") || strings.Contains(a.Action, "access") || strings.Contains(a.Action, "department") {
				ch = append(ch, map[string]any{"TS": a.TS, "Actor": a.ActorName, "Action": a.Action, "Target": a.Target, "Reason": a.Reason})
			}
		}
		active, susp := 0, 0
		for _, s := range e.Staff {
			if s.Status == "active" {
				active++
			} else if s.Status == "suspended" {
				susp++
			}
		}
		js(w, map[string]any{"Staff": rows, "Changes": ch, "Active": active, "Suspended": susp, "Sessions": len(S.Sess)})
	})
	api("ccsettings", func(u *User, w http.ResponseWriter, r *http.Request) {
		if !ccNeed(u, w, "settings.manage") {
			return
		}
		e := x15()
		if r.Method == http.MethodPost {
			b := in(r)
			e.Maint = b["maint"] == "1"
			e.MaintMsg = advClip(b["msg"], 160)
			ccAudit(u, "changed maintenance mode", map[bool]string{true: "ON", false: "OFF"}[e.Maint], "")
			save()
		}
		t0 := time.Now()
		rr := S
		rr.Users, rr.Posts, rr.Msgs = nil, nil, nil
		rest, _ := json.Marshal(rr)
		ms := time.Since(t0).Milliseconds()
		actN := 0
		for _, m := range x14().Act {
			actN += len(m)
		}
		data := map[string]any{"RestBytes": len(rest), "MarshalMs": ms, "Users": len(S.Users), "Posts": len(S.Posts), "Msgs": len(S.Msgs), "ActEntries": actN, "DB": env("DATABASE_URL") != ""}
		js(w, map[string]any{"Maint": e.Maint, "Msg": e.MaintMsg, "Beta": x14().Beta, "BetaCap": x14().BetaCap, "Users": len(S.Users), "Data": data})
	})
}

// =====================================================================
// AMLINK CITY + AMLINK SKY LEGENDS  (additive module; nothing above is changed
// except one new State field, X18, and its use here)
//
// City rooms live in memory only: positions are never written to the database and
// never call save(), so 10 players moving 5 times a second cost the database nothing.
// Avatar, apartment and owned items ARE saved (small, written only on change).
// Hot endpoints take acMu, not the global mu, and are not subject to the 150/min limit
// of api(); they carry their own limits. Lock order is always mu then acMu.
// =====================================================================

type CityItem struct {
	ID  string  `json:"id"`
	X   float64 `json:"x"`
	Z   float64 `json:"z"`
	Rot int     `json:"rot"`
}
type CityTx struct {
	ID    string `json:"id"`
	Item  string `json:"item"`
	Price int    `json:"price"`
	TS    int64  `json:"ts"`
}
type CityProf struct {
	Look  [5]int     `json:"look"` // skin, hair, top, bottom, accessory
	Owned []string   `json:"owned"`
	Wall  int        `json:"wall"`
	Floor int        `json:"floor"`
	Items []CityItem `json:"items"`
	Open  bool       `json:"open"` // friends (mutual follow) may visit the apartment
	Tier  int        `json:"tier"` // 0 studio, 1 loft, 2 penthouse (bigger room, more furniture)
	Tx    []CityTx   `json:"tx"`
	Car   int        `json:"car"` // selected car (0 is the free starter car)
	Char  int        `json:"char"` // selected character (0 Ethan, 1 Marcus, 2 Kai, 3 Maya, 4 Zara)
}
type CityReport struct {
	ID     string `json:"id"`
	By     string `json:"by"`
	Target string `json:"target"`
	Reason string `json:"reason"`
	TS     int64  `json:"ts"`
}
type SkyProf struct {
	XP    int            `json:"xp"`
	Clear map[string]int `json:"clear"`
	Best  map[string]int `json:"best"` // fastest clear in seconds
	Paid  map[string]int `json:"paid"` // UTC day -> rewarded repeatable runs
}
type Ext18 struct {
	City    map[string]*CityProf `json:"city"`
	Sky     map[string]*SkyProf  `json:"sky"`
	Reports []*CityReport        `json:"cityReports"`
	Land    map[string]*CityPlot `json:"cityLand"`
	X2      *CxX2                `json:"cityX2"`
}

func x18() *Ext18 {
	e := &S.X18
	if e.City == nil {
		e.City = map[string]*CityProf{}
	}
	if e.Sky == nil {
		e.Sky = map[string]*SkyProf{}
	}
	if e.Land == nil {
		e.Land = map[string]*CityPlot{}
	}
	return e
}

// ---------- catalog (the server is the only authority on what exists and what it costs) ----------
var (
	acTopP    = [18]int{0, 0, 0, 0, 0, 150, 200, 250, 300, 400, 120, 180, 220, 260, 350, 450, 600, 800}
	acHairP   = [12]int{0, 0, 0, 0, 0, 120, 180, 260, 100, 140, 200, 320}
	acAccP    = [13]int{0, 0, 0, 150, 220, 300, 380, 90, 160, 120, 200, 200, 340}
	acSkinP   = [9]int{0, 0, 0, 0, 0, 0, 150, 250, 400}
	acBottomP = [10]int{0, 0, 0, 0, 0, 0, 80, 120, 200, 300}
	acWallP   = [10]int{0, 0, 80, 120, 160, 220, 140, 200, 260, 320}
	acFloorP  = [10]int{0, 0, 80, 120, 160, 220, 140, 200, 260, 320}
	acHomeP   = [3]int{0, 500, 1500}
	acCarP    = [10]int{0, 200, 350, 500, 700, 900, 1200, 1800, 2600, 4000}
	acFurP    = map[string]int{"sofa": 0, "bed": 0, "lamp": 0, "table": 60, "plant": 40, "tv": 250, "rug": 80, "shelf": 120, "piano": 400,
		"chair": 30, "cactus": 35, "desk": 90, "speaker": 110, "fridge": 150, "clock": 200, "aquarium": 300, "fireplace": 350, "arcade": 450}
)

// acPrice returns the Ran Coin price of an item id such as "top:7" or "fur:tv", and whether the id exists.
func acPrice(id string) (int, bool) {
	k, v, found := strings.Cut(id, ":")
	if !found {
		return 0, false
	}
	n, err := strconv.Atoi(v)
	switch k {
	case "char":
		if err == nil && n >= 0 && n < len(cxCharP) {
			return cxCharP[n], true
		}
	case "skin":
		if err == nil && n >= 0 && n < len(acSkinP) {
			return acSkinP[n], true
		}
	case "bottom":
		if err == nil && n >= 0 && n < len(acBottomP) {
			return acBottomP[n], true
		}
	case "car":
		if err == nil && n >= 0 && n < len(acCarP) {
			return acCarP[n], true
		}
	case "top":
		if err == nil && n >= 0 && n < len(acTopP) {
			return acTopP[n], true
		}
	case "hair":
		if err == nil && n >= 0 && n < len(acHairP) {
			return acHairP[n], true
		}
	case "acc":
		if err == nil && n >= 0 && n < len(acAccP) {
			return acAccP[n], true
		}
	case "wall":
		if err == nil && n >= 0 && n < len(acWallP) {
			return acWallP[n], true
		}
	case "floor":
		if err == nil && n >= 0 && n < len(acFloorP) {
			return acFloorP[n], true
		}
	case "home":
		if err == nil && n >= 0 && n < len(acHomeP) {
			return acHomeP[n], true
		}
	case "fur":
		if p, ok := acFurP[v]; ok {
			return p, true
		}
	}
	return 0, false
}

// acOwns: free items are always owned; priced items need a purchase record.
func acOwns(p *CityProf, id string) bool {
	price, ok := acPrice(id)
	return ok && (price == 0 || has(p.Owned, id))
}

var acLookKinds = [5]string{"skin", "hair", "top", "bottom", "acc"}

// acProf returns the saved profile, creating the starter avatar and starter apartment. Call with mu held.
func acProf(id string) *CityProf {
	e := x18()
	p := e.City[id]
	if p == nil {
		p = &CityProf{Look: [5]int{1, 1, 0, 0, 0}, Items: []CityItem{{"fur:sofa", -3, -3, 0}, {"fur:bed", 3, -3, 0}}}
		e.City[id] = p
	}
	return p
}

// ---------- auth shared by the high-frequency endpoints ----------
type acWho struct {
	ID, Name string
	Admin    bool
	Blocked  []string
	Follow   []string
}

func acAuth(w http.ResponseWriter, r *http.Request) *acWho {
	mu.Lock()
	defer mu.Unlock()
	tok := r.Header.Get("X-Token")
	u := S.Users[S.Sess[tok]]
	if u == nil {
		fail(w, 401, "Please log in")
		return nil
	}
	if ts, k := S.SessTS[tok]; k && now()-ts > 2592000 {
		fail(w, 401, "Session expired")
		return nil
	}
	if u.Banned {
		fail(w, 403, "This account is banned")
		return nil
	}
	u.Seen = now()
	name := u.Username
	if name == "" {
		name = "Player" // never fall back to a real name or email
	}
	return &acWho{ID: u.ID, Name: name, Admin: u.Admin, Blocked: append([]string(nil), u.Blocked...), Follow: append([]string(nil), u.Following...)}
}
func acBody(w http.ResponseWriter, r *http.Request, v any) bool {
	if r.Method != "POST" {
		fail(w, 405, "POST only")
		return false
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(v) != nil {
		fail(w, 400, "Bad request")
		return false
	}
	return true
}
func acClamp(v, lo, hi float64) float64 {
	if v != v || math.IsInf(v, 0) {
		return 0
	}
	return math.Max(lo, math.Min(hi, v))
}
func acR2(v float64) float64 { return math.Round(v*100) / 100 }

// ---------- live rooms (memory only) ----------
const acCap = 15 // real players per lobby (NPCs do not count)

type acPlayer struct {
	ID, Name, Zone         string
	X, Z, R, Half, Y       float64
	A, Emote, Say          int
	EAt, SAt               int64 // ms
	Last, LastEmote, LastS int64 // ms
	Seen                   int64 // seconds
	Look                   [5]int
	Car                    int
	Blocked                []string
	Eq, Fc                 int   // held item (1 = toy blaster) and shot counter
	LastFire               int64 // ms
	Char                   int   // chosen character
	Dmg                    int   // stun damage taken: 0 = fine, 100 = knocked out
	Down, HurtAt           int64 // ms: respawn time, last time hurt
	Resp                   bool  // tell the client it was respawned
}
type acRoom struct {
	ID string
	P  map[string]*acPlayer
}

var (
	acMu     sync.Mutex
	acRooms  = map[string]*acRoom{}
	acWhere  = map[string]string{} // user id -> room id
	acLastRp = map[string]int64{}  // user id -> last report time (guarded by mu)
)

// door positions outside; a player must be near one to go in
var acDoors = map[string][2]float64{"mall": {-34, -13}, "cafe": {30, -15}, "show": {36, 17}, "apt": {0, -36}, "gear": {-60, -15}}

func acTierHalf(t int) float64 {
	switch t {
	case 1:
		return 10
	case 2:
		return 13
	}
	return 7
}

// acHalf is the half-size of the walkable square for a zone; apartments use the owner's home size.
func acHalf(zone string, half float64) float64 {
	if zone == "out" {
		return 540
	}
	if strings.HasPrefix(zone, "apt:") {
		if half > 0 {
			return half
		}
		return 7
	}
	if cxVil(zone) || strings.HasPrefix(zone, "co:") || cxBanditZone(zone) {
		return 10
	}
	return 14
}

// acCount counts people already in a place: apartments are shared across rooms, other places are per room.
func acCount(zone string, rm *acRoom, global bool, skip string) int {
	n := 0
	if global {
		for _, r2 := range acRooms {
			for _, q := range r2.P {
				if q.Zone == zone && q.ID != skip {
					n++
				}
			}
		}
		return n
	}
	for _, q := range rm.P {
		if q.Zone == zone && q.ID != skip {
			n++
		}
	}
	return n
}
func acLeaveLocked(id string) {
	if rid, ok := acWhere[id]; ok {
		if rm := acRooms[rid]; rm != nil {
			delete(rm.P, id)
			if len(rm.P) == 0 {
				delete(acRooms, rid)
			}
		}
		delete(acWhere, id)
	}
}
func acCode(s string) (string, bool) {
	s = strings.ToUpper(strings.TrimSpace(s))
	if s == "" {
		return "", true
	}
	o := make([]byte, 0, 8)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			o = append(o, c)
		}
	}
	if len(o) < 3 || len(o) > 8 {
		return "", false
	}
	return string(o), true
}

func acJoinH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		Code string `json:"code"`
	}
	if !acBody(w, r, &b) {
		return
	}
	code, okc := acCode(b.Code)
	if !okc {
		fail(w, 400, "A room code is 3 to 8 letters or numbers")
		return
	}
	mu.Lock()
	prof := acProf(who.ID)
	look, car, char := prof.Look, prof.Car, prof.Char
	mu.Unlock()
	acMu.Lock()
	defer acMu.Unlock()
	acLeaveLocked(who.ID)
	var rm *acRoom
	if code != "" {
		rid := "c:" + code
		rm = acRooms[rid]
		if rm == nil {
			rm = &acRoom{ID: rid, P: map[string]*acPlayer{}}
			acRooms[rid] = rm
		}
	} else {
		ids := []string{}
		for id := range acRooms {
			if strings.HasPrefix(id, "p:") {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		for _, id := range ids {
			if len(acRooms[id].P) < acCap {
				rm = acRooms[id]
				break
			}
		}
		if rm == nil {
			n := 1
			for acRooms["p:"+strconv.Itoa(n)] != nil {
				n++
			}
			rm = &acRoom{ID: "p:" + strconv.Itoa(n), P: map[string]*acPlayer{}}
			acRooms[rm.ID] = rm
		}
	}
	if len(rm.P) >= acCap {
		fail(w, 409, "This room is full (15 players)")
		return
	}
	k := len(rm.P)
	p := &acPlayer{ID: who.ID, Name: who.Name, Zone: "out", X: float64(k%5-2) * 2, Z: 8 + float64(k/5)*2, Emote: -1, Say: -1, Last: time.Now().UnixMilli(), Seen: now(), Look: look, Car: car, Char: char, Blocked: who.Blocked}
	rm.P[who.ID] = p
	acWhere[who.ID] = rm.ID
	js(w, map[string]any{"room": rm.ID, "code": code, "cap": acCap, "me": who.ID, "x": p.X, "z": p.Z, "zone": p.Zone, "n": len(rm.P)})
}

type acOut struct {
	ID string  `json:"id"`
	N  string  `json:"n"`
	X  float64 `json:"x"`
	Z  float64 `json:"z"`
	R  float64 `json:"r"`
	A  int     `json:"a"`
	E  int     `json:"e"`
	S  int     `json:"s"`
	L  [5]int  `json:"l"`
	Y  float64 `json:"y"`
	W  int     `json:"w"` // wanted level, shown to others so they can react to an active incident
	Q  int     `json:"q"` // 1 when holding the toy blaster
	F  int     `json:"f"` // shot counter, so others can show the light pulses
	H  int     `json:"hp"` // health 0-100 (0 = knocked out)
	C  int     `json:"c"`  // character
}

func acSyncH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		X float64 `json:"x"`
		Z float64 `json:"z"`
		R float64 `json:"r"`
		A int     `json:"a"`
		Y float64 `json:"y"`
	}
	if !acBody(w, r, &b) {
		return
	}
	acMu.Lock()
	defer acMu.Unlock()
	rm := acRooms[acWhere[who.ID]]
	var me *acPlayer
	if rm != nil {
		me = rm.P[who.ID]
	}
	if me == nil {
		fail(w, 404, "Join the city first")
		return
	}
	ms := time.Now().UnixMilli()
	var fix map[string]float64
	if ms-me.Last >= 90 && me.Dmg < 100 { // at most ~11 applied updates per second; a knocked-out player stays put
		dt := math.Min(float64(ms-me.Last)/1000, 2)
		lim := acHalf(me.Zone, me.Half)
		x, z := acClamp(b.X, -lim, lim), acClamp(b.Z, -lim, lim)
		driving := b.A >= 10 && me.Zone == "out" // a car is allowed to move faster than a walker
		spd := 9.5
		if driving {
			spd = 34
		}
		if math.Hypot(x-me.X, z-me.Z) > spd*math.Max(dt, 0.35)+3 { // generous slack so lag bursts never snap an honest player back // faster than the game allows: snap back
			fix = map[string]float64{"x": me.X, "z": me.Z}
		} else {
			me.X, me.Z, me.R = x, z, acClamp(b.R, -7, 7)
			me.Y = acClamp(b.Y, 0, 4)
			if driving {
				me.A = 10 + me.Car // the server decides which car you drive: only one you own
			} else if b.A >= 0 && b.A <= 5 { // 0 idle, 1 walk, 2 run, 3 squat, 4 jump, 5 swim
				me.A = b.A
			}
		}
		me.Last = ms
	}
	if me.Dmg >= 100 && fix == nil {
		fix = map[string]float64{"x": me.X, "z": me.Z}
	}
	me.Seen = now()
	me.Blocked = who.Blocked
	out := make([]acOut, 0, acCap)
	pool := rm.P
	if strings.HasPrefix(me.Zone, "apt:") { // a home is one shared place: visitors from any room see each other
		pool = map[string]*acPlayer{}
		for _, r2 := range acRooms {
			for id, q := range r2.P {
				if q.Zone == me.Zone {
					pool[id] = q
				}
			}
		}
	}
	for id, q := range pool {
		if id == who.ID || q.Zone != me.Zone || has(me.Blocked, id) || has(q.Blocked, who.ID) {
			continue
		}
		e, s := q.Emote, q.Say
		if ms-q.EAt > 4000 {
			e = -1
		}
		if ms-q.SAt > 5000 {
			s = -1
		}
		out = append(out, acOut{id, q.Name, acR2(q.X), acR2(q.Z), acR2(q.R), q.A, e, s, q.Look, acR2(q.Y), cxLive[id], q.Eq, q.Fc, 100 - q.Dmg, q.Char})
	}
	res := map[string]any{"t": ms, "fix": fix, "n": len(rm.P), "here": len(out) + 1, "p": out, "xv": cxVerN, "hp": 100 - me.Dmg}
	if me.Resp {
		me.Resp = false
		res["rz"] = "out"
		res["fix"] = map[string]float64{"x": me.X, "z": me.Z}
	}
	js(w, res)
}

func acEmoteH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		E int `json:"e"`
		S int `json:"s"`
	}
	b.E, b.S = -1, -1
	if !acBody(w, r, &b) {
		return
	}
	acMu.Lock()
	defer acMu.Unlock()
	rm := acRooms[acWhere[who.ID]]
	if rm == nil || rm.P[who.ID] == nil {
		fail(w, 404, "Join the city first")
		return
	}
	p := rm.P[who.ID]
	ms := time.Now().UnixMilli()
	if b.E >= 0 && b.E < 8 && ms-p.LastEmote >= 1000 { // preset emotes only, 1 per second
		p.Emote, p.EAt, p.LastEmote = b.E, ms, ms
	}
	if b.S >= 0 && b.S < 10 && ms-p.LastS >= 2000 { // preset quick-chat phrases only, 1 per 2 seconds
		p.Say, p.SAt, p.LastS = b.S, ms, ms
	}
	js(w, map[string]bool{"ok": true})
}

func acZoneH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		Zone string `json:"zone"`
	}
	if !acBody(w, r, &b) {
		return
	}
	z := b.Zone
	owner := ""
	half := 0.0
	if strings.HasPrefix(z, "apt:") {
		owner = z[4:]
		if owner == "" {
			fail(w, 400, "Unknown place")
			return
		}
	} else if z != "out" && z != "mall" && z != "cafe" && z != "show" && z != "gear" && !cxVil(z) && !cxCoZone(z) && !cxBanditZone(z) && !acPub[z] {
		fail(w, 400, "Unknown place")
		return
	}
	if owner != "" && owner != who.ID { // visiting a friend: they must allow it
		mu.Lock()
		o := S.Users[owner]
		allowed := o != nil && !o.Banned && !has(who.Blocked, owner) && !has(o.Blocked, who.ID) &&
			(acProf(owner).Open || (has(who.Follow, owner) && has(o.Following, who.ID)))
		if allowed {
			half = acTierHalf(acProf(owner).Tier)
		}
		mu.Unlock()
		if !allowed {
			fail(w, 403, "You can't visit this apartment")
			return
		}
	} else if owner != "" {
		mu.Lock()
		half = acTierHalf(acProf(who.ID).Tier)
		mu.Unlock()
	}
	if cxCoZone(z) {
		mu.Lock()
		open := cxPlotEnterable(z)
		mu.Unlock()
		if !open {
			fail(w, 404, "This building is closed")
			return
		}
	}
	acMu.Lock()
	defer acMu.Unlock()
	rm := acRooms[acWhere[who.ID]]
	if rm == nil || rm.P[who.ID] == nil {
		fail(w, 404, "Join the city first")
		return
	}
	p := rm.P[who.ID]
	if p.Dmg >= 100 {
		fail(w, 400, "You are knocked out")
		return
	}
	if p.A >= 10 && z != "out" {
		fail(w, 400, "Get out of your car first")
		return
	}
	if z == "out" {
		if p.Zone == "out" {
			js(w, map[string]any{"zone": "out", "x": p.X, "z": p.Z})
			return
		}
		d := acDoors["apt"]
		off := 3.0
		for k, v := range acDoors { // leaving a building puts you at its own door
			if p.Zone == k || ((strings.HasPrefix(p.Zone, "apt:") || acPub[p.Zone]) && k == "apt") {
				d = v
				if k == "show" {
					off = -3 // the showroom faces the plaza (north)
				}
			}
		}
		if cxCoZone(p.Zone) {
			d = cxCoDoor(p.Zone)
			off = 3
		}
		p.Zone, p.X, p.Z, p.A, p.Half = "out", d[0], d[1]+off, 0, 0
	} else {
		door := z
		if owner != "" {
			door = "apt"
		}
		d := acDoors[door]
		if cxCoZone(z) {
			d = cxCoDoor(z)
		}
		if !acEnterOK(z, p, d) { // you must be at the door
			fail(w, 400, "Walk up to the door first")
			return
		}
		if acCount(z, rm, owner != "", who.ID) >= acCapFor(z) { // every home / place holds 10 players (the lobby holds 30)
			fail(w, 409, "This place is full (10 players). Try again in a moment")
			return
		}
		p.Zone, p.X, p.Z, p.A, p.Half = z, 0, acHalf(z, half)-2, 0, half
	}
	p.Y = 0
	p.Last = time.Now().UnixMilli()
	js(w, map[string]any{"zone": p.Zone, "x": p.X, "z": p.Z})
}

func acLeaveH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	acMu.Lock()
	acLeaveLocked(who.ID)
	acMu.Unlock()
	js(w, map[string]bool{"ok": true})
}

// ---------- saved profile, apartment, store ----------
func acMeView(id string, u *User) map[string]any {
	p := acProf(id)
	tx := p.Tx
	if len(tx) > 20 {
		tx = tx[len(tx)-20:]
	}
	coins := gpf(id).Coins
	if u != nil && u.Admin {
		coins = 999999
	}
	return map[string]any{"look": p.Look, "owned": p.Owned, "wall": p.Wall, "floor": p.Floor, "items": p.Items, "open": p.Open, "tier": p.Tier, "tx": tx, "coins": coins, "me": id, "car": p.Car, "char": p.Char}
}
func acMeH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	js(w, acMeView(who.ID, S.Users[who.ID]))
}
func acLookH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		Look []int `json:"look"`
	}
	if !acBody(w, r, &b) {
		return
	}
	if len(b.Look) != 5 {
		fail(w, 400, "Bad avatar")
		return
	}
	mu.Lock()
	p := acProf(who.ID)
	var nl [5]int
	for i := 0; i < 5; i++ {
		id := acLookKinds[i] + ":" + strconv.Itoa(b.Look[i])
		if !acOwns(p, id) {
			mu.Unlock()
			fail(w, 403, "You don't own that item")
			return
		}
		nl[i] = b.Look[i]
	}
	p.Look = nl
	save()
	v := acMeView(who.ID, S.Users[who.ID])
	mu.Unlock()
	acMu.Lock()
	if rm := acRooms[acWhere[who.ID]]; rm != nil && rm.P[who.ID] != nil {
		rm.P[who.ID].Look = nl
	}
	acMu.Unlock()
	js(w, v)
}
// ---- land, businesses and the in-game account ----
// Everything that moves coins happens here, under the global lock: the client only asks.
type CityPlot struct {
	Owner string `json:"owner"`
	Biz   int    `json:"biz"`   // 0 = empty lot, otherwise an index into acBiz
	Since int64  `json:"since"` // unix seconds income was last collected
	Paid  int    `json:"paid"`  // coins spent on the land and building; selling returns 60%
}
type acPlotDef struct {
	ID    string
	X, Z  float64
	Price int
}

var acBiz = []struct {
	Name       string
	Cost, Rate int // Rate = coins earned per hour
}{{"", 0, 0}, {"Cafe", 300, 20}, {"Shop", 600, 50}, {"Arcade", 1100, 110}, {"Hotel", 2400, 280}, {"Cinema", 4000, 520}}

const acMaxPlots = 4         // plots one player may own
const acIncomeCap = 8 * 3600 // seconds of income that can pile up before it is collected

// 18 plots, 14x14 each: 10 in the Business Park and 8 in the West Estates.
var acPlots = func() []acPlotDef {
	var l []acPlotDef
	for i, x := range []float64{-60, -40, -20, 0, 20} {
		l = append(l, acPlotDef{"p" + strconv.Itoa(i+1), x, -148, 700 + i*100})
		l = append(l, acPlotDef{"p" + strconv.Itoa(i+6), x, -172, 600 + i*100})
	}
	for r, z := range []float64{-95, -70, -45, -20} {
		for c, x := range []float64{-165, -143} {
			l = append(l, acPlotDef{"p" + strconv.Itoa(11+r*2+c), x, z, 300 + r*50 + c*25})
		}
	}
	return l
}()

func acPlotDefOf(id string) *acPlotDef {
	for i := range acPlots {
		if acPlots[i].ID == id {
			return &acPlots[i]
		}
	}
	return nil
}
func acPending(p *CityPlot) int {
	if p.Biz <= 0 || p.Biz >= len(acBiz) {
		return 0
	}
	el := now() - p.Since
	if el < 0 {
		el = 0
	}
	if el > acIncomeCap {
		el = acIncomeCap
	}
	return int(el) * acBiz[p.Biz].Rate / 3600
}
func acLogTx(id, item string, price int) { // price > 0 is money spent, price < 0 is money earned
	p := acProf(id)
	p.Tx = append(p.Tx, CityTx{uid(), item, price, now()})
	if len(p.Tx) > 60 {
		p.Tx = p.Tx[len(p.Tx)-60:]
	}
}

// acLandPayload is the plot list plus the caller's account. The caller holds mu.
func acLandPayload(id string, got int) map[string]any {
	e := x18()
	list := make([]map[string]any, 0, len(acPlots))
	for _, d := range acPlots {
		m := map[string]any{"id": d.ID, "x": d.X, "z": d.Z, "price": d.Price}
		if p := e.Land[d.ID]; p != nil {
			name := "Player"
			if u := S.Users[p.Owner]; u != nil && u.Username != "" {
				name = u.Username
			}
			m["owner"], m["ownerName"], m["biz"] = p.Owner, name, p.Biz
			if p.Owner == id {
				m["pend"], m["paid"] = cxPendX(d.ID, p)+cxBizOf(d.ID).Till, p.Paid
			}
		}
		list = append(list, m)
	}
	return map[string]any{"plots": list, "me": acMeView(id, S.Users[id]), "got": got}
}
func acLandH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	js(w, acLandPayload(who.ID, 0))
}
func acLandBuyH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		ID string `json:"id"`
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	d, e := acPlotDefOf(b.ID), x18()
	if d == nil {
		fail(w, 404, "No such plot")
		return
	}
	if e.Land[d.ID] != nil {
		fail(w, 409, "Someone already owns this plot")
		return
	}
	n := 0
	for _, p := range e.Land {
		if p.Owner == who.ID {
			n++
		}
	}
	if n >= acMaxPlots {
		fail(w, 400, "You can own up to "+strconv.Itoa(acMaxPlots)+" plots")
		return
	}
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), d.Price) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	paid := d.Price
	if u.Admin {
		paid = 0
	}
	e.Land[d.ID] = &CityPlot{Owner: who.ID, Since: now(), Paid: paid}
	ledger(who.ID, spentAmt(u, d.Price), "city", "Amlink City land "+d.ID)
	acLogTx(who.ID, "land:"+d.ID, d.Price)
	save()
	js(w, acLandPayload(who.ID, 0))
}
func acLandBuildH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		ID  string `json:"id"`
		Biz int    `json:"biz"`
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	p := x18().Land[b.ID]
	if p == nil || p.Owner != who.ID {
		fail(w, 403, "That isn't your plot")
		return
	}
	if b.Biz <= p.Biz || b.Biz >= len(acBiz) {
		fail(w, 400, "Pick a bigger business")
		return
	}
	u, g := S.Users[who.ID], gpf(who.ID)
	cxSettle(b.ID, p)
	if c := cxTake(b.ID); c > 0 { // pay out what the old business earned before it is replaced
		g.Coins += c
		ledger(who.ID, c, "city", "Amlink City business income "+b.ID)
		acLogTx(who.ID, "income:"+b.ID, -c)
	}
	p.Since = now()
	cost := acBiz[b.Biz].Cost - acBiz[p.Biz].Cost
	if !spendCoins(u, g, cost) {
		save()
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	p.Biz = b.Biz
	if !u.Admin {
		p.Paid += cost
	}
	ledger(who.ID, spentAmt(u, cost), "city", "Amlink City built "+acBiz[b.Biz].Name+" on "+b.ID)
	acLogTx(who.ID, "build:"+b.ID, cost)
	save()
	js(w, acLandPayload(who.ID, 0))
}
func acLandCollectH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		ID string `json:"id"` // a plot id, or "all"
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	total := 0
	for id, p := range x18().Land {
		if p.Owner != who.ID || (b.ID != "all" && b.ID != id) {
			continue
		}
		cxSettle(id, p)
		total += cxTake(id)
		p.Since = now()
	}
	if total <= 0 {
		fail(w, 400, "Nothing to collect yet")
		return
	}
	gpf(who.ID).Coins += total
	ledger(who.ID, total, "city", "Amlink City business income")
	acLogTx(who.ID, "income", -total)
	save()
	js(w, acLandPayload(who.ID, total))
}
func acLandSellH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		ID string `json:"id"`
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	e := x18()
	p := e.Land[b.ID]
	if p == nil || p.Owner != who.ID {
		fail(w, 403, "That isn't your plot")
		return
	}
	cxSettle(b.ID, p)
	back := p.Paid*60/100 + cxTake(b.ID)
	delete(e.Land, b.ID)
	cxPlotGone(b.ID)
	if back > 0 {
		gpf(who.ID).Coins += back
		ledger(who.ID, back, "city", "Amlink City sold plot "+b.ID)
		acLogTx(who.ID, "sell:"+b.ID, -back)
	}
	save()
	js(w, acLandPayload(who.ID, back))
}

// acCarH selects which owned car you drive.
func acCarH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		Car int `json:"car"`
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	p := acProf(who.ID)
	if !acOwns(p, "car:"+strconv.Itoa(b.Car)) {
		mu.Unlock()
		fail(w, 403, "You don't own that car")
		return
	}
	p.Car = b.Car
	save()
	v := acMeView(who.ID, S.Users[who.ID])
	mu.Unlock()
	acMu.Lock()
	if rm := acRooms[acWhere[who.ID]]; rm != nil && rm.P[who.ID] != nil {
		rm.P[who.ID].Car = b.Car
	}
	acMu.Unlock()
	js(w, v)
}
func acAptH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		Wall  int        `json:"wall"`
		Floor int        `json:"floor"`
		Open  bool       `json:"open"`
		Tier  int        `json:"tier"`
		Items []CityItem `json:"items"`
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	p := acProf(who.ID) // the profile is looked up by the logged-in id only: nobody can edit another apartment
	if !acOwns(p, "wall:"+strconv.Itoa(b.Wall)) || !acOwns(p, "floor:"+strconv.Itoa(b.Floor)) {
		fail(w, 403, "You don't own that style")
		return
	}
	if !acOwns(p, "home:"+strconv.Itoa(b.Tier)) {
		fail(w, 403, "You don't own that home size")
		return
	}
	if len(b.Items) > 16+8*b.Tier {
		fail(w, 400, "This home holds up to "+strconv.Itoa(16+8*b.Tier)+" items")
		return
	}
	lim := acTierHalf(b.Tier) - 1
	count := map[string]int{}
	items := make([]CityItem, 0, len(b.Items))
	for _, it := range b.Items {
		if !strings.HasPrefix(it.ID, "fur:") || !acOwns(p, it.ID) {
			fail(w, 403, "You don't own that furniture")
			return
		}
		count[it.ID]++
		if count[it.ID] > 3+b.Tier {
			fail(w, 400, "Too many of one item")
			return
		}
		items = append(items, CityItem{it.ID, acR2(acClamp(it.X, -lim, lim)), acR2(acClamp(it.Z, -lim, lim)), ((it.Rot % 4) + 4) % 4})
	}
	p.Wall, p.Floor, p.Open, p.Items, p.Tier = b.Wall, b.Floor, b.Open, items, b.Tier
	save()
	js(w, acMeView(who.ID, S.Users[who.ID]))
}
func acAptViewH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	owner := r.URL.Query().Get("owner")
	mu.Lock()
	defer mu.Unlock()
	o := S.Users[owner]
	if o == nil || o.Banned {
		fail(w, 404, "Apartment not found")
		return
	}
	if owner != who.ID && (has(who.Blocked, owner) || has(o.Blocked, who.ID) || !(acProf(owner).Open || (has(who.Follow, owner) && has(o.Following, who.ID)))) {
		fail(w, 403, "You can't visit this apartment")
		return
	}
	p := acProf(owner)
	name := o.Username
	if name == "" {
		name = "Player"
	}
	js(w, map[string]any{"owner": owner, "name": name, "wall": p.Wall, "floor": p.Floor, "tier": p.Tier, "items": p.Items})
}
// acHomesH lists the homes you may visit (friends, plus anyone who opened their home) with how many people are inside.
func acHomesH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	type home struct {
		ID, Name   string
		Tier, Here int
		Friend     bool
	}
	list := []home{}
	mu.Lock()
	for id, p := range x18().City {
		o := S.Users[id]
		if id == who.ID || o == nil || o.Banned || has(who.Blocked, id) || has(o.Blocked, who.ID) {
			continue
		}
		fr := has(who.Follow, id) && has(o.Following, who.ID)
		if !p.Open && !fr {
			continue
		}
		name := o.Username
		if name == "" {
			name = "Player"
		}
		list = append(list, home{ID: id, Name: name, Tier: p.Tier, Friend: fr})
	}
	mu.Unlock()
	sort.Slice(list, func(i, j int) bool {
		if list[i].Friend != list[j].Friend {
			return list[i].Friend
		}
		return list[i].Name < list[j].Name
	})
	if len(list) > 40 {
		list = list[:40]
	}
	acMu.Lock()
	for i := range list {
		list[i].Here = acCount("apt:"+list[i].ID, nil, true, "")
	}
	acMu.Unlock()
	out := make([]map[string]any, 0, len(list))
	for _, h := range list {
		out = append(out, map[string]any{"id": h.ID, "name": h.Name, "tier": h.Tier, "here": h.Here, "friend": h.Friend})
	}
	js(w, out)
}
func acBuyH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		Item string `json:"item"`
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	price, ok := acPrice(b.Item)
	if !ok || price <= 0 {
		fail(w, 400, "That item isn't for sale")
		return
	}
	p := acProf(who.ID)
	if has(p.Owned, b.Item) { // checked and written under one lock: no duplicate purchase can be processed
		fail(w, 409, "You already own this")
		return
	}
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), price) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	p.Owned = append(p.Owned, b.Item)
	ledger(who.ID, spentAmt(u, price), "city", "Amlink City item "+b.Item)
	p.Tx = append(p.Tx, CityTx{uid(), b.Item, price, now()})
	if len(p.Tx) > 60 {
		p.Tx = p.Tx[len(p.Tx)-60:]
	}
	save()
	js(w, acMeView(who.ID, u))
}
func acReportH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		ID     string `json:"id"`
		Reason string `json:"reason"`
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	if S.Users[b.ID] == nil || b.ID == who.ID {
		fail(w, 400, "Invalid player")
		return
	}
	if now()-acLastRp[who.ID] < 10 {
		fail(w, 429, "Please wait a few seconds between reports")
		return
	}
	acLastRp[who.ID] = now()
	why := strings.TrimSpace(strings.ToValidUTF8(b.Reason, ""))
	if rs := []rune(why); len(rs) > 200 {
		why = string(rs[:200])
	}
	e := x18()
	e.Reports = append(e.Reports, &CityReport{uid(), who.ID, b.ID, why, now()})
	if len(e.Reports) > 500 {
		e.Reports = e.Reports[len(e.Reports)-500:]
	}
	save()
	js(w, map[string]bool{"ok": true})
}
func acReportsH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	if !who.Admin {
		fail(w, 403, "Admins only")
		return
	}
	mu.Lock()
	defer mu.Unlock()
	js(w, x18().Reports)
}

// ---------- Sky Legends: gameplay runs in the browser; the server decides what a run is worth ----------
type skM struct {
	MinSec, MaxKills, MaxGems, XP, Coins int
	Need                                 string
	Rep                                  bool
}

var skMissions = map[string]skM{
	"tutorial": {20, 3, 3, 40, 20, "", false},
	"crystals": {35, 4, 12, 80, 40, "tutorial", false},
	"ruins":    {45, 8, 6, 120, 60, "crystals", false},
	"boss":     {50, 1, 0, 300, 150, "ruins", false},
	"trial":    {40, 20, 10, 60, 25, "boss", true},
}

type skRun struct {
	User, Mission string
	TS            int64
}

var skRuns = map[string]skRun{} // guarded by mu

func skProf(id string) *SkyProf {
	e := x18()
	p := e.Sky[id]
	if p == nil {
		p = &SkyProf{}
		e.Sky[id] = p
	}
	if p.Clear == nil {
		p.Clear = map[string]int{}
	}
	if p.Best == nil {
		p.Best = map[string]int{}
	}
	if p.Paid == nil {
		p.Paid = map[string]int{}
	}
	return p
}
func skLevel(xp int) int { return int(math.Min(10, math.Sqrt(float64(xp)/60)+1)) }
func skAbil(level int) []string {
	a := []string{"dash"}
	if level >= 2 {
		a = append(a, "whirl")
	}
	if level >= 4 {
		a = append(a, "bolt")
	}
	if level >= 6 {
		a = append(a, "heal")
	}
	return a
}
func skView(id string) map[string]any {
	p := skProf(id)
	lv := skLevel(p.XP)
	day := time.Now().UTC().Format("2006-01-02")
	return map[string]any{"xp": p.XP, "level": lv, "abilities": skAbil(lv), "clear": p.Clear, "best": p.Best, "paidToday": p.Paid[day], "coins": gpf(id).Coins}
}
func skAuthed(w http.ResponseWriter, r *http.Request, post bool) (*acWho, bool) {
	who := acAuth(w, r)
	if who == nil {
		return nil, false
	}
	if post && r.Method != "POST" {
		fail(w, 405, "POST only")
		return nil, false
	}
	return who, true
}
func skMeH(w http.ResponseWriter, r *http.Request) {
	who, ok := skAuthed(w, r, false)
	if !ok {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	js(w, skView(who.ID))
}
func skStartH(w http.ResponseWriter, r *http.Request) {
	who, ok := skAuthed(w, r, true)
	if !ok {
		return
	}
	var b struct {
		Mission string `json:"mission"`
	}
	if !acBody(w, r, &b) {
		return
	}
	m, found := skMissions[b.Mission]
	mu.Lock()
	defer mu.Unlock()
	if !found {
		fail(w, 400, "Unknown mission")
		return
	}
	p := skProf(who.ID)
	if m.Need != "" && p.Clear[m.Need] == 0 {
		fail(w, 403, "Finish the earlier mission first")
		return
	}
	for t, run := range skRuns { // one live run per player; drop stale ones
		if run.User == who.ID || now()-run.TS > 7200 {
			delete(skRuns, t)
		}
	}
	tok := uid() + uid()
	skRuns[tok] = skRun{who.ID, b.Mission, now()}
	js(w, map[string]any{"tok": tok, "level": skLevel(p.XP), "abilities": skAbil(skLevel(p.XP))})
}
func skFinishH(w http.ResponseWriter, r *http.Request) {
	who, ok := skAuthed(w, r, true)
	if !ok {
		return
	}
	var b struct {
		Tok   string `json:"tok"`
		Win   bool   `json:"win"`
		Kills int    `json:"kills"`
		Gems  int    `json:"gems"`
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	run, found := skRuns[b.Tok]
	if !found || run.User != who.ID {
		fail(w, 400, "This run is no longer valid")
		return
	}
	delete(skRuns, b.Tok) // a token pays out at most once
	if !b.Win {
		js(w, map[string]any{"xp": 0, "coins": 0, "profile": skView(who.ID)})
		return
	}
	m := skMissions[run.Mission]
	el := int(now() - run.TS)
	if el < m.MinSec || b.Kills < 0 || b.Kills > m.MaxKills || b.Gems < 0 || b.Gems > m.MaxGems {
		fail(w, 400, "Run rejected")
		return
	}
	p := skProf(who.ID)
	before := skLevel(p.XP)
	first := p.Clear[run.Mission] == 0
	xp, coins := m.XP, m.Coins+b.Gems
	if m.Rep {
		day := time.Now().UTC().Format("2006-01-02")
		for d := range p.Paid {
			if d != day {
				delete(p.Paid, d)
			}
		}
		if p.Paid[day] >= 5 { // repeatable challenge pays 5 times a day
			xp, coins = 0, 0
		} else {
			p.Paid[day]++
		}
	} else if !first {
		xp, coins = m.XP/4, (m.Coins+b.Gems)/4
	}
	p.XP += xp
	p.Clear[run.Mission]++
	if bs := p.Best[run.Mission]; bs == 0 || el < bs {
		p.Best[run.Mission] = el
	}
	g := gpf(who.ID)
	if coins > 0 {
		g.Coins += coins
		ledger(who.ID, coins, "sky", "Sky Legends mission "+run.Mission)
	}
	if run.Mission == "tutorial" {
		badge(g, "sky_first")
	}
	if run.Mission == "boss" {
		badge(g, "sky_boss")
	}
	save()
	js(w, map[string]any{"xp": xp, "coins": coins, "first": first, "levelUp": skLevel(p.XP) > before, "profile": skView(who.ID)})
}

func acJanitor() {
	for {
		time.Sleep(10 * time.Second)
		acMu.Lock()
		for rid, rm := range acRooms {
			for id, p := range rm.P {
				if now()-p.Seen > 20 { // gone for 20 seconds: free the slot
					delete(rm.P, id)
					delete(acWhere, id)
				}
			}
			if len(rm.P) == 0 {
				delete(acRooms, rid)
			}
		}
		acMu.Unlock()
	}
}

func init() {
	for path, h := range map[string]http.HandlerFunc{
		"/api/city/join": acJoinH, "/api/city/sync": acSyncH, "/api/city/emote": acEmoteH, "/api/city/zone": acZoneH,
		"/api/city/leave": acLeaveH, "/api/city/me": acMeH, "/api/city/look": acLookH, "/api/city/car": acCarH, "/api/city/land": acLandH, "/api/city/landbuy": acLandBuyH, "/api/city/landbuild": acLandBuildH, "/api/city/landcollect": acLandCollectH, "/api/city/landsell": acLandSellH, "/api/city/apt": acAptH,
		"/api/city/aptview": acAptViewH, "/api/city/buy": acBuyH, "/api/city/report": acReportH, "/api/city/homes": acHomesH, "/api/city/reports": acReportsH,
		"/api/city/reward": acRewardH,
	} {
		http.HandleFunc(path, h)
	}
	go acJanitor()
}

// ---------- Amlink City: tower-climb and goat-farm rewards (server decides the payout) ----------
var acRewT = map[string]int64{} // guarded by mu: user|kind|id -> last claim (seconds)
var acTowers = map[string]bool{"t70_-100": true, "t82_-100": true, "t72_-84": true, "t84_-84": true, "t74_-70": true, "t86_-70": true, "t34_-96": true, "t48_-90": true, "t34_-78": true}

func acRewardH(w http.ResponseWriter, r *http.Request) {
	who := acAuth(w, r)
	if who == nil {
		return
	}
	var b struct {
		Kind string `json:"kind"`
		ID   string `json:"id"`
	}
	if !acBody(w, r, &b) {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	t := now()
	got := 0
	key := who.ID + "|" + b.Kind + "|" + b.ID
	switch b.Kind {
	case "climb":
		if !acTowers[b.ID] {
			fail(w, 400, "Unknown tower")
			return
		}
		if t-acRewT[key] < 600 {
			js(w, map[string]any{"got": 0, "msg": "You already claimed this tower recently"})
			return
		}
		got = 12
	case "farm":
		key = who.ID + "|farm|"
		last := acRewT[key]
		if last == 0 {
			last = t - 120
		}
		got = int((t - last) / 30)
		if got > 40 {
			got = 40
		}
		if got < 1 {
			js(w, map[string]any{"got": 0, "msg": "The goats need more time to make milk"})
			return
		}
	default:
		fail(w, 400, "Unknown reward")
		return
	}
	acRewT[key] = t
	gpf(who.ID).Coins += got
	ledger(who.ID, got, "city", "Amlink City "+b.Kind+" reward")
	acLogTx(who.ID, b.Kind, -got)
	save()
	js(w, map[string]any{"got": got, "coins": gpf(who.ID).Coins})
}


// ---------- Amlink Heights: lobby + named public apartments ----------
var acPub = map[string]bool{"lobby": true, "skyline": true, "sunset": true, "party": true, "den": true, "roof": true}

func acCapFor(z string) int {
	if z == "lobby" {
		return 30
	}
	return 10 // homes and shops keep their own 10-person limit
}

// acEnterOK: the lobby opens from the building door (or from inside a home / named apartment), named apartments open from the lobby.
func acEnterOK(z string, p *acPlayer, d [2]float64) bool {
	ad := acDoors["apt"]
	nearApt := p.Zone == "out" && math.Hypot(p.X-ad[0], p.Z-ad[1]) <= 8
	switch {
	case z == "lobby":
		return nearApt || (p.Zone != "lobby" && (acPub[p.Zone] || strings.HasPrefix(p.Zone, "apt:")))
	case acPub[z]:
		return p.Zone == "lobby"
	case strings.HasPrefix(z, "apt:"):
		return nearApt || p.Zone == "lobby"
	}
	return p.Zone == "out" && math.Hypot(p.X-d[0], p.Z-d[1]) <= 8
}

// =====================================================================
// AMLINK CITY: LIVING-CITY EXPANSION (additive module)
// Gear store, NPC companions and staff, business management and security,
// free-roam fictional theft, wanted status, airport and personal driver.
// Every coin, item, NPC and theft outcome is decided here, under the global lock mu.
// Encounters are abstract and non-graphic: timers, odds, fines, alerts.
// =====================================================================

type CxNPC struct {
	ID    string  `json:"id"`
	Name  string  `json:"name"`
	Role  string  `json:"role"`
	Owner string  `json:"owner"`
	Plot  string  `json:"plot"` // business plot id, "airport", or "" for a personal companion
	Cmd   string  `json:"cmd"`
	Wage  int     `json:"wage"` // coins per hour
	Car   int     `json:"car"`
	Paid  int64   `json:"paid"` // wages are settled up to this time
	Owed  int     `json:"owed"` // unpaid wages (the NPC stops working until paid)
	Hired int64   `json:"hired"`
	X     float64 `json:"x"`
	Z     float64 `json:"z"`
	Dest  string  `json:"dest"`
	Armed bool    `json:"armed"`
	Gun   string  `json:"gun"`
}
type CxLog struct {
	TS   int64  `json:"ts"`
	Kind string `json:"kind"`
	Amt  int    `json:"amt"`
	Note string `json:"note"`
}
type CxBiz struct {
	Sec   int     `json:"sec"`
	Stock int     `json:"stock"`
	Till  int     `json:"till"`
	Rob   int64   `json:"rob"`
	Alert int64   `json:"alert"`
	Day   string  `json:"day"`
	Lost  int     `json:"lost"`
	Log   []CxLog `json:"log"`
	Inc   []CxLog `json:"inc"`
}
type CxCrime struct {
	Wanted int              `json:"wanted"`
	Last   int64            `json:"last"`
	Fine   int              `json:"fine"`
	Next   int64            `json:"next"`
	Tgt    map[string]int64 `json:"tgt"`
	Day    string           `json:"day"`
	Loot   int              `json:"loot"`
	Tag    int64            `json:"tag"`
	Busted int              `json:"busted"`
	Heists int              `json:"heists"`
}
type CxCrate struct {
	Left int   `json:"left"`
	Next int64 `json:"next"`
}
type CxNote struct {
	ID   string `json:"id"`
	TS   int64  `json:"ts"`
	Kind string `json:"kind"`
	Text string `json:"text"`
}
type CxAir struct {
	Alert  int64               `json:"alert"`
	Hits   []int64             `json:"hits"`
	Crates map[string]*CxCrate `json:"crates"`
}
type CxX2 struct {
	Gear  map[string]map[string]int `json:"gear"`
	NPC   map[string]*CxNPC         `json:"npc"`
	Biz   map[string]*CxBiz         `json:"biz"`
	Crime map[string]*CxCrime       `json:"crime"`
	Air   CxAir                     `json:"air"`
	Notes map[string][]CxNote       `json:"notes"`
	Cool  map[string]int64          `json:"cool"`
	Isl   map[string]*IslState     `json:"isl"`
	Wars  map[string]*IslWar       `json:"wars"`
	Inv   map[string][]*IslInv     `json:"inv"`
}

func cx2() *CxX2 {
	e := x18()
	if e.X2 == nil {
		e.X2 = &CxX2{}
	}
	c := e.X2
	if c.Gear == nil {
		c.Gear = map[string]map[string]int{}
	}
	if c.NPC == nil {
		c.NPC = map[string]*CxNPC{}
	}
	if c.Biz == nil {
		c.Biz = map[string]*CxBiz{}
	}
	if c.Crime == nil {
		c.Crime = map[string]*CxCrime{}
	}
	if c.Notes == nil {
		c.Notes = map[string][]CxNote{}
	}
	if c.Cool == nil {
		c.Cool = map[string]int64{}
	}
	if c.Isl == nil {
		c.Isl = map[string]*IslState{}
	}
	if c.Wars == nil {
		c.Wars = map[string]*IslWar{}
	}
	if c.Inv == nil {
		c.Inv = map[string][]*IslInv{}
	}
	if c.Air.Crates == nil {
		c.Air.Crates = map[string]*CxCrate{}
	}
	return c
}

// ---------- live (memory only) state ----------
var (
	cxVerN  int64               // bumped on any change other players may need to see (guarded by acMu)
	cxLive  = map[string]int{}  // user id -> wanted level, shown to others in the same place (guarded by acMu)
	cxLease = map[string]cxLeaseE{}
	cxTasks = map[string]*cxTask{}
)

type cxLeaseE struct {
	Room string
	TS   int64
}
type cxTask struct {
	User, Kind, Target string
	Start              int64
	Dur                int
	Hot                bool
	Jam, Dis           bool
}

func cxBump() {
	acMu.Lock()
	cxVerN++
	acMu.Unlock()
}
func cxLiveSet(id string, w int) {
	acMu.Lock()
	if w <= 0 {
		delete(cxLive, id)
	} else {
		cxLive[id] = w
	}
	cxVerN++
	acMu.Unlock()
}
func cxWhere(id string) (string, float64, float64, bool) {
	acMu.Lock()
	defer acMu.Unlock()
	rm := acRooms[acWhere[id]]
	if rm == nil {
		return "", 0, 0, false
	}
	p := rm.P[id]
	if p == nil {
		return "", 0, 0, false
	}
	return p.Zone, p.X, p.Z, true
}
func cxRoomOf(id string) string {
	acMu.Lock()
	defer acMu.Unlock()
	return acWhere[id]
}
func cxRoomLive(room string) bool {
	acMu.Lock()
	defer acMu.Unlock()
	return acRooms[room] != nil
}

type cxPl struct {
	ID, Zone string
	X, Z     float64
}

func cxRoomPlayers(room string) []cxPl {
	acMu.Lock()
	defer acMu.Unlock()
	out := []cxPl{}
	if rm := acRooms[room]; rm != nil {
		for id, p := range rm.P {
			out = append(out, cxPl{id, p.Zone, p.X, p.Z})
		}
	}
	return out
}

func cxRnd(n int) int {
	if n <= 1 {
		return 0
	}
	var b [4]byte
	rand.Read(b[:])
	v := int(uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3]))
	if v < 0 {
		v = -v
	}
	return v % n
}
func cxMin(a, b int) int {
	if a < b {
		return a
	}
	return b
}
func cxMax(a, b int) int {
	if a > b {
		return a
	}
	return b
}
func cxDist(ax, az, bx, bz float64) float64 { return math.Hypot(ax-bx, az-bz) }
func cxName(id string) string {
	if u := S.Users[id]; u != nil && u.Username != "" {
		return u.Username
	}
	return "Player"
}
func cxLogAdd(l *[]CxLog, kind string, amt int, note string) {
	*l = append(*l, CxLog{now(), kind, amt, note})
	if len(*l) > 30 {
		*l = (*l)[len(*l)-30:]
	}
}
func cxNote(to, kind, text string) {
	if to == "" {
		return
	}
	c := cx2()
	n := append(c.Notes[to], CxNote{uid(), now(), kind, text})
	if len(n) > 25 {
		n = n[len(n)-25:]
	}
	c.Notes[to] = n
	cxBump()
}
func cxThrottle(key string, secs int64) bool { // true when the action may run now
	c := cx2()
	t := now()
	if c.Cool[key] > t {
		return false
	}
	c.Cool[key] = t + secs
	return true
}
func cxBizOf(id string) *CxBiz {
	c := cx2()
	b := c.Biz[id]
	if b == nil {
		b = &CxBiz{}
		c.Biz[id] = b
	}
	return b
}
func cxCrimeOf(id string) *CxCrime {
	c := cx2()
	k := c.Crime[id]
	if k == nil {
		k = &CxCrime{}
		c.Crime[id] = k
	}
	if k.Tgt == nil {
		k.Tgt = map[string]int64{}
	}
	return k
}
func cxGearN(id, item string) int { return cx2().Gear[id][item] }
func cxGearAdd(id, item string, n int) {
	c := cx2()
	if c.Gear[id] == nil {
		c.Gear[id] = map[string]int{}
	}
	c.Gear[id][item] += n
	if c.Gear[id][item] <= 0 {
		delete(c.Gear[id], item)
	}
}

// ---------- catalogs ----------
type cxGearDef struct {
	ID, Name, Icon, Desc string
	Price, Max           int
}

var cxGearCat = []cxGearDef{
	{"tools", "Bypass Kit", "🧰", "Needed for stock and cargo theft attempts. Used up each attempt.", 200, 5},
	{"jammer", "Signal Scrambler", "📡", "Makes an alarm less likely during an attempt. Used up when chosen.", 300, 5},
	{"disguise", "Disguise Kit", "🎭", "Lowers the wanted level one attempt gives you. Used up when chosen.", 250, 5},
	{"legal", "Legal Aid Card", "📇", "Halves one fine when you pay it. Used up when chosen.", 400, 3},
	{"cart", "Cargo Cart", "🛒", "Permanent: +25% on cargo yard and baggage work.", 220, 1},
	{"pistol", "Pistol", "🔫", "A reliable sidearm. Equip it to shoot bandits; guards can carry one too.", 400, 4},
	{"rifle", "Assault Rifle", "🔫", "Fast automatic fire for firefights. Guards can carry one.", 1200, 3},
	{"sniper", "Sniper Rifle", "🎯", "Long range, heavy hit, slow to reload. Use the scope.", 2000, 1},
	{"medkit", "Medkit", "🩹", "Heals you fully after taking stun damage. Used up.", 80, 5},
	{"vest", "Safety Vest", "🦺", "Permanent: you take 40% less stun damage from guards and raiders.", 300, 1},
	{"radio", "Patrol Radio", "📻", "Permanent: your businesses notice incidents more often.", 150, 1},
}

func cxGearDefOf(id string) *cxGearDef {
	for i := range cxGearCat {
		if cxGearCat[i].ID == id {
			return &cxGearCat[i]
		}
	}
	return nil
}

type cxRoleDef struct {
	Name       string
	Hire, Wage int
	Kind       string // biz, guard, comp, drv, air
}

var cxRoles = map[string]cxRoleDef{
	"driver":       {"Personal driver", 300, 12, "drv"},
	"escort":       {"Security companion", 250, 10, "comp"},
	"employee":     {"Business employee", 150, 8, "biz"},
	"guard":        {"Company security guard", 250, 10, "guard"},
	"receptionist": {"Receptionist", 150, 8, "biz"},
	"cashier":      {"Cashier", 150, 8, "biz"},
	"assistant":    {"Shop assistant", 140, 7, "biz"},
	"chef":         {"Chef", 180, 9, "biz"},
	"waiter":       {"Waiter", 140, 7, "biz"},
	"mechanic":     {"Mechanic", 200, 10, "biz"},
	"manager":      {"Manager", 400, 16, "biz"},
	"air_staff":    {"Airport employee", 180, 9, "air"},
	"air_guard":    {"Airport security", 300, 12, "air"},
	"air_boss":     {"Airport manager", 500, 18, "air"},
}

func cxRoleIDs() []string {
	ids := make([]string, 0, len(cxRoles))
	for k := range cxRoles {
		ids = append(ids, k)
	}
	sort.Strings(ids)
	return ids
}

var cxFirst = []string{"Ava", "Ben", "Chi", "Dara", "Eli", "Femi", "Gia", "Hugo", "Ife", "Jon", "Kemi", "Leo", "Mira", "Nia", "Omar", "Pia", "Quinn", "Ray", "Sade", "Tobi", "Uma", "Vic", "Wale", "Xena", "Yara", "Zed"}
var cxLast = []string{"Okoro", "Bell", "Cruz", "Dane", "Ellis", "Frost", "Grant", "Hale", "Ito", "Jules", "Khan", "Lane", "Moss", "Nash", "Obi", "Park", "Reed", "Sato", "Tate", "Vale"}

func cxNewName() string {
	c := cx2()
	for try := 0; try < 60; try++ {
		n := cxFirst[cxRnd(len(cxFirst))] + " " + cxLast[cxRnd(len(cxLast))]
		dup := false
		for _, o := range c.NPC {
			if o.Name == n {
				dup = true
				break
			}
		}
		if !dup {
			return n
		}
	}
	return cxFirst[cxRnd(len(cxFirst))] + " " + cxLast[cxRnd(len(cxLast))] + " " + strconv.Itoa(len(c.NPC)+1)
}

var cxSecCost = [3]int{400, 900, 1800}

type cxDestDef struct {
	Name string
	X, Z float64
}

var cxDestList = []struct {
	Key string
	cxDestDef
}{
	{"home", cxDestDef{"Amlink Heights", 0, -30}},
	{"plaza", cxDestDef{"Central Plaza", 0, 3}},
	{"mall", cxDestDef{"Amlink Mall", -34, 3}},
	{"cafe", cxDestDef{"Cafe", 30, 3}},
	{"showroom", cxDestDef{"Car Showroom", 36, 4}},
	{"gear", cxDestDef{"Gear Store", -60, 3}},
	{"airport", cxDestDef{"Airport", -138, -127}},
	{"park", cxDestDef{"Business Park", -20, -157}},
	{"estates", cxDestDef{"West Estates", -154, -60}},
}

func cxDestOf(k string) *cxDestDef {
	for i := range cxDestList {
		if cxDestList[i].Key == k {
			return &cxDestList[i].cxDestDef
		}
	}
	return nil
}

var cxAirStaff = []struct {
	ID, Name, Role string
	X, Z           float64
}{
	{"a1", "Marcus Vale", "Airport manager", -146, -129.6},
	{"a2", "Ines Duarte", "Receptionist", -140, -129.8},
	{"a3", "Tolu Adeyemi", "Check-in agent", -136, -129.8},
	{"a4", "Jonas Reed", "Passenger service", -133, -129.8},
	{"a5", "Kofi Mensah", "Baggage handler", -128, -129.8},
	{"a6", "Rhea Patel", "Ground staff", -156, -146},
	{"a7", "Dmitri Volkov", "Airport security", -123, -129.8},
	{"a8", "Nora Blake", "Airport security", -146, -149},
	{"a9", "Sam Okafor", "Maintenance", -118, -146},
}
var cxCrates = map[string]struct {
	X, Z float64
	Val  int
}{
	"c1": {-9, -12, 140}, "c2": {-3, -12, 180}, "c3": {3, -12, 220}, "c4": {9, -12, 160},
}

const cxJobX, cxJobZ = -130.0, -129.6

func cxCrateIDs() []string {
	ids := make([]string, 0, len(cxCrates))
	for k := range cxCrates {
		ids = append(ids, k)
	}
	sort.Strings(ids)
	return ids
}
func cxCrateOf(id string) *CxCrate {
	c := cx2()
	k := c.Air.Crates[id]
	if k == nil {
		k = &CxCrate{Left: 3}
		c.Air.Crates[id] = k
	}
	if k.Left <= 0 && k.Next <= now() {
		k.Left = 3
	}
	return k
}
func cxAirStatus() (string, int64) {
	a := &cx2().Air
	t := now()
	recent := 0
	var last int64
	for _, h := range a.Hits {
		if t-h < 600 {
			recent++
			if h > last {
				last = h
			}
		}
	}
	if recent >= 3 && t-last < 300 {
		return "LOCKDOWN", last + 300
	}
	if a.Alert > t {
		return "ALERT", a.Alert
	}
	return "NORMAL", 0
}

// ---------- staff effects ----------
func cxStaff(plot string) []*CxNPC {
	out := []*CxNPC{}
	for _, n := range cx2().NPC {
		if n.Plot == plot {
			out = append(out, n)
		}
	}
	return out
}
func cxBonus(plot string) int {
	b := 0
	mgr := false
	for _, n := range cxStaff(plot) {
		if n.Owed > 0 {
			continue
		}
		switch cxRoles[n.Role].Kind {
		case "biz":
			if n.Role == "manager" {
				if !mgr {
					mgr = true
					b += 12
				}
			} else {
				b += 8
			}
		}
	}
	if b > 45 {
		b = 45
	}
	return b
}
func cxGuards(plot string) int {
	g := 0
	for _, n := range cxStaff(plot) {
		if n.Role == "guard" && n.Owed == 0 {
			g++
		}
	}
	return g
}
func cxOwnerHas(owner, role string) bool {
	for _, n := range cx2().NPC {
		if n.Owner == owner && n.Role == role && n.Owed == 0 {
			return true
		}
	}
	return false
}
func cxAirBonus(owner string) int { // percent added to airport work pay
	b := 0
	for _, n := range cx2().NPC {
		if n.Owner == owner && n.Plot == "airport" && n.Owed == 0 {
			b += 15
		}
	}
	if b > 45 {
		b = 45
	}
	return b
}

// ---------- business money ----------
func cxPendX(id string, p *CityPlot) int {
	raw := acPending(p)
	if raw <= 0 {
		return 0
	}
	n := raw * (100 + cxBonus(id)) / 100
	if cxBizOf(id).Stock <= 0 {
		n = n * 60 / 100 // an empty storeroom slows sales
	}
	return n
}
func cxSettle(id string, p *CityPlot) {
	b := cxBizOf(id)
	n := cxPendX(id, p)
	if n > 0 {
		b.Till += n
		use := cxMin(n/25, b.Stock)
		b.Stock -= use
	}
	p.Since = now()
	if p.Biz > 0 && p.Biz < len(acBiz) {
		capT := acBiz[p.Biz].Rate * (100 + cxBonus(id)) / 100 * 8
		if b.Till > capT {
			b.Till = capT
		}
	}
}
func cxTake(id string) int {
	b := cxBizOf(id)
	t := b.Till
	b.Till = 0
	if t > 0 {
		cxLogAdd(&b.Log, "income", t, "Collected")
	}
	return t
}
func cxPlotGone(id string) {
	c := cx2()
	for _, n := range c.NPC {
		if n.Plot == id {
			n.Plot = ""
			n.Cmd = "wait"
		}
	}
	delete(c.Biz, id)
	cxBump()
}

// ---------- wages ----------
// cxPayNPC settles one NPC's wages up to now. Business staff are paid from the company till first.
func cxPayNPC(n *CxNPC) bool {
	t := now()
	if n.Paid == 0 {
		n.Paid = t
		return true
	}
	if n.Wage <= 0 {
		return false
	}
	el := t - n.Paid
	due := int(el) * n.Wage / 3600
	if due < 1 && n.Owed == 0 {
		return false
	}
	if due >= 1 {
		n.Paid += int64(due) * 3600 / int64(n.Wage)
	}
	total := due + n.Owed
	if total <= 0 {
		return false
	}
	rem := total
	if n.Plot != "" && n.Plot != "airport" {
		b := cxBizOf(n.Plot)
		take := cxMin(b.Till, rem)
		if take > 0 {
			b.Till -= take
			rem -= take
			cxLogAdd(&b.Log, "wage", -take, n.Name)
		}
	}
	if rem > 0 {
		u := S.Users[n.Owner]
		if u != nil && spendCoins(u, gpf(n.Owner), rem) {
			ledger(n.Owner, spentAmt(u, rem), "city", "Amlink City wages "+n.Name)
			if n.Plot != "" && n.Plot != "airport" {
				cxLogAdd(&cxBizOf(n.Plot).Log, "wage", -rem, n.Name+" (owner)")
			}
			rem = 0
		}
	}
	was := n.Owed
	n.Owed = rem
	if n.Owed > n.Wage*48 {
		n.Owed = n.Wage * 48
	}
	if n.Owed > 0 && was == 0 {
		cxNote(n.Owner, "staff", n.Name+" ("+cxRoles[n.Role].Name+") has not been paid and stopped working.")
	}
	return true
}

// ---------- wanted status ----------
func cxCrimeTick(id string, cr *CxCrime) {
	if cr.Wanted <= 0 {
		return
	}
	t := now()
	d := int64(90)
	if cxOwnerHas(id, "escort") {
		d = 65
	}
	before := cr.Wanted
	for cr.Wanted > 0 && t-cr.Last >= d {
		cr.Wanted--
		cr.Last += d
	}
	if cr.Wanted != before {
		cxLiveSet(id, cr.Wanted)
	}
}
func cxAddWanted(id string, cr *CxCrime, n int) {
	cr.Wanted = cxMin(5, cr.Wanted+n)
	cr.Last = now()
	cxLiveSet(id, cr.Wanted)
}
func cxFineFor(w int) int { return 50 + 60*w }

// cxCharge takes up to amt coins from a player and returns what was taken (admins pay nothing).
func cxCharge(id string, amt int, note string) int {
	u := S.Users[id]
	if u == nil || amt <= 0 || u.Admin {
		return 0
	}
	g := gpf(id)
	take := cxMin(g.Coins, amt)
	if take > 0 {
		g.Coins -= take
		ledger(id, -take, "city", "Amlink City "+note)
	}
	return take
}
func cxPay(id string, amt int) { // credit coins
	if amt <= 0 {
		return
	}
	gpf(id).Coins += amt
}

// ---------- shared request plumbing ----------
func cxBegin(w http.ResponseWriter, r *http.Request, post bool, v any) *acWho {
	who := acAuth(w, r)
	if who == nil {
		return nil
	}
	if post && !acBody(w, r, v) {
		return nil
	}
	return who
}

// ---------- state ----------
func cxNPCView(n *CxNPC) map[string]any {
	d := cxRoles[n.Role]
	status := "ready"
	if n.Owed > 0 {
		status = "unpaid"
	}
	return map[string]any{"id": n.ID, "name": n.Name, "role": n.Role, "roleName": d.Name, "kind": d.Kind, "plot": n.Plot, "cmd": n.Cmd, "wage": n.Wage,
		"owed": n.Owed, "status": status, "car": n.Car, "x": n.X, "z": n.Z, "dest": n.Dest, "owner": n.Owner, "armed": cxGunOf(n) != "", "gun": cxGunOf(n)}
}
func cxPlotView(id string, p *CityPlot) map[string]any {
	b := cxBizOf(id)
	d := acPlotDefOf(id)
	st := []map[string]any{}
	for _, n := range cxStaff(id) {
		st = append(st, cxNPCView(n))
	}
	t := now()
	inc := b.Inc
	if len(inc) > 8 {
		inc = inc[len(inc)-8:]
	}
	lg := b.Log
	if len(lg) > 10 {
		lg = lg[len(lg)-10:]
	}
	bz := ""
	rate := 0
	if p.Biz > 0 && p.Biz < len(acBiz) {
		bz = acBiz[p.Biz].Name
		rate = acBiz[p.Biz].Rate * (100 + cxBonus(id)) / 100
	}
	m := map[string]any{"id": id, "biz": p.Biz, "bizName": bz, "rate": rate, "bonus": cxBonus(id), "sec": b.Sec, "guards": cxGuards(id),
		"guardCap": 1 + b.Sec, "stock": b.Stock, "stockCap": 40 + 20*p.Biz, "funds": cxPendX(id, p) + b.Till, "alert": b.Alert > t,
		"alertLeft": cxMax(0, int(b.Alert-t)), "staff": st, "inc": inc, "log": lg, "secCost": 0, "recover": cxMax(0, int(b.Rob+1200-t))}
	if d != nil {
		m["x"], m["z"] = d.X, d.Z
	}
	if b.Sec < len(cxSecCost) {
		m["secCost"] = cxSecCost[b.Sec]
	}
	return m
}
func cxState(id string) map[string]any {
	cxMigrate(id)
	c := cx2()
	u := S.Users[id]
	g := gpf(id)
	coins := g.Coins
	if u != nil && u.Admin {
		coins = 999999
	}
	t := now()
	cr := cxCrimeOf(id)
	cxCrimeTick(id, cr)
	zone, _, _, _ := cxWhere(id)
	npcs := []map[string]any{}
	ids := []string{}
	for k, n := range c.NPC {
		if n.Owner == id {
			ids = append(ids, k)
		}
	}
	sort.Strings(ids)
	for _, k := range ids {
		npcs = append(npcs, cxNPCView(c.NPC[k]))
	}
	plots := []map[string]any{}
	pids := []string{}
	for k, p := range x18().Land {
		if p.Owner == id {
			pids = append(pids, k)
		}
	}
	sort.Strings(pids)
	for _, k := range pids {
		plots = append(plots, cxPlotView(k, x18().Land[k]))
	}
	gear := []map[string]any{}
	for _, d := range cxGearCat {
		gear = append(gear, map[string]any{"id": d.ID, "name": d.Name, "icon": d.Icon, "desc": d.Desc, "price": d.Price, "max": d.Max, "have": cxGearN(id, d.ID)})
	}
	roles := []map[string]any{}
	for _, k := range cxRoleIDs() {
		d := cxRoles[k]
		roles = append(roles, map[string]any{"id": k, "name": d.Name, "hire": d.Hire, "wage": d.Wage, "kind": d.Kind})
	}
	dests := []map[string]any{}
	for _, d := range cxDestList {
		dests = append(dests, map[string]any{"key": d.Key, "name": d.Name, "x": d.X, "z": d.Z})
	}
	as, until := cxAirStatus()
	crates := []map[string]any{}
	for _, k := range cxCrateIDs() {
		cr2 := cxCrateOf(k)
		d := cxCrates[k]
		crates = append(crates, map[string]any{"id": k, "x": d.X, "z": d.Z, "ready": cr2.Left > 0 && cr2.Next <= t, "eta": cxMax(0, int(cr2.Next-t))})
	}
	staff := []map[string]any{}
	for _, s := range cxAirStaff {
		staff = append(staff, map[string]any{"id": s.ID, "name": s.Name, "role": s.Role, "x": s.X, "z": s.Z})
	}
	day := today()
	jobs := int(c.Cool["jobday:"+id+":"+day])
	notes := c.Notes[id]
	suspects := cxHasTask(id)
	return map[string]any{
		"me": map[string]any{"id": id, "name": cxName(id), "level": lvl(g.XP), "coins": coins, "zone": zone},
		"gear": gear, "roles": roles, "npcs": npcs, "plots": plots, "dests": dests,
		"crime": map[string]any{"wanted": cr.Wanted, "fine": cr.Fine, "owe": cr.Fine + func() int {
			if cr.Wanted > 0 {
				return cxFineFor(cr.Wanted)
			}
			return 0
		}(), "next": cxMax(0, int(cr.Next-t)), "busted": cr.Busted, "heists": cr.Heists, "decay": cxMax(0, int(cr.Last+90-t)), "busy": suspects},
		"air": map[string]any{"status": as, "until": cxMax(0, int(until-t)), "crates": crates, "staff": staff, "jobLeft": cxMax(0, int(c.Cool["job:"+id]-t)),
			"jobsToday": jobs, "jobBonus": cxAirBonus(id), "jobX": cxJobX, "jobZ": cxJobZ},
		"eq": cxEqOf(id), "hp": cxHpOf(id), "notes": notes, "invites": cxInvitesFor(id), "xv": cxVerSnapshot(), "t": t,
	}
}
func cxVerSnapshot() int64 {
	acMu.Lock()
	defer acMu.Unlock()
	return cxVerN
}
func cxHasTask(id string) string {
	for tok, tk := range cxTasks {
		if tk.User == id {
			return tok
		}
	}
	return ""
}

// cxWorldList is every NPC this player's lobby should draw. An owned NPC is drawn only in its owner's lobby; a workplace NPC
// is drawn in exactly one lobby at a time (a short lease), so no NPC ever shows up as two live copies.
func cxWorldList(me string) []map[string]any {
	c := cx2()
	out := []map[string]any{}
	room := cxRoomOf(me)
	zone, mx, mz, ok := cxWhere(me)
	if !ok {
		return out
	}
	here := map[string]cxPl{}
	for _, p := range cxRoomPlayers(room) {
		here[p.ID] = p
	}
	ids := make([]string, 0, len(c.NPC))
	for k := range c.NPC {
		ids = append(ids, k)
	}
	sort.Strings(ids)
	t := now()
	for _, k := range ids {
		n := c.NPC[k]
		ow, present := here[n.Owner]
		d := cxRoles[n.Role]
		view := cxNPCView(n)
		post := n.Cmd == "work" || n.Cmd == "goto" || n.Cmd == "home" || n.Owed > 0
		stay := n.Cmd == "stay" || n.Cmd == "stop" || n.Cmd == "wait"
		if !post && stay {
			if !present || zone != "out" || cxDist(n.X, n.Z, mx, mz) > 120 {
				continue
			}
			out = append(out, view)
			continue
		}
		if !post {
			if !present || ow.Zone != zone {
				continue
			}
			if d.Kind == "drv" && n.Owner != me {
				continue // a driver's car is only simulated for the player who called it
			}
			if zone == "out" && n.Owner != me && cxDist(ow.X, ow.Z, mx, mz) > 120 {
				continue
			}
			view["ox"], view["oz"] = ow.X, ow.Z
			out = append(out, view)
			continue
		}
		inside := false
		if zone != "out" {
			if zone == "co:"+n.Plot || (zone == "airport" && n.Plot == "airport") {
				inside = true
			} else {
				continue
			}
		}
		px, pz := 0.0, -33.0
		if n.Plot == "airport" {
			px, pz = -138, -129.8
		} else if n.Plot != "" {
			pd := acPlotDefOf(n.Plot)
			if pd == nil || x18().Land[n.Plot] == nil {
				continue
			}
			px, pz = pd.X, pd.Z
		}
		if !inside && cxDist(px, pz, mx, mz) > 90 {
			continue
		}
		if !cxLeaseOK(n.ID, room, t) {
			continue
		}
		view["px"], view["pz"], view["ins"] = px, pz, inside
		out = append(out, view)
	}
	return out
}
func cxLeaseOK(id, room string, t int64) bool {
	l, ok := cxLease[id]
	if !ok || l.Room == room || t-l.TS > 12 || !cxRoomLive(l.Room) {
		cxLease[id] = cxLeaseE{room, t}
		return true
	}
	return false
}

func cxStateH(w http.ResponseWriter, r *http.Request) {
	who := cxBegin(w, r, false, nil)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	cxPayOwner(who.ID)
	v := cxState(who.ID)
	v["world"] = cxWorldList(who.ID)
	js(w, v)
}
func cxPayOwner(id string) {
	ch := false
	for _, n := range cx2().NPC {
		if n.Owner == id && cxPayNPC(n) {
			ch = true
		}
	}
	for k, p := range x18().Land {
		if p.Owner == id {
			cxSettle(k, p)
			ch = true
		}
	}
	if ch {
		save()
	}
}

// ---------- gear store ----------
func cxGearBuyH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
		N  int    `json:"n"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	d := cxGearDefOf(b.ID)
	if d == nil {
		fail(w, 400, "That item isn't for sale")
		return
	}
	zone, _, _, ok := cxWhere(who.ID)
	if !ok || zone != "gear" {
		fail(w, 400, "Visit the Amlink Gear Store to buy equipment")
		return
	}
	n := b.N
	if n < 1 {
		n = 1
	}
	have := cxGearN(who.ID, d.ID)
	if have+n > d.Max {
		fail(w, 409, "You can carry at most "+strconv.Itoa(d.Max)+" of this")
		return
	}
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), d.Price*n) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	cxGearAdd(who.ID, d.ID, n)
	ledger(who.ID, spentAmt(u, d.Price*n), "city", "Amlink City gear "+d.ID)
	acLogTx(who.ID, "gear:"+d.ID, d.Price*n)
	save()
	js(w, cxState(who.ID))
}

// ---------- NPC hiring and commands ----------
func cxCountRole(owner, role, plot string) int {
	n := 0
	for _, o := range cx2().NPC {
		if o.Owner == owner && (role == "" || o.Role == role) && (plot == "" || o.Plot == plot) {
			n++
		}
	}
	return n
}
func cxCountKind(owner, kind, plot string, skip string) int {
	n := 0
	for _, o := range cx2().NPC {
		if o.Owner == owner && o.ID != skip && cxRoles[o.Role].Kind == kind && (plot == "" || o.Plot == plot) {
			n++
		}
	}
	return n
}

// cxPlaceOK checks that this NPC may work at the plot, returning an error text (empty when fine).
func cxPlaceOK(owner, role, plot, skip string) string {
	d := cxRoles[role]
	switch d.Kind {
	case "biz", "guard":
		p := x18().Land[plot]
		if p == nil || p.Owner != owner || p.Biz <= 0 {
			return "Pick one of your own businesses"
		}
		if d.Kind == "guard" {
			if cxCountKind(owner, "guard", plot, skip) >= 1+cxBizOf(plot).Sec {
				return "This business can post " + strconv.Itoa(1+cxBizOf(plot).Sec) + " guard(s). Upgrade security for more"
			}
		} else {
			if cxCountKind(owner, "biz", plot, skip) >= 5 {
				return "A business can employ up to 5 workers"
			}
			if role == "manager" {
				for _, o := range cx2().NPC {
					if o.Plot == plot && o.Role == "manager" && o.ID != skip {
						return "This business already has a manager"
					}
				}
			}
		}
	case "air":
		if plot != "airport" {
			return "Airport staff work at the airport"
		}
		lim := map[string]int{"air_boss": 1, "air_guard": 2, "air_staff": 3}[role]
		n := 0
		for _, o := range cx2().NPC {
			if o.Owner == owner && o.Role == role && o.ID != skip {
				n++
			}
		}
		if n >= lim {
			return "You can employ at most " + strconv.Itoa(lim) + " of this role"
		}
	default:
		if plot != "" {
			return "This NPC travels with you"
		}
	}
	return ""
}
func cxHireH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Role string `json:"role"`
		Plot string `json:"plot"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	d, found := cxRoles[b.Role]
	if !found {
		fail(w, 400, "Unknown role")
		return
	}
	c := cx2()
	if cxCountRole(who.ID, "", "") >= 10 {
		fail(w, 409, "You can employ up to 10 NPCs")
		return
	}
	plot := b.Plot
	switch d.Kind {
	case "drv":
		plot = ""
		if cxCountRole(who.ID, "driver", "") >= 1 {
			fail(w, 409, "You already have a personal driver")
			return
		}
	case "comp":
		plot = ""
		if cxCountRole(who.ID, "escort", "") >= 2 {
			fail(w, 409, "You can have up to 2 security companions")
			return
		}
	case "air":
		plot = "airport"
	}
	if msg := cxPlaceOK(who.ID, b.Role, plot, ""); msg != "" {
		fail(w, 400, msg)
		return
	}
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), d.Hire) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	n := &CxNPC{ID: uid(), Name: cxNewName(), Role: b.Role, Owner: who.ID, Plot: plot, Wage: d.Wage, Paid: now(), Hired: now(), Cmd: "work"}
	switch d.Kind {
	case "drv":
		n.Cmd = "home"
		n.Car = acProf(who.ID).Car
	case "comp":
		n.Cmd = "follow"
	}
	c.NPC[n.ID] = n
	ledger(who.ID, spentAmt(u, d.Hire), "city", "Amlink City hired "+n.Name)
	acLogTx(who.ID, "hire:"+b.Role, d.Hire)
	if plot != "" && plot != "airport" {
		cxLogAdd(&cxBizOf(plot).Log, "hire", -d.Hire, n.Name)
	}
	cxBump()
	save()
	js(w, cxState(who.ID))
}

var cxCmds = map[string]bool{"follow": true, "escort": true, "stay": true, "stop": true, "wait": true, "work": true, "goto": true, "home": true,
	"pickup": true, "dest": true, "takehome": true, "return": true}

func cxCmdH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID   string `json:"id"`
		Cmd  string `json:"cmd"`
		Dest string `json:"dest"`
		Car  int    `json:"car"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	n := cx2().NPC[b.ID]
	if n == nil || n.Owner != who.ID {
		fail(w, 404, "That NPC doesn't work for you")
		return
	}
	if !cxCmds[b.Cmd] {
		fail(w, 400, "Unknown command")
		return
	}
	d := cxRoles[n.Role]
	if n.Owed > 0 {
		fail(w, 402, n.Name+" hasn't been paid. Pay their wages first")
		return
	}
	zone, px, pz, ok := cxWhere(who.ID)
	if !ok {
		fail(w, 404, "Join the city first")
		return
	}
	fare := 0
	switch b.Cmd {
	case "pickup", "dest", "takehome", "return":
		if d.Kind != "drv" {
			fail(w, 400, "Only your driver can do that")
			return
		}
	case "follow", "escort":
		if d.Kind == "drv" {
			fail(w, 400, "Your driver stays with the car. Use the driver commands")
			return
		}
	case "work", "goto":
		if n.Plot == "" {
			fail(w, 400, n.Name+" has no assigned workplace. Assign one first")
			return
		}
	}
	switch b.Cmd {
	case "stay", "stop", "wait":
		if zone != "out" {
			fail(w, 400, "Step outside to leave them here")
			return
		}
		n.X, n.Z = acR2(px), acR2(pz)
	case "pickup":
		if zone != "out" {
			fail(w, 400, "Step outside so your driver can find you")
			return
		}
		car := b.Car
		if !acOwns(acProf(who.ID), "car:"+strconv.Itoa(car)) {
			car = acProf(who.ID).Car
		}
		n.Car = car
		n.X, n.Z = acR2(px), acR2(pz)
	case "dest", "takehome":
		if zone != "out" {
			fail(w, 400, "Get in the car outside first")
			return
		}
		key := b.Dest
		if b.Cmd == "takehome" {
			key = "home"
		}
		dd := cxDestOf(key)
		if dd == nil {
			fail(w, 400, "Unknown destination")
			return
		}
		fare = cxMax(10, cxMin(60, 10+int(cxDist(px, pz, dd.X, dd.Z)/12)))
		u := S.Users[who.ID]
		if !spendCoins(u, gpf(who.ID), fare) {
			fail(w, 402, "The fare is "+strconv.Itoa(fare)+" Ran Coins")
			return
		}
		ledger(who.ID, spentAmt(u, fare), "city", "Amlink City driver fare")
		acLogTx(who.ID, "fare:"+key, fare)
		n.Dest = key
	case "home":
		if n.Plot == "" && d.Kind != "drv" {
			n.X, n.Z = 0, -33
		}
	}
	n.Cmd = b.Cmd
	cxBump()
	save()
	v := cxState(who.ID)
	v["fare"] = fare
	js(w, v)
}
func cxAssignH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID   string `json:"id"`
		Plot string `json:"plot"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	n := cx2().NPC[b.ID]
	if n == nil || n.Owner != who.ID {
		fail(w, 404, "That NPC doesn't work for you")
		return
	}
	k := cxRoles[n.Role].Kind
	if k != "biz" && k != "guard" {
		fail(w, 400, "This NPC can't be reassigned to a business")
		return
	}
	if msg := cxPlaceOK(who.ID, n.Role, b.Plot, n.ID); msg != "" {
		fail(w, 400, msg)
		return
	}
	cxPayNPC(n)
	n.Plot, n.Cmd = b.Plot, "goto"
	cxBump()
	save()
	js(w, cxState(who.ID))
}
func cxDismissH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	n := cx2().NPC[b.ID]
	if n == nil || n.Owner != who.ID {
		fail(w, 404, "That NPC doesn't work for you")
		return
	}
	cxPayNPC(n)
	if n.Owed > 0 {
		fail(w, 402, "Pay "+n.Name+"'s wages ("+strconv.Itoa(n.Owed)+") before dismissing them")
		return
	}
	delete(cx2().NPC, n.ID)
	delete(cxLease, n.ID)
	cxBump()
	save()
	js(w, cxState(who.ID))
}
func cxPayWagesH(w http.ResponseWriter, r *http.Request) {
	who := cxBegin(w, r, true, &struct{}{})
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	for _, n := range cx2().NPC {
		if n.Owner == who.ID {
			cxPayNPC(n)
		}
	}
	cxBump()
	save()
	js(w, cxState(who.ID))
}

// ---------- business management ----------
func cxOwnPlot(w http.ResponseWriter, who *acWho, id string) *CityPlot {
	p := x18().Land[id]
	if p == nil || p.Owner != who.ID {
		fail(w, 403, "That isn't your plot")
		return nil
	}
	if p.Biz <= 0 {
		fail(w, 400, "Build a business on this plot first")
		return nil
	}
	return p
}
func cxSecH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Plot string `json:"plot"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	if cxOwnPlot(w, who, b.Plot) == nil {
		return
	}
	bz := cxBizOf(b.Plot)
	if bz.Sec >= len(cxSecCost) {
		fail(w, 409, "Security is already at the maximum level")
		return
	}
	cost := cxSecCost[bz.Sec]
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), cost) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	bz.Sec++
	ledger(who.ID, spentAmt(u, cost), "city", "Amlink City security "+b.Plot)
	acLogTx(who.ID, "security:"+b.Plot, cost)
	cxLogAdd(&bz.Log, "security", -cost, "Security level "+strconv.Itoa(bz.Sec))
	cxBump()
	save()
	js(w, cxState(who.ID))
}
func cxStockH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Plot string `json:"plot"`
		N    int    `json:"n"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	p := cxOwnPlot(w, who, b.Plot)
	if p == nil {
		return
	}
	bz := cxBizOf(b.Plot)
	n := b.N
	capS := 40 + 20*p.Biz
	if n < 1 || n > 50 || bz.Stock+n > capS {
		fail(w, 400, "The storeroom holds "+strconv.Itoa(capS)+" units")
		return
	}
	cost := n * 5
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), cost) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	bz.Stock += n
	ledger(who.ID, spentAmt(u, cost), "city", "Amlink City stock "+b.Plot)
	acLogTx(who.ID, "stock:"+b.Plot, cost)
	cxLogAdd(&bz.Log, "stock", -cost, strconv.Itoa(n)+" units")
	save()
	js(w, cxState(who.ID))
}

// ---------- free-roam fictional theft and airport work ----------
// A "task" is a timed action the player must stay in place for. The server checks the clock, the player's real position,
// the cooldowns and the odds; the client only shows the timer.
const cxDayLootCap = 700

func cxTargetPos(kind, target string) (float64, float64, bool) {
	switch kind {
	case "cash", "stock":
		if d := acPlotDefOf(target); d != nil {
			return d.X, d.Z, true
		}
	case "cargo":
		if c, ok := cxCrates[target]; ok {
			return c.X, c.Z, true
		}
	case "job":
		return cxJobX, cxJobZ, true
	}
	return 0, 0, false
}

func cxActStartH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Kind   string   `json:"kind"`
		Target string   `json:"target"`
		Use    []string `json:"use"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	c := cx2()
	t := now()
	zone, px, pz, ok := cxWhere(who.ID)
	if !ok {
		fail(w, 400, "Join the city first")
		return
	}
	for tok, tk := range cxTasks {
		if tk.User == who.ID {
			if t-tk.Start > 150 {
				delete(cxTasks, tok)
			} else {
				fail(w, 409, "You are already busy with something")
				return
			}
		}
	}
	tzone, tx, tz, okp := cxInsidePos(b.Kind, b.Target)
	if !okp {
		fail(w, 400, "Unknown target")
		return
	}
	if zone != tzone {
		if tzone == "out" {
			fail(w, 400, "Step outside first")
		} else {
			fail(w, 400, "Get inside first: enter the building and walk to the vault")
		}
		return
	}
	radius := 5.5
	if b.Kind == "job" {
		radius = 8
	}
	if cxDist(px, pz, tx, tz) > radius {
		fail(w, 400, "Move closer to the vault")
		return
	}
	cr := cxCrimeOf(who.ID)
	cxCrimeTick(who.ID, cr)
	tk := &cxTask{User: who.ID, Kind: b.Kind, Target: b.Target, Start: t}
	day := today()
	if b.Kind == "job" {
		if b.Target != "bag" {
			fail(w, 400, "Unknown job")
			return
		}
		if cr.Wanted > 0 {
			fail(w, 403, "Airport staff won't give you work while you're wanted")
			return
		}
		if left := c.Cool["job:"+who.ID] - t; left > 0 {
			fail(w, 429, "Next shift in "+strconv.Itoa(int(left))+"s")
			return
		}
		if c.Cool["jobday:"+who.ID+":"+day] >= 8 {
			fail(w, 429, "That's enough baggage work for today")
			return
		}
		tk.Dur = 12
		jt := uid() + uid()
		cxTasks[jt] = tk
		js(w, map[string]any{"tok": jt, "dur": tk.Dur, "hot": false, "kind": "job", "radius": radius})
		return
	}
	if b.Kind != "cash" && b.Kind != "stock" && b.Kind != "cargo" {
		fail(w, 400, "Unknown activity")
		return
	}
	if cr.Fine > 0 {
		fail(w, 403, "Pay your outstanding fine first")
		return
	}
	if cr.Wanted >= 3 {
		fail(w, 403, "You're too hot right now. Lay low or pay your fine")
		return
	}
	if left := cr.Next - t; left > 0 {
		fail(w, 429, "Lay low for "+strconv.Itoa(int(left))+"s before another attempt")
		return
	}
	det := 0
	owner := ""
	if b.Kind == "cargo" {
		st, _ := cxAirStatus()
		if st == "LOCKDOWN" {
			fail(w, 403, "The airport is on lockdown")
			return
		}
		cc := cxCrateOf(b.Target)
		if cc.Left <= 0 || cc.Next > t {
			fail(w, 409, "This crate has already been emptied")
			return
		}
		det = 30
		if st == "ALERT" {
			det += 20
		}
		owner = "airport"
	} else {
		p := x18().Land[b.Target]
		if p == nil || p.Biz <= 0 || p.Owner == who.ID {
			fail(w, 400, "You can only target other players' businesses")
			return
		}
		owner = p.Owner
		bz := cxBizOf(b.Target)
		if cr.Tgt[owner] > t {
			fail(w, 429, "You targeted this player recently. Try someone else")
			return
		}
		if bz.Rob+1200 > t {
			fail(w, 429, "This business just had an incident and is on high alert")
			return
		}
		if b.Kind == "cash" && cxPendX(b.Target, p)+bz.Till < 20 {
			fail(w, 409, "There's nothing worth taking right now")
			return
		}
		if b.Kind == "stock" && bz.Stock < 5 {
			fail(w, 409, "The storeroom is nearly empty")
			return
		}
		det = 20 + bz.Sec*18 + cxGuards(b.Target)*10
		if cxGearN(owner, "radio") > 0 {
			det += 8
		}
	}
	if b.Kind != "cash" && cxGearN(who.ID, "tools") < 1 {
		fail(w, 403, "You need a Bypass Kit from the Gear Store")
		return
	}
	for _, u := range b.Use {
		if u == "jammer" && cxGearN(who.ID, "jammer") > 0 {
			tk.Jam = true
		}
		if u == "disguise" && cxGearN(who.ID, "disguise") > 0 {
			tk.Dis = true
		}
	}
	if b.Kind != "cash" {
		cxGearAdd(who.ID, "tools", -1)
	}
	if tk.Jam {
		cxGearAdd(who.ID, "jammer", -1)
		det -= 25
	}
	if tk.Dis {
		cxGearAdd(who.ID, "disguise", -1)
	}
	det = cxMax(5, cxMin(90, det))
	switch b.Kind {
	case "cash":
		tk.Dur = 14 + cxBizOf(b.Target).Sec*5
	case "stock":
		tk.Dur = 18 + cxBizOf(b.Target).Sec*5
	default:
		tk.Dur = 20
	}
	if cxRnd(100) < det {
		tk.Hot = true
		cxRaiseAlarm(who.ID, b.Kind, b.Target, owner)
		add := 1
		if tk.Dis {
			add = 0
		}
		if add > 0 {
			cxAddWanted(who.ID, cr, add)
		}
	}
	cr.Next = t + 30
	tok := uid() + uid()
	cxTasks[tok] = tk
	cxBump()
	save()
	js(w, map[string]any{"tok": tok, "dur": tk.Dur, "hot": tk.Hot, "kind": b.Kind, "radius": radius})
}
func cxLastTok(id string) string {
	for tok, tk := range cxTasks {
		if tk.User == id {
			return tok
		}
	}
	return ""
}
func cxRaiseAlarm(thief, kind, target, owner string) {
	t := now()
	if kind == "cargo" {
		a := &cx2().Air
		a.Alert = t + 120
		a.Hits = append(a.Hits, t)
		if len(a.Hits) > 10 {
			a.Hits = a.Hits[len(a.Hits)-10:]
		}
		sent := 0
		for _, n := range cx2().NPC {
			if n.Plot == "airport" && sent < 6 {
				cxNote(n.Owner, "airport", "Airport security alert: someone is tampering with cargo.")
				sent++
			}
		}
		return
	}
	bz := cxBizOf(target)
	bz.Alert = t + 90
	cxLogAdd(&bz.Inc, "alarm", 0, "Alarm: a break-in attempt")
	cxNote(owner, "alert", "🚨 Alarm at Plot "+strings.TrimPrefix(target, "p")+": someone is breaking in. Head there to defend it.")
}
func cxActFinishH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Tok string `json:"tok"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	tk := cxTasks[b.Tok]
	if tk == nil || tk.User != who.ID {
		fail(w, 400, "That attempt is no longer active (you may have been caught)")
		return
	}
	t := now()
	if t-tk.Start < int64(tk.Dur)-1 {
		fail(w, 400, "Too early")
		return
	}
	delete(cxTasks, b.Tok)
	c := cx2()
	cr := cxCrimeOf(who.ID)
	zone, px, pz, ok := cxWhere(who.ID)
	tzone, tx, tz, _ := cxInsidePos(tk.Kind, tk.Target)
	rad := 9.0
	if !ok || zone != tzone || cxDist(px, pz, tx, tz) > rad {
		cr.Next = t + 60
		cxBump()
		save()
		js(w, map[string]any{"result": "abandoned", "msg": "You left the area, so the attempt fell through.", "state": cxState(who.ID)})
		return
	}
	day := today()
	if tk.Kind == "job" {
		pay := 40 + cxRnd(21)
		pay = pay * (100 + cxAirBonus(who.ID)) / 100
		if cxGearN(who.ID, "cart") > 0 {
			pay = pay * 125 / 100
		}
		cxPay(who.ID, pay)
		ledger(who.ID, pay, "city", "Amlink City airport shift")
		acLogTx(who.ID, "airportjob", -pay)
		c.Cool["job:"+who.ID] = t + 420
		c.Cool["jobday:"+who.ID+":"+day]++
		cxBump()
		save()
		js(w, map[string]any{"result": "job", "got": pay, "msg": "Shift complete. Airport pays 🪙 " + strconv.Itoa(pay), "state": cxState(who.ID)})
		return
	}
	if cr.Day != day {
		cr.Day, cr.Loot = day, 0
	}
	owner := ""
	var plot *CityPlot
	var bz *CxBiz
	chance := 62
	sec, guards := 0, 0
	switch tk.Kind {
	case "stock":
		chance = 58
	case "cargo":
		chance = 55
		owner = "airport"
	}
	if tk.Kind != "cargo" {
		plot = x18().Land[tk.Target]
		if plot == nil || plot.Biz <= 0 {
			js(w, map[string]any{"result": "abandoned", "msg": "That business is gone.", "state": cxState(who.ID)})
			return
		}
		owner = plot.Owner
		bz = cxBizOf(tk.Target)
		sec, guards = bz.Sec, cxGuards(tk.Target)
	}
	chance -= sec*14 + guards*6
	if tk.Hot {
		chance -= 20
	}
	if tk.Jam {
		chance += 15
	}
	chance = cxMax(10, cxMin(88, chance))
	cr.Next = t + 240
	cr.Heists++
	if owner != "airport" {
		cr.Tgt[owner] = t + 3600
	}
	if cxRnd(100) >= chance { // the attempt fails: fine, wanted, and the owner is told
		add := 2
		if tk.Dis {
			add--
		}
		if add > 0 {
			cxAddWanted(who.ID, cr, add)
		}
		fine := cxCharge(who.ID, 60, "fine (failed attempt)")
		if fine < 60 && !S.Users[who.ID].Admin {
			cr.Fine += 60 - fine
		}
		if owner == "airport" {
			cxRaiseAlarm(who.ID, "cargo", tk.Target, owner)
		} else {
			cxLogAdd(&bz.Inc, "foiled", 0, "A break-in attempt was foiled")
			cxNote(owner, "alert", "🛡 A break-in at Plot "+strings.TrimPrefix(tk.Target, "p")+" was foiled.")
		}
		cxBump()
		save()
		js(w, map[string]any{"result": "caught", "msg": "Security spotted you! Fined 🪙 " + strconv.Itoa(fine) + " and wanted.", "state": cxState(who.ID)})
		return
	}
	loot := 0
	note := ""
	switch tk.Kind {
	case "cash":
		cxSettle(tk.Target, plot)
		if bz.Day != day {
			bz.Day, bz.Lost = day, 0
		}
		pct := cxMax(7, 16-sec*3)
		loot = bz.Till * pct / 100
		dayLimit := acBiz[plot.Biz].Rate * 10
		loot = cxMin(loot, cxMin(80+70*plot.Biz, dayLimit-bz.Lost))
		loot = cxMin(loot, cxDayLootCap-cr.Loot)
		if loot < 5 {
			js(w, map[string]any{"result": "empty", "msg": "The till was nearly empty. You walked away with nothing.", "state": cxState(who.ID)})
			return
		}
		bz.Till -= loot
		bz.Lost += loot
		cxLogAdd(&bz.Log, "theft", -loot, "Stolen from the till")
		note = "💸 Someone took 🪙 " + strconv.Itoa(loot) + " from your till at Plot " + strings.TrimPrefix(tk.Target, "p") + "."
	case "stock":
		units := cxMax(1, cxMin(bz.Stock*20/100, 10))
		units = cxMin(units, bz.Stock)
		loot = units * 7
		loot = cxMin(loot, cxDayLootCap-cr.Loot)
		if loot < 7 {
			js(w, map[string]any{"result": "empty", "msg": "You couldn't carry anything more today.", "state": cxState(who.ID)})
			return
		}
		units = loot / 7
		bz.Stock -= units
		bz.Lost += loot
		cxLogAdd(&bz.Log, "theft", -units, "Stock taken")
		note = "📦 Someone took " + strconv.Itoa(units) + " units of stock from Plot " + strings.TrimPrefix(tk.Target, "p") + "."
	case "cargo":
		cc := cxCrateOf(tk.Target)
		loot = cxCrates[tk.Target].Val
		if cxGearN(who.ID, "cart") > 0 {
			loot = loot * 125 / 100
		}
		loot = cxMin(loot, cxDayLootCap-cr.Loot)
		if loot < 10 {
			js(w, map[string]any{"result": "empty", "msg": "You couldn't carry anything more today.", "state": cxState(who.ID)})
			return
		}
		cc.Left--
		cc.Next = t + 900
		a := &c.Air
		a.Hits = append(a.Hits, t)
		if len(a.Hits) > 10 {
			a.Hits = a.Hits[len(a.Hits)-10:]
		}
	}
	cxPay(who.ID, loot)
	ledger(who.ID, loot, "city", "Amlink City theft "+tk.Kind)
	acLogTx(who.ID, "theft:"+tk.Kind, -loot)
	cr.Loot += loot
	if plot != nil {
		bz.Rob = t
		cxLogAdd(&bz.Inc, "theft", -loot, cxName(who.ID)+" got away")
		cxNote(owner, "alert", note+" It will be on high alert for 20 minutes.")
	}
	add := 1
	if tk.Hot {
		add = 2
	}
	if tk.Dis {
		add--
	}
	if add > 0 {
		cxAddWanted(who.ID, cr, add)
	}
	cxBump()
	save()
	js(w, map[string]any{"result": "success", "got": loot, "msg": "You got away with 🪙 " + strconv.Itoa(loot) + ". Police are looking for you.", "state": cxState(who.ID)})
}

// ---------- police ----------
func cxSettleFine(id string, forced bool, useLegal bool) (int, bool) {
	cr := cxCrimeOf(id)
	cxCrimeTick(id, cr)
	total := cr.Fine
	if cr.Wanted > 0 {
		total += cxFineFor(cr.Wanted)
	}
	if total <= 0 {
		return 0, true
	}
	if useLegal && cxGearN(id, "legal") > 0 {
		total /= 2
		cxGearAdd(id, "legal", -1)
	}
	u := S.Users[id]
	if !forced && !spendCoins(u, gpf(id), total) {
		return total, false
	}
	paid := total
	if forced {
		paid = cxCharge(id, total, "fine")
		cr.Fine = total - paid
		if u != nil && u.Admin {
			cr.Fine = 0
		}
	} else {
		cr.Fine = 0
		ledger(id, spentAmt(u, total), "city", "Amlink City fine")
	}
	cr.Wanted = 0
	cxLiveSet(id, 0)
	return paid, true
}
func cxPayFineH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Legal bool `json:"legal"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	paid, ok := cxSettleFine(who.ID, false, b.Legal)
	if !ok {
		fail(w, 402, "The fine is "+strconv.Itoa(paid)+" Ran Coins")
		return
	}
	cxBump()
	save()
	js(w, cxState(who.ID))
}
func cxCaughtH(w http.ResponseWriter, r *http.Request) {
	who := cxBegin(w, r, true, &struct{}{})
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	cr := cxCrimeOf(who.ID)
	cxCrimeTick(who.ID, cr)
	zone, _, _, ok := cxWhere(who.ID)
	if cr.Wanted <= 0 || !ok || zone != "out" || now()-cr.Last < 12 {
		fail(w, 400, "Nobody is chasing you")
		return
	}
	paid, _ := cxSettleFine(who.ID, true, false)
	cr.Busted++
	cr.Next = now() + 300
	cxNote(who.ID, "police", "🚔 You were caught. Fine paid: 🪙 "+strconv.Itoa(paid)+".")
	save()
	js(w, cxState(who.ID))
}
func cxTagH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	if b.ID == who.ID || S.Users[b.ID] == nil {
		fail(w, 400, "Invalid player")
		return
	}
	mz, mx, mzz, ok1 := cxWhere(who.ID)
	tz, tx, tzz, ok2 := cxWhere(b.ID)
	if !ok1 || !ok2 || mz != tz || cxRoomOf(who.ID) != cxRoomOf(b.ID) || cxDist(mx, mzz, tx, tzz) > 6 {
		fail(w, 400, "Get closer to the suspect")
		return
	}
	t := now()
	ca := cxCrimeOf(who.ID)
	cxCrimeTick(who.ID, ca)
	if ca.Wanted > 0 {
		fail(w, 403, "Wanted players can't make arrests")
		return
	}
	cb := cxCrimeOf(b.ID)
	cxCrimeTick(b.ID, cb)
	active := cxLastTok(b.ID)
	if active != "" && cxTasks[active].Kind == "job" {
		active = ""
	}
	if cb.Wanted <= 0 && active == "" {
		fail(w, 400, "That player isn't a suspect")
		return
	}
	if ca.Tag > t {
		fail(w, 429, "Wait a moment before another arrest")
		return
	}
	ca.Tag = t + 120
	if active != "" {
		delete(cxTasks, active)
		cxAddWanted(b.ID, cb, 2)
	}
	paid, _ := cxSettleFine(b.ID, true, false)
	cb.Busted++
	cb.Next = t + 300
	bounty := 0
	if paid > 0 {
		bounty = cxMin(120, paid/2)
		cxPay(who.ID, bounty)
		ledger(who.ID, bounty, "city", "Amlink City bounty")
		acLogTx(who.ID, "bounty", -bounty)
	}
	cxNote(b.ID, "police", "🚔 "+cxName(who.ID)+" stopped you. Fine: 🪙 "+strconv.Itoa(paid)+".")
	save()
	v := cxState(who.ID)
	v["bounty"] = bounty
	js(w, v)
}

// ---------- janitor: wages, till settlement, wanted decay, cleanup ----------
func cxJanitor() {
	for {
		time.Sleep(20 * time.Second)
		mu.Lock()
		ch := false
		t := now()
		for _, n := range cx2().NPC {
			if cxPayNPC(n) {
				ch = true
			}
		}
		for k, p := range x18().Land {
			cxSettle(k, p)
			b := cxBizOf(k)
			if p.Biz > 0 && b.Stock == 0 && cxThrottle("lowstock:"+k, 3600) {
				cxNote(p.Owner, "business", "📦 Plot "+strings.TrimPrefix(k, "p")+" is out of stock. Sales are slower until you restock.")
			}
			ch = true
		}
		for id, cr := range cx2().Crime {
			if cr.Wanted > 0 {
				w0 := cr.Wanted
				cxCrimeTick(id, cr)
				if cr.Wanted != w0 {
					ch = true
				}
			}
		}
		for tok, tk := range cxTasks {
			if t-tk.Start > 300 {
				delete(cxTasks, tok)
			}
		}
		for id, l := range cxLease {
			if t-l.TS > 60 {
				delete(cxLease, id)
			}
		}
		if ch {
			save()
		}
		mu.Unlock()
	}
}

func init() {
	for path, h := range map[string]http.HandlerFunc{
		"/api/city/x/state": cxStateH, "/api/city/x/gearbuy": cxGearBuyH, "/api/city/x/hire": cxHireH, "/api/city/x/cmd": cxCmdH,
		"/api/city/x/assign": cxAssignH, "/api/city/x/dismiss": cxDismissH, "/api/city/x/paywages": cxPayWagesH,
		"/api/city/x/sec": cxSecH, "/api/city/x/stock": cxStockH, "/api/city/x/actstart": cxActStartH, "/api/city/x/actfinish": cxActFinishH,
		"/api/city/x/payfine": cxPayFineH, "/api/city/x/caught": cxCaughtH, "/api/city/x/tag": cxTagH,
	} {
		http.HandleFunc(path, h)
	}
	go cxJanitor()
}

// ---------- friends, invites and joining a friend's lobby ----------
// A friend is a mutual follow. Joining a friend still respects the 15-real-player lobby limit.
type cxInv struct {
	From string
	TS   int64
}

var cxInvites = map[string][]cxInv{} // recipient id -> invites (guarded by mu)

func cxMutual(a, b *User) bool {
	return a != nil && b != nil && !a.Banned && !b.Banned && !blk(a, b) && has(a.Following, b.ID) && has(b.Following, a.ID)
}
func cxRoomLabel(rid string) string {
	if strings.HasPrefix(rid, "c:") {
		return "Room " + rid[2:]
	}
	if strings.HasPrefix(rid, "p:") {
		return "Public lobby " + rid[2:]
	}
	return rid
}
func cxFriendRooms(ids []string) (map[string]string, map[string]int) {
	acMu.Lock()
	defer acMu.Unlock()
	rs := map[string]string{}
	ns := map[string]int{}
	for _, id := range ids {
		if rid, ok := acWhere[id]; ok {
			if rm := acRooms[rid]; rm != nil {
				rs[id] = rid
				ns[id] = len(rm.P)
			}
		}
	}
	return rs, ns
}
func cxInvitesFor(id string) []map[string]any {
	t := now()
	keep := []cxInv{}
	out := []map[string]any{}
	for _, iv := range cxInvites[id] {
		if t-iv.TS > 300 {
			continue
		}
		if _, _, _, ok := cxWhere(iv.From); !ok {
			continue
		}
		keep = append(keep, iv)
		out = append(out, map[string]any{"from": iv.From, "name": cxName(iv.From), "ts": iv.TS})
	}
	if len(keep) == 0 {
		delete(cxInvites, id)
	} else {
		cxInvites[id] = keep
	}
	return out
}
func cxFriendsH(w http.ResponseWriter, r *http.Request) {
	who := cxBegin(w, r, false, nil)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	me := S.Users[who.ID]
	ids := []string{}
	for _, fid := range me.Following {
		if cxMutual(me, S.Users[fid]) {
			ids = append(ids, fid)
		}
	}
	rooms, counts := cxFriendRooms(ids)
	friends := []map[string]any{}
	for _, fid := range ids {
		rid := rooms[fid]
		friends = append(friends, map[string]any{"id": fid, "name": cxName(fid), "online": rid != "", "room": cxRoomLabel(rid), "here": counts[fid], "full": counts[fid] >= acCap})
	}
	sort.Slice(friends, func(i, j int) bool {
		a, b := friends[i], friends[j]
		if a["online"].(bool) != b["online"].(bool) {
			return a["online"].(bool)
		}
		return a["name"].(string) < b["name"].(string)
	})
	if len(friends) > 60 {
		friends = friends[:60]
	}
	incoming := []map[string]any{}
	for id, o := range S.Users {
		if len(incoming) >= 30 {
			break
		}
		if has(o.Following, who.ID) && !has(me.Following, id) && !blk(me, o) && !o.Banned {
			incoming = append(incoming, map[string]any{"id": id, "name": cxName(id)})
		}
	}
	sent := []map[string]any{}
	for _, fid := range me.Following {
		if o := S.Users[fid]; o != nil && !has(o.Following, who.ID) && len(sent) < 30 {
			sent = append(sent, map[string]any{"id": fid, "name": cxName(fid)})
		}
	}
	js(w, map[string]any{"friends": friends, "incoming": incoming, "sent": sent, "invites": cxInvitesFor(who.ID), "cap": acCap})
}
func cxFriendAddH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	id := b.ID
	if id == "" {
		n := strings.TrimPrefix(strings.TrimSpace(b.Name), "@")
		for uid2, o := range S.Users {
			if n != "" && strings.EqualFold(o.Username, n) {
				id = uid2
				break
			}
		}
	}
	u, o := S.Users[who.ID], S.Users[id]
	if o == nil || id == who.ID || blk(u, o) {
		fail(w, 404, "Player not found")
		return
	}
	e := x()
	msg := "Friend request sent"
	switch {
	case has(u.Following, id):
		if has(o.Following, who.ID) {
			msg = "You are already friends"
		} else {
			msg = "Request already sent"
		}
	case has(e.Req[id], who.ID):
		msg = "Request already sent"
	case e.Priv[id]:
		e.Req[id] = append(e.Req[id], who.ID)
		note(id, who.ID, "freq", "")
		save()
	default:
		u.Following = append(u.Following, id)
		note(id, who.ID, "follow", "")
		if has(o.Following, who.ID) {
			msg = "You are now friends!"
		}
		save()
	}
	js(w, map[string]any{"ok": true, "msg": msg, "name": cxName(id)})
}
func cxFriendRemoveH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	u := S.Users[who.ID]
	if has(u.Following, b.ID) {
		u.Following = del(u.Following, b.ID)
		save()
	}
	js(w, map[string]bool{"ok": true})
}
func cxInviteH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	if !cxMutual(S.Users[who.ID], S.Users[b.ID]) {
		fail(w, 403, "You can only invite friends (you both follow each other)")
		return
	}
	if _, _, _, ok := cxWhere(who.ID); !ok {
		fail(w, 404, "Join the city first")
		return
	}
	if !cxThrottle("inv:"+who.ID+":"+b.ID, 15) {
		fail(w, 429, "You just invited them. Give it a few seconds")
		return
	}
	list := []cxInv{}
	for _, iv := range cxInvites[b.ID] {
		if iv.From != who.ID {
			list = append(list, iv)
		}
	}
	cxInvites[b.ID] = append(list, cxInv{who.ID, now()})
	cxNote(b.ID, "invite", "🎮 "+cxName(who.ID)+" invited you to play in Amlink City.")
	js(w, map[string]bool{"ok": true})
}
func cxJoinFriendH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	ok := cxMutual(S.Users[who.ID], S.Users[b.ID]) && b.ID != who.ID
	prof := acProf(who.ID)
	look, car, char := prof.Look, prof.Car, prof.Char
	mu.Unlock()
	if !ok {
		fail(w, 403, "You can only join friends (you both follow each other)")
		return
	}
	acMu.Lock()
	defer acMu.Unlock()
	rid := acWhere[b.ID]
	rm := acRooms[rid]
	if rm == nil || rm.P[b.ID] == nil {
		fail(w, 404, "Your friend isn't in the city right now")
		return
	}
	if acWhere[who.ID] == rid {
		js(w, map[string]any{"same": true})
		return
	}
	if len(rm.P) >= acCap {
		fail(w, 409, "Their lobby is full ("+strconv.Itoa(acCap)+" players). Try again in a moment")
		return
	}
	f := rm.P[b.ID]
	acLeaveLocked(who.ID)
	k := len(rm.P)
	x0, z0 := float64(k%5-2)*2, 8+float64(k/5)*2
	if f.Zone == "out" {
		x0, z0 = acClamp(f.X+1.8, -500, 500), acClamp(f.Z+1.8, -500, 500)
	}
	p := &acPlayer{ID: who.ID, Name: who.Name, Zone: "out", X: x0, Z: z0, Emote: -1, Say: -1, Last: time.Now().UnixMilli(), Seen: now(), Look: look, Car: car, Char: char, Blocked: who.Blocked}
	rm.P[who.ID] = p
	acWhere[who.ID] = rid
	code := ""
	if strings.HasPrefix(rid, "c:") {
		code = rid[2:]
	}
	js(w, map[string]any{"room": rid, "code": code, "cap": acCap, "me": who.ID, "x": p.X, "z": p.Z, "zone": p.Zone, "n": len(rm.P)})
}
func init() {
	for path, h := range map[string]http.HandlerFunc{
		"/api/city/x/friends": cxFriendsH, "/api/city/x/friendadd": cxFriendAddH, "/api/city/x/friendremove": cxFriendRemoveH,
		"/api/city/x/invite": cxInviteH, "/api/city/x/joinfriend": cxJoinFriendH,
	} {
		http.HandleFunc(path, h)
	}
}

// ---------- village houses, toy blaster ----------
// The village has 16 one-storey houses (zones v1..v16). Doors face south; the layout matches the client.
var cxVilX = []float64{-52, -42, -21.5, -9, 9, 21.5, 39, 52}

func cxVil(z string) bool {
	if len(z) < 2 || z[0] != 'v' {
		return false
	}
	n, err := strconv.Atoi(z[1:])
	return err == nil && n >= 1 && n <= 16
}
func cxEqOf(id string) int {
	acMu.Lock()
	defer acMu.Unlock()
	rm := acRooms[acWhere[id]]
	if rm == nil {
		return 0
	}
	if p := rm.P[id]; p != nil {
		return p.Eq
	}
	return 0
}

func init() {
	for i, x := range cxVilX {
		acDoors["v"+strconv.Itoa(i+1)] = [2]float64{x, -205}
		acDoors["v"+strconv.Itoa(i+9)] = [2]float64{x, -237}
	}
}


// ---------- enterable companies and airport, health, guards, raider camp ----------
// Combat is stylised and non-graphic: stun pulses, a knock-out and a respawn at the plaza. Nobody is hurt permanently.
// Players' blasters only affect raiders and cost nothing to other players, so there is no player-vs-player griefing.
func cxCoZone(z string) bool { return z == "airport" || (strings.HasPrefix(z, "co:") && len(z) > 3) }
func cxCoDoor(z string) [2]float64 {
	if z == "airport" {
		return [2]float64{-138, -129.5}
	}
	if d := acPlotDefOf(z[3:]); d != nil {
		return [2]float64{d.X, d.Z + 6.5}
	}
	return [2]float64{0, 0}
}
func cxPlotEnterable(z string) bool {
	if z == "airport" {
		return true
	}
	p := x18().Land[z[3:]]
	return p != nil && p.Biz > 0
}

const cxVaultX, cxVaultZ = 0.0, -8.0
const cxStockX, cxStockZ = -7.0, -8.0

func cxInsidePos(kind, target string) (string, float64, float64, bool) {
	switch kind {
	case "cash":
		return "co:" + target, cxVaultX, cxVaultZ, true
	case "stock":
		return "co:" + target, cxStockX, cxStockZ, true
	case "cargo":
		if c, ok := cxCrates[target]; ok {
			return "airport", c.X, c.Z, true
		}
	case "job":
		return "out", cxJobX, cxJobZ, true
	}
	return "", 0, 0, false
}

type cxCamp struct {
	HP    [8]int
	Clear int64
}
type cxBase struct {
	ID, Zone string
	X, Z, R  float64 // raiders stand on a ring of radius R around X,Z
	Door     [2]float64
}

// Two bandit hideouts: a lodge in the mountains and a fort on Blackwater Island. Each has a ring of 8 bandits outside and a lodge/fort inside with the loot.
var cxBases = []cxBase{
	{"mt", "lodge", -190, -468, 9, [2]float64{-190, -481.5}},
	{"isl", "fort", -60, 266, 10, [2]float64{-60, 253}},
	{"i6", "z6", -420, 360, 9, [2]float64{-420, 360}},
	{"i7", "z7", 210, 430, 9, [2]float64{210, 430}},
	{"i8", "z8", 470, 100, 9, [2]float64{470, 100}},
}

func cxBaseOf(id string) *cxBase {
	for i := range cxBases {
		if cxBases[i].ID == id {
			return &cxBases[i]
		}
	}
	return nil
}
func cxBaseByZone(z string) *cxBase {
	for i := range cxBases {
		if cxBases[i].Zone == z {
			return &cxBases[i]
		}
	}
	return nil
}
func cxBanditZone(z string) bool { return cxBaseByZone(z) != nil }

var cxCamps = map[string]*cxCamp{} // lobby id|base id -> state (guarded by mu)
var cxHitAt = map[string]int64{}

const cxChestX, cxChestZ = 0.0, -7.0 // the chest inside the lodge/fort

func cxRaiderPos(b *cxBase, i int) (float64, float64) {
	a := float64(i) * math.Pi / 4
	return b.X + math.Cos(a)*b.R, b.Z + math.Sin(a)*b.R
}
func cxAlive(c *cxCamp) int {
	n := 0
	for _, h := range c.HP {
		if h > 0 {
			n++
		}
	}
	return n
}
func cxCampOf(room, base string) *cxCamp {
	key := room + "|" + base
	c := cxCamps[key]
	if c == nil {
		c = &cxCamp{}
		for i := range c.HP {
			c.HP[i] = 100
		}
		cxCamps[key] = c
	}
	if cx2().Isl[base] != nil && cxAlive(c) > 0 { // an owned island is bandit-free in every room
		for i := range c.HP {
			c.HP[i] = 0
		}
	}
	if cxAlive(c) == 0 && c.Clear > 0 && time.Now().UnixMilli()-c.Clear > 240000 && cx2().Isl[base] == nil {
		for i := range c.HP {
			c.HP[i] = 100
		}
		c.Clear = 0
	}
	return c
}

// ---------- weapons ----------
// Game stats only: damage per hit, minimum time between shots, and range. Combat is non-graphic: bandits are "downed", players are knocked out.
type cxWeapon struct {
	Name   string
	Dmg    int
	RateMs int64
	Range  float64
}

var cxWeap = map[int]cxWeapon{1: {"Pistol", 22, 300, 55}, 2: {"Assault rifle", 12, 100, 80}, 3: {"Sniper rifle", 70, 1200, 160}}
var cxGunIDs = map[string]int{"pistol": 1, "rifle": 2, "sniper": 3}

func cxGunOf(n *CxNPC) string {
	if n.Gun != "" {
		return n.Gun
	}
	if n.Armed {
		return "pistol"
	}
	return ""
}
func cxArmedWith(owner, gun string) int {
	k := 0
	for _, o := range cx2().NPC {
		if o.Owner == owner && cxGunOf(o) == gun {
			k++
		}
	}
	return k
}
func cxArmedCount(owner string) int {
	k := 0
	for _, o := range cx2().NPC {
		if o.Owner == owner && cxGunOf(o) != "" {
			k++
		}
	}
	return k
}

// cxMigrate turns the old toy blasters into pistols.
func cxMigrate(id string) {
	if n := cxGearN(id, "blaster"); n > 0 {
		cxGearAdd(id, "pistol", n)
		cxGearAdd(id, "blaster", -n)
	}
}
func cxHpOf(id string) int {
	acMu.Lock()
	defer acMu.Unlock()
	rm := acRooms[acWhere[id]]
	if rm == nil || rm.P[id] == nil {
		return 100
	}
	return 100 - rm.P[id].Dmg
}
type cxSnap struct {
	ID, Room, Zone string
	X, Z           float64
	Dmg            int
}

func cxSnapshot() []cxSnap {
	acMu.Lock()
	defer acMu.Unlock()
	out := []cxSnap{}
	for rid, rm := range acRooms {
		for id, p := range rm.P {
			out = append(out, cxSnap{id, rid, p.Zone, p.X, p.Z, p.Dmg})
		}
	}
	return out
}

// cxApplyDmg adds damage, heals slowly when nobody is hurting you, and respawns knocked-out players at the plaza.
func cxApplyDmg(dmg map[string]int, ms int64) ([]string, int) {
	acMu.Lock()
	defer acMu.Unlock()
	ko := []string{}
	back := 0
	for _, rm := range acRooms {
		for id, p := range rm.P {
			if v := dmg[id]; v > 0 && p.Dmg < 100 {
				p.Dmg += v
				p.HurtAt = ms
				if p.Dmg >= 100 {
					p.Dmg = 100
					p.Down = ms + 7000
					ko = append(ko, id)
				}
			} else if p.Dmg > 0 && p.Dmg < 100 && ms-p.HurtAt > 6000 {
				p.Dmg = cxMax(0, p.Dmg-3)
			}
			if p.Dmg >= 100 && ms >= p.Down {
				p.Dmg = 0
				p.Zone, p.X, p.Z, p.Y, p.A, p.Half = "out", 0, 8, 0, 0, 0
				p.Last = ms
				p.Resp = true
				back++
			}
		}
	}
	if len(ko) > 0 || back > 0 {
		cxVerN++
	}
	return ko, back
}
func cxKnockedOut(id string) {
	hadTask := false
	for tok, tk := range cxTasks {
		if tk.User != id {
			continue
		}
		if tk.Kind == "cash" || tk.Kind == "stock" || tk.Kind == "cargo" {
			hadTask = true
		}
		if tk.Kind == "cash" || tk.Kind == "stock" {
			if p := x18().Land[tk.Target]; p != nil {
				cxLogAdd(&cxBizOf(tk.Target).Inc, "stopped", 0, cxName(id)+" was stopped by security")
				cxNote(p.Owner, "alert", "🛡 Your guards stopped an intruder at Plot "+strings.TrimPrefix(tk.Target, "p")+".")
			}
		}
		delete(cxTasks, tok)
	}
	if hadTask {
		cr := cxCrimeOf(id)
		cxAddWanted(id, cr, 1)
		cr.Next = now() + 300
	}
	fee := cxCharge(id, 40, "hospital bill")
	cxNote(id, "police", "💫 You were knocked out. Hospital bill 🪙 "+strconv.Itoa(fee)+". You woke up at the plaza.")
}
func cxCombatTick() {
	snaps := cxSnapshot()
	if len(snaps) == 0 {
		return
	}
	ms := time.Now().UnixMilli()
	dmg := map[string]int{}
	for _, s := range snaps {
		if s.Dmg >= 100 {
			continue
		}
		d := 0.0
		switch {
		case strings.HasPrefix(s.Zone, "co:"):
			plot := s.Zone[3:]
			p := x18().Land[plot]
			tok := cxLastTok(s.ID)
			if p == nil || p.Owner == s.ID || tok == "" {
				break
			}
			if k := cxTasks[tok].Kind; k != "cash" && k != "stock" {
				break
			}
			for _, n := range cxStaff(plot) {
				if n.Role == "guard" && n.Owed == 0 {
					switch cxGunOf(n) {
					case "rifle":
						d += 11
					case "pistol":
						d += 7
					default:
						d += 4
					}
				}
			}
			if d > 0 {
				d *= 1 + 0.15*float64(cxBizOf(plot).Sec)
			}
		case s.Zone == "airport":
			if tok := cxLastTok(s.ID); tok != "" && cxTasks[tok].Kind == "cargo" {
				d = 8
				if st, _ := cxAirStatus(); st != "NORMAL" {
					d = 12
				}
			}
		case s.Zone == "out":
			for i := range cxBases {
				b := &cxBases[i]
				if cxDist(s.X, s.Z, b.X, b.Z) < 46 {
					if n := cxAlive(cxCampOf(s.Room, b.ID)); n > 0 {
						if v := float64(cxMin(8, n+1)); v > d {
							d = v
						}
					}
				}
			}
			for _, ist := range cx2().Isl {
				if ist.Pres == s.ID {
					continue
				}
				for _, ib := range ist.B {
					if ib.K == "tower" && ib.HP > 0 && cxDist(s.X, s.Z, ib.X, ib.Z) < 36 {
						d += 3
					}
				}
			}
		}
		if d <= 0 {
			continue
		}
		red := 1.0
		if cxGearN(s.ID, "vest") > 0 {
			red -= 0.4
		}
		gn := 0
		for _, n := range cx2().NPC {
			if n.Owner == s.ID && cxGunOf(n) != "" && n.Owed == 0 && (n.Cmd == "follow" || n.Cmd == "escort") {
				gn++
			}
		}
		red -= 0.15 * float64(cxMin(gn, 2))
		if red < 0.25 {
			red = 0.25
		}
		if v := int(math.Ceil(d * red)); v > 0 {
			dmg[s.ID] = v
		}
	}
	// armed bodyguards fire back at nearby bandits
	for _, s := range snaps {
		if s.Zone != "out" || s.Dmg >= 100 {
			continue
		}
		for i := range cxBases {
			b := &cxBases[i]
			if cxDist(s.X, s.Z, b.X, b.Z) > 52 {
				continue
			}
			c := cxCampOf(s.Room, b.ID)
			for _, n := range cx2().NPC {
				g := cxGunOf(n)
				if n.Owner != s.ID || g == "" || n.Owed > 0 || (n.Cmd != "follow" && n.Cmd != "escort") {
					continue
				}
				per := 5
				if g == "rifle" {
					per = 9
				}
				best, bd := -1, 1e9
				for k := range c.HP {
					if c.HP[k] > 0 {
						rx, rz := cxRaiderPos(b, k)
						if dd := cxDist(rx, rz, s.X, s.Z); dd < bd {
							best, bd = k, dd
						}
					}
				}
				if best >= 0 && bd < 50 {
					c.HP[best] -= per
					if c.HP[best] <= 0 {
						c.HP[best] = 0
						if cxAlive(c) == 0 {
							c.Clear = ms
						}
					}
				}
			}
		}
	}
	ko, _ := cxApplyDmg(dmg, ms)
	for _, id := range ko {
		cxKnockedOut(id)
	}
	if len(ko) > 0 {
		save()
	}
}
func cxCombatLoop() {
	for {
		time.Sleep(time.Second)
		mu.Lock()
		islWarTick()
		cxCombatTick()
		mu.Unlock()
	}
}

func cxHitH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Base string `json:"base"`
		I    int    `json:"i"`
		Heli bool   `json:"heli"`
		Army bool   `json:"army"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	base := cxBaseOf(b.Base)
	zone, px, pz, ok := cxWhere(who.ID)
	if !ok || zone != "out" || base == nil || b.I < 0 || b.I > 7 {
		fail(w, 400, "Nothing to hit here")
		return
	}
	wp, has := cxWeap[cxEqOf(who.ID)]
	if b.Heli {
		wp, has = cxWeapon{"Chopper missile", 55, 1000, 320}, true
	}
	if b.Army {
		sold := 0
		for _, o := range cx2().Isl {
			if o.Pres == who.ID && o.Sold > sold {
				sold = o.Sold
			}
		}
		if sold < 3 {
			fail(w, 400, "You need an army (3+ soldiers)")
			return
		}
		wp, has = cxWeapon{"Army fire", 14 + cxMin(sold, 40)/2, 700, 600}, true
	}
	if !has {
		fail(w, 400, "Equip a weapon first")
		return
	}
	ms := time.Now().UnixMilli()
	if ms-cxHitAt[who.ID] < wp.RateMs-25 {
		js(w, map[string]any{"ok": false})
		return
	}
	cxHitAt[who.ID] = ms
	c := cxCampOf(cxRoomOf(who.ID), base.ID)
	rx, rz := cxRaiderPos(base, b.I)
	if c.HP[b.I] <= 0 || cxDist(px, pz, rx, rz) > wp.Range {
		js(w, map[string]any{"ok": false, "hp": c.HP[b.I]})
		return
	}
	c.HP[b.I] -= wp.Dmg
	if c.HP[b.I] <= 0 {
		c.HP[b.I] = 0
		if cxAlive(c) == 0 {
			c.Clear = ms
			cxNote(who.ID, "camp", "🏴 The hideout is clear. Go inside and open the treasure chest!")
		}
	}
	acMu.Lock() // a hit is also a shot, so other players see the tracer
	if rm := acRooms[acWhere[who.ID]]; rm != nil && rm.P[who.ID] != nil {
		rm.P[who.ID].Fc = (rm.P[who.ID].Fc + 1) % 1000
		rm.P[who.ID].LastFire = ms
	}
	acMu.Unlock()
	js(w, map[string]any{"ok": true, "hp": c.HP[b.I]})
}
func cxCampH(w http.ResponseWriter, r *http.Request) {
	who := cxBegin(w, r, false, nil)
	if who == nil {
		return
	}
	id := r.URL.Query().Get("b")
	if id == "" {
		id = "mt"
	}
	base := cxBaseOf(id)
	if base == nil {
		fail(w, 400, "Unknown hideout")
		return
	}
	mu.Lock()
	defer mu.Unlock()
	c := cxCampOf(cxRoomOf(who.ID), base.ID)
	hp := []int{}
	for _, h := range c.HP {
		hp = append(hp, h)
	}
	left := 0
	if cxAlive(c) == 0 && c.Clear > 0 {
		left = cxMax(0, int((240000-(time.Now().UnixMilli()-c.Clear))/1000))
	}
	t := now()
	js(w, map[string]any{"base": base.ID, "hp": hp, "cleared": cxAlive(c) == 0, "respawn": left, "chestWait": cxMax(0, int(cx2().Cool["chest:"+who.ID+":"+base.ID]-t)), "my": cxHpOf(who.ID)})
}
func cxChestH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Base string `json:"base"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	base := cxBaseOf(b.Base)
	zone, px, pz, ok := cxWhere(who.ID)
	if base == nil || !ok || zone != base.Zone || cxDist(px, pz, cxChestX, cxChestZ) > 5.5 {
		fail(w, 400, "Walk up to the treasure chest inside")
		return
	}
	c := cxCampOf(cxRoomOf(who.ID), base.ID)
	if cxAlive(c) > 0 {
		fail(w, 403, "The bandits outside are still guarding it")
		return
	}
	cl := cx2()
	t := now()
	key := "chest:" + who.ID + ":" + base.ID
	if left := cl.Cool[key] - t; left > 0 {
		fail(w, 429, "You already looted it. Come back in "+strconv.Itoa(int(left/60)+1)+" min")
		return
	}
	cl.Cool[key] = t + 900
	got := 220 + cxRnd(181)
	cxPay(who.ID, got)
	ledger(who.ID, got, "city", "Amlink City treasure")
	acLogTx(who.ID, "treasure", -got)
	extra := ""
	if cxRnd(100) < 40 && cxGearN(who.ID, "medkit") < 5 {
		cxGearAdd(who.ID, "medkit", 1)
		extra = " and a Medkit"
	}
	save()
	v := cxState(who.ID)
	v["msg"] = "💰 Treasure! +🪙 " + strconv.Itoa(got) + extra
	js(w, v)
}
func cxUseH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Item string `json:"item"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	if b.Item != "medkit" || cxGearN(who.ID, "medkit") < 1 {
		fail(w, 400, "You don't have that")
		return
	}
	if !cxThrottle("use:"+who.ID, 4) {
		fail(w, 429, "One moment")
		return
	}
	acMu.Lock()
	rm := acRooms[acWhere[who.ID]]
	healed := false
	if rm != nil && rm.P[who.ID] != nil && rm.P[who.ID].Dmg > 0 && rm.P[who.ID].Dmg < 100 {
		rm.P[who.ID].Dmg = 0
		healed = true
	}
	acMu.Unlock()
	if !healed {
		fail(w, 400, "You're not hurt")
		return
	}
	cxGearAdd(who.ID, "medkit", -1)
	save()
	js(w, cxState(who.ID))
}

var cxPickSpots = map[string][2]float64{"green": {5, -213}, "plaza": {9, 9}}

func cxPickupH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Spot string `json:"spot"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	cxMigrate(who.ID)
	sp, ok := cxPickSpots[b.Spot]
	zone, px, pz, ok2 := cxWhere(who.ID)
	if !ok || !ok2 || zone != "out" || cxDist(px, pz, sp[0], sp[1]) > 5 {
		fail(w, 400, "Walk up to the weapon rack")
		return
	}
	if cxGearN(who.ID, "pistol")+cxGearN(who.ID, "rifle")+cxGearN(who.ID, "sniper") >= 1 {
		fail(w, 409, "You already carry a weapon. Buy more at the Gear Store")
		return
	}
	cxGearAdd(who.ID, "pistol", 1)
	save()
	js(w, cxState(who.ID))
}
func cxArmH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID  string `json:"id"`
		On  bool   `json:"on"`
		Gun string `json:"gun"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	cxMigrate(who.ID)
	n := cx2().NPC[b.ID]
	if n == nil || n.Owner != who.ID {
		fail(w, 404, "That NPC doesn't work for you")
		return
	}
	k := cxRoles[n.Role].Kind
	if k != "comp" && k != "guard" && n.Role != "air_guard" {
		fail(w, 400, "This NPC can't carry a weapon")
		return
	}
	if b.On {
		if b.Gun != "pistol" && b.Gun != "rifle" {
			fail(w, 400, "Guards carry a pistol or an assault rifle")
			return
		}
		free := cxGearN(who.ID, b.Gun) - cxArmedWith(who.ID, b.Gun)
		if cxGunOf(n) == b.Gun {
			free++
		}
		if free < 1 {
			fail(w, 409, "You need a spare "+cxWeap[cxGunIDs[b.Gun]].Name+" (buy one at the Gear Store)")
			return
		}
		n.Gun, n.Armed = b.Gun, true
	} else {
		n.Gun, n.Armed = "", false
	}
	cxBump()
	save()
	js(w, cxState(who.ID))
}

// The player's own weapon: equip one of the guns you own (pistol, assault rifle or sniper rifle).
func cxEquipH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		On  bool   `json:"on"`
		Gun string `json:"gun"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	v := 0
	if b.On {
		mu.Lock()
		cxMigrate(who.ID)
		id, known := cxGunIDs[b.Gun]
		free := cxGearN(who.ID, b.Gun) - cxArmedWith(who.ID, b.Gun)
		mu.Unlock()
		if !known || free < 1 {
			fail(w, 403, "You don't have a spare "+b.Gun+". Buy one at the Gear Store")
			return
		}
		v = id
	}
	acMu.Lock()
	defer acMu.Unlock()
	rm := acRooms[acWhere[who.ID]]
	if rm == nil || rm.P[who.ID] == nil {
		fail(w, 404, "Join the city first")
		return
	}
	if rm.P[who.ID].Eq != v {
		rm.P[who.ID].Eq = v
		cxVerN++
	}
	js(w, map[string]int{"eq": v})
}
func cxFireH(w http.ResponseWriter, r *http.Request) {
	who := cxBegin(w, r, true, &struct{}{})
	if who == nil {
		return
	}
	acMu.Lock()
	defer acMu.Unlock()
	rm := acRooms[acWhere[who.ID]]
	if rm == nil || rm.P[who.ID] == nil {
		fail(w, 404, "Join the city first")
		return
	}
	p := rm.P[who.ID]
	wp, has := cxWeap[p.Eq]
	if !has {
		fail(w, 400, "Equip a weapon first")
		return
	}
	ms := time.Now().UnixMilli()
	if ms-p.LastFire < wp.RateMs-25 {
		js(w, map[string]any{"ok": false})
		return
	}
	p.LastFire = ms
	p.Fc = (p.Fc + 1) % 1000
	js(w, map[string]any{"ok": true, "f": p.Fc})
}
func init() {
	for _, b := range cxBases {
		acDoors[b.Zone] = b.Door
	}
	for path, h := range map[string]http.HandlerFunc{
		"/api/city/x/hit": cxHitH, "/api/city/x/camp": cxCampH, "/api/city/x/chest": cxChestH, "/api/city/x/use": cxUseH,
		"/api/city/x/pickup": cxPickupH, "/api/city/x/arm": cxArmH, "/api/city/x/equip": cxEquipH, "/api/city/x/fire": cxFireH,
	} {
		http.HandleFunc(path, h)
	}
	go cxCombatLoop()
}

// ---------- characters ----------
// Five playable characters: 0 Ethan, 1 Marcus, 3 Maya are free; 2 Kai and 4 Zara are for sale. Ownership uses the normal item shop ("char:N").
var cxCharP = []int{0, 0, 500, 0, 650}

func cxCharH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID int `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	if b.ID < 0 || b.ID >= len(cxCharP) {
		mu.Unlock()
		fail(w, 400, "Unknown character")
		return
	}
	p := acProf(who.ID)
	if !acOwns(p, "char:"+strconv.Itoa(b.ID)) {
		mu.Unlock()
		fail(w, 403, "You don't own that character yet")
		return
	}
	p.Char = b.ID
	save()
	mu.Unlock()
	acMu.Lock()
	if rm := acRooms[acWhere[who.ID]]; rm != nil && rm.P[who.ID] != nil {
		rm.P[who.ID].Char = b.ID
	}
	acMu.Unlock()
	js(w, map[string]int{"char": b.ID})
}
func init() {
	http.HandleFunc("/api/city/x/char", cxCharH)
}

// ================= Islands: sale, claims, presidents, building, army, war =================
// Eight islands: 5 for sale, 3 held by bandits (clear the camp, then claim). The owner is the President.
// A President who is knocked out by another player loses the presidency to that player.
type IslDef struct {
	ID, Name, Kind, Ore string
	X, Z, R             float64
	Price               int
}

var islDefs = []IslDef{
	{"i1", "Palm Cay", "sale", "gold", -300, 200, 40, 20000},
	{"i2", "Coral Reef", "sale", "pearls", -190, 330, 44, 25000},
	{"i3", "Sunset Key", "sale", "", 40, 380, 42, 15000},
	{"i4", "Emerald Isle", "sale", "emerald", 240, 40, 42, 35000},
	{"i5", "Pearl Bay", "sale", "oil", 400, -120, 46, 45000},
	{"i6", "Skull Rock", "bandit", "iron", -420, 360, 46, 0},
	{"i7", "Iron Fang", "bandit", "diamond", 210, 430, 48, 0},
	{"i8", "Dead Man's Reef", "bandit", "oil", 470, 100, 50, 0},
}

type IslWar struct {
	From   string  `json:"from"`
	To     string  `json:"to"`
	Att    string  `json:"att"`
	Start  int64   `json:"start"`
	Eta    int64   `json:"eta"`
	End    int64   `json:"end"`
	Phase  string  `json:"phase"`
	Landed int     `json:"landed"`
	Tanks  int     `json:"tanks"`
	Ctl    float64 `json:"ctl"`
}
type IslB struct {
	ID string  `json:"id"`
	K  string  `json:"k"`
	X  float64 `json:"x"`
	Z  float64 `json:"z"`
	HP int     `json:"hp"`
	R  int     `json:"r"`
	D  int     `json:"d"`
}
type IslState struct {
	Pres  string  `json:"pres"`
	Since int64   `json:"since"`
	B     []*IslB `json:"b"`
	Sold  int     `json:"sold"`
	Tank  int     `json:"tank"`
	Jet   int     `json:"jet"`
	Ship  int     `json:"ship"`
	OreAt int64   `json:"oreAt"`
	WarAt int64   `json:"warAt"`
	NextB int     `json:"nextB"`
}
type islKind struct {
	Name     string
	Cost, HP int
	Max      int
}

var islKinds = map[string]islKind{
	"wall":  {"Wall", 120, 150, 40},
	"house": {"House", 900, 320, 6},
	"tower": {"Guard tower", 700, 260, 6},
	"base":  {"Military base", 3000, 700, 1},
	"mine":  {"Mine", 2500, 320, 1},
	"barracks": {"Barracks", 1800, 400, 3},
}
var islHouseD = []islKind{{"Cottage", 900, 320, 6}, {"Villa", 1800, 420, 6}, {"Modern house", 2600, 380, 6}, {"Mansion", 4200, 620, 6}}

func islKindOf(o *IslB) islKind {
	if o.K == "house" && o.D >= 0 && o.D < len(islHouseD) {
		return islHouseD[o.D]
	}
	return islKinds[o.K]
}

var islOreRate = map[string]int{"gold": 500, "diamond": 800, "emerald": 600, "pearls": 450, "oil": 400, "iron": 250}
var islHitAt = map[string]int64{}

func islDefOf(id string) *IslDef {
	for i := range islDefs {
		if islDefs[i].ID == id {
			return &islDefs[i]
		}
	}
	return nil
}
func islCount(st *IslState, k string) int {
	n := 0
	for _, b := range st.B {
		if b.K == k {
			n++
		}
	}
	return n
}
func islBaseOf(st *IslState) *IslB {
	for _, b := range st.B {
		if b.K == "base" && b.HP > 0 {
			return b
		}
	}
	return nil
}
func islPeer(me, other string) (float64, float64, string, int, bool) {
	acMu.Lock()
	defer acMu.Unlock()
	rm := acRooms[acWhere[me]]
	if rm == nil {
		return 0, 0, "", 0, false
	}
	p := rm.P[other]
	if p == nil {
		return 0, 0, "", 0, false
	}
	return p.X, p.Z, p.Zone, p.Dmg, true
}
func islOreReady(d *IslDef, st *IslState) int {
	if st.OreAt == 0 {
		return 0
	}
	rate := 0
	for _, b := range st.B {
		if b.HP <= 0 {
			continue
		}
		if b.K == "mine" && d.Ore != "" {
			rate += islOreRate[d.Ore]
		}
		if b.K == "house" {
			rate += 60 * (1 + b.D)
		}
	}
	if rate == 0 {
		return 0
	}
	el := now() - st.OreAt
	if el > 12*3600 {
		el = 12 * 3600
	}
	if el < 0 {
		el = 0
	}
	return int(el) * rate / 3600
}
func islPower(st *IslState) float64 {
	p := float64(st.Sold) + float64(st.Tank)*8 + float64(st.Ship)*15
	for _, b := range st.B {
		if b.HP <= 0 {
			continue
		}
		switch b.K {
		case "tower":
			p += 6
		case "wall":
			p += 0.3
		case "base":
			p += 5
		}
	}
	return p
}
func islView(d *IslDef, me string) map[string]any {
	st := cx2().Isl[d.ID]
	v := map[string]any{"id": d.ID, "name": d.Name, "kind": d.Kind, "ore": d.Ore, "x": d.X, "z": d.Z, "r": d.R, "price": d.Price}
	if st == nil {
		v["owned"] = false
		if d.Kind == "bandit" {
			c := cxCampOf(cxRoomOf(me), d.ID)
			v["cleared"] = cxAlive(c) == 0
		}
		return v
	}
	bl := []map[string]any{}
	for _, b := range st.B {
		bl = append(bl, map[string]any{"id": b.ID, "k": b.K, "x": b.X, "z": b.Z, "hp": b.HP, "r": b.R, "d": b.D})
	}
	v["owned"] = true
	v["pres"] = st.Pres
	v["presName"] = cxName(st.Pres)
	v["mine"] = st.Pres == me
	v["b"] = bl
	v["sold"] = st.Sold
	v["tank"] = st.Tank
	v["jet"] = st.Jet
	v["ship"] = st.Ship
	v["warIn"] = cxMax(0, int(st.WarAt-now()))
	v["oreReady"] = islOreReady(d, st)
	if wr := cx2().Wars[d.ID]; wr != nil {
		v["war"] = map[string]any{"att": cxName(wr.Att), "from": wr.From, "phase": wr.Phase, "eta": cxMax(0, int(wr.Eta-now())), "ctl": int(wr.Ctl), "landed": wr.Landed, "tanks": wr.Tanks, "left": cxMax(0, int(wr.End-now()))}
	}
	for to, wr := range cx2().Wars {
		if wr.From == d.ID {
			v["attacking"] = to
		}
	}
	return v
}
func islOnKill(killer, victim string) {
	if killer == "" || killer == victim {
		return
	}
	for id, st := range cx2().Isl {
		if st.Pres != victim {
			continue
		}
		st.Pres = killer
		st.Since = now()
		delete(cx2().Wars, id)
		nm := id
		if d := islDefOf(id); d != nil {
			nm = d.Name
		}
		cxNote(killer, "alert", "👑 You overthrew "+cxName(victim)+" and are now President of "+nm+"!")
		cxNote(victim, "alert", "👑 "+cxName(killer)+" overthrew you. You are no longer President of "+nm+".")
	}
}
func islStateH(w http.ResponseWriter, r *http.Request) {
	who := cxBegin(w, r, false, nil)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	out := []map[string]any{}
	for i := range islDefs {
		out = append(out, islView(&islDefs[i], who.ID))
	}
	js(w, map[string]any{"isl": out, "t": now()})
}
func islBuyH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	d := islDefOf(b.ID)
	if d == nil || d.Kind != "sale" {
		fail(w, 400, "That island isn't for sale")
		return
	}
	if cx2().Isl[d.ID] != nil {
		fail(w, 409, "Someone already owns this island")
		return
	}
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), d.Price) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	ledger(who.ID, spentAmt(u, d.Price), "city", "Island "+d.Name)
	acLogTx(who.ID, "island:"+d.ID, d.Price)
	cx2().Isl[d.ID] = &IslState{Pres: who.ID, Since: now(), OreAt: now()}
	save()
	js(w, map[string]any{"ok": true, "msg": "👑 You are now President of " + d.Name + "!"})
}
func islClaimH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	d := islDefOf(b.ID)
	if d == nil || d.Kind != "bandit" {
		fail(w, 400, "That island can't be claimed")
		return
	}
	if cx2().Isl[d.ID] != nil {
		fail(w, 409, "Someone already holds this island")
		return
	}
	zone, px, pz, ok := cxWhere(who.ID)
	if !ok || zone != "out" || cxDist(px, pz, d.X, d.Z) > d.R+40 {
		fail(w, 400, "Stand on the island to claim it")
		return
	}
	c := cxCampOf(cxRoomOf(who.ID), d.ID)
	if cxAlive(c) > 0 {
		fail(w, 409, "Clear every bandit first")
		return
	}
	cx2().Isl[d.ID] = &IslState{Pres: who.ID, Since: now(), OreAt: now()}
	save()
	js(w, map[string]any{"ok": true, "msg": "👑 You took " + d.Name + " and are its President!"})
}
func islBuildH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string  `json:"id"`
		K  string  `json:"k"`
		X  float64 `json:"x"`
		Z  float64 `json:"z"`
		R  int     `json:"r"`
		D  int     `json:"d"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	d := islDefOf(b.ID)
	st := cx2().Isl[b.ID]
	if d == nil || st == nil || st.Pres != who.ID {
		fail(w, 403, "Only the President can build here")
		return
	}
	kd, ok := islKinds[b.K]
	if !ok {
		fail(w, 400, "Unknown building")
		return
	}
	if b.K == "mine" && d.Ore == "" {
		fail(w, 400, "This island has no minerals")
		return
	}
	if b.K == "house" {
		if b.D < 0 || b.D >= len(islHouseD) {
			b.D = 0
		}
		kd = islHouseD[b.D]
	} else {
		b.D = 0
	}
	if islCount(st, b.K) >= kd.Max {
		fail(w, 409, "You already have the maximum of those")
		return
	}
	if cxDist(b.X, b.Z, d.X, d.Z) > d.R-4 {
		fail(w, 400, "Build on solid ground")
		return
	}
	for _, o := range st.B {
		if cxDist(o.X, o.Z, b.X, b.Z) < 2.2 {
			fail(w, 409, "Too close to another building")
			return
		}
	}
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), kd.Cost) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	ledger(who.ID, spentAmt(u, kd.Cost), "city", "Island build "+kd.Name)
	acLogTx(who.ID, "islbuild:"+b.K, kd.Cost)
	st.NextB++
	st.B = append(st.B, &IslB{ID: "b" + strconv.Itoa(st.NextB), K: b.K, X: b.X, Z: b.Z, HP: kd.HP, R: ((b.R % 4) + 4) % 4, D: b.D})
	save()
	js(w, map[string]any{"ok": true, "msg": kd.Name + " built"})
}
func islTrainH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
		K  string `json:"k"`
		N  int    `json:"n"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	st := cx2().Isl[b.ID]
	if st == nil || st.Pres != who.ID {
		fail(w, 403, "Only the President can command the army")
		return
	}
	if islBaseOf(st) == nil {
		fail(w, 409, "Build a military base first")
		return
	}
	n := b.N
	if n < 1 {
		n = 1
	}
	if n > 20 {
		n = 20
	}
	cost, capN := 0, 0
	have := 0
	switch b.K {
	case "soldier":
		cost, capN, have = 150, cxMin(90, 30+20*islCount(st, "barracks")), st.Sold
	case "tank":
		cost, capN, have = 1500, 6, st.Tank
		if n > 3 {
			n = 3
		}
	case "jet":
		cost, capN, have = 6000, 3, st.Jet
		if n > 1 {
			n = 1
		}
	case "ship":
		cost, capN, have = 8000, 2, st.Ship
		n = 1
	default:
		fail(w, 400, "Unknown unit")
		return
	}
	if have+n > capN {
		fail(w, 409, "Your base can't hold more of those")
		return
	}
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), cost*n) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	ledger(who.ID, spentAmt(u, cost*n), "city", "Island army "+b.K)
	acLogTx(who.ID, "islarmy:"+b.K, cost*n)
	switch b.K {
	case "soldier":
		st.Sold += n
	case "tank":
		st.Tank += n
	case "jet":
		st.Jet += n
	case "ship":
		st.Ship += n
	}
	save()
	js(w, map[string]any{"ok": true, "msg": "Trained " + strconv.Itoa(n) + " " + b.K})
}
func islCollectH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	d := islDefOf(b.ID)
	st := cx2().Isl[b.ID]
	if d == nil || st == nil || st.Pres != who.ID {
		fail(w, 403, "Only the President can collect")
		return
	}
	amt := islOreReady(d, st)
	if amt < 1 {
		fail(w, 409, "Nothing to collect yet")
		return
	}
	st.OreAt = now()
	cxPay(who.ID, amt)
	save()
	js(w, map[string]any{"ok": true, "msg": "💰 Collected 🪙 " + strconv.Itoa(amt) + " from your island"})
}
func islWarH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		From string `json:"from"`
		To   string `json:"to"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	fs, ts := cx2().Isl[b.From], cx2().Isl[b.To]
	fd, td := islDefOf(b.From), islDefOf(b.To)
	if fs == nil || fd == nil || fs.Pres != who.ID {
		fail(w, 403, "Only a President can declare war")
		return
	}
	if ts == nil || td == nil || b.From == b.To {
		fail(w, 400, "That island has no president to fight")
		return
	}
	if ts.Pres == who.ID {
		fail(w, 400, "You already rule that island")
		return
	}
	if now() < fs.WarAt {
		fail(w, 429, "Your army is regrouping for "+strconv.Itoa(int(fs.WarAt-now()))+"s")
		return
	}
	if islBaseOf(fs) == nil {
		fail(w, 409, "Build a military base first")
		return
	}
	if fs.Sold+fs.Tank < 1 {
		fail(w, 400, "Train soldiers first")
		return
	}
	if cx2().Wars[b.To] != nil {
		fail(w, 409, "That island is already under attack")
		return
	}
	for _, o := range cx2().Wars {
		if o.From == b.From {
			fail(w, 409, "Your army is already deployed")
			return
		}
	}
	t := now()
	cx2().Wars[b.To] = &IslWar{From: b.From, To: b.To, Att: who.ID, Start: t, Eta: t + 75, End: t + 75 + 360, Phase: "alarm", Ctl: 10}
	cxNote(ts.Pres, "alert", "🚨 ALARM! "+cxName(who.ID)+" declared war on "+td.Name+". They arrive in about 75 seconds. Defend your island!")
	save()
	js(w, map[string]any{"ok": true, "msg": "🚨 War declared on " + td.Name + "! The defenders are alarmed. Load your army and fly in within 75s."})
}
func islLandH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		To    string `json:"to"`
		N     int    `json:"n"`
		Tanks int    `json:"tanks"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	war := cx2().Wars[b.To]
	if war == nil || war.Att != who.ID {
		fail(w, 400, "You have no war on that island")
		return
	}
	fs := cx2().Isl[war.From]
	td := islDefOf(b.To)
	if fs == nil || td == nil || fs.Pres != who.ID {
		fail(w, 403, "Only the President can land troops")
		return
	}
	zone, px, pz, ok := cxWhere(who.ID)
	if !ok || zone != "out" || cxDist(px, pz, td.X, td.Z) > td.R+320 {
		fail(w, 400, "Bring your army closer to the island first")
		return
	}
	n := cxMin(cxMax(b.N, 0), cxMin(fs.Sold, 24))
	tk := cxMin(cxMax(b.Tanks, 0), fs.Tank)
	if n < 1 && tk < 1 {
		fail(w, 400, "No troops left to land")
		return
	}
	fs.Sold -= n
	fs.Tank -= tk
	war.Landed += n
	war.Tanks += tk
	if war.Phase == "alarm" {
		war.Phase = "battle"
		if ts := cx2().Isl[b.To]; ts != nil {
			cxNote(ts.Pres, "alert", "⚔ Enemy troops have landed on "+td.Name+"!")
		}
	}
	save()
	js(w, map[string]any{"ok": true, "landed": war.Landed, "msg": "🪂 " + strconv.Itoa(n) + " troops landed"})
}
func islWarTick() {
	t := now()
	for to, wr := range cx2().Wars {
		fs, ts := cx2().Isl[wr.From], cx2().Isl[to]
		td := islDefOf(to)
		if fs == nil || ts == nil || td == nil || fs.Pres != wr.Att {
			delete(cx2().Wars, to)
			continue
		}
		if wr.Phase == "alarm" {
			arrived := false
			if zone, px, pz, ok := cxWhere(wr.Att); ok && zone == "out" && cxDist(px, pz, td.X, td.Z) < td.R+70 {
				arrived = true
			}
			if t >= wr.Eta || arrived {
				wr.Phase = "battle"
				cxNote(ts.Pres, "alert", "⚔ The attack on "+td.Name+" has begun!")
			}
			continue
		}
		att := float64(wr.Landed) + float64(wr.Tanks)*8
		def := islPower(ts)
		if zone, px, pz, ok := cxWhere(wr.Att); ok && zone == "out" && cxDist(px, pz, td.X, td.Z) < td.R+60 {
			att += 4
		}
		if zone, px, pz, ok := cxWhere(wr.Att); ok && zone == "out" && cxDist(px, pz, td.X, td.Z) < td.R+40 && ts.Sold > 0 {
			ko, _ := cxApplyDmg(map[string]int{wr.Att: cxMin(6, 1+ts.Sold/4)}, time.Now().UnixMilli())
			for _, kid := range ko {
				cxKnockedOut(kid)
			}
		}
		d := (att - def) * 0.25
		if d > 6 {
			d = 6
		}
		if d < -6 {
			d = -6
		}
		if att < 0.5 {
			d = -3
		}
		wr.Ctl += d
		roll := float64(time.Now().UnixNano() % 100)
		if att > 0 && roll < def*3 {
			if wr.Landed > 0 {
				wr.Landed--
			} else if wr.Tanks > 0 {
				wr.Tanks--
			}
		}
		if def > 0 && float64((time.Now().UnixNano()/13)%100) < att*3 && ts.Sold > 0 {
			ts.Sold--
		}
		if d > 0 {
			var keep []*IslB
			for _, bl := range ts.B {
				bl.HP -= int(d * 3)
				if bl.HP > 0 {
					keep = append(keep, bl)
				}
			}
			ts.B = keep
		}
		if wr.Ctl >= 100 {
			old := ts.Pres
			ts.Pres = wr.Att
			ts.Since = t
			ts.Sold += wr.Landed
			ts.Tank += wr.Tanks
			fs.WarAt = t + 300
			delete(cx2().Wars, to)
			cxNote(old, "alert", "💀 "+td.Name+" has fallen. "+cxName(wr.Att)+" is now President.")
			cxNote(wr.Att, "alert", "🏆 Victory! You captured "+td.Name+" and are its President.")
			save()
		} else if wr.Ctl <= 0 || t > wr.End {
			fs.WarAt = t + 300
			delete(cx2().Wars, to)
			cxNote(ts.Pres, "alert", "🛡 "+td.Name+" repelled the attack from "+cxName(wr.Att)+".")
			cxNote(wr.Att, "alert", "💀 Your assault on "+td.Name+" failed.")
			save()
		}
	}
}

// ---------- Investments ----------
type IslInv struct {
	ID    string  `json:"id"`
	Plan  string  `json:"plan"`
	Amt   int     `json:"amt"`
	Start int64   `json:"start"`
	End   int64   `json:"end"`
	Mul   float64 `json:"mul"`
}
type invPlan struct {
	Name       string
	Dur        int64
	Chance     float64
	Win, Lose  float64
}

var invPlans = map[string]invPlan{
	"save": {"Savings account", 600, 1.0, 1.05, 1.05},
	"fund": {"Real-estate fund", 3600, 1.0, 1.35, 1.35},
	"oil":  {"Oil futures", 1800, 0.6, 2.2, 0.4},
	"coin": {"Amlink Coin", 900, 0.5, 2.0, 0.55},
	"isl":  {"Island shares", 7200, 1.0, 1.5, 1.5},
}

func invStateH(w http.ResponseWriter, r *http.Request) {
	who := cxBegin(w, r, false, nil)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	list := []map[string]any{}
	for _, o := range cx2().Inv[who.ID] {
		pl := invPlans[o.Plan]
		list = append(list, map[string]any{"id": o.ID, "plan": o.Plan, "name": pl.Name, "amt": o.Amt, "left": cxMax(0, int(o.End-now())), "ready": now() >= o.End})
	}
	plans := []map[string]any{}
	for _, k := range []string{"save", "fund", "oil", "coin", "isl"} {
		pl := invPlans[k]
		plans = append(plans, map[string]any{"id": k, "name": pl.Name, "mins": pl.Dur / 60, "chance": pl.Chance, "win": pl.Win, "lose": pl.Lose})
	}
	js(w, map[string]any{"inv": list, "plans": plans})
}
func invBuyH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Plan string `json:"plan"`
		Amt  int    `json:"amt"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	pl, ok := invPlans[b.Plan]
	if !ok {
		fail(w, 400, "Unknown investment")
		return
	}
	if b.Amt < 100 || b.Amt > 100000 {
		fail(w, 400, "Invest between 🪙 100 and 🪙 100,000")
		return
	}
	if len(cx2().Inv[who.ID]) >= 8 {
		fail(w, 409, "You already have 8 active investments")
		return
	}
	win, lose := pl.Win, pl.Lose
	if b.Plan == "isl" {
		best := 0
		for _, st := range cx2().Isl {
			if len(st.B) > best {
				best = len(st.B)
			}
		}
		if best == 0 {
			fail(w, 409, "Island shares need at least one built-up island in the game")
			return
		}
		win = 1.25 + 0.04*float64(cxMin(best, 12))
		lose = win
	}
	u := S.Users[who.ID]
	if !spendCoins(u, gpf(who.ID), b.Amt) {
		fail(w, 402, "Not enough Ran Coins")
		return
	}
	ledger(who.ID, spentAmt(u, b.Amt), "city", "Invest "+pl.Name)
	mul := win
	if float64(time.Now().UnixNano()%1000)/1000 >= pl.Chance {
		mul = lose
	}
	t := now()
	id := "v" + strconv.FormatInt(time.Now().UnixNano()%1000000, 10)
	cx2().Inv[who.ID] = append(cx2().Inv[who.ID], &IslInv{ID: id, Plan: b.Plan, Amt: b.Amt, Start: t, End: t + pl.Dur, Mul: mul})
	save()
	js(w, map[string]any{"ok": true, "msg": "💼 Invested 🪙 " + strconv.Itoa(b.Amt) + " in " + pl.Name + ". Come back in " + strconv.FormatInt(pl.Dur/60, 10) + " min."})
}
func invCollectH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID string `json:"id"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	list := cx2().Inv[who.ID]
	for i, o := range list {
		if o.ID != b.ID {
			continue
		}
		if now() < o.End {
			fail(w, 409, "Not matured yet: "+strconv.Itoa(int(o.End-now()))+"s left")
			return
		}
		pay := int(float64(o.Amt) * o.Mul)
		cx2().Inv[who.ID] = append(list[:i], list[i+1:]...)
		cxPay(who.ID, pay)
		save()
		msg := "💰 Your investment paid out 🪙 " + strconv.Itoa(pay)
		if pay < o.Amt {
			msg = "📉 The market dropped. You got back 🪙 " + strconv.Itoa(pay)
		}
		js(w, map[string]any{"ok": true, "pay": pay, "msg": msg})
		return
	}
	fail(w, 404, "Investment not found")
}
func islRepairH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID  string `json:"id"`
		BID string `json:"bid"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	st := cx2().Isl[b.ID]
	if st == nil || st.Pres != who.ID {
		fail(w, 403, "Only the President can repair")
		return
	}
	for _, o := range st.B {
		if o.ID != b.BID {
			continue
		}
		kd := islKindOf(o)
		if o.HP >= kd.HP {
			fail(w, 409, "Already in perfect shape")
			return
		}
		cost := cxMax(10, (kd.HP-o.HP)*kd.Cost/kd.HP/2)
		u := S.Users[who.ID]
		if !spendCoins(u, gpf(who.ID), cost) {
			fail(w, 402, "Repairs cost 🪙 "+strconv.Itoa(cost))
			return
		}
		ledger(who.ID, spentAmt(u, cost), "city", "Island repair "+kd.Name)
		o.HP = kd.HP
		save()
		js(w, map[string]any{"ok": true, "msg": "🔧 " + kd.Name + " repaired for 🪙 " + strconv.Itoa(cost)})
		return
	}
	fail(w, 404, "Building not found")
}
func islDemolishH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID  string `json:"id"`
		BID string `json:"bid"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	st := cx2().Isl[b.ID]
	if st == nil || st.Pres != who.ID {
		fail(w, 403, "Only the President can demolish")
		return
	}
	for i, o := range st.B {
		if o.ID != b.BID {
			continue
		}
		kd := islKindOf(o)
		st.B = append(st.B[:i], st.B[i+1:]...)
		cxPay(who.ID, kd.Cost/2)
		save()
		js(w, map[string]any{"ok": true, "msg": "🗑 Demolished. Refunded 🪙 " + strconv.Itoa(kd.Cost/2)})
		return
	}
	fail(w, 404, "Building not found")
}
func islWeapDmg(w string, gun int) (int, float64, int64, bool) {
	switch w {
	case "heli":
		return 110, 220, 900, true
	case "tank":
		return 160, 150, 900, true
	case "ship":
		return 220, 260, 1500, true
	case "c4":
		return 450, 16, 2500, true
	}
	switch gun {
	case 1:
		return 6, 55, 300, true
	case 2:
		return 5, 80, 100, true
	case 3:
		return 28, 160, 1200, true
	}
	return 0, 0, 0, false
}
func islHitH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID  string `json:"id"`
		BID string `json:"bid"`
		W   string `json:"w"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	st := cx2().Isl[b.ID]
	if st == nil {
		js(w, map[string]any{"ok": false})
		return
	}
	if st.Pres == who.ID {
		fail(w, 400, "That's your own building")
		return
	}
	zone, px, pz, ok := cxWhere(who.ID)
	if !ok || zone != "out" {
		js(w, map[string]any{"ok": false})
		return
	}
	dmg, rng, rate, okw := islWeapDmg(b.W, cxEqOf(who.ID))
	if b.W == "army" {
		sold := 0
		for _, o := range cx2().Isl {
			if o.Pres == who.ID && o.Sold > sold {
				sold = o.Sold
			}
		}
		if sold < 3 {
			fail(w, 400, "You need an army (3+ soldiers)")
			return
		}
		dmg, rng, rate, okw = 14+cxMin(sold, 40)/2, 600.0, 700, true
	}
	if !okw {
		fail(w, 400, "Equip a weapon first")
		return
	}
	ms := time.Now().UnixMilli()
	if ms-islHitAt[who.ID] < rate-25 {
		js(w, map[string]any{"ok": false})
		return
	}
	var tg *IslB
	for _, o := range st.B {
		if o.ID == b.BID {
			tg = o
		}
	}
	if tg == nil || cxDist(px, pz, tg.X, tg.Z) > rng+3 {
		js(w, map[string]any{"ok": false})
		return
	}
	if b.W == "c4" {
		u := S.Users[who.ID]
		if !spendCoins(u, gpf(who.ID), 300) {
			fail(w, 402, "C4 costs 🪙 300")
			return
		}
		ledger(who.ID, spentAmt(u, 300), "city", "Island C4")
	}
	islHitAt[who.ID] = ms
	hit := func(o *IslB, d int) {
		o.HP -= d
	}
	hit(tg, dmg)
	if b.W == "c4" || b.W == "heli" || b.W == "tank" || b.W == "ship" {
		rad, part := 4.0, 0.4
		if b.W == "c4" {
			rad, part = 7.0, 0.6
		}
		for _, o := range st.B {
			if o != tg && cxDist(o.X, o.Z, tg.X, tg.Z) <= rad {
				hit(o, int(float64(dmg)*part))
			}
		}
	}
	var keep []*IslB
	gone := 0
	for _, o := range st.B {
		if o.HP > 0 {
			keep = append(keep, o)
		} else {
			gone++
			if k := islKindOf(o); k.Name != "" {
				cxNote(st.Pres, "alert", "💥 Your "+k.Name+" was destroyed by "+cxName(who.ID)+".")
			}
		}
	}
	st.B = keep
	save()
	acMu.Lock()
	if rm := acRooms[acWhere[who.ID]]; rm != nil && rm.P[who.ID] != nil {
		rm.P[who.ID].Fc = (rm.P[who.ID].Fc + 1) % 1000
		rm.P[who.ID].LastFire = ms
	}
	acMu.Unlock()
	js(w, map[string]any{"ok": true, "hp": tg.HP, "gone": gone})
}
func islPvpH(w http.ResponseWriter, r *http.Request) {
	var b struct {
		Target string `json:"target"`
	}
	who := cxBegin(w, r, true, &b)
	if who == nil {
		return
	}
	mu.Lock()
	defer mu.Unlock()
	if b.Target == "" || b.Target == who.ID {
		js(w, map[string]any{"ok": false})
		return
	}
	zone, px, pz, ok := cxWhere(who.ID)
	if !ok || zone != "out" {
		fail(w, 400, "You can only fight outdoors")
		return
	}
	wp, has := cxWeap[cxEqOf(who.ID)]
	if !has {
		fail(w, 400, "Equip a weapon first")
		return
	}
	tx, tz, tzone, tdmg, tok := islPeer(who.ID, b.Target)
	if !tok || tzone != "out" || tdmg >= 100 {
		js(w, map[string]any{"ok": false})
		return
	}
	if cxDist(px, pz, 0, 8) < 30 || cxDist(tx, tz, 0, 8) < 30 {
		fail(w, 400, "The plaza is a no-fight zone")
		return
	}
	ms := time.Now().UnixMilli()
	if ms-islHitAt[who.ID] < wp.RateMs-25 {
		js(w, map[string]any{"ok": false})
		return
	}
	if cxDist(px, pz, tx, tz) > wp.Range+4 {
		js(w, map[string]any{"ok": false})
		return
	}
	islHitAt[who.ID] = ms
	ko, _ := cxApplyDmg(map[string]int{b.Target: wp.Dmg}, ms)
	for _, id := range ko {
		cxKnockedOut(id)
		islOnKill(who.ID, id)
	}
	save()
	acMu.Lock()
	if rm := acRooms[acWhere[who.ID]]; rm != nil && rm.P[who.ID] != nil {
		rm.P[who.ID].Fc = (rm.P[who.ID].Fc + 1) % 1000
		rm.P[who.ID].LastFire = ms
	}
	acMu.Unlock()
	js(w, map[string]any{"ok": true, "ko": len(ko) > 0})
}
func init() {
	for path, h := range map[string]http.HandlerFunc{
		"/api/city/x/pvp": islPvpH, "/api/city/isl/state": islStateH, "/api/city/isl/buy": islBuyH, "/api/city/isl/claim": islClaimH,
		"/api/city/isl/build": islBuildH, "/api/city/isl/train": islTrainH, "/api/city/isl/collect": islCollectH,
		"/api/city/isl/war": islWarH, "/api/city/isl/hit": islHitH, "/api/city/isl/repair": islRepairH, "/api/city/isl/demolish": islDemolishH, "/api/city/isl/land": islLandH,
		"/api/city/inv/state": invStateH, "/api/city/inv/buy": invBuyH, "/api/city/inv/collect": invCollectH,
	} {
		http.HandleFunc(path, h)
	}
}
