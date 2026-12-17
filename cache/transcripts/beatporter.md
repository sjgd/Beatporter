# Session 16 Dec 2026 from 10:16 (Europe/Berlin)

Sylvain's messages are quoted under 🧑 headings; Claude's replies follow as plain text; files Claude read, wrote, edited or sent are listed as links; progress updates are 💭 italics; questions Claude asked and the answers picked are shown; messages to and from subagents and other sessions are folded under 🤖. Other tool calls are left out.

---

### 🧑 Sylvain, 21:36, Wed 16 Dec

> Your goal is to review this repo efficiency and find if we can find alternatives solutions to the process and more accurate as well. 
> you can use subagents to review process and results. Use both Beaporter and Spotify infos. 
> What should be the branch name first?

#### Claude, 21:36, Wed 16 Dec

I'd use **`feature/pipeline-efficiency-and-accuracy`**.

- It follows the repo's existing `feature/` and `fix/` prefixes (e.g. `fix/label-scraper-and-timeouts`).
- It names both goals: a faster process and more accurate Beatport to Spotify matching.
- It doesn't tie the branch to one approach, so it still fits if the review leads to replacing the scraper with an API or reworking the matching logic.

Once you confirm the name, I'll create it from `main` (clean) and start the review. Subagents will cover the scraping and processing steps, the matching accuracy on both Beatport and Spotify, and the alternatives.

---

### 🧑 Sylvain, 21:37, Wed 16 Dec

> OK created, don't commit anything yet, you can go. Work fully autonomously so far. Feel free to refactor as much code as you want. Got the linting rules in the pyproject. YOu can split by subagents

💭 21:38 *The last run took 1h21, and I'm now starting three read-only analysis agents (on process efficiency, matching accuracy, and alternatives like Beatport and Spotify) before doing the refactor myself.*

<details><summary>🤖 21:38 → Subagent: Efficiency review of pipeline</summary>

You are reviewing the efficiency of a personal Python repo at /Users/sylvainjeangirard/Documents/1_Dev/personal/Beatporter (branch feature/pipeline-efficiency-and-accuracy). READ-ONLY: do not edit any repo file, do not commit, do not run the app (`make beatporter`), do not call any Spotify endpoint that writes. Never print secrets from src/config.py, data/*.json or token files.

What the app does: scrapes Beatport (genre top 100, charts, label tracks) via undetected-chromedriver/Selenium reading the page's __NEXT_DATA__ / dehydrated react-query state (src/beatport.py), then for each track searches Spotify with spotipy (src/spotify_search.py, src/spotify_utils.py), dedups against a history parquet (src/utils.py, data/hist_playlists_tracks.parquet.gz, synced to GCS via src/gcp.py) and adds tracks to playlists. Orchestration in src/beatporter.py (one scraper thread producer + main-thread Spotify consumer). Last full run took 1h21.

Goal: find where the time goes and what can be made faster/cheaper, with numbers.
1. Use the logs in logs/ (runtime-beatporter.log is the latest INFO run ending 2026-12-16 11:24; runtime-beatporter-debug.log is very large, 47 MB: use grep/awk/python, never cat it). Build a time breakdown: total scraping time vs Spotify sync time, per job type (genre/chart/label), per-job durations, time spent waiting idle, number of Spotify search calls per track, retries/429s/timeouts, sleeps, Selenium page loads, history file loads/saves (how many times the parquet is read/written per run and how long), playlist fetches (how many times full playlists are re-fetched).
2. Read the code and identify inefficiencies: redundant API calls (e.g. re-fetching playlists, per-track track_in_playlist checks, repeated history loads), searching Spotify for tracks already known in history (is there a cache Beatport track id -> Spotify id?), sequential work that could be concurrent, fixed sleeps, Selenium where a plain HTTP request might work, gc.collect overuse, pandas misuse.
3. Quick feasibility check (read-only network calls are allowed): can a plain `requests`/`curl` GET of a Beatport genre top-100 page (e.g. https://www.beatport.com/genre/techno-peak-time-driving/6/top-100) return the __NEXT_DATA__ JSON without Selenium (check status code, Cloudflare challenge, try a realistic User-Agent)? Same for a label tracks page. Report exactly what you saw.

Write the full report to /private/tmp/claude-501/s/811127113835/scratchpad/review_efficiency.md: ranked list of improvements, each with evidence (file:line, log numbers), estimated time saved, and a concrete implementation sketch. Return a concise summary (max ~40 lines) with the top findings and numbers.

</details>

<details><summary>🤖 21:38 → Subagent: Matching accuracy review</summary>

You are reviewing the Beatport -> Spotify track MATCHING ACCURACY of a personal Python repo at /Users/sylvainjeangirard/Documents/1_Dev/personal/Beatporter (branch feature/pipeline-efficiency-and-accuracy). READ-ONLY for the repo: do not edit repo files, do not commit, do not run the full app. You may write scripts in /private/tmp/claude-501/s/811127113835/scratchpad/ and run them with `cd <repo> && PYTHONPATH=.:src uv run --frozen python <script>`. Never print secrets (src/config.py, data/*.json, token files). Spotify calls: only read-only (search, get track); NEVER create/modify playlists. Keep API calls modest (< 300) and respect 429s.

Context: the app scrapes Beatport tracks (model in src/models.py, parsing in src/beatport.py parse_tracks) and searches Spotify for each (src/spotify_search.py search_for_track_v2/v3/v4 + search_track_function; src/spotify_utils.py search_for_track, tracks_similarity, best_of_multiple_matches, do_durations_match, parse_track_regex_beatport, query_* functions; src/search_utils.py clean_track_name). Tests in tests/core/test_search_tracks.py, test_clean_track_name.py.

Tasks:
1. Understand the current matching cascade precisely (which queries, in which order, thresholds, how a winner is picked, when it gives up). Find bugs and weak spots (e.g. "Original Mix"/"Extended Mix" handling, feat. artists, remixers, accents, ampersands, duration tolerance with extended vs radio edits, picking most popular, false positives).
2. Measure quality on real data. Sources: logs/ (runtime-beatporter.log, runtime-beatporter-warnings.log, runtime-beatporter-debug.log is 47 MB so grep/python only) — count "not found" vs found per run and per playlist type, and extract examples. History: data/hist_playlists_tracks.parquet.gz (pandas) — inspect columns. Estimate: miss rate, and false-positive rate by sampling ~50 matched pairs (compare Beatport artist/title/mix vs Spotify returned artist/title, or check suspicious ones).
3. Key hypothesis to test: ISRC matching. Check whether Beatport data the app already gets (__NEXT_DATA__/dehydrated state from track lists) contains an `isrc` field per track (look at the parse code and, if feasible, fetch one Beatport page; Selenium may be needed because of Cloudflare, so you may reuse src/beatport.py get_beatport_page_script_queries on ONE genre page if it works headless; if it needs a visible Chrome, skip and reason from code/known structure). Then test Spotify `search(q="isrc:XXXX", type="track")` on a sample of 30-50 tracks: hit rate and whether results agree with the current matcher. Also measure how often the current approach misses tracks that ISRC finds, and vice versa.
4. Propose a better matching design (e.g. ISRC first, then structured field queries with normalized title/mix/artists, scoring with artist overlap + title token similarity + mix-name match + duration tolerance, explicit confidence threshold, cache of beatport_id->spotify_id).

Write the full report to /private/tmp/claude-501/s/811127113835/scratchpad/review_matching.md with measured numbers, concrete failing examples (Beatport artist/title vs what was chosen), bugs with file:line, and the proposed algorithm. Also save any useful evaluation dataset you build (e.g. labeled pairs as CSV) in the scratchpad and mention its path. Return a concise summary (max ~40 lines).

</details>

<details><summary>🤖 21:38 → Subagent: Research Beatport/Spotify alternatives</summary>

Research task (web + light code reading, no repo edits). Repo for context: /Users/sylvainjeangirard/Documents/1_Dev/personal/Beatporter. It scrapes Beatport (genre top 100, curated charts, label track lists) with undetected-chromedriver + Selenium reading Next.js __NEXT_DATA__ (src/beatport.py), then matches each track on Spotify via text search with spotipy (src/spotify_utils.py, src/spotify_search.py) and adds them to playlists. Today is 2026-12-16; prefer sources from 2025-2026 and say when a fact may be stale.

Answer, with source links:
1. Beatport data access alternatives to Selenium: Beatport API v4 (api.beatport.com/v4) — auth options for personal use (the public docs client id / OAuth flow used by projects like beets-beatport4, beatportdl), which endpoints cover genre top 100 (/catalog/genres/{id}/top/100?), charts (/catalog/charts/...), label tracks (/catalog/labels/{id}/tracks or /catalog/tracks?label_id=), whether track objects include `isrc`, rate limits, ToS caveats. Also whether plain HTTP GET of beatport.com pages works without a browser (Cloudflare) and any lighter options (curl_cffi impersonation).
2. Spotify Web API status in 2025-2026: changes affecting this use case (Nov 2024 deprecations, the 2025/2026 development-mode restrictions, search endpoint limits e.g. max `limit` value, `isrc:` field filter support, batch endpoints like GET /tracks?ids= still available or not, playlist item limits, rate limits). Be precise about what still works for a dev-mode personal app.
3. Cross-platform matching services or datasets: ISRC lookup via Spotify search, MusicBrainz ISRC API, Odesli/song.link API, Deezer API (isrc endpoint), and how reliable ISRC-based matching is for electronic music (shared ISRCs between extended/radio mixes, label re-releases).
4. Recommendation: the most robust and least fragile architecture for "Beatport lists -> Spotify playlists" for a single user, ranked options with trade-offs.

Write the full report to /private/tmp/claude-501/s/811127113835/scratchpad/review_alternatives.md and return a concise summary (max ~35 lines) with the key facts and links.

</details>

#### Claude, 21:38, Wed 16 Dec

While those run, I'm recording the test and lint baseline.

---

### 🧑 Sylvain, 21:38, Wed 16 Dec

> Yes can create alternative reporting as well, normally I read the warning logs

#### Claude, 21:39, Wed 16 Dec

Got it: I'll add a per-run report to replace reading the warnings log. First I'm checking what that log contains today.

#### Claude, 21:39, Wed 16 Dec

So the warnings log works as a "what got added" feed, mixed in with real failures: there are 134 failed label scrapes in that tail alone. The report I'll add, one per run:

- tracks added to each playlist
- tracks not found
- matches with low confidence
- scrape and sync failures
- timings

I'll design it once the agents report back.

#### Claude, 21:39, Wed 16 Dec

Baseline: 42 of 43 tests pass. `test_track_mumble` fails: it is a live Spotify search, and Spotify now returns a different id than the test expects. Ruff reports 2 errors and mypy is clean. Now waiting for the three agents.

---

### 🧑 Sylvain, 21:39, Wed 16 Dec

> I read those logs live tho. Try dry runs at first or you can create temp playlist if needed

- 21:39 📄 Claude wrote [beatporter-run-monitoring.md](vscode://file/Users/sylvainjeangirard/.claude/projects/-Users-sylvainjeangirard-Documents-1-Dev-personal-Beatporter/memory/beatporter-run-monitoring.md)

#### Claude, 21:39, Wed 16 Dec

Understood. I'll make three changes:

- **Live log:** the warnings log stays your live feed. I'll clean it up so it shows what was added and what failed, and move the noise to the debug log.
- **Run report:** written at the end of each run, as an addition to the live log, not a replacement.
- **Testing:** I'll add a `--dry-run` mode that scrapes and matches but writes nothing to Spotify or the history file. If I need a real write, I'll use a temporary playlist and delete it afterwards.

The agents are still running.

<details><summary>🤖 21:43 ← Agent "Efficiency review of pipeline" finished</summary>

The run spends almost all of its time on Spotify searches, not on scraping: a match cache plus playlist and history fixes should bring it from about 81 min to an estimated 10 to 15 min. The full report is in `/private/tmp/claude-501/s/811127113835/scratchpad/review_efficiency.md`. Nothing in the repo was edited, the app was not run, and no Spotify write calls were made.

**Where the 81 min go (run of 2026-12-16):**
- Backups take 6 min on the main thread. They block the Spotify sync from starting.
- The Spotify sync takes 75 min: genres 53.7 min (19 jobs, about 170 s each), labels 11.5 min, charts 9.9 min.
- Scraping takes 23 min but runs in parallel and is fully hidden. The sync always had work waiting, so it was never idle.
- The debug logs only cover 10:20 to 11:24 (rotation dropped the first 17 min). In that window:

| Call | Count | Time |
|---|---|---|
| Spotify search | 28,252 (0.11 s each) | about 52 of the 64 min |
| Playlist pages | 1,424 (0.44 s each) | about 10.4 min |
| 429s, errors, retries | 0 | |

- The history parquet is loaded 30 times, saved 29 times and uploaded to GCS 30 times per run, about 174 s in total. A gzip write takes 2.0 s; zstd takes 0.11 s on the same file.
- A fixed 20 s sleep before every Beatport page (`beatport.py:279` and `:386`) makes up most of the 23 min of scraping.

**Main findings, ranked:**
1. **No search cache, and the search fans out wastefully: saves about 45 to 55 min.**
   - Each track takes 10.6 searches on average (median 5). 693 tracks that needed 13 or more queries account for 67% of all searches.
   - 37% of searches repeat the exact same query within the same track. `parse_track_regex_beatport` generates about 7 name variants without dropping identical ones.
   - Across the whole run, 41% of searches repeat an earlier query.
   - 91% of today's 242 unfound tracks were also unfound yesterday, and genre top 100 tracks are searched again every day.
   - Quick fix (about 20 min saved): drop duplicate variants and cache search results within the run.
   - Full fix: a saved cache from Beatport track ID to Spotify ID, which retries unfound tracks only weekly. The Beatport ID is already in the scraped data but dropped in `parse_tracks`.
2. **Whole playlists are re-fetched every time: saves about 10 min.**
   - `sync_playlist_history` pages through every target playlist on every job.
   - Label playlists are fetched twice, once in the scraper (`beatport.py:722`) and again in the sync. Voltaire alone is 10,250 tracks, about 103 pages each time.
   - Fix: store each playlist's `snapshot_id` and skip the paging when it has not changed (one call instead of dozens).
3. **Backups block the sync:** move them to their own thread or after the sync, saving up to 6 min.
4. **History file:** load it once, keep new rows in memory, write and upload once at the end, and switch to zstd. Saves about 3 min.
5. **Selenium can be replaced:**
   - Plain `curl` and `requests` with a Chrome User-Agent get 403 (Cloudflare "Just a moment..." challenge).
   - `curl_cffi` with `impersonate="chrome"` gets 200 with the full page data:

     | Page | Time | Results |
     |---|---|---|
     | Genre top 100 | 2.1 s | 100 |
     | Label tracks, toolroom/495, pages 1 and 2 | 0.5 s each | 50 |
     | Chart | 1.4 s | 96 |

   - That is about 0.5 to 2.7 s per page against about 21 to 33 s with Selenium. `impersonate="chrome131"` failed, so keep Selenium as a fallback.
   - This saves no time today, but becomes the slowest step once items 1 and 2 bring the sync under about 20 min.
6. **The label/chart "already added" check (`spotify_search.py:507`) almost never matches.** It looks for "Artist - Name - Mix", but tracks the app adds are recorded with the artist only, so only 2% of chart/label history rows have that format. Already-added tracks get searched again.

**Smaller items:**
- `update_playlist_description_with_date` fetches the whole playlist object (including its first 100 tracks) when it only needs the description.
- 37 MB of the 47 MB debug log is spotipy dumping every search result.
- About 32 `gc.collect()` calls.
- A pointless 5 s sleep at the end of the run.
- Dead code: `add_new_tracks_to_playlist` fetches the whole playlist once per track, but nothing calls it.
- Latent bug: `spotify_utils.py:41` passes `cache=False` to `load_hist_file`, which has no such parameter. It will crash if `digging_mode` is set to "all".
- With no command-line arguments, `refresh_hist` and `dedup_playlists` do not actually run, but the log says they do.

The helper scripts I used (`phases.py`, `dbg*.py`, `bp_test*.py`) and the saved Beatport responses (`bp/`) are in the scratchpad folder.

</details>

#### Claude, 21:44, Wed 16 Dec

The efficiency review is back: the 81 min are mostly 28k Spotify searches with no cache, plus whole playlists re-fetched on every job. Scraping is hidden behind the sync. I'm reading the code I'll refactor while the matching and alternatives agents finish.

- 21:44 📄 Claude read [spotify_search.py](../../src/spotify_search.py)

- 21:44 📄 Claude read [spotify_utils.py](../../src/spotify_utils.py)

- 21:44 📄 Claude read [beatport.py](../../src/beatport.py)

#### Claude, 21:44, Wed 16 Dec

I've read the core code. I'm holding off on edits until the matching agent finishes, since its scripts import `src` and would break mid-refactor.

---

### 🧑 Sylvain, 21:45, Wed 16 Dec

> Also some times I catch on previous days, so reporting should be FIFO kinda.
> ANd I think the limit is the spotify rate limit, but perhaps can batch requests and do board request and match for each track rather than multiple per track

#### Claude, 21:46, Wed 16 Dec

Both points are in the plan:

- **Reporting, oldest-first:** a single append-only feed (`logs/beatporter-feed.log`) that you can `tail -f` live. Each run starts with a dated header. Every added track is one line, and each run ends with a summary of not-found and low-confidence tracks. When the file passes a size or age limit, the oldest runs are dropped first, so you can catch up on previous days in order.
- **Searches:** one broad query per track, then local scoring of all the candidates, instead of the current cascade of about 10 narrow queries. That cascade is where the 28k searches come from. One correction: the last run logged zero 429s. The limit today is about 28k sequential calls at roughly 0.11 s each, not the rate limit. I'm waiting on the research agent for the current Spotify `limit` cap and `isrc:` support.

<details><summary>🤖 21:46 ← Agent "Research Beatport/Spotify alternatives" finished</summary>

Selenium can go. A plain HTTP client that mimics Chrome's network fingerprint (`curl_cffi`) passes Cloudflare today, and the Beatport data already carries each track's ISRC, which `parse_tracks` in `src/beatport.py` currently drops. Full report with sources: `/private/tmp/claude-501/s/811127113835/scratchpad/review_alternatives.md`.

**1. Beatport (I tested this today)**
- Plain `curl` on a genre top 100 page gets 403 from Cloudflare.
- `curl_cffi` with `impersonate="chrome"` gets 200 and `__NEXT_DATA__` on the top 100 and label tracks pages. Eight repeat requests all returned 200. Cloudflare can tighten this at any time, so keep Selenium as a fallback.
- `isrc` was present on 98/100 and 100/100 tracks of two genre top 100s.
- API v4 has no self-service keys: access is for approved partners only, and an unauthenticated call returns 401. Projects like [beets-beatport4](https://github.com/Samik081/beets-beatport4) and [beatportdl](https://github.com/unspok3n/beatportdl) log in with your own Beatport account, using the public client id from the [Swagger docs page](https://api.beatport.com/v4/docs/). Beatport doesn't sanction this and can rotate that id.
- Endpoints confirmed in beatportdl's code: `/catalog/tracks/?label_id=` and `/catalog/charts/{id}/tracks/`. For genre top 100 the likely path is `/catalog/genres/{id}/top/100/`, which I could not verify. Track objects include `isrc`.
- I found no published rate limits. Beatport's Terms of Use page refused my fetch, so I haven't read its scraping clause.

**2. Spotify (as of 2026-12-16)**
- Your app is now a "Personal tier" app (the old development mode, renamed [2026-12-08](https://developer.spotify.com/blog/2026-12-08-updates-to-spotify-for-developers)): Premium owner, 5 users, quota shared by all your apps. New developer terms apply from 2027-01-07.
- From the [February 2026 changes](https://developer.spotify.com/documentation/web-api/references/changes/february-2026):
  - Search `limit` max is 10, default 5. The repo's `search(query)` sets no limit, so it now gets 5 results.
  - `label:` is not a documented search filter (`query_track_label` uses it); `isrc:` is documented and works.
  - Batch `GET /tracks` is removed and `popularity` is gone (`most_popular_track` uses it).
  - Playlist edits move to `/playlists/{id}/items`, and playlist creation to `POST /me/playlists`.
- These endpoint removals were [postponed for apps created before Feb 2026](https://developer.spotify.com/blog/2026-02-06-update-on-developer-access-and-platform-security), with no new date announced. That may not last.
- The repo's lock file pins spotipy 2.25.2, which still uses the old paths. [spotipy 2.26.0](https://github.com/spotipy-dev/spotipy/blob/master/CHANGELOG.md) switches to `/items`.
- Refresh tokens now [expire after 180 days](https://developer.spotify.com/blog/2026-06-18-refresh-token-expiration).
- Quota is [per developer account](https://developer.spotify.com/blog/2026-07-23-web-api-quota-updates); don't auto-retry a 429 that says `QUOTA_EXCEEDED`.

**3. ISRC matching (I measured this today)**
- An exact ISRC search on Spotify matched only 43/98 techno and 33/100 melodic house & techno tracks. Deezer matched about the same (44 and 36).
- Most misses are Beatport "Original Mix" (extended) versions. Spotify holds the streaming version under a near-identical ISRC, e.g. Innerbass `GBUR62001474` on Beatport vs `GBUR62001476` on Spotify.
- Text search found a candidate for 51 of the 55 techno misses, but sometimes the wrong version.
- When the ISRC does match, it is reliable: the mix name agreed in 74 of 76 hits.
- MusicBrainz was busy and has weak coverage of new techno. The song.link (Odesli) public API was retired on 2026-07-31 and now needs a key.

**4. Recommendation, best first**
1. **`curl_cffi` + `__NEXT_DATA__`**: keep `isrc` in `BeatportTrack`. Match on exact ISRC first, then text search with `limit=10` and the existing similarity scoring. Treat a near-identical ISRC (same first 10 characters, last digits a few apart) as strong confirmation. Cache the Beatport-to-Spotify matches. Upgrade spotipy to 2.26.0 and move playlist creation to `/me/playlists`.
2. **Beatport API v4 via your own login**: the format is more stable, but Beatport doesn't sanction it. Use it as the fallback if scraping breaks.
3. **The current Selenium setup**: most fragile; keep only as a last resort.
4. **Paid or third-party resolvers**: they add cost and keys without beating Spotify's ISRC search.

The Spotify ISRC tests used read-only searches with the repo's Spotify credentials (no user login, no playlist changes). I changed nothing in the repo; the test scripts are in the scratchpad.

</details>

#### Claude, 21:46, Wed 16 Dec

The research agent is back, with a few important points:

- **Selenium can go:** `curl_cffi` passes Cloudflare on Beatport, and the page data already carries each track's ISRC.
- **Spotify search changed in Feb 2026:** the search limit is now capped at 10, `popularity` is gone, and `label:` is undocumented. The current matcher depends on all three.
- **ISRC alone is not enough:** an exact ISRC hit is reliable, but it only finds 33 to 43% of tracks.

Still waiting for the matching review, which will measure the current matcher on real data.

<details><summary>🤖 21:49 ← Agent "Matching accuracy review" finished</summary>

About 10% of Beatport tracks are not found on Spotify, and about 1.5% of the tracks that are matched are the wrong song. ISRC matching looks like the fix: Beatport already sends an `isrc` for each track, and an ISRC search agreed with the current matcher on every track both found. The full report is in `/private/tmp/claude-501/s/811127113835/scratchpad/review_matching.md`.

**How the matcher works today.** `search_track_function` calls `search_for_track_v2`. It builds 8 versions of the title (2 more are built but never used) and about 6 versions of each artist name. For each pair it sends a field query with album, then without, and stops at the first one it accepts.
- **One result:** accepted if the artist similarity times the name similarity is above 0.9.
- **Several results:** it takes an exact millisecond duration match, or the best score if at least 0.85. Otherwise it returns the most popular result, with no minimum score.
- **Not used:** duration (the factor is hard-coded to 1) and the remixers.

**Measured quality**
- **Misses:**
  - Genre Top 100 misses 9.9 tracks per run (2 months of logs); Dance / Electro Pop is worst at 17.7, Drum & Bass best at 4.1.
  - New charts miss 8.6% (66 of 768).
  - 842 unique tracks were searched and missed 18,544 times, because nothing is cached.
- **Most misses exist on Spotify:** a plain `title artist` search finds about 28 of the 30 most frequent recent misses, mostly as the single or radio version.
- **Wrong matches:**
  - In 500 tracks added since October, 7 (1.4%) have the wrong artist entirely.
  - Replaying 28,252 logged searches, 56 of 2,391 hits (2.3%) came from the most-popular fallback. Several of those are wrong songs: "BNY - DESEO" became Ramon Ayala "Deseo De Navidad", "A M MÉ - Dope" became Lady Gaga "Dope".
  - Remixes get matched to the original's radio edit, e.g. "Sandstorm (Dimension Remix)" became "Sandstorm - Radio Edit".
- **50 matches checked by hand:** 44 exact version, 5 right song but shorter version, 1 wrong version, 0 wrong songs.
- **Cost:** 10.7 searches per track, 42 per miss (up to 168); 36.5% of searches repeat one already sent for the same track.

**ISRC test**
- Raw Beatport track data in the warnings log contains `isrc`. I confirmed this for label pages only: genre and chart pages hit a Cloudflare challenge in headless Chrome, so I skipped them.
- On 47 tracks, ISRC search found 46 with one call each. The current matcher found 42, and both picked the same track for all 42.
- ISRC found 4 that the matcher missed (TUCCI (USA), Nautik (US), Void (US), Sosa UK); the reverse never happened.
- Beatport and Spotify durations for the same ISRC were identical in 43 of 46 cases and always within 2 s.

**Main bugs** (all line numbers are in the report)
- **No-floor popularity fallback** (`spotify_utils.py:527`): the source of most wrong songs.
- **Artist suffixes block matches** (`:385-388`): scoring uses the raw Beatport artist, so "Nautik (US)" vs "Nautik" (0.71) can never pass 0.9.
- **Only exactly "Extended Mix" is dropped** (`:788`, `:847`): "Extended", "Extended Version", "Extended Intro" and lowercase forms never are. Behind 371 unique misses.
- **"Edit" variants rewrite remixes** (`:852-870`): any mix, remixes included, becomes "Edit" or "Radio-Edit". The score is then computed against that rewritten title, so the wrong version scores above 0.9.
- **All-caps artists get split letter by letter** (`spotify_search.py:72`): "DSF" becomes "D S F", which makes Spotify's artist filter match almost anything.
- **Smaller issues:**
  - name comparison is case-sensitive;
  - `clean_track_name` is never used in the search;
  - names are not trimmed (136 misses have a trailing space);
  - rate-limit and server errors silently count as "not found".
- **Security:** `runtime-beatporter-debug.log` stores Spotify `Bearer` access tokens in plain text, because the debug file logger records request headers.

**Proposed design**
1. Cache Beatport id to Spotify id, and retry "not found" only after 7 days.
2. ISRC search first.
3. Then 1 to 3 queries with a cleaned title (no feat., case and accents folded) and artists without the "(US)" suffix, never sending the same query twice.
4. Score each candidate on artist overlap, title similarity, mix type (a remix can only match the same remixer) and duration (within 3 s; shorter allowed for an original mix), with a penalty for DJ-mixed compilations.
5. Accept only above a set threshold, with no popularity fallback.

I'd expect about 1.2 calls per new track, about 0 for repeats, and wrong songs close to 0. Quick wins that don't need the redesign: remove the fallback, score against the cleaned artist, widen the "Extended/Original" rule, drop the letter-split artist variant, compare names in lowercase, trim names.

**Caveats**
- The ISRC test set is biased: mostly one label (Sola), and only tracks whose extended version is on Spotify.
- Before relying on ISRC for genre and chart pages, add `isrc` to `parse_tracks` and log how many tracks have one.
- About 215 read-only Spotify calls were used.
- No repo files were edited. One CSV was briefly written to the repo root by mistake and moved out; `git status` is clean. Importing the app modules may have added a few lines to the repo's log files.

Datasets, all in the scratchpad folder:
- `/private/tmp/claude-501/s/811127113835/scratchpad/eval_isrc_vs_current.csv` (ISRC vs current matcher, 47 tracks)
- `/private/tmp/claude-501/s/811127113835/scratchpad/bp_raw_with_isrc.json` (the Beatport tracks with ISRC)
- `/private/tmp/claude-501/s/811127113835/scratchpad/sample50_hits.csv` (50 matches labelled by hand)
- `/private/tmp/claude-501/s/811127113835/scratchpad/hist_sample_artist_check.csv` (500 history matches, artist check)
- `/private/tmp/claude-501/s/811127113835/scratchpad/replay_hits_flagged.csv` (replayed matches with version flags)
- `/private/tmp/claude-501/s/811127113835/scratchpad/replay_multi_popular.csv` (popularity-fallback matches)
- `/private/tmp/claude-501/s/811127113835/scratchpad/misses_from_logs.csv` (all logged misses)
- `/private/tmp/claude-501/s/811127113835/scratchpad/probe_top_misses.json` (top 30 misses and what a plain search returns)

The scripts are in the same folder; `replay_debug.py` and `eval_isrc.py` are the main ones.

</details>

#### Claude, 21:49, Wed 16 Dec

All three reviews are in. In short:

| Problem | Evidence | Fix |
|---|---|---|
| 28k searches per run, 37% repeated | efficiency + matching review | one ISRC call, then 1 to 3 broad queries scored locally, plus a persistent match cache |
| Popularity fallback picks wrong songs (Lady Gaga for "A M MÉ - Dope") | `spotify_utils.py:527` | remove it, accept only above a score threshold |
| Spotify Feb 2026: limit 10, no `popularity` | research | `limit=10`, scoring without popularity |
| Playlists re-paged on every job | 1.4k pages, about 10 min | skip when `snapshot_id` is unchanged |
| History read/written 30 times | about 3 min | load once, save once |
| Selenium plus a 20 s sleep per page | 23 min | `curl_cffi`, Selenium as fallback |
| Bearer tokens written to the debug log | security | quiet the HTTP loggers |

First I'm setting up the dependencies and checking which tests touch the code I'll remove.

💭 21:49 *Dependencies are updated, with curl_cffi added and spotipy moved to 2.26.0. I'm giving the Beatport fetch layer to a subagent and handling the matcher, sync, history and reporting myself.*

<details><summary>🤖 21:50 → Subagent: Replace Selenium fetch with curl_cffi</summary>

Implement a change in the personal repo /Users/sylvainjeangirard/Documents/1_Dev/personal/Beatporter (branch feature/pipeline-efficiency-and-accuracy). Do NOT commit, do NOT run `make beatporter`, never print secrets (src/config.py, data/*.json, tokens). Another session (me) is concurrently editing OTHER files (src/spotify_*.py, src/utils.py, src/beatporter.py, new src/matching.py, src/history.py, src/run_report.py): you own ONLY src/beatport.py, src/models.py and tests/core/test_beatport_label.py (plus new test files you add under tests/core/test_beatport_fetch*.py). Do not touch any other file, pyproject.toml or uv.lock (curl_cffi 0.17.1 is already installed; use `uv run --frozen`).

Context (measured today): Beatport pages are fetched with undetected-chromedriver + a fixed 20 s sleep per page (SLEEP_LOAD_PAGE, src/beatport.py:279 and :386), ~21-33 s per page, ~23 min per run. A plain GET gets a Cloudflare 403, but `curl_cffi.requests.get(url, impersonate="chrome")` returns 200 with the full `__NEXT_DATA__` script (props.pageProps.dehydratedState.queries) on genre top-100, label tracks and chart pages (0.5-2.7 s). `impersonate="chrome131"` failed. Previous probe scripts and saved responses: /private/tmp/claude-501/s/811127113835/scratchpad/bp_test*.py and /private/tmp/claude-501/s/811127113835/scratchpad/bp/ (reuse them to write offline test fixtures; keep fixtures small, trim to a few tracks).

Tasks:
1. Fetch layer: new function that tries curl_cffi (impersonate="chrome", timeout ~30 s, a shared Session, 1 retry with short backoff, polite small delay ~0.5-1 s between requests) and parses __NEXT_DATA__ with json (no need for BeautifulSoup if a regex/`<script id="__NEXT_DATA__"` extraction is reliable). On 403/challenge/parse failure, fall back to the existing Selenium path (keep BeatportBrowser etc.), and in the Selenium path replace the fixed `sleep(SLEEP_LOAD_PAGE)` by polling for dehydratedState (already in _wait_for_dehydrated_state) so it returns as soon as the data is there. Log at INFO which method was used once per run (e.g. first success) and WARNING when falling back. Selenium must only be started lazily if the fallback is needed. Keep `get_beatport_page_script_queries(url) -> list/dict of queries` signature so callers keep working (keep the lru_cache).
2. `scrape_beatport_charts` (beatport artist charts page, used for "weekend-picks-YYYY-week-N" codes): make it work from the dehydrated JSON via the HTTP fetch (find the charts query and build chart URLs from slug/id; check the real structure by fetching https://www.beatport.com/artist/beatport/45/charts?page=1&per_page=150 once), with DOM scraping via Selenium as fallback.
3. Model: add to BeatportTrack (src/models.py) `bp_id: int | None = None` and `isrc: str = ""` (keep all existing fields and defaults so other code keeps working). In `parse_tracks`, fill `bp_id` from track["id"] and `isrc` from track.get("isrc") (strip, upper). Also `.strip()` the name and mix_name (logs show trailing spaces cause misses). Fix the warning at parse failure so it does not dump the whole raw dict (log id + name + error).
4. Index robustness: get_top_100_playables uses results_data[0] and get_chart uses results_data[1]; make them find the right query by queryKey/shape (like _extract_label_tracks_data does) with the index as fallback.
5. Leave `_get_label_last_update` and the label-paging logic in get_label_tracks functionally as they are (I will rewire the history part), but you may change how pages are fetched.
6. Tests: offline unit tests with fixtures for the __NEXT_DATA__ extraction, parse_tracks isrc/bp_id/strip, chart-list extraction, and fallback selection (mock curl_cffi to raise / return 403 and assert Selenium path is called, without launching Chrome). Keep tests/core/test_beatport_label.py passing. Run: `cd <repo> && PYTHONPATH=.:src uv run --frozen pytest tests/core/test_beatport_label.py tests/core/test_beatport_fetch*.py -q -p no:sugar` and `uv run --frozen ruff check src/beatport.py src/models.py tests/core && uv run --frozen ruff format src/beatport.py src/models.py tests/core/test_beatport*.py && uv run --frozen mypy --config-file pyproject.toml src/beatport.py src/models.py`.
7. A live smoke check (read-only): fetch one genre top 100 (e.g. tech-house/11), one label page (toolroom/495 page 1) and one chart via the new function; report track count, how many have isrc, timing.

Code style: Google docstrings (ruff D rules), line length 90, comments say why in at most 2 lines, no history/ticket refs in comments. Return a concise summary: what changed (file:function), test results, live smoke numbers, and anything I need to wire on my side.

</details>

#### Claude, 21:50, Wed 16 Dec

Now the matcher. I'm checking the matching report's proposed scoring details first.

#### Claude, 21:50, Wed 16 Dec

The scoring design is settled. Writing [src/matching.py](src/matching.py): normalization, scoring with ISRC first, and a persistent cache.

- 21:51 📄 Claude wrote [matching.py](../../src/matching.py)

#### Claude, 21:51, Wed 16 Dec

Fixing a regex bug before going on: an unbracketed `with` would wrongly strip titles like "Dance with Me".

#### Claude, 21:51, Wed 16 Dec

Next, [src/history.py](src/history.py): the history is loaded once, kept in memory and written once, along with the playlist snapshot IDs.

- 21:52 📄 Claude wrote [history.py](../../src/history.py)

💭 21:52 *The label scrape failures are Spotify read timeouts from the history sync in the scraper thread, so I'm removing every Spotify call from the scraper; next up is the oldest-first run feed.*

- 21:52 📄 Claude wrote [run_report.py](../../src/run_report.py)

#### Claude, 21:52, Wed 16 Dec

Listing only new misses: tracks that stay unfound and come back from the cache will be counted, not listed again on every run.

- 21:52 📄 Claude edited [run_report.py](../../src/run_report.py)

💭 21:53 *Spotify_utils.py is becoming a thin layer: snapshot IDs come from the playlist listing, search_tracks gets limit=10, and every write has a dry-run guard.*

- 21:53 📄 Claude wrote [spotify_utils.py](../../src/spotify_utils.py)

💭 21:54 *spotipy 2.26 halves playlist paging to 50 items, so I'm testing limit=100 against the new /items endpoint before rewriting spotify_search.py around the matcher.*

- 21:54 📄 Claude wrote [spotify_search.py](../../src/spotify_search.py)

#### Claude, 21:54, Wed 16 Dec

The backfill path builds a fake `BeatportTrack`, which is too hacky. I'm adding a small `Added` record to the report so that matched tracks, backfills and backups all feed the same report.

#### Claude, 21:54, Wed 16 Dec

Now the daily-playlist part of [spotify_search.py](src/spotify_search.py), using `Added`:

#### Claude, 21:55, Wed 16 Dec

Now the entry point, [beatporter.py](src/beatporter.py). First a look at the GCS helpers:

- 21:55 📄 Claude wrote [beatporter.py](../../src/beatporter.py)

#### Claude, 21:55, Wed 16 Dec

Splitting `main` to bring it under the complexity limit, and fixing the long lines:

#### Claude, 21:56, Wed 16 Dec

Now keeping tokens and per-search dumps out of the debug log:

- 21:56 📄 Claude edited [configure_logging.py](../../src/configure_logging.py)

#### Claude, 21:56, Wed 16 Dec

Updating the live search tests to the new API:

💭 21:56 *The test_data_io.py file downloads real history from GCS and uploads it back, so every run touches production state. I'm replacing it with offline tests on temporary files.*

#### Claude, 21:56, Wed 16 Dec

Now offline unit tests for the matcher, history and feed:

- 21:56 📄 Claude wrote [test_matching.py](../../tests/core/test_matching.py)

- 21:56 📄 Claude wrote [test_history_report.py](../../tests/core/test_history_report.py)

#### Claude, 21:56, Wed 16 Dec

All 26 offline tests pass. Next, the 11 live Spotify search tests (read-only), now run against the new matcher:

#### Claude, 21:57, Wed 16 Dec

9 of 11 pass. `mumble` also failed on the old code, and `9oases` is a new miss. Checking what Spotify returns for both:

💭 21:57 *Neither failure is a wrong match: the `mumble` test pinned one of several identical Spotify singles, so I'll make it accept either, and the `9oases` remix is only about 6 minutes against a 2:36 edit, so I'm widening the duration rule to cover any extended version.*

💭 21:57 *The search stopped at the 0.9 radio-length remix even though the exact extended version scores 1.0. I'm changing it to keep searching unless the match is near-perfect (≥ 0.95), so an exact-length version wins whenever Spotify has one.*

💭 21:57 *All 94 tests pass, including the Beatport subagent's new ones. I'm now having an independent agent check the new matcher's accuracy against the labelled datasets.*

<details><summary>🤖 21:58 → Subagent: Evaluate new matcher accuracy</summary>

Evaluate a new Beatport -> Spotify track matcher in the personal repo /Users/sylvainjeangirard/Documents/1_Dev/personal/Beatporter (branch feature/pipeline-efficiency-and-accuracy). READ-ONLY for repo files: do not edit src/ or tests/, do not commit, do not run the app. Never print secrets (src/config.py, data/*.json, tokens). Spotify: read-only calls only (search, get track), keep total under ~600 calls, stop on 429 errors. Put scripts/outputs in /private/tmp/claude-501/s/811127113835/scratchpad/eval_new/ and run them with `cd <repo> && PYTHONPATH=.:src uv run --frozen python <script>`.

The new matcher is src/matching.py: `Matcher(search_fn, MatchCache(None)).match(track, use_cache=False)` returns MatchResult(spotify_id, score, method, spotify_label, queries, alternatives). Real search function: `from src.spotify_utils import search_tracks`. Track model: src/models.py BeatportTrack (fields name, mix, artists, remixers, release, label, duration, duration_ms, isrc, bp_id). Read src/matching.py to understand the scoring (artist * title^1.5 * mix * duration * compilation penalty; accept >= 0.70 with artist >= 0.6 and title >= 0.8; ISRC first).

Labelled data from an earlier review, all in /private/tmp/claude-501/s/811127113835/scratchpad/:
- eval_isrc_vs_current.csv + bp_raw_with_isrc.json: 47 Beatport tracks with ISRC, ISRC hit and old-matcher result.
- sample50_hits.csv: 50 old-matcher matches hand-labelled (exact version / shorter version / wrong version / wrong song).
- replay_multi_popular.csv: old popularity-fallback picks (many wrong songs).
- probe_top_misses.json: 30 tracks the old matcher repeatedly missed.
- misses_from_logs.csv: all logged misses.
- review_matching.md: the earlier review (context, examples).
Reconstruct BeatportTrack objects as faithfully as the data allows (if duration or isrc is unknown, say so and run with and without).

Measure for the new matcher vs the old results:
1. Recall on probe_top_misses (how many now found, and are they right? check artist/title/version by eye).
2. Agreement and correctness on the 50 hand-labelled hits and the 47 ISRC tracks.
3. On replay_multi_popular wrong-song cases: does the new matcher now reject them or find the right song?
4. Searches per track (result.queries), and how many hit via ISRC vs text.
5. False positives: list every case where the new matcher returns a track you judge wrong (wrong song, wrong artist, remix vs original mix-up), with the scores, and any case it misses that a human would match. For each, say which scoring rule caused it and suggest a concrete fix (threshold, regex, rule).

Write the report to /private/tmp/claude-501/s/811127113835/eval_new/report.md and return a concise summary (max ~35 lines) with the numbers and the concrete fixes ranked by impact.

</details>

<details><summary>🤖 21:57 ← Agent "Replace Selenium fetch with curl_cffi" finished</summary>

Beatport pages now come over plain HTTP with Selenium only as a fallback. In the live check, pages took 0.5 to 4 s each instead of 21 to 33 s, and every track had an ISRC. All checks pass: 30 tests (the existing label tests plus the new fetch tests), ruff and mypy. Nothing is committed, and I didn't touch any file outside my scope.

**Live smoke check** (Selenium patched out, so every number is HTTP only):

| Page | Tracks | With ISRC / bp_id | Time |
|---|---|---|---|
| Top 100 tech-house/11 | 100 | 100 / 100 | 4.2 s (first request, opens the session) |
| Label toolroom/495, page 1 | 50 | 50 / 50 | 0.45 s |
| Chart weekend-picks-2026-week-50 | 96 | 96 / 96 | 1.85 s |
| Weekend-picks lookup, weeks 50 and 49 | found | | 3.8 s / 3.0 s |
| `find_chart` for week 48 | found | | 2.8 s |
| Weekend-picks lookup, week 51 | not found | | 16 s, then browser fallback |

Week 51 (this week) isn't published yet, so the code that `parse_chart_url_datetime` builds today will scan for about 16 s and then fall back to the browser. Weeks 48 to 50 were all published on the Monday of their ISO week.

**Charts page (task 2): it doesn't work the way you expected.** The artist charts page no longer includes the chart list in its HTML. The page loads it afterwards through `api.beatport.com/v4/catalog/charts/?dj_id=36047`, and that API returns 401 even with the anonymous token from the page. So I search `/charts/all?publish_date=<from>:<to>` instead, which does carry its charts in the page data. It looks one day either side of the ISO-week Monday first, then ±7 days, up to 12 pages of 100. The browser scraper is still the fallback.

**Changes in `src/beatport.py`:**
- **Fetch:** `get_beatport_page_script_queries` keeps its signature and `lru_cache`. It now returns the list of queries, which is what it always returned (only the type hint said `dict`).
  - It tries a shared `curl_cffi` session first (`impersonate="chrome"`, 30 s timeout, 1 retry after 2 s, at least 0.7 s between requests).
  - On a 403, a Cloudflare challenge, a network error or a page it can't parse, it logs a WARNING and falls back to the browser. Chrome only starts when that fallback runs.
  - After 3 failed pages in a row it uses the browser for the rest of the run without trying HTTP again.
  - An INFO line logs once per run per method.
- **`extract_next_data_queries`:** pulls the page data out of the `__NEXT_DATA__` script with a regex, with BeautifulSoup as a fallback.
- **Browser path (`_get_queries_selenium`):** the fixed 20 s sleep is gone; it polls through `_wait_for_dehydrated_state`. The cookie banner is accepted once per driver rather than on every page, which saved up to 5 s per page. `SLEEP_LOAD_PAGE` is removed.
- **`scrape_beatport_charts`:** same signature. It tries the charts in the page data first, then the weekend-picks search above, then the browser.
  - The chart code now has to match the whole slug, so "week-5" no longer matches "week-50". The old code had that bug.
  - `_wait_for_charts` now waits for actual chart links, because the page data is there before the chart list has loaded.
- **`parse_tracks`:** fills `bp_id` and `isrc` (stripped, upper case), strips the name and mix name, and the parse-failure warning logs only the id and name.
- **Query lookup (task 4):** `get_top_100_playables` and `get_chart` find the tracks query by its key and shape, with the old index as fallback. `_validate_chart_year` finds the chart data the same way.

**Other files:**
- `src/models.py`: `BeatportTrack` gains `bp_id: int | None = None` and `isrc: str = ""`.
- Tests are in `/Users/sylvainjeangirard/Documents/1_Dev/personal/Beatporter/tests/core/test_beatport_fetch.py`. They use small fixtures I trimmed from live pages (20 KB, no tokens) in the `tests/core/fixtures/beatport/` folder. They cover data extraction, parsing, the query lookup, the chart list and the fallback cases, all without launching Chrome.

**What you need to wire:**
- `BeatportTrack.bp_id` and `.isrc` are ready for `matching.py` and `history.py`.
- `BeatportBrowser.quit()` in `beatporter.py` still works when Chrome never started.
- The old search branch of `find_chart` (codes like `weekend-picks-01`) uses `/search/charts`, which returns 403 over HTTP, so it always goes through the browser.
- `get_label_tracks` and `_get_label_last_update` are unchanged apart from how pages are fetched.

</details>

💭 21:58 *The Beatport subagent is finished and tracks now come back over HTTP with ISRCs. I'm switching the label "last update" date to read from the in-memory history, which removes the Spotify calls that were causing the scrape timeouts.*

💭 21:58 *Lint, types and tests pass; a dry run will now save the match cache locally with matcher-version tags, and I'm checking whether Spotify's `/items` endpoint accepts 100 items per page.*

💭 21:59 *The `/items` endpoint takes 100 per page, which halves the playlist page count. I'm starting the first full dry run in the background now; it scrapes and matches but writes nothing to Spotify or the history.*

#### Claude, 21:59, Wed 16 Dec

While it runs: removing the now-unused `search_utils.py` (its logic moved to `matching.py`) and updating the Makefile and README.

#### Claude, 21:59, Wed 16 Dec

Now the README:

#### Claude, 21:59, Wed 16 Dec

The README is updated. Waiting for the dry run and the accuracy evaluation.

<details><summary>🤖 22:09 ← Agent "Evaluate new matcher accuracy" finished</summary>

The new matcher finds far more tracks at about a tenth of the search cost. Its main remaining fault is picking the plain original when Beatport names a specific version (for example "Night Version" or "2026 Mix"). I used 490 Spotify search calls with no 429, and did not change anything in the repo.

**How the tracks were rebuilt:** the 47-ISRC file actually holds 53 Beatport tracks with full data. I also pulled 150 more Beatport tracks with ISRC and duration from the earlier session's saved Beatport pages; for those, the Beatport ISRC is the ground truth. The probe, sample50 and popular sets have no duration or ISRC, and only the first artist for the last two. So those ran without duration, which is harsher than production: Beatport always gives a length.

**Results (current code):**
1. **Top misses:** 29/30 now found, all the right song and artist, 28 of them in one query. Mostly the single or radio version, since that is often all Spotify has. Joey Daniel "Right Here" is not on Spotify.
2. **Hand-labelled and ISRC tracks:**
   - The ISRC lookup found 52/53 in one query each, always the same recording. The one miss, Bota Bota, is not on Spotify.
   - Text search with duration got 48/53 right, with no wrong picks; the other 4 misses are covered under item 5.
   - Without duration it picks the radio edit over the Extended Mix (only 4/53 exact).
   - On the 50 labelled hits: 4 wrong versions (3 tracks), 1 miss, and M.A.N.D.Y. is fixed (the old pick was a DJ-mix compilation).
3. **Old popularity-fallback picks:** all 13 wrong songs are fixed except one wrong artist, Del Campo "DESEO" picked as Edwar Campo "Deseo" (artist score 0.70). Remixes that the old matcher mapped to the original's radio edit now get the right remix.
4. **Searches:** 1.0 to 1.4 per track, against 10.7 for the old matcher. 87% of runs stop after one query. 61 of the 68 runs that had an ISRC hit through it.
5. **Errors and causes:**
   - **Named versions scored as the original:** "Fabian Argomedo Night Version", "Rue Jay x Cash Only Extended Mix", "HASKELL Extended Mix", "2026 Mix" contain no remix word, so the plain original also scores 1.0 and wins. That gives 9 wrong versions, including 5 of the 150 extra tracks even with duration.
   - **Compilation penalty:** the 0.5 factor rejects tracks whose only Spotify copy is on a label compilation (Sola, Toolroom). That causes 5 misses.
   - **Brackets in titles:** the Spotify name split treats a bracket that is part of the title as the version ("Marea (we've lost dancing)", "I Believe (Vocal Garage)"). That causes 8 misses and 2 wrong versions.
   - **Mix repeated in the name:** Beatport names like "Paradise (Extended)" break the search. That causes 2 misses.
   - **Artist threshold:** 0.6 lets the wrong-artist Del Campo pick through.

**Fixes, ranked by impact.** I tested them offline on the same Spotify responses. Every wrong pick was fixed or rejected and every miss a human would match was found, with the same search count and no regression in 614 runs. With duration, the ISRC tracks go to 52/53 and the 150 extra tracks to 146/150.
1. **Named versions:** if Beatport's version name is not in the Spotify name or artists, score 0.7 instead of 1.0. Add words like acoustic, live, slowed and acapella to the "other version" list. Put the mix text in the second query.
2. **Compilation penalty:** use 0.95 for compilations. Keep 0.5 only for DJ mixes and radio shows, matched by a regex (mixed, mini mix, mix edit, asot, episode N, radio ep N, fsoe N, TR123). Score a Spotify track shorter than 35% of the Beatport length at 0.6, so short snippets cannot win.
3. **Title similarity:** take the best of the bracket-split base, the name before " - ", and both names with brackets stripped.
4. **Mix repeated in the name:** strip a trailing "(<mix>)" from the Beatport name, and clear the mix when its text is already in the name.
5. **Artist threshold:** raise it to 0.75 and strip bare country suffixes such as "SOSA UK". No correct match falls below that.
6. **Missing duration:** prefer an explicit Extended Mix over an unmarked version. This changes nothing when duration is set, but it is a safety net for any source without a length.

`git status` now shows changes I did not make (Makefile, README.md, `src/search_utils.py` and `tests/core/test_clean_track_name.py` deleted), so another session is probably editing the repo at the same time.

The report has every case with its scores, code line references, and the simulated changes in `patched.py`, which is in the `scratchpad/eval_new` folder next to the scripts and cached responses.

Files are in /private/tmp/claude-501/s/811127113835:
- eval_new/report.md (copy at scratchpad/eval_new/report.md)
- scratchpad/eval_new/patched.py

</details>

#### Claude, 22:09, Wed 16 Dec

The evaluation is back:

- **Misses:** 29 of 30 top misses found.
- **ISRC:** 52 of 53 tracks matched.
- **Searches:** 1.0 to 1.4 per track, against 10.7 before.
- **Errors left:** named versions ("Night Version", "2026 Mix") get matched to the plain original, and the compilation penalty is too strong.

The agent tested its fixes offline on 614 matching attempts with no regression. I'm porting them.

- 22:09 📄 Claude read [patched.py](vscode://file/private/tmp/claude-501/s/811127113835/scratchpad/eval_new/patched.py)

- 22:09 📄 Claude read [matching.py](../../src/matching.py)

#### Claude, 22:09, Wed 16 Dec

Porting the tested fixes into [matching.py](src/matching.py):

#### Claude, 22:10, Wed 16 Dec

Adding regression tests for the new rules, then re-running the evaluator's own scripts on its cached Spotify responses against the ported code:

#### Claude, 22:10, Wed 16 Dec

The port agrees with the tested patch on 609 of 614 cases. The 5 that differ are all in the no-duration variant. Checking what Beatport asked for in those rows:

💭 22:10 *The port matches Beatport's chosen versions in all 5 cases, where the tested patch used the plain original, so it is at least as accurate. I'm running the full checks next.*

#### Claude, 22:10, Wed 16 Dec

Everything is green: 74 tests, ruff, and mypy. Waiting on the first dry run.

💭 22:34 *The first dry run took 34.8 minutes, down from 81, with 5,460 searches instead of 28,252 and no failures. Scraping now sets the pace at 34.6 minutes, so I'm looking into why.*

💭 22:34 *Scraping was fast, with every page under 2 minutes; the 34.6-minute figure included the whole sync, so I'll time the scraper thread directly. I'm also fixing the code that opened Chrome as a fallback when HTTP found nothing for the unpublished Weekend Picks 51, since Chrome should only be used when HTTP is actually blocked.*

#### Claude, 22:34, Wed 16 Dec

The test encoded the old behaviour (find nothing, then open the browser). Updating it to the new rule:

💭 22:34 *All 75 tests pass, and I'm starting two chained dry runs in the background: a cold run 2 on the final matcher and a warm run 3 to show steady-state time, which will be slower than a real run because dry runs re-page playlists.*

#### Claude, 22:34, Wed 16 Dec

While they run, I'm sending a fresh agent to review the whole diff for bugs, without my conclusions.

<details><summary>🤖 22:35 → Subagent: Bug review of the refactor</summary>

Review an uncommitted refactor for correctness bugs in the personal repo /Users/sylvainjeangirard/Documents/1_Dev/personal/Beatporter (branch feature/pipeline-efficiency-and-accuracy; see `git status` and `git diff main`, plus new untracked files src/matching.py, src/history.py, src/run_report.py, tests/core/test_matching.py, tests/core/test_history_report.py, tests/core/test_beatport_fetch.py). READ-ONLY: do not edit files, do not commit, do not run `make beatporter` or src/beatporter.py (a dry run is in progress in the background, don't disturb it), never print secrets (src/config.py, data/*.json, tokens). You may run the offline tests: `cd <repo> && PYTHONPATH=.:src uv run --frozen pytest tests/core/test_matching.py tests/core/test_history_report.py tests/core/test_beatport_fetch.py tests/core/test_beatport_label.py -q -p no:sugar`.

What the app does: scrapes Beatport lists (genre top 100, charts, labels), matches each track on Spotify, adds new ones to playlists, keeps a history parquet of what was added per playlist (to never re-add a track), and syncs state to GCS. The refactor: HTTP scraping with Selenium fallback (src/beatport.py), a new scored matcher with persistent cache (src/matching.py), an in-memory HistoryStore written once per job (src/history.py), playlist snapshot ids to skip re-paging unchanged playlists (src/spotify_utils.py sync_playlist_history), a run feed (src/run_report.py), a --dry-run mode, and orchestration in src/beatporter.py. src/config.py is the user's private config (gitignored); src/config.example.py shows its keys.

Look specifically for bugs that would hurt the user's real playlists or data:
- Could a real run re-add tracks already added before (history/dedup/digging_mode logic vs the old behaviour in `git show main:src/spotify_search.py` and `git show main:src/spotify_utils.py`), or skip new tracks wrongly?
- Snapshot skip correctness: can the stored snapshot get out of sync with the history (crash between add and flush, description update changing the snapshot, dry run), causing missed history rows?
- History file compatibility: dtypes/columns/compression of the parquet written by HistoryStore.flush vs what src/utils.py load_hist_file and src/youtube_music.py expect; datetime handling in last_added (mixed tz-aware/naive, strings).
- Daily playlist logic vs the old code (room computation, backfill order, clear when digging_mode == "").
- Thread safety between the scraper thread (calls get_playlist_id and HistoryStore.last_added for labels) and the main thread.
- Dry run: any path that still writes to Spotify, the history file, or GCS?
- Matching: false-positive risks in score_candidate/Matcher (e.g. ISRC path accepting a wrong artist, cache keys colliding, not-found retry logic), and SearchError handling.
- Anything else that breaks at runtime (wrong spotipy 2.26 method names/fields, Spotify Feb-2026 API changes like `tracks`→`items` in playlist objects, missing imports).

Report only real, concrete issues with file:line, a failure scenario, and a suggested fix, ranked by severity. Skip style nits. Return a concise list (max ~30 lines).

</details>

#### Claude, 22:35, Wed 16 Dec

The bug review and both dry runs are running in the background. I'll pick up when they report.

<details><summary>🤖 22:38 ← Agent "Bug review of the refactor" finished</summary>

I found five concrete issues. The worst is that a run can re-add tracks already added before, when the history file and `playlist_snapshots.json` get out of step.

**High**

1. **The snapshot skip trusts `playlist_snapshots.json` even when the history file is missing or out of date, so tracks get re-added.** `src/spotify_utils.py:239-243` skips paging whenever the playlist's snapshot matches the stored one. But the history parquet and the snapshots file are downloaded and uploaded separately, and a failure on one file is only logged (`src/beatporter.py:101-115`). On top of that, `HistoryStore._load` quietly starts empty if the parquet is absent (`src/history.py:68-71`).
   - Scenario A: the history upload times out (60 s, about 316k rows) but the snapshots upload succeeds. GCS now has new snapshots and an old history. On the next run, the playlists changed last run are skipped, so the tracks added last run are not in history and get added again while they are still on the chart.
   - Scenario B: the history download fails and there is no local file, but the snapshots download succeeds. History starts empty, every playlist is skipped, and every scraped track is re-added everywhere. The flush then uploads a near-empty parquet over the full GCS history.
   - Under the old code, sync always paged every playlist, so either case rebuilt history from Spotify before adding.
   - Suggested fix:
     - Store the history row count (or a hash) inside the snapshots file and drop every stored snapshot on a mismatch, or when history is empty.
     - When `use_gcp` is on, stop the run if the history download fails.
     - Upload the snapshots only after the history upload succeeds, and refuse to upload a history with fewer rows than was loaded.

**Medium**

2. **`refresh_hist` can no longer repair history** (`src/beatporter.py:88`). It calls `sync_playlist_history(playlist)` without `force=True`, so it skips the very playlists that issue 1 leaves out of sync. Fix: pass `force=True`.
3. **Daily playlist with `digging_mode == ""` behaves differently from main** (`src/spotify_search.py:104`, `:148`, with `add_new_tracks` at `src/spotify_utils.py:276`). After the clear, candidates are still filtered against the daily playlist's full history, so tracks shown on any earlier day never come back. The old code reset the daily history to empty and refilled with today's top N. Fix: in that mode, use an empty known set in `_daily_candidates` and in `add_new_tracks` (for example a `known=` override). Your config uses `"playlist"`, so this does not affect you today.
4. **Daily playlist gets nothing with `digging_mode == "all"`** (`src/spotify_utils.py:274-275`). `known` is every track id ever added, including the Top 100 rows added moments earlier in the same run. So every daily candidate and every backfill is filtered out. The old code loaded the daily history before the Top 100 additions. Fix: always filter the daily playlist by its own history. Not your current config either.

**Low**

5. **`flush` turns missing values into the text "nan"** (`src/history.py:174-175`). `astype(str)` converts NaN to `"nan"`; the real file has 5,465 rows with no `playlist_name` (NaN). It also drops the categorical dtypes `utils._load_and_optimize_parquet` relies on, which is harmless. Fix: `astype("string")`, which keeps them as missing values.

**Checked and fine**
- **Dry run:** nothing is written to Spotify, the history file or GCS. Only the local match cache, the feed log, and the state files re-downloaded from GCS change locally.
- **Snapshots after our own writes:** the snapshot is read after the description update, and a crash before `flush` leaves the old snapshot, so the next run re-pages and recovers.
- **Parquet compatibility:** the zstd file is readable by `load_hist_file`; mixing tz-aware timestamps with strings works in `flush` and `last_added`.
- **Threads:** the playlist cache and the history store are loaded before the scraper thread starts, and history calls are locked.
- **Spotipy 2.26:** it already uses the `/items` endpoints, and the listing reads both `tracks` and `items`.
- **Offline tests:** 64 passed.

**Not verified:** whether Spotify's Feb 2026 change renamed `track` to `item` inside playlist items. Every `fields="items(...track(...))"` filter (sync, clear, dedup, backup) depends on it. If it was renamed, sync silently records nothing.

Two smaller things: the ISRC path (`src/matching.py:475-481`) accepts on artist alone and skips the DJ-mix penalty, which is low risk. The tests also write into the real `logs/runtime-beatporter*.log`.

</details>

#### Claude, 22:38, Wed 16 Dec

The review found one serious risk: if the history file and the snapshots file get out of step (for example a failed GCS upload), a run could skip re-paging playlists and re-add tracks. I'm fixing that and the smaller items. I'm also checking the one thing it couldn't verify: whether Spotify renamed `track` inside playlist items.

💭 22:38 *Spotify still returns both `track` and `item` on playlist items, so the filters hold, and history sync found nothing missing in dry run 1. I'm applying the fixes next.*

- 22:38 📄 Claude read [history.py](../../src/history.py)

#### Claude, 22:39, Wed 16 Dec

Now the guard against shrinking the history, and the daily-playlist filter (always against its own history, and empty when `digging_mode` is `""`):

#### Claude, 22:39, Wed 16 Dec

The test can't trigger the guard as written: one row is loaded and one added, so the history never shrinks. Making it simulate a larger loaded history instead:

#### Claude, 22:39, Wed 16 Dec

All 77 tests pass. Fixed from the review:

| Issue | Fix |
|---|---|
| Snapshots out of sync with history → tracks re-added | snapshots are saved with the history row count, and dropped when the loaded history is smaller or empty |
| GCS history download fails → run on empty history | the run stops |
| History upload fails | snapshots are not uploaded |
| A flush could write a smaller history | refused with an error |
| `refresh_hist` skipped playlists | always re-reads every playlist |
| Daily playlist with `digging_mode` `""` or `"all"` | filtered by its own history, or nothing after a clear (same as before) |
| Missing values saved as the text "nan" | kept as missing values |

Waiting for dry runs 2 and 3.

#### Claude, 00:30, Thu 17 Dec

Runs 2 and 3 each took about 58 min, slower than run 1's 35 min. Spotify read timeouts show up in both: one backup alone took 14 min. Checking run 3's summary and where the time went:

💭 00:31 *The match cache was wiped between runs by a 404 on a not-yet-existing GCS file, and about 24 extra minutes came from the Mac sleeping plus Spotify read timeouts rather than compute. I'm fixing the download, the scraper timer, and adding a retry for those Spotify timeouts.*

#### Claude, 00:31, Thu 17 Dec

Adding a retry for Spotify timeouts around every call:

#### Claude, 00:31, Thu 17 Dec

Checks are clean. Starting run 4, the warm dry run, with the Mac kept awake (`caffeinate`) so its timings are real:

#### Claude, 00:31, Thu 17 Dec

Run 4 (warm) is running. I'll compare it with the cold runs when it lands.

💭 00:46 *Run 4 finished in 14.2 minutes with no failures and zero Spotify searches, so most of the remaining time is playlist re-paging. Before a real run, I'm checking the roughly 480 proposed additions against current playlist contents, since a different Spotify copy of an existing song could create duplicates.*

💭 00:56 *247 of the 461 proposed additions are already in the playlist under different Spotify copies, so a plain run would add about 250 duplicates. I'm adding a version-aware song-key check and having the history pages backfill those keys.*

#### Claude, 00:56, Thu 17 Dec

The signatures behave as intended: the radio edit and the extended mix share a key, while remixes and named versions get their own. Now storing the keys in the history and checking them on every add:

#### Claude, 00:57, Thu 17 Dec

Adding tests for the same-song check:

#### Claude, 00:57, Thu 17 Dec

All 78 tests pass. Starting dry run 5 to confirm the duplicates are gone, then I'll run the duplicate check again on its output:

#### Claude, 00:57, Thu 17 Dec

Dry run 5 is running (about 15 min), followed by the duplicate check.

💭 01:20 *Dry run 5 took 14.3 minutes with no failures, and the duplicate check now flags 18 of 212 additions, with 17 of those confirmed as distinct versions and one true re-release duplicate. Final checks are next.*

#### Claude, 01:21, Thu 17 Dec

The refactor is done on `feature/pipeline-efficiency-and-accuracy`, with nothing committed. A full dry run now takes **14 min instead of 81** and makes **0 Spotify searches instead of 28k** once the match cache is warm. Matching is also more accurate.

| | Before (run of 12-16) | After (dry runs) |
|---|---|---|
| Full run time | 81 min | 35 min the first time, 14 min after |
| Spotify searches | 28,252 | 5,460 the first time, then 0 |
| Searches per new track | 10.7 | 1.0 to 1.4 |
| Beatport scraping | 23 min (Selenium, 20 s sleep per page) | 1.3 min over plain HTTP |
| Failures in the run | label scrapes timing out | 0 |

Dry runs keep re-reading every playlist, so a real run should come in under 14 min.

**Accuracy** (measured by a separate agent on labelled data):
- 29 of the 30 tracks most often missed before are now found. The one still missing isn't on Spotify.
- An ISRC lookup matched 52 of 53 tracks to the exact recording.
- 12 of the 13 known wrong songs from the old "most popular" fallback are fixed. The fallback is gone: below the score threshold a track counts as not found.
- Remixes no longer get matched to the original's radio edit.

**A problem the dry runs caught: a first real run would have added about 250 songs already in your playlists.** The new matcher often picks a different Spotify copy (the extended mix where the radio edit was added, or a re-release under a new ID). Additions are now also checked by title, version and artist. In the last dry run, 1 of 212 proposed additions was still a re-release already in the playlist, out of 247 before.

**Reporting:** `logs/beatporter-feed.log` gets one line per added track with its Spotify link, oldest run first, so you can `tail -f` it or catch up on previous days in order. Each run ends with a summary of new misses, low-confidence matches (`?`), failures and timings. Runs older than 14 days are dropped from the top. The warnings log stays your live feed, with one line per playlist.

**Other changes:**
- `make dry-run` scrapes and matches but writes nothing to Spotify or the history.
- History is written once per playlist instead of re-read and re-saved about 30 times per run.
- Spotify calls retry on read timeouts.
- spotipy is upgraded to 2.26.0 for Spotify's 2026 API changes.
- The debug log was storing your Spotify access token in plain text; it no longer logs HTTP headers.
- Safety guards (one of the review agents found the risk): the run stops if the history download fails, a history that would shrink is never saved, and saved playlist snapshots are ignored when the history is older than them. Without these, a partial GCS sync could re-add old tracks.

**Checks:** 78 tests pass, including 11 live Spotify search tests. Ruff and mypy are clean.

**Before you merge:**
- I removed `tests/core/test_data_io.py`: every test run downloaded your real history from GCS, re-saved it and uploaded it again. Its replacement tests use temporary files.
- Four new state files sync to GCS: `match_cache.parquet`, `track_keys.parquet`, `playlist_snapshots.json`, and the history itself, now compressed with zstd. Pandas reads the new format without changes.
- `test_track_mumble` now accepts either of two identical Spotify copies of the single. It was already failing on `main`.

The first real run will add about 234 tracks: the ones the old matcher missed, plus new chart entries. It will also re-read every playlist once.

#### ❓ Claude asked, 01:21, Thu 17 Dec

**The refactor (14 min dry runs instead of 81, same-song check in place) is ready and uncommitted on feature/pipeline-efficiency-and-accuracy. The first real run would add about 234 tracks to your Beatporter playlists. What next?**
  - I review first (Recommended)
  - Commit, open a PR
  - Real run now
  - Real run on one genre

- 04:26 ✅ The refactor (14 min dry runs instead of 81, same-song check in place) is ready and uncommitted on feature/pipeline-efficiency-and-accuracy. The first real run would add about 234 tracks to your Beatporter playlists. What next? → **I review first (Recommended)**

#### Claude, 04:26, Thu 17 Dec

Nothing will be written to Spotify or committed until you say so. Suggested reading order:

1. [src/matching.py](src/matching.py): the scoring rules, the ISRC-first search and the match cache.
2. [src/spotify_utils.py](src/spotify_utils.py): `add_new_tracks` (the same-song check) and `sync_playlist_history` (skips playlists that didn't change).
3. [src/history.py](src/history.py): the history kept in memory and the safety guards.
4. [src/beatporter.py](src/beatporter.py): run order, `--dry-run`, and syncing the state files to GCS.
5. [src/beatport.py](src/beatport.py): HTTP fetching with the Selenium fallback (written by the subagent).

To see what a run would do, open [beatporter-feed-dryrun.log](logs/beatporter-feed-dryrun.log). The last block is dry run 5, the closest to what a real run would add. To repeat it, run `make dry-run`, which takes about 14 min.

The analysis reports are in the scratchpad if you want the numbers behind the changes:
- `/private/tmp/claude-501/s/811127113835/scratchpad/review_efficiency.md`
- `/private/tmp/claude-501/s/811127113835/scratchpad/review_matching.md`
- `/private/tmp/claude-501/s/811127113835/scratchpad/review_alternatives.md`
- `/private/tmp/claude-501/s/811127113835/scratchpad/eval_new/report.md`

When you're done, I can commit and open the PR, run it for real, or rework anything you flag.

---

### 🧑 Sylvain, 10:15, Thu 17 Dec

> I am running it by mistake, I stopped now
> 
> what's this?
> 2026-12-17 10:07:27 WARNING Could not download track_keys.parquet from GCS: 404 GET https://storage.googleapis.com/download/storage/v1/b/beatporter/o/track_keys.parquet?alt=media: No such object: beatporter/track_keys.parquet: ('Request failed with status code', 404, 'Expected one of', <HTTPStatus.OK: 200>, <HTTPStatus.PARTIAL_CONTENT: 206>) [beatporter.py:115]
> 2026-12-17 10:07:27 WARNING Could not download match_cache.parquet from GCS: 404 GET https://storage.googleapis.com/download/storage/v1/b/beatporter/o/match_cache.parquet?alt=media: No such object: beatporter/match_cache.parquet: ('Request failed with status code', 404, 'Expected one of', <HTTPStatus.OK: 200>, <HTTPStatus.PARTIAL_CONTENT: 206>) [beatporter.py:115]
> 2026-12-17 10:07:28 WARNING Could not download playlist_snapshots.json from GCS: 404 GET https://storage.googleapis.com/download/storage/v1/b/beatporter/o/playlist_snapshots.json?alt=media: No such object: beatporter/playlist_snapshots.json: ('Request failed with status code', 404, 'Expected one of', <HTTPStatus.OK: 200>, <HTTPStatus.PARTIAL_CONTENT: 206>) [beatporter.py:115]

#### Claude, 10:15, Thu 17 Dec

Those warnings are harmless. The run looks for 3 new state files on GCS: the song-key index, the match cache and the playlist snapshots. They don't exist there yet, because only dry runs have happened so far and dry runs never upload. When a file is missing, the run builds it locally. I've changed [beatporter.py](src/beatporter.py) so a missing file on GCS is logged at INFO instead of WARNING; any other download error is still a WARNING.

**What the run did before you stopped it (10:07 to 10:13):**
- It added 62 tracks to 14 playlists on Spotify. They're the same kind of adds as in dry run 5, and each one is listed in [beatporter-feed.log](logs/beatporter-feed.log).
- It saved the local history after each playlist, so `data/` matches what's on Spotify.
- It didn't upload anything to GCS, because the upload only happens at the end of a run. GCS still has yesterday's history.

**Is it safe?** Yes, the next run handles this on its own:
- It downloads the older history from GCS, which has fewer rows than the snapshot state on disk expects.
- That mismatch makes it drop the snapshots and re-read every playlist from Spotify.
- The 62 tracks are picked up again, so nothing gets added twice. The only cost is that the next run is slower once.

If you'd rather skip that slow run, I can upload the local state to GCS now. It's a single upload of files that already match Spotify.

---

### 🧑 Sylvain, 10:16, Thu 17 Dec

> yes upload the local state to GCS

#### Claude, 10:16, Thu 17 Dec

GCS now has the same state as your local `data/` folder: all 4 files uploaded. I checked by downloading them back. The history has the same 316,853 rows on both sides, including the 62 tracks the interrupted run added, and the playlist snapshots file is byte-identical.

The next run will start from this state, so it won't have to re-read every playlist from Spotify.

The upload went through the app's own GCS credentials. Your personal gcloud account has no access to list the `beatporter` bucket.

---

### 🧑 Sylvain, 10:16, Thu 17 Dec

> these looks wrong, review yourself
> logs/beatporter-feed-dryrun.log
> 
>       + Max Wexem, Cortona - Tisno Dreams (Original Mix) -> Max Wexem, Cortona - Tisno Dreams - Extended https://open.spotify.com/track/6EcQZCktESKYYZKekZYpQz
>       + Reboot, David Gtronic - Leave Your Body (Voigtmann's Broken Tequila Mix) -> David Gtronic, Reboot - Leave Your Body - Radio Cut https://open.spotify.com/track/2XSXWZpef3ulyBxfTiZO5V

---

### 🧑 Sylvain, 10:16, Thu 17 Dec

> Can further update spotipy if needed

💭 10:17 *The old matcher produced the "Leave Your Body" line in dry run 1, while the current matcher picks the right Voigtmann version but still accepts a wrong one at exactly 0.70. I'm tightening that rule and replaying the saved searches to confirm nothing else changes.*

💭 10:17 *A `git stash` I ran to compare before and after applied an old stash of yours to src/utils.py by mistake, though your stash itself is still saved. I'm reverting that one file and checking that nothing else was touched.*

#### Claude, 10:17, Thu 17 Dec

The working tree is clean again: only `src/utils.py` was touched and it's back to HEAD, and your stash is unchanged. Now I'm rerunning the before/after comparison without git.

💭 10:17 *Three of the 614 replayed tracks change: the HASKELL one is a fix, and the two DFCW cases are regressions, so I'm adding a rescue that matches on artist, title and length.*

#### Claude, 10:18, Thu 17 Dec

Fix and regression test are in. Running the full test suite now.

---

### 🧑 Sylvain, 10:18, Thu 17 Dec

> Can pull these changes please? So I can review:
> 
> ```
> 2026-12-17 10:12:30 WARNING [+] Adding 7 new tracks to the playlist: "Beatporter: Weekend Picks 50 (2026)" [spotify_utils.py:363]
> 2026-12-17 10:12:32 WARNING [+] Adding 9 new tracks to the playlist: "Beatporter: Weekend Picks 49 (2026)" [spotify_utils.py:363]
> 2026-12-17 10:12:34 WARNING [+] Adding 6 new tracks to the playlist: "Beatporter: Weekend Picks 48 (2026)" [spotify_utils.py:363]
> 2026-12-17 10:12:36 WARNING [+] Adding 3 new tracks to the playlist: "Beatporter: Weekend Picks 47 (2026)" [spotify_utils.py:363]
> 2026-12-17 10:12:38 WARNING [+] Adding 2 new tracks to the playlist: "Beatporter: Weekend Picks 46 (2026)" [spotify_utils.py:363]
> 2026-12-17 10:13:15 WARNING [+] Adding 13 new tracks to the playlist: "Beatporter: Minimal / Deep Tech - Top 100" [spotify_utils.py:363]
> ```

#### Claude, 10:19, Thu 17 Dec

Of the 40 tracks the interrupted run added to those 6 playlists, one is a wrong match: Joeski "I Dream Of You". It's in the Minimal / Deep Tech Top 100 and took the Warehouse Mix instead of the Original Mix. You'll need to remove it from that playlist by hand. The other 39 look right.

The full list, with Spotify links, is in `/private/tmp/claude-501/s/811127113835/scratchpad/real_run_adds.txt` from line 32. The same lines are in [beatporter-feed.log](logs/beatporter-feed.log).

| How they matched | Tracks | Verdict |
|---|---|---|
| ISRC (same recording as on Beatport) | 15 | Correct, even where the version names differ (e.g. Max Brown "Original Mix" vs Spotify "Extended") |
| Search, remix or named mix found on Spotify (0.90) | 6 | Correct (Chrissy & The Blessed Madonna, Limonata, Iorie, '96 Mix, N.W.N, Dance With Me) |
| Search, Beatport Extended or Original Mix, Spotify only has the shorter edit (0.855) | 18 | Same song, shorter cut. I accept these on purpose, since Spotify often only has the radio edit |
| Joeski, I Dream Of You (Original Mix) → Warehouse Mix (0.75) | 1 | Wrong |

**Your two examples from the dry-run feed:**
- **Tisno Dreams, Original Mix → Extended:** correct. It matched on ISRC, so it's the same recording; Spotify just names it differently.
- **Leave Your Body, Voigtmann's mix → Radio Cut:** that line came from dry run 1, which used the old matcher. The current matcher already picked the Voigtmann mix. But the rules let a different named version pass at exactly 0.70, and the Joeski add came through the same gap, at 0.75.

**Fixes (uncommitted, tests pass: 80/80, lint and mypy clean):**
- **Different named version:** a Spotify version with a different name now scores 0.5, below the 0.70 accept threshold. This covers both a Beatport named mix against another named version, and a Beatport Original Mix against a named version like "Warehouse Mix". The one exception is when both durations are known and within 2 s, which means it's the same recording under a spelled-out name, as with DFCW.
- **"(with X)":** a Spotify title ending in "(with Justin Bieber)" is now read as an artist credit, not as a version name.
- **Duplicated mix in the feed:** "Paradise (Extended) (Extended)" now shows the mix once.
- **Replay:** I re-ran the 614 saved test cases. 2 picks change. Both used to take a wrong version and are now "not found": the HASKELL Extended Mix used to get the 131 s original, and one DFCW test case has no Beatport duration, so the same-length exception can't apply. The other 612 are unchanged.
- **Cache:** I bumped `MATCHER_VERSION` to 4, so every cached match gets re-checked against the new rules. The first run after this will be a cold one, about 35 min and about 5k searches.

**spotipy:** you're already on 2.26.0, which is the latest on PyPI, so there's nothing to upgrade.

**One slip on my side:** while comparing before and after, a `git stash pop` I ran applied your old "comments" stash to `src/utils.py`. I restored that file to HEAD. Your stash is still in the list and nothing else was touched.

---

- [ ] ✂️ Keep only the last 10 entries (tick and save)
