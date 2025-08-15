# 🦀 Rust Async Web Crawler

A fast, concurrent, domain-limited web crawler written in **Rust** using async I/O (`tokio`), HTML parsing (`scraper`), headless Chrome for dynamic content (`headless_chrome`), and full-text search indexing (`rusqlite` with FTS5).

---

## Features

- **Concurrent Crawling** – Multiple fetch tasks run in parallel for speed.
- **Domain-limited** – Only crawls pages within the same domain as the seed URL.
- **Dynamic Rendering Support** – Uses a headless Chrome instance for JavaScript-heavy sites.
- **Full-text Search Index** – Stores pages in SQLite with an FTS5 table for searching.
- **Deduplication** – Avoids re-crawling the same URL using FNV hashing.
- **Queue Size Limit** – Optional max queue size to control memory usage.
- **Crawl Stats** – Prints crawling progress and final statistics.

---

## Usage

### 1. Install Dependencies
You’ll need:
- **Rust & Cargo** (latest stable)
- **Google Chrome** or **Chromium** (required for dynamic crawling)

### 2. Build & Run

```bash
# Clone the repository
git clone https://github.com/yourusername/rust-webcrawler.git
cd rust-webcrawler

# Build
cargo build --release

# Run (static content)
./target/release/webcrawler --seed "https://example.com"

# Run (dynamic content with headless Chrome)
./target/release/webcrawler --seed "https://example.com" --dynamic
