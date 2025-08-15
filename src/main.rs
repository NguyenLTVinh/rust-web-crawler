use clap::Parser;
use dashmap::DashSet;
use fnv::FnvHasher;
use headless_chrome::{Browser, LaunchOptions};
use reqwest::Client;
use rusqlite::{params, Connection, Result};
use scraper::{Html, Selector};
use std::collections::VecDeque;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use tokio::sync::mpsc;
use tokio::sync::RwLock;
use url::Url;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long)]
    seed: String,
    #[arg(long, default_value_t = false)]
    dynamic: bool,
}

#[derive(Debug)]
struct QueueInner {
    elements: VecDeque<String>,
    total_queued: usize,
}

#[derive(Debug, Clone)]
struct Queue {
    inner: Arc<RwLock<QueueInner>>,
    max_size: Option<usize>,
}

impl Queue {
    fn new(max_size: Option<usize>) -> Self {
        Self {
            inner: Arc::new(RwLock::new(QueueInner {
                elements: VecDeque::new(),
                total_queued: 0,
            })),
            max_size,
        }
    }

    async fn enqueue(&self, url: String) {
        let mut inner = self
            .inner
            .write()
            .await;
        if self
            .max_size
            .is_none_or(|max| {
                inner
                    .elements
                    .len()
                    < max
            })
        {
            println!("Enqueueing URL: {}", url);
            inner
                .elements
                .push_back(url);
            inner.total_queued += 1;
        } else {
            println!("Queue full, skipping URL: {}", url);
        }
    }

    async fn dequeue(&self) -> Option<String> {
        let mut inner = self
            .inner
            .write()
            .await;
        let url = inner
            .elements
            .pop_front();
        if let Some(ref u) = url {
            println!("Dequeued URL: {}", u);
        }
        url
    }

    async fn size(&self) -> usize {
        let inner = self
            .inner
            .read()
            .await;
        inner
            .elements
            .len()
    }

    async fn total_queued(&self) -> usize {
        let inner = self
            .inner
            .read()
            .await;
        inner.total_queued
    }
}

type FnvBuildHasher = BuildHasherDefault<FnvHasher>;

#[derive(Clone, Debug)]
struct CrawledSet {
    data: Arc<DashSet<u64, FnvBuildHasher>>,
}

impl CrawledSet {
    fn new() -> Self {
        Self {
            data: Arc::new(DashSet::with_hasher(FnvBuildHasher::default())),
        }
    }

    fn add(&self, url: &str) {
        if let Some(normalized) = normalize_url(url) {
            let hash = hash_url(&normalized);
            self.data
                .insert(hash);
        }
    }

    fn contains(&self, url: &str) -> bool {
        if let Some(normalized) = normalize_url(url) {
            let hash = hash_url(&normalized);
            self.data
                .contains(&hash)
        } else {
            false
        }
    }

    fn size(&self) -> usize {
        self.data
            .len()
    }
}

#[derive(Debug, Clone)]
struct Webpage {
    url: String,
    title: String,
    content: String,
}

lazy_static::lazy_static! {
    static ref BROWSER: Arc<Browser> = Arc::new(
        Browser::new(LaunchOptions {
            headless: true,
            ..Default::default()
        }).expect("Failed to launch headless Chrome")
    );
}

fn hash_url(url: &str) -> u64 {
    let mut hasher = FnvHasher::default();
    hasher.write(url.as_bytes());
    hasher.finish()
}

fn normalize_url(raw_url: &str) -> Option<String> {
    let mut url = Url::parse(raw_url).ok()?;
    url.set_fragment(None);
    Some(url.to_string())
}

async fn fetch_page_static(url: &str) -> Vec<u8> {
    let client = Client::new();
    match client
        .get(url)
        .send()
        .await
    {
        Ok(resp) => match resp
            .bytes()
            .await
        {
            Ok(bytes) => bytes.to_vec(),
            Err(e) => {
                eprintln!("Failed to read bytes from {}: {}", url, e);
                vec![]
            }
        },
        Err(e) => {
            eprintln!("Failed to fetch {}: {}", url, e);
            vec![]
        }
    }
}

async fn fetch_page_dynamic(url: &str) -> Vec<u8> {
    let url = url.to_string();
    tokio::task::spawn_blocking(move || {
        let browser = &*BROWSER;
        let tab = browser
            .new_tab()
            .ok()?;

        tab.navigate_to(&url)
            .ok()?;
        tab.wait_until_navigated()
            .ok()?;

        let content = tab
            .get_content()
            .ok()?;
        Some(content.into_bytes())
    })
    .await
    .unwrap_or(None)
    .unwrap_or_else(Vec::new)
}

async fn fetch_page(url: &str, dynamic: bool) -> Vec<u8> {
    if dynamic {
        fetch_page_dynamic(url).await
    } else {
        fetch_page_static(url).await
    }
}

fn get_href(curr_url: &str, element: &scraper::element_ref::ElementRef) -> Option<String> {
    let href = element
        .value()
        .attr("href")?;
    let href = href.trim();
    if href.is_empty() {
        return None;
    }
    let base = Url::parse(curr_url).ok()?;
    let resolved = base
        .join(href)
        .ok()?;
    Some(resolved.to_string())
}

async fn parse_html(
    curr_url: String,
    content: Vec<u8>,
    q: Queue,
    crawled: CrawledSet,
    allowed_domain: &str,
) -> Webpage {
    let url_clone = curr_url.clone();
    let allowed_domain = allowed_domain.to_string();

    let (title, body_content, links) = tokio::task::spawn_blocking(move || {
        let html_str = std::str::from_utf8(&content).unwrap_or("");
        let document = Html::parse_document(html_str);

        let title_selector = Selector::parse("title").unwrap();
        let body_selector = Selector::parse("body").unwrap();
        let a_selector = Selector::parse("a").unwrap();

        let title = document
            .select(&title_selector)
            .next()
            .map(|el| {
                el.text()
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .unwrap_or_default();

        let content = document
            .select(&body_selector)
            .next()
            .map(|el| {
                el.text()
                    .take(500)
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .unwrap_or_default()
            .trim()
            .to_string();

        let links: Vec<String> = document
            .select(&a_selector)
            .filter_map(|a| get_href(&url_clone, &a))
            .collect();

        (title, content, links)
    })
    .await
    .unwrap();

    println!("Found {} links in {}:", links.len(), curr_url);
    for link in &links {
        println!("  -> {}", link);
    }

    let webpage = Webpage {
        url: curr_url,
        title,
        content: body_content,
    };

    println!(
        "Count: {} | {} -> {}",
        crawled.size(),
        webpage.url,
        webpage.title
    );

    for href in links {
        if !crawled.contains(&href) {
            if let Ok(parsed) = Url::parse(&href) {
                if let Some(host) = parsed.host_str() {
                    if host == allowed_domain {
                        q.enqueue(href)
                            .await;
                    } else {
                        println!("Skipping external link: {}", href);
                    }
                }
            }
        } else {
            println!("Skipping already crawled link: {}", href);
        }
    }

    webpage
}

struct Database {
    conn: StdMutex<Connection>,
}

impl Database {
    fn new(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS webpages (
                id INTEGER PRIMARY KEY,
                url TEXT UNIQUE,
                title TEXT,
                content TEXT
            );
            CREATE VIRTUAL TABLE IF NOT EXISTS webpages_fts USING fts5(url, title, content);
            ",
        )?;
        Ok(Self {
            conn: StdMutex::new(conn),
        })
    }

    fn insert_webpage(&self, page: Webpage) -> Result<()> {
        let conn = self
            .conn
            .lock()
            .unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO webpages (url, title, content) VALUES (?1, ?2, ?3)",
            params![page.url, page.title, page.content],
        )?;
        conn.execute(
            "INSERT OR IGNORE INTO webpages_fts (url, title, content) VALUES (?1, ?2, ?3)",
            params![page.url, page.title, page.content],
        )?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> rusqlite::Result<()> {
    let args = Args::parse();
    let seed = args.seed;
    let seed_domain = Url::parse(&seed)
        .expect("Invalid seed URL")
        .host_str()
        .expect("Seed URL has no host")
        .to_string();

    let db = Arc::new(Database::new("webcrawler.db")?);
    let queue = Queue::new(Some(10000));
    let crawled = CrawledSet::new();

    queue
        .enqueue(seed.clone())
        .await;

    let (tx, mut rx) = mpsc::channel::<Webpage>(100);

    let db_clone = db.clone();
    tokio::spawn(async move {
        while let Some(page) = rx
            .recv()
            .await
        {
            if let Err(e) = db_clone.insert_webpage(page) {
                eprintln!("Failed to insert webpage: {}", e);
            }
        }
    });

    let start_time = chrono::Utc::now();
    let max_crawled = 5000;
    let concurrency = 10;

    let mut tasks = tokio::task::JoinSet::new();

    while crawled.size() < max_crawled {
        while tasks.len() < concurrency {
            if let Some(url) = queue
                .dequeue()
                .await
            {
                let queue_clone = queue.clone();
                let crawled_clone = crawled.clone();
                let tx_clone = tx.clone();
                let allowed_domain_clone = seed_domain.clone();

                tasks.spawn(async move {
                    crawled_clone.add(&url);
                    let content = fetch_page(&url, args.dynamic).await;
                    if !content.is_empty() {
                        let webpage = parse_html(
                            url.clone(),
                            content,
                            queue_clone,
                            crawled_clone,
                            &allowed_domain_clone,
                        )
                        .await;
                        if tx_clone
                            .send(webpage)
                            .await
                            .is_err()
                        {
                            eprintln!("Failed to send webpage to DB task");
                        }
                    }
                });
            } else {
                break;
            }
        }

        if tasks.is_empty() {
            break;
        }

        if let Some(res) = tasks
            .join_next()
            .await
        {
            if res.is_err() {
                eprintln!("Crawl task failed");
            }
        }
    }

    println!("\n------------------CRAWLER STATS------------------");
    println!(
        "Total queued: {}",
        queue
            .total_queued()
            .await
    );
    println!(
        "Queue size: {}",
        queue
            .size()
            .await
    );
    println!("Crawled size: {}", crawled.size());
    println!(
        "Time elapsed: {} seconds",
        (chrono::Utc::now() - start_time).num_seconds()
    );

    Ok(())
}
