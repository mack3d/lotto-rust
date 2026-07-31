use actix_cors::Cors;
use actix_web::{get, post, web, App, HttpResponse, HttpServer, Responder};
use itertools::Itertools;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::RwLock;

// ─── DATA TYPES ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Draw {
    no: u32,
    date: String,
    #[serde(default)]
    time: Option<String>,
    #[serde(default)]
    utc: Option<String>,
    numbers: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct YearIndex {
    year: u32,
    count: usize,
    first: String,
    last: String,
}

#[derive(Debug, Deserialize)]
struct IndexFile {
    years: Vec<YearIndex>,
    total: usize,
}

// ─── REQUEST / RESPONSE ────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct AnalyzeRequest {
    /// 20 liczb gracza (1-80)
    numbers: Vec<u8>,
    /// Próg k — ile liczb w kombinacji (np. 7 dla 7/7)
    k: usize,
    /// Max ile wyników zwrócić (domyślnie 50)
    #[serde(default = "default_limit")]
    limit: usize,
}

fn default_limit() -> usize {
    50
}

#[derive(Debug, Serialize)]
struct ComboMatch {
    combo: Vec<u8>,
    count: usize,
    dates: Vec<String>,
}

#[derive(Debug, Serialize)]
struct AnalyzeResponse {
    /// Ile kombinacji C(n,k) sprawdzono
    total_combos: usize,
    /// Ile kombinacji znaleziono w historii
    found: usize,
    /// Odsetek pokrycia
    coverage_pct: f64,
    /// Najczęściej trafiane kombinacje (posortowane malejąco)
    matches: Vec<ComboMatch>,
    /// Łączna liczba sprawdzonych losowań
    draws_checked: usize,
    /// Zakres dat archiwum
    date_from: String,
    date_to: String,
}

// ─── CACHE ────────────────────────────────────────────────────────────────

struct AppState {
    draws: RwLock<Vec<Draw>>,
    cdn: String,
}

impl AppState {
    fn new(cdn: &str) -> Self {
        Self {
            draws: RwLock::new(Vec::new()),
            cdn: cdn.to_string(),
        }
    }
}

// ─── DATA LOADING ──────────────────────────────────────────────────────────

async fn fetch_json<T: for<'de> Deserialize<'de>>(url: &str) -> Result<T, String> {
    reqwest::get(url)
        .await
        .map_err(|e| e.to_string())?
        .json::<T>()
        .await
        .map_err(|e| e.to_string())
}

async fn load_all_draws(cdn: &str) -> Result<Vec<Draw>, String> {
    let index_url = format!("{}/data/index.json", cdn);
    let index: IndexFile = fetch_json(&index_url).await?;

    let mut all: Vec<Draw> = Vec::with_capacity(index.total);

    for year_entry in &index.years {
        let url = format!("{}/data/draws-{}.json", cdn, year_entry.year);
        match fetch_json::<Vec<Draw>>(&url).await {
            Ok(draws) => all.extend(draws),
            Err(e) => eprintln!("Błąd pobierania {}: {}", year_entry.year, e),
        }
    }

    // Posortuj rosnąco po numerze losowania
    all.sort_by_key(|d| d.no);
    println!("Załadowano {} losowań", all.len());
    Ok(all)
}

// ─── ANALYSIS ──────────────────────────────────────────────────────────────

fn analyze(draws: &[Draw], req: &AnalyzeRequest) -> AnalyzeResponse {
    let mut player_nums = req.numbers.clone();
    player_nums.sort();
    player_nums.dedup();

    let n = player_nums.len();
    let k = req.k.min(n);

    // Wstępne indeksowanie — każde losowanie jako HashSet dla O(1) lookup
    // Używamy bitmask u128 (numery 1-80 mieszczą się w 80 bitach)
    let draw_masks: Vec<(u128, &Draw)> = draws
        .iter()
        .map(|d| {
            let mask = d.numbers.iter().fold(0u128, |acc, &n| acc | (1u128 << n));
            (mask, d)
        })
        .collect();

    // Maska liczb gracza
    let player_mask: u128 = player_nums.iter().fold(0u128, |acc, &n| acc | (1u128 << n));

    // Generuj kombinacje C(n,k)
    let combos: Vec<Vec<u8>> = player_nums
        .iter()
        .copied()
        .combinations(k)
        .collect();

    let total_combos = combos.len();
    let mut matches: Vec<ComboMatch> = Vec::new();

    for combo in &combos {
        // Maska kombinacji
        let combo_mask: u128 = combo.iter().fold(0u128, |acc, &n| acc | (1u128 << n));

        // Sprawdź każde losowanie — combo trafia jeśli wszystkie k liczb są w losowaniu
        let mut hit_dates: Vec<String> = Vec::new();
        for (draw_mask, draw) in &draw_masks {
            if draw_mask & combo_mask == combo_mask {
                hit_dates.push(draw.date.clone());
            }
        }

        if !hit_dates.is_empty() {
            matches.push(ComboMatch {
                combo: combo.clone(),
                count: hit_dates.len(),
                dates: hit_dates,
            });
        }
    }

    // Sortuj: najpierw najczęściej trafiane
    matches.sort_by(|a, b| b.count.cmp(&a.count));

    let found = matches.len();
    let coverage_pct = if total_combos > 0 {
        (found as f64 / total_combos as f64) * 100.0
    } else {
        0.0
    };

    let date_from = draws.first().map(|d| d.date.clone()).unwrap_or_default();
    let date_to = draws.last().map(|d| d.date.clone()).unwrap_or_default();

    // Ogranicz wyniki do limitu
    matches.truncate(req.limit);

    AnalyzeResponse {
        total_combos,
        found,
        coverage_pct,
        matches,
        draws_checked: draws.len(),
        date_from,
        date_to,
    }
}

// ─── ENDPOINTS ─────────────────────────────────────────────────────────────

#[get("/health")]
async fn health(state: web::Data<Arc<AppState>>) -> impl Responder {
    let draws = state.draws.read().await;
    HttpResponse::Ok().json(serde_json::json!({
        "status": "ok",
        "draws": draws.len(),
        "latest": draws.last().map(|d| &d.date),
    }))
}

#[post("/reload")]
async fn reload(state: web::Data<Arc<AppState>>) -> impl Responder {
    match load_all_draws(&state.cdn).await {
        Ok(draws) => {
            let count = draws.len();
            *state.draws.write().await = draws;
            HttpResponse::Ok().json(serde_json::json!({
                "status": "ok",
                "draws": count,
            }))
        }
        Err(e) => HttpResponse::InternalServerError().json(serde_json::json!({
            "status": "error",
            "error": e,
        })),
    }
}

#[post("/analyze")]
async fn analyze_endpoint(
    state: web::Data<Arc<AppState>>,
    body: web::Json<AnalyzeRequest>,
) -> impl Responder {
    // Walidacja
    if body.numbers.len() < body.k {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "k nie może być większe niż liczba podanych liczb"
        }));
    }
    if body.numbers.iter().any(|&n| n < 1 || n > 80) {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "Liczby muszą być z zakresu 1-80"
        }));
    }
    if body.k < 1 || body.k > 20 {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "k musi być z zakresu 1-20"
        }));
    }

    let draws = state.draws.read().await;
    if draws.is_empty() {
        return HttpResponse::ServiceUnavailable().json(serde_json::json!({
            "error": "Dane nie są jeszcze załadowane — spróbuj za chwilę"
        }));
    }

    let result = analyze(&draws, &body);
    HttpResponse::Ok().json(result)
}

// ─── MAIN ──────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let cdn = std::env::var("CDN_URL")
        .unwrap_or_else(|_| "https://raw.githubusercontent.com/mack3d/lotto-data/main".to_string());

    let port = std::env::var("PORT")
        .unwrap_or_else(|_| "8080".to_string())
        .parse::<u16>()
        .unwrap_or(8080);

    println!("CDN: {}", cdn);
    println!("Port: {}", port);

    let state = Arc::new(AppState::new(&cdn));

    // Załaduj dane przy starcie
    println!("Ładowanie danych z GitHub...");
    match load_all_draws(&cdn).await {
        Ok(draws) => {
            println!("Załadowano {} losowań", draws.len());
            *state.draws.write().await = draws;
        }
        Err(e) => eprintln!("Błąd ładowania: {} — API wystartuje bez danych", e),
    }

    let state_data = web::Data::new(state);

    println!("Serwer startuje na porcie {}", port);

    HttpServer::new(move || {
        let cors = Cors::default()
            .allow_any_origin()
            .allow_any_method()
            .allow_any_header();

        App::new()
            .wrap(cors)
            .app_data(state_data.clone())
            .service(health)
            .service(reload)
            .service(analyze_endpoint)
    })
    .bind(("0.0.0.0", port))?
    .run()
    .await
}
