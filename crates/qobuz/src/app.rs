//! The application id and signing key Qobuz's own web player runs with, read out of the
//! player's public script. Qobuz signs every stream request with a key tied to the client
//! asking, and offers third-party players no key of their own, so Sonora asks as the web player.
//!
//! Nothing here is stored in the source: the pair is read again whenever Qobuz stops accepting
//! the one a session holds.

use std::sync::{LazyLock, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context as _, Result, bail};
use base64::Engine as _;
use music::answer::Bounded as _;

use crate::auth::App;

/// The web player, whose sign-in page names the script the pair is read from.
pub(crate) const PLAYER: &str = "https://play.qobuz.com";

/// How long the player's page or script may take to arrive before the read is given up on.
const TIMEOUT: Duration = Duration::from_secs(20);

/// How long opening a connection to the web player may take.
const CONNECT: Duration = Duration::from_secs(10);

/// How many redirects the web player may follow while loading its sign-in page or script.
const MAX_REDIRECTS: usize = 5;

/// How many trailing characters of the joined seed are padding rather than key.
const PADDING: usize = 44;

/// How long a sign-in scrape of the web player is reused before fetching the script again.
const SIGN_IN_TTL: Duration = Duration::from_secs(10 * 60);

/// A cached sign-in scrape of the web player, keyed by its base address.
struct CachedSignIn {
    at: Instant,
    player: String,
    app: App,
    key: String,
}

/// Fetches the current application id and signing key of the web player at `player`. Always reads
/// fresh, since callers only invoke it after Qobuz refused the held pair.
pub(crate) async fn discover(player: &str) -> Result<App> {
    let player = player.trim_end_matches('/');
    let app = read_bundle(&bundle(http(), player).await?)?;
    let mut cache = sign_in_cache();
    if cache
        .as_ref()
        .is_some_and(|cached| cached.player == player && cached.app != app)
    {
        *cache = None;
    }
    Ok(app)
}

/// The pair with the key the player redeems its sign-in's one-time code with, all read from one
/// release of the script. That key is only needed while signing in, so it is never stored.
/// Results are cached briefly so repeated sign-in attempts do not re-fetch the multi-megabyte
/// bundle.
pub(crate) async fn for_sign_in(player: &str) -> Result<(App, String)> {
    let player = player.trim_end_matches('/');
    {
        let cache = sign_in_cache();
        if let Some(cached) = cache.as_ref()
            && cached.player == player
            && cached.at.elapsed() < SIGN_IN_TTL
        {
            return Ok((cached.app.clone(), cached.key.clone()));
        }
    }
    let bundle = bundle(http(), player).await?;
    let key = callback_key(&bundle)
        .context("no callback key in the qobuz web player")?
        .to_owned();
    let app = read_bundle(&bundle)?;
    *sign_in_cache() = Some(CachedSignIn {
        at: Instant::now(),
        player: player.to_owned(),
        app: app.clone(),
        key: key.clone(),
    });
    Ok((app, key))
}

/// The shared HTTP client for reading the public web player, with bounded connect timeout and
/// redirect policy.
fn http() -> &'static reqwest::Client {
    static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
        music::tls::preconfigure(reqwest::Client::builder())
            .user_agent(agent::named())
            .connect_timeout(CONNECT)
            .redirect(reqwest::redirect::Policy::limited(MAX_REDIRECTS))
            .build()
            .unwrap_or_default()
    });
    &CLIENT
}

/// The short-lived cache behind [`for_sign_in`].
fn sign_in_cache() -> MutexGuard<'static, Option<CachedSignIn>> {
    static CACHE: OnceLock<Mutex<Option<CachedSignIn>>> = OnceLock::new();
    CACHE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// The player's whole script, found through its sign-in page.
async fn bundle(http: &reqwest::Client, player: &str) -> Result<String> {
    let page = fetch(http, &format!("{player}/login"))
        .await
        .context("cannot load the qobuz web player")?;
    let script = script_path(&page).context("the qobuz web player names no script")?;
    fetch(http, &format!("{player}{script}"))
        .await
        .context("cannot load the qobuz web player's script")
}

async fn fetch(http: &reqwest::Client, url: &str) -> Result<String> {
    let response = http
        .get(url)
        .timeout(TIMEOUT)
        .send()
        .await
        .map_err(reqwest::Error::without_url)?
        .error_for_status()
        .map_err(reqwest::Error::without_url)?;
    response.text_within().await
}

/// The path of the player's main script, `/resources/<version>/bundle.js`, out of its page.
fn script_path(page: &str) -> Option<&str> {
    page.match_indices("/resources/").find_map(|(at, _)| {
        let rest = &page[at..];
        let end = rest.find(['"', '\''])?;
        let path = &rest[..end];
        path.ends_with("/bundle.js").then_some(path)
    })
}

/// The key the player passes to its own sign-in callback.
fn callback_key(bundle: &str) -> Option<&str> {
    between(bundle, ".authenticate({privateKey:\"", "\"").filter(|key| !key.is_empty())
}

/// The application id of the production configuration and the signing key the player builds
/// at start-up from a seed and the time zone table it names. Anything that does not read as a
/// numeric id and a 32 character hex key is refused, since a changed script would otherwise
/// hand back a pair that only fails later.
fn read_bundle(bundle: &str) -> Result<App> {
    let production = after(bundle, "production:{api:{").context("no production configuration")?;
    let id = between(production, "appId:\"", "\"")
        .filter(|id| (6..=12).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_digit()))
        .context("no application id in the production configuration")?;
    let start = after(bundle, ".initialization=function(){").context("no initialization")?;
    let start = start.split('}').next().unwrap_or_default();
    let call = start
        .rsplit_once("initialSeed(\"")
        .context("no seed in the initialization")?
        .1;
    let seed = call.split('"').next().unwrap_or_default();
    let zone = between(call, "window.utimezone.", ")").context("the seed names no zone")?;
    let (info, extras) = zone_parts(bundle, zone).context("the seed's zone is not in the table")?;
    let joined = format!("{seed}{info}{extras}");
    let encoded = joined
        .get(..joined.len().saturating_sub(PADDING))
        .filter(|encoded| !encoded.is_empty())
        .context("the seed is too short")?;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .context("the seed is not base64")?;
    let secret = String::from_utf8(decoded).context("the key is not text")?;
    if secret.len() != 32 || !secret.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("the key the seed makes does not look like one");
    }
    Ok(App {
        id: id.to_owned(),
        secret,
    })
}

/// The `info` and `extras` of the time zone entry `zone` names. The table is a list of entries
/// beside an object that maps each zone to its place in the list. An older script named each
/// entry after its city instead, which is looked for when there is no map.
fn zone_parts<'a>(bundle: &'a str, zone: &str) -> Option<(&'a str, &'a str)> {
    let table = bundle.find("timezones:[{")?;
    let entries = &bundle[table + "timezones:[".len()..];
    let entries = entries.split_once("]}").map_or(entries, |(list, _)| list);
    let head = &bundle[bundle[..table].rfind('{')? + 1..table];
    let entry = match key_number(head, zone) {
        Some(index) => entries.split("},{").nth(index)?,
        None => {
            let suffix = format!("/{}", capitalised(zone));
            entries.split("},{").find(|entry| {
                between(entry, "name:\"", "\"").is_some_and(|name| name.ends_with(&suffix))
            })?
        }
    };
    Some((
        between(entry, "info:\"", "\"")?,
        between(entry, "extras:\"", "\"")?,
    ))
}

/// The number `key` maps to in a run of `key:number,` pairs, matching the whole key only.
fn key_number(pairs: &str, key: &str) -> Option<usize> {
    pairs.split(',').find_map(|pair| {
        let (name, value) = pair.split_once(':')?;
        (name.trim() == key).then(|| value.trim().parse().ok())?
    })
}

fn capitalised(word: &str) -> String {
    let mut chars = word.chars();
    chars
        .next()
        .map(|first| first.to_uppercase().chain(chars).collect())
        .unwrap_or_default()
}

fn after<'a>(text: &'a str, marker: &str) -> Option<&'a str> {
    text.split_once(marker).map(|(_, rest)| rest)
}

fn between<'a>(text: &'a str, start: &str, end: &str) -> Option<&'a str> {
    after(text, start)?
        .split_once(end)
        .map(|(inside, _)| inside)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A made-up key, so the test carries no real one.
    const KEY: &str = "0123456789abcdef0123456789abcdef";

    fn encoded() -> String {
        base64::engine::general_purpose::STANDARD.encode(KEY)
    }

    #[test]
    fn finds_the_script_on_the_sign_in_page() {
        let page = r#"<link href="/resources/8.1.0-b001/app.css"><script src="/resources/8.1.0-b001/bundle.js"></script>"#;
        assert_eq!(script_path(page), Some("/resources/8.1.0-b001/bundle.js"));
        assert_eq!(script_path("<html></html>"), None);
    }

    #[test]
    fn reads_the_key_the_callback_is_redeemed_with() {
        let bundle =
            r#"a.authenticate=function(){};b=n.authenticate({privateKey:"fixture",code:t})"#;
        assert_eq!(callback_key(bundle), Some("fixture"));
        assert_eq!(callback_key(r#"n.authenticate({privateKey:""})"#), None);
        assert_eq!(callback_key("n.authenticate(t)"), None);
    }

    #[test]
    fn builds_the_key_from_the_seed_and_the_mapped_zone() {
        let encoded = encoded();
        let bundle = format!(
            r#"x={{production:{{api:{{appId:"123456789",appSecret:"not-it"}}}}}};c.initialization=function(){{a.initialSeed("old",window.utimezone.paris);a.initialSeed("{}",window.utimezone.london)}};z={{newlondon:0,london:1,timezones:[{{offset:"GMT+1",name:"Europe/Paris",info:"x",extras:"y"}},{{offset:"GMT",name:"Europe/London",info:"{}",extras:"{}"}}]}}"#,
            &encoded[..6],
            &encoded[6..],
            "A".repeat(PADDING),
        );
        let app = read_bundle(&bundle).unwrap();
        assert_eq!(app.id, "123456789");
        assert_eq!(app.secret, KEY);
    }

    #[test]
    fn falls_back_to_the_city_name_without_a_zone_map() {
        let encoded = encoded();
        let bundle = format!(
            r#"production:{{api:{{appId:"987654321"}}}};b.initialization=function(){{a.initialSeed("{}",window.utimezone.berlin)}};{{timezones:[{{offset:"GMT",name:"Europe/London",info:"x",extras:"y"}},{{offset:"GMT+1",name:"Europe/Berlin",info:"{}",extras:"{}"}}]}}"#,
            &encoded[..4],
            &encoded[4..],
            "B".repeat(PADDING),
        );
        assert_eq!(read_bundle(&bundle).unwrap().secret, KEY);
    }

    #[test]
    fn refuses_a_changed_script() {
        assert!(read_bundle("var nothing = 1;").is_err());
        // a seed that decodes to something other than a key
        let bundle = format!(
            r#"production:{{api:{{appId:"123456789"}}}};b.initialization=function(){{a.initialSeed("aGVsbG8=",window.utimezone.london)}};{{london:0,timezones:[{{offset:"GMT",name:"Europe/London",info:"",extras:"{}"}}]}}"#,
            "A".repeat(PADDING),
        );
        assert!(read_bundle(&bundle).is_err());
    }

    #[tokio::test]
    async fn sign_in_scrape_is_cached_briefly() {
        use serde_json::{Value, json};

        use crate::api::tests::Server;

        let encoded = encoded();
        let bundle = format!(
            r#"production:{{api:{{appId:"123456789"}}}};n.authenticate({{privateKey:"cb-key"}});b.initialization=function(){{a.initialSeed("{}",window.utimezone.london)}};{{london:0,timezones:[{{offset:"GMT",name:"Europe/London",info:"{}",extras:"{}"}}]}}"#,
            &encoded[..4],
            &encoded[4..],
            "A".repeat(PADDING),
        );
        let server = Server::start(vec![
            (
                200,
                json!(r#"<script src="/resources/1.0/bundle.js"></script>"#),
            ),
            (200, Value::String(bundle)),
        ]);
        let first = for_sign_in(&server.base).await.unwrap();
        let second = for_sign_in(&server.base).await.unwrap();
        assert_eq!(first, second);
        assert_eq!(first.0.id, "123456789");
        assert_eq!(first.1, "cb-key");
        assert_eq!(server.sent().len(), 2);
    }
}
