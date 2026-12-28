//! Qobuz's catalog and the account's library through `api.json/0.2`, the stream urls the player
//! fetches, and the listening reports Qobuz pays rights holders by.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context as _, Result, anyhow, bail};
use async_trait::async_trait;
use futures::{StreamExt as _, TryStreamExt as _};
use md5::{Digest as _, Md5};
use moka::sync::Cache;
use music::features::{IsrcLookup, PlaylistVisibility};
use music::{
    Album, AlbumCatalogue, AlbumDetail, Artist, ArtistCatalogue, ArtistProfile, CoverSize, Credit,
    Encoding, Found, Genre, GenreDetail, HomeFeed, Isrc, ItemId, MediaKind, MusicApi, Offer, Page,
    Pages, PlayedFrom, Playlist, PlaylistDetail, Quality, ReleaseType, SavedArtist, SearchPart,
    Stream, Track, Unsubscribed, UserProfile, distinct_covers, editions,
};
use serde_json::{Value, json};

use crate::api::{self, Api, Missing, NO_PLAN, Pager, UPGRADE};
use crate::auth::Credentials;
use crate::wire;

/// The levels Qobuz streams at, best first.
pub(crate) const QUALITIES: &[Offer] = &[
    Offer {
        quality: Quality::HiRes,
        encoding: Encoding::Flac {
            depth: 24,
            rate: 192_000,
        },
        up_to: true,
    },
    Offer {
        quality: Quality::Lossless,
        encoding: Encoding::Flac {
            depth: 16,
            rate: 44_100,
        },
        up_to: false,
    },
    Offer {
        quality: Quality::High,
        encoding: Encoding::Mp3 { kbps: 320 },
        up_to: false,
    },
];

/// How many rows a search asks for of each kind.
const SEARCH_ROWS: usize = 30;
/// How many rows a search for songs alone asks for. Qobuz can rank an album's own version behind
/// dozens of remixes and covers, and a song looked up by name has to be among the rows.
const SONG_ROWS: usize = 100;
/// How many tracks of a playlist its mosaic is picked from.
const COVER_ROWS: usize = 50;
/// How many tracks a playlist write sends at once.
const WRITE_BATCH: usize = 100;
/// How many of an artist's tracks the artist page ranks as popular.
const TOP_TRACKS: usize = 10;
/// How many of an artist's releases playing the artist reads tracks from.
const ALBUMS_PLAYED: usize = 20;
/// How many of an artist's releases an album page looks through for its other versions and for
/// more by them.
const RELEASES_COMPARED: usize = 100;
/// How many requests for one page run at once.
const LOOKUPS: usize = 4;
/// How many recent stream grants, and how many plays, are kept for the listening reports, which
/// covers the track playing and the ones fetched ahead of it.
const GRANTS_KEPT: usize = 16;
/// Maximum entries kept in each bounded per-session artist cache.
const CACHE_CAPACITY: u64 = 1_024;
/// How long Qobuz's genre list is cached before refreshing.
const GENRES_TTL: Duration = Duration::from_secs(60 * 60);
/// How long the account's subscription check is cached before asking `user/get` again.
const SUBSCRIBED_TTL: Duration = Duration::from_secs(5 * 60);
/// Short bound for asking Qobuz for a report blob when playing a vault-kept track, so offline
/// playback never hangs on reporting.
const KEPT_REPORT_TIMEOUT: Duration = Duration::from_secs(5);
/// Lowercase hex alphabet for UUID formatting.
const HEX: &[u8; 16] = b"0123456789abcdef";

/// A signed-in Qobuz session. Clones share one transport and one set of stream grants.
#[derive(Clone)]
pub struct QobuzClient {
    inner: Arc<Inner>,
}

struct Inner {
    api: Api,
    profile: Mutex<UserProfile>,
    /// The names of the artists whose page or releases were read, by id.
    names: Cache<String, String>,
    /// The portraits looked up by artist id; `None` remembers an artist with no portrait so lists
    /// do not keep re-requesting `artist/get`.
    portraits: Cache<String, Option<String>>,
    /// The genre list once read, cached so opening each genre page does not refetch it.
    genres: Mutex<Option<(Instant, Vec<Genre>)>>,
    /// Whether the account's plan streams full tracks, cached briefly so restricted tracks do not
    /// call `user/get` on every fallback.
    subscribed: Mutex<Option<(Instant, bool)>>,
    /// What each recent stream was granted at, so a report can name the format and the blob.
    grants: Mutex<VecDeque<(String, Granted)>>,
    /// The plays whose start was reported and whose end was not, oldest first.
    playing: Mutex<VecDeque<Playing>>,
}

/// Marker attached when Qobuz names a track- or album-level restriction alongside
/// `UserUncredentialed`, so lower formats are skipped once an active plan is confirmed.
#[derive(Clone, Copy, Debug)]
struct TrackRestricted;

/// What one `track/getFileUrl` request answered with.
enum GrantReply {
    /// A full-track stream was granted.
    Granted(Grant, Granted),
    /// Only a preview or no URL at this format; a lower format may still stream in full.
    StepDown,
    /// The track itself is restricted regardless of format, so lower formats will not unlock it.
    Restricted,
}

/// A play under way, and the grant it is heard under. A later grant of the same track, such as a
/// reload at another quality, leaves it alone, so the play's end is reported with the blob its
/// start was.
struct Playing {
    track: String,
    at: SystemTime,
    granted: Granted,
}

/// A stream url Qobuz granted for a full track, and what it said of the stream. The url is
/// signed and runs out, so its `Debug` leaves it out and it is never logged.
#[derive(Clone)]
pub(crate) struct Grant {
    pub url: String,
    /// The format Qobuz granted, which a renewal of the url has to name again.
    pub format: u64,
    pub encoding: Option<Encoding>,
    pub duration: Option<Duration>,
}

/// What a listening report needs of a grant.
#[derive(Clone)]
struct Granted {
    format: u64,
    blob: Option<String>,
    /// Whether the track plays from the vault, so no stream was asked for and there is no blob yet.
    kept: bool,
}

impl fmt::Display for TrackRestricted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("track is restricted on qobuz")
    }
}

impl std::error::Error for TrackRestricted {}

impl fmt::Debug for Grant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Grant")
            .field("format", &self.format)
            .field("encoding", &self.encoding)
            .field("duration", &self.duration)
            .finish_non_exhaustive()
    }
}

impl QobuzClient {
    pub(crate) fn new(api: Api, profile: UserProfile) -> Self {
        Self {
            inner: Arc::new(Inner {
                api,
                profile: Mutex::new(profile),
                names: Cache::new(CACHE_CAPACITY),
                portraits: Cache::new(CACHE_CAPACITY),
                genres: Mutex::new(None),
                subscribed: Mutex::new(None),
                grants: Mutex::new(VecDeque::new()),
                playing: Mutex::new(VecDeque::new()),
            }),
        }
    }

    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.inner.api.http
    }

    pub(crate) fn api(&self) -> &Api {
        &self.inner.api
    }

    pub(crate) fn user_id(&self) -> &str {
        self.api().user_id()
    }

    /// The session's sign-in as it stands now.
    pub(crate) fn credentials(&self) -> Credentials {
        self.api().credentials()
    }

    /// Cached genre list while still within [`GENRES_TTL`].
    pub(crate) fn cached_genres(&self) -> Option<Vec<Genre>> {
        let guard = lock(&self.inner.genres);
        let (at, genres) = guard.as_ref()?;
        (at.elapsed() < GENRES_TTL && !genres.is_empty()).then(|| genres.clone())
    }

    /// Stores the fetched genre list for reuse across genre pages.
    pub(crate) fn cache_genres(&self, genres: Vec<Genre>) {
        if !genres.is_empty() {
            *lock(&self.inner.genres) = Some((Instant::now(), genres));
        }
    }

    /// Checks the stored token with Qobuz and reads the account it belongs to.
    pub(crate) async fn connect(&self) -> Result<UserProfile> {
        let user = self
            .api()
            .get("user/get", &[("user_id", self.user_id().to_owned())])
            .await
            .context("cannot reach qobuz with the stored sign-in")?;
        let profile = wire::profile(&user).context("qobuz answered no account")?;
        *lock(&self.inner.profile) = profile.clone();
        if user.get("credential").is_some() {
            *lock(&self.inner.subscribed) = Some((Instant::now(), wire::streams(&user)));
        }
        Ok(profile)
    }

    /// Whether the account's plan streams full tracks, cached briefly so restricted tracks do not
    /// query `user/get` on every fallback.
    async fn subscribed(&self) -> Result<bool> {
        if let Some((at, active)) = *lock(&self.inner.subscribed)
            && at.elapsed() < SUBSCRIBED_TTL
        {
            return Ok(active);
        }
        let user = self
            .api()
            .get("user/get", &[("user_id", self.user_id().to_owned())])
            .await
            .context("cannot read the qobuz account's plan")?;
        let active = wire::streams(&user);
        *lock(&self.inner.subscribed) = Some((Instant::now(), active));
        Ok(active)
    }

    /// A url for the whole of `track_id` at `quality`, or the best below it the account and the
    /// track allow. Qobuz answers a format a track does not come in with the best it has below
    /// that, so stepping down is only needed when it refuses a format outright. A preview is
    /// never taken for the track: an account whose plan streams no full tracks is `Unsubscribed`,
    /// and a track Qobuz only previews, or only sells, is `Missing`.
    pub(crate) async fn grant(&self, track_id: &str, quality: Quality) -> Result<Grant> {
        let mut subscribed = false;
        for format in formats(quality.within(QUALITIES)) {
            match self.ask_grant(track_id, *format).await {
                Ok(GrantReply::Granted(grant, granted)) => {
                    self.keep_grant(track_id, granted);
                    return Ok(grant);
                }
                Ok(GrantReply::StepDown) => continue,
                Ok(GrantReply::Restricted) => break,
                Err(error) if error.is::<Missing>() => continue,
                // `Unsubscribed` stops the whole queue, so a track that is only not part of a
                // plan the account does have must not pass for it.
                Err(error) if error.is::<Unsubscribed>() => {
                    subscribed = subscribed || self.subscribed().await?;
                    if !subscribed {
                        return Err(error);
                    }
                    if error.is::<TrackRestricted>() {
                        break;
                    }
                }
                Err(error) => return Err(error),
            }
        }
        Err(anyhow!(Missing))
            .with_context(|| format!("qobuz streams no full version of {track_id}"))
    }

    /// A fresh url for the file `grant` was for, once its signed url has run out part way.
    /// Only the format the stream was granted at is asked for, since a range of another file
    /// does not continue this one. The play keeps the report blob of its first grant.
    pub(crate) async fn renew(&self, track_id: &str, grant: &Grant) -> Result<String> {
        let GrantReply::Granted(fresh, _) = self.ask_grant(track_id, grant.format).await? else {
            bail!("qobuz no longer streams {track_id} in full");
        };
        let other_file = fresh
            .encoding
            .zip(grant.encoding)
            .is_some_and(|(fresh, held)| fresh != held);
        if fresh.format != grant.format || other_file {
            bail!(
                "qobuz now streams {track_id} as {:?} rather than {:?}",
                fresh,
                grant
            );
        }
        Ok(fresh.url)
    }

    /// Asks for `track_id` at one format.
    async fn ask_grant(&self, track_id: &str, format: u64) -> Result<GrantReply> {
        let fields = [
            ("format_id", format.to_string()),
            ("intent", "stream".to_owned()),
            ("track_id", track_id.to_owned()),
        ];
        let answer = self
            .api()
            .signed("track/getFileUrl", &fields)
            .await
            .context("qobuz refused the stream")?;
        read_grant(&answer, format)
    }

    fn keep_grant(&self, track_id: &str, granted: Granted) {
        let mut grants = lock(&self.inner.grants);
        grants.retain(|(id, _)| id != track_id);
        grants.push_back((track_id.to_owned(), granted));
        while grants.len() > GRANTS_KEPT {
            grants.pop_front();
        }
    }

    /// Notes that `track_id` was loaded from the vault, where it was kept at `format`.
    pub(crate) fn recalled(&self, track_id: &str, format: u64) {
        let granted = Granted {
            format,
            blob: None,
            kept: true,
        };
        self.keep_grant(track_id, granted);
    }

    /// Notes that a play of `track_id` starts now under `granted`.
    fn begin(&self, track_id: &str, granted: Granted) {
        let mut playing = lock(&self.inner.playing);
        playing.push_back(Playing {
            track: track_id.to_owned(),
            at: SystemTime::now(),
            granted,
        });
        while playing.len() > GRANTS_KEPT {
            playing.pop_front();
        }
    }

    /// Takes back the grant of the play of `track_id` that started at `started`. The app reports
    /// starts and ends independently, so when a track repeats, the next play may already have
    /// begun before this one is finished, and the one that started closest is the one meant.
    fn finish(&self, track_id: &str, started: SystemTime) -> Option<Granted> {
        let apart = |at: SystemTime| {
            at.duration_since(started)
                .unwrap_or_else(|early| early.duration())
        };
        let mut playing = lock(&self.inner.playing);
        let (index, _) = playing
            .iter()
            .enumerate()
            .filter(|(_, play)| play.track == track_id)
            .min_by_key(|(_, play)| apart(play.at))?;
        playing.remove(index).map(|play| play.granted)
    }

    fn granted(&self, track_id: &str) -> Option<Granted> {
        lock(&self.inner.grants)
            .iter()
            .rev()
            .find(|(id, _)| id == track_id)
            .map(|(_, granted)| granted.clone())
    }

    /// The raw listing of one track, which carries its loudness and its credits.
    pub(crate) async fn track_value(&self, track_id: &str) -> Result<Value> {
        self.api()
            .get("track/get", &[("track_id", track_id.to_owned())])
            .await
            .with_context(|| format!("cannot load the qobuz track {track_id}"))
    }

    async fn search_raw(&self, query: &str, kind: Option<&str>, rows: usize) -> Result<Value> {
        let mut fields = vec![("query", query.to_owned()), ("limit", rows.to_string())];
        if let Some(kind) = kind {
            fields.push(("type", kind.to_owned()));
        }
        self.api()
            .get("catalog/search", &fields)
            .await
            .context("cannot search qobuz")
    }

    async fn artist_value(&self, artist_id: &str, albums: usize) -> Result<Value> {
        let mut fields = vec![("artist_id", artist_id.to_owned())];
        if albums > 0 {
            fields.push(("extra", "albums".to_owned()));
            fields.push(("limit", albums.to_string()));
        }
        self.api()
            .get("artist/get", &fields)
            .await
            .with_context(|| format!("cannot load the qobuz artist {artist_id}"))
    }

    /// Every release Qobuz lists for an artist, newest first, together with the artist's name
    /// read off the same `artist/get` response.
    async fn artist_releases(&self, artist_id: &str) -> Result<(Option<String>, Vec<Album>)> {
        let fields = [
            ("artist_id", artist_id.to_owned()),
            ("extra", "albums".to_owned()),
        ];
        let (header, albums) = self
            .api()
            .listing("artist/get", "albums", &fields, |_, row| wire::album(row))
            .await
            .with_context(|| format!("cannot load the releases of {artist_id}"))?;
        let name = wire::text(&header["name"]);
        if let Some(name) = &name {
            self.inner.names.insert(artist_id.to_owned(), name.clone());
        }
        if header.get("image").is_some() || header.get("picture").is_some() {
            self.inner
                .portraits
                .insert(artist_id.to_owned(), wire::artist_picture(&header, false));
        }
        Ok((name, music::newest_first(albums)))
    }

    /// Every release Qobuz lists for an artist, newest first.
    async fn artist_albums(&self, artist_id: &str) -> Result<Vec<Album>> {
        Ok(self.artist_releases(artist_id).await?.1)
    }

    /// The artist's most popular tracks, as Qobuz ranks a search for `name`, keeping only tracks
    /// they perform.
    async fn top_tracks(&self, artist_id: &str, name: &str) -> Result<Vec<Track>> {
        if name.trim().is_empty() {
            return Ok(Vec::new());
        }
        let found = self.search_raw(name, Some("tracks"), 50).await?;
        let (rows, _) = wire::page(&found, "tracks");
        Ok(rows
            .iter()
            .filter(|row| wire::id(&row["performer"]["id"]).as_deref() == Some(artist_id))
            .filter_map(listed_track)
            .take(TOP_TRACKS)
            .collect())
    }

    async fn album_value(&self, album_id: &str) -> Result<(Value, Vec<Track>)> {
        let fields = [("album_id", album_id.to_owned())];
        let (album, tracks) = self
            .api()
            .listing("album/get", "tracks", &fields, |album, row| {
                wire::track(row, Some(album))
            })
            .await
            .with_context(|| format!("cannot load the qobuz album {album_id}"))?;
        Ok((album, wire::shared(tracks)))
    }

    /// A playlist's header and what `read` makes of each of its rows.
    async fn playlist_rows<T: Send>(
        &self,
        playlist_id: &str,
        read: impl Fn(&Value) -> Option<T> + Send + Sync,
    ) -> Result<(Value, Vec<T>)> {
        self.api()
            .listing(
                "playlist/get",
                "tracks",
                &playlist_fields(playlist_id),
                |_, row| read(row),
            )
            .await
            .with_context(|| format!("cannot load the qobuz playlist {playlist_id}"))
    }

    async fn favorites<T: Send>(
        &self,
        kind: &str,
        read: fn(&Value) -> Option<T>,
    ) -> Result<Vec<T>> {
        self.api()
            .all(
                "favorite/getUserFavorites",
                kind,
                &[
                    ("type", kind.to_owned()),
                    ("user_id", self.user_id().to_owned()),
                ],
                read,
            )
            .await
            .with_context(|| format!("cannot load the favorite {kind}"))
    }

    /// The favorites of `kind` a page at a time, read on the runtime while the caller shows the
    /// first rows.
    fn favorites_paged<T: Send + 'static>(
        &self,
        kind: &'static str,
        read: fn(&[Value]) -> Vec<T>,
    ) -> Pages<T> {
        let (sender, receiver) = tokio::sync::mpsc::channel(2);
        let client = self.clone();
        tokio::spawn(async move {
            let fields = [
                ("type", kind.to_owned()),
                ("user_id", client.user_id().to_owned()),
            ];
            let mut pager = Pager::default();
            loop {
                let page = tokio::select! {
                    () = sender.closed() => return,
                    page = client
                        .api()
                        .page("favorite/getUserFavorites", kind, &fields, pager.offset) => page,
                };
                let page = page.with_context(|| format!("cannot load the favorite {kind}"));
                let taken = match page.and_then(|(_, rows)| pager.take(rows)) {
                    Ok(taken) => taken,
                    Err(error) => {
                        sender.send(Err(error)).await.ok();
                        return;
                    }
                };
                let page = Page {
                    total: taken.total,
                    items: read(&taken.items),
                };
                if sender.send(Ok(page)).await.is_err() || !taken.more {
                    return;
                }
            }
        });
        receiver
    }

    async fn favorite(&self, saved: bool, field: &str, id: &str) -> Result<()> {
        let endpoint = match saved {
            true => "favorite/create",
            false => "favorite/delete",
        };
        self.api()
            .post(endpoint, &[(field, id.to_owned())])
            .await
            .context("cannot change the qobuz favorite")?;
        Ok(())
    }

    fn found(&self, answer: &Value) -> Found {
        let (tracks, _) = wire::page(answer, "tracks");
        let (albums, _) = wire::page(answer, "albums");
        let (playlists, _) = wire::page(answer, "playlists");
        let (artists, _) = wire::page(answer, "artists");
        Found {
            tracks: Ok(tracks.iter().filter_map(listed_track).collect()),
            albums: Ok(albums.iter().filter_map(wire::album).collect()),
            playlists: Ok(playlists
                .iter()
                .filter_map(|row| wire::playlist(row, self.user_id()))
                .collect()),
            artists: Ok(artists.iter().filter_map(wire::saved_artist).collect()),
            mixed: None,
        }
    }
}

#[async_trait]
impl MusicApi for QobuzClient {
    fn share_url(&self, kind: MediaKind, id: &str) -> Option<String> {
        let kind = match kind {
            MediaKind::Track => "track",
            MediaKind::Album => "album",
            MediaKind::Artist => "artist",
            MediaKind::Playlist => "playlist",
        };
        Some(format!(
            "https://open.qobuz.com/{kind}/{}",
            music::escape::component(id)
        ))
    }

    fn cover_at(&self, cover: &str, size: CoverSize) -> Option<String> {
        wire::cover_at(cover, size)
    }

    fn cover_original(&self, cover: &str) -> Option<String> {
        wire::cover_at(cover, CoverSize::Full)
    }

    /// Whether Qobuz still takes the session's token, so the app signs in again once it does not.
    fn alive(&self) -> bool {
        self.api().alive()
    }

    async fn profile(&self) -> Result<UserProfile> {
        Ok(lock(&self.inner.profile).clone())
    }

    async fn artist(&self, artist_id: &str) -> Result<Artist> {
        let value = self.artist_value(artist_id, 50).await?;
        let name = wire::text(&value["name"]).unwrap_or_default();
        if !name.is_empty() {
            self.inner.names.insert(artist_id.to_owned(), name.clone());
        }
        self.inner
            .portraits
            .insert(artist_id.to_owned(), wire::artist_picture(&value, false));
        let (albums, _) = wire::page(&value, "albums");
        let albums = music::newest_first(albums.iter().filter_map(wire::album).collect());
        Ok(Artist {
            cover_large: wire::artist_picture(&value, true),
            biography: wire::biography(&value),
            name,
            albums,
            ..Artist::default()
        })
    }

    async fn artist_catalogue(&self, artist_id: &str, _known: &[Track]) -> Result<ArtistCatalogue> {
        let (albums, top_tracks) = match self.inner.names.get(artist_id) {
            Some(name) => {
                let (releases, top) = tokio::join!(
                    self.artist_releases(artist_id),
                    self.top_tracks(artist_id, &name)
                );
                (releases?.1, top)
            }
            None => {
                let (name, albums) = self.artist_releases(artist_id).await?;
                let top = match name {
                    Some(name) => self.top_tracks(artist_id, &name).await,
                    None => Ok(Vec::new()),
                };
                (albums, top)
            }
        };
        Ok(ArtistCatalogue {
            albums,
            top_tracks: top_tracks.unwrap_or_else(|error| {
                log::warn!("qobuz: cannot rank the tracks of {artist_id}: {error:#}");
                Vec::new()
            }),
            ..ArtistCatalogue::default()
        })
    }

    /// The artist's popular tracks, then every track of their distinct releases in order.
    async fn artist_tracks(&self, artist_id: &str) -> Result<Vec<Track>> {
        let catalogue = self.artist_catalogue(artist_id, &[]).await?;
        let mut tracks = catalogue.top_tracks;
        let mut seen: HashSet<String> = tracks
            .iter()
            .filter_map(|track| track.provider_id().map(str::to_owned))
            .collect();
        let releases = editions::distinct(catalogue.albums);
        let albums = futures::stream::iter(releases.into_iter().take(ALBUMS_PLAYED))
            .map(|album| async move {
                let id = album.id;
                let tracks = self.album_tracks(id.as_str()).await;
                (id, tracks)
            })
            .buffered(LOOKUPS)
            .collect::<Vec<_>>()
            .await;
        for (id, result) in albums {
            let album = match result {
                Ok(album) => album,
                Err(error) if error.is::<Missing>() => continue,
                Err(error) => {
                    log::warn!(
                        "qobuz: cannot load tracks of album {id} for artist {artist_id}: {error:#}"
                    );
                    continue;
                }
            };
            for track in album {
                if track
                    .provider_id()
                    .is_some_and(|id| seen.insert(id.to_owned()))
                {
                    tracks.push(track);
                }
            }
        }
        Ok(music::artist_songs(tracks, artist_id))
    }

    /// The track lists of all the artist's releases. Exact duplicate releases (such as hi-res and
    /// CD-quality copies of the same album with the same track count) are fetched once. A release
    /// Qobuz lists and no longer has is left out, and any other that cannot be read fails the
    /// whole.
    async fn all_artist_tracks(&self, artist_id: &str) -> Result<Vec<Track>> {
        let releases = deduplicate_exact(self.artist_albums(artist_id).await?);
        let ids: Vec<ItemId> = releases.iter().map(|release| release.id.clone()).collect();
        let songs: Vec<Vec<Track>> = futures::stream::iter(ids)
            .map(|id| async move {
                match self.album_tracks(id.as_str()).await {
                    Err(error) if error.is::<Missing>() => {
                        log::warn!("qobuz: {id} is listed but gone: {error:#}");
                        Ok(Vec::new())
                    }
                    songs => songs,
                }
            })
            .buffer_unordered(LOOKUPS)
            .try_collect()
            .await
            .context("cannot load the songs of the artist's releases")?;
        let songs = songs.into_iter().flatten().collect();
        Ok(music::discography(
            music::credited(songs, artist_id),
            &releases,
        ))
    }

    async fn artist_profile(&self, artist_id: &str) -> Result<ArtistProfile> {
        let value = self.artist_value(artist_id, 0).await?;
        let name = wire::text(&value["name"]).unwrap_or_default();
        if !name.is_empty() {
            self.inner.names.insert(artist_id.to_owned(), name.clone());
        }
        self.inner
            .portraits
            .insert(artist_id.to_owned(), wire::artist_picture(&value, false));
        Ok(ArtistProfile {
            name,
            cover_large: wire::artist_picture(&value, true),
            biography: wire::biography(&value),
        })
    }

    /// Answers from the portraits already looked up first. An artist Qobuz will not answer for is
    /// left out; one Qobuz answered with no portrait for is remembered so lists stop asking.
    async fn artist_images(&self, ids: Vec<String>) -> Result<HashMap<String, String>> {
        let ids: HashSet<String> = ids.into_iter().collect();
        let mut images = HashMap::new();
        let mut missing = Vec::new();
        for id in ids {
            match self.inner.portraits.get(&id) {
                Some(Some(portrait)) => {
                    images.insert(id, portrait);
                }
                Some(None) => {}
                None => missing.push(id),
            }
        }
        let fetched: Vec<(String, Option<String>)> = futures::stream::iter(missing)
            .map(|id| async move {
                let value = self.artist_value(&id, 0).await.ok()?;
                Some((id, wire::artist_picture(&value, false)))
            })
            .buffer_unordered(LOOKUPS)
            .filter_map(std::future::ready)
            .collect()
            .await;
        for (id, portrait) in fetched {
            self.inner.portraits.insert(id.clone(), portrait.clone());
            if let Some(portrait) = portrait {
                images.insert(id, portrait);
            }
        }
        Ok(images)
    }

    async fn saved_tracks(&self) -> Result<Vec<Track>> {
        let tracks = self.favorites("tracks", listed_track).await?;
        Ok(wire::shared(tracks))
    }

    async fn saved_tracks_paged(&self) -> Result<Pages<Track>> {
        Ok(self.favorites_paged("tracks", |rows| {
            wire::shared(rows.iter().filter_map(listed_track).collect())
        }))
    }

    async fn set_track_saved(&self, track_id: &str, saved: bool) -> Result<()> {
        self.favorite(saved, "track_ids", track_id).await
    }

    async fn track(&self, track_id: &str) -> Result<Track> {
        let value = self.track_value(track_id).await?;
        wire::track(&value, None).with_context(|| format!("cannot read the qobuz track {track_id}"))
    }

    async fn credits(&self, track_id: &str) -> Result<Vec<Credit>> {
        Ok(wire::credits(&self.track_value(track_id).await?))
    }

    /// Tells Qobuz a stream has started, at the format it was granted. A track the player never
    /// loaded has nothing to report. One from the vault asks for its stream first, since only the
    /// blob that comes with one lets Qobuz count the play.
    async fn report_play(&self, track_id: &str, _from: Option<PlayedFrom<'_>>) -> Result<()> {
        let Some(mut granted) = self.granted(track_id) else {
            return Ok(());
        };
        if granted.kept {
            let asked = tokio::time::timeout(
                KEPT_REPORT_TIMEOUT,
                self.ask_grant(track_id, granted.format),
            )
            .await
            .context("cannot reach qobuz to report the kept track")??;
            let GrantReply::Granted(_, fresh) = asked else {
                bail!("qobuz no longer streams the kept track in full");
            };
            granted = fresh;
        }
        self.begin(track_id, granted.clone());
        let events = json!([{
            "user_id": number(self.user_id())?,
            "track_id": number(track_id)?,
            "date": api::now(),
            "format_id": granted.format,
        }]);
        self.api()
            .post(
                "track/reportStreamingStart",
                &[("events", events.to_string())],
            )
            .await
            .context("cannot report the stream's start to qobuz")?;
        Ok(())
    }

    /// Tells Qobuz how long a stream actually played, which is what it pays rights holders by.
    /// It needs the blob Qobuz handed out with the stream's url, so a stream of a url this
    /// session never asked for, or one that played for under a second, is not reported.
    async fn streamed(&self, stream: Stream) -> Result<()> {
        let Some(blob) = self
            .finish(&stream.track_id, stream.started)
            .or_else(|| self.granted(&stream.track_id))
            .and_then(|granted| granted.blob)
        else {
            return Ok(());
        };
        let played = stream.played.as_secs();
        if played == 0 {
            return Ok(());
        }
        let started = stream
            .started
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_secs());
        let body = json!({
            "events": [{
                "blob": blob,
                "track_context_uuid": context_uuid(&blob, started),
                "start_stream": iso_8601(started),
                "online": true,
                "local": false,
                "duration": played,
            }],
            "renderer_context": {
                "software_version": format!("Sonora/{}", agent::version()),
            },
        });
        self.api()
            .post_json("track/reportStreamingEndJson", &body)
            .await
            .context("cannot report the stream's end to qobuz")?;
        Ok(())
    }

    async fn playlists(&self) -> Result<Vec<Playlist>> {
        self.api()
            .all(
                "playlist/getUserPlaylists",
                "playlists",
                &[("user_id", self.user_id().to_owned())],
                |row| wire::playlist(row, self.user_id()),
            )
            .await
            .context("cannot load the qobuz playlists")
    }

    async fn create_playlist(&self, name: &str) -> Result<String> {
        let created = self
            .api()
            .post(
                "playlist/create",
                &[
                    ("name", name.to_owned()),
                    ("is_public", "false".to_owned()),
                    ("is_collaborative", "false".to_owned()),
                ],
            )
            .await
            .context("cannot create the qobuz playlist")?;
        wire::id(&created["id"]).context("qobuz created a playlist with no id")
    }

    async fn rename_playlist(&self, playlist_id: &str, name: &str) -> Result<()> {
        self.api()
            .post(
                "playlist/update",
                &[
                    ("playlist_id", playlist_id.to_owned()),
                    ("name", name.to_owned()),
                ],
            )
            .await
            .context("cannot rename the qobuz playlist")?;
        Ok(())
    }

    async fn delete_playlist(&self, playlist_id: &str) -> Result<()> {
        self.api()
            .post(
                "playlist/delete",
                &[("playlist_id", playlist_id.to_owned())],
            )
            .await
            .context("cannot delete the qobuz playlist")?;
        Ok(())
    }

    async fn remove_playlist_from_library(&self, playlist_id: &str) -> Result<()> {
        self.api()
            .post(
                "playlist/unsubscribe",
                &[("playlist_id", playlist_id.to_owned())],
            )
            .await
            .context("cannot unfollow the qobuz playlist")?;
        Ok(())
    }

    async fn add_playlist_to_library(&self, playlist_id: &str) -> Result<()> {
        self.api()
            .post(
                "playlist/subscribe",
                &[("playlist_id", playlist_id.to_owned())],
            )
            .await
            .context("cannot follow the qobuz playlist")?;
        Ok(())
    }

    async fn add_track_to_playlist(&self, playlist_id: &str, track_id: &str) -> Result<()> {
        self.add_tracks_to_playlist(playlist_id, &[track_id.to_owned()])
            .await
    }

    async fn add_tracks_to_playlist(&self, playlist_id: &str, track_ids: &[String]) -> Result<()> {
        for batch in track_ids.chunks(WRITE_BATCH) {
            self.api()
                .post(
                    "playlist/addTracks",
                    &[
                        ("playlist_id", playlist_id.to_owned()),
                        ("track_ids", batch.join(",")),
                        ("no_duplicate", "false".to_owned()),
                    ],
                )
                .await
                .context("cannot add the tracks to the qobuz playlist")?;
        }
        Ok(())
    }

    async fn remove_track_from_playlist(&self, playlist_id: &str, track_id: &str) -> Result<()> {
        self.remove_tracks_from_playlist(playlist_id, &[track_id.to_owned()])
            .await
    }

    /// Removes every entry of the named tracks. Qobuz removes entries by their own ids, which
    /// the playlist's listing hands out beside each row, so the playlist is read first.
    async fn remove_tracks_from_playlist(
        &self,
        playlist_id: &str,
        track_ids: &[String],
    ) -> Result<()> {
        let wanted: HashSet<&str> = track_ids.iter().map(String::as_str).collect();
        let (_, entries) = self
            .playlist_rows(playlist_id, |row| entry_of(row, &wanted))
            .await?;
        if entries.is_empty() {
            return Ok(());
        }
        for batch in entries.chunks(WRITE_BATCH) {
            self.api()
                .post(
                    "playlist/deleteTracks",
                    &[
                        ("playlist_id", playlist_id.to_owned()),
                        ("playlist_track_ids", batch.join(",")),
                    ],
                )
                .await
                .context("cannot remove the tracks from the qobuz playlist")?;
        }
        Ok(())
    }

    async fn saved_albums(&self) -> Result<Vec<Album>> {
        self.favorites("albums", wire::album).await
    }

    async fn saved_albums_paged(&self) -> Result<Pages<Album>> {
        Ok(self.favorites_paged("albums", |rows| {
            rows.iter().filter_map(wire::album).collect()
        }))
    }

    async fn set_album_saved(&self, album_id: &str, saved: bool) -> Result<()> {
        self.favorite(saved, "album_ids", album_id).await
    }

    async fn saved_artists(&self) -> Result<Vec<SavedArtist>> {
        self.favorites("artists", wire::saved_artist).await
    }

    async fn saved_artists_paged(&self) -> Result<Pages<SavedArtist>> {
        Ok(self.favorites_paged("artists", |rows| {
            rows.iter().filter_map(wire::saved_artist).collect()
        }))
    }

    async fn set_artist_saved(&self, artist_id: &str, saved: bool) -> Result<()> {
        self.favorite(saved, "artist_ids", artist_id).await
    }

    async fn album(&self, album_id: &str) -> Result<AlbumDetail> {
        let (value, mut tracks) = self.album_value(album_id).await?;
        let album = wire::album(&value)
            .with_context(|| format!("cannot read the qobuz album {album_id}"))?;
        album.date_tracks(&mut tracks);
        Ok(AlbumDetail {
            album,
            tracks,
            release_at: None,
        })
    }

    async fn song_album(&self, album_id: &str) -> Result<Option<Album>> {
        let value = self
            .api()
            .get(
                "album/get",
                &[("album_id", album_id.to_owned()), ("limit", "1".to_owned())],
            )
            .await?;
        Ok(wire::album(&value))
    }

    async fn album_tracks(&self, album_id: &str) -> Result<Vec<Track>> {
        Ok(self.album_value(album_id).await?.1)
    }

    /// The album's other versions, and more releases by its artist, newest first.
    async fn album_catalogue(
        &self,
        album_id: &str,
        artist_id: Option<&str>,
    ) -> Result<AlbumCatalogue> {
        let Some(artist_id) = artist_id else {
            return Ok(AlbumCatalogue::default());
        };
        let value = self.artist_value(artist_id, RELEASES_COMPARED).await?;
        let (releases, _) = wire::page(&value, "albums");
        let releases: Vec<Album> = releases.iter().filter_map(wire::album).collect();
        let (versions, also_like) = related(releases, &ItemId::provider(album_id));
        Ok(AlbumCatalogue {
            versions,
            also_like,
            ..AlbumCatalogue::default()
        })
    }

    async fn playlist(&self, playlist_id: &str) -> Result<PlaylistDetail> {
        let (header, tracks) = self.playlist_rows(playlist_id, listed_track).await?;
        let tracks = wire::shared(tracks);
        let mut playlist = wire::playlist(&header, self.user_id())
            .with_context(|| format!("cannot read the qobuz playlist {playlist_id}"))?;
        if playlist.track_count == 0 {
            playlist.track_count = u32::try_from(tracks.len()).unwrap_or(u32::MAX);
        }
        if playlist.cover.is_none() {
            playlist.cover = wire::first_cover(&tracks);
        }
        Ok(PlaylistDetail {
            playlist,
            tracks,
            continuation: None,
        })
    }

    async fn playlist_tracks(&self, playlist_id: &str) -> Result<Vec<Track>> {
        let (_, tracks) = self.playlist_rows(playlist_id, listed_track).await?;
        Ok(wire::shared(tracks))
    }

    /// Read from the first rows alone, which hold enough distinct covers for a mosaic, so a long
    /// playlist is not downloaded whole to draw four squares.
    async fn playlist_covers(&self, playlist_id: &str, wanted: usize) -> Result<Vec<String>> {
        let mut fields = playlist_fields(playlist_id).to_vec();
        fields.push(("limit", COVER_ROWS.to_string()));
        let value = self
            .api()
            .get("playlist/get", &fields)
            .await
            .with_context(|| format!("cannot load the qobuz playlist {playlist_id}"))?;
        let (rows, _) = wire::page(&value, "tracks");
        let tracks: Vec<Track> = rows.iter().filter_map(listed_track).collect();
        Ok(distinct_covers(&tracks, wanted))
    }

    async fn search(&self, query: &str) -> Result<Vec<Track>> {
        let answer = self.search_raw(query, Some("tracks"), SONG_ROWS).await?;
        self.found(&answer).tracks
    }

    async fn search_albums(&self, query: &str) -> Result<Vec<Album>> {
        let answer = self.search_raw(query, Some("albums"), SEARCH_ROWS).await?;
        self.found(&answer).albums
    }

    async fn search_playlists(&self, query: &str) -> Result<Vec<Playlist>> {
        let answer = self
            .search_raw(query, Some("playlists"), SEARCH_ROWS)
            .await?;
        self.found(&answer).playlists
    }

    async fn search_artists(&self, query: &str) -> Result<Vec<SavedArtist>> {
        let answer = self.search_raw(query, Some("artists"), SEARCH_ROWS).await?;
        self.found(&answer).artists
    }

    /// One search answers every kind at once.
    async fn search_all(&self, query: &str) -> Found {
        match self.search_raw(query, None, SEARCH_ROWS).await {
            Ok(answer) => self.found(&answer),
            Err(error) => Found::failed(error),
        }
    }

    /// The one search answers every kind at once, so nothing lands early.
    async fn search_with_preview(
        &self,
        query: &str,
        _preview: tokio::sync::mpsc::Sender<SearchPart>,
    ) -> Found {
        self.search_all(query).await
    }

    async fn home(&self) -> Result<HomeFeed> {
        Ok(HomeFeed {
            sections: self.discover(None).await?,
            ..HomeFeed::default()
        })
    }

    async fn genres(&self) -> Result<Vec<Genre>> {
        self.genre_list().await
    }

    async fn genre(&self, genre_id: &str) -> Result<GenreDetail> {
        let (genres, sections) = tokio::join!(self.genre_list(), self.discover(Some(genre_id)));
        let name = genres?
            .into_iter()
            .find(|genre| genre.id.as_str() == genre_id)
            .map(|genre| genre.name)
            .with_context(|| format!("qobuz has no genre {genre_id}"))?;
        Ok(GenreDetail {
            name,
            featured: Vec::new(),
            sections: sections?,
        })
    }

    async fn genre_cover(&self, genre_id: &str) -> Result<Option<String>> {
        self.newest_cover(genre_id).await
    }
}

#[async_trait]
impl PlaylistVisibility for QobuzClient {
    async fn set_playlist_public(&self, playlist_id: &str, public: bool) -> Result<()> {
        self.api()
            .post(
                "playlist/update",
                &[
                    ("playlist_id", playlist_id.to_owned()),
                    ("is_public", public.to_string()),
                ],
            )
            .await
            .context("cannot change the qobuz playlist's visibility")?;
        Ok(())
    }
}

#[async_trait]
impl IsrcLookup for QobuzClient {
    async fn by_isrc(&self, isrc: &Isrc) -> Result<Vec<Track>> {
        let answer = self
            .search_raw(isrc.as_str(), Some("tracks"), SEARCH_ROWS)
            .await?;
        let tracks = self.found(&answer).tracks?;
        Ok(tracks
            .into_iter()
            .filter(|track| {
                track
                    .meta
                    .isrc
                    .as_deref()
                    .is_some_and(|own| own.eq_ignore_ascii_case(isrc.as_str()))
            })
            .collect())
    }
}

/// The formats to ask for at `quality`, best first: FLAC up to 24-bit 192 kHz, 24-bit 96 kHz,
/// 16-bit 44.1 kHz, then MP3 at 320 kbps.
fn formats(quality: Quality) -> &'static [u64] {
    match quality {
        Quality::HiRes => &[27, 7, 6, 5],
        Quality::Lossless => &[6, 5],
        _ => &[5],
    }
}

/// A full-track grant out of a `track/getFileUrl` answer to a request for `asked`. An answer that
/// names the account's plan as the reason is `Unsubscribed` whatever else it says (carrying
/// [`TrackRestricted`] too when a track-level restriction is listed beside it). A track-level
/// restriction without `UserUncredentialed` returns [`GrantReply::Restricted`] so lower formats
/// are not retried pointlessly, while a plain preview or format restriction returns
/// [`GrantReply::StepDown`].
fn read_grant(answer: &Value, asked: u64) -> Result<GrantReply> {
    let restrictions = answer["restrictions"].as_array();
    let unplanned = restrictions
        .into_iter()
        .flatten()
        .any(|restriction| restriction["code"].as_str() == Some(NO_PLAN));
    let restricted = restrictions
        .into_iter()
        .flatten()
        .filter_map(|restriction| restriction["code"].as_str())
        .any(|code| code.starts_with("TrackRestricted") || code.starts_with("AlbumRestricted"));
    if unplanned {
        let error = anyhow!(Unsubscribed { upgrade: UPGRADE });
        return Err(match restricted {
            true => error.context(TrackRestricted),
            false => error,
        });
    }
    if restricted {
        return Ok(GrantReply::Restricted);
    }
    let sample = wire::truthy(&answer["sample"])
        || wire::truthy(&answer["is_sample"])
        || answer["intent"]
            .as_str()
            .is_some_and(|intent| intent != "stream");
    if sample {
        return Ok(GrantReply::StepDown);
    }
    let Some(url) = answer["url"].as_str().filter(|url| !url.is_empty()) else {
        return Ok(GrantReply::StepDown);
    };
    if !url.starts_with("https://") {
        bail!("qobuz granted a stream that is not https");
    }
    let format = answer["format_id"]
        .as_u64()
        .or_else(|| answer["format_id"].as_str()?.parse().ok())
        .unwrap_or(asked);
    let encoding = match answer["mime_type"].as_str() {
        Some("audio/flac") => answer["bit_depth"]
            .as_u64()
            .zip(answer["sampling_rate"].as_f64())
            .map(|(depth, rate)| Encoding::Flac {
                depth: depth as u8,
                rate: (rate * 1000.0).round() as u32,
            }),
        Some("audio/mpeg") => Some(Encoding::Mp3 { kbps: 320 }),
        _ => None,
    };
    let grant = Grant {
        url: url.to_owned(),
        format,
        encoding,
        duration: answer["duration"].as_u64().map(Duration::from_secs),
    };
    let granted = Granted {
        format,
        blob: answer["blob"].as_str().map(str::to_owned),
        kept: false,
    };
    Ok(GrantReply::Granted(grant, granted))
}

/// Drops exact duplicate releases (such as hi-res and CD-quality copies of the same release with
/// identical title, type, year and non-zero track count) while preserving deluxe or extended
/// editions that carry distinct titles or track counts.
fn deduplicate_exact(releases: Vec<Album>) -> Vec<Album> {
    let mut seen: HashSet<(String, ReleaseType, i32, u32)> = HashSet::new();
    releases
        .into_iter()
        .filter(|album| match album.track_count > 0 {
            true => seen.insert((
                album.name.to_ascii_lowercase(),
                album.release_type,
                album.year,
                album.track_count,
            )),
            false => true,
        })
        .collect()
}

/// The id Qobuz knows one entry of a playlist by, which is what removing it takes, when the row
/// holds one of the tracks `wanted`.
fn entry_of(row: &Value, wanted: &HashSet<&str>) -> Option<String> {
    wanted
        .contains(wire::id(&row["id"])?.as_str())
        .then(|| wire::id(&row["playlist_track_id"]))?
}

/// A track of a listing that names each track's album.
fn listed_track(row: &Value) -> Option<Track> {
    wire::track(row, None)
}

/// What asks for a playlist together with its tracks.
fn playlist_fields(playlist_id: &str) -> [(&'static str, String); 2] {
    [
        ("playlist_id", playlist_id.to_owned()),
        ("extra", "tracks".to_owned()),
    ]
}

/// An id Qobuz wants as a number in a report.
fn number(id: &str) -> Result<u64> {
    id.parse()
        .with_context(|| format!("qobuz ids are numbers, not {id:?}"))
}

/// A stable id for one play, made from its blob and when it started, shaped as a version 4
/// UUID the way Qobuz's own players send one.
fn context_uuid(blob: &str, started: u64) -> String {
    let mut hasher = Md5::new();
    hasher.update(blob.as_bytes());
    hasher.update(started.to_string().as_bytes());
    let mut digest = hasher.finalize();
    digest[6] = (digest[6] & 0x0f) | 0x40;
    digest[8] = (digest[8] & 0x3f) | 0x80;
    let mut out = String::with_capacity(36);
    for (index, &byte) in digest.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn iso_8601(seconds: u64) -> String {
    i64::try_from(seconds)
        .ok()
        .and_then(|seconds| jiff::Timestamp::from_second(seconds).ok())
        .unwrap_or(jiff::Timestamp::UNIX_EPOCH)
        .to_string()
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The other versions of the album `page` among its artist's `releases`, and the first of what is
/// left, newest first and each album once.
fn related(releases: Vec<Album>, page: &ItemId) -> (Vec<Album>, Vec<Album>) {
    let versions = editions::versions(&releases, page);
    let shown: HashSet<&ItemId> = versions.iter().map(|album| &album.id).collect();
    let rest = releases
        .into_iter()
        .filter(|album| album.id != *page && !shown.contains(&album.id))
        .collect();
    let mut also_like = music::newest_first(editions::distinct(rest));
    also_like.truncate(music::SUGGESTIONS);
    (versions, also_like)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::api::tests::{Server, api, query};

    fn client(server: &Server) -> QobuzClient {
        QobuzClient::new(api(server), UserProfile::default())
    }

    #[tokio::test]
    async fn steps_down_past_refused_formats_and_never_takes_a_preview() {
        let server = Server::start(vec![
            (
                404,
                json!({"status": "error", "code": 404, "message": "not found"}),
            ),
            (
                200,
                json!({"url": "https://cdn.test/preview", "sample": true, "restrictions": [{"code": "FormatRestrictedByFormatAvailability"}]}),
            ),
            (
                200,
                json!({"url": "https://cdn.test/full", "format_id": 6, "mime_type": "audio/flac", "bit_depth": 16, "sampling_rate": 44.1, "duration": 200, "blob": "b"}),
            ),
        ]);
        let client = client(&server);
        let grant = client.grant("99", Quality::HiRes).await.unwrap();
        assert_eq!(grant.url, "https://cdn.test/full");
        assert_eq!(
            grant.encoding,
            Some(Encoding::Flac {
                depth: 16,
                rate: 44_100
            })
        );
        assert_eq!(grant.duration, Some(Duration::from_secs(200)));
        let formats: Vec<String> = server
            .sent()
            .iter()
            .map(|sent| query(sent)["format_id"].clone())
            .collect();
        assert_eq!(formats, ["27", "7", "6"]);
    }

    #[tokio::test]
    async fn an_account_without_a_plan_is_unsubscribed() {
        let server = Server::start(vec![
            (
                200,
                json!({"url": "https://cdn.test/preview", "sample": true, "restrictions": [{"code": "UserUncredentialed"}]}),
            ),
            (200, json!({"id": 42, "credential": {"parameters": false}})),
        ]);
        let error = client(&server)
            .grant("99", Quality::Lossless)
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<Unsubscribed>(),
            Some(&Unsubscribed { upgrade: UPGRADE })
        );
        assert_eq!(server.sent().len(), 2);
    }

    #[tokio::test]
    async fn a_track_only_for_sale_does_not_pass_for_a_missing_plan() {
        let refused = json!({"sample": true, "restrictions": [{"code": "TrackRestrictedByPurchaseCredentials"}, {"code": "UserUncredentialed"}]});
        let account = json!({"id": 42, "credential": {"parameters": {"lossless_streaming": true}}});
        let server = Server::start(vec![(200, refused), (200, account)]);
        let error = client(&server)
            .grant("99", Quality::Lossless)
            .await
            .unwrap_err();
        assert!(error.is::<Missing>());
        assert!(!error.is::<Unsubscribed>());
        // stops after confirming the plan without retrying lower formats on a purchase-only track
        assert_eq!(server.sent().len(), 2);
    }

    #[tokio::test]
    async fn a_refused_token_stops_at_once() {
        let server = Server::start(vec![(
            401,
            json!({"status": "error", "code": 401, "message": "User authentication is required."}),
        )]);
        let error = client(&server)
            .grant("99", Quality::HiRes)
            .await
            .unwrap_err();
        assert!(error.is::<api::Expired>());
        assert_eq!(server.sent().len(), 1);
    }

    #[tokio::test]
    async fn a_track_only_previewed_everywhere_is_missing() {
        let preview = json!({"url": "https://cdn.test/preview", "sample": true});
        let server = Server::start(vec![(200, preview.clone()), (200, preview)]);
        let error = client(&server)
            .grant("99", Quality::Lossless)
            .await
            .unwrap_err();
        assert!(error.is::<Missing>());
    }

    #[test]
    fn refuses_a_stream_that_is_not_https() {
        assert!(read_grant(&json!({"url": "http://cdn.test/full"}), 6).is_err());
    }

    #[tokio::test]
    async fn reports_only_streams_it_granted() {
        let server = Server::start(vec![
            (
                200,
                json!({"url": "https://cdn.test/full", "format_id": 27, "blob": "the-blob"}),
            ),
            (200, json!({"status": "success"})),
            (200, json!({"status": "success"})),
        ]);
        let client = client(&server);
        // nothing granted yet, so nothing is sent
        client.report_play("99", None).await.unwrap();
        assert!(server.sent().is_empty());
        client.grant("99", Quality::HiRes).await.unwrap();
        client.report_play("99", None).await.unwrap();
        let stream = Stream {
            track_id: "99".into(),
            context: None,
            started: SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
            ended: SystemTime::now(),
            played: Duration::from_secs(95),
            stretches: Vec::new(),
            began: music::Cause::Listener,
            stopped: music::Cause::Finished,
            shuffle: false,
        };
        client.streamed(stream).await.unwrap();
        let sent = server.sent();
        assert_eq!(sent.len(), 3);
        assert!(sent[1].starts_with("POST /track/reportStreamingStart "));
        assert!(sent[1].contains("format_id%22%3A27"));
        assert!(sent[2].starts_with("POST /track/reportStreamingEndJson "));
        assert!(sent[2].contains(r#""blob":"the-blob""#));
        assert!(sent[2].contains(r#""duration":95"#));
        assert!(sent[2].contains("2023-11-14T22:13:20Z"));
    }

    /// The next lap of a repeated track can begin before the last one is reported, and each end
    /// still goes out under the blob of its own start.
    #[test]
    fn plays_of_one_track_are_told_apart_by_when_they_started() {
        let server = Server::start(Vec::new());
        let client = client(&server);
        let granted = |blob: &str| Granted {
            format: 6,
            blob: Some(blob.to_owned()),
            kept: false,
        };
        let first = SystemTime::now();
        client.begin("99", granted("first"));
        std::thread::sleep(Duration::from_millis(20));
        let second = SystemTime::now();
        client.begin("99", granted("second"));
        client.begin("7", granted("other"));
        let blob = |started| client.finish("99", started)?.blob;
        assert_eq!(blob(first).as_deref(), Some("first"));
        assert_eq!(blob(second).as_deref(), Some("second"));
        assert_eq!(blob(second), None);
    }

    #[tokio::test]
    async fn a_play_from_the_vault_is_reported_under_a_blob_of_its_own() {
        let stream =
            |blob: &str| json!({"url": "https://cdn.test/a", "format_id": 6, "blob": blob});
        let done = || (200, json!({"status": "success"}));
        let server = Server::start(vec![
            (200, stream("first")),
            done(),
            (200, stream("second")),
            done(),
            done(),
        ]);
        let client = client(&server);
        client.recalled("99", 6);
        client.report_play("99", None).await.unwrap();
        client.report_play("99", None).await.unwrap();
        let played = Stream {
            track_id: "99".into(),
            context: None,
            started: SystemTime::now(),
            ended: SystemTime::now(),
            played: Duration::from_secs(30),
            stretches: Vec::new(),
            began: music::Cause::Listener,
            stopped: music::Cause::Finished,
            shuffle: false,
        };
        client.streamed(played).await.unwrap();
        let sent = server.sent();
        assert_eq!(query(&sent[0])["format_id"], "6");
        assert!(sent[4].contains(r#""blob":"second""#));
    }

    #[tokio::test]
    async fn a_plan_that_cannot_be_read_is_not_a_missing_one() {
        let server = Server::start(vec![
            (
                200,
                json!({"sample": true, "restrictions": [{"code": "UserUncredentialed"}]}),
            ),
            (429, Value::Null),
            (429, Value::Null),
            (429, Value::Null),
            (429, Value::Null),
        ]);
        let error = client(&server)
            .grant("99", Quality::Lossless)
            .await
            .unwrap_err();
        assert!(error.is::<music::Throttled>());
        assert!(!error.is::<Unsubscribed>());
    }

    #[test]
    fn removal_names_playlist_entries_rather_than_tracks() {
        let rows = [
            json!({"id": 1, "playlist_track_id": 100}),
            json!({"id": 2, "playlist_track_id": 200}),
            json!({"id": 1, "playlist_track_id": 300}),
        ];
        let entries = |id: &'static str| -> Vec<String> {
            let wanted = HashSet::from([id]);
            rows.iter()
                .filter_map(|row| entry_of(row, &wanted))
                .collect()
        };
        assert_eq!(entries("1"), ["100", "300"]);
        assert!(entries("9").is_empty());
    }

    #[test]
    fn a_play_id_is_a_version_4_uuid() {
        let id = context_uuid("blob", 1);
        assert_eq!(id.len(), 36);
        assert_eq!(&id[14..15], "4");
        assert_eq!(id, context_uuid("blob", 1));
        assert_ne!(id, context_uuid("blob", 2));
    }

    #[test]
    fn an_album_page_keeps_versions_apart_from_other_albums() {
        let album = |id: &str, name: &str, year: i32| Album {
            id: ItemId::provider(id),
            name: name.to_owned(),
            year,
            ..Album::default()
        };
        let releases = vec![
            album("1", "Moon Safari", 1998),
            album("2", "Moon Safari (Deluxe Edition)", 2008),
            album("3", "Talkie Walkie", 2004),
            album("4", "Talkie Walkie (Remastered)", 2014),
        ];
        let (versions, also_like) = related(releases, &ItemId::provider("1"));
        let ids = |albums: Vec<Album>| -> Vec<String> {
            albums.iter().map(|album| album.id.to_string()).collect()
        };
        assert_eq!(ids(versions), ["2"]);
        assert_eq!(ids(also_like), ["3"]);
    }

    /// The answer is kept as complete, so only a release that is gone may be missing from it.
    #[tokio::test]
    async fn all_songs_of_an_artist_are_whole_or_an_error() {
        let releases = json!({"id": 3, "albums": {"total": 2, "items": [
            {"id": "a", "title": "First", "release_date_original": "2020-01-01"},
            {"id": "b", "title": "Second", "release_date_original": "2021-01-01"},
        ]}});
        let album = json!({"id": "a", "title": "First", "tracks": {"total": 1, "items": [
            {"id": 1, "title": "Song", "duration": 100, "performer": {"id": 3, "name": "Artist"}},
        ]}});
        for (status, whole) in [(404, true), (500, false)] {
            let server = Server::start(vec![
                (200, releases.clone()),
                (200, album.clone()),
                (status, json!({"status": "error", "code": status})),
            ]);
            let songs = client(&server).all_artist_tracks("3").await;
            assert_eq!(songs.map(|songs| songs.len()).ok(), whole.then_some(1));
        }
    }

    #[tokio::test]
    async fn one_search_fills_every_kind() {
        let server = Server::start(vec![(
            200,
            json!({
                "tracks": {"items": [{"id": 1, "title": "Song", "album": {"id": "a", "title": "Album"}}]},
                "albums": {"items": [{"id": "a", "title": "Album", "artist": {"id": 3, "name": "Artist"}}]},
                "artists": {"items": [{"id": 3, "name": "Artist"}]},
                "playlists": {"items": [{"id": 5, "name": "List", "owner": {"id": 42, "name": "me"}}]}
            }),
        )]);
        let found = client(&server).search_all("song").await;
        assert_eq!(found.tracks.unwrap().len(), 1);
        assert_eq!(found.albums.unwrap().len(), 1);
        assert_eq!(found.artists.unwrap().len(), 1);
        assert!(found.playlists.unwrap()[0].owned);
        assert_eq!(server.sent().len(), 1);
        assert!(!query(&server.sent()[0]).contains_key("type"));
    }

    #[test]
    fn no_plan_is_unsubscribed_even_without_a_sample_flag() {
        let answer = json!({"restrictions": [{"code": "UserUncredentialed"}]});
        let error = read_grant(&answer, 27).err().unwrap();
        assert!(error.is::<Unsubscribed>());
        let with_url =
            json!({"url": "https://cdn.test/x", "restrictions": [{"code": "UserUncredentialed"}]});
        assert!(read_grant(&with_url, 27).is_err());
    }

    #[test]
    fn a_sample_written_as_a_number_is_still_a_preview() {
        let answer = json!({"url": "https://cdn.test/preview", "sample": 1});
        assert!(matches!(
            read_grant(&answer, 6).unwrap(),
            GrantReply::StepDown
        ));
    }

    #[test]
    fn a_grant_without_a_format_is_at_the_format_asked_for() {
        let GrantReply::Granted(grant, granted) =
            read_grant(&json!({"url": "https://cdn.test/full"}), 7).unwrap()
        else {
            panic!("expected a grant");
        };
        assert_eq!(grant.format, 7);
        assert_eq!(granted.format, 7);
    }

    #[tokio::test]
    async fn a_renewal_asks_for_the_granted_format_alone_and_keeps_the_first_blob() {
        let server = Server::start(vec![
            (
                200,
                json!({"url": "https://cdn.test/a", "format_id": 6, "blob": "first"}),
            ),
            (
                200,
                json!({"url": "https://cdn.test/b", "format_id": 6, "blob": "second"}),
            ),
            (200, json!({"url": "https://cdn.test/c", "format_id": 5})),
        ]);
        let client = client(&server);
        let grant = client.grant("99", Quality::Lossless).await.unwrap();
        assert_eq!(
            client.renew("99", &grant).await.unwrap(),
            "https://cdn.test/b"
        );
        // a renewal granted at another format is another file, which a range cannot continue
        assert!(client.renew("99", &grant).await.is_err());
        let formats: Vec<String> = server
            .sent()
            .iter()
            .map(|sent| query(sent)["format_id"].clone())
            .collect();
        assert_eq!(formats, ["6", "6", "6"]);
        assert_eq!(client.granted("99").unwrap().blob.as_deref(), Some("first"));
    }

    #[test]
    fn a_format_written_as_text_is_read() {
        let GrantReply::Granted(grant, _) =
            read_grant(&json!({"url": "https://cdn.test/x", "format_id": "5"}), 6).unwrap()
        else {
            panic!("expected a grant");
        };
        assert_eq!(grant.format, 5);
    }

    #[tokio::test]
    async fn a_renewal_as_another_file_is_refused_even_without_a_format() {
        let server = Server::start(vec![
            (
                200,
                json!({"url": "https://cdn.test/a", "format_id": 6, "mime_type": "audio/flac", "bit_depth": 16, "sampling_rate": 44.1}),
            ),
            (
                200,
                json!({"url": "https://cdn.test/b", "mime_type": "audio/mpeg"}),
            ),
        ]);
        let client = client(&server);
        let grant = client.grant("99", Quality::Lossless).await.unwrap();
        assert!(client.renew("99", &grant).await.is_err());
    }

    #[tokio::test]
    async fn a_play_is_reported_with_the_blob_it_started_under() {
        let server = Server::start(vec![
            (
                200,
                json!({"url": "https://cdn.test/a", "format_id": 27, "blob": "first"}),
            ),
            (200, json!({"status": "success"})),
            (
                200,
                json!({"url": "https://cdn.test/b", "format_id": 6, "blob": "second"}),
            ),
            (200, json!({"status": "success"})),
        ]);
        let client = client(&server);
        client.grant("99", Quality::HiRes).await.unwrap();
        client.report_play("99", None).await.unwrap();
        // the listener changes quality mid-song, so the same track is granted again
        client.grant("99", Quality::Lossless).await.unwrap();
        let stream = Stream {
            track_id: "99".into(),
            context: None,
            started: SystemTime::UNIX_EPOCH,
            ended: SystemTime::now(),
            played: Duration::from_secs(30),
            stretches: Vec::new(),
            began: music::Cause::Listener,
            stopped: music::Cause::Skipped,
            shuffle: false,
        };
        client.streamed(stream).await.unwrap();
        let sent = server.sent();
        assert!(sent[3].contains(r#""blob":"first""#));
    }

    #[tokio::test]
    async fn portraits_negatively_cache_artists_without_images() {
        let server = Server::start(vec![
            (200, json!({"id": 1, "name": "No Portrait"})),
            (
                200,
                json!({"id": 2, "name": "Has Portrait", "picture": "https://static.qobuz.com/images/artists/2.jpg"}),
            ),
        ]);
        let client = client(&server);
        let without = client.artist_images(vec!["1".into()]).await.unwrap();
        assert!(without.is_empty());
        let with = client.artist_images(vec!["2".into()]).await.unwrap();
        assert_eq!(with.len(), 1);
        assert!(with.contains_key("2"));
        assert_eq!(server.sent().len(), 2);

        // asking again hits neither artist/get for "1" (negatively cached) nor "2" (cached)
        let second = client
            .artist_images(vec!["1".into(), "2".into()])
            .await
            .unwrap();
        assert_eq!(second, with);
        assert_eq!(server.sent().len(), 2);
    }

    #[tokio::test]
    async fn subscribed_status_is_cached_across_restricted_tracks() {
        let refused = json!({"sample": true, "restrictions": [{"code": "TrackRestrictedByPurchaseCredentials"}, {"code": "UserUncredentialed"}]});
        let account = json!({"id": 42, "credential": {"parameters": {"lossless_streaming": true}}});
        let server = Server::start(vec![(200, refused.clone()), (200, account), (200, refused)]);
        let client = client(&server);
        assert!(
            client
                .grant("1", Quality::Lossless)
                .await
                .unwrap_err()
                .is::<Missing>()
        );
        assert!(
            client
                .grant("2", Quality::Lossless)
                .await
                .unwrap_err()
                .is::<Missing>()
        );
        // 1: track/getFileUrl, 2: user/get (cached), 3: track/getFileUrl (no second user/get)
        assert_eq!(server.sent().len(), 3);
    }

    #[tokio::test]
    async fn artist_catalogue_reads_artist_once_when_name_is_uncached() {
        let server = Server::start(vec![
            (
                200,
                json!({"id": 3, "name": "Daft Punk", "albums": {"total": 1, "items": [
                    {"id": "a", "title": "Discovery", "release_date_original": "2001-03-12"}
                ]}}),
            ),
            (
                200,
                json!({"tracks": {"items": [
                    {"id": 10, "title": "One More Time", "performer": {"id": 3, "name": "Daft Punk"}, "album": {"id": "a", "title": "Discovery"}}
                ]}}),
            ),
        ]);
        let catalogue = client(&server).artist_catalogue("3", &[]).await.unwrap();
        assert_eq!(catalogue.albums.len(), 1);
        assert_eq!(catalogue.top_tracks.len(), 1);
        let sent = server.sent();
        assert_eq!(sent.len(), 2);
        assert!(sent[0].starts_with("GET /artist/get?"));
        assert!(sent[1].starts_with("GET /catalog/search?"));
    }

    #[tokio::test]
    async fn playlist_tracks_reads_rows_without_requiring_playlist_header() {
        let server = Server::start(vec![(
            200,
            json!({"tracks": {"total": 1, "items": [
                {"id": 10, "title": "Song", "album": {"id": "a", "title": "Album"}}
            ]}}),
        )]);
        let tracks = client(&server).playlist_tracks("55").await.unwrap();
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].name, "Song");
    }
}
